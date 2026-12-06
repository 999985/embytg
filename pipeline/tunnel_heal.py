#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""tunnel_heal.py —— AWS 反向隧道「半死」自愈（E388）。

背景（2026-12-06）
------------------
19:00–20:47 CST 隧道半死：AWS→控制面（直连 22323）一切正常，claim/finish
照跑；但控制面→AWS（走 127.0.0.1:2201 反向隧道）全部超时 —— 探针报
node_unreachable、日志回收停摆，两条 lane 的产出停在一半。20:48 隧道自己
以 "Broken pipe" 退出重连后立刻恢复。

AWS 侧 unit 已有 ServerAliveInterval=30，但对「连接还在、数据不通」这种
半死状态不可靠（keepalive 被写缓冲挡住 / 对端不回 RST 时 ssh 不退出）。
控制面这边是唯一能看到「隧道到底通不通」的一端，所以补一个主动探针：

  · 每 2 分钟 `ssh awsnode true`（绕开 ControlMaster，不能用老 mux 判活）
  · 连续 3 次失败 → 杀掉监听 127.0.0.1:2201 的那个 sshd-session
    → AWS 侧 ssh 收到 EOF 退出 → autossh 10 秒内重连
  · 重置后 10 分钟冷却，避免刚重连就再被杀

只在**连续失败**时动手：探针失败但隧道其实活着的最坏结果是重连一次，
代价 10 秒；不动的代价是整台节点 2 小时零产出（实测 25% 产能）。
"""
import json
import os
import subprocess
import sys
import time

HERE = os.path.dirname(os.path.abspath(__file__))
STATE = os.path.join(HERE, "logs", ".tunnel_heal.json")
ADDRS = os.path.join(HERE, "node_addrs.json")
PORT = 2201
SSH_PORT = int(os.environ.get("TUNNEL_HEAL_SSH_PORT", "22323"))
FAILS_TO_KILL = int(os.environ.get("TUNNEL_HEAL_FAILS", "3"))
COOLDOWN_SEC = int(os.environ.get("TUNNEL_HEAL_COOLDOWN", "600"))
STUCK_COOLDOWN_SEC = int(os.environ.get("TUNNEL_HEAL_STUCK_COOLDOWN", "180"))
PROBE_TIMEOUT = int(os.environ.get("TUNNEL_HEAL_TIMEOUT", "8"))


def probe():
    """穿过隧道问一句；绕开 ControlMaster，否则复用的老连接会给出假阳性。"""
    try:
        r = subprocess.run(
            ["ssh", "-o", "BatchMode=yes", "-o", "ControlMaster=no",
             "-o", "ControlPath=none", "-o", "ConnectTimeout=%d" % PROBE_TIMEOUT,
             "awsnode", "true"],
            capture_output=True, text=True, timeout=PROBE_TIMEOUT + 12)
        return r.returncode == 0, (r.stderr or "").strip()[-200:]
    except Exception as e:                                     # noqa: BLE001
        return False, str(e)[:200]


def listener_pid(port=PORT):
    """监听该端口的 sshd-session pid（反向隧道由它持有）。"""
    try:
        r = subprocess.run(["ss", "-ltnpH", "sport = :%d" % port],
                           capture_output=True, text=True, timeout=10)
    except Exception:                                          # noqa: BLE001
        return None
    for line in (r.stdout or "").splitlines():
        if "pid=" in line:
            try:
                return int(line.split("pid=")[1].split(",")[0])
            except (IndexError, ValueError):
                continue
    return None


def node_ips():
    """节点公网地址表（node_addrs.json）。没有表就不猜，避免误杀别人的会话。"""
    try:
        with open(ADDRS, encoding="utf-8") as f:
            d = json.load(f)
    except Exception:                                          # noqa: BLE001
        return set()
    out = set()
    for v in d.values():
        if isinstance(v, dict):
            v = v.get("ip")
        if v:
            out.add(str(v).strip())
    return out


def stuck_sessions(ips, _run=None):
    """没有 2201 监听、但节点还挂着一条 ESTAB sshd 会话 → 会话半死。

    E392（2026-12-07 01:36）：autossh 重连成功（TCP 是好的，auth.log 有 Accepted），
    但远端转发没建起来 —— 控制面 2201 无监听、sh 探针全是 Connection refused，
    而那条 TCP 一直 ESTAB 挂着，AWS 侧 autossh 认为「连着」，永远不重连。
    只看 listener_pid 的旧逻辑在这一态下什么都不做，于是节点静默死掉。

    只认 node_addrs.json 里的节点 IP，PC 等其他来源的会话一律不碰。
    """
    if not ips:
        return []
    run = _run or subprocess.run
    try:
        r = run(["ss", "-tnpH", "state", "established", "sport = :%d" % SSH_PORT],
                capture_output=True, text=True, timeout=10)
    except Exception:                                          # noqa: BLE001
        return []
    pids = []
    for line in (r.stdout or "").splitlines():
        f = line.split()
        if len(f) < 5 or "pid=" not in line:
            continue
        peer = f[4].rsplit(":", 1)[0]
        if peer not in ips:
            continue
        for chunk in line.split("pid=")[1:]:
            try:
                pid = int(chunk.split(",")[0])
            except ValueError:
                continue
            if pid not in pids:
                pids.append(pid)
    return pids


def load():
    try:
        return json.load(open(STATE, encoding="utf-8"))
    except Exception:                                          # noqa: BLE001
        return {}


def save(d):
    try:
        os.makedirs(os.path.dirname(STATE), exist_ok=True)
        tmp = STATE + ".tmp.%d" % os.getpid()
        json.dump(d, open(tmp, "w", encoding="utf-8"))
        os.replace(tmp, STATE)
    except Exception:                                          # noqa: BLE001
        pass


def main():
    st = load()
    now = time.time()
    ok, err = probe()
    if ok:
        if st.get("fails"):
            print("隧道恢复（连续失败 %d 次后）" % st["fails"])
        last_ok = float(st.get("last_ok") or 0)
        if now - last_ok > 3600:
            print("隧道正常（每小时留一行，证明探针还活着）")
            save({"fails": 0, "ts": now, "last_ok": now,
                  "last_kill": float(st.get("last_kill") or 0)})
            return 0
        save({"fails": 0, "ts": now, "last_ok": last_ok,
              "last_kill": float(st.get("last_kill") or 0)})
        return 0

    fails = int(st.get("fails") or 0) + 1
    last_kill = float(st.get("last_kill") or 0)
    print("隧道探针失败 %d/%d：%s" % (fails, FAILS_TO_KILL, err))
    if fails < FAILS_TO_KILL:
        save({"fails": fails, "ts": now, "last_kill": last_kill})
        return 0
    pid = listener_pid()
    pids = []
    if pid:
        pids = [pid]
    else:
        pids = stuck_sessions(node_ips())

    if not pids:
        print("没有 %d 监听者、也没有节点半死会话：隧道已断，等 %s 侧 autossh 重连"
              % (PORT, "AWS"))
        save({"fails": fails, "ts": now, "last_kill": last_kill})
        return 0

    # 冷却只挡「反复杀」。半死会话必须比监听者更早处理（AWS 那边 autossh 认为还连着，
    # 不杀就永远不重连），冷却窗口给短一些。
    cooldown = COOLDOWN_SEC if pid else STUCK_COOLDOWN_SEC
    if last_kill and now - last_kill < cooldown:
        print("冷却中（上次重置 %d 秒前，窗口 %ds），不动手" % (now - last_kill, cooldown))
        save({"fails": fails, "ts": now, "last_kill": last_kill})
        return 0

    killed = []
    for p in pids:
        try:
            os.kill(p, 9)
            killed.append(p)
        except ProcessLookupError:
            print("pid=%d 已不存在" % p)
        except Exception as e:                                 # noqa: BLE001
            print("kill pid=%d 失败：%s" % (p, e))
    if killed:
        if pid:
            print("已杀掉隧道会话 pid=%d（连续 %d 次探针失败）→ 等 autossh 重连"
                  % (pid, fails))
        else:
            print("杀掉半死会话 pid=%s：无 %d 监听但 TCP 还 ESTAB（连续 %d 次探针失败）"
                  " → 逼 autossh 重连" % (",".join(map(str, killed)), PORT, fails))
    save({"fails": fails, "ts": now, "last_kill": now})
    return 0


if __name__ == "__main__":
    sys.exit(main())
