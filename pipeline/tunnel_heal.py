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
PORT = 2201
FAILS_TO_KILL = int(os.environ.get("TUNNEL_HEAL_FAILS", "3"))
COOLDOWN_SEC = int(os.environ.get("TUNNEL_HEAL_COOLDOWN", "600"))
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
    if last_kill and now - last_kill < COOLDOWN_SEC:
        print("冷却中（上次重置 %d 秒前），不动手" % (now - last_kill))
        save({"fails": fails, "ts": now, "last_kill": last_kill})
        return 0

    pid = listener_pid()
    if not pid:
        print("没有 %d 监听者：隧道已断，等 AWS autossh 重连" % PORT)
        save({"fails": fails, "ts": now, "last_kill": now})
        return 0
    try:
        os.kill(pid, 9)
        print("已杀掉隧道会话 pid=%d（连续 %d 次探针失败）→ 等 autossh 重连"
              % (pid, fails))
    except ProcessLookupError:
        print("pid=%d 已不存在" % pid)
    except Exception as e:                                     # noqa: BLE001
        print("kill 失败：%s" % e)
    save({"fails": 0, "ts": now, "last_kill": now})
    return 0


if __name__ == "__main__":
    sys.exit(main())
