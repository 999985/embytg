#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""tunnel_heal.py —— 远程节点反向隧道「半死」自愈（E388 / E408）。

背景（2026-12-06）
------------------
19:00–20:47 CST 隧道半死：节点→控制面（直连 22323）一切正常，claim/finish
照跑；但控制面→节点（走 127.0.0.1:<tunnel_port> 反向隧道）全部超时 ——
探针报 node_unreachable、日志回收停摆，lane 的产出停在一半。20:48 隧道自己
以 "Broken pipe" 退出重连后立刻恢复。

对端 unit 已有 ServerAliveInterval=30，但对「连接还在、数据不通」这种
半死状态不可靠（keepalive 被写缓冲挡住 / 对端不回 RST 时 ssh 不退出）。
控制面这边是唯一能看到「隧道到底通不通」的一端，所以补一个主动探针：

  · 每 2 分钟对**注册表里每个带 tunnel_port 的远程节点**发一句 ssh
  · 连续 3 次失败 → 杀掉监听该端口的 sshd-session
    → 对端 autossh 收到 EOF 退出 → 10 秒内重连
  · 重置后 10 分钟冷却，避免刚重连就再被杀

E408（2026-12-07）：AWS 退役后本脚本仍写死 AWS 别名 + 2201，每 2 分钟
对着已关机的机器失败一次（连续 377 次），而真正在跑的 node2-qwen（2202）
不在自愈范围。节点名单改读 config/nodes.json；退役节点直接消失。
"""
import json
import os
import subprocess
import sys
import time

HERE = os.path.dirname(os.path.abspath(__file__))
STATE = os.path.join(HERE, "logs", ".tunnel_heal.json")
ADDRS = os.path.join(HERE, "node_addrs.json")
SSH_PORT = int(os.environ.get("TUNNEL_HEAL_SSH_PORT", "22323"))
FAILS_TO_KILL = int(os.environ.get("TUNNEL_HEAL_FAILS", "3"))
COOLDOWN_SEC = int(os.environ.get("TUNNEL_HEAL_COOLDOWN", "600"))
STUCK_COOLDOWN_SEC = int(os.environ.get("TUNNEL_HEAL_STUCK_COOLDOWN", "180"))
PROBE_TIMEOUT = int(os.environ.get("TUNNEL_HEAL_TIMEOUT", "8"))


def probe(node):
    """穿过隧道问一句；绕开 ControlMaster，否则复用的老连接会给出假阳性。"""
    try:
        args = node["ssh"].split()
        # 去掉 ssh 前缀里的 BatchMode 之外的 mux 设置：这里显式禁用复用
        r = subprocess.run(
            ["ssh", "-o", "BatchMode=yes", "-o", "ControlMaster=no",
             "-o", "ControlPath=none", "-o", "ConnectTimeout=%d" % PROBE_TIMEOUT]
            + args[1:] + ["true"],
            capture_output=True, text=True, timeout=PROBE_TIMEOUT + 12)
        return r.returncode == 0, (r.stderr or "").strip()[-200:]
    except Exception as e:                                     # noqa: BLE001
        return False, str(e)[:200]


def listener_pid(port):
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
    """没有监听、但节点还挂着一条 ESTAB sshd 会话 → 会话半死。

    E392（2026-12-07 01:36）：autossh 重连成功（TCP 是好的，auth.log 有 Accepted），
    但远端转发没建起来 —— 控制面无监听、探针全是 Connection refused，
    而那条 TCP 一直 ESTAB 挂着，对端 autossh 认为「连着」，永远不重连。
    只认 node_addrs.json 里的节点 IP，别的一律不碰。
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
    """读回「节点名 -> 状态」表。

    E449（2026-12-09 21:2x）：旧实现 `return d` 返回的是整份 `{"nodes": {...}}`，
    而 main() 又 `save({"nodes": st})` —— 每跑一轮就多套一层 "nodes"，14 轮后
    json.dump 递归爆栈，状态文件变成 120KB 的 `{"nodes":{"nodes":...}}` 垃圾，
    save() 的 `except: pass` 把 RecursionError 吞了，只剩每 2 分钟一个 9964 字节
    的 .tmp 残骸（实测 566 个）。更致命的是 `st[name]` 一直写在**外层**，节点状态
    从来没被读回来 → fails 永远从 1 开始 → FAILS_TO_KILL=3 的杀会话分支一次都没
    执行过，隧道半死时自愈等于没有。

    现在只认 nodes 下一层、值是 dict 的条目；历史坏格式一律当空（不继承垃圾）。
    """
    try:
        with open(STATE, encoding="utf-8") as fh:
            d = json.load(fh)
    except Exception:                                          # noqa: BLE001
        return {}
    nodes = d.get("nodes") if isinstance(d, dict) else None
    if not isinstance(nodes, dict):
        return {}
    return {k: v for k, v in nodes.items()
            if isinstance(v, dict) and k not in ("nodes", "ts")}


def save(nodes, ts=None):
    """原子写回。失败必须出声（stderr 进 tunnel_heal.log），并清掉自己的 tmp。"""
    tmp = None
    try:
        os.makedirs(os.path.dirname(STATE), exist_ok=True)
        tmp = STATE + ".tmp.%d" % os.getpid()
        with open(tmp, "w", encoding="utf-8") as fh:
            json.dump({"nodes": nodes, "ts": ts or time.time()}, fh)
        os.replace(tmp, STATE)
        tmp = None
    except Exception as e:                                     # noqa: BLE001
        print("[warn] 状态写回失败：%s: %s" % (type(e).__name__, e),
              file=sys.stderr)
    finally:
        if tmp:
            try:
                os.unlink(tmp)
            except OSError:
                pass


def sweep_stale_tmps(max_age=3600):
    """清掉被杀进程留下的 .tmp 残骸（systemd TimeoutStartSec 是 SIGKILL，
    finally 不会跑）。只碰本脚本前缀且超过 max_age 的文件。"""
    d = os.path.dirname(STATE)
    base = os.path.basename(STATE) + ".tmp."
    now = time.time()
    for name in os.listdir(d) if os.path.isdir(d) else []:
        if not name.startswith(base):
            continue
        p = os.path.join(d, name)
        try:
            if now - os.path.getmtime(p) > max_age:
                os.unlink(p)
        except OSError:
            pass


def heal_node(n, st, now):
    """单节点一轮。返回 (state, 是否做过动作)。"""
    name = n["name"]
    port = int(n["tunnel_port"])
    s = dict(st.get(name) or {})
    ok, err = probe(n)
    if ok:
        if s.get("fails"):
            print("[%s] 隧道恢复（连续失败 %d 次后）" % (name, s["fails"]))
        last_ok = float(s.get("last_ok") or 0)
        if now - last_ok > 3600:
            print("[%s] 隧道正常（每小时留一行，证明探针还活着）" % name)
            s.update({"fails": 0, "ts": now, "last_ok": now})
        else:
            s.update({"fails": 0, "ts": now, "last_ok": last_ok})
        return s, False

    fails = int(s.get("fails") or 0) + 1
    last_kill = float(s.get("last_kill") or 0)
    print("[%s] 隧道探针失败 %d/%d：%s" % (name, fails, FAILS_TO_KILL, err))
    if fails < FAILS_TO_KILL:
        s.update({"fails": fails, "ts": now})
        return s, False

    pid = listener_pid(port)
    pids = [pid] if pid else []
    if not pids and n.get("ip"):
        pids = stuck_sessions({n["ip"]})
    if not pids:
        print("[%s] 没有 %d 监听者、也没有节点半死会话：隧道已断，等对端 autossh 重连"
              % (name, port))
        s.update({"fails": fails, "ts": now})
        return s, False

    cooldown = COOLDOWN_SEC if pid else STUCK_COOLDOWN_SEC
    if last_kill and now - last_kill < cooldown:
        print("[%s] 冷却中（上次重置 %d 秒前，窗口 %ds），不动手"
              % (name, now - last_kill, cooldown))
        s.update({"fails": fails, "ts": now})
        return s, False

    killed = []
    for p in pids:
        try:
            os.kill(p, 9)
            killed.append(p)
        except ProcessLookupError:
            print("[%s] pid=%d 已不存在" % (name, p))
        except Exception as e:                                 # noqa: BLE001
            print("[%s] kill pid=%d 失败：%s" % (name, p, e))
    if killed:
        print("[%s] 已杀掉隧道会话 pid=%s（连续 %d 次失败）→ 等 autossh 重连"
              % (name, ",".join(map(str, killed)), fails))
        s.update({"fails": fails, "ts": now, "last_kill": now})
        return s, True
    s.update({"fails": fails, "ts": now})
    return s, False


def main():
    import node_registry as NR
    targets = [n for n in NR.nodes()
               if not n["local"] and n.get("ssh") and n.get("tunnel_port")]
    if not targets:
        print("注册表里没有带 tunnel_port 的远程节点，跳过")
        return 0
    sweep_stale_tmps()
    st = load()
    now = time.time()
    for n in targets:
        st[n["name"]], _ = heal_node(n, st, now)
    save(st, now)
    return 0


if __name__ == "__main__":
    sys.exit(main())
