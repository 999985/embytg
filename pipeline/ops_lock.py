#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""ops_lock.py —— 运维改动互斥锁：同一时刻只允许**一个** agent 动生产。

为什么要有（2026-12-04 用户：『我怕你们两个打架』）：
  现在会动手的有：in-session 的我、每 3 小时的「自我改进」、每日 14:00 的
  「深度审计」、每 30 分钟的「告警自愈」、每 2 小时的「生产巡检」。
  它们可能同时改同一个脚本、同时重启同一个服务，互相覆盖。

规矩（写进 CRON_COMMON，所有 cron 先读）：
  1. 只读巡检不需要锁；
  2. **任何写操作**（改文件/重启服务/改库/删数据）前必须拿锁；拿不到就等或退出，不绕过；
  3. 干完立刻 release；崩了也会在 TTL（默认 1800s）后自动过期。

2026-12-09 A22（实测 08:35–14:05 autofix_watch 12/12 轮 lock_busy）：
  长任务（relabel-drain 一次跑 4 小时）从不让锁 → 30 分钟一轮的白名单自愈被饿死。
  光有互斥没有**让出/排队**，等于把「并发打架」换成「一个人饿死其它人」。所以补两件：
    · `wait`：拿不到锁时登记一个等待者（/run/embytg-ops.waiters/<owner>.json），
      每 --interval 秒重试，最长 --timeout 秒；拿到即返回 0，超时返回 1。
    · `waiters`：给长任务在批次边界查「有人在等吗」，有人等就让出锁一段时间。
  长任务照 `relabel_drain.sh` 的写法：批次边界 release → 看 waiters → 让出 → 重抢。

用法：
  ops_lock.py acquire --owner self-improve --why "修 daily_ops 重复探测" [--ttl 1800]
  ops_lock.py wait    --owner autofix-watch --why "白名单自愈" [--ttl 1800] [--timeout 900] [--interval 5]
  ops_lock.py waiters [--count|--json]
  ops_lock.py release --owner self-improve
  ops_lock.py status

A17（2026-12-10）：**死持有者即时回收（--hold proc）**。acquire 时把调用者（ppid）
的 (pid, pid_start_ticks, pgid, boot_id) 写进状态；声明 `--hold proc` 时，TTL 未到
但那个进程已不存在（含僵尸、PID 复用、机器重启）→ 下一个写者立刻可抢，不再等满 TTL。
  · 谁该用 proc：取锁进程**自己就是干活的进程**（relabel_drain.sh / autofix_watch /
    emby_watchdog / 常驻守候脚本）。它们崩了，活就没人干了。
  · 谁必须用默认 session：agent 式「一次 shell 调用 acquire、后面几次调用干活」。
    取锁 shell 秒退而活还在继续，按进程死活判会误抢（2026-12-10 实测：self-improve-0020
    的取锁 shell 6 秒后就不在了，活还在跑）→ 这类只走 TTL。
  · proc 模式约定：**不要用 setsid/nohup 把 worker 与取锁进程分离**，worker 必须在同一
    进程组且比锁年轻；否则进程组判据看不见它，会被误判成死持有者。
  · 旧格式状态（无 v 字段）一律按「活着」处理，只走 TTL。

环境变量（只为测试，生产别设）：OPS_LOCK_MUTEX / OPS_LOCK_STATE / OPS_LOCK_WAIT
"""
import argparse
import fcntl
import json
import os
import re
import sys
import time

MUTEX = os.environ.get("OPS_LOCK_MUTEX", "/run/embytg-ops.mutex")
STATE = os.environ.get("OPS_LOCK_STATE", "/run/embytg-ops.json")
WAITDIR = os.environ.get("OPS_LOCK_WAIT", "/run/embytg-ops.waiters")

# A17（2026-12-10）：死持有者回收。
# 旧实现只认 TTL：调用方崩了（kill -9 / OOM / agent 被掐）锁要钉到 30 分钟，
# 期间所有写者（autofix 白名单、巡检、drain）全被饿死。现在把「持有者是谁」
# 写进状态，进程没了就立刻可回收。
#   · 持有者 = **os.getppid()**，不是 helper 自己：ops_lock.py 是短命 helper，
#     它的 pid 在 acquire 返回后就不存在了；真正干活的是调用它的 shell/python
#     （relabel_drain.sh / autofix_watch / emby_watchdog / pt_watch_ingest）。
#   · 记录 (pid, pid_start_ticks, pgid, boot_id)：pid_start_ticks 挡 PID 复用，
#     boot_id 挡重启后误认。
#   · 进程组只数「锁创建之后才启动」的成员 —— worker 一定是 acquire 之后 fork 的，
#     这样 `acquire && work` / `acquire; work &` 的后台 worker 不会被误回收，
#     而持有者崩在一个长命 session 里（agent 终端）时也不会永远回收不掉。
#   · 旧格式状态（没有 v 字段）一律按「活着」处理，退回纯 TTL：滚动升级期间
#     旧代码写的锁不会被我这边误抢。
HOLDER_V = 2
BOOT_ID_PATH = "/proc/sys/kernel/random/boot_id"
try:
    CLK_TCK = float(os.sysconf("SC_CLK_TCK"))
except (AttributeError, ValueError, OSError):                  # pragma: no cover
    CLK_TCK = 100.0


def _boot_id():
    try:
        with open(BOOT_ID_PATH, encoding="ascii") as f:
            return f.read().strip()
    except OSError:
        return ""


def _uptime():
    try:
        with open("/proc/uptime", encoding="ascii") as f:
            return float(f.read().split()[0])
    except (OSError, ValueError, IndexError):
        return 0.0


def _proc_stat(pid):
    """读 /proc/<pid>/stat → {state, pgrp, start_ticks}；不存在/读不到返回 None。

    comm 字段（第 2 列）可能带空格和括号，所以从**最后一个** ')' 往后切；
    切完 f[0]=state(第3列)、f[2]=pgrp(第5列)、f[19]=starttime(第22列)。
    """
    try:
        with open("/proc/%d/stat" % int(pid), "rb") as f:
            raw = f.read()
    except (OSError, ValueError, TypeError):
        return None
    i = raw.rfind(b")")
    if i < 0:
        return None
    f = raw[i + 2:].split()
    if len(f) < 20:
        return None
    try:
        return {"state": f[0].decode("ascii", "replace"),
                "pgrp": int(f[2]), "start_ticks": int(f[19])}
    except (ValueError, IndexError):
        return None


def _pid_alive(pid, start_ticks=None):
    st = _proc_stat(pid)
    if not st or st["state"] == "Z":          # 僵尸不算活：它已经不会干活了
        return False
    if start_ticks is not None and int(start_ticks) != st["start_ticks"]:
        return False                          # pid 被复用，不是当初那个人
    return True


def _pgid_alive(pgid, since):
    """进程组里是否还有「锁创建之后才启动」的活成员（后台 worker）。"""
    if not pgid:
        return False
    up = _uptime()
    lock_age = max(0.0, time.time() - float(since))
    try:
        names = os.listdir("/proc")
    except OSError:
        return False
    for n in names:
        if not n.isdigit():
            continue
        st = _proc_stat(n)
        if not st or st["state"] == "Z" or st["pgrp"] != int(pgid):
            continue
        if up - st["start_ticks"] / CLK_TCK <= lock_age + 5.0:
            return True                       # 比锁年轻 → 是持锁者的 worker
    return False


def holder_alive(st):
    """状态里的持有者进程还活着吗。拿不准时一律返回 True（保守=退回 TTL）。

    `hold="proc"` 才做进程级判活：这是**调用方声明**「我就是干活的进程，
    我死了活就没人干了」。不声明（默认 session）的一律按活处理，只走 TTL ——
    因为 agent 的典型用法是「一次 shell 调用 acquire，后面几次调用干活」，
    取锁 shell 秒退而活还在继续，用进程死活判它会误抢（2026-12-10 实测
    self-improve-0020 的取锁 shell 6 秒后就不在了，活还在跑）。
    """
    if not st:
        return False
    try:
        ver = int(st.get("v") or 0)
    except (TypeError, ValueError):
        ver = 0
    if ver < HOLDER_V or st.get("hold") != "proc":
        return True
    boot = st.get("boot_id") or ""
    cur = _boot_id()
    if boot and cur and boot != cur:
        return False                          # 重启过，进程必然全没了
    pid = int(st.get("pid") or 0)
    if pid > 0 and _pid_alive(pid, st.get("pid_start_ticks")):
        return True
    try:
        since = float(st.get("since") or 0)
    except (TypeError, ValueError):
        return True
    if since <= 0:
        return True
    return _pgid_alive(int(st.get("pgid") or 0), since)


def _holder_ident():
    """把「谁在持锁」记下来：调用者 pid + 进程组 + boot_id + pid 启动刻。"""
    ppid = os.getppid()
    try:
        pgid = os.getpgid(ppid) if ppid > 1 else os.getpgid(0)
    except OSError:
        pgid = 0
    ident = {"v": HOLDER_V, "pid": ppid if ppid > 1 else 0, "pgid": pgid,
             "boot_id": _boot_id(), "pid_start_ticks": None, "helper_pid": os.getpid()}
    st = _proc_stat(ppid) if ppid > 1 else None
    if st:
        ident["pid_start_ticks"] = st["start_ticks"]
    return ident


def _read_state():
    try:
        return json.load(open(STATE, encoding="utf-8"))
    except Exception:                                          # noqa: BLE001
        return {}


def _write_state(d):
    tmp = STATE + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(d, f, ensure_ascii=False)
    os.replace(tmp, STATE)


def _waiter_path(owner):
    return os.path.join(WAITDIR, re.sub(r"[^A-Za-z0-9_.-]", "_", owner) + ".json")


def _write_json_atomic(path, d):
    tmp = path + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(d, f, ensure_ascii=False)
    os.replace(tmp, path)


def waiters(prune=True):
    """当前还在等的 owner 列表（deadline 已过的顺手删掉）。"""
    out = []
    try:
        names = os.listdir(WAITDIR)
    except OSError:
        return out
    now = time.time()
    for n in names:
        if not n.endswith(".json"):
            continue
        p = os.path.join(WAITDIR, n)
        try:
            d = json.load(open(p, encoding="utf-8"))
        except Exception:                                      # noqa: BLE001
            continue
        try:
            alive = float(d.get("deadline", 0)) >= now
        except (TypeError, ValueError):
            alive = False
        if alive:
            d["waited_s"] = round(now - float(d.get("since", now)))
            out.append(d)
        elif prune:
            try:
                os.remove(p)
            except OSError:
                pass
    return out


def acquire(owner, why, ttl, quiet=False, hold="session"):
    """原子地抢占作业权。

    注意：flock 只在进程活着时有效，而 cron 的 acquire/release 是两条命令，
    所以真正的判据是 **STATE 里的 (owner, since, ttl)**；flock 只用来把
    「读状态→写状态」这段串行化，避免两个进程同时通过检查。
    """
    mutex = open(MUTEX, "a+")
    fcntl.flock(mutex, fcntl.LOCK_EX)
    try:
        st = _read_state()
        now = time.time()
        # 2026-12-09 修：过期判据必须用**持有者**写入时声明的 ttl。
        # 旧实现用本次调用方传入的 ttl 判「还没过期」，于是持锁 3600s 的
        # relabel-drain 在 30 分钟后被默认 1800s 的任务合法抢走（10:12 实测
        # hermes-ops-cron1000 抢走 drain 的锁）→ 两个 agent 同时写生产。
        hold_ttl = float(st.get("ttl") or ttl) if st else ttl
        held_by_other = bool(st) and st.get("owner") != owner
        expired = (not st) or (now - float(st.get("since", 0))) >= hold_ttl
        # A17：TTL 没到，但持有者进程已经没了（崩溃/被 kill）→ 立刻回收。
        dead = held_by_other and not expired and not holder_alive(st)
        if held_by_other and not expired and not dead:
            if not quiet:
                print(json.dumps({"ok": False, "holder": st}, ensure_ascii=False))
            return 1
        rec = {"owner": owner, "why": why[:120], "since": now, "ttl": ttl,
               "hold": "proc" if hold == "proc" else "session"}
        rec.update(_holder_ident())
        _write_state(rec)
        if not quiet:
            out = {"ok": True, "owner": owner}
            if dead:
                out["reclaimed"] = {"owner": st.get("owner"), "pid": st.get("pid"),
                                    "age_s": round(now - float(st.get("since", now))),
                                    "why": "holder_process_gone"}
            print(json.dumps(out, ensure_ascii=False))
        if dead:
            print("ops_lock: 回收死持有者的锁 owner=%s pid=%s age=%.0fs" %
                  (st.get("owner"), st.get("pid"),
                   now - float(st.get("since", now))), file=sys.stderr)
        return 0
    finally:
        fcntl.flock(mutex, fcntl.LOCK_UN)


def wait_for(owner, why, ttl, timeout, interval, hold="session"):
    """排队等锁：拿不到就登记成等待者并轮询，让长任务在批次边界看到我们。

    返回 0=拿到了，1=超时。等待者文件在退出时必删（含异常）。
    """
    try:
        os.makedirs(WAITDIR, exist_ok=True)
    except OSError:
        pass
    wp = _waiter_path(owner)
    t0 = time.time()
    deadline = t0 + timeout
    try:
        _write_json_atomic(wp, {"owner": owner, "why": why[:80],
                                "since": t0, "deadline": deadline})
    except OSError:
        pass
    try:
        while True:
            if acquire(owner, why, ttl, quiet=True, hold=hold) == 0:
                print(json.dumps({"ok": True, "owner": owner,
                                  "waited_s": round(time.time() - t0, 1)}, ensure_ascii=False))
                return 0
            if time.time() >= deadline:
                st = _read_state()
                print(json.dumps({"ok": False, "owner": owner, "reason": "timeout",
                                  "waited_s": round(time.time() - t0, 1),
                                  "holder": st}, ensure_ascii=False))
                return 1
            time.sleep(interval)
    finally:
        try:
            os.remove(wp)
        except OSError:
            pass


def release(owner):
    st = _read_state()
    if st.get("owner") and st.get("owner") != owner:
        print(json.dumps({"ok": False, "holder": st}, ensure_ascii=False))
        return 1
    try:
        os.remove(STATE)
    except OSError:
        pass
    print(json.dumps({"ok": True}, ensure_ascii=False))
    return 0


def status():
    st = _read_state()
    if st:
        st["age_s"] = round(time.time() - float(st.get("since", 0)))
        st["holder_alive"] = holder_alive(st)
    st["waiters"] = [w.get("owner") for w in waiters()]
    print(json.dumps(st, ensure_ascii=False))
    return 0


def main():
    ap = argparse.ArgumentParser()
    sub = ap.add_subparsers(dest="cmd", required=True)
    a1 = sub.add_parser("acquire")
    a1.add_argument("--owner", required=True)
    a1.add_argument("--why", default="")
    a1.add_argument("--ttl", type=int, default=1800)
    a1.add_argument("--hold", choices=("session", "proc"), default="session",
                    help="proc=取锁进程本身就是干活的进程，它死了活就停了（可即时回收）；"
                         "session=agent 式「先 acquire 后分次干活」，只走 TTL")
    a2 = sub.add_parser("wait")
    a2.add_argument("--owner", required=True)
    a2.add_argument("--why", default="")
    a2.add_argument("--ttl", type=int, default=1800)
    a2.add_argument("--hold", choices=("session", "proc"), default="session")
    a2.add_argument("--timeout", type=int, default=900)
    a2.add_argument("--interval", type=float, default=5.0)
    a5 = sub.add_parser("waiters")
    a5.add_argument("--count", action="store_true")
    a5.add_argument("--json", action="store_true")
    a3 = sub.add_parser("release")
    a3.add_argument("--owner", required=True)
    sub.add_parser("status")
    a = ap.parse_args()

    if a.cmd == "acquire":
        rc = acquire(a.owner, a.why, a.ttl, hold=a.hold)
        if rc == 0:
            time.sleep(0.05)
        return rc
    if a.cmd == "wait":
        return wait_for(a.owner, a.why, a.ttl, a.timeout, a.interval, hold=a.hold)
    if a.cmd == "waiters":
        ws = waiters()
        if a.count:
            print(len(ws))
        elif a.json:
            print(json.dumps(ws, ensure_ascii=False))
        else:
            print(",".join(w.get("owner", "?") for w in ws))
        return 0
    if a.cmd == "release":
        return release(a.owner)
    return status()


if __name__ == "__main__":
    sys.exit(main())
