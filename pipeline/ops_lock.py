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


def acquire(owner, why, ttl, quiet=False):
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
        if st and (now - float(st.get("since", 0))) < hold_ttl and st.get("owner") != owner:
            if not quiet:
                print(json.dumps({"ok": False, "holder": st}, ensure_ascii=False))
            return 1
        _write_state({"owner": owner, "why": why[:120], "since": now,
                      "ttl": ttl, "pid": os.getpid()})
        if not quiet:
            print(json.dumps({"ok": True, "owner": owner}, ensure_ascii=False))
        return 0
    finally:
        fcntl.flock(mutex, fcntl.LOCK_UN)


def wait_for(owner, why, ttl, timeout, interval):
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
            if acquire(owner, why, ttl, quiet=True) == 0:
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
    a2 = sub.add_parser("wait")
    a2.add_argument("--owner", required=True)
    a2.add_argument("--why", default="")
    a2.add_argument("--ttl", type=int, default=1800)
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
        rc = acquire(a.owner, a.why, a.ttl)
        if rc == 0:
            time.sleep(0.05)
        return rc
    if a.cmd == "wait":
        return wait_for(a.owner, a.why, a.ttl, a.timeout, a.interval)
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
