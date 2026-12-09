#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""ops_lock.py —— 运维改动互斥锁：同一时刻只允许**一个** agent 动生产。

为什么要有（2026-12-04 用户：『我怕你们两个打架』）：
  现在会动手的有：in-session 的我、每 3 小时的「自我改进」、每日 14:00 的
  「深度审计」、每 30 分钟的「告警自愈」、每 2 小时的「生产巡检」。
  它们可能同时改同一个脚本、同时重启同一个服务，互相覆盖。

规矩（写进 CRON_COMMON，所有 cron 先读）：
  1. 只读巡检不需要锁；
  2. **任何写操作**（改文件/重启服务/改库/删数据）前必须
        python3 ops_lock.py acquire --owner <自己> --why "<做什么>"
     拿不到（rc=1）就只输出观察结论，不动手，下次再来；
  3. 干完立刻 release；崩了也会在 TTL（默认 1800s）后自动过期。

用法：
  ops_lock.py acquire --owner self-improve --why "修 daily_ops 重复探测" [--ttl 1800]
  ops_lock.py release --owner self-improve
  ops_lock.py status
"""
import argparse
import fcntl
import json
import os
import sys
import time

MUTEX = "/run/embytg-ops.mutex"
STATE = "/run/embytg-ops.json"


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


def acquire(owner, why, ttl):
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
            print(json.dumps({"ok": False, "holder": st}, ensure_ascii=False))
            return 1
        _write_state({"owner": owner, "why": why[:120], "since": now,
                      "ttl": ttl, "pid": os.getpid()})
        print(json.dumps({"ok": True, "owner": owner}, ensure_ascii=False))
        return 0
    finally:
        fcntl.flock(mutex, fcntl.LOCK_UN)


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
    print(json.dumps(st or {"holder": None}, ensure_ascii=False))
    return 0


def main():
    ap = argparse.ArgumentParser()
    sub = ap.add_subparsers(dest="cmd", required=True)
    a1 = sub.add_parser("acquire")
    a1.add_argument("--owner", required=True)
    a1.add_argument("--why", default="")
    a1.add_argument("--ttl", type=int, default=1800)
    a2 = sub.add_parser("release")
    a2.add_argument("--owner", required=True)
    sub.add_parser("status")
    a = ap.parse_args()

    if a.cmd == "acquire":
        rc = acquire(a.owner, a.why, a.ttl)
        if rc == 0:
            # 阻塞持有 1 秒后交给调用方的 shell 用「文件存在即持锁」的方式判断
            time.sleep(0.05)
        return rc
    if a.cmd == "release":
        return release(a.owner)
    return status()


if __name__ == "__main__":
    sys.exit(main())
