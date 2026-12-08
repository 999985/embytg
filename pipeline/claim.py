#!/usr/bin/env python3
"""claim.py —— 任务认领，防止多个岗位挑中同一件。

为什么需要：六个 cron 岗位都读 BACKLOG，两个同时动手会「一个改一半、一个回滚」。

用法：
    python3 claim.py take A3 --who 契约官     # 拿到打印 CLAIMED，拿不到打印 BUSY
    python3 claim.py drop A3                  # 收工释放
    python3 claim.py list                     # 看谁占着什么

实现：/run/embytg-claim-<编号>.lock 用 O_EXCL 创建，内容写 who + 时间。
超过 2 小时未释放视为僵尸，take 会抢占并打印 STALE。
"""
import argparse
import json
import os
import sys
import time

DIR = "/run"


def path(item):
    return os.path.join(DIR, "embytg-claim-%s.lock" % item)


def take(item, who):
    p = path(item)
    try:
        fd = os.open(p, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o644)
        os.write(fd, json.dumps({"who": who, "ts": time.time()}).encode())
        os.close(fd)
        print("CLAIMED %s by %s" % (item, who))
        return 0
    except FileExistsError:
        try:
            d = json.loads(open(p, encoding="utf-8").read() or "{}")
        except Exception:                                      # noqa: BLE001
            d = {}
        age = time.time() - float(d.get("ts") or 0)
        if age > 7200:                                         # 僵尸认领，抢占
            with open(p, "w", encoding="utf-8") as f:
                f.write(json.dumps({"who": who, "ts": time.time()}))
            print("STALE %s 原主人 %s 已 %.0f 分钟，改由 %s 接手" % (item, d.get("who"), age / 60, who))
            return 0
        print("BUSY %s 被 %s 占用 %.0f 分钟" % (item, d.get("who"), age / 60))
        return 1


def drop(item):
    try:
        os.unlink(path(item))
        print("RELEASED %s" % item)
    except FileNotFoundError:
        print("NONE %s" % item)
    return 0


def listing():
    for n in sorted(os.listdir(DIR)):
        if n.startswith("embytg-claim-") and n.endswith(".lock"):
            p = os.path.join(DIR, n)
            try:
                d = json.loads(open(p, encoding="utf-8").read() or "{}")
            except Exception:                                  # noqa: BLE001
                d = {}
            print("%-8s %-10s %.0f 分钟" % (n[14:-5], d.get("who"), (time.time() - float(d.get("ts") or 0)) / 60))
    return 0


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("cmd", choices=["take", "drop", "list"])
    ap.add_argument("item", nargs="?")
    ap.add_argument("--who", default=os.environ.get("USER", "unknown"))
    a = ap.parse_args()
    if a.cmd == "list":
        return listing()
    if not a.item:
        ap.error("需要项编号，如 A3")
    return take(a.item, a.who) if a.cmd == "take" else drop(a.item)


if __name__ == "__main__":
    sys.exit(main())
