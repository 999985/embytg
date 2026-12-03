"""TG 账号租约：同一时刻，一个 session 只能被一台机器使用。

为什么必须做（2026-11-15 事故记忆）：同一个 session string 在两台不同 IP 的机器上
同时登录/上传，Telegram 会判定 AuthKeyDuplicated，**账号直接作废**。所以「多机器
共用一批号」不能靠自觉，必须有硬租约。

设计：
  * 租约存在控制面（这台甲骨文）的 tg.db 里，主键是 slot，天然互斥。
  * 每条租约带 owner（机器名）+ host（IP）+ expires（TTL），到期自动可抢。
  * 拿租约用 `insert or ignore` + `update ... where expires < now`，SQLite 事务保证原子。
  * 续约靠心跳；进程死掉后 TTL 到期，别的机器能接管，不会永久占坑。

CLI（控制面和远端都用同一个脚本）：
  python3 slot_lease.py acquire --slot 5 --owner newbox [--ttl 1800]
  python3 slot_lease.py renew   --slot 5 --owner newbox
  python3 slot_lease.py release --slot 5 --owner newbox
  python3 slot_lease.py list [--json]
  python3 slot_lease.py reap                # 清理过期租约
  python3 slot_lease.py claim --owner newbox  # 自动挑一个空闲 slot 并租下
"""
import argparse
import json
import os
import socket
import sqlite3
import sys
import time

DB = os.environ.get("EMBYTG_DB") or "/opt/embytg/pipeline/tg.db"
DEFAULT_TTL = 1800

SCHEMA = """
create table if not exists slot_leases (
    slot       integer primary key,
    owner      text    not null,
    host       text    not null,
    since      real    not null,
    expires    real    not null,
    note       text    default ''
)
"""


def conn():
    c = sqlite3.connect(DB, timeout=30)
    c.execute(SCHEMA)
    return c


def reap(c):
    now = time.time()
    n = c.execute("delete from slot_leases where expires < ?", (now,)).rowcount
    c.commit()
    return n


def acquire(slot, owner, ttl=DEFAULT_TTL, note=""):
    c = conn()
    reap(c)
    now = time.time()
    host = socket.gethostname()
    row = c.execute("select owner, expires from slot_leases where slot=?", (slot,)).fetchone()
    ok = False
    if row is None:
        c.execute("insert into slot_leases(slot, owner, host, since, expires, note) "
                  "values(?,?,?,?,?,?)", (slot, owner, host, now, now + ttl, note))
        ok = True
    elif row[0] == owner:
        c.execute("update slot_leases set expires=?, host=? where slot=?", (now + ttl, host, slot))
        ok = True
    c.commit()
    row = c.execute("select owner, host, since, expires from slot_leases where slot=?", (slot,)).fetchone()
    c.close()
    return ok, row


def renew(slot, owner, ttl=DEFAULT_TTL):
    c = conn()
    now = time.time()
    n = c.execute("update slot_leases set expires=? where slot=? and owner=?",
                  (now + ttl, slot, owner)).rowcount
    c.commit()
    c.close()
    return n > 0


def release(slot, owner):
    c = conn()
    n = c.execute("delete from slot_leases where slot=? and owner=?", (slot, owner)).rowcount
    c.commit()
    c.close()
    return n > 0


def claim(owner, slots, ttl=DEFAULT_TTL, note=""):
    """按给定 slot 顺序，抢第一个空闲的。"""
    for s in slots:
        ok, row = acquire(s, owner, ttl, note)
        if ok:
            return s, row
    return None, None


def listing():
    c = conn()
    reap(c)
    rows = c.execute("select slot, owner, host, since, expires, note from slot_leases order by slot").fetchall()
    c.close()
    now = time.time()
    return [{"slot": r[0], "owner": r[1], "host": r[2], "since": r[3],
             "expires": r[4], "ttl_left": int(r[4] - now), "note": r[5]} for r in rows]


def main():
    ap = argparse.ArgumentParser()
    sub = ap.add_subparsers(dest="cmd", required=True)
    for name in ("acquire", "renew", "release"):
        p = sub.add_parser(name)
        p.add_argument("--slot", type=int, required=True)
        p.add_argument("--owner", required=True)
        if name != "release":
            p.add_argument("--ttl", type=int, default=DEFAULT_TTL)
        if name == "acquire":
            p.add_argument("--note", default="")
    p = sub.add_parser("list")
    p.add_argument("--json", action="store_true")
    p = sub.add_parser("reap")
    p = sub.add_parser("claim")
    p.add_argument("--owner", required=True)
    p.add_argument("--slots", default="1,2,3,4,5,6")
    p.add_argument("--ttl", type=int, default=DEFAULT_TTL)
    p.add_argument("--note", default="")
    a = ap.parse_args()

    if a.cmd == "acquire":
        ok, row = acquire(a.slot, a.owner, a.ttl, a.note)
        print(json.dumps({"ok": ok, "slot": a.slot, "holder": row}, ensure_ascii=False))
        return 0 if ok else 1
    if a.cmd == "renew":
        ok = renew(a.slot, a.owner, a.ttl)
        print(json.dumps({"ok": ok, "slot": a.slot}))
        return 0 if ok else 1
    if a.cmd == "release":
        ok = release(a.slot, a.owner)
        print(json.dumps({"ok": ok, "slot": a.slot}))
        return 0 if ok else 1
    if a.cmd == "claim":
        slots = [int(x) for x in a.slots.split(",") if x.strip().isdigit()]
        slot, row = claim(a.owner, slots, a.ttl, a.note)
        print(json.dumps({"slot": slot, "holder": row}, ensure_ascii=False))
        return 0 if slot else 1
    if a.cmd == "reap":
        c = conn()
        print(json.dumps({"reaped": reap(c)}))
        c.close()
        return 0
    rows = listing()
    if a.json:
        print(json.dumps(rows, ensure_ascii=False, indent=1))
    else:
        if not rows:
            print("  （无租约，所有 slot 空闲）")
        for r in rows:
            print("  slot%-2s %-12s %-16s 剩 %5ds  %s" % (r["slot"], r["owner"], r["host"], r["ttl_left"], r["note"]))
    return 0


if __name__ == "__main__":
    sys.exit(main())
