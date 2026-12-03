"""TG 凭据租约：同一时刻，一份凭据（用户 session / bot 池）只能被一台机器使用。

为什么按凭据而不是按 slot 编号（2026-12-03 修正，用户指出 PC 走 bot 上传）：
  甲骨文的 slot5 是用户号 9147143199；PC 的 slot5 是 bot 池（TG_SESSION_STRING_2..24）。
  编号相同、凭据完全不同。按编号锁会误伤：AWS 用了 slot5，PC 的 bot 池就被挡在外面，
  可它们毫无关系。所以租约的 key 必须是**凭据指纹**。

  key 规则：
    acct:<sha256(session)前12>   用户账号（甲骨文 / AWS 共用同一份）
    pc-bots                      PC 的 bot 池（整体算一份凭据）
    slot:<N>                     没给 cred 时的兼容写法

红线（唯一不能碰的）：同一份凭据被两台机器同时登录 → AuthKeyDuplicated，号直接废。

CLI：
  python3 slot_lease.py acquire --slot 5 --owner aws1 [--cred acct:xxxx] [--ttl 1800]
  python3 slot_lease.py renew   --slot 5 --owner aws1 [--cred ...]
  python3 slot_lease.py release --slot 5 --owner aws1 [--cred ...]
  python3 slot_lease.py claim   --owner pc --creds pc-bots,acct:aaaa
  python3 slot_lease.py list [--json] / reap
"""
import argparse
import hashlib
import json
import os
import socket
import sqlite3
import sys
import time

DB = os.environ.get("EMBYTG_DB") or "/opt/embytg/pipeline/tg.db"
DEFAULT_TTL = 1800

SCHEMA = """
create table if not exists cred_leases (
    key        text primary key,
    slot       integer,
    owner      text not null,
    host       text not null,
    since      real not null,
    expires    real not null,
    note       text default ''
)
"""


def cred_of(session):
    """用户账号的凭据指纹。"""
    return "acct:" + hashlib.sha256(session.encode("utf-8")).hexdigest()[:12]


def key_for(slot, cred=""):
    return cred or ("slot:%d" % slot)


def conn():
    c = sqlite3.connect(DB, timeout=30)
    c.execute(SCHEMA)
    return c


def reap(c):
    n = c.execute("delete from cred_leases where expires < ?", (time.time(),)).rowcount
    c.commit()
    return n


def acquire(slot, owner, ttl=DEFAULT_TTL, note="", cred=""):
    c = conn()
    reap(c)
    now = time.time()
    key = key_for(slot, cred)
    host = socket.gethostname()
    row = c.execute("select owner, expires from cred_leases where key=?", (key,)).fetchone()
    ok = False
    if row is None:
        c.execute("insert into cred_leases(key, slot, owner, host, since, expires, note) "
                  "values(?,?,?,?,?,?,?)", (key, slot, owner, host, now, now + ttl, note))
        ok = True
    elif row[0] == owner:
        c.execute("update cred_leases set expires=?, host=?, slot=? where key=?",
                  (now + ttl, host, slot, key))
        ok = True
    c.commit()
    row = c.execute("select key, owner, host, since, expires from cred_leases where key=?", (key,)).fetchone()
    c.close()
    return ok, row


def renew(slot, owner, ttl=DEFAULT_TTL, cred=""):
    c = conn()
    key = key_for(slot, cred)
    # 预留（note 以 reserved 开头）的 key 不能被普通续约把有效期缩回 30 分钟，
    # 否则预留窗口一过就失效。续约只延不缩。
    row = c.execute("select note, expires from cred_leases where key=? and owner=?",
                    (key, owner)).fetchone()
    if row and (row[0] or "").startswith("reserved"):
        exp = max(float(row[1] or 0), time.time() + ttl)
    else:
        exp = time.time() + ttl
    n = c.execute("update cred_leases set expires=? where key=? and owner=?",
                  (exp, key, owner)).rowcount
    c.commit()
    c.close()
    return n > 0


def release(slot, owner, cred=""):
    c = conn()
    key = key_for(slot, cred)
    # 预留的 key 不因「跑完一轮释放」而消失 —— slot1 与 teldrive 共用同一个号，
    # 一旦放开，另一台机器的动态 lane 就会拿它登录，同 session 双登录 = 废号。
    row = c.execute("select note from cred_leases where key=? and owner=?",
                    (key, owner)).fetchone()
    if row and (row[0] or "").startswith("reserved"):
        c.close()
        return False
    n = c.execute("delete from cred_leases where key=? and owner=?",
                  (key, owner)).rowcount
    c.commit()
    c.close()
    return n > 0


def claim(owner, creds, ttl=DEFAULT_TTL, note=""):
    """按给定凭据列表，抢第一个空闲的。"""
    for cred in creds:
        slot = 0
        if cred.startswith("slot:"):
            try:
                slot = int(cred.split(":", 1)[1])
            except ValueError:
                slot = 0
        ok, row = acquire(slot, owner, ttl, note, cred)
        if ok:
            return cred, row
    return None, None


def listing():
    c = conn()
    reap(c)
    rows = c.execute("select key, slot, owner, host, since, expires, note "
                     "from cred_leases order by key").fetchall()
    c.close()
    now = time.time()
    return [{"key": r[0], "slot": r[1], "owner": r[2], "host": r[3],
             "since": r[4], "expires": r[5], "ttl_left": int(r[5] - now), "note": r[6]} for r in rows]


def main():
    ap = argparse.ArgumentParser()
    sub = ap.add_subparsers(dest="cmd", required=True)
    for name in ("acquire", "renew", "release"):
        p = sub.add_parser(name)
        p.add_argument("--slot", type=int, required=True)
        p.add_argument("--owner", required=True)
        p.add_argument("--cred", default="")
        if name != "release":
            p.add_argument("--ttl", type=int, default=DEFAULT_TTL)
        if name == "acquire":
            p.add_argument("--note", default="")
    p = sub.add_parser("list")
    p.add_argument("--json", action="store_true")
    sub.add_parser("reap")
    p = sub.add_parser("claim")
    p.add_argument("--owner", required=True)
    p.add_argument("--creds", required=True)
    p.add_argument("--ttl", type=int, default=DEFAULT_TTL)
    p.add_argument("--note", default="")
    a = ap.parse_args()

    if a.cmd == "acquire":
        ok, row = acquire(a.slot, a.owner, a.ttl, a.note, a.cred)
        print(json.dumps({"ok": ok, "key": key_for(a.slot, a.cred), "holder": row}, ensure_ascii=False))
        return 0 if ok else 1
    if a.cmd == "renew":
        print(json.dumps({"ok": renew(a.slot, a.owner, a.ttl, a.cred), "key": key_for(a.slot, a.cred)}))
        return 0
    if a.cmd == "release":
        print(json.dumps({"ok": release(a.slot, a.owner, a.cred), "key": key_for(a.slot, a.cred)}))
        return 0
    if a.cmd == "claim":
        creds = [x.strip() for x in a.creds.split(",") if x.strip()]
        key, row = claim(a.owner, creds, a.ttl, a.note)
        print(json.dumps({"key": key, "holder": row}, ensure_ascii=False))
        return 0 if key else 1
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
            print("  （无租约，所有凭据空闲）")
        for r in rows:
            print("  %-18s slot%-2s %-12s 剩 %5ds  %s"
                  % (r["key"], r["slot"], r["owner"], r["ttl_left"], r["note"]))
    return 0


if __name__ == "__main__":
    sys.exit(main())
