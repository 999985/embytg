#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""lane_guard.py —— 起 lane 之前的「双 IP 闸」。宁可空转，也不许同一 session 两地登录。

为什么（2026-12-07 用户原话）：
  「注意千万不要双 ip 登录，你已经让我登录太多次了，我不知道如何骂你。」
  到今天为止废掉的号（slot3 12-04、slot5 12-06、slot3/4 的 AWS session）全是同一个原因：
  同一把 session 在两台机器上被使用，Telegram 直接吊销授权。

判据（三道，任何一道不过就拒绝启动）：
  1. 本机 env 里确实有这个 slot 的 session；
  2. 控制面上这个 slot 的租约持有者**不是别的主机**（host 字段）；
  3. 控制面上没有别的 host 持有同一凭据指纹（acct:<fp>）的活租约。

用法（放在 start_lane.sh / systemd ExecStartPre 里）：
  python3 lane_guard.py --slot 4 --host qwenpaw-sbs-prod-5v6v4 [--env PATH]
退出码：0 可以起；3 有冲突（打印原因）。
"""
import argparse
import hashlib
import json
import os
import socket
import sqlite3
import subprocess
import sys
import time

ORACLE_HOST = "132.145.125.171"
ORACLE_PORT = "22323"
ORACLE_KEY = "/root/.ssh/oracle_ed25519"
CTRL_DB = "/opt/embytg/pipeline/tg.db"


def fp(session):
    return hashlib.sha256(session.encode()).hexdigest()[:12]


def read_session(env_path, slot):
    key = "TG_SESSION_STRING" if slot == 1 else "TG_SESSION_STRING_%d" % slot
    try:
        for line in open(env_path, encoding="utf-8", errors="ignore"):
            if line.startswith(key + "="):
                return line.split("=", 1)[1].strip().strip('"').strip("'")
    except OSError:
        return ""
    return ""


def ctrl_leases():
    """读控制面租约表。本机是控制面就直接读，否则 ssh 过去读。"""
    if os.path.exists(CTRL_DB):
        try:
            con = sqlite3.connect("file:%s?mode=ro" % CTRL_DB, uri=True, timeout=15)
            rows = con.execute("select key,slot,owner,host,expires from cred_leases").fetchall()
            con.close()
            return rows
        except Exception:                                      # noqa: BLE001
            return None
    code = ("import sqlite3,json;c=sqlite3.connect('file:%s?mode=ro',uri=True);"
            "print(json.dumps(c.execute('select key,slot,owner,host,expires from cred_leases').fetchall()))"
            % CTRL_DB)
    # ssh 会把 argv 用空格拼成远端命令行，带引号/空格的 python 代码会被拆碎。
    # 用 base64 包一层，远端只看到一串标识符。
    import base64
    b64 = base64.b64encode(code.encode()).decode()
    remote = "/usr/bin/python3 -c \"import base64;exec(base64.b64decode('%s'))\"" % b64
    r = subprocess.run(["ssh", "-p", ORACLE_PORT, "-i", ORACLE_KEY,
                        "-o", "BatchMode=yes", "-o", "ConnectTimeout=10",
                        "root@%s" % ORACLE_HOST, remote],
                       capture_output=True, text=True, timeout=40)
    if r.returncode != 0 or not (r.stdout or "").strip():
        return None
    try:
        return json.loads(r.stdout)
    except Exception:                                          # noqa: BLE001
        return None


def _slot_of_key(key):
    """从租约主键里取槽位号：slot:N 或 slot:N:<owner> 都返回 N。"""
    p = str(key or "").split(":")
    if len(p) > 1 and p[0] == "slot" and p[1].isdigit():
        return int(p[1])
    return None


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--slot", type=int, required=True)
    ap.add_argument("--host", default=socket.gethostname())
    ap.add_argument("--env", default="")
    ap.add_argument("--quiet", action="store_true")
    a = ap.parse_args()

    # 路径选择：独立 BASE（/opt/embytg-runner-N，客户端节点）优先；
    # 没有就退回共享 BASE（/opt/embytg-runner，控制面自己跑的 lane）。
    if a.env:
        env_path = a.env
    else:
        cand = "/opt/embytg-runner-%d/runner.env" % a.slot
        env_path = cand if os.path.exists(cand) else "/opt/embytg-runner/runner.env"
    sess = read_session(env_path, a.slot)
    if not sess:
        print("  [guard] slot%d 在 %s 里没有 session —— 拒绝启动" % (a.slot, env_path))
        return 3
    myfp = fp(sess)
    now = time.time()

    rows = ctrl_leases()
    if rows is None:
        print("  [guard] 读不到控制面租约表（ssh 不通）—— 拒绝启动，宁可空转也不冒险")
        return 3

    me = a.host
    conflicts = []
    for key, slot, owner, host, exp in rows:
        try:
            exp = float(exp or 0)
        except (TypeError, ValueError):
            exp = 0
        if exp < now:
            continue
        # 注意：租约表里的 host 是**控制面自己**的 hostname（acquire 时写的是
        # socket.gethostname()），不是调用方，所以不能用它判归属。
        # 真正能区分机器的是 owner 字段：控制面本机的 lane 写 localhost / pc_upload-*，
        # 客户端节点写自己的 hostname（例如 qwenpaw-sbs-prod-5v6v4）。
        own = str(owner or "")
        mine = (own == "localhost" or own.startswith("pc_upload-")
                or own.startswith("drop-old") or (me and me in own))
        if own and not mine:
            if _slot_of_key(key) == a.slot:
                conflicts.append(("slot 租约被别的主机持有", key, own))
            elif key == "acct:%s" % myfp:
                conflicts.append(("同一凭据的租约被别的主机持有", key, own))

    if conflicts:
        for why, key, host in conflicts:
            print("  [guard] 拒绝启动：%s（%s ← %s）" % (why, key, host))
        return 3

    if not a.quiet:
        print("  [guard] slot%d ok（指纹 %s，本机 %s）" % (a.slot, myfp, me))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
