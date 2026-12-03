#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""client_logship.py —— 客户端把自己的日志**按天压缩上报**给服务端，两端各留 14 天。

用户要求（2026-12-03）：『以后客户端都得上报日志 有问题也及时发现，日志可以保存
最近14天 不然可能太大了 日志要详细』。

设计取舍
--------
* 按天一个包：`<host>/<YYYY-MM-DD>/<name>.gz`。同一天重复上报会覆盖同名文件，
  所以不需要增量协议，服务端拿到的一定是当天最新的完整日志。
* 只传白名单文件（runner 日志、worker 报错、上传日志），不传 media/、不传 session。
* 两端都裁：客户端留 14 天，服务端留 14 天（服务端由 prune 定时器做）。
* 传输：`ssh + cat > file`，不依赖 rsync；失败只记一行，不阻塞上传。

用法（客户端）
  python3 client_logship.py --dest root@132.145.125.171 --port 22323 \
      --key /root/.ssh/oracle_ed25519 --keep-days 14
  python3 client_logship.py --local-only      # 只做本地裁剪，不上报

服务端目录：/opt/embytg/logs/clients/<host>/<date>/
"""
import argparse
import glob
import gzip
import os
import shutil
import socket
import subprocess
import sys
import time

# 白名单：相对 BASE 的 glob。只收「出问题要看」的东西。
PATTERNS = [
    "logs/runner*.log",
    "logs/loop.log",
    "logs/claim.log",
    "logs/claims.err",
    "logs/ensure_lanes.log",
    "logs/worker.err.log",
    "logs/upload*.log",
    "logs/budget_gate.err",
    "work/*/download.log",
    "work/*/upload.log",
    "work/*/next.err",
]

BASE = os.environ.get("EMBYTG_BASE", "/opt/embytg-runner")
SERVER_DIR = "/opt/embytg/logs/clients"


def sh(cmd):
    return subprocess.run(cmd, shell=True, capture_output=True, text=True)


def collect():
    """返回 [(本地绝对路径, 归档内相对名)]，跳过 media 与空文件。"""
    out = []
    for pat in PATTERNS:
        for p in glob.glob(os.path.join(BASE, pat)):
            if not os.path.isfile(p):
                continue
            try:
                if os.path.getsize(p) == 0:
                    continue
            except OSError:
                continue
            rel = os.path.relpath(p, BASE).replace(os.sep, "_")
            out.append((p, rel))
    return out


def ship_one(path, rel, host, day, dest, port, key, dry):
    """单个文件：gzip 后 ssh 写过去。返回 (ok, bytes_sent)。"""
    remote = "%s/%s/%s/%s.gz" % (SERVER_DIR, host, day, rel)
    if dry:
        return True, 0
    data = gzip.compress(open(path, "rb").read(), compresslevel=6)
    ssh = ["ssh", "-o", "BatchMode=yes", "-o", "ConnectTimeout=15",
           "-o", "StrictHostKeyChecking=accept-new"]
    if key:
        ssh += ["-i", key]
    if port:
        ssh += ["-p", str(port)]
    user_host = dest
    cmd = ssh + [user_host, "mkdir -p %s && cat > %s" % (
        os.path.dirname(remote), remote)]
    r = subprocess.run(cmd, input=data, capture_output=True)
    return (r.returncode == 0), len(data)


def prune_local(keep_days):
    """本地日志按天归档文件不留，直接裁「按天目录」；本机只做老文件删除。"""
    cutoff = time.time() - keep_days * 86400
    killed = 0
    for pat in ("logs/*.log.[0-9]*", "logs/archived/*", "work/*/download.log",
                "work/*/upload.log"):
        for p in glob.glob(os.path.join(BASE, pat)):
            try:
                if os.path.getmtime(p) < cutoff:
                    os.remove(p)
                    killed += 1
            except OSError:
                pass
    return killed


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--dest", default=os.environ.get("LOG_SHIP_DEST", ""))
    ap.add_argument("--port", default=os.environ.get("LOG_SHIP_PORT", ""))
    ap.add_argument("--key", default=os.environ.get("LOG_SHIP_KEY", ""))
    ap.add_argument("--keep-days", type=int, default=14)
    ap.add_argument("--host", default=os.environ.get("LOG_SHIP_HOST", ""),
                    help="归档用的节点名（AWS/PC 的 hostname 都叫 localhost，必须显式给）")
    ap.add_argument("--local-only", action="store_true")
    ap.add_argument("--dry", action="store_true")
    a = ap.parse_args()

    host = a.host or socket.gethostname().split(".")[0]
    day = time.strftime("%Y-%m-%d")
    files = collect()

    if a.local_only or not a.dest:
        killed = prune_local(a.keep_days)
        print("  本地裁剪 %d 个过期文件（保留 %d 天），未上报" % (killed, a.keep_days))
        return 0

    total = 0
    ok_n = 0
    for path, rel in files:
        ok, n = ship_one(path, rel, host, day, a.dest, a.port, a.key, a.dry)
        total += n
        ok_n += 1 if ok else 0
        if not ok:
            print("  ✗ %s 上报失败" % rel)
    killed = prune_local(a.keep_days)
    print("  %s: 上报 %d/%d 个文件，%.1f KB；本地裁剪 %d 个"
          % (host, ok_n, len(files), total / 1024.0, killed))
    return 0 if ok_n == len(files) else 1


if __name__ == "__main__":
    sys.exit(main())
