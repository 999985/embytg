#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""client_logship.py —— 客户端日志**增量**上报：一次 SSH、只传变化的文件。

2026-12-04 改版（用户反馈：PC 每 30 分钟上报一次要 8 分钟，太浪费）：
  旧版逐个文件 gzip、**每个文件一条 ssh** —— 647 个文件就是 647 次握手，
  而且每轮重传当天全部日志。8 分钟基本都花在这上面。

新版：
  1. 用 <BASE>/.logship_state.json 记住每个文件的 (mtime, size)，
     只挑变化过的（增量）；
  2. 打成一个 tar.gz，**一条 ssh** 流式送到服务端解包；
  3. 没有变化 → 0 秒退出；
  4. 两端仍各留 14 天。

落盘路径不变：/opt/embytg/logs/clients/<host>/<YYYY-MM-DD>/<原文件名>
（服务端读取见 client_logscan.scan_shipped，兼容旧的 .gz 文件）

用法（与旧版参数兼容）：
  python3 client_logship.py --host pc --dest root@132.145.125.171 --port 22323 \
      --key /root/.ssh/oracle_ed25519 [--keep-days 14] [--force] [--dry]
  python3 client_logship.py --local-only      # 只做本地裁剪
"""
import argparse
import glob
import io
import json
import os
import socket
import subprocess
import sys
import tarfile
import time

BASE = os.environ.get("EMBYTG_BASE", "/opt/embytg-runner")
SERVER_DIR = "/opt/embytg/logs/clients"
# 2026-12-05：AWS 的 BASE 是 _logship_stage（每轮 rm -rf 重建），state 放在
# 里面会被一起删掉 → 每 30 分钟全量重传。允许用 LOG_SHIP_STATE 指到稳定路径。
STATE = os.environ.get("LOG_SHIP_STATE") or os.path.join(BASE, ".logship_state.json")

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


# work/ 下每轮一个目录，一天几百个；只带最近这些轮的日志，否则单日就上千文件。
WORK_RUNS_KEEP = int(os.environ.get("LOG_SHIP_WORK_RUNS", "40"))


def _work_globs():
    """返回 work/ 下最近 WORK_RUNS_KEEP 轮的 run 目录前缀。"""
    runs = sorted((d for d in glob.glob(os.path.join(BASE, "work", "*"))
                   if os.path.isdir(d)), key=os.path.getmtime, reverse=True)
    return runs[:WORK_RUNS_KEEP]


def collect():
    """返回 [(绝对路径, 归档内名字, mtime, size)]，跳过空文件。"""
    out = []
    recent_runs = _work_globs()
    for pat in PATTERNS:
        if pat.startswith("work/"):
            # tail 形如 "*/download.log"（PATTERNS 里带通配符），必须对每个 run
            # 目录再 glob 一次。2026-12-05 之前直接 os.path.join(r, tail)，把
            # "*" 当字面量 → 三个 work 模式一个文件都没收到，AWS 每轮只报
            # 「4 个变化」（全是 runner.log 软链），下载/上传日志从未上报。
            tail = pat.rsplit("/", 1)[-1]      # "work/*/download.log" → "download.log"
            paths = []
            for r in recent_runs:
                paths.extend(glob.glob(os.path.join(r, tail)))
        else:
            paths = glob.glob(os.path.join(BASE, pat))
        for p in paths:
            if not os.path.isfile(p):
                continue
            try:
                st = os.stat(p)
            except OSError:
                continue
            if st.st_size == 0:
                continue
            rel = os.path.relpath(p, BASE).replace(os.sep, "_")
            out.append((p, rel, int(st.st_mtime), st.st_size))
    return out


def load_state():
    try:
        return json.load(open(STATE, encoding="utf-8"))
    except Exception:                                          # noqa: BLE001
        return {}


def prune_local(keep_days):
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


def ship(files, host, day, dest, port, key, dry):
    """一条 ssh，把变化文件打成 tar.gz 流给远端。

    返回 (ok, 字节数, 真正打进包的 rel 列表)。dereference=True 是硬要求：
    AWS 的 logship_stage.sh 把 lane 日志软链成单 BASE 视图，tar 默认把软链
    存成「绝对路径 + 0 字节」，落盘后就是断链 —— 控制面看到「4 个 .gz / 0 行」，
    实际一条 lane 日志都没拿到（2026-12-05 修）。
    """
    if dry:
        return True, 0, []
    buf = io.BytesIO()
    added = []
    with tarfile.open(fileobj=buf, mode="w:gz", compresslevel=6,
                      dereference=True) as tar:
        for path, rel, _m, _s in files:
            try:
                tar.add(path, arcname=rel)
                added.append(rel)
            except OSError:
                # 收集与打包之间文件被轮转/裁剪掉：跳过，不占 state，下一轮重试
                continue
    data = buf.getvalue()

    ssh = ["ssh", "-o", "BatchMode=yes", "-o", "ConnectTimeout=15",
           "-o", "StrictHostKeyChecking=accept-new"]
    if key:
        ssh += ["-i", key]
    if port:
        ssh += ["-p", str(port)]
    remote_dir = "%s/%s/%s" % (SERVER_DIR, host, day)
    cmd = ssh + [dest, "mkdir -p '%s' && tar xzf - -C '%s'" % (remote_dir, remote_dir)]
    r = subprocess.run(cmd, input=data, capture_output=True)
    if r.returncode != 0:
        print("  ✗ 上报失败: %s"
              % (r.stderr or b"").decode("utf-8", "replace").strip()[-200:])
    return r.returncode == 0, len(data), added


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--dest", default=os.environ.get("LOG_SHIP_DEST", ""))
    ap.add_argument("--port", default=os.environ.get("LOG_SHIP_PORT", ""))
    ap.add_argument("--key", default=os.environ.get("LOG_SHIP_KEY", ""))
    ap.add_argument("--keep-days", type=int, default=14)
    ap.add_argument("--host", default=os.environ.get("LOG_SHIP_HOST", ""),
                    help="归档节点名（AWS/PC 的 hostname 都是 localhost，必须显式给）")
    ap.add_argument("--local-only", action="store_true")
    ap.add_argument("--force", action="store_true", help="忽略增量状态，全量重传一次")
    ap.add_argument("--dry", action="store_true")
    a = ap.parse_args()

    host = a.host or socket.gethostname().split(".")[0]
    day = time.strftime("%Y-%m-%d")

    if a.local_only or not a.dest:
        killed = prune_local(a.keep_days)
        print("  本地裁剪 %d 个过期文件（保留 %d 天），未上报" % (killed, a.keep_days))
        return 0

    t0 = time.time()
    state = {} if a.force else load_state()
    all_files = collect()
    todo = []
    for path, rel, mtime, size in all_files:
        st = state.get(rel)
        if not a.force and st and st[0] == mtime and st[1] == size:
            continue
        todo.append((path, rel, mtime, size))

    if not todo:
        killed = prune_local(a.keep_days)
        print("  没有变化，跳过上报（%.1fs，本地裁剪 %d 个）" % (time.time() - t0, killed))
        return 0

    ok, n, added = ship(todo, host, day, a.dest, a.port, a.key, a.dry)
    if ok and not a.dry:
        for _p, rel, mtime, size in todo:
            if rel in added:                 # 没打进去的不记 state，下一轮重试
                state[rel] = [mtime, size, int(time.time())]
        # state 里每条都带 (mtime,size,ts)；按 run 命名的 rel 每天新增几百条，
        # 不裁剪会无限长。超过 keep-days 的条目直接丢，最坏只是重传一次。
        cutoff = time.time() - a.keep_days * 86400
        state = {k: v for k, v in state.items()
                 if not (isinstance(v, list) and len(v) >= 3 and v[2] < cutoff)}
        try:
            tmp = STATE + ".tmp"
            with open(tmp, "w", encoding="utf-8") as f:
                json.dump(state, f)
            os.replace(tmp, STATE)
        except Exception:                                      # noqa: BLE001
            pass

    killed = prune_local(a.keep_days)
    print("  %s: %d 个变化 / 共 %d 个，%.1f KB，用时 %.1fs；本地裁剪 %d 个"
          % (host, len(todo), len(all_files), n / 1024.0, time.time() - t0, killed))
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
