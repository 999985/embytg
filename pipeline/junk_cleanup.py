#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""junk_cleanup.py —— 每日垃圾/过期文件清理（用户 2027-01-01 要求：及时清理，避免造成误会）。

只做「删了不会有损失」的事，且优先复用已有工具（不另造轮子）：

  1. 孤儿侧车（有 .nfo / -poster.jpg 但同名正片已不在）→ 复用
     sweep_orphan_sidecars.py --apply（有爆炸半径闸：>50 个拒绝执行，先落清单）
  2. Emby 幽灵条目（条目在、文件不在）→ 复用 ghost_clean.py --apply（不停容器，API 删）
  3. runner work 目录 >7 天的（日志+中间件，25M 量级）→ 删目录
  4. 客户端日志 >14 天 / 超体积 → 复用 log_prune.py
  5. /tmp 里我们自己的临时产物 >3 天（排除 *.lock/*.sock/*.pid 与含 auth/token/cred 的名字）
  6. 过期 slot/claim 租约 → 复用 claim_reap.py

输出：一行汇总（每条做了多少、释放多少字节），失败项写 stderr 并以非 0 退出（供 cron 日志/告警）。
用法：junk_cleanup.py [--apply]   （不带 --apply 只统计，不删）
"""
import argparse
import glob
import os
import re
import shutil
import subprocess
import sys
import time

PIPE = "/opt/embytg/pipeline"
RUNNER = "/opt/embytg-runner"
WORK = os.path.join(RUNNER, "work")
TMP = "/tmp"
DAY = 86400
APPLY = False
SKIP_TMP = re.compile(r"(lock|sock|pid|auth|token|cred|secret|\.key)", re.I)


def run(cmd, timeout=600):
    try:
        p = subprocess.run(cmd, capture_output=True, text=True, timeout=timeout, cwd=PIPE)
        return p.returncode, (p.stdout or "") + (p.stderr or "")
    except Exception as e:  # noqa: BLE001
        return 99, str(e)


def prune_work(now):
    n = 0
    freed = 0
    for d in glob.glob(os.path.join(WORK, "*")):
        if not os.path.isdir(d):
            continue
        try:
            if now - os.path.getmtime(d) < 7 * DAY:
                continue
        except OSError:
            continue
        size = 0
        for r, _dd, files in os.walk(d):
            for x in files:
                try:
                    size += os.lstat(os.path.join(r, x)).st_size
                except OSError:
                    pass
        if APPLY:
            shutil.rmtree(d, ignore_errors=True)
        n += 1
        freed += size
    return n, freed


def prune_tmp(now):
    n = 0
    freed = 0
    for name in os.listdir(TMP):
        p = os.path.join(TMP, name)
        if SKIP_TMP.search(name):
            continue
        try:
            st = os.lstat(p)
        except OSError:
            continue
        if os.path.isdir(p) or os.path.islink(p):
            continue
        if now - st.st_mtime < 3 * DAY:
            continue
        if APPLY:
            try:
                os.unlink(p)
            except OSError:
                continue
        n += 1
        freed += st.st_size
    return n, freed


def main():
    global APPLY
    ap = argparse.ArgumentParser()
    ap.add_argument("--apply", action="store_true")
    a = ap.parse_args()
    APPLY = a.apply
    now = time.time()
    parts = []
    bad = []

    rc, out = run([sys.executable, "sweep_orphan_sidecars.py"] + (["--apply"] if APPLY else []))
    m = re.search(r"孤儿 (\d+)", out)
    orphan = int(m.group(1)) if m else -1
    if rc == 2:
        bad.append("孤儿侧车 %d 个 > 50 上限，已拒绝自动删（清单见日志）" % orphan)
    elif rc != 0:
        bad.append("sweep_orphan_sidecars rc=%d" % rc)
    parts.append("孤儿侧车 %d 个%s" % (orphan, "（已删）" if APPLY and rc == 0 and orphan > 0 else ""))

    rc, out = run([sys.executable, "ghost_clean.py"] + (["--apply"] if APPLY else []))
    m = re.search(r"待清幽灵 (\d+)", out)
    ghost = int(m.group(1)) if m else -1
    if rc != 0:
        bad.append("ghost_clean rc=%d" % rc)
    parts.append("幽灵条目 %d 个%s" % (ghost, "（已清）" if APPLY and ghost > 0 else ""))

    nw, fw = prune_work(now)
    parts.append("work 目录>7天 %d 个 %.1fM%s" % (nw, fw / 1e6, "（已删）" if APPLY and nw else ""))

    nt, ft = prune_tmp(now)
    parts.append("/tmp 过期>3天 %d 个 %.1fM%s" % (nt, ft / 1e6, "（已删）" if APPLY and nt else ""))

    rc, out = run([sys.executable, "log_prune.py"] + ([] if APPLY else ["--dry"]))
    if rc != 0:
        bad.append("log_prune rc=%d" % rc)
    m = re.search(r"删了? ?(\d+)", out)
    parts.append("客户端日志%s" % (("已清 %s 个" % m.group(1)) if (APPLY and m) else "已过闸"))

    rc, out = run([sys.executable, "claim_reap.py"] + (["--apply"] if APPLY else []))
    if rc != 0:
        bad.append("claim_reap rc=%d" % rc)
    m = re.search(r"已回收 (\d+)", out)
    parts.append("僵尸租约回收 %s" % (m.group(1) if m else "?"))

    print("junk_cleanup apply=%s | %s" % (APPLY, " ; ".join(parts)))
    for b in bad:
        print("  ! " + b, file=sys.stderr)
    return 1 if bad else 0


if __name__ == "__main__":
    sys.exit(main())
