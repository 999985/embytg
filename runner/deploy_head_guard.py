#!/usr/bin/env python3
"""deploy_head_guard.py —— 部署前 git 基线守卫（E676 后续 / E677）

为什么有它：2026-12-16 16:11，一次把「16:11 前的旧快照」整包用
runner_deploy.sh --local 覆盖到 /opt/embytg（webapp.py / catalog_v2.py /
web-v2/* / www/v2.html），HEAD 里的 E673 `QG.qual_from_dims`、watchlist、
求片(cat_req) 一起被抹回旧实现（223+/254-），线上 6 集 1080p 又被标成 2160p。
runner_deploy.sh 只做语法校验，不看「待部署内容是否基于当前 HEAD」。

判据（只一条）：目标文件在某个 git 工作树内、且被 HEAD 跟踪时，
待部署文件的每一行都必须仍出现在 HEAD 的文件里（按行多重集比 HEAD blob）。
少任何一行 → 内容是旧基线的（或有意删行），默认拒绝（rc=3）；
确实要删行时显式加 `--allow-head-drop` 或 DEPLOY_ALLOW_HEAD_DROP=1。

非 git 目标 / HEAD 未跟踪该路径 → 直接放行（rc=0）。
"""
import os
import subprocess
import sys
from collections import Counter

MAX_SAMPLES = 6
SAMPLE_WIDTH = 120


def find_repo(path):
    p = subprocess.run(["git", "-C", path, "rev-parse", "--show-toplevel"],
                       capture_output=True, text=True)
    root = p.stdout.strip()
    return root if p.returncode == 0 and root else None


def head_blob(repo, rel):
    p = subprocess.run(["git", "-C", repo, "show", "HEAD:" + rel],
                       capture_output=True, text=True)
    if p.returncode != 0:
        return None
    return p.stdout


def missing_lines(head_text, new_text):
    """HEAD 有、待部署文本缺的行（多重集差）。返回 [(line, count), ...]"""
    missing = Counter(head_text.splitlines()) - Counter(new_text.splitlines())
    return sorted(missing.items())


def main(argv):
    if len(argv) < 3:
        print("用法: deploy_head_guard.py <src> <dest> [--allow-head-drop]", file=sys.stderr)
        return 2
    src, dest = os.path.abspath(argv[1]), os.path.abspath(argv[2])
    allow = ("--allow-head-drop" in argv[3:]) or \
            (os.environ.get("DEPLOY_ALLOW_HEAD_DROP") == "1")
    d = os.path.dirname(dest)
    if not os.path.isdir(d) or not os.path.isfile(src):
        return 0
    repo = find_repo(d)
    if not repo:
        return 0
    rel = os.path.relpath(dest, repo)
    if rel.startswith(".."):
        return 0
    head = head_blob(repo, rel)
    if head is None:
        return 0
    with open(src, encoding="utf-8", errors="replace") as f:
        cur = f.read()
    missing = missing_lines(head, cur)
    n = sum(c for _, c in missing)
    if n == 0:
        return 0
    print("基线守卫：待部署文件比 %s HEAD 少了 %d 行（旧快照覆盖指纹）" % (rel, n),
          file=sys.stderr)
    for line, c in missing[:MAX_SAMPLES]:
        print("    - %s%s" % (line[:SAMPLE_WIDTH], ("  (x%d)" % c) if c > 1 else ""),
              file=sys.stderr)
    if len(missing) > MAX_SAMPLES:
        print("    … 另 %d 种行" % (len(missing) - MAX_SAMPLES), file=sys.stderr)
    if allow:
        print("基线守卫：--allow-head-drop 已显式放行（确认是有意删行，不是旧快照）",
              file=sys.stderr)
        return 0
    print("拒绝部署（目标未动）。先以 HEAD 为基线重做改动；确实要删行加 --allow-head-drop。",
          file=sys.stderr)
    return 3


if __name__ == "__main__":
    sys.exit(main(sys.argv))
