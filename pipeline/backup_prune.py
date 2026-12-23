#!/usr/bin/env python3
"""backup/ 下 tg.db 全量快照保留策略（防磁盘被回滚快照吃满）。

背景：改库/改 UI 的 dev 流程每次在 /opt/embytg/backup/<label>-<ts>/ 留一份
tg.db.before（~300MB+），无保留策略 → 一天 10GB+，两天三次 wake disk_low。
本脚本只动「含 tg.db.before / tg.db 的快照目录」，其它 backup 产物不碰。

策略（三者取并集为保留）：
  1. 最新 KEEP_NEWEST 个（按 mtime）
  2. mtime 在 RECENT_H 小时内的全部
  3. 按前缀（label）各留最新 1 个
  4. 上述之外，若保留集合总大小 > CAP_GB，从最旧的开始删直到 <= CAP_GB（但至少留 KEEP_MIN 个）
"""
import os
import re
import sys
import time
import shutil

BASE = os.environ.get("EMBYTG_BACKUP_DIR", "/opt/embytg/backup")
LOG = os.environ.get("EMBYTG_BACKUP_PRUNE_LOG",
                     "/opt/embytg/pipeline/logs/backup_prune.log")
KEEP_NEWEST = int(os.environ.get("BACKUP_PRUNE_KEEP_NEWEST", "6"))
KEEP_MIN = int(os.environ.get("BACKUP_PRUNE_KEEP_MIN", "3"))
RECENT_H = float(os.environ.get("BACKUP_PRUNE_RECENT_H", "2"))
CAP_GB = float(os.environ.get("BACKUP_PRUNE_CAP_GB", "4.0"))
SNAP_FILES = ("tg.db.before", "tg.db")
APPLY = "--apply" in sys.argv
# 2026-12-23：dev 快照把库放在 <dir>/db/tg.db（子目录），旧逻辑只看顶层 →
# 20 个 dev 快照 6.3GB 全绕过保留策略，disk_low 反复复发。改为递归识别。
# 但含「大媒体文件」的目录跳过（那是 handoff 里的片，不能按快照删）。
MEDIA_EXT = (".mp4", ".mkv", ".ts", ".avi", ".mov")
MEDIA_GUARD_B = 100 * 1024 * 1024


def snap_dirs():
    out = []
    for n in os.listdir(BASE):
        p = os.path.join(BASE, n)
        if not os.path.isdir(p):
            continue
        hit = False
        big_media = False
        sz = 0
        for root, _dirs, files in os.walk(p):
            for f in files:
                fp = os.path.join(root, f)
                try:
                    st = os.stat(fp)
                except OSError:
                    continue
                sz += st.st_size
                if f in SNAP_FILES:
                    hit = True
                if f.lower().endswith(MEDIA_EXT) and st.st_size >= MEDIA_GUARD_B:
                    big_media = True
        if not hit or big_media:
            continue
        out.append({"name": n, "path": p, "mtime": os.path.getmtime(p),
                    "size": sz})
    out.sort(key=lambda x: x["mtime"])
    return out


def main():
    items = snap_dirs()
    now = time.time()
    keep = set()
    keep |= {x["name"] for x in items[-KEEP_NEWEST:]}
    keep |= {x["name"] for x in items if x["mtime"] > now - RECENT_H * 3600}
    bypre = {}
    for x in items:
        # 2026-12-19：原来 rsplit("-2026") —— todb-one-<id>-20261218_132930 去掉时间戳后
        # 还带每次运行都不同的 id（todb-one-157704），"每前缀留 1 个" 退化成全留（6 个=2GB）；
        # tg.db.pre_daily_20261219_040002 没有 "-2026"，前缀=全名也永远不重合。
        pre = re.sub(r"[-_]\d{8}(?:_\d{6})?$", "", x["name"])
        pre = re.sub(r"-\d+$", "", pre)
        if pre not in bypre or x["mtime"] > bypre[pre]["mtime"]:
            bypre[pre] = x
    keep |= {x["name"] for x in bypre.values()}

    kept = [x for x in items if x["name"] in keep]
    rest = [x for x in items if x["name"] not in keep]
    # 前缀各留 1 条可能把 cap 撑破：从「保留集合里最旧的、且不是最新 KEEP_MIN 个」开始让位
    cap = CAP_GB * 2 ** 30
    total = sum(x["size"] for x in kept)
    newest_names = {x["name"] for x in items[-KEEP_MIN:]}
    evict = []
    for x in kept:
        if total <= cap:
            break
        if x["name"] in newest_names:
            continue
        evict.append(x)
        total -= x["size"]
    keep -= {x["name"] for x in evict}
    dele = rest + evict
    dele.sort(key=lambda x: x["mtime"])

    freed = 0
    if APPLY:
        for x in dele:
            try:
                shutil.rmtree(x["path"])
                freed += x["size"]
            except OSError as e:
                print("ERR rm %s: %s" % (x["path"], e), file=sys.stderr)
    msg = "snap=%d keep=%d delete=%d delete_GB=%.2f freed_GB=%.2f cap_GB=%.1f" % (
        len(items), len(keep), len(dele), sum(x["size"] for x in dele) / 2 ** 30,
        freed / 2 ** 30, CAP_GB)
    line = "%s %s%s" % (time.strftime("%F %T"), "APPLY " if APPLY else "DRY ",
                        msg)
    print(line)
    try:
        os.makedirs(os.path.dirname(LOG), exist_ok=True)
        with open(LOG, "a") as f:
            f.write(line + "\n")
    except OSError:
        pass


if __name__ == "__main__":
    main()
