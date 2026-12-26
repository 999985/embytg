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
# 2026-12-26：只扫 /opt/embytg/backup 漏了两处 ad-hoc 快照落点——
# pipeline/backup/ 与 pipeline/backups/（改库脚本 tg.db.pre_<label>_<ts> 单文件 /
# 目录，movie_root_* 目录，每天 5~8 份 × 0.7G = 3.5~5.6G/天，完全无保留策略）。
# 三根统一按同一策略淘汰；EMBYTG_BACKUP_ROOTS 可覆盖（逗号分隔）。
ROOTS = [x.strip() for x in os.environ.get(
    "EMBYTG_BACKUP_ROOTS", "").split(",") if x.strip()]
if not ROOTS:
    ROOTS = [BASE]
    if "EMBYTG_BACKUP_DIR" not in os.environ:
        ROOTS += ["/opt/embytg/pipeline/backup", "/opt/embytg/pipeline/backups"]
# 活文件：runner 的 working snapshot 与任何 *current*/*live* 永不删
LIVE_RE = re.compile(r"(^|[-_.])(current|live)([-_.]|$)")
LOG = os.environ.get("EMBYTG_BACKUP_PRUNE_LOG",
                     "/opt/embytg/pipeline/logs/backup_prune.log")
KEEP_NEWEST = int(os.environ.get("BACKUP_PRUNE_KEEP_NEWEST", "3"))
KEEP_MIN = int(os.environ.get("BACKUP_PRUNE_KEEP_MIN", "2"))
RECENT_H = float(os.environ.get("BACKUP_PRUNE_RECENT_H", "2"))
CAP_GB = float(os.environ.get("BACKUP_PRUNE_CAP_GB", "4.0"))
SNAP_FILES = ("tg.db.before", "tg.db")
APPLY = "--apply" in sys.argv
# 2026-12-23：dev 快照把库放在 <dir>/db/tg.db（子目录），旧逻辑只看顶层 →
# 20 个 dev 快照 6.3GB 全绕过保留策略，disk_low 反复复发。改为递归识别。
# 但含「大媒体文件」的目录跳过（那是 handoff 里的片，不能按快照删）。
MEDIA_EXT = (".mp4", ".mkv", ".ts", ".avi", ".mov")
MEDIA_GUARD_B = 100 * 1024 * 1024


def _dsk(p):
    try:
        st = os.stat(p)
        return st.st_blocks * 512 if st.st_blocks else st.st_size
    except OSError:
        return 0


def snap_dirs(root=None):
    """返回 root 下可淘汰的快照条目（目录 或 单文件 tg.db.*）。"""
    base = root or BASE
    out = []
    if not os.path.isdir(base):
        return out
    for n in sorted(os.listdir(base)):
        p = os.path.join(base, n)
        if os.path.islink(p) or LIVE_RE.search(n):
            continue
        if os.path.isfile(p):
            # 2026-12-26：单文件快照 tg.db.pre_* / tg.db.before_* 以前永远不被看见
            if not n.startswith("tg.db."):
                continue
            out.append({"name": n, "path": p, "mtime": os.path.getmtime(p),
                        "size": _dsk(p), "kind": "file"})
            continue
        if not os.path.isdir(p):
            continue
        hit = False
        big_media = False
        sz = 0
        for r, _dirs, files in os.walk(p):
            for f in files:
                fp = os.path.join(r, f)
                try:
                    st = os.stat(fp)
                except OSError:
                    continue
                sz += st.st_blocks * 512 if st.st_blocks else st.st_size
                if f in SNAP_FILES:
                    hit = True
                if f.lower().endswith(MEDIA_EXT) and st.st_size >= MEDIA_GUARD_B:
                    big_media = True
        if not hit or big_media:
            continue
        out.append({"name": n, "path": p, "mtime": os.path.getmtime(p),
                    "size": sz, "kind": "dir"})
    out.sort(key=lambda x: x["mtime"])
    return out


def _prefix(name):
    pre = re.sub(r"[-_]\d{8}(?:_\d{6})?$", "", name)
    pre = re.sub(r"[-_]\d{10,}$", "", pre)      # epoch 后缀 1798253041
    pre = re.sub(r"-\d+$", "", pre)
    return pre


def plan(items, now):
    keep = set()
    keep |= {x["name"] for x in items[-KEEP_NEWEST:]}
    keep |= {x["name"] for x in items if x["mtime"] > now - RECENT_H * 3600}
    bypre = {}
    for x in items:
        pre = _prefix(x["name"])
        if pre not in bypre or x["mtime"] > bypre[pre]["mtime"]:
            bypre[pre] = x
    keep |= {x["name"] for x in bypre.values()}
    kept = [x for x in items if x["name"] in keep]
    rest = [x for x in items if x["name"] not in keep]
    cap = CAP_GB * 2 ** 30
    total = sum(x["size"] for x in kept)
    newest_names = {x["name"] for x in items[-KEEP_MIN:]}
    evict = []
    for x in sorted(kept, key=lambda y: y["mtime"]):
        if total <= cap:
            break
        if x["name"] in newest_names:
            continue
        evict.append(x)
        total -= x["size"]
    keep -= {x["name"] for x in evict}
    dele = rest + evict
    dele.sort(key=lambda x: x["mtime"])
    return keep, dele


def prune_root(root, now, apply):
    items = snap_dirs(root)
    keep, dele = plan(items, now)
    freed = 0
    if apply:
        for x in dele:
            try:
                if x["kind"] == "dir":
                    shutil.rmtree(x["path"])
                else:
                    os.unlink(x["path"])
                freed += x["size"]
            except OSError as e:
                print("ERR rm %s: %s" % (x["path"], e), file=sys.stderr)
    return items, keep, dele, freed


def main():
    now = time.time()
    lines = []
    tot_items = tot_keep = tot_dele = 0
    tot_del_gb = tot_freed = 0.0
    for root in ROOTS:
        items, keep, dele, freed = prune_root(root, now, APPLY)
        tot_items += len(items)
        tot_keep += len(keep)
        tot_dele += len(dele)
        tot_del_gb += sum(x["size"] for x in dele) / 2 ** 30
        tot_freed += freed / 2 ** 30
        if len(ROOTS) > 1 and (items or dele):
            lines.append("%s %s%s [%s] snap=%d keep=%d delete=%d delete_GB=%.2f freed_GB=%.2f" % (
                time.strftime("%F %T"), "APPLY " if APPLY else "DRY ", "", root,
                len(items), len(keep), len(dele),
                sum(x["size"] for x in dele) / 2 ** 30, freed / 2 ** 30))
    msg = "snap=%d keep=%d delete=%d delete_GB=%.2f freed_GB=%.2f cap_GB=%.1f" % (
        tot_items, tot_keep, tot_dele, tot_del_gb, tot_freed, CAP_GB)
    lines.append("%s %s%s" % (time.strftime("%F %T"), "APPLY " if APPLY else "DRY ", msg))
    for line in lines:
        print(line)
        try:
            os.makedirs(os.path.dirname(LOG), exist_ok=True)
            with open(LOG, "a") as f:
                f.write(line + "\n")
        except OSError:
            pass


if __name__ == "__main__":
    main()
