#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""fix_nfo_se.py —— NFO 的 <season>/<episode> 与文件名 SxxEyy 对账 / 修正

## 为什么要有它（2026-12-04 实测）

Emby 的季集位置**以 NFO 为准**（不是路径）。`todb_resolve.py` 把 TODB 的
映射季集写进 NFO，但文件名/目录是源站季集 → 两者矛盾时：

  · `龙之家族：幕后特辑 S03E07 - 720p.nfo` 写的是 `<season>1</season><episode>7</episode>`
    → Emby 把它放进 Season 1，和真正的 S01E06 撞成两条 S1E6；
  · `post_ingest.py` 按文件名的 SxxEyy 去 Emby 找 → 报 `emby_missing`（假缺）；
  · 全库实测 111 集 Emby 季集 ≠ 文件名季集，其中 5 处是**同季同集两条**
    （用户看到重复条目）。

## 口径（不是拍脑袋）

**路径是身份的唯一真源**：台账（tg.db.path/rel）、队列键、去重、NFO 文件名
全部以路径里的 SxxEyy 为准。所以 NFO 只能写路径的季集；TODB 只提供
标题/简介/日期。季集结构本身要不要改（源站季号 vs TODB 季号）归改名工具
（`renumber_todb.py` / `fix_naming.py`，都有 journal+回滚），**不在写 NFO 时
偷偷改身份**。

## 用法

  python3 fix_nfo_se.py --scan                          # 只对账（Emby vs 文件名）
  python3 fix_nfo_se.py --apply --series 316804         # 只修指定 tmdb
  python3 fix_nfo_se.py --apply --all                   # 全库（确认「路径为准」后）
  python3 fix_nfo_se.py --rollback logs/fix_nfo_se_<ts>.json

修完自动对改过的集条目发**叶子 Refresh**（绝不刷 Series，E115），并复核 Emby。
"""
import argparse
import json
import os
import re
import signal
import sys
import time

import emby_scan as E

HERE = os.path.dirname(os.path.abspath(__file__))
LOGS = os.path.join(HERE, "logs")
SE = re.compile(r"S(\d{1,2})E(\d{1,3})", re.I)
TMDB_RE = re.compile(r"\{tmdb=(\d+)\}")


def emby_episodes():
    """[(id, path, series_id, s, e)] —— Emby 现有集条目。"""
    out, start = [], 0
    while True:
        r = E._req("/Items?Recursive=true&IncludeItemTypes=Episode"
                   "&Fields=Path,SeriesId&Limit=1000&StartIndex=%d" % start, timeout=120)
        its = (r or {}).get("Items", [])
        if not its:
            break
        for it in its:
            try:
                out.append((str(it.get("Id")), it.get("Path") or "", str(it.get("SeriesId")),
                            int(it.get("ParentIndexNumber")), int(it.get("IndexNumber"))))
            except (TypeError, ValueError):
                continue
        start += len(its)
        if len(its) < 1000:
            break
    return out


def mismatches(rows):
    bad = []
    for iid, path, sid, s, e in rows:
        m = SE.search(os.path.basename(path))
        if not m:
            continue
        fs, fe = int(m.group(1)), int(m.group(2))
        if (fs, fe) != (s, e):
            bad.append({"id": iid, "path": path, "series_id": sid,
                        "file": [fs, fe], "emby": [s, e]})
    return bad


def _alarm(signum, frame):
    raise TimeoutError("fuse_timeout")


def rewrite_one(path, s, e):
    """把 .nfo 的 season/episode 改成 (s,e)，其余字节不动。返回 (ok, old)。

    path 是 Emby 给的**容器路径**，落盘前必须 to_host_path（2026-12-04 实测：
    直接 open 容器路径 11/11 全 ENOENT）。
    """
    nfo = os.path.splitext(E.to_host_path(path))[0] + ".nfo"
    old = None
    signal.signal(signal.SIGALRM, _alarm)
    signal.alarm(20)
    try:
        with open(nfo, encoding="utf-8") as f:
            raw = f.read()
        ms = re.search(r"<season>\s*(\d+)\s*</season>", raw)
        me = re.search(r"<episode>\s*(\d+)\s*</episode>", raw)
        if not ms or not me:
            return False, "no_se_tags"
        old = [int(ms.group(1)), int(me.group(1))]
        if old == [s, e]:
            return True, old
        new = re.sub(r"<season>\s*\d+\s*</season>", "<season>%d</season>" % s, raw, count=1)
        new = re.sub(r"<episode>\s*\d+\s*</episode>", "<episode>%d</episode>" % e, new, count=1)
        with open(nfo, "w", encoding="utf-8") as f:
            f.write(new)
        return True, old
    except TimeoutError:
        return False, "fuse_timeout"
    except OSError as exc:
        return False, str(exc)[:60]
    finally:
        signal.alarm(0)


def refresh(paths):
    try:
        import post_ingest as P
        return P.refresh_episodes([E.to_container_path(p) for p in paths])
    except Exception as exc:                                     # noqa: BLE001
        return 0, ["refresh_failed:%s" % str(exc)[:60]]


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--scan", action="store_true")
    ap.add_argument("--apply", action="store_true")
    ap.add_argument("--all", action="store_true")
    ap.add_argument("--series", action="append", default=[],
                    help="tmdb 数字 ID，可重复")
    ap.add_argument("--rollback")
    a = ap.parse_args()

    if a.rollback:
        j = json.load(open(a.rollback, encoding="utf-8"))
        n = 0
        for it in j.get("done", []):
            ok, _ = rewrite_one(it["path"], it["old"][0], it["old"][1])
            n += 1 if ok else 0
        hit, errs = refresh([it["path"] for it in j.get("done", [])])
        print("回滚 %d/%d 条，Refresh %d，错误 %s" % (n, len(j.get("done", [])), hit, errs[:3]))
        return 0

    rows = emby_episodes()
    bad = mismatches(rows)
    print("Emby 集 %d / 季集与文件名不一致 %d" % (len(rows), len(bad)))
    if not a.apply:
        by = {}
        for b in bad:
            m = TMDB_RE.search(b["path"])
            k = (m.group(1) if m else "?", os.path.basename(os.path.dirname(b["path"])))
            by[k] = by.get(k, 0) + 1
        for (tm, season), n in sorted(by.items(), key=lambda x: -x[1])[:20]:
            print("  tmdb=%-8s %-12s %3d 集" % (tm, season, n))
        print("（只报告。--apply 需显式 --series/--all）")
        return 0

    want = set(a.series)
    todo = []
    for b in bad:
        if a.all:
            todo.append(b)
            continue
        m = TMDB_RE.search(b["path"])
        if m and m.group(1) in want:
            todo.append(b)
    if not todo:
        print("没有符合范围的条目（给 --series 或 --all）")
        return 1

    ts = time.strftime("%Y%m%d_%H%M%S")
    jp = os.path.join(LOGS, "fix_nfo_se_%s.json" % ts)
    done, skip = [], []
    for b in todo:
        ok, old = rewrite_one(b["path"], b["file"][0], b["file"][1])
        if ok and old != "no_se_tags":
            done.append({"path": b["path"], "id": b["id"], "old": old, "new": b["file"]})
            print("  ✔ %-58s %s → %s" % (os.path.basename(b["path"])[:58], old, b["file"]))
        else:
            skip.append({"path": b["path"], "why": old})
            print("  ✘ %-58s %s" % (os.path.basename(b["path"])[:58], old))
    json.dump({"ts": ts, "done": done, "skip": skip}, open(jp, "w"),
              ensure_ascii=False, indent=1)
    print("NFO 改写 %d 条，跳过 %d 条 → %s" % (len(done), len(skip), jp))

    if done:
        hit, errs = refresh([d["path"] for d in done])
        print("叶子 Refresh %d，错误 %d %s" % (hit, len(errs), errs[:3]))
        time.sleep(4)
        after = mismatches(emby_episodes())
        left = [x for x in after if any(x["path"] == d["path"] for d in done)]
        print("复核：本轮条目仍不一致 %d 条" % len(left))
        for x in left[:10]:
            print("  ! %s emby=S%sE%s file=S%sE%s" % (os.path.basename(x["path"])[:50],
                                                      x["emby"][0], x["emby"][1], x["file"][0], x["file"][1]))
    return 0


if __name__ == "__main__":
    sys.exit(main())
