#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""movie_runtime_guard.py —— 电影「片长对不上」的日常校验（不调外部 API）。

为什么需要它（2026-12-01，用户实测结论）：
    有些电影是**上下两部**发的，转存时只进来了一部（小丑2 40/138 分钟、
    空枪 80/160 分钟）。它们能播、能拖进度，到一半直接结束、不报错 ——
    除非拿片长去比，否则永远发现不了。

工作方式：
  · TMDB 片长缓存在 cache/movie_runtime_tmdb.json（由 movie_tmdb_audit --all 生成，
    避免每天对 4000 部重打 API）
  · 每日用「本地 dur_sec」对「缓存片长」比，差 >15% 判残留
  · 只报告不删：残缺片要不要重下是产品决策

用法：
    python3 movie_runtime_guard.py            # 报告
    python3 movie_runtime_guard.py --json out.json
"""
from __future__ import annotations

import argparse
import json
import os
import sqlite3
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
DB = os.path.join(HERE, "tg.db")
CACHE = os.path.join(HERE, "cache", "movie_runtime_tmdb.json")
TOL = 0.15


def load_cache():
    try:
        with open(CACHE, encoding="utf-8") as f:
            return json.load(f)
    except Exception:                                      # noqa: BLE001
        return {}


def scan():
    cache = load_cache()
    if not cache:
        return None, []                  # 没有缓存就跳过（不误报）
    con = sqlite3.connect("file:%s?mode=ro" % DB, uri=True, timeout=20)
    try:
        rows = con.execute(
            "select rel, coalesce(tmdb,0), coalesce(dur_sec,0) from resource_state "
            "where kind='movie' and coalesce(dur_sec,0)>0").fetchall()
    finally:
        con.close()
    bad = []
    for rel, tid, dur in rows:
        want = cache.get(str(tid))
        if not want:
            continue
        local_min, want_min = dur / 60.0, float(want)
        if want_min < 40:                # 短片/花絮不参与
            continue
        diff = abs(local_min - want_min) / want_min
        if diff > TOL:
            bad.append({"rel": rel, "tmdb": tid, "local_min": round(local_min, 1),
                        "tmdb_min": round(want_min, 1), "diff": round(diff * 100, 1)})
    bad.sort(key=lambda x: -x["diff"])
    return len(rows), bad


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--json", default="")
    a = ap.parse_args()
    n, bad = scan()
    if n is None:
        print("  片长缓存不存在，跳过（先跑 movie_tmdb_audit.py --all 生成）")
        return
    print("  校验 %d 部电影，片长对不上 %d 部" % (n, len(bad)))
    for b in bad[:15]:
        print("    ✘ %-40s 本地 %.0f / 应有 %.0f 分钟（差 %.0f%%）"
              % (b["rel"].split("/")[-1][:40], b["local_min"], b["tmdb_min"], b["diff"]))
    if a.json:
        json.dump(bad, open(a.json, "w", encoding="utf-8"), ensure_ascii=False, indent=1)


if __name__ == "__main__":
    main()
