#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""movie_runtime_guard.py —— 电影「片长对不上」的校验（零外部 API，秒级）。

背景（用户 2026-12-01 实测）：
    有些电影是**上下两部**发的。
      · 只转存了一部  → 文件只有一半长（空枪 80/160 分钟、老江湖 49/100）
      · 两部拼在一起  → 文件变成两倍长，而且**播不了**（穿普拉达的女王2 120/56）
    两种都能入库、都能在 Emby 里看到，不看片长永远发现不了。

判据：帖子自己写的时长（scan_raw.dur）vs 本地 dur_sec
    ratio ≈ 2.0  → 拼接（merged）
    ratio ≈ 0.5  → 残缺（partial）
    其它 >15% 偏差 → 可疑

用法：
    python3 movie_runtime_guard.py [--json out.json]
"""
from __future__ import annotations

import argparse
import json
import os
import re
import sqlite3
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
DB = os.path.join(HERE, "tg.db")
MIN_CLAIM_SEC = 2400          # 40 分钟以下的帖子时长不参与（短片/预告）
TOL = 0.15


def claims():
    """title → 帖子声称的时长（秒）。"""
    out = {}
    con = sqlite3.connect("file:%s?mode=ro" % DB, uri=True, timeout=20)
    try:
        for (raw,) in con.execute("select payload from scan_raw limit 60000"):
            try:
                d = json.loads(raw)
            except Exception:                              # noqa: BLE001
                continue
            if (d.get("kind") or "") != "movie":
                continue
            t = (d.get("title") or "").strip()
            dur = float(d.get("dur") or 0)
            if t and dur:
                out.setdefault(t, dur)
    finally:
        con.close()
    return out


def title_of(rel):
    b = os.path.basename(rel)
    m = re.search(r"\((\d{4})\)", b)
    return (b[:m.start()] if m else os.path.splitext(b)[0]).strip()


def scan():
    claim = claims()
    con = sqlite3.connect("file:%s?mode=ro" % DB, uri=True, timeout=20)
    try:
        rows = con.execute(
            "select rel, coalesce(dur_sec,0), coalesce(tmdb,0) from resource_state "
            "where kind='movie' and coalesce(dur_sec,0)>0").fetchall()
    finally:
        con.close()
    out = []
    for rel, dur, tid in rows:
        c = claim.get(title_of(rel))
        if not c or c < MIN_CLAIM_SEC:
            continue
        ratio = dur / c
        if abs(ratio - 1.0) <= TOL:
            continue
        kind = "merged" if 1.7 <= ratio <= 2.3 else ("partial" if 0.4 <= ratio <= 0.6 else "odd")
        out.append({"rel": rel, "tmdb": tid, "kind": kind,
                    "local_min": round(dur / 60, 1), "claim_min": round(c / 60, 1),
                    "ratio": round(ratio, 2)})
    out.sort(key=lambda x: (x["kind"] != "merged", x["kind"] != "partial", abs(x["ratio"] - 1)))
    return len(rows), out


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--json", default="")
    a = ap.parse_args()
    n, bad = scan()
    kinds = {}
    for x in bad:
        kinds[x["kind"]] = kinds.get(x["kind"], 0) + 1
    print("  校验 %d 部（有帖子时长记录的），异常 %d 部：%s"
          % (n, len(bad), kinds or "无"))
    for x in bad[:20]:
        print("    %-8s %-42s 本地 %.0f / 帖子 %.0f 分钟 (×%.2f)"
              % (x["kind"], x["rel"].split("/")[-1][:42],
                 x["local_min"], x["claim_min"], x["ratio"]))
    if a.json:
        json.dump(bad, open(a.json, "w", encoding="utf-8"), ensure_ascii=False, indent=1)
        print("  已写入 %s" % a.json)


if __name__ == "__main__":
    main()
