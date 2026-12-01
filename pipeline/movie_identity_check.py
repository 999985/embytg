#!/usr/bin/python3
"""电影「片名挂错」体检：本地片长 vs TMDB 片长。

为什么单独做
------------
片长对不上有三种成因（2026-12-01 归纳）：
  ① 只转存了一半   → ratio ≈ 0.3–0.6
  ② 两部拼成一部   → ratio ≈ 1.5–2.1
  ③ 片名/ID 张冠李戴 → 内容和 TMDB 完全不是一部片

前两种 movie_runtime_guard 已按「帖子声称片长」抓；第三种它抓不到，
因为帖子本身也是错的名字。《罪恶救赎》就是这样：库里 132 分钟，
帖子说 86 分钟，实际内容是《误杀瞒天记》(Drishyam, 163 分钟)——
抽帧才认出来。这里改用 TMDB 官方 runtime 当基准，把 |误差| > 30%
的都列出来，人工抽帧确认。

用法
  python3 movie_identity_check.py                 # 全量
  python3 movie_identity_check.py --limit 100     # 试跑
输出 logs/movie_identity_suspect.json
"""
import argparse
import json
import os
import sqlite3
import sys
import time
import urllib.request

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
import tgpipe as TP                                        # noqa: E402

DB = os.path.join(HERE, "tg.db")
OUT = os.path.join(HERE, "logs", "movie_identity_suspect.json")
TOL = 0.30


def tmdb_runtime(tid):
    u = "%s/movie/%s?language=zh-CN" % (TP.TMDB_API, tid)
    d = TP.http_json(u, TP.TMDB_TK)
    return (d.get("runtime") or 0), (d.get("title") or ""), ((d.get("release_date") or "")[:4])


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--limit", type=int, default=0)
    a = ap.parse_args()

    con = sqlite3.connect("file:%s?mode=ro" % DB, uri=True, timeout=30)
    rows = con.execute(
        "select rel, tmdb, dur_sec from resource_state "
        "where kind='movie' and coalesce(tmdb,0)>0 and coalesce(dur_sec,0)>0").fetchall()
    con.close()
    if a.limit:
        rows = rows[:a.limit]
    print("待查 %d 部" % len(rows), flush=True)

    cache, suspects = {}, []
    for i, (rel, tid, dur) in enumerate(rows, 1):
        rt, title, year = cache.get(tid) or (0, "", "")
        if tid not in cache:
            try:
                rt, title, year = tmdb_runtime(tid)
                cache[tid] = (rt, title, year)
            except Exception:                              # noqa: BLE001
                cache[tid] = (0, "", "")
            time.sleep(0.12)
        if not rt:
            continue
        local = dur / 60.0
        ratio = local / rt
        if abs(ratio - 1) > TOL:
            suspects.append({"rel": rel, "tmdb": tid, "tmdb_title": title, "tmdb_year": year,
                             "tmdb_min": rt, "local_min": round(local, 1),
                             "ratio": round(ratio, 2),
                             "kind": "偏短" if ratio < 1 else "偏长"})
        if i % 100 == 0:
            print("  … %d/%d  可疑 %d" % (i, len(rows), len(suspects)), flush=True)

    suspects.sort(key=lambda x: abs(x["ratio"] - 1), reverse=True)
    json.dump(suspects, open(OUT, "w", encoding="utf-8"), ensure_ascii=False, indent=1)
    print("== 可疑 %d 部（|误差|>%.0f%%）→ %s ==" % (len(suspects), TOL * 100, OUT), flush=True)
    for s in suspects[:15]:
        print("  %.2f× %-26s 本地 %.0f / TMDB %.0f「%s %s」"
              % (s["ratio"], os.path.basename(s["rel"])[:26], s["local_min"],
                 s["tmdb_min"], s["tmdb_title"][:14], s["tmdb_year"]), flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
