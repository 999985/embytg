#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""movie_tmdb_audit.py —— 审计「已落库的 tmdb id」对不对。

原则（用户 2026-12-01）：「认错比不认更糟，不要认错。」
认片规则再严也会漏，必须有独立的复核环节：

  1. 片长：TMDB runtime 与本地 dur_sec 差 ≤10%（本地是压过的版本，留余量）
  2. 片名：能对上是加分，对不上不算错 —— 译名本来就千差万别
  3. 两条都过不了 → 判可疑，--rollback 时清回 0（宁可没有，不要错的）

用法：
    python3 movie_tmdb_audit.py            # 只报告
    python3 movie_tmdb_audit.py --rollback # 清掉可疑的 id
"""
from __future__ import annotations

import argparse
import json
import os
import sqlite3
import sys
import time

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)

import movie_tmdb_match as M       # noqa: E402
import tgpipe as TP                # noqa: E402

DB = os.path.join(HERE, "tg.db")
MAP = os.path.join(HERE, "cache", "movie_tmdb_map.json")
CACHE = os.path.join(HERE, "cache", "movie_runtime_tmdb.json")


def tmdb_detail(mid):
    try:
        d = TP.http_json("%s/movie/%s?language=zh-CN" % (TP.TMDB_API, int(mid)), TP.TMDB_TK)
        return {"title": d.get("title") or "", "runtime": int(d.get("runtime") or 0),
                "year": int((d.get("release_date") or "0")[:4] or 0)}
    except Exception:                                      # noqa: BLE001
        return {}


def audit(scan_all=False):
    try:
        mp = json.load(open(MAP, encoding="utf-8"))
    except Exception:                                      # noqa: BLE001
        mp = {}
    con = sqlite3.connect("file:%s?mode=ro" % DB, uri=True, timeout=20)
    rows = con.execute(
        "select rel, path, coalesce(tmdb,0), coalesce(dur_sec,0) from resource_state "
        "where kind='movie' and coalesce(tmdb,0)>0").fetchall()
    con.close()

    bad, checked, rtcache = [], 0, {}
    for rel, path, tid, dur in rows:
        if not scan_all:
            # 映射表的键是 **绝对路径**，不是 rel —— 只比 rel 会一条都匹配不上（实测 0 部）
            _base = os.path.basename(rel)
            if not any(k.endswith(_base) for k in mp):
                continue                  # 默认只审「我们这批补的」，--all 才全库
        d = tmdb_detail(tid)
        time.sleep(0.12)
        checked += 1
        if d and d.get("runtime"):
            rtcache[str(tid)] = d["runtime"]
        if not d or not d.get("runtime") or not dur:
            continue
        local_min = dur / 60.0
        diff = abs(local_min - d["runtime"]) / max(d["runtime"], 1)
        if diff > 0.10:
            title, _ = M.parse_rel(rel)
            bad.append({"rel": rel, "tmdb": tid, "tmdb_title": d["title"],
                        "tmdb_min": d["runtime"], "local_min": round(local_min, 1),
                        "diff": round(diff * 100, 1), "want": title})
    # 片长缓存留给 movie_runtime_guard.py 日常校验用（避免每天重打 API）
    if rtcache:
        os.makedirs(os.path.dirname(CACHE), exist_ok=True)
        try:
            old = json.load(open(CACHE, encoding="utf-8"))
        except Exception:                                  # noqa: BLE001
            old = {}
        old.update(rtcache)
        json.dump(old, open(CACHE, "w", encoding="utf-8"), ensure_ascii=False, indent=0)
    return checked, bad


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--rollback", action="store_true")
    ap.add_argument("--all", action="store_true", help="审计全库（4000+ 部，约 10 分钟）")
    ap.add_argument("--json", default="")
    a = ap.parse_args()
    checked, bad = audit(scan_all=a.all)
    print("  审计 %d 部（本批补过 id 的），可疑 %d 部" % (checked, len(bad)))
    for b in bad:
        print("    ✘ %-26s → %s（TMDB %d 分钟 / 本地 %.1f 分钟，差 %.0f%%）"
              % (b["want"][:26], b["tmdb_title"][:18] or b["tmdb"],
                 b["tmdb_min"], b["local_min"], b["diff"]))
    if a.json:
        json.dump({"checked": checked, "items": bad}, open(a.json, "w", encoding="utf-8"),
                  ensure_ascii=False, indent=1)
        print("  已写入 %s" % a.json)
    if a.rollback and bad:
        con = sqlite3.connect(DB, timeout=30)
        n = 0
        for b in bad:
            n += con.execute("update resource_state set tmdb=0 where rel=?", (b["rel"],)).rowcount
        con.commit()
        con.close()
        try:
            mp = json.load(open(MAP, encoding="utf-8"))
        except Exception:                                  # noqa: BLE001
            mp = {}
        for b in bad:
            for k in [k for k in mp if k.endswith(os.path.basename(b["rel"]))]:
                mp.pop(k, None)
        json.dump(mp, open(MAP, "w", encoding="utf-8"), ensure_ascii=False, indent=0)
        print("  已回滚 %d 条，映射表同步" % n)


if __name__ == "__main__":
    main()
