#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""source_meta_lookup.py —— 回源站查条目「原始元数据」（认片用，只读）

与 movie_source_probe.py 的区别：探针只算码率挑画质，本工具要的是身份信息
（Name / OriginalTitle / ProductionYear / RunTimeTicks / ProviderIds / Path / Overview）。

用法：
    python3 source_meta_lookup.py --title "无垢的证人"
    python3 source_meta_lookup.py --title "无垢的证人" --year 2026 --sources emos,lite
    python3 source_meta_lookup.py --year 2026 --near 5426 --tol 90     # 年份枚举 + 时长筛
"""
from __future__ import annotations

import argparse
import json
import os
import sys
import time
import urllib.parse

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)

import movie_source_probe as P  # noqa: E402

FIELDS = ("Path,ProviderIds,OriginalTitle,ProductionYear,RunTimeTicks,MediaSources,"
          "Overview,Genres,Studios,OfficialRating,CommunityRating,PremiereDate,SortName")


def _items_url(base, label, query):
    ip = P._policy_items_path(label)
    if ip:
        uid = ""
        c2, r2 = P._get(base + "/Users/Me", P._SESS[label][1], proxy=P._proxy_for(label))
        if c2 == 200:
            try:
                uid = str(json.loads(r2).get("Id") or "")
            except Exception:  # noqa: BLE001
                uid = ""
        if uid:
            return base + ip.replace("{uid}", uid) + "?" + query
    return base + "/Items?" + query


def _rows(src, query):
    lab = src.get("label") or "?"
    s = P._login(src)
    if not s:
        return None, P.SRC_STATUS.get(lab, "登录失败")
    base, tok = s
    code, raw = P._get(_items_url(base, lab, query), tok, proxy=P._proxy_for(lab))
    if code != 200:
        return None, "HTTP %s" % code
    try:
        items = json.loads(raw).get("Items") or []
    except Exception:  # noqa: BLE001
        return None, "bad json"
    out = []
    for it in items:
        ms = (it.get("MediaSources") or [{}])[0]
        ticks = int(it.get("RunTimeTicks") or ms.get("RunTimeTicks") or 0)
        pid = it.get("ProviderIds") or {}
        out.append({
            "source": lab, "id": it.get("Id"), "name": it.get("Name"),
            "original_title": it.get("OriginalTitle") or "",
            "year": int(it.get("ProductionYear") or 0),
            "premiere": (it.get("PremiereDate") or "")[:10],
            "runtime_sec": round(ticks / 1e7, 1) if ticks else 0,
            "tmdb": pid.get("Tmdb") or "", "imdb": pid.get("Imdb") or "",
            "tvdb": pid.get("Tvdb") or "", "path": it.get("Path") or "",
            "genres": it.get("Genres") or [], "overview": (it.get("Overview") or "")[:300],
        })
    return out, "ok"


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--title", default="")
    ap.add_argument("--year", type=int, default=0)
    ap.add_argument("--near", type=float, default=0, help="目标时长秒；配合 --year 枚举")
    ap.add_argument("--tol", type=float, default=120)
    ap.add_argument("--sources", default="", help="逗号分隔 label 子串过滤")
    ap.add_argument("--sleep", type=float, default=1.6)
    ap.add_argument("--json", default="")
    a = ap.parse_args()

    srcs = [s for s in P.sources() if not s.get("disabled")]
    if a.sources:
        want = [x.strip() for x in a.sources.split(",") if x.strip()]
        srcs = [s for s in srcs if any(w in (s.get("label") or "") for w in want)]

    if a.title:
        q = urllib.parse.urlencode({
            "SearchTerm": a.title, "IncludeItemTypes": "Movie", "Recursive": "true",
            "Fields": FIELDS, "Limit": "50",
        })
    else:
        q = urllib.parse.urlencode({
            "IncludeItemTypes": "Movie", "Recursive": "true", "Years": str(a.year),
            "Fields": FIELDS, "Limit": "2000",
        })

    allrows, health = [], {}
    for s in srcs:
        lab = s.get("label") or "?"
        try:
            rows, st = _rows(s, q)
        except Exception as e:  # noqa: BLE001
            rows, st = None, str(e)[:80]
        health[lab] = st
        if rows is not None:
            if a.near:
                rows = [r for r in rows if r["runtime_sec"]
                        and abs(r["runtime_sec"] - a.near) <= a.tol]
            allrows += rows
            print("[%s] %s  命中 %d" % (lab, st, len(rows)), file=sys.stderr)
        else:
            print("[%s] %s" % (lab, st), file=sys.stderr)
        time.sleep(a.sleep)

    print(json.dumps({"query": {"title": a.title, "year": a.year, "near": a.near},
                      "health": health, "rows": allrows}, ensure_ascii=False, indent=1))
    if a.json:
        json.dump({"health": health, "rows": allrows}, open(a.json, "w", encoding="utf-8"),
                  ensure_ascii=False, indent=1)


if __name__ == "__main__":
    main()
