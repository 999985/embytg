#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""chapanda_pick.py —— 从 live.chapanda.sbs 选出要入库的片子（用户 2026-12-10 口径）。

选择规则（用户原话）：
    「选出 30GB 以下最好的影片，如果都是大片就选 30gb 以上最低的」

落地成两条：
  ① size ≤ 30GB  → 候选，按**画质**从高到低排（码率优先，同档看分辨率）
  ② 全部 > 30GB  → 取其中**最小**的那一个
  另外仍然要过本库地板 best_pick.FLOOR（2160p 3.0 / 1080p 1.5 / 720p 0.6 Mbps）。

用法：
    python3 chapanda_pick.py                 # 出清单（不下载）
    python3 chapanda_pick.py --json out.json
    python3 chapanda_pick.py --type Movie    # 只看电影（默认 Movie+Series）
"""
from __future__ import annotations

import argparse
import json
import os
import sqlite3
import sys

sys.path.insert(0, "/opt/embytg/pipeline")
import chapanda as C

CAP_GB = 30.0
FLOOR = {2160: 3.0, 1080: 1.5, 720: 0.6}


def mine_tmdb():
    con = sqlite3.connect("file:/opt/embytg/pipeline/tg.db?mode=ro", uri=True)
    import re
    out = set()
    for (rel,) in con.execute("select rel from resource_state"):
        m = re.search(r"\{tmdb=(\d+)\}", rel or "")
        if m:
            out.add(m.group(1))
    con.close()
    return out


def probe(item):
    """取一个条目的 (size_gb, height, mbps)。剧集取第一集。"""
    kind = item.get("Type")
    target = item
    if kind == "Series":
        eps = C.api("/Shows/%s/Episodes" % item["Id"], UserId=C.UID,
                    Limit="1", Fields="MediaSources") or {}
        arr = eps.get("Items") or []
        if not arr:
            return None
        target = arr[0]
    d = C.api("/Items/%s/PlaybackInfo" % target["Id"], UserId=C.UID)
    m = (d.get("MediaSources") or [None])[0]
    if not m:
        return None
    h = 0
    for st in m.get("MediaStreams") or []:
        if st.get("Type") == "Video":
            h = int(st.get("Height") or 0)
            break
    size = int(m.get("Size") or 0)
    mbps = float(m.get("Bitrate") or 0) / 1e6
    return {"size_gb": size / 1e9, "height": h, "mbps": mbps,
            "media_id": m.get("Id"), "container": m.get("Container"),
            "ep_item": target.get("Id"), "ep_name": target.get("Name")}


def tier_of(h):
    return 2160 if h >= 1800 else (1080 if h >= 1000 else (720 if h >= 700 else 0))


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--json")
    ap.add_argument("--type", default="Movie,Series")
    a = ap.parse_args()

    mine = mine_tmdb()
    kinds = a.type.split(",")
    items = []
    for kind in kinds:
        start = 0
        while True:
            d = C.api("/Users/%s/Items" % C.UID, Recursive="true", IncludeItemTypes=kind,
                      Limit="500", StartIndex=str(start),
                      Fields="ProviderIds,ProductionYear", EnableTotalRecordCount="false")
            batch = d.get("Items") or []
            items += batch
            if len(batch) < 500:
                break
            start += 500

    todo = []
    seen = set()
    for it in items:
        t = str((it.get("ProviderIds") or {}).get("Tmdb") or "")
        if not t or t in mine or t in seen:
            continue
        seen.add(t)
        todo.append(it)

    print("源里 %d 条，本库没有且去重后 %d 条，开始探画质…" % (len(items), len(todo)), flush=True)
    out, failed = [], 0
    for i, it in enumerate(todo, 1):
        try:
            p = probe(it)
        except Exception:
            p = None
        if not p:
            failed += 1
            continue
        t = str((it.get("ProviderIds") or {}).get("Tmdb"))
        tier = tier_of(p["height"])
        p.update({"tmdb": t, "name": it.get("Name"), "year": it.get("ProductionYear"),
                  "type": it.get("Type"), "id": it["Id"], "tier": tier,
                  "pass_floor": p["mbps"] >= FLOOR.get(tier, 99)})
        out.append(p)
        if i % 25 == 0:
            print("  探了 %d/%d" % (i, len(todo)), flush=True)

    good = [x for x in out if x["pass_floor"]]
    under = [x for x in good if x["size_gb"] <= CAP_GB]
    over = [x for x in good if x["size_gb"] > CAP_GB]
    # ① 30GB 以下按画质从高到低
    under.sort(key=lambda x: (-x["mbps"], -x["height"]))
    # ② 30GB 以上按体积从小到大
    over.sort(key=lambda x: x["size_gb"])

    print("\n探完 %d 条（失败 %d）：过地板 %d" % (len(out), failed, len(good)))
    print("  ≤30GB  %d 条  合计 %.1f GB" % (len(under), sum(x["size_gb"] for x in under)))
    print("  >30GB  %d 条  合计 %.1f GB" % (len(over), sum(x["size_gb"] for x in over)))
    print("\n== ≤30GB 画质前 15 ==")
    for x in under[:15]:
        print("  %-30s %4dp %6.2f Mbps %6.1f GB  %s"
              % (str(x["name"])[:30], x["height"], x["mbps"], x["size_gb"], x["type"]))
    print("\n== >30GB 最小 5 ==")
    for x in over[:5]:
        print("  %-30s %4dp %6.2f Mbps %6.1f GB  %s"
              % (str(x["name"])[:30], x["height"], x["mbps"], x["size_gb"], x["type"]))

    if a.json:
        json.dump({"under": under, "over": over}, open(a.json, "w"), ensure_ascii=False, indent=1)
        print("\n清单写入 %s" % a.json)


if __name__ == "__main__":
    main()
