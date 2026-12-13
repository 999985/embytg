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
import best_pick as BP
import quality_gate as QG

CAP_GB = 30.0
# E562：地板数字唯一真源 = `best_pick.FLOOR`。本模块的 tier 是 int 粗档（1440p 有意
# 折叠成 1080，往低报可接受），所以只派生三档；原先手抄的 3.0/1.5/0.6 会在 FLOOR
# 改值时静默漂移（E248 就改过一次 2.0→3.0）。
FLOOR = {int(k[:-1]): v for k, v in BP.FLOOR.items()
         if k in ("2160p", "1080p", "720p")}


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
    """取一个条目的 (size_gb, width, height, mbps)。剧集取第一集。

    E483（2026-12-11）：原来只取 Height。竖屏素材（1080x1920）的 Height 就是
    长边 1920，判档按 `h>=1800` 直接当 2160p → 地板按 3.0 Mbps 卡，1.2–2.5 Mbps
    的竖屏 1080p 全被判「不过地板」，一条都进不了清单。Width 必须一起取。
    """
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
    w = 0
    for st in m.get("MediaStreams") or []:
        if st.get("Type") == "Video":
            h = int(st.get("Height") or 0)
            w = int(st.get("Width") or 0)
            break
    size = int(m.get("Size") or 0)
    mbps = float(m.get("Bitrate") or 0) / 1e6
    return {"size_gb": size / 1e9, "width": w, "height": h, "mbps": mbps,
            "media_id": m.get("Id"), "container": m.get("Container"),
            "ep_item": target.get("Id"), "ep_name": target.get("Name")}


def tier_of(w, h):
    """画质档位（返回 2160/1080/720/0）。

    E556：判档委托唯一口径 `quality_gate.tier_canon`（竖屏换边 / E535 5:4 带 /
    1080p 的 1800 宽度线都在那里）。本表是**有意折叠 1440p** 的粗档表：
    1440p 折成 1080 属往低报（可接受），但绝不手抄阈值 —— 手抄的 `w>=1700`
    曾把 1728x720 当 1080p，地板从 0.6 抬到 1.5，等于放低画质候选进来。
    本模块 FLOOR 只有三档键，1440p 不落地，避免掉进 `FLOOR.get(t, 99)` 的兜底。
    """
    w, h = int(w or 0), int(h or 0)
    if w == 0 and h > 0:
        # 源没报宽度：不许因换边降档（4K 会被算成 1080p、地板从 3.0 掉到 1.5，
        # 等于给假 4K 开后门）。宽度未知时按高度判 = E479 之前的入库口径。
        w = h
    t = QG.tier_canon(w, h)
    return {"2160p": 2160, "1440p": 1080, "1080p": 1080, "720p": 720}.get(t, 0)


def annotate(p):
    """给探到的条目挂上 tier / pass_floor（纯函数，单测直接喂 dict）。"""
    tier = tier_of(p.get("width") or 0, p["height"])
    p["tier"] = tier
    p["pass_floor"] = p["mbps"] >= FLOOR.get(tier, 99)
    return p


def res_label(p):
    """清单里显示分辨率：竖屏写 `宽x高`（`1920p` 会让人以为它是 4K）。"""
    w, h = int(p.get("width") or 0), int(p.get("height") or 0)
    if w and h and h > w:
        return "%dx%d" % (w, h)
    return "%dp" % h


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
        p.update({"tmdb": t, "name": it.get("Name"), "year": it.get("ProductionYear"),
                  "type": it.get("Type"), "id": it["Id"]})
        annotate(p)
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
        print("  %-30s %9s %6.2f Mbps %6.1f GB  %s"
              % (str(x["name"])[:30], res_label(x), x["mbps"], x["size_gb"], x["type"]))
    print("\n== >30GB 最小 5 ==")
    for x in over[:5]:
        print("  %-30s %9s %6.2f Mbps %6.1f GB  %s"
              % (str(x["name"])[:30], res_label(x), x["mbps"], x["size_gb"], x["type"]))

    if a.json:
        json.dump({"under": under, "over": over}, open(a.json, "w"), ensure_ascii=False, indent=1)
        print("\n清单写入 %s" % a.json)


if __name__ == "__main__":
    main()
