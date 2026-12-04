#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""movie_upgrade.py —— 电影换片的「执行计划」生成器（本阶段只出计划，不动文件）。

为什么先出计划（2026-11-30，E257）：
    换片是一条不可逆链路（删旧行/删 TG 消息）。先把「换哪一部、从哪个源、
    新文件叫什么、旧文件怎么留、跑哪几条命令」全部算成一份可核对的计划，
    人看一眼就能执行，比直接跑脚本安全得多。

计划四要素：
  1. 候选：多源搜索 → 按 E247 比例门槛（1.3x / 1.8x）过滤 → 取最优
  2. 目标路径：沿用旧文件的目录与命名规则，只换画质标签（绝不造 SxxExx）
  3. 旧文件处置：改名 .dup 保留（可在 teldrive 回收站 30 天恢复），不直接删
  4. 命令：下载 / 上传 / 登记 / NFO / 送扫 / 清旧，全部调用既有唯一出口

用法：
    python3 movie_upgrade.py --rel "Movies/其他片/彗星来的那一夜 (2013) - 720p.mp4"
    python3 movie_upgrade.py --floor-bad --limit 20 --json plan.json
"""
from __future__ import annotations

import argparse
import json
import os
import re
import sqlite3
import sys
import time

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)

import best_pick as BP               # noqa: E402
import movie_source_probe as P       # noqa: E402
import tgpipe as TP                  # noqa: E402

DB = os.path.join(HERE, "tg.db")
QUAL_RE = re.compile(r"\s*-\s*(2160p|1080p|720p|SD|4K)", re.I)


def target_path(cur_rel, new_quality, ext):
    """沿用旧文件的目录与片名，只替换画质标签与扩展名。

    电影命名和剧集不同：`Movies/<分类>/<片名> (<年>) - <画质>.<ext>`，
    有些还带一层同名目录。这里只改「 - 画质.扩展名」这一段，别的一律不动。
    """
    d = os.path.dirname(cur_rel)
    base = os.path.basename(cur_rel)
    stem = os.path.splitext(base)[0]
    m = QUAL_RE.search(stem)
    name = (stem[:m.start()] if m else stem).rstrip(" -")
    return os.path.join(d, "%s - %s%s" % (name, new_quality, ext))


def plan_one(rel, sources, sleep=1.0):
    con = sqlite3.connect("file:%s?mode=ro" % DB, uri=True, timeout=20)
    try:
        row = con.execute("select size, dur_sec, tmdb from resource_state where rel=?",
                          (rel,)).fetchone()
    finally:
        con.close()
    if not row:
        return {"rel": rel, "error": "台账里没有这条"}
    size, dur, tmdb = row
    if not size or not dur:
        return {"rel": rel, "error": "缺 size/dur，先 ffprobe 探活"}
    cur_mbps = size * 8 / dur / 1e6

    base = os.path.basename(rel)
    m = re.search(r"\((\d{4})\)", base)
    year = int(m.group(1)) if m else 0
    title = base[:m.start()].strip() if m else os.path.splitext(base)[0]
    title = QUAL_RE.sub("", title).strip()

    cands = []
    for s in sources:
        try:
            cands += P.search_movie(s, title, year)
        except Exception:                                  # noqa: BLE001
            pass
        time.sleep(sleep)
    # 年份错一年很常见（跨年上映），搜不到就放宽一年再试一轮
    if not cands and year:
        for s in sources:
            try:
                cands += [c for c in P.search_movie(s, title, year + 1)
                          if abs((c.get("year") or 0) - year) <= 1]
            except Exception:                              # noqa: BLE001
                pass
            time.sleep(sleep)

    good = [c for c in cands if P.better_than(cur_mbps, c)]
    # 多源轮转：不按「谁先返回」排，按码率排，但同一源最多占 2 个名额，
    # 防止单一源垄断（实测 6 部里 5 部的好拷贝都来自 aaa.yusen6）。
    # 「最好」不等于「最大」：22GB 的 BluRay Remux 只会把带宽和磁盘吃光。
    # 先取「刚好达标」的那一档（≥标准档且 ≤2.2×标准档），没有就取最省的下限，
    # 全都超规格则判人工。
    _std = BP.STD.get("1080p", 4.5)
    _tier_of = lambda c: c.get("tier") or "1080p"
    def _std_of(c):
        t = _tier_of(c)
        return BP.STD.get("sd" if t == "SD" else t.lower(), _std)
    _ok = [c for c in good
           if c["mbps"] >= _std_of(c) and c["mbps"] <= 2.2 * _std_of(c)]
    if _ok:
        good = sorted(_ok, key=lambda c: c["mbps"])       # 达标里挑最省的
    else:
        good.sort(key=lambda c: c["mbps"])                # 没有达标档：从最小的往上挑
    per_src, picked = {}, []
    for c in good:
        k = c.get("source")
        if per_src.get(k, 0) >= 2:
            continue
        per_src[k] = per_src.get(k, 0) + 1
        picked.append(c)

    best = picked[0] if picked else None
    _oversize = bool(best and best.get("size", 0) > 12 * 1024 ** 3)
    if best:
        # 列表接口常缺 Width/Height → 拿详情补，否则 34Mbps 的 1080p 会被命名成 SD
        _src = next((s for s in sources if s.get("label") == best.get("source")), None)
        if _src:
            _d = P.detail_of(_src, best.get("id"))
            if _d.get("width") or _d.get("height"):
                best["tier"] = TP.parse_quality(_d["width"], _d["height"], "")
            if _d.get("container"):
                best["container"] = _d["container"]
    out = {"rel": rel, "title": title, "year": year, "tmdb": tmdb,
           "cur_mbps": round(cur_mbps, 2), "cur_size": size,
           "candidates": len(cands), "better": len(good),
           # 候选明细必须留：只看 pick 的话，"有没有更小的完整版"就看不见了。
           # 2026-12-02 空枪就是卡在这——只知道 best 是 30.8GB 超规格，
           # 不知道另一个候选多大，于是没法判断能否走 ≤12GB 的自动换片。
           "cand_detail": [{"src": c.get("source"), "id": c.get("id"),
                            "gb": round((c.get("size") or 0) / 1e9, 2),
                            "mbps": c.get("mbps"), "tier": c.get("tier")}
                           for c in good[:12]]}
    if not best:
        out["verdict"] = "无更好拷贝"
        return out
    _c = str(best.get("container") or "").strip().lower()
    ext = ("." + _c) if _c in ("mkv", "mp4", "avi", "ts", "m4v", "mov") else os.path.splitext(rel)[1]
    if not ext:
        ext = ".mkv"
    if _oversize:
        out["verdict"] = "候选超规格（>12GB），需人工决定"
        out["pick"] = {"source": best["source"], "id": best["id"], "mbps": best["mbps"],
                       "size": best["size"], "tier": best["tier"], "codec": best["codec"]}
        return out
    out.update({
        "verdict": "建议换",
        "pick": {"source": best["source"], "id": best["id"], "mbps": best["mbps"],
                 "size": best["size"], "tier": best["tier"], "codec": best["codec"]},
        "ratio": round(best["mbps"] / cur_mbps, 2),
        "target": target_path(rel, best["tier"], ext),
        "keep_old_as": rel + ".dup",
        "steps": [
            "下载：%s（源 %s，id %s）" % (best["url"], best["source"], best["id"]),
            "校验：ffprobe 确认容器可读 + 分辨率/码率与计划一致",
            "上传：进存储频道（分片按该号实测吞吐自适应）",
            "登记：register（先删同名旧行再登记，禁止 SQL 改名）",
            "NFO：nfo_gen.write_movie_nfo（tmdb=%s）" % tmdb,
            "送扫：emby_scan.scan_paths([目标])",
            "清旧：drop_old --path <旧文件>（先改名 .dup，可 30 天恢复）",
        ],
    })
    return out


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--rel", default="")
    ap.add_argument("--floor-bad", action="store_true", help="对低于兜底线的电影批量出计划")
    ap.add_argument("--limit", type=int, default=10)
    ap.add_argument("--sleep", type=float, default=0.8)
    ap.add_argument("--json", default="")
    a = ap.parse_args()

    # 2026-12-04：allow_download=False 的源（实测 403"无下载权限"）只能搜、不能拉，
    # 选进计划只会白跑一趟，直接在候选阶段排除。
    srcs = [s for s in P.sources()
            if not s.get("disabled") and s.get("allow_download", True)]
    if a.rel:
        rels = [a.rel]
    elif a.floor_bad:
        con = sqlite3.connect("file:%s?mode=ro" % DB, uri=True, timeout=20)
        rels = [r[0] for r in con.execute(
            "select rel from resource_state where kind='movie' "
            "and coalesce(dur_sec,0)>0 and coalesce(size,0)>0 "
            "order by (size*8.0/dur_sec) asc limit ?", (a.limit,))]
        con.close()
    else:
        ap.error("需要 --rel 或 --floor-bad")

    plans = []
    for rel in rels:
        pl = plan_one(rel, srcs, a.sleep)
        plans.append(pl)
        if pl.get("error"):
            print("  ✘ %s：%s" % (os.path.basename(rel)[:40], pl["error"]))
        elif pl["verdict"] == "无更好拷贝":
            print("  · %-38s %.2fMbps → 无更好拷贝（搜到 %d）"
                  % (pl["title"][:38], pl["cur_mbps"], pl["candidates"]))
        elif pl["verdict"] == "建议换":
            print("  ✔ %-38s %.2f → %.2fMbps (%sx, %.1fGB, %s) → %s"
                  % (pl["title"][:38], pl["cur_mbps"], pl["pick"]["mbps"], pl["ratio"],
                     pl["pick"]["size"] / 1e9, pl["pick"]["source"],
                     os.path.basename(pl["target"])[:24]))
        else:
            print("  △ %-38s %.2f → %.2fMbps %.1fGB —— %s"
                  % (pl["title"][:38], pl["cur_mbps"], pl["pick"]["mbps"],
                     pl["pick"]["size"] / 1e9, pl["verdict"]))

    n_ok = sum(1 for p in plans if p.get("verdict") == "建议换")
    print("  可换 %d / %d" % (n_ok, len(plans)))
    if a.json:
        json.dump({"generated_at": int(time.time()), "items": plans},
                  open(a.json, "w", encoding="utf-8"), ensure_ascii=False, indent=1)
        print("  计划已写入 %s" % a.json)


if __name__ == "__main__":
    main()
