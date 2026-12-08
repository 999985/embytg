#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""产线产出质量体检：最近 N 天新入库的片子，画质与名实是否相符。

体检已经够密了（能不能读/账对不对/数据源活不活），这里换一个轴：
**产线自己产出的东西质量如何**。核心问题：
  · 新入库里「标 2160p 实 1080p」的比例是多少（假 4K 有没有被入库闸挡住）
  · 码率分布（达标线 2160p ≥ 2.0Mbps / 1080p ≥ 0.8Mbps）
  · 有多少条需要事后返工（note 非空）

2026-12-08（E422）修两处：
  1. 码率公式单位错：旧式 `(size*8/1e6)/(dur/60)` 算出来是 **Mbit/分钟**，
     比真实 Mbps 大 60 倍 —— 12-02 上线后 7 天窗口里 47 条低于兜底线
     （含 19 条假 4K）永远显示「0 条」，daily_ops 4.797 据此报「入库闸
     挡住了假 4K」是假绿。改为 size*8/dur/1e6。
  2. 低于线的条目与 logs/quality_fallback.jsonl 对账（复用 daily_ops 的
     classify_bitrate / load_fallback_index / episode_key_of，不造第二套
     口径）：无更高画质源时兜底入库是设计允许的，**有账=兜底、无账=漏网**。
     假 4K（2160p<2.0）与 1080p 低于兜底分开报，漏网才算回归。

用法：
    output_quality.py [--days 7] [--json]
"""
import argparse
import collections
import json
import os
import re
import sqlite3
import sys
import time

sys.path.insert(0, "/opt/embytg/pipeline")
import rename_by_measure as R  # noqa: E402  库内四档命名口径
import daily_ops as D           # noqa: E402  复用码率线与兜底账对账

DB = "/opt/embytg/pipeline/tg.db"
FALLBACK = "/opt/embytg/pipeline/logs/quality_fallback.jsonl"


def mbps(size, dur):
    """体积字节 + 时长秒 → Mbps。取不到返回 0.0（不是 Mbit/分钟）。"""
    try:
        s, d = float(size or 0), float(dur or 0)
    except (TypeError, ValueError):
        return 0.0
    return s * 8 / d / 1e6 if s > 0 and d > 0 else 0.0


def _bucket(rows, fb_index):
    v = D.classify_bitrate(rows, fb_index)
    return {"total": v["total"], "fallback": v["fb_hit"],
            "leak": len(v["leak"]), "suspect": len(v["dur_suspect"]),
            "leak_samples": v["leak"][:6]}


def audit(rows, fb_path=FALLBACK):
    """rows: [(rel, w, h, size, dur, note, vcodec, landed_at), ...]

    返回可 JSON 序列化的统计：名实不符（标 > 实）、假 4K 与低于兜底
    各自的「兜底 / 漏网 / 时长异常」。
    """
    tiers = collections.Counter()
    label_bad = []
    fake_rows, low_rows = [], []
    notes = collections.Counter()
    for rel, w, h, size, dur, note, _vcodec, _landed in rows:
        if not w or not h:
            tiers["未知"] += 1
            continue
        real = R.tier(w, h)
        tiers[real] += 1
        m = re.search(r"- (\d{3,4}p|SD)\.", rel or "")
        claim = m.group(1).lower() if m else ""
        if claim and R.rank(claim) > R.rank(real):
            label_bad.append((rel, claim, real, "%dx%d" % (w, h)))
        if dur and size:
            val = mbps(size, dur)
            floor = D.bitrate_floor(w, h)
            if floor and val < floor:
                rec = dict(rel=rel, size=int(size), dur=float(dur),
                           w=int(w), h=int(h))
                (fake_rows if floor >= 2.0 else low_rows).append(rec)
        if note:
            notes[note.split(":")[0]] += 1
    keys = {D.episode_key_of(x["rel"]) for x in fake_rows + low_rows}
    fb_index = D.load_fallback_index(fb_path, keys)
    return {
        "n": len(rows),
        "tiers": dict(tiers.most_common()),
        "label_mismatch": len(label_bad),
        "label_samples": label_bad[:6],
        "fake4k": _bucket(fake_rows, fb_index),
        "low": _bucket(low_rows, fb_index),
        "notes": dict(notes),
    }


def _print_human(st, days):
    print("  最近 %d 天入库 %d 条" % (days, st["n"]))
    print("  实测画质分布: %s" % st["tiers"])
    print("  名实不符（标 > 实）: %d 条（%.1f%%）"
          % (st["label_mismatch"], 100.0 * st["label_mismatch"] / max(1, st["n"])))
    for x in st["label_samples"]:
        print("   ✗ %-42s 名=%-5s 实=%-5s %s" % (x[0][-42:], x[1], x[2], x[3]))
    f, l = st["fake4k"], st["low"]
    print("  假4K（2160p <2.0Mbps）: %d 条（兜底 %d / 漏网 %d / 时长异常 %d）"
          % (f["total"], f["fallback"], f["leak"], f["suspect"]))
    for x in f["leak_samples"]:
        print("   ✗ %s" % x)
    print("  低于兜底（1080p <0.8 等）: %d 条（兜底 %d / 漏网 %d / 时长异常 %d）"
          % (l["total"], l["fallback"], l["leak"], l["suspect"]))
    for x in l["leak_samples"]:
        print("   ✗ %s" % x)
    if st["notes"]:
        print("  需返工标记: %s" % st["notes"])


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--days", type=int, default=7)
    ap.add_argument("--json", action="store_true")
    a = ap.parse_args()
    since = int(time.time()) - a.days * 86400

    con = sqlite3.connect("file:%s?mode=ro" % DB, uri=True, timeout=30)
    rows = con.execute(
        "select rel, width, height, size, dur_sec, note, vcodec, landed_at "
        "from resource_state where coalesce(landed_at,0) >= ?", (since,)).fetchall()
    con.close()

    if not rows:
        if a.json:
            print(json.dumps({"days": a.days, "n": 0}, ensure_ascii=False))
        else:
            print("最近 %d 天没有新入库" % a.days)
        return 0
    st = audit(rows)
    st["days"] = a.days
    if a.json:
        print(json.dumps(st, ensure_ascii=False))
        return 0
    _print_human(st, a.days)
    return 0


if __name__ == "__main__":
    sys.exit(main())
