#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""movie_quality_debt.py —— 电影画质欠账清单（码率口径，不用 <700MB 经验值）。

背景（2026-11-30）：周报里「308 部 <700MB 的电影」是个**尺寸经验值**，
把两类完全不同的东西混在一起：

  · 29 部时长 <55 分钟（短片/动画短片），体积小是正常的
  · 279 部正片但码率低（0.3–1.4 Mbps），这些才需要换片

判据改成和剧集同一套（兜底线 = quality_gate.STOCK_MIN_MBPS 存量线；标准档 = best_pick.STD，
取自 Apple HLS 公开码率表）：

  ok            码率 ≥ 标准档        —— 不动
  substandard   兜底 ≤ 码率 < 标准档  —— 有更好源就洗
  floor_bad     码率 < 兜底线        —— 优先洗
  unknown       缺 size/dur         —— 先探活（ffprobe）再判
  short         正片时长 <55 分钟     —— 体积小属正常，不按码率定罪

2026-12-15（E638）：兜底线原取 best_pick.FLOOR（2160p 3.0 / 1080p 1.5 / 720p 0.6）——
那是**新入库准入线**（best_pick 注释：「只影响新入库的门槛」），拿它判存量会把 389 部
1.5–3.0Mbps 的电影标成「低于兜底线·优先换片」（daily_ops 4.74 报 440），而
lowq_replace_batch 按存量线实算只有 27 部。改回 E592 唯一真源 STOCK_MIN_MBPS。

用法：
    python3 movie_quality_debt.py                 # 只打印汇总
    python3 movie_quality_debt.py --json out.json # 落清单（含每部建议）
    python3 movie_quality_debt.py --limit 20      # 打印最差的 20 部
"""
from __future__ import annotations

import argparse
import json
import os
import sqlite3
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)

import best_pick as BP      # noqa: E402
import quality_gate as QG   # noqa: E402  E638：存量兜底线唯一真源（STOCK_MIN_MBPS）
import tgpipe               # noqa: E402

DB = os.path.join(HERE, "tg.db")
SHORT_SEC = 55 * 60


def _std_of(tier):
    return BP.STD.get(tier.lower(), _floor_of(tier))


def _floor_of(tier):
    """存量「兜底线」—— 只认 quality_gate.STOCK_MIN_MBPS（E592 唯一真源；E638）。

    原来取 best_pick.FLOOR（准入线 3.0/1.5/0.6）判存量，同一批片在 daily_ops 4.74
    是「优先换片 440 部」、在 lowq_replace_batch 是 27 部 —— 两把尺子。
    折叠口径与 daily_ops.bitrate_floor 一致：1440p 折 1080p、sd 折 720p
    （sd 0.4/0.6 之争是 E592 留待拍板的政策项，本轮不悄悄定）。
    """
    t = str(tier or "").lower()
    if t == "1440p":
        t = "1080p"
    return QG.STOCK_MIN_MBPS.get(t, QG.STOCK_MIN_MBPS["720p"])


def classify(size, dur_sec, width, height):
    """返回 (状态, 档位, 码率Mbps)。状态见模块文档。"""
    tier = tgpipe.parse_quality(int(width or 0), int(height or 0), "")
    size = int(size or 0)
    dur = float(dur_sec or 0)
    if not size or not dur:
        return "unknown", tier, 0.0
    if dur < SHORT_SEC:
        return "short", tier, size * 8 / dur / 1e6
    mbps = size * 8 / dur / 1e6
    if mbps < _floor_of(tier):
        return "floor_bad", tier, mbps
    if mbps < _std_of(tier):
        return "substandard", tier, mbps
    return "ok", tier, mbps


def scan():
    con = sqlite3.connect("file:%s?mode=ro" % DB, uri=True, timeout=20)
    try:
        rows = con.execute(
            "select rel, size, dur_sec, width, height, vcodec from resource_state "
            "where kind='movie'").fetchall()
    finally:
        con.close()
    out = []
    for rel, size, dur, w, h, codec in rows:
        st, tier, mbps = classify(size, dur, w, h)
        out.append({"rel": rel, "size": int(size or 0), "dur_sec": float(dur or 0),
                    "tier": tier, "mbps": round(mbps, 3), "state": st,
                    "vcodec": codec or "",
                    "action": {"floor_bad": "优先换片", "substandard": "有更好源再洗",
                               "unknown": "先 ffprobe 探活", "short": "保留（短片）",
                               "ok": "不动"}.get(st, "不动")})
    out.sort(key=lambda x: (x["state"] != "floor_bad", x["mbps"]))
    return out


def dup_groups():
    """同一 tmdb id 存了多份的电影组数（有了 id 才看得见的重复）。

    2026-12-01：认回 tmdb id 之后立刻发现 7 组重复（力王/毒液3/G20/海绵宝宝/
    一击2/空枪/营救夜莺）——「没有 id 就无法判重」不是理论风险，是已经发生的。
    """
    con = sqlite3.connect("file:%s?mode=ro" % DB, uri=True, timeout=20)
    try:
        rows = con.execute(
            "select tmdb, count(*) from resource_state where kind='movie' "
            "and coalesce(tmdb,0)>0 group by tmdb having count(*)>1").fetchall()
        return len(rows), sum(n - 1 for _t, n in rows)
    finally:
        con.close()


def summarize(items):
    import collections
    c = collections.Counter(x["state"] for x in items)
    tot = len(items)
    print("  电影画质欠账（口径：码率档位，非 <700MB）")
    print("  总数 %d" % tot)
    for k, label in (("floor_bad", "低于兜底线 —— 优先换片"),
                     ("substandard", "低于标准档 —— 有更好源再洗"),
                     ("ok", "已达标 —— 不动"),
                     ("short", "短片(<55min) —— 体积小属正常"),
                     ("unknown", "缺时长 —— 需探活")):
        print("    %-30s %5d" % (label, c.get(k, 0)))
    need = c.get("floor_bad", 0) + c.get("substandard", 0)
    print("  需要换片合计: %d 部（其中优先 %d）" % (need, c.get("floor_bad", 0)))
    g, extra = dup_groups()
    print("  重复影片（同 tmdb id 多份）: %d 组 / 多出 %d 个文件" % (g, extra))
    return c


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--json", default="")
    ap.add_argument("--limit", type=int, default=0)
    a = ap.parse_args()
    items = scan()
    summarize(items)
    if a.limit:
        print("  最差的 %d 部：" % a.limit)
        for x in items[:a.limit]:
            print("    %-10s %6.2f Mbps %5.0fMB %-6s %s"
                  % (x["state"], x["mbps"], x["size"] / 1e6, x["tier"], x["rel"][-56:]))
    if a.json:
        with open(a.json, "w", encoding="utf-8") as f:
            json.dump({"generated_at": int(__import__("time").time()),
                       "items": items}, f, ensure_ascii=False, indent=1)
        print("  清单已写入 %s（%d 条）" % (a.json, len(items)))


if __name__ == "__main__":
    main()
