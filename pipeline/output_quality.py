"""产线产出质量体检：最近 N 天新入库的片子，画质与名实是否相符。

体检已经够密了（能不能读/账对不对/数据源活不活），这里换一个轴：
**产线自己产出的东西质量如何**。核心问题：
  · 新入库里「标 2160p 实 1080p」的比例是多少（假 4K 有没有被入库闸挡住）
  · 码率分布（达标线 2160p ≥ 2.0Mbps / 1080p ≥ 0.8Mbps）
  · 有多少条需要事后返工（note 非空）

用法：output_quality.py [--days 7]
"""
import argparse
import collections
import os
import sqlite3
import sys
import time

sys.path.insert(0, "/opt/embytg/pipeline")
import rename_by_measure as R  # noqa: E402

DB = "/opt/embytg/pipeline/tg.db"


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--days", type=int, default=7)
    a = ap.parse_args()
    since = int(time.time()) - a.days * 86400

    con = sqlite3.connect("file:%s?mode=ro" % DB, uri=True, timeout=30)
    rows = con.execute(
        "select rel, width, height, size, dur_sec, note, vcodec, landed_at "
        "from resource_state where coalesce(landed_at,0) >= ?", (since,)).fetchall()
    con.close()

    n = len(rows)
    if not n:
        print("最近 %d 天没有新入库" % a.days)
        return 0

    tiers = collections.Counter()
    fake4k = []
    bitrate_fail = []
    notes = collections.Counter()
    import re
    for rel, w, h, size, dur, note, vcodec, _ in rows:
        if not w or not h:
            tiers["未知"] += 1
            continue
        real = R.tier(w, h)
        tiers[real] += 1
        m = re.search(r"- (\d{3,4}p|SD)\.", rel)
        claim = m.group(1).lower() if m else ""
        if claim and R.rank(claim) > R.rank(real):
            fake4k.append((rel, claim, real, "%dx%d" % (w, h)))
        if dur:
            mbps = (size * 8 / 1e6) / (dur / 60)
            floor = 2.0 if real == "2160p" else 0.8 if real == "1080p" else 0.0
            if floor and mbps < floor:
                bitrate_fail.append((rel, real, round(mbps, 2), floor))
        if note:
            notes[note.split(":")[0]] += 1

    print("  最近 %d 天入库 %d 条" % (a.days, n))
    print("  实测画质分布: %s" % dict(tiers.most_common()))
    print("  名实不符（标 > 实）: %d 条（%.1f%%）" % (len(fake4k), 100.0 * len(fake4k) / n))
    for x in fake4k[:6]:
        print("   ✗ %-42s 名=%-5s 实=%-5s %s" % (x[0][-42:], x[1], x[2], x[3]))
    print("  低于码率底线: %d 条" % len(bitrate_fail))
    for x in bitrate_fail[:6]:
        print("   · %-42s %s %.2f < %.1f Mbps" % (x[0][-42:], x[1], x[2], x[3]))
    if notes:
        print("  需返工标记: %s" % dict(notes))
    return 0


if __name__ == "__main__":
    sys.exit(main())
