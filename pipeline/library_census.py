#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""library_census.py —— 媒体库体检：画质分布、低于兜底线、假 4K、缺口。

为什么要有（2026-12-04 用户要求「自我发现问题、自己寻找进阶方向」）：
  每天忙修故障，容易忽略「库本身好不好」。这里把库当成产品来量：
  达标率、假 4K、低画质存量、缺口规模 —— 这些才决定私服的上限。

用法：
  python3 library_census.py            # 汇总
  python3 library_census.py --list 20  # 列出待改进项
"""
import argparse
import json
import os
import sqlite3

HERE = os.path.dirname(os.path.abspath(__file__))
TGDB = os.path.join(HERE, "tg.db")
FLOOR = {"2160p": 2.0, "1080p": 0.8, "720p": 0.4, "SD": 0.0}


def tier_of(w, h):
    if (w or 0) >= 3000 or (h or 0) >= 1800:
        return "2160p"
    if (w or 0) >= 1700 or (h or 0) >= 1000:
        return "1080p"
    if (w or 0) >= 1200 or (h or 0) >= 700:
        return "720p"
    return "SD"


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--list", type=int, default=0)
    a = ap.parse_args()

    con = sqlite3.connect("file:%s?mode=ro" % TGDB, uri=True, timeout=30)
    rows = con.execute(
        "select rel, kind, size, width, height, dur_sec, vcodec from resource_state "
        "where size>0 and (rel like '%.mkv' or rel like '%.mp4' or rel like '%.ts' "
        "or rel like '%.mov' or rel like '%.m4v')").fetchall()
    con.close()

    n = len(rows)
    tiers = {}
    below = []
    fake4k = []
    nodur = 0
    for rel, kind, size, w, h, dur, vc in rows:
        t = tier_of(w, h)
        tiers[t] = tiers.get(t, 0) + 1
        if not dur:
            nodur += 1
            continue
        mbps = size * 8 / dur / 1e6
        floor = FLOOR.get(t, 0)
        if mbps < floor:
            item = (rel, t, round(mbps, 2), floor, size / 1e9)
            below.append(item)
            # 标 2160p 但 <2.0Mbps —— 典型插值/假 4K
            if t == "2160p" and mbps < 2.0:
                fake4k.append(item)

    print("  库内视频 %d 条（缺片长数据 %d 条，不参与画质判定）" % (n, nodur))
    print("  画质分布: " + " / ".join("%s %d (%.1f%%)" %
                                (k, v, 100.0 * v / max(1, n - nodur))
                                for k, v in sorted(tiers.items(), key=lambda x: -x[1])))
    print("  低于兜底线: %d 条（%d 条为标 2160p 但 <2.0Mbps）"
          % (len(below), len(fake4k)))
    if below:
        below.sort(key=lambda x: x[2])
        print("  最差 5 条: ")
        for rel, t, mbps, floor, gb in below[:5]:
            print("    %-3s %5.2f/%.1f Mbps  %5.1fG  %s" % (t, mbps, floor, gb, rel[:64]))
    if a.list:
        print("\n  待改进清单（按码率升序，前 %d）:" % a.list)
        for rel, t, mbps, floor, gb in below[:a.list]:
            print("    %s" % rel)
    # 缺口：用 state_key（每集唯一）估计还差多少
    try:
        con = sqlite3.connect("file:%s?mode=ro" % TGDB, uri=True, timeout=30)
        gaps = con.execute("select count(*) from resource_state where stage='missing'").fetchone()[0]
        con.close()
        if gaps:
            print("  台账标记缺失: %d 条" % gaps)
    except Exception:                                          # noqa: BLE001
        pass
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
