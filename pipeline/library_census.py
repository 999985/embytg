#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""library_census.py —— 媒体库体检：画质分布、低于兜底线、假 4K、缺口。

为什么要有（2026-12-04 用户要求「自我发现问题、自己寻找进阶方向」）：
  每天忙修故障，容易忽略「库本身好不好」。这里把库当成产品来量：
  达标率、假 4K、低画质存量、缺口规模 —— 这些才决定私服的上限。

用法：
  python3 library_census.py            # 汇总
  python3 library_census.py --list 20  # 列出待改进项
  python3 library_census.py --write-lowq            # 重写 .lowq_library.json（每小时，queue 前置）
  python3 library_census.py --check-lowq            # 只校验清单新鲜度/漂移（daily_ops 用，rc=1 即红）

.lowq_library.json（E389）
  2026-12-04 生成过一次之后再没人写：12-06 实测库内 1031 集低于兜底线，清单里只有
  740 条 → 291 集（28%）对 gap_report / stage_report / repair_lowq / probe_lowq_sources
  根本不存在。清单是「低码率真源」的投影，必须由台账定量重算，不能是快照。
"""
import argparse
import json
import os
import re
import sqlite3
import sys
import time

HERE = os.path.dirname(os.path.abspath(__file__))
TGDB = os.path.join(HERE, "tg.db")
LOWQ = os.path.join(HERE, ".lowq_library.json")
# E592：达标线只认 quality_gate.STOCK_MIN_MBPS；SD 无政策线 → `or 0.0` 保持「不计入达标率」。
LOWQ_FRESH_H = float(os.environ.get("LOWQ_FRESH_H", "26"))
LOWQ_MAX_DRIFT = float(os.environ.get("LOWQ_MAX_DRIFT", "0.01"))

if HERE not in sys.path:
    sys.path.insert(0, HERE)
import quality_gate as QG


def tier_of(w, h):
    """四档粗表（1440p 折成 1080p，属往低报）。

    E556：判档委托唯一口径 `quality_gate.tier_canon` —— 手抄的 `w>=1700` 会把
    1728x720 当 1080p（below_floor 会拿 1080p 地板去洗 720p 片），竖屏
    1080x1920 会因没换边当 2160p。
    """
    t = QG.tier_canon(w or 0, h or 0)
    return "SD" if t == "sd" else ("1080p" if t == "1440p" else t)


def _rows(con=None):
    own = con is None
    if own:
        con = sqlite3.connect("file:%s?mode=ro" % TGDB, uri=True, timeout=30)
    try:
        return con.execute(
            "select rel, kind, size, width, height, dur_sec, vcodec from resource_state "
            "where size>0 and (rel like '%.mkv' or rel like '%.mp4' or rel like '%.ts' "
            "or rel like '%.mov' or rel like '%.m4v')").fetchall()
    finally:
        if own:
            con.close()


def below_floor_items(rows):
    """当前低于兜底线的**剧集**，与 .lowq_library.json 同构（series/season/ep/rel/mbps）。

    电影不进这份清单：消费方（build_three_queues._feed_lowq）按 (剧,季,集) 匹配，
    电影没有这三个键，混进来只会变成每轮白搜。电影侧走 fake4k_queue。
    """
    out = []
    for r in rows:
        rel, kind, size, w, h, dur = r[0], r[1], r[2], r[3], r[4], r[5]
        if (kind or "") != "episode":
            continue
        t = tier_of(w, h)
        floor = QG.STOCK_MIN_MBPS.get(t) or 0.0
        if not dur or not floor:
            continue
        mbps = (size or 0) * 8 / float(dur) / 1e6
        if mbps >= floor:
            continue
        m = re.search(r"/([^/]+)/Season\s*(\d+)/", rel or "")
        e = re.search(r"S(\d+)E(\d+)", (rel or "").split("/")[-1])
        if not (m and e):
            continue
        out.append({"series": m.group(1).split(" (")[0], "season": int(m.group(2)),
                    "ep": int(e.group(2)), "rel": rel, "mbps": round(mbps, 2)})
    out.sort(key=lambda x: (x["mbps"], x["rel"]))
    return out


def write_lowq(path=LOWQ, items=None):
    if items is None:
        items = below_floor_items(_rows())
    os.makedirs(os.path.dirname(path), exist_ok=True)
    tmp = "%s.tmp.%d" % (path, os.getpid())
    with open(tmp, "w", encoding="utf-8") as fh:
        json.dump(items, fh, ensure_ascii=False)
        fh.write("\n")
    os.replace(tmp, path)          # 原子替换：消费方永远读不到半份清单
    return len(items)


def check_lowq(path=LOWQ):
    try:
        with open(path, encoding="utf-8") as fh:
            items = json.load(fh)
        age_h = (time.time() - os.path.getmtime(path)) / 3600.0
    except Exception as e:                                     # noqa: BLE001
        print("清单缺失/不可读：%s" % str(e)[:80])
        return 1
    fresh = below_floor_items(_rows())
    have = {x.get("rel") for x in items if isinstance(x, dict)}
    miss = {x["rel"] for x in fresh} - have
    dead = have - {x["rel"] for x in fresh}
    allowed = max(5, int(len(fresh) * LOWQ_MAX_DRIFT))
    ok = age_h <= LOWQ_FRESH_H and len(miss) <= allowed
    print("清单 %d 条 / 台账实算 %d 条 / 漏 %d 条 / 已换掉未清 %d 条 / 清单 %.1fh 前"
          % (len(items), len(fresh), len(miss), len(dead), age_h))
    return 0 if ok else 1


def fake4k_floor():
    """假 4K 码率线（Mbps）：只认 quality_gate.STOCK_MIN_MBPS（E639）。

    以前这里字面写 2.0，值刚好等于表里的 2160p 线，所以看着没错；但表一动
    （E248 抬到 3.0 那次）本文件就会静默漂移 —— 同一个文件两把尺子（M57）。
    """
    return float(QG.STOCK_MIN_MBPS["2160p"])


def summarize(rows):
    """按台账行汇总（纯函数，供 main 与回归共用）：tiers, below, fake4k, nodur。"""
    tiers, below, fake4k = {}, [], []
    nodur = 0
    for rel, kind, size, w, h, dur, vc in rows:
        t = tier_of(w, h)
        tiers[t] = tiers.get(t, 0) + 1
        if not dur:
            nodur += 1
            continue
        mbps = size * 8 / dur / 1e6
        floor = QG.STOCK_MIN_MBPS.get(t) or 0
        if mbps < floor:
            item = (rel, t, round(mbps, 2), floor, size / 1e9)
            below.append(item)
            # 标 2160p 但低于 2160p 兜底线 —— 典型插值/假 4K
            if t == "2160p" and mbps < fake4k_floor():
                fake4k.append(item)
    return tiers, below, fake4k, nodur


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--list", type=int, default=0)
    ap.add_argument("--write-lowq", nargs="?", const=LOWQ, default=None,
                    metavar="PATH", help="按台账重写低码率剧集清单（默认 %s）" % LOWQ)
    ap.add_argument("--check-lowq", action="store_true",
                    help="校验清单新鲜度与漂移（rc=1 表示过期/漏项）")
    a = ap.parse_args()

    if a.check_lowq:
        return check_lowq()
    if a.write_lowq:
        n = write_lowq(a.write_lowq)
        print("  低码率清单已重写：%d 条 → %s" % (n, a.write_lowq))
        return 0

    rows = _rows()
    n = len(rows)
    tiers, below, fake4k, nodur = summarize(rows)

    print("  库内视频 %d 条（缺片长数据 %d 条，不参与画质判定）" % (n, nodur))
    print("  画质分布: " + " / ".join("%s %d (%.1f%%)" %
                                (k, v, 100.0 * v / max(1, n - nodur))
                                for k, v in sorted(tiers.items(), key=lambda x: -x[1])))
    print("  低于兜底线: %d 条（%d 条为标 2160p 但 <%.1fMbps）"
          % (len(below), len(fake4k), fake4k_floor()))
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
    sys.exit(main())
