#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""upgrade 2000 队筛选：用源缓存（只读，0 请求）把「已确认无更高版本」的条目
短暂冷却，并把「缓存里有更高候选」的条目排到队首，让 upgrade lane 先做有
结果的工作，不再把时间烧在无解的条目上。

2026-12-14（E611）：**本工具只读缓存，判断不接触源站 —— 它无权长期冻结生产。**
05:0x 旧判据（只比档位）一次性把 1029 条 A2 假 4K 写成 `no_higher_quality`
并冷却 **3 天**，upgrade 车道从 06:31 起 A2 零产出、连续 no_job。根因不是那
一次判据错，而是「缓存层判断 → 3 天生产冷却」这条链把一次误判放大成了三天
的产能冻结。现在：本工具的标记只用短冷却（SCREEN_COOL_H，默认 6h）+ 独立
reason `screen_no_cache_candidate`，到期自动重探；**长期判定只由探针路径
（gha_next3.try_upgrade）在真正问过源站之后写**。

用法（在 /opt/embytg/pipeline 下）：
    python3 screen_upgrade_queue.py                 # 只看统计
    python3 screen_upgrade_queue.py --apply         # 标记+重排队列
"""
import argparse
import json
import os
import re
import sqlite3
import sys
import time

HERE = "/opt/embytg/pipeline"
UPGRADE = os.path.join(HERE, ".gha_queue_upgrade.json")
CACHE = os.path.join(HERE, ".src_search_cache.db")
sys.path.insert(0, HERE)
import source_pull as SP  # noqa: E402
import quality_gate as QG  # noqa: E402  E605：档位下限的单一真源
RANK = {"2160p": 4, "1440p": 3, "1080p": 2, "720p": 1, "sd": 0}
# E611：缓存层判断的冷却上限。它不接触源站，所以只能做「本轮先跳过」，
# 不能像探针路径那样记 7 天 —— 一次误判不得冻结三天产能。
SCREEN_COOL_H = float(os.environ.get("SCREEN_COOL_H", "6") or 6)
SCREEN_REASON = "screen_no_cache_candidate"
# 只在这些主要活跃源里比对；死/无 token 源不算「没缓存」。
ACTIVE = [
    "lite.cn2gias.uk", "emby.bangumi.ca", "39.96.113.82-mirror",
    "emos.enic65.eu.org", "aaa.yusen6.ccwu.cc", "ct.cdn.bgp.yt",
    "live.chapanda.sbs", "goemby.entertang.work", "cf.sfcj.org",
]


def norm(s):
    return re.sub(r"[\s\W_]+", "", (s or "")).lower()


def load_cache():
    """只读：库里各剧的集画质分布（resource_state），0 源请求。"""
    db = sqlite3.connect("file:%s?mode=ro" % os.path.join(HERE, "tg.db"), uri=True)
    db.row_factory = sqlite3.Row
    rows = db.execute(
        "select tmdb,width,height from resource_state where kind='episode'").fetchall()
    db.close()
    series_max = {}
    for tmdb, w, h in rows:
        try:
            tmdb = int(tmdb)
        except Exception:  # noqa: BLE001
            continue
        h = int(h or 0)
        r = 4 if h >= 1800 else 3 if h >= 1400 else 2 if h >= 1000 else 1 if h >= 700 else 0
        cur = series_max.get(tmdb, 0)
        if r > cur:
            series_max[tmdb] = r
    return series_max


def classify(item, series_max, floor=None):
    """基于「同剧其他集已入库的更高画质」排序：更可能有源的先做。

    返回 candidate（同剧已有更高画质 → 大概率有更高源，先做）/ no_higher。

    E605（2026-12-14）：**假 4K 永远等不到「更高档位」，它等的是同档位更高码率。**
    旧判据只比 `series_max[tmdb] > cur_rank`，而假 4K 的 `current_quality` 已经是
    2160p（rank=4），series_max 不可能 > 4 → 队列里 766 条假 4K 100% 判成
    no_higher。`--apply` 一跑就给它们打 3 天冷却并踢到队尾，等于把**最便宜、缓存里
    真有 16Mbps 候选的那批**先冻住（实测抽查 95 条：45 条缓存里已有 ≥2.0Mbps 候选）。
    现在：标签已是 2160p 但码率低于档位下限（quality_gate.STOCK_MIN_MBPS 单一真源）
    → 同档位内的更高码率就是它的候选，直接判 candidate。
    """
    cur_rank = RANK.get(str(item.get("current_quality") or "").lower(), -1)
    tmdb = int(item.get("tmdb") or 0)
    _q = str(item.get("current_quality") or "").strip().lower()
    try:
        _mbps = float(item.get("mbps") or 0)
    except (TypeError, ValueError):
        _mbps = 0.0
    _floor = floor if floor is not None else QG.STOCK_MIN_MBPS.get(_q, 0)
    if _q == "2160p" and _mbps > 0 and _floor and _mbps < _floor:
        return "candidate"
    if series_max.get(tmdb, 0) > cur_rank:
        return "candidate"
    return "no_higher"


def mark_no_higher(items):
    """缓存层「暂无更高候选」→ 短冷却（SCREEN_COOL_H），返回标记条数。

    E611：唯一实现。原来这段写在 main() 里 days=3 + reason=no_higher_quality，
    与探针路径共用同一个 reason，事后无法区分「真问过源站没有」与「缓存里没看到」，
    也没法只清掉误判的那批。现在两个维度都分开：
      · reason = screen_no_cache_candidate（只可能来自本工具）
      · 冷却 6h 上限，到期自动重探，误判最长只损失半天
    """
    import gha_next3 as G
    n = 0
    for it in items:
        try:
            k = G.upgrade_cool_key(it)
            if not k:
                continue
            G.mark_new_done(k, days=SCREEN_COOL_H / 24.0, reason=SCREEN_REASON)
            n += 1
        except Exception as e:  # noqa: BLE001
            print("  mark fail", it.get("series"), it.get("ep"), e)
    return n


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--apply", action="store_true")
    a = ap.parse_args()
    q = json.load(open(UPGRADE, encoding="utf-8"))
    items = q["items"]
    series_max = load_cache()
    cand, no_hi = [], []
    for it in items:
        c = classify(it, series_max)
        if c == "candidate":
            cand.append(it)
        else:
            no_hi.append(it)
    print("total=%d candidate(likely)=%d no_higher(unlikely)=%d" % (len(items), len(cand), len(no_hi)))
    if a.apply:
        # 标记 no_higher：只写短冷却 + 独立 reason（E611，见 mark_no_higher 说明）
        marked = mark_no_higher(no_hi)
        print("  marked=%d cool=%.1fh reason=%s" % (marked, SCREEN_COOL_H, SCREEN_REASON))
        # 重排：candidate(likely) 最前，no_higher(unlikely) 最后
        q["items"] = cand + no_hi
        q["note"] = "screened %s candidate_likely=%d no_higher_unlikely=%d" % (
            time.strftime("%F %T"), len(cand), len(no_hi))
        tmp = UPGRADE + ".tmp.%d" % os.getpid()
        json.dump(q, open(tmp, "w", encoding="utf-8"), ensure_ascii=False, indent=1)
        os.replace(tmp, UPGRADE)
        # 重置 upgrade 游标到 0，让下一轮从 candidate 开始
        cur = os.path.join(HERE, ".gha_cursor_upgrade")
        try:
            open(cur, "w").write("0")
        except OSError:
            pass
        print("queue rewritten -> first block candidate=%d" % len(cand))


if __name__ == "__main__":
    main()
