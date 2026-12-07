#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""unpark_burst_parks.py —— 回收「一次目录故障连坐出来的」周级停泊（E410）。

背景
----
`.gha_new_done.json` 里的 `hint_no_episodes` 是「源成功列集但 0 集」的负缓存。
停泊键是 video_id（剧的身份级），所以**一次坏应答连坐的几分钟**（12-02
06:32–06:34 三分钟 711 条）会把这 711 部剧在所有源上冷藏 7 天。E401 只堵住了
「新」的这类判定，历史停泊没人回收：实测 2,375 条仍在 7 天停泊里，2,351 条来自
emos（68% 列集为空的那个源）。

判据
----
全部用本地已存字段，不外呼：同源同 reason 的负记录在 ±300s 内 ≥50 条 →
这批来自目录故障。只动「写时就是周级」的条目，把 next_check 改成 now + U(0, 原剩余)：
**只提前、不推迟**，总量与原计划相同（不额外烧请求），只是把同一分钟写下的
几百条铺开（reason 前缀不变，`parked_pairs` 口径不变，另记 `unpark=burst_recheck`）。

跑法
----
    python3 unpark_burst_parks.py            # 只报（默认）
    python3 unpark_burst_parks.py --apply    # 真改（备份由调用方负责）
    python3 unpark_burst_parks.py --check    # 体检：还有周级集群停泊就 rc=3
"""
import argparse
import json
import os
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)

import gha_next3 as G          # noqa: E402


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--apply", action="store_true")
    ap.add_argument("--check", action="store_true")
    ap.add_argument("--min", type=int, default=None, help="同窗口条数阈值（默认 50）")
    ap.add_argument("--win", type=int, default=None, help="窗口秒（默认 300）")
    a = ap.parse_args()

    r = G.unpark_burst_parks(apply=a.apply, min_n=a.min, win=a.win)
    print("周级停泊 %d 条；其中集群(爆发) %d 条；已在原窗口内重铺 %d 条"
          % (r["parked_week"], r["burst"], r["unparked"]))
    top = sorted(r["sources"].items(), key=lambda x: -x[1])[:5]
    if top:
        print("  来源 top: " + ", ".join("%s=%d" % (k or "?", v) for k, v in top))
    if a.check:
        # 体检口径：还有「≥3 天且属于集群」的停泊 = 回收没做/又长出来了
        left = r["burst"] - r["unparked"]
        if left > 0:
            print("⛔ 仍有 %d 条周级停泊来自同源爆发（跑 --apply 回收）" % left)
            return 3
        print("✔ 无爆发停泊")
    return 0


if __name__ == "__main__":
    sys.exit(main())
