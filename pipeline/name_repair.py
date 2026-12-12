#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""name_repair.py —— 后台收尾：把 NFO 的 <title> 写进 Emby Episode Name（E007 直写模式）

为什么需要它（2026-12-12）：
  落盘链路 `gha_next3.py` 只负责落文件和桩 NFO，**不调用** post_ingest /
  nfo_episodes / nfo_name_to_emby，于是每批新片在 Emby 里 Name 停在文件名
  （「某剧 S01E200 - 2160p」），invariant_audit 的 A9 每批必涨、每批报 P1。
  人不可能每 10 分钟手工跑一次，所以这里给它一个确定性消费者。

口径：
  - 作用域 = resource_state 里近 N 小时 landed 的条目的剧目录（默认 24h），
    不扫全库（全库枚举一次 >400s，实测）；
  - 只读 NFO、只写 Emby Name（GET 完整对象→改 Name→POST），不写 NFO、不送扫；
  - 幂等：Name == NFO title 直接 skip；
  - 失败只留痕不抛出（cron 每轮都跑）。

互斥：crontab 用 `flock -n` 包一层，同一时间只有一份。
用法：python3 name_repair.py [--hours 24] [--workers 8] [--quiet]
"""
import argparse
import datetime
import os
import sqlite3
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
os.chdir(HERE)

import nfo_name_to_emby as N   # noqa: E402

DB = "/opt/embytg/pipeline/tg.db"


def recent_series_dirs(hours):
    """近 N 小时落盘的剧目录（容器路径 /mnt/embytg/TV/<库>/<剧目录>）。"""
    cutoff = int(datetime.datetime.now().timestamp()) - hours * 3600
    dirs = set()
    try:
        con = sqlite3.connect(DB, timeout=30)
        try:
            rows = con.execute(
                "select rel from resource_state where landed_at > ? and rel like 'TV/%'",
                (cutoff,)).fetchall()
        finally:
            con.close()
    except Exception as e:                                   # noqa: BLE001
        print("DB FAIL %s: %s" % (type(e).__name__, str(e)[:120]), flush=True)
        return []
    for (rel,) in rows:
        p = (rel or "").split("/")
        if len(p) >= 4:
            dirs.add("/mnt/embytg/" + "/".join(p[:3]))
    return sorted(dirs)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--hours", type=int, default=24)
    ap.add_argument("--workers", type=int, default=8)
    ap.add_argument("--quiet", action="store_true")
    a = ap.parse_args()

    stamp = datetime.datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    dirs = recent_series_dirs(a.hours)
    if not dirs:
        if not a.quiet:
            print("%s 近 %dh 无落盘，跳过" % (stamp, a.hours), flush=True)
        return 0
    try:
        N.run(apply=True, lib=None, workers=a.workers, series_dirs=dirs)
    except Exception as e:                                   # noqa: BLE001
        print("%s FAIL %s: %s" % (stamp, type(e).__name__, str(e)[:200]), flush=True)
        return 1
    print("%s done dirs=%d" % (stamp, len(dirs)), flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
