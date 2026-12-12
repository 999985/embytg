#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""name_repair.py —— 后台收尾：把 NFO 的 <title> 写进 Emby Episode Name（E007 直写模式）

为什么需要它（2026-12-12）：
  落盘链路 `gha_next3.py` 只负责落文件和桩 NFO，**不调用** post_ingest /
  nfo_episodes / nfo_name_to_emby，于是每批新片在 Emby 里 Name 停在文件名
  （「某剧 S01E200 - 2160p」），invariant_audit 的 A9 每批必涨、每批报 P1。
  人不可能每 10 分钟手工跑一次，所以这里给它一个确定性消费者。

口径：
  - 只读 NFO、只写 Emby Name（GET 完整对象→改 Name→POST→复核），不写 NFO、不送扫；
  - 幂等：Name == NFO title 的条目直接 skip，正常一轮只需 GET+枚举；
  - 失败只留痕，不抛出（cron 每轮都跑，不需要它把日志刷满）。

互斥：由 crontab 的 `flock -n` 保证同一时间只有一份在跑。
用法：python3 name_repair.py [--workers 8] [--lib 国漫] [--quiet]
"""
import argparse
import datetime
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
os.chdir(os.path.dirname(os.path.abspath(__file__)))

import nfo_name_to_emby as N   # noqa: E402


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--workers", type=int, default=8)
    ap.add_argument("--lib")
    ap.add_argument("--quiet", action="store_true")
    a = ap.parse_args()

    stamp = datetime.datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    try:
        stats = N.run(apply=True, lib=a.lib, workers=a.workers)
    except Exception as e:                                   # noqa: BLE001
        print("%s FAIL %s: %s" % (stamp, type(e).__name__, str(e)[:200]), flush=True)
        return 1
    ok = (stats or {}).get("ok", 0) if isinstance(stats, dict) else 0
    if not a.quiet or ok:
        print("%s ok=%s stats=%s" % (stamp, ok, stats), flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
