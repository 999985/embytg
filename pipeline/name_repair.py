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

E684（2026-12-17）：cron 每 10 分钟一轮，`nfo_name_to_emby.run()` 每轮把 6 个题材的
  枚举/累计行（12 行）+ admin/结果/done 行共 15 行原样重印；logs/name_repair.log
  11,007 行 / 630 轮，633 轮里 627 轮（99%）`结果` 只有 `same`（一集都没改）。
  现在把本轮 N.run 的输出收进缓冲，解析末尾 `结果: {...}`：
    · 只有 `same`（本轮没有修复、没有失败）→ 只打一行摘要（`全 same：N 集`，
      题材料明细 N 行省略）；稳态 1 行/轮；
    · 出现 ok / 失败 / 其它统计，或结果行解析不出来 → 整段原样重放（不漏信息，
      解析失败按最保守方向）；
    · 抛异常 → 已产生的缓冲输出照打 + FAIL 行，rc=1（不吞失败）。
  `--print-all` 或 `EMBYTG_NAME_REPAIR_PRINT_ALL=1` 回旧的全量打印（排障用）。

互斥：crontab 用 `flock -n` 包一层，同一时间只有一份。
用法：python3 name_repair.py [--hours 24] [--workers 8] [--quiet] [--print-all]
"""
import argparse
import ast
import contextlib
import datetime
import io
import json
import os
import re
import sqlite3
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
os.chdir(HERE)

import nfo_name_to_emby as N   # noqa: E402

DB = "/opt/embytg/pipeline/tg.db"
PRINT_ALL_ENV = "EMBYTG_NAME_REPAIR_PRINT_ALL"
RESULT_RE = re.compile(r"^结果:\s*(\{.*\})", re.M)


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


def print_all_enabled(cli_flag=False):
    if cli_flag:
        return True
    return (os.environ.get(PRINT_ALL_ENV) or "").strip().lower() in ("1", "true", "yes", "on")


def parse_result(out):
    """N.run 末尾的 `结果: {'same': 471}  耗时 2s` → dict；缺行/坏字面量 → None。"""
    m = RESULT_RE.search(out or "")
    if not m:
        return None
    try:
        d = ast.literal_eval(m.group(1))
    except Exception:                                        # noqa: BLE001
        return None
    return d if isinstance(d, dict) else None


def only_same(res):
    """本轮结果只有 same（没有 ok / 失败 / 其它计数）→ 明细可省。"""
    return bool(res) and set(res.keys()) == {"same"} and isinstance(res.get("same"), int)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--hours", type=int, default=24)
    ap.add_argument("--workers", type=int, default=8)
    ap.add_argument("--quiet", action="store_true")
    ap.add_argument("--print-all", action="store_true",
                    help="每轮整段打印 N.run 输出（旧行为，排障用）")
    a = ap.parse_args()

    stamp = datetime.datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    dirs = recent_series_dirs(a.hours)
    if not dirs:
        if not a.quiet:
            print("%s 近 %dh 无落盘，跳过" % (stamp, a.hours), flush=True)
        return 0

    if print_all_enabled(a.print_all):
        try:
            N.run(apply=True, lib=None, workers=a.workers, series_dirs=dirs)
        except Exception as e:                               # noqa: BLE001
            print("%s FAIL %s: %s" % (stamp, type(e).__name__, str(e)[:200]), flush=True)
            return 1
        print("%s done dirs=%d" % (stamp, len(dirs)), flush=True)
        return 0

    buf = io.StringIO()
    try:
        with contextlib.redirect_stdout(buf):
            N.run(apply=True, lib=None, workers=a.workers, series_dirs=dirs)
    except Exception as e:                                   # noqa: BLE001
        out = buf.getvalue()
        if out:
            sys.stdout.write(out if out.endswith("\n") else out + "\n")
        print("%s FAIL %s: %s" % (stamp, type(e).__name__, str(e)[:200]), flush=True)
        return 1

    out = buf.getvalue()
    res = parse_result(out)
    if only_same(res):
        omitted = len([ln for ln in out.splitlines() if ln.strip()]) - 2  # 去掉 admin/结果 两行
        print("%s done dirs=%d 全 same：%s（题材明细 %d 行省略，--print-all 可看）"
              % (stamp, len(dirs), res, max(0, omitted)), flush=True)
    else:
        if out:
            sys.stdout.write(out if out.endswith("\n") else out + "\n")
        print("%s done dirs=%d" % (stamp, len(dirs)), flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
