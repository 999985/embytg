#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""同档再出现时的「比画质」判据（2026-12-12 用户口径）：
    如果存在，可以对比画质，好的可以替换；以后的定时任务同理，可替换或多版本。

原行为：同集同档的候选一律 skip（"库内已有同画质" / "本管线已有"）。
新行为：**skip 之前先比体积**（同集时长相同，体积比 ≈ 码率比），
        新文件 ≥ 旧文件 × UPGRADE_RATIO 就记一条升级候选，
        交给既有换片链路（movie_upgrade / drop_old + register）执行，
        不在扫描阶段动任何文件 —— 换片是不可逆链路，先出计划再执行（E257）。

为什么不在 dedupe 里直接放行：同名文件 register 是幂等的，
放行后会撞 "已在库(同名)" 而白转发一份字节；要并存必须改名 -HQ，
而改名 + mtime 回拨属于换片执行阶段的事，不该藏在扫描里。
"""
import os
import sys
import json
import time

HERE = os.path.dirname(os.path.abspath(__file__))
LOG_DIR = os.path.join(HERE, "logs")
CAND_LOG = os.path.join(LOG_DIR, "upgrade_candidates.jsonl")

TGPIPE_UPGRADE = os.environ.get("TGPIPE_UPGRADE", "1") == "1"
UPGRADE_RATIO = float(os.environ.get("TGPIPE_UPGRADE_RATIO", "1.3"))


def compare(it, sizes, anchors, qual, tail):
    """返回 (是否候选, 新体积, 旧体积)。旧体积取同 key 的库内最大值。"""
    if not TGPIPE_UPGRADE:
        return False, 0, 0
    try:
        new = int(it.get("size") or 0)
    except (TypeError, ValueError):
        return False, 0, 0
    if new <= 0:
        return False, 0, 0
    old = 0
    for a in anchors or []:
        old = max(old, int(sizes.get((a,) + tuple(tail) + (qual,), 0) or 0))
    if old <= 0:
        return False, new, 0          # 库里没这个东西 → 不是升级，是新增
    return (new >= old * UPGRADE_RATIO), new, old


def record(it, new, old, why):
    """记一条升级候选；同一 key 只记一次（重扫不刷屏）。"""
    try:
        os.makedirs(LOG_DIR, exist_ok=True)
        key = it.get("key") or "%s/%s" % (it.get("ch"), it.get("msg"))
        seen = set()
        if os.path.exists(CAND_LOG):
            with open(CAND_LOG, encoding="utf-8") as f:
                for line in f:
                    try:
                        seen.add(json.loads(line).get("key"))
                    except Exception:
                        pass
        if key in seen:
            return False
        rec = {
            "ts": int(time.time()),
            "key": key,
            "ch": it.get("ch"),
            "msg": it.get("msg"),
            "title": it.get("title"),
            "qual": it.get("qual"),
            "season": it.get("season"),
            "episode": it.get("episode"),
            "new_gb": round(new / 1e9, 3),
            "old_gb": round(old / 1e9, 3),
            "ratio": round(new / old, 2) if old else 0,
            "why": why,
        }
        with open(CAND_LOG, "a", encoding="utf-8") as f:
            f.write(json.dumps(rec, ensure_ascii=False) + "\n")
        return True
    except OSError as e:
        print("# 升级候选记录失败：%s" % str(e)[:80], file=sys.stderr)
        return False
