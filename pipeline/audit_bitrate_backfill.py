#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""audit_bitrate_backfill.py —— 把「低于码率线但没人记账」的已入库剧集补成兜底账。

为什么需要
----------
设计上允许「没有更高画质源时兜底入库」（保覆盖率，用户红线：低画质不删），
但每一条都必须写 logs/quality_fallback.jsonl，否则 daily_ops 的
「新入库码率达标」会把它算成**闸门被绕过**（漏网）。

现实里有两类落地方不会自己记账：
  * 频道转存（tgsrc_copy / tgpipe 的 forward 链路）—— 选源时拿不到可靠时长，
    闸门 `quality_gate.too_low` 在 dur=0 时按「不判」放行（防误杀），
    于是低于线的片子安静落地；
  * 手工/批量补救脚本（upgrade_episodes / fill_by_ids）—— 只管换片，不记账。

这个脚本不猜：只处理**已经落地**、用真实字节算出来低于线、且 24h 内无账的条目。
账里写清 reason=below_admit_line + where=audit_backfill，并把它们排进
logs/lowq_repair_queue.json 供修复车道消费 —— 记账不等于修好，修是另一件事。

用法
    python3 audit_bitrate_backfill.py --dry      # 只列（默认）
    python3 audit_bitrate_backfill.py --apply    # 写账 + 排队
"""
import argparse
import json
import os
import sqlite3
import sys
import time

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
import daily_ops as D                                          # noqa: E402

DB = os.path.join(HERE, "tg.db")
FALLBACK = os.path.join(HERE, "logs", "quality_fallback.jsonl")
QUEUE = os.path.join(HERE, "logs", "lowq_repair_queue.json")


def load_rows(hours=24):
    now = int(time.time())
    con = sqlite3.connect("file:%s?mode=ro" % DB, uri=True, timeout=20)
    try:
        return [dict(rel=r, size=s, dur=d, w=w or 0, h=h or 0)
                for r, s, d, w, h in con.execute(
                    "select rel, size, dur_sec, width, height from resource_state "
                    "where kind='episode' and landed_at>=? and dur_sec>0 and size>0",
                    (now - hours * 3600,)).fetchall()]
    finally:
        con.close()


def unaccounted(hours=24):
    """返回 [(row, mbps, key)]，只含「低于线、无兜底账、也不是时长异常」的条目。"""
    rows = load_rows(hours)
    keys = {D.episode_key_of(x["rel"]) for x in rows}
    fb = D.load_fallback_index(FALLBACK, keys)
    out = []
    for x in rows:
        dur, size = float(x["dur"]), int(x["size"])
        mbps = size * 8 / dur / 1e6
        if mbps >= D.bitrate_floor(x["w"], x["h"]):
            continue
        big = (x["w"] or 0) >= 1200 or (x["h"] or 0) >= 600
        if big and mbps < 0.15:            # 时长字段坏了，不是片源差（见 E317）
            continue
        k = D.episode_key_of(x["rel"])
        recs = fb.get(k) or []
        if any(abs(float(v) - mbps) <= 0.12 for v in recs):
            continue
        out.append((x, mbps, k))
    return out


def _series_of(rel):
    parts = (rel or "").split("/")
    if len(parts) >= 3 and parts[-2].lower().startswith("season"):
        return parts[-3]
    return parts[-2] if len(parts) >= 2 else ""


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--hours", type=int, default=24)
    ap.add_argument("--apply", action="store_true")
    a = ap.parse_args()
    todo = unaccounted(a.hours)
    if not todo:
        print("  无未记账的低码率条目")
        return 0
    for x, mbps, k in todo:
        print("  %-46s %5.2f Mbps  %s" % (x["rel"].split("/")[-1][:46], mbps, k))
    if not a.apply:
        print("  DRY：加 --apply 才写账/排队")
        return 0
    with open(FALLBACK, "a", encoding="utf-8") as f:
        for x, mbps, k in todo:
            series, season, ep = k
            f.write(json.dumps({
                "ts": int(time.time()), "where": "audit_backfill",
                "series": series, "season": season, "ep": ep,
                "label": (os.path.splitext(x["rel"].split("/")[-1])[0].split(" - ")[-1]
                          if " - " in x["rel"] else ""),
                "mbps": round(mbps, 2), "reason": "below_admit_line",
                "note": "landed without fallback account; queued for repair",
            }, ensure_ascii=False) + "\n")
    q = {}
    try:
        q = json.load(open(QUEUE, encoding="utf-8"))
    except Exception:                                          # noqa: BLE001
        q = {}
    for x, mbps, k in todo:
        series, season, ep = k
        ent = q.setdefault("%s|S%dE%d" % (series, season, ep), {
            "series": series, "season": season, "ep": ep,
            "rel": x["rel"], "queued_at": int(time.time()), "state": "pending"})
        ent["mbps"] = round(mbps, 2)
        ent["size"] = int(x["size"])
    json.dump(q, open(QUEUE, "w", encoding="utf-8"), ensure_ascii=False, indent=1)
    print("  已记账 %d 条，已排队 %d 条（%s）" % (len(todo), len(q), QUEUE))
    return 0


if __name__ == "__main__":
    sys.exit(main() or 0)
