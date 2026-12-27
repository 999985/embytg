#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""车道顺序（EmbyTG runner 的唯一调度策略）。

政策（2026-12-13 用户口径，**顺序就是政策**）：
  1. fill  → 补缺集 / 追更
  2. upgrade → 洗画质（多版本同存，旧片不删）
  3. new   → 发现新剧，一部剧一部来

严格优先级：第一条永远是 fill，只有 fill 冷却/队列空（这一轮真领不出活）
才轮到 upgrade，再轮到 new。顺序就是政策，不做按比例的产能分配（历史上那套按百分比分配已经废止），
历史份额方案（按百分比分配产能）已废止，相关代码一并删除。

每条 lane 的「完成 / 冷却 / 连败」状态仍记在 lane_state.json 里：
  · done            = 该车道队列真的空了（fill/upgrade 才用得上）
  · backoff_until   = no_job / empty_queue 后的冷却时间（避免空转）
  · last_* / successes = 观测用

CLI（run_one.sh 调用）：
  next            输出本次尝试的 lane 顺序（空格分隔）
  advance         已废弃，保留为空操作（老节点上的 run_one.sh 还会调）
  mark-done       标记某条车道完成
  note            记一次结果（done / no_job / 其它）
  status          打印状态 JSON
  select-claim    选出一条 claim 记录（failed 优先）
"""
import argparse
import json
import os
import sys
import time

BASE = os.getenv("EMBYTG_RUNNER_BASE", "/opt/embytg-runner")
STATE = os.getenv("EMBYTG_LANE_STATE", os.path.join(BASE, "lane_state.json"))
LANES = ("new", "fill", "upgrade")
# 执行顺序：先补集、再洗画质、最后新增。**这就是政策本身**，不是权重。
PRIORITY = ("fill", "upgrade", "new")

PIPELINE = os.getenv("EMBYTG_PIPELINE", "/opt/embytg/pipeline")
QUEUE_FILE = {
    "new": ".gha_queue_new.json",
    "fill": ".gha_queue_fill.json",
    "upgrade": ".gha_queue_upgrade.json",
}


def _default():
    return {
        "version": 2,
        "updated_at": int(time.time()),
        "lanes": {
            lane: {
                "done": False,
                "last_result": "",
                "last_attempt": 0,
                "last_success": 0,
                "successes": 0,
                "backoff_until": 0,
            }
            for lane in LANES
        },
    }


def _load():
    try:
        with open(STATE, encoding="utf-8") as fh:
            data = json.load(fh)
    except Exception:                                      # noqa: BLE001
        return _default()
    if not isinstance(data, dict):
        return _default()
    out = _default()
    for lane in LANES:
        row = (data.get("lanes") or {}).get(lane) or {}
        if lane != "new":
            out["lanes"][lane]["done"] = bool(row.get("done"))
        for key in ("last_result", "last_attempt", "last_success", "successes",
                    "backoff_until"):
            if key in row:
                out["lanes"][lane][key] = row[key]
    return out


def _save(data):
    data["version"] = 2
    data["updated_at"] = int(time.time())
    os.makedirs(os.path.dirname(STATE), exist_ok=True)
    tmp = STATE + ".tmp.%d" % os.getpid()
    with open(tmp, "w", encoding="utf-8") as fh:
        json.dump(data, fh, ensure_ascii=False, indent=1)
    os.chmod(tmp, 0o600)
    os.replace(tmp, STATE)


def _queue_len(lane):
    """真实库存（条）：-1 = 文件读不到（未知，不当成 0）。"""
    path = os.path.join(PIPELINE, QUEUE_FILE.get(lane, ""))
    try:
        with open(path, encoding="utf-8") as fh:
            d = json.load(fh)
        items = d.get("items") if isinstance(d, dict) else d
        return len(items or [])
    except Exception:                                      # noqa: BLE001
        return -1


def _order(data):
    """本次尝试的 lane 顺序：**严格优先级 fill → upgrade → new**。

    「先 fill 再 upgrade 再 new，一直按这个顺序进行下去」——用户 2026-12-13。
    `_queue_len(l) == 0` 才跳过（-1 = 读不到，仍算可用，宁可问一次）。
    """
    active = [lane for lane in LANES if not data["lanes"][lane]["done"]]
    if not active:
        return ["new"]
    now = int(time.time())
    ready = [lane for lane in active
             if int(data["lanes"][lane].get("backoff_until") or 0) <= now]
    if not ready:
        return []
    return [l for l in PRIORITY if l in ready and _queue_len(l) != 0]


def _select_claim(path):
    try:
        with open(path, encoding="utf-8") as fh:
            rows = json.load(fh)
    except Exception:                                      # noqa: BLE001
        rows = []
    now = time.time()
    failed = []
    running = []
    for row in rows if isinstance(rows, list) else []:
        if not isinstance(row, dict):
            continue
        lane = str(row.get("lane") or "")
        run_id = str(row.get("run_id") or "")
        if not lane or not run_id:
            continue
        status = row.get("status")
        ts = float(row.get("ts") or 0)
        if status == "failed":
            failed.append((ts, lane, run_id))
        elif status == "running" and now - ts < 24 * 3600:
            running.append((ts, lane, run_id))
    rows = failed or running
    if not rows:
        print("none\t-\t-")
        return
    ts, lane, run_id = max(rows)
    print("%s\t%s\t%s" % ("failed" if failed else "running", lane, run_id))


def main():
    ap = argparse.ArgumentParser()
    sub = ap.add_subparsers(dest="cmd", required=True)
    sub.add_parser("next")
    sub.add_parser("advance")
    sub.add_parser("status")
    mark = sub.add_parser("mark-done")
    mark.add_argument("--lane", required=True, choices=("fill", "upgrade"))
    mark.add_argument("--reason", default="empty_queue")
    note = sub.add_parser("note")
    note.add_argument("--lane", required=True, choices=LANES)
    note.add_argument("--result", required=True)
    claim = sub.add_parser("select-claim")
    claim.add_argument("--file", required=True)
    a = ap.parse_args()

    if a.cmd == "select-claim":
        _select_claim(a.file)
        return 0

    data = _load()
    if a.cmd == "next":
        order = _order(data)
        if not order:
            active = [lane for lane in LANES if not data["lanes"][lane]["done"]]
            soonest = min(int(data["lanes"][lane].get("backoff_until") or 0)
                          for lane in active) if active else 0
            delay = max(5, min(120, soonest - int(time.time())))
            time.sleep(delay)
            order = _order(_load())
        print(" ".join(order))
        return 0
    if a.cmd == "advance":
        # 已废弃：保留空操作，只为让还在跑旧 run_one.sh 的节点不报错。
        # 顺序由 _order 的严格优先级决定，没有可推进的计数器。
        return 0
    if a.cmd == "status":
        print(json.dumps(data, ensure_ascii=False, indent=1))
        return 0
    if a.cmd == "mark-done":
        data["lanes"][a.lane]["done"] = True
        data["lanes"][a.lane]["last_result"] = a.reason
        data["lanes"][a.lane]["last_attempt"] = int(time.time())
        _save(data)
        print("done\t%s\t%s" % (a.lane, a.reason))
        return 0
    if a.cmd == "note":
        row = data["lanes"][a.lane]
        row["last_result"] = a.result
        row["last_attempt"] = int(time.time())
        if a.result in ("no_job", "empty_queue", "no_queue"):
            # Fill is the correctness lane.  A bounded scan can return no_job
            # after source/candidate filtering while thousands of true gaps
            # remain; waiting 15 minutes starves the data plane.  Retry fill
            # after two minutes and let the existing selector locks/backoff
            # protect the control plane.
            cooldown = {"new": 600, "fill": 120, "upgrade": 600}.get(a.lane, 600)
            row["backoff_until"] = int(time.time()) + cooldown
        elif a.result == "done":
            row["last_success"] = int(time.time())
            row["successes"] = int(row.get("successes") or 0) + 1
            row["backoff_until"] = 0
        else:
            row["backoff_until"] = 0
        _save(data)
        return 0
    raise SystemExit(2)


if __name__ == "__main__":
    sys.exit(main())
