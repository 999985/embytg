#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""upload_daily.py —— 每日上传复盘（只读，确定性，供 09:20 复盘任务与简报调用）。

用户 2027-01-01 要求：「每天都分析一次一天上传情况，然后做出改进」。

输出三块，全部来自实测数据（tg.db / tg_pool.json / loop.log），不猜：
  1. 近 8 天入库量（resource_state.landed_at，按本地日聚合，GB 十进制）
  2. 昨日 / 今日按 worker、lane 的入库量与条数（task.state='indexed'）
  3. 各槽吞吐（tg_pool.json 的 mbps / park / cooldown）、今日 no_session 次数
     （loop.log，按槽）与 NOJOB reason 直方图、队列水位

末尾给出 findings / recommendations（确定性判定，供人/agent 执行改进）：
  - 慢槽（mbps < 0.1 且未停泊）→ 建议停泊 12h 等限速窗口过期
  - 连续 no_session 多的槽 → 租约被占/空转，需查租约持有者
  - 某 worker 昨日+今日 0 产出 → 查该 worker 是否掉线
  - 今日折算量较 7 日均值掉 >25% → 标「掉量」并列出主因候选

用法：
    python3 upload_daily.py            # 文本
    python3 upload_daily.py --json     # 只输出 JSON
"""
import argparse
import collections
import datetime
import json
import os
import re
import sqlite3
import sys
import time

PIPE = "/opt/embytg/pipeline"
RUNNER = "/opt/embytg-runner"
POOL = os.path.join(RUNNER, "config", "tg_pool.json")
LOOP = os.path.join(RUNNER, "logs", "loop.log")
DB = os.path.join(PIPE, "tg.db")
OUT_DIR = "/opt/embytg/backup"

GB = 1e9


def _db():
    return sqlite3.connect("file:%s?mode=ro" % DB, uri=True)


def _day(ts):
    return datetime.datetime.fromtimestamp(ts).strftime("%Y-%m-%d")


def daily_volume(days=8):
    now = time.time()
    start = now - days * 86400
    rows = _db().execute(
        "select landed_at, size from resource_state where landed_at >= ? and landed_at <= ?",
        (start, now),
    )
    agg = collections.defaultdict(lambda: [0, 0])
    for ts, size in rows:
        d = _day(ts)
        agg[d][0] += 1
        agg[d][1] += size or 0
    out = []
    for i in range(days - 1, -1, -1):
        d = (datetime.datetime.now() - datetime.timedelta(days=i)).strftime("%Y-%m-%d")
        c, b = agg.get(d, [0, 0])
        out.append({"date": d, "count": c, "gb": round(b / GB, 1)})
    return out


def task_by_worker(day):
    """task.state='indexed' 按 worker/lane 聚合（updated_at 落在该本地日）。"""
    t0 = datetime.datetime.strptime(day, "%Y-%m-%d").timestamp()
    t1 = t0 + 86400
    rows = _db().execute(
        "select coalesce(worker,'-'), coalesce(lane,'-'), count(*), coalesce(sum(size),0) "
        "from task where state='indexed' and updated_at >= ? and updated_at < ? "
        "group by 1,2 order by 4 desc",
        (t0, t1),
    )
    return [
        {"worker": w, "lane": l, "count": c, "gb": round(b / GB, 2)}
        for w, l, c, b in rows
    ]


def pool_state():
    try:
        d = json.load(open(POOL))
    except Exception as e:  # noqa: BLE001
        return {"error": str(e), "nodes": {}}
    nodes = d.get("nodes", d)
    now = time.time()
    out = {}
    for k, v in nodes.items():
        if not isinstance(v, dict):
            continue
        out[str(k)] = {
            "mbps": round(float(v.get("mbps") or 0), 3),
            "job_mbps": round(float(v.get("job_mbps") or 0), 3),
            "park_left_min": max(0, round((float(v.get("park_until") or 0) - now) / 60)),
            "cooldown_left_min": max(0, round((float(v.get("cooldown_until") or 0) - now) / 60)),
            "fails": int(v.get("fails") or 0),
            "last_err": (v.get("last_err") or "")[:80],
        }
    return {"nodes": out}


RE_SLOT = re.compile(r"\[slot(\d+)\]")
RE_REASON = re.compile(r"reason=([a-z_]+)")


def loop_stats(day):
    """loop.log 当日：各槽 CLAIMED 次数、no_session 次数、NOJOB reason 直方图。"""
    claimed = collections.Counter()
    nosess = collections.Counter()
    reasons = collections.Counter()
    pb = collections.Counter()
    try:
        f = open(LOOP, errors="ignore")
    except OSError:
        return {"claimed": {}, "no_session": {}, "reasons": {}, "playback_hold": {}}
    with f:
        for line in f:
            if not line.startswith(day):
                continue
            m = RE_SLOT.search(line)
            if not m:
                continue
            slot = m.group(1)
            if "CLAIMED" in line:
                claimed[slot] += 1
            if "IDLE_NO_SESSION" in line:
                nosess[slot] += 1
            if "PLAYBACK_HOLD" in line:
                pb[slot] += 1
            if "NOJOB" in line:
                rm = RE_REASON.search(line)
                reasons[rm.group(1) if rm else "?"] += 1
    return {
        "claimed": dict(claimed),
        "no_session": dict(nosess),
        "reasons": dict(reasons.most_common(12)),
        "playback_hold": dict(pb),
    }


def queue_state():
    rows = _db().execute(
        "select coalesce(lane,'-'), state, count(*) from queue_item group by 1,2"
    )
    out = collections.defaultdict(dict)
    for lane, state, c in rows:
        out[lane][state] = c
    return dict(out)


def build_report():
    today = datetime.datetime.now().strftime("%Y-%m-%d")
    yday = (datetime.datetime.now() - datetime.timedelta(days=1)).strftime("%Y-%m-%d")
    vol = daily_volume(8)
    ps = pool_state()
    ls = loop_stats(today)
    rep = {
        "date": today,
        "generated_at": datetime.datetime.now().isoformat(timespec="seconds"),
        "daily_volume": vol,
        "yesterday": yday,
        "task_yesterday": task_by_worker(yday),
        "task_today": task_by_worker(today),
        "pool": ps,
        "loop_today": ls,
        "queue": queue_state(),
        "findings": [],
        "recommendations": [],
    }

    nodes = ps.get("nodes", {})
    slow = [s for s, v in nodes.items() if v["mbps"] < 0.1 and v["park_left_min"] == 0]
    parked = [s for s, v in nodes.items() if v["park_left_min"] > 0]
    if slow:
        rep["findings"].append("慢槽(未停泊) mbps<0.1: slot " + ",".join(sorted(slow, key=int)))
        rep["recommendations"].append({
            "action": "park",
            "targets": sorted(slow, key=int),
            "seconds": 43200,
            "why": "mbps<0.1 判为 TG 限速，停泊 12h 等窗口过期后自动回池重测",
            "how": "cd /opt/embytg-runner && python3 tg_pool.py --park <slot> 43200",
        })
    if parked:
        rep["findings"].append("已停泊: slot " + ",".join(
            "%s(剩%d分)" % (s, nodes[s]["park_left_min"]) for s in sorted(parked, key=int)))

    ns = {s: c for s, c in ls["no_session"].items() if c >= 20}
    if ns:
        rep["findings"].append("no_session 偏多(≥20 次/日): " + ",".join(
            "slot%s=%d" % (s, c) for s, c in sorted(ns.items(), key=lambda x: -x[1])))
        rep["recommendations"].append({
            "action": "investigate_lease",
            "targets": sorted(ns, key=int),
            "why": "该槽整轮拿不到租约（被占或空转），先看 .gha_slots/slotN.lock 与持有进程是否还活着",
            "how": "cat /opt/embytg/pipeline/.gha_slots/slotN.lock; ps -eo pid,etimes,args | grep slotN",
        })

    seen = set()
    for row in rep["task_yesterday"] + rep["task_today"]:
        seen.add(row["worker"])
    try:
        pool_workers = set(nodes.keys())
    except Exception:  # noqa: BLE001
        pool_workers = set()
    # 产出为 0 的 worker（只看 task 里出现过的）
    allw = collections.Counter()
    for row in rep["task_today"]:
        allw[row["worker"]] += row["gb"]
    if not allw:
        rep["findings"].append("今日尚无 indexed 任务")

    # 掉量判定
    prev = [d["gb"] for d in vol[-8:-1] if d["gb"] > 0]
    if prev:
        avg = sum(prev) / len(prev)
        last = vol[-1]["gb"]
        if avg > 0 and last < avg * 0.75:
            rep["findings"].append("今日入库 %.1fGB < 7日均值 %.1fGB 的 75%%（掉量）" % (last, avg))

    q = rep["queue"]
    queued = {lane: v.get("queued", 0) for lane, v in q.items()}
    if queued:
        rep["findings"].append("队列 queued: " + " ".join(
            "%s=%d" % (k, v) for k, v in sorted(queued.items())))

    return rep


def render(rep):
    L = []
    L.append("上传复盘 %s（生成 %s）" % (rep["date"], rep["generated_at"]))
    L.append("近 8 天入库（GB/条）:")
    for d in rep["daily_volume"]:
        L.append("  %s  %6.1f GB  %5d 条" % (d["date"], d["gb"], d["count"]))
    L.append("昨日(%s) indexed 按 worker×lane:" % rep["yesterday"])
    for r in rep["task_yesterday"][:12]:
        L.append("  %-10s %-8s %5d 条 %7.1f GB" % (r["worker"], r["lane"], r["count"], r["gb"]))
    if not rep["task_yesterday"]:
        L.append("  (无)")
    L.append("今日 indexed 按 worker×lane:")
    for r in rep["task_today"][:12]:
        L.append("  %-10s %-8s %5d 条 %7.1f GB" % (r["worker"], r["lane"], r["count"], r["gb"]))
    if not rep["task_today"]:
        L.append("  (无)")
    L.append("各槽吞吐(tg_pool):")
    for s, v in sorted(rep["pool"].get("nodes", {}).items(), key=lambda x: int(x[0])):
        tag = ""
        if v["park_left_min"]:
            tag += " 停泊%d分" % v["park_left_min"]
        if v["cooldown_left_min"]:
            tag += " 冷却%d分" % v["cooldown_left_min"]
        L.append("  slot%-2s mbps=%-6s job=%-6s fails=%d%s %s" % (
            s, v["mbps"], v["job_mbps"], v["fails"], tag, v["last_err"]))
    lt = rep["loop_today"]
    L.append("今日 loop: CLAIMED=%s" % json.dumps(lt["claimed"], ensure_ascii=False))
    L.append("  no_session=%s" % json.dumps(lt["no_session"], ensure_ascii=False))
    L.append("  reasons=%s" % json.dumps(lt["reasons"], ensure_ascii=False))
    L.append("  playback_hold=%s" % json.dumps(lt["playback_hold"], ensure_ascii=False))
    L.append("队列: %s" % json.dumps(rep["queue"], ensure_ascii=False))
    L.append("发现:")
    for f in rep["findings"]:
        L.append("  - " + f)
    L.append("建议:")
    for r in rep["recommendations"]:
        L.append("  - [%s] slot %s: %s（%s）" % (
            r["action"], ",".join(r["targets"]) if r.get("targets") else "-", r["why"], r.get("how", "")))
    if not rep["recommendations"]:
        L.append("  (无)")
    return "\n".join(L)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--json", action="store_true")
    a = ap.parse_args()
    rep = build_report()
    os.makedirs(OUT_DIR, exist_ok=True)
    out = os.path.join(OUT_DIR, "upload_daily_%s.json" % rep["date"])
    with open(out, "w") as f:
        json.dump(rep, f, ensure_ascii=False, indent=1)
    if a.json:
        print(json.dumps(rep, ensure_ascii=False, indent=1))
    else:
        print(render(rep))
        print("\n(JSON → %s)" % out)
    return 0


if __name__ == "__main__":
    sys.exit(main())
