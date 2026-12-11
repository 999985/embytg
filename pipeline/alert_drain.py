#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""alert_drain.py —— 告警队列的「消费协议」。队列一直只写不读，等于没有闭环。

问题（2026-12-11 用户质疑「为什么还要我来触发」）
------------------------------------------------
`alert.py::_agent_queue()` 只做 append，没有任何「已处理」标记。于是
`logs/alerts_agent_queue.jsonl` 攒到 137 条**全部 unhandled**，
cron 的「告警自愈」每 30 分钟看到的是同一批 137 条 —— 看过、报过、
但永远不会消失，人也永远不知道哪条真处理了。

本模块补上协议：
  · 每条告警有稳定 id = sha1(ts|code|msg)[:12]
  · 处置结果写 `logs/alerts_handled.json`：{id: {state, ts, note}}
  · `--list` 只吐**没处置过**的；`--mark` 记录处置

state 取值（固定四个，便于统计闭合率）：
    fixed      找到根因并修了（note 写做了什么 + 验证结果）
    noise      判定为噪音（note 写为什么是噪音，通常会连带改判据）
    selfhealed 已自愈（note 写当前实测值）
    escalated  修不了，必须人做（note 写 blocker）
    archived   历史积压一次性归档（不清事实，只是不再占用待办列表）

用法：
    python3 alert_drain.py --list                 # 新告警（默认全部）
    python3 alert_drain.py --list --level P1 --limit 5
    python3 alert_drain.py --mark <id> fixed "改了什么，验证什么"
    python3 alert_drain.py --stats                # 闭合率
    python3 alert_drain.py --prune-test           # 清测试残留队列
"""
from __future__ import annotations

import argparse
import hashlib
import json
import os
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
QUEUE = os.path.join(HERE, "logs", "alerts_agent_queue.jsonl")
HANDLED = os.path.join(HERE, "logs", "alerts_handled.json")
STATES = ("fixed", "noise", "selfhealed", "escalated", "archived")


def aid(rec):
    key = "%s|%s|%s" % (rec.get("ts"), rec.get("code"), rec.get("msg"))
    return hashlib.sha1(key.encode("utf-8", "ignore")).hexdigest()[:12]


def load_queue(path=None):
    # 注意：默认值必须在**调用时**取 QUEUE，不能写成 path=QUEUE ——
    # 默认参数在函数定义时绑定，测试里改 D.QUEUE 会失效（2026-12-11 踩到）。
    path = path or QUEUE
    out = []
    if not os.path.exists(path):
        return out
    for line in open(path, encoding="utf-8", errors="ignore"):
        line = line.strip()
        if not line:
            continue
        try:
            out.append(json.loads(line))
        except Exception:                                      # noqa: BLE001
            pass
    return out


def load_handled():
    try:
        return json.load(open(HANDLED, encoding="utf-8")) or {}
    except Exception:                                          # noqa: BLE001
        return {}


def save_handled(d):
    os.makedirs(os.path.dirname(HANDLED), exist_ok=True)
    tmp = HANDLED + ".tmp"
    json.dump(d, open(tmp, "w", encoding="utf-8"), ensure_ascii=False, indent=1)
    os.replace(tmp, HANDLED)


def new_alerts(level=None, limit=None):
    h = load_handled()
    out = []
    for rec in load_queue():
        if aid(rec) in h:
            continue
        if level and rec.get("level") != level:
            continue
        rec["_id"] = aid(rec)
        out.append(rec)
    out.sort(key=lambda r: r.get("ts") or "")
    return out[:limit] if limit else out


def mark(ids, state, note):
    if state not in STATES:
        raise SystemExit("state 必须是 %s" % "/".join(STATES))
    h = load_handled()
    import time
    for i in ids:
        h[i] = {"state": state, "ts": time.strftime("%F %T"), "note": note[:400]}
    save_handled(h)
    return len(ids)


def stats():
    q = load_queue()
    h = load_handled()
    total = len(q)
    done = sum(1 for r in q if aid(r) in h)
    by = {}
    for r in q:
        rec = h.get(aid(r))
        if rec:
            by[rec.get("state")] = by.get(rec.get("state"), 0) + 1
    return total, done, by


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--list", action="store_true")
    ap.add_argument("--level")
    ap.add_argument("--limit", type=int)
    ap.add_argument("--json", action="store_true")
    ap.add_argument("--mark", nargs="+", metavar="VALUE",
                    help="<id> <state> [note]")
    ap.add_argument("--open", action="store_true",
                    help="列出 state=escalated 的（还没解决、要每轮重试）")
    ap.add_argument("--stats", action="store_true")
    ap.add_argument("--prune-test", action="store_true")
    a = ap.parse_args()

    if a.prune_test:
        p = os.path.join(HERE, "logs", "alerts_agent_queue.test.jsonl")
        if os.path.exists(p):
            n = sum(1 for _ in open(p, encoding="utf-8", errors="ignore"))
            os.remove(p)
            print("已删测试残留队列 %s（%d 行）" % (p, n))
        return 0

    if a.mark:
        if len(a.mark) < 2:
            raise SystemExit("用法: --mark <id> <state> [note]")
        _id, state = a.mark[0], a.mark[1]
        note = " ".join(a.mark[2:]) if len(a.mark) > 2 else ""
        print("已记 %s → %s" % (_id, state))
        return mark([_id], state, note)

    if a.open:
        h = load_handled()
        rows = [dict(r, _id=aid(r), _h=h[aid(r)]) for r in load_queue()
                if h.get(aid(r), {}).get("state") == "escalated"]
        print("未解决 %d 条：" % len(rows))
        for r in rows:
            print("  %-12s %-5s %s" % (r["_id"], r.get("level"),
                                       str(r.get("msg"))[:70]))
            print("      %s" % (r["_h"].get("note") or "")[:110])
        return 0

    if a.stats:
        total, done, by = stats()
        print("队列 %d 条，已处置 %d（%.0f%%）" % (total, done, 100.0 * done / max(total, 1)))
        for k, v in sorted(by.items()):
            print("  %-11s %d" % (k, v))
        return 0

    rows = new_alerts(a.level, a.limit)
    if a.json:
        print(json.dumps([{"id": r["_id"], **{k: r.get(k) for k in
                                                ("ts", "level", "code", "msg")}} for r in rows],
                         ensure_ascii=False))
        return 0
    print("未处置 %d 条：" % len(rows))
    for r in rows:
        print("  %-12s %-10s %-5s %s" % (r["_id"], (r.get("ts") or "")[5:16],
                                         r.get("level"), str(r.get("msg"))[:78]))
    return 0


if __name__ == "__main__":
    sys.exit(main())
