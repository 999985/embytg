#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""quota_history.py —— 配额效率的每日历史（请求数 ÷ 出片数）

## 为什么需要它

配额（每源 300 次/天 × 9 源）是 10 万集目标的唯一硬约束，而「这次改动到底有没有
提高配额利用率」这个问题，我前几轮是用**临时手写脚本**拍了四次快照来回答的，
每次口径还略有不同（有时数 path 里有没有 SearchTerm，有时数行数）。
**不可持续的度量 = 不可信的结论。**

本脚本把三个数固定成一条日记录，落盘成历史：

    requests      当天源站请求数（分 search / episodes / other）
    episodes      当天真正落地的集数（取 tg.db.resource_state.landed_at，唯一真相）
    per_ep        每出一集要花多少次请求  ← 这就是配额利用率

`per_ep` 下降 = 同样的配额能搬更多片 = 离 10 万更近。任何优化都必须让它下降，
否则就是白改。

## 幂等

同一天重复跑会**覆盖**当天那条记录（不是追加），所以可以随时重算。
写在 `logs/quota_history.jsonl`，一天一行，按日期排序。

## 用法

```
python3 quota_history.py                 # 记录今天 + 打印趋势
python3 quota_history.py --day 2026-11-14
python3 quota_history.py --backfill 7    # 回填最近 7 天（日志还在就能算）
python3 quota_history.py --json
```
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

HERE = os.path.dirname(os.path.abspath(__file__))
REQ_LOG = os.path.join(HERE, "logs", "source_requests.log")
TGDB = os.path.join(HERE, "tg.db")
HIST = os.path.join(HERE, "logs", "quota_history.jsonl")


def is_dead_connect(rec):
    """这条审计行有没有真的碰到源站？

    判据只用两个既存字段：`status == 0`（没有 HTTP 应答）且 `dur_ms == 0`
    （异常在 socket 建连前/建连瞬间抛出，实测是 DNS 无记录、连接被拒、
    被本地代理直接断）。这种情况源站一次请求都没收到，不能计入
    请求总额、也不能算进「源可用率」的分母 —— 否则会得出「yuntv 一天
    被请求 106 次、可用率 0%」这种把本地故障记在源站头上的结论。
    """
    if "status" not in rec or "dur_ms" not in rec:
        return False            # 字段缺失的老行按"真请求"处理，宁可多算也别悄悄漏计
    return int(rec.get("status") or 0) == 0 and int(rec.get("dur_ms") or 0) == 0


def count_requests(day):
    """统计某天的请求，按**实际用途**分。口径固定在这里，不再各写一套。

    2026-12-04（自省）：原口径只有 search / episodes(/Shows/*/Episodes) / other。
    实测当天 1851 次请求里有 350 次是 `/Items?ParentId=...&IncludeItemTypes=Episode`
    （lite 的列集备份端点，source_pull._ep_by_parent），**全部落进 other** ——
    于是 self_audit 的「搜索 vs 列集」占比少算 19%，改进清单连续几天把
    「列集贵」误判成「搜索贵」。判据错在分类，不是阈值。

    2026-12-13（E556）：**本地连不上的行不是「请求」**。审计里 `status=0 且 dur_ms=0`
    的行是「异常在建立连接前就抛了」（DNS 无记录 / 连接被拒 / 未发出），源站根本没收到
    这一次；把它算进 total 会同时污染两个数：`per_ep`（核心效率指标）被抬高，
    self_audit 的「源可用率」被拉低（实测 yuntv 24h 106 行里 99 行是这种，
    rate 由 0/7 变成 0/106）。现在这类行单独计数为 `dead`，不进任何请求总额。

    新口径（互斥，和 = 总请求数）：
        search   按剧名搜（SearchTerm）
        shows    /Shows/{id}/Episodes
        listing  /Items?...IncludeItemTypes=Episode（ParentId / SeriesId 两种列集）
        catalog  整目录分页（StartIndex，给 new 队列找新剧）
        media    下载流（/Videos/{id}/stream）
        other    其它（/System/Info、/Users/Me 等）
    """
    c = collections.Counter()
    if not os.path.exists(REQ_LOG):
        return c
    for line in open(REQ_LOG, encoding="utf-8", errors="ignore"):
        if not line.startswith('{"ts": "%s' % day):
            continue
        try:
            d = json.loads(line)
        except Exception:                                   # noqa: BLE001
            continue
        if is_dead_connect(d):
            c["dead"] += 1
            continue
        p = d.get("path") or ""
        if "SearchTerm" in p:
            c["search"] += 1
        elif "/Episodes" in p:
            c["shows"] += 1
        elif "IncludeItemTypes=Episode" in p:
            c["listing"] += 1
        elif "StartIndex=" in p:
            c["catalog"] += 1
        elif "/Videos/" in p and "stream" in p:
            c["media"] += 1
        else:
            c["other"] += 1
    return c


def count_episodes(day):
    """当天落地的集数。取 tg.db（与 reconcile 同一本账），不数日志。"""
    try:
        d0 = datetime.datetime.strptime(day, "%Y-%m-%d").timestamp()
    except Exception:                                       # noqa: BLE001
        return 0
    try:
        c = sqlite3.connect("file:%s?mode=ro" % TGDB, uri=True, timeout=30)
        n = c.execute("SELECT count(*) FROM resource_state WHERE landed_at >= ? "
                      "AND landed_at < ?", (int(d0), int(d0 + 86400))).fetchone()[0]
        c.close()
        return int(n)
    except Exception:                                       # noqa: BLE001
        return 0


def sources_ok(day):
    """当天每个源的成功出片数（来自预算文件的 ok 计数，只在"当天"有意义）。"""
    try:
        b = json.load(open(os.path.join(HERE, ".gha_src_budget.json"), encoding="utf-8"))
    except Exception:                                       # noqa: BLE001
        return {}
    if (b.get("date") or "") != day:
        return {}
    return {k: int(v.get("ok") or 0) for k, v in (b.get("sources") or {}).items()
            if int(v.get("ok") or 0) > 0}



def queue_state():
    """队列分流进度：多少部已「停泊」（判过、在冷却期）、多少还没扫过。

    2026-11-14：per_ep 单独看会误判。队列里 1926 部剧，每部都要**扫一次**
    才能被判成「已收全」并停泊 7 天。在分流跑完之前，大量请求花在
    "扫了但没新集"上，per_ep 自然高；分流跑完后，每天只重扫 1/7 的存量。
    所以必须把「已停泊/总数」和 per_ep 放在一起看，才能分清
    「效率低是因为分流没跑完」还是「代码变差了」。
    """
    out = {"total": 0, "parked": 0, "reasons": {}}
    try:
        q = json.load(open(os.path.join(HERE, ".gha_queue_new.json"), encoding="utf-8"))
        items = q.get("items") if isinstance(q, dict) else q
        out["total"] = len(items or [])
    except Exception:                                       # noqa: BLE001
        pass
    try:
        d = json.load(open(os.path.join(HERE, ".gha_new_done.json"), encoding="utf-8"))
        now = time.time()
        c = collections.Counter()
        for v in d.values():
            if not isinstance(v, dict):
                continue
            if float(v.get("next_check") or 0) > now:
                out["parked"] += 1
                c[v.get("reason") or "?"] += 1
        out["reasons"] = dict(c)
    except Exception:                                       # noqa: BLE001
        pass
    return out

def build(day):
    req = count_requests(day)
    ep = count_episodes(day)
    tot = sum(v for k, v in req.items() if k != "dead")   # E556：死连接不算请求
    # 今天还没过完 → 标 partial。**不能拿半天的 per_ep 和整天的比**，
    # 这是本轮差点得出的错误结论（今天 30.92 vs 昨天 8.05，其实只差在没跑完）。
    partial = (day == datetime.date.today().strftime("%Y-%m-%d"))
    _shows = req.get("shows", 0)
    _listing = req.get("listing", 0)
    return {
        "day": day,
        "partial": partial,
        # 2 = 2026-12-04 起的分法（search/shows/listing/catalog/media/other）。
        # 旧行没有本字段，其 episodes_req 只含 /Shows，不能与新行横向比列集数。
        # 3 = 2026-12-13 起 `dead`（本地未建连）不再计入 requests；
        # 跨版本比较 per_ep 时注意 2 与 3 的基数差一行/dead 行。
        "split_v": 3,
        "requests": tot,
        "search": req.get("search", 0),
        # episodes_req = **所有列集请求**（/Shows 直取 + ParentId/SeriesId 改写）。
        # 2026-12-04 前只算 /Shows，漏掉 lite 的 ParentId 改写（当天 19%）。
        "episodes_req": _shows + _listing,
        "ep_shows": _shows,
        "ep_listing": _listing,
        "catalog": req.get("catalog", 0),
        "media": req.get("media", 0),
        "other": req.get("other", 0),
        # 本地未建连（status=0 且 dur=0）的行数：只留痕，不进 requests。
        "dead": req.get("dead", 0),
        "episodes": ep,
        # per_ep 是核心指标：每出一集花几次请求。越小越好。
        "per_ep": round(tot / ep, 2) if ep else None,
        "sources_ok": sources_ok(day),
        "queue": queue_state() if not partial else queue_state(),
        "ts": int(time.time()),
    }


def _finalize_row(day, old):
    """把一条历史行按**完整日志**定稿（partial=False），保留当日快照字段。

    2026-12-04（自省）：`partial` 只在 build 当天为 True，而历史行**从来没人重算** ——
    实测 11-25..12-03 全是 partial=True，于是 self_audit 的「完整日基线」
    连续三周是空的（full_days=0），趋势也永远跳过这些天，判断只能看一个
    被旧事故污染的 8 天均值（12.42），把已经是 6.6 的现状判成「仍在恶化」。

    定稿只重算**日志可重建**的字段（请求数/拆分/落地集数）；`queue` 与
    `sources_ok` 是当天快照，重算会拿今天的值覆盖历史 → 必须保留旧值。
    """
    rec = build(day)
    if not int(rec.get("requests") or 0):
        return old                      # 日志已轮转 → 没有可信数据，保留原行
    # 旧行是当天某个时刻的快照，**全天的请求只会更多**；重算结果反而明显更少，
    # 说明日志有缺口/轮转，宁可保留原快照，也不要用残缺数据覆盖。
    if int(old.get("requests") or 0) and int(rec["requests"]) < int(old["requests"]) * 0.6:
        return old
    for k in ("queue", "sources_ok"):
        if (old or {}).get(k):
            rec[k] = old[k]
    return rec


def load_hist():
    rows = []
    if not os.path.exists(HIST):
        return rows
    for line in open(HIST, encoding="utf-8"):
        line = line.strip()
        if not line:
            continue
        try:
            rows.append(json.loads(line))
        except Exception:                                   # noqa: BLE001
            continue
    return rows


def save(rows):
    """按 day 去重后整体重写（幂等：同一天只留最新一条）。"""
    by = {}
    for r in rows:
        if r.get("day"):
            by[r["day"]] = r
    out = [by[k] for k in sorted(by)]
    tmp = HIST + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        for r in out:
            f.write(json.dumps(r, ensure_ascii=False) + "\n")
    os.replace(tmp, HIST)
    return out


def print_trend(rows, limit=10):
    if not rows:
        print("  暂无历史。")
        return
    print("  %-13s %6s %7s %7s %8s %7s %10s"
          % ("日期", "请求", "搜索", "列集", "出片", "请求/集", "分流"))
    for r in rows[-limit:]:
        per = r.get("per_ep")
        mark = "*" if r.get("partial") else " "
        qs = r.get("queue") or {}
        qtxt = ("%d/%d" % (qs.get("parked") or 0, qs.get("total") or 0)) \
            if qs.get("total") else "—"
        print("  %-12s%s%6d %7d %7d %8d %7s %10s"
              % (r["day"], mark, r.get("requests") or 0, r.get("search") or 0,
                 r.get("episodes_req") or 0, r.get("episodes") or 0,
                 ("%.2f" % per) if per else "—", qtxt))
    # 趋势只用**完整日**算，partial 日不参与比较
    vals = [r["per_ep"] for r in rows if r.get("per_ep") and not r.get("partial")]
    if len(vals) >= 2:
        print("  趋势（仅完整日，* = 当天未结束）：最新 %.2f，此前均值 %.2f → %s"
              % (vals[-1], sum(vals[:-1]) / (len(vals) - 1),
                 "改善" if vals[-1] < sum(vals[:-1]) / (len(vals) - 1) else "变差"))
    # 2026-12-04：最近一天的**请求拆分**必须能一眼看见 —— 否则「次/集 高」只能靠猜
    # 是搜索贵还是列集贵（改进清单就是在这里指错方向的）。
    last = rows[-1]
    if last.get("ep_shows") is not None or last.get("catalog") is not None:
        print("  最近一天拆分：搜索 %d / 列集 %d（/Shows %s + ParentId %s）/ 目录 %s / 下载 %s / 其它 %s"
              % (last.get("search") or 0, last.get("episodes_req") or 0,
                 last.get("ep_shows", "?"), last.get("ep_listing", "?"),
                 last.get("catalog", "?"), last.get("media", "?"), last.get("other") or 0))


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--day")
    ap.add_argument("--backfill", type=int, default=0)
    ap.add_argument("--json", action="store_true")
    a = ap.parse_args()

    rows = load_hist()
    days = []
    if a.backfill:
        today = datetime.date.today()
        days = [(today - datetime.timedelta(days=i)).strftime("%Y-%m-%d")
                for i in range(a.backfill)][::-1]
    else:
        days = [a.day or datetime.date.today().strftime("%Y-%m-%d")]

    for d in days:
        rec = build(d)
        rows = [r for r in rows if r.get("day") != d] + [rec]
        if not a.json:
            print("  记录 %s：请求 %d（搜索 %d / 列集 %d）出片 %d 集 → %s 请求/集"
                  % (d, rec["requests"], rec["search"], rec["episodes_req"],
                     rec["episodes"],
                     ("%.2f" % rec["per_ep"]) if rec["per_ep"] else "—"))
    # 2026-12-04：**顺手把已经过完、却还挂着 partial 的旧行定稿。**
    # 「昨天」的日志在 source_requests.log 里是完整的，tg.db 的 landed_at 也是终值，
    # 只有 queue/sources_ok 是快照（_finalize_row 会保留）。不定稿的话
    # full_days 永远是 0，完整日基线永远算不出来。
    _today = datetime.date.today().strftime("%Y-%m-%d")
    n_fin = 0
    for i, r in enumerate(list(rows)):
        if str(r.get("day")) < _today and r.get("partial"):
            rows[i] = _finalize_row(r["day"], r)
            n_fin += 1
    if n_fin and not a.json:
        print("  定稿 %d 个历史日（partial → 完整）" % n_fin)
    rows = save(rows)

    if a.json:
        print(json.dumps(rows[-12:], ensure_ascii=False, indent=1))
    else:
        print()
        print_trend(rows)
    return 0


if __name__ == "__main__":
    sys.exit(main())
