#!/usr/bin/env python3
"""source_stats.py —— 源站效能账本。

2026-12-08 用户口径：「源站 14 个里 8 个能用，但每个源贡献多少集、拒绝率多少、
平均码率多少，完全没有账」——调度是平权轮询，烂源和好源吃一样的并发。

这里只做两件事：
  1. `record(...)`：每次落地/失败写一行（谁、哪条、结果、原因、码率、耗时）；
  2. `report()`：按源聚合出「产出、成功率、拒绝原因分布、中位码率」，
     并给出 0~1 的权重 `weight`（成功率 × 码率归一），供调度排序用。

表结构（建在 tg.db，随备份一起走）：
    source_stat(ts REAL, src TEXT, lane TEXT, tmdb INT, season INT, ep INT,
                result TEXT, reason TEXT, mbps REAL, size INT, secs REAL)

用法：
    python3 source_stats.py                 # 打印近 14 天报表
    python3 source_stats.py --days 3 --json # 机器可读
"""
import argparse
import json
import os
import sqlite3
import statistics
import time
from contextlib import closing

HERE = os.path.dirname(os.path.abspath(__file__))
DB = os.path.join(HERE, "tg.db")

DDL = """create table if not exists source_stat (
    ts      real not null,
    src     text not null,
    lane    text,
    tmdb    integer,
    season  integer,
    ep      integer,
    result  text,
    reason  text,
    mbps    real,
    size    integer,
    secs    real
)"""
IDX = "create index if not exists source_stat_ts on source_stat(ts)"
LOCAL_FAILURES = ('pc_register 登记失败', 'post_ingest 失败', '洗版后 Emby 定向刷新未收敛',
                  'Emby 实测分辨率未收敛', 'teldrive 直读探测失败', '等待收尾锁超时',
                  'manifest 目标越过已领取', 'tg.db.state_key ')


def _conn(write=False):
    con = sqlite3.connect(DB, timeout=30) if write else \
        sqlite3.connect("file:%s?mode=ro" % DB, uri=True, timeout=15)
    if write:
        con.execute(DDL)
        con.execute(IDX)
    return con


def claim_elapsed(job):
    now = time.time()
    for field in ('claimed_at', 'ts'):
        try:
            start = float(job.get(field))
        except (TypeError, ValueError, OverflowError):
            continue
        if 0 < start < now:
            return now - start
    return None


def record(src, lane, tmdb=0, season=0, ep=0, result="ok", reason="",
           mbps=None, size=0, secs=None):
    """写一行。任何异常都不许影响主流程（这是记账，不是闸门）。"""
    if not src:
        return
    try:
        con = _conn(write=True)
        con.execute(
            "insert into source_stat(ts,src,lane,tmdb,season,ep,result,reason,mbps,size,secs)"
            " values(?,?,?,?,?,?,?,?,?,?,?)",
            (time.time(), str(src), str(lane or ""), int(tmdb or 0), int(season or 0),
             int(ep or 0), str(result), str(reason or "")[:120],
             None if mbps is None else float(mbps), int(size or 0),
             None if secs is None else float(secs)))
        con.commit()
        con.close()
    except Exception:                                          # noqa: BLE001
        pass


def report(days=14):
    since = time.time() - days * 86400
    with closing(_conn()) as con:
        rows = con.execute(
            "select src, result, reason, mbps, secs from source_stat where ts>=?", (since,)
        ).fetchall()
    agg = {}
    for src, result, reason, mbps, secs in rows:
        a = agg.setdefault(src, {"n": 0, "ok": 0, "fail": 0, "local_fail": 0, "reasons": {},
                                 "mbps": [], "secs": []})
        a["n"] += 1
        if result == "ok":
            a["ok"] += 1
        else:
            a["fail"] += 1
            if (reason or '').startswith(LOCAL_FAILURES):
                a['local_fail'] += 1
            a["reasons"][reason or "unknown"] = a["reasons"].get(reason or "unknown", 0) + 1
        if result == 'ok' and mbps:
            a["mbps"].append(float(mbps))
        if result == 'ok' and secs is not None and secs > 0:
            a["secs"].append(float(secs))
    if not agg:
        return {"days": days, "sources": {}, "note": "还没有样本"}
    top_mbps = max([statistics.median(v["mbps"]) for v in agg.values() if v["mbps"]] or [1])
    out = {}
    for src, a in agg.items():
        rate = a["ok"] / a["n"] if a["n"] else 0.0
        eligible = a['n'] - a['local_fail']
        score_rate = a['ok'] / eligible if eligible else None
        med = statistics.median(a["mbps"]) if a["mbps"] else 0.0
        out[src] = {
            "n": a["n"], "ok": a["ok"], "fail": a["fail"],
            "success_rate": round(rate, 3),
            'local_failures': a['local_fail'],
            'scored_success_rate': round(score_rate, 3) if eligible else None,
            "median_mbps": round(med, 2),
            "median_secs": round(statistics.median(a["secs"]), 1) if a["secs"] else None,
            "claim_to_finish_samples": len(a["secs"]),
            "top_reasons": dict(sorted(a["reasons"].items(), key=lambda kv: -kv[1])[:3]),
            # 权重：成功率 70% + 码率相对值 30%，烂源自然沉底
            "weight": round(0.7 * score_rate + 0.3 * (med / top_mbps if top_mbps else 0), 3) if eligible else 0.5,
        }
    return {"days": days, "sources": out}


_W = {"t": 0.0, "m": {}, "days": None}


def acquisition_report(days=1, folder=None):
    from ingest_events import ROOT
    from pathlib import Path
    ledger = Path(folder or ROOT) / 'events.sqlite3'
    now = int(time.time())
    query = '''
        SELECT claim.payload, ready.payload, failure.run_id, timing.run_id
        FROM events claim
        LEFT JOIN events ready ON ready.run_id=claim.run_id AND ready.stage='media_ready' AND ready.ts<=?
        LEFT JOIN events failure ON failure.run_id=claim.run_id AND failure.stage='source_download_failed' AND failure.ts<=?
        LEFT JOIN events timing ON timing.run_id=claim.run_id AND timing.stage='downloading' AND timing.ts<=?
        WHERE claim.stage='claimed' AND claim.ts BETWEEN ? AND ?
          AND (ready.run_id IS NOT NULL OR failure.run_id IS NOT NULL)
    '''
    groups = {}
    with closing(sqlite3.connect(ledger.resolve().as_uri() + '?mode=ro', uri=True, timeout=2)) as database:
        for payload, ready, failure, timing in database.execute(query, (now, now, now, now-days*86400, now)):
            claim = json.loads(payload)
            result = json.loads(ready) if ready else {}
            if result.get('local_media') or not claim.get('source_label'):
                continue
            owner = claim.get('sweep_owner') or 'legacy:' + str(claim.get('worker') or 'unknown')
            key = (claim['source_label'], owner)
            group = groups.setdefault(key, dict(source=key[0], owner=owner, media_ready=0,
                                                reported_failures=0, failures_without_timing=0, durations=[]))
            if ready:
                group['media_ready'] += 1
                seconds = result.get('seconds')
                if type(seconds) is int and seconds >= 0:
                    group['durations'].append(seconds)
            elif failure:
                group['reported_failures'] += 1
                group['failures_without_timing'] += int(not timing)
    for group in groups.values():
        durations = group.pop('durations')
        group['median_acquisition_seconds'] = statistics.median(durations) if durations else None
    return [groups[key] for key in sorted(groups)]


def weights(days=14, ttl=600):
    """带缓存的全源权重表（调度热路径每秒可能问很多次）。"""
    now = time.monotonic()
    if _W['days'] != days:
        _W.update(days=days, t=None, m={}, retry=0)
    age = now - _W['t'] if _W['t'] is not None else float('inf')
    if age <= ttl:
        return _W['m']
    if now < _W.get('retry', 0):
        return _W['m'] if age <= 2 * ttl else {}
    try:
        sources = report(days)['sources']
        scores = {name: float(row['weight']) for name, row in sources.items()}
    except Exception:
        _W['retry'] = time.monotonic() + min(30, ttl)
        return _W['m'] if age <= 2 * ttl else {}
    _W.update(t=time.monotonic(), m=scores, retry=0)
    return _W["m"]


def weight(src, days=14):
    """调度用的单源权重；没有样本返回 0.5（中性，不奖励也不惩罚）。"""
    r = report(days)
    v = (r.get("sources") or {}).get(src)
    return float(v["weight"]) if v else 0.5


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--days", type=int, default=14)
    ap.add_argument("--json", action="store_true")
    ap.add_argument('--acquisition', action='store_true', help='按来源和执行端统计媒体就绪及下载失败报告，含扫描和探测耗时')
    a = ap.parse_args()
    if a.acquisition:
        print(json.dumps(acquisition_report(a.days), ensure_ascii=False, indent=1))
        raise SystemExit(0)
    r = report(a.days)
    if a.json:
        print(json.dumps(r, ensure_ascii=False, indent=1))
    else:
        print("=== 源站效能（近 %d 天）===" % a.days)
        if not r["sources"]:
            print("  " + r.get("note", "无样本"))
        for src, v in sorted(r["sources"].items(), key=lambda kv: -kv[1]["weight"]):
            print("  %-24s 样本%3d 成功%3d 失败%3d 成功率%5.1f%% 中位%5.2fMbps 权重%.2f  %s"
                  % (src, v["n"], v["ok"], v["fail"], v["success_rate"] * 100,
                     v["median_mbps"], v["weight"], v["top_reasons"] or ""))
