#!/usr/bin/env python3
"""veto.py —— 「假 4K 一票否决」的持久拒绝名单。

2026-12-08（用户红线）：**假 4K 不入库。**
原来的实现是「兜底」：整部剧只有假 4K 时，为了不空集仍然收进来，只记一条
`quality_fallback.jsonl`，等事后洗版。实测这条兜底把 760 条假 4K 放进了库
（例：温暖的弦 S01E01 3840×2160 实测 1.50 Mbps，12-07 入库）。

直接改成「丢候选」会踩另一个坑：整部剧只有假 4K 时，每轮都重新搜一遍源站
（当年实测 2322 次拦截、56 部剧 × 90 轮，把源站配额和产线时间全烧掉）。

所以这里落一份「持久拒绝」：命中过假 4K 否决的 (tmdb, season, ep) 记下来，
队列侧按 TTL（默认 30 天）跳过，既不收脏片、也不反复搜。TTL 到期后允许再试一次
——源站后来补了真 4K 就能自动恢复。
"""
import json
import os
import time

HERE = os.path.dirname(os.path.abspath(__file__))
PATH = os.path.join(HERE, "logs", "fake4k_veto.json")
TTL_DAYS = 30


def _load():
    try:
        return json.load(open(PATH, encoding="utf-8")) or {}
    except Exception:                                          # noqa: BLE001
        return {}


def _save(d):
    try:
        os.makedirs(os.path.dirname(PATH), exist_ok=True)
        tmp = PATH + ".tmp"
        json.dump(d, open(tmp, "w", encoding="utf-8"), ensure_ascii=False)
        os.replace(tmp, PATH)
    except Exception:                                          # noqa: BLE001
        pass


def key_of(tmdb, season, ep):
    return "%s|%s|%s" % (int(tmdb or 0), int(season or 0), int(ep or 0))


def mark(tmdb, season, ep, info=None):
    d = _load()
    k = key_of(tmdb, season, ep)
    if k not in d:
        d[k] = {"ts": int(time.time()), "info": info or {}}
        _save(d)
    return k


def denied(tmdb, season, ep, ttl_days=TTL_DAYS):
    d = _load()
    v = d.get(key_of(tmdb, season, ep))
    if not v:
        return False
    ts = int((v or {}).get("ts") or 0) if isinstance(v, dict) else int(v or 0)
    return (time.time() - ts) < ttl_days * 86400


def stats(ttl_days=TTL_DAYS):
    d = _load()
    now = time.time()
    live = 0
    for v in d.values():
        ts = int((v or {}).get("ts") or 0) if isinstance(v, dict) else int(v or 0)
        if (now - ts) < ttl_days * 86400:
            live += 1
    return {"total": len(d), "active": live, "ttl_days": ttl_days}


if __name__ == "__main__":
    print(json.dumps(stats(), ensure_ascii=False))
