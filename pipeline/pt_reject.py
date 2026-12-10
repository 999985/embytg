#!/usr/bin/env python3
"""pt_reject.py —— PT 种子的「确定性拒绝」记忆（按种子 id，TTL 30 天）。

为什么需要
----------
`pt_ingest` 会按地板线/片长把不合格的种拒掉，但**不记**这件事。
实测 2026-12-10：玫瑰丛生 S01E17（About Love 2026 S01E17 2160p，0.92GB）
ffprobe 实测 3840x1606 / 2658.9s / 2.97 Mbps < 2160p 地板 3.0 → 拒收；
`pt_b9_watch.log` 里同一条已经下过 **4 次**，每次都是「下完 → 探测 → 拒收」，
`pt_fill.py` 的 dry 列表里它还在（下次 --apply 就是第 5 次）。

同一个种子不会因为再下一次就变得合格（码率/片长是文件属性），
所以按种子 id 落一份持久拒绝，pick 阶段直接跳过。
换一个更好的种（不同 id）不受影响 —— 这正是我们要的：等更高码率的版本。

与 veto.py 的区别
----------------
veto 记的是 (tmdb, season, ep)（整部剧只有假 4K），会连带影响 HTTP 车道；
这里记的是**某个种子**，只影响 PT 取种，不动其它源。
"""
import json
import os
import time

HERE = os.path.dirname(os.path.abspath(__file__))
PATH = os.path.join(HERE, "logs", "pt_reject.json")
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
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(d, f, ensure_ascii=False, sort_keys=True)
        os.replace(tmp, PATH)
    except Exception:                                          # noqa: BLE001
        pass


def _key(tid):
    return str(tid or "").strip()


def mark(tid, reason, **info):
    """记一条确定性拒绝（同 id 已存在则保留首次时间，只刷新原因）。"""
    k = _key(tid)
    if not k:
        return ""
    d = _load()
    old = d.get(k) or {}
    d[k] = {"ts": int(old.get("ts") or time.time()),
            "reason": str(reason or "")[:200],
            "info": {**(old.get("info") or {}), **info}}
    _save(d)
    return k


def get(tid):
    v = _load().get(_key(tid))
    if not isinstance(v, dict):
        return None
    if (time.time() - int(v.get("ts") or 0)) >= TTL_DAYS * 86400:
        return None
    return v


def denied(tid, ttl_days=TTL_DAYS):
    v = _load().get(_key(tid))
    if not isinstance(v, dict):
        return False
    return (time.time() - int(v.get("ts") or 0)) < ttl_days * 86400


def reason_of(tid):
    v = get(tid) or {}
    return (v.get("reason") or "")[:80]


def stats(ttl_days=TTL_DAYS):
    d = _load()
    now = time.time()
    live = sum(1 for v in d.values()
               if isinstance(v, dict) and (now - int(v.get("ts") or 0)) < ttl_days * 86400)
    return {"total": len(d), "active": live, "ttl_days": ttl_days}


if __name__ == "__main__":
    print(json.dumps(stats(), ensure_ascii=False))
