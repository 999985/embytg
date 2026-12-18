#!/usr/bin/env python3
"""build_fill_targets.py —— 从台账反推「补缺目标」，产出 fill 队列的输入。

## 为什么需要它（2026-11-19）

`build_three_queues.py --lane fill` 读的是 `.autoingest_queue.json`，而那个文件的
生产者是 `autoingest` 链路 —— 该链路早已退役，文件冻结在 11-18 06:27 的 36 条。
后果：fill 队列永远是那 36 条老目标，**新剧缺集永远进不来**。
实测《航海王》(tmdb=37854) 库里只有 S01E01，而 fill 队列里一条都没有。

于是这里补上生产者：直接从 `resource_state`（真源）+ TMDB 季集数算出每部剧缺哪些集。

## 判据

- 只处理「库里已有 ≥1 集」的剧（全新剧走 new 车道，不归 fill）。
- 跳过 Season 00（特别篇）：编号体系不同，补了会污染正片。
- 单季集数 > 800 不凭总数推断编号；只有 TMDB 集号索引完整时才算已播差集，缺索引或缺日期集继续复核。
- `--limit-series` / `--limit-missing-per-series` 可选控制单轮规模；设为 0 表示不限，长连载剧仍可按显式参数分轮推进。

## 用法

    python3 build_fill_targets.py --dry          # 只看统计
    python3 build_fill_targets.py                # 写 .autoingest_queue.json
    python3 build_fill_targets.py --focus 37854 --focus-missing 20
        # 可选专项：把某部剧排到最前，本轮只放 20 集
"""
import argparse
import datetime
import shutil
import tempfile
import json
import os
import re
import sqlite3
import sys
import time
import lane_queue
import urllib.parse
import urllib.request

HERE = os.path.dirname(os.path.abspath(__file__))
DB = os.path.join(HERE, "tg.db")


def load_json(path, default):
    try:
        with open(path, encoding="utf-8") as stream:
            return json.load(stream)
    except (OSError, ValueError, TypeError):
        return default
LEGACY = os.path.join(HERE, ".tmdb_season_cache.json")
CACHE = os.path.join(HERE, ".fill_seasons.json")
RETRY_STATE = os.path.join(HERE, ".fill_unknown.json")
OUT = os.path.join(HERE, ".autoingest_queue.json")
CONF = "/opt/embytg/config.json"
EP_RE = re.compile(r"S(\d{2})E(\d{2,4})", re.I)


def cfg(k):
    try:
        return json.load(open(CONF)).get(k)
    except Exception:                                      # noqa: BLE001
        return None


_CACHE = None
_LOCAL_EP_INDEX = {}
_LOCAL_SEASON_DATES = {}
_LOCAL_EP_CONN = None
_RETRY_STATE = None
_RETRY_DIRTY = [False]
_API_LEFT = [60]
_DEADLINE = [0.0]
RETRY_INITIAL_SEC = 6 * 3600
RETRY_MAX_SEC = 7 * 86400


def _cache_load():
    global _CACHE
    if _CACHE is None:
        try:
            with open(CACHE if os.path.exists(CACHE) else LEGACY, encoding='utf-8') as stream:
                _CACHE = {key: row for key, row in json.load(stream).items()
                          if isinstance(row, dict) and row.get('counts')}
        except FileNotFoundError:
            _CACHE = {}
    return _CACHE


def _cache_save():
    if _CACHE is None:
        return
    with tempfile.NamedTemporaryFile('w', dir=os.path.dirname(CACHE), delete=False) as stream:
        json.dump(_CACHE, stream, ensure_ascii=False)
    os.replace(stream.name, CACHE)


def _local_episode_index(tmdb_id, season):
    """按需读取一季的落盘索引，供 TMDB 缓存过期时做保守回退。"""
    global _LOCAL_EP_INDEX, _LOCAL_EP_CONN
    if _LOCAL_EP_INDEX is None:
        _LOCAL_EP_INDEX = {}
    key = (int(tmdb_id), int(season))
    if key in _LOCAL_EP_INDEX:
        return _LOCAL_EP_INDEX[key]
    result = None
    try:
        if _LOCAL_EP_CONN is None:
            _LOCAL_EP_CONN = sqlite3.connect(
                "file:%s?mode=ro" % DB, uri=True, timeout=10)
        state = _LOCAL_EP_CONN.execute(
            "select s.eps,count(distinct e.ep),min(e.ep),max(e.ep), "
            "sum(case when e.air_date is not null and trim(e.air_date)<>'' "
            "then 1 else 0 end) from catalog_ep_state s "
            "left join catalog_ep e on e.tmdb_id=s.tmdb_id and e.season=s.season "
            "where s.tmdb_id=? and s.season=? group by s.eps",
            key).fetchone()
        if state and state[0] is not None:
            expected = int(state[0] or 0)
            count = int(state[1] or 0)
            first = int(state[2] or 0)
            last = int(state[3] or 0)
            dated = int(state[4] or 0)
            if (expected > 0 and count == expected and first == 1
                    and last == expected and dated == expected):
                rows = _LOCAL_EP_CONN.execute(
                    "select ep,air_date from catalog_ep where tmdb_id=? "
                    "and season=? order by ep", key).fetchall()
                result = {"expected": expected,
                          "dates": {int(ep): air_date for ep, air_date in rows}}
    except (OSError, sqlite3.Error, TypeError, ValueError):
        if _LOCAL_EP_CONN is not None:
            _LOCAL_EP_CONN.close()
            _LOCAL_EP_CONN = None
        result = None
    _LOCAL_EP_INDEX[key] = result
    return result


def _local_cached_season_counts(tmdb_id, season):
    """仅接受完整、有播出日期的本地季索引，避免把部分库当成全集。"""
    key = (int(tmdb_id), int(season))
    row = _local_episode_index(tmdb_id, season)
    if not row:
        return None
    expected = int(row.get("expected") or 0)
    dates = row.get("dates") or {}
    episodes = sorted(int(ep) for ep in dates)
    if (expected <= 0 or len(episodes) != expected
            or episodes != list(range(1, expected + 1))
            or any(not str(dates[ep] or "").strip() for ep in episodes)):
        return None
    _LOCAL_SEASON_DATES["%d|%d" % key] = {
        str(ep): dates[ep] for ep in episodes
    }
    return {int(season): expected}


def _retry_state():
    global _RETRY_STATE
    if _RETRY_STATE is None:
        data = load_json(RETRY_STATE, {})
        rows = data.get("entries") if isinstance(data, dict) else {}
        if not isinstance(rows, dict):
            rows = {}
        _RETRY_STATE = {str(key): dict(value) for key, value in rows.items()
                        if isinstance(value, dict)}
    return _RETRY_STATE


def _retry_due(key, now=None):
    row = _retry_state().get(str(key))
    return not row or float(row.get("next_retry") or 0) <= (time.time() if now is None else now)


def _mark_retry_failure(key, now=None):
    now = time.time() if now is None else float(now)
    rows = _retry_state()
    previous = rows.get(str(key), {})
    attempts = int(previous.get("attempts") or 0) + 1
    delay = min(RETRY_INITIAL_SEC * (2 ** min(attempts - 1, 16)), RETRY_MAX_SEC)
    rows[str(key)] = {"attempts": attempts, "last_attempt": int(now),
                      "next_retry": int(now + delay)}
    _RETRY_DIRTY[0] = True
    return rows[str(key)]


def _clear_retry_success(key):
    if str(key) in _retry_state():
        del _RETRY_STATE[str(key)]
        _RETRY_DIRTY[0] = True


def _prune_retry_state(valid_keys):
    valid = {str(key) for key in valid_keys}
    rows = _retry_state()
    stale = [key for key in rows if key not in valid]
    for key in stale:
        del rows[key]
    if stale:
        _RETRY_DIRTY[0] = True
    return len(stale)


def _retry_save():
    if not _RETRY_DIRTY[0]:
        return
    path = RETRY_STATE
    with tempfile.NamedTemporaryFile('w', dir=os.path.dirname(path), delete=False) as stream:
        json.dump({"updated_at": int(time.time()), "entries": _retry_state()},
                  stream, ensure_ascii=False, separators=(",", ":"))
    os.chmod(stream.name, 0o600)
    os.replace(stream.name, path)
    _RETRY_DIRTY[0] = False


def _retry_scan_key(tmdb_id, season, now=None):
    now = time.time() if now is None else float(now)
    key = "%d|%d" % (tmdb_id, season)
    row = _retry_state().get(key)
    cached = _cache_load().get(key, {})
    cache_ts = float(cached.get("ts") or 0)
    if not row:
        return (0, 1, cache_ts, int(tmdb_id), int(season))
    next_retry = float(row.get("next_retry") or 0)
    if next_retry <= now:
        return (0, 0, float(row.get("last_attempt") or 0), cache_ts,
                int(tmdb_id), int(season))
    return (1, next_retry, int(row.get("attempts") or 0),
            int(tmdb_id), int(season))


def _series_retry_scan_key(tmdb_id, seasons, now=None):
    return min(_retry_scan_key(tmdb_id, season, now) for season in seasons)


def tmdb_season_counts(tmdb_id, season=None):
    """返回 {season: 集数}。

    关键性能点（2026-11-19 实测）：缓存文件 14MB，**每次调用都 json.load + 回写**
    会让 800 部剧跑成 >300s（超时）。现在进程内只加载一次、结束时写一次，
    并且优先按单季缓存键 `<tmdb>|<season>` 命中（现有缓存就是这种键）。
    """
    cache = _cache_load()
    key = "%d|%s" % (tmdb_id, season if season is not None else "all")
    hit = cache.get(key, {})
    previous = {int(number): int(count) for number, count in hit.get('counts', {}).items()}
    ttl = 7 * 86400 if hit.get('historical') else 12 * 3600
    now = time.time()
    if previous and 0 <= now - float(hit.get('ts') or 0) < ttl:
        _clear_retry_success(key)
        return previous

    local = _local_cached_season_counts(tmdb_id, season) if season is not None else None
    if local:
        _clear_retry_success(key)
        return local

    if not _retry_due(key, now):
        return None
    if _API_LEFT[0] <= 0 or now > _DEADLINE[0]:
        return None
    _API_LEFT[0] -= 1
    tok = str(cfg("tmdb_token") or "")
    base = "https://api.themoviedb.org/3/tv/%d" % tmdb_id
    counts = {}
    metadata = {}
    try:
        if season is not None:
            url = base + "/season/%d?language=zh-CN" % season
            req = urllib.request.Request(url, headers={"Authorization": "Bearer " + tok})
            with urllib.request.urlopen(req, timeout=20) as r:
                d = json.loads(r.read())
            if not isinstance(d, dict) or "episodes" not in d:
                _mark_retry_failure(key)
                return None
            eps = d.get("episodes") or []
            counts[int(season)] = len(eps)
            dates = {int(entry['episode_number']): entry.get('air_date') for entry in eps
                     if int(entry.get('episode_number') or 0) > 0}
            if dates:
                metadata['dates'] = dates
                cutoff = (datetime.date.today() - datetime.timedelta(days=90)).isoformat()
                metadata['historical'] = all(day and day < cutoff for day in dates.values())
        else:
            req = urllib.request.Request(base + "?language=zh-CN",
                                         headers={"Authorization": "Bearer " + tok})
            with urllib.request.urlopen(req, timeout=20) as r:
                d = json.loads(r.read())
            if not isinstance(d, dict) or "seasons" not in d:
                _mark_retry_failure(key)
                return None
            for s in d.get("seasons") or []:
                n = int(s.get("season_number") or 0)
                if n > 0:
                    counts[n] = int(s.get("episode_count") or 0)
    except Exception:                                      # noqa: BLE001
        _mark_retry_failure(key)
        return None
    _clear_retry_success(key)
    if season is not None or counts:
        cache[key] = dict(metadata, counts={str(number): count for number, count in counts.items()}, ts=int(time.time()))
        return counts
    return {}


def missing_numbers(tmdb, season, total, existing, review):
    key = '%d|%d' % (tmdb, season)
    dates = (_LOCAL_SEASON_DATES.get(key)
             or _cache_load().get(key, {}).get('dates'))
    if total > 800:
        indexed = {}
        for number, day in (dates or {}).items():
            try:
                episode = int(number)
            except (TypeError, ValueError):
                continue
            if episode > 0:
                indexed[episode] = day
        if len(indexed) != total:
            review.append(dict(tmdb=tmdb, season=season, total=total,
                               reason="incomplete_episode_index", indexed=len(indexed)))
            return []
        today = datetime.date.today().isoformat()
        missing = sorted(episode for episode, day in indexed.items()
                         if day and day <= today and episode not in existing)
        undated = sorted(episode for episode, day in indexed.items()
                         if not day and episode not in existing)
        if undated:
            review.append(dict(tmdb=tmdb, season=season, total=total,
                               reason="missing_air_dates", unresolved=len(undated),
                               sample=undated[:20]))
        return missing
    if dates:
        today = datetime.date.today().isoformat()
        return sorted(int(number) for number, day in dates.items()
                      if day and day <= today and int(number) not in existing)
    return [number for number in range(1, total + 1) if number not in existing]


def load_have():
    con = sqlite3.connect("file:%s?mode=ro" % DB, uri=True, timeout=30)
    rows = con.execute(
        "select tmdb, lib, title, rel from resource_state "
        "where kind='episode' and tmdb is not null and rel is not null").fetchall()
    con.close()
    have = {}
    for tmdb, lib, title, rel in rows:
        m = EP_RE.search(rel or "")
        if not m:
            continue
        sm = re.search(r"/Season\s*(\d+)", rel or "", re.I)
        season = int(sm.group(1)) if sm else int(m.group(1))
        if season == 0:
            continue
        ep = int(m.group(2))
        key = int(tmdb)
        s = have.setdefault(key, {"lib": (lib or "").split("/")[-1], "title": title,
                                  "eps": {}})
        s["eps"].setdefault(season, set()).add(ep)
    return have


def _rotate(seq, limit, span=7200):
    """按轮次旋转窗口，保证每一集都会轮到，而不是永远只补最前面几集。

    2026-12-05（谜案拼图 S01E21）：被平台删消息退回的集，集号往往排在缺口
    列表靠后（前面还有更早的洞），而长连载桶每轮只放 8 集、普通季只放 50 集，
    固定从头取 → 靠后的集永远排不进 → 「退回重下」实际上永远等不到。
    按 2 小时间隔轮转起点，ceil(len/limit) 轮内每一集都必然出现在窗口里。
    """
    if not seq or limit <= 0 or limit >= len(seq):
        return list(seq)
    off = ((int(time.time()) // span) * limit) % len(seq)
    rot = list(seq)[off:] + list(seq)[:off]
    return rot[:limit]


def preserve_unknown_targets(items, unknown_keys, previous_items, current_items=()):
    """保留无法从 TMDB 确认的季，避免暂时故障被当成已补齐。"""
    normalized = {(str(tmdb), int(season)) for tmdb, season in unknown_keys}
    kept = list(items)
    present = {(str(item.get("tmdb") or ""), int(item.get("season") or 0))
               for item in kept}
    for source in (current_items, previous_items):
        for item in source or ():
            key = (str(item.get("tmdb") or ""), int(item.get("season") or 0))
            if key not in normalized or key in present:
                continue
            missing = sorted({int(ep) for ep in item.get("missing") or []})
            if not missing:
                continue
            restored = dict(item)
            # 归一化类型：旧快照里 tmdb 可能是字符串，混排 sorted() 会 TypeError
            try:
                restored["tmdb"] = int(item.get("tmdb"))
            except (TypeError, ValueError):
                restored["tmdb"] = str(item.get("tmdb") or "")
            restored["season"] = int(item.get("season") or 0)
            restored["missing"] = missing
            restored["total_missing"] = max(int(item.get("total_missing") or 0), len(missing))
            restored["fill_unknown"] = True
            kept.append(restored)
            present.add(key)
    return kept


def merge_fill_rebuild(items, before_items, latest_items, limit, current_fill_items=()):
    def identity(item):
        return str(item.get("tmdb") or ""), int(item.get("season") or 0)

    built = {identity(item): dict(item) for item in items}
    before = {identity(item): item for item in before_items}
    latest = {identity(item): item for item in latest_items}
    current_fill = {identity(item): item for item in current_fill_items}
    concurrent_additions = []
    for item_key, old in before.items():
        current = latest.get(item_key)
        if current is None:
            built.pop(item_key, None)
            continue
        valid_missing = set(map(int, (rebuilt_item := built.get(item_key, {})).get("missing") or []))
        completed = set(map(int, old.get("missing") or [])) - set(map(int, current.get("missing") or []))
        added = set(map(int, current.get("missing") or [])) - set(map(int, old.get("missing") or []))
        if item_key in built:
            missing = valid_missing
            built[item_key]["missing"] = sorted((missing - completed) | added)
            if not built[item_key]["missing"]:
                built.pop(item_key)
    for item_key, current in latest.items():
        if item_key in before:
            continue
        if item_key in current_fill:
            authoritative = current_fill[item_key]
            addition = dict(current)
            addition["missing"] = sorted(set(map(int, authoritative.get("missing") or [])))
            if addition["missing"]:
                concurrent_additions.append(addition)
            continue
        if item_key not in built:
            concurrent_additions.append(dict(current))
    merged = concurrent_additions + list(built.values())
    return merged if limit <= 0 else merged[:limit]


def select_fill_items(focus_items, unknown_items, known_items, limit):
    if limit > 0:
        available = max(0, limit - len(focus_items) - len(unknown_items))
        selected_known = _rotate(known_items, available, span=21600) if available else []
    else:
        selected_known = known_items
    items = focus_items + unknown_items + selected_known
    preserved_unknown = sum(1 for item in items if item.get("fill_unknown"))
    publish_limit = (max(limit, len(focus_items) + preserved_unknown)
                     if limit > 0 else 0)
    return items, publish_limit


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--limit-series", type=int, default=0,
                    help="每轮最多发布的剧季数；0=不限")
    ap.add_argument("--limit-missing-per-series", type=int, default=0,
                    help="每个剧季每轮最多发布的缺集数；0=不限")
    ap.add_argument("--focus", type=int, default=0, help="强制排到最前的 tmdb id")
    ap.add_argument("--focus-missing", type=int, default=0,
                    help="focus 剧本本轮最多放几集；0=不限")
    ap.add_argument("--api-budget", type=int, default=60, help="单轮最多打几次 TMDB")
    ap.add_argument("--time-budget", type=int, default=120, help="单轮最多跑几秒")
    ap.add_argument("--dry", action="store_true")
    a = ap.parse_args()

    _API_LEFT[0] = a.api_budget
    _DEADLINE[0] = time.time() + a.time_budget
    output_snapshot = load_json(OUT, {})
    have = load_have()
    valid_retry_keys = {"%d|%d" % (tmdb, season)
                        for tmdb, series in have.items() for season in series["eps"]}
    pruned_retry = _prune_retry_state(valid_retry_keys)
    items = []
    review = []
    unknown = set()
    # focus 剧必须最先算：否则 800 部剧的扫描会先把 TMDB 预算吃光，
    # 轮到它时预算为 0 → 算出「无缺口」（2026-11-19 实测踩到）。
    focus_items = []
    if a.focus and a.focus in have:
        sfs = have[a.focus]
        for season in sorted(sfs["eps"]):
            cnt = tmdb_season_counts(a.focus, season)
            if cnt is None or season not in cnt:
                unknown.add((str(a.focus), int(season)))
                continue
            total = int(cnt[season])
            miss = missing_numbers(a.focus, season, total, sfs['eps'][season], review)
            if miss:
                focus_items.append({"tmdb": a.focus, "lib": sfs["lib"], "dir": sfs["title"],
                                    "series": (sfs["title"] or "").split(" (")[0],
                                    "season": season, "missing": miss,
                                    "total_missing": len(miss)})
                break                     # 长连载剧一次只推进一个季，补齐再下一季
        if a.focus_missing:
            for x in focus_items:
                x["missing"] = x["missing"][: a.focus_missing]
        print("  focus %d: %d 季有缺口，本轮 %d 集" % (
            a.focus, len(focus_items), sum(len(x["missing"]) for x in focus_items)),
            file=sys.stderr, flush=True)

    done = 0
    scan_now = time.time()
    for tmdb in sorted(have, key=lambda series: _series_retry_scan_key(
            series, have[series]["eps"], scan_now)):
        s = have[tmdb]
        if tmdb == a.focus:
            continue
        done += 1
        if done % 100 == 0:
            print("  …已扫 %d 部（API 余 %d）" % (done, _API_LEFT[0]), file=sys.stderr, flush=True)
        for season in sorted(s["eps"], key=lambda season: _retry_scan_key(tmdb, season, scan_now)):
            counts = tmdb_season_counts(tmdb, season)
            if counts is None or season not in counts:
                unknown.add((str(tmdb), int(season)))
                continue
            total = int(counts[season])
            have_eps = s["eps"][season]
            missing = missing_numbers(tmdb, season, total, have_eps, review)
            if not missing:
                continue
            items.append({
                "tmdb": tmdb, "lib": s["lib"], "dir": s["title"],
                "series": (s["title"] or "").split(" (")[0],
                "season": season, "missing": _rotate(missing, a.limit_missing_per_series),
                "total_missing": len(missing),
            })
    current_fill_items = load_json(os.path.join(HERE, ".gha_queue_fill.json"), {}).get("items") or []
    items = preserve_unknown_targets(items, unknown, output_snapshot.get("items") or [], current_fill_items)
    def _target_sort_key(row):
        return (str(row.get("tmdb") or ""), int(row.get("season") or 0))

    unknown_items = sorted((item for item in items if item.get("fill_unknown")),
                           key=_target_sort_key)
    known_items = sorted((item for item in items if not item.get("fill_unknown")),
                         key=_target_sort_key)
    items, publish_limit = select_fill_items(
        focus_items, unknown_items, known_items, a.limit_series)
    preserved_unknown = sum(1 for item in items if item.get("fill_unknown"))
    print('  长季待复核 %d 个' % len(review))
    if unknown:
        print('  TMDB 未确认 %d 个剧季，沿用旧补集 %d 个' % (len(unknown), preserved_unknown),
              file=sys.stderr)

    total_eps = sum(len(x["missing"]) for x in items)
    print("  系列 %d 个 / 缺集 %d 集" % (len(items), total_eps))
    for x in items[:5]:
        print("   %-24s S%02d 缺 %d（本轮 %d）" % (x["series"][:24], x["season"],
                                                x["total_missing"], len(x["missing"])))
    if a.focus:
        f = next((x for x in items if x["tmdb"] == a.focus), None)
        print("  focus %s: %s" % (a.focus, ("S%02d 本轮 %d 集" % (f["season"], len(f["missing"]))) if f else "无缺口"))

    if a.dry:
        return 0
    _cache_save()
    _retry_save()
    if os.path.exists(OUT):
        shutil.copyfile(OUT, OUT + '.bak.%s' % time.strftime('%H%M'))
    meta = {"ts": int(time.time()), "source": "build_fill_targets.py",
            "series": len(items), "episodes": total_eps, "review": review,
            "unknown_seasons": [{"tmdb": int(tmdb), "season": season,
                                  "attempts": int(_retry_state().get("%s|%s" % (tmdb, season), {}).get("attempts") or 0),
                                  "next_retry": _retry_state().get("%s|%s" % (tmdb, season), {}).get("next_retry")}
                                 for tmdb, season in sorted(unknown)],
            "retry_state_pruned": pruned_retry}
    with lane_queue.queue_lock():
        current = load_json(OUT, {})
        published = merge_fill_rebuild(items, output_snapshot.get("items") or [],
                                       current.get("items") or [], publish_limit,
                                       current_fill_items)
        lane_queue.write_queue(OUT, {**meta, "items": published})
    print("  已写 %s（系列 %d / 缺集 %d）" % (OUT, len(published),
                                               sum(len(x.get("missing") or []) for x in published)))
    return 0


if __name__ == "__main__":
    sys.exit(main())
