#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""catalog_ep_backfill.py —— 单集级元数据：每集标题 / 播出日期 / 简介 / 时长 / 剧照。

用户反馈（2026-12-07）：
  「详情页只有第几季第几集有没有资源，看不到这集叫什么、什么时候播」
  —— 之前 catalog 只到「季数 / 总集数」，单集信息要现查 TMDB。
  这一版把 /tv/{id}/season/{n} 的结果落到我们自己的库（catalog_ep），详情页不再现查 API。

表：
  catalog_ep(tmdb_id, kind, season, ep, name, air_date, overview, runtime, still,
             primary key(tmdb_id, season, ep))
  catalog_ep_state(tmdb_id, season, fetched_at, eps)   —— 只做断点续跑，接口不读它

用法：
  python3 catalog_ep_backfill.py                       # 全量补（约 6.5k 次请求，8 并发 5-10 分钟）
  python3 catalog_ep_backfill.py --limit 50            # 只补 50 部
  python3 catalog_ep_backfill.py --only-tmdb 1396,456  # 指定剧
  python3 catalog_ep_backfill.py --parallel 6 --force  # 6 并发、已有的也重抓

写库策略：抓取在 6-8 个线程里跑，写库只在主线程，每部剧一个短事务
（先按季 delete 再 insert），WAL 下不长时间持锁，不和别的 lane 抢 tg.db。
"""
import argparse
import json
import os
import sqlite3
import sys
import time
import urllib.error
import urllib.parse
import urllib.request

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
DB = os.path.join(HERE, "tg.db")

SEASON_URL = "/tv/%d/season/%d"


def ensure_tables(c):
    c.execute("""create table if not exists catalog_ep(
        tmdb_id integer not null,
        kind    text not null default 'tv',
        season  integer not null,
        ep      integer not null,
        name    text,
        air_date text,
        overview text,
        runtime integer,
        still   text,
        primary key(tmdb_id, season, ep))""")
    c.execute("""create table if not exists catalog_ep_state(
        tmdb_id integer not null,
        season  integer not null,
        fetched_at real,
        eps     integer,
        primary key(tmdb_id, season))""")
    c.commit()


def _tmdb(path, **q):
    import embytg_conf as C
    tok = C.cfg("tmdb_token")
    api = (C.cfg("tmdb_api") or "https://api.themoviedb.org/3").rstrip("/")
    q.setdefault("language", "zh-CN")
    url = api + path + "?" + urllib.parse.urlencode(q)
    last = None
    for attempt in range(3):
        try:
            r = urllib.request.Request(url, headers={"Authorization": "Bearer %s" % tok,
                                                    "accept": "application/json"})
            return json.loads(urllib.request.urlopen(r, timeout=30).read().decode())
        except urllib.error.HTTPError as e:
            last = e
            if e.code not in (429, 500, 502, 503, 504):
                raise
        except Exception as e:                                 # noqa: BLE001
            last = e
        time.sleep(1.5 * (attempt + 1))
    raise last or RuntimeError("tmdb request failed: %s" % url)


def fetch_show(tid, seasons):
    """抓一部剧的全部正季（1..seasons，跳过 0 特别篇）。返回 (rows, states)。"""
    rows, states = [], []
    for n in range(1, seasons + 1):
        try:
            d = _tmdb(SEASON_URL % (tid, n))
        except urllib.error.HTTPError as e:
            # 404 = TMDB 没这一季（catalog 的季数比实际多），记永久缺失，别每次重试
            states.append((tid, n, -1.0 if e.code == 404 else 0.0, -1))
            if e.code != 404:
                print("    ! tv/%d S%d: %s" % (tid, n, str(e)[:70]))
            continue
        except Exception as e:                                 # noqa: BLE001
            states.append((tid, n, 0.0, -1))                   # 0 = 这一季抓失败，下轮重试
            print("    ! tv/%d S%d: %s" % (tid, n, str(e)[:70]))
            continue
        eps = d.get("episodes") or []
        for e in eps:
            en = int(e.get("episode_number") or 0)
            if en <= 0:
                continue
            rows.append((tid, "tv", n, en,
                         (e.get("name") or "")[:200],
                         e.get("air_date") or "",
                         (e.get("overview") or "")[:600],
                         int(e.get("runtime") or 0),
                         e.get("still_path") or ""))
        states.append((tid, n, time.time(), len(eps)))
    return rows, states


def write_show(c, tid, rows, states):
    """一部剧一个短事务：按季覆盖，避免 TMDB 集数变少后留脏行。"""
    with c:
        for (_, s, _, _) in states:
            c.execute("delete from catalog_ep where tmdb_id=? and season=?", (tid, s))
        if rows:
            c.executemany("insert or replace into catalog_ep"
                          "(tmdb_id,kind,season,ep,name,air_date,overview,runtime,still) "
                          "values(?,?,?,?,?,?,?,?,?)", rows)
        c.executemany("insert or replace into catalog_ep_state"
                      "(tmdb_id,season,fetched_at,eps) values(?,?,?,?)", states)


def pending(c, only, force):
    sql = ("select c.tmdb_id, c.seasons from catalog c "
           "where c.kind='tv' and c.enriched>0 and coalesce(c.seasons,0)>0")
    args = []
    if only:
        sql += " and c.tmdb_id in (%s)" % ",".join("?" * len(only))
        args = list(only)
    if not force:
        sql += (" and (select count(*) from catalog_ep_state s where s.tmdb_id=c.tmdb_id"
                " and s.fetched_at<>0 and s.season between 1 and c.seasons) < c.seasons")
    sql += " order by c.seasons asc, c.tmdb_id"
    return c.execute(sql, args).fetchall()


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--limit", type=int, default=0, help="只补 N 部（0=全部）")
    ap.add_argument("--parallel", type=int, default=8, help="抓取并发（默认 8）")
    ap.add_argument("--only-tmdb", default="", help="只补这些 tmdb id，逗号分隔")
    ap.add_argument("--force", action="store_true", help="已抓过的也重抓")
    a = ap.parse_args()

    only = [int(x) for x in a.only_tmdb.replace("，", ",").split(",") if x.strip().isdigit()]
    c = sqlite3.connect(DB, timeout=30)
    c.execute("pragma busy_timeout=30000")
    ensure_tables(c)
    shows = pending(c, only, a.force)
    if a.limit and a.limit > 0:
        shows = shows[:a.limit]
    total_seasons = sum(s for _, s in shows)
    print("  待补 %d 部剧 / %d 季，%d 并发" % (len(shows), total_seasons, a.parallel))
    if not shows:
        c.close()
        return

    from concurrent.futures import ThreadPoolExecutor, as_completed
    t0 = time.time()
    done = fail = n_eps = n_ssn = 0
    with ThreadPoolExecutor(max_workers=max(1, a.parallel)) as ex:
        futs = {ex.submit(fetch_show, t, s): (t, s) for t, s in shows}
        for fu in as_completed(futs):
            tid, s = futs[fu]
            try:
                rows, states = fu.result()
                write_show(c, tid, rows, states)
                n_eps += len(rows)
                n_ssn += sum(1 for x in states if x[2] > 0)
                done += 1
            except Exception as e:                             # noqa: BLE001
                fail += 1
                print("    ! write tv/%d: %s" % (tid, str(e)[:80]))
            if done % 25 == 0 and done:
                dt = time.time() - t0
                print("  已补 %d/%d 部 · %d 季 · %d 集 · 失败 %d · %.1f 部/s · 剩约 %.1f 分钟"
                      % (done, len(shows), n_ssn, n_eps, fail, done / dt,
                         (len(shows) - done) * dt / done / 60))
    print("  完成：%d 部 / %d 季 / %d 集，失败 %d，用时 %.1f 分钟"
          % (done, n_ssn, n_eps, fail, (time.time() - t0) / 60))
    print("  catalog_ep 现有 %d 行，状态表 %d 行" % (
        c.execute("select count(*) from catalog_ep").fetchone()[0],
        c.execute("select count(*) from catalog_ep_state where fetched_at>0").fetchone()[0]))
    c.close()


if __name__ == "__main__":
    main()
