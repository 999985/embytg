#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""catalog_enrich.py —— 把目录补成「自己的库」：类型、评分、时长、季集数、简介、海报。

用户反馈（2026-12-07）：
  「没有库自己建啊」「只有一点点类似，完全没别人的好用」
  —— 上一版只有「标题+资源数」，没有类型/评分/季集/详情，筛选只能按 TV/MOVIE。
  这一版把 TMDB 的元数据真正落到我们自己的库里（catalog 表），页面不再现查 API。

补的字段：
  genres, vote, runtime, seasons, eps_total, status, lang, homepage, tagline, backdrop

用法：
  python3 catalog_enrich.py --limit 500        # 增量补 500 条
  python3 catalog_enrich.py --loop            # 反复补，直到没有缺的
"""
import argparse
import json
import os
import re
import sqlite3
import sys
import time
import urllib.parse
import urllib.request

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
DB = os.path.join(HERE, "tg.db")

COLS = {
    "genres": "text", "vote": "real", "runtime": "integer",
    "seasons": "integer", "eps_total": "integer", "status": "text",
    "lang": "text", "tagline": "text", "backdrop": "text", "enriched": "real",
}


def ensure_cols(c):
    have = {r[1] for r in c.execute("pragma table_info(catalog)")}
    for k, t in COLS.items():
        if k not in have:
            c.execute("alter table catalog add column %s %s" % (k, t))
    c.commit()


def _tmdb(path, **q):
    import embytg_conf as C
    tok = C.cfg("tmdb_token")
    api = (C.cfg("tmdb_api") or "https://api.themoviedb.org/3").rstrip("/")
    q.setdefault("language", "zh-CN")
    url = api + path + "?" + urllib.parse.urlencode(q)
    r = urllib.request.Request(url, headers={"Authorization": "Bearer %s" % tok,
                                            "accept": "application/json"})
    return json.loads(urllib.request.urlopen(r, timeout=30).read().decode())


def one(c, tid, kind):
    d = _tmdb("/%s/%d" % (kind, tid))
    genres = ",".join(g.get("name", "") for g in (d.get("genres") or []))
    if kind == "movie":
        runtime = int(d.get("runtime") or 0)
        seasons = eps = 0
        date = d.get("release_date") or ""
    else:
        runtime = int((d.get("episode_run_time") or [0])[0] or 0)
        ss = d.get("seasons") or []
        seasons = len([s for s in ss if (s.get("season_number") or 0) > 0])
        eps = int(sum(s.get("episode_count") or 0 for s in ss if (s.get("season_number") or 0) > 0))
        date = d.get("first_air_date") or ""
    c.execute("update catalog set genres=?, vote=?, runtime=?, seasons=?, eps_total=?, status=?, "
              "lang=?, tagline=?, backdrop=?, overview=coalesce(nullif(overview,''),?), "
              "poster=case when poster like 'local:%%' then poster else coalesce(nullif(?,''),poster) end, "
              "date=coalesce(nullif(date,''),?), enriched=? "
              "where tmdb_id=? and kind=?",
              (genres, float(d.get("vote_average") or 0), runtime, seasons, eps,
               d.get("status") or "", d.get("original_language") or "",
               (d.get("tagline") or "")[:200], d.get("backdrop_path") or "",
               (d.get("overview") or "")[:1200], d.get("poster_path") or "", date,
               time.time(), tid, kind))


def _fetch(tid, kind, d=None):
    if d is None:
        d = _tmdb("/%s/%d" % (kind, tid))
    genres = ",".join(g.get("name", "") for g in (d.get("genres") or []))
    if kind == "movie":
        runtime = int(d.get("runtime") or 0); seasons = eps = 0
        date = d.get("release_date") or ""
    else:
        runtime = int((d.get("episode_run_time") or [0])[0] or 0)
        ss = d.get("seasons") or []
        seasons = len([x for x in ss if (x.get("season_number") or 0) > 0])
        eps = int(sum(x.get("episode_count") or 0 for x in ss if (x.get("season_number") or 0) > 0))
        date = d.get("first_air_date") or ""
    return dict(tid=tid, kind=kind, genres=genres, vote=float(d.get("vote_average") or 0),
                runtime=runtime, seasons=seasons, eps=eps, status=d.get("status") or "",
                lang=d.get("original_language") or "", tagline=(d.get("tagline") or "")[:200],
                backdrop=d.get("backdrop_path") or "", over=(d.get("overview") or "")[:1200],
                poster=d.get("poster_path") or "", date=date)


def _write(c, r):
    c.execute("update catalog set genres=?, vote=?, runtime=?, seasons=?, eps_total=?, status=?, "
              "lang=?, tagline=?, backdrop=?, overview=coalesce(nullif(overview,''),?), "
              "poster=case when poster like 'local:%%' then poster else coalesce(nullif(?,''),poster) end, "
              "date=coalesce(nullif(date,''),?), enriched=? where tmdb_id=? and kind=?",
              (r["genres"], r["vote"], r["runtime"], r["seasons"], r["eps"], r["status"],
               r["lang"], r["tagline"], r["backdrop"], r["over"], r["poster"],
               r["date"], time.time(), r["tid"], r["kind"]))


def fetch_one(tid, kind, apply=True):
    """补/刷单条（--fetch-one 用）：catalog 里没有就先插，再落 enrich 字段。

    与批量路径的差别只有两点：① 没有目录行时先插一条 tmdb 行；
    ② date 还是「年-01-01」占位时用 TMDB 的首播/上映日覆盖。
    """
    d = _tmdb("/%s/%d" % (kind, tid))
    r = _fetch(tid, kind, d)
    title = d.get("name") or d.get("title") or ""
    date = r["date"] or ""
    c = sqlite3.connect(DB, timeout=60)
    ensure_cols(c)
    cur = c.execute("select title, date, poster, enriched from catalog where tmdb_id=? and kind=?",
                    (tid, kind)).fetchone()
    if cur is None:
        c.execute("insert into catalog(tmdb_id,kind,title,orig_title,date,poster,overview,source,"
                  "popularity,vote,updated) values(?,?,?,?,?,?,?,?,?,?,?)",
                  (tid, kind, title, d.get("original_name") or d.get("original_title") or "",
                   date, r["poster"], r["over"][:600], "tmdb",
                   float(d.get("popularity") or 0), r["vote"], time.time()))
        action = "insert"
    else:
        action = "update"
    _write(c, r)
    if cur is not None and date and re.match(r"^\d{4}-01-01$", cur[1] or ""):
        c.execute("update catalog set date=? where tmdb_id=? and kind=?", (date, tid, kind))
    if not apply:
        c.rollback()
        print("[dry] %s %s/%d  %s (%s)  genres=%s vote=%.1f seasons=%d eps=%d -> 未写库"
              % (action, kind, tid, title, date, r["genres"], r["vote"], r["seasons"], r["eps"]))
        c.close()
        return 0
    c.commit()
    got = c.execute("select title,date,genres,vote,runtime,seasons,eps_total,status,lang,"
                    "enriched,substr(overview,1,40) from catalog where tmdb_id=? and kind=?",
                    (tid, kind)).fetchone()
    c.close()
    print(json.dumps({"ok": True, "action": action, "tmdb": tid, "kind": kind,
                      "title": got[0], "date": got[1], "genres": got[2], "vote": got[3],
                      "runtime": got[4], "seasons": got[5], "eps": got[6],
                      "status": got[7], "lang": got[8], "enriched": got[9],
                      "overview": got[10]}, ensure_ascii=False))
    return 0


def run_parallel(workers=8, batch=200):
    from concurrent.futures import ThreadPoolExecutor, as_completed
    c = sqlite3.connect(DB, timeout=60)
    ensure_cols(c)
    print("  wait %d 条, %d workers" % (c.execute(
        "select count(*) from catalog where enriched is null").fetchone()[0], workers))
    done = fail = 0
    while True:
        rows = c.execute("select tmdb_id,kind from catalog where enriched is null limit ?", (batch,)).fetchall()
        if not rows:
            break
        t0 = time.time()
        with ThreadPoolExecutor(max_workers=workers) as ex:
            futs = {ex.submit(_fetch, t, k): (t, k) for t, k in rows}
            for fu in as_completed(futs):
                t, k = futs[fu]
                try:
                    _write(c, fu.result()); done += 1
                except Exception:                              # noqa: BLE001
                    c.execute("update catalog set enriched=-1 where tmdb_id=? and kind=?", (t, k))
                    fail += 1
        c.commit()
        print("  ok=%d fail=%d (%.1fs)" % (done, fail, time.time() - t0))
    print("  done: ok=%d fail=%d" % (done, fail))
    c.close()


def run(limit, loop):
    c = sqlite3.connect(DB, timeout=40)
    ensure_cols(c)
    total = c.execute("select count(*) from catalog where enriched is null").fetchone()[0]
    print("  待补 %d 条" % total)
    done = fail = 0
    while True:
        rows = c.execute("select tmdb_id,kind from catalog where enriched is null limit %d" % limit).fetchall()
        if not rows:
            break
        for tid, kind in rows:
            try:
                one(c, tid, kind)
                done += 1
            except Exception as e:                             # noqa: BLE001
                fail += 1
                c.execute("update catalog set enriched=? where tmdb_id=? and kind=?",
                          (-1.0, tid, kind))       # -1 = 补过但失败，别无限重试
                if fail % 20 == 0:
                    print("  ...失败 %d 次（最后一次：%s）" % (fail, str(e)[:60]))
            if done % 100 == 0 and done:
                c.commit()
                print("  已补 %d / 失败 %d" % (done, fail))
            time.sleep(0.05)
        c.commit()
        if not loop:
            break
    print("  完成：补 %d 条、失败 %d 条" % (done, fail))
    print("  剩余未补 %d" % c.execute("select count(*) from catalog where enriched is null").fetchone()[0])
    c.close()


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--limit", type=int, default=400)
    ap.add_argument("--loop", action="store_true")
    ap.add_argument("--parallel", action="store_true")
    ap.add_argument("--workers", type=int, default=8)
    ap.add_argument("--fetch-one", nargs=2, metavar=("TMDB", "KIND"),
                    help="只补一条：--fetch-one 4114 tv [--dry]")
    ap.add_argument("--dry", action="store_true", help="配合 --fetch-one：只打印不写库")
    a = ap.parse_args()
    if a.fetch_one:
        tid, kind = a.fetch_one
        sys.exit(fetch_one(int(tid), kind, apply=not a.dry))
    if a.parallel:
        run_parallel(a.workers)
    else:
        run(a.limit, a.loop)
