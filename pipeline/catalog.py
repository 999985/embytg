#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""catalog.py —— 片库目录（对标 EMOS /video 的数据层）。

用户要求（2026-12-07）：「我要 1 比 1 仿照那种功能」。

EMOS /video 的模型其实很简单：
  一张「标题目录」（来自 TMDB/TODB 同步）× 每个标题在库里有多少资源 → 卡片上写
  「N 资源」或「无资源」，再配 TV/MOVIE/TMDB/TODB/有媒体 这些筛选。

我们照这个模型做：
  catalog  表：tmdb_id + type + 标题 + 日期 + 海报 + 简介 + 来源
  资源数   ：拿 resource_state 里的 {tmdb=N} 直接数（电影=文件数，剧=集数）
  收藏：fav 表，点一下就落库

用法：
  python3 catalog.py --sync            # 从 TMDB 拉热门/即将上映/在播 + 补库里已有的元数据
  python3 catalog.py --stats           # 看目录规模
"""
import argparse
import hashlib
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
LANGS = ("zh-CN", "en-US")


def digest(value):
    """Return a stable, opaque identifier for telemetry keys."""
    return hashlib.sha256(str(value).encode("utf-8")).hexdigest()[:32]


def encode(value):
    """Encode a compact JSON payload for internal catalog telemetry."""
    return json.dumps(value, ensure_ascii=False, separators=(",", ":"))

SCHEMA = """
create table if not exists catalog(
  tmdb_id integer not null, kind text not null,      -- movie / tv
  title text, orig_title text, date text,
  poster text, overview text, source text,           -- tmdb / todb / library
  popularity real, vote real, updated real,
  primary key(tmdb_id, kind));
create index if not exists idx_catalog_kind on catalog(kind);
create table if not exists cat_fav(tmdb_id integer, kind text, ts real, primary key(tmdb_id,kind));
"""


def conn():
    c = sqlite3.connect(DB, timeout=30)
    c.executescript(SCHEMA)
    return c


def _tmdb(path, lang="zh-CN", **q):
    import embytg_conf as C
    tok = C.cfg("tmdb_token")
    api = (C.cfg("tmdb_api") or "https://api.themoviedb.org/3").rstrip("/")
    q.setdefault("language", lang)
    url = api + path + "?" + urllib.parse.urlencode(q)
    r = urllib.request.Request(url, headers={"Authorization": "Bearer %s" % tok,
                                            "accept": "application/json"})
    return json.loads(urllib.request.urlopen(r, timeout=30).read().decode())


def _row(it):
    kind = it.get("media_type") or ("tv" if it.get("first_air_date") else "movie")
    if kind not in ("movie", "tv"):
        return None
    return (int(it["id"]), kind,
            it.get("title") or it.get("name") or "",
            it.get("original_title") or it.get("original_name") or "",
            it.get("release_date") or it.get("first_air_date") or "",
            it.get("poster_path") or "",
            (it.get("overview") or "")[:600],
            "tmdb",
            float(it.get("popularity") or 0),
            float(it.get("vote_average") or 0),
            time.time())


def _upsert(c, rows):
    c.executemany(
        "insert into catalog(tmdb_id,kind,title,orig_title,date,poster,overview,source,popularity,vote,updated) "
        "values(?,?,?,?,?,?,?,?,?,?,?) "
        "on conflict(tmdb_id,kind) do update set title=excluded.title, orig_title=excluded.orig_title, "
        "date=excluded.date, poster=excluded.poster, overview=excluded.overview, "
        "popularity=excluded.popularity, vote=excluded.vote, updated=excluded.updated",
        [r for r in rows if r])


ENDPOINTS = [
    ("/trending/all/day", {}),
    ("/trending/all/week", {}),
    ("/movie/popular", {}),
    ("/movie/now_playing", {"region": "CN"}),
    ("/movie/upcoming", {"region": "CN"}),
    ("/tv/popular", {}),
    ("/tv/on_the_air", {}),
    ("/tv/top_rated", {}),
    ("/movie/top_rated", {}),
]


def sync(pages=3):
    c = conn()
    n = 0
    for path, extra in ENDPOINTS:
        for p in range(1, pages + 1):
            try:
                d = _tmdb(path, page=p, **extra)
            except Exception as e:                             # noqa: BLE001
                print("  ! %s p%d 失败：%s" % (path, p, str(e)[:60]))
                break
            items = d.get("results") or []
            if not items:
                break
            _upsert(c, [_row(it) for it in items])
            n += len(items)
            time.sleep(0.25)
        c.commit()
        print("  %-22s 累计 %d 条" % (path, n))
    import_library(c)
    # 库里已有的 tmdb id：补标题/海报/日期（没有就现拉详情）
    have = set()
    for rel, in c.execute("select rel from resource_state"):
        m = re.search(r"\{tmdb=(\d+)\}", rel)
        if m:
            have.add((int(m.group(1)), "tv" if rel.startswith("TV/") else "movie"))
    missing = [(i, k) for i, k in have if c.execute(
        "select 1 from catalog where tmdb_id=? and kind=?", (i, k)).fetchone() is None]
    print("  库里 %d 个 tmdb 标识，catalog 里缺 %d 个，正在补" % (len(have), len(missing)))
    for i, k in missing[:400]:
        try:
            d = _tmdb("/%s/%d" % (k, i))
            r = _row(dict(d, media_type=k))
            if r:
                _upsert(c, [r])
        except Exception:                                      # noqa: BLE001
            pass
        time.sleep(0.05)
    c.commit()
    tot = c.execute("select count(*) from catalog").fetchone()[0]
    print("  目录合计 %d 条" % tot)
    c.close()


def import_library(c):
    """把台账里的 tmdb 标识并进目录（不发任何 API 请求）。

    2026-12-07：只靠 TMDB 榜单，目录只有 367 条，而库里实际有 5963 个 tmdb 标识。
    「有资源」那一栏必须覆盖整个库，所以从 resource_state 直接推：
      Movies/<库>/片名 (年) {tmdb=N} - 画质.mp4   → movie
      TV/<库>/剧名 (年) {tmdb=N}/Season xx/...    → tv（按剧聚合）
    海报按库里的侧车约定写本地路径（movie: …-poster.jpg；tv: <剧目录>/poster.jpg），
    由 webapp 的 /poster 直接吐文件。
    """
    best = {}
    for (rel,) in c.execute("select rel from resource_state"):
        m = re.search(r"\{tmdb=(\d+)\}", rel)
        if not m:
            continue
        tid = int(m.group(1))
        kind = "tv" if rel.startswith("TV/") else "movie"
        if kind == "movie":
            d = os.path.dirname(rel)
            stem = os.path.splitext(os.path.basename(rel))[0]
            poster = d + "/" + stem + "-poster.jpg"
            title = re.sub(r"\s*\{tmdb=\d+\}.*$", "", stem).strip()
        else:
            parts = rel.split("/")
            if len(parts) < 3:
                continue
            poster = "/".join(parts[:3]) + "/poster.jpg"
            title = re.sub(r"\s*\{tmdb=\d+\}.*$", "", parts[2]).strip()
        key = (tid, kind)
        score = 2 if "2160p" in poster else (1 if "1080p" in poster else 0)
        if key not in best or score > best[key][0]:
            best[key] = (score, title, poster)

    added = 0
    for (tid, kind), (_sc, title, poster) in best.items():
        d = re.search(r"\((\d{4})\)", title)
        cur = c.execute("select source, poster from catalog where tmdb_id=? and kind=?", (tid, kind)).fetchone()
        if cur is None:
            c.execute("insert into catalog(tmdb_id,kind,title,orig_title,date,poster,overview,source,popularity,vote,updated)"
                      " values(?,?,?,?,?,?,?,?,?,?,?)",
                      (tid, kind, title, "", (d.group(1) + "-01-01") if d else "",
                       "local:" + poster, "", "library", 0, 0, time.time()))
            added += 1
        elif not (cur[1] or "").startswith("local:"):
            c.execute("update catalog set poster=? where tmdb_id=? and kind=?",
                      ("local:" + poster, tid, kind))
    c.commit()
    print("  台账导入：新增 %d 条（本地海报优先）" % added)
    return added


def stats():
    c = conn()
    print("  catalog: %d" % c.execute("select count(*) from catalog").fetchone()[0])
    for k in ("movie", "tv"):
        print("   %-5s %d" % (k, c.execute("select count(*) from catalog where kind=?", (k,)).fetchone()[0]))
    print("  收藏 %d" % c.execute("select count(*) from cat_fav").fetchone()[0])
    c.close()


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--sync", action="store_true")
    ap.add_argument("--stats", action="store_true")
    ap.add_argument("--pages", type=int, default=3)
    a = ap.parse_args()
    if a.sync:
        sync(a.pages)
    if a.stats or not (a.sync):
        stats()
