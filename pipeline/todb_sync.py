# -*- coding: utf-8 -*-
"""TODB 专注路线：全量清单 + 季/集结构 落 SQLite（tg.db）

用法：
  python3 todb_sync.py --pages 0        # 全量 3782 页（约 44 分钟）
  python3 todb_sync.py --pages 5        # 试跑 5 页
  python3 todb_sync.py --detail 1146    # 拉单剧季+集结构
  python3 todb_sync.py --status         # 看进度

表设计（tg.db，与 moviewatch 共库）：
  todb_video(video_id PK, video_type, title, origin_title, date_air, year,
             countrys, languages, status, synced_at)          -- 清单层
  todb_season(season_id PK, video_id, season_number, episode_count,
              date_air, synced_at)                            -- 季层（按需拉）
  todb_episode(episode_id PK, video_id, season_number, episode_number,
               date_air, title, parts_count)                  -- 集层（按需拉）
  todb_meta(k PK, v)                                          # cursor/进度标量
"""
import argparse
import json
import sqlite3
import sys
import time
import urllib.request

sys.path.insert(0, "/opt/embytg/pipeline")
from todb_linker import link_catalog_todb

DB = "/opt/embytg/pipeline/tg.db"
B = "https://theotherdb.org/api"


def get(path, retries=3):
    for i in range(retries):
        try:
            req = urllib.request.Request(B + path, headers={
                "accept": "application/json", "user-agent": "Mozilla/5.0"})
            with urllib.request.urlopen(req, timeout=30) as r:
                return json.loads(r.read().decode())
        except Exception as e:
            if i == retries - 1:
                raise
            time.sleep(2 * (i + 1))


def db():
    c = sqlite3.connect(DB, timeout=30)
    c.execute("PRAGMA journal_mode=WAL")
    c.executescript("""
    CREATE TABLE IF NOT EXISTS todb_video(
      video_id INTEGER PRIMARY KEY, video_type TEXT, title TEXT,
      origin_title TEXT, date_air TEXT, year INTEGER, countrys TEXT,
      languages TEXT, status TEXT DEFAULT 'list', synced_at INTEGER);
    CREATE TABLE IF NOT EXISTS todb_season(
      season_id INTEGER PRIMARY KEY, video_id INTEGER, season_number INTEGER,
      episode_count INTEGER, date_air TEXT, synced_at INTEGER);
    CREATE TABLE IF NOT EXISTS todb_episode(
      episode_id INTEGER PRIMARY KEY, video_id INTEGER, season_number INTEGER,
      episode_number INTEGER, date_air TEXT, title TEXT, parts_count INTEGER);
    CREATE TABLE IF NOT EXISTS todb_meta(k TEXT PRIMARY KEY, v TEXT);
    CREATE INDEX IF NOT EXISTS idx_todb_video_title ON todb_video(title);
    CREATE INDEX IF NOT EXISTS idx_todb_video_year ON todb_video(year);
    """)
    return c


def sync_pages(c, max_pages):
    total = int(get("/video/list?page=1&page_size=1")["total"])
    pages = (total + 99) // 100 if not max_pages else max_pages
    done = int(c.execute("SELECT v FROM todb_meta WHERE k='list_page'").fetchone()[0] or 0) if \
        c.execute("SELECT v FROM todb_meta WHERE k='list_page'").fetchone() else 0
    t0, n = time.time(), 0
    for p in range(done + 1, pages + 1):
        r = get(f"/video/list?page={p}&page_size=100")
        rows = [(it["video_id"], it.get("video_type"), it.get("video_title"),
                 it.get("origin_title"), it.get("date_air"),
                 (it.get("date_air") or "")[:4] or None,
                 json.dumps(it.get("origin_countrys") or [], ensure_ascii=False),
                 json.dumps(it.get("original_languages") or [], ensure_ascii=False),
                 int(time.time()))
                for it in r["items"]]
        c.executemany("""INSERT INTO todb_video(video_id,video_type,title,origin_title,
            date_air,year,countrys,languages,synced_at)
            VALUES(?,?,?,?,?,?,?,?,?)
            ON CONFLICT(video_id) DO UPDATE SET video_type=excluded.video_type,
            title=excluded.title, origin_title=excluded.origin_title,
            date_air=excluded.date_air, year=excluded.year,
            countrys=excluded.countrys, languages=excluded.languages,
            synced_at=excluded.synced_at""", rows)
        c.execute("INSERT INTO todb_meta(k,v) VALUES('list_page',?) "
                  "ON CONFLICT(k) DO UPDATE SET v=excluded.v", (str(p),))
        c.commit()
        link_catalog_todb(c, verbose=(p % 50 == 0 or p == pages))
        n += len(rows)
        if p % 50 == 0 or p == pages:
            el = time.time() - t0
            print(f"page {p}/{pages} rows={n} {el:.0f}s eta={((pages-p)*el/max(p-done,1)):.0f}s", flush=True)
    print(f"DONE rows={n} total_in_db={c.execute('SELECT count(*) FROM todb_video').fetchone()[0]}")


def sync_detail(c, vid):
    sa = get(f"/video/{vid}/season/all")
    for s in sa:
        c.execute("""INSERT INTO todb_season(season_id,video_id,season_number,
            episode_count,date_air,synced_at) VALUES(?,?,?,?,?,?)
            ON CONFLICT(season_id) DO UPDATE SET episode_count=excluded.episode_count""",
                  (s["season_id"], vid, s["season_number"], s["episode_count"],
                   s.get("date_air"), int(time.time())))
        eps = get(f"/video/{vid}/season/{s['season_number']}/episode/all")
        for e in eps:
            c.execute("""INSERT OR REPLACE INTO todb_episode(episode_id,video_id,
                season_number,episode_number,date_air,title,parts_count)
                VALUES(?,?,?,?,?,?,?)""",
                      (e["episode_id"], vid, s["season_number"], e["episode_number"],
                       e.get("date_air"), e.get("episode_title"), e.get("parts_count")))
    c.commit()
    link_catalog_todb(c, tmdb_ids=[r[0] for r in c.execute("select tmdb_id from catalog where todb_id=?", (vid,)).fetchall()], verbose=True)
    n = c.execute("SELECT count(*) FROM todb_episode WHERE video_id=?", (vid,)).fetchone()[0]
    print(f"video {vid}: {len(sa)} seasons, {n} episodes synced")


def status(c):
    for q, label in [
        ("SELECT count(*) FROM todb_video", "todb_video"),
        ("SELECT count(*) FROM todb_season", "todb_season"),
        ("SELECT count(*) FROM todb_episode", "todb_episode"),
        ("SELECT count(*) FROM todb_video WHERE video_type='movie'", "  movie"),
        ("SELECT count(*) FROM todb_video WHERE video_type='tv'", "  tv"),
    ]:
        print(f"{label}: {c.execute(q).fetchone()[0]}")
    cur = c.execute("SELECT v FROM todb_meta WHERE k='list_page'").fetchone()
    print(f"list_page cursor: {cur[0] if cur else 0}")




def _clean_title(t):
    """把库里的目录名还原成纯剧名：'海绵宝宝 (1999) {tmdb=387}' → '海绵宝宝'。"""
    import re as _re
    return _re.sub(r"\s*\(\d{4}\).*$", "", str(t or "")).strip()


def backfill_tmdb(c, apply=False, limit=0):
    """2026-11-30（E243）：**入库收尾回填 todb_video.tmdb_id。**

    这条指标三周停在 5035 没动过：todb 目录是我们"待抓/已抓"的全量清单，
    而 tmdb_id 只在极少几条上有值，于是覆盖率的"TODB 缓存命中"一直是失真的。

    判据只用**我们有把握的部分**：库里已入库的剧（resource_state 有 tmdb），
    按「剧名 + 年份 ±1」回填到 todb_video 的对应行；`origin_title` 也认，
    因为 todb 的 title 有时是原名、有时是中文名。
    只填空值，绝不覆盖已有 tmdb_id —— 目录侧可能有更权威的来源。
    """
    # resource_state 没有 year 列 —— 年份从目录名里解析（'剧名 (1999) {tmdb=…}'）
    import re as _re
    rows = c.execute(
        "SELECT DISTINCT tmdb, title FROM resource_state "
        "WHERE kind='episode' AND tmdb>0").fetchall()
    def _year_of(t):
        m = _re.search(r"\((\d{4})\)", str(t))
        return int(m.group(1)) if m else 0

    rows = [(t, ti, _year_of(ti)) for t, ti in rows]
    done = skipped = 0
    for tmdb, title, year in rows:
        name = _clean_title(title)
        if not name:
            continue
        # 年份 ±1 兜底：目录与 TMDB 的首播年经常差一年（跨年番）
        sql = ("UPDATE todb_video SET tmdb_id=? "
               "WHERE (tmdb_id IS NULL OR tmdb_id<=0) "
               "AND (title=? OR origin_title=?) "
               "AND (?<=0 OR year IS NULL OR year=0 OR abs(year-?)<=1)")
        if apply:
            cur = c.execute(sql, (int(tmdb), name, name, int(year or 0), int(year or 0)))
            done += cur.rowcount
        else:
            n = c.execute(
                "SELECT count(*) FROM todb_video WHERE (tmdb_id IS NULL OR tmdb_id<=0) "
                "AND (title=? OR origin_title=?) "
                "AND (?<=0 OR year IS NULL OR year=0 OR abs(year-?)<=1)",
                (name, name, int(year or 0), int(year or 0))).fetchone()[0]
            done += n
        skipped += 1
        if limit and skipped >= limit:
            break
    if apply:
        c.commit()
    total = c.execute("SELECT count(*) FROM todb_video WHERE tmdb_id>0").fetchone()[0]
    print("  %s：处理 %d 部库内剧，%s %d 行；todb_video 有 tmdb_id 的行数 %d"
          % ("APPLY" if apply else "DRY", skipped, "更新" if apply else "将更新", done, total))
    return done

if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--pages", type=int, default=0)
    ap.add_argument("--detail", type=int)
    ap.add_argument("--status", action="store_true")
    ap.add_argument("--backfill-tmdb", action="store_true",
                    help="把库内已入库剧的 tmdb_id 回填到 todb_video（默认 dry-run）")
    ap.add_argument("--apply", action="store_true")
    a = ap.parse_args()
    c = db()
    if a.backfill_tmdb:
        backfill_tmdb(c, apply=a.apply)
    elif a.status:
        status(c)
    elif a.detail:
        sync_detail(c, a.detail)
    else:
        sync_pages(c, a.pages)
