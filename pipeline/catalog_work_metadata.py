#!/usr/bin/env python3
"""Resumable metadata import for the internal EmbyTG work catalogue.

Refreshes descriptive metadata from TODB's public paged index, then fills TV
season and episode rows into the local work_* tables. Progress and retry
state live in tg.db so the job can run unattended and resume after restarts.
"""
import argparse
import json
import os
import sqlite3
import time
import urllib.request

HERE = os.path.dirname(os.path.abspath(__file__))
DB = os.path.join(HERE, 'tg.db')
API = 'https://theotherdb.org/api'
EMPTY_RETRY_SECONDS = 30 * 86400


def structure_verdict(seasons, episodes):
    """Validate regular seasons while allowing an independent S00 special season."""
    if not seasons:
        return 'empty', []
    expected = {
        int(item.get('season_number') or 0): int(item.get('episode_count') or 0)
        for item in seasons
        if int(item.get('season_number') or 0) > 0
    }
    if not expected:
        return 'empty', []
    actual = {}
    for episode in episodes:
        season = int(episode.get('season_number') or 0)
        number = int(episode.get('episode_number') or 0)
        if season > 0 and number > 0:
            actual.setdefault(season, set()).add(number)
    incomplete = [season for season, count in expected.items()
                  if count > 0 and len(actual.get(season, set())) < count]
    return ('retry' if incomplete else 'ok'), incomplete


def request(path, timeout=30):
    req = urllib.request.Request(API + path, headers={
        'accept': 'application/json', 'user-agent': 'EmbyTG-Work-Catalog/1.0'})
    with urllib.request.urlopen(req, timeout=timeout) as response:
        return json.loads(response.read().decode('utf-8', 'replace'))


def ensure(con):
    con.execute('''create table if not exists work_metadata_sync(
        work_id integer primary key, index_at integer, structure_at integer,
        state text, attempts integer not null default 0, retry_after integer,
        error text, updated integer)''')
    con.execute('create index if not exists idx_work_metadata_sync_state on work_metadata_sync(state,retry_after)')
    con.execute("insert or ignore into todb_meta(k,v) values('work_metadata_page','0')")
    con.commit()


def import_index(con, pages):
    total = int(request('/video/list?page=1&page_size=1').get('total') or 0)
    pages_total = (total + 99) // 100
    page = int(con.execute("select v from todb_meta where k='work_metadata_page'").fetchone()[0] or 0)
    stop = min(pages_total, page + max(0, pages)) if pages else pages_total
    done = 0
    for number in range(page + 1, stop + 1):
        payload = request(f'/video/list?page={number}&page_size=100')
        rows = payload.get('items') or []
        now = int(time.time())
        with con:
            for item in rows:
                vid = int(item.get('video_id') or 0)
                if not vid:
                    continue
                kind = 'movie' if str(item.get('video_type') or '').lower() == 'movie' else 'tv'
                date = item.get('date_air') or ''
                title = item.get('video_title') or item.get('origin_title') or f'TODB {vid}'
                origin = item.get('origin_title') or ''
                poster_key = item.get('image_poster') or ''
                overview = item.get('video_description') or item.get('video_tagline') or ''
                con.execute('''insert into work_catalog(work_id,kind,title,orig_title,date,year,tmdb_id,
                    poster,poster_key,overview,genres,vote,runtime,seasons,eps_total,status,source,updated)
                    values(?,?,?,?,?,?,0,'',?,?, '',0,0,0,0,?,'preloaded',?)
                    on conflict(work_id) do update set kind=excluded.kind,
                    title=case when coalesce(work_catalog.title,'')='' then excluded.title else work_catalog.title end,
                    orig_title=case when coalesce(work_catalog.orig_title,'')='' then excluded.orig_title else work_catalog.orig_title end,
                    date=case when coalesce(work_catalog.date,'')='' then excluded.date else work_catalog.date end,
                    year=case when coalesce(work_catalog.year,0)=0 then excluded.year else work_catalog.year end,
                    poster_key=case when coalesce(work_catalog.poster_key,'')='' then excluded.poster_key else work_catalog.poster_key end,
                    overview=case when coalesce(work_catalog.overview,'')='' then excluded.overview else work_catalog.overview end,
                    status=case when coalesce(work_catalog.status,'')='' then excluded.status else work_catalog.status end,
                    updated=excluded.updated''', (vid, kind, title, origin, date, int(date[:4] or 0),
                    poster_key, overview, item.get('status') or '', now))
                con.execute('''insert into work_metadata_sync(work_id,index_at,state,updated)
                    values(?,?,'indexed',?) on conflict(work_id) do update set index_at=excluded.index_at,
                    state=case when work_metadata_sync.structure_at is null then 'indexed' else work_metadata_sync.state end,
                    updated=excluded.updated''', (vid, now, now))
                # Keep the existing indexed mapping; fill it from the public index
                # only when the local bridge does not already have a positive ID.
                if item.get('tmdb_id'):
                    con.execute('update work_catalog set tmdb_id=? where work_id=? and coalesce(tmdb_id,0)=0',
                                (int(item['tmdb_id']), vid))
            con.execute("update todb_meta set v=? where k='work_metadata_page'", (str(number),))
        done += len(rows)
        if number % 25 == 0 or number == stop:
            print(f'index page={number}/{pages_total} rows={done}', flush=True)
    return done, pages_total


def import_tv_structure(con, limit, workers=12, only_work_ids=None):
    """Fetch TV structures and only mark complete after a non-empty, consistent response.

    A previous run marked a one-episode response complete and permanently skipped
    the work. Selection therefore rechecks completed rows against their stored
    counts and resource episode numbers. only_work_ids is used for a safe,
    bounded repair of a known work without scanning or changing other rows.
    """
    from concurrent.futures import ThreadPoolExecutor, as_completed
    now = int(time.time())
    if only_work_ids:
        wanted = sorted({int(value) for value in only_work_ids if int(value) > 0})
        marks = ','.join('?' for _ in wanted)
        rows = con.execute(f"""select w.work_id from work_catalog w
            where w.kind='tv' and w.work_id in ({marks})""", wanted).fetchall()
    else:
        rows = con.execute("""select w.work_id from work_catalog w left join work_metadata_sync s on s.work_id=w.work_id
            left join (select work_id,count(*) episode_count from work_episode
                      where season_number>0 and episode_number>0 group by work_id) local_ep
              on local_ep.work_id=w.work_id
            left join (select work_id,sum(episode_count) episode_count from work_season
                      where season_number>0 group by work_id) regular_season
              on regular_season.work_id=w.work_id
            left join (select tmdb,count(*) resource_count from resource_state
                      where kind='episode' and tmdb>0 group by tmdb) resources
              on resources.tmdb=w.tmdb_id
            where w.kind='tv'
              and (s.structure_at is null or s.state='retry'
                   or coalesce(local_ep.episode_count,0) != coalesce(regular_season.episode_count,0)
                   or coalesce(resources.resource_count,0) > coalesce(local_ep.episode_count,0))
              and coalesce(s.retry_after,0) < ?
            order by exists(select 1 from catalog c where c.todb_id=w.work_id) desc,
                     coalesce(resources.resource_count,0) desc,w.work_id desc limit ?""", (now, limit)).fetchall()
    def fetch_one(vid):
        try:
            seasons = request(f'/video/{vid}/season/all')
            if not isinstance(seasons, list): raise ValueError('season response is not a list')
            episodes = []
            for season in seasons:
                number = int(season.get('season_number') or 0)
                result = request(f'/video/{vid}/season/{number}/episode/all')
                if not isinstance(result, list): raise ValueError(f'S{number} episode response is not a list')
                episodes.extend(result)
            verdict, incomplete = structure_verdict(seasons, episodes)
            if verdict == 'empty':
                return vid, seasons, episodes, ValueError('empty structure response')
            if verdict == 'retry':
                raise ValueError(f'incomplete structure response seasons={len(seasons)} incomplete={incomplete}')
            return vid, seasons, episodes, None
        except Exception as exc:
            return vid, None, None, exc
    done = errors = finished = 0
    pool_size = max(1, min(int(workers), 24))
    with ThreadPoolExecutor(max_workers=pool_size, thread_name_prefix='todb-struct') as pool:
        futures = [pool.submit(fetch_one, int(vid)) for (vid,) in rows]
        for future in as_completed(futures):
            vid, seasons, episodes, error = future.result()
            finished += 1
            stamp = int(time.time())
            if error is not None:
                errors += 1
                is_empty = str(error) == 'empty structure response'
                with con:
                    con.execute("""insert into work_metadata_sync(work_id,state,attempts,retry_after,error,updated)
                        values(?, ?, 1, ?, ?, ?) on conflict(work_id) do update set state=excluded.state,
                        attempts=work_metadata_sync.attempts+1,retry_after=excluded.retry_after,
                        error=excluded.error,updated=excluded.updated""",
                        (vid, 'empty' if is_empty else 'retry',
                         stamp + (EMPTY_RETRY_SECONDS if is_empty else min(86400, 300 * 2 ** min(errors, 8))),
                         str(error)[:240], stamp))
            else:
                with con:
                    con.execute('delete from work_season where work_id=?', (vid,))
                    con.execute('delete from work_episode where work_id=?', (vid,))
                    for season in seasons:
                        con.execute("""insert or replace into work_season(season_id,work_id,season_number,
                            episode_count,date_air,synced_at) values(?,?,?,?,?,?)""",
                            (int(season.get('season_id') or 0), vid, int(season.get('season_number') or 0),
                             int(season.get('episode_count') or 0), season.get('date_air') or '', stamp))
                    for episode in episodes:
                        con.execute("""insert or replace into work_episode(episode_id,work_id,season_number,
                            episode_number,date_air,title,parts_count) values(?,?,?,?,?,?,?)""",
                            (int(episode.get('episode_id') or 0), vid, int(episode.get('season_number') or 0),
                             int(episode.get('episode_number') or 0), episode.get('date_air') or '',
                             episode.get('episode_title') or '', int(episode.get('parts_count') or 0)))
                    con.execute('update work_catalog set seasons=?,eps_total=?,updated=? where work_id=?',
                                 (len(seasons), sum(int(s.get('episode_count') or 0) for s in seasons), stamp, vid))
                    con.execute("""insert into work_metadata_sync(work_id,structure_at,state,attempts,updated)
                        values(?,?,'complete',1,?) on conflict(work_id) do update set structure_at=excluded.structure_at,
                        state='complete',attempts=work_metadata_sync.attempts+1,retry_after=null,error=null,updated=excluded.updated""",
                        (vid, stamp, stamp))
                done += 1
            if finished % 100 == 0 or finished == len(rows):
                print(f'structure done={done} retry={errors} batch={finished}/{len(rows)} workers={pool_size}', flush=True)
    return done, errors, len(rows)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--index-pages', type=int, default=100)
    parser.add_argument('--tv-limit', type=int, default=2000)
    parser.add_argument('--workers', type=int, default=12)
    parser.add_argument('--work-id', action='append', type=int, default=[])
    parser.add_argument('--once', action='store_true')
    args = parser.parse_args()
    con = sqlite3.connect(DB, timeout=120)
    con.execute('pragma busy_timeout=120000')
    con.execute('pragma journal_mode=WAL')
    ensure(con)
    index_done, index_total = import_index(con, args.index_pages)
    tv_done, tv_retry, tv_total = import_tv_structure(con, max(1, args.tv_limit), max(1, args.workers), args.work_id)
    print(json.dumps({'index_rows': index_done, 'index_pages_total': index_total,
                      'tv_structure_done': tv_done, 'tv_structure_retry': tv_retry,
                      'tv_structure_batch': tv_total}, ensure_ascii=False), flush=True)
    con.close()


if __name__ == '__main__':
    main()
