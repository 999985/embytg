"""Local media-work catalogue API backed by the local metadata tables."""
import json
import sqlite3
import re
import urllib.request
import time


def _join():
    return ("left join (select tmdb,case when kind='episode' then 'tv' else 'movie' end k,"
            "count(*) n,sum(coalesce(emby_at,0)>0) synced from resource_state "
            "where tmdb>0 group by tmdb,k) r "
            "on r.tmdb=coalesce(w.tmdb_id,0) and r.k=w.kind")

_status_cache = {'ts': 0, 'data': {}}

def _status_index(con):
    now = time.time()
    if now - _status_cache['ts'] < 60 and _status_cache['data']:
        return _status_cache['data']
    expected = {}
    for r in con.execute("select work_id,season_number,episode_number from work_episode where season_number>0 and episode_number>0"):
        expected.setdefault(int(r['work_id']), set()).add((int(r['season_number']), int(r['episode_number'])))
    tmdb_to_work = {int(r['tmdb_id']): int(r['work_id']) for r in con.execute("select work_id,tmdb_id from work_catalog where tmdb_id>0")}
    resources = {}
    for r in con.execute("select tmdb,kind,rel,size,width,height,dur_sec,emby_at from resource_state where tmdb>0"):
        resources.setdefault((int(r['tmdb']), 'tv' if r['kind']=='episode' else 'movie'), []).append(r)
    out = {}
    for work_id, tmdb in ((int(r['work_id']), int(r['tmdb_id'] or 0)) for r in con.execute('select work_id,tmdb_id from work_catalog')):
        kind = 'tv' if work_id in expected else 'movie'
        files = resources.get((tmdb, kind), []) if tmdb else []
        got = set(); qualities = set(); duplicate = False; seen = set(); probe = False; low = False
        for r in files:
            m = re.search(r'[Ss](\d+)[Ee](\d+)', r['rel'] or '')
            if kind == 'tv' and m:
                ep = (int(m[1]), int(m[2])); duplicate |= ep in seen; seen.add(ep); got.add(ep)
            if not r['width'] or not r['height'] or not r['dur_sec']:
                probe = True
            else:
                h = int(r['height']); q = '2160p' if h >= 1800 else '1080p' if h >= 900 else '720p' if h >= 600 else 'SD'
                qualities.add(q)
                floor = {'2160p': 8, '1080p': 3, '720p': 1.2, 'SD': 0.4}.get(q, 0)
                if r['size'] and r['dur_sec'] and (r['size'] * 8 / 1e6 / r['dur_sec']) < floor: low = True
        miss = bool(expected.get(work_id) and (expected[work_id] - got))
        have = len(files); synced = sum(bool(r['emby_at']) for r in files)
        flags = {'missing': miss, 'unsynced': have > synced, 'low_quality': low,
                 'multi_version': duplicate, 'mixed_quality': len(qualities) > 1,
                 'probe': probe, 'complete': bool(have) and have == synced and not miss}
        out[work_id] = flags
    _status_cache.update(ts=now, data=out)
    return out


def query(database, params):
    page = max(0, int((params.get('page') or ['0'])[0]))
    size = max(1, min(60, int((params.get('size') or ['21'])[0] or 21)))
    tab = (params.get('tab') or ['all'])[0]
    state = (params.get('state') or ['all'])[0]
    q = (params.get('q') or [''])[0].strip()
    sort = (params.get('sort') or ['landed'])[0]
    where, args = ['1=1'], []
    if tab in ('movie', 'tv'):
        where.append('w.kind=?')
        args.append(tab)
    if q:
        where.append('(w.title like ? or w.orig_title like ? or cast(coalesce(w.tmdb_id,0) as text)=?)')
        args.extend([f'%{q}%', f'%{q}%', q])
    if state == 'has_resource':
        where.append('coalesce(r.n,0)>0')
    elif state == 'no_resource':
        where.append('coalesce(r.n,0)=0')
    order = {'new': 'w.date desc', 'old': 'w.date asc',
             'res': 'coalesce(r.n,0) desc'}.get(sort, 'w.date desc')
    con = sqlite3.connect(f'file:{database}?mode=ro', uri=True, timeout=10)
    con.row_factory = sqlite3.Row
    try:
        status_map = _status_index(con)
        base = ' from work_catalog w ' + _join() + ' where ' + ' and '.join(where)
        total = con.execute('select count(*)' + base, args).fetchone()[0]
        sums = {
            'all': con.execute('select count(*) from work_catalog').fetchone()[0],
            'has_resource': con.execute('select count(*) from work_catalog w ' + _join() +
                                        ' where coalesce(r.n,0)>0').fetchone()[0],
            'no_resource': con.execute('select count(*) from work_catalog w ' + _join() +
                                       ' where coalesce(r.n,0)=0').fetchone()[0],
        }
        for key in ('missing', 'unsynced', 'low_quality', 'multi_version', 'mixed_quality', 'probe', 'complete'):
            sums[key] = sum(bool(flags.get(key)) for flags in status_map.values())
        if state in sums and state not in ('all','has_resource','no_resource'):
            where_state = state
        else:
            where_state = ''
        row_limit = 1000000 if where_state else size
        row_offset = 0 if where_state else page * size
        rows = con.execute('''select w.work_id,w.kind,w.title,w.orig_title,w.date,
                w.tmdb_id tmdb,w.poster,w.poster_key,w.overview,w.genres,w.vote,
                w.seasons,w.eps_total,coalesce(r.n,0) have,coalesce(r.synced,0) synced
            from work_catalog w ''' + _join() + ' where ' + ' and '.join(where) +
            f' order by {order},w.work_id desc limit ? offset ?', args + [row_limit, row_offset]).fetchall()
        items = []
        for row in rows:
            item = dict(row)
            item.update(work_id=int(item['work_id']), todb_id=0,
                        local=str(item.get('poster') or '').startswith('local:'),
                        state='已入库' if item['have'] else '无资源', todb=False, external_url='')
            item['poster_url'] = ('https://image.theotherdb.org/w500/' + item['poster_key']
                                  if item.get('poster_key') else '')
            if item['local']:
                item['poster'] = ''
            items.append(item)
        if where_state:
            items = [item for item in items if status_map.get(item['work_id'], {}).get(where_state)]
            total = len(items)
            items = items[page * size:(page + 1) * size]
        return {'items': items, 'total': total, 'page': page, 'states': sums, 'facets': {}}
    finally:
        con.close()


def detail(database, work_id):
    # Fill an incomplete record once, then always serve subsequent reads locally.
    # This corrects the former read-only connection that silently discarded
    # every metadata write attempt.
    con = sqlite3.connect(database, timeout=10)
    con.row_factory = sqlite3.Row
    try:
        row = con.execute('select * from work_catalog where work_id=?', (int(work_id),)).fetchone()
        if not row:
            return {'ok': False}
        item = dict(row)
        work_id = int(work_id)
        seasons = con.execute('select season_id,season_number,episode_count,date_air from work_season where work_id=? order by season_number', (work_id,)).fetchall()
        episodes = con.execute('select episode_id,season_number,episode_number,date_air,title,parts_count from work_episode where work_id=? order by season_number,episode_number', (work_id,)).fetchall()
        if not item.get('overview') or (item.get('kind') == 'tv' and not seasons):
            try:
                headers = {'accept': 'application/json', 'user-agent': 'Mozilla/5.0'}
                def fetch(path):
                    req = urllib.request.Request('https://theotherdb.org/api' + path, headers=headers)
                    with urllib.request.urlopen(req, timeout=8) as response:
                        return json.loads(response.read().decode('utf-8', 'replace'))
                remote = fetch(f'/video/{work_id}')
                remote_seasons = fetch(f'/video/{work_id}/season/all') if item.get('kind') == 'tv' and not seasons else []
                remote_episodes = []
                episode_fetch_failed = False
                for season_row in remote_seasons or []:
                    sn = int(season_row.get('season_number') or 0)
                    try:
                        remote_episodes.extend(fetch(f'/video/{work_id}/season/{sn}/episode/all') or [])
                    except (OSError, ValueError):
                        episode_fetch_failed = True
                con.execute('''update work_catalog set title=coalesce(nullif(?,''),title),
                    orig_title=coalesce(nullif(?,''),orig_title),date=coalesce(nullif(?,''),date),
                    poster_key=coalesce(nullif(?,''),poster_key),overview=coalesce(nullif(?,''),overview),
                    status=coalesce(nullif(?,''),status),vote=coalesce(?,vote),updated=? where work_id=?''',
                    (remote.get('video_title') or '', remote.get('origin_title') or '', remote.get('date_air') or '',
                     remote.get('image_poster') or '', remote.get('video_description') or remote.get('tagline') or '',
                     remote.get('status') or '', remote.get('vote_average'), time.time(), work_id))
                stamp = int(time.time())
                for season_row in remote_seasons or []:
                    season_data = (int(season_row.get('season_id') or 0), work_id,
                                   int(season_row.get('season_number') or 0), int(season_row.get('episode_count') or 0),
                                   season_row.get('date_air') or '', stamp)
                    con.execute('insert or replace into work_season(season_id,work_id,season_number,episode_count,date_air,synced_at) values(?,?,?,?,?,?)', season_data)
                    con.execute('insert or replace into todb_season(season_id,video_id,season_number,episode_count,date_air,synced_at) values(?,?,?,?,?,?)', season_data)
                if not episode_fetch_failed:
                    for ep in remote_episodes:
                        episode_data = (int(ep.get('episode_id') or 0), work_id,
                                        int(ep.get('season_number') or 0), int(ep.get('episode_number') or 0),
                                        ep.get('date_air') or '', ep.get('episode_title') or '', int(ep.get('parts_count') or 0))
                        con.execute('insert or replace into work_episode(episode_id,work_id,season_number,episode_number,date_air,title,parts_count) values(?,?,?,?,?,?,?)', episode_data)
                        con.execute('insert or replace into todb_episode(episode_id,video_id,season_number,episode_number,date_air,title,parts_count) values(?,?,?,?,?,?,?)', episode_data)
                con.commit()
                item = dict(con.execute('select * from work_catalog where work_id=?', (work_id,)).fetchone())
                seasons = con.execute('select season_id,season_number,episode_count,date_air from work_season where work_id=? order by season_number', (work_id,)).fetchall()
                episodes = con.execute('select episode_id,season_number,episode_number,date_air,title,parts_count from work_episode where work_id=? order by season_number,episode_number', (work_id,)).fetchall()
            except (OSError, ValueError, KeyError, sqlite3.Error):
                con.rollback()
        item.update(work_id=work_id, tmdb=int(item.get('tmdb_id') or 0), todb_id=0,
                    detailId=work_id, files=[], attempts=[], fills={}, upgrades={}, new_rules={})
        item['poster_url'] = ('https://image.theotherdb.org/w500/' + item['poster_key']
                              if item.get('poster_key') else '')
        item['season_stats'] = [dict(season=r['season_number'], episodes=r['episode_count'],
                                     date_air=r['date_air']) for r in seasons]
        item['episodes'] = [dict(season=r['season_number'], ep=r['episode_number'], name=r['title'],
                                 air_date=r['date_air']) for r in episodes]
        item['seasons'] = len(item['season_stats'])
        item['eps_total'] = sum(int(s['episodes'] or 0) for s in item['season_stats'])
        item['have'] = 0
        if item['tmdb']:
            resource_kind = 'episode' if item['kind'] == 'tv' else 'movie'
            item['have'] = con.execute('select count(*) from resource_state where tmdb=? and kind=?',
                                       (item['tmdb'], resource_kind)).fetchone()[0]
        return item
    finally:
        con.close()
