"""Read-only TODB catalogue view for the media asset workspace.

This keeps the complete TODB universe visible without inventing TMDB IDs or
writing 382k external rows into the local catalog table.
"""
import sqlite3
import threading
import time

_cache_lock = threading.Lock()
_cache = {}
_CACHE_TTL = 60


def _kind(value):
    return 'tv' if str(value or '').casefold() in ('tv', 'series') else 'movie'


def _summary(con, tab, q):
    key = (con.execute('pragma database_list').fetchone()[2], tab, q)
    now = time.monotonic()
    with _cache_lock:
        cached = _cache.get(key)
        if cached and now - cached[0] < _CACHE_TTL:
            return cached[1]
    base = "lower(t.video_type) in ('movie','tv','series')"
    args = []
    if tab in ('movie', 'tv'):
        base += " and lower(t.video_type)='movie'" if tab == 'movie' else " and lower(t.video_type) in ('tv','series')"
    if q:
        base += " and (t.title like ? or t.origin_title like ? or cast(t.video_id as text)=?)"
        args.extend([f'%{q}%', f'%{q}%', q])
    join = "left join (select tmdb,case when kind='episode' then 'tv' else 'movie' end k,count(*) n from resource_state where tmdb>0 group by tmdb,k) rc on rc.tmdb=cast(coalesce(t.tmdb_id,0) as integer) and rc.k=case when lower(t.video_type)='movie' then 'movie' else 'tv' end"
    rows = con.execute(f'''select count(*),sum(coalesce(rc.n,0)>0)
        from todb_video t {join} where {base}''', args).fetchone()
    result = {'all': int(rows[0] or 0), 'has_resource': int(rows[1] or 0)}
    result['no_resource'] = result['all'] - result['has_resource']
    with _cache_lock:
        _cache[key] = (now, result)
    return result


def query(database, params):
    page = max(0, int((params.get('page') or ['0'])[0]))
    size = max(1, min(60, int((params.get('size') or ['21'])[0] or 21)))
    q = (params.get('q') or [''])[0].strip()
    tab = (params.get('tab') or ['todb'])[0]
    state = (params.get('state') or ['all'])[0]
    sort = (params.get('sort') or ['landed'])[0]
    where = ["lower(t.video_type) in ('movie','tv','series')"]
    args = []
    if tab in ('movie', 'tv'):
        where.append("lower(t.video_type)='movie'" if tab == 'movie' else "lower(t.video_type) in ('tv','series')")
    if q:
        where.append("(t.title like ? or t.origin_title like ? or cast(t.video_id as text)=?)")
        args.extend([f'%{q}%', f'%{q}%', q])
    have_sql = "coalesce(rc.n,0)"
    resource_join = "left join (select tmdb,case when kind='episode' then 'tv' else 'movie' end k,count(*) n from resource_state where tmdb>0 group by tmdb,k) rc on rc.tmdb=cast(coalesce(t.tmdb_id,0) as integer) and rc.k=case when lower(t.video_type)='movie' then 'movie' else 'tv' end"
    if state == 'has_resource':
        where.append(have_sql + '>0')
    elif state == 'no_resource':
        where.append(have_sql + '=0')
    condition = ' and '.join(where)
    # A small set of local TMDB-only titles has no TODB row. Include those
    # catalog records in the no-resource universe so the complete view does
    # not hide works merely because their external mapping is absent.
    catalog_where = ["coalesce(r.n,0)=0"]
    catalog_args = []
    if tab in ('movie', 'tv'):
        catalog_where.append('c.kind=?')
        catalog_args.append(tab)
    if q:
        catalog_where.append('(c.title like ? or c.orig_title like ? or cast(c.tmdb_id as text)=?)')
        catalog_args.extend([f'%{q}%', f'%{q}%', q])
    catalog_condition = ' and '.join(catalog_where)
    order = 't.year desc, t.video_id desc'
    if sort == 'new':
        order = 't.date_air desc, t.video_id desc'
    elif sort == 'old':
        order = 't.date_air asc, t.video_id asc'
    elif sort == 'res':
        order = 'have desc, t.video_id desc'
    con = sqlite3.connect(f'file:{database}?mode=ro', uri=True, timeout=5)
    con.row_factory = sqlite3.Row
    try:
        extra_candidates = con.execute('''select c.tmdb_id tmdb,c.kind,c.title,c.orig_title,c.date,c.poster,
                    coalesce(c.vote,0) vote,count(r.tmdb) have
                from catalog c join resource_state r on r.tmdb=c.tmdb_id
                  and r.kind=case c.kind when 'tv' then 'episode' else 'movie' end
                where c.tmdb_id>0
                  and not exists(select 1 from todb_video t where t.video_id=c.todb_id)
                  and not exists(select 1 from todb_video t where t.tmdb_id=cast(c.tmdb_id as text)
                    and ((c.kind='movie' and lower(t.video_type)='movie')
                      or (c.kind='tv' and lower(t.video_type) in ('tv','series'))))
                group by c.tmdb_id,c.kind,c.title,c.orig_title,c.date,c.poster,c.vote''').fetchall()
        if tab in ('movie','tv'):
            extra_candidates = [row for row in extra_candidates if row['kind'] == tab]
        if q:
            lq = q.casefold()
            extra_candidates = [row for row in extra_candidates if lq in (row['title'] or '').casefold() or
                                lq in (row['orig_title'] or '').casefold() or lq == str(row['tmdb'])]
        local_resource_total = len(extra_candidates)
        extra_rows = extra_candidates if state in ('all','has_resource') else []
        local_rows = []
        local_count = con.execute(f'''select count(*) from catalog c left join (
                    select tmdb,case kind when 'episode' then 'tv' else 'movie' end k,count(*) n
                    from resource_state where tmdb>0 group by tmdb,k) r
                  on r.tmdb=c.tmdb_id and r.k=c.kind where {catalog_condition}
                  and not exists(select 1 from todb_video t where t.video_id=c.todb_id)
                  and not exists(select 1 from todb_video t where t.tmdb_id=cast(c.tmdb_id as text)
                    and ((c.kind='movie' and lower(t.video_type)='movie')
                      or (c.kind='tv' and lower(t.video_type) in ('tv','series'))))''', catalog_args).fetchone()[0]
        if state in ('all','no_resource'):
            # Keep the local-only bridge tiny and index-friendly. The former
            # CAST on TODB.tmdb_id forced a full scan for every page request.
            local_rows = con.execute(f'''select c.tmdb_id tmdb,c.kind,c.title,c.orig_title,c.date,c.poster,
                    coalesce(c.vote,0) vote,0 have
                from catalog c left join (select tmdb,case kind when 'episode' then 'tv' else 'movie' end k,count(*) n
                    from resource_state where tmdb>0 group by tmdb,k) r
                  on r.tmdb=c.tmdb_id and r.k=c.kind where {catalog_condition}
                  and not exists(select 1 from todb_video t where t.video_id=c.todb_id)
                  and not exists(select 1 from todb_video t where t.tmdb_id=cast(c.tmdb_id as text)
                    and ((c.kind='movie' and lower(t.video_type)='movie')
                      or (c.kind='tv' and lower(t.video_type) in ('tv','series'))))''', catalog_args).fetchall()
            if state == 'no_resource':
                local_rows = [row for row in local_rows if not row['have']]
        total = con.execute(f'select count(*) from todb_video t {resource_join} where {condition}', args).fetchone()[0] + len(local_rows)
        summary = _summary(con, tab, q)
        states = dict(summary)
        states['no_resource'] += local_count
        states['all'] += local_count
        states['has_resource'] += local_resource_total
        states['all'] += local_resource_total
        for key in ('missing','unsynced','low_quality','multi_version','mixed_quality','probe','complete'):
            states.setdefault(key, 0)
        total += len(extra_rows)
        todb_total = total - len(local_rows)
        if state in ('all','has_resource'):
            todb_total -= local_resource_total
        todb_limit = max(0, min(size, todb_total - page * size))
        rows = con.execute(f'''select t.video_id,t.video_type,t.title,t.origin_title,t.date_air,t.year,
                cast(coalesce(t.tmdb_id,0) as integer) tmdb,t.todb_status,
                coalesce(c.poster,'') poster,coalesce(c.vote,0) vote,
                coalesce(ss.seasons,0) seasons,coalesce(ss.eps_total,0) eps_total,
                {have_sql} have
            from todb_video t {resource_join} left join catalog c
              on c.tmdb_id=cast(coalesce(t.tmdb_id,0) as integer)
             and c.kind=case when lower(t.video_type)='movie' then 'movie' else 'tv' end
            left join (select video_id,count(*) seasons,sum(coalesce(episode_count,0)) eps_total
                       from todb_season group by video_id) ss on ss.video_id=t.video_id
            where {condition} order by {order} limit ? offset ?''', args + [todb_limit, page * size]).fetchall() if todb_limit else []
        items = []
        for row in rows:
            item = dict(row)
            item['kind'] = _kind(item.pop('video_type'))
            item['todb_id'] = int(item.pop('video_id'))
            item['title'] = item.get('title') or item.get('origin_title') or f'TODB {item["todb_id"]}'
            item['orig_title'] = item.pop('origin_title') or ''
            year = item.pop('year') or 0
            item['date'] = item.pop('date_air') or (f'{year}-01-01' if year else '')
            item['poster'] = item.pop('poster') or ''
            item['local'] = item['poster'].startswith('local:')
            if item['poster'].startswith('local:'):
                item['poster'] = ''
            item['local'] = bool(item.get('local'))
            item['have'] = int(item.get('have') or 0)
            item['state'] = '已入库' if item['have'] else '无资源'
            item['tmdb'] = int(item.get('tmdb') or 0)
            item['external_url'] = ''
            item['vote'] = float(item.pop('vote') or 0)
            item['todb'] = True
            item['collected_eps'] = 0
            items.append(item)
        local_offset = max(0, page * size - todb_total)
        local_limit = local_offset + max(0, size - len(rows))
        resource_rows = []
        local_rows.extend(extra_rows)
        for row in local_rows[local_offset:local_limit]:
            item = dict(row)
            local_have = int(item.get('have') or 0)
            item.update(todb_id=0, orig_title=item.get('orig_title') or '',
                       date=item.get('date') or '', poster=item.get('poster') or '', local=item.get('poster','').startswith('local:'),
                       have=local_have, state='已入库' if local_have else '无资源', tmdb=int(item.get('tmdb') or 0),
                       external_url='', vote=float(item.get('vote') or 0), todb=False)
            if item['poster'].startswith('local:'):
                item['poster']=''
            items.append(item)
        return {'items': items, 'total': total, 'page': page, 'states': states, 'facets': {}}
    finally:
        con.close()


def detail(database, video_id):
    """Return TODB metadata in the shape used by the internal detail page."""
    con = sqlite3.connect(f'file:{database}?mode=ro', uri=True, timeout=5)
    con.row_factory = sqlite3.Row
    try:
        row = con.execute('''select video_id,video_type,title,origin_title,date_air,year,
                cast(coalesce(tmdb_id,0) as integer) tmdb from todb_video where video_id=?''',
                          (int(video_id),)).fetchone()
        if not row:
            return {'ok': False}
        item = dict(row)
        item['kind'] = _kind(item.pop('video_type'))
        item['todb_id'] = int(item.pop('video_id'))
        item['title'] = item.get('title') or item.get('origin_title') or f'TODB {item["todb_id"]}'
        item['date'] = item.pop('date_air') or (f'{item.pop("year")}-01-01' if item.get('year') else '')
        item.pop('year', None)
        item['poster'] = ''
        linked = con.execute('''select tmdb_id,title,date,poster,overview,vote,genres,status
            from catalog where todb_id=? and kind=? order by tmdb_id limit 1''',
                             (item['todb_id'],item['kind'])).fetchone()
        if linked:
            item['tmdb']=int(linked['tmdb_id'] or 0)
            item['title']=linked['title'] or item['title']
            item['date']=linked['date'] or item['date']
            item['poster']=linked['poster'] or ''
            item['overview']=linked['overview'] or ''
            item['vote']=linked['vote'] or 0
            item['genres']=linked['genres'] or ''
            item['status']=linked['status'] or ''
            item['local']=item['poster'].startswith('local:')
            if item['local']:
                item['poster']=''
        if item['tmdb']:
            catalog = con.execute('select poster,overview,vote,genres,status from catalog where tmdb_id=? and kind=?',
                                  (item['tmdb'], item['kind'])).fetchone()
            if catalog:
                item['poster'] = catalog['poster'] or ''
                item['local'] = item['poster'].startswith('local:')
                if item['local']:
                    item['poster'] = ''
                item['overview'] = catalog['overview'] or ''
                item['vote'] = catalog['vote'] or 0
                item['genres'] = catalog['genres'] or ''
                item['status'] = catalog['status'] or ''
        item.setdefault('overview', '')
        item['files'] = []
        item['episodes'] = [dict(season=int(ep['season_number']), ep=int(ep['episode_number']),
                                 name=ep['title'] or '', air_date=ep['date_air'] or '')
                            for ep in con.execute('''select season_number,episode_number,title,date_air
                                from todb_episode where video_id=? order by season_number,episode_number''',
                                                  (item['todb_id'],))]
        item['season_stats'] = [dict(season=int(s['season_number']), episodes=int(s['episode_count'] or 0),
                                     air_date=s['date_air'] or '')
                               for s in con.execute('''select season_number,episode_count,date_air
                                   from todb_season where video_id=? order by season_number''',
                                                    (item['todb_id'],))]
        item['seasons'] = len(item['season_stats'])
        item['eps_total'] = sum(s['episodes'] for s in item['season_stats'])
        if not item['tmdb']:
            item['tmdb']=0
        resource_kind='episode' if item['kind']=='tv' else 'movie'
        item['have']=con.execute('select count(*) from resource_state where tmdb=? and kind=?',
                                 (item['tmdb'],resource_kind)).fetchone()[0] if item['tmdb'] else 0
        item.update(local=bool(item.get('local')), attempts=[], fills={}, upgrades={}, new_rules={})
        return item
    finally:
        con.close()
