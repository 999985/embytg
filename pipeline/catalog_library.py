"""Local media-work catalogue API backed by the local metadata tables."""
import os
import sqlite3
import re
import threading
import time


def _join():
    return ("left join (select tmdb,case when kind='episode' then 'tv' else 'movie' end k,"
            "count(*) n,sum(coalesce(emby_at,0)>0) synced,max(coalesce(landed_at,0)) landed from resource_state "
            "where tmdb>0 group by tmdb,k) r "
            "on r.tmdb=coalesce(w.tmdb_id,0) and r.k=w.kind")

_status_cache = {'database': None, 'ts': 0, 'data': {}}
_query_cache = {}
_total_cache = {}
_query_cache_lock = threading.Lock()
_QUERY_TTL = 30
_multi_version_cache = {'database': None, 'ts': 0, 'data': set()}


def _quality_label(height):
    height = int(height or 0)
    return '2160p' if height >= 1800 else '1080p' if height >= 900 else '720p' if height >= 600 else 'SD'


def _enrich_items(connection, items):
    """Attach page-local resource aggregates without scanning the whole catalogue."""
    tmdb_ids = sorted({
        int(item.get('tmdb') or 0)
        for item in items
        if int(item.get('tmdb') or 0) > 0
    })
    if not tmdb_ids:
        return
    placeholders = ','.join('?' for _ in tmdb_ids)
    grouped = {}
    for row in connection.execute(
        'select tmdb,kind,rel,width,height,lib,vcodec from resource_state'
        f' where tmdb in ({placeholders}) and kind in (?,?)',
        [*tmdb_ids, 'episode', 'movie'],
    ):
        key = (int(row['tmdb']), 'tv' if row['kind'] == 'episode' else 'movie')
        grouped.setdefault(key, []).append(row)
    quality_order = {'SD': 0, '720p': 1, '1080p': 2, '2160p': 3}
    for item in items:
        tmdb = int(item.get('tmdb') or 0)
        resources = grouped.get((tmdb, item.get('kind') or ''), [])
        episodes = set()
        qualities = set()
        codecs = set()
        libs = set()
        for row in resources:
            match = re.search(r'[Ss](\d+)[Ee](\d+)', row['rel'] or '')
            if match and item.get('kind') == 'tv':
                episodes.add((int(match[1]), int(match[2])))
            if row['height']:
                qualities.add(_quality_label(row['height']))
            if row['vcodec']:
                codecs.add(str(row['vcodec']).upper())
            if row['lib']:
                libs.add(str(row['lib']).split('/')[-1])
        eps_total = int(item.get('eps_total') or 0)
        collected = len(episodes) if item.get('kind') == 'tv' else 0
        item['collected_eps'] = collected
        item['missing_eps'] = max(0, eps_total - collected) if eps_total else 0
        item['qualities'] = sorted(qualities, key=lambda value: quality_order.get(value, -1))
        item['codecs'] = sorted(codecs)
        item['libs'] = sorted(libs)


def _multi_version_tmdb_ids(connection, database):
    """Return TV TMDB IDs with at least two files for the same episode."""
    now = time.time()
    database_key = _database_key(database)
    with _query_cache_lock:
        if (_multi_version_cache.get('database') == database_key and
                now - _multi_version_cache['ts'] < _QUERY_TTL):
            return set(_multi_version_cache['data'])
    seen = {}
    duplicates = set()
    for row in connection.execute(
            "select tmdb,rel from resource_state where tmdb>0 and kind='episode' and rel is not null"):
        match = re.search(r'[Ss](\d+)[Ee](\d+)', row['rel'] or '')
        if not match:
            continue
        tmdb = int(row['tmdb'])
        episode = (int(match[1]), int(match[2]))
        known = seen.setdefault(tmdb, set())
        if episode in known:
            duplicates.add(tmdb)
        else:
            known.add(episode)
    with _query_cache_lock:
        _multi_version_cache.update(database=database_key, ts=now, data=duplicates)
    return duplicates


def _database_key(database):
    return os.path.normcase(os.path.abspath(os.fspath(database)))


def _status_index(con, database=None):
    now = time.time()
    database_key = _database_key(database) if database is not None else None
    if (database_key is not None and _status_cache.get('database') == database_key and
            now - _status_cache['ts'] < 60 and _status_cache['data']):
        return _status_cache['data']
    expected = {}
    for r in con.execute("select work_id,season_number,episode_number from work_episode where season_number>0 and episode_number>0"):
        expected.setdefault(int(r['work_id']), set()).add((int(r['season_number']), int(r['episode_number'])))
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
    _status_cache.update(database=database_key, ts=now, data=out)
    return out


def query(database, params):
    cache_key = (database, tuple(sorted((str(k), tuple(str(x) for x in v)) for k, v in params.items())))
    now = time.time()
    with _query_cache_lock:
        cached = _query_cache.get(cache_key)
        if cached and now - cached[0] < _QUERY_TTL:
            return cached[1]
    page = max(0, int((params.get('page') or ['0'])[0]))
    size = max(1, min(60, int((params.get('size') or ['21'])[0] or 21)))
    tab = (params.get('tab') or ['all'])[0]
    state = (params.get('state') or ['all'])[0]
    q = (params.get('q') or [''])[0].strip()
    # The search field is labelled “TMDB ID”; accept the human form users
    # naturally paste ("TMDB 37858", "tmdb:37858", or "tmdb=37858") as
    # the same exact-ID query as the bare number.
    tmdb_query = re.fullmatch(r'(?i)tmdb\s*(?:[:=]\s*)?(\d+)', q)
    if tmdb_query:
        q = tmdb_query.group(1)
    sort = (params.get('sort') or ['landed'])[0]
    total_key = (database, tab, state, q)
    # A catalog.todb_id link is useful for a preload row, but it is not a
    # reason to hide a work that already owns real resources.  The old rule
    # hid every lower work_id in a duplicate group, including the copy users
    # actually needed to find and play.  Keep the duplicate suppression only
    # for resource-less copies; resource-bearing works remain searchable.
    canonical_work = '''not exists (
        select 1 from catalog canonical
        join work_catalog primary_work on primary_work.work_id=canonical.todb_id
            and primary_work.kind=canonical.kind
        where canonical.tmdb_id=w.tmdb_id and canonical.kind=w.kind
          and canonical.todb_id<>w.work_id
          and not exists (
              select 1 from resource_state visible_resource
              where visible_resource.tmdb=w.tmdb_id
                and visible_resource.kind=case when w.kind='tv' then 'episode' else 'movie' end
          )
    )'''
    where, args = [canonical_work], []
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
    order = {'landed': 'coalesce(r.landed,0) desc,w.date desc',
             'new': 'w.date desc,coalesce(r.landed,0) desc',
             'old': 'w.date asc,coalesce(r.landed,0) asc',
             'vote': 'coalesce(w.vote,0) desc,w.date desc',
             'res': 'coalesce(r.n,0) desc,coalesce(r.landed,0) desc'}.get(sort, 'coalesce(r.landed,0) desc,w.date desc')
    con = sqlite3.connect(f'file:{database}?mode=ro', uri=True, timeout=10)
    con.row_factory = sqlite3.Row
    try:
        # Building this index walks the complete episode and resource tables.
        # Keep the normal catalogue page fast and build it only when the user
        # explicitly asks for a resource-state filter.
        heavy_states = {'missing', 'unsynced', 'low_quality', 'multi_version',
                        'mixed_quality', 'probe', 'complete'}
        needs_status_index = state in heavy_states and state != 'multi_version'
        status_map = _status_index(con, database) if needs_status_index else None
        base = ' from work_catalog w ' + _join() + ' where ' + ' and '.join(where)
        multi_version_tmdbs = None
        if state == 'multi_version':
            multi_version_tmdbs = _multi_version_tmdb_ids(con, database)
            con.execute('create temp table _catalog_multi_version_tmdb(tmdb integer primary key)')
            con.executemany(
                'insert into _catalog_multi_version_tmdb(tmdb) values (?)',
                [(tmdb,) for tmdb in sorted(multi_version_tmdbs)],
            )
            where.append(
                "w.kind='tv' and w.tmdb_id in (select tmdb from _catalog_multi_version_tmdb)"
            )
            base = ' from work_catalog w ' + _join() + ' where ' + ' and '.join(where)
        # A normal page used to calculate all three global resource totals
        # before fetching its first page. Those repeated aggregate joins added
        # more than a second to every request. Calculate only the total needed
        # by this request and expose the count for the selected state.
        state_work_ids = None
        if multi_version_tmdbs is not None:
            total = con.execute('select count(*)' + base, args).fetchone()[0]
            sums = {'multi_version': total}
        elif status_map is not None:
            total = None
            sums = {}
        elif state == 'all':
            # There is no resource predicate in the unfiltered state, so the
            # count does not need the grouped resource join.
            count_source = ' from work_catalog w where ' + ' and '.join(where)
            with _query_cache_lock:
                cached_total = _total_cache.get(total_key)
            if cached_total and now - cached_total[0] < _QUERY_TTL:
                total = cached_total[1]
            else:
                total = con.execute('select count(*)' + count_source, args).fetchone()[0]
                with _query_cache_lock:
                    _total_cache[total_key] = (now, total)
            sums = {'all': total} if tab == 'all' and not q else {}
        else:
            with _query_cache_lock:
                cached_total = _total_cache.get(total_key)
            if cached_total and now - cached_total[0] < _QUERY_TTL:
                total = cached_total[1]
            else:
                total = con.execute('select count(*)' + base, args).fetchone()[0]
                with _query_cache_lock:
                    _total_cache[total_key] = (now, total)
            sums = {state: total}
        if status_map is not None:
            state_keys = ('missing', 'unsynced', 'low_quality', 'multi_version',
                          'mixed_quality', 'probe', 'complete')
            sums.update({key: 0 for key in state_keys})
            canonical_ids = con.execute(
                'select w.work_id from work_catalog w where ' + canonical_work
            ).fetchall()
            state_work_ids = []
            for row in canonical_ids:
                work_id = int(row['work_id'])
                flags = status_map.get(work_id, {})
                for key in state_keys:
                    sums[key] += bool(flags.get(key))
                if flags.get(state):
                    state_work_ids.append((work_id,))
            # The status index is computed in Python because it combines
            # episode expectations with media probes. Materialize only the
            # selected work IDs in a connection-local temp table so the final
            # SQL fetches one page instead of loading the whole catalogue.
            con.execute('create temp table _catalog_state_ids(work_id integer primary key)')
            con.executemany('insert into _catalog_state_ids(work_id) values (?)', state_work_ids)
            where.append('w.work_id in (select work_id from _catalog_state_ids)')
            base = ' from work_catalog w ' + _join() + ' where ' + ' and '.join(where)
            total = con.execute('select count(*)' + base, args).fetchone()[0]
        where_state = ''
        row_limit = 1000000 if where_state else size
        row_offset = 0 if where_state else page * size
        has_catalog_ep = bool(con.execute(
            "select 1 from sqlite_master where type='table' and name='catalog_ep'"
        ).fetchone())
        if has_catalog_ep:
            seasons_expr = (
                'coalesce(nullif((select count(distinct e.season) from catalog_ep e '
                'where e.tmdb_id=w.tmdb_id and e.kind=w.kind and e.season>0),0),'
                'nullif(w.seasons,0),'
                '(select count(distinct e.season_number) from todb_episode e where e.video_id=w.work_id),0)'
            )
            episodes_expr = (
                'case when w.kind=\'tv\' then '
                'coalesce(nullif((select count(*) from catalog_ep e '
                'where e.tmdb_id=w.tmdb_id and e.kind=w.kind),0),'
                'nullif(w.eps_total,0),'
                '(select count(*) from todb_episode e where e.video_id=w.work_id),0) '
                'else coalesce(w.eps_total,0) end'
            )
        else:
            seasons_expr = (
                'coalesce(nullif(w.seasons,0),'
                '(select count(distinct e.season_number) from todb_episode e where e.video_id=w.work_id),0)'
            )
            episodes_expr = (
                'coalesce(nullif(w.eps_total,0),'
                '(select count(*) from todb_episode e where e.video_id=w.work_id),0)'
            )
        rows = con.execute('''select w.work_id,w.kind,w.title,w.orig_title,w.date,
                w.tmdb_id tmdb,w.poster,w.poster_key,w.overview,w.genres,w.vote,
                ''' + seasons_expr + ''' seasons,
                ''' + episodes_expr + ''' eps_total,
                coalesce(r.n,0) have,coalesce(r.synced,0) synced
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
        _enrich_items(con, items)
        result = {'items': items, 'total': total, 'page': page, 'states': sums, 'facets': {}}
        with _query_cache_lock:
            _query_cache[cache_key] = (now, result)
        return result
    finally:
        con.close()


def detail(database, work_id):
    # Merge work, TODB, enriched episode metadata, and resource identities.
    con = sqlite3.connect(f'file:{database}?mode=ro', uri=True, timeout=10)
    con.row_factory = sqlite3.Row
    try:
        row = con.execute('select * from work_catalog where work_id=?', (int(work_id),)).fetchone()
        if not row:
            return {'ok': False}
        item = dict(row); work_id = int(work_id); tmdb_id = int(item.get('tmdb_id') or 0)
        episode_map = {}
        def merge(season, ep, name='', air_date='', priority=0):
            try: key = (int(season), int(ep))
            except (TypeError, ValueError): return
            if key[0] < 0 or key[1] <= 0: return
            value = episode_map.setdefault(key, {'season': key[0], 'ep': key[1], 'name': '', 'air_date': '', 'priority': -1})
            if priority >= value['priority']:
                value['name'] = name or value['name']; value['air_date'] = air_date or value['air_date']; value['priority'] = priority
            else:
                value['name'] = value['name'] or name or ''; value['air_date'] = value['air_date'] or air_date or ''
        if not item.get('genres') and tmdb_id:
            try:
                metadata = con.execute('select genres from catalog where tmdb_id=? and kind=?', (tmdb_id, item['kind'])).fetchone()
                if metadata: item['genres'] = metadata['genres'] or ''
            except sqlite3.OperationalError: pass
        for value in con.execute('select season_number,episode_number,title,date_air from work_episode where work_id=?', (work_id,)):
            merge(value['season_number'], value['episode_number'], value['title'], value['date_air'], 10)
        try:
            for value in con.execute('select season_number,episode_number,title,date_air from todb_episode where video_id=?', (work_id,)):
                merge(value['season_number'], value['episode_number'], value['title'], value['date_air'], 20)
        except sqlite3.OperationalError: pass
        try:
            for value in con.execute('select season,ep,name,air_date from catalog_ep where tmdb_id=? and kind=?', (tmdb_id, item['kind'])):
                merge(value['season'], value['ep'], value['name'], value['air_date'], 30)
        except sqlite3.OperationalError: pass
        if item['kind'] == 'tv' and tmdb_id:
            try:
                for value in con.execute('select rel from resource_state where tmdb=? and kind=?', (tmdb_id, 'episode')):
                    match = re.search(r'[Ss](\d+)[Ee](\d+)', value['rel'] or '')
                    if match: merge(match.group(1), match.group(2), '第 %d 集' % int(match.group(2)))
            except sqlite3.OperationalError: pass
        episodes = sorted(episode_map.values(), key=lambda value: (value['season'], value['ep']))
        by_season = {}
        for value in episodes: by_season.setdefault(value['season'], []).append(value)
        seasons = []
        for number in sorted(by_season):
            values = by_season[number]; dates = sorted(value['air_date'] for value in values if value['air_date'])
            seasons.append({'season_number': number, 'episode_count': len(values), 'date_air': dates[0] if dates else ''})
        if not seasons:
            seasons = [dict(value) for value in con.execute('select season_number,episode_count,date_air from work_season where work_id=? order by season_number', (work_id,))]
        metadata_sync = {'available': False, 'index_at': 0, 'structure_at': 0, 'state': '', 'attempts': 0, 'retry_after': 0, 'error': '', 'updated': 0}
        structure_state = 'unknown'
        try:
            sync = con.execute('select index_at,structure_at,state,attempts,retry_after,error,updated from work_metadata_sync where work_id=?', (work_id,)).fetchone()
        except sqlite3.OperationalError:
            sync = None
        if sync:
            metadata_sync.update({'available': True, 'index_at': int(sync['index_at'] or 0), 'structure_at': int(sync['structure_at'] or 0), 'state': str(sync['state'] or ''), 'attempts': int(sync['attempts'] or 0), 'retry_after': int(sync['retry_after'] or 0), 'error': str(sync['error'] or ''), 'updated': int(sync['updated'] or 0)})
            raw_state = metadata_sync['state']
            if metadata_sync['structure_at']: structure_state = 'complete'
            elif raw_state in {'retry', 'failed'}: structure_state = 'retry'
            elif raw_state in {'indexed', 'pending', 'running'}: structure_state = 'pending'
            elif raw_state in {'empty', 'no_structure'}: structure_state = 'empty'
            elif raw_state: structure_state = raw_state
        item.update(work_id=work_id, tmdb=tmdb_id, todb_id=0, detailId=work_id, files=[], attempts=[], fills={}, upgrades={}, new_rules={})
        item.update(metadata_sync=metadata_sync, structure_state=structure_state)
        # Work based detail routes must expose the same current series rules as
        # TMDB based routes, otherwise the UI submits revision 0 and a valid
        # existing priority rule is rejected as a stale write.
        try:
            import catalog_controls
            item['new_rule'] = catalog_controls.snapshot('new')[0].get(str(tmdb_id))
            item['fill_rule'] = catalog_controls.snapshot('fill')[0].get(str(tmdb_id))
        except (ImportError, OSError, sqlite3.Error):
            item['new_rule'] = None
            item['fill_rule'] = None
        item['poster_url'] = ('https://image.theotherdb.org/w500/' + item['poster_key'] if item.get('poster_key') else '')
        item['season_stats'] = [dict(season=value['season_number'], episodes=value['episode_count'], date_air=value['date_air']) for value in seasons]
        item['episodes'] = [dict(season=value['season'], ep=value['ep'], name=value['name'] or '第 %d 集' % value['ep'], air_date=value['air_date'] or '') for value in episodes]
        item['seasons'] = len(item['season_stats']) or int(item.get('seasons') or 0)
        item['eps_total'] = sum(int(value['episodes'] or 0) for value in item['season_stats']) or int(item.get('eps_total') or 0)
        item['have'] = con.execute('select count(*) from resource_state where tmdb=? and kind=?', (tmdb_id, 'episode' if item['kind'] == 'tv' else 'movie')).fetchone()[0] if tmdb_id else 0
        return item
    finally:
        con.close()
