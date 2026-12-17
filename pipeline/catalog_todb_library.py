"""Read-only TODB catalogue view for the media asset workspace.

This keeps the complete TODB universe visible without inventing TMDB IDs or
writing 382k external rows into the local catalog table.
"""
import sqlite3


def _kind(value):
    return 'tv' if str(value or '').casefold() in ('tv', 'series') else 'movie'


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
        todb_total = con.execute(f'select count(*) from todb_video t {resource_join} where {condition}', args).fetchone()[0]
        base_condition = "lower(t.video_type) in ('movie','tv','series')"
        base_args = []
        if tab in ('movie', 'tv'):
            base_condition += " and lower(t.video_type)='movie'" if tab == 'movie' else " and lower(t.video_type) in ('tv','series')"
        if q:
            base_condition += " and (t.title like ? or t.origin_title like ? or cast(t.video_id as text)=?)"
            base_args.extend([f'%{q}%', f'%{q}%', q])
        todb_all_total = con.execute(f'select count(*) from todb_video t {resource_join} where {base_condition}', base_args).fetchone()[0]
        todb_has_total = con.execute(f'select count(*) from todb_video t {resource_join} where {base_condition} and {have_sql}>0', base_args).fetchone()[0]
        todb_no_total = todb_all_total - todb_has_total
        local_candidates = con.execute(f'''select c.tmdb_id tmdb,c.kind,c.title,c.orig_title,c.date,c.poster,
                    coalesce(c.vote,0) vote,coalesce(r.n,0) have
                from catalog c left join (select tmdb,case kind when 'episode' then 'tv' else 'movie' end k,count(*) n
                  from resource_state where tmdb>0 group by tmdb,k) r
                  on r.tmdb=c.tmdb_id and r.k=c.kind
                where {catalog_condition}
                  and not exists(select 1 from todb_video t where t.video_id=c.todb_id)
                  and not exists(select 1 from todb_video t where cast(coalesce(t.tmdb_id,0) as integer)=c.tmdb_id
                    and case when lower(t.video_type)='movie' then 'movie' else 'tv' end=c.kind)''', catalog_args).fetchall()
        local_count = len(local_candidates)
        local_rows = local_candidates if state in ('all','no_resource') else []
        total = todb_total + len(local_rows)
        state_args = args[:]
        base = "lower(t.video_type) in ('movie','tv','series')"
        if tab in ('movie','tv'):
            base += " and lower(t.video_type)='movie'" if tab == 'movie' else " and lower(t.video_type) in ('tv','series')"
        if q:
            base += " and (t.title like ? or t.origin_title like ? or cast(t.video_id as text)=?)"
        states = {}
        for key, extra in (('has_resource', have_sql + '>0'), ('no_resource', have_sql + '=0')):
            states[key] = con.execute(f'select count(*) from todb_video t {resource_join} where {base} and {extra}', state_args).fetchone()[0]
        states['has_resource'] = todb_has_total
        states['no_resource'] = todb_no_total + local_count
        states['all'] = todb_all_total + local_count
        todb_limit = max(0, min(size, todb_total - page * size))
        rows = con.execute(f'''select t.video_id,t.video_type,t.title,t.origin_title,t.date_air,t.year,
                cast(coalesce(t.tmdb_id,0) as integer) tmdb,t.todb_status,
                coalesce(c.poster,'') poster,coalesce(c.vote,0) vote,
                {have_sql} have
            from todb_video t {resource_join} left join catalog c
              on c.tmdb_id=cast(coalesce(t.tmdb_id,0) as integer)
             and c.kind=case when lower(t.video_type)='movie' then 'movie' else 'tv' end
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
            item['local'] = False
            item['have'] = int(item.get('have') or 0)
            item['state'] = '已入库' if item['have'] else '无资源'
            item['tmdb'] = int(item.get('tmdb') or 0)
            item['external_url'] = f'https://theotherdb.org/video/{item["todb_id"]}' if not item['tmdb'] else ''
            item['vote'] = float(item.pop('vote') or 0)
            item['todb'] = True
            items.append(item)
        local_offset = max(0, page * size - todb_total)
        local_limit = local_offset + max(0, size - len(rows))
        for row in local_rows[local_offset:local_limit]:
            item = dict(row)
            item.update(todb_id=0, orig_title=item.get('orig_title') or '',
                       date=item.get('date') or '', poster=item.get('poster') or '', local=False,
                       have=0, state='无资源', tmdb=int(item.get('tmdb') or 0),
                       external_url='', vote=float(item.get('vote') or 0), todb=False)
            items.append(item)
        return {'items': items, 'total': total, 'page': page, 'states': states, 'facets': {}}
    finally:
        con.close()
