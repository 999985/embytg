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
        where.append("lower(t.video_type)=?")
        args.append(tab)
    if q:
        where.append("(t.title like ? or t.origin_title like ? or cast(t.video_id as text)=?)")
        args.extend([f'%{q}%', f'%{q}%', q])
    have_sql = "(select count(*) from resource_state r where r.tmdb=cast(coalesce(t.tmdb_id,0) as integer) and r.kind=case when lower(t.video_type)='movie' then 'movie' else 'episode' end)"
    if state == 'has_resource':
        where.append(have_sql + '>0')
    elif state == 'no_resource':
        where.append(have_sql + '=0')
    condition = ' and '.join(where)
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
        total = con.execute(f'select count(*) from todb_video t where {condition}', args).fetchone()[0]
        state_args = args[:]
        base = "lower(t.video_type) in ('movie','tv','series')"
        if tab in ('movie','tv'):
            base += " and lower(t.video_type)=?"
        if q:
            base += " and (t.title like ? or t.origin_title like ? or cast(t.video_id as text)=?)"
        states = {}
        for key, extra in (('has_resource', have_sql + '>0'), ('no_resource', have_sql + '=0')):
            states[key] = con.execute(f'select count(*) from todb_video t where {base} and {extra}', state_args).fetchone()[0]
        rows = con.execute(f'''select t.video_id,t.video_type,t.title,t.origin_title,t.date_air,t.year,
                cast(coalesce(t.tmdb_id,0) as integer) tmdb,t.todb_status,
                coalesce(c.poster,'') poster,coalesce(c.vote,0) vote,
                {have_sql} have
            from todb_video t left join catalog c
              on c.tmdb_id=cast(coalesce(t.tmdb_id,0) as integer)
             and c.kind=case when lower(t.video_type)='movie' then 'movie' else 'tv' end
            where {condition} order by {order} limit ? offset ?''', args + [size, page * size]).fetchall()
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
        return {'items': items, 'total': total, 'page': page, 'states': states, 'facets': {}}
    finally:
        con.close()
