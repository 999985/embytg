import contextlib
import datetime
import re
from pathlib import Path
import sqlite3
import time


STORE = Path(__file__).with_name('.catalog_controls.sqlite3')
LIBRARY = Path('/opt/embytg/pipeline/tg.db')


def snapshot(lane):
    if not STORE.exists():
        return {}, []
    with contextlib.closing(sqlite3.connect(STORE.as_uri()+'?mode=ro', uri=True)) as database:
        database.row_factory = sqlite3.Row
        if not database.execute("select 1 from sqlite_master where name='actions'").fetchone():
            return {}, []
        entries = database.execute('select * from actions where lane=? order by revision desc', (lane,))
        latest, history = {}, []
        now = time.time()
        for entry in entries:
            if len(history) < 20:
                history.append(dict(entry))
            if entry['target'] not in latest:
                state = dict(entry)
                if state['expires'] and state['expires'] <= now:
                    state['action'] = 'reset'
                latest[entry['target']] = state
        return latest, history


def worker_paused(worker):
    return snapshot('worker')[0].get(worker, {}).get('action') == 'pause'


def record(lane, target, title, action, note, revision):
    now = int(time.time())
    expires = now + 86400 if action in ('pause','priority','fill') else 0
    with contextlib.closing(sqlite3.connect(STORE)) as database, database:
        database.execute('begin immediate')
        database.execute('''create table if not exists actions(
            revision integer primary key, lane text, target text, title text,
            action text, note text, ts integer, expires integer)''')
        database.execute('create index if not exists by_target on actions(lane,target,revision)')
        previous = database.execute('select max(revision) from actions where lane=? and target=?',
                                    (lane,target)).fetchone()[0] or 0
        if previous != revision:
            raise LookupError
        result = database.execute('insert into actions values(null,?,?,?,?,?,?,?)',
                                  (lane,target,title,action,note,now,expires))
        return dict(revision=result.lastrowid, expires=expires)


def fill_item(connection, target):
    if not re.fullmatch(r'[1-9]\d{0,9}:[1-9]\d{0,2}:[1-9]\d{0,2}',target):
        raise ValueError
    tmdb, season, episode = map(int,target.split(':'))
    dates = connection.execute('''select air_date from catalog_ep where tmdb_id=? and season=? and ep=?
        union select e.date_air from todb_episode e join catalog c on c.todb_id=e.video_id
        where c.tmdb_id=? and c.kind='tv' and e.season_number=? and e.episode_number=?''',
        (tmdb,season,episode)*2).fetchall()
    today = datetime.datetime.now(datetime.timezone(datetime.timedelta(hours=8))).date()
    if not dates or episode>800:
        return None
    for row in dates:
        try:
            if datetime.date.fromisoformat(str(row[0])[:10])>=today:
                return None
        except ValueError:
            return None
    target_title = connection.execute('''select name from catalog_ep where tmdb_id=? and season=? and ep=?
        union select e.title from todb_episode e join catalog c on c.todb_id=e.video_id
        where c.tmdb_id=? and c.kind='tv' and e.season_number=? and e.episode_number=? limit 1''',
        (tmdb, season, episode, tmdb, season, episode)).fetchone()
    target_title = re.sub(r'\s+', '', str(target_title[0] if target_title else '')).casefold()
    folders = set()
    existing = set()
    for rel, lib, title in connection.execute("select rel,lib,title from resource_state where tmdb=? and kind='episode'",(tmdb,)):
        match = re.search(r'S(\d+)E(\d+)',Path(rel or '').name,re.I)
        folder = re.search(r'/Season\s*(\d+)/',rel or '',re.I)
        if not match or (folder and int(folder[1])!=int(match[1])):
            return None
        if int(match[2]) == episode and int(match[1]) != season and target_title:
            try:
                nfo = (Path('/opt/embytg/mnt/embytg') / rel).with_suffix('.nfo')
                text = nfo.read_text(encoding='utf-8', errors='ignore')
                found = re.search(r'<title>\s*(.*?)\s*</title>', text, re.I | re.S)
            except (OSError, UnicodeError):
                found = None
            if found and re.sub(r'\s+', '', found[1]).casefold() == target_title:
                return None
        if int(match[1])==season:
            existing.add(int(match[2]))
            folders.add((lib,title))
    if len(folders)!=1 or episode in existing:
        return None
    lib, title = folders.pop()
    if not title or not lib or '/' in title or title in ('.','..'):
        return None
    return dict(lane='fill',tmdb=tmdb,season=season,missing=[episode],total_missing=1,
                lib=lib.split('/')[-1],dir=title,series=title.split(' (')[0])


def requested_fills(states):
    targets = [key for key,state in states.items() if state['action']=='fill']
    if not targets:
        return []
    with contextlib.closing(sqlite3.connect(LIBRARY.as_uri()+'?mode=ro',uri=True,timeout=2)) as connection:
        return [item for target in targets if (item:=fill_item(connection,target))]


def request_priorities():
    if not LIBRARY.exists():
        return {}
    try:
        with contextlib.closing(sqlite3.connect(LIBRARY.as_uri()+'?mode=ro',uri=True,timeout=2)) as connection:
            connection.row_factory = sqlite3.Row
            if not connection.execute("select 1 from sqlite_master where name='cat_req'").fetchone():
                return {}
            if not connection.execute("select 1 from sqlite_master where name='cat_req_history'").fetchone():
                return {row['tmdb_id']: 1 for row in connection.execute("select tmdb_id from cat_req")}
            rows = connection.execute('''select p.tmdb_id,h.stage,h.priority from cat_req p
                join cat_req_history h on h.tmdb_id=p.tmdb_id and h.kind=p.kind and h.created=p.ts
                where h.revision=(select max(h2.revision) from cat_req_history h2
                    where h2.tmdb_id=h.tmdb_id and h2.kind=h.kind and h2.created=h.created)
                  and not exists (select 1 from resource_state r
                    where r.tmdb=p.tmdb_id and r.kind=case p.kind when 'tv' then 'episode' else 'movie' end)''')
            return {row['tmdb_id']: 2 if row['priority']=='high' else 1
                    for row in rows if row['stage'] in ('pending','working')}
    except (OSError, sqlite3.Error):
        return {}


def candidates(items, states):
    if not states:
        return items
    return [item for item in items if states.get(str(item.get('tmdb')),{}).get('action') != 'pause']


def prioritize(items, states, eligible, request_states=None):
    targets = {key for key,state in states.items() if state['action']=='priority'}
    requested = {key for key,state in states.items() if state['action']=='fill'}
    request_states = request_states or {}
    if not targets and not requested and not request_states:
        return items
    specific, requested_high, requested_normal, preferred, others = [], [], [], [], []
    for item in items:
        episode = f"{item.get('tmdb')}:{item.get('season')}:{item.get('ep')}"
        if episode in targets and eligible(item):
            specific.append(item)
        elif requested and any(f"{item.get('tmdb')}:{item.get('season')}:{number}" in requested for number in item.get('missing') or []) and eligible(item):
            specific.append(item)
        elif str(item.get('tmdb')) in targets and eligible(item):
            preferred.append(item)
        elif request_states.get(int(item.get('tmdb') or 0)) and eligible(item):
            request_priority = request_states[int(item.get('tmdb') or 0)]
            (requested_high if request_priority == 2 else requested_normal).append(item)
        else:
            others.append(item)
    return specific + requested_high + requested_normal + preferred + others
