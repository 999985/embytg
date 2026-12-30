import contextlib
import datetime
import re
from pathlib import Path
import sqlite3
import time

import nfo_std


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
    if not re.fullmatch(r'[1-9]\d{0,9}:(?:0|[1-9]\d{0,2}):[1-9]\d{0,2}',target):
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
    # A long-running show may keep every file in one physical Season 01 folder
    # while catalog_ep partitions absolute episode numbers into TMDB seasons.
    # Use the existing library/title as the destination template without
    # requiring the physical folder number to equal the metadata season.
    folders = set()
    existing = set()
    for rel, lib, title in connection.execute("select rel,lib,title from resource_state where tmdb=? and kind='episode'",(tmdb,)):
        match = re.search(r'S(\d+)E(\d+)',Path(rel or '').name,re.I)
        if not match:
            return None
        folder = re.search(r'/Season\s*([^/]+)/',rel or '',re.I)
        physical_season = int(folder[1]) if folder and folder[1].isdigit() else int(match[1])
        folders.add((lib,title))
        if int(match[2]) == episode:
            same_season = int(match[1]) == season or physical_season == season
            if same_season:
                existing.add(episode)
            elif target_title:
                # Absolute-numbered legacy libraries can have filename season
                # S01 for an episode catalogued in a later TMDB season. Treat
                # it as present only when its NFO title confirms the same episode.
                try:
                    nfo = (Path('/opt/embytg/mnt/embytg') / rel).with_suffix('.nfo')
                    found_title = nfo_std.title_of(nfo.read_text(encoding='utf-8', errors='ignore'))
                except (OSError, UnicodeError):
                    found_title = ''
                if found_title and re.sub(r'\s+', '', found_title).casefold() == target_title:
                    existing.add(episode)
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


def requested_series_priorities(states):
    """Materialize missing episodes for series-wide fill priorities."""
    targets = [int(key) for key, state in states.items()
               if state.get('action') == 'priority' and str(key).isdecimal()]
    if not targets:
        return []
    with contextlib.closing(sqlite3.connect(LIBRARY.as_uri()+'?mode=ro', uri=True, timeout=3)) as connection:
        connection.row_factory = sqlite3.Row
        out = []
        for tmdb in targets:
            seasons = connection.execute(
                'select distinct season from catalog_ep where tmdb_id=? and season>0 order by season desc',
                (tmdb,)).fetchall()
            for season_row in seasons:
                season = int(season_row[0])
                missing = []
                for row in connection.execute(
                    'select ep from catalog_ep where tmdb_id=? and season=? and ep>0 order by ep desc',
                    (tmdb, season)):
                    target = f'{tmdb}:{season}:{int(row[0])}'
                    try:
                        item = fill_item(connection, target)
                    except ValueError:
                        item = None
                    if item:
                        missing.extend(item['missing'])
                if missing:
                    try:
                        sample = fill_item(connection, f'{tmdb}:{season}:{max(missing)}')
                    except ValueError:
                        sample = None
                    if sample:
                        sample['missing'] = sorted(set(missing), reverse=True)
                        sample['total_missing'] = len(sample['missing'])
                        out.append(sample)
        return out


def episode_present(connection, target):
    """Whether a targeted episode is already registered in the local ledger."""
    if not re.fullmatch(r'[1-9]\d{0,9}:(?:0|[1-9]\d{0,2}):[1-9]\d{0,2}', target):
        return False
    tmdb, season, episode = map(int, target.split(':'))
    try:
        prefix = f'tv|id:{tmdb}|('
        hi = prefix[:-1] + chr(ord(prefix[-1]) + 1)
        for (key,) in connection.execute('select k from state_key where k>=? and k<?', (prefix,hi)):
            if f'({season}, {episode})' in str(key):
                return True
    except sqlite3.Error:
        pass
    metadata = connection.execute('select 1 from catalog_ep where tmdb_id=? and season=? and ep=?',
                                  (tmdb,season,episode)).fetchone()
    distinct_seasons = connection.execute('select count(distinct season) from catalog_ep where tmdb_id=? and ep=?',
                                          (tmdb,episode)).fetchone()[0]
    wanted = re.compile(rf'S(\d+)E0*{episode}(?!\d)', re.I)
    for item in connection.execute("select rel from resource_state where tmdb=? and kind='episode'", (tmdb,)):
        rel = str(item[0] or '')
        match = wanted.search(Path(rel).name)
        if not match:
            continue
        folder = re.search(r'/Season\s*(\d+)/',rel,re.I)
        physical_season = int(folder[1]) if folder else int(match[1])
        if int(match[1]) == season or physical_season == season:
            return True
        if metadata and distinct_seasons == 1:
            return True
        if metadata:
            title_row = connection.execute('select name from catalog_ep where tmdb_id=? and season=? and ep=?',
                                           (tmdb,season,episode)).fetchone()
            expected = re.sub(r'\s+', '', str(title_row[0] if title_row else '')).casefold()
            if expected:
                try:
                    nfo = (Path('/opt/embytg/mnt/embytg') / rel).with_suffix('.nfo')
                    found = nfo_std.title_of(nfo.read_text(encoding='utf-8', errors='ignore'))
                except (OSError, UnicodeError):
                    found = ''
                if found and re.sub(r'\s+', '', found).casefold() == expected:
                    return True
    return False


def requested_priorities(states):
    """Return concrete single-episode new-lane items for active priority rules."""
    targets = [key for key,state in states.items()
               if state.get('action') == 'priority' and ':' in key]
    if not targets:
        return []
    out = []
    with contextlib.closing(sqlite3.connect(LIBRARY.as_uri()+'?mode=ro', uri=True, timeout=2)) as connection:
        connection.row_factory = sqlite3.Row
        for target in targets:
            try:
                tmdb, season, episode = map(int, target.split(':'))
            except (TypeError, ValueError):
                continue
            meta = connection.execute('''select c.title,c.date,e.name,e.air_date
                from catalog c left join catalog_ep e
                  on e.tmdb_id=c.tmdb_id and e.season=? and e.ep=?
                where c.tmdb_id=? and c.kind='tv' ''', (season,episode,tmdb)).fetchone()
            template = connection.execute('''select rel,lib,title from resource_state
                where tmdb=? and kind='episode' order by rel limit 1''', (tmdb,)).fetchone()
            if not meta or not template:
                continue
            rel = template['rel'] or ''
            match = re.search(r'/Season\s*[^/]+/', rel, re.I)
            directory = template['title'] or ''
            if not directory or not template['lib']:
                continue
            out.append(dict(lane='new',tmdb=tmdb,season=season,ep=episode,
                            missing=[episode],total_missing=1,
                            lib=str(template['lib']).split('/')[-1],dir=directory,
                            series=(meta['title'] or str(tmdb)).split(' (')[0],
                            title=meta['name'] or meta['title'] or str(tmdb),
                            air_date=meta['air_date'] or '',priority_target=target))
    return out


def requested_upgrades(states):
    """Materialize manual upgrade targets from real resource_state rows."""
    targets=[key for key,state in states.items() if state.get('action')=='priority' and ':' in key]
    if not targets:return []
    out=[]
    with contextlib.closing(sqlite3.connect(LIBRARY.as_uri()+'?mode=ro',uri=True,timeout=2)) as c:
        c.row_factory=sqlite3.Row
        for target in targets:
            try: tmdb,season,ep=map(int,target.split(':'))
            except (TypeError,ValueError): continue
            row=c.execute('''select c.title,c.date,r.rel,r.lib,r.title as dirname,r.size,r.width,r.height,r.dur_sec,r.landed_at
                from resource_state r join catalog c on c.tmdb_id=r.tmdb and c.kind='tv'
                where r.tmdb=? and r.kind='episode' order by r.landed_at desc''', (tmdb,)).fetchall()
            row=next((candidate for candidate in row
                      if re.search(rf'S0*{season}E0*{ep}(?!\d)', Path(candidate['rel'] or '').name, re.I)), None)
            if not row: continue
            q='2160p' if int(row['width'] or 0)>=3000 or int(row['height'] or 0)>=1800 else '1080p'
            out.append(dict(lane='upgrade',tmdb=tmdb,season=season,ep=ep,lib=str(row['lib'] or '').split('/')[-1],dir=row['dirname'] or '',series=(row['title'] or str(tmdb)).split(' (')[0],
                            current_quality=q,current_rel=row['rel'],current_size=row['size'],target_quality='2160p',
                            reason='manual_priority',mbps=(8*row['size']/row['dur_sec']/1e6 if row['dur_sec'] else 0),manual=True))
    return out


def candidates(items, states):
    if not states:
        return items
    return [item for item in items if states.get(str(item.get('tmdb')),{}).get('action') != 'pause']


def prioritize(items, states, eligible):
    targets = {key for key,state in states.items() if state['action']=='priority'}
    requested = {key for key,state in states.items() if state['action']=='fill'}
    if not targets and not requested:
        return items
    specific, preferred, others = [], [], []
    for item in items:
        episode = f"{item.get('tmdb')}:{item.get('season')}:{item.get('ep')}"
        if episode in targets and eligible(item):
            specific.append(item)
        # A targeted fill must be placed ahead of automatic candidates even
        # when the queue item has no source label yet.  Source availability is
        # checked again by the claimant; using the source filter here made a
        # valid S/E rule appear active while it stayed behind auto work.
        elif requested and any(f"{item.get('tmdb')}:{item.get('season')}:{number}" in requested for number in item.get('missing') or []):
            specific.append(item)
        elif str(item.get('tmdb')) in targets and eligible(item):
            preferred.append(item)
        else:
            others.append(item)
    # For a series-wide fill priority, walk the newest metadata season and
    # episode first. Automatic queue order may be stale or grouped oldest-first.
    series_targets = {str(key) for key,state in states.items()
                      if state.get('action')=='priority' and str(key).isdecimal()}
    if series_targets:
        order = {target:index for index,target in enumerate(
            sorted(series_targets,key=lambda target:states[target].get('revision',0),reverse=True))}
        preferred.sort(key=lambda item:(order.get(str(item.get('tmdb')),len(order)),
                                        -int(item.get('season') or 0),
                                        -max([int(ep) for ep in item.get('missing') or []] or [int(item.get('ep') or 0)])))
    return specific + preferred + others
