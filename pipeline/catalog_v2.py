import contextlib
from collections import Counter, defaultdict
import datetime
import fcntl
import json
import os
from pathlib import Path
import re
import sqlite3
import threading
import time
import quality_gate


_lock = threading.Lock()
_snapshot = {}
_index = {}
_zone = datetime.timezone(datetime.timedelta(hours=8))
WATCH_FILE = Path('/opt/embytg/config/catalog_v2_watchlist.json')


def rows(connection, sql, args=()):
    return [dict(row) for row in connection.execute(sql, args)]


def overview(connection, now):
    today = datetime.datetime.fromtimestamp(now, _zone).date()
    first = today - datetime.timedelta(days=29)
    start = datetime.datetime.combine(first, datetime.time(), _zone).timestamp()
    days = [{'day': (first + datetime.timedelta(days=index)).isoformat(), 'movies': 0,
             'episodes': 0, 'bytes': 0} for index in range(30)]
    for entry in rows(connection, '''select cast((landed_at-?)/86400 as integer) slot,
        sum(kind='movie') movies, sum(kind='episode') episodes, coalesce(sum(size),0) bytes
        from resource_state where landed_at>=? and landed_at<=? group by slot''', (start, start, now)):
        days[entry.pop('slot')].update(entry)
    totals = rows(connection, '''select count(*) files, coalesce(sum(size),0) bytes,
        count(case when kind='movie' then 1 end) movies, count(case when kind='episode' then 1 end) episodes,
        count(case when emby_at>0 then 1 end) synced from resource_state''')[0]
    video = rows(connection, '''select quality(width,height) label, count(*) amount
        from resource_state group by label order by amount desc''')
    codecs = rows(connection, '''select coalesce(nullif(upper(vcodec),''),'未知') label,count(*) amount
        from resource_state group by label order by amount desc''')
    recent = rows(connection, '''with latest as (select tmdb, case kind when 'episode' then 'tv' else 'movie' end kind,
        max(landed_at) landed,count(*) have from resource_state where tmdb>0 group by tmdb,kind)
        select latest.*, catalog.title, catalog.date, catalog.poster from latest join catalog
        on catalog.tmdb_id=latest.tmdb and catalog.kind=latest.kind order by landed desc limit 12''')
    for item in recent:
        item['local'] = (item['poster'] or '').startswith('local:')
        if item['local']:
            item['poster'] = ''
    ranking = rows(connection, '''select title,tmdb,case kind when 'episode' then 'tv' else 'movie' end kind,
        sum(size) bytes,count(*) files from resource_state group by title,tmdb,kind order by bytes desc limit 20''')
    sources = rows(connection, '''select src,count(*) attempts,sum(result='ok') successful,sum(size) bytes
        from source_stat where ts>=? group by src order by attempts desc''', (start,))
    hours = rows(connection, '''select strftime('%H',landed_at,'unixepoch','+8 hours') label,count(*) amount
        from resource_state where landed_at>=? group by label order by label''', (start,))
    return dict(days=days, totals=totals, video=video, codecs=codecs, recent=recent, timestamp=now,
                ranking=ranking, sources=sources, hours=hours)


def quality(width, height):
    return quality_gate.tier(width, height) if width and height else '未知'


def episode_number(name):
    match = re.search(r'S(\d+)E(\d+)', name, re.I)
    return (int(match[1]), int(match[2])) if match else None


def schedule(connection, start, end, ident=None):
    extra = ' and catalog.tmdb_id=?' if ident is not None else ''
    args = (start, end, ident) if ident is not None else (start, end)
    entries = {}
    for table, join, season, episode, date, name in [
            ('catalog_ep', 'catalog.tmdb_id=e.tmdb_id', 'season', 'ep', 'air_date', 'name'),
            ('todb_episode', 'catalog.todb_id=e.video_id', 'season_number', 'episode_number', 'date_air', 'title')]:
        for item in rows(connection, f'''select catalog.tmdb_id tmdb,catalog.title,catalog.kind,
                e.{season} season,e.{episode} ep,e.{date} air_date,e.{name} name from {table} e
                join catalog on {join} and catalog.kind='tv' where e.{date} between ? and ?
                and e.{season}>0 and e.{episode}>0 {extra}''', args):
            entries[item['tmdb'], item['season'], item['ep']] = item
    return list(entries.values())


def build_index(connection, now):
    today = datetime.datetime.fromtimestamp(now, _zone).date()
    resources = defaultdict(list)
    owned = defaultdict(set)
    for row in connection.execute('''select tmdb,case kind when 'episode' then 'tv' else 'movie' end category,
            lib,rel,width,height,size,dur_sec,vcodec,subs,landed_at,emby_at from resource_state where tmdb>0'''):
        key = row['tmdb'], row['category']
        resources[key].append(row)
        number = episode_number(row['rel'])
        if number and key[1] == 'tv':
            owned[key[0]].add(number)
    items = rows(connection, '''select tmdb_id tmdb,kind,title,orig_title,date,poster,vote,status,genres,eps_total
        from catalog''')
    for item in items:
        files = resources[item['tmdb'], item['kind']]
        item['have'] = len(files)
        item['local'] = (item['poster'] or '').startswith('local:')
        if item['local']:
            item['poster'] = ''
        item['landed'] = max((row['landed_at'] or 0 for row in files), default=0)
        item['bytes'] = sum(row['size'] or 0 for row in files)
        item['qualities'] = sorted({quality(row['width'], row['height']) for row in files})
        item['codecs'] = sorted({(row['vcodec'] or '未知').upper() for row in files})
        item['libs'] = sorted({row['lib'].split('/')[-1] for row in files if row['lib']})
        flags = set()
        seen = set()
        for row in files:
            number = episode_number(row['rel']) if item['kind']=='tv' else (0, 0)
            if number and number in seen:
                flags.add('多版本')
            seen.add(number)
            if not row['dur_sec'] or not row['width'] or not row['height']:
                flags.add('探测不全')
            else:
                tier = quality(row['width'], row['height'])
                if (row['size'] or 0)*8/1e6/row['dur_sec'] < quality_gate.STOCK_MIN_MBPS.get(tier, 0):
                    flags.add('低码率')
            if row['subs'] == 0:
                flags.add('无内封字幕')
            if not row['emby_at']:
                flags.add('未同步')
        if len(item['qualities'])>1:
            flags.add('画质混合')
        item['flags'] = sorted(flags)
    return dict(items=items, owned=owned, today=today.isoformat(), timestamp=now)


def library(connection, params, now, section):
    with _lock:
        if now-_index.get('timestamp',0)>=100:
            _index.update(build_index(connection,now))
        index = _index.copy()
    if section == 'calendar':
        start = datetime.date.fromisoformat(params.get('start',[index['today']])[0])
        end = start + datetime.timedelta(days=6)
        events = schedule(connection,start.isoformat(),end.isoformat())
        for event in events:
            event['have'] = (event['season'],event['ep']) in index['owned'][event['tmdb']]
        return dict(events=sorted(events,key=lambda item:(item['air_date'],item['title'],item['season'],item['ep'])),today=index['today'])
    tab = params.get('tab',['media'])[0]
    search = params.get('q',[''])[0].casefold()
    records = index['items']
    facets = {field:Counter(value for item in records for value in item[field]) for field in ('qualities','codecs','flags','libs')}
    if tab in ('movie','tv'):
        records = [item for item in records if item['kind']==tab]
    if tab == 'media':
        records = [item for item in records if item['have']]
    if tab == 'watch':
        watched = set(read_watchlist()['ids'])
        records = [item for item in records if item['tmdb'] in watched and item['kind']=='tv']
    if search:
        records = [item for item in records if search in (item['title'] or '').casefold() or
                   search in (item['orig_title'] or '').casefold() or search==str(item['tmdb'])]
    for field in facets:
        if params.get(field):
            records = [item for item in records if params[field][0] in item[field]]
    for field in ('year','genre','status'):
        if params.get(field):
            value = params[field][0]
            records = [item for item in records if (item['date'] or '')[:4]==value] if field=='year' else [
                item for item in records if value in (item['genres' if field=='genre' else field] or '')]
    sort = params.get('sort',['landed'])[0]
    key = dict(new='date',res='have',vote='vote',bytes='bytes').get(sort,'landed')
    records = sorted(records,key=lambda item:item[key] or ('' if key=='date' else 0),reverse=True)
    offset = max(0,int(params.get('page',[0])[0]))*60
    return dict(items=records[offset:offset+60],total=len(records),facets=facets)


def tail(path, limit=65536):
    with path.open('rb') as stream:
        stream.seek(max(0, path.stat().st_size - limit))
        return stream.read(limit).decode(errors='replace')


def transfer(run, worker, claimed, now):
    if not re.fullmatch(r'[\w-]+', run or '') or not re.fullmatch(r'slot\d+', worker):
        return {}
    runner = Path('/opt/embytg-runner')
    work = runner / 'work' / run
    try:
        remote = not (work / 'job.json').exists()
        if remote:
            pipeline = Path('/opt/embytg/pipeline')
            claims = list((pipeline / '.gha_claims').glob(f'*.{run}.json'))
            if len(claims) != 1:
                return {}
            payload = json.loads(claims[0].read_text())
            runner = pipeline / '_gha_manifests.remote/node2-qwen/opt' / ('embytg-runner-'+worker[4:])
        else:
            payload = json.loads((work / 'job.json').read_text())
        name = Path(payload.get('job', payload)['name']).stem
        manifest = runner / ('_manifests.' + worker) / (name + '.json')
        updated = manifest.stat().st_mtime
        if updated < claimed:
            return {}
        record = json.loads(manifest.read_text())
        parts = {part['part_no']: part['plain_size'] for part in record['parts']}
        done = sum(parts.values())
        total = record['total_size']
        if not 0 <= done <= total or not total:
            return {}
        speeds = [] if remote else re.findall(r'累计 ([\d.]+) MB/s', tail(work / 'upload.log'))
        speed = float(speeds[-1]) if speeds and now-updated < 300 and done < total else 0
        return dict(done=done, total=total, updated=updated, speed=speed, remote=remote,
                    eta=round((total-done)/1e6/speed) if speed else None)
    except (OSError, ValueError, TypeError, KeyError):
        return {}


def history():
    events = []
    try:
        lines = tail(Path('/opt/embytg/pipeline/logs/upload_health.jsonl'), 262144).splitlines()
    except OSError:
        return events
    for line in reversed(lines):
        try:
            event = json.loads(line)
        except ValueError:
            continue
        events.append({key: event.get(key) for key in ('ts', 'result', 'rc', 'bytes', 'lane', 'slot')})
        if len(events) == 100:
            break
    return events


def tasks(connection, now):
    jobs = []
    for entry in rows(connection, 'select key,worker,ts,run_id from job_claim where ts+ttl>? order by ts desc', (now,)):
        entry.update(transfer(entry.pop('run_id'), entry['worker'], entry['ts'], now))
        key = entry.pop('key')
        match = re.search(r'id:(\d+)', key)
        episode = re.search(r'S\d+E\d+', key, re.I)
        kind = 'tv' if key.startswith('tv|') else 'movie'
        ident = int(match[1]) if match else 0
        title = connection.execute('select title from catalog where tmdb_id=? and kind=?', (ident, kind)).fetchone()
        jobs.append(dict(entry, title=title[0] if title else f'TMDB {ident}' if ident else '待匹配',
                         episode=episode[0] if episode else '', tmdb=ident, kind=kind))
    workers = rows(connection, '''select worker,ok,fail_worker,fail_source,fail_auth,last_ts,consec_fail
        from worker_stat order by last_ts desc''')
    return dict(jobs=jobs, workers=workers, timestamp=now, history=history())


def media(connection, params):
    ident = int(params['tmdb'][0])
    kind = 'episode' if params['kind'][0] == 'tv' else 'movie'
    files = rows(connection, '''select r.rel,size,landed_at,emby_at,width,height,vcodec,acodec,subs,dur_sec,
        s.ext,s.langs,quality(width,height) quality from resource_state r left join subs_emb s
        on s.item_id=r.emby_item and s.rel='/mnt/embytg/'||r.rel where tmdb=? and kind=? order by r.rel''', (ident, kind))
    for item in files:
        item['name'] = item.pop('rel').split('/')[-1]
        match = re.search(r'S(\d+)E(\d+)', item['name'], re.I)
        if match:
            item.update(season=int(match[1]), ep=int(match[2]))
    episodes = schedule(connection,'','9999-12-31',ident) if kind == 'episode' else []
    attempts = rows(connection, '''select ts,season,ep,result,size,lane from source_stat
        where tmdb=? and (coalesce(season,0)>0)=? order by ts desc limit 30''',(ident,kind=='episode'))
    return dict(files=files, episodes=sorted(episodes,key=lambda row:(row['season'],row['ep'])),attempts=attempts)


def cron_status():
    cron = Path('/root/.hermes/cron')
    data = json.loads((cron / 'jobs.json').read_text())
    jobs = data if isinstance(data, list) else data.get('jobs', [])
    report = []
    with contextlib.closing(sqlite3.connect(f'file:{cron}/executions.db?mode=ro',uri=True,timeout=1)) as database:
        for job in jobs:
            name = job.get('name') or ''
            if not re.search(r'emby|上片|片库|补集|媒体库',name,re.I):
                continue
            latest = database.execute('''select status,started_at,finished_at from executions where job_id=?
                    and (error is null or error not like '%claim ownership lost%') order by started_at desc limit 1''',
                    (job['id'],)).fetchone()
            status, started, finished = latest or ('pending',None,None)
            report.append(dict(name=re.split('[：，。]',name)[0][:32],enabled=bool(job.get('enabled')),
                               status=status,started=started,finished=finished))
    return report


def operations():
    audit = []
    try:
        lines = tail(Path('/opt/embytg/pipeline/logs/autoops_audit.jsonl')).splitlines()
    except OSError:
        lines = []
    for line in reversed(lines):
        try:
            event = json.loads(line)
        except ValueError:
            continue
        if event.get('kind') != 'cycle':
            continue
        snapshot = event.get('snapshot') or {}
        audit.append(dict(ts=event['ts'],findings=event.get('findings'),actions=event.get('actions'),
                          disk=snapshot.get('disk_free_gb'),mount=snapshot.get('mount_ok'),dry=event.get('dry')))
        if len(audit) == 20:
            break
    try:
        jobs = cron_status()
    except (sqlite3.Error, OSError, ValueError, KeyError):
        jobs = None
    return dict(audit=audit,cron=jobs)


def queue_data(lane):
    if lane not in ('new', 'fill', 'upgrade'):
        raise ValueError(lane)
    source = Path('/opt/embytg/pipeline') / f'.gha_queue_{lane}.json'
    return json.loads(source.read_text())


def queue_page(params):
    lane = params.get('lane', ['new'])[0]
    data = queue_data(lane)
    search = params.get('q', [''])[0].casefold()
    matches = [row for row in data['items'] if search in str(row.get('series')).casefold()
               or str(row.get('tmdb')) == search]
    start = max(0, int(params.get('page', [0])[0])) * 40
    fields = ('series','tmdb','lib','season','ep','missing','current_quality','target_quality')
    return dict(total=len(matches), generated=data['generated_at'],
                items=[{key:row.get(key) for key in fields} for row in matches[start:start+40]])


def valid_ids(entries):
    return isinstance(entries,list) and all(type(item) is int and 0 < item < 2**53 for item in entries)


def read_watchlist():
    try:
        with WATCH_FILE.open(encoding='utf-8') as stream:
            entries=json.load(stream)
            modified=os.fstat(stream.fileno()).st_mtime
    except FileNotFoundError:
        return {'ids':[],'updated':0}
    except (ValueError,RecursionError) as issue:
        raise OSError('invalid watchlist') from issue
    if not valid_ids(entries):
        raise OSError('invalid watchlist')
    return {'ids':sorted(set(entries)),'updated':modified}


def watchlist(action):
    if not isinstance(action,dict) or action.get('kind')!='tv' or action.get('action') not in ('add','remove','merge'):
        raise ValueError('invalid follow request')
    entries=action.get('ids') if action['action']=='merge' else [action.get('tmdb')]
    if not valid_ids(entries) or not entries:
        raise ValueError('invalid follow request')
    WATCH_FILE.parent.mkdir(parents=True,exist_ok=True)
    with Path(str(WATCH_FILE)+'.lock').open('a') as lock:
        os.chmod(lock.name,0o600)
        fcntl.flock(lock,fcntl.LOCK_EX)
        try:
            existing=read_watchlist()['ids']
            updated=set(existing)
            if action['action']=='remove':
                updated.discard(entries[0])
            else:
                updated.update(entries)
            result=sorted(updated)
            if result!=existing:
                temp=WATCH_FILE.with_name(WATCH_FILE.name+'.new')
                with temp.open('w',encoding='utf-8') as stream:
                    os.chmod(temp,0o600)
                    json.dump(result,stream)
                    stream.flush()
                    os.fsync(stream.fileno())
                os.replace(temp,WATCH_FILE)
            return {'ok':True,'on':entries[0] in updated,'ids':result}
        finally:
            fcntl.flock(lock,fcntl.LOCK_UN)


def personal(connection, params):
    action = params.get('kind', ['req'])[0]
    table = 'cat_fav' if action=='fav' else 'cat_req'
    records = rows(connection, f'''select p.tmdb_id tmdb,p.kind,c.title,c.poster,c.date,c.vote,p.ts
        from {table} p left join catalog c on p.tmdb_id=c.tmdb_id and p.kind=c.kind order by p.ts desc''')
    pending = {str(row.get('tmdb')) for row in queue_data('new')['items']} if records else set()
    active = {row[0] for row in connection.execute('select key from job_claim where ts+ttl>unixepoch()')}
    for item in records:
        ident = item['tmdb']
        item['missing'] = not item['title']
        if item['missing']:
            fallback = connection.execute('select title from todb_video where tmdb_id=? and video_type=? limit 1',
                                          (str(ident),item['kind'])).fetchone()
            item['title'] = fallback[0] if fallback else f'TMDB {ident}'
        item['local'] = (item['poster'] or '').startswith('local:')
        if item['local']:
            item['poster'] = ''
        item['have'] = connection.execute('select count(*) from resource_state where tmdb=? and kind=?',
            (ident,'episode' if item['kind']=='tv' else 'movie')).fetchone()[0]
        item['state'] = ('已领取' if any(key.startswith(f"{item['kind']}|id:{ident}|") for key in active)
                         else '已有资源' if item['have'] else '位于新增队列' if item['kind']=='tv' and str(ident) in pending
                         else '待匹配目录' if item['missing'] else '已提交')
    return dict(items=records,total=len(records))


def review(connection, params, now):
    missing = "kind in ('movie','episode') and coalesce(tmdb,0)<=0"
    counts = {row['kind']: row['amount'] for row in rows(connection,
        f'select kind,count(*) amount from resource_state where {missing} group by kind')}
    report = dict(timestamp=now, movies=counts.get('movie',0), episodes=counts.get('episode',0))
    if params.get('summary') == ['1']:
        return report
    kind = params.get('tab',['all'])[0]
    if kind not in ('movie','episode','all'):
        raise ValueError(kind)
    search = params.get('q',[''])[0].strip().lower()
    offset = max(0,int(params.get('page',['0'])[0])) * 40
    records = rows(connection, f'''select title,kind,lib,rel,landed_at,size,width,height,dur_sec
        from resource_state where {missing} and (?='all' or kind=?)
        order by landed_at desc,rel''', (kind,kind))
    for item in records:
        item['name'] = Path(item.pop('rel') or '').name
    if search:
        records = [item for item in records if search in (item['title'] or '').lower() or search in item['name'].lower()]
    return dict(report, total=len(records), items=records[offset:offset+40])


def query(database, section, params):
    if section == 'watchlist':
        return read_watchlist()
    with contextlib.closing(sqlite3.connect(f'file:{database}?mode=ro', uri=True, timeout=3)) as connection:
        connection.row_factory = sqlite3.Row
        connection.create_function('quality',2,quality,deterministic=True)
        now = int(time.time())
        if section == 'review':
            return review(connection,params,now)
        if section in ('calendar','library'):
            return library(connection,params,now,section)
        if section == 'ops':
            return operations()
        if section == 'queue':
            return queue_page(params)
        if section == 'personal':
            return personal(connection,params)
        if section == 'tasks':
            return tasks(connection, now)
        if section == 'media':
            return media(connection, params)
        if section != 'overview':
            raise ValueError(section)
        with _lock:
            if now - _snapshot.get('timestamp', 0) >= 45:
                connection.execute('begin')
                _snapshot.update(overview(connection, now))
            return _snapshot.copy()
