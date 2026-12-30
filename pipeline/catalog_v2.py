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
from urllib.error import HTTPError, URLError
import catalog_controls
import catalog_maintenance
import hashlib
import quality_gate
import identity_notes as IDN   # E656：「TMDB 无此片」唯一词表


_lock = threading.Lock()
_snapshot = {}
_index = {}
_zone = datetime.timezone(datetime.timedelta(hours=8))
WATCH_FILE = Path('/opt/embytg/config/catalog_v2_watchlist.json')
_LEGACY_LIBRARY_RESPONSE = """
    return dict(items=records[offset:offset+60],total=len(records),facets=facets)
"""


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
        max(landed_at) landed,count(*) have,sum(size) bytes,count(case when emby_at>0 then 1 end) synced,
        quality(width,height) resolution,size latest_size from resource_state where tmdb>0 group by tmdb,kind)
        select latest.*, catalog.title, catalog.date, catalog.poster from latest join catalog
        on catalog.tmdb_id=latest.tmdb and catalog.kind=latest.kind order by landed desc limit 12''')
    for item in recent:
        matches = connection.execute('''select distinct src from source_stat where tmdb=? and size=?
            and result='ok' and ts between ? and ? limit 2''',
            (item['tmdb'],item.pop('latest_size'),item['landed']-600,item['landed']+600)).fetchall()
        item['source'] = matches[0][0] if len(matches)==1 else None
        item['local'] = (item['poster'] or '').startswith('local:')
        if item['local']:
            item['poster'] = ''
    ranking = rows(connection, '''select title,tmdb,case kind when 'episode' then 'tv' else 'movie' end kind,
        sum(size) bytes,count(*) files from resource_state group by title,tmdb,kind order by bytes desc limit 20''')
    sources = rows(connection, '''select src,count(*) attempts,sum(result='ok') successful,sum(size) bytes
        from source_stat where ts>=? group by src order by attempts desc''', (start,))
    hours = rows(connection, '''select strftime('%H',landed_at,'unixepoch','+8 hours') label,count(*) amount
        from resource_state where landed_at>=? group by label order by label''', (start,))
    uploads = {}
    try:
        import catalog_upload_stats
        ledger = LEDGER
        try:
            databases = connection.execute('pragma database_list').fetchall()
            for row in databases:
                if row[1] == 'main' and row[2]:
                    ledger = Path(row[2]).parent / '.landings' / 'events.sqlite3'
                    break
        except sqlite3.Error:
            pass
        uploads = catalog_upload_stats.report(ledger, now=now, count=30)
    except (ImportError, OSError, sqlite3.Error, TypeError, ValueError):
        uploads = {'schema': 'embytg.upload-stats', 'version': 1,
                   'timezone': 'Asia/Shanghai', 'workers': ['slot1', 'slot2',
                   'slot3', 'slot4', 'slot5', 'slot6', 'slot7', 'pc-bot'],
                   'days': [], 'totals': {}, 'generated_at': now}
    uploads_by_day = {row['day']: row for row in uploads.get('days', [])}
    for day in days:
        upload_day = uploads_by_day.get(day['day'], {})
        day['uploads'] = {
            key: upload_day.get(key, 0)
            for key in ('success', 'success_bytes', 'upload_failed',
                        'source_failed', 'finish_failed', 'cancelled',
                        'open', 'failed_bytes')
        }
        day['upload_workers'] = upload_day.get('workers', {})
    return dict(days=days, totals=totals, video=video, codecs=codecs, recent=recent, timestamp=now,
                ranking=ranking, sources=sources, hours=hours, upload_stats=uploads)


def quality(width, height):
    return quality_gate.tier(width, height) if width and height else '未知'


def episode_number(name):
    match = re.search(r'S(\d+)E(\d+)', name, re.I)
    return (int(match[1]), int(match[2])) if match else None


def _connection_database(connection):
    try:
        row = connection.execute('pragma database_list').fetchone()
        return os.path.normcase(os.path.abspath(row[2])) if row and row[2] else ''
    except (sqlite3.Error, IndexError, TypeError):
        return ''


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
    catalog_columns={row[1] for row in connection.execute('pragma table_info(catalog)')}
    todb_column = 'todb_id' if 'todb_id' in catalog_columns else '0'
    items = rows(connection, f'''select tmdb_id tmdb,kind,title,orig_title,date,poster,vote,status,genres,eps_total,
        coalesce({todb_column},0) todb_id from catalog''')
    new_rules = catalog_controls.snapshot('new')[0]
    for item in items:
        files = resources[item['tmdb'], item['kind']]
        item['have'] = len(files)
        item['synced'] = sum(bool(row['emby_at']) for row in files)
        item['eps_total'] = int(item.get('eps_total') or 0)
        item['collected_eps'] = len(owned[item['tmdb']]) if item['kind']=='tv' else 0
        item['missing_eps'] = max(0,item['eps_total']-item['collected_eps']) if item['kind']=='tv' and item['eps_total'] else 0
        item['todb_id'] = item.get('todb_id') or 0
        item['new_rule'] = new_rules.get(str(item['tmdb']))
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
    database_key = _connection_database(connection)
    with _lock:
        if (now-_index.get('timestamp',0)>=100 or
                _index.get('database') != database_key):
            _index.clear()
            _index.update(build_index(connection,now))
            _index['database'] = database_key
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
    states=dict(no_resource=sum(not item['have'] for item in records),
                missing=sum(item['kind']=='tv' and item['eps_total']>0 and item['missing_eps']>0 for item in records),
                unsynced=sum(item['have']>item.get('synced',0) for item in records),
                low_quality=sum('低码率' in item['flags'] for item in records),
                multi_version=sum(bool({'多版本','画质混合'}&set(item['flags'])) for item in records),
                probe=sum('探测不全' in item['flags'] for item in records),
                complete=sum(bool(item['have']) and item.get('synced')==item['have'] and
                              (item['kind']!='tv' or not item['eps_total'] or not item['missing_eps']) for item in records))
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
    state=params.get('state',[''])[0]
    if state:
        def matches_state(item):
            flags=set(item['flags'])
            return {'no_resource':not item['have'],
                    'missing':item['kind']=='tv' and item['eps_total']>0 and item['missing_eps']>0,
                    'unsynced':item['have']>item.get('synced',0),
                    'low_quality':'低码率' in flags,
                    'multi_version':bool({'多版本','画质混合'}&flags),
                    'probe':'探测不全' in flags,
                    'complete':bool(item['have']) and item.get('synced')==item['have'] and (item['kind']!='tv' or not item['eps_total'] or not item['missing_eps'])}.get(state,True)
        records=[item for item in records if matches_state(item)]
    sort = params.get('sort',['landed'])[0]
    key = dict(new='date',res='have',vote='vote',bytes='bytes').get(sort,'landed')
    records = sorted(records,key=lambda item:item[key] or ('' if key=='date' else 0),reverse=True)
    offset = max(0,int(params.get('page',[0])[0]))*60
    if params.get('legacy',[''])[0]=='1':
        return dict(items=records[offset:offset+60],total=len(records),facets=facets)
    result=dict(items=records[offset:offset+60],total=len(records),facets=facets)
    result['states']=states
    return result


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
        if manifest.exists():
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

        # A manifest is written only after the uploader finishes.  During a
        # long upload the task center used to show 0/0 even though upload.log
        # was advancing.  Parse the uploader's durable per-part lines as a
        # read-only fallback so the operator can see real progress before the
        # final manifest exists.  The job JSON supplies the authoritative
        # total size; completed part sizes are summed from the log.
        upload_log = work / 'upload.log'
        if remote or not upload_log.exists():
            return {}
        text = tail(upload_log)
        matches = re.findall(r'OK\s+区段\s+(\d+)\s*/\s*(\d+)\s*->.*?\s([\d.]+)\s*MB', text)
        if not matches:
            return {}
        total = int((payload.get('job', payload).get('size') or 0))
        if total <= 0:
            return {}
        # Keep the latest observation per part number in case a retry logged
        # the same segment twice.  The segment size in the log is decimal MB,
        # matching the uploader's displayed transfer accounting.
        part_sizes = {int(part): float(size) for part, _count, size in matches}
        done = int(sum(part_sizes.values()) * 1_000_000)
        done = min(max(done, 0), total)
        updated = upload_log.stat().st_mtime
        speeds = re.findall(r'累计 ([\d.]+) MB/s', text)
        speed = float(speeds[-1]) if speeds and now-updated < 300 and done < total else 0
        return dict(done=done, total=total, updated=updated, speed=speed, remote=False,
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
        run = event.get('claim')
        item = {key: event.get(key) for key in ('ts', 'result', 'rc', 'bytes', 'lane', 'slot')}
        item['taskId'] = run if isinstance(run,str) and re.fullmatch(r'[\w-]{1,128}',run) else None
        if not item.get('slot') and item['taskId']:
            worker_match = re.search(r'-(slot[1-7]|pc-bot)-', item['taskId'])
            if worker_match:
                item['slot'] = worker_match.group(1)
        events.append(item)
        if len(events) == 100:
            break
    stages = job_stages([dict(run_id=item['taskId']) for item in events], detailed=True)
    for item in events:
        item['stages'] = stages[item['taskId']]
    return events


def recent_failures(connection, now):
    attempts = rows(connection, '''select rowid attempt_id,ts,tmdb,season,ep,lane,result,reason from source_stat
        where ts>=? order by ts desc,rowid desc limit 5000''',(now-7*86400,))
    latest = set()
    failures = []
    categories = [('画质|分辨率','画质检查'),('刷新|Emby','媒体库同步'),('登记|register|post_ingest','入库登记'),
                  ('探测|直读','文件读取'),('timeout|超时','操作超时'),('connection|网络','网络连接')]
    for attempt in attempts:
        lane = re.sub(r'\d+$','',attempt['lane'] or '')
        key = (lane,attempt['tmdb'],attempt['season'],attempt['ep'])
        if key in latest or lane not in ('new','fill','upgrade') or not attempt['tmdb'] or not attempt['ep']:
            continue
        latest.add(key)
        if attempt['result']!='fail':
            continue
        reason = attempt.pop('reason') or ''
        attempt['category'] = next((label for pattern,label in categories if re.search(pattern,reason,re.I)),'其他失败')
        title = connection.execute("select title from catalog where kind='tv' and tmdb_id=?",(attempt['tmdb'],)).fetchone()
        target = hashlib.sha256(json.dumps([*key,attempt['ts'],attempt.pop('attempt_id')]).encode()).hexdigest()
        attempt.update(queue=lane,title=title[0] if title else None,target=target)
        failures.append(attempt)
        if len(failures)==20:
            break
    return failures


def followup(connection, now):
    failures = recent_failures(connection,now)
    states, changes = catalog_controls.snapshot('failure')
    fills = catalog_controls.snapshot('fill')[0]
    upgrades = catalog_controls.snapshot('upgrade')[0]
    resource_columns = {row[1] for row in connection.execute('pragma table_info(resource_state)')}
    landed_column = ',landed_at' if 'landed_at' in resource_columns else ''
    for item in failures:
        key = f"{item['tmdb']}:{item['season']}:{item['ep']}"
        pattern = re.compile(rf"S0*{int(item['season'] or 0)}E0*{int(item['ep'])}(?!\d)",re.I)
        query = f"select rel,emby_at{landed_column} from resource_state where tmdb=? and kind='episode'"
        raw_versions = connection.execute(query,(item['tmdb'],))
        versions = [(row[0],row[1],row[2] if landed_column else 0) for row in raw_versions
                    if pattern.search(Path(row[0] or '').name)]
        copies = [sync for rel,sync,landed in versions]
        item.update(copies=len(copies),synced=sum(bool(sync) for sync in copies),state=states.get(item['target']))
        # A failure can be logged while post-ingest is still finalizing the
        # same episode. Once a matching version is registered and synced, it is
        # resolved regardless of the failure category or exact timestamp gap.
        item['reconciled'] = bool(copies and all(copies))
        if item['reconciled']:
            item['reconciled_note'] = '已检测到登记并同步的资源，失败记录自动核销'
        if item['queue']=='upgrade' and re.fullmatch(r'[1-9]\d*:(?:0|[1-9]\d*):[1-9]\d*',key):
            item.update(upgradeKey=key,upgrade=upgrades.get(key),paused=upgrades.get(str(item['tmdb']),{}).get('action')=='pause')
        elif not copies and item['queue']!='upgrade' and catalog_controls.fill_item(connection,key):
            item.update(fillKey=key,fill=fills.get(key),paused=fills.get(str(item['tmdb']),{}).get('action')=='pause')
    return failures, changes


LEDGER = Path('/opt/embytg/pipeline/.landings/events.sqlite3')
STAGES = {'indexed':'索引完成','upload_failed':'上传失败','claimed':'已领取','manifest_verified':'分片已核验','registered':'已登记','index_pending':'等待索引',
          'verified':'已核验','closed':'已收尾','cancelled':'已取消','source_download_failed':'来源下载失败',
          'local_check':'检查本地文件','downloading':'获取来源','media_ready':'媒体就绪',
          'download_stage_failed':'获取失败','uploading_1':'开始上传','uploading_2':'再次上传',
          'upload_attempt_1_failed':'首次上传失败','upload_attempt_2_failed':'再次上传失败','uploaded':'上传结束'}


def job_stages(entries, detailed=False):
    runs = {entry['run_id'] for entry in entries if entry['run_id']}
    result = defaultdict(list)
    if not runs:
        return result
    try:
        with contextlib.closing(sqlite3.connect(LEDGER.as_uri()+'?mode=ro',uri=True,timeout=0.2)) as ledger:
            placeholders = ','.join('?' for run in runs)
            for run,stage,stamp,payload in ledger.execute(
                f'select run_id,stage,ts,payload from events where run_id in ({placeholders}) order by ts,rowid',
                tuple(runs)):
                if stage in STAGES:
                    event = dict(label=STAGES[stage],ts=stamp)
                    if detailed:
                        event.update(taskId=run,stage=stage)
                    if stage in ('upload_failed','source_download_failed',
                                 'download_stage_failed','finish_failed',
                                 'cancelled') and payload:
                        try:
                            reason = json.loads(payload).get('reason')
                        except (TypeError, ValueError, json.JSONDecodeError):
                            reason = None
                        if reason:
                            event['detail'] = str(reason)[:120]
                    result[run].append(event)
    except sqlite3.Error:
        result.clear()
    return result


def active_jobs(connection, now):
    jobs = []
    entries = rows(connection, 'select key,worker,ts,run_id from job_claim where ts+ttl>? order by ts desc', (now,))
    stages = job_stages(entries, detailed=True)
    pc_progress = {}
    try:
        row = connection.execute(
            "select run_id,progress_title from worker_stat where worker='pc-bot'"
        ).fetchone()
        if row and row[0]:
            pc_progress = {'run_id': str(row[0]), 'title': str(row[1] or '')}
    except sqlite3.Error:
        pass
    for entry in entries:
        entry['stages'] = stages[entry['run_id']]
        terminal={'分片已核验','已登记','索引完成','已收尾',
                  '获取失败','上传失败','登记收尾中','已取消'}
        last_stage=entry['stages'][-1].get('label') if entry['stages'] else ''
        if last_stage in terminal:
            continue
        run = entry.pop('run_id')
        entry.update(transfer(run, entry['worker'], entry['ts'], now))
        key = entry.pop('key')
        entry['taskId'] = run or 'claim-' + hashlib.sha256(f"{key}:{entry['ts']}".encode()).hexdigest()[:20]
        match = re.search(r'id:(\d+)', key)
        episode = re.search(r'S\d+E\d+', key, re.I)
        kind = 'tv' if key.startswith('tv|') else 'movie'
        ident = int(match[1]) if match else 0
        title = connection.execute('select title from catalog where tmdb_id=? and kind=?', (ident, kind)).fetchone()
        display_title = title[0] if title else f'TMDB {ident}' if ident else '待匹配'
        if (entry.get('worker') == 'pc-bot' and pc_progress.get('run_id') == run
                and pc_progress.get('title')):
            display_title = pc_progress['title']
        jobs.append(dict(entry, title=display_title,
                         episode=episode[0] if episode else '', tmdb=ident, kind=kind))
    return jobs


def tasks(connection, now):
    jobs = active_jobs(connection, now)
    workers = rows(connection, '''select worker,ok,fail_worker,fail_source,fail_auth,last_ts,consec_fail
        from worker_stat where worker<>? order by last_ts desc''', ('local',))
    states, changes = catalog_controls.snapshot('worker')
    names = {row['worker'] for row in workers if row['worker'] != 'local'}
    active = {job['worker'] for job in jobs if job.get('worker') != 'local'}
    paused = {key for key,state in states.items() if key != 'local' and state['action']=='pause'}
    slots={}
    try:
        import node_registry
        for node in node_registry.nodes():
            for slot in node.get('lanes',[]):
                slots['slot'+str(slot)]=node.get('name')
    except Exception:
        pass
    channels = [dict(name=name,state=states.get(name),busy=name in active,paused=name in paused,
                     node=slots.get(name))
                for name in sorted((names | active | paused) - {None,'','local'}, key=lambda name:(name not in paused,name not in active,name))]
    failures, resolutions = followup(connection, now)
    return dict(jobs=jobs, workers=workers, channels=channels, changes=changes, timestamp=now, history=history(),failures=failures,resolutions=resolutions)


def resource_token(rel, size, landed):
    """Stable version key across SQLite int/real coercion and JSON numbers."""
    try:
        size_key = str(int(size)) if float(size).is_integer() else str(float(size))
    except (TypeError, ValueError):
        size_key = str(size or 0)
    try:
        landed_key = str(int(landed)) if float(landed).is_integer() else str(float(landed))
    except (TypeError, ValueError):
        landed_key = str(landed or 0)
    return hashlib.sha256(f'{rel}\0{size_key}\0{landed_key}'.encode()).hexdigest()


def media(connection, params):
    ident = int(params['tmdb'][0])
    kind = 'episode' if params['kind'][0] == 'tv' else 'movie'
    files = rows(connection, '''select r.rel,size,landed_at,emby_at,width,height,vcodec,acodec,subs,dur_sec,
        s.ext,s.langs,quality(width,height) quality from resource_state r left join subs_emb s
        on s.item_id=r.emby_item and s.rel='/mnt/embytg/'||r.rel where tmdb=? and kind=? order by r.rel''', (ident, kind))
    episodes = schedule(connection,'','9999-12-31',ident) if kind == 'episode' else []
    # Emby libraries sometimes keep a long-running show in one physical
    # Season 01 folder while catalog_ep follows TMDB's season partition.
    # Match resources to the complete episode metadata before the frontend
    # groups cards by season. Exact S/E wins; a unique episode number is the
    # safe fallback for global-numbered shows such as One Piece.
    exact_episode = {(row['season'], row['ep']): row for row in episodes}
    by_episode = defaultdict(list)
    for row in episodes:
        by_episode[row['ep']].append(row)
    for item in files:
        rel = item['rel']
        item['path'] = rel
        item['target'] = resource_token(rel, item.get('size') or 0, item.get('landed_at') or 0)
        item['name'] = rel.split('/')[-1]
        item.pop('rel', None)
        match = re.search(r'S(\d+)E(\d+)', item['name'], re.I)
        if match:
            file_season, file_ep = int(match[1]), int(match[2])
            logical = exact_episode.get((file_season, file_ep))
            if logical is None and len(by_episode.get(file_ep, ())) == 1:
                logical = by_episode[file_ep][0]
            item.update(season=logical['season'] if logical else file_season,
                        ep=file_ep,
                        catalog_season=logical['season'] if logical else file_season,
                        catalog_ep=file_ep)
    attempts = rows(connection, '''select ts,season,ep,result,size,lane from source_stat
        where tmdb=? and (coalesce(season,0)>0)=? order by ts desc limit 30''',(ident,kind=='episode'))
    states = catalog_controls.snapshot('fill')[0] if kind=='episode' else {}
    fills = {key:state for key,state in states.items()
             if key.startswith(f'{ident}:') and not catalog_controls.episode_present(connection,key)}
    upgrades = {}
    if kind=='episode':
        try:
            rules = catalog_controls.snapshot('upgrade')[0]
            candidates=queue_data('upgrade')['items']+catalog_controls.requested_upgrades(rules)
            for candidate in candidates:
                if str(candidate.get('tmdb')) == str(ident):
                    key = episode_key(candidate)
                    upgrades[key] = dict(upgrade=rules.get(key),quality=candidate.get('target_quality'))
            # Keep the latest revision visible even when a target is currently
            # reset and therefore absent from the automatic candidate list.
            # The detail action must submit that revision or a valid manual
            # click would be rejected as a stale write (409).
            for key, state in rules.items():
                if key.startswith(f'{ident}:') and key not in upgrades:
                    upgrades[key] = dict(upgrade=state, quality='2160p')
        except (OSError,ValueError,KeyError):
            upgrades = None
    return dict(files=files, episodes=sorted(episodes,key=lambda row:(row['season'],row['ep'])),attempts=attempts,fills=fills,upgrades=upgrades)


def resource_action(database, body):
    """Run a bounded operation against one immutable resource version.

    The target is the resource_state token (rel + size + landed_at), so a stale
    browser cannot accidentally operate on a replacement version. All actions
    keep the media and ledger intact and leave a catalog_admin audit record.
    """
    if not isinstance(body, dict) or body.get('action') not in ('sync','metadata','identify','verify'):
        raise ValueError('action')
    target = body.get('target')
    note = body.get('note','')
    if not isinstance(target, str) or not re.fullmatch(r'[a-f0-9]{64}', target):
        raise ValueError('target')
    if not isinstance(note, str) or len(note) > 300:
        raise ValueError('note')
    rel = body.get('path')
    size = body.get('size')
    landed = body.get('landed_at')
    if not isinstance(rel, str) or not isinstance(size, (int, float)) or not isinstance(landed, (int, float)):
        raise ValueError('resource version')
    if resource_token(rel, size, landed) != target:
        raise LookupError('resource changed')
    with contextlib.closing(sqlite3.connect(f'file:{database}?mode=ro', uri=True, timeout=3)) as connection:
        connection.row_factory = sqlite3.Row
        row = connection.execute('''select rel,size,landed_at,tmdb,kind,title,emby_at,emby_item
            from resource_state where rel=? and size=? and landed_at=?''', (rel, size, landed)).fetchone()
    if row is None or resource_token(row['rel'], row['size'] or 0, row['landed_at'] or 0) != target:
        raise LookupError('resource changed')
    if row['emby_at'] is None and body['action'] == 'metadata':
        raise LookupError('resource is not indexed')
    if not isinstance(rel, str) or rel.startswith('/') or '..' in Path(rel).parts:
        raise ValueError('path')
    if body['action'] == 'verify':
        import catalog_health
        files = catalog_health.resolve(database, [target])
        passed = catalog_health.probe(files[0][1])
        return dict(ok=True, action='verify', target=target, passed=bool(passed), status='读回通过' if passed else '读回失败')
    import emby_scan
    result = {}
    if body['action'] == 'sync':
        result = emby_scan.scan_paths(['/mnt/embytg/'+rel], timeout=60)
    elif body['action'] == 'metadata':
        if not row['emby_item']:
            raise LookupError('resource is not indexed')
        import post_ingest
        post_ingest.emby('/Items/%s/Refresh?Recursive=false&MetadataRefreshMode=Default' % row['emby_item'], 'POST', timeout=60)
        result = {'Refreshed': 1, 'mode': 'episode-refresh'}
    elif body['action'] == 'identify':
        result = emby_scan.scan_paths(['/mnt/embytg/'+rel], timeout=60)
        if row['emby_item']:
            import post_ingest
            post_ingest.emby('/Items/%s/Refresh?Recursive=false&MetadataRefreshMode=Default' % row['emby_item'], 'POST', timeout=60)
            result['Refreshed'] = result.get('Refreshed', 0) + 1
    accepted = body['action'] == 'metadata' or bool(result.get('Created') or result.get('Refreshed'))
    labels = {'sync':'重新同步','metadata':'刷新元数据','identify':'重新识别'}
    return dict(ok=accepted, action=body['action'], target=target, status=labels[body['action']] + ('已提交' if accepted else '未确认'), result=result,
                scope=dict(title=row['title'] or '', path=rel, size=row['size'] or 0, kind=row['kind'], tmdb=row['tmdb'] or 0))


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


def control_action(database, body):
    if not isinstance(body,dict):
        raise ValueError
    lane, target, action = (body.get(key) for key in ('lane','target','action'))
    note, revision = body.get('note',''), body.get('revision')
    if not isinstance(note,str) or len(note)>300 or type(revision) is not int or not isinstance(target,str):
        raise ValueError
    if lane in ('new','fill') and ':' in target:
        if lane=='new':
            if not re.fullmatch(r'[1-9]\d*:(?:0|[1-9]\d*):[1-9]\d*',target) or action not in ('priority','reset'):
                raise ValueError
            if action=='reset':
                title = catalog_controls.snapshot(lane)[0].get(target,{}).get('title')
            else:
                tmdb, season, episode = map(int,target.split(':'))
                with contextlib.closing(sqlite3.connect(f'file:{database}?mode=ro',uri=True)) as connection:
                    row = connection.execute('select title from catalog where tmdb_id=? and kind=\'tv\'',(tmdb,)).fetchone()
                    episode_row = connection.execute('select name from catalog_ep where tmdb_id=? and season=? and ep=?',(tmdb,season,episode)).fetchone()
                ep_name = episode_row[0] if episode_row and episode_row[0] else ''
                title = f'{row[0] if row else tmdb} S{season}E{episode}'+(f' · {ep_name}' if ep_name else '')
        elif action=='fill':
            with contextlib.closing(sqlite3.connect(f'file:{database}?mode=ro',uri=True)) as connection:
                item = catalog_controls.fill_item(connection,target)
            if not item:
                raise ValueError
            title = f"{item['series']} S{item['season']}E{item['missing'][0]}"
        elif action=='reset':
            title = catalog_controls.snapshot(lane)[0].get(target,{}).get('title')
        else:
            raise ValueError
    elif lane=='upgrade' and ':' in target:
        if action=='reset':
            title = catalog_controls.snapshot(lane)[0].get(target,{}).get('title')
        elif action=='priority' and re.fullmatch(r'[1-9]\d*:(?:0|[1-9]\d*):[1-9]\d*',target):
            tmdb,season,episode = target.split(':')
            if body.get('failure'):
                if not database:
                    raise LookupError

                with contextlib.closing(sqlite3.connect(f'file:{database}?mode=ro',uri=True)) as connection:
                    connection.row_factory = sqlite3.Row
                    name = next((row['title'] or tmdb for row in recent_failures(connection,int(time.time()))
                                 if row['target']==body['failure'] and row['queue']=='upgrade' and episode_key(row)==target),None)
            else:
                name = next((row.get('series') or tmdb for row in
                             (queue_data(lane)['items'] + catalog_controls.requested_upgrades(catalog_controls.snapshot(lane)[0]))
                             if episode_key(row)==target),None)
            if not name:
                if database:
                    with contextlib.closing(sqlite3.connect(f'file:{database}?mode=ro',uri=True)) as connection:
                        row=connection.execute("select title from catalog where tmdb_id=? and kind='tv'",(tmdb,)).fetchone()
                        name=row[0] if row else None
                if not name:
                    raise LookupError
            title = f'{name} S{season}E{episode}' if name else None
        else:
            raise ValueError
    elif lane == 'failure':
        if action not in ('working','checked','reset'):
            raise ValueError
        with contextlib.closing(sqlite3.connect(f'file:{database}?mode=ro',uri=True)) as connection:
            connection.row_factory = sqlite3.Row
            entry = next((item for item in recent_failures(connection,int(time.time())) if item['target']==target),None)
            if not entry:
                raise LookupError
            title = f"{entry['title'] or entry['tmdb']} S{entry['season']}E{entry['ep']} · {entry['lane']}"
    elif lane == 'worker':
        if action not in ('pause','reset') or not target:
            raise ValueError
        if target == 'local':
            raise ValueError
        if action=='pause':
            with contextlib.closing(sqlite3.connect(f'file:{database}?mode=ro',uri=True)) as connection:
                if not connection.execute('''select 1 from worker_stat where worker=? union all
                    select 1 from job_claim where worker=? and ts+ttl>? limit 1''',(target,target,int(time.time()))).fetchone():
                    raise ValueError
        elif not catalog_controls.worker_paused(target):
            raise LookupError
        title = target
    elif lane == 'runtime':
        if action not in ('working','ignore','reset','checked'):
            raise ValueError
        with contextlib.closing(sqlite3.connect(f'file:{database}?mode=ro',uri=True)) as connection:
            title = next((item['name'] for item in runtime_report(connection)['items'] if item['target']==target),None)
    elif lane == 'review':
        if action not in ('working','ignore','reset'):
            raise ValueError
        with contextlib.closing(sqlite3.connect(f'file:{database}?mode=ro',uri=True)) as connection:
            connection.row_factory = sqlite3.Row
            title = next((item['name'] for item in missing_resources(connection,'all') if item['target']==target),None)
    else:
        if lane not in ('new','fill','upgrade') or action not in ('pause','priority','reset') or not target.isdecimal() or int(target)<=0:
            raise ValueError
        if action=='reset':
            title = catalog_controls.snapshot(lane)[0].get(target,{}).get('title')
        else:
            title = next((item.get('series') or target for item in queue_data(lane)['items'] if str(item.get('tmdb'))==target),None)
            if not title and database and lane in ('new','fill'):
                with contextlib.closing(sqlite3.connect(f'file:{database}?mode=ro',uri=True)) as connection:
                    row = connection.execute("select title from catalog where tmdb_id=? and kind='tv'",(int(target),)).fetchone()
                title = row[0] if row else None
    if not title:
        raise LookupError
    return catalog_controls.record(lane,target,title,action,note.strip(),revision)


def episode_key(row):
    return f"{row.get('tmdb')}:{row.get('season')}:{row.get('ep')}"


def queue_page(params, connection=None):
    lane = params.get('lane', ['new'])[0]
    data = queue_data(lane)
    search = params.get('q', [''])[0].casefold()
    matches = [row for row in data['items'] if search in str(row.get('series')).casefold()
               or str(row.get('tmdb')) == search]
    start = max(0, int(params.get('page', [0])[0])) * 40
    fields = ('series','tmdb','lib','season','ep','missing','current_quality','target_quality')
    states, history = catalog_controls.snapshot(lane)
    def row_rule(row):
        ident = row.get('tmdb')
        direct = states.get(episode_key(row)) or states.get(str(ident))
        if direct and direct.get('action') != 'reset':
            return direct
        if lane == 'fill':
            for number in row.get('missing') or []:
                state = states.get(f'{ident}:{row.get("season")}:{number}')
                if state and state.get('action') != 'reset':
                    return state
        return None
    if lane == 'new':
        for item in catalog_controls.requested_priorities(states):
            if search in str(item.get('series')).casefold() or search in str(item.get('tmdb')):
                if not any(episode_key(row) == episode_key(item) for row in matches):
                    matches.insert(0,item)
    if lane == 'upgrade':
        for item in catalog_controls.requested_upgrades(states):
            if search in str(item.get('series')).casefold() or search in str(item.get('tmdb')):
                if not any(episode_key(row) == episode_key(item) for row in matches):
                    matches.insert(0,item)
    if lane=='fill':
        requested_fill_items = catalog_controls.requested_fills(states)
        requested_series_items = catalog_controls.requested_series_priorities(states)
        for item in requested_fill_items + requested_series_items:
            if not any(row['tmdb']==item['tmdb'] and row['season']==item['season'] and item['missing'][0] in row['missing'] for row in matches):
                if search in item['series'].casefold() or search==str(item['tmdb']):
                    matches.insert(0,item)
        if requested_series_items:
            priorities = {str(key):state for key,state in states.items()
                          if state.get('action')=='priority' and str(key).isdecimal()}
            priority_order = {target:index for index,target in enumerate(
                sorted(priorities,key=lambda target:priorities[target].get('revision',0),reverse=True))}
            series_matches = [row for row in matches if str(row.get('tmdb')) in priorities]
            other_matches = [row for row in matches if str(row.get('tmdb')) not in priorities]
            series_matches.sort(key=lambda row:(priority_order.get(str(row.get('tmdb')),len(priority_order)),
                                                -int(row.get('season') or 0),
                                                -max([int(ep) for ep in row.get('missing') or []] or [int(row.get('ep') or 0)])))
            matches = series_matches + other_matches
    page = matches[start:start+40]
    import gha_state
    blocked = gha_state.episode_blocked_index()
    cooled = gha_state.cooled_sources([row.get('source_label') for row in page])
    claims = [(gha_state.parse_ep_identity(key),worker) for key,worker in connection.execute(
        'select key,worker from job_claim where ts+ttl>unixepoch()')] if connection else []

    def explain(row):
        ident, season = row.get('tmdb'), row.get('season')
        episodes = row.get('missing') or [row.get('ep')]
        reasons = []
        source = row.get('source_label')
        if source:
            reasons.append('来源 '+source+(' · 冷却或停用' if source in cooled else ''))
        rule=row_rule(row) or {}
        # The card already renders the active rule as a compact tag. Keep the
        # explanatory line for source/cooldown/claim context so the same rule
        # is not printed twice in the queue center.
        forced_fill = rule.get('action') == 'fill' and ':' in str(rule.get('target') or '')
        if forced_fill:
            reasons.insert(0, '指定补集将优先尝试')
        series_priority = rule.get('action') == 'priority' and ':' not in str(rule.get('target') or '')
        if series_priority:
            reasons.insert(0, '整剧候补将优先尝试')
        for identity,worker in claims:
            if identity and identity[0]==ident and (not season or identity[1]==season and identity[2] in episodes):
                reasons.append(f'S{identity[1]}E{identity[2]} 已由 {worker} 领取')
        delays = blocked.get((ident,season),{})
        for episode in [number for number in episodes if number in delays][:3]:
            if forced_fill and f'{ident}:{season}:{episode}' == str(rule.get('target')):
                continue
            seconds = float(delays[episode]['next_check'])-time.time()
            reasons.append(f'E{episode} 冷却剩余 {max(1,int(seconds/60)+1)} 分钟')
        return ' · '.join(reasons) or '候选中，领取时核对来源和节点额度'

    active=[]
    for state in states.values():
        if state['action']=='reset':
            continue
        if search and search not in str(state.get('title') or '').casefold() and search not in str(state.get('target') or '').casefold():
            continue
        if lane=='fill' and ':' in str(state.get('target','')):
            with contextlib.closing(sqlite3.connect(f'file:{catalog_controls.LIBRARY}?mode=ro',uri=True)) as check_db:
                if catalog_controls.episode_present(check_db, state['target']):
                    continue
        active.append(state)
    return dict(total=len(matches), generated=data['generated_at'],history=history,
                active=active,
                items=[dict({key:row.get(key) for key in fields},state=row_rule(row),
                            reason=explain(row),upgrade=states.get(episode_key(row))) for row in page])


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
    """Read the remaining personal collection without reviving request management."""
    action = params.get('kind', ['fav'])[0]
    if action != 'fav':
        raise ValueError('unsupported personal collection')
    records = rows(connection, """select p.tmdb_id tmdb,p.kind,c.title,c.poster,c.date,c.vote,p.ts
        from cat_fav p left join catalog c on p.tmdb_id=c.tmdb_id and p.kind=c.kind
        order by p.ts desc""")
    for item in records:
        item['local'] = (item['poster'] or '').startswith('local:')
        if item['local']:
            item['poster'] = ''
        item['have'] = connection.execute('select count(*) from resource_state where tmdb=? and kind=?',
            (item['tmdb'], 'episode' if item['kind']=='tv' else 'movie')).fetchone()[0]
        item['missing'] = not item['title']
    return dict(items=records, total=len(records))

def identity_key(item):
    return hashlib.sha256(json.dumps([item[key] for key in ('kind','lib','rel','size','landed_at')]).encode()).hexdigest()


def identity_action(database, body):
    if not isinstance(body,dict) or body.get('action') not in ('link','no_tmdb','undo'):
        raise ValueError
    if body['action']=='link':
        if not valid_ids([body.get('tmdb')]) or not isinstance(body.get('target'),str):
            raise ValueError
        with contextlib.closing(sqlite3.connect(f'file:{database}?mode=ro',uri=True,timeout=3)) as source:
            source.row_factory=sqlite3.Row
            candidate=find_identity_candidate(source,body)
            catalog_columns={row[1] for row in source.execute('pragma table_info(catalog)')}
        if 'todb_id' in catalog_columns:
            verify_identity_candidate(candidate,body['tmdb'])
    with contextlib.closing(sqlite3.connect(database,timeout=3)) as connection, connection:
        connection.row_factory = sqlite3.Row
        connection.execute('begin immediate')
        connection.execute('''create table if not exists cat_identity(
            id integer primary key, path text, kind text, size integer, landed_at real,
            title text, tmdb integer, original integer, note text, ts integer, ended integer, outcome text)''')
        connection.execute('create unique index if not exists cat_identity_active on cat_identity(path) where ended is null')
        now = int(time.time())
        if body['action']=='undo':
            if type(body.get('id')) is not int:
                raise ValueError
            mapping = connection.execute('select * from cat_identity where id=? and ended is null',(body['id'],)).fetchone()
            if not mapping:
                raise LookupError
            changed = connection.execute('''update resource_state set tmdb=:original,
                note=case when :outcome='no_tmdb' then '%s'
                          when note is null and :note in %s then '%s' else note end
                where path=:path and size=:size and landed_at is :landed_at and kind=:kind and tmdb is :tmdb'''
                % (IDN.NO_TMDB_NOTE, IDN.NO_TMDB_SQL_IN, IDN.NO_TMDB_NOTE), dict(mapping))
            if changed.rowcount!=1:
                raise LookupError
            connection.execute("update cat_identity set ended=?,outcome='undo' where id=?",(now,mapping['id']))
        elif body['action']=='link':
            item = find_identity_candidate(connection,body)
            if item['title']!=candidate['title']:
                raise LookupError
            connection.execute("update cat_identity set ended=?,outcome='reclassified' where path=? and ended is null and outcome='no_tmdb'",
                               (now,item['path']))
            connection.execute('''insert into cat_identity(path,kind,size,landed_at,title,tmdb,original,note,ts)
                values(?,?,?,?,?,?,?,?,?)''',(item['path'],item['kind'],item['size'],item['landed_at'],item['title'],body['tmdb'],item['tmdb'],item['note'],now))
            connection.execute('''update resource_state set tmdb=?,note=case when note in %s then null else note end
                where path=?''' % IDN.NO_TMDB_SQL_IN,(body['tmdb'],item['path']))
        else:
            if not isinstance(body.get('target'),str):
                raise ValueError
            item = next((row for row in connection.execute("select * from resource_state where kind in ('movie','episode') and coalesce(tmdb,0)<=0")
                         if identity_key(row)==body['target']),None)
            if not item or not item['path'] or not item['size']:
                raise LookupError
            connection.execute("update cat_identity set ended=?,outcome='reclassified' where path=? and ended is null and outcome='no_tmdb'",
                               (now,item['path']))
            connection.execute('''insert into cat_identity(path,kind,size,landed_at,title,tmdb,original,note,ts,outcome)
                values(?,?,?,?,?,NULL,NULL,?,?, 'no_tmdb')''',
                (item['path'],item['kind'],item['size'],item['landed_at'],item['title'],item['note'],now))
            connection.execute("update resource_state set note=? where path=?",(IDN.NO_TMDB_NOTE,item['path']))
        return dict(changed=1)


def find_identity_candidate(connection,body):
    missing = connection.execute("select * from resource_state where kind in ('movie','episode') and coalesce(tmdb,0)<=0")
    item = next((row for row in missing if identity_key(row)==body['target']),None)
    if not item or not item['size'] or not item['path']:
        raise LookupError
    match = connection.execute('select 1 from catalog where kind=? and tmdb_id=? and title=?',
        ('tv' if item['kind']=='episode' else 'movie',body['tmdb'],item['title'])).fetchone()
    if not match:
        raise LookupError
    return item


def verify_identity_candidate(item,ident):
    from catalog import _tmdb
    kind = 'tv' if item['kind']=='episode' else 'movie'
    try:
        metadata = _tmdb(f'/{kind}/{ident}',append_to_response='alternative_titles')
    except HTTPError as error:
        if error.code==404:
            raise LookupError('TMDB 编号不存在') from error
        raise OSError('TMDB 暂不可用') from error
    except (URLError,TimeoutError,ValueError) as error:
        raise OSError('TMDB 暂不可用') from error
    title,_,year = (item['title'] or '').rpartition(' (')
    if not re.fullmatch(r'\d{4}\)',year):
        title,year=item['title'],''
    date=metadata.get('first_air_date' if kind=='tv' else 'release_date') or ''
    aliases=metadata.get('alternative_titles') or {}
    names=[metadata.get(key) for key in ('title','original_title','name','original_name')]
    names.extend(entry.get('title') for entry in (aliases.get('results') or aliases.get('titles') or []))
    normalize=lambda value: ' '.join((value or '').split()).casefold()
    if metadata.get('id')!=ident or (year and date[:4]!=year[:4]) or normalize(title) not in map(normalize,names):
        raise LookupError('TMDB 片名、类型或年份与文件不符')
    return dict(title=metadata.get('name') or metadata.get('title'),date=date,tmdb=ident)


def identity_lookup(database,params):
    try:
        body=dict(target=params.get('target',[''])[0],tmdb=int(params.get('tmdb',['0'])[0]))
    except (TypeError,ValueError,OverflowError) as error:
        raise ValueError from error
    if not valid_ids([body['tmdb']]):
        raise ValueError
    with contextlib.closing(sqlite3.connect(f'file:{database}?mode=ro',uri=True,timeout=3)) as source:
        source.row_factory=sqlite3.Row
        try:
            candidate=find_identity_candidate(source,body)
        except LookupError:
            return dict(verified=False,reason='文件状态已变化，请刷新认片清单')
    try:
        return dict(verified=True,**verify_identity_candidate(candidate,body['tmdb']))
    except LookupError as error:
        return dict(verified=False,reason=str(error))


def missing_resources(connection,kind):
    identity_table = connection.execute("select 1 from sqlite_master where type='table' and name='cat_identity'").fetchone()
    exclusion = '''and not exists (select 1 from cat_identity i where i.path=r.path and i.size=r.size
        and i.landed_at is r.landed_at and i.kind=r.kind and i.ended is null and i.outcome='no_tmdb')''' if identity_table else ''
    records = rows(connection,f'''select r.title,r.kind,r.lib,r.rel,r.landed_at,r.size,r.width,r.height,r.dur_sec
        from resource_state r where r.kind in ('movie','episode') and coalesce(r.tmdb,0)<=0 and (?='all' or r.kind=?)
        {exclusion} order by r.landed_at desc,r.rel''',(kind,kind))
    for item in records:
        item['target'] = identity_key(item)
        item['name'] = Path(item.pop('rel') or '').name
    return records


REPORTS = Path('/opt/embytg/pipeline/logs')


def runtime_report(connection):
    states, history = catalog_controls.snapshot('runtime')
    try:
        data = json.loads((REPORTS/'identity_audit.json').read_text())
    except (OSError,ValueError):
        return dict(generated=0,items=[],history=history)
    items = []
    for group in ('wrong','cut','unknown'):
        for entry in data.get(group,[]):
            current = connection.execute("select dur_sec,size,landed_at from resource_state where kind='movie' and rel=? and tmdb=?",
                                         (entry['rel'],entry['tmdb'])).fetchone()
            if not current or round((current[0] or 0)/60,1)!=entry['local_min']:
                continue
            target = hashlib.sha256(json.dumps([entry['rel'],entry['tmdb'],current[0],current[1],current[2],entry.get('tmdb_min')]).encode()).hexdigest()
            items.append(dict(group=group,name=Path(entry['rel']).name,tmdb=entry['tmdb'],title=entry.get('tmdb_title'),
                              local=entry['local_min'],expected=entry.get('tmdb_min'),target=target,state=states.get(target)))
    return dict(generated=data.get('generated'),items=items,history=history)


def sync_report(connection):
    recent = []
    try:
        lines = tail(REPORTS/'emby_gap_fix.jsonl',65536).splitlines()
    except OSError:
        lines = []
    for line in reversed(lines):
        try:
            event = json.loads(line)
        except ValueError:
            continue
        if not event.get('rel') or 'in_emby' not in event:
            continue
        recent.append(dict(name=Path(event['rel']).name,ts=event.get('ts'),ok=event['in_emby']))
        if len(recent)==10:
            break
    missing = connection.execute("select count(*) from resource_state where kind in ('movie','episode') and coalesce(emby_at,0)=0").fetchone()[0]
    return dict(missing=missing,recent=recent)


def review(connection, params, now):
    missing = "kind in ('movie','episode') and coalesce(tmdb,0)<=0"
    counts = Counter(item['kind'] for item in missing_resources(connection,'all'))
    report = dict(timestamp=now, movies=counts.get('movie',0), episodes=counts.get('episode',0))
    if params.get('summary') == ['1']:
        return report
    kind = params.get('tab',['all'])[0]
    if kind not in ('movie','episode','all'):
        raise ValueError(kind)
    search = params.get('q',[''])[0].strip().lower()
    offset = max(0,int(params.get('page',['0'])[0])) * 40
    records = missing_resources(connection,kind)
    states, report['history'] = catalog_controls.snapshot('review')
    for item in records:
        item['state'] = states.get(item['target'])
    if search:
        records = [item for item in records if search in (item['title'] or '').lower() or search in item['name'].lower()]
    page = records[offset:offset+40]
    for item in page:
        item['matches'] = rows(connection,'''select tmdb_id as tmdb,title,date from catalog
            where kind=? and title=? and tmdb_id>0 limit 10''',('tv' if item['kind']=='episode' else 'movie',item['title']))
    mappings = []
    if connection.execute("select 1 from sqlite_master where name='cat_identity'").fetchone():
        mappings = rows(connection,'''select id,path,title,tmdb,ts,ended,outcome from cat_identity
            where ended is null or id in (select id from cat_identity order by id desc limit 20) order by id desc''')
        for mapping in mappings:
            mapping['name'] = Path(mapping.pop('path')).name
            if mapping['outcome']=='no_tmdb' and not mapping['ended']:
                mapping['can_undo']=True
    return dict(report, total=len(records), items=page,mappings=mappings)


def query(database, section, params):
    if section=='identity-lookup':
        return identity_lookup(database,params)
    if section == 'maintenance':
        with contextlib.closing(sqlite3.connect(f'file:{database}?mode=ro',uri=True)) as connection:
            return dict(catalog_maintenance.dashboard(database),sync=sync_report(connection))
    if section == 'watchlist':
        return read_watchlist()
    with contextlib.closing(sqlite3.connect(f'file:{database}?mode=ro', uri=True, timeout=3)) as connection:
        connection.row_factory = sqlite3.Row
        connection.create_function('quality',2,quality,deterministic=True)
        now = int(time.time())
        if section == 'review':
            report = review(connection,params,now)
            if params.get('summary')!=['1']:
                report['runtime'] = runtime_report(connection)
            return report
        if section in ('calendar','library'):
            return library(connection,params,now,section)
        if section == 'ops':
            return operations()
        if section == 'queue':
            return queue_page(params,connection)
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


