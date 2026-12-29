import hashlib
import os
import re
import sqlite3
import threading
import time
from contextlib import closing
from pathlib import Path

import catalog_admin
import admin_jobs


ROOT = Path('/opt/embytg/mnt/embytg')
LOCK = threading.Lock()
ACTIVE = set()


def prepare(connection):
    connection.executescript('''
        create table if not exists probes(token text primary key, stamp integer, passed integer);
        create table if not exists inventory(rel text primary key, item text);
        create table if not exists health_runs(id integer primary key, action text, started integer,
            finished integer, total integer, done integer default 0, failed integer default 0, status text);
    ''')
    columns = {row[1] for row in connection.execute('pragma table_info(health_runs)')}
    if 'job_id' not in columns:
        connection.execute('alter table health_runs add column job_id text')
    if 'recovery_state' not in columns:
        connection.execute('alter table health_runs add column recovery_state text')


def reconcile_interrupted(database, now=None, *, only_job=None):
    """Reconcile health runs with their durable job after a web restart.

    A worker may finish after its job was moved to resumed_candidate but before
    the replacement process begins serving requests. A completed health row is
    therefore reconciled to succeeded. Unfinished rows belong to the replaced
    worker and are failed explicitly; no automatic-success claim is made.
    """
    stamp = int(time.time() if now is None else now)
    jobs = {}
    with catalog_admin.journal(database) as journal:
        prepare(journal)
        if only_job:
            rows = journal.execute(
                "select id,job_id,finished,status from health_runs where job_id=?"
                " order by id desc",
                (str(only_job),),
            ).fetchall()
            jobs = {str(only_job): rows} if rows else {}
            journal.execute(
                "update health_runs set finished=?,status=?,recovery_state='failed'"
                " where finished is null and job_id=?",
                (stamp, '服务重启，健康任务已中止', str(only_job)),
            )
        else:
            rows = journal.execute(
                "select id,job_id,finished,status from health_runs"
                " where job_id is not null order by id desc"
            ).fetchall()
            for row in rows:
                jobs.setdefault(row['job_id'], []).append(row)
            journal.execute(
                "update health_runs set finished=?,status=?,recovery_state='failed'"
                " where finished is null",
                (stamp, '服务重启，健康任务已中止'),
            )
    for job_id, runs in jobs.items():
        finished = [run for run in runs if run['finished']]
        succeeded = bool(finished) and all(run['status'] == '完成' for run in finished)
        state = 'succeeded' if succeeded else 'failed'
        status = finished[0]['status'] if finished else '服务重启，健康任务已中止'
        number = finished[0]['id'] if finished else runs[0]['id']
        try:
            job = admin_jobs.get(database, job_id)
            if job and job.get('state') not in ('succeeded', 'cancelled', 'failed'):
                admin_jobs.transition(
                    database,
                    job_id,
                    state,
                    expected_revision=job.get('revision'),
                    result={'number': number, 'status': status},
                    error=None if succeeded else 'web service restarted during health run',
                    detail='health run completed before restart reconciliation'
                    if succeeded else 'health run interrupted by restart',
                    now=stamp,
                )
        except (LookupError, ValueError):
            continue
    return list(jobs)


def token(rel, size, landed):
    return hashlib.sha256(f'{rel}\0{size}\0{landed}'.encode()).hexdigest()


def reader(database):
    connection = sqlite3.connect(f'file:{database}?mode=ro', uri=True, timeout=3)
    connection.row_factory = sqlite3.Row
    connection.create_function('token',3,token,deterministic=True)
    return connection


def report(database, params):
    page = max(0,min(100000,int(params.get('page',['0'])[0])))
    limit = max(1,min(500,int(params.get('limit',['30'])[0])))
    search = params.get('q',[''])[0].strip().lower()[:120]
    group = params.get('tab',['issues'])[0]
    kind = params.get('kind',[''])[0]
    ident = int(params.get('tmdb',['0'])[0])
    episode = params.get('episode',[''])[0]
    if episode and not re.fullmatch(r'S\d+E\d+',episode):
        raise ValueError
    filters = dict(all='difference<>3',failed='state=2',unknown='state=1',passed='state=0',
                   unsynced='synced=0',probe='incomplete=1',identity='tmdb<=0 and difference<>3',
                   missing='difference=1',drift='difference=2',extra='difference=3',
                   issues='state in (1,2) or difference>0 or incomplete=1 or synced=0 or tmdb<=0')
    if group not in filters or kind not in ('','tv','movie'):
        raise ValueError
    with catalog_admin.journal(database) as journal:
        prepare(journal)
    with closing(reader(database)) as connection:
        connection.execute('attach database ? as admin',(f'file:{database}.admin.sqlite3?mode=ro',))
        connection.execute('begin')
        connection.create_function('episode_key',1,episode_key,deterministic=True)
        rows = [dict(row) for row in connection.execute(
            'select * from health_runs order by id desc limit 8'
        )]
        runs = rows[:1] + [run for run in rows[1:] if run.get('finished')]
        job_ids = [run.get('job_id') for run in runs if run.get('job_id')]
        job_states = {}
        if job_ids:
            placeholders = ','.join('?' for _ in job_ids)
            job_states = dict(connection.execute(
                f'select id,state from admin.jobs where id in ({placeholders})',
                job_ids,
            ))
        for run in runs:
            if not run['finished']:
                state = job_states.get(run.get('job_id'))
                run['status'] = {
                    'queued': '排队中',
                    'running': '执行中',
                    'resumed_candidate': '服务重启，等待恢复确认',
                    'failed': '已中断，请重新提交',
                    'cancelled': '已取消',
                }.get(state, '状态待确认')
        stamp = connection.execute("select max(started) from health_runs where action='compare' and status='完成'").fetchone()[0]
        source = '''with base as (
            select r.rel,r.title,coalesce(r.tmdb,0) tmdb,case when r.kind='episode' then 'tv' else 'movie' end kind,
                r.size,r.width,r.height,r.vcodec,r.dur_sec duration,r.landed_at landed,r.emby_item localId,
                coalesce(r.emby_at,0)>0 synced,i.item remoteId,token(r.rel,r.size,r.landed_at) target,
                (coalesce(r.width,0)<=0 or coalesce(r.height,0)<=0 or coalesce(r.dur_sec,0)<=0) incomplete,
                case when :stamp<=0 or r.landed_at>:stamp then 0 when i.rel is null then 1
                     when cast(coalesce(r.emby_item,'') as text)<>i.item then 2 else 0 end difference,
                max(coalesce(v.ok_at,0),case when p.passed=1 then p.stamp else 0 end) good,
                max(coalesce(v.fail_at,0),case when p.passed=0 then p.stamp else 0 end) bad
            from resource_state r left join read_verify v on v.path=r.rel
            left join admin.probes p on p.token=token(r.rel,r.size,r.landed_at)
            left join admin.inventory i on i.rel=r.rel
            where (:ident=0 or r.tmdb=:ident) and (:kind='' or r.kind=:kind)
            union all select i.rel,'',0,'',0,0,0,'',0,0,'',1,i.item,null,0,3,0,0 from admin.inventory i
            where :ident=0 and :kind='' and i.rel not in (select rel from resource_state where rel is not null)
        ), files as (
            select *,case when difference=3 then 3 when max(good,bad)=0 or max(good,bad)<coalesce(landed,0) then 1
                when bad>=good then 2 else 0 end state from base
            where (:search='' or instr(lower(rel||' '||coalesce(title,'')||' '||tmdb),:search)>0)
                and (:episode='' or episode_key(rel)=:episode)
        ) '''
        args = dict(stamp=stamp or 0,ident=ident,kind='episode' if kind=='tv' else kind,
                    search=search,offset=page*limit,limit=limit,episode=episode)
        counts = ','.join(f'count(*) filter(where {condition}) as "{key}"' for key,condition in filters.items())
        totals = dict(connection.execute(source+'select '+counts+' from files',args).fetchone())
        items = []
        for row in connection.execute(source+f'''select * from files where {filters[group]}
                order by state=2 desc,difference desc,synced,state desc,landed desc,rel
                limit :limit offset :offset''',args):
            item = dict(row)
            match = re.search(r'S(\d+)E(\d+)',Path(item['rel']).name,re.I)
            if match:
                item.update(season=int(match[1]),ep=int(match[2]))
            items.append(item)
        return dict(items=items,counts=totals,page=page,tab=group,compared=stamp,runs=runs)


def episode_key(rel):
    match = re.search(r'S(\d+)E(\d+)',Path(rel).name,re.I)
    return f'S{int(match[1])}E{int(match[2])}' if match else ''


def resolve(database, targets):
    placeholders = ','.join('?' for target in targets)
    with closing(reader(database)) as connection:
        rows = connection.execute(f'''select rel,size,landed_at from resource_state
            where token(rel,size,landed_at) in ({placeholders})''',targets)
        files = [(token(*row),row[0]) for row in rows]
    if len(files)!=len(targets) or any(Path(rel).is_absolute() or '..' in Path(rel).parts for key,rel in files):
        raise LookupError
    return files


def fetch_inventory():
    import emby_reconcile
    inventory = {emby_reconcile.rel_of(path):str(item) for path,item in emby_reconcile.emby_items().items()
                 if path.startswith(('/mnt/embytg/','/opt/embytg/mnt/embytg/')) and item
                 and path.lower().endswith(emby_reconcile.VIDEO_EXT)}
    if not inventory:
        raise ValueError
    return inventory


def probe(rel):
    import read_verify
    if read_verify.busy():
        raise BlockingIOError
    path = (ROOT / rel).resolve()
    if not path.is_relative_to(ROOT.resolve()) or not os.path.ismount(ROOT):
        raise OSError
    passed, error = read_verify._probe_once(str(path))
    if not passed and read_verify.uploads_active() and read_verify._is_contention_err(error):
        raise BlockingIOError
    return passed


def run(database, number, files, job_id=None):
    status = '执行异常，请检查挂载或 Emby 服务'
    if job_id:
        try:
            admin_jobs.transition(database, job_id, 'running', expected_revision=0, detail='health worker started')
        except (LookupError, ValueError):
            pass
    try:
        if not files:
            inventory = fetch_inventory()
            with catalog_admin.journal(database) as journal:
                journal.execute('delete from inventory')
                journal.executemany('insert into inventory values(?,?)',inventory.items())
                journal.execute("update health_runs set total=?,done=?,finished=?,status='完成' where id=?",
                                (len(inventory),len(inventory),int(time.time()),number))
            status = '完成'
            return
        for key,rel in files:
            resolve(database,[key])
            passed = probe(rel)
            with catalog_admin.journal(database) as journal:
                journal.execute('insert or replace into probes values(?,?,?)',(key,int(time.time()),passed))
                journal.execute('update health_runs set done=done+1,failed=failed+? where id=?',(not passed,number))
        status = '完成'
    except LookupError:
        status = '资源已变化，剩余文件未检查'
    except BlockingIOError:
        status = '挂载繁忙，未完成的文件请稍后复验'
    except (OSError,ValueError,sqlite3.Error) as error:
        status = '执行异常：' + type(error).__name__
    except Exception as error:
        status = '执行异常：' + type(error).__name__
    finally:
        try:
            with catalog_admin.journal(database) as journal:
                final_state = 'succeeded' if status == '完成' else 'failed'
                journal.execute('update health_runs set status=?,recovery_state=?,finished=? where id=? and finished is null',
                                (status,final_state,int(time.time()),number))
            if job_id:
                try:
                    state = 'succeeded' if status == '完成' else 'failed'
                    admin_jobs.transition(
                        database, job_id, state,
                        result={'number': number, 'status': status},
                        detail=status,
                        error=None if state == 'succeeded' else status,
                    )
                except (LookupError, ValueError):
                    pass
        finally:
            with LOCK:
                ACTIVE.discard(database)


def launch(database, body):
    action = body.get('action')
    targets = body.get('ids',[])
    if action not in ('compare','verify') or not isinstance(targets,list) or len(targets)>10:
        raise ValueError
    if bool(targets)!=(action=='verify') or any(not isinstance(key,str) or not re.fullmatch('[a-f0-9]{64}',key) for key in targets):
        raise ValueError
    with LOCK:
        if database in ACTIVE:
            raise LookupError
        files = resolve(database,targets) if targets else []
        now = int(time.time())
        with catalog_admin.journal(database) as journal:
            prepare(journal)
            if journal.execute('select 1 from health_runs where action=? and started>?',(action,now-(60 if not files else 5))).fetchone():
                raise LookupError
            number = journal.execute("insert into health_runs(action,started,total,status,recovery_state) values(?,?,?,'执行中','live')",
                                     (action,now,len(files))).lastrowid
        job = admin_jobs.enqueue(database, 'health', f'health-run:{number}',
                                 {'action': action, 'ids': targets, 'health_run': number})
        with catalog_admin.journal(database) as journal:
            journal.execute('update health_runs set job_id=?, recovery_state=? where id=?',
                            (job['id'], job['state'], number))
        ACTIVE.add(database)
        threading.Thread(target=run,args=(database,number,files,job['id']),daemon=True).start()
    return dict(submitted=True,number=number,job_id=job['id'])
