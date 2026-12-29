import contextlib
import json
import sqlite3
import threading
import time
from pathlib import Path

import catalog_v2


@contextlib.contextmanager
def journal(database):
    path = Path(str(database) + '.admin.sqlite3')
    if not path.exists():
        path.touch(mode=0o600, exist_ok=True)
    with contextlib.closing(sqlite3.connect(path, timeout=3)) as connection, connection:
        connection.row_factory = sqlite3.Row
        connection.execute('''create table if not exists actions(
            id integer primary key, ts integer not null, actor text not null,
            area text not null, action text not null, target text not null,
            status integer, result text)''')
        # Durable job state is kept in the same admin sidecar as actions.
        # The table is additive: existing action/audit callers continue to
        # use the journal context without needing to know about jobs.
        connection.execute('''create table if not exists jobs(
            id text primary key, kind text not null, scope text not null,
            metadata text not null default '{}', state text not null,
            revision integer not null default 0, created_at integer not null,
            updated_at integer not null, started_at integer, finished_at integer,
            next_retry_at integer, error text, result text)''')
        connection.execute('''create table if not exists job_events(
            id integer primary key, job_id text not null, ts integer not null,
            from_state text, to_state text not null, revision integer not null,
            detail text)''')
        connection.execute('create index if not exists job_events_job on job_events(job_id,id)')
        yield connection


def audit(database, params):
    page = max(0, min(1000000, int(params.get('page', ['0'])[0])))
    area = params.get('area', [''])[0]
    search = params.get('q', [''])[0].strip()[:120]
    with journal(database) as connection:
        records = catalog_v2.rows(connection, '''select * from actions
            where (?='' or area=?) and instr(lower(target || ' ' || action),lower(?))>0
            order by id desc limit 31 offset ?''', (area, area, search, page * 30))
    return dict(items=records[:30], more=len(records)>30, page=page)


def describe(body):
    if not isinstance(body, dict):
        return '', ''
    action = str(body.get('action', ''))[:32]
    items = body.get('items')
    if isinstance(items, list):
        target = ' '.join([str(body.get('stage','')), str(body.get('priority','')),
                           ', '.join(f"{item.get('kind')}:{item.get('tmdb')}" for item in items[:60] if isinstance(item,dict))])
    else:
        target = ' · '.join(str(body[key]) for key in ('lane','kind','name','target','tmdb','id','ids','stage','priority') if key in body)
    return action, target[:1500]


def execute(database, actor, area, body, handler):
    action, target = describe(body)
    with journal(database) as connection:
        record = connection.execute('insert into actions(ts,actor,area,action,target) values(?,?,?,?,?)',
                                    (int(time.time()),actor,area,action,target)).lastrowid
    status = 500
    result = {}
    try:
        if not isinstance(body, dict):
            raise ValueError
        result = handler(database, body)
        status = 200
    except LookupError:
        status = 409
    except (ValueError, TypeError, OverflowError):
        status = 400
    except (sqlite3.Error, OSError):
        status = 503
    finally:
        summary = {key: result[key] for key in ('changed','skipped','on','revision','ok') if key in result}
        with journal(database) as connection:
            connection.execute('update actions set status=?, result=? where id=?',
                               (status,json.dumps(summary),record))
        invalidate()
    return status, dict(result, auditId=record)


_lock = threading.Lock()
_cache = {}


def invalidate():
    with _lock:
        _cache.clear()


def snapshot(database):
    with _lock:
        if _cache.get('database') != database or time.monotonic() >= _cache.get('until',0):
            now = int(time.time())
            with contextlib.closing(sqlite3.connect(f'file:{database}?mode=ro',uri=True,timeout=1)) as connection:
                connection.row_factory = sqlite3.Row
                jobs = catalog_v2.active_jobs(connection, now)
            with journal(database) as connection:
                revision = connection.execute('select coalesce(max(id),0) from actions where status is not null').fetchone()[0]
            event_id = f'{now}-{revision}'
            data = json.dumps(dict(
                schema='embytg.task-snapshot', version=1, event_id=event_id,
                jobs=jobs, timestamp=now, revision=revision,
            ), ensure_ascii=False, separators=(',', ':'))
            frame = (f'id: {event_id}\n'
                     'event: task.snapshot\n'
                     f'data: {data}\n\n').encode()
            _cache.update(database=database,until=time.monotonic()+0.9,
                          event_id=event_id,frame=frame)
        return _cache['frame']


def stream(handler, database):
    handler.send_response(200)
    handler.send_header('Content-Type','text/event-stream; charset=utf-8')
    handler.send_header('Cache-Control','no-store, no-transform')
    handler.send_header('X-Accel-Buffering','no')
    handler.end_headers()
    try:
        for tick in range(240):
            handler.wfile.write(snapshot(database))
            handler.wfile.flush()
            time.sleep(1)
    except (OSError, sqlite3.Error):
        return
