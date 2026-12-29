import argparse
import json
import os
import sqlite3
import sys
import time
from contextlib import closing
from pathlib import Path


ROOT = Path(__file__).resolve().parent / '.landings'


def open_ledger(folder):
    folder = Path(folder)
    folder.mkdir(mode=0o700, parents=True, exist_ok=True)
    database = sqlite3.connect(folder / 'events.sqlite3', timeout=3)
    database.executescript('''
        CREATE TABLE IF NOT EXISTS events (
            run_id TEXT NOT NULL, stage TEXT NOT NULL, ts INTEGER NOT NULL,
            payload TEXT NOT NULL, PRIMARY KEY (run_id, stage)
        );
        CREATE INDEX IF NOT EXISTS events_time ON events(stage, ts);
        CREATE TRIGGER IF NOT EXISTS immutable_update BEFORE UPDATE ON events
        BEGIN SELECT RAISE(ABORT, 'append only'); END;
        CREATE TRIGGER IF NOT EXISTS immutable_delete BEFORE DELETE ON events
        BEGIN SELECT RAISE(ABORT, 'append only'); END;
        CREATE TRIGGER IF NOT EXISTS immutable_replace BEFORE INSERT ON events
        WHEN EXISTS (SELECT 1 FROM events WHERE run_id=NEW.run_id AND stage=NEW.stage)
        BEGIN SELECT RAISE(IGNORE); END;
    ''')
    return database


def append(database, stage, record):
    run = record.get('run_id')
    stamp = record.get('ts')
    if not isinstance(run, str) or not run.strip() or type(stamp) is not int or stamp <= 0:
        raise ValueError('invalid run_id or timestamp')
    payload = json.dumps(record, ensure_ascii=False, sort_keys=True, allow_nan=False)
    return database.execute(
        'INSERT INTO events (run_id, stage, ts, payload) VALUES (?,?,?,?)',
        (run, stage, stamp, payload),
    ).rowcount


def record_event(stage, record, folder=ROOT):
    with closing(open_ledger(folder)) as database, database:
        return append(database, stage, record)


def runner_timeline(job, folder=ROOT):
    raw = os.getenv('EMBYTG_RUN_TIMES', '')
    if not raw or len(raw) > 150:
        return 0
    try:
        local, *values = map(int, raw.split(','))
        if local not in (0, 1) or len(values) not in (3, 6, 9):
            return 0
        previous = int(job.get('ts') or 0) - 60
        now = int(time.time())
        rows = []
        identity = {key: job.get(key) for key in ('run_id', 'worker', 'lane', 'tmdb', 'season', 'ep', 'source_label')}
        for index in range(0, len(values), 3):
            start, end, code = values[index:index + 3]
            if not (0 < start <= end <= now + 60 and previous <= start and 0 <= code <= 255):
                return 0
            attempt = index // 3
            if attempt == 0:
                stage = 'local_check' if local else 'downloading'
                result = 'media_ready' if not code else 'download_stage_failed'
            else:
                stage = f'uploading_{attempt}'
                result = 'uploaded' if not code else f'upload_attempt_{attempt}_failed'
            rows.append((stage, dict(identity, ts=start)))
            rows.append((result, dict(identity, ts=end, seconds=end-start, rc=code, local_media=bool(local))))
            if index + 3 < len(values) and bool(code) != bool(attempt):
                return 0
            previous = end
        with closing(open_ledger(folder)) as database, database:
            return sum(append(database, stage, row) for stage, row in rows)
    except (OSError, ValueError, TypeError, sqlite3.Error) as error:
        print('runner timeline unavailable', error, file=sys.stderr)
        return 0


def lifecycle(stage, job, folder=ROOT, reason=None):
    row = {key: job.get(key) for key in ('run_id', 'worker', 'lane', 'tmdb', 'season', 'ep',
                                         'quality', 'target_rel', 'size', 'source_label')}
    if reason is not None:
        row['reason'] = str(reason)[:120]
    if stage == 'claimed' and job.get('sweep_owner'):
        row['sweep_owner'] = job['sweep_owner']
    row['ts'] = int(time.time())
    try:
        observed = job.get('discovered_at')
        if stage == 'claimed' and type(observed) is int and 0 < observed <= row['ts']:
            with closing(open_ledger(folder)) as database, database:
                append(database, 'discovered', dict(row, ts=observed, origin='candidate_probe'))
                return append(database, stage, row)
        return record_event(stage, row, folder)
    except (OSError, ValueError, TypeError, sqlite3.Error) as error:
        print('event write failed', stage, row['run_id'], error, file=sys.stderr)


def reconcile_index(resources, paths, folder=ROOT):
    from quality_gate import tier_canon
    if not (Path(folder) / 'events.sqlite3').is_file():
        return 0
    inserted = 0
    with closing(open_ledger(folder)) as database, database:
        candidates = database.execute('''
            SELECT verified.payload FROM events pending
            JOIN events verified ON verified.run_id=pending.run_id AND verified.stage='verified'
            JOIN events closed ON closed.run_id=pending.run_id AND closed.stage='closed'
            WHERE pending.stage='index_pending' AND NOT EXISTS (
                SELECT 1 FROM events done WHERE done.run_id=pending.run_id AND done.stage='indexed')
        ''').fetchall()
        for payload, in candidates:
            job = json.loads(payload)
            rel = job.get('rel')
            if not rel or not job.get('file_id') or paths.get(job['file_id']) != rel:
                continue
            row = resources.execute('''SELECT emby_item,width,height FROM resource_state
                WHERE rel=? AND size=? AND tmdb=? AND stage='emby' AND probed_at>0''',
                (rel, job.get('size'), job.get('tmdb'))).fetchone()
            if not row or not all(row) or tier_canon(row[1], row[2]) != job.get('quality'):
                continue
            inserted += append(database, 'indexed', dict(run_id=job['run_id'], ts=int(time.time()),
                target_rel=rel, file_id=job['file_id'], emby_item=row[0], width=row[1], height=row[2],
                quality=job['quality'], lane=job.get('lane'), tmdb=job['tmdb']))
    return inserted


def reconcile(folder=ROOT):
    inserted = 0
    scanned = 0
    with closing(open_ledger(folder)) as database:
        for path in sorted(Path(folder).glob('????-??-??.jsonl')):
            with path.open(encoding='utf-8') as stream, database:
                for line in stream:
                    inserted += append(database, 'verified', json.loads(line))
                    scanned += 1
        count = database.execute("SELECT count(*) FROM events WHERE stage='verified'").fetchone()[0]
        return dict(scanned=scanned, inserted=inserted, verified=count)


def verified(folder, start, end):
    path = Path(folder) / 'events.sqlite3'
    with closing(sqlite3.connect(path.resolve().as_uri() + '?mode=ro', uri=True, timeout=2)) as database:
        return [json.loads(row[0]) for row in database.execute(
            "SELECT payload FROM events WHERE stage='verified' AND ts BETWEEN ? AND ? ORDER BY ts,run_id",
            (start, end))]


if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('--reconcile', action='store_true', required=True)
    parser.parse_args()
    print(json.dumps(reconcile()))
