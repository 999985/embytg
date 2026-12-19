"""Transactional queue and policy interface for the deployed pipeline."""
import copy
import json
import os
import sqlite3
import time
from contextlib import closing
from pathlib import Path

if __package__:
    from . import event_core as core, release, scheduler_store as store, workflow
else:
    import event_core as core
    import release
    import scheduler_store as store
    import workflow


class Records(dict):
    def __init__(self, scope, values):
        super().__init__(values)
        self.scope = scope
        self.original = copy.deepcopy(values)


def revision(scope):
    with core.database() as con:
        return con.execute('select max(id) from policy_event where scope=?', (scope,)).fetchone()[0]


def load(scope):
    with core.database() as con:
        return Records(scope, store.latest(con, scope))


def save(records):
    before = records.original
    changed = {key: records.get(key) for key in before.keys() | records.keys() if before.get(key) != records.get(key)}
    if not changed:
        return
    with core.database() as con, core.atomic(con):
        current = store.latest(con, records.scope)
        if any(current.get(key) != before.get(key) for key in changed):
            raise core.BadTransition('Scheduler policy changed, reload before retrying')
        store.append(con, records.scope, changed, 'pipeline')
        if records.scope == 'new_done':
            for key, row in changed.items():
                workflow.record_plan(con, 'new_done_' + key, (row or {}).get('next_check') or 0, 'pipeline')
    records.original = copy.deepcopy(dict(records))


def budget():
    with core.database() as con:
        latest = con.execute("select scope from policy_event where scope like 'budget/%' order by scope desc limit 1").fetchone()
        if not latest:
            return None
        sources = store.latest(con, latest[0])
        metadata = sources.pop('', {})
        return dict(metadata, date=latest[0].split('/')[1], sources=sources)


def write_budget(data):
    scope = 'budget/' + data['date']
    with core.database() as con, store.edit(con, scope, 'pipeline') as sources:
        for label, old in sources.items():
            if label and int(data['sources'].get(label, {}).get('day', 0)) < int(old.get('day', 0)):
                raise core.BadTransition('Source usage cannot decrease')
        sources.update(data['sources'])
        sources[''] = {key: value for key, value in data.items() if key not in ('date', 'sources')}


def cursor(lane, value=None):
    with core.database() as con:
        if value is not None:
            workflow.record_plan(con, 'cursor_' + lane, value, 'pipeline')
        return workflow.planner_value(con, 'cursor_' + lane)


def write_plan(items, position=None, *, merge=False):
    with core.database() as con, store.edit(con, 'snapshot/auto', 'pipeline') as current:
        if merge:
            identities = {(int(item['tmdb']), int(item['season'])) for item in items}
            items = items + [current[key] for key in sorted(current, key=int)
                             if (int(current[key]['tmdb']), int(current[key]['season'])) not in identities]
        current.clear()
        current.update({str(index): item for index, item in enumerate(items)})
        if position is not None:
            workflow.record_plan(con, 'autoingest_cursor', position, 'pipeline')
        return len(items)


def plan():
    with core.database() as con:
        return plan_snapshot(con)


def plan_snapshot(con):
    current = store.latest(con, 'snapshot/auto')
    return dict(items=[current[key] for key in sorted(current, key=int)],
                cursor=workflow.planner_value(con, 'autoingest_cursor'))


def rebuild_fill_plan(items, before_items, limit, merge):
    with core.database() as con, core.atomic(con):
        latest = plan_snapshot(con)['items']
        queued = [json.loads(row['payload']) for row in workflow.lane_rows(con, 'fill')
                  if row['state'] == 'queued']
        published = merge(items, before_items, latest, limit, groups(queued, 'fill'))
        with store.edit(con, 'snapshot/auto', 'rebuild') as current:
            current.clear()
            current.update({str(index): item for index, item in enumerate(published)})
        return published


def publish_fill(order, limit=400):
    with core.database() as con, core.atomic(con):
        fresh = order(plan_snapshot(con))
        identities = {(int(item['tmdb']), int(item['season'])) for item in fresh}
        queued = [json.loads(row['payload']) for row in workflow.lane_rows(con, 'fill') if row['state'] == 'queued']
        concurrent = [item for item in groups(queued, 'fill')
                      if (int(item['tmdb']), int(item['season'])) not in identities]
        items = (fresh + concurrent)[:limit]
        report = workflow.publish(con, 'fill', items, allow_empty=os.getenv('QUEUE_ALLOW_EMPTY_WRITE') == '1')
        return len(groups(workflow.pending(con, 'fill'), 'fill')) if report.get('preserved') else len(items)


def publish(lane, items, clear=False):
    with core.database() as con:
        report = workflow.publish(con, lane, items, allow_empty=clear or os.getenv('QUEUE_ALLOW_EMPTY_WRITE') == '1')
        if report.get('preserved'):
            return len(groups(workflow.pending(con, lane), lane))
        return len(items)


def groups(rows, lane):
    if workflow.queue_lane(lane) != 'fill':
        return rows
    seasons = {}
    for row in rows:
        identity = row['tmdb'], row['season']
        if identity not in seasons:
            seasons[identity] = dict(row, missing=[])
            seasons[identity].pop('ep', None)
        seasons[identity]['missing'].append(row['ep'])
    return list(seasons.values())


def items(lane):
    with core.database() as con:
        return groups(workflow.pending(con, lane), lane)


def done(lane):
    lane = workflow.queue_lane(lane)
    with core.database() as con:
        return lane in ('fill', 'upgrade') and bool(workflow.planner_value(con, 'published_' + lane)) and not any(
            row['state'] in ('queued', 'claimed') for row in workflow.lane_rows(con, lane))


def prune(job):
    lane = workflow.queue_lane(job.get('queue_lane') or job['lane'])
    if lane not in ('fill', 'upgrade') or not job.get('tmdb') or not job.get('ep'):
        return None
    with core.database() as con, core.atomic(con):
        rows = workflow.lane_rows(con, lane)
        identity = tuple(int(job[field]) for field in ('tmdb', 'season', 'ep'))
        targets = [row for row in rows if (row['tmdb'], row['season'], row['ep']) == identity]
        if len(targets) > 1:
            raise core.BadTransition('Ambiguous completion')
        before = len({(row['tmdb'], row['season']) for row in rows}) if lane == 'fill' else len(rows)
        if targets:
            target = targets[0]
            if lane == 'upgrade' and job.get('old_rel'):
                if json.loads(target['payload']).get('current_rel') != job['old_rel']:
                    raise core.BadTransition('Upgrade baseline changed')
            store.append(con, 'queue/' + lane, {target['qkey']: None}, 'finish')
            workflow.record_plan(con, 'published_' + lane, workflow.planner_value(con, 'published_' + lane) + 1,
                                 'finish ' + str(job.get('run_id', '')))
            if lane == 'fill':
                with store.edit(con, 'snapshot/auto', 'finish') as current:
                    kept = []
                    for key in sorted(current, key=int):
                        item = current[key]
                        if (int(item['tmdb']), int(item['season'])) != identity[:2]:
                            kept.append(item)
                            continue
                        missing = [int(number) for number in item.get('missing') or [] if int(number) != identity[2]]
                        if missing:
                            kept.append(dict(item, missing=missing,
                                             total_missing=min(int(item.get('total_missing') or len(missing)), len(missing))))
                    current.clear()
                    current.update({str(index): item for index, item in enumerate(kept)})
        remaining = len({(row['tmdb'], row['season']) for row in rows if row not in targets}) if lane == 'fill' else before - len(targets)
        return dict(lane=lane, before=before, remaining=remaining)


RUNNER_FIELDS = ('run_id', 'job_id', 'worker', 'lane', 'queue_lane', 'tmdb', 'season', 'ep', 'kind',
                 'quality', 'target_quality', 'candidate_id', 'policy_version', 'target_rel', 'current_rel',
                 'old_rel', 'size', 'source_label', 'lib', 'series', 'dir', 'file_id', 'actual_width',
                 'actual_height', 'discovered_at', 'resume_count', 'dup_rel', 'archive_source',
                 'archive_target', 'archive_restored', 'rename_action', 'pre_dup', 'coexist', 'old_quality',
                 'rollback', 'deleted', 'archive_stage')
RUNNER_STAGES = ('claimed', 'resumed', 'downloading', 'manifest_verified', 'registered', 'indexed',
                 'index_pending', 'closed', 'finish_failed', 'quality_rejected', 'cancelled',
                 *workflow.ARCHIVE_STAGES)


def claim_runner(db, item_key, job, ttl, write_claim):
    """Commit the episode lock and the task claim before handing work to a runner."""
    if Path(db).resolve() != Path(core.default_db()).resolve():
        raise ValueError('Runner claims and platform tasks must share the database')
    now = int(time.time())
    with core.database(db) as con, core.atomic(con):
        if not release.shared_claims(con):
            raise ValueError('Initialize the shared job_claim table before dispatch')
        con.execute('delete from job_claim where key=? and ts+ttl<?', (item_key, now))
        if not con.execute('insert or ignore into job_claim(key,worker,ts,ttl,run_id) values(?,?,?,?,?)',
                           (item_key, job['worker'], now, ttl, job['run_id'])).rowcount:
            return False
        try:
            with core.atomic(con):
                workflow.claim(con, job, now, 'legacy_runner')
        except core.BadTransition:
            con.execute('delete from job_claim where key=? and run_id=?', (item_key, job['run_id']))
            return False
        write_claim()
        return True


def release_runner_claim(db, item_key, run_id):
    with core.database(db) as con:
        return con.execute('delete from job_claim where key=? and run_id=?', (item_key, run_id)).rowcount


def buffer_runner_event(ledger, stage, job, stamp):
    if stage not in RUNNER_STAGES and job.get('archive_stage') not in workflow.ARCHIVE_STAGES:
        return
    payload = {field: job[field] for field in RUNNER_FIELDS if job.get(field) is not None}
    ledger.execute('create table if not exists platform_events(id integer primary key autoincrement, '
                   'run_id text not null, stage text not null, ts real not null, payload text not null)')
    for action in ('update', 'delete'):
        ledger.execute('create trigger if not exists platform_events_no_' + action + ' before ' + action +
                       " on platform_events begin select raise(abort,'append only'); end")
    ledger.execute('insert into platform_events(run_id,stage,ts,payload) values(?,?,?,?)',
                   (job['run_id'], stage, stamp, json.dumps(payload, ensure_ascii=False, sort_keys=True)))


def legacy_event(con, stage, job, stamp):
    archive_stage = job.get('archive_stage')
    if archive_stage in workflow.ARCHIVE_STAGES:
        workflow.rename_step(con, job, archive_stage, detail=job, now=stamp)
        return
    run_id = job['run_id']
    run = con.execute('select task_key,started_at,released_at,payload from task_run where run_id=?', (run_id,)).fetchone()
    if stage == 'claimed' and not run:
        key, _ = workflow.claim(con, job, stamp, 'legacy_runner')
        run = con.execute('select task_key,started_at,released_at,payload from task_run where run_id=?', (run_id,)).fetchone()
    if not run:
        raise core.BadTransition('Runner event has no matching claim')
    key = run['task_key']
    task = core.get_task(con, key)
    if task['run_id'] != run_id or stamp < int(run['started_at']):
        raise core.BadTransition('Runner event belongs to an earlier attempt')
    for field in ('tmdb', 'season', 'ep'):
        if field in job and str(job[field]) != str(task[field]):
            raise core.BadTransition('Runner episode changed')
    if con.execute('select 1 from lease where run_id=?', (run_id,)).fetchone():
        raise core.BadTransition('Managed operation requires a lease')
    attempt = json.loads(run['payload']).get('resume_count', 0)
    if 'resume_count' in job:
        count = job['resume_count']
        if type(count) is not int or count < 0:
            raise core.BadTransition('Invalid resume counter')
        expected = attempt + 1 if stage == 'resumed' and task['state'] == 'failed' else attempt
        if count != expected:
            raise core.BadTransition('Runner event belongs to another resume')
    stamp = max(stamp, task['updated_at'])
    detail = {field: job[field] for field in ('target_rel', 'size', 'quality', 'file_id', 'actual_width',
                                              'actual_height', 'resume_count') if field in job}
    if stage == 'resumed' and task['state'] == 'failed':
        workflow.claim(con, job, stamp, 'gha_finish', resume=True)
    elif run['released_at'] is None:
        state = task['state']
        if stage in ('downloading', 'manifest_verified') and state == 'claimed':
            workflow.transition(con, run_id, 'downloading', 'legacy_runner', detail=detail, now=stamp)
        elif stage == 'registered':
            if not detail.get('file_id') or not detail.get('target_rel') or not detail.get('size', 0) > 0:
                raise core.BadTransition('Missing storage registration evidence')
            if state == 'claimed':
                workflow.transition(con, run_id, 'downloading', 'legacy_runner', now=stamp,
                                    detail={'evidence': 'storage registration'})
            workflow.transition(con, run_id, 'uploaded', 'legacy_runner', detail=detail, now=stamp)
        elif stage in ('finish_failed', 'quality_rejected', 'cancelled'):
            state = 'cancelled' if stage == 'cancelled' else 'failed'
            workflow.transition(con, run_id, state, 'gha_finish', reason=stage, now=stamp)
        elif stage == 'closed':
            workflow.release(con, run_id)
    elif stage == 'registered' and task['state'] in core.TERMINAL_BAD:
        raise core.BadTransition('Registration belongs to a released attempt')
    con.execute('insert or ignore into task_observation(task_key,run_id,stage,ts,payload) values(?,?,?,?,?)',
                (key, run_id, stage, stamp, json.dumps(detail, ensure_ascii=False)))


def replay_legacy_events(folder, limit=1000):
    """Project the overlay's journal in order and commit its position in the same transaction."""
    ledger = Path(folder) / 'events.sqlite3'
    if not ledger.is_file():
        return dict(read=0, applied=0, failed=0)
    result = dict(read=0, applied=0, failed=0)
    with closing(sqlite3.connect(ledger.resolve().as_uri() + '?mode=ro', uri=True)) as source:
        if not source.execute("select 1 from sqlite_master where name='platform_events'").fetchone():
            return result
        with core.database() as con, core.atomic(con):
            cursor = workflow.planner_value(con, 'runner_event_cursor')
            records = source.execute('select id,run_id,stage,ts,payload from platform_events '
                                     'where id>? order by id limit ?', (cursor, int(limit))).fetchall()
            journal = str(ledger.resolve())
            for event_id, run_id, stage, stamp, payload in records:
                result['read'] += 1
                try:
                    with core.atomic(con):
                        record = json.loads(payload)
                        if record.get('run_id') != run_id:
                            raise core.BadTransition('Journal run identity mismatch')
                        legacy_event(con, stage, record, stamp)
                    result['applied'] += 1
                    cursor = event_id
                    con.execute('update platform_ingest_retry set resolved_at=? '
                                'where journal=? and event_id=? and resolved_at is null',
                                (time.time(), journal, event_id))
                except (core.BadTransition, ValueError, KeyError, TypeError) as error:
                    result['failed'] += 1
                    message = str(error)[:1000]
                    previous = con.execute('select 1 from platform_ingest_retry retry '
                                           'join platform_ingest_error error on error.id=retry.error_id '
                                           'where retry.journal=? and retry.event_id=? and error.error=? '
                                           'and retry.resolved_at is null', (journal, event_id, message)).fetchone()
                    if not previous:
                        error_id = con.execute('insert into platform_ingest_error(ts,run_id,stage,payload,error) '
                                               'values(?,?,?,?,?)', (time.time(), run_id, stage, payload, message)).lastrowid
                        con.execute('insert into platform_ingest_retry(error_id,journal,event_id) values(?,?,?)',
                                    (error_id, journal, event_id))
                    break
            if result['applied']:
                workflow.record_plan(con, 'runner_event_cursor', cursor, 'runner journal')
    return result
