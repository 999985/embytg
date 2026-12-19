"""Leased execution and durable registration of completed transfers."""
import json
import uuid

if __package__:
    from . import catalog, event_core as core, planning, workflow
else:
    import catalog
    import event_core as core
    import planning
    import workflow

TTL = 180


def heartbeat(con, worker, lanes, slots, free_bytes, load, now):
    if not worker or not lanes or not 1 <= slots <= 64 or free_bytes < 0 or not 0 <= load <= 1:
        raise ValueError('Invalid worker capacity')
    con.execute('insert into worker values(?,?,?,?,?,?) on conflict(worker_id) do update set '
                'lanes=excluded.lanes,slots=excluded.slots,free_bytes=excluded.free_bytes,'
                'load=excluded.load,heartbeat=excluded.heartbeat',
                (worker, catalog.encode(sorted({workflow.queue_lane(lane) for lane in lanes})),
                 slots, free_bytes, load, now))


def expire(con, now):
    with core.atomic(con):
        expired = con.execute('select task.task_key,task.run_id from lease join task_run using(run_id) '
                              'join task using(task_key,run_id) where released_at is null and expires_at<=? '
                              'and generation=task.attempts', (now,)).fetchall()
        for row in expired:
            core.emit(con, row['task_key'], 'failed', actor='lease', reason='lease expired', now=now)
        return len(expired)


def claim(con, worker, now, budget, resume=None, source=None, require_checksum=False):
    with core.atomic(con):
        expire(con, now)
        capacity = con.execute('select * from worker where worker_id=? and heartbeat>?', (worker, now - TTL)).fetchone()
        if not capacity:
            raise core.BadTransition('Worker must register or heartbeat')
        busy, reserved = con.execute('select count(*),coalesce(sum(max(0,task.size-progress)),0) from lease '
                                     'join task_run using(run_id) join task using(task_key,run_id) '
                                     'where generation=attempts and worker_id=? and released_at is null', (worker,)).fetchone()
        if busy >= capacity['slots'] or capacity['load'] >= 0.95:
            return None
        spent = con.execute("select coalesce(sum(task.size),0) from task_event join task using(task_key) "
                            "join operation using(task_key) where to_state='claimed' and ts>?", (now - 86400,)).fetchone()[0]
        priorities = planning.demand(con, now)
        rows = con.execute('select task.*,operation.*,queue_item.payload,episode_goal.priority,source_candidate.entry, '
                           'source_candidate.metadata,source_candidate.source '
                           'from task join operation using(task_key) join episode_goal using(episode_id) '
                           "join queue_item on qkey=queue_item.lane||'|'||task.task_key "
                           'join source_candidate on source_candidate.id=operation.candidate_id '
                           'where locked=0 and source_candidate.matched>0 and unavailable is null '
                           'and source_candidate.retry_at<=? and source_candidate.last_seen>=? '
                           "and ((? is null and task.state='discovered') or (task.run_id=? and task.state='failed'))",
                           (now, now - 604800, resume, resume))
        options = []
        for row in rows:
            if source is not None and source != row['source']:
                continue
            if require_checksum and not json.loads(row['metadata']).get('sha256'):
                continue
            if row['lane'] not in json.loads(capacity['lanes']):
                continue
            if row['size'] > min(budget - spent, capacity['free_bytes'] - reserved):
                continue
            age = min(500, int((now - row['created_at']) / 3600))
            priority = row['priority'] + priorities.get(row['episode_id'], 0) + age
            options.append((-priority, row['size'], row['task_key'], row))
        for _, _, key, row in sorted(options):
            current = planning.plan(con, row['episode_id'], now)
            if current.get('task_key') != key:
                continue
            run_id = resume or uuid.uuid4().hex
            job = dict(json.loads(row['payload']), run_id=run_id, worker=worker, entry=row['entry'],
                       sha256=json.loads(row['metadata']).get('sha256'))
            generation = row['attempts'] + 1
            try:
                claimed, _ = workflow.claim(con, job, now, 'dispatch', resume=bool(resume), managed=True)
            except core.BadTransition:
                continue
            if claimed != key:
                raise core.BadTransition('Operation changed')
            previous = con.execute('select progress from lease where run_id=? order by generation desc limit 1',
                                   (run_id,)).fetchone()
            offset = previous[0] if previous else 0
            con.execute('insert into lease values(?,?,?,?,?)', (run_id, generation, worker, now + TTL, offset))
            return dict(job, generation=generation, progress=offset, expires_at=now + TTL)
        return None


def owner(con, worker, run_id, generation, now, completed=False):
    row = con.execute('select task.*,lease.progress,lease.expires_at,task_run.released_at,operation.* '
                      'from lease join task_run using(run_id) join task using(task_key,run_id) '
                      'join operation using(task_key) where run_id=? and generation=? and worker_id=? '
                      'and generation=attempts', (run_id, generation, worker)).fetchone()
    if not row or now >= row['expires_at'] or (row['released_at'] is not None and not completed):
        raise core.BadTransition('Expired or inactive lease')
    return row


def progress(con, worker, run_id, generation, transferred, now, error=None):
    with core.atomic(con):
        task = owner(con, worker, run_id, generation, now)
        if not task['progress'] <= transferred <= task['size']:
            raise ValueError('Invalid transfer offset')
        workflow.transition(con, run_id, 'failed' if error else 'downloading', 'dispatch', reason=error,
                            generation=generation, now=now)
        con.execute('update lease set progress=?,expires_at=? where run_id=? and generation=?',
                    (transferred, now + TTL, run_id, generation))
        return dict(progress=transferred, expires_at=now + TTL)


def complete(con, worker, run_id, generation, metadata, now):
    with core.atomic(con):
        task = owner(con, worker, run_id, generation, now, completed=True)
        fields = ('size', 'sha256', 'parts', 'object_id')
        manifest = {name: metadata[name] for name in fields if name in metadata}
        if not (manifest.get('sha256') or manifest.get('parts')) or manifest.get('size') != task['size']:
            raise ValueError('Incomplete manifest or incorrect size')
        candidate = con.execute('select metadata from source_candidate where id=?', (task['candidate_id'],)).fetchone()
        expected = json.loads(candidate[0]).get('sha256')
        if expected and expected != manifest.get('sha256'):
            raise ValueError('Source fingerprint mismatch')
        payload = catalog.encode(manifest)
        previous = con.execute("select payload from outbox where operation_id=? and action='register'",
                               (task['operation_id'],)).fetchone()
        if previous:
            if previous[0] != payload:
                raise core.BadTransition('Conflicting completion')
            return False
        if task['released_at'] is not None or task['progress'] != task['size']:
            raise core.BadTransition('Transfer not finished')
        workflow.transition(con, run_id, 'uploaded', 'dispatch', now=now, generation=generation,
                            detail=dict(target_rel=task['target_rel'], manifest=catalog.digest(manifest)))
        con.execute("insert into outbox values(?,'register',?,?,null,null)", (task['operation_id'], payload, now))
        workflow.release(con, run_id)
        return True


def register_pending(con, now, limit=50):
    results = []
    with core.atomic(con):
        rows = con.execute("select operation.*,task.target_rel,outbox.payload from outbox join operation using(operation_id) "
                           "join task using(task_key) where action='register' and completed_at is null and state='uploaded' "
                           'and outbox.result is null '
                           'order by outbox.created_at limit ?', (limit,)).fetchall()
        for row in rows:
            manifest = json.loads(row['payload'])
            try:
                asset_id = catalog.register(con, row['episode_id'], row['target_rel'], manifest, now=now)
            except (ValueError, KeyError, TypeError) as error:
                detail = catalog.encode(dict(operation_id=row['operation_id'], reason=str(error)))
                con.execute("insert into catalog_event(episode_id,action,ts,detail) values(?,'registration_conflict',?,?)",
                            (row['episode_id'], now, detail))
                con.execute("update outbox set result=? where operation_id=? and action='register'", (detail, row['operation_id']))
                continue
            con.execute('update operation set asset_id=? where operation_id=?', (asset_id, row['operation_id']))
            con.execute("update outbox set completed_at=?,result=? where operation_id=? and action='register'",
                        (now, asset_id, row['operation_id']))
            results.append(asset_id)
    return results
