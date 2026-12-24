"""Database-backed media queue and runner lifecycle."""
import hashlib
import json
import math
import re
import time

if __package__:
    from . import catalog, event_core as core, release as rollout, scheduler_store
else:
    import catalog
    import event_core as core
    import release as rollout
    import scheduler_store


def planner_value(con, name):
    row = con.execute('select value from planner_event where name=? order by id desc limit 1',
                      (name,)).fetchone()
    return row['value'] if row else 0


def record_plan(con, name, value, reason=None):
    con.execute('insert into planner_event(name,ts,value,reason) values(?,?,?,?)',
                (name, time.time(), int(value), reason))


def queue_lane(lane):
    lane = re.sub(r'\d+$', '', str(lane))
    if lane == 'upload':
        return 'new'
    if lane not in ('new', 'fill', 'upgrade', 'rename'):
        raise ValueError('Unknown lane: %s' % lane)
    return lane


def identity(lane, item):
    operation = 'upload' if lane == 'new' else lane
    title = item.get('series') or item.get('title') or ''
    quality = str(item.get('target_quality') or item.get('quality') or '').lower()
    if quality == 'auto':
        quality = ''
    if item.get('candidate_id'):
        token = str(item['candidate_id']) + '\0' + str(item.get('policy_version', '1'))
        quality = (quality or 'na') + '@' + hashlib.sha256(token.encode()).hexdigest()[:32]
    elif lane == 'upgrade' and item.get('current_rel') and not quality:
        quality = 'from@' + hashlib.sha256(item['current_rel'].encode()).hexdigest()[:32]
    if lane == 'rename':
        if not item.get('old_rel') or not item.get('target_rel'):
            raise ValueError('rename requires old_rel and target_rel')
        if item['old_rel'] == item['target_rel']:
            raise ValueError('Rename requires distinct paths')
        paths = item['old_rel'] + '\0' + item['target_rel']
        if item.get('parent_key'):
            paths += '\0' + item['parent_key']
        if item.get('asset_id'):
            paths += '\0' + item['asset_id'] + '\0' + item.get('revision', '')
        return core.make_key('rename', 'file', title=hashlib.sha256(paths.encode()).hexdigest()[:40])
    if not item.get('tmdb') and not title and not item.get('video_id'):
        raise ValueError('Missing media identity')
    kind = item.get('kind') or ('episode' if item.get('ep') is not None else 'series')
    if lane == 'new' and kind == 'series' and item.get('video_id'):
        title = 'video:%s' % item['video_id']
    return core.make_key(operation, kind, item.get('tmdb'), item.get('season'),
                         item.get('ep'), quality, title=title)


def discover(con, lane, item, now, actor):
    key = identity(lane, item)
    parsed = core.parse_key(key)
    if not parsed:
        raise ValueError('Invalid media identity')
    kind = parsed['kind']
    if lane in ('fill', 'upgrade') and kind != 'episode':
        raise ValueError('Missing episode')
    quality = parsed['quality'].split('@')[0]
    metadata = dict(op=parsed['op'], kind=kind, tmdb=item.get('tmdb'),
                    title=item.get('series') or item.get('title'), season=item.get('season'),
                    ep=item.get('ep'), quality=quality if quality not in ('na', 'from') else None,
                    lib=item.get('lib'), source_label=item.get('source_label'), lane=lane)
    created = False
    state = 'queued'
    if kind != 'series':
        created = core.open_task(con, key, **metadata, now=now, actor=actor,
                                 target_rel=item.get('target_rel'), size=item.get('size'),
                                 detail={'old_rel': item.get('old_rel') or item.get('current_rel')})
        current = core.get_task(con, key)['state']
        state = core.queue_state(current)
    payload = {field: value for field, value in item.items()
               if field not in ('source_url', 'source_ua', 'source_headers', 'token', 'api_key')}
    metadata.update(qkey=lane + '|' + key, state=state, now=now,
                    payload=json.dumps(payload, ensure_ascii=False))
    inserted = con.execute(
        'insert into queue_item(qkey,lane,op,kind,tmdb,title,season,ep,quality,lib,source_label,'
        'state,payload,discovered_at,updated_at) values(:qkey,:lane,:op,:kind,:tmdb,:title,'
        ':season,:ep,:quality,:lib,:source_label,:state,:payload,:now,:now) on conflict(qkey) do nothing',
        metadata).rowcount
    if not inserted:
        con.execute('update queue_item set payload=:payload,state=:state,updated_at=:now '
                    'where qkey=:qkey and (payload<>:payload or state<>:state)', metadata)
    return key, inserted, created


def enqueue(con, lane, items, now=None, *, replace=False):
    lane = queue_lane(lane)
    now = time.time() if now is None else now
    stats = dict(lane=lane, seen=0, new=0, events=0, missing_file=False)
    with core.atomic(con):
        ordered = {}
        for item in items:
            episodes = item['missing'] if lane == 'fill' and 'missing' in item else [item.get('ep')]
            for episode in episodes:
                entry = dict(item)
                if episode is not None:
                    entry['ep'] = int(episode)
                if lane == 'fill':
                    entry['missing'] = [entry['ep']]
                key, inserted, created = discover(con, lane, entry, now, 'enqueue')
                qkey = lane + '|' + key
                if replace and qkey in ordered:
                    raise ValueError('Duplicate identity in queue publication')
                ordered[qkey] = len(ordered)
                stats['seen'] += 1
                stats['new'] += inserted
                stats['events'] += created
        generation = planner_value(con, 'published_' + lane)
        if generation or replace:
            if items and not ordered:
                raise ValueError('Queue contains no usable items')
            before = scheduler_store.latest(con, 'queue/' + lane)
            if not replace:
                extra = [key for key in ordered if key not in before]
                ordered = {**before, **{key: len(before) + index for index, key in enumerate(extra)}}
            changes = {key: ordered.get(key) for key in sorted(before.keys() | ordered.keys())
                       if before.get(key) != ordered.get(key)}
            if changes or not generation:
                scheduler_store.append(con, 'queue/' + lane, changes, 'publish' if replace else 'append')
                record_plan(con, 'published_' + lane, generation + 1, 'publish')
            stats.update(remaining=len(ordered), withdrawn=len(before.keys() - ordered.keys()))
    return stats


def publish(con, lane, items, now=None, allow_empty=False):
    lane = queue_lane(lane)
    if not isinstance(items, list):
        raise ValueError('Expected a complete queue')
    if not items and not allow_empty:
        return dict(lane=lane, preserved=True, remaining=len(pending(con, lane, now)))
    return enqueue(con, lane, items, now, replace=True)


def lane_rows(con, lane):
    lane = queue_lane(lane)
    positions = scheduler_store.latest(con, 'queue/' + lane) if planner_value(con, 'published_' + lane) else None
    rows = con.execute("select * from queue_item where lane=? "
                       "and not exists(select 1 from operation where task_key=substr(qkey,length(lane)+2)) "
                       "and coalesce((select owner from release_event where tmdb=queue_item.tmdb "
                       "order by id desc limit 1),'legacy')='legacy' order by discovered_at,rowid", (lane,))
    if positions is not None:
        return sorted((row for row in rows if row['qkey'] in positions or row['state'] == 'claimed'),
                      key=lambda row: positions.get(row['qkey'], len(positions)))
    return list(rows)


def pending(con, lane, now=None):
    blocked = scheduler_store.blocked_episodes(con, time.time() if now is None else now)
    return [json.loads(row['payload']) for row in lane_rows(con, lane) if row['state'] == 'queued'
            and (row['tmdb'], row['season'], row['ep']) not in blocked]


def run_payload(job):
    fields = ('job_id run_id lane queue_lane series tmdb lib dir season ep key target_rel folders '
              'name size runtime quality source_label worker status ts upgrade old_rel old_quality '
              'tg_session_slot store_channel_id old_size reason coexist from_keep cap_gb ext_ip '
              'candidate_id policy_version operation_id pre_dup actual_width actual_height actual_quality '
              'resume_count resumed_at error rollback archive_stage archive_source archive_target '
              'archive_restored dup_rel rename_action deleted')
    return json.dumps({field: job[field] for field in fields.split() if field in job}, ensure_ascii=False)


def _retryable_terminal_failure(con, task, job, run_id, actor):
    """Allow only proven pre-registration worker failures to be retried by a fresh claim.

    A legacy claim can be written before the lifecycle bridge sees it. When the
    same episode previously failed, backfill_claims must reopen that terminal
    task atomically or the next downloading report has no task_run and fails as
    inactive. Finish/janitor failures and cancelled tasks stay closed.
    """
    if actor != 'backfill_claims' or task.get('state') != 'failed':
        return False
    old_run = str(task.get('run_id') or '')
    incoming_run = str(run_id or '')
    if not old_run or not incoming_run or old_run == incoming_run:
        return False
    if con.execute('select 1 from task_run where task_key=? and released_at is null',
                   (task['task_key'],)).fetchone():
        return False
    latest = con.execute(
        'select to_state,actor,reason,run_id from task_event where task_key=? order by id desc limit 1',
        (task['task_key'],)).fetchone()
    if not latest or latest['to_state'] != 'failed' or latest['actor'] != 'worker':
        return False
    if con.execute(
            "select 1 from task_event where task_key=? and to_state in "
            "('uploaded','indexed','verified','closed') limit 1",
            (task['task_key'],)).fetchone():
        return False
    reason = str(latest['reason'] or '')
    structured = reason in {
        'upload_preflight_session_conflict',
        'upload_session_denied',
        'upload_zero_progress',
        'source_download_failed',
        'source_too_slow',
        'resume_scan_failed',
        'quality_rejected',
    }
    legacy_local_keep = bool(
        job.get('source_label') == 'local_keep'
        and con.execute(
            "select 1 from task_observation where task_key=? and run_id=? "
            "and stage='uploading' limit 1",
            (task['task_key'], old_run)).fetchone())
    return structured or legacy_local_keep


def claim(con, job, now=None, actor='gha_next3', resume=False, managed=False):
    now = time.time() if now is None else now
    lane = queue_lane(job.get('queue_lane') or job['lane'])
    run_id = str(job.get('run_id') or job.get('job_id') or '')
    if not run_id or not re.fullmatch(r'[\w.-]+', run_id):
        raise ValueError('Invalid run_id')
    job = dict(job, run_id=run_id, lane=job.get('lane') or lane, status='running')
    job.setdefault('ts', now)
    with core.atomic(con):
        previous = con.execute('select * from task_run where run_id=?', (run_id,)).fetchone()
        if previous and not resume:
            if previous['released_at'] is not None:
                raise core.BadTransition('run_id already used')
            existing = core.get_task(con, previous['task_key'])
            if (existing and existing['state'] in ('claimed', 'downloading')
                    and existing['run_id'] == run_id):
                return previous['task_key'], False
            raise core.BadTransition('run_id already used')
        rollout.require(con, job.get('tmdb'), 'platform' if managed else 'legacy', now)
        if job.get('tmdb') and job.get('ep') is not None:
            identity_tuple = (int(job['tmdb']), int(job.get('season') or 0), int(job['ep']))
            if lane != 'rename' and identity_tuple in scheduler_store.blocked_episodes(con, now):
                raise core.BadTransition('Episode in cooldown')
            other = con.execute(
                "select task_key from task where tmdb=? and season=? and ep=? "
                "and state in ('claimed','downloading','uploaded','indexed','verified') and run_id is not ?",
                (job['tmdb'], job.get('season'), job['ep'], run_id)).fetchone()
            if other:
                raise core.BadTransition('Episode in progress: %s' % other['task_key'])
        key = identity(lane, job)
        existing_run = con.execute(
            'select task_key,released_at from task_run where run_id=?', (run_id,)).fetchone()
        if existing_run and not resume:
            if existing_run['task_key'] == key:
                raise core.BadTransition('Run ID already owns this task')
            raise core.BadTransition('Run ID belongs to another task')
        parsed = core.parse_key(key)
        if not parsed:
            raise ValueError('Invalid media identity')
        if resume:
            if not previous:
                raise core.BadTransition('Unknown run')
            key = previous['task_key']
            task = core.get_task(con, key)
            if task['run_id'] != run_id or task['state'] != 'failed':
                raise core.BadTransition('Run is no longer resumable')
            if not rollout.shared_claims(con) and con.execute('select 1 from task_run where released_at is null and lane=?',
                           (previous['lane'],)).fetchone():
                raise core.BadTransition('Lane already claimed')
            core.requeue(con, key, actor=actor, reason='resume', now=now)
        elif lane != 'rename' and job.get('tmdb') and not job.get('candidate_id'):
            candidates = con.execute(
                'select substr(qkey,length(lane)+2) as task_key from queue_item '
                "where lane=? and kind=? and tmdb=? and season is ? and ep is ? and state='queued' "
                "and not exists(select 1 from operation where task_key=substr(qkey,length(lane)+2)) "
                "and (not exists(select 1 from planner_event where name='published_'||queue_item.lane) "
                "or (select value from policy_event where scope='queue/'||queue_item.lane and subject=qkey "
                "order by id desc limit 1) is not null) "
                "and (lane<>'new' or coalesce(quality,'')='' or quality=?)",
                (lane, parsed['kind'], job['tmdb'], job.get('season'), job.get('ep'),
                 job.get('quality'))).fetchall()
            keys = [row['task_key'] for row in candidates]
            if keys and key not in keys:
                if len(keys) != 1:
                    raise core.BadTransition('Ambiguous queue entry')
                key = keys[0]
        task = core.get_task(con, key)
        if task:
            rollout.require(con, task['tmdb'], 'platform' if managed else 'legacy', now)
        if not managed and con.execute('select 1 from operation where task_key=?', (key,)).fetchone():
            raise core.BadTransition('Managed operation requires a lease')
        if (not managed and not resume and actor != 'backfill_claims' and lane in ('fill', 'upgrade')
                and planner_value(con, 'published_' + lane)):
            membership = con.execute('select value from policy_event where scope=? and subject=? '
                                     'order by id desc limit 1', ('queue/' + lane, lane + '|' + key)).fetchone()
            if not membership or membership[0] is None:
                raise core.BadTransition('Queue changed before claim')
        if not task:
            key, _, _ = discover(con, lane, job, now, actor)
            task = core.get_task(con, key)
        if not task:
            raise core.BadTransition('Resolve a series to an episode before claiming')
        if task['lane'] == 'pc':
            raise core.BadTransition('PC task is owned by the local transfer queue')
        if (actor == 'backfill_claims' and task['state'] == 'failed'
                and job.get('source_label') == 'local_keep' and task['run_id']):
            prior = con.execute('select payload from task_run where run_id=?',
                                (task['run_id'],)).fetchone()
            prior_job = json.loads(prior['payload']) if prior else {}
            if str(prior_job.get('worker') or '').startswith('ready-'):
                core.requeue(con, key, actor='backfill_claims',
                             reason='resume_prefetch_reservation_for_local_upload', now=now)
                task = core.get_task(con, key)
        if task['state'] != 'discovered' and not (
                actor == 'backfill_claims' and task['run_id'] == run_id
                and task['state'] in ('claimed', 'downloading')):
            if _retryable_terminal_failure(con, task, job, run_id, actor):
                core.requeue(con, key, actor='backfill_claims',
                             reason='retry_after_pre_registration_failure', now=now)
                task = core.get_task(con, key)
            else:
                raise core.BadTransition('Not claimable: %s' % key)
        claimed = False
        if task['state'] == 'discovered':
            claimed = core.emit(con, key, 'claimed', actor=actor, run_id=run_id, now=now,
                                lane=job['lane'], worker=job.get('worker'), source=job.get('source_label'),
                                detail={field: job.get(field) for field in ('target_rel', 'size', 'quality')})
        con.execute('insert into task_run(run_id,task_key,lane,payload,started_at) values(?,?,?,?,?) '
                    'on conflict(run_id) do update set payload=excluded.payload,started_at=excluded.started_at,'
                    'released_at=null', (run_id, key, job['lane'], run_payload(job), now))
        return key, claimed


def runs(con, run_id=None, include_failed=False):
    query = ('select task_run.payload,task.state from task_run join task using(task_key,run_id) '
             'where (released_at is null or (? and task.state=\'failed\'))')
    params = [include_failed]
    if run_id is not None:
        query += ' and task_run.run_id=?'
        params.append(run_id)
    for row in con.execute(query, params):
        job = json.loads(row['payload'])
        job['lifecycle_state'] = row['state']
        job['status'] = 'failed' if row['state'] == 'failed' else 'running'
        yield job


def recoverable(con, lane):
    """Return only failed finishes that still own their task and attempt."""
    lanes = ('new', 'fill') if lane == 'auto' else (lane, 'upgrade' if lane == 'upgrade2' else lane)
    row = con.execute(
        "select run.lane,run.run_id from task_run run join task using(task_key,run_id) "
        "join task_event event on event.id=(select max(id) from task_event where task_key=run.task_key) "
        "where task.state='failed' and run.lane in (?,?) and event.to_state='failed' "
        "and (event.actor in ('gha_finish','backfill_claims') or "
        "(event.actor='janitor' and event.from_state='uploaded')) "
        "and not exists(select 1 from task_run busy where busy.lane=run.lane and busy.released_at is null) "
        "and not exists(select 1 from planner_event where name='quarantine_'||run.run_id and value=event.id) "
        "order by event.id limit 1", lanes).fetchone()
    return (row['lane'], row['run_id']) if row else None


def quarantine(con, run_id):
    with core.atomic(con):
        event = con.execute(
            "select max(event.id) from task_run run join task using(task_key,run_id) "
            "join task_event event using(task_key,run_id) where run.run_id=? "
            "and task.state='failed' and event.to_state='failed'", (run_id,)).fetchone()[0]
        if not event:
            raise core.BadTransition('Only an outstanding failure can be quarantined')
        name = 'quarantine_' + run_id
        if planner_value(con, name) != event:
            record_plan(con, name, event, 'resume limit reached')


def transition(con, run_id, state, actor, reason=None, detail=None, now=None, generation=None):
    with core.atomic(con):
        lease = con.execute('select * from lease where run_id=? order by generation desc limit 1', (run_id,)).fetchone()
        if lease and (generation != lease['generation'] or (time.time() if now is None else now) >= lease['expires_at']):
            raise core.BadTransition('Stale lease')
        row = con.execute('select task_key,released_at from task_run where run_id=?', (run_id,)).fetchone()
        if row and row['released_at'] is not None:
            task = core.get_task(con, row['task_key'])
            if task['run_id'] == run_id and task['state'] == state:
                return False
        if not row or row['released_at'] is not None:
            raise core.BadTransition('Inactive run: %s' % run_id)
        if state == 'uploaded':
            task = core.get_task(con, row['task_key'])
            target = (detail or {}).get('target_rel', task['target_rel'])
            if not isinstance(target, str) or not target.strip():
                raise core.BadTransition('Upload requires target_rel for indexing')
            if task['op'] == 'rename' and target != task['target_rel']:
                raise core.BadTransition('Rename destination differs from the claimed target')
        return core.emit(con, row['task_key'], state, actor=actor, run_id=run_id,
                         reason=reason, detail=detail, now=now)


def release(con, run_id):
    if not con.execute(
            "update task_run set released_at=? where run_id=? and released_at is null "
            "and task_key in (select task_key from task where state in ('uploaded','indexed'))",
            (time.time(), run_id)).rowcount:
        raise core.BadTransition('Run has no registered upload')


def rename_step(con, job, stage, detail=None, now=None):
    """Append upgrade archive evidence without creating a second media task."""
    if stage not in ARCHIVE_STAGES:
        raise ValueError(stage)
    now = time.time() if now is None else now
    detail = dict(detail or {})
    parent_run = str(job.get('run_id') or '')
    with core.atomic(con):
        parent = con.execute('select task.* from task_run join task using(task_key,run_id) '
                             "where run_id=? and op='upgrade'", (parent_run,)).fetchone()
        if not parent:
            raise core.BadTransition('Archive event requires its current upgrade run')
        for field in ('tmdb', 'season', 'ep'):
            if field in job and str(job[field]) != str(parent[field]):
                raise core.BadTransition('Archive episode changed')
        claim = con.execute("select id,ts from task_event where task_key=? and run_id=? "
                            "and to_state='claimed' order by id desc limit 1",
                            (parent['task_key'], parent_run)).fetchone()
        if not claim or now < int(claim['ts']):
            raise core.BadTransition('Archive event belongs to an earlier attempt')
        if 'resume_count' in job:
            stored = con.execute('select payload from task_run where run_id=?', (parent_run,)).fetchone()
            count = json.loads(stored[0]).get('resume_count', 0)
            if type(job['resume_count']) is not int or job['resume_count'] != count:
                raise core.BadTransition('Archive event belongs to another resume')
        if con.execute('select 1 from lease where run_id=?', (parent_run,)).fetchone():
            raise core.BadTransition('Managed operation requires a lease')
        old_rel = catalog.relative(str(job.get('old_rel') or ''))
        original = json.loads(core.events_of(con, parent['task_key'])[0]['detail'])['context']['old_rel']
        if old_rel != original:
            raise core.BadTransition('Archive source differs from upgrade baseline')
        target_rel = catalog.relative(str(detail.get('dup_rel') or job.get('dup_rel') or old_rel + '.dup'))
        if target_rel != old_rel + '.dup':
            raise core.BadTransition('Unexpected archive destination')
        attempt = claim['id']
        observation_detail = dict(detail, old_rel=old_rel, target_rel=target_rel,
                                  parent_claim_id=attempt)
        if stage == 'coexist_keep_old':
            archive_observation(con, parent['task_key'], parent_run, stage, observation_detail, now)
            return parent['task_key']
        if stage in ('before_pre_dup', 'before_old_rename'):
            if parent['state'] in (*core.TERMINAL_BAD, 'closed'):
                raise core.BadTransition('Upgrade is no longer active')
            source = archive_snapshot(detail.get('archive_source'))
            if source['rel'] not in (old_rel, target_rel):
                raise core.BadTransition('Archive source manifest has the wrong path')
            previous = archive_intent(con, parent['task_key'], parent_run, attempt)
            if previous and previous != source:
                raise core.BadTransition('Archive intent changed during the attempt')
            observation_detail['archive_source'] = source
            observation_detail['intent_stage'] = stage
            archive_observation(con, parent['task_key'], parent_run, 'intent:%s' % attempt,
                                observation_detail, now)
            return parent['task_key']
        intent = archive_intent(con, parent['task_key'], parent_run, attempt)
        if stage in ('pre_dup_renamed', 'old_renamed', 'old_already_renamed', 'archive_target_verified'):
            if not intent:
                if stage == 'archive_target_verified':
                    raise core.BadTransition('Archive verification has no intent')
                archive_observation(con, parent['task_key'], parent_run, stage,
                                    dict(observation_detail, journal_only=True), now)
                return parent['task_key']
            source = intent
            target_data = detail.get('archive_target')
            if not target_data:
                if stage == 'archive_target_verified':
                    raise core.BadTransition('Archive verification has no target manifest')
                archive_observation(con, parent['task_key'], parent_run, stage,
                                    dict(observation_detail, archive_source=source,
                                         journal_only=True), now)
                return parent['task_key']
            target = archive_snapshot(target_data)
            if target['rel'] != target_rel or archive_content(target) != archive_content(source):
                raise core.BadTransition('Archive destination manifest differs from intent')
            observation_detail.update(archive_source=source, archive_target=target,
                                      outcome='verified_move')
        elif stage == 'rolled_back' and str(detail.get('rollback') or '').startswith('restored:'):
            if not intent:
                raise core.BadTransition('Rollback has no archive intent')
            source = intent
            restored = archive_snapshot(detail.get('archive_restored'))
            if restored['rel'] != old_rel or archive_content(restored) != archive_content(source):
                raise core.BadTransition('Restored archive differs from original')
            observation_detail.update(archive_source=source, archive_restored=restored,
                                      outcome='verified_rollback')
        elif stage in ('old_dropped', 'archive_deleted'):
            if detail.get('deleted') is not True:
                raise core.BadTransition('Archive deletion lacks explicit completion evidence')
            observation_detail['outcome'] = 'verified_delete'
        if detail.get('archive_target'):
            observation_detail['archive_target'] = archive_snapshot(detail['archive_target'])
        archive_observation(con, parent['task_key'], parent_run, stage, observation_detail, now)
        return parent['task_key']


ARCHIVE_STAGES = ('before_pre_dup', 'before_old_rename', 'pre_dup_renamed', 'old_renamed',
                  'old_already_renamed', 'archive_target_verified', 'coexist_keep_old', 'complete', 'rolled_back',
                  'rollback_skipped', 'rollback_failed', 'failed', 'old_dropped', 'archive_deleted')


def archive_snapshot(value):
    if not isinstance(value, dict) or not value.get('file_id'):
        raise core.BadTransition('Archive requires a storage manifest')
    parts = value.get('parts')
    if not isinstance(parts, list) or not parts:
        raise core.BadTransition('Archive manifest has no parts')
    fields = ('part_no', 'channel_id', 'message_id', 'plain_size', 'stored_size')
    normalized = []
    previous = -1
    for part in parts:
        if not isinstance(part, dict) or any(type(part.get(field)) is not int for field in fields):
            raise core.BadTransition('Invalid archive part')
        if (part['part_no'] < 0 or (previous >= 0 and part['part_no'] != previous + 1)
                or part['channel_id'] == 0
                or any(part[field] <= 0 for field in ('message_id', 'plain_size', 'stored_size'))):
            raise core.BadTransition('Invalid archive part order or size')
        previous = part['part_no']
        normalized.append({field: part[field] for field in fields})
    return dict(rel=catalog.relative(str(value.get('rel') or '')), file_id=str(value['file_id']),
                size=sum(part['plain_size'] for part in normalized), parts=normalized)


def archive_content(snapshot):
    return snapshot['size'], catalog.digest(snapshot['parts'])


def archive_observation(con, key, run_id, stage, detail, now):
    payload = catalog.encode(detail)
    stage = 'archive:' + stage
    if con.execute('select 1 from task_observation where task_key=? and run_id=? and stage=? and payload=?',
                   (key, run_id, stage, payload)).fetchone():
        return False
    while con.execute('select 1 from task_observation where task_key=? and run_id=? and stage=? and ts=?',
                      (key, run_id, stage, now)).fetchone():
        now = math.nextafter(now, math.inf)
    con.execute('insert into task_observation(task_key,run_id,stage,ts,payload) values(?,?,?,?,?)',
                (key, run_id, stage, now, payload))
    return True


def archive_intent(con, key, run_id, attempt):
    row = con.execute("select payload from task_observation where task_key=? and run_id=? "
                      "and stage=? order by ts limit 1", (key, run_id, 'archive:intent:%s' % attempt)).fetchone()
    return archive_snapshot(json.loads(row[0])['archive_source']) if row else None


