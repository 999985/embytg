import contextlib
import json
import os
import re
import sqlite3
import subprocess
import sys
import time
from pathlib import Path

import catalog_admin
import catalog_v2


@contextlib.contextmanager
def store(database, write=False):
    with catalog_admin.journal(database) as connection:
        connection.execute('''create table if not exists gates(
            run text primary key, phase text, state text, revision integer, deadline integer,
            stamp integer, budget text, disk text, load text)''')
        connection.execute('''create table if not exists task_log(
            run text, ts integer, label text)''')
        connection.execute('create index if not exists task_log_run on task_log(run,ts)')
        if write:
            connection.execute('begin immediate')
        yield connection


def reader(database):
    return contextlib.closing(sqlite3.connect(f'file:{database}?mode=ro', uri=True, timeout=2))


def lease(database, run):
    with reader(database) as source:
        row = source.execute('select ts+ttl from job_claim where run_id=? and ts+ttl>unixepoch()', (run,)).fetchone()
        return row[0] if row else 0


def live_lease(database, run):
    """job_claim 租约剩余到期的绝对时间；租约到期但 runner 心跳仍新鲜时按活着算。

    2027-01-02：slot5 多数欠 S01E02 165/165 段传完（1.38GB，4h44m），finish 闸门
    因 job_claim ttl=4h 到期被判 stale → exit 1，已上传内容只能等 orphan 清扫；
    当时 slot4 同类长单（0.03MB/s × 1.13GB，>5h）也在跑。慢槽单集上传 4~6h 是
    常态，claim TTL 是固定 4h —— 存活真源是心跳（run_one.sh 每 30-60s 写
    /opt/embytg-runner/run/<run>.hb，E146），只要心跳还新鲜就不能当死单杀掉。
    真死（心跳停 ≥180s 或没有心跳文件）仍返回 0 → stale。
    """
    expires = lease(database, run)
    if expires:
        return expires
    try:
        import gha_state
        if gha_state.hb_state(run) == 'fresh':
            return int(time.time()) + 300
    except Exception:                                   # noqa: BLE001
        pass
    return 0


def log(connection, run, label):
    connection.execute('insert into task_log values(?,unixepoch(),?)', (run, label))


def live_upload_evidence(run):
    """Return True only when the claimed run has a live upload process.

    The ledger is intentionally append-only and can lag the runner by several
    seconds.  A fresh claim with an active gha_upload/pc_upload command is a
    stronger phase signal than a stale ``claimed`` event.  Restrict the match
    to the run's job path so another slot cannot affect this card.
    """
    if not isinstance(run, str) or not re.fullmatch(r'[\w-]{1,160}', run):
        return False
    job_marker = f'/work/{run}/job.json'
    try:
        output = subprocess.run(
            ['ps', '-eo', 'args'], stdout=subprocess.PIPE,
            stderr=subprocess.DEVNULL, text=True, timeout=1,
        ).stdout
    except (OSError, subprocess.SubprocessError):
        return False
    return job_marker in output and ('gha_upload.py' in output or 'pc_upload.py' in output)


def slow_lane_status(slot):
    """Explain a slot that is intentionally left unclaimed by the size gate.

    The runner already refuses work that cannot finish within its measured
    upload budget.  Expose that decision in the task center instead of making
    the lane look like a broken idle worker.  This is read-only telemetry; it
    does not change the dispatch gate.
    """
    try:
        pool = os.environ.get('EMBYTG_TG_POOL', '/opt/embytg-runner/config/tg_pool.json')
        with open(pool, encoding='utf-8') as fh:
            data = json.load(fh)
        node = (data.get('nodes') or {}).get(str(int(slot))) or {}
        mbps = float(node.get('mbps') or node.get('last_mbps') or 0)
        budget = float(os.environ.get('EMBYTG_LANE_UPLOAD_BUDGET_SEC', '6000'))
        margin = float(os.environ.get('EMBYTG_UPLOAD_BUDGET_MARGIN', '0.8'))
        # slot2's runner deliberately lowers the viable floor to 0.05GB
        # because its measured account is slow but still useful for small
        # episodes.  The task center previously used the global 0.25GB floor,
        # so it reported slot2 as protected even when the runner would accept
        # the same small job.  Keep the display aligned with run_one.sh while
        # allowing an explicit per-slot override for future lanes.
        default_minimum = '0.05' if int(slot) == 2 else '0.25'
        minimum = float(os.environ.get('EMBYTG_MIN_VIABLE_JOB_GB_SLOT%d' % int(slot),
                                      os.environ.get('EMBYTG_MIN_VIABLE_JOB_GB', default_minimum)))
        cap = mbps * max(60.0, budget) * margin / 1000.0
        if mbps > 0 and cap < minimum:
            reason = str(node.get('last_err') or 'session_too_slow')
            return dict(mbps=mbps, cap=cap, reason=reason)
    except (OSError, TypeError, ValueError, json.JSONDecodeError):
        pass
    return None


def prefetch_status(slot):
    """Return the local warm-file count for Oracle prefetch lanes.

    The node2 runners have their own filesystem and are intentionally not
    guessed from the control-plane host.  For slot1/2 the ready-fill service
    uses /opt/embytg-runner/_keep, so expose only that authoritative local
    count to the task center.
    """
    if int(slot) not in (1, 2):
        return None
    try:
        root = Path('/opt/embytg-runner/_keep')
        count = sum(1 for entry in root.iterdir() if entry.is_file()) if root.exists() else 0
        target = max(1, int(os.environ.get('READY_PREFETCH_TARGET', '3')))
        return dict(count=count, target=target)
    except (OSError, TypeError, ValueError):
        return None


PHASES = {'download':'下载前', 'upload':'上传前', 'retry':'重传前', 'finish':'登记前'}
VERBS = {'pause':'请求暂停', 'resume':'请求继续', 'cancel':'请求取消'}


def checkpoint(database, run, phase, budget='', disk='', load=''):
    with store(database, True) as connection:
        expires = live_lease(database, run)
        if not expires:
            return 'stale'
        now = int(time.time())
        old = connection.execute('select * from gates where run=?', (run,)).fetchone()
        state = old['state'] if old else 'running'
        deadline = old['deadline'] if old else 0
        if state in ('sealed','releasing'):
            return 'cancel' if state=='releasing' else 'go'
        if state=='cancel':
            state = 'releasing'
        elif state in ('pause','paused') and expires-now>600 and (not deadline or now<deadline):
            state = 'paused'
            deadline = deadline or min(now+900, expires-600)
        else:
            if state in ('pause','paused'):
                log(connection, run, '暂停到期或领取时间不足，自动继续')
            deadline = 0
            state = 'sealed' if phase=='finish' else 'running'
        changed = not old or state!=old['state'] or phase!=old['phase']
        revision = (old['revision'] if old else 0) + int(changed)
        connection.execute('insert or replace into gates values(?,?,?,?,?,?,?,?,?)',
                           (run,phase,state,revision,deadline,now,budget,disk,load))
        if changed:
            log(connection,run,PHASES[phase]+' · '+{'paused':'已暂停','releasing':'开始释放领取',
                'sealed':'进入登记，停止接收指令','running':'放行'}[state])
        return {'paused':'wait','releasing':'cancel'}.get(state,'go')


def command(database, body):
    run, action, revision = (body.get(key) for key in ('target','action','revision'))
    if not isinstance(run,str) or not run or len(run)>150 or type(revision)!=int:
        raise ValueError
    if action=='rescan':
        return rescan(database,run,revision)
    if action not in VERBS:
        raise ValueError
    with store(database,True) as connection:
        row = connection.execute('select * from gates where run=? and revision=?',(run,revision)).fetchone()
        if not row or row['state'] not in ('running','pause','paused'):
            raise LookupError
        remaining = live_lease(database,run)-time.time()
        if remaining<=0 or (action=='pause' and (remaining<=600 or row['state']!='running')):
            raise LookupError
        if action=='resume' and row['state']=='running':
            raise LookupError
        state = 'running' if action=='resume' and row['state']=='pause' else action
        connection.execute('update gates set state=?,revision=revision+1,deadline=0 where run=?',(state,run))
        log(connection,run,VERBS[action])
    return dict(changed=1,revision=revision+1)


def events(run):
    if not catalog_v2.LEDGER.exists():
        return []
    with reader(catalog_v2.LEDGER) as ledger:
        ledger.row_factory = sqlite3.Row
        return [dict(row) for row in ledger.execute('select * from events where run_id=? order by ts,rowid',(run,))]


def claim_title(database, key):
    """Resolve a friendly claim title from the canonical work catalogue."""
    match = re.search(r'id:(\d+)', key or '')
    if not match:
        return ''
    ident = int(match[1])
    kind = 'tv' if str(key).startswith('tv|') else 'movie'
    try:
        with reader(database) as source:
            for sql in (
                    "select coalesce(nullif(title,''),orig_title,'') from work_catalog "
                    "where tmdb_id=? and kind=? limit 1",
                    "select coalesce(nullif(title,''),orig_title,'') from catalog "
                    "where tmdb_id=? and kind=? limit 1"):
                try:
                    row = source.execute(sql, (ident, kind)).fetchone()
                except sqlite3.Error:
                    continue
                if row and row[0]:
                    return str(row[0])
    except sqlite3.Error:
        pass
    return ''


def pending(database, run, entries):
    stages = {entry['stage']:entry for entry in entries}
    if not {'registered','index_pending','closed','verified'} <= stages.keys() or 'indexed' in stages or lease(database,run):
        return None
    data = json.loads(stages['registered']['payload'])
    rel = data['target_rel']
    verified = json.loads(stages['verified']['payload'])
    if verified.get('rel')!=rel or not verified.get('file_id') or not verified.get('size'):
        return None
    if not rel.startswith('TV/') or '..' in rel.split('/') or Path(rel).suffix.lower() not in ('.mp4','.mkv','.avi','.m4v','.ts','.mov'):
        return None
    with reader(database) as source:
        row = source.execute("select emby_at from resource_state where rel=? and tmdb=? and size=? and kind='episode'",(rel,data['tmdb'],verified['size'])).fetchone()
        if row and not row[0]:
            return rel, stages['registered']['ts']


def rescan(database,run,revision):
    with store(database,True) as connection:
        target = pending(database,run,events(run))
        if not target or target[1]!=revision or connection.execute(
                "select 1 from task_log where label='提交单集补扫' and ts>unixepoch()-300 and run=?",(run,)).fetchone():
            raise LookupError
        log(connection,run,'提交单集补扫')
    import emby_scan
    result = emby_scan.scan_paths(['/mnt/embytg/'+target[0]],timeout=30)
    accepted = bool(result.get('Created') or result.get('Refreshed'))
    with store(database) as connection:
        log(connection,run,'已提交，等待台账同步' if accepted else '补扫未命中或处于去重窗口')
    return dict(ok=accepted,changed=int(accepted),why='' if accepted else '补扫未命中或处于去重窗口')


def unresolved(database):
    if not catalog_v2.LEDGER.exists():
        return []
    with reader(catalog_v2.LEDGER) as ledger:
        candidates = ledger.execute('''select run_id from events as pending where stage='index_pending'
            and not exists(select 1 from events where run_id=pending.run_id and stage='indexed')
            order by ts desc limit 20''').fetchall()
    result = []
    for ident, in candidates:
        target = pending(database,ident,events(ident))
        if target:
            result.append(dict(run=ident,name=Path(target[0]).stem))
    return result


def report(database,params):
    import os
    run = params.get('id',[''])[0][:150]
    jobs_by_run = {}
    slot_stage_map = {}
    slot_claim_rows = []
    with store(database) as connection:
        with reader(database) as source:
            source.row_factory = sqlite3.Row
            claims = source.execute('select worker,run_id,ts+ttl from job_claim where ts+ttl>unixepoch()').fetchall()
            slot_claim_rows = [dict(row) for row in source.execute('select worker,run_id,ts,ttl,key from job_claim where ts+ttl>unixepoch()')]
            slot_stage_map = catalog_v2.job_stages([dict(run_id=row['run_id']) for row in claims], detailed=True)
            jobs_by_run = {job['taskId']: job for job in catalog_v2.active_jobs(source, int(time.time()))}
        gates = {}
        for worker,ident,expires in claims:
            row = connection.execute('select * from gates where run=?',(ident,)).fetchone()
            if row:
                gates[ident] = dict(row,expires=expires)
        lines = catalog_v2.rows(connection,'select ts,label from task_log where run=? order by ts,rowid',(run,)) if run else []
    import node_registry
    import gha_state
    nodes = []
    for node in node_registry.nodes():
        slots = ['slot'+str(slot) for slot in node['lanes']]
        jobs = [ident for worker,ident,expires in claims if worker in slots]
        beats = [gha_state.hb_state(ident) for ident in jobs]
        nodes.append(dict(name=node['name'],slots=slots,jobs=jobs,fresh=beats.count('fresh'),stale=beats.count('stale')))
    # Return a complete slot1..slot7 view, including idle slots.  The stage is
    # derived from the ledger events for the active claim; heartbeat and lease
    # are shown alongside it so "执行中" is not inferred from a claim alone.
    slot_nodes = {}
    for node in node_registry.nodes():
        for number in node.get('lanes', []):
            slot_nodes['slot'+str(number)] = node.get('name') or '未知节点'
    slot_claims = {row['worker']: row for row in slot_claim_rows
                   if re.fullmatch(r'slot[1-7]|pc-bot', str(row['worker'] or ''))}
    slots = []
    now = int(time.time())
    for number in range(1, 8):
        worker = 'slot'+str(number)
        claim = slot_claims.get(worker)
        item = dict(slot=number, worker=worker, node=slot_nodes.get(worker, '未登记节点'),
                    state='idle', state_label='空闲，等待领取', phase='—', phase_code='',
                    phase_source='',
                    run='', title='', episode='', heartbeat='missing', heartbeat_label='无心跳',
                    lease_expires=0, lease_seconds=0, done=0, total=0, updated=0,
                    stages=[], evidence='当前没有有效 job_claim')
        slow = slow_lane_status(number)
        warm = prefetch_status(number)
        if slow:
            item.update(state='attention', state_label='保护性空闲', phase='慢速保护，等待合适任务',
                        phase_code='session-too-slow', phase_source='上传速度闸门',
                        evidence='未领取：实测 %.3f MB/s，单集上限 %.2f GB（%s）'
                                 % (slow['mbps'], slow['cap'], slow['reason']))
        if warm:
            item.update(prefetch_count=warm['count'], prefetch_target=warm['target'])
        if claim:
            ident, expires = claim['run_id'], claim['ts'] + claim['ttl']
            job = jobs_by_run.get(ident) or {}
            stages = slot_stage_map.get(ident) or []
            last = stages[-1] if stages else {}
            # The task ledger is the authoritative control-plane phase while
            # a runner is between claim and its first manifest.  Previously a
            # fresh heartbeat with no shard manifest fell straight through to
            # “等待获取来源”, which hid the fact that the source download was
            # already running.  Read it here so every slot exposes the same
            # detailed phase model, including pre-upload acquisition.
            task_state = ''
            task_op = ''
            task_source = ''
            task_size = 0
            task_mbps = 0
            task_attempts = 0
            task_detail = ''
            observed_phase = ''
            observed_ts = 0
            try:
                # ``task`` belongs to the operational database opened by
                # reader(), while ``connection`` is the journal used for
                # task-center controls.  Querying the latter silently made
                # this phase fallback ineffective because it has no task
                # table.
                with reader(database) as task_db:
                    task_db.row_factory = sqlite3.Row
                    task_row = task_db.execute(
                        'select state,op,source_label,size,mbps,attempts,detail '
                        'from task where run_id=? order by updated_at desc limit 1',
                        (ident,)).fetchone()
                    if task_row:
                        task_state, task_op = str(task_row['state'] or ''), str(task_row['op'] or '')
                        task_source = str(task_row['source_label'] or '')
                        task_size = task_row['size'] or 0
                        task_mbps = task_row['mbps'] or 0
                        task_attempts = task_row['attempts'] or 0
                        task_detail = str(task_row['detail'] or '')
                    # Runner execution phases are append-only observations,
                    # since "uploading" is not a lifecycle state. Read the
                    # latest observation even when the legacy task row is
                    # missing.
                    try:
                        observation = task_db.execute(
                            'select stage,ts from task_observation where run_id=? '
                            'order by ts desc,rowid desc limit 1', (ident,)).fetchone()
                        if observation:
                            observed_phase = str(observation['stage'] or '')
                            observed_ts = int(float(observation['ts'] or 0))
                    except sqlite3.Error:
                        observed_phase = ''
            except sqlite3.Error:
                pass
            heartbeat = gha_state.hb_state(ident)
            labels = {'fresh':'心跳正常','stale':'心跳过期','missing':'心跳缺失'}
            heartbeat_updated = 0
            try:
                heartbeat_updated = int(os.path.getmtime(str(Path('/opt/embytg-runner/run') / (ident + '.hb'))))
            except OSError:
                pass
            remaining = max(0, int(expires-now))
            # finish_async removes the runner heartbeat before the control
            # plane finishes its manifest verification and registration.  A
            # terminal ledger stage is stronger evidence than the missing
            # heartbeat here; otherwise a successful upload briefly appeared
            # as “心跳异常，自动恢复中” while gha_finish was still running.
            terminal = last.get('stage') in {'manifest_verified','registered','verified','indexed',
                                             'download_stage_failed','upload_failed','closed','cancelled'}
            state = 'cleanup' if terminal else ('running' if heartbeat == 'fresh' else 'attention')
            key = claim.get('key') or ''
            match = re.search(r'id:(\d+)', key)
            ident_tmdb = int(match[1]) if match else 0
            kind = 'tv' if key.startswith('tv|') else 'movie'
            title = job.get('title') or claim_title(database, key)
            episode_match = re.search(r'S\d+E\d+', key, re.I)
            inferred_phase = last.get('label') or ''
            inferred_code = last.get('stage') or ''
            phase_source = '事件账本'
            if not inferred_phase or last.get('stage') == 'claimed':
                if live_upload_evidence(ident):
                    inferred_phase, inferred_code, phase_source = '上传中（上传进程）', 'uploading', '上传进程与心跳'
                elif job.get('total') and job.get('done', 0) < job.get('total', 0):
                    inferred_phase, inferred_code, phase_source = '上传中（分片进度）', 'uploading', '上传清单'
                elif job.get('total') and job.get('done', 0) >= job.get('total', 0):
                    inferred_phase, inferred_code, phase_source = '上传完成，等待核验/登记', 'uploaded', '上传清单'
                elif task_state == 'downloading':
                    _phase = ''
                    try:
                        _phase = str((json.loads(task_detail or '{}') or {}).get('phase') or '')
                    except (TypeError, ValueError, json.JSONDecodeError):
                        _phase = ''
                    if _phase == 'uploading' or observed_phase == 'uploading':
                        inferred_phase, inferred_code, phase_source = '上传中（Telegram 分片）', 'uploading', '任务阶段上报'
                    else:
                        inferred_phase, inferred_code, phase_source = '获取来源（下载中）', 'downloading', '任务状态与心跳'
                elif task_state == 'uploaded':
                    inferred_phase, inferred_code, phase_source = '上传完成，等待核验/登记', 'uploaded', '任务状态'
                elif heartbeat == 'fresh':
                    inferred_phase, inferred_code, phase_source = '已领取，等待获取来源', 'claimed', '心跳与领取记录'
                else:
                    inferred_phase, inferred_code, phase_source = '已领取，阶段未上报', 'claimed', '领取记录'
            if not terminal and task_state == 'downloading' and observed_phase == 'uploading':
                # The event ledger's downloading label may be newer than the
                # runner's phase observation. An uploading observation is a
                # more specific current execution fact for this same run.
                inferred_phase, inferred_code, phase_source = '上传中（Telegram 分片）', 'uploading', '任务阶段上报'
            item.update(state=state,
                        state_label='已完成，领取记录待清理' if terminal else ('执行中' if heartbeat == 'fresh' else '心跳异常，自动恢复中'),
                        phase=inferred_phase or '已领取，尚未上报阶段', phase_source=phase_source,
                        phase_code=inferred_code or 'claimed', run=ident,
                        title=title or (f'TMDB {ident_tmdb}' if ident_tmdb else '任务'), episode=job.get('episode') or (episode_match[0] if episode_match else ''),
                        heartbeat=heartbeat, heartbeat_label=labels.get(heartbeat, heartbeat),
                        heartbeat_updated=heartbeat_updated,
                        lease_expires=int(expires), lease_seconds=remaining,
                        done=job.get('done') or 0, total=job.get('total') or 0,
                        speed=job.get('speed') or 0, eta=job.get('eta'),
                        updated=job.get('updated') or 0, stages=stages,
                        observed_phase=observed_phase, observed_ts=observed_ts,
                        source_label=task_source, source_size=task_size, source_mbps=task_mbps,
                        source_attempts=task_attempts, source_detail=task_detail,
                        evidence=('领取仍有效 · 阶段已到终态，需清理' if terminal else '有效 job_claim · '+labels.get(heartbeat, heartbeat)))
        slots.append(item)
    # PC bot is an extra upload channel. It has its own bot session and must
    # be visible beside slot1..slot7 without consuming slot5's account.
    pc_claim = slot_claims.get('pc-bot')
    # Make the separation explicit in the slot5 card.  PC's local lock uses
    # the historical slot5 name for queue compatibility, but it does not own
    # the node2 slot5 Telegram session.  Showing plain "空闲" beside a busy PC
    # card made operators think slot5 had stopped when the independent channel
    # was actually running.
    if not slot_claims.get('slot5') and pc_claim:
        for existing in slots:
            if existing.get('worker') == 'slot5':
                existing.update(state='idle', state_label='空闲（PC 独立通道运行）',
                                phase='节点 slot5 可领取', phase_code='available',
                                phase_source='slot5 与 PC bot 分离',
                                evidence='node2 slot5 当前无 claim · PC bot 使用独立会话，不占用此槽位')
                break
    pc_item = dict(slot=0, worker='pc-bot', node='PC bot（独立通道）',
                   state='idle', state_label='空闲，等待领取', phase='—', phase_code='',
                   phase_source='', run='', title='', episode='', heartbeat='missing',
                   heartbeat_label='无心跳', lease_expires=0, lease_seconds=0,
                   done=0, total=0, updated=0, stages=[],
                   evidence='当前没有有效 pc-bot job_claim')
    try:
        heartbeat_file = Path(database).parent / 'pc-bot.status'
        stamp = int(heartbeat_file.read_text(encoding='utf-8').split('\t', 1)[0])
        if now - stamp <= 90:
            pc_item.update(state='idle', state_label='在线，空闲', phase='未领取任务',
                           phase_source='PC bot 心跳', heartbeat='fresh', heartbeat_label='心跳正常',
                           updated=stamp, evidence='独立 pc-bot 在线 · 当前没有 job_claim · 最近心跳 %d 秒前' % (now-stamp))
    except (OSError, ValueError, IndexError):
        pass
    # ``pc-bot.status`` only proves that the worker is alive.  The worker_stat
    # row also carries the friendly title and transfer progress for the current
    # PC-side job.  Read it even when the status file already supplied a fresh
    # heartbeat; otherwise a missing remote catalogue row leaves the task card
    # stuck on a bare ``TMDB 46234`` label while the correct title is available.
    try:
        with reader(database) as heartbeat_source:
            heartbeat_source.row_factory = sqlite3.Row
            columns = {r[1] for r in heartbeat_source.execute('pragma table_info(worker_stat)')}
            progress_columns = ''
            if 'run_id' in columns:
                progress_columns = ',run_id,progress_done,progress_total,progress_speed,progress_eta,progress_title,progress_episode'
                if 'prefetch_count' in columns:
                    progress_columns += ',prefetch_count,prefetch_target'
            row = heartbeat_source.execute("select last_ts,last_reason" + progress_columns + " from worker_stat where worker='pc-bot'").fetchone()
        stamp = int(row['last_ts']) if row and row['last_ts'] else 0
        if now - stamp <= 90:
            reason = str(row['last_reason'] or 'pc-bot-online') if row else 'pc-bot-online'
            phase_map = {
                'pc-uploading': ('running', '上传中', '上传进程'),
                'pc-downloading': ('running', '下载中', '下载进程'),
                'pc-scanning': ('running', '扫描候选', 'PC loop 日志'),
                'pc-prefetching': ('running', '预取中', 'ready-fill 预取'),
                'pc-prefetch-ready': ('idle', '预取就绪', '本机 _keep 缓存'),
                'pc-idle-no-job': ('idle', '在线，空闲', '未找到可领取任务'),
            }
            state, label, phase_source = phase_map.get(reason, ('idle', '在线，空闲', 'PC bot worker_stat'))
            pc_item.update(state=state, state_label=label, phase=label if state == 'running' else '未领取任务',
                           phase_code=reason, phase_source=phase_source, heartbeat='fresh', heartbeat_label='心跳正常',
                           updated=stamp, evidence='独立 pc-bot · %s · 最近心跳 %d 秒前' % (phase_source, now-stamp))
            if 'run_id' in columns and 'run_id' in row.keys() and row['run_id']:
                pc_item.update(run=row['run_id'], title=row['progress_title'] or 'PC bot 任务',
                               episode=row['progress_episode'] or '', done=row['progress_done'] or 0,
                               total=row['progress_total'] or 0, speed=row['progress_speed'] or 0,
                               eta=row['progress_eta'], updated=stamp,
                               evidence='独立 pc-bot · 上传进度来自本机 upload.log · 最近心跳 %d 秒前' % (now-stamp))
            if 'prefetch_count' in columns and 'prefetch_count' in row.keys():
                pc_item.update(prefetch_count=row['prefetch_count'] or 0,
                               prefetch_target=row['prefetch_target'] or 2)
    except (sqlite3.Error, TypeError, ValueError):
        pass
    if pc_claim:
        ident, expires = pc_claim['run_id'], pc_claim['ts'] + pc_claim['ttl']
        job = jobs_by_run.get(ident) or {}
        stages = slot_stage_map.get(ident) or []
        last = stages[-1] if stages else {}
        episode_match = re.search(r'S\d+E\d+', pc_claim.get('key') or '', re.I)
        terminal = last.get('stage') in {
            'manifest_verified', 'registered', 'verified', 'indexed',
            'download_stage_failed', 'upload_failed', 'closed', 'cancelled',
        }
        progress_matches_claim = pc_item.get('run') == ident
        heartbeat = gha_state.hb_state(ident)
        labels = {'fresh':'心跳正常','stale':'心跳过期','missing':'心跳缺失'}
        heartbeat_updated = 0
        try:
            heartbeat_updated = int(os.path.getmtime(str(Path('/opt/embytg-runner/run') / (ident + '.hb'))))
        except OSError:
            pass
        remaining = max(0, int(expires-now))
        done, total = job.get('done') or 0, job.get('total') or 0
        # The PC worker's manifest/log lives on the Windows side, so the
        # shared job snapshot can remain 0/0 while the upload is active.  Keep
        # the progress that the heartbeat reader already published instead of
        # overwriting it with the empty control-plane snapshot.
        if not total and progress_matches_claim and pc_item.get('total'):
            done, total = pc_item.get('done') or 0, pc_item.get('total') or 0
        # PC's local upload log is not on the control-plane filesystem.  The
        # dedicated heartbeat publishes the phase, so prefer that fact over a
        # missing remote shard manifest; otherwise a real pc_upload process
        # was rendered as the misleading "已领取" state.
        pc_reason = ''
        try:
            with reader(database) as heartbeat_source:
                heartbeat_source.row_factory = sqlite3.Row
                pc_row = heartbeat_source.execute(
                    "select last_reason from worker_stat where worker='pc-bot'").fetchone()
            pc_reason = str(pc_row['last_reason'] or '') if pc_row else ''
        except sqlite3.Error:
            pc_reason = ''
        # A PC claim is executed on the Windows worker, so its local
        # pc_upload process is not visible in this server's process table.
        # The shared task ledger is the authoritative control-plane signal in
        # that case: an active upload task in ``downloading`` has already
        # passed claiming and is transferring the file.  Prefer it over a
        # stale heartbeat reason of ``claimed`` so the operator does not see a
        # real upload reported as merely waiting for a task.
        task_state = ''
        task_op = ''
        pc_observed_phase = ''
        pc_observed_ts = 0
        try:
            with reader(database) as task_source:
                task_source.row_factory = sqlite3.Row
                task_row = task_source.execute(
                    'select state,op from task where run_id=? order by updated_at desc limit 1',
                    (ident,)).fetchone()
                try:
                    pc_observation = task_source.execute(
                        'select stage,ts from task_observation where run_id=? '
                        'order by ts desc,rowid desc limit 1', (ident,)).fetchone()
                    if pc_observation:
                        pc_observed_phase = str(pc_observation['stage'] or '')
                        pc_observed_ts = int(float(pc_observation['ts'] or 0))
                except sqlite3.Error:
                    pc_observed_phase = ''
            if task_row:
                task_state = str(task_row['state'] or '')
                task_op = str(task_row['op'] or '')
        except sqlite3.Error:
            pass
        pc_phase = {
            'pc-uploading': ('上传中', '上传进程'),
            'pc-downloading': ('下载中', '下载进程'),
            'pc-scanning': ('扫描候选', 'PC loop 日志'),
        }.get(pc_reason)
        if not pc_phase and task_state == 'downloading' and task_op == 'upload':
            pc_phase = ('上传中', '任务状态')
        pc_label = '已完成，领取记录待清理' if terminal else (
            pc_phase[0] if pc_phase and heartbeat == 'fresh'
            else ('上传中' if heartbeat == 'fresh' and total
                  else ('执行中' if heartbeat == 'fresh' else '心跳异常，自动恢复中')))
        pc_phase_text = (last.get('label') or '已完成') if terminal else (
            pc_phase[0] if pc_phase
            else ('上传中（分片进度）' if total and done < total
                  else last.get('label') or '已领取，等待上传'))
        pc_source = '事件账本' if terminal else (
            pc_phase[1] if pc_phase else ('上传清单' if total else '心跳与领取记录'))
        pc_code = last.get('stage') if terminal else (
            {'pc-uploading':'uploading','pc-downloading':'downloading','pc-scanning':'pc-scanning'}.get(pc_reason))
        pc_item.update(state='cleanup' if terminal else ('running' if heartbeat == 'fresh' else 'attention'),
                       state_label=pc_label,
                       phase=pc_phase_text,
                       phase_code=pc_code or last.get('stage') or pc_reason or 'claimed', phase_source=pc_source,
                       run=ident,
                       title=(pc_item.get('title') if progress_matches_claim else '')
                             or job.get('title') or claim_title(database, pc_claim.get('key')) or 'PC bot 任务',
                       episode=(pc_item.get('episode') if progress_matches_claim else '')
                               or job.get('episode') or (episode_match[0] if episode_match else ''),
                       heartbeat=heartbeat, heartbeat_label=labels.get(heartbeat, heartbeat),
                       heartbeat_updated=heartbeat_updated,
                       lease_expires=int(expires), lease_seconds=remaining, done=done, total=total,
                       updated=job.get('updated') or pc_item.get('updated') or 0, stages=stages,
                       observed_phase=pc_observed_phase, observed_ts=pc_observed_ts,
                       evidence=(('独立 pc-bot · 阶段已到终态，需清理' if terminal
                                  else '独立 pc-bot claim · '+labels.get(heartbeat, heartbeat))
                                 + (' · 上传初始化，首个分片尚未落地' if total and not done else '')))
    slots.append(pc_item)
    entries = events(run) if run else []
    target = pending(database,run,entries) if entries else None
    heartbeat = {}
    if run:
        path = Path('/opt/embytg-runner/run') / (run + '.hb')
        try:
            stamp = int(os.path.getmtime(path))
            heartbeat = dict(state=gha_state.hb_state(run), updated=stamp,
                             age_seconds=max(0, int(time.time()) - stamp))
        except OSError:
            heartbeat = dict(state='missing', updated=None, age_seconds=None)
    for entry in entries:
        data = json.loads(entry.get('payload') or '{}')
        source = str(data.get('source_label') or '')
        label = catalog_v2.STAGES.get(entry['stage'],entry['stage'])
        if re.fullmatch(r'[\w.-]{1,40}',source):
            label += ' · '+source
        reason = data.get('reason')
        if reason and entry['stage'] in (
            'cancelled', 'source_download_failed', 'download_stage_failed',
            'upload_failed', 'finish_failed',
        ):
            label += ' · ' + str(reason)[:100]
        lines.append(dict(ts=entry['ts'],label=label))
    budget = {}
    try:
        recent = json.loads((Path(database).parent/'logs/.budget_gate_state.json').read_text())
        budget = {key:recent.get(key) for key in ('ts','daily_gb','remaining_eff_gb','reason','wait_sec')}
    except (OSError,ValueError):
        pass
    return dict(nodes=nodes,slots=slots,budget=budget,gates=gates,
                pending=unresolved(database),lines=sorted(lines,key=lambda line:line['ts']),
                scan=target and target[1],heartbeat=heartbeat)


if __name__=='__main__':
    print(checkpoint(Path(__file__).with_name('tg.db'),*sys.argv[1:]))


