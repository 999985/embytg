"""Read-only control-tower snapshot built from existing EmbyTG reports.

The aggregation layer never creates tables and never submits work. Collection
is deliberately shallow: it reuses the overview cache, reads active claims,
and samples existing status files/tables without invoking repair candidates or
the health report (which has a schema preparation side effect).
"""
import contextlib
import datetime
import json
import os
import sqlite3
import time
from pathlib import Path

STALE_AFTER = 300
SECTION_STALE_AFTER = {
    'overview': 300,
    'tasks': 120,
    'infra': 300,
    'review': 900,
    'health': 6 * 60 * 60,
    'queue': 3 * 60 * 60,
}
CORE_SERVICES = {
    'embytg-web.service': '管理后台',
    'embytg-mount.service': '媒体挂载',
}
SECTIONS = ('overview', 'tasks', 'infra', 'review', 'health', 'queue')


def _timestamp(payload, key):
    if not isinstance(payload, dict):
        return None
    value = payload.get(key)
    if isinstance(value, bool):
        return None
    if isinstance(value, (int, float)):
        return int(value) if value > 0 else None
    # Queue snapshots use ISO-8601 strings while the database reports use
    # epoch seconds. Normalize both forms so a fresh queue is not mislabeled
    # as stale merely because its producer chose a different representation.
    if isinstance(value, str) and value.strip():
        try:
            stamp = value.strip().replace('Z', '+00:00')
            parsed = datetime.datetime.fromisoformat(stamp)
            if parsed.tzinfo is None:
                parsed = parsed.replace(tzinfo=datetime.timezone.utc)
            return int(parsed.timestamp())
        except ValueError:
            return None
    return None


def _source(key, payload, generated_at, now, stale_after, error=None):
    stamp = _timestamp(payload, generated_at) if generated_at else None
    if error:
        return dict(key=key, generated_at=None, stale_after=stale_after, stale=True,
                    available=False, error=str(error)[:180])
    # A sampled status payload without its own timestamp is available but has
    # unknown age. Mark it stale so consumers never mistake it for fresh data.
    return dict(key=key, generated_at=stamp, stale_after=stale_after,
                stale=stamp is None or now - stamp > stale_after,
                available=isinstance(payload, dict),
                error=None if isinstance(payload, dict) else '数据不可用')


def _job_projection(job, now):
    updated = job.get('updated')
    age = max(0, int(now - updated)) if isinstance(updated, (int, float)) else None
    heartbeat_updated = job.get('heartbeat_updated')
    heartbeat_age = max(0, int(now - heartbeat_updated)) if isinstance(heartbeat_updated, (int, float)) and heartbeat_updated > 0 else None
    heartbeat_fresh = job.get('heartbeat') == 'fresh' and heartbeat_age is not None and heartbeat_age <= 180
    phase_updated = job.get('latest_phase_ts') or job.get('observed_ts')
    phase_age = max(0, int(now - phase_updated)) if isinstance(phase_updated, (int, float)) and phase_updated > 0 else None
    phase_fresh = phase_age is not None and phase_age <= 180
    stages = job.get('stages') or []
    latest = max((stage for stage in stages if isinstance(stage, dict)),
                 key=lambda stage: stage.get('ts') or 0, default={})
    # A run that already reached manifest verification or registration has
    # finished its transfer.  Such a run normally has no shared shard
    # manifest left and its runner removes the heartbeat file during
    # cleanup, so without this the tower would report it as a stalled task.
    terminal_labels = {'已登记', '等待索引', '索引完成', '已收尾', '分片已核验', '上传结束'}
    complete_payload = (
        isinstance(job.get('total'), (int, float))
        and job.get('total') > 0
        and isinstance(job.get('done'), (int, float))
        and job.get('done') >= job.get('total')
    )
    terminal = complete_payload or latest.get('label') in terminal_labels or latest.get('stage') in {
        'registered', 'index_pending', 'indexed', 'closed',
        'manifest_verified', 'uploaded',
    }
    result = {key: job.get(key) for key in ('taskId', 'title', 'worker', 'episode', 'tmdb', 'kind',
                                             'done', 'total', 'eta')}
    result.update(stage=latest.get('label'), updated=updated, age_seconds=age,
                  terminal=terminal, heartbeat=job.get('heartbeat'), heartbeat_updated=heartbeat_updated,
                  heartbeat_age_seconds=heartbeat_age, heartbeat_fresh=heartbeat_fresh,
                  phase_age_seconds=phase_age, phase_fresh=phase_fresh,
                  progress_stale=bool(
                      not terminal and (
                          not phase_fresh and (
                              (age is not None and age > STALE_AFTER)
                              or (age is None and not heartbeat_fresh)
                          )
                      )
                  ))
    if heartbeat_fresh:
        result['stage']=result['stage'] or '执行器心跳正常'
    return result


def _merge_task_slot_identity(payload, report):
    """Apply task-center identity and heartbeat evidence to telemetry jobs."""
    slots = {
        str(slot.get('run')): slot
        for slot in report.get('slots', [])
        if isinstance(slot, dict) and slot.get('run')
    }
    for job in payload.get('jobs', []):
        if not isinstance(job, dict):
            continue
        slot = slots.get(str(job.get('taskId') or ''))
        if not slot:
            continue
        for key in ('title', 'episode'):
            if slot.get(key):
                job[key] = slot[key]
        if not job.get('heartbeat_updated'):
            for key in ('heartbeat', 'heartbeat_updated'):
                job[key] = slot.get(key)
        if slot.get('observed_ts'):
            job['latest_phase_ts'] = slot['observed_ts']
    return payload


def aggregate(snapshots, now=None, stale_after=STALE_AFTER):
    """Purely combine existing read-model payloads into a stable UI contract.

    `snapshots` maps section names to payload dictionaries. An unavailable
    section can be represented as ``None`` or ``{"_error": "..."}``.
    """
    now = int(time.time() if now is None else now)
    sections = {}
    sources = []
    for key in SECTIONS:
        payload = snapshots.get(key)
        error = payload.get('_error') if isinstance(payload, dict) else None
        if error:
            payload = None
        stamp_field = {'overview': 'timestamp', 'tasks': 'timestamp', 'infra': 'ts',
                       'review': 'timestamp', 'health': 'generated_at', 'queue': 'generated'}[key]
        threshold = stale_after.get(key, STALE_AFTER) if isinstance(stale_after, dict) else stale_after
        status = _source(key, payload, stamp_field, now, threshold, error)
        sources.append(status)
        sections[key] = status

    task_data = snapshots.get('tasks') or {}
    jobs = [
        _job_projection(item, now)
        for item in task_data.get('jobs', [])
        if isinstance(item, dict)
        and not str(item.get('worker') or '').startswith('ready-')
    ]
    blockers = []
    actions = []

    def blocker(ident, severity, title, detail, count, section, href):
        item = dict(id=ident, severity=severity, title=title, detail=detail,
                    count=count, section=section, generated_at=now)
        blockers.append(item)
        actions.append(dict(id='open-' + ident, label='查看详情', href=href,
                            reason=detail, priority=severity))

    stale_jobs = [job for job in jobs if job['progress_stale']]
    if stale_jobs:
        blocker('stale-task-progress', 'warning', '任务进度未更新',
                '活跃任务缺少进度时间或进度超过 5 分钟未更新，请核对任务状态。',
                len(stale_jobs), 'tasks', '#upload')

    for channel in task_data.get('channels', []):
        if isinstance(channel, dict) and channel.get('paused'):
            name = str(channel.get('name') or '执行节点')
            blocker('paused-' + name, 'warning', '执行节点已暂停',
                    f'{name} 当前暂停接收新任务。', 1, 'tasks', '#upload?panel=nodes')

    infra = snapshots.get('infra') or {}
    if infra.get('mounted') is False:
        blocker('media-mount-unavailable', 'critical', '媒体挂载不可用',
                '系统状态报告显示媒体挂载未就绪。', 1, 'infra', '#ops?panel=services')
    for service in infra.get('services', []):
        if not isinstance(service, dict) or service.get('name') not in CORE_SERVICES:
            continue
        if service.get('state') != 'active':
            title = CORE_SERVICES[service['name']]
            blocker('service-' + service['name'], 'critical', f'{title}未运行',
                    f"系统状态报告显示服务状态为 {service.get('state') or '未知'}。",
                    1, 'infra', '#ops?panel=services')

    health = snapshots.get('health') or {}
    if health.get('busy'):
        blocker('health-running', 'info', '资源健康任务正在执行',
                '已有资源健康任务正在运行。', 1, 'health', '#health')
    failed_health = health.get('failed')
    if isinstance(failed_health, int) and failed_health > 0:
        blocker('health-failed', 'warning', '资源健康存在失败项',
                f'最近一次资源健康任务有 {failed_health} 项失败，请查看逐项结果。',
                failed_health, 'health', '#health?tab=failed')

    review = snapshots.get('review') or {}
    review_total = sum(value for value in (review.get('movies'), review.get('episodes'))
                       if isinstance(value, int) and value > 0)
    if review_total:
        blocker('identity-review', 'info', '资源存在未匹配编号',
                f'有 {review_total} 项资源缺少 TMDB 编号；系统持续跟踪匹配状态，无法安全匹配时会交给自动代理。',
                review_total, 'review', '#review')

    result = dict(generated_at=now, stale_after=STALE_AFTER, sources=sources,
                  sections=sections, jobs=jobs, active_jobs=jobs,
                  blockers=blockers, actions=actions)
    # Additive object-oriented projection.  Keep the original tower contract
    # stable for existing clients while exposing one attention queue for the
    # operator workbench.  Import lazily to avoid a module cycle: the
    # attention module's collect() entry point calls this module's collect().
    try:
        from catalog_attention import from_tower
        result.update(from_tower(result, now=now))
    except (ImportError, TypeError, ValueError):
        # A control-tower read must remain available if an optional projection
        # is unavailable during a staged rollout.
        result.update(attention=[], cases=[])
    return result


def _read_health(database, now):
    sidecar = Path(str(database) + '.admin.sqlite3')
    if not sidecar.exists():
        return dict(_error='健康状态数据库尚未创建')
    try:
        with contextlib.closing(sqlite3.connect(f'file:{sidecar}?mode=ro', uri=True, timeout=0.5)) as connection:
            tables = {row[0] for row in connection.execute(
                "select name from sqlite_master where type='table'")}
            if 'health_runs' not in tables:
                return dict(_error='尚无资源健康任务记录')
            details = connection.execute('''select started,finished,status,total,done,failed
                from health_runs where action='compare' order by id desc limit 1''').fetchone()
            success = connection.execute('''select max(finished) from health_runs
                where action='compare' and status='完成' and finished is not null''').fetchone()[0]
        if details:
            return dict(generated_at=success, busy=details[1] is None,
                        status=details[2], total=details[3] or 0,
                        done=details[4] or 0, failed=details[5] or 0)
        return dict(generated_at=None, busy=False, status=None, total=0, done=0, failed=0)
    except sqlite3.Error:
        return dict(_error='无法读取健康状态')


def _read_repairs(database, now):
    sidecar = Path(str(database) + '.admin.sqlite3')
    if not sidecar.exists():
        return dict(_error='修复状态数据库尚未创建')
    try:
        with contextlib.closing(sqlite3.connect(f'file:{sidecar}?mode=ro', uri=True, timeout=0.5)) as connection:
            tables = {row[0] for row in connection.execute(
                "select name from sqlite_master where type='table'")}
            if 'repairs' not in tables:
                return dict(_error='尚无修复任务记录')
            row = connection.execute('''select max(updated),sum(result in ('排队中','执行中','等待重试'))
                from repairs''').fetchone()
        return dict(generated_at=row[0] if row and row[0] else None,
                    busy=bool(row and row[1]))
    except sqlite3.Error:
        return dict(_error='无法读取修复状态')


def collect(database, now=None):
    """Read a low-cost snapshot using existing APIs and read-only sidecar SQL."""
    now = int(time.time() if now is None else now)
    import catalog_controls
    import catalog_infra
    import catalog_tasks
    import catalog_v2

    snapshots = {}
    def capture(key, fn):
        try:
            snapshots[key] = fn()
        except (OSError, sqlite3.Error, ValueError, KeyError, TypeError) as error:
            snapshots[key] = {'_error': type(error).__name__ + ': ' + str(error)[:120]}

    capture('overview', lambda: catalog_v2.query(database, 'overview', {}))

    def task_summary():
        # The task-center report is the authoritative read model for the
        # workspace snapshot.  ``catalog_v2.query('tasks')`` is only telemetry
        # (and older deployments returned just channels/jobs/timestamp), so it
        # must never replace the report or erase its legacy fields.
        report = catalog_tasks.report(database, {})
        payload = dict(report) if isinstance(report, dict) else {}
        telemetry = catalog_v2.query(database, 'tasks', {})
        if isinstance(telemetry, dict):
            # Add fields the task-center report does not expose and let the
            # live telemetry replace only its two fast-changing projections.
            # Existing report fields (slots, nodes, gates, pending, lines,
            # scan, and any future additions) remain authoritative.
            for key, value in telemetry.items():
                if key in ('jobs', 'channels') or key not in payload:
                    payload[key] = value
        _merge_task_slot_identity(payload, report)
        payload.setdefault('timestamp', now)
        for key in ('jobs', 'workers', 'channels', 'changes', 'history',
                    'failures', 'resolutions'):
            if not isinstance(payload.get(key), list):
                payload[key] = []
        return payload
    capture('tasks', task_summary)
    capture('infra', lambda: dict(catalog_infra.report(database, {'summary': ['1']}), ts=now))

    def review_summary():
        with contextlib.closing(sqlite3.connect(f'file:{database}?mode=ro', uri=True, timeout=1)) as connection:
            rows = connection.execute('''select kind,count(*) from resource_state
                where kind in ('movie','episode') and coalesce(tmdb,0)<=0 group by kind''').fetchall()
        counts = {kind: count for kind, count in rows}
        return dict(timestamp=now, movies=counts.get('movie', 0), episodes=counts.get('episode', 0))
    capture('review', review_summary)

    snapshots['health'] = _read_health(database, now)
    # Maintenance is included in the additive workspace payload.  It is read
    # once here so the workspace endpoint does not fan out and re-query the
    # same control-plane state after collecting the tower.
    try:
        snapshots['maintenance'] = catalog_v2.catalog_maintenance.dashboard(database)
    except TypeError:
        try:
            snapshots['maintenance'] = catalog_v2.catalog_maintenance.dashboard()
        except (OSError, sqlite3.Error, ValueError, TypeError) as error:
            snapshots['maintenance'] = {'_error': type(error).__name__ + ': ' + str(error)[:120]}
    except (OSError, sqlite3.Error, ValueError, TypeError) as error:
        snapshots['maintenance'] = {'_error': type(error).__name__ + ': ' + str(error)[:120]}
    try:
        queue_file = Path(database).parent / '.gha_queue_new.json'
        data = json.loads(queue_file.read_text(encoding='utf-8'))
        snapshots['queue'] = {'generated': data.get('generated_at')}
    except (OSError, ValueError, TypeError):
        snapshots['queue'] = {'_error': '无法读取候选队列生成时间'}
    result = aggregate(snapshots, now, stale_after=SECTION_STALE_AFTER)
    try:
        import catalog_selfheal
        annotated = catalog_selfheal.annotate(database, result.get('attention', []), now=now)
        result['attention'] = annotated
        result['cases'] = annotated
    except (ImportError, OSError, ValueError, sqlite3.Error):
        pass
    # Additive raw section payloads are consumed by catalog_workspace.  Keep
    # them under one namespaced key so the legacy tower contract remains
    # unchanged and a workspace request never repeats these reads.
    result['snapshot_data'] = snapshots
    return result

