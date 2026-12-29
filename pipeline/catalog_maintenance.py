import subprocess
import threading
import time

import catalog_controls
import admin_jobs


TASKS = {
    'embygap': ('补扫未同步文件','比对台账与 Emby，本轮最多补扫 40 个文件并复查。'),
    'posterrepair': ('修复缺失海报','下载缺失的海报并更新目录记录。'),
    'metafill': ('同步媒体资料','将已有 NFO 资料补入 Emby，最多运行两轮。'),
    'identityaudit': ('核对电影片长','对比本地和 TMDB 片长，生成核验报告。'),
    'catalog-sync': ('同步影视目录','拉取目录更新，每次同步 3 页。'),
    'rsscan': ('重建健康账本','重新汇总存储、探测和 Emby 收录信息，并清理已确认文件不存在的 Emby 条目。期间仍可查看原台账。'),
    'filltargets': ('刷新补集目标','核对已收录剧集，更新缺集清单，供下次生成队列使用。'),
    'queue': ('重新生成候选队列','更新新增、补集和升级队列并核对码率。保留网页规则和已领取任务。'),
}
LOCK = threading.Lock()
DEFAULT_DATABASE = '/opt/embytg/pipeline/tg.db'


def systemctl(*arguments):
    try:
        return subprocess.run(['/usr/bin/systemctl','--no-pager',*arguments],capture_output=True,
                              text=True,check=True,timeout=5).stdout
    except subprocess.SubprocessError as issue:
        raise OSError('maintenance unavailable') from issue


def _reconcile_job(database, name, unit, now):
    if not database:
        return None
    jobs = admin_jobs.list_jobs(database, kind='maintenance', limit=100)
    rows = [job for job in jobs if job.get('scope') == name]
    if not rows:
        return None
    job = rows[0]
    active = unit.get('ActiveState')
    result = unit.get('Result')
    running = active in ('activating','active','deactivating','reloading')
    ended = int(unit.get('ExecMainExitTimestampMonotonic') or 0)
    started = int(unit.get('ExecMainStartTimestampMonotonic') or 0)
    if running and job['state'] in ('queued','resumed_candidate'):
        try:
            return admin_jobs.transition(database, job['id'], 'running',
                                         expected_revision=job['revision'],
                                         detail='systemd unit is active')
        except (LookupError, ValueError):
            return admin_jobs.get(database, job['id'])
    created = int(job.get('created_at') or 0)
    # systemd exposes monotonic timestamps. Convert them using the same boot
    # wall-clock estimate used by dashboard() before comparing to the durable
    # job's created_at. Comparing raw monotonic values (or merely ``now``) can
    # incorrectly settle a new job from an older unit completion.
    boot = float(now) - time.monotonic()
    started_wall = boot + started / 1e6 if started else 0
    ended_wall = boot + ended / 1e6 if ended else 0
    terminal_seen = bool(ended and started and started_wall + 1 >= created and ended_wall + 1 >= created)
    if terminal_seen and not running and job['state'] in ('queued','running','resumed_candidate'):
        state = 'failed' if active == 'failed' or result not in (None, '', 'success') else 'succeeded'
        try:
            if job['state'] in ('queued', 'resumed_candidate'):
                job = admin_jobs.transition(database, job['id'], 'running',
                                            expected_revision=job['revision'],
                                            detail='systemd terminal reconciliation')
            return admin_jobs.transition(database, job['id'], state,
                                         expected_revision=job['revision'],
                                         result={'result': result, 'code': unit.get('ExecMainStatus')},
                                         detail='systemd unit reported terminal state')
        except (LookupError, ValueError):
            return admin_jobs.get(database, job['id'])
    return job


def dashboard(database=None):
    database = database or (DEFAULT_DATABASE if __import__('os').path.exists(DEFAULT_DATABASE) else None)
    fields = 'Id,Type,LoadState,ActiveState,Result,ExecMainStartTimestampMonotonic,ExecMainExitTimestampMonotonic,ExecMainStatus'
    units = [f'embytg-{name}.{suffix}' for name in TASKS for suffix in ('service','timer')]
    output = systemctl('show','-p',fields,*units)
    info = {}
    for block in output.strip().split('\n\n'):
        values = dict(line.split('=',1) for line in block.splitlines() if '=' in line)
        info[values.get('Id')] = values
    states, history = catalog_controls.snapshot('maintenance')
    boot = time.time()-time.monotonic()
    report = []
    for name,(label,description) in TASKS.items():
        unit = info.get(f'embytg-{name}.service',{})
        timer = info.get(f'embytg-{name}.timer',{})
        ready = unit.get('LoadState')=='loaded' and unit.get('Type')=='oneshot' and timer.get('ActiveState')=='active'
        started = int(unit.get('ExecMainStartTimestampMonotonic') or 0)
        ended = int(unit.get('ExecMainExitTimestampMonotonic') or 0)
        active = unit.get('ActiveState')
        running = active in ('activating','active','deactivating','reloading')
        status = '运行中' if running else '失败' if active=='failed' or unit.get('Result') not in (None,'success') else '完成' if ended else '暂无记录'
        last = states.get(name,{})
        job = _reconcile_job(database, name, unit, int(time.time()))
        report.append(dict(name=name,label=label,description=description,ready=ready,running=running,status=status,
                           started=int(boot+started/1e6) if started else 0,revision=started,
                           previous=last.get('revision',0),retryAfter=max(0,last.get('ts',0)+60-int(time.time())),
                           duration=int((ended-started)/1e6) if ended>=started and started else None,
                           result=unit.get('Result'),code=unit.get('ExecMainStatus'),
                           job_id=job.get('id') if job else None,
                           job_state=job.get('state') if job else None,
                           recovery_state=job.get('state') if job and job.get('state') == 'resumed_candidate' else None,
                           next_retry_at=job.get('next_retry_at') if job else None))
    return dict(tasks=report,history=history)


def launch(database, body):
    if not isinstance(body,dict) or not isinstance(body.get('name'),str) or body['name'] not in TASKS or type(body.get('revision')) is not int:
        raise ValueError
    name = body['name']
    with LOCK:
        task = next(item for item in dashboard(database)['tasks'] if item['name']==name)
        if not task['ready'] or task['running'] or task['retryAfter'] or task['revision']!=body['revision']:
            raise LookupError
        receipt = catalog_controls.record('maintenance',name,task['label'],'requested','',task['previous'])
        job = admin_jobs.enqueue(database, 'maintenance', name,
                                 {'name': name, 'label': task['label'], 'revision': task['revision']})
        try:
            systemctl('start','--no-block',f'embytg-{name}.service')
        except OSError:
            catalog_controls.record('maintenance',name,task['label'],'unconfirmed','',receipt['revision'])
            try:
                admin_jobs.transition(database, job['id'], 'failed', expected_revision=job['revision'],
                                      error='systemd maintenance unavailable', detail='systemctl start failed')
            except (LookupError, ValueError):
                pass
            raise
        # systemd --no-block accepted the request; the unit remains the source
        # of execution truth, so keep the durable job queued instead of
        # claiming the maintenance work already completed.
        admin_jobs.transition(database, job['id'], 'queued', expected_revision=job['revision'],
                              detail='systemd accepted maintenance request')
    return dict(submitted=True,job_id=job['id'])
