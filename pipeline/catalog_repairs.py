import hashlib
import json
import logging
import os
import re
import sqlite3
import threading
import time
from contextlib import closing, contextmanager
from pathlib import Path
from urllib.parse import quote

import catalog_admin
import catalog_controls
import catalog_health as health
import catalog_tasks as tasks
import catalog_v2
import gha_state
import identity_notes as IDN


@contextmanager
def store(database):
    with catalog_admin.journal(database) as journal:
        journal.execute('''create table if not exists repairs(
            id integer primary key, target text, title text, operation text, evidence text,
            started integer, updated integer, attempts integer default 0, result text)''')
        journal.execute('create index if not exists repair_target on repairs(target,updated)')
        yield journal


def identity(key):
    short = re.fullmatch(r'tv\|id:(\d+)\|S(\d+)E(\d+)', key or '', re.I)
    return tuple(map(int, short.groups())) if short else gha_state.parse_ep_identity(key)


def _health_issues(database):
    """Read every health issue instead of only the first UI page."""
    rows = []
    total = 0
    limit = 200
    for page in range(50):
        report = health.report(database, {
            'tab': ['issues'], 'page': [str(page)], 'limit': [str(limit)],
        })
        rows.extend(report.get('items') or [])
        total = int((report.get('counts') or {}).get('issues') or 0)
        if len(rows) >= total or len(report.get('items') or []) < limit:
            break
    return rows


def _automatic_budget(journal):
    rows = journal.execute(
        """select ts,coalesce(json_extract(result,'$.changed'),0) changed from actions
        where area='repairs' and actor='system' and status=200
        and ts>unixepoch()-86400 and coalesce(json_extract(result,'$.changed'),0)>0
        order by ts,id""").fetchall()
    used = sum(max(0, int(row['changed'] or 0)) for row in rows)
    # One verification corresponds to one newly landed file.  Daily ingestion
    # is routinely in the hundreds, so a 50-file window guarantees a growing
    # backlog.  The loop still launches at most ten probes every five minutes;
    # this daily ceiling is a safety cap, not a burst size.
    limit = max(0, int(os.environ.get('EMBYTG_AUTO_REPAIR_LIMIT', '300')))
    remaining = max(0, limit - used)
    next_release = int(rows[0]['ts']) + 86400 if not remaining and rows else None
    return dict(limit=limit, used=min(limit, max(0, used)), remaining=remaining,
                next_release=next_release, window_hours=24)


def candidates(database):
    items = {}

    def add(title, cause, operation, details, link, block=''):
        raw = json.dumps([operation, details], sort_keys=True)
        target = hashlib.sha256(raw.encode()).hexdigest()
        items[target] = dict(target=target, title=title, cause=cause, operation=operation,
                             details=details, link=link, block=block)

    with closing(health.reader(database)) as source:
        failures = catalog_v2.followup(source, int(time.time()))[0]
        claimed = {identity(row[0]) for row in source.execute(
            'select key from job_claim where ts+ttl>unixepoch()')}
    delays = gha_state.episode_blocked_index()
    for item in failures:
        if item.get('reconciled'):
            continue
        if (item['state'] or {}).get('action') == 'checked':
            continue
        ident, season, episode = (item[key] for key in ('tmdb', 'season', 'ep'))
        title = f"{item['title'] or ident} S{season}E{episode}"
        lane = 'upgrade' if item.get('upgradeKey') else 'fill'
        key = item.get(lane + 'Key')
        rule = item.get(lane) or {}
        block = ''
        if not key:
            block = '已有资源，请核对版本' if item['copies'] else '等待系统确认来源或播出日期'
        elif lane == 'upgrade' and item['copies'] != 1:
            block = '已有多个版本，请核对画质' if item['copies'] else '缺少升级前的版本'
        elif lane == 'upgrade' and (not item['synced'] or item['category'] == '媒体库同步'):
            block = '请先核对索引，避免重复上传'
        elif item.get('paused'):
            block = '整剧已暂停'
        elif rule.get('action') in ('priority', 'fill'):
            block = '调度规则已生效'
        elif (ident, season, episode) in claimed:
            block = '执行器已领取'
        elif episode in delays.get((ident, season), {}):
            block = '本集仍在冷却'
        elif (item['state'] or {}).get('action') == 'working':
            block = '正在处理'
        add(title, item['category'], lane if key else 'manual', dict(
            key=key, failure=item['target'], revision=rule.get('revision', 0)),
            '#upload?result=fail', block)
    for entry in tasks.unresolved(database):
        run = entry['run']
        target = tasks.pending(database, run, tasks.events(run))
        if target:
            with closing(health.reader(database)) as source:
                version = source.execute(
                    'select token(rel,size,landed_at) from resource_state where rel=?',
                    (target[0],)).fetchone()
            if version:
                add(entry['name'], '登记后缺索引', 'rescan', dict(
                    run=run, revision=target[1], rel=target[0], token=version[0]), '#upload')
    review_states = catalog_controls.snapshot('review')[0]
    for item in _health_issues(database):
        name = Path(item['rel']).name
        key = dict(token=item['target'], rel=item['rel'])
        if item['state'] in (1, 2):
            add(name, '读回失败' if item['state'] == 2 else '尚未读回',
                'verify', key, '#health')
        elif item['difference'] == 3:
            continue
        elif not item['tmdb'] and not IDN.is_no_tmdb(item.get('note')):
            with closing(health.reader(database)) as source:
                row = source.execute(
                    'select kind,lib,rel,size,landed_at,note from resource_state where rel=?',
                    (item['rel'],)).fetchone()
            if row and IDN.is_no_tmdb(row['note']):
                continue
            state = review_states.get(catalog_v2.identity_key(row), {}) if row else {}
            if state.get('action') != 'ignore':
                # A path scan can repair the Emby index; it cannot assign a
                # TMDB identity. Keep the actual mismatch in health reporting,
                # and omit it from the automatic scan queue to avoid claiming
                # that an unsupported identity repair will happen.
                continue
        elif item['difference'] == 1:
            add(name, '缺少 Emby 索引', 'scan', key, '#health')
        elif not item['synced'] or item['difference'] or item['incomplete']:
            add(name, '索引或媒体信息异常', 'manual', key, '#health',
                '请核对资源健康记录')
    return dict(sorted(items.items(), key=lambda entry: (
        bool(entry[1]['block']), priority(entry[1]))))


def priority(item):
    if item['cause'] in ('读回失败', '登记后缺索引', '缺少 Emby 索引') or item['operation'] in ('fill', 'scan'):
        return 1
    if item['operation'] == 'verify' or item['cause'] in (
            '缺少 TMDB 编号', '入库登记', '媒体库同步'):
        return 2
    return 3


def check(source, row):
    details = json.loads(row['evidence'])
    if row['operation'] == 'scan':
        found = source.execute(
            'select emby_at from resource_state where rel=? and token(rel,size,landed_at)=?',
            (details['rel'], details['token'])).fetchone()
        return '已同步' if found and found[0] else '待同步'
    if row['operation'] == 'rescan':
        found = source.execute(
            'select emby_at from resource_state where rel=? and token(rel,size,landed_at)=?',
            (details['rel'], details['token'])).fetchone()
        if not found:
            return '文件版本已变化，请核对'
        return '已同步' if found[0] else '待同步'
    ident, season, episode = map(int, details['key'].split(':'))
    synced = source.execute(
        '''select rel from resource_state where tmdb=? and kind='episode'
        and emby_at>0 and landed_at>?''', (ident, row['started']))
    if any(health.episode_key(rel) == f'S{season}E{episode}' for rel, in synced):
        return '已有新版本同步'
    return '调度已提交，待复核' if time.time() - row['started'] < 86400 else '未确认入库，请检查调度'


def report(database, params):
    items = candidates(database)
    with store(database) as journal:
        automatic = _automatic_budget(journal)
        last = journal.execute('select * from repairs order by id desc limit 30').fetchall()
        for row in journal.execute(
                'select distinct target from repairs where updated>unixepoch()-300'):
            if row['target'] in items and not items[row['target']]['block']:
                items[row['target']]['block'] = '刚执行过，5 分钟内不重复提交'
    history = []
    with closing(health.reader(database)) as source:
        for row in last:
            record = dict(row)
            if row['result'] == 'submitted':
                record['result'] = check(source, row)
            elif row['result'] in ('排队中', '执行中', '等待重试') and database not in health.ACTIVE:
                record['result'] = '等待自动运维重新接管'
            record.pop('evidence')
            history.append(record)
    return dict(
        items=[dict({key: value for key, value in item.items() if key != 'details'},
                    priority=priority(item)) for item in items.values()],
        history=history, busy=database in health.ACTIVE, automatic=automatic)


def apply_one(database, item):
    operation, details = item['operation'], item['details']
    if operation == 'verify':
        key = details['token']
        files = health.resolve(database, [key])
        passed = health.probe(files[0][1])
        health.resolve(database, [key])
        with catalog_admin.journal(database) as journal:
            journal.execute('insert or replace into probes values(?,unixepoch(),?)',
                            (key, int(passed)))
        return '读回通过' if passed else '读回失败，请检查文件'
    if operation == 'rescan':
        result = tasks.rescan(database, details['run'], details['revision'])
        return 'submitted' if result['ok'] else '补扫未命中或处于去重窗口'
    if operation == 'scan':
        rel = details.get('rel')
        if not isinstance(rel, str) or not rel or Path(rel).is_absolute() or '..' in Path(rel).parts:
            raise LookupError
        with closing(health.reader(database)) as source:
            row = source.execute(
                'select rel,size,landed_at from resource_state where rel=?', (rel,),
            ).fetchone()
        if not row or health.token(*row) != details.get('token'):
            raise LookupError
        import emby_scan
        result = emby_scan.scan_paths(['/mnt/embytg/' + rel], timeout=30)
        return 'submitted' if result.get('Created') or result.get('Refreshed') else '补扫未命中或处于去重窗口'
    if operation not in ('fill', 'upgrade'):
        raise ValueError
    catalog_v2.control_action(database, dict(
        lane=operation, target=details['key'], revision=details['revision'],
        action='fill' if operation == 'fill' else 'priority',
        failure=details['failure'], note='修复中心提交'))
    return 'submitted'


def update(database, number, result, attempts):
    with store(database) as journal:
        journal.execute(
            'update repairs set updated=unixepoch(),result=?,attempts=? where id=?',
            (result, attempts, number))


def run(database, batch, retries):
    try:
        for number, target in batch:
            for attempt in range(1, retries + 2):
                update(database, number, '执行中', attempt)
                try:
                    item = candidates(database).get(target)
                    if not item or item['block']:
                        result = '条件变化，已跳过'
                    else:
                        result = apply_one(database, item)
                except (BlockingIOError, sqlite3.OperationalError):
                    if attempt <= retries:
                        update(database, number, '等待重试', attempt)
                        time.sleep(5 * attempt)
                        continue
                    result = '资源繁忙，已达重试上限'
                except (ValueError, LookupError):
                    result = '记录已变化，已跳过'
                except Exception:
                    result = '执行异常，请复核'
                update(database, number, result, attempt)
                break
    finally:
        with health.LOCK:
            health.ACTIVE.discard(database)


def launch(database, body):
    targets, retries = body.get('ids'), body.get('retries', 1)
    if (body.get('action') != 'repair' or type(retries) != int
            or not 0 <= retries <= 2 or not isinstance(targets, list)
            or not 1 <= len(targets) <= 10
            or not all(isinstance(key, str) for key in targets)
            or len(set(targets)) != len(targets)):
        raise ValueError
    with health.LOCK:
        if database in health.ACTIVE:
            raise LookupError
        items = candidates(database)
        batch = []
        with store(database) as journal:
            journal.execute('begin immediate')
            for target in targets:
                item = items.get(target)
                if not item or item['block'] or journal.execute(
                        'select 1 from repairs where target=? and updated>unixepoch()-300',
                        (target,)).fetchone():
                    raise LookupError
                number = journal.execute('''insert into repairs(
                    target,title,operation,evidence,started,updated,result)
                    values(?,?,?,?,unixepoch(),unixepoch(),'排队中')''',
                    (target, item['title'], item['operation'],
                     json.dumps(item['details']))).lastrowid
                batch.append((number, target))
        health.ACTIVE.add(database)
        try:
            threading.Thread(target=run, args=(database, batch, retries),
                             daemon=True).start()
        except RuntimeError:
            health.ACTIVE.discard(database)
            raise
    return dict(changed=len(batch), submitted=True)


def automatic_once(database):
    now = int(time.time())
    if database in health.ACTIVE:
        return
    with store(database) as journal:
        recent = set()
        retryable = {
            '资源繁忙，已达重试上限', '记录已变化，已跳过',
            '执行异常，请复核', '服务中断，请复核后重试',
        }
        for target, result, updated in journal.execute(
                '''select target,result,updated from repairs
                where updated>unixepoch()-86400'''):
            if result == '读回通过':
                # A later read failure is new evidence and must be eligible
                # for a fresh probe even when the previous probe succeeded.
                continue
            cooldown = 300 if result in retryable else 86400
            if now - int(updated or 0) < cooldown:
                recent.add(target)
        automatic = _automatic_budget(journal)
    eligible = [item for item in candidates(database).values()
                if item['operation'] in ('fill', 'upgrade', 'rescan', 'scan', 'verify')
                and not item['block'] and item['target'] not in recent]
    fills = [item['target'] for item in eligible if item['operation'] == 'fill']
    upgrades = [item['target'] for item in eligible if item['operation'] == 'upgrade']
    if fills:
        targets = fills[:10]
    elif upgrades:
        targets = upgrades[:10]
    else:
        budget = automatic['remaining']
        targets = [item['target'] for item in eligible
                   if item['operation'] in ('rescan', 'scan', 'verify')][:min(10, budget)]
    if targets:
        catalog_admin.execute(database, 'system', 'repairs',
                              dict(action='repair', ids=targets, retries=0), launch)


def automatic_loop(database):
    interval = int(os.environ.get('EMBYTG_AUTO_REPAIR_INTERVAL', '300'))
    while interval > 0:
        try:
            automatic_once(database)
        except (OSError, sqlite3.Error, ValueError, LookupError):
            logging.exception('Automatic resource repair check failed')
        time.sleep(interval)


_legacy_report = report


def _workflow_status(item):
    action = (item.get('state') or {}).get('action')
    block = item.get('block') or ''
    if item.get('cause') == '缺少 TMDB 编号':
        return 'waiting'
    if action == 'working' or block in (
            '执行器已领取', '正在处理', '正在人工处理', '刚执行过，5 分钟内不重复提交'):
        return 'working'
    if not block:
        return 'ready'
    if block.startswith(('调度规则已生效', '本集仍在冷却', '整剧已暂停', '请先核对索引')):
        return 'waiting'
    return 'decision'


def _recommendation(item):
    cause = item.get('cause')
    operation = item.get('operation')
    if cause == '缺少 TMDB 编号':
        return 'TMDB 编号尚未匹配；系统保留缺失记录并持续跟踪匹配状态。'
    if operation == 'fill':
        return '安排缺集，系统会进入补集队列并按来源、预算和节点条件领取。'
    if operation == 'upgrade':
        return '优先升级本集，已有版本保留，出现更高画质候选后再替换。'
    if operation == 'verify':
        return '系统自动读取文件头、中段和尾部；资源繁忙时自动延后重试。'
    if operation == 'rescan':
        return '提交单集补扫，让 Emby 重新发现已经落盘的文件。'
    if operation == 'scan':
        return '自动运维会提交文件路径补扫，让 Emby 重建缺失的媒体索引。'
    if cause in ('画质检查', '媒体库同步'):
        return '已有文件，请先确认是否接受当前版本；需要更高画质时重新打开并升级。'
    if operation == 'manual':
        return '系统持续跟踪资源健康状态；无法安全闭合时交给自动代理。'
    return '自动运维持续跟踪当前状态。'


def report(database, params):
    payload = _legacy_report(database, params)
    output = []
    for item in payload.get('items', []):
        item = dict(item)
        item['status'] = _workflow_status(item)
        item['recommendation'] = _recommendation(item)
        item['evidence'] = {}
        output.append(item)
    payload['items'] = output
    try:
        import catalog_selfheal
        payload['items'] = catalog_selfheal.annotate_repairs(database, output)
    except (ImportError, OSError, sqlite3.Error, TypeError, ValueError):
        pass
    buckets = []
    for item in payload['items']:
        heal_status = (item.get('self_heal') or {}).get('status')
        if heal_status == 'failed':
            buckets.append('decision')
        elif heal_status == 'escalated':
            buckets.append('agent')
        elif item.get('operation') in ('verify', 'scan') and item.get('cause') in (
                '尚未读回', '缺少 Emby 索引'):
            buckets.append('automatic')
        elif heal_status in ('auto_ready', 'observing'):
            buckets.append('waiting')
        elif heal_status == 'repairing':
            buckets.append('working')
        elif (item.get('operation') == 'manual'
              and item.get('cause') == '索引或媒体信息异常'):
            buckets.append('automatic')
        else:
            buckets.append(item.get('status') or _workflow_status(item))
    payload['summary'] = {
        key: buckets.count(key)
        for key in ('decision', 'ready', 'working', 'waiting', 'automatic', 'agent')
    }
    return payload
