"""Scheduler events. Each change affects a single source, episode or lane."""
import contextlib
import copy
import json
import os
import re
import time

if __package__:
    from . import event_core as core
else:
    import event_core as core


def latest(con, scope):
    rows = con.execute('select subject,value from policy_event where value is not null and id in '
                       '(select max(id) from policy_event where scope=? group by subject)', (scope,))
    return {row['subject']: json.loads(row['value']) for row in rows}


def append(con, scope, changes, action):
    now = time.time()
    con.executemany('insert into policy_event(scope,subject,ts,action,value) values(?,?,?,?,?)',
                    ((scope, name, now, action, json.dumps(value, ensure_ascii=False)
                      if value is not None else None) for name, value in changes.items()))


def import_once(con, scope, path, convert):
    if con.execute('select 1 from policy_event where scope=? limit 1', (scope,)).fetchone():
        return 0
    try:
        with open(path, encoding='utf-8') as stream:
            data = json.load(stream)
    except FileNotFoundError:
        return 0
    if not isinstance(data, dict):
        raise ValueError('Invalid scheduler data in %s' % path)
    records = convert(data)
    append(con, scope, records or {'': None}, 'migration')
    return len(records)


def budget_scope(now=None):
    return 'budget/' + time.strftime('%Y-%m-%d', time.localtime(now))


def import_budget(con, path, now=None, use_snapshot_day=False):
    scope = budget_scope(now)
    if use_snapshot_day:
        try:
            with open(path, encoding='utf-8') as stream:
                snapshot = json.load(stream)
        except FileNotFoundError:
            return 0
        if not isinstance(snapshot, dict):
            raise ValueError('Invalid source budget')
        date = snapshot.get('date')
        if date:
            scope = 'budget/' + time.strftime('%Y-%m-%d', time.strptime(date, '%Y-%m-%d'))
        if con.execute('select 1 from policy_event where scope=? limit 1', (scope,)).fetchone():
            return 0
        records = budget_records(snapshot)
        append(con, scope, records, 'migration')
        return len(records)

    def convert(data):
        if data.get('date') and scope != 'budget/' + data['date']:
            return {}
        return budget_records(data)

    return import_once(con, scope, path, convert)


def budget_records(data):
    records = dict(data.get('sources', {}))
    records[''] = {key: value for key, value in data.items() if key not in ('date', 'sources')}
    return records


def import_policies(con, directory):
    with core.atomic(con):
        budget = import_budget(con, os.path.join(directory, '.gha_src_budget.json'), use_snapshot_day=True)
        failures = import_once(con, 'failures', os.path.join(directory, '.autoingest_failed.json'), dict)
        episodes = import_once(con, 'episode_failure', os.path.join(directory, '.gha_ep_fail.json'), dict)
        parked = import_once(con, 'new_done', os.path.join(directory, '.gha_new_done.json'), dict)
        return dict(budget=budget, failures=failures, episodes=episodes, parked=parked)


EPISODE = re.compile(r'^tv\|id:(\d+)\|\(\s*(\d+)\s*,\s*(\d+)\s*\)(?:\||$)')
FILL = re.compile(r'^fill-ep:(\d+):S(\d+):E(\d+)(?:\||$)')


def episode_identity(key):
    match = EPISODE.match(key) or FILL.match(key)
    return tuple(map(int, match.groups())) if match else None


def blocked_episodes(con, now):
    blocked = set()
    for key, record in latest(con, 'episode_failure').items():
        identity = episode_identity(key)
        if identity and float(record.get('next_check') or 0) > now:
            blocked.add(identity)
    return blocked


@contextlib.contextmanager
def edit(con, scope, action):
    with core.atomic(con):
        before = latest(con, scope)
        after = copy.deepcopy(before)
        yield after
        changes = {name: after.get(name) for name in before.keys() | after.keys()
                   if before.get(name) != after.get(name)}
        append(con, scope, changes, action)


@contextlib.contextmanager
def budget(defaults, action):
    now = time.time()
    with core.database() as con, core.atomic(con):
        import_budget(con, os.path.join(core.PIPE, '.gha_src_budget.json'), now)
        with edit(con, budget_scope(now), action) as sources:
            meta = sources.pop('', {})
            settings = dict(rr=meta.get('rr', 0), limits={**defaults, **meta.get('limits', {})},
                            sources=sources)
            yield settings
            sources[''] = dict(rr=settings['rr'], limits=meta.get('limits', {}))


def failures():
    with core.database() as con, core.atomic(con):
        import_once(con, 'failures', os.path.join(core.PIPE, '.autoingest_failed.json'), dict)
        return latest(con, 'failures')


def update_failures(changes):
    with core.database() as con, core.atomic(con):
        append(con, 'failures', changes, 'cooldown')
