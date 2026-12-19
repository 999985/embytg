"""Per-series ownership and drain barriers for scheduler cutovers."""
import time

if __package__:
    from . import event_core as core, scheduler_store
else:
    import event_core as core
    import scheduler_store


def shared_claims(con):
    return bool(con.execute("select 1 from sqlite_master where type='table' and name='job_claim'").fetchone())


def install_guard(con):
    with core.atomic(con):
        columns = {row[1] for row in con.execute('pragma table_info(job_claim)')}
        if not {'key', 'ts', 'ttl', 'worker', 'run_id'} <= columns:
            raise ValueError('Expected production job_claim schema in control database')
        for action in ('insert', 'update of key,worker,run_id'):
            name = 'platform_legacy_' + action.split()[0]
            con.execute(f'''create trigger if not exists {name} before {action} on job_claim
                when exists(select 1 from release_event as current
                    where current.id=(select max(id) from release_event where tmdb=current.tmdb)
                    and current.owner!='legacy' and (
                    case when new.key glob 'tv|id:[0-9]*|*' then cast(substr(new.key,7) as integer)
                         when new.key glob 'fill-ep:[0-9]*:*' then cast(substr(new.key,9) as integer)
                         else current.tmdb end = current.tmdb))
                begin select raise(ignore); end''')


def check_guard(con, tmdb, now):
    names = ('platform_legacy_insert', 'platform_legacy_update')
    if con.execute("select count(*) from sqlite_master where type='trigger' and tbl_name='job_claim' "
                   'and name in (?,?)', names).fetchone()[0] != 2:
        raise core.BadTransition('Shared claim guard is not installed')
    for row in con.execute('select key from job_claim where ts+ttl>=? or ts is null or ttl is null', (now,)):
        identity = scheduler_store.episode_identity(row[0] or '')
        if not identity or identity[0] == int(tmdb):
            raise core.BadTransition('Drain legacy claims before switching')


def owner(con, tmdb):
    entry = con.execute('select owner from release_event where tmdb=? order by id desc limit 1', (tmdb,)).fetchone()
    return entry[0] if entry else None


def require(con, tmdb, scheduler, now=None):
    active = owner(con, tmdb)
    if scheduler == 'platform' and shared_claims(con):
        if active != 'platform':
            raise core.BadTransition('Shared database defaults to legacy scheduling')
        check_guard(con, tmdb, time.time() if now is None else now)
    if active and active != scheduler:
        raise core.BadTransition('Series belongs to ' + active)


def switch(con, tmdb, expected, target, reason, now, actor='admin'):
    if target not in ('legacy', 'paused', 'platform') or not reason.strip():
        raise ValueError('Specify scheduler and reason')
    with core.atomic(con):
        current = owner(con, tmdb)
        if current != expected:
            raise core.BadTransition('Series ownership changed')
        if current == target:
            return False
        if shared_claims(con):
            install_guard(con)
        if target != 'paused':
            if current != 'paused':
                raise core.BadTransition('Pause new claims before switching')
            if shared_claims(con):
                check_guard(con, tmdb, now)
            if con.execute("select 1 from task where tmdb=? and state not in "
                           "('closed','discovered','failed','cancelled')", (tmdb,)).fetchone():
                raise core.BadTransition('Drain open tasks before switching')
            if con.execute('select 1 from outbox join operation using(operation_id) join task using(task_key) '
                           'where tmdb=? and completed_at is null', (tmdb,)).fetchone():
                raise core.BadTransition('Pending external operations')
        con.execute('insert into release_event(tmdb,owner,ts,actor,reason) values(?,?,?,?,?)',
                    (tmdb, target, now, actor, reason))
        return True
