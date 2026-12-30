import argparse
import fcntl
import json
import os
import re
import secrets
import shutil
import sqlite3
import subprocess
import sys
import tempfile
import time
from pathlib import Path

PIPE = Path('/opt/embytg/pipeline')
ROOT = Path('/opt/embytg-runner')

# Old retry files remain usable by an explicitly matching upload, but must not
# keep the warm prefetch buffer permanently full.
READY_STALE_SEC = max(3600, int(os.environ.get('READY_PREFETCH_STALE_H', '12')) * 3600)
CONSUMED_LEDGER = ROOT / 'logs' / 'keep_consumed.tsv'

def consumed_keep_keys():
    keys = set()
    try:
        with CONSUMED_LEDGER.open(encoding='utf-8') as stream:
            fcntl.flock(stream.fileno(), fcntl.LOCK_SH)
            for line in stream:
                fields = line.rstrip('\n').split('\t', 2)
                if len(fields) == 3:
                    try:
                        keys.add((fields[2], int(fields[1])))
                    except ValueError:
                        pass
            fcntl.flock(stream.fileno(), fcntl.LOCK_UN)
    except OSError:
        pass
    return keys

def fresh_keep_files(keep):
    now = time.time()
    consumed = consumed_keep_keys()
    result = []
    for entry in keep.iterdir():
        if not entry.is_file() or entry.name.startswith('.'):
            continue
        try:
            stat = entry.stat()
            if now - stat.st_mtime <= READY_STALE_SEC and (entry.name, stat.st_size) not in consumed:
                result.append(entry)
        except OSError:
            continue
    return result


def release(run):
    import gha_state
    if not re.fullmatch(r'ready-[1-7]-[a-f0-9]{16}', run):
        raise ValueError('invalid reservation')
    # Release the platform lifecycle before removing the legacy claim.  Without
    # this, a prefetch run left task.state=claimed/task_run unreleased; a normal
    # uploader then reclaimed the same _keep file and failed at
    # platform_ops.report(..., downloading) with "Inactive run".
    sys.path.insert(0, str(PIPE))
    import event_core as EC
    import workflow
    with sqlite3.connect(PIPE / 'tg.db', timeout=10) as db:
        db.row_factory = sqlite3.Row
        db.execute('begin immediate')
        path, job = gha_state.find_claim(run)
        row = db.execute('select task_key,released_at,lane from task_run where run_id=?', (run,)).fetchone()
        task = EC.get_task(db, row['task_key']) if row and row['lane'] == 'fill' else None
        claim_matches = bool(path and job.get('worker') == run and job.get('lane') == 'fill')
        task_matches = bool(task and task.get('run_id') == run and task.get('worker') == run)
        if claim_matches or task_matches:
            if task_matches:
                if row and row['released_at'] is None and task['state'] in ('claimed', 'downloading'):
                    workflow.transition(db, run, 'cancelled', 'ready_fill',
                                        reason='prefetch_finished_release_claim')
                    EC.requeue(db, row['task_key'], actor='ready_fill',
                               reason='prefetch_finished_release_claim')
                elif task['state'] == 'failed':
                    EC.requeue(db, row['task_key'], actor='ready_fill',
                               reason='prefetch_failed_reservation_release')
                elif row and row['released_at'] is None and task['state'] in ('uploaded', 'indexed'):
                    workflow.release(db, run)
            if claim_matches:
                gha_state.release_claim(path)
        db.execute('delete from job_claim where worker=? and run_id=?', (run, run))


def control(args, remote):
    if remote:
        import shlex
        command = ['ssh', '-o', 'BatchMode=yes', '-o', 'ConnectTimeout=10',
                   '-i', os.environ['ORACLE_KEY'], '-p', os.environ['ORACLE_PORT'],
                   os.environ['ORACLE_USER']+'@'+os.environ['ORACLE_HOST'],
                   'cd /opt/embytg/pipeline && '+shlex.join(args)]
    else:
        command = args
    result = subprocess.run(command, cwd=None if remote else PIPE,
                            capture_output=True, timeout=1400)
    if result.returncode:
        detail = (result.stderr or result.stdout or b'').decode('utf-8', 'replace')
        raise RuntimeError('control rc=%d: %s' % (result.returncode, detail[-600:]))
    return result.stdout


def last_json(raw):
    result = {}
    for line in raw.decode('utf-8', 'replace').splitlines():
        try:
            value = json.loads(line)
        except ValueError:
            continue
        if isinstance(value, dict):
            result = value
    return result


def write_prefetch_state(base, slot, **changes):
    path = base / '_prefetch_state.json'
    try:
        state = json.loads(path.read_text(encoding='utf-8'))
        if not isinstance(state, dict):
            state = {}
    except (OSError, ValueError):
        state = {}
    current = state.setdefault('slots', {}).setdefault(str(slot), {})
    # State is an operational snapshot, so every write must reconcile the
    # actual warm files. A no_candidate result must not keep old ready_files
    # or selected_candidate values that no longer exist in _keep.
    keep = base / '_keep'
    actual_files = []
    try:
        ready_entries = fresh_keep_files(keep)
        if int(slot) == 2:
            # Keep the status snapshot aligned with the actual slot2 prefetch
            # ceiling (0.174 GB). Otherwise a valid 166–173 MB warm file is
            # hidden from heartbeat/monitoring even though the runner can use it.
            ready_entries = [entry for entry in ready_entries if entry.stat().st_size <= 174_000_000]
        actual_files = [entry.name for entry in ready_entries]
    except OSError:
        actual_files = []
    current.update(changes)
    current['ready_files'] = actual_files
    if changes.get('status') in ('stocked', 'ready'):
        for key in ('skip_reason', 'skip_detail', 'attempts', 'hold_stage', 'sessions'):
            current.pop(key, None)
    elif changes.get('status') in ('no_candidate', 'skipped', 'download_failed', 'verification_failed', 'playback_hold'):
        for key in ('selected_candidate', 'estimated_size', 'source', 'run_id', 'actual_size', 'actual_quality', 'download_status'):
            current.pop(key, None)
    current['slot'] = int(slot)
    current['updated_at'] = time.strftime('%Y-%m-%dT%H:%M:%SZ', time.gmtime())
    tmp = path.with_suffix('.json.tmp')
    tmp.write_text(json.dumps(state, ensure_ascii=False, indent=1), encoding='utf-8')
    os.replace(tmp, path)


def playback_gate():
    """Return (allowed, payload) using the same gate as normal upload runners.

    Prefetch is optional work.  An Emby API failure therefore keeps the old
    fail-open behavior, while a fresh unpaused session stops new prefetch
    claims and records the hold for the next retry.
    """
    gate = PIPE / 'playback_upload_gate.py'
    if not gate.is_file():
        return True, {}
    try:
        result = subprocess.run(
            [sys.executable, str(gate), '--json'],
            capture_output=True, text=True, timeout=10)
        payload = {}
        for line in reversed((result.stdout or '').splitlines()):
            try:
                value = json.loads(line)
            except (TypeError, ValueError):
                continue
            if isinstance(value, dict):
                payload = value
                break
        if result.returncode == 75:
            return False, payload
    except (OSError, subprocess.SubprocessError, ValueError):
        pass
    return True, payload if 'payload' in locals() else {}


def playback_hold(base, number, stage, payload):
    write_prefetch_state(
        base, number, status='playback_hold', skip_reason='playback_active',
        hold_stage=stage, sessions=payload.get('sessions') or [])
    return 'playback_hold'


def slot_runner_busy(number):
    """Normal upload runner owns the slot lock; optional prefetch must yield."""
    try:
        import fcntl
        lock = Path('/run/lock') / ('embytg-runner-slot%d.lock' % int(number))
        lock.parent.mkdir(parents=True, exist_ok=True)
        with lock.open('a+') as stream:
            try:
                fcntl.flock(stream.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                return True
            finally:
                try:
                    fcntl.flock(stream.fileno(), fcntl.LOCK_UN)
                except OSError:
                    pass
    except (OSError, TypeError, ValueError):
        # A missing lock or an unavailable probe must not stop optional prefetch.
        return False
    return False


def prepare(number):
    configured_base = os.environ.get('EMBYTG_RUNNER_BASE')
    base = Path(configured_base) if configured_base else (Path(f'{ROOT}-{number}') if number > 2 else ROOT)
    # PC has the data plane locally but no control-plane gha_next3 checkout.
    # In that mode claim/release stays on Oracle while gha_download runs on PC.
    remote = base != ROOT or os.environ.get('EMBYTG_PREFETCH_CONTROL_REMOTE') == '1'
    keep = base / '_keep'
    keep.mkdir(exist_ok=True)
    # Prefetch is optional work. A normal uploader (or its background finish)
    # owns the slot lock and always gets the fill selector first.
    if int(number) == 2 and slot_runner_busy(number):
        print('prefetch slot=2 runner_busy; yield to upload lane', flush=True)
        return 'runner_busy'
    # Keep a small warm buffer per upload slot.  A single prefetched file is
    # easily mismatched with the next queue decision, leaving the slot to
    # claim another episode and wait on the source again.  Refill immediately
    # after one file is consumed so ordinary claims can choose a local file.
    target = max(1, int(os.environ.get('READY_PREFETCH_TARGET', '3')))
    ready_files = fresh_keep_files(keep)
    # The measured slow Oracle slot can only finish sub-150MB jobs.  Large
    # retry caches remain available to exact upload retries, but must not make
    # its prefetch buffer look full and prevent finding a small executable job.
    if number == 2:
        try:
            # Keep prefetch aligned with the slot2 runner's 0.88 budget margin
            # (~174MB at the current 0.033MB/s sample). This still excludes
            # the known 480MB+ _keep files while allowing proven 165-170MB jobs.
            small_max = int(float(os.environ.get('READY_PREFETCH_SLOT2_MAX_MB', '174')) * 1000000)
        except (TypeError, ValueError):
            small_max = 174_000_000
        ready_files = [entry for entry in ready_files
                       if entry.stat().st_size <= small_max]
    if len(ready_files) >= target:
        write_prefetch_state(base, number, status='stocked', ready_files=[entry.name for entry in ready_files], target_slot=number, download_status='idle', verification_status='present')
        return f'stocked_{len(ready_files)}/{target}'
    allowed, gate_payload = playback_gate()
    if not allowed:
        return playback_hold(base, number, 'before_candidate', gate_payload)
    try:
        speed_line = subprocess.check_output(
            [base/'venv/bin/python', base/'slow_slot.py', str(number)],
            text=True, stderr=subprocess.DEVNULL, timeout=30).strip().splitlines()[-1]
        if speed_line.startswith('skip'):
            # Slot2 is intentionally slow but can still make progress on very
            # small episodes. Keep a bounded prefetch path for it instead of
            # letting the skip gate leave the warm buffer permanently empty.
            if number == 2:
                cap = 0.174
            else:
                return 'slow_slot'
        else:
            cap = min(float(speed_line.split()[1]), 8.0) if speed_line.startswith('go ') else 8.0
    except (OSError, subprocess.SubprocessError, ValueError, IndexError):
        # PC has no cloud slow-slot probe; its own home egress is governed by
        # the download timeout and local disk guard below.
        cap = min(float(os.environ.get('READY_PREFETCH_CAP_GB', '2.0')), 8.0)
    if shutil.disk_usage(base).free < 15*2**30 + cap*2**30:
        write_prefetch_state(base, number, status='skipped', skip_reason='disk', upload_cap_gb=cap)
        return 'disk'
    # node2 has no local control-plane database; its egress is governed by
    # the node runner policy, so never block prefetch on a missing tg.db.
    if not remote and os.getenv('TG_BUDGET_GATE','1') != '0':
        budget = last_json(subprocess.check_output(
            [base/'venv/bin/python', base/'budget_gate.py', '--lane', 'fill'],
            timeout=45,
        ))
        if not budget.get('ok') or float(budget.get('claim_cap_gb') or 0) <= 0:
            write_prefetch_state(base, number, status='skipped', skip_reason='budget', upload_cap_gb=cap)
            return 'budget'
    run = f'ready-{number}-{secrets.token_hex(8)}'
    command = ['env', 'EMBYTG_EXTERNAL=1', f'EMBYTG_WORKER={run}',
               f'EMBYTG_RUN_SLOT={number}', f'EMBYTG_SWEEP_OWNER={run}',
               *(['GHA_SWEEP_MAX_ATTEMPTS=120', 'EMBYTG_MIN_VIABLE_JOB_GB=0.05']
                 if number == 2 else []),
               'EMBYTG_IGNORE_HEALTH=1', 'EMBYTG_SKIP_HIGHER=fill,upgrade,upgrade2',
               'python3', 'gha_next3.py', '--run-id', run, '--lane', 'fill',
               # A normal runner may hold the fill scan lock while it is
               # choosing or releasing a claim.  Waiting here keeps the
               # prefetch pipeline alive; returning `busy` after two seconds
               # left every slot with a single stale _keep file.
               # Local prefetch must never queue behind the normal upload
               # lane for 15 minutes; a race is retried on the next short tick.
               '--lock-wait', '30',
               '--max-attempts', ('120' if number == 2 else '120'),
               '--claim-ttl', '3600', '--max-size-gb', f'{cap:.3f}']
    # Recheck immediately before the optional prefetch claim.  This closes the
    # usual race where playback starts during the slow-slot or budget checks.
    allowed, gate_payload = playback_gate()
    if not allowed:
        return playback_hold(base, number, 'before_claim', gate_payload)
    # Recheck after slow-slot and budget probes. A normal runner can start
    # during those probes; never let the optional prefetch claim the fill lock
    # after the upload lane has become active.
    if int(number) == 2 and slot_runner_busy(number):
        print('prefetch slot=2 runner_busy_before_claim; yield to upload lane', flush=True)
        return 'runner_busy'
    payload = {}
    try:
        payload = last_json(control(command, remote))
        if not payload.get('job'):
            reason = payload.get('reason', 'empty')
            # Keep the control-plane decision visible.  A prefetcher can be
            # healthy while a sweep returns scan_pending/source_budget, but
            # the old loop only printed the short reason and gave no attempt
            # or skip histogram, making an apparently idle cache impossible
            # to diagnose.
            detail = payload.get('detail') or payload.get('skip_reasons') or ''
            print('prefetch slot=%d reason=%s attempts=%s detail=%s' %
                  (number, reason, payload.get('attempts', '—'), detail), flush=True)
            write_prefetch_state(base, number, status='no_candidate', candidate_set=payload.get('candidates') or [], skip_reason=reason, skip_detail=detail, attempts=payload.get('attempts'), upload_cap_gb=cap, verification_status='pending')
            return reason
        # The claim scan can take long enough for playback to begin after the
        # pre-claim check.  Release this optional claim without downloading if
        # that happens.
        allowed, gate_payload = playback_gate()
        if not allowed:
            return playback_hold(base, number, 'after_claim', gate_payload)
        worker = payload['job'].get('worker')
        job = payload['job']
        name = job.get('name') or ''
        write_prefetch_state(base, number, status='claimed', candidate_set=payload.get('candidates') or [name], selected_candidate=name, estimated_size=int(job.get('size') or 0), source=job.get('source_label') or '', target_slot=number, upload_cap_gb=cap, download_status='pending', verification_status='pending', run_id=run)
        if not name or Path(name).name != name or int(job.get('size') or 0) <= 0:
            return 'invalid'
        if any(entry.name == name for entry in keep.iterdir() if entry.is_file()):
            return 'already_stocked'
        allowed, gate_payload = playback_gate()
        if not allowed:
            return playback_hold(base, number, 'before_download', gate_payload)
        with tempfile.TemporaryDirectory(dir=base, prefix='.ready-') as directory:
            folder = Path(directory)
            spec = folder / 'job.json'
            spec.write_text(json.dumps(payload))
            env = dict(os.environ, TG_PARTIAL_DIR=str(folder / 'partial'),
                       TG_MANIFEST_DIR=str(folder / 'manifest'))
            result = subprocess.run(
                [base / 'venv/bin/python', base / 'gha_download.py', '--job', spec,
                 '--out-dir', folder, '--resume', '--skip-resume-scan', '--chunk-mib', '128'],
                env=env, timeout=1800, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
            if result.returncode:
                write_prefetch_state(base, number, status='download_failed', download_status=f'rc_{result.returncode}', verification_status='failed')
                return f'download_rc_{result.returncode}'
            actual = json.loads(spec.read_text())['job']
            media = folder / actual['name']
            if not actual.get('actual_quality') or media.stat().st_size != int(job['size']):
                write_prefetch_state(base, number, status='verification_failed', download_status='complete', verification_status='failed', actual_size=media.stat().st_size)
                return 'mismatch'
            os.link(media, keep / actual['name'])
            write_prefetch_state(base, number, status='ready', ready_files=[entry.name for entry in keep.iterdir() if entry.is_file()], download_status='complete', verification_status='passed', actual_size=media.stat().st_size, actual_quality=actual.get('actual_quality'))
            return f'ready_{len(fresh_keep_files(keep))}/{target}'
    finally:
        if payload.get('job'):
            # A session may have started while the complete prefetch was
            # downloading.  The download is allowed to finish, then the claim
            # is released immediately and the hold is recorded for observability.
            allowed, gate_payload = playback_gate()
            if not allowed:
                playback_hold(base, number, 'before_release', gate_payload)
            control(['python3', 'ready_fill.py', '--release', run], remote)


if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('--release')
    parser.add_argument('--slot', type=int, choices=range(1, 8))
    options = parser.parse_args()
    if options.release:
        release(options.release)
    elif options.slot:
        os.umask(0o077)
        while True:
            try:
                base = Path(os.environ.get('EMBYTG_RUNNER_BASE') or
                            (f'{ROOT}-{options.slot}' if options.slot > 2 else ROOT))
                try:
                    base.mkdir(parents=True, exist_ok=True)
                except OSError:
                    pass
                with (base / f'run-ready-{options.slot}.lock').open('a') as lock:
                    fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
                    result = prepare(options.slot)
            except BlockingIOError:
                time.sleep(10)
                continue
            except Exception as error:
                result = 'error:'+str(error)[:160]
            print(time.strftime('%F %T'), options.slot, result, flush=True)
            # Refill a consumed warm file promptly.  Playback holds retry at
            # the same 45-second cadence as the normal upload gate.
            if result == 'playback_hold' or result == 'runner_busy':
                time.sleep(45)
            elif result == 'ready' or result.startswith('ready_') or result.startswith('stocked_'):
                time.sleep(30)
            else:
                time.sleep(120)
