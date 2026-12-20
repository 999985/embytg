import argparse
import fcntl
import json
import os
import re
import secrets
import shutil
import sqlite3
import subprocess
import tempfile
import time
from pathlib import Path

PIPE = Path('/opt/embytg/pipeline')
ROOT = Path('/opt/embytg-runner')


def release(run):
    import gha_state
    if not re.fullmatch(r'ready-[1-7]-[a-f0-9]{16}', run):
        raise ValueError('invalid reservation')
    with sqlite3.connect(PIPE / 'tg.db', timeout=10) as db:
        db.execute('begin immediate')
        path, job = gha_state.find_claim(run)
        if path and job.get('worker') == run and job.get('lane') == 'fill':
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
    return subprocess.check_output(command, cwd=None if remote else PIPE,
                                   stderr=subprocess.DEVNULL, timeout=1400)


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


def prepare(number):
    configured_base = os.environ.get('EMBYTG_RUNNER_BASE')
    base = Path(configured_base) if configured_base else (Path(f'{ROOT}-{number}') if number > 2 else ROOT)
    remote = base != ROOT
    keep = base / '_keep'
    keep.mkdir(exist_ok=True)
    # Keep a small warm buffer per upload slot.  A single prefetched file is
    # easily mismatched with the next queue decision, leaving the slot to
    # claim another episode and wait on the source again.  Refill immediately
    # after one file is consumed so ordinary claims can choose a local file.
    target = max(1, int(os.environ.get('READY_PREFETCH_TARGET', '1')))
    ready_files = [entry for entry in keep.iterdir() if entry.is_file()]
    if len(ready_files) >= target:
        return f'stocked_{len(ready_files)}/{target}'
    # slot2 is intentionally allowed to carry very small files.
    _speed_env = dict(os.environ)
    if int(number) == 2:
        _speed_env['EMBYTG_MIN_VIABLE_JOB_GB'] = '0.05'
    speed_line = subprocess.check_output(
        [base/'venv/bin/python', base/'slow_slot.py', str(number)],
        env=_speed_env, text=True, stderr=subprocess.DEVNULL, timeout=30).strip().splitlines()[-1]
    if speed_line.startswith('skip'):
        return 'slow_slot'
    cap = min(float(speed_line.split()[1]), 8.0) if speed_line.startswith('go ') else 8.0
    # Keep one next-file buffer without the old fixed 15GiB gate.
    # The runner reserves EMBYTG_DISK_RESERVE_GB; add current job budget
    # and a 512MiB margin so prefetch can work on the 30GiB Oracle disk.
    try:
        reserve_gb = max(1.0, float(os.environ.get('EMBYTG_DISK_RESERVE_GB', '3')))
    except (TypeError, ValueError):
        reserve_gb = 3.0
    margin_gb = float(os.environ.get('READY_PREFETCH_MARGIN_GB', '0.5'))
    if shutil.disk_usage(base).free < (reserve_gb + cap + margin_gb) * 2**30:
        return 'disk'
    # node2 has no local control-plane database; its egress is governed by
    # the node runner policy, so never block prefetch on a missing tg.db.
    if not remote and os.getenv('TG_BUDGET_GATE','1') != '0':
        budget = last_json(subprocess.check_output(
            [base/'venv/bin/python', base/'budget_gate.py', '--lane', 'fill'],
            timeout=45,
        ))
        if not budget.get('ok') or float(budget.get('claim_cap_gb') or 0) <= 0:
            return 'budget'
    run = f'ready-{number}-{secrets.token_hex(8)}'
    command = ['env', 'EMBYTG_EXTERNAL=1', f'EMBYTG_WORKER={run}',
               f'EMBYTG_RUN_SLOT={number}', f'EMBYTG_SWEEP_OWNER={run}',
               'EMBYTG_IGNORE_HEALTH=1', 'EMBYTG_SKIP_HIGHER=fill,upgrade,upgrade2',
               'python3', 'gha_next3.py', '--run-id', run, '--lane', 'fill',
               # A normal runner may hold the fill scan lock while it is
               # choosing or releasing a claim.  Waiting here keeps the
               # prefetch pipeline alive; returning `busy` after two seconds
               # left every slot with a single stale _keep file.
               '--lock-wait', '900', '--max-attempts', '120', '--claim-ttl', '3600',
               '--max-size-gb', f'{cap:.3f}']
    payload = {}
    try:
        payload = last_json(control(command, remote))
        if not payload.get('job'):
            return payload.get('reason', 'empty')
        worker = payload['job'].get('worker')
        job = payload['job']
        name = job.get('name') or ''
        if not name or Path(name).name != name or int(job.get('size') or 0) <= 0:
            return 'invalid'
        if any(entry.name == name for entry in keep.iterdir()):
            return 'already_stocked'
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
                return f'download_rc_{result.returncode}'
            actual = json.loads(spec.read_text())['job']
            media = folder / actual['name']
            if not actual.get('actual_quality') or media.stat().st_size != int(job['size']):
                return 'mismatch'
            os.link(media, keep / actual['name'])
            return f'ready_{len([entry for entry in keep.iterdir() if entry.is_file()])}/{target}'
    finally:
        if payload.get('job'):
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
            time.sleep(30 if result == 'ready' else 120)
