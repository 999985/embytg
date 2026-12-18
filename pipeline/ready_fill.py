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
from contextlib import contextmanager

PIPE = Path('/opt/embytg/pipeline')
ROOT = Path('/opt/embytg-runner')


@contextmanager
def hold_reservation(run, worker):
    import gha_state
    key = None
    claim_path = None
    try:
        with sqlite3.connect(PIPE / 'tg.db', timeout=10) as db:
            db.row_factory = sqlite3.Row
            claim_path, claim = gha_state.find_claim(run)
            if not claim or claim.get('worker') != worker:
                raise RuntimeError('reservation_missing')
            key = gha_state.item_key(claim)
            yield claim
    finally:
        if key:
            with sqlite3.connect(PIPE / 'tg.db', timeout=10) as db:
                db.execute('begin immediate')
                gha_state.release_item(key, worker)
                if claim_path and os.path.exists(claim_path):
                    current_path, current = gha_state.find_claim(run)
                    if current_path == claim_path and current.get('worker') == worker:
                        gha_state.release_claim(current_path)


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


def prepare(number):
    remote = number > 2
    base = Path(f'{ROOT}-{number}') if remote else ROOT
    keep = base / '_keep'
    keep.mkdir(exist_ok=True)
    ready_files = [entry for entry in keep.iterdir() if entry.is_file()]
    if ready_files:
        return 'stocked'
    speed_line = subprocess.check_output(
        [base/'venv/bin/python', base/'slow_slot.py', str(number)],
        text=True, stderr=subprocess.DEVNULL, timeout=30).strip().splitlines()[-1]
    if speed_line.startswith('skip'):
        return 'slow_slot'
    cap = min(float(speed_line.split()[1]), 8.0) if speed_line.startswith('go ') else 8.0
    if shutil.disk_usage(base).free < 15*2**30 + cap*2**30:
        return 'disk'
    if os.getenv('TG_BUDGET_GATE','1') != '0':
        budget = json.loads(subprocess.check_output([base/'venv/bin/python',base/'budget_gate.py','--lane','fill'],timeout=45))
        if not budget.get('ok') or float(budget.get('claim_cap_gb') or 0) <= 0:
            return 'budget'
    run = f'ready-{number}-{secrets.token_hex(8)}'
    command = ['env', 'EMBYTG_EXTERNAL=1', f'EMBYTG_WORKER={run}',
               f'EMBYTG_RUN_SLOT={number}', f'EMBYTG_SWEEP_OWNER={run}',
               'EMBYTG_IGNORE_HEALTH=1', 'EMBYTG_SKIP_HIGHER=fill,upgrade,upgrade2',
               'python3', 'gha_next3.py', '--run-id', run, '--lane', 'fill',
               '--lock-wait', '2', '--max-attempts', '120', '--claim-ttl', '3600',
               '--max-size-gb', f'{cap:.3f}']
    payload = {}
    try:
        payload = json.loads(control(command, remote).splitlines()[-1])
        if not payload.get('job'):
            return payload.get('reason', 'empty')
        worker = payload['job'].get('worker')
        with hold_reservation(run, worker) as claimed:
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
                return 'ready'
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
                with (ROOT / 'run-ready.lock').open('a') as lock:
                    fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
                    result = prepare(options.slot)
            except BlockingIOError:
                time.sleep(10)
                continue
            except Exception as error:
                result = 'error:'+str(error)[:160]
            print(time.strftime('%F %T'), options.slot, result, flush=True)
            time.sleep(30 if result == 'ready' else 120)
