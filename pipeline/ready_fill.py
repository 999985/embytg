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


def prepare(number):
    remote = number > 2
    base = Path(f'{ROOT}-{number}') if remote else ROOT
    keep = base / '_keep'
    keep.mkdir(exist_ok=True)
    cap = {1:1.2, 2:0.45, 3:0.5, 4:0.2, 5:0.45, 6:1.6, 7:0.8}[number]
    if any(entry.is_file() and 0 < entry.stat().st_size <= cap*1e9 for entry in keep.iterdir()):
        return 'stocked'
    if shutil.disk_usage(base).free < 10*2**30 + 2*cap*1e9:
        return 'disk'
    if os.getenv('TG_BUDGET_GATE','1') != '0':
        budget = json.loads(subprocess.check_output([base/'venv/bin/python',base/'budget_gate.py','--lane','fill'],timeout=45))
        if not budget.get('ok') or float(budget.get('claim_cap_gb') or 0) < cap:
            return 'budget'
    run = f'ready-{number}-{secrets.token_hex(8)}'
    command = ['env','EMBYTG_EXTERNAL=1',f'EMBYTG_WORKER={run}',f'EMBYTG_SWEEP_OWNER=ready-{number}',
               'python3','gha_next3.py','--run-id',run,'--lane','fill','--max-size-gb',str(cap),
               '--lock-wait','2','--max-attempts','5','--claim-ttl','3600']
    if os.getenv('GHA_SOURCE_ALLOW'):
        command.extend(['--source-allow',os.environ['GHA_SOURCE_ALLOW']])
    try:
        payload = json.loads(control(command, remote).splitlines()[-1])
        if not payload.get('job'):
            return payload.get('reason','empty')
        job = payload['job']
        name = job['name']
        if job['run_id'] != run or Path(name).name != name or not 0 < job['size'] <= cap*1e9:
            return 'invalid'
        with tempfile.TemporaryDirectory(dir=base, prefix='.ready-') as directory:
            folder = Path(directory)
            spec = folder/'job.json'
            spec.write_text(json.dumps(payload))
            env = dict(os.environ,TG_PARTIAL_DIR=str(folder/'partial'),TG_MANIFEST_DIR=str(folder/'manifest'))
            result = subprocess.run([base/'venv/bin/python',base/'gha_download.py','--job',spec,'--out-dir',folder],
                                    env=env,timeout=900,stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL)
            if result.returncode:
                return f'download_rc_{result.returncode}'
            actual = json.loads(spec.read_text())['job']
            media = folder/name
            if actual['name'] != name or not actual.get('actual_quality') or media.stat().st_size != job['size']:
                return 'mismatch'
            os.link(media, keep/name)
            return 'ready'
    finally:
        control(['python3','ready_fill.py','--release',run], remote)


if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('--release')
    parser.add_argument('--slot',type=int,choices=range(1,8))
    options = parser.parse_args()
    if options.release:
        release(options.release)
    elif options.slot:
        os.umask(0o077)
        with (ROOT/'run-ready.lock').open('a') as lock:
            fcntl.flock(lock,fcntl.LOCK_EX | fcntl.LOCK_NB)
            print(time.strftime('%F %T'), options.slot, prepare(options.slot))
