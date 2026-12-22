#!/usr/bin/env python3
"""Publish the PC bot's idle/online heartbeat to the EmbyTG control plane."""
import os
import json
import re
import shlex
import subprocess
import time
from pathlib import Path


ENV_FILE = Path('/opt/embytg-runner/runner.env')
LOOP_LOG = Path('/opt/embytg-runner/logs/pc_new_loop.log')
READY_STALE_SEC = max(3600, int(os.environ.get('READY_PREFETCH_STALE_H', '12')) * 3600)


def _fresh_keep_count():
    now = time.time()
    try:
        return sum(1 for entry in Path('/opt/embytg-runner/_keep').iterdir()
                   if entry.is_file() and now - entry.stat().st_mtime <= READY_STALE_SEC)
    except OSError:
        return 0


def prefetch_reason():
    """Return a phase for the PC ready-fill cache when it is active."""
    try:
        ps = subprocess.run(['ps', '-eo', 'args'], capture_output=True,
                            text=True, timeout=5).stdout
        active = 'ready_fill.py --slot 5' in ps
    except (OSError, subprocess.SubprocessError):
        active = False
    status = ''
    target = 2
    try:
        state = json.loads(Path('/opt/embytg-runner/_prefetch_state.json')
                           .read_text(encoding='utf-8'))
        row = ((state.get('slots') or {}).get('5') or {})
        status = str(row.get('status') or '')
        target = int(row.get('target') or 2)
    except (OSError, ValueError, TypeError, json.JSONDecodeError):
        pass
    count = _fresh_keep_count()
    if status in ('stocked', 'ready') and count >= max(1, target):
        return 'pc-prefetch-ready'
    if active or status in ('scanning', 'claimed', 'downloading'):
        return 'pc-prefetching'
    return ''


def prefetch_counts():
    count = _fresh_keep_count()
    target = 2
    try:
        state = json.loads(Path('/opt/embytg-runner/_prefetch_state.json')
                           .read_text(encoding='utf-8'))
        row = ((state.get('slots') or {}).get('5') or {})
        target = int(row.get('target') or 2)
    except (OSError, ValueError, TypeError, json.JSONDecodeError):
        pass
    return count, target


def current_reason():
    """Return a fact-based PC phase for task-center, not just online/offline."""
    try:
        ps = subprocess.run(['ps', '-eo', 'args'], capture_output=True,
                            text=True, timeout=5).stdout
        if 'pc_upload.py' in ps or 'gha_upload.py' in ps:
            return 'pc-uploading'
        if 'gha_download.py' in ps:
            return 'pc-downloading'
    except (OSError, subprocess.SubprocessError):
        pass
    prefetched = prefetch_reason()
    if prefetched:
        return prefetched
    try:
        lines = LOOP_LOG.read_text(encoding='utf-8', errors='replace').splitlines()
        for line in reversed(lines[-200:]):
            if 'NOJOB' in line or 'IDLE_NO_JOB' in line:
                return 'pc-idle-no-job'
            if 'CLAIMED' in line or 'START mode=' in line:
                return 'pc-scanning'
    except OSError:
        pass
    return 'pc-bot-online'


def current_progress():
    """Read the active PC run's durable upload log, if one exists.

    The control plane cannot see the Windows/WSL uploader process or its
    local manifest.  ``upload.log`` is already written once per completed
    segment, so it is a safe read-only progress source for the heartbeat.
    """
    try:
        ps = subprocess.run(['ps', '-eo', 'args'], capture_output=True,
                            text=True, timeout=5).stdout
        match = re.search(r'(?:gha_upload|gha_download)\.py\s+--job\s+(\S+/work/([\w-]+)/job\.json)', ps)
        if not match:
            return {}
        job_path = Path(match.group(1))
        run = match.group(2)
        work = job_path.parent
        payload = json.loads(job_path.read_text(encoding='utf-8'))
        job = payload.get('job') if isinstance(payload, dict) else {}
        job = job if isinstance(job, dict) else payload
        total = int(job.get('size') or 0)
        upload_log = work / 'upload.log'
        download_log = work / 'download.log'
        if 'gha_download.py' in match.group(0):
            text = download_log.read_text(encoding='utf-8', errors='replace')[-262144:] if download_log.exists() else ''
            samples = re.findall(r'([\d.]+)%\s+([\d.]+)([GMK]?B)\s*/\s*([\d.]+)([GMK]?B)\s+([\d.]+)\s+MB/s', text)
            if samples:
                percent, done_value, done_unit, total_value, total_unit, speed = samples[-1]
                units = {'KB': 1000, 'MB': 1000**2, 'GB': 1000**3, 'K B': 1000,
                         'K': 1000, 'M': 1000**2, 'G': 1000**3}
                done = int(float(done_value) * units.get(done_unit, 1))
                parsed_total = int(float(total_value) * units.get(total_unit, 1))
                total = total or parsed_total
                speed = float(speed)
                eta = int((total-done) / 1e6 / speed) if speed > 0 and done < total else None
                return {'run': run, 'done': done, 'total': total, 'speed': speed,
                        'eta': eta, 'title': job.get('series') or '',
                        'episode': 'S%sE%s' % (job.get('season', ''), job.get('ep', ''))}
            return {'run': run, 'total': total, 'title': job.get('series') or '',
                    'episode': 'S%sE%s' % (job.get('season', ''), job.get('ep', ''))}
        log_path = upload_log
        if total <= 0 or not log_path.exists():
            return {'run': run, 'total': total, 'title': job.get('series') or '',
                    'episode': 'S%sE%s' % (job.get('season', ''), job.get('ep', ''))}
        text = log_path.read_text(encoding='utf-8', errors='replace')[-262144:]
        matches = re.findall(r'OK\s+区段\s+(\d+)\s*/\s*(\d+)\s*->.*?\s([\d.]+)\s*MB', text)
        parts = {int(part): float(size) for part, _count, size in matches}
        done = min(total, int(sum(parts.values()) * 1_000_000))
        speeds = re.findall(r'累计\s+([\d.]+)\s+MB/s', text)
        speed = float(speeds[-1]) if speeds else 0.0
        eta = int((total-done) / 1e6 / speed) if speed > 0 and done < total else None
        return {'run': run, 'done': done, 'total': total, 'speed': speed,
                'eta': eta, 'title': job.get('series') or '',
                'episode': 'S%sE%s' % (job.get('season', ''), job.get('ep', ''))}
    except (OSError, ValueError, TypeError, json.JSONDecodeError,
            subprocess.SubprocessError):
        return {}


def runner_env():
    result = {}
    try:
        for line in ENV_FILE.read_text(encoding='utf-8', errors='ignore').splitlines():
            line = line.strip()
            if not line or line.startswith('#') or '=' not in line:
                continue
            key, value = line.split('=', 1)
            result[key.strip()] = value.strip().strip('"').strip("'")
    except OSError:
        pass
    return result


def publish():
    config = runner_env()
    host = config.get('ORACLE_HOST')
    if not host:
        return False
    user = config.get('ORACLE_USER', 'root')
    port = config.get('ORACLE_PORT', '22323')
    key = config.get('ORACLE_KEY', '/root/.ssh/oracle_ed25519')
    stamp = str(int(time.time()))
    reason = current_reason()
    progress = current_progress()
    prefetch_count, prefetch_target = prefetch_counts()
    remote = (
        "python3 -c "
        + shlex.quote(
            "import sqlite3,time; "
            "c=sqlite3.connect('/opt/embytg/pipeline/tg.db',timeout=10); "
            "c.execute('create table if not exists worker_stat(worker text primary key, ok integer default 0, fail_worker integer default 0, fail_source integer default 0, fail_auth integer default 0, consec_fail integer default 0, last_ts integer, last_reason text)'); "
            "c.execute(\"insert or ignore into worker_stat(worker) values('pc-bot')\"); "
            "cols={r[1] for r in c.execute('pragma table_info(worker_stat)')}; "
            "[c.execute('alter table worker_stat add column '+name+' '+typ) for name,typ in "
            "(('run_id','text'),('progress_done','integer'),('progress_total','integer'),"
            "('progress_speed','real'),('progress_eta','integer'),('progress_title','text'),"
            "('progress_episode','text'),('prefetch_count','integer'),"
            "('prefetch_target','integer')) if name not in cols]; "
            "c.execute(\"update worker_stat set last_ts=?, last_reason=?, run_id=?, progress_done=?, progress_total=?, progress_speed=?, progress_eta=?, progress_title=?, progress_episode=?, prefetch_count=?, prefetch_target=? where worker='pc-bot'\","
            "(int(time.time()),%r,%r,%r,%r,%r,%r,%r,%r,%r,%r)); c.commit(); c.close()" %
            (reason, progress.get('run',''), progress.get('done',0),
             progress.get('total',0), progress.get('speed',0), progress.get('eta'),
             progress.get('title',''), progress.get('episode',''), prefetch_count,
             prefetch_target)
        )
    )
    command = [
        'ssh', '-i', key, '-o', 'BatchMode=yes', '-o', 'ConnectTimeout=10',
        '-o', 'StrictHostKeyChecking=accept-new', '-p', port,
        f'{user}@{host}', remote,
    ]
    try:
        subprocess.run(command, check=True, stdout=subprocess.DEVNULL,
                       stderr=subprocess.DEVNULL, timeout=15)
        return True
    except (OSError, subprocess.SubprocessError):
        return False


if __name__ == '__main__':
    while True:
        publish()
        time.sleep(30)
