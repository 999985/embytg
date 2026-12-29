import json
import re
from contextlib import closing
from collections import Counter
import sqlite3
import os
from pathlib import Path
import shutil
import subprocess
import threading
import time
import urllib.error
import urllib.request

import catalog_tasks


UNITS = {
    'hermes-gateway.service':'Hermes 网关', 'embytg-web.service':'管理后台',
    'embytg-runner.service':'上传执行器 1', 'embytg-runner@2.service':'上传执行器 2',
    'embytg-mount.service':'媒体挂载', 'embytg-finalize.service':'入库收尾',
    'embytg-autoops.service':'自动运维', 'embytg-catalog-sync.timer':'目录同步',
    'embytg-identityaudit.timer':'认片巡检', 'embytg-prewarm.timer':'缓存预热',
}
LOCK = threading.Lock()
GATEWAY = 'hermes-gateway.service'
METRIC_LOCK = threading.Lock()
METRICS = {}


def media_metrics():
    with METRIC_LOCK:
        if time.monotonic() < METRICS.get('expires', 0):
            return METRICS['result']
        result = dict(ts=int(time.time()), playback=None, movies=None)
        try:
            import playback_probe
            result['playback'] = playback_probe.history(Path(playback_probe.HERE)/'logs/playback.sqlite', 24)
        except (OSError, sqlite3.Error, ValueError, TypeError, ImportError):
            pass
        try:
            import movie_quality_debt
            counts = Counter(row['state'] for row in movie_quality_debt.scan())
            result['movies'] = dict(total=sum(counts.values()), below=counts['floor_bad'],
                                    upgrade=counts['substandard'], unknown=counts['unknown'])
        except (OSError, sqlite3.Error, ValueError, TypeError, ImportError):
            pass
        METRICS.update(expires=time.monotonic()+300, result=result)
        return result



def teldrive_health(opener=None):
    checked_at = int(time.time())
    result = dict(state='unknown', version=None, checked_at=checked_at,
                  endpoint='teldrive:/health/ready', error=None)
    request = opener or urllib.request.urlopen
    probe_url = 'http://127.0.0.1:8080/health/ready'
    try:
        with request(probe_url, timeout=1.5) as response:
            status = getattr(response, 'status', None)
            if status is None:
                status = response.getcode()
            if status != 200:
                result['state'] = 'unready'
                result['error'] = 'Readiness endpoint returned HTTP %d' % status
                return result
            payload = json.loads(response.read())
        if not isinstance(payload, dict) or payload.get('status') != 'ok':
            result['state'] = 'unready'
            result['error'] = 'Readiness endpoint did not report ok'
            return result
        version = payload.get('version')
        if isinstance(version, str) and re.fullmatch(r'[A-Za-z0-9._+-]{1,64}', version):
            result['version'] = version
        result['state'] = 'ready'
    except urllib.error.HTTPError as error:
        result['state'] = 'unready'
        result['error'] = 'Readiness endpoint returned HTTP %d' % error.code
    except TimeoutError:
        result['state'] = 'timeout'
        result['error'] = 'Readiness endpoint timed out or is unavailable'
    except urllib.error.URLError:
        result['state'] = 'error'
        result['error'] = 'Readiness endpoint is unavailable'
    except (OSError, ValueError, TypeError):
        result['state'] = 'error'
        result['error'] = 'Readiness response could not be read'
    return result

def execute(*args):
    try:
        return subprocess.run(args, capture_output=True, text=True, errors='replace',
                              check=True, timeout=6).stdout
    except (subprocess.CalledProcessError,subprocess.TimeoutExpired) as error:
        raise OSError('systemd unavailable') from error


def services():
    fields = 'Id,LoadState,ActiveState,SubState,StateChangeTimestampMonotonic,MemoryCurrent,NRestarts'
    raw = execute('systemctl','show','--property='+fields,*UNITS)
    result = {}
    for block in raw.strip().split('\n\n'):
        props = dict(line.split('=',1) for line in block.splitlines() if '=' in line)
        name = props.get('Id')
        if name not in UNITS:
            continue
        state = props.get('ActiveState') if props.get('LoadState')=='loaded' else 'unknown'
        revision = props.get('StateChangeTimestampMonotonic','')
        action = ''
        if (name.endswith('.timer') or name==GATEWAY) and revision:
            if state=='active' and props.get('SubState') in ('waiting','running'):
                action = 'stop'
            elif state in ('inactive','failed'):
                action = 'start'
        memory = props.get('MemoryCurrent','')
        result[name] = dict(name=name,title=UNITS[name],state=state,revision=revision,action=action,
                            memory=int(memory)//1048576 if memory.isdigit() else None,
                            restarts=props.get('NRestarts'))
    return result


def change(database,body):
    name,action = body.get('name'),body.get('action')
    if name not in UNITS or not (name.endswith('.timer') or name==GATEWAY) or action not in ('start','stop'):
        raise ValueError
    if name==GATEWAY and action=='stop' and body.get('confirm')!='Hermes':
        raise ValueError
    with LOCK:
        current = services().get(name)
        if not current or current['action']!=action or current['revision']!=body.get('revision'):
            raise LookupError
        execute('systemctl',action,name)
        expected = 'active' if action=='start' else 'inactive'
        if services().get(name,{}).get('state')!=expected:
            raise OSError('state not confirmed')
        return dict(changed=1,state=expected)


def logs(name):
    if name not in UNITS:
        raise ValueError
    units = ['-u',name]
    if name.endswith('.timer'):
        units.extend(['-u',name.replace('.timer','.service')])
    raw = execute('journalctl','--no-pager','-n','30','-o','json',
                  '--output-fields=PRIORITY,MESSAGE,JOB_TYPE,JOB_RESULT',*units)
    entries = []
    for line in raw.splitlines():
        row = json.loads(line)
        raw_message = str(row.get('MESSAGE',''))
        message = raw_message.lower()
        label = next((title for pattern,title in [('timed out','超时'),('timeout','超时'),
            ('failed','执行失败'),('error','错误'),('warning','警告'),('stopped','已停止'),
            ('starting','正在启动'),('started','已启动'),('finished','执行结束'),
            ('deactivated successfully','正常退出'),('heartbeat','心跳'),('upload','上传事件'),
            ('scan','扫描事件')] if pattern in message),'运行记录')
        entries.append(dict(ts=int(row['__REALTIME_TIMESTAMP'])//1000000,
                            level=int(row.get('PRIORITY',6)),label=label,
                            message=safe_log_message(raw_message)))
    return entries[::-1]


def safe_log_message(value):
    """Keep a diagnostic snippet without returning credentials to the browser."""
    text = re.sub(r'\x1b\[[0-9;]*m', '', str(value or ''))
    text = re.sub(
        r'^\d{4}-\d{2}-\d{2}[ T]\d{2}:\d{2}:\d{2}'
        r'(?:[.,]\d+)?(?:Z|[+-]\d{2}:?\d{2})?\s+',
        '',
        text,
    )
    text = re.sub(r'(?i)(authorization\s*:\s*bearer\s+)[^\s,;]+',
                  r'\1[redacted]', text)
    text = re.sub(
        r'(?i)\b(api[_-]?key|access[_-]?token|token|secret|password|'
        r'session(?:[_-]?id)?|authorization)\b(\s*[:=]\s*)([^\s,;&]+)',
        r'\1\2[redacted]', text)
    text = re.sub(r'(https?://)[^/\s@]+@', r'\1[redacted]@', text)
    text = re.sub(
        r'(?i)(?<![A-Za-z0-9_])(?:bot)?\d{6,12}:[A-Za-z0-9_-]{20,}',
        '[redacted]',
        text,
    )
    text = re.sub(r'\s+', ' ', text).strip()
    return text[:240] or '无摘要'


def hermes_usage():
    try:
        with closing(sqlite3.connect('file:/root/.hermes/state.db?mode=ro',uri=True,timeout=1)) as source:
            sessions,calls,tokens = source.execute('''select count(*),sum(api_call_count),sum(input_tokens+output_tokens)
                from sessions where started_at>=unixepoch()-86400''').fetchone()
            latest = source.execute('''select model,last_activity_at from sessions where output_tokens>0
                order by last_activity_at desc limit 1''').fetchone()
            model = latest[0] if latest and re.fullmatch(r'[a-zA-Z0-9_./-]{1,100}',latest[0] or '') else None
            return dict(sessions=sessions,calls=calls or 0,tokens=tokens or 0,model=model,last=latest and latest[1])
    except sqlite3.Error:
        return None


def sample():
    cpu = list(map(int,Path('/proc/stat').read_text().splitlines()[0].split()[1:9]))
    interfaces = [line.split(':',1)[1].split() for line in Path('/proc/net/dev').read_text().splitlines()[2:]
                  if line.strip().split(':')[0]!='lo']
    return dict(total=sum(cpu),idle=cpu[3]+cpu[4],rx=sum(int(row[0]) for row in interfaces),
                tx=sum(int(row[8]) for row in interfaces),clock=time.monotonic())


def report(database,params):
    name = params.get('unit',['hermes-gateway.service'])[0]
    if name not in UNITS:
        raise ValueError
    memory = {line.split(':')[0]:int(line.split()[1]) for line in Path('/proc/meminfo').read_text().splitlines()}
    disk = shutil.disk_usage('/')
    mounted = any(line.split()[1:3]==['/opt/embytg/mnt/embytg','fuse.rclone']
                  for line in Path('/proc/mounts').read_text().splitlines())
    teldrive = teldrive_health()
    if params.get('summary')==['1']:
        return dict(services=list(services().values()),mounted=mounted,disk=[disk.free,disk.total],teldrive=teldrive)
    try:
        entries = logs(name)
    except (OSError,ValueError,KeyError):
        entries = None
    return dict(ts=int(time.time()),unit=name,logs=entries,services=list(services().values()),
                nodes=catalog_tasks.report(database,{})['nodes'],load=os.getloadavg(),cores=os.cpu_count(),
                disk=[disk.free,disk.total],memory=[memory['MemAvailable']*1024,memory['MemTotal']*1024],
                mounted=mounted,teldrive=teldrive,media=media_metrics(),sample=sample(),
                hermes=hermes_usage() if params.get('panel')==['hermes'] else None)
