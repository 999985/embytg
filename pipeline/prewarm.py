#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""prewarm.py —— 把最近入库的片子「头部」读进 teldrive 磁盘缓存。

为什么需要（2026-11-24，用户口径：起播和播放都要非常舒服）：
    teldrive 的串流有 12GB 稀疏 range 缓存。缓存命中时首字节 0.01s，
    冷读则取决于 Telegram 当时的状况（实测 1.7s ~ 9s 波动，无法靠调参消除）。
    所以提升「起播」最可靠的办法不是调 chunk，而是**提前把头部读进缓存**。
    一集只预热前 32MB，播放器起播需要的索引和首段就都在本地了。

用法：
    python3 prewarm.py --hours 72 --limit 40          # 常规：最近 3 天，最多 40 集
    python3 prewarm.py --limit 5 --dry                # 只看会预热哪些
"""
import argparse
import json
from contextlib import contextmanager
import fcntl
import re
import shutil
import os
import sqlite3
import subprocess
import sys
import time
import urllib.parse as up
import urllib.request as ur

HERE = os.path.dirname(os.path.abspath(__file__))
PIPE = HERE
HEAD_MB = 32
API = "http://127.0.0.1:8080"
RESERVE = 8 * 1024 ** 3
WARM_COOLDOWN = 90 * 60
WARM_STATE = os.path.join(PIPE, 'logs', 'prewarm_state.json')


@contextmanager
def background_io(path='/run/lock/embytg-prewarm.lock'):
    with open(path, 'a') as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            yield False
            return
        yield True


def disk_ready(request_bytes):
    if request_bytes <= 0:
        return False
    try:
        return all(shutil.disk_usage(path).free >= RESERVE + request_bytes
                   for path in ('/', '/opt/embytg/cache', '/var/lib/docker'))
    except OSError:
        return False


def api_token():
    out = os.popen("bash /opt/embytg/api.sh 2>/dev/null").read().strip().splitlines()
    return out[-1] if out else ""


def recent_items(hours, limit):
    con = sqlite3.connect("file:%s?mode=ro" % os.path.join(PIPE, "tg.db"), uri=True, timeout=20)
    try:
        rows = con.execute(
            "select rel, size, landed_at from resource_state "
            "where landed_at > ? and kind in ('tv','episode','movie') "
            "order by landed_at desc limit ?", (int(time.time()) - hours * 3600, limit)).fetchall()
    finally:
        con.close()
    return rows


def file_id_of(name, size):
    r = subprocess.run(["docker", "exec", "teldrive-postgres", "psql", "-U", "teldrive",
                        "-d", "teldrive", "-t", "-A", "-c",
                        "select id,generation from files where kind='file' and status='active' "
                        "and deleted_at is null and size=%d and name='%s' limit 2;"
                        % (int(size), name.replace("'", "''"))],
                       capture_output=True, text=True, timeout=20)
    rows = r.stdout.splitlines()
    if not r.returncode and len(rows) == 1 and rows[0].count('|') == 1:
        return rows[0].split('|')


def load_warm_state(now=None):
    now = int(now or time.time())
    try:
        with open(WARM_STATE, encoding='utf-8') as stream:
            values = json.load(stream)
        return {key: (int(ts), int(mb)) for key, (ts, mb) in values.items()
                if 0 <= now - int(ts) < WARM_COOLDOWN}
    except (OSError, ValueError, TypeError, AttributeError):
        return {}


def save_warm_state(values):
    os.makedirs(os.path.dirname(WARM_STATE), exist_ok=True)
    temporary = WARM_STATE + '.tmp'
    with open(temporary, 'w', encoding='utf-8') as stream:
        json.dump(values, stream, sort_keys=True)
    os.replace(temporary, WARM_STATE)


def prewarm_busy():
    try:
        import prewarm_daemon
        return prewarm_daemon.prewarm_busy()
    except Exception:
        return True


def range_length(headers, limit):
    match = re.fullmatch(r'bytes 0-(\d+)/(\d+|\*)', headers.get('Content-Range', '').strip(), re.I)
    if not match:
        return 0
    length = int(match[1]) + 1
    expected = limit if match[2] == '*' else min(limit, int(match[2]))
    if length != expected or headers.get('Content-Length', str(length)) != str(length):
        return 0
    return length


def warm(fid, mb=HEAD_MB):
    remaining = mb * 1024 ** 2
    if remaining <= 0 or not disk_ready(remaining):
        return False, 'disk guard'
    tok = api_token()
    if not tok:
        return False, "no api token"
    req = ur.Request(
        "%s/v1/files/%s/content" % (API, fid),
        headers={"Authorization": "Bearer " + tok,
                 "Range": "bytes=0-%d" % (mb * 1024 * 1024 - 1)})
    t0 = time.time()
    try:
        with ur.urlopen(req, timeout=120) as r:
            n = 0
            remaining = range_length(r.headers, remaining) if r.status == 206 else 0
            if not remaining:
                return False, 'invalid range response'
            next_check = 4 << 20
            while n < remaining:
                if n >= next_check:
                    if not disk_ready(remaining - n):
                        return False, 'disk guard'
                    next_check += 4 << 20
                b = r.read(min(1 << 20, remaining - n))
                if not b:
                    break
                n += len(b)
        if n != remaining:
            return False, 'short read %d/%d' % (n, remaining)
        return True, "%.1fMB %.1fs" % (n / 1e6, time.time() - t0)
    except Exception as e:                                  # noqa: BLE001
        return False, str(e)[:70]


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--hours", type=int, default=72)
    ap.add_argument("--limit", type=int, default=40)
    ap.add_argument("--mb", type=int, default=HEAD_MB)
    ap.add_argument("--dry", action="store_true")
    ap.add_argument('--landing', nargs=2, metavar=('FILE_ID', 'REL'))
    a = ap.parse_args()
    if min(a.mb, a.limit, a.hours) <= 0:
        ap.error('hours, limit and mb must be positive')
    if a.dry:
        return run(a)
    with background_io() as acquired:
        if not acquired:
            print('后台读任务已在运行，跳过')
            return 0
        return run(a)


def run(a):
    if not a.dry and prewarm_busy():
        print('预热暂停，上传或媒体库扫描正在运行，稍后重试')
        return 0
    landing = getattr(a, 'landing', None)
    if landing:
        from contextlib import closing
        with closing(sqlite3.connect('file:%s?mode=ro' % os.path.join(PIPE, 'tg.db'), uri=True, timeout=2)) as db:
            rows = db.execute('SELECT rel,size,landed_at FROM resource_state WHERE rel=?', (landing[1],)).fetchall()
    else:
        rows = recent_items(a.hours, a.limit)
    print("  最近 %dh 入库 %d 条，开始预热头部 %dMB" % (a.hours, len(rows), a.mb))
    ok = fail = skip = recent = 0
    state = load_warm_state()
    for rel, size, ts in rows:
        if not a.dry:
            # 2026-12-16（E664）：闸门原来只在 run() 开头判一次，上传/扫描在批量中途开始后
            # 剩余条仍继续冷读（最多 11×32MB）。每条读取前复判，开始即停。
            if prewarm_busy():
                print('预热暂停，上传或媒体库扫描已开始，稍后重试')
                break
            if not disk_ready(a.mb * 1024 ** 2):
                print('预热暂停，无法确认预热后仍有 8 GiB 可用空间')
                break
            if subprocess.run(['systemctl', 'is-active', '--quiet', 'embytg-readverify.service']).returncode == 0:
                print('预热暂停，读回验证进行中')
                break
        name = os.path.basename(str(rel or ""))
        if not name:
            continue
        identity = file_id_of(name, size) if size else None
        if not identity or (landing and identity[0] != landing[0]):
            skip += 1
            continue
        fid, generation = identity
        key = f'{fid}:{generation}:{size}:{ts}'
        if state.get(key, (0, 0))[1] >= a.mb:
            recent += 1
            continue
        if a.dry:
            print("   [dry] %s" % name[:60])
            continue
        good, detail = warm(fid, a.mb)
        if good:
            ok += 1
            state[key] = (int(time.time()), a.mb)
            try:
                if disk_ready(1 << 20):
                    save_warm_state(state)
            except OSError as error:
                print('预热记录写入失败', error, file=sys.stderr)
            print("   ✔ %-46s %s" % (name[:46], detail))
        else:
            fail += 1
            print("   ✘ %-46s %s" % (name[:46], detail))
    print("  预热完成：成功 %d / 失败 %d / 未匹配 %d / 近期已读 %d" % (ok, fail, skip, recent))
    return 0


if __name__ == "__main__":
    sys.exit(main())
