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
HEAD_MB = 16
# 2026-12-21：32→16。read-ahead 降到 16MiB 后实测一集预热实占 ~48MB（请求 16MB + 读前 16MiB + 跨块补齐），
# 6GB 缓存能装 ~125 集（此前 32MB 请求实占 78MB，只装 ~77 集）。
# 起播只需要 moov + 首段，16MB 对 1080p/4K 都是十几秒的缓冲。
# E695(2026-12-17)：非 faststart 的 mp4 索引(moov)在文件尾 —— 播放器起播必须先读尾块，
# 只预热头部对它们无效（实测尾 1MB 冷读 0.83MB/s、头 40MB/s）。故对这类片补预热尾部。
MP4_EXTS = ('.mp4', '.mov', '.m4v')
def tail_mb():
    try:
        return max(0, int(os.environ.get('EMBYTG_PREWARM_TAIL_MB', '8')))
    except ValueError:
        return 8
def landing_head_mb():
    try:
        return max(1, int(os.environ.get('EMBYTG_PREWARM_LANDING_HEAD_MB', '8')))
    except ValueError:
        return 8
API = "http://127.0.0.1:8080"
RESERVE = int(os.environ.get("EMBYTG_PREWARM_RESERVE_GB", "15")) * 1024 ** 3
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
        cutoff = int(time.time()) - hours * 3600
        rows = con.execute(
            "select rel, size, landed_at from resource_state "
            "where landed_at > ? and kind in ('tv','episode','movie') "
            "order by landed_at desc limit ?", (cutoff, limit)).fetchall()
        # Combine recent landings with the actual most recently played media
        # before applying the fixed prewarm limit. This lets a popular older
        # title enter the bounded list without increasing disk use.
        try:
            played_rows = con.execute(
                "select rs.rel, rs.size, rs.landed_at, map.last_seen "
                "from resource_state rs join playback_item_map map "
                "on rs.emby_item=map.emby_item where map.last_seen > ? "
                "order by map.last_seen desc limit ?", (cutoff, limit)).fetchall()
        except sqlite3.Error:
            played_rows = []
        by_rel = {row[0]: (row[0], row[1], row[2], row[3]) for row in played_rows}
        for rel, size, landed_at in rows:
            previous = by_rel.get(rel)
            played_at = previous[3] if previous else 0
            by_rel[rel] = (rel, size, landed_at, played_at)
        candidates = sorted(by_rel.values(), key=lambda row: (row[3] > 0, row[3] or row[2] or 0), reverse=True)
        rows = [(rel, size, landed_at) for rel, size, landed_at, _played_at in candidates[:limit]]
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


def prewarm_busy(ignore_upload=True):
    """头尾预热只认「媒体库扫描」闸门（上传 24h 常驻，不再挡住预热；口径同 playback_probe 12-23 修）。"""
    try:
        import prewarm_daemon
        return prewarm_daemon.prewarm_busy(ignore_upload=ignore_upload)
    except Exception:
        return True


def playback_busy():
    gate = os.path.join(PIPE, 'playback_upload_gate.py')
    if not os.path.isfile(gate):
        return False
    try:
        result = subprocess.run([sys.executable, gate, '--json'],
                                capture_output=True, text=True, timeout=10)
        return result.returncode == 75
    except (OSError, subprocess.SubprocessError, ValueError):
        return False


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
    if playback_busy():
        return False, 'playback active'
    if prewarm_busy():
        return False, 'upload or scan busy'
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
                if playback_busy():
                    return False, 'playback active'
                if prewarm_busy():
                    return False, 'upload or scan busy'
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


def _range_bytes(fid, start, length, timeout=90):
    """读 [start,start+length) 并返回字节串（同时进 teldrive 稀疏缓存）；失败返回 None。"""
    if playback_busy():
        return None
    if prewarm_busy():
        return None
    if length <= 0:
        return None
    tok = api_token()
    if not tok:
        return None
    end = start + length - 1
    req = ur.Request("%s/v1/files/%s/content" % (API, fid),
                     headers={"Authorization": "Bearer " + tok, "Range": "bytes=%d-%d" % (start, end)})
    try:
        with ur.urlopen(req, timeout=timeout) as r:
            buf = b''
            while len(buf) < length:
                if playback_busy():
                    return None
                if prewarm_busy():
                    return None
                b = r.read(min(1 << 20, length - len(buf)))
                if not b:
                    break
                buf += b
        return buf
    except Exception:                                       # noqa: BLE001
        return None


def layout_of(fid, size, name):
    """mp4 索引位置：'faststart'(moov 在头) / 'tail'(moov 只在尾) / 'none' / 'unknown' / 'n/a'(非 mp4)。
    读头 2MiB，若见 moov 即 faststart；否则读尾 4MiB 找 moov（与 container_probe 同判据）。"""
    if os.path.splitext(name)[1].lower() not in MP4_EXTS:
        return 'n/a'
    head = _range_bytes(fid, 0, min(2 * 1024 * 1024, size))
    if head is None:
        return 'unknown'
    if b'moov' in head:
        return 'faststart'
    tail = _range_bytes(fid, max(0, size - 4 * 1024 * 1024), min(4 * 1024 * 1024, size))
    if tail is None:
        return 'unknown'
    return 'tail' if b'moov' in tail else 'none'


def warm_tail(fid, size, mb=None):
    """把文件尾部 mb MB 读进 teldrive 稀疏缓存（moov 在尾的 mp4 起播靠它）。"""
    if playback_busy():
        return False, 'playback active'
    if prewarm_busy():
        return False, 'upload or scan busy'
    mb = tail_mb() if mb is None else mb
    if mb <= 0 or not size:
        return False, 'skip tail'
    length = min(mb * 1024 ** 2, size)
    start = max(0, size - length)
    if not disk_ready(length):
        return False, 'disk guard'
    t0 = time.time()
    buf = _range_bytes(fid, start, length)
    if buf is None:
        return False, 'tail read fail'
    if len(buf) != length:
        return False, 'tail short %d/%d' % (len(buf), length)
    return True, "tail %.1fMB %.1fs" % (len(buf) / 1e6, time.time() - t0)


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
    landing = getattr(a, 'landing', None)
    # 预热也必须避开上传、媒体库扫描、播放与读回验证，避免后台读取争用 Telegram 回源。
    if not a.dry and playback_busy():
        print('预热暂停，播放正在进行')
        return 0
    if not a.dry and not landing and prewarm_busy():
        # landing（刚落地的单条）只读 8MB 头 + 8MB 尾，不该被上传闸门挡住；tests/test_e695 定的口径
        print('预热暂停，上传或媒体库扫描正在运行，稍后重试')
        return 0
    if not a.dry and subprocess.run(['systemctl', 'is-active', '--quiet', 'embytg-readverify.service']).returncode == 0:
        print('预热暂停，读回验证正在运行')
        return 0
    if landing:
        from contextlib import closing
        with closing(sqlite3.connect('file:%s?mode=ro' % os.path.join(PIPE, 'tg.db'), uri=True, timeout=2)) as db:
            rows = db.execute('SELECT rel,size,landed_at FROM resource_state WHERE rel=?', (landing[1],)).fetchall()
    else:
        rows = recent_items(a.hours, a.limit)
    head_mb = min(a.mb, landing_head_mb()) if landing else a.mb
    print("  最近 %dh 入库 %d 条，开始预热头部 %dMB（landing 另补尾 %dMB）" % (
        a.hours, len(rows), head_mb, tail_mb() if landing else 0))
    ok = fail = skip = recent = tail_warmed = 0
    state = load_warm_state()
    for rel, size, ts in rows:
        if not a.dry:
            if playback_busy():
                print('预热暂停，播放已开始')
                break
        if not a.dry and not landing:
            # 2026-12-16（E664）：闸门原来只在 run() 开头判一次，上传/扫描在批量中途开始后
            # 剩余条仍继续冷读（最多 11×32MB）。每条读取前复判，开始即停。
            if prewarm_busy():
                print('预热暂停，上传或媒体库扫描已开始，稍后重试')
                break
            if not disk_ready(a.mb * 1024 ** 2):
                print('预热暂停，无法确认预热后仍有 15 GB 可用空间')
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
        if state.get(key, (0, 0))[1] >= head_mb:
            recent += 1
            continue
        if a.dry:
            print("   [dry] %s" % name[:60])
            continue
        if not disk_ready(head_mb * 1024 ** 2):
            print('预热暂停，无法确认预热后仍有 15 GB 可用空间')
            break
        good, detail = warm(fid, head_mb)
        if good:
            ok += 1
            # E695：moov 在尾的 mp4，起播要先读索引。只暖头无效，补暖尾部。
            try:
                lay = layout_of(fid, size, name)
            except Exception as error:                     # noqa: BLE001
                lay = 'unknown'
                print('布局判定失败', error, file=sys.stderr)
            if lay == 'tail':
                tg, tdet = warm_tail(fid, size)
                if tg:
                    tail_warmed += 1
                    detail = detail + ' + ' + tdet
                else:
                    print('   ! 尾部预热失败 %-40s %s' % (name[:40], tdet))
            state[key] = (int(time.time()), head_mb)
            try:
                if disk_ready(1 << 20):
                    save_warm_state(state)
            except OSError as error:
                print('预热记录写入失败', error, file=sys.stderr)
            print("   ✔ %-46s %s" % (name[:46], detail))
        else:
            fail += 1
            print("   ✘ %-46s %s" % (name[:46], detail))
    print("  预热完成：成功 %d（含尾部 %d）/ 失败 %d / 未匹配 %d / 近期已读 %d" % (
        ok, tail_warmed, fail, skip, recent))
    return 0


if __name__ == "__main__":
    sys.exit(main())
