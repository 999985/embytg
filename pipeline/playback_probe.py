#!/usr/bin/env python3
"""playback_probe.py —— 起播速度基线（首字节时间 TTFB）。

用户目标里一直有「起播最快」，但此前**没有任何数字**——不知道现在是多少，
任何优化都是猜。这个脚本给基线：

对 N 个真实条目，用 Emby 直连串流端点请求一个 1MiB 片段，测：
    首字节时间          从发起请求到第一个字节（起播延迟的主要成分）
    首段吞吐            第一个 1MiB 的下载速率（字节/秒 → Mbps）

2026-12-10 指挥官修（口径缺陷）：
  ① 旧实现 `-r 0-1023` 只取 1KB，speed_download 恒为 ~0（1KB/秒级）→ 每次输出
     「首段吞吐 0.0 Mbps」，指标等于瞎的（和「契约文件过期」同族）。
  ② 旧实现把 HTTP 200 也当成功：服务端若忽略 Range 返回 200，curl 会一直下到
     --max-time 30 才停 —— 一次探测就可能整片读（1.7GB 级）把 VFS 缓存冲光。
     改为 Python 显式 Range + 硬上限 1MiB 读取，200/206 都最多读 1MiB 即关闭。

产出：中位数 / P90，按画质分档对比。之后再谈 moov 前置、vfs 预热、分片调优。

用法：
    python3 playback_probe.py --n 25
    python3 playback_probe.py --n 25 --kind movie --json
"""
import argparse
import json
import os
import math
import sqlite3
import random
import statistics
import subprocess
import sys
import re
import time
import urllib.parse
import urllib.request
import quality_gate as QG
from quality_gate import tier_canon

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)

# 首段读取上限：1MiB。足够量出真实吞吐（KB 级量不出），又不会把 VFS 缓存冲掉。
RANGE_BYTES = 1 << 20


def emby():
    import emby_scan as ES
    return ES.E.rstrip("/"), ES.T


def pick(n, kind=""):
    """直接从 Emby 取条目池（比用台账 rel 反查名字稳）。"""
    import random as _r
    import urllib.parse as _up
    import urllib.request as _ur
    base, tok = emby()
    types = "Episode" if kind == "episode" else ("Movie" if kind == "movie" else "Movie,Episode")
    q = _up.urlencode({"Recursive": "true", "IncludeItemTypes": types,
                       "Fields": "Path,MediaSources", "Limit": "400", "SortBy": "Random"})
    with _ur.urlopen("%s/Items?%s&api_key=%s" % (base, q, tok), timeout=40) as f:
        d = json.loads(f.read().decode("utf-8", "ignore"))
    its = d.get("Items") or []
    _r.shuffle(its)
    return its[:n]


def probe_item(base, tok, it):
    ms = QG.select_media_source(it)
    url = "%s/Videos/%s/stream?static=true&api_key=%s&MediaSourceId=%s" % (
        base, it["Id"], tok, ms.get("Id") or "")
    req = urllib.request.Request(url, headers={
        "Range": "bytes=0-%d" % (RANGE_BYTES - 1)})
    t0 = time.monotonic()
    try:
        with urllib.request.urlopen(req, timeout=20) as f:
            code = f.getcode()
            from prewarm import range_length
            expected = range_length(f.headers, RANGE_BYTES) if code == 206 else min(
                RANGE_BYTES, int(f.headers.get('Content-Length', RANGE_BYTES)))
            if expected <= 0:
                return None
            first = f.read(1)              # 等第一个字节 = 起播延迟
            t1 = time.monotonic()
            if not first:
                return None
            got = 1
            # 硬上限：服务端忽略 Range 返回 200 时也只读到 RANGE_BYTES 就断开，
            # 绝不让一次探测变成整片读（旧 curl 实现在 200 下会下到 max-time）。
            while got < expected:
                chunk = f.read(min(65536, expected - got))
                if not chunk:
                    return None
                got += len(chunk)
            t2 = time.monotonic()
    except Exception:                                          # noqa: BLE001
        return None
    dur = max(t2 - t1, 1e-6)
    return {"rel": (it.get("Path") or it.get("Name") or "")[-60:], "code": int(code),
            "ttfb": round(t1 - t0, 3), "speed": (got - 1) / dur, "bytes": got}


def summarize(samples):
    good = [sample for sample in samples if sample and sample['code'] in (200, 206)]
    times = sorted(sample['ttfb'] for sample in good)
    return dict(attempts=len(samples), n=len(good), failures=len(samples) - len(good),
                range_ok=sum(sample['code'] == 206 for sample in good),
                success_rate=round(len(good) / len(samples), 4) if samples else None,
                ttfb_median=round(statistics.median(times), 3) if times else None,
                ttfb_p90=times[math.ceil(len(times) * .90) - 1] if times else None,
                ttfb_p95=times[math.ceil(len(times) * .95) - 1] if times else None,
                speed_median_mbps=round(statistics.median(row['speed'] for row in good) * 8 / 1e6, 1) if good else None)


def client_groups(sessions):
    counts = {}
    for session in sessions:
        state = session.get('PlayState') or {}
        if not session.get('NowPlayingItem') or state.get('IsPaused'):
            continue
        client = str(session.get('Client') or '').lower()
        family = next((name for name in ('android tv', 'apple tv', 'roku', 'android', 'ios', 'web', 'theater')
                       if name in client), 'other')
        method = state.get('PlayMethod')
        if method not in ('DirectPlay', 'DirectStream', 'Transcode'):
            method = 'unknown'
        counts[family, method] = counts.get((family, method), 0) + 1
    return counts


def active_clients(base, tok):
    try:
        request = urllib.request.Request(base + '/Sessions', headers={'X-Emby-Token': tok})
        with urllib.request.urlopen(request, timeout=5) as response:
            sessions = json.load(response)
        if isinstance(sessions, list):
            return client_groups(sessions)
    except (OSError, ValueError, TypeError, AttributeError):
        pass
    return None


def record(samples, path, clients=None, *, poll_failed=False):
    db = sqlite3.connect(path, timeout=3)
    try:
        now = int(time.time())
        with db:
            db.execute('CREATE TABLE IF NOT EXISTS probe(ts INTEGER, kind TEXT, tier TEXT, codec TEXT, code INTEGER, ttfb REAL, speed REAL)')
            db.execute('CREATE INDEX IF NOT EXISTS probe_ts ON probe(ts)')
            db.executemany('INSERT INTO probe VALUES(?,?,?,?,?,?,?)', [
                (now, kind, tier, codec, (row or {}).get('code', 0), (row or {}).get('ttfb'), (row or {}).get('speed'))
                for kind, tier, codec, row in samples])
            db.execute('DELETE FROM probe WHERE ts < ?', (now - 90 * 86400,))
            db.execute('CREATE TABLE IF NOT EXISTS client_sample(ts INTEGER, family TEXT, method TEXT, active INTEGER)')
            db.execute('CREATE INDEX IF NOT EXISTS client_sample_ts ON client_sample(ts)')
            if poll_failed:
                db.execute('INSERT INTO client_sample VALUES(?,?,?,?)', (now, 'error', 'none', 0))
            elif clients is not None:
                db.executemany('INSERT INTO client_sample VALUES(?,?,?,?)',
                               [(now, family, method, count) for (family, method), count in clients.items()]
                               or [(now, 'idle', 'none', 0)])
            db.execute('DELETE FROM client_sample WHERE ts < ?', (now - 90 * 86400,))
    finally:
        db.close()


def history(path, hours):
    from pathlib import Path
    from contextlib import closing
    start = int(time.time()) - hours * 3600
    with closing(sqlite3.connect(Path(path).resolve().as_uri() + '?mode=ro', uri=True)) as db:
        db.row_factory = sqlite3.Row
        rows = db.execute('SELECT code,ttfb,speed FROM probe WHERE ts>=?', (start,)).fetchall()
        result = dict(hours=hours, server=summarize(rows), client_polls=0, client_poll_failures=0,
                      client_idle_polls=0, client_observations=[])
        if db.execute("SELECT 1 FROM sqlite_master WHERE name='client_sample'").fetchone():
            result['client_polls'], result['client_poll_failures'], result['client_idle_polls'] = db.execute('''
                SELECT count(DISTINCT CASE WHEN family!='error' THEN ts END),
                       count(DISTINCT CASE WHEN family='error' THEN ts END),
                       count(DISTINCT CASE WHEN family='idle' THEN ts END)
                FROM client_sample WHERE ts>=?''', (start,)).fetchone()
            result['client_observations'] = [dict(row) for row in db.execute('''SELECT family,method,sum(active) observations
                FROM client_sample WHERE ts>=? AND active>0 GROUP BY family,method ORDER BY observations DESC''', (start,))]
        return result


def record_poll(base, tok, samples, out):
    from prewarm import disk_ready
    clients = active_clients(base, tok)
    out['active_clients'] = sum(clients.values()) if clients is not None else None
    if disk_ready(64 << 20):
        record(samples, os.path.join(HERE, 'logs', 'playback.sqlite'), clients, poll_failed=clients is None)
    else:
        out['record_deferred'] = 'disk'


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--n", type=int, default=20)
    ap.add_argument("--kind", default="")
    ap.add_argument("--json", action="store_true")
    ap.add_argument('--record', action='store_true')
    ap.add_argument('--clients-only', action='store_true', help='Record anonymous playback counts without reading media')
    ap.add_argument('--history-hours', type=int, choices=range(1, 2161), metavar='1..2160')
    a = ap.parse_args()
    if a.history_hours:
        print(json.dumps(history(os.path.join(HERE, 'logs', 'playback.sqlite'), a.history_hours)))
        return 0
    if a.n <= 0:
        ap.error('n must be positive')
    from prewarm import background_io, disk_ready
    if a.clients_only:
        # Client-only sampling reads Emby /Sessions and writes the local metrics DB.
        # It does not touch media bytes, so uploads must not defer it.
        out = {}
        if disk_ready(64 << 20):
            record_poll(*emby(), [], out)
        else:
            out['deferred'] = 'disk'
        print(json.dumps(out))
        return 0
    try:
        import prewarm_daemon
        token = prewarm_daemon.cfg().get("emby_token", "")
        # 2026-12-23：只认「媒体库扫描」这一个闸门。上传（pc_upload/pc_worker/gha）几乎 24h 在跑，
        # 旧口径 prewarm_busy() 把上传也当繁忙 → 每小时采样从 12-22 12:13 起连续被 defer，起播基线断了 32h。
        # 本探测每小时只读 2×1MiB，对上传带宽可忽略，故上传不再 defer。
        if not token or prewarm_daemon.emby_scan_state(token) != "Idle":
            print(json.dumps({'deferred': 'scan_busy'}) if a.json else '媒体库扫描运行中，推迟媒体探测')
            return 0
    except Exception:
        print(json.dumps({'deferred': 'playback_path_busy_unknown'}) if a.json else '无法确认扫描状态，推迟媒体探测')
        return 0
    with background_io() as acquired:
        if not disk_ready(64 << 20):
            print(json.dumps({'deferred': 'disk'}) if a.json else '磁盘余量不足，推迟采样')
            return 0
        if not acquired:
            out = {'deferred': 'background_io'}
            print(json.dumps(out) if a.json else '后台读任务繁忙，推迟媒体探测')
            return 0
        return run(a)


def run(a):
    from prewarm import disk_ready

    base, tok = emby()
    res = []
    samples = []
    for it in pick(a.n, a.kind):
        if not disk_ready(64 << 20):
            break
        source = QG.select_media_source(it)
        video = QG.first_video_stream(source.get('MediaStreams'))
        tier = tier_canon(video['Width'], video['Height']) if video.get('Width') and video.get('Height') else 'unknown'
        x = probe_item(base, tok, it)
        samples.append((it.get('Type', 'unknown'), tier, video.get('Codec', 'unknown'), x))
        if x and x["code"] in (200, 206):
            res.append(x)
    out = summarize([sample[-1] for sample in samples])
    if a.record:
        record_poll(base, tok, samples, out)
    if not res:
        print(json.dumps(out) if a.json else '没有成功样本')
        return 1
    if a.json:
        if not a.record:
            out["samples"] = res[:10]
        print(json.dumps(out, ensure_ascii=False))
    else:
        print("=== 起播基线（%d 个真实条目）===" % out["n"])
        print('  成功 %(n)d/%(attempts)d，首字节中位 %(ttfb_median).3fs，P95 %(ttfb_p95).3fs' % out)
        print("  首段吞吐    中位 %.1f Mbps" % out["speed_median_mbps"])
        for x in sorted(res, key=lambda y: -y["ttfb"])[:5]:
            print("    %.3fs %6.1fMbps  %s" % (x["ttfb"], x["speed"] * 8 / 1e6, x["rel"][-60:]))
    return 0


if __name__ == "__main__":
    sys.exit(main())
