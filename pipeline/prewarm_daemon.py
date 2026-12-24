#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""prewarm_daemon.py — 「ffprobe 多线程」在本项目的安全落地形态（运维任务 2026-11-10）

【用户指令】「ffprobe 我看网上评论说可以启动多线程，我们有启动多线程吗？如果有请以后都打开」

【为什么不是去改 Emby】（AGENTS §6：别人方案必须结合本机后端判断）
- 网上「多线程」有三种含义：
  ① ffprobe 内部 -threads 0（codec 解码线程）——本机每条 argv 都已经带，本来就是开的，且探测瓶颈是 I/O 不是 CPU。
  ② Emby 库扫描并行线程 —— 官方 Luke「there's no setting for it」(topic/26846)、
     功能请求帖 topic/113927 TL;DR「Library parallel scanning is not the same as FFMPEG multithreading」；
     本机 4.10.2.0 实测 /System/Configuration / ScheduledTask / openapi.json 全部无相关字段（0 次）。
  ③ 外部并发预热 —— **这个我们能开，就是本脚本**。
- Emby 官方没有并行扫描开关；Jellyfin 才有。硬改 Emby 只能上 StrmAssistant PRO（付费/闭源，
  E010 已一票否决：4.10.2.0 需 PRO、arm64 已知崩溃、且并发读会打爆 teldrive→TG 后端）。
- E001 血泪：full vfs-cache 下并发 ffprobe 打爆 teldrive → FUSE 挂起 → Emby 硬编码 60s 超时
  → 失败不落库 → 下轮重扫死循环。2026-11-10 12:28 实测仍有单个 ffprobe.real 卡
  D(folio_wait_bit_common) 9+ 分钟、kill -9 都收不掉。**并发度必须受控**。

【本脚本做什么】
把「多线程」放在 Emby 之外：并发跑 ffprobe 填 E011 shim 缓存，让 Emby 后续扫描
变成缓存命中（87ms/条）而不是真探（2-3s/条）。这是唯一在本环境被实测验证过的提速路径
（prewarm_ffprobe.sh 实测 38 集 refresh 130s→30s，4 倍）。

【五道闸门（缺一不跑，防止重演 E001）】
  G1 Scan media library 非 Running（Emby 在扫时不抢 FUSE）
  G2 无 apply / --force-pack / 其它 prewarm 在跑
  G3 只处理缓存未命中的冷文件，且本次最多 MAX_FILES 条
  G4 并发固定 CONCURRENCY（默认 4，非 8：TG 后端高延迟，E010 建议 2-4）
  G5 单文件硬超时 TIMEOUT 秒 + 记录超时文件到 skip 清单（下次跳过，不反复卡）

用法:
  /usr/bin/python3 prewarm_daemon.py --once          # 跑一轮（可挂 cron）
  /usr/bin/python3 prewarm_daemon.py --scan          # 只报告冷文件数，不探测
  /usr/bin/python3 prewarm_daemon.py --once --max 40 --concurrency 4
不改 Emby / 不写库 / 不重启 / 不触发扫描 / 不联网拉媒体字节（ffprobe 走 rclone writes 冷路径）。
"""
import argparse
import glob
import hashlib
import json
import os
import sqlite3
import subprocess
import sys
import time
import urllib.request
from prewarm import background_io, disk_ready

ROOT = "/opt/embytg"
MNT = os.path.join(ROOT, "mnt/embytg")
CACHE = "/var/lib/docker/volumes/embytg_embydata/_data/mediainfo/cache"
EMBY_LOG = "/var/lib/docker/volumes/embytg_embydata/_data/logs/embyserver.txt"
STATE = "/opt/embytg/pipeline/.prewarm_state.json"
DB = os.path.join(ROOT, "pipeline/tg.db")
# 全量扫描兜底间隔：台账之外落盘的文件（手工拖入/秒转未登记/换字节）最迟这么久被发现。
FULL_EVERY = int(os.environ.get("PREWARM_FULL_EVERY", "21600"))
REAL = "/bin/ffprobe.real"

# 与 Emby MediaProbeManager 逐字一致（key 才能命中，prewarm_ffprobe.sh 已实证）
ARGV = ["-threads", "0", "-v", "info", "-print_format", "json",
        "-show_streams", "-show_chapters", "-show_format", "-show_data"]
VIDEO_EXT = (".mp4", ".mkv", ".avi", ".ts", ".mov")


def log(s):
    print("[%s] %s" % (time.strftime("%F %T"), s), flush=True)


# E679：跳过行去重（与 E657/E667 同口径）
# 实测 prewarm_daemon.log 10,632 行里 10,287 行（96.8%）是「本轮跳过」：
# 上传在飞时 pc_upload/pc_worker 每 10 分钟都被 G2/busy 挡住，同一句重复 18h。
# 同一 key(reason) 只在「首次 / 变因 / 每 SKIP_HEARTBEAT_SEC 心跳」打一行；
# 成功过一轮（G1/G2 PASS）就清状态，下次跳过立刻可见。
SKIP_STATE = os.path.join(ROOT, "pipeline", "cache", "prewarm_skip_seen.json")
SKIP_STATE_ENV = "EMBYTG_PREWARM_SKIP_SEEN"
SKIP_HEARTBEAT_SEC = float(os.environ.get("PREWARM_SKIP_HEARTBEAT_SEC", "21600"))


def skip_state_path():
    return os.environ.get(SKIP_STATE_ENV) or SKIP_STATE


def _load_skip_stat():
    try:
        with open(skip_state_path(), encoding="utf-8") as fh:
            d = json.load(fh)
    except Exception:                                      # noqa: BLE001
        return {}
    k = d.get("k") if isinstance(d, dict) else None
    return k if isinstance(k, dict) else {}


def _save_skip_stat(keys):
    p = skip_state_path()
    try:
        import quality_gate as QG
        why = QG._blocked_in_test(SKIP_STATE_ENV, p)
    except Exception:                                      # noqa: BLE001
        why = None
    if why:
        sys.stderr.write("prewarm_daemon: " + why + "\n")
        return
    try:
        os.makedirs(os.path.dirname(p), exist_ok=True)
        # 只保留最近 8 个原因，防止状态文件随变因无限长
        keys = dict(sorted(keys.items(), key=lambda kv: kv[1].get("ts", 0))[-8:])
        tmp = p + ".tmp.%d" % os.getpid()
        with open(tmp, "w", encoding="utf-8") as fh:
            json.dump({"k": keys}, fh, ensure_ascii=False, sort_keys=True)
        os.replace(tmp, p)
    except OSError:
        pass


def skip_log(key, msg, now=None, sig=None):
    """同一跳过原因只在首次/变因/心跳到期时 print；不同原因各自计时。

    E681：判「变因」必须用稳定的 sig，不能用 msg —— 生产 G2 的 msg 里嵌了
    当轮 busy 计数（2↔4 每轮交替），msg 保持不等 → 每 10 分钟重印一遍，
    去重形同虚设。sig 不传时退回 msg（旧行为/旧状态兼容）。
    """
    now = time.time() if now is None else now
    sig = msg if sig is None else sig
    keys = _load_skip_stat()
    prev = keys.get(key) or {}
    prev_sig = prev.get("sig", prev.get("msg"))
    same = prev_sig == sig
    age = now - float(prev.get("ts") or 0)
    if same and age < SKIP_HEARTBEAT_SEC:
        return False
    keys[key] = {"sig": sig, "msg": msg, "ts": now}
    _save_skip_stat(keys)
    if same:
        log("（已连续跳过 %.1fh，同一原因不重复打印）%s" % (age / 3600.0, msg))
    else:
        log(msg)
    return True


def skip_reset():
    """成功通过闸门（真的动手/走到 G3）后清掉跳过记忆：下次被挡要立刻打出来。"""
    if _load_skip_stat():
        _save_skip_stat({})



def cfg():
    return json.load(open(os.path.join(ROOT, "config.json"), encoding="utf-8"))


def emby_scan_state(tok):
    try:
        r = urllib.request.Request("http://127.0.0.1:8096/ScheduledTasks",
                                   headers={"X-Emby-Token": tok})
        with urllib.request.urlopen(r, timeout=10) as f:
            tasks = json.loads(f.read())
        t = next((x for x in tasks if x.get("Name") == "Scan media library"), {})
        return t.get("State", "?")
    except Exception:
        return "?"


def busy_agents():
    """只认真正的 python/docker 进程，排除 shell -c / timeout 包装 / 自身进程树。

    踩坑 12:38：`timeout 600 /usr/bin/python3 prewarm_daemon.py --once` 的父 shell
    cmdline 里含 `prewarm_daemon.py --once` 字面量，被旧版算成「另一个 prewarm」→ G2 自锁。
    """
    keys = ("tgpipe.py apply", "auto_finalize.py --force-pack", "pg_dump",
            "prewarm_ffprobe.sh", "pc_upload.py", "pc_worker.py")
    n = 0
    mypid = os.getpid()
    for p in glob.glob("/proc/[0-9]*/cmdline"):
        try:
            pid = int(p.split("/")[2])
            a = [x.decode("utf8", "ignore") for x in open(p, "rb").read().split(b"\0") if x]
        except Exception:
            continue
        if not a or pid == mypid:
            continue
        # 只接受 argv[0] 是 python/docker 的实体进程；shell -c / timeout / grep 一律不算
        exe = os.path.basename(a[0])
        if not (exe.startswith("python") or exe == "docker" or exe.startswith("pg_dump")):
            continue
        s = " ".join(a)
        if any(k in s for k in keys):
            n += 1
    return n


def prewarm_busy(ignore_upload=False):
    """闸门：媒体库扫描 > 上传 > 无。

    2026-12-24：上传（pc_upload/pc_worker/tgpipe apply）24h 常驻，旧口径把它也当繁忙，
    每小时的头尾预热（prewarm.py，12×16MB）从 12-22 起 100% 被 defer（7 天 16 次暂停 0 次成功）。
    头尾预热只读 192MB/h 且是回源读、不占本机出口额度，与 playback_probe 同口径
    （2026-12-23 修）—— 只有 prewarm.py 传 ignore_upload=True；ffprobe shim/冷缓存
    重读（daemon）仍按原口径在上传期暂停。
    """
    token = cfg().get("emby_token", "")
    if not token or emby_scan_state(token) != "Idle":
        return True
    return False if ignore_upload else busy_agents() > 0


def cache_key(container_path, size):
    # 与 p0_3_ffprobe_shim.sh 完全一致：sha256(path | size | 归一化 argv)
    argv = "|" + "|".join(ARGV)
    return hashlib.sha256(("%s|%s|%s" % (container_path, size, argv)).encode()).hexdigest()


def load_state():
    try:
        return json.load(open(STATE, encoding="utf-8"))
    except Exception:
        return {}


def save_state(patch):
    st = load_state()
    st.update(patch)
    tmp = STATE + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(st, f, ensure_ascii=False, indent=1)
    os.replace(tmp, STATE)
    return st


def cache_json_count():
    try:
        return sum(1 for e in os.scandir(CACHE) if e.name.endswith(".json"))
    except OSError:
        return -1


def ledger_sig():
    """台账水位：条数 + 最新 landed_at + landed_at 缺失数。任何新落地都会推高其中一个。

    读不到库返回 None（判据随之退回全量扫描，不许把「观测不到」当「没变化」）。
    """
    try:
        con = sqlite3.connect("file:%s?mode=ro" % DB, uri=True, timeout=10)
        try:
            n, wm, null = con.execute(
                "select count(*), coalesce(max(landed_at),0), "
                "coalesce(sum(case when landed_at is null or landed_at=0 then 1 else 0 end),0) "
                "from resource_state").fetchone()
        finally:
            con.close()
        return {"n": int(n or 0), "wm": int(wm or 0), "null": int(null or 0)}
    except Exception:
        return None


def scan_plan(state, sig, cache_json, now, full_every=None):
    """决定这一轮怎么走：("skip", wm) / ("incr", wm) / ("full", wm)。

    跳过与增量的前提都是上一轮「全暖」（all_warm）。冷文件只有两个来源：
      ① 新视频落地 → 台账条数 / max(landed_at) 水位上升（增量就能覆盖，O(新片)）；
      ② 缓存条目被清 → cache/*.json 个数减少（只能全量重扫才知道哪些变冷了）。
    所以：两者都没变 = skip；只有水位上升 = incr（只查新片，不 walk 全库）；
    缓存变少 / 台账读不到 / 有 landed_at 缺失的脏行 / 兜底到期 / 时钟倒流 = full。
    全量兜底覆盖台账之外落盘的文件（手工拖入、秒转未登记、换字节）。
    """
    full_every = FULL_EVERY if full_every is None else full_every
    s = (state or {}).get("scan") or {}
    if not s.get("all_warm") or sig is None:
        return "full", 0
    wm0 = int(s.get("led_wm") or 0)
    if cache_json < 0 or cache_json < int(s.get("cache_json") or 0):
        return "full", wm0
    age = now - float(s.get("full_at") or 0)
    if age < 0 or age >= full_every:
        return "full", wm0
    grew = sig["n"] > int(s.get("led_n") or 0) or sig["wm"] > wm0
    dirty = sig.get("null", 0) != int(s.get("led_null") or 0)
    if not grew and not dirty:
        return "skip", wm0
    # landed_at 缺失的行无法用水位枚举 → 只能全量
    if dirty or sig["wm"] <= wm0:
        return "full", wm0
    return "incr", wm0


def ledger_new(since_wm, limit=500):
    """台账里 landed_at > since_wm 的新落地：[(rel, size, landed_at)] 按时间升序。"""
    con = sqlite3.connect("file:%s?mode=ro" % DB, uri=True, timeout=10)
    try:
        return con.execute(
            "with batch as (select landed_at from resource_state where landed_at > ? "
            "order by landed_at limit ?) select rel, size, landed_at from resource_state "
            "where landed_at > ? and landed_at <= (select max(landed_at) from batch) "
            "order by landed_at, rel",
            (int(since_wm), int(limit), int(since_wm))).fetchall()
    finally:
        con.close()


def ledger_cold(since_wm, limit, stats=None, now=None):
    """增量找冷文件：只查上一轮之后落地的那些集，返回 (files, new_wm)。

    不 walk 全库是本改动的全部意义（27k 文件 / 9k 目录 → 通常 3 个新片）。
    还刷不出挂载点的年轻行（FUSE dir-cache 滞后）留给下一轮；超过 2h 仍找不到
    的行按「已不在了」跳过并把水位推过去，否则一行脏台账会把增量车道永久卡住。
    """
    now = time.time() if now is None else now
    try:
        warm = {n[:-5] for n in os.listdir(CACHE) if n.endswith(".json")}
    except OSError:
        warm = None
    if stats is not None:
        stats.setdefault("incr_rows", 0)
    out, new_wm = [], int(since_wm)
    rows = ledger_new(since_wm, max(limit * 40, 400))
    for index, (rel, size, la) in enumerate(rows):
        group_end = index + 1 == len(rows) or rows[index + 1][2] != la
        if stats is not None:
            stats["incr_rows"] += 1
        host = os.path.join(MNT, rel.replace("/", os.sep))
        if not os.path.isfile(host):
            if la and la < now - 7200:      # 台账有、盘上没有：别让它卡住水位
                if group_end:
                    new_wm = int(la)
                continue
            break                           # 还刷不出来的年轻行：停在这里，下一轮再看
        # 以盘上实测 size 为准（台账 size 是上传时的值，换字节/重封装后会对不上 key）
        try:
            sz = os.stat(host).st_size
        except OSError:
            sz = int(size) if size else 0
        if not sz:
            break
        key = cache_key("/mnt/embytg/" + rel, sz)
        hit = (key in warm) if warm is not None else \
            os.path.isfile(os.path.join(CACHE, key + ".json"))
        if group_end:
            new_wm = int(la)
        if hit:
            continue
        out.append((host, "/mnt/embytg/" + rel))
        if len(out) >= limit:
            break
    return out, new_wm


def cold_files(limit, stats=None):
    skips = set()
    if os.path.isfile(STATE):
        try:
            skips = set(json.load(open(STATE, encoding="utf-8")).get("skip", []))
        except Exception:
            pass
    out = []
    if stats is not None:
        stats.update({"dirs": 0, "videos": 0, "warm": 0})
    # 缓存键一次性读成集合：原来每个视频一次 isfile()（27k 次 stat），现在 38k 个目录项读一遍。
    try:
        warm = {n[:-5] for n in os.listdir(CACHE) if n.endswith(".json")}
    except OSError:
        warm = None
    for dirpath, _dirs, files in os.walk(MNT):
        if stats is not None:
            stats["dirs"] += 1
        for fn in files:
            if not fn.lower().endswith(VIDEO_EXT):
                continue
            if stats is not None:
                stats["videos"] += 1
            host = os.path.join(dirpath, fn)
            rel = os.path.relpath(host, MNT)
            cpath = "/mnt/embytg/" + rel.replace(os.sep, "/")
            try:
                size = os.stat(host).st_size
            except OSError:
                continue
            key = cache_key(cpath, size)
            hit = (key in warm) if warm is not None else \
                os.path.isfile(os.path.join(CACHE, key + ".json"))
            if hit:
                if stats is not None:
                    stats["warm"] += 1
                continue
            if rel in skips:
                continue
            out.append((host, cpath))
            if len(out) >= limit:
                return out
    return out


def probe(host, cpath, timeout, concurrency=1):
    if not disk_ready(concurrency * (64 << 20)):
        return None
    # 必须调 /bin/ffprobe（= shim 包装层）才会写缓存；调 REAL 真身虽 rc=0 但不落缓存。
    # 12:39 实测踩过：20/20 探测成功但缓存 +0，全被误记进 skip。
    cmd = ["docker", "exec", "emby", "/bin/ffprobe", "-i", "file:" + cpath] + ARGV
    try:
        r = subprocess.run(cmd, capture_output=True, text=True, timeout=timeout)
        return r.returncode == 0 and '"streams"' in (r.stdout or "") and '"format"' in (r.stdout or "")
    except subprocess.TimeoutExpired:
        return False
    except Exception:
        return False


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--once", action="store_true")
    ap.add_argument("--scan", action="store_true")
    ap.add_argument("--max", type=int, default=40)
    ap.add_argument("--concurrency", type=int, default=4)
    ap.add_argument("--timeout", type=int, default=45)
    ap.add_argument("--full", action="store_true", help="忽略回暖结论，强制全量扫描")
    a = ap.parse_args()
    a.concurrency = max(1, min(a.concurrency, 4))
    with background_io() as acquired:
        if not acquired or not disk_ready(a.concurrency * (64 << 20)):
            skip_log("io_busy", '后台读任务繁忙或磁盘空间不足，本轮跳过')
            return
        try:
            if prewarm_busy():
                skip_log("preflight_busy", "上传或媒体库扫描正在运行，预热后台读取暂停")
                return
        except Exception:
            skip_log("preflight_busy", "无法确认上传/扫描状态，预热后台读取暂停")
            return
        return run(a)


def run(a):
    from concurrent.futures import ThreadPoolExecutor, as_completed

    c = cfg()
    tok = c["emby_token"]

    # G1/G2
    st = emby_scan_state(tok)
    if st in ('Running', '?'):
        skip_log("g1_scan", "G1 FAIL: Scan media library Running，本轮跳过（不抢 FUSE）")
        return
    busy = busy_agents()
    if busy:
        skip_log("g2_busy", "G2 FAIL: 有 %d 个 apply/force-pack/prewarm 在跑，本轮跳过" % busy,
                 sig="g2_busy")
        return
    skip_reset()
    log("G1/G2 PASS: scan=%s busy=%d" % (st, busy))

    if a.scan:
        files = cold_files(10 ** 9)
        log("SCAN: 冷文件(缓存未命中)=%d，缓存现有=%d" %
            (len(files), len(glob.glob(os.path.join(CACHE, "*.json")))))
        for h, _ in files[:10]:
            log("  " + os.path.relpath(h, MNT))
        return

    state = load_state()
    cj = cache_json_count()
    sig = ledger_sig()
    prev = (state.get("scan") or {})
    plan, wm0 = ("full", 0) if (a.full or a.scan) else \
        scan_plan(state, sig, cj, time.time())

    stats = {}
    _t0 = time.time()
    if plan == "skip":
        log("G3 SKIP: 台账 %d 条/水位 %d 与缓存 %d 均未变，无新增冷文件，不 walk 全库"
            % (sig["n"], sig["wm"], cj))
        return
    if plan == "incr":
        files, new_wm = ledger_cold(wm0, a.max, stats)
        _walk_s = time.time() - _t0
        if not files:
            save_state({"scan": {"all_warm": True,
                                 "full_at": prev.get("full_at") or time.time(),
                                 "cache_json": cj,
                                 "led_n": sig["n"], "led_wm": new_wm,
                                 "led_null": sig.get("null", 0),
                                 "dirs": prev.get("dirs"), "videos": prev.get("videos"),
                                 "incr_runs": int(prev.get("incr_runs") or 0) + 1},
                        "last_incr_run": time.strftime("%F %T")})
            log("G3 INCR: 新增落地 %d 行全部已缓存（水位 %d→%d，%.1fs），无需预热"
                % (stats.get("incr_rows", 0), wm0, new_wm, _walk_s))
            return
        log("G3 INCR: 新增落地里冷文件 %d 条（本轮上限 %d，%.1fs）；G4 并发=%d；G5 超时=%ds"
            % (len(files), a.max, _walk_s, a.concurrency, a.timeout))
        _incr_wm = new_wm
    else:
        files = cold_files(a.max, stats)   # G3 全量
        _walk_s = time.time() - _t0
        _incr_wm = (sig or {}).get("wm")
        if not files:
            save_state({"scan": {"all_warm": True, "full_at": time.time(),
                                 "cache_json": cj,
                                 "led_n": (sig or {}).get("n"), "led_wm": (sig or {}).get("wm"),
                                 "led_null": (sig or {}).get("null"),
                                 "dirs": stats.get("dirs"), "videos": stats.get("videos")},
                        "last_full_run": time.strftime("%F %T")})
            log("G3: 无冷文件，全部已缓存（%s 目录 / %s 文件，全量 %.1fs）。无需预热。"
                % (stats.get("dirs"), stats.get("videos"), _walk_s))
            return
        log("G3 PASS: 冷文件 %d 条（本轮上限 %d，全量 %s 目录 %.1fs）；G4 并发=%d；G5 单文件超时=%ds"
            % (len(files), a.max, stats.get("dirs"), _walk_s, a.concurrency, a.timeout))
    before = len(glob.glob(os.path.join(CACHE, "*.json")))
    ok = timeout_list = deferred = busy_deferred = 0

    def gated_probe(host, cpath):
        # 2026-12-16（E664）：G1/G2 原来只在 run() 开头判一次；40 条批次用 4 线程跑
        # 数十秒~几分钟，上传/扫描中途开始后剩余条照旧冷读。每条 probe 前复判，
        # 中途开始即返回 'busy'（不读 FUSE、不计失败、不推水位）。
        try:
            if prewarm_busy():
                return "busy"
        except Exception:                                      # noqa: BLE001
            return "busy"
        return probe(host, cpath, a.timeout, a.concurrency)

    with ThreadPoolExecutor(max_workers=a.concurrency) as ex:
        futs = {ex.submit(gated_probe, h, cp): (h, cp) for h, cp in files}
        for f in as_completed(futs):
            h, cp = futs[f]
            try:
                good = f.result()
            except Exception:
                good = False
            if good == "busy":
                busy_deferred += 1
            elif good is None:
                deferred += 1
            elif good:
                ok += 1
            else:
                timeout_list += 1
    if deferred:
        log('磁盘余量不足，延后 %d 条，保留原水位' % deferred)
        return
    if busy_deferred:
        log('上传或媒体库扫描中途开始，停止后续 %d 条冷读，保留原水位' % busy_deferred)
        return
    after = len(glob.glob(os.path.join(CACHE, "*.json")))

    # G5：超时/失败的文件记入 skip，避免反复卡（本机实测存在 D 状态卡死文件）
    state = {"last_run": time.strftime("%F %T"), "ok": ok,
             "timeout": timeout_list, "cache_before": before, "cache_after": after,
             "scan": {"all_warm": False, "led_wm": _incr_wm,
                      "cache_json": cache_json_count()}, "skip": load_state().get("skip", [])}
    for h, cp in files:
        rel = os.path.relpath(h, MNT)
        if not os.path.isfile(os.path.join(CACHE, cache_key(cp, os.stat(h).st_size) + ".json")):
            if rel not in state["skip"]:
                state["skip"].append(rel)
    save_state(state)
    log("DONE: 成功=%d 超时/失败=%d 缓存 %d→%d (+%d)，skip 清单累计 %d 条"
        % (ok, timeout_list, before, after, after - before, len(state["skip"])))


if __name__ == "__main__":
    main()
