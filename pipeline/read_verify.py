#!/usr/bin/python3
"""读回验证：证明「这一条真的读得出来」，并且把结论记在独立台账里。

为什么单独一张表
----------------
`resource_state` 每次 --scan 都是「建影子表 → 换表」，写进那一列会被重建抹掉
（E264 的 note 就是这么丢的）。读回结论必须跨重建活着，所以放 `read_verify`：
  path TEXT PRIMARY KEY, ok_at INTEGER, fail_at INTEGER, err TEXT, tries INTEGER

判据（三窗口，任一处读不出来就算失败）
  头 64KB / 50% 处 64KB / 尾部 64KB
尾部单独测是因为 teldrive 的尾读最容易超时（历史问题），而尾部读不出来
等于「不能拖进度条」。

复查节奏（E421，2026-12-08）
  轮转只挑 **ok_at 早于 `RV_REVERIFY_DAYS`（默认 7 天）** 的条目；不到期就空手退出。
  首次验证（无记录）与坏片 6h 重试不受影响。此前兜底分支没有时间条件，
  unit 实际 7×24 在跑（24h 12.9h），每次 64KB 探针会拉 16MiB 分片
  （teldrive cache.disk.chunk-size），全天约 500GB Telegram 读并把 6GB
  缓存整轮冲掉，prewarm 的头部活不过一小时。

用法
  python3 read_verify.py --rel "<rel>"        # 验一条（入库后调用）
  python3 read_verify.py --backfill 200       # 轮转验最久没验过的 200 条
  python3 read_verify.py --stats              # 覆盖率 + 失败清单
  python3 read_verify.py --retry              # 只重验失败过的
"""
import argparse
import json
import os
import sqlite3
import subprocess
import sys
import random
import urllib.request
from prewarm import background_io, disk_ready
from contextvars import ContextVar

_batch_locked = ContextVar('read_verify_batch_locked', default=False)
import time

HERE = os.path.dirname(os.path.abspath(__file__))
DB = os.path.join(HERE, "tg.db")
ROOT = os.path.join(os.path.dirname(HERE), "mnt", "embytg")
CHUNK = 64 * 1024
READ_TIMEOUT = int(os.environ.get("READ_VERIFY_TIMEOUT", "25"))
# E376：挂载单元被 pipeline 重启（一天十几次，ExecStop 到挂回约 6s）时，
# 落在窗口里的探针必然拿到 ENOTCONN。这不是文件的问题，不能记成 fail_at。
MOUNT_ERR_MARKS = ("Errno 107", "Transport endpoint is not connected",
                   "Transport endpoint is not connected")
MOUNT_RETRY_WAIT = int(os.environ.get("RV_MOUNT_RETRY_WAIT", "5"))
MOUNT_RETRY_N = int(os.environ.get("RV_MOUNT_RETRY_N", "3"))

# E421（2026-12-08）：**整库复查窗口。**
# 兜底分支原来不带任何时间条件，「最久没验的 N 条」永远非空 → 这个 unit 从不休息
# （实测 24h 53 轮 / 12.9h 在跑，24,887 条整库每 ~2.6 天读一遍）。代价被严重低估：
# 每个探针是 3 个 64KB range，而 teldrive 的 cache.disk.chunk-size=16MiB —— 一个
# 64KB 探针要拉 16MiB 分片，一轮 400 条 = 19.2GB Telegram 读，全天约 500GB
# （vnstat rx 今日 1.04TB，媒体下载只有 ~320GB）。这些读还会把 6GB 磁盘缓存整轮
# 冲掉：prewarm 预热的头部活不过一小时（同一文件刚预热 0.1s、隔一小时 13.3s），
# 「起播快」实际上没生效。
# 首次验证（read_verify 无行）不受窗口影响，仍在下一轮就被验；坏片 6h 重试也不变。
# E456（2026-12-10）：**busy() 把常驻上传当重活 → 复查 3 天 111/111 轮全跳过。**
# 本机 slot1/slot2 的 gha_upload.py 是 24/7 常驻，而 busy() 见到任何上传进程就
# 放弃整轮；journalctl 里每 20 分钟一行「跳过本轮：有重活在跑（9000）」（9000 是
# `timeout` 的秒数，进程名根本没打出来）。12-03 验过的那批 12-10 18:05 就到 7 天
# 窗口 —— 到期后同样验不了。实测上传 2.7MB/s 在跑时挂载 head 探针 367–1381ms，
# 超时阈值是 25s（复读 150s），原判据「带宽被抢→假失败」的前提（1.2MB/s 的 PC 线）
# 已不成立。改为：只有 repair_from_tg.py（同挂载写回）硬拦；上传在跑时进 canary
# 模式（限条数、争用类失败不记账）。
REVERIFY_DAYS = float(os.environ.get("RV_REVERIFY_DAYS", "7"))

# E493（2026-12-11）：幽灵行清理的宽限。read_verify 是 append 语义：删片/改名
# 只有 drop_old.py 与 pertitle_migrate.py 会同步这张表，其余删台账的路径
# （requeue_dead / pertitle_normalize / upgrade_episodes / quarantine_broken /
# clean_dup_items / replace_movie_from_source / series_yearfix）都不清 →
# 实测 29742 行 vs 台账 25829 行（27% 对不上）。宽限期防止把「刚验完、
# 台账还没登记」的入库行误删（那只是多一次重验，不是丢数据，但没必要）。
GHOST_GRACE_MIN = float(os.environ.get("RV_GHOST_GRACE_MIN", "120"))

# E411：Errno 5（EIO）不是「这一条坏了」的证据。rclone 在挂载被重活占满、
# 后端分片暂时取不到时会对**整片目录**回 EIO（12-07 20:53–21:12 国漫 9 条
# 一轮全是 EIO，事后 dd 每条都读得出）。这类错误要和单文件损坏分开：
# 同目录兄弟文件也读不出 = 挂载/目录层故障，不记 fail_at。
EIO_MARKS = ("Errno 5", "Input/output error")

# E456：争用类错误 = 证据是「此刻读不动」，不是「这条坏了」。canary 模式下不落库。
CONTENTION_MARKS = ("读超时", "冷读超时", "Errno 107", "Transport endpoint",
                    "Errno 5", "Input/output error", "timed out", "Timeout")


def _is_contention_err(err):
    return any(m in (err or "") for m in CONTENTION_MARKS)


def playback_active():
    gate = os.path.join(HERE, 'playback_upload_gate.py')
    if not os.path.isfile(gate):
        return False
    try:
        result = subprocess.run([sys.executable, gate, '--json'],
                                capture_output=True, text=True, timeout=10)
        return result.returncode == 75
    except (OSError, subprocess.SubprocessError, ValueError):
        return False

DDL = """
CREATE TABLE IF NOT EXISTS read_verify(
  path    TEXT PRIMARY KEY,
  ok_at   INTEGER DEFAULT 0,
  fail_at INTEGER DEFAULT 0,
  err     TEXT DEFAULT '',
  tries   INTEGER DEFAULT 0
);
CREATE INDEX IF NOT EXISTS idx_rv_ok ON read_verify(ok_at);
"""


def _exec_retry(c, sql, params=(), tries=8, base=2.0):
    """写 read_verify 时撞上「database is locked」就退避重试，别让整轮报废。

    2026-12-03（timer_audit 报 embytg-readverify×1）：12-02 18:42 一次
    `sqlite3.OperationalError: database is locked` 直接让 200 条的轮转整轮退出。
    connect(timeout=30) 只负责「等锁」，等满 30s 仍被重活占着就抛 ——
    而这条链路上游（repair/上传/对账）恰恰是长时间持锁的。一集的写入失败
    不该杀掉整轮：重试 4 次（3/6/12/24s），仍失败才抛。
    """
    delay = base
    for i in range(tries):
        try:
            c.execute(sql, params)
            c.commit()
            return True
        except sqlite3.OperationalError as e:
            if "locked" not in str(e) and "busy" not in str(e):
                raise
            if i == tries - 1:
                # 2026-12-03 实测：6 并发读时一集的锁冲突会把整轮 3000 条拖死。
                # 单条写不进去不该杀掉整轮 —— 记一行、跳过，下一轮会重新验证这集。
                print("  ! 写库放弃（锁冲突 %d 次）：%s" % (tries, str(sql)[:70]),
                      file=sys.stderr)
                return False
            # 退避加抖动：多进程同时退避会踩同一个节奏，反复撞锁。
            time.sleep(delay + random.uniform(0, delay / 2))
            delay = min(delay * 2, 20)
    return False


def conn(write=False):
    c = sqlite3.connect(DB, timeout=30)
    if write:
        c.executescript(DDL)
        c.commit()
    return c


def _is_mount_err(err):
    return any(m in (err or "") for m in MOUNT_ERR_MARKS)


def _is_eio(err):
    return any(m in (err or "") for m in EIO_MARKS)


def _dir_canary(p, timeout=15):
    """同目录兄弟文件读 4KB，用来区分「这一条坏」和「整片目录 EIO」。

    返回 True  = 目录可读（别的文件读得出 → EIO 属于本文件）
         False = 目录整片读不出（挂载/后端层，不能记成文件失败）
         None  = 目录里没有别的文件可参照（按单文件失败处理）
    """
    d = os.path.dirname(p)
    try:
        cands = [os.path.join(d, n) for n in sorted(os.listdir(d))]
    except OSError:
        return False
    tried = 0
    for q in cands:
        if q == p or not os.path.isfile(q):
            continue
        tried += 1
        try:
            r = subprocess.run(
                [sys.executable, os.path.join(HERE, "_read_probe.py"), q, "4096"],
                capture_output=True, text=True, timeout=timeout)
            if r.returncode == 0:
                return True
        except subprocess.TimeoutExpired:
            pass
        except Exception:                                    # noqa: BLE001
            pass
        if tried >= 3:
            return False
    return False if tried else None


# E426：7 天复查按次轮转三窗口（见 _rot_window）。
_ROT_WINDOWS = ("head", "mid", "tail")


def _rot_window(tries):
    """第 n 次复查只读第 n%3 个窗口。"""
    try:
        return _ROT_WINDOWS[int(tries) % len(_ROT_WINDOWS)]
    except Exception:                                      # noqa: BLE001
        return "all"


def _probe_once(p, windows="all", timeout_factor=6):
    if _batch_locked.get():
        return _read_windows(p, windows, timeout_factor)
    with background_io() as acquired:
        if not acquired or not disk_ready(48 << 20):
            raise BlockingIOError('后台读任务繁忙或磁盘余量不足')
        return _read_windows(p, windows, timeout_factor)


def _read_windows(p, windows, timeout_factor):
    """读一次：windows=all 读头/中/尾三窗口，否则只读一个窗口。返回 (ok, err)。"""
    ok, err = True, ""
    # 必须用子进程 + 硬超时：FUSE 上的读会永久阻塞，进程内 read() 没法超时，
    # 线程也救不了（线程卡在内核态）。2026-12-01 窗口审计因此卡死 12 分钟。
    cmd = [sys.executable, os.path.join(HERE, "_read_probe.py"), p, str(CHUNK),
           windows]
    try:
        r = subprocess.run(cmd, capture_output=True, text=True, timeout=READ_TIMEOUT)
        if r.returncode != 0:
            ok = False
            err = (r.stderr or "读失败").strip()[:80]
    except subprocess.TimeoutExpired:
        # 冷读会超时，热读秒开：新转进来的文件（服务端转发/刚上传）第一次
        # 拉字节要 Telegram 侧准备，实测 3.2GB 首读 27s，第二次 0.0s。
        # 只判一次会把刚修好的片子记成失败（无敌浩克/宇宙巨人就是这样）。
        # 所以超时后再给一次机会，超时预算必须按**探针点数**放大：
        # _read_probe 要读头/中/尾 3 个点，每次 seek 都会触发 rclone 取一个
        # vfs-read-chunk（32Mi，冷读 ≈25s/点），3 点冷读的物理下限就是 ~75s。
        # 2026-12-02 实测：75s 预算下 5 条「读不出」里有 4 条在 TG 侧能读到
        # 1.3MB/s —— 判据比物理下限还紧，等于把健康片记成坏片。
        try:
            r = subprocess.run(cmd, capture_output=True, text=True,
                               timeout=READ_TIMEOUT * timeout_factor)
            if r.returncode != 0:
                ok = False
                err = (r.stderr or "读失败").strip()[:80]
            else:
                err = "冷读超时，复读成功"
        except subprocess.TimeoutExpired:
            ok, err = False, "读超时 >%ds（复读仍挂死）" % (READ_TIMEOUT * timeout_factor)
    except Exception as e:                                   # noqa: BLE001
        ok, err = False, type(e).__name__ + ": " + str(e)[:50]
    return ok, err


def _probe_api(rel, windows="all", timeout=READ_TIMEOUT):
    """经 teldrive API 的 attachment 路径（?download=1，不写 varc 磁盘缓存）读窗口。

    为什么：挂载路径上的 64KB 探针会被 teldrive 放大成 16MiB 分片并写进 6GB
    varc 缓存（180 条/小时 × 16MiB ≈ 2.9GB/h）→ 预热头部活不过一小时。
    attachment 路径按 Telegram part 直读、不碰缓存也不放大，命中即算可读。
    拿不到 file_id / token / 非预期异常时返回 None → 调用方退回挂载探针。
    """
    try:
        import prewarm
        p = os.path.join(ROOT, rel)
        try:
            size = os.path.getsize(p)
        except OSError:
            return None
        if size <= 0:
            return False, "size=0"
        hit = prewarm.file_id_of(os.path.basename(rel), size)
        if not hit:
            return None
        tok = prewarm.api_token()
        if not tok:
            return None
        fid = hit[0]
        offs = []
        if windows in ("all", "head"):
            offs.append(("头", 0))
        if size > CHUNK * 3:
            if windows in ("all", "mid"):
                offs.append(("中", int(size * 0.5)))
            if windows in ("all", "tail"):
                offs.append(("尾", max(0, size - CHUNK)))
        for label, off in offs:
            end = min(size, off + CHUNK) - 1
            req = urllib.request.Request(
                "%s/v1/files/%s/content?download=1" % (prewarm.API, fid),
                headers={"Authorization": "Bearer " + tok,
                         "Range": "bytes=%d-%d" % (off, end)})
            try:
                with urllib.request.urlopen(req, timeout=timeout) as r:
                    data = r.read(CHUNK)
            except Exception as e:                          # noqa: BLE001
                return False, "api %s: %s" % (label, str(e)[:60])
            if not data:
                return False, "api %s读为空" % label
        return True, ""
    except Exception:                                       # noqa: BLE001
        return None


def verify(rel, c=None, rotate=False, contended=False):
    token = _batch_locked.set(True)
    try:
        return _verify_resource(rel, c, rotate, contended)
    finally:
        _batch_locked.reset(token)


def _verify_resource(rel, c=None, rotate=False, contended=False):
    """验一条。返回 (ok, err, ms)。写 read_verify。

    E426：rotate=True 只用于 7 天复查（targets 的兜底分支）。理由见 _rot_window：
    复查问的是「字节还在不在」，按次轮转三窗口，同一个文件每三次复查覆盖三个窗口，
    长期覆盖率不变、单次成本降到 1/3（teldrive vfs 以 16MiB 为单位，一条 48→16MiB）。
    首验（无行）与 retry 仍走三窗口 —— 上传截断/尾坏是入库当刻才有的风险。
    单窗失败一律用三窗口复探确认后才记账，假失败率不升。

    E456：contended=True（上传在跑）时，复探预算从 6×READ_TIMEOUT 收到
    2×READ_TIMEOUT，且**争用类失败不落库**（返回 ok=None）—— 宁可不验，
    也不把「线被占满」记成「这条坏了」；成功与确定性失败照常记账。
    """
    own = c is None
    if own:
        c = conn(True)
    p = os.path.join(ROOT, rel)
    # 2026-12-02（E299 后续）：文件已被删掉的路径不该在 read_verify 里留下「失败」。
    # 删片/洗版（drop_old、rclone purge）只清 teldrive+台账，不碰这张表 →
    # 下一轮 backfill 把它当「待重验」，验出来是「幽灵（路径不存在）」，
    # 契约 C5 于是把**已经删掉的文件**算成读回失败（大长今 2276 E01/E02 就是这样）。
    # 不存在 = 没有字节可验，直接删行；将来若同名文件再入库，backfill 会重新收录。
    if not os.path.exists(p):
        c.execute("DELETE FROM read_verify WHERE path=?", (rel,))
        c.commit()
        if own:
            c.close()
        return True, "已删除（清掉读回行）", 0
    t0 = time.time()
    win = "all"
    if rotate:
        try:
            row = c.execute("SELECT coalesce(tries,0) FROM read_verify WHERE path=?",
                            (rel,)).fetchone()
        except Exception:                                  # noqa: BLE001
            row = None
        win = _rot_window((row[0] if row else 0))
    factor = 2 if contended else 6

    def _probe(win_):
        res = _probe_api(rel, win_)
        if res is not None:
            return res[0], res[1], "api"
        ok_, err_ = _probe_once(p, win_, factor)
        return ok_, err_, "mount"

    ok, err, via = _probe(win)
    if not ok and win != "all":
        # 单窗失败不足以判死：先按原来的三窗口口径复探一次
        ok, err, via = _probe("all")
        if ok:
            err = ""
    if not ok and via == "api" and _is_contention_err(err):
        # API 路径的 timed out/Timeout 是传输层瞬时失败，不是「这条坏了」的证据
        # （E456 同理：此刻读不动 ≠ 字节没了）。2026-12-30 大王别慌张 S01E22 就是
        # 1 分钟前刚「读回通过」，又被一次 api 头: timed out 翻成 fail_at → 健康
        # 页 state=2 → 自愈 P1。复探一次；仍失败就退回挂载探针确认，挂载也读不出才记账。
        ok2, err2, _via2 = _probe("all")
        if ok2:
            ok, err = True, ""
        else:
            ok3, err3 = _probe_once(p, "all", factor)
            if ok3:
                ok, err = True, ""
            else:
                err = (err2 or err3 or err)[:80]
    if not ok and via == "mount" and (_is_mount_err(err) or _is_eio(err)):
        # E376：挂载重挂是秒级事件（05:00:05 stop → 05:00:11 起来）。等一小会儿
        # 再探，最多 3 次；仍挂死才记账（那种情况 mount 单元/daily_ops 会报）。
        for _ in range(MOUNT_RETRY_N):
            time.sleep(MOUNT_RETRY_WAIT)
            if not os.path.exists(p):
                break
            ok, err = _probe_once(p, "all", factor)
            if ok or not (_is_mount_err(err) or _is_eio(err)):
                break
        if not ok and _is_eio(err) and _dir_canary(p) is False:
            # E411：兄弟文件也 EIO = 目录/挂载层的瞬时故障，不是这条文件坏了。
            # 不写 fail_at（否则契约 C5 红 6h，auto_repair_dead 还会拿健康文件
            # 去重下几 GB）；本行保持原状，下一轮 backfill 自然重新验。
            if own:
                c.close()
            return True, "目录整片 EIO（挂载类，不记失败）", int((time.time() - t0) * 1000)
    if not ok and contended and _is_contention_err(err):
        # E456：争用未证实是坏片 —— 不写 fail_at，也不动 tries。
        if own:
            c.close()
        return None, err, int((time.time() - t0) * 1000)
    ms = int((time.time() - t0) * 1000)
    now = int(time.time())
    if ok:
        _exec_retry(c, "INSERT INTO read_verify(path,ok_at,fail_at,err,tries) VALUES(?,?,0,'',1) "
                       "ON CONFLICT(path) DO UPDATE SET ok_at=excluded.ok_at, err='', tries=tries+1",
                    (rel, now))
    else:
        _exec_retry(c, "INSERT INTO read_verify(path,ok_at,fail_at,err,tries) VALUES(?,0,?,?,1) "
                       "ON CONFLICT(path) DO UPDATE SET fail_at=excluded.fail_at, err=excluded.err, "
                       "tries=tries+1", (rel, now, err))
    if own:
        c.close()
    return ok, err, ms


# E456：硬拦只剩「同挂载写回」这一类；上传改为 canary（见 _match_proc）。
HARD_BUSY_MARKS = ("repair_from_tg.py",)
UPLOAD_MARKS = ("gha_upload.py", "pc_upload.py")


def _iter_cmdlines():
    for pid in os.listdir("/proc"):
        if not pid.isdigit():
            continue
        try:
            yield open("/proc/%s/cmdline" % pid, "rb").read().decode("utf-8", "ignore")
        except OSError:
            continue


def _match_proc(scan, marks):
    """第一个命中 marks 的进程 → 返回**脚本名**。

    旧实现返回 `cmdline.split("\x00")[1]`，对 `timeout 9000 python gha_upload.py`
    取到的是 "9000"（timeout 的秒数）—— 日志里「有重活在跑（9000）」就是这么来的，
    真正该看的进程名反而看不见（E456）。
    """
    try:
        for cmd in (scan or _iter_cmdlines()):
            for m in marks:
                if m in cmd:
                    for tok in cmd.replace("\x00", " ").split():
                        if m in tok:
                            return os.path.basename(tok)[:48]
                    return m
    except Exception:                                          # noqa: BLE001
        return None
    return None


def busy(scan=None):
    """同挂载写回类重活（repair_from_tg）在跑 → 整轮不验。

    2026-12-01 的教训仍然有效（3.6GB 下载抢 1.2MB/s 线 → 136 个假失败），但那条线
    已经不在了；把**常驻上传**继续算成重活，等于让复查永不发生（E456）。
    上传的影响改由 uploads_active() + canary 模式吸收。
    """
    return _match_proc(scan, HARD_BUSY_MARKS)


def uploads_active(scan=None):
    """上传在跑 → canary 模式：照验，但争用类失败不记账。"""
    return _match_proc(scan, UPLOAD_MARKS)


def prune_ghosts(c, grace_min=None, chunk=500):
    """删掉台账里已不存在的 read_verify 行，返回删除条数。

    判据只有一条，与 verify() 的 ENOENT 分支（E299）完全一致：
    **不在 resource_state 里 = 没有字节可验**。放宽限是为了放过
    「刚验完、台账还没写进去」的入库行（replace_movie_from_source 先验 tmp
    再登记，中间有几十秒窗口）。

    为什么必须在挑活之前清：兜底复查分支按 `ok_at ASC` 最久优先挑，
    幽灵行的 ok_at 停在删片那天，永远排在最前面 —— 实测
    `targets(c,'backfill',60)` 里 16 条是幽灵（27%），canary 每轮 60 条的
    预算三成花在死路径上，真片子的 7 天复查被挤后。
    """
    grace = GHOST_GRACE_MIN if grace_min is None else grace_min
    cut = int(time.time() - grace * 60)
    total = 0
    while True:
        rows = c.execute(
            "SELECT v.path FROM read_verify v WHERE NOT EXISTS "
            "(SELECT 1 FROM resource_state r WHERE r.rel = v.path) "
            "AND coalesce(v.ok_at, 0) < ? LIMIT ?", (cut, chunk)).fetchall()
        if not rows:
            break
        c.executemany("DELETE FROM read_verify WHERE path=?", rows)
        c.commit()
        total += len(rows)
    return total


def targets(c, mode, n):
    if mode == "retry":
        # 只重试视频：read_verify 里可能残留侧车（.nfo/-poster.jpg）的记录，
        # 那些是早先手工验过的；读不出来也不代表字节丢了（2026-12-02 E297 更正：
        # 当时归因为「挂载刷新滞后」，实为 hash_enabled=true 让 close 报 EIO，已修），
        # 收进 C5 会让「读不出」这个数字失去意义（实测 6 → 32 条）。
        # E493：JOIN 台账 —— 幽灵行（文件已删）没有字节可重试，
        # 挑出来只会白占一个重试名额（它会被 verify() 的 ENOENT 分支删掉）。
        rows = c.execute(
            "SELECT v.path FROM read_verify v JOIN resource_state r ON r.rel=v.path "
            "WHERE v.fail_at>v.ok_at AND ("
            " v.path LIKE '%.mp4' OR v.path LIKE '%.mkv' OR v.path LIKE '%.ts'"
            " OR v.path LIKE '%.mov' OR v.path LIKE '%.m4v') "
            "ORDER BY v.fail_at DESC LIMIT ?", (n,)).fetchall()
        return [(r[0], False) for r in rows]
    # 刚失败过的 6 小时内不再重验：坏文件每条要 25–60 秒（读超时），
    # 不排除的话每 20 分钟一轮都会把它们重新挑出来，200 条的预算全耗在
    # 同一批修不好的文件上（实测：连续三轮回合失败数不变，覆盖度却几乎不涨）。
    rows = c.execute(
        "SELECT r.rel FROM resource_state r LEFT JOIN read_verify v ON v.path=r.rel "
        "WHERE (r.rel LIKE '%.mp4' OR r.rel LIKE '%.mkv' OR r.rel LIKE '%.ts' "
        "OR r.rel LIKE '%.mov' OR r.rel LIKE '%.m4v') AND "
        # E376：ENOTCONN 是挂载重挂的瞬时状态，和「坏文件要 25-60s」不同类 ——
        # 不受 6h 冷却限制，下一轮就重验（挂载已在，读一次 0.1s）。
        "(v.path IS NULL OR (v.ok_at=0 AND (coalesce(v.fail_at,0) < ? "
        " OR v.err LIKE '%Errno 107%'))) "
        "ORDER BY (v.err LIKE '%Errno 107%') DESC, coalesce(v.ok_at,0) ASC LIMIT ?",
        (int(time.time()) - 6 * 3600, n)).fetchall()
    if rows:
        return [(r[0], False) for r in rows]
    # 全部验过一轮 → 只挑**已到期**的（ok_at 早于复查窗口）。
    # E421：不带 ok_at 条件的「最久没验的 N 条」永远非空，unit 就永不休息。
    cut = int(time.time() - REVERIFY_DAYS * 86400)
    # E493：JOIN 台账。这里是幽灵行唯一的入口（它们 ok_at 最老、排最前），
    # 不 JOIN 就等于每轮拿三成名额给已经不存在的文件。
    rows = c.execute(
        "SELECT v.path FROM read_verify v JOIN resource_state r ON r.rel=v.path "
        "WHERE v.ok_at>0 AND v.ok_at<? ORDER BY v.ok_at ASC LIMIT ?", (cut, n)).fetchall()
    return [(r[0], True) for r in rows]     # 到期复查：按次轮转单窗口（E426）


def stats(c):
    # E421：只统计**台账里还在**的路径。read_verify 是 append 语义，删片/洗版
    # 不碰这张表；幽灵行攒到 287 条时覆盖率报成 101.2%（25181/24894）——
    # 分母是台账、分子是历史，两个集合不同，这个数已经没有意义了。
    # 幽灵行本身由 verify() 读到「路径不存在」时删除（E299），这里只修口径。
    live = "FROM read_verify v JOIN resource_state r ON r.rel=v.path"
    total = c.execute("SELECT count(*) " + live).fetchone()[0]
    ok = c.execute("SELECT count(*) " + live + " WHERE v.ok_at>v.fail_at").fetchone()[0]
    bad = c.execute(
        "SELECT count(*) " + live + " WHERE v.fail_at>v.ok_at AND ("
        " v.path LIKE '%.mp4' OR v.path LIKE '%.mkv' OR v.path LIKE '%.ts'"
        " OR v.path LIKE '%.mov' OR v.path LIKE '%.m4v')").fetchone()[0]
    led = c.execute("SELECT count(*) FROM resource_state").fetchone()[0]
    return {"台账": led, "验过": total, "可读": ok, "失败": bad,
            "覆盖": round(100.0 * ok / led, 1) if led else 0.0}


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--rel")
    ap.add_argument("--backfill", type=int, default=0)
    ap.add_argument("--retry", action="store_true")
    ap.add_argument("--stats", action="store_true")
    ap.add_argument("--prune-ghosts", action="store_true",
                    help="清掉台账里已不存在的 read_verify 行（E493），只报条数")
    # 2026-12-03：这个参数从来没被实现过（代码里搜不到使用处），
    # 1/4/6 三档实测吞吐完全一样（899 / 934 / 933 条/轮）——瓶颈是挂载冷读延迟。
    # 保留参数只为兼容旧调用，显式提示，免得再有人以为加并发能提速。
    ap.add_argument("--workers", type=int, default=1,
                    help="（未实现，忽略）并发读的瓶颈是 rclone 冷读，不是 CPU")
    ap.add_argument("--force", action="store_true",
                    help="忽略写回硬拦与 canary 争用判定，按严格口径验（会摘到假失败）")
    ap.add_argument("--contended-max", type=int, default=0,
                    help="上传在跑时本轮最多验多少条（默认 0，完全让出媒体读取）")
    ap.add_argument("--contended-abort", type=int, default=3,
                    help="canary 模式连续争用类失败到这个数就收手（默认 3）")
    ap.add_argument("--max-seconds", type=float, default=1500,
                    help="本轮墙钟预算：到点干净收尾（E298：别让 systemd 的 "
                         "TimeoutStartSec=1800 中途 kill 掉整轮）")
    a = ap.parse_args()
    if not (a.rel or a.stats or a.prune_ghosts or a.backfill or a.retry):
        ap.print_help()
        return 0
    if playback_active() and not a.stats and not a.prune_ghosts:
        print('播放正在进行，延后读回验证')
        return 0
    if a.rel or a.stats or a.prune_ghosts:
        return run(a)
    with background_io() as acquired:
        if not acquired or not disk_ready(48 << 20):
            print('后台读任务繁忙或磁盘余量不足，延后读回验证')
            return 0
        token = _batch_locked.set(True)
        try:
            return run(a)
        finally:
            _batch_locked.reset(token)


def run(a):

    c = conn(True)
    if a.rel:
        ok, err, ms = verify(a.rel, c)
        print(("OK  " if ok else "FAIL") + " %s (%d ms) %s" % (a.rel[-50:], ms, err))
        return 0 if ok else 1

    if a.prune_ghosts:
        # E493：一次性/排障用；日常由 backfill 每轮自动清。
        n = prune_ghosts(c)
        print("幽灵行 %d 条（台账里已无此路径）已清" % n, flush=True)
        c.close()
        return 0

    if a.stats:
        s = stats(c)
        print("  台账 %d / 验过 %d / 可读 %d / 失败 %d / 覆盖 %.1f%%"
              % (s["台账"], s["验过"], s["可读"], s["失败"], s["覆盖"]))
        for r in c.execute(
                "SELECT path, err FROM read_verify WHERE fail_at>ok_at AND ("
                " path LIKE '%.mp4' OR path LIKE '%.mkv' OR path LIKE '%.ts'"
                " OR path LIKE '%.mov' OR path LIKE '%.m4v') "
                "ORDER BY fail_at DESC LIMIT 20"):
            print("   ✗ %s | %s" % (r[0][-56:], r[1]))
        c.close()
        return 0

    n = a.backfill or (200 if a.retry else 0)
    if not a.rel:
        b = busy()
        if b and not a.force:
            print("跳过本轮：同挂载写回在跑（%s）" % b, flush=True)
            c.close()
            return 0
    # E456：上传常驻不再让整轮空转；改成 canary 模式（限条数 + 争用不记账）。
    contended = None if a.force else uploads_active()
    cap = n
    if contended:
        cap = max(0, min(n, a.contended_max))
        if cap <= 0:
            print("上传在跑（%s）→ 本轮完全让出媒体读取" % contended, flush=True)
            c.close()
            return 0
        print("上传在跑（%s）→ canary 模式：本轮最多 %d 条，争用类失败不记账"
              % (contended, cap), flush=True)
    # E493：挑活之前先清幽灵行 —— 否则它们按 ok_at 最久优先占住名额。
    ghosts = prune_ghosts(c)
    if ghosts:
        print("清掉幽灵行 %d 条（台账里已无此路径）" % ghosts, flush=True)
    todo = targets(c, "retry" if a.retry else "backfill", cap)
    if not todo:
        row = c.execute("SELECT min(ok_at) FROM read_verify WHERE ok_at>0").fetchone()
        oldest = int((row or [0])[0] or 0)
        nxt = oldest + REVERIFY_DAYS * 86400
        print("无到期项（复查窗口 %.0f 天；最早 ok_at %s，下次到期 %s）"
              % (REVERIFY_DAYS,
                 time.strftime("%m-%d %H:%M", time.localtime(oldest)) if oldest else "无",
                 time.strftime("%m-%d %H:%M", time.localtime(nxt)) if oldest else "无"),
              flush=True)
        c.close()
        return 0
    print("待验 %d 条" % len(todo), flush=True)
    bad = 0
    # E298：每轮自动验，跑满 200 条在慢盘上会超过 systemd 的 TimeoutStartSec=1800
    # 被 SIGTERM 杀掉（2026-12-01 20:17–22:47 连杀 6 轮，每轮都白跑一半）。
    # 到点自己收手：进度是逐条 commit 的，下一轮接着往后验。
    t0 = time.time()
    done = 0
    contended_hits = 0
    next_check = time.monotonic() + 5
    for i, (rel, rot) in enumerate(todo, 1):
        if playback_active() and not a.force:
            print('播放已开始，本轮停止读回验证')
            break
        if not disk_ready(48 << 20):
            print('磁盘余量不足，本轮停止')
            break
        if not a.force and time.monotonic() >= next_check:
            next_check = time.monotonic() + 5
            if busy():
                print('挂载写回开始，本轮停止')
                break
            if not contended:
                contended = uploads_active()
        if contended and i > max(1, a.contended_max):
            print('本轮已达到上传争用期间的读回上限')
            break
        if a.max_seconds and time.time() - t0 > a.max_seconds:
            print("  ⏹ 预算 %.0fs 用尽，本轮停在 %d/%d（累计失败 %d）"
                  % (a.max_seconds, i - 1, len(todo), bad), flush=True)
            done = i - 1
            break
        ok, err, ms = verify(rel, c, rotate=rot, contended=bool(contended))
        if ok is None:
            # E456：争用类失败不记账；连续几条读不动说明线/后端正忙，本轮收手。
            contended_hits += 1
            print("  ⏸ 争用未记账 %s | %s" % (rel[-56:], err), flush=True)
            if contended_hits >= a.contended_abort:
                print("  ⏹ 连续争用 %d 条 → 提前收手（本轮 0 条假失败）"
                      % contended_hits, flush=True)
                break
            continue
        done = i
        if not ok:
            bad += 1
            print("  ✗ %s | %s" % (rel[-56:], err), flush=True)
        if i % 100 == 0:
            print("  … %d/%d 失败 %d" % (i, len(todo), bad), flush=True)
    s = stats(c)
    print("== 本轮 %d 条，失败 %d，争用 %d ==  覆盖 %d/%d (%.1f%%)"
          % (done, bad, contended_hits, s["可读"], s["台账"], s["覆盖"]))
    c.close()
    return 0


if __name__ == "__main__":
    sys.exit(main())
