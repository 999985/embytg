#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""pc_upload.py — PC 端把本地视频上传到 TG 存储频道(多进程按 512MiB 区段并行)。
- 每区段 = 一条 TG 文档(一个 teldrive part)。
- 每区段由一个独立进程 pc_worker.py 单连接上传; 多进程并行叠加带宽
  (实测: 单进程约 0.6MB/s, 3 进程聚合约 1.9MB/s; 进程越多越快, 受代理上行/网络上限约束)。
- 逐区段落盘 manifest, 可断点续传(重跑跳过已完成段)。

用法:
  python pc_upload.py "F:\\阿里视频\\xxx.mkv" [--name 显示名.mkv] [--chunk-mib 512] [--jobs 8]
  1GB 级文件建议 --chunk-mib 64 --jobs 16；大文件可用 512MiB 分片。

产物: F:\\emby_pc\\_manifests\\<源basename>.json  (服务器登记用)
"""
import argparse, hashlib, json, os, re, signal, subprocess, sys, time, traceback
from concurrent.futures import (ThreadPoolExecutor, as_completed, wait,
                                FIRST_COMPLETED)

# 2026-11-14（E095）：账号池模块。之前用 s.replace("import hashlib", ...)
# 插入，但这行是**合并导入**（import argparse, hashlib, ...），
# 没有独立的 "import hashlib" 可匹配 → import 从未被插入 →
# 每次回填都 NameError: name 'TP' is not defined，被 except 吞掉。
# 教训：给 import 打补丁要确认目标行的确切形态，别假设一行一个模块。
import tg_pool as TP

# 档位映射只有一份（quality_tier.py）。这里手动补 sys.path：本模块会被
# 测试用 importlib 从路径直接加载，此时 runner 目录不在 sys.path 上。
_RUNNER_DIR = os.path.dirname(os.path.abspath(__file__))
if _RUNNER_DIR not in sys.path:
    sys.path.insert(0, _RUNNER_DIR)
from quality_tier import RANK as _RANK, name_label, quality_from_dims  # noqa: E402

try:
    sys.stdout.reconfigure(encoding="utf-8", errors="replace")
except Exception:
    pass

HERE = os.path.dirname(os.path.abspath(__file__))
# E216：worker 路径可注入（默认就是同目录的 pc_worker.py）。
# 早停闸门要在「慢号」现场验证，真跑一次 TG 上传代价太大，测试用假 worker 注入。
WORKER = os.getenv("TG_PC_WORKER") or os.path.join(HERE, "pc_worker.py")
MANI_DIR = os.getenv("TG_MANIFEST_DIR", os.path.join(HERE, "_manifests"))
_store_ch = (os.getenv("TG_STORE_CH", "").split(",")[0] or "").strip()
STORE_CH = int(_store_ch) if _store_ch.isdigit() else 0
# 2026-11-14（E089）：原来写死只读 TG_SESSION_STRING / _2 两个账号。
# 加了第 3、第 4 个账号后，slot3/slot4 传 --session-slot 会直接被挡：
#   "--session-slot 超出可用会话数: 2"
# 于是 slot4（Carlis）每集都上传失败重试两次后放弃，账号白加。
# 改成动态扫描所有 TG_SESSION_STRING[_N]，按 N 排序，不能写死。
SESSIONS = []
SESSIONS_BY_SLOT = {}
_extra = []
for _k, _v in os.environ.items():
    if not _k.startswith("TG_SESSION_STRING"):
        continue
    _v = (_v or "").strip()
    if not _v:
        continue
    _suffix = _k[len("TG_SESSION_STRING"):]
    if _suffix.startswith("_") and _suffix[1:].isdigit():
        _idx = int(_suffix[1:])
    elif not _suffix:
        _idx = 1
    else:
        continue                      # 形如 TG_SESSION_STRING_X 的噪声键，跳过
    _extra.append((_idx, _v))
for _idx, _v in sorted(_extra):
    SESSIONS_BY_SLOT.setdefault(_idx, _v)
    if _v not in SESSIONS:
        SESSIONS.append(_v)


def human(n):
    return "%.2f GB" % (n / 1e9) if n >= 1e9 else "%.1f MB" % (n / 1e6)


def auto_worker_timeout(chunk_bytes, mbps, floor=1800, cap=2700,
                        safety=1.8, overhead=180, min_rate=0.05):
    """E167：按「区段字节 ÷ 实测单 worker 吞吐」推算墙钟预算，而不是写死 900s。

    事故（2026-11-17）：TG 侧把单号压到 0.15–0.18 MB/s 时，一个 128MiB 区段
    物理上要 745–900s，任何抖动都越线 → 8 个区段同一秒全部 `worker 超时（900s）`、
    manifest `parts=[]`、整轮 30 分钟产出 0（当日 upload_failed 26 次）。
    固定超时把「慢但活着」和「僵死」判成同一件事，这是判据错误。

    - 无实测（mbps<=0）→ 返回 floor=1800（=128MiB @ 0.075MB/s，
      覆盖「池子值是乐观的旧样本」的情况；有测量才有资格放宽）
    - 有实测 → est×safety+overhead，夹在 [floor, cap]
    - cap 默认 2700 > worker 自己的 TG_CHUNK_DEADLINE(2400)：
      真正的僵死由 worker 的 part 级 90s×6 兜底先退出，父进程只兜「慢」。
    """
    try:
        r = float(mbps or 0)
    except (TypeError, ValueError):
        r = 0.0
    if r <= 0:
        return int(floor)
    est = (float(chunk_bytes) / 1e6) / max(float(min_rate), r)
    return int(min(cap, max(floor, est * safety + overhead)))


def _iter_completed(futs, stall_sec=0, poll=5.0):
    """按完成顺序产出 future；连续 stall_sec 秒没有新完成 → 抛 UploadStalled。

    **不能用 `as_completed(timeout=)`**：它的 timeout 是「总时长」而不是「每次等待
    的窗口」（3.13 实测：三个 future 分别在 0.5/1.2/1.9s 完成，timeout=1 在 1.0s
    就抛 TimeoutError）。用它当僵死判据，会把所有耗时超过窗口的正常上传整单掐死。

    这里用 wait(FIRST_COMPLETED) 自己滚窗口：每拿到一个完成就重置计时，
    只有「真的 N 秒一个新完成的都没有」才判僵死。
    """
    pending = set(futs)
    last = time.time()
    while pending:
        done, pending = wait(pending, timeout=poll,
                             return_when=FIRST_COMPLETED)
        if done:
            last = time.time()
            for f in done:
                yield f
            continue
        if stall_sec and stall_sec > 0 and (time.time() - last) >= float(stall_sec):
            raise UploadStalled(
                "连续 %.0fs 没有任何区段落地（%d 个仍挂着）"
                % (time.time() - last, len(pending)),
                secs=time.time() - last)


# E354（2026-12-04 21:05）：ETA 早停/尾巴僵死时主动 SIGKILL 掉在传的 worker，
# 它们的 returncode 是 -9，被 run_region_once 当「worker 报错」写进 worker.err.log，
# client_logscan 再把这条当新故障喊 P1 —— 明明是闸门按设计早停。
# 主动停机期间置真，写日志时跳过 rc<0 的收尾噪音。
_STOP = {"deliberate": False}


class JobTooSlow(RuntimeError):
    """E216：整单 ETA 超过墙钟预算 —— 不是「文件坏了」，是「这个号现在跑不完」。"""


class UploadStalled(RuntimeError):
    """E221：本轮**一个区段都没落地**且已经过了「一段的物理下限时间」——僵死，不是慢。

    2026-12-10：`secs` 记录**真正的停滞时长**（最后一次区段落地到现在），
    不能拿「整轮已跑时长」冒充 —— slot5 那次闸门按设计 600s 触发，日志却写
    「本轮 2396s 无新区段落地」，看日志的人会以为闸门坏了 4 倍。
    """

    def __init__(self, msg, secs=0.0):
        super().__init__(msg)
        self.secs = float(secs)


def stall_window(chunk_bytes, ceiling, min_rate=0.05, floor=600):
    """E221：零进展僵死判据的墙钟窗 —— 「一个区段在最慢可活速率上传完要多久」。

    事故（2026-11-27 全天）：`as_completed(futs)` 只在**有区段落地**时才评估
    E216 的整单 ETA 闸门；一旦一个区段都没落地，那段判据（done<=0 / parts<2
    直接 return False）永远不触发，只能等每个 worker 撞满 1800s 墙钟超时 ——
    实测 12 次 `ZERO_PROGRESS 0 个分片落地`，每次白占一条 lane 30 分钟、
    连池子都学不到「这个号已经死了」（零进展不给吞吐样本）。

    判据换成「零落地」这件**可观测的硬事实**：32MiB 区段在 0.05MB/s 下也只需
    671s，超过这个时间还一段没落地，就不是「慢」而是「连接已经僵了」。
    上限取 worker 墙钟预算，下限 600s（别让起步抖动判死）。
    """
    try:
        cb = float(chunk_bytes or 0)
        cap = float(ceiling or 0)
        mr = max(0.01, float(min_rate or 0.05))
    except (TypeError, ValueError):
        return 600
    if cb <= 0:
        return max(600, int(cap or 600))
    w = (cb / 1e6) / mr
    w = max(float(floor), w)
    if cap > 0:
        w = min(cap, w)
    return int(w)


def jobs_for_rate(mbps, cap, slow=0.5, mid=2.0):
    """E229：按实测吞吐收窄并发 —— 限速号上单连接比 8 并发快 3.3 倍。

    2026-11-28 10:30 现场 A/B（slot1、同一文件、3MB × N 并发，pc_worker 直传）：

        concurrency=1  合计 0.663 MB/s
        concurrency=2  合计 0.202 MB/s
        concurrency=4  合计 0.194 MB/s
        concurrency=8  合计 0.197 MB/s

    限速的瓶颈是**按连接分配的上行额度**：多开连接不增加总量，只是把同一份
    额度切碎。而切碎的代价是致命的 —— 每个 32MiB 区段都要 1000s 以上才落地，
    僵死闸门（按整轮零落地判）必然先开火，于是「慢」被判成「死」，
    一天 58 次 ZERO_PROGRESS、每次白烧 11 分钟 + 一次源站下载。

    规则：实测 <0.5MB/s → 1 个 worker；<2.0 → 2 个；更快才用满配置的并发。
    2026-12-04（E342）：上界从 1.0 抬到 2.0。slot5 现场 A/B（同一账号、
    40 分钟内）：1 并发 12/12 段、累计 0.99→1.14MB/s；8 并发 105MiB 区段
    600s 内 0 段落地（每连接被切到 ~0.14MB/s，必然撞僵死闸门）。
    1.0–2.0MB/s 这段实测就是「账号额度被限」的形状，8 并发不增加总量，
    只把每段耗时放大 8 倍；抬到 2.0 后这一档拿 2 个 worker（实测够用），
    2.0MB/s 以上才保留满并发，快号突发不受影响。
    不做「永远压低」的降档：这两个阈值远低于 E219 的健康区间（2MB/s 以上），
    快号完全不受影响；而且成功分片会立刻把 mbps 抬回真实值，自动解除收窄。
    """
    try:
        mb = float(mbps or 0)
        cp = max(1, int(cap or 1))
    except (TypeError, ValueError):
        return 1
    if mb <= 0:
        return cp
    if mb < float(slow):
        return 1
    if mb < float(mid):
        return min(cp, 2)
    return cp


def stall_window_measured(chunk_bytes, mbps, ceiling, safety=1.5, floor=600,
                          min_rate=0.05, jobs=1):
    """E229：有实测吞吐时，僵死窗按「这个号一段的真实耗时 × 安全系数」。

    事故（2026-11-28 08:05 告警「整单失败×61」，24h 内 58 次 ZERO_PROGRESS）：
    `stall_window` 的 0.05MB/s 是**硬地板**，而池里慢号的实测吞吐恰好就压在
    0.04–0.05（slot1 last 0.04 / slot4 0.05）。32MiB ÷ 0.05 = 671s，闸门 = 675s
    —— 一点余量都没有。RPC 建连、源文件 MD5、8 个 worker 争抢任何一项抖一下，
    第一段就落在 675s 之后 → 判僵死 → 失败 → 池冷却 30min → 复领同一集再撞一次。
    实测每次白烧 11 分钟（675s + 收尾）+ 一次源站下载，一天 58 次。

    判据还是「能不能落地」，但阈值必须用**刚刚实测到的这个号的速率**来算，并留
    1.5 倍余量：0.05MB/s → 1006s（< worker 墙钟 1800，来得及落地）；0.02MB/s →
    2516s 被墙钟截到 1800（真慢就按墙钟死，而不是按错的地板值死）。快号
    （≥0.1MB/s）仍被 600s 下限兜住 → 真僵死照样 10 分钟发现，不会变迟钝。

    E342（2026-12-04）：吞吐样本是**单个区段**的速率，闸门判的是「第一个区段
    落地」。N 个 worker 同时跑时，若账号额度是共享的，第一段要 N×区段耗时
    （slot5：8 并发、105MiB、1.15MB/s → 理论 730s，600s 闸门必误杀）。所以
    窗口按 jobs 放大：`chunk × jobs ÷ mbps × 1.5`。上限仍是 worker 墙钟，
    真僵死最多晚到墙钟，不会无限等。
    """
    try:
        cb = float(chunk_bytes or 0)
        cap = float(ceiling or 0)
        mb = float(mbps or 0)
        sf = max(1.0, float(safety or 1.0))
        fl = float(floor or 600)
        jb = max(1, int(jobs or 1))
    except (TypeError, ValueError):
        return 600
    if cb <= 0:
        return max(600, int(cap or 600))
    if mb <= 0:
        # 没有实测：退回硬地板口径，保持 E221 的行为
        return stall_window(cb, cap)
    w = ((cb * jb / 1e6) / max(0.01, mb)) * sf
    w = max(fl, w)
    if cap > 0:
        w = min(cap, w)
    return int(w)


def sustained_rate_mbps(mbps, job_mbps=None, job_ts=0, now=None,
                        fresh_sec=6 * 3600):
    """E650（2026-12-16）：节奏判据用「持续吞吐」而不是单区段 EWMA。

    现场（12-15 22:15 CST slot7）：上一整集 964MB/4362s = 0.229MB/s 刚成功，
    池表单区段 EWMA 仍是 0.59 —— 于是分片/并发/僵死闸门三个节奏动作都按 0.59：
    分片 70MiB、并发 2、僵死闸门 600s；实际聚合速率 0.21，第一个区段要 ~700s
    才落地 → 600s 判僵死 → ZERO_PROGRESS（近 7 天 27/69 失败，39%，首位）。
    更早（12-13/14）EWMA 因一次快爆发到 4.7-8.5MB/s，上一整集只有 0.8-6.2，
    于是 512MiB×8 并发，闸门 759-1373s，同样零落地。

    同一条规则 slow_slot.py 早就写死（E374/E500）：新鲜整集实测比 EWMA 更
    保守时取 min(EWMA, job_mbps)；6h 后的整集样本过期就不用。这里把它做成
    纯函数，供分片/并发/僵死闸门三处节奏判据共用，且与 slow_slot 同口径。
    """
    try:
        mb = float(mbps or 0)
    except (TypeError, ValueError):
        return 0.0
    if mb <= 0:
        return 0.0
    try:
        jb = float(job_mbps or 0)
        jt = float(job_ts or 0)
    except (TypeError, ValueError):
        return mb
    t = time.time() if now is None else float(now)
    if jb > 0 and jt > 0 and (t - jt) <= float(fresh_sec):
        return min(mb, jb)
    return mb


def pacing_rate_by_slot():
    """{slot: 持续吞吐} —— 文件写入/并发/闸门三处节奏判据的唯一入口（E650）。"""
    out = {}
    for r in TP.snapshot():
        try:
            out[int(r.get("slot") or 0)] = sustained_rate_mbps(
                r.get("mbps"), r.get("job_mbps"), r.get("job_ts"))
        except (TypeError, ValueError):
            continue
    return out


def watchdog_stall_secs(base, plan_gate=0, floor=600):
    """租约看门狗（兜底判据）的凝滞阈值 —— **必须晚于主判据的僵死闸门**。

    2026-12-14 15:2x 现场（slot2）：主判据按实测速率算出 `僵死闸门=943s`，
    看门狗却写死 `LEASE_STALL_SECS=900s`，于是兜底先开火退出 →
    主判据那条 E350 上界上报（`chunk/elapsed` + `cap=True`，min() 直接压到
    真实量级）永远走不到；池子只拿到「半衰」（2.856→1.43MB/s），下一轮照旧
    选 171MiB 分片，在 0.11MB/s 的号上要 25 分钟才落地 → 13:36/13:56/14:27
    连撞三次、两次白下 1.10GB。

    兜底的语义是「主判据该响却没响（进程卡在非 iter 的代码里）」，不是
    「比主判据更早判死」。主判据给了闸门就让它先说话；没给（还没进 iter /
    老调用方）才用 base。
    """
    try:
        b = float(base or 0)
        g = float(plan_gate or 0)
        fl = float(floor or 0)
    except (TypeError, ValueError):
        return 900
    return int(max(fl, b, g))


def stall_rate_bound(chunk_bytes, secs):
    """零落地 ⇒ 单连接速率必然 **< chunk/secs**（与 E350 同一口径的硬上界）。

    与 `_report_locked(cap=True)` 的 `min(旧值, 上界)` 配合才有意义：上界不是
    样本，是「T 秒里连一段都没传完」这件硬事实反推出来的天花板。
    """
    try:
        cb = float(chunk_bytes or 0)
        sc = float(secs or 0)
    except (TypeError, ValueError):
        return 0.0
    if cb <= 0 or sc <= 0:
        return 0.0
    return cb / sc / 1e6


def session_slot_no(sessions, active_sessions, session_slot=0):
    """本次上传实际用的**账号槽位**（池表按真实槽位记账，不按数组下标）。

    E342（2026-12-04）：远程节点每条 lane 只带自己那一个号，SESSIONS 长度
    永远是 1，`index+1` 恒等于 1 —— slot5/slot6 的分片自适应于是拿 slot1 的
    速率算分片（日志实测「分片自适应：slot1 0.88MB/s」出现在 slot5 的 run 里），
    分片被算成 105MiB 而不是本号的 138MiB。`--session-slot` 已给出真实槽位时
    必须优先用它。
    """
    try:
        if session_slot:
            return int(session_slot)
        # E390（2026-12-06）：远程 lane 只带一个号，`index+1` 恒等于 1 ——
        # slot4 的 8 并发于是按 slot1 的速率放行（jobs 不收窄），在 0.09MB/s
        # 的号上开 8 条连接把额度切碎，30 分钟零分片落地，事后还被记成
        # 「慢号」停摆 4 小时。RUNNER_SLOT 是 lane 的真实槽位，优先于下标。
        _rs = os.environ.get("RUNNER_SLOT", "").strip()
        if _rs.isdigit() and int(_rs) > 0:
            return int(_rs)
        if active_sessions:
            return int(sessions.index(active_sessions[0])) + 1
    except (TypeError, ValueError, IndexError):
        pass
    return 0


def _kill_workers():
    """杀掉本进程派生、还在跑的 pc_worker（E216）。

    父进程早停/失败退出后，worker 变成孤儿进程继续往存储频道灌
    **没人登记**的区段：烧 TG 配额、污染频道、下次复领还得重新扫。
    只杀 ppid==本进程 且 cmdline 含 pc_worker.py 的，不碰别人。
    """
    me = os.getpid()
    killed = []
    try:
        pids = [p for p in os.listdir("/proc") if p.isdigit()]
    except OSError:
        return []
    for pid in pids:
        try:
            with open("/proc/%s/stat" % pid, encoding="utf-8",
                      errors="replace") as f:
                ppid = int(f.read().rsplit(")", 1)[1].split()[1])
            if ppid != me:
                continue
            with open("/proc/%s/cmdline" % pid, "rb") as f:
                if b"pc_worker.py" not in f.read():
                    continue
            os.kill(int(pid), signal.SIGKILL)
            killed.append(int(pid))
        except (OSError, ValueError, IndexError):
            continue
    if killed:
        print("  已掐掉 %d 个仍在传的 worker（不留孤儿继续烧配额）" % len(killed),
              flush=True)
    return killed


def job_eta_exceeded(remaining_bytes, done_bytes, elapsed, budget,
                     min_elapsed=300, parts_done=0, min_parts=2):
    """E216：按本轮**实测已落地字节**推整单 ETA，超预算就早停。

    事故（2026-11-26 08:08，slot4）：池内 EWMA 还留着几小时前的 1.11MB/s，
    TG 实际已把这个号压到 ~0.2MB/s 聚合。1.5GB 的文件按 1800s/区段的预算跑，
    22 个区段落地后 part19/part25 各撞一次 1800s，attempt1+attempt2 共 5609s
    才收尾，产出 0 —— 一条 lane 白占 1.5 小时，而那段时间 slot2 实测 1.7MB/s。

    判据用「已落地字节」而不是池表的 mbps：池表是上一轮的样本，TG 限速是
    分钟级的，只有本轮实测说了算。manifest 本来就能续传，所以早停不丢任何
    已完成区段 —— 交回 claim，下一轮换个号复领续传即可。

    返回 True 表示「剩下的活按当前速率跑不完预算」，调用方应早停。
    """
    try:
        rem = float(remaining_bytes)
        done = float(done_bytes)
        el = float(elapsed)
        bud = float(budget)
    except (TypeError, ValueError):
        return False
    if bud <= 0 or rem <= 0 or done <= 0 or el <= 0:
        return False
    if el < float(min_elapsed) or int(parts_done) < int(min_parts):
        return False                      # 样本太少，别拿起步抖动判死
    return (rem / (done / el)) > bud


ETA_BUDGET_GUARD_SEC = 300


def eta_budget_sec(env=None):
    """整单早停预算（秒）。0 = 关闭早停（只跑不判）。

    E466（2026-12-10）：**早停闸门必须由真实墙钟推导，不能借「领片预算」。**

    旧实现 `EMBYTG_UPLOAD_ETA_BUDGET_SEC → EMBYTG_LANE_UPLOAD_BUDGET_SEC → 6000`，
    把两个不同的问题塞进一个数字：
      · 领片（gha_next3.rate_limited_max_gb）：0.22MB/s × 6000s × 0.8 ≈ 1.06GB ——
        「这单值不值得试」的规划口径；
      · 早停（这里）：「按当前实测速率，这单能不能在进程被墙钟杀掉之前跑完」。

    实测代价（2026-12-10，node2-qwen slot3/4/5）：全天 14 次 ETA_TOO_SLOW，其中 5 次
    的预计完成时间是 6029 / 6120 / 6134 / 6460 / 6983s —— 全部小于
    `TG_UPLOAD_TIMEOUT=7200` 的墙钟，却在 6000s 被判决杀；5 集（5.19GB 源站下载）
    白费，对应 5 个 key 当天仍未入库（`state_key` 全空）。6000 不是「太慢」的判据，
    它只是领片时的规划数 —— 墙钟才是物理事实。

    默认 = 墙钟 − ETA_BUDGET_GUARD_SEC（300s ≈ 一个 26-32MiB 区段在途 + manifest
    落盘的余量）。墙钟取 `TG_UPLOAD_TIMEOUT`（run_one.sh 导出，默认 7200）。
    墙钟未知/异常时回落到旧的 6000，行为不倒退。
    显式 `EMBYTG_UPLOAD_ETA_BUDGET_SEC` 优先（测试与排障仍可把它压到 2s 或 0）。
    """
    e = os.environ if env is None else env
    raw = e.get("EMBYTG_UPLOAD_ETA_BUDGET_SEC")
    if raw is not None and str(raw).strip() != "":
        try:
            return max(0, int(float(raw)))
        except (TypeError, ValueError):
            pass
    try:
        wall = float(e.get("TG_UPLOAD_TIMEOUT") or 7200)
    except (TypeError, ValueError):
        wall = 7200.0
    if wall <= 600:
        return 6000
    return int(max(600, wall - ETA_BUDGET_GUARD_SEC))



def eta_gate_enabled(session_slot):
    """Fixed-session lanes keep uploading once they have progress.

    A bound runner cannot hand a slow upload to another Telegram session.
    Applying the pool ETA early-stop there only kills useful progress and makes
    the outer retry start the same slow session again. Zero-progress stall
    detection and the outer wall-clock timeout remain active.
    """
    try:
        return int(session_slot or 0) <= 0
    except (TypeError, ValueError):
        return True


def feasible_weights(slots, weights, chunk_bytes, mbps_by_slot,
                     floor_timeout=1800, safety=0.9, min_rate_floor=0.0):
    """E173：把「一个区段在 floor 预算内物理上跑不完」的会话权重压到 0。

    事故（2026-11-18，E171 的源头）：池里四个号实测 0.06 / 2.62 / 0.96 / 0.21 MB/s，
    平滑加权轮询仍按 0.06 的权重把 5GB 级文件的分片派给 0.06 那个号 ——
    128MiB 区段要 2237s，任何抖动都越过 2700s 上限，**一个慢号就能让整轮失败**
    （`ZERO_PROGRESS 0 个分片落地`）。E171 只把失败代价砍半，这里才是不让它发生。

    判据：`chunk_bytes / mbps > floor_timeout × safety` → 该号跑不完一个区段，权重 0。
    全部不可行时**保留最快的那个**（宁可慢，不许停摆）。

    返回 (new_weights, excluded_slot_list)；无实测数据的槽位保持原权重。
    """
    try:
        n = len(weights)
    except TypeError:
        return list(weights or []), []
    slots = list(slots or [])
    w = [float(x) for x in (weights or [])]
    if not w:
        return [], []
    mbps = {}
    for s, v in (mbps_by_slot or {}).items():
        try:
            mbps[int(s)] = float(v or 0)
        except (TypeError, ValueError):
            continue
    budget = float(floor_timeout) * float(safety)
    excl = []
    for i in range(n):
        sl = slots[i] if i < len(slots) else None
        try:
            m = mbps.get(int(sl), 0.0) if sl is not None else 0.0
        except (TypeError, ValueError):
            m = 0.0
        if m <= 0 or m <= float(min_rate_floor or 0):
            continue                      # 没有实测/低于硬地板：不据此排除
        if (float(chunk_bytes) / 1e6) / m > budget:
            excl.append(sl)
            w[i] = 0.0
    if excl and not any(x > 0 for x in w):
        # 全班都跑不完：留下「最快的那个」，让上层按超时/退避去处理，绝不停摆
        best = max(range(n), key=lambda i: (mbps.get(int(slots[i]), 0.0)
                                            if i < len(slots) else 0.0, -i))
        w = [0.0] * n
        w[best] = max(0.01, float(weights[best]))
        excl = [s for j, s in enumerate(slots[:n]) if j != best]
    return w, excl


def pick_worker_timeout(explicit, slot, mbps_by_slot, chunk_bytes):
    """决定某个区段实际用的超时：显式正数优先，否则按该账号实测吞吐推算。

    单点函数，专为「槽位 → 吞吐 → 预算」这条映射加测试（下标映射错一次就会
    把快号的预算套到慢号上，症状和没改一样）。
    """
    try:
        if explicit and int(explicit) > 0:
            return int(explicit)
    except (TypeError, ValueError):
        pass
    try:
        mb = float((mbps_by_slot or {}).get(int(slot or 0), 0) or 0)
    except (TypeError, ValueError):
        mb = 0.0
    return auto_worker_timeout(chunk_bytes, mb)


def _parse_channels(spec):
    """'4413,4302' → [4413, 4302]（保序去重，非法项丢弃）。"""
    out = []
    for part in str(spec or "").replace(";", ",").split(","):
        part = part.strip()
        if not part:
            continue
        try:
            v = int(part)
        except ValueError:
            continue
        if v and v not in out:
            out.append(v)
    return out


CAP_CACHE = os.path.join(os.path.dirname(os.path.abspath(__file__)),
                         "config", "channel_caps.json")
CAP_TTL = int(os.getenv("TG_CHAN_CAP_TTL", "1800"))


# ─────────────────────────────────────────────────────────────────────
# A23（2026-12-09）：断点续传的分片有效性判据。
# 事故：manifest 按文件名复用（MANI_DIR/<basename>.json），total_size+chunk
# 相同就直接跳过已完成分片。旧消息被 drop_old/requeue_dead 删掉后，重传
# 原样把死 message_id 写回 → HTTP Range 读 part2+ 恒超时，成品读不出。
# 实测坏文件同片 message_id 跨度 29764，全库其余最大 2827（p100）。
# 这里做静态判据（跨频道 / 跨度异常 / 验活名单），纯函数便于离线回归。
# ─────────────────────────────────────────────────────────────────────
RESUME_SPAN_LIMIT = int(os.getenv("TG_RESUME_SPAN_LIMIT", "12000"))


def classify_resume_parts(parts, target_channel, live_ids=None,
                          span_limit=None):
    """筛掉失效的续传分片，返回 (keep, drop_reason)。

    parts: {part_no: {message_id, channel_id, ...}}
    target_channel: 本轮目标存储频道；分片频道不符即作废（跨频道旧消息）。
    live_ids: 该频道里确实还活着的 message_id 集合；None=跳过验活只做静态判据。
    span_limit: message_id 跨度上限，默认 RESUME_SPAN_LIMIT。
    """
    limit = int(span_limit or RESUME_SPAN_LIMIT)
    keep, drop = {}, {}
    # A23 判据：message_id 各频道独立编号，**必须按频道分组算跨度**，
    # 否则多频道轮转的正常大文件（实测 26 个）会被误判作废。
    groups = {}
    for no in sorted(parts):
        p = parts[no]
        mid = int(p.get("message_id") or 0)
        ch = int(p.get("channel_id") or target_channel or 0)
        if mid <= 0:
            drop[no] = "bad_message_id:%s" % mid
            continue
        if live_ids is not None and mid not in live_ids:
            drop[no] = "dead:%d" % mid
            continue
        groups.setdefault(ch, []).append((no, mid))
        keep[no] = p
    # 频道内跨度异常：混进旧号说明这份 manifest 已被污染 → 整批作废重传。
    # 实测坏文件频道内跨度 29764，全库其余最大 2827（按频道分组）。
    bad_groups = set()
    for ch, items in groups.items():
        ids = [m for _, m in items]
        if len(ids) >= 2 and max(ids) - min(ids) > limit:
            bad_groups.add(ch)
    if bad_groups:
        for no, p in list(keep.items()):
            ch = int(p.get("channel_id") or target_channel or 0)
            if ch in bad_groups:
                drop[no] = "span>%d@ch%d" % (limit, ch)
                keep.pop(no, None)
    return keep, drop


def _api_creds():
    """取 TG API 凭据：进程环境优先，缺失才补同机 runner.env 里的同名字段。

    E519（E517 的根因之一）：`replace_movie_from_source` 起 pc_upload 时
    环境里不一定带 TG_API_ID/HASH（换片链自己 load_env 的口径与上传口不同），
    于是 `verify_resume_parts_live` 静默降级成纯静态判据 —— 12-11 的 21 个
    死消息（跨度只有 95，静态判据放行）全被当「可续传」，登记出打不开的条目。
    凭据只有一份真源（同机 runner.env，与 tg_common.load_env 同源），只补缺、不覆盖。
    """
    api_id = int(os.getenv("TG_API_ID", "0") or 0)
    api_hash = (os.getenv("TG_API_HASH", "") or "").strip()
    if api_id and api_hash:
        return api_id, api_hash
    # 候选路径：脚本同目录 → 车道声明的 ENV（run_one.sh 里 set -a; . $ENV）
    # → 控制面农场目录。节点上 lane 的 API 凭据只在自己的 runner.env 里，
    # 不该为了「验活」把它抄到别处。
    for p in (os.path.join(HERE, "runner.env"), os.environ.get("ENV", ""),
              "/opt/embytg-runner/runner.env"):
        if not p:
            continue
        try:
            if not os.path.exists(p):
                continue
            with open(p, encoding="utf-8") as fh:
                for line in fh:
                    line = line.strip()
                    if not line or line.startswith("#") or "=" not in line:
                        continue
                    k, v = line.split("=", 1)
                    k = k.strip()
                    v = v.strip().strip('"').strip("'")
                    if k == "TG_API_ID" and not api_id and v.isdigit():
                        api_id = int(v)
                    elif k == "TG_API_HASH" and not api_hash:
                        api_hash = v
        except OSError:
            continue
        if api_id and api_hash:
            break
    return api_id, api_hash


def _tg_peer(channel_id):
    """清单/库里的 channel_id 是裸 id（4413117262），TG 侧必须 -100<裸id>。

    E519 生产实测（12-12 09:4x）：直接把裸 id 交给 `get_messages()`，telethon 当成
    `PeerUser(user_id=4413117262)` 解析，抛 `ValueError: Could not find the input
    entity` —— 12 个真分片一个都没验成，又被静默降级成静态判据。也就是说
    E517 里「21 个死消息全放行」不是凭据缺失那么简单：**这条连网验活从来没成功过**。
    频道 id 的裸/带前缀两种写法都认（与 check_parts_alive.peer_of 同一口径）。
    """
    try:
        n = abs(int(channel_id))
    except (TypeError, ValueError):
        return channel_id
    if n >= 10 ** 12:
        n -= 10 ** 12
    return -(10 ** 12 + n)


def verify_resume_parts_live(parts, target_channel, sessions, api_id, api_hash,
                             proxy=None, span_limit=None, report=None):
    """连网验活版：用任一可用 session 对分片 GetMessages，丢掉读到空的。

    返回 (keep, drop_reason)。连网失败（无 session / 全部异常）时降级为
    纯静态判据，绝不因为验活本身不可用就把好分片全删。

    E519：**降级必须留痕**。旧实现在 `not sessions` / 全异常时静默返回静态结果，
    调用方无从区分「验过了全都活着」与「根本没验」——E517 就是死消息被当活分片
    登记出打不开的条目，日志里一行都看不出来。现在把原因写进 `report["reason"]`，
    调用方据此打印并写进清单（`resume_unverified`），运维与后续审计都看得见。
    """
    rep = report if isinstance(report, dict) else {}
    static_keep, static_drop = classify_resume_parts(
        parts, target_channel, None, span_limit)
    if not static_keep:
        rep["reason"] = "static_empty"
        return static_keep, static_drop
    if not sessions:
        rep["reason"] = "no_sessions"
        return static_keep, static_drop
    if not api_id or not api_hash:
        rep["reason"] = "no_api_creds"
        return static_keep, static_drop
    # E519：**按频道分组验活**。生产清单经常跨三个存储频道（4413117262 /
    # 4302394874 / 4399400532，轮转上传），message_id 只在**本频道**内唯一。
    # 旧代码把所有 id 一股脑拿到 target_channel 里 GetMessages：①别的频道的分片
    # 全部返回 None → 好分片被判死 → 无谓重传整集；②同一个 id 在两个频道里
    # 一死一活时会被合并成一个集合，判不准。这里只按「(频道, 本频道 id 列表)」
    # 逐个查，判据仍然交给 classify_resume_parts（按频道分组算跨度）。
    groups = {}
    for no, p in static_keep.items():
        ch = int(p.get("channel_id") or target_channel or 0)
        groups.setdefault(ch, []).append(int(p["message_id"]))
    errs = []          # 必须在 try 之外：telethon 导入失败也要能说出原因
    try:
        from telethon import TelegramClient
        from telethon.sessions import StringSession

        async def _probe():
            for s in sessions:
                c = None
                try:
                    c = TelegramClient(StringSession(s), api_id, api_hash,
                                       proxy=proxy)
                    await c.connect()
                    if not await c.is_user_authorized():
                        errs.append("unauthorized")
                        continue
                    out = {}
                    for ch, ids in groups.items():
                        found = await c.get_messages(_tg_peer(ch), ids=sorted(set(ids)))
                        out[ch] = {m.id for m in found
                                   if m is not None and not getattr(m, "deleted", False)}
                    return out
                except Exception as e:                       # noqa: BLE001
                    errs.append("%s:%s" % (type(e).__name__, str(e)[:60]))
                    continue
                finally:
                    if c is not None:
                        try:
                            await c.disconnect()
                        except Exception:
                            pass
            return None
        import asyncio
        live_by_ch = asyncio.run(_probe())
    except Exception as e:                                   # noqa: BLE001
        live_by_ch = None
        errs.append("%s:%s" % (type(e).__name__, str(e)[:60]))
    if live_by_ch is None:
        # 验活不可用 → 保守：保留静态判据结果，不大面积删片；
        # 但必须把「没验成」说出来（E519），否则下游把静态放行当成验过。
        rep["reason"] = ("probe_failed(%d):%s" % (len(errs), "|".join(errs[:2]))
                         if errs else "probe_failed")
        return static_keep, static_drop
    keep, drop = {}, dict(static_drop)
    for ch, ids in groups.items():
        sub = {no: static_keep[no] for no, p in static_keep.items()
               if int(p.get("channel_id") or target_channel or 0) == ch}
        k, d = classify_resume_parts(sub, ch, live_by_ch.get(ch, set()), span_limit)
        keep.update(k)
        drop.update(d)
    return keep, drop


def _sess_sig(s):
    return hashlib.md5((s or "").encode("utf-8")).hexdigest()[:12]


def _proxy_for_probe():
    raw = os.getenv("TG_PROXY", "").strip()
    if not raw:
        return None
    try:
        from urllib.parse import urlparse
        u = urlparse(raw)
        if not u.hostname:
            return None
        d = dict(proxy_type="http" if u.scheme.startswith("http") else "socks5",
                 addr=u.hostname, port=u.port, rdns=True)
        if u.username:
            d["username"] = u.username
            d["password"] = u.password or ""
        return d
    except Exception:                                      # noqa: BLE001
        return None


def _probe_blocking(sessions, channels):
    """逐个 (会话, 频道) 查「我这个号能不能在频道里发消息」。返回 {channel: bool}。

    为什么必须查：2026-12-03 55 次 ZERO_PROGRESS 里 53 次的真因是**账号权限**，
    不是速度 —— lane5/lane6 的新号只是 emby/emby-2 的普通成员（服务端
    ChannelParticipantSelf），而 job 的 store_channel_id 由服务端轮询分配，
    分到这两个频道时每个 worker 的 send_file 都抛 ChatAdminRequiredError，
    5 次重试后报「send 失败」→ 父进程看到 0 个分片落地 → ZERO_PROGRESS。
    这里在开传之前就把「能发话的频道」挑出来，选不到才报 NO_ADMIN_CHANNEL。
    """
    import asyncio
    from telethon import TelegramClient
    from telethon.sessions import StringSession
    from telethon.tl.functions.channels import (GetChannelsRequest,
                                                GetParticipantRequest)
    from telethon.tl.types import InputChannel

    api_id = int(os.getenv("TG_API_ID", "0") or 0)
    api_hash = os.getenv("TG_API_HASH", "").strip()
    if not api_id or not api_hash:
        raise RuntimeError("缺少 TG_API_ID/TG_API_HASH，无法探测频道权限")
    proxy = _proxy_for_probe()

    async def one(sess):
        res = {}
        c = TelegramClient(StringSession(sess), api_id, api_hash, proxy=proxy,
                           connection_retries=2, timeout=60,
                           raise_last_call_error=True)
        await c.connect()
        try:
            for ch_id in channels:
                ok = None      # None = 探测不确定，不等于「没有权限」
                try:
                    ch = None
                    try:
                        # 先用会话自己的 dialog 字典拿实体（带正确 access_hash）
                        ch = await c.get_entity(ch_id)
                    except Exception:                      # noqa: BLE001
                        r = await c(GetChannelsRequest([InputChannel(ch_id, 0)]))
                        ch = r.chats[0] if getattr(r, "chats", None) else None
                    if ch is not None:
                        p = await c(GetParticipantRequest(ch, "me"))
                        pt = p.participant
                        adm = getattr(pt, "admin_rights", None)
                        ok = bool(adm and getattr(adm, "post_messages", False))
                        # 频道创建者/群主没有 admin_rights.post_messages 也要放行
                        if type(pt).__name__ == "ChannelParticipantCreator":
                            ok = True
                except Exception as _e:                     # noqa: BLE001
                    # 探测抛错 ≠ 没有发言权：slot6 在 emby/emby-3/emby-2 本来都是
                    # ChannelParticipantAdmin(post=True)，InputChannel(hash=0) 会抛错，
                    # 于是整条 lane 报 NO_ADMIN_CHANNEL 空转。
                    # 但**冻结账号**是例外：FROZEN_METHOD_INVALID 说明这个号被 Telegram
                    # 限制，任何带权限的调用都会被拒 —— 这种必须判死，否则每轮白下几 GB。
                    _msg = str(_e).lower()
                    ok = False if "frozen" in _msg else None
                res[ch_id] = ok
        finally:
            try:
                await c.disconnect()
            except Exception:                              # noqa: BLE001
                pass
        return res

    async def all_sessions():
        agg = {}
        for s in sessions:
            r = await one(s)
            for k, v in r.items():
                agg[k] = bool(agg.get(k, True)) and bool(v)
        return agg

    return asyncio.run(all_sessions())


def pick_postable_channel(candidates, sessions, ttl=None):
    """按候选顺序挑第一个「所有本次会话都能发言」的频道。

    返回 (channel_id, detail_dict)。detail 用于日志；探测本身失败时
    返回 (None, {}) —— 调用方按老行为用第一个候选，绝不因为探测失败就不传。
    """
    chan = _parse_channels(",".join(str(x) for x in (candidates or [])))
    if len(chan) <= 1 or not sessions:
        return (chan[0] if chan else None), {}
    if os.getenv("TG_CHAN_PROBE", "1") == "0":
        return chan[0], {}
    ttl = CAP_TTL if ttl is None else int(ttl)
    now = time.time()
    try:
        with open(CAP_CACHE, encoding="utf-8") as fh:
            cache = json.load(fh)
        if not isinstance(cache, dict):
            cache = {}
    except Exception:                                      # noqa: BLE001
        cache = {}
    caps = {}
    todo = []
    for ch in chan:
        per = cache.get(str(ch)) or {}
        known = None
        for s in sessions:
            e = per.get(_sess_sig(s)) or {}
            if not e or now - float(e.get("ts") or 0) > ttl:
                known = None
                break
            if not e.get("ok"):
                known = False
                break
            known = True
        if known is None:
            todo.append(ch)
        else:
            caps[ch] = known
    if todo:
        try:
            fresh = _probe_blocking(sessions, todo)
        except Exception as _pe:                           # noqa: BLE001
            print("  ! 存储频道权限探测失败（%s: %s），按原频道继续"
                  % (type(_pe).__name__, str(_pe)[:80]), flush=True)
            return chan[0], caps
        for ch, ok in fresh.items():
            if ok is None:
                caps[ch] = None          # 不确定：既不写缓存，也不当成没权限
                continue
            caps[ch] = ok
            per = cache.setdefault(str(ch), {})
            for s in sessions:
                per[_sess_sig(s)] = {"ok": bool(ok), "ts": now}
        try:
            os.makedirs(os.path.dirname(CAP_CACHE), exist_ok=True)
            tmp = CAP_CACHE + ".tmp"
            with open(tmp, "w", encoding="utf-8") as fh:
                json.dump(cache, fh, ensure_ascii=False, indent=1)
            os.replace(tmp, CAP_CACHE)
        except Exception:                                  # noqa: BLE001
            pass
    for ch in chan:
        if caps.get(ch) or caps.get(ch) is None:   # None = 探测不确定，允许试
            return ch, caps
    return None, caps


def md5_file(path):
    h = hashlib.md5()
    with open(path, "rb") as f:
        while True:
            b = f.read(8 * 1024 * 1024)
            if not b:
                break
            h.update(b)
    return h.hexdigest()


# 2026-12-09（产能官）：租约续约与退出释放。
# 旧代码 acquire(ttl=1800) 之后既不续约也不释放，两个方向的实害：
#   ① 进程被 SIGKILL / 上传失败退出 → 这个号被钉死最多 30 分钟，同槽 lane
#      整段刷 no_session（实测 slot5 06:10–06:38 连续 15 轮、约 30 分钟零产量，
#      时长恰好等于 TTL）；
#   ② 上传时长超过 30 分钟（实测已有 28.8 分钟的单文件）→ 租约在**上传途中**
#      过期，别的机器可以合法拿到同一份 session → 双 IP 登录 → AuthKeyDuplicated
#      废号（红线，必须人工重新登录）。
# 现在：后台每 PC_LEASE_RENEW_SECS 续一次；正常退出主动释放，把号立刻让给下一条 lane。
_LEASE = {}
_LEASE_STARTED = {"v": False}
LEASE_RENEW_SECS = int(os.getenv("PC_LEASE_RENEW_SECS") or 300)
# 2026-12-11（每日深挖·产能）：**进程活着 ≠ 在上传。**
# 实测 slot2 的一单 13:00 已完成（147MB, ok），pc_upload 进程却活到 13:37：
# 收尾阶段卡住，pid_alive=True，keepalive 每 300s 继续续租。37 分钟里
# 13:21/13:27/13:31 三条 claim 全在凭据闸门 rc=9，其中 191MB 那份被判
# 「同字节失败两次」删掉重下。
# 判据用「最后一段落地时间」：慢号 8MiB/0.05MB/s≈160s，900s 有 5 倍余量。
LEASE_STALL_SECS = int(os.getenv("PC_LEASE_STALL_SECS") or 900)


def _lease_keepalive():
    while True:
        time.sleep(LEASE_RENEW_SECS)
        st = dict(_LEASE)
        if not st:
            continue
        try:
            import slot_lease as _SL2
            ok = _SL2.renew(int(st["slot"]), st["owner"], ttl=1800,
                            cred=st.get("cred") or "")
        except Exception as _e:                            # noqa: BLE001
            print("SESSION_LEASE_RENEW_ERR %s（下轮再试）" % _e, flush=True)
            continue
        if not ok:
            # 租约已经不归自己：继续传 = 两台机器同时用同一 session = 废号。
            print("SESSION_LEASE_LOST slot=%s 凭据 %s 已不归本进程（判定：租约被他人续走），"
                  "立即停止上传以免双 IP 登录" % (st["slot"], st.get("cred")), flush=True)
            sys.stdout.flush()
            sys.stderr.flush()
            os._exit(9)


def _lease_release_final():
    st = dict(_LEASE)
    _LEASE.clear()          # 先摘状态：keepalive 见空即停，不会 release 后又续回来
    if not st:
        return
    try:
        import slot_lease as _SL3
        _SL3.release(int(st["slot"]), st["owner"], cred=st.get("cred") or "")
    except Exception:                                      # noqa: BLE001
        pass


def _lease_stall_watchdog():
    """持有租约但长时间没有任何区段落地 → 释放租约并退出，把号让给下一条 lane。

    2026-12-11 实测（slot2，13:00 完成 → 13:37 才松开）：进程收尾卡死仍在续租，
    同槽 lane 连续 3 次 claim 在凭据闸门被打回 rc=9。闸门只看 pid 是否活着，
    看不出「活着但没在传」；这里补上进度维度的判活。
    """
    while True:
        time.sleep(30)
        st = dict(_LEASE)
        if not st:
            continue
        last = float(st.get("last_part") or st.get("held_at") or 0)
        # 2026-12-14（self-improve）：闸门取 max(兜底, 主判据给的僵死闸门)。
        # 主判据（_iter_completed 的 _stall）通常比这里晚几十秒，它自己会带着
        # E350 的硬上界收尾；兜底提前退出等于把更准的判据掐掉。
        _gate = watchdog_stall_secs(LEASE_STALL_SECS, st.get("stall_gate"))
        _idle = (time.time() - last) if last else 0.0
        if last and _idle > _gate:
            print("SESSION_LEASE_STALL slot=%s %.0fs 无区段落地（阈值 %ds，"
                  "主判据闸门 %s）→ 释放租约退出，lane 可立即重试"
                  % (st.get("slot"), _idle, _gate,
                     int(st.get("stall_gate") or 0) or "-"), flush=True)
            # 2026-12-14（产能官 15:0x，slot2 现场）：**闸门自己必须向池子报告**。
            # 池里 slot2 停在 2.856MB/s（13:18 一次 11.8MB/s 的成功把它抬上去），
            # 实际已跌到 0.11MB/s（ss 实测 5 并发各 0.02）；分片按 2.856 算成
            # 343MiB，要 57 分钟才落地 → 本闸门 900s 先开火退出，而 E350 那条
            # 「零落地即速率上界」的 TP.report 在 upload 主流程里，永远走不到。
            # 于是池子一直乐观、下一轮仍选 343MiB、再零落地：13:36/13:56/14:27
            # 三次共 5.5GB 源站下载全废。零落地与 E350 同一判据，这里补报：
            # mbps=None + stall_no_part → tg_pool 半衰该号速率并冷却 1800s
            # （startswith 令 _trip=1），下一轮才可能选小分片/单并发。
            # 真兜底才走到这里：必须交出**同一口径的硬上界**（E350），
            # 不能只给 None 让池子半衰 —— 半衰（2.856→1.43）仍比真实值高一个
            # 数量级，下一轮照样选大分片、照样零落地。
            _cb = st.get("chunk_bytes")
            _bnd = stall_rate_bound(_cb, _idle)
            try:
                TP.report(int(st["slot"]), False, _bnd if _bnd > 0 else None,
                          "stall_no_part lease_watchdog %ds chunk=%sMiB bound=%.3fMB/s"
                          % (_gate, ("%d" % (int(_cb) // 1048576)) if _cb else "?",
                             _bnd), cap=bool(_bnd > 0))
            except Exception as _pr_e:                     # noqa: BLE001
                print("POOL_REPORT_FAIL stall_no_part: %s" % _pr_e, flush=True)
            _lease_release_final()
            sys.stdout.flush()
            sys.stderr.flush()
            os._exit(7)


def _lease_start_keepalive():
    if _LEASE_STARTED["v"]:
        return
    _LEASE_STARTED["v"] = True
    try:
        import atexit
        import threading
        atexit.register(_lease_release_final)
        threading.Thread(target=_lease_keepalive, daemon=True).start()
        threading.Thread(target=_lease_stall_watchdog, daemon=True).start()
    except Exception:                                      # noqa: BLE001
        _LEASE_STARTED["v"] = False


def _proc_ancestors():
    """本进程的祖先进程 pid 集合（读 /proc/<pid>/stat，最多 64 层）。

    E502：runner 的 slot 租约由 run_one.sh 持有，真正上传的是它的孙子进程
    pc_upload。只判「同机」无法区分「我的父进程」和「另一个手工换片进程」——
    2026-12-11 21:15 就是这样让换片脚本与生产 lane 同时用同一个号（白下
    1.36GB、上传口 rc=9）。必须看进程树。
    """
    out = set()
    pid = os.getpid()
    for _ in range(64):
        try:
            with open("/proc/%d/stat" % pid, "r", encoding="utf-8",
                      errors="ignore") as f:
                data = f.read()
            ppid = int(data.rsplit(")", 1)[1].split()[1])
        except Exception:                                   # noqa: BLE001
            break
        if ppid <= 1 or ppid in out:
            break
        out.add(ppid)
        pid = ppid
    return out


def _lease_owner_is_mine(owner, me, alive, self_pid=None, ancestors=None):
    """这份租约是不是「我自己 / 我的父进程」持有的（E502）。

    判据必须回答「是不是这条进程链写的」，不能回答「是不是这台机器」：
    本机 hostname 恰好叫 localhost，旧判据 `owner == "localhost"` 让换片脚本
    把 run_one 的 slot 租约当成自己人 → 两边同时用同一个号上传。

    - <tool>-<host>-<pid>：机器段必须等于本机；pid = 自己 / 祖先 / 已死 → 自己人
    - 旧格式 <tool>-<pid>：同上（客户端节点写不了租约，只可能是本机）
    - 裸 "localhost"：没有 pid，无法证明属于这条链 → 一律当别人（保守）
    """
    o = str(owner or "")
    if not o:
        return False
    self_pid = os.getpid() if self_pid is None else self_pid
    ancestors = _proc_ancestors() if ancestors is None else ancestors
    m = re.fullmatch(r"(?:pc_upload|drop-old|runner)-(.+)-(\d+)", o)
    if m:
        host, pid = m.group(1), int(m.group(2))
        if host != me and not (host == "localhost" and me == "localhost"):
            return False
        if pid == self_pid or pid in ancestors:
            return True
        return not alive(pid)
    m = re.fullmatch(r"(?:pc_upload|drop-old)-(\d+)", o)
    if m:
        pid = int(m.group(1))
        if pid == self_pid or pid in ancestors:
            return True
        return not alive(pid)
    return bool(me) and me != "localhost" and me in o


def lease_conflict(session_slot, sess_str, now=None):
    """E614：**只读**判定「这个号现在是不是被别的进程/机器占着」。

    为什么要有：凭据闸门原来只在入口 `_lease_gate()` 里判，而 run_one 是
    **先下源、再上传** —— 闸门拒绝时这次源站下载已经付过钱了。

    实测（2026-12-14 12:4x，本轮复盘的 24h 窗口）：13 次上传失败里 3 条
    `err` 为空（retro 报成不可行动的 no_err），其中 2 条就是
    `SESSION_LEASED_ELSEWHERE` / `SESSION_LEASE_DENIED`（rc=9），台账 `bytes`
    675.0MB + 1385.9MB = **2.06GB 源站流量在「拒绝上传」之前就下完了**，
    而且每条还各占一轮 lane 租约（attempt 1 与 attempt 2 都撞）。

    口径与 `_lease_gate()` 完全一致（同一份 `cred_leases`、同一个
    `_lease_owner_is_mine`），否则就成了第二套判据。
    返回 (key, owner) = 冲突；None = 没冲突或查不了（fail open，绝不停摆）。
    """
    _pipe = "/opt/embytg/pipeline"
    if os.path.isdir(_pipe) and _pipe not in sys.path:
        sys.path.insert(0, _pipe)
    try:
        import slot_lease as _SL
    except ImportError:
        return None
    import socket as _socket
    _now = time.time() if now is None else float(now)
    try:
        _cred = _SL.cred_of(sess_str)
        _key = _SL.key_for(int(session_slot), _cred)
        _me = _socket.gethostname()
        _ancestors = _proc_ancestors()
        _c = _SL.conn()
        try:
            _rows = {}
            for _k in (_key, "slot:%d" % int(session_slot)):
                _r = _c.execute(
                    "select owner, host, expires from cred_leases where key=?",
                    (_k,)).fetchone()
                if _r:
                    _rows[_k] = _r
        finally:
            _c.close()
    except Exception as _e:                                # noqa: BLE001
        print("  ! 租约预检失败（按无冲突继续）: %s: %s"
              % (type(_e).__name__, str(_e)[:80]), flush=True)
        return None
    for _k, _r in _rows.items():
        if float(_r[2] or 0) > _now and not _lease_owner_is_mine(
                _r[0], _me, _SL.pid_alive, self_pid=os.getpid(),
                ancestors=_ancestors):
            return (_k, _r[0])
    return None


def _lease_gate(session_slot, sess_str):
    """跨机凭据闸门（E349 / E406）：同一 session 只允许一台机器在用。

    租约账本在控制面（Oracle）的 pipeline 目录；客户端节点（AWS/PC）没有这个
    目录，也没有跨机共用的号（AWS 的 lane 全绑自己那份 session），所以
    ImportError 就跳过 —— 不能让它把客户端所有上传打断（E354 部署时实测）。

    E406（2026-12-07）：原判据是 cred_leases.host != 本机 hostname。但所有租约
    都是控制面进程写的（远端经 ssh 调 slot_lease.py），host 恒为 "localhost"；
    在甲骨文上这个比较永远相等 → 闸门形同虚设。实害：Oracle 手工用
    --session-slot 4 换片时，node2 的 lane4 正持有同一把 session，两边同时登录
    → AuthKeyDuplicated 废号（E349 同型）。改为：
      1. 同时查 slot:<N>（run_one 的锁）和 acct:<指纹>（pc_upload 的锁），
         过去两边各查各的，谁都不看对方的锁；
      2. 按 owner 判机器（与 lane_guard 同口径）：localhost / 本机 hostname /
         本机前缀 = 自己的；别的 owner 未过期就拒绝。
    """
    _pipe = "/opt/embytg/pipeline"
    if os.path.isdir(_pipe) and _pipe not in sys.path:
        sys.path.insert(0, _pipe)
    try:
        import slot_lease as _SL
    except ImportError:
        return True
    import re as _re
    import socket as _socket
    _cred = _SL.cred_of(sess_str)
    _key = _SL.key_for(int(session_slot), _cred)
    _me = _socket.gethostname()
    _now = time.time()

    _ancestors = _proc_ancestors()

    def _mine(owner):
        return _lease_owner_is_mine(owner, _me, _SL.pid_alive,
                                    self_pid=os.getpid(), ancestors=_ancestors)

    _c = _SL.conn()
    try:
        _rows = {}
        for _k in (_key, "slot:%d" % int(session_slot)):
            _r = _c.execute("select owner, host, expires from cred_leases where key=?",
                            (_k,)).fetchone()
            if _r:
                _rows[_k] = _r
    finally:
        _c.close()

    # E614：冲突判定只留一份实现（lease_conflict），闸门与 --preflight 同口径。
    _cf = lease_conflict(int(session_slot), sess_str, now=_now)
    if _cf:
        print("SESSION_LEASED_ELSEWHERE slot=%s 凭据 %s 的锁 %s 正被 %s 持有，"
              "拒绝上传（同一 session 双 IP 登录会让账号永久失效）"
              % (session_slot, _cred, _cf[0], _cf[1]), flush=True)
        raise SystemExit(9)

    _row = _rows.get(_key)
    _owner = "pc_upload-%s-%d" % (_me, os.getpid())
    # 2026-12-10：只要这行不是**自己这个 pid**写的，就必须 acquire 一次把租约
    # 落到自己名下。原判据只看 expires：死进程留下的行还没过期时直接跳过
    # acquire → 进程手里没有租约，300s 后 keepalive renew 失败 → rc=9。
    # acquire 内部会 reap_dead_owners（死 pid 且过宽限才删），活着的别人
    # 已在上面拒绝，所以这里不会抢走活进程的租约。
    if not _row or float(_row[2] or 0) <= _now or str(_row[0]) != _owner:
        _ok, _r = _SL.acquire(int(session_slot),
                              owner=_owner,
                              ttl=1800, cred=_cred, note="pc_upload")
        if not _ok:
            print("SESSION_LEASE_DENIED slot=%s 凭据 %s 被 %s 持有，拒绝上传"
                  % (session_slot, _cred, (_r[1] if _r else "?")), flush=True)
            raise SystemExit(9)
    # 2026-12-09（产能官）：记下自己这份租约，交给续约线程 + 退出释放。
    _LEASE.update({"slot": int(session_slot), "cred": _cred,
                   "owner": _owner, "key": _key,
                   "held_at": time.time(), "last_part": time.time()})
    _lease_start_keepalive()
    # E502：抢到 acct 锁后回查 slot:N —— 与 run_one 的「抢到 slot 后回查 acct」
    # 对称。双方同时通过预检时，后写完的一方在这里看见对方并让路；自己的父进程
    # （run_one）持有的 slot:N 由 _mine 按进程树认出来，不会误伤自己。
    _c2 = _SL.conn()
    try:
        _slot_row = _c2.execute("select owner, host, expires from cred_leases "
                                "where key=?", ("slot:%d" % int(session_slot),)).fetchone()
    finally:
        _c2.close()
    if _slot_row and float(_slot_row[2] or 0) > time.time() and not _mine(_slot_row[0]):
        _rel = getattr(_SL, "release", None)
        if _rel:
            try:
                _rel(int(session_slot), _owner, cred=_cred)
            except Exception:                           # noqa: BLE001
                pass
        _LEASE.clear()
        print("SESSION_LEASE_RACE slot=%s 凭据 %s 的 slot 锁被 %s 持有，让路"
              % (session_slot, _cred, _slot_row[0]), flush=True)
        raise SystemExit(9)
    return True


def _log_worker_failure(name, rc, stderr, logdir=None):
    """把 worker 的真实报错落盘；主动停机的 SIGKILL 不算报错。

    E354（2026-12-04 21:05）：ETA 早停/尾巴僵死会 SIGKILL 在传的 worker，
    rc=-9 且 stderr 为空。旧写法照单落 worker.err.log，client_logscan 于是把
    「闸门按设计早停」当新故障报 P1。计划内 kill 不落盘。
    返回是否写了文件（测试用）。
    """
    if _STOP["deliberate"] and int(rc) < 0:
        return False
    try:
        _eld = logdir or os.path.join(os.path.dirname(os.path.abspath(__file__)), "logs")
        os.makedirs(_eld, exist_ok=True)
        with open(os.path.join(_eld, "worker.err.log"), "a", encoding="utf-8") as _fh:
            _fh.write("### %s name=%s rc=%s\n%s\n"
                      % (time.strftime("%F %T"), name, rc,
                         (stderr or "").strip()[-4000:]))
        return True
    except Exception:                                     # noqa: BLE001
        return False


def run_region_once(src, offset, length, name, session=None, channel=0,
                    timeout=900):
    env = os.environ.copy()
    if session:
        env["TG_SESSION_STRING"] = session
        env.pop("TG_SESSION_FILE", None)
    if channel:
        env["TG_STORE_CH"] = str(channel)
    _t0 = time.time()
    try:
        r = subprocess.run([sys.executable, WORKER, "--src", src,
                            "--offset", str(offset), "--length", str(length),
                            "--name", name], capture_output=True, text=True,
                           encoding="utf-8", errors="replace", env=env,
                           timeout=timeout)
    except subprocess.TimeoutExpired as e:
        # E167：超时也要把 worker 已经说出的话带出来。
        # 旧写法只报「worker 超时（900s）」，把「part N RPC 超时」这种
        # 能区分「僵死」与「慢」的证据全丢在变量里，排查时只能猜。
        _tail = ""
        try:
            _raw = e.stderr or b""
            if isinstance(_raw, bytes):
                _raw = _raw.decode("utf-8", "replace")
            _tail = (_raw or "").strip().splitlines()[-1][:200] if _raw else ""
        except Exception:                                  # noqa: BLE001
            _tail = ""
        raise RuntimeError("worker 超时（%ss）%s" % (timeout, (" | " + _tail) if _tail else ""))
    # 2026-11-14（E099）：返回 worker 的**真实耗时**，供账号池算吞吐。
    # 不能用「提交到完成」的时间：8 个 worker 并发时，后提交的区段
    # 一直在排队，134MB / 1300s ≈ 0.1 MB/s，把 7.57 MB/s 的通道
    # 记成 0.1 —— 池子据此把所有号都判成慢号，权重全被压低。
    for line in (r.stdout or "").splitlines():
        if line.startswith("MSG="):
            return int(line[4:].strip()), time.time() - _t0
    # 2026-12-03：worker 的真实报错必须落盘。
    # 之前只把 stderr 的最后一句塞进异常（_err_brief），「send 失败」背后到底是
    # FloodWait、RpcCallFail 还是网络超时，全被丢掉 —— AWS 上 45 次 ZERO_PROGRESS
    # 因此查不出根因。这里把整段 stderr 追加到 logs/worker.err.log。
    _log_worker_failure(name, r.returncode, r.stderr)
    raise RuntimeError("worker 未返回 MSG (rc=%s): %s" % (r.returncode, _err_brief(r.stderr)))


_ERR_RE = re.compile(r"^[A-Za-z_][\w.]*(?:Error|Exception|Wait|Cancel\w*)\b.*$", re.M)


def _err_brief(stderr, limit=300):
    """把 worker stderr 压成「异常行 | 末行」，而不是只保留最后 300 个字符。

    2026-11-18 修：旧写法取 `stderr[-300:]`，落点在 traceback 中途
    （实测得到 `return future.result()` + `File "/opt/emby-run`），
    **看不到异常类型**，part08/part09 反复失败时无从判断是 RPC 还是本地错误。
    现在优先取最后一条形如 `XxxError: ...` 的行，再附末行。
    """
    s = (stderr or "").strip()
    if not s:
        return ""
    m = _ERR_RE.findall(s)
    last = s.splitlines()[-1].strip()
    if m:
        head = m[-1].strip()
        out = head if head == last else "%s | last: %s" % (head, last)
    else:
        out = last
    return out[-limit:]


FLOOD_REST_MAX = int(os.environ.get("PC_FLOOD_REST_MAX", "1200"))  # 20 分钟以内就地休息


class QuotaRest(RuntimeError):
    """撞到 TG 额度且等待时间过长 → 本轮放弃，交给上层稍后重试。"""


def _flood_seconds(msg):
    """从 Telethon 的 FloodWait 文本里抠出等待秒数（A wait of N seconds / FLOOD_WAIT_N）。"""
    if not msg:
        return 0
    m = re.search(r"(?:wait of|FLOOD_WAIT[ _]?)\s*(\d+)", msg, re.I)
    return int(m.group(1)) if m else 0


def run_region(src, offset, length, name, session=None, channel=0, timeout=900,
               attempts=2):
    """单个区段失败（含僵死连接、FloodWait、RPC 错误）时换新连接重试。

    2026-11-16（用户口径）：**跑到额度就休息，不要降速硬撑。**
    Telegram 的 FloodWait 自带等待秒数，短的就地睡够再继续（这就是"休息"），
    长于 FLOOD_REST_MAX 就抛 QuotaRest 让本轮干净退出，下一轮再来，
    避免占着 slot 睡几小时。
    """
    last = None
    for i in range(1, max(1, attempts) + 1):
        try:
            return run_region_once(src, offset, length, name, session, channel,
                                   timeout)
        except Exception as e:  # noqa: BLE001
            last = e
            _msg = str(e)[:300]
            print("  ! 区段 %s 第 %d 次失败: %s" % (name, i, _msg[:160]),
                  file=sys.stderr, flush=True)
            _fs = _flood_seconds(_msg)
            if _fs:
                if _fs <= FLOOD_REST_MAX:
                    print("  撞到额度，休息 %ds 后继续（不降速）" % (_fs + 5),
                          flush=True)
                    time.sleep(_fs + 5)
                    continue
                raise QuotaRest("额度需等待 %ds（> %ds），本轮休息" % (_fs, FLOOD_REST_MAX))
            # E171（2026-11-18 巡检）：**超时不是瞬时错误，重试同一个区段没有意义。**
            # 事故：slot3 lane 从 11-17 17:24 起每小时一次 UPLOAD failed，全部是
            # 「4 个区段 × 2 轮 × 1800s 超时、零字节落地」，每次白烧一小时 + 一整集源站配额。
            # 1800s 预算已经由 auto_worker_timeout 按实测吞吐算过（见 E167）：
            # 再给同样的 1800s 只会同样超时，差别只是把这一小时翻倍。
            # 超时 → 立刻交回上层（gha_upload rc=6 → run_one E164 跳过第二次 attempt），
            # 让 lane 尽早去领别的活 / 别的账号。要恢复旧行为：TG_RETRY_ON_TIMEOUT=1
            if "worker 超时" in _msg and os.getenv("TG_RETRY_ON_TIMEOUT", "0") != "1":
                print("  ! 区段 %s 超时不重试（预算耗尽，重试同样超时）" % name,
                      file=sys.stderr, flush=True)
                raise
            if i < attempts:
                time.sleep(5)
    raise last


SLOW_MBPS = 2.0          # 低于此视为「通道被限速」
RECENT_FAST_MBPS = 3.0   # 近期样本里有人这么快，才值得开试探轮验证
PROBE_MAX_JOBS = 2       # 试探轮并发上限（成本封顶）
PROBE_MAX_TIMEOUT = 480  # 试探轮单段超时上限（秒）


PROBE_STATE = os.path.join(os.path.dirname(os.path.abspath(__file__)),
                           "config", ".probe_state.json")
PROBE_INTERVAL_SEC = 6 * 3600   # 无论证据如何，每 6h 放一次试探（TG 日限速会随跨日恢复）


def _last_probe_ts():
    try:
        with open(PROBE_STATE, encoding="utf-8") as fh:
            return float(json.load(fh).get("last_probe_ts") or 0)
    except Exception:                                      # noqa: BLE001
        return 0.0


def _mark_probe_ts(ts=None):
    try:
        os.makedirs(os.path.dirname(PROBE_STATE), exist_ok=True)
        tmp = PROBE_STATE + ".tmp.%d" % os.getpid()
        with open(tmp, "w", encoding="utf-8") as fh:
            json.dump({"last_probe_ts": float(ts or time.time())}, fh)
        os.replace(tmp, PROBE_STATE)
    except Exception:                                      # noqa: BLE001
        pass


def _adapt_speed_plan(rows, jobs, chunk_mib, timeout, force_probe=False,
                      rand=None, now=None, last_probe_ts=0.0):
    """按账号池实测吞吐决定本轮的并发 / 分片 / 超时。纯函数，可单测。

    演进脉络（别再回退）：
      E092：TG 限速时 8 worker 全卡在 900s 超时边缘 → 整条一起崩 → 要降并发。
      E094：池子空时 _fastest=0，条件不成立 → 自适应永不触发 → 冷启动裸奔。
      E139：降档会自我强化（2.0 这个数本身就是降档的产物）→ 加试探轮。
      E147：**试探轮不能只看概率，要看证据**。全池最快都不到 2.5 MB/s 时，
            试探等于用最贵的参数撞墙；而且试探轮本身不限并发，
            一次失败就是一个完整任务的时间。现在：
              · 只有在 `last_mbps` 里见过 >= RECENT_FAST_MBPS 的样本才试探
                （说明「通道曾经快」，2.0 可能是旧降档的残留）；
              · 试探轮 jobs<=2、timeout<=480s，失败代价封顶；
              · PC_FORCE_PROBE=1 人工对照实验仍然强制试探（但也受成本上限）。

    返回 {jobs, chunk_mib, timeout, mode, notes}。
    """
    import random as _random
    rows = rows or []
    live = [r for r in rows if not r.get("cooling")]
    mbs = [float(r.get("mbps") or 0) for r in live if (r.get("mbps") or 0) > 0]
    recent = [float(r.get("last_mbps") or 0) for r in live]
    fastest = max(mbs) if mbs else 0.0
    recent_fast = max(recent) if recent else 0.0
    notes = []

    plan = {"jobs": jobs, "chunk_mib": chunk_mib, "timeout": timeout,
            "mode": "normal", "fastest": fastest, "recent_fast": recent_fast}

    slow = False
    if not mbs:
        fails = sum(int(r.get("fails") or 0) for r in live)
        if fails > 0:
            fastest = 1.0
            slow = True
            plan["fastest"] = fastest
            notes.append("  无实测数据但已有 %d 次失败，按保守基线降档" % fails)
        else:
            notes.append("  池内无实测数据，本轮按原参数跑（跑完就有基线了）")
            plan["notes"] = notes
            return plan
    else:
        slow = fastest < SLOW_MBPS

    if not slow:
        plan["notes"] = notes
        return plan

    # --- 降档证据成立：先判断这次该「试探」还是「直接降」 ---
    draw = rand if rand is not None else _random.random()
    _now = float(now if now is not None else time.time())
    _stale = (_now - float(last_probe_ts or 0)) >= PROBE_INTERVAL_SEC
    probe = False
    if force_probe:
        probe = True
    elif recent_fast >= RECENT_FAST_MBPS and draw < 0.25:
        probe = True
    elif _stale:
        # 兜底出口：每 6h 至少验证一次。E139 的教训是「判据不能把自己当证据」，
        # 只靠 recent_fast 会重演同一个锁死（降档 → 永远测不到快 → 永不试探）。
        # TG 的日流量限制随跨日恢复，所以必须留一条与历史样本无关的出口。
        probe = True

    if probe:
        _oj, _ot = jobs, timeout
        jobs = min(jobs, PROBE_MAX_JOBS)
        timeout = min(timeout, PROBE_MAX_TIMEOUT)
        plan.update(jobs=jobs, timeout=timeout, mode="probe")
        notes.append("  降档试探轮：jobs %d→%d, timeout %d→%ds"
                     "（近期最快 %.2f MB/s 支持一次验证；成本已封顶）"
                     % (_oj, jobs, _ot, timeout, recent_fast))
        plan["notes"] = notes
        return plan

    # --- 真降档：降并发 + 切小分片 + 按实测算超时 ---
    _oj, _ot, _oc = jobs, timeout, chunk_mib
    jobs = min(jobs, 2)
    chunk_mib = min(chunk_mib, 32)
    per = max(0.01, fastest / max(1, jobs))
    est = chunk_mib / per
    timeout = max(timeout, int(est * 3) + 300)
    plan.update(jobs=jobs, chunk_mib=chunk_mib, timeout=timeout, mode="degraded")
    notes.append("  限速自适应：jobs %d→%d, 分片 %d→%dMiB, timeout %d→%ds"
                 "（池内最快 %.2f MB/s，单 worker 约 %.3f MB/s）"
                 % (_oj, jobs, _oc, chunk_mib, _ot, timeout, fastest,
                    fastest / max(1, jobs)))
    plan["notes"] = notes
    return plan





def _measured_tier(src):
    """ffprobe 实测画质档（只看视频流宽高，读文件头，不解码）。"""
    import subprocess as _sp
    try:
        r = _sp.run(["ffprobe", "-v", "error", "-select_streams", "v:0",
                     "-show_entries", "stream=width,height", "-of", "csv=p=0", src],
                    capture_output=True, text=True, timeout=60)
        parts = (r.stdout or "").strip().split(",")
        if len(parts) < 2 or not parts[0].isdigit():
            return None
        return quality_from_dims(int(parts[0]), int(parts[1]))
    except Exception:                                          # noqa: BLE001
        return None


def _correct_name_quality(name, src):
    """按实测宽高纠正「虚高」的画质标签。

    2026-12-01：全库 4,501 部名实不符，其中 3,195 部是**假 4K**——
    标 2160p 实际 1920×816。原因就是文件名直接沿用源站的声称，
    从来没人拿 ffprobe 的宽高对过账。入库时纠正，比事后改名便宜得多。

    只降不升：实测比声称高就保留原名（保守标注不误导，改了是白干活）。
    """
    real = _measured_tier(src)
    if not real or not name:
        return name, None
    m = re.search(r"- (\d{3,4}p|SD)\.", name)
    if not m:
        return name, None
    claim = m.group(1)
    if _RANK.get(claim.lower(), -1) <= _RANK.get(real, -1):
        return name, None
    label = name_label(real)
    fixed = re.sub(r"- (\d{3,4}p|SD)\.", "- %s." % label, name, count=1)
    return fixed, (claim, label)


def choose_resume_layout(old, total, new_chunk):
    """E669（2026-12-16 自省）：旧清单 total 相同但分片大小变了 → 有已落地分片就沿用旧边界。

    现场（12-16 slot6 三次续传）：分片自适应按波动速率把 38→31、36→50、50→70MiB，
    旧代码把整份清单改名 `.bak` 并清空 parts 从头上传 —— 已落地的 7/2/2 段
    （278.9 + 75.5 + 104.9 = 459MB）被丢掉，随后僵死闸门再杀一次，又是 0 段。
    限速号速率 0.1–0.5 之间抖，分片每轮都变 → 续传永远从 0 开始、攒不出进度。
    规则：parts 非空 → 用旧 chunk（parts 的偏移按旧边界记，换边界不能复用），
    调用方重算 nreg；parts 为空 → 用新 chunk（没东西可丢）。
    返回 (chunk, reused, kept_parts)。
    """
    try:
        old = old if isinstance(old, dict) else {}
        oc = int(old.get("chunk_bytes") or 0)
        ot = old.get("total_size")
        nparts = len(old.get("parts") or [])
        if ot == total and oc and int(oc) != int(new_chunk) and nparts > 0:
            return oc, True, nparts
    except (TypeError, ValueError):
        pass
    return int(new_chunk), False, 0


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("src", nargs="?", default=None)
    ap.add_argument("--name", default=None)
    ap.add_argument("--chunk-mib", type=int, default=512)
    ap.add_argument("--jobs", type=int, default=8)
    ap.add_argument("--store-ch", type=str, default="",
                    help="本次分片写入的 TG 存储频道；可用逗号给多个候选，"
                         "按「本批会话能发言」自动挑（缺省读 TG_STORE_CH）")
    ap.add_argument("--session-slot", type=int, default=0,
                    help="只使用第 N 个 TG 会话（1/2）；0=所有会话按分片轮换")
    ap.add_argument("--worker-timeout", type=int, default=0,
                    help="单个区段 worker 的最长等待秒数；0=按账号实测吞吐自动推算（E167）")
    ap.add_argument("--no-md5", action="store_true",
                    help="续传时本地文件可能是稀疏文件，不计算全文件 MD5")
    ap.add_argument("--preflight", action="store_true",
                    help="只做入口预检（凭据租约），不读源文件、不上传；"
                         "冲突时 rc=9（E614：run_one 下载前调用）")
    a = ap.parse_args()

    # E614（2026-12-14）：入口预检模式 —— run_one 在**下载之前**调用，
    # 把「这个号已被别的进程/机器占着」判在花钱之前。判据复用 lease_conflict()
    # （与 _lease_gate 同一份），这里不 acquire、不写库、不碰源文件。
    if a.preflight:
        _pslot = int(a.session_slot or 0)
        _psess = SESSIONS_BY_SLOT.get(_pslot) or (
            SESSIONS[0] if len(SESSIONS) == 1 else "")
        if not _pslot or not _psess:
            print("preflight_skip 本机没有 slot%s 的会话（放行，绝不停摆）"
                  % (_pslot or "-"), flush=True)
            raise SystemExit(0)
        _pcf = lease_conflict(_pslot, _psess)
        if _pcf:
            print("SESSION_LEASE_DENIED slot=%s 凭据锁 %s 正被 %s 持有，"
                  "拒绝上传（下载前预检，省一次源站下载）"
                  % (_pslot, _pcf[0], _pcf[1]), flush=True)
            raise SystemExit(9)
        print("PREFLIGHT_OK slot=%s" % _pslot, flush=True)
        raise SystemExit(0)

    if not a.src:
        ap.error("缺少源文件路径（--preflight 模式除外）")

    # 2026-11-16（E147）：自适应判据抽成纯函数（可单测），并修正 E139 的两处缺陷。
    #   ① 试探轮必须有「近期真的快过」的证据才开 —— 否则全池都慢时，25% 的任务
    #      拿满并发 8 去撞墙，一次赔 30~60 分钟，还把 claim 释放回队首让下一轮
    #      再领同一集（实测 现在就出发 S03E09 在 05:35/06:40/07:45/08:49 反复重来）。
    #   ② 试探轮自身必须有成本上限（jobs<=2、timeout<=480s），跑不完也是小钱。
    # 2026-11-16（用户决定）：**不用限速上片，跑满速；撞到额度就休息。**
    # 自适应降档默认关闭（PC_ADAPTIVE=1 才启用），因为它会自我强化：
    # 降档 → 吞吐更低 → 下一轮判据更成立 → 永远压在 2MB/s。
    # 现在按配置的 jobs/chunk 全速跑，Telegram 给的 FloodWait 就是休息信号。
    # 入库闸：按实测宽高纠正虚高标签（源站声称不可信）
    if a.name:
        _fixed, _chg = _correct_name_quality(a.name, a.src)
        if _chg:
            print("  画质纠正：名=%s 实测=%s → 改用实测命名" % (_chg[0], _chg[1]), flush=True)
            a.name = _fixed

    _ADAPTIVE = os.environ.get("PC_ADAPTIVE") == "1"
    if not _ADAPTIVE:
        print("  满速模式：jobs=%d 分片=%dMiB（未启用限速自适应，PC_ADAPTIVE=1 可开）"
              % (a.jobs, a.chunk_mib), flush=True)
        _plan = {"jobs": a.jobs, "chunk_mib": a.chunk_mib,
                 "timeout": a.worker_timeout, "mode": "full", "notes": []}
    else:
        _plan = _adapt_speed_plan(
            TP.snapshot(), a.jobs, a.chunk_mib, a.worker_timeout,
            force_probe=(os.environ.get("PC_FORCE_PROBE") == "1"),
            now=time.time(), last_probe_ts=_last_probe_ts())
    a.jobs = _plan["jobs"]
    a.chunk_mib = _plan["chunk_mib"]
    a.worker_timeout = _plan["timeout"]
    if _plan["mode"] == "probe":
        _mark_probe_ts()
    for _line in _plan["notes"]:
        print(_line, flush=True)

    src = os.path.abspath(a.src)
    if not os.path.exists(src):
        raise SystemExit("源文件不存在: %s" % src)
    store_cands = (_parse_channels(a.store_ch)
                   or _parse_channels(os.getenv("TG_STORE_CH", "")))
    if not store_cands:
        raise SystemExit("缺少存储频道: --store-ch 或 TG_STORE_CH")
    store_ch = store_cands[0]
    active_sessions = list(SESSIONS)
    if a.session_slot:
        # 2026-12-04：**按名字取，不按位置取。**
        # 原来用 SESSIONS[slot-1]，而 SESSIONS 只是「本机 env 里出现的会话列表」，
        # 在只配了 2 个会话的节点上 --session-slot 3 直接越界 →
        # 「超出可用会话数: 2」，slot3 每集白跑（12-04 实测 8 次）。
        _sess = SESSIONS_BY_SLOT.get(int(a.session_slot))
        if _sess:
            active_sessions = [_sess]
        elif len(SESSIONS) == 1:
            active_sessions = [SESSIONS[0]]
        else:
            raise SystemExit("--session-slot %d 在本机不存在（有：%s）"
                             % (a.session_slot, sorted(SESSIONS_BY_SLOT)))
        # E349（2026-12-04）：同一 session 从两个 IP 登录 = 号被永久吊销
        # （AuthKeyDuplicated）。当天甲骨文上的换片脚本直接传 --session-slot 3/5，
        # 而 AWS 的 lane3/lane5 正用同一份 session 上传，两个号当场作废。
        # 判据放在入口：按凭据指纹查 cred_leases，别的机器持有就拒绝上传。
        _sess_str = (active_sessions[0] if active_sessions else "") or ""
        if _sess_str:
            _lease_gate(int(a.session_slot), _sess_str)
    # 2026-12-03：开传前先确认「这个号能在哪个存储频道发言」。
    # job 的 store_channel_id 是服务端轮询分的，不保证本号是频道管理员；
    # 分到没权限的频道时 8 个 worker 全部 ChatAdminRequiredError（每片白试 5 次），
    # 一片都落不了地 → 上层记成 ZERO_PROGRESS「零进展」，把权限问题伪装成网络问题。
    if len(store_cands) > 1:
        _picked, _caps = pick_postable_channel(store_cands, active_sessions)
        if _picked is None:
            print("  ! 频道权限 %s" % ",".join(
                "%s=%s" % (k, "ok" if v else "no-post") for k, v in _caps.items()),
                flush=True)
            print("NO_ADMIN_CHANNEL 本号在 %s 里都没有发言权限（job 首选 %s），"
                  "不是速率问题，跳过本轮等运维授权"
                  % ("/".join(str(c) for c in store_cands), store_cands[0]),
                  flush=True)
            raise SystemExit(8)
        if _picked != store_cands[0]:
            print("  存储频道改投 %d（job 指定 %d 本号无发言权；候选 %s）"
                  % (_picked, store_cands[0],
                     ",".join("%d=%s" % (k, "ok" if v else "no-post")
                              for k, v in _caps.items())), flush=True)
        store_ch = _picked
    total = os.path.getsize(src)
    display = a.name or os.path.basename(src)
    base = os.path.splitext(os.path.basename(src))[0]
    # 2026-11-27（E219）：分片按「该号实测吞吐」自动选，不再全局 32MiB。
    # 32MiB 是为慢号（0.2MB/s × 32MB ≈ 160s < RPC 240s）设的下限，
    # 但快号（5MB/s）拿 32MiB 会把 1.4GB 拆成 43 条消息 —— 消息越多越容易撞
    # FloodWait/part 失败，近 48h 88 次 UPLOAD_FAILED 里大部分是这个形状。
    # 目标：每片约 180 秒传完，夹在 [32, 512] MiB。
    if os.environ.get("TG_CHUNK_AUTO", "0") == "1":
        try:
            _slot_no = session_slot_no(SESSIONS, active_sessions, a.session_slot)
            _mbps = 0.0
            try:
                _mbps = pacing_rate_by_slot().get(int(_slot_no or 0), 0.0)
            except Exception:                                # noqa: BLE001
                _mbps = 0.0
            if _mbps > 0:
                # 2026-11-28（E230）：实测四个号今天只有 0.04-0.7MB/s。
                # 32MiB 下限在 0.04MB/s 上要 800s，直接撞 600s 僵死闸门 →
                # ZERO_PROGRESS 0 个分片落地（近 24h 68 次，占失败 85%）。
                # 改成「按 120 秒目标 + 8MiB 下限」：0.04MB/s → 8MiB(200s)、
                # 0.7MB/s → 84MiB。慢号也能在闸门内落地第一个分片。
                _want = max(8, min(512, int(_mbps * 120)))
                if _want != a.chunk_mib:
                    print("  分片自适应：slot%d %.2fMB/s → %dMiB（原 %dMiB）"
                          % (_slot_no, _mbps, _want, a.chunk_mib), flush=True)
                a.chunk_mib = _want
        except Exception:                                    # noqa: BLE001
            pass
    chunk = a.chunk_mib * 1024 * 1024
    # E229：并发按该号实测吞吐收窄（见 jobs_for_rate 的现场 A/B）。
    # E390：槽位必须走 session_slot_no（认 --session-slot / RUNNER_SLOT）；
    # 以前只在 a.session_slot 非空时收窄，lane 没传 --session-slot 就永远是
    # jobs=8 —— 慢号 8 连接把额度切碎，零分片落地。
    try:
        _jr_slot = session_slot_no(SESSIONS, active_sessions, a.session_slot)
        _jr_rate = 0.0
        if _jr_slot:
            _jr_rate = pacing_rate_by_slot().get(int(_jr_slot or 0), 0.0)
        _jr = jobs_for_rate(_jr_rate, a.jobs)
        if _jr != a.jobs:
            print("  并发按实测收窄：slot%s %.2fMB/s → jobs %d→%d"
                  "（限速号单连接最快，见 E229）"
                  % (_jr_slot or "-", _jr_rate, a.jobs, _jr), flush=True)
            a.jobs = _jr
    except Exception:                                        # noqa: BLE001
        pass
    nreg = (total + chunk - 1) // chunk

    os.makedirs(MANI_DIR, exist_ok=True)
    mani_path = os.path.join(MANI_DIR, base + ".json")
    mime = "video/x-matroska" if src.lower().endswith((".mkv", ".webm")) else "video/mp4"
    mani = {"name": display, "src": src, "total_size": total, "channel_id": store_ch,
            "chunk_bytes": chunk, "mime_type": mime,
            "parts": [], "src_md5_full": None}
    if os.path.exists(mani_path):
        try:
            old = json.load(open(mani_path, encoding="utf-8"))
            old_chunk = int(old.get("chunk_bytes") or 0)
            if old.get("total_size") == total and old_chunk == chunk:
                mani = old
                if not mani.get("parts"):
                    mani["channel_id"] = store_ch
            elif old.get("total_size") == total and old_chunk != chunk:
                # E669（2026-12-16）：续传优先。旧代码有 parts 就作废清单从头上传，
                # 限速号分片每轮都变 → 每次都丢已落地字节（今日 3 次共 459MB）。
                _use_chunk, _reused, _nkeep = choose_resume_layout(old, total, chunk)
                if _reused:
                    chunk = _use_chunk
                    a.chunk_mib = max(1, chunk // (1024 * 1024))
                    nreg = (total + chunk - 1) // chunk
                    mani = old
                    print("  分片大小 %s→%s：沿用旧分片续传（保留 %d 段已落地，不作废重传）"
                          % (old_chunk, chunk, _nkeep), flush=True)
                else:
                    print("  忽略旧清单：分片大小已从 %s 调整为 %s（无已落地分片）"
                          % (old_chunk, chunk), flush=True)
        except (OSError, ValueError):
            pass
    parts = {p["part_no"]: p for p in mani.get("parts", [])}
    for part in parts.values():
        part.setdefault("channel_id", int(mani.get("channel_id") or store_ch))

    def save():
        mani["parts"] = [parts[k] for k in sorted(parts)]
        tmp = mani_path + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(mani, f, ensure_ascii=False, indent=1)
        os.replace(tmp, mani_path)

    # A23（2026-12-09）：续传分片验活。旧代码只要 total_size+chunk 相同就
    # 复用整份 manifest 并「已存在跳过」，从不校验消息还在不在/是不是本频道；
    # 死消息被写回 → Range 读超时 → 成品读不出。这里对每个缓存分片做静态判据
    # (跨频道/跨度异常) + 连网 GetMessages 验活，作废的重传。
    if parts:
        _api_id, _api_hash = _api_creds()
        _proxy = None
        try:
            _proxy = _proxy_for_probe()
        except Exception:
            pass
        _alive_sessions = list(active_sessions) if active_sessions else list(SESSIONS)
        _rep = {}
        keep_parts, drop_parts = verify_resume_parts_live(
            parts, store_ch, _alive_sessions, _api_id, _api_hash, _proxy,
            report=_rep)
        if _rep.get("reason"):
            # E519：降级不再静默。只过静态判据 ≠ 分片活着（E517：21 个死消息
            # 跨度 95 全放行）。留一行日志 + 清单标记，后续审计能看到这批没验过。
            print("  A24 续传分片未证活（%s）：%d 个沿用静态判据，字节在不在未知"
                  % (_rep["reason"], len(keep_parts)), flush=True)
            mani["resume_unverified"] = str(_rep["reason"])[:200]
            save()
        if drop_parts:
            print("  A23 续传验活：作废 %d 个失效分片（%s）→ 重传"
                  % (len(drop_parts),
                     ", ".join("#%s:%s" % (k, v) for k, v in
                               sorted(drop_parts.items())[:8])), flush=True)
            parts = keep_parts
            mani["resume_sparse"] = True   # 标记本轮是残缺续传，便于排查
            save()

    print("== %s  %s  区段 %d (每段 %dMiB, 并发 %d 进程)  已完成 %d ==" % (
        display, human(total), nreg, a.chunk_mib, a.jobs, len(parts)), flush=True)
    if not mani.get("src_md5_full") and not a.no_md5 and not mani.get("resume_sparse"):
        print("== 计算源 MD5 ==", flush=True)
        mani["src_md5_full"] = md5_file(src)
        save()
    print("   md5=%s" % (mani.get("src_md5_full") or "skipped"), flush=True)

    todo = []
    for c in range(nreg):
        idx = c + 1
        if idx in parts:
            print("  区段 %d/%d 已存在(msg=%d) 跳过" % (idx, nreg, parts[idx]["message_id"]), flush=True)
            continue
        off = c * chunk
        todo.append((idx, off, min(chunk, total - off)))

    t0 = time.time()
    done_bytes = [0]

    # 2026-11-14（E090）：权重不再写死 1,1,1,1，改成**账号池实测权重**。
    # 事故背景：TG 把上传压到 0.41 MB/s 而本机出口 100 MB/s，慢号和快号
    # 平分片 → 快号早早干完、慢号拖成长尾 → 900s worker 超时 → 整条失败。
    # 池子按 EWMA 吞吐给每个号算权重，慢号自动降权、连败进冷却、到期回池。
    # TG_SESSION_WEIGHTS 仍可手工覆盖（调试用），但不作为默认。
    # 2026-11-14（E096）：**多会话模式下 session_no 必须映射回真实槽位。**
    # gha_upload 在多会话模式（TG_UPLOAD_MULTI_SESSION=1）下**不传**
    # --session-slot，于是 pc_upload 里 session_no = si + 1（数组下标+1）。
    # 但数组下标 ≠ 账号槽位：slot3 被 tgpipe 预留、真实可用是 1/2/4，
    # 于是所有回填都记到池子的 slot1 上 —— 池子学错了对象，
    # 把"最快的那个号"的成绩记在 slot1 名下，权重完全失真。
    # 这里建一张 下标 → 真实 slot 的映射表，回填时用它。
    _slot_of_idx = []
    _pool_w = {}          # 必须先初始化：多会话模式（--session-slot 0）走 `elif _pool_w:`
                          # 时原代码会 UnboundLocalError（E216 顺带修掉）
    _disc = []
    try:
        _disc = TP.discover_sessions()
    except Exception:                                      # noqa: BLE001
        _disc = []
    _all_slots = [d["slot"] for d in _disc]
    if a.session_slot:
        _slot_of_idx = [a.session_slot]
    elif _pool_w:
        _slot_of_idx = sorted(_pool_w.keys())
    elif _all_slots:
        _slot_of_idx = _all_slots
    # 长度不匹配就退回 si+1，并在日志里喊一声，不静默错记
    if len(_slot_of_idx) != len(active_sessions):
        print("  ! 槽位映射长度不符: sessions=%d slots=%d，回填将退化为下标"
              % (len(active_sessions), len(_slot_of_idx)), flush=True)
        _slot_of_idx = list(range(1, len(active_sessions) + 1))

    weights = []
    _slot_ids = []            # E173：weights 每一项对应的真实账号槽位（下标≠槽位）
    if active_sessions:
        try:
            _pool_w = TP.weights()
        except Exception:                                  # noqa: BLE001
            _pool_w = {}
        raw = os.getenv("TG_SESSION_WEIGHTS", "").strip()
        if raw:
            try:
                parsed = [max(0.01, float(x)) for x in
                          raw.replace(":", ",").split(",") if x.strip()]
            except ValueError:
                parsed = []
            if len(parsed) == len(active_sessions):
                weights = parsed
        if not weights and _pool_w:
            _slots = ([a.session_slot] if a.session_slot
                      else sorted(_pool_w.keys()))
            if len(_slots) == len(active_sessions):
                weights = [max(0.01, float(_pool_w.get(sl, 1.0))) for sl in _slots]
                _slot_ids = list(_slots)
        if not weights:
            weights = [1.0] * len(active_sessions)
        # E173：把「一个区段在该号预算内物理上跑不完」的会话权重压到 0。
        # 平滑加权轮询只看相对权重，0.06 的号照样会分到 1/17 的分片；
        # 而它传 128MiB 要 2237s → 一个慢号就能让整轮 ZERO_PROGRESS（E171 的源头）。
        if os.getenv("TG_SESSION_FEASIBILITY", "1") == "1" and _slot_ids:
            try:
                _cw = max(1, int(a.chunk_mib)) * 1024 * 1024
                weights, _excl = feasible_weights(_slot_ids, weights, _cw, _pool_w)
                if _excl:
                    print("  排除不可行会话 slot=%s（%dMiB 区段在该号 1800s 预算内跑不完）"
                          % (",".join(str(x) for x in _excl), int(a.chunk_mib)), flush=True)
            except Exception as _fe:                       # noqa: BLE001
                # 不许静默：但也不许因为筛除失败就不上传
                print("  ! 会话可行性筛除失败（按原权重继续）: %s: %s"
                      % (type(_fe).__name__, str(_fe)[:80]), flush=True)
        print("  池权重=%s" % ",".join("%.2f" % x for x in weights), flush=True)

    # 每个会话保持独立的小 worker 池；总 worker 数仍由 --jobs 控制。
    session_jobs = [a.jobs]
    if active_sessions:
        n = len(active_sessions)
        per_session, extra = divmod(a.jobs, n)
        session_jobs = [per_session] * n
        for i in range(extra):
            session_jobs[n - 1 - i] += 1

    # 分片按会话实测带宽加权，不再简单轮流分配。这样快会话能分到更多
    # 区段，慢会话也不会在快会话结束后独自形成长时间尾巴。
    part_sessions = []
    if active_sessions:
        current = [0.0] * len(active_sessions)
        total_weight = sum(weights)
        for _ in range(len(todo)):
            for i in range(len(current)):
                current[i] += weights[i]
            pick = max(range(len(current)), key=lambda i: (current[i], -i))
            part_sessions.append(pick)
            current[pick] -= total_weight
        counts = [part_sessions.count(i) for i in range(len(active_sessions))]
        print("  会话权重=%s worker=%s 区段=%s" % (
            ",".join("%.2f" % x for x in weights), session_jobs, counts), flush=True)

    if active_sessions:
        executors = [ThreadPoolExecutor(max_workers=max(1, session_jobs[i]))
                     for i in range(len(active_sessions))]
    else:
        executors = [ThreadPoolExecutor(max_workers=a.jobs)]

    futs = {}
    fu_t0 = {}
    _mbps_by_slot = {}
    try:
        _mbps_by_slot = pacing_rate_by_slot()
    except Exception:                                      # noqa: BLE001
        _mbps_by_slot = {}
    _wt_seen = {}
    for pos, (idx, off, length) in enumerate(todo):
        nm = "%s.part%02d" % (base, idx)
        si = 0
        if active_sessions:
            si = part_sessions[pos]
            session = active_sessions[si]
            ex = executors[si]
            session_no = a.session_slot or (si + 1)
        else:
            session = None
            ex = executors[0]
            session_no = a.session_slot or 0
        # E167：墙钟预算按「该区段字节 ÷ 该账号实测单 worker 吞吐」推算。
        # 写死 900s 时，TG 慢到 0.15MB/s 就等于「物理上不可能完成」——
        # 8 个区段整批超时、manifest 一片没落地，整轮产出 0。
        if a.worker_timeout and a.worker_timeout > 0:
            _wt = a.worker_timeout
        else:
            _sl = (_slot_of_idx[si] if _slot_of_idx and si < len(_slot_of_idx)
                   else session_no)
            _mb = _mbps_by_slot.get(int(_sl or 0), 0.0)
            _wt = pick_worker_timeout(0, _sl, _mbps_by_slot, length)
            _wt_seen[(_sl, _mb)] = _wt
        _fu = ex.submit(run_region, src, off, length, nm, session, store_ch,
                        _wt)
        fu_t0[_fu] = time.time()
        futs[_fu] = (idx, length, session_no)
    if _wt_seen:
        print("  区段超时=auto（实测吞吐→预算）：%s" % "，".join(
            "slot%s %.2fMB/s→%ds" % (k[0], k[1], v)
            for k, v in sorted(_wt_seen.items(), key=lambda x: str(x[0][0]))),
            flush=True)
    elif a.worker_timeout and a.worker_timeout > 0:
        print("  区段超时=固定 %ds（TG_WORKER_TIMEOUT 显式覆盖）"
              % a.worker_timeout, flush=True)
    # E216 / E466：整单早停预算 = 真实墙钟 − 余量（见 eta_budget_sec 的注释）。
    # 注意与 gha_next3.rate_limited_max_gb 的「领片预算」是**两个问题**，不再共用 6000。
    # 0 = 关闭早停（只跑不判）。
    _eta_budget = eta_budget_sec() if eta_gate_enabled(a.session_slot) else 0
    if eta_gate_enabled(a.session_slot):
        if _eta_budget > 0:
            print("  整单早停预算=%ds（墙钟 TG_UPLOAD_TIMEOUT=%ss − 余量 %ds）"
                  % (_eta_budget, os.getenv("TG_UPLOAD_TIMEOUT") or "7200",
                     ETA_BUDGET_GUARD_SEC), flush=True)
    else:
        print("  固定 session slot%s：关闭整单 ETA 早停；保留零进展僵死闸门，有进度持续上传"
              % a.session_slot, flush=True)
    _eta_parts = 0            # 本轮（不含历史 manifest）落地的区段数
    # 样本门槛：默认「至少 300s 且至少 2 段」才判；测试/调试可用环境变量收紧。
    try:
        _eta_min_el = float(os.getenv("EMBYTG_UPLOAD_ETA_MIN_ELAPSED", "300"))
        _eta_min_parts = int(os.getenv("EMBYTG_UPLOAD_ETA_MIN_PARTS", "2"))
    except ValueError:
        _eta_min_el, _eta_min_parts = 300.0, 2
    # E221：零进展僵死窗。_stall<=0 表示关闭；未设 = 自动按「一段在最慢可活速率
    # 上传完的时间」推算（见 stall_window）。
    _stall_env = os.getenv("EMBYTG_UPLOAD_STALL_SEC")
    planned_jobs = max(1, min(a.jobs, len(futs)))
    if _stall_env is None:
        _wt_ceil = a.worker_timeout if (a.worker_timeout and a.worker_timeout > 0) \
            else (max(_wt_seen.values()) if _wt_seen else 1800)
        # E229：优先用**这个号刚实测到的吞吐**算闸门。E221 的 0.05MB/s 只是硬地板，
        # 而慢号的实测值本来就贴着 0.04–0.05 —— 拿地板值当阈值等于「按体检报告
        # 判死刑」：671s 的理论值与 675s 的闸门只差 4 秒，任何抖动都必然被误杀。
        _stall_rate = 0.0
        try:
            if a.session_slot:
                _stall_rate = float(_mbps_by_slot.get(int(a.session_slot), 0.0) or 0.0)
            elif _mbps_by_slot:
                _stall_rate = max(float(v or 0.0) for v in _mbps_by_slot.values())
        except (TypeError, ValueError):
            _stall_rate = 0.0
        if _stall_rate > 0:
            _stall = stall_window_measured(chunk, _stall_rate, _wt_ceil,
                                           jobs=planned_jobs)
            print("  僵死闸门口径：实测 slot%s %.2fMB/s × %d 并发 × 1.5 → %ds"
                  % (a.session_slot or "-", _stall_rate, planned_jobs, _stall), flush=True)
        else:
            # 2026-12-03：没有实测吞吐时**不能**用 stall_window 的 0.05MB/s 地板
            # 反推出 671s —— 同一份日志里「区段超时=auto」此时取的是 1800s 预算，
            # 671s < 1800s 就等于「注定在第一片可能落地之前判死」。这就是
            # 「明明在传却报 ZERO_PROGRESS」的第二条假失败路径。
            # 没有速率数据时把闸门抬到区段预算本身：真僵死由 worker 硬超时兜底，
            # 闸门只负责「全批静默」，不负责给未知速率定死刑。
            _stall = max(int(_wt_ceil), stall_window(chunk, _wt_ceil))
            print("  僵死闸门口径：无实测吞吐 → 取区段预算 %ds（不得短于它，防误杀慢号）"
                  % _stall, flush=True)
    else:
        try:
            _stall = int(_stall_env or 0)
        except ValueError:
            _stall = 0
    if _stall > 0:
        print("  僵死闸门=%ds（这么久还没有任何区段落地 → 判僵死，交回 claim）"
              % _stall, flush=True)
        if _LEASE:
            # 2026-12-14（self-improve）：看门狗是兜底，需要两样东西才判得准：
            # ①主判据的闸门（不得比它更早判死）；②一段的字节数（真兜底时用
            # chunk/idle 交上界）。只在这一刻发布，**不含**MD5/RPC 的前置耗时。
            _LEASE.update({"stall_gate": int(_stall), "chunk_bytes": int(chunk),
                           "jobs": planned_jobs})
    try:
        for fu in _iter_completed(futs, _stall):
            idx, length, session_no = futs[fu]
            # run_region 现在返回 (msg, 耗时)；兼容旧签名
            _res = fu.result()
            if isinstance(_res, tuple):
                msg, _dur = _res
            else:
                msg, _dur = _res, time.time() - fu_t0.get(fu, time.time())
            parts[idx] = {"part_no": idx, "message_id": msg,
                          "channel_id": store_ch,
                          "plain_size": length, "stored_size": length}
            if os.environ.get('EMBYTG_UPLOAD_RUN'):
                parts[idx]['upload_run'] = os.environ['EMBYTG_UPLOAD_RUN']
            done_bytes[0] += length
            if _LEASE:
                _LEASE["last_part"] = time.time()
            save()
            el = time.time() - t0
            print("  OK 区段 %d/%d -> msg=%d  %s  session=%s  累计 %.2f MB/s" % (
                idx, nreg, msg, human(length), session_no or "-",
                done_bytes[0] / el / 1e6), flush=True)
            # 2026-11-14（E090）：把这一片的**实测吞吐**回填账号池。
            # 没有这一步，池子只能记住「谁快」却不能「谁刚刚变快/变慢」，
            # 权重就永远停在初始值，等于没做池化。
            try:
                # fu_t0 是提交时间，含排队；用 worker 自己的耗时才准（E099）
                _mb = (length / 1e6) / max(0.001, _dur)
                # session_no 是 1 起的数组下标；映射回真实账号槽位再记账，
                # 否则多会话模式下全部记到 slot1（E096）。
                _idx0 = int(session_no or 1)
                if 1 <= _idx0 <= len(_slot_of_idx):
                    _sn = _slot_of_idx[_idx0 - 1]
                else:
                    _sn = _idx0
                TP.report(_sn, True, _mb)
            except Exception as _pe:                       # noqa: BLE001
                # 别静默：池子回填失败等于池化失效，必须看得见
                print("  ! 池回填失败 slot=%r: %s: %s"
                      % (session_no, type(_pe).__name__, str(_pe)[:80]), flush=True)
            # E216：整单 ETA 闸门。判的是「剩下的活按**本轮实测**速率跑不完预算」，
            # 不是「这一片慢」：慢号不该占着 lane 磨完整个文件。manifest 里已完成
            # 的区段全部保留，交回 claim 让更快的号复领续传，一个字节都不白传。
            _eta_parts += 1
            if _eta_budget > 0:
                _el2 = time.time() - t0
                _rem = total - sum(p["plain_size"] for p in parts.values())
                if job_eta_exceeded(_rem, done_bytes[0], _el2, _eta_budget,
                                    min_elapsed=_eta_min_el,
                                    min_parts=_eta_min_parts,
                                    parts_done=_eta_parts):
                    _rate2 = done_bytes[0] / max(1.0, _el2)      # B/s
                    raise JobTooSlow(
                        "剩余 %.0fMB ÷ 实测 %.2fMB/s = ETA %ds > 预算 %ds"
                        "（本轮已落地 %d/%d 段）"
                        % (_rem / 1e6, _rate2 / 1e6, _rem / max(1.0, _rate2),
                           _eta_budget, len(parts), nreg))
    except JobTooSlow as _js:
        # E216：早停不是「文件坏了」，是「这个号现在跑不完」，所以：
        #   ① manifest 落盘（已完成区段全保留，下轮续传）
        #   ② 记一次池失败（连败两次 → 该号 30 分钟冷却，别再派大文件）
        #   ③ 掐掉还在跑的 worker（不留孤儿继续烧 TG 配额）
        #   ④ 以 rc=7 退出 → run_one.sh 跳过第二次 attempt，claim 立刻释放
        try:
            save()
        except Exception:                                  # noqa: BLE001
            pass
        print("ETA_TOO_SLOW %s" % _js, flush=True)
        try:
            _i3 = int(session_no or 1)
            _sn3 = (_slot_of_idx[_i3 - 1]
                    if 1 <= _i3 <= len(_slot_of_idx) else _i3)
            # 2026-12-04（E348）：失败也要带上**实测速率**。
            # 旧代码传 None → 池子只做半衰，从不学习真实值：slot4 实测 1.44GB/480s
            # = 2.86MB/s，池里却被衰到 0.066 → slow_slot 按 0.066 判「慢号让路」，
            # 一条 2.86MB/s 的 lane 被自己的假数据停掉（04:06 实测 slow_slot_skip）。
            _mb3 = done_bytes[0] / max(1.0, time.time() - t0) / 1e6
            TP.report(_sn3, False, _mb3 if _mb3 > 0 else None, "eta_too_slow")
        except Exception:                                  # noqa: BLE001
            pass
        _STOP["deliberate"] = True
        _kill_workers()
        sys.stdout.flush()
        sys.stderr.flush()
        for ex in executors:
            ex.shutdown(wait=False, cancel_futures=True)
        os._exit(7)
    except UploadStalled as _st:
        # E221：整整 _stall 秒没有任何区段落地 —— 判「僵死」，不判「慢」。
        # 慢由 E216 的整单 ETA 闸门兜；而零落地时那段判据根本不触发
        # （job_eta_exceeded 的 done<=0 / parts<min 直接 return False），
        # 于是只能等每个 worker 撞满 1800s 墙钟，一条 lane 白占 30 分钟、产出 0。
        # 实测 2026-11-27 全天 12 次 ZERO_PROGRESS，单次实测 1803s，全部是这条路径。
        _el3 = time.time() - t0
        running = sum(future.running() for future in futs)
        queued = sum(not future.done() and not future.running() for future in futs)
        try:
            save()
        except Exception:                                  # noqa: BLE001
            pass
        # 池子必须学到「这个号刚才一段都没传上去」：零进展不产生吞吐样本，
        # 不显式记失败，它的旧 mbps 会一直把它排在最前面（本次事故的成因）。
        #
        # 2026-12-04（E350）：**零落地本身就是一个速率上界**。worker 在 _el3 秒
        # 里连一个 chunk 都没传完 → 单连接速率必然 < chunk/_el3。旧代码传 None，
        # 池子只做半衰（2.65→1.32→0.66），每次都还比真实值高一个数量级，于是
        # 下一轮继续按 0.66 选 79MiB 分片、2 并发 → 单连接被切到 0.12MB/s →
        # 又撞 600s 闸门。slot2 20:01–20:12 连撞三次，每次白烧 10 分钟 +
        # 一次源站下载。上界直接压到 min(旧值, chunk/T)，下一轮才可能选
        # 16MiB/1 并发，在闸门内真正落地。
        _stall_secs = getattr(_st, "secs", 0) or _el3
        _bound = stall_rate_bound(chunk, _stall_secs)
        _reported = set()
        try:
            for _fu3, (_i3, _l3, _s3) in futs.items():
                if _fu3.done():
                    continue
                _n3 = int(_s3 or 1)
                _sl3 = (_slot_of_idx[_n3 - 1]
                        if 1 <= _n3 <= len(_slot_of_idx) else _n3)
                if _sl3 in _reported:
                    continue
                _reported.add(_sl3)
                TP.report(_sl3, False, _bound,
                          "stall_no_part chunk=%dMiB/%ds bound=%.3fMB/s"
                          % (a.chunk_mib, int(_stall_secs), _bound), cap=True)
        except Exception:                                  # noqa: BLE001
            pass
        if _eta_parts <= 0:
            print("ZERO_PROGRESS 本轮 %.0fs 内 0 个区段落地（%d 个 worker 在传，%d 个区段排队）"
                  " —— 判僵死，交回 claim 换号复领" % (_el3, running, queued), flush=True)
            _rc = 6
        else:
            # 报**停滞时长**，不是整轮时长（见 UploadStalled.secs 注释）
            print("STALL_NO_PART 连续 %.0fs 无新区段落地（整轮 %.0fs，已落地 %d 段，"
                  "%d 个 worker 仍挂着，%d 个区段排队）—— 尾巴僵死，manifest 保留交回 claim 续传"
                  % (_stall_secs, _el3, _eta_parts, running, queued), flush=True)
            _rc = 7
        _STOP["deliberate"] = True
        _kill_workers()
        sys.stdout.flush()
        sys.stderr.flush()
        for ex in executors:
            ex.shutdown(wait=False, cancel_futures=True)
        os._exit(_rc)
    except BaseException:
        # Do not wait for the other 7 workers after one part fails.  They may
        # be stuck in long Telegram retries; waiting here hides the traceback
        # for hours and leaves the whole job unable to move to its retry.
        try:
            save()
        except Exception:
            pass
        # 2026-11-14（E090）：失败也要回填池子，否则「谁在失败」永远学不到，
        # 连败计数无法累积，坏号永远不会被冷却。
        try:
            for _fu2, (_i2, _l2, _s2) in futs.items():
                if _fu2.done() and _fu2.exception() is not None:
                    _i2w = int(_s2 or 1)
                    _sn2 = (_slot_of_idx[_i2w - 1]
                            if 1 <= _i2w <= len(_slot_of_idx) else _i2w)
                    TP.report(_sn2, False, None, str(_fu2.exception())[:100])
        except Exception:                              # noqa: BLE001
            pass
        traceback.print_exc()
        sys.stderr.flush()
        sys.stdout.flush()
        for ex in executors:
            ex.shutdown(wait=False, cancel_futures=True)
        os._exit(1)
    else:
        # 2026-12-11（每日深挖·产能）：数据已全部落地（所有 future 已完成），
        # 先把号让出去，再等 executor 收尾。原来 shutdown(wait=True) 撞上
        # 僵死/重试中的 worker 时会一直攥着租约续期，后面的 claim 全被
        # 凭据闸门 rc=9 打回（slot2 实测被占 17 分钟、3 条 claim 白跑）。
        if _LEASE:
            _lease_release_final()
            print("SESSION_LEASE_RELEASED_EARLY（上传段全部落地，先让号）", flush=True)
        for ex in executors:
            ex.shutdown(wait=True)

    got = sum(p["plain_size"] for p in parts.values())
    mani["done"] = (len(parts) == nreg and got == total)
    mani['measured_run'] = os.environ.get('EMBYTG_UPLOAD_RUN')
    save()
    el = time.time() - t0
    print("\n== 完成 %d/%d 段 合计 %s / 源 %s  %s  用时 %.1fs ==" % (
        len(parts), nreg, human(got), human(total),
        "OK" if mani["done"] else "不完整", el), flush=True)
    print("MANIFEST=%s" % mani_path)
    # E500（2026-12-11）：把整集实测平均吞吐记进池表。slow_slot 的预算判据
    # 要的是「这一集能不能在 budget 内传完」，证据只能是整集 bytes/secs；
    # 用最后一段（32MiB/8MiB，含 TG 尾部延迟）代表整轮，会把已经传完一整集
    # 的限速号判成「干不动」并让它每 3 分钟空转一次（见 tg_pool.report_job）。
    if mani.get("done") and el > 0:
        try:
            _sn5 = session_slot_no(SESSIONS, active_sessions, a.session_slot)
            if _sn5:
                TP.report_job(_sn5, got, el)
        except Exception:                              # noqa: BLE001
            pass


if __name__ == "__main__":
    try:
        main()
    except QuotaRest as _e:
        # 不是错误，是"到额度了"：干净退出，让 lane 稍后再来。
        print("# 额度休息：%s" % _e, flush=True)
        sys.exit(3)
