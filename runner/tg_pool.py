#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""TG 账号池 —— 按实测吞吐自动加权、自动淘汰。

为什么需要池子（2026-11-14 事故）：
    账号被写死成「TG_SESSION_STRING + TG_SESSION_STRING_2」，加第 3/4 个号
    要么被挡（pc_upload 只认 2 个），要么均匀分片（权重硬编码 1,1,1,1）。
    实测当天 TG 把上传压到 0.41 MB/s，本机出口却有 100 MB/s ——
    说明「哪个号快、哪个号被限」是动态变化的，写死权重等于把最快的号
    和已经被限速的号当成一样快，分片全被慢号拖住，最后 worker 超时。

池子的三条规则：
    1. 权重来自**实测**：每个号记 EWMA 吞吐（MB/s），不写死。
    2. 淘汰是**临时**的：连续失败或吞吐低于阈值的号进 cooldown，到期自动
       回池（只降权不进冷宫，防止一次抖动永久废掉一个号）。
    3. 池子空了不硬传：全网都慢时返回最小可行分配，而不是把分片全塞给
       一个已经超时的号。

落盘：config/tg_pool.json（可读、可手改、可纳入备份）。
"""
import contextlib
import json
import os
import re
import threading
import time

# 2026-12-04（E348 的根）：**必须按真源路径定位池表。**
# 远端每条 lane 跑在 /opt/embytg-runner-N/，里面的 *.py 都是指向 /opt/embytg-runner
# 的符号链接。`abspath(__file__)` 不解析符号链接 → HERE=/opt/embytg-runner-N →
# POOL=-N/config/tg_pool.json —— 而那个文件**不存在**（只有 -N/config/channel_caps.json）。
# 于是远端 lane 读到的池子是空的：没有吞吐样本 → jobs_for_rate 不收窄并发（slot3
# 用 4 并发把 0.66MB/s 的单连接切成 0.27MB/s）、没有冷却、slow_slot 没有尺寸上限，
# 最后表现成"号很慢、每小时 6 次 upload_fail"。用 realpath 后全机共用一个池表。
HERE = os.path.dirname(os.path.realpath(__file__))
POOL = os.getenv("EMBYTG_TG_POOL") or os.path.join(HERE, "config", "tg_pool.json")

# 慢于这个速度视为「已被限速」，权重压到下限但仍保留在池里
SLOW_MBPS = 1.5
# 连续失败这么多次进 cooldown
FAIL_TRIP = 2
# cooldown 时长（秒）；到期自动回池，权重从 MIN_WEIGHT 爬起
COOLDOWN_SEC = 1800
# 权重上下限：下限保证慢号还能分到一点活（便于恢复后重新测速）
MIN_WEIGHT = 0.05
MAX_WEIGHT = 4.0
# EWMA 平滑系数：新样本占 30%
ALPHA = 0.3
# 失败时速度估计的衰减下限（MB/s）：0.05 ≈ 一个 32MiB 区段要 11 分钟，
# 与「物理上传不完」同义；不再往下降是因为再低就没有区分度了。
MIN_MBPS = 0.05
# 只有**传输层**失败才衰减速度估计：它们说明「这个号现在传不动」。
# 源站错、找不到剧、配额闸门这类跟 TG 速度无关的失败不能连坐。
RATE_ERR_RE = re.compile(
    r"stall_no_part|stall_no|eta_too_slow|worker 超时|flood|FloodWait|"
    r"timeout|超时|ZERO_PROGRESS|zero_part", re.I)


def _load():
    try:
        with open(POOL, encoding="utf-8") as fh:
            d = json.load(fh)
        return d if isinstance(d, dict) else {}
    except Exception:                                      # noqa: BLE001
        return {}


def _save(d):
    """原子写 + 进程内互斥。

    2026-11-14（E093）：**并发写会互相踩死，而且异常被上层吞掉，池化静默失效。**
    实测：8 个上传线程同时 TP.report() → 抢同一个 POOL.tmp →
    FileNotFoundError: tg_pool.json.tmp -> tg_pool.json
    （A 线程写 tmp，B 线程 os.replace 把它搬走，A 再 replace 就找不到）
    结果：上传正常出片，池子永远停在初始值，等于没做池化。

    修法：① 线程锁串行化；② tmp 文件名带 pid+线程 id，彻底避让。
    """
    with _get_lock():
        _save_unlocked(d)


def _save_unlocked(d):
    """调用方必须已持有 _get_lock()。"""
    os.makedirs(os.path.dirname(POOL), exist_ok=True)
    tmp = "%s.%d.%d.tmp" % (POOL, os.getpid(), threading.get_ident())
    with open(tmp, "w", encoding="utf-8") as fh:
        json.dump(d, fh, ensure_ascii=False, indent=1)
    os.replace(tmp, POOL)


_LOCK = None


def _get_lock():
    """惰性建锁。用 RLock：_report_locked 已持锁时内部还会调 _save，普通 Lock 会自锁死。"""
    global _LOCK
    if _LOCK is None:
        _LOCK = threading.RLock()
    return _LOCK


def _now():
    return time.time()


def discover_sessions():
    """按 N 排序返回可用 session 字符串（slot 序号即 1 起的下标）。"""
    items = []
    for k, v in os.environ.items():
        if not k.startswith("TG_SESSION_STRING"):
            continue
        v = (v or "").strip()
        if not v:
            continue
        sfx = k[len("TG_SESSION_STRING"):]
        if sfx.startswith("_") and sfx[1:].isdigit():
            idx = int(sfx[1:])
        elif not sfx:
            idx = 1
        else:
            continue
        items.append((idx, v))
    out, seen = [], set()
    for idx, v in sorted(items):
        if v in seen:
            continue
        seen.add(v)
        out.append({"slot": idx, "session": v})
    return out


def _entry(d, slot):
    nodes = d.setdefault("nodes", {})
    e = nodes.setdefault(str(slot), {})
    e.setdefault("mbps", 0.0)          # EWMA 吞吐
    e.setdefault("fails", 0)           # 连续失败
    e.setdefault("ok", 0)              # 累计成功区段
    e.setdefault("cooldown_until", 0.0)
    # E588（2026-12-14）：**运营停泊与自动冷却分开存。**
    # cooldown_until 是「自动判据」的产物（连败/太慢），成功上报可以清它；
    # park_until 是「人/值守 agent 的决定」，任何 ok=True 都不许动 —— 21:30 给
    # slot2 设的 6h 停泊就是被 23:27 一单在飞作业的收尾成功擦掉的。
    e.setdefault("park_until", 0.0)
    e.setdefault("last_mbps", 0.0)
    # E500（2026-12-11）：最近一次**完整成功**上传的整集平均吞吐。
    # last_mbps 是最后一个区段的速率（含 TG 尾部延迟，噪声大）；预算判据问的是
    # 「这一集能不能在 budget 内传完」，对应的证据只能是整集 bytes/secs。
    e.setdefault("job_mbps", 0.0)
    e.setdefault("job_ts", 0)
    return e


def weights(now=None):
    """返回 {slot: weight}，已排除 cooldown 中的号。"""
    now = now or _now()
    d = _load()
    ss = discover_sessions()
    out = {}
    for s in ss:
        e = _entry(d, s["slot"])
        if max(float(e.get("cooldown_until") or 0),
               float(e.get("park_until") or 0)) > now:
            continue                                   # 冷却/停泊中，不分活
        mb = float(e.get("mbps") or 0)
        if mb <= 0:
            w = 1.0                                     # 新号给中性权重
        else:
            w = max(MIN_WEIGHT, min(MAX_WEIGHT, mb / max(SLOW_MBPS, 0.01)))
        out[s["slot"]] = w
    if not out:                                        # 全在冷却 → 强行全回池
        for s in ss:
            out[s["slot"]] = MIN_WEIGHT
    return out


def report(slot, ok, mbps=None, err=None, cap=False):
    """记一次结果。ok=True 记吞吐；ok=False 累计失败，到阈值进冷却。

    cap=True（E350，2026-12-04）：mbps 是**上界**而不是测量值 —— 例如「区段
    字节 ÷ 僵死闸门时长」：worker 在 T 秒里连一个 chunk 都没传完，那它的真实
    速率必然 < chunk/T。这种时候 EWMA 会把硬事实稀释掉（0.66 与 0.14 混合后
    还留 0.5，下一轮照样按 0.5 选 60MiB 分片，再撞一次闸门）。上界必须直接
    取 min(旧值, 上界)：宁可低估（分片变小、并发变 1），也不要再把一轮
    27 分钟白烧。

    2026-11-14（E093）：**读-改-写必须整段加锁。**
    原来 _load() 在锁外，8 个线程各自读到同一份旧快照，
    各改自己的一格再整份覆盖回去 → 后写的把先写的抹掉。
    实测 8 次并发只留下 2 条记录，池子学到的数据是残缺的。

    2026-12-04（E348）：现在四条 lane 共用同一张池表（见 POOL 的注释），
    线程锁管不了别的进程 —— 各 lane 同时收尾时同样是「读旧快照→整份覆盖」。
    再加一把 flock（锁文件另开，POOL 本身会被 os.replace 换掉）。
    """
    with _get_lock():
        with _cross_lock():
            return _report_locked(slot, ok, mbps, err, cap)


def report_job(slot, nbytes, secs, ts=None):
    """记一次**整集**上传的实测平均吞吐（E500）。

    为什么需要它（2026-12-11 18:2x 现场）：slot2 是 0.06MB/s 的限速号，
    15:52 用 4549s 传完 278MB（整集平均 0.061MB/s，**在 6000s 预算内**），
    但最后一个区段只跑到 0.042MB/s → slow_slot 的 min(EWMA, last) 把速率
    估成 0.042 → cap 0.19GB < 0.25GB 最小可干量 → 判 skip。此后它每 180s
    醒一次、一次都不领（6 小时 30 个零字节轮），要等 3h 样本过期才放一次
    探针 —— 「传完了证明能干，却被判不能干」，自我实现的预言。

    预算判据的物理量就是「整集 bytes ÷ 整集秒数」，直接记这一个数，
    不用单个区段去代表整轮。只写 job_* 两格，不碰 EWMA/sample_ts：
    分片/并发仍按 EWMA 走，那是**单段**决策，噪声容忍度不同。
    """
    try:
        nb = float(nbytes or 0)
        sc = float(secs or 0)
    except (TypeError, ValueError):
        return None
    if nb <= 0 or sc <= 0:
        return None
    mb = nb / 1e6 / sc
    with _get_lock():
        with _cross_lock():
            d = _load()
            e = _entry(d, slot)
            e["job_mbps"] = round(mb, 4)
            # ts 只给「从历史 RUN_SUMMARY 回填」用：时刻必须是那次上传的真实
            # 收尾时刻，否则等于把旧样本伪装成新样本，slow_slot 的 6h 新鲜度
            # 判据就失效了。
            e["job_ts"] = int(ts or _now())
            e["job_bytes"] = int(nb)
            e["job_secs"] = int(sc)
            _save_unlocked(d)
            return e


def park(slot, sec, reason=None):
    """运营停泊一个槽：到点自动回池，**任何成功上报都不会解除它**（E588）。

    与 cooldown_until 的区别只有一个，但这个区别是根因：
    冷却的解除判据是「有新证据表明恢复」（吞吐 ≥ SLOW_MBPS），由 report() 负责；
    停泊是运营决定（应急降载/等限速解除/避让窗口），只能由时间或人解除。
    """
    sec = float(sec or 0)
    if sec <= 0:
        return False
    with _get_lock():
        with _cross_lock():
            d = _load()
            e = _entry(d, slot)
            e["park_until"] = _now() + sec
            if reason:
                e["park_reason"] = str(reason)[:200]
            _save_unlocked(d)
            return True


@contextlib.contextmanager
def _cross_lock():
    """跨进程互斥；拿不到锁也照常写（宁可偶发丢一格，不可因为锁坏了不上传）。"""
    try:
        import fcntl
    except Exception:                                      # noqa: BLE001
        yield
        return
    os.makedirs(os.path.dirname(POOL), exist_ok=True)
    fh = None
    try:
        fh = open(POOL + ".lock", "a+")
        fcntl.flock(fh.fileno(), fcntl.LOCK_EX)
    except Exception:                                      # noqa: BLE001
        if fh:
            fh.close()
        fh = None
    try:
        yield
    finally:
        if fh:
            try:
                fcntl.flock(fh.fileno(), fcntl.LOCK_UN)
            except Exception:                              # noqa: BLE001
                pass
            fh.close()


def _report_locked(slot, ok, mbps=None, err=None, cap=False):
    d = _load()
    e = _entry(d, slot)
    now = _now()
    if ok:
        e["fails"] = 0
        e["ok"] = int(e.get("ok") or 0) + 1
        if mbps and mbps > 0:
            old = float(e.get("mbps") or 0)
            e["mbps"] = round(mbps if old <= 0 else (ALPHA * mbps + (1 - ALPHA) * old), 3)
            e["last_mbps"] = round(float(mbps), 3)
            # E390：真实吞吐样本时刻。slow_slot 的重测闸门只认它（updated
            # 每次失败都刷新，拿 updated 判「样本过期」等于永不过期）。
            e["sample_ts"] = int(now)
        # E588（2026-12-14 00:3x）：**活跃冷却不许被「慢成功」擦掉。**
        # 现场（slot2）：21:30 按 0.064MB/s 实测设了 6h 应急停泊；那一单是 21:10
        # 就在飞的，23:27 rc=0 收尾，每个区段 ok=True 的 report 都把 cooldown_until
        # 归零 → 23:30 立刻又领了一单，2.3 小时只搬 520MB。慢号把一单传完只证明
        # 「它还在慢慢搬」，不证明「Telegram 限速已解除」。
        # 判据：成功的实测吞吐仍低于 SLOW_MBPS 且冷却尚未到期 → 保留冷却；
        # 真变快（≥SLOW_MBPS 的区段样本）才解除。失败路径（下面 else）不动。
        _n = float(mbps or 0)
        _cd = float(e.get("cooldown_until") or 0)
        if not (_cd > now and 0 < _n < SLOW_MBPS):
            e["cooldown_until"] = 0.0
    else:
        e["fails"] = int(e.get("fails") or 0) + 1
        e["last_err"] = (err or "")[:120]
        # 2026-12-04（E348）：**失败只要真的搬了字节，就按实测速率更新，不许半衰。**
        # 旧逻辑只有 ok=True 才学速率，失败一律半衰 → slot4 把 1.44GB 传完用了 480s
        # （2.86MB/s）却因为 ETA 判据没过被记成「失败」，池子把它一路衰到 0.066，
        # 于是 slow_slot 认定它是慢号并让它让路 —— 一条 2.86MB/s 的通道被假数据停摆。
        _mb = float(mbps or 0)
        if _mb > 0:
            _old = float(e.get("mbps") or 0)
            if cap:
                # E350：上界不是样本，是硬事实 —— 不混 EWMA，直接压低到 min。
                e["mbps"] = round(min(_old, _mb) if _old > 0 else _mb, 3)
            else:
                e["mbps"] = round(_mb if _old <= 0 else (ALPHA * _mb + (1 - ALPHA) * _old), 3)
            e["last_mbps"] = round(_mb, 3)
            e["sample_ts"] = int(now)                  # E390：真搬过字节才算样本
        # 2026-11-27（E224）：**失败也必须让「这个号有多快」的估计往下走。**
        # 零进展/超时/超额度的失败不产生吞吐样本，旧版 mbps 就永远停在乐观值：
        # 实测 slot2 真实 0.02MB/s，池里记着 2.232 → gha_next3.rate_limited_max_gb
        # 按 2.232 放行 1.4–3.1GB 的集，每一轮都物理上传不完，再空转 11 分钟。
        # 半衰而不是清零：健康号偶发一次抖动，一个任务内十几片 ok 样本就能把
        # EWMA（ALPHA=0.3）拉回真值，不会被一次误判长期压低。
        elif RATE_ERR_RE.search(str(err or "")):
            _old = float(e.get("mbps") or 0)
            if _old > 0:
                e["mbps"] = round(max(MIN_MBPS, _old * 0.5), 3)
        # 「675s 零区段落地」是硬事实（E221），一次就该下课：
        # 等连败两次再冷却，等于再白送 675s + 一次源站下载。
        _trip = 1 if str(err or "").startswith("stall_no_part") else FAIL_TRIP
        if e["fails"] >= _trip:
            e["cooldown_until"] = now + COOLDOWN_SEC
            e["fails"] = 0                             # 进冷却后计数归零，留回血机会
    e["updated"] = int(now)
    _save_unlocked(d)
    return e


def snapshot():
    """给人看的池子状态。"""
    d = _load()
    now = _now()
    rows = []
    nodes = d.get("nodes") or {}
    # 2026-11-27（E224）：环境里没有 TG_SESSION_STRING（比如直接 `python3 tg_pool.py`
    # 排查时没 source runner.env）也要能看到池文件里记着的号 —— 否则这张表是空的，
    # 「池表会过期」这类问题只能靠猜。
    slots = {s["slot"] for s in discover_sessions()}
    for k in nodes:
        try:
            slots.add(int(k))
        except (TypeError, ValueError):
            continue
    for _slot in sorted(slots):
        s = {"slot": _slot}
        e = _entry(d, s["slot"])
        cd = max(float(e.get("cooldown_until") or 0),
                 float(e.get("park_until") or 0))
        rows.append({
            "slot": s["slot"],
            "mbps": round(float(e.get("mbps") or 0), 2),
            # 2026-11-16（E147）：`last_mbps` 必须一起给出来。
            # `pc_upload._adapt_speed_plan` 用它判断「这条通道近期真的快过吗」——
            # 没有它，试探轮永远只能靠 PC_FORCE_PROBE 手工开，等于死代码。
            "last_mbps": round(float(e.get("last_mbps") or 0), 2),
            # E650（2026-12-16）：把「整集平均吞吐」和它的样本时刻暴露出来。
            # pc_upload 的领片后节奏（分片/并发/僵死闸门）要取「EWMA 与整集实测
            # 的较小者」（与 slow_slot.py 同一条 E374/E500 规则）；以前 snapshot
            # 不给这两个字段，于是三个节奏判据只看单区段 EWMA —— 快号爆一把后
            # EWMA 7.4 而真实 0.8，仍按 512MiB×8 派活，15 分钟零落地。
            "job_mbps": round(float(e.get("job_mbps") or 0), 4),
            "job_ts": int(float(e.get("job_ts") or 0)),
            "ok": int(e.get("ok") or 0),
            "fails": int(e.get("fails") or 0),
            "cooling": cd > now,
            "cool_left_min": round((cd - now) / 60.0, 1) if cd > now else 0,
            "last_err": e.get("last_err") or "",
        })
    return rows


if __name__ == "__main__":
    import argparse
    ap = argparse.ArgumentParser()
    ap.add_argument("--reset", action="store_true", help="清空池的统计")
    ap.add_argument("--set", nargs=2, metavar=("SLOT", "MBPS"), help="手工设某号吞吐")
    ap.add_argument("--park", nargs=2, metavar=("SLOT", "SEC"), help="运营停泊某槽 N 秒（成功不解除）")
    a = ap.parse_args()
    if a.reset:
        _save({})
        print("池已清空")
    elif a.set:
        report(int(a.set[0]), True, float(a.set[1]))
        print("已设置 slot%s = %s MB/s" % (a.set[0], a.set[1]))
    elif a.park:
        print("停泊 slot%s %ss → %s" % (a.park[0], a.park[1],
              "OK" if park(int(a.park[0]), float(a.park[1])) else "无效秒数"))
    print("%-6s %-8s %-6s %-6s %-8s %s" % ("slot", "MB/s", "成功", "连败", "状态", "最近错误"))
    for r in snapshot():
        st = "冷却 %.0fmin" % r["cool_left_min"] if r["cooling"] else "可用"
        print("%-6s %-8.2f %-6d %-6d %-8s %s" % (
            r["slot"], r["mbps"], r["ok"], r["fails"], st, r["last_err"][:40]))
