#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""budget_gate.py —— 下载前的「日字节预算 + 匀速闸门」（E148/E151）

为什么要有它
------------
TG 账号和源服都有日流量上限，但 runner 在此之前**没有任何字节闸门**：谁快谁
全速。2026-11-16 的表现是前 5 小时烧掉 204GB（41GB/h），之后 19 小时落在
throttled 区间空转（单段 134MB 传不完 → worker 900s 超时 → UPLOAD failed
→ claim 释放回队首）。「上传超时」是症状，「前 5 小时烧光、后 19 小时空转」
才是病根（docs/ERRORS.md E148）。

怎么算
------
不写死速率，按「剩余预算 ÷ 剩余小时」算出此刻该走多快：
    pace = (daily_gb - used_today) / hours_left
四个 lane 共用同一个 pace（用最近 60 分钟的实际落地字节比，而不是各算各的，
否则 4 个 lane 各自放行 → 实际 4 倍速）。预算紧张时只放行 new（净增集数），
fill/upgrade（洗版）让路：洗版不许抢新增集的配额。

判据是「已经落地多少」，不是「已经领了多少」：landed_at 只在文件落进 teldrive
后才有，所以下载中的文件还没进账 —— 这是已知偏差，用 slack(1.25) 吸收。
2026-12-11（E472）起，**决策会先把本机槽位在飞 claim 的 sizeof 扣掉**
（remaining_eff = 日上限 − 已落地 − 在飞），并把这个数作为 claim_cap_gb 交给
run_one → gha_next3 的 --budget-cap-gb 限制「这一单最大能领多大」。

退出码
------
0   放行
75  需要等待（stdout JSON 里有 wait_sec）
3   预算硬停（今日预算或月度安全线已到）

env 覆盖（全部可配，不写死）
---------------------------
TG_BUDGET_GATE=0            完全关闭闸门
TG_BUDGET_DB                tg.db 路径
TG_BUDGET_CFG               .ingest_budget.json 路径
TG_BUDGET_DAILY_GB          日上限（默认取 cfg）
TG_BUDGET_SLACK             允许超 pace 的倍数（默认 1.25）
TG_BUDGET_MIN_STOP_GB       剩余低于此值直接停（默认 1.0）
TG_BUDGET_MIN_RATE_GB_H     new lane 的速率下限（默认 2.0 GB/h）
TG_BUDGET_NEW_RESERVE_FRAC  剩余预算低于日上限的这个比例时，非 new lane 停（默认 0.35）
TG_BUDGET_WINDOW_SEC        滑动窗口（默认 3600）
TG_BUDGET_COUNT_INFLIGHT    1/0：在飞 claim 是否从余量里扣（默认 1；0 = 旧行为）
TG_BUDGET_COMMITTED_WAIT    余量被在飞吃光后的重查间隔秒（默认 600）
TG_BUDGET_DAILY_WAIT        daily_exhausted 的等待秒（默认 1800，跨日会被夹到零点）
TG_BUDGET_MONTH_WAIT        month_exhausted 的等待秒（默认 3600，跨月会被夹到 1 号零点）
TG_BUDGET_CLAIMS_DIR        claim 目录（默认 pipeline/.gha_claims）
"""
import argparse
import datetime
import json
import os
import re
import random
import sqlite3
import subprocess
import sys
import time

BASE = os.path.dirname(os.path.abspath(__file__))
PIPE = "/opt/embytg/pipeline"
DEFAULT_CFG = {"daily_gb": 300.0, "monthly_gb": 10000.0, "safety_gb": 9000.0,
               "month_start": "2026-11-10"}
NEW_LANES = {"new", "new2", "new3", "new4", "new5"}
COUNTED_KINDS = ("episode", "movie")
# _local_slots() 在 evaluate() 里被问三次（今日/窗口/本月），推导结果按进程缓存；
# 测试改 env 后把 BG._LOCAL_SLOTS_CACHE 置 None 即可重算。
_LOCAL_SLOTS_CACHE = None


def env_f(name, default):
    try:
        return float(os.environ.get(name, default))
    except Exception:                                              # noqa: BLE001
        return float(default)


def cfg():
    d = dict(DEFAULT_CFG)
    p = os.environ.get("TG_BUDGET_CFG") or os.path.join(PIPE, ".ingest_budget.json")
    try:
        with open(p, encoding="utf-8") as f:
            d.update(json.load(f))
    except Exception:                                              # noqa: BLE001
        pass
    d["daily_gb"] = env_f("TG_BUDGET_DAILY_GB", d.get("daily_gb") or 300.0)
    return d


def db_path():
    return os.environ.get("TG_BUDGET_DB") or os.path.join(PIPE, "tg.db")


def _slot_tokens(raw):
    """TG_BUDGET_SLOTS 的两种写法都要认：`1,2` 与 `slot1,slot2`。

    2026-12-03 E325 引入归属过滤时把 runner.env 的 `TG_BUDGET_SLOTS="1,2"`
    直接拿去和 .landings 的 `worker="slot1"` 比 —— 一个字都对不上，
    **本机归属恒为 0**，窗口/月度台账口径全部失效（只有 egress 口径在兜底）。
    """
    toks = set()
    for s in (raw or "").replace(" ", ",").split(","):
        s = s.strip().lower()
        if not s:
            continue
        if s.startswith("slot"):
            s = s[4:]
        s = s.lstrip("-")
        if s:
            toks.add(s)
    return toks


def _worker_in(worker, slots):
    w = (worker or "").strip().lower()
    if w.startswith("slot"):
        w = w[4:]
    return w.lstrip("-") in slots


def _session_slot_keys(env):
    """从 `KEY=VALUE` 映射里认出本机持有的 session 槽位。

    `TG_SESSION_STRING` 是 1 号，`TG_SESSION_STRING_N` 是 N 号（run_one 的约定）。
    """
    slots = set()
    for k, v in env.items():
        if not v:
            continue
        if k == "TG_SESSION_STRING":
            slots.add("1")
        elif k.startswith("TG_SESSION_STRING_"):
            suf = k[len("TG_SESSION_STRING_"):]
            if suf.isdigit():
                slots.add(str(int(suf)))
    return slots


def _session_slots_from_file(path):
    """进程 env 里没有 session 时（autoops/人工直接跑）读 runner.env 兜底。"""
    env = {}
    try:
        with open(path, encoding="utf-8") as fh:
            for line in fh:
                line = line.strip()
                if not line or line.startswith("#") or "=" not in line:
                    continue
                k, v = line.split("=", 1)
                env[k.strip()] = v.strip().strip('"').strip("'")
    except Exception:                                              # noqa: BLE001
        return set()
    return _session_slot_keys(env)


def _local_slots():
    """本机上传槽位集合 = 本机实际持有 session 的那些槽。

    2026-12-08（E420）：`TG_BUDGET_SLOTS="1,2"` 是 12-03 写下的常量，当时本机
    确实只有 1/2 两个号；slot3/5 迁回甲骨文后没人改它 → 闸门只看见本机 72% 的
    落地量（实测 09:40 台账 265.67GB 只算 191.28GB、窗口 4.53 只算 3.90），
    于是把「已经超速」判成 ok：同一时刻 reason 由 pacing 变 ok，四条 lane 在只剩
    5.69GB 时照样领活（单笔上限 5GB+），日上限被击穿的风险全压在这行常量上。

    三种写法：
      · 不设置        → 不做归属过滤（旧语义：退回全库台账），测试/离线工具靠它隔离；
      · "auto"/"*"    → 按本机 session 键名推导（进程 env 优先，其次 runner.env）——
                        加号/迁槽自动生效，用户口径「加一个就该自动生效」；
      · 显式 "1,2,3"  → 以显式值为准，但**进程 env 里实际持有**的 session 槽会被
                        并进来并在 stderr 留一行：少算本机流量永远是错的方向。
    """
    global _LOCAL_SLOTS_CACHE
    raw = (os.environ.get("TG_BUDGET_SLOTS") or "").strip()
    low = raw.lower()
    env_slots = _session_slot_keys(os.environ)
    if not raw:
        return set()
    missing = set()
    if low in ("auto", "*"):
        slots = env_slots or _session_slots_from_file(os.path.join(BASE, "runner.env"))
    else:
        slots = _slot_tokens(raw)
        missing = env_slots - slots
        slots = slots | missing
    key = (raw, tuple(sorted(slots, key=int)))
    if _LOCAL_SLOTS_CACHE and _LOCAL_SLOTS_CACHE[0] == key:
        return _LOCAL_SLOTS_CACHE[1]          # evaluate() 一轮问三次，只推导/告警一次
    if missing:
        print("# 预算归属：TG_BUDGET_SLOTS=%r 漏了本机 session 槽 %s，已并入"
              % (raw, ",".join(sorted(missing, key=int))),
              file=sys.stderr, flush=True)
    _LOCAL_SLOTS_CACHE = (key, slots)
    return slots


def _sum_between(con, t_from, t_to=None):
    # 2026-12-03：**只算本机上传的部分。**
    # 原来直接 sum(resource_state.size)，而这张表是全库台账 —— PC 和 AWS 上传的
    # 也一并算进来，甲骨文被自己的闸门按 3 倍量卡住（实测今日全库 392GB，
    # 甲骨文本机只有 slot1 81.6 + slot2 43.7 = 125GB）。
    # 归属数据在 .landings/<day>.jsonl（gha_finish 落），按 worker=slotN 过滤。
    slots = _local_slots()
    if slots:
        import json as _json
        import time as _time
        base = os.path.join(PIPE, ".landings")
        d0 = datetime.date.fromtimestamp(t_from)
        d1 = datetime.date.fromtimestamp(t_to if t_to is not None else time.time())
        total = 0
        n = 0
        seen_file = False
        for day in (d0 + datetime.timedelta(days=i) for i in range((d1 - d0).days + 1)):
            p = os.path.join(base, "%s.jsonl" % day.isoformat())
            if not os.path.exists(p):
                continue
            seen_file = True
            with open(p, encoding="utf-8") as _fh:
                for line in _fh:
                    try:
                        r = _json.loads(line)
                    except Exception:                             # noqa: BLE001
                        continue
                    if not _worker_in(r.get("worker"), slots):
                        continue
                    ts = r.get("ts") or 0
                    if ts < t_from or (t_to is not None and ts >= t_to):
                        continue
                    total += r.get("size") or 0
                    n += 1
        if seen_file:
            # 只算**本机**的落地字节。区间内一个归因文件都没有（新机器/新一天刚开始）
            # 才退回全库台账，宁可多算也不少算。
            return total / 1e9, n
        # 没有归因文件（当天还没落过片）→ 退回旧算法，绝不因为缺文件就放开闸门
    q = ("select coalesce(sum(size),0), count(*) from resource_state "
         "where landed_at>=? and kind in (%s)" % ",".join("?" * len(COUNTED_KINDS)))
    args = [int(t_from)] + list(COUNTED_KINDS)
    if t_to is not None:
        q += " and landed_at<?"
        args.append(int(t_to))
    row = con.execute(q, args).fetchone()
    return float(row[0] or 0) / 1e9, int(row[1] or 0)


IFACE = os.environ.get("TG_BUDGET_IFACE", "enp0s6")


def _egress_gb_since(day_from):
    """网卡出站（GB），从 day_from（date）起算。

    为什么按网卡而不按台账：Oracle 计费的是**网卡出站**，台账只记成功落地的
    字节。零流量转存（tgpipe）落地但不产生出站 —— 实测 2026-11-10 起台账
    2439GB、网卡出站 1683GB，用台账当额度会把免费额度提前判成用光；
    反过来若重传很多，台账又会低估真实出站。按计费口径走才不误判。
    """
    # 2026-12-03：改成读 JSON。原来解析 `vnstat -d` 的文本，正则写死了 GiB，
    # 而 rx 超过 1TiB 时 vnstat 会把那一列显示成 TiB → 整行匹配失败 → 那一天
    # 被**静默跳过**。实测 12-02 的 tx 是 297.64 GiB，却因为 rx 显示 1.85 TiB
    # 被漏掉，本月出站只算出 3.4GB（真实 323GB）。月度上限因此形同虚设 ——
    # 这是会直接影响「不超额扣钱」的错，必须用字节数而不是看单位。
    try:
        out = subprocess.run(["vnstat", "-i", IFACE, "--json"],
                             capture_output=True, text=True, timeout=20).stdout
        d = json.loads(out)
        days = d["interfaces"][0]["traffic"]["day"]
    except Exception:                                            # noqa: BLE001
        return None
    total, seen = 0.0, False
    for x in days:
        dt = x.get("date") or {}
        try:
            day = datetime.date(int(dt["year"]), int(dt["month"]), int(dt["day"]))
        except Exception:                                        # noqa: BLE001
            continue
        if day < day_from:
            continue
        total += float(x.get("tx") or 0) / 1e9
        seen = True
    return total if seen else None


_UNIT_GB = {"GiB": 1.073741824, "MiB": 0.001073741824, "KiB": 0.000001073741824}
_HOUR_ROW = re.compile(r"\s+(\d{1,2}):\d{2}\s+([\d.]+)\s+(GiB|MiB|KiB)\s*\|\s*"
                       r"([\d.]+)\s+(GiB|MiB|KiB)")
_DAY_HEAD = re.compile(r"^\s*(\d{4}-\d{2}-\d{2})\s*$")


def _parse_hours_tx(text, day):
    """从 `vnstat -h` 输出里取 day 当天各小时的 tx 之和（GB）。纯函数，便于测试。

    vnstat 的小时表形如：
        2026-12-01
             08:00   51.66 GiB |   7.46 GiB |  59.12 GiB |  141.07 Mbit/s
    日期是独立一行，小时行只写 HH:MM —— 所以必须先记住当前日期段。
    """
    total, cur, seen = 0.0, None, False
    for line in text.splitlines():
        m = _DAY_HEAD.match(line)
        if m:
            cur = m.group(1)
            continue
        m = _HOUR_ROW.match(line)
        if not m or cur != day.isoformat():
            continue
        total += float(m.group(4)) * _UNIT_GB[m.group(5)]
        seen = True
    return total if seen else None


def _egress_gb_today(now):
    """今天 00:00 起的网卡出站（GB）。读不到返回 None（调用方回退台账）。

    2026-12-01（E260）：**日闸门原来用台账，月闸门用出站 —— 两个口径比同一个预算。**
    实测今天 09:01：台账 272.7GB（= 日上限 284 的 96%，闸门判满、全线 BUDGET_WAIT），
    网卡出站只有 195.9GB（实剩 88GB 额度）。差 77GB 不是小数目：按 1.5GB/集
    等于白停 50 集。根因是日/月两把尺子单位不同，日尺子偏严。
    现在日与月统一用出站，`used_today_ledger_gb` 仍随输出保留，便于对账。
    """
    try:
        out = subprocess.run(["vnstat", "-i", IFACE, "-h"],
                             capture_output=True, text=True, timeout=20).stdout
    except Exception:                                            # noqa: BLE001
        return None
    return _parse_hours_tx(out, datetime.date.fromtimestamp(now))



def _inflight_gb(now, slots=None):
    """在飞字节：已领 claim、还没落地的下载量（上界）。

    为什么要算：landed_at 只在文件落进 teldrive 后才有 —— 4 个 lane 各抱着
    一个 4GB 的活时，闸门看到的窗口是 0，于是放行 → 四集同时落地，
    下个小时的额度被一口气吃掉（突发，不是超预算）。把在飞的 sizeof(claim)
    当上界先扣掉，闸门才会「按节奏放一个、等它落地再放下一个」。

    2026-12-11（E472）：**只算本机槽位的 claim。** `.gha_claims` 是全机器的
    claim 目录（远程节点也在控制面落 claim），而 300/9900 GB 是甲骨文**本机
    出口**的自限 —— 把 slot3/4/5 的在飞算进甲骨文余量，等于用别人的流量卡
    自己的闸门。slots 为空（未配置归属，测试/离线工具）时退回全量，与旧行为一致。
    """
    cd = os.environ.get("TG_BUDGET_CLAIMS_DIR") or os.path.join(PIPE, ".gha_claims")
    if not os.path.isdir(cd):
        return 0.0
    total = 0
    try:
        for fn in os.listdir(cd):
            if not fn.endswith(".json"):
                continue
            try:
                with open(os.path.join(cd, fn), encoding="utf-8") as f:
                    j = json.load(f)
            except Exception:                                      # noqa: BLE001
                continue
            if slots and j.get("worker") and not _worker_in(j.get("worker"), slots):
                continue
            if slots and not j.get("worker"):
                # 老 claim 没有 worker 字段：从 run_id / 文件名里的 slotN 认，
                # 认不出来才按「未知 = 本机」保守计入（少算本机流量永远是错方向）。
                _m = re.search(r"slot(\d+)", "%s %s" % (j.get("run_id") or "", fn))
                if _m and not _worker_in("slot" + _m.group(1), slots):
                    continue
            ts = float(j.get("ts") or 0)
            # 只看还在跑的；超过 4 小时还没落地的 claim 由 claim_reap 处理，
            # 不能一直压在闸门头上（否则一个僵尸 claim 能把整机停 6 小时）
            if ts and now - ts > 4 * 3600:
                continue
            if str(j.get("status") or "").lower() not in ("running", "claimed", ""):
                continue
            total += int(j.get("size") or 0)
    except Exception:                                              # noqa: BLE001
        return 0.0
    return float(total) / 1e9


def secs_to_day_reset(now):
    """距下一次「日额度重置」（本地次日 00:00）还有多少秒（>=1）。

    E473：日额度在本地 00:00 归零，而 `daily_exhausted` 的等待原来是恒 1800s。
    实测 12-10 23:54:05 开睡 → 12-11 00:24:04 才醒（slot2），slot1 23:58→00:28：
    **零点之后额度已经回来（00:0x 实测 remaining 321.6GB），两条 lane 还在睡**，
    白丢 2 × ~25 分钟/天。等待时长必须由闸门按「离重置还有多远」给。
    """
    day0 = datetime.datetime.combine(datetime.date.fromtimestamp(now),
                                     datetime.time.min)
    return max(1.0, (int(time.mktime(day0.timetuple())) + 86400) - float(now))


def secs_to_month_reset(now):
    """距下一次「月度额度重置」（下月 1 号 00:00）还有多少秒（>=1，同 E473）。"""
    d = datetime.date.fromtimestamp(now)
    nxt = (d.replace(day=28) + datetime.timedelta(days=4)).replace(day=1)
    t = int(time.mktime(datetime.datetime.combine(nxt,
                                                  datetime.time.min).timetuple()))
    return max(1.0, t - float(now))


def cap_wait_to_reset(wait_sec, secs_to_reset, margin=5.0, floor=60.0):
    """E473：等待不许睡过额度重置点 —— min(配置等待, 距重置+margin)，下限 60s。

    下限 60s 与 run_one.sh 的 `[ BUDGET_WAIT -lt 60 ] && BUDGET_WAIT=60` 同义：
    贴近零点时给一个「重置后再问一次」的短醒，不空转也不能返 0。
    """
    return int(max(float(floor),
                   min(float(wait_sec), float(secs_to_reset) + float(margin))))


def _read_ledger(db, t_day0, now, window, t_month, retry_sec=None):
    """读台账的日/窗口/月三条，返回 ((日, 窗口, 月), 最后一次异常)。

    E482（2026-12-11 03:31 实测）：本地两条 lane 同一分钟内同时报
    `BUDGET_UNKNOWN … unable to open database file` —— 库没坏、路径没变，
    就是那一刻打不开（sqlite 把 EMFILE/EACCES/CANTOPEN 都报成这一句）。
    当时 5 条 lane + 6 个并发快照 + 改档清零挤在同一分钟。单这一下就让
    闸门**整轮失明**（fail-open 是刻意的，等于放行一轮不许超支的流量）。

    修法：只读查询重试一次（幂等，不会重复扣账）。
      · 库文件**在**但打不开 = 瞬时 → 重试；成功时往 stderr 留一行可审计说明，
        不是吞异常（下轮真坏了照样 BUDGET_UNKNOWN）。
      · 库文件**不在** = node2-qwen 那种「压根没有 tg.db」→ 不重试，
        立刻 BUDGET_UNKNOWN（E476 的判据不变）。
    TG_BUDGET_RETRY_SEC 可覆盖；设 0 关掉重试（测试用）。
    """
    if retry_sec is None:
        try:
            retry_sec = float(os.environ.get("TG_BUDGET_RETRY_SEC", "1.5"))
        except ValueError:
            retry_sec = 1.5
    q = "file:%s?mode=ro" % db
    last = None
    for i in (0, 1):
        con = None
        try:
            con = sqlite3.connect(q, uri=True, timeout=10)
            trio = (_sum_between(con, t_day0),
                    _sum_between(con, now - window),
                    _sum_between(con, t_month))
            con.close()
            if i:
                print("# 首读失败（%s）→ 重试成功，闸门本轮照常按账" % str(last)[:80],
                      file=sys.stderr, flush=True)
            return trio, None
        except Exception as e:                                     # noqa: BLE001
            last = e
            if con is not None:
                try:
                    con.close()
                except Exception:                                  # noqa: BLE001
                    pass
            if i == 0 and (retry_sec > 0) and os.path.exists(db):
                time.sleep(retry_sec)
            else:
                break          # 缺库/关掉重试：立刻报，不空转
    return None, last


def _fail_open_diag(db, err):
    """E482：读不到账时把判据写全。

    03:31 那次只留了 `err=unable to open database file`：文件在、root 可读写，
    这句话同时可能是 CANTOPEN / BUSY / EMFILE（5 条 lane + 6 个快照挤在一分钟），
    事后完全无法区分，只能猜。这里把**能区分的判据**一次性带上：

      errorname  sqlite3 的 e.sqlite_errorname（旧 Python 无此属性时按文案兜底）
      dir_w      父目录对当前进程可写？—— 区分「目录没了/只读」和「fd 耗尽」
      wal        -wal 是否在？—— 区分「库被别人正常打开」和「库路径本身就是错的」
      fds        /proc/self/fd 条数 / RLIMIT_NOFILE 软上限 —— EMFILE 的直接证据
      ts         本地时间戳 —— 整份 err 日志没有时间，以前只能靠 offset 反推

    只读探针，任何一项取不到就写 `?`，不许因为诊断本身抛异常而改变 fail-open 行为。
    """
    name = getattr(err, "sqlite_errorname", None)
    if not name:
        m = str(err).lower()
        if "unable to open" in m:
            name = "CANTOPEN"
        elif "locked" in m or "busy" in m:
            name = "BUSY"
        elif "read-only" in m or "readonly" in m:
            name = "READONLY"
        elif "disk" in m and "full" in m:
            name = "FULL"
        else:
            name = type(err).__name__.upper()
    try:
        dir_w = os.access(os.path.dirname(os.path.abspath(db)) or ".", os.W_OK)
    except Exception:                                              # noqa: BLE001
        dir_w = "?"
    try:
        wal = os.path.exists(db + "-wal")
    except Exception:                                              # noqa: BLE001
        wal = "?"
    try:
        fds = len(os.listdir("/proc/self/fd"))
        try:
            import resource
            fdmax = resource.getrlimit(resource.RLIMIT_NOFILE)[0]
            if fdmax < 0:
                fdmax = "inf"
        except Exception:                                          # noqa: BLE001
            fdmax = "?"
    except Exception:                                              # noqa: BLE001
        fds, fdmax = "?", "?"
    # 时钟必须带时区：oracle 是 CST、node2-qwen 是 UTC（实测同一刻写 06:12 与 22:14），
    # 不带偏移的时间戳在跨节点对照时会把人带偏。
    return ("errorname=%s dir_w=%s wal=%s fds=%s/%s ts=%s"
            % (name, dir_w, wal, fds, fdmax, time.strftime("%H:%M:%S%z")))


def evaluate(lane, now=None):
    """返回决策 dict。只读库和配置；唯一会等的路径是 E480 的瞬时读账重试。"""
    now = float(now if now is not None else time.time())
    c = cfg()
    daily = float(c["daily_gb"])
    safety = float(c.get("safety_gb") or 9000.0)
    min_stop = env_f("TG_BUDGET_MIN_STOP_GB", 1.0)
    slack = env_f("TG_BUDGET_SLACK", 1.25)
    min_rate = env_f("TG_BUDGET_MIN_RATE_GB_H", 2.0)
    reserve_frac = env_f("TG_BUDGET_NEW_RESERVE_FRAC", 0.35)
    window = env_f("TG_BUDGET_WINDOW_SEC", 3600)

    day0 = datetime.datetime.combine(datetime.date.fromtimestamp(now),
                                     datetime.time.min)
    t_day0 = int(time.mktime(day0.timetuple()))
    t_next = t_day0 + 86400
    hours_left = max(0.5, (t_next - now) / 3600.0)

    # Oracle 的 10TB 是**自然月**额度（1 号 00:00 重置）。原来读配置里的
    # month_start=2026-11-10 —— 钉死的锚点，跨月不前进，攒到 9000GB 就永久停摆。
    # 现在取当月 1 号；TG_BUDGET_MONTH_START 可显式覆盖。
    _ov = os.environ.get("TG_BUDGET_MONTH_START")
    try:
        _ms = (datetime.datetime.strptime(_ov, "%Y-%m-%d") if _ov else day0.replace(day=1))
        month_start_date = _ms.date()
        t_month = int(time.mktime(_ms.timetuple()))
    except Exception:                                              # noqa: BLE001
        month_start_date = day0.date().replace(day=1)
        t_month = t_day0

    out = {"ok": False, "lane": lane, "ts": int(now)}
    metric = os.environ.get("TG_BUDGET_METRIC", "egress")
    _trio, _err = _read_ledger(db_path(), t_day0, now, window, t_month)
    if _err is None:
        used_today = _trio[0][0]
        used_window = _trio[1][0]
        used_month = _trio[2][0]
        used_today_ledger = used_today
        if metric == "egress":
            # 日与月必须同一把尺子（E260）：月额度按网卡出站计费，
            # 日额度若按台账落地字节算，就会在「还有 88GB 出站」时判成「只剩 11GB」。
            # 读不到 vnstat（无行/无命令）→ 保持台账，宁可保守。
            _eg_today = _egress_gb_today(now)
            if _eg_today is not None:
                used_today = _eg_today
        out["used_today_ledger_gb"] = round(used_today_ledger, 2)
        out["budget_metric"] = metric
        if metric == "egress":
            _eg_m = _egress_gb_since(month_start_date)
            if _eg_m is not None:
                used_month = _eg_m

    else:                                                          # noqa: BLE001
        e = _err
        # 读不到账 = 不知道预算 → 不拦（拦了就是全停），但要吼出来
        # E476（2026-12-11）：以前只把原因写进 stdout 的 reason，而 run_one.sh
        # 只在 rc != 0 时落日志 —— 于是「闸门在跑、却读不到账」完全静默。
        # node2-qwen 的 slot3/4/5 就是这样跑了 4 天：无 tg.db、无 vnstat，
        # 每轮 rc=0 reason=budget_unknown，日志里一行都没有，看着像闸门正常。
        # 现在同一句话同时写 stderr（run_one 把它落在 logs/budget_gate.err），
        # 任何调用方、任何缺库/坏库的情形都不再可能「静默放行」。
        print("BUDGET_UNKNOWN db=%s err=%s %s"
              % (db_path(), str(e)[:120], _fail_open_diag(db_path(), e)),
              file=sys.stderr, flush=True)
        out.update({"rc": 0, "ok": True, "reason": "budget_unknown:%s" % str(e)[:60]})
        print(json.dumps(out, ensure_ascii=False))
        return out

    remaining = daily - used_today
    month_left = safety - used_month
    # E472：在飞 claim 只算**本机槽位**的（.gha_claims 是全机器的，
    # 远程节点的流量不进甲骨文出口额度）。
    inflight = (_inflight_gb(now, _local_slots())
                if os.environ.get("TG_BUDGET_COUNT_INFLIGHT", "1") != "0" else 0.0)
    # 窗口（最近 60 分钟）仍用台账口径：台账 ≥ 出站（实测比值 1.25~1.4），
    # 拿台账和出站额度比是**偏保守**的方向（会早停，不会超支），故保留不动。
    used_eff = used_window + inflight
    # 2026-11-16（懒人模式）：**日额度自动跟随月度余额，不再需要人工调参。**
    # 原来日上限是个写死的数（300 / 500），月里前面用得快、后面就白浪费，
    # 或者反过来上午就打光。现在按「月剩余 ÷ 剩余天数」自动定当日额度，
    # 上下限 50~2000GB 兜底；TG_BUDGET_AUTO=0 可回到固定值。
    if os.environ.get("TG_BUDGET_AUTO", "1") == "1":
        try:
            # 注意：hours_left 是「今天还剩几小时」，不是「本月还剩几天」。
            # 用 hours_left/24 会把月余额摊到不足一天里，算出 2000GB 这种离谱值
            # （实测 month_left 6877GB / 0.335 天 → 被上限截断）。
            _today = datetime.date.today()
            _next_month = (_today.replace(day=28) + datetime.timedelta(days=4)).replace(day=1)
            _days_left = max(1.0, float((_next_month - _today).days))
            _auto_daily = max(50.0, min(1200.0, float(month_left) / _days_left))
            if abs(_auto_daily - float(daily)) > 1.0:
                print("# 日额度自动：month_left=%.0fGB / %.1f天 → %.0fGB"
                      % (month_left, _days_left, _auto_daily), file=sys.stderr, flush=True)
            daily = _auto_daily
            remaining = daily - used_today
        except Exception:                              # noqa: BLE001
            pass

    # ── E472（2026-12-11）：**在飞 claim 也是「即将发生的出口」，先从余量里扣。**
    # 事故形状（12-10 日终 334.97 / 日上限，闸门自己在 20:24 判 daily_exhausted
    # 时 used 已经是 326.71）：闸门只在**两次任务之间**被问一次，一条 lane 领了
    # 4GB 的活到下次被问，这 4GB 早就落盘了；两条 lane 就是 8GB。而在此之前
    # 闸门看到的是「还剩 4GB」，因为 claim 的 sizeof 从来没进过算式
    # （字段有 inflight_gb，但只有 used_effective_gb 用，决策完全不看）。
    # 现在两个数都算：remaining（已落地口径，报表用）与 remaining_eff（扣在飞，
    # 决策与领片上限定它）。
    remaining_eff = remaining - inflight
    claim_cap = max(0.0, remaining_eff)

    pace = max(0.0, remaining_eff) / hours_left
    is_new = lane in NEW_LANES

    # 2026-11-16（用户口径）：**不要小时节流，只看日/月总额度。**
    # 原来的 allow = max(pace*slack, min_rate) 把出站压到 ~2GB/h，
    # 而实际一集 1.5GB —— 相当于每小时只放一集多，最后表现成
    # 「BUDGET_WAIT reason=pacing」反复等待，产能被自己卡死。
    # 现在 pacing 默认关闭（TG_BUDGET_PACING=1 可恢复）：
    # 只要日额度（TG_BUDGET_DAILY_GB）和月额度还有剩，就全速跑；
    # 撞到额度自然落到下面的 daily_exhausted / month_exhausted。
    _pacing = os.environ.get("TG_BUDGET_PACING", "0") == "1"
    if not _pacing:
        allow = max(remaining_eff, 0.0)
    else:
        allow = max(pace * slack, 0.0)
        if is_new:
            allow = max(allow, min_rate)
        else:
            # 洗版让路：预算进入尾部（剩余不足日上限 reserve_frac）时停止非 new lane
            if remaining_eff < daily * reserve_frac:
                allow = 0.0
            else:
                allow = max(allow * 0.5, 0.5)

    out.update({
        "used_today_gb": round(used_today, 2),
        "used_window_gb": round(used_window, 2),
        "inflight_gb": round(inflight, 2),
        "used_effective_gb": round(used_eff, 2),
        "used_month_gb": round(used_month, 1),
        "daily_gb": round(daily, 1),
        "remaining_gb": round(remaining, 2),
        "remaining_eff_gb": round(remaining_eff, 2),
        "claim_cap_gb": round(claim_cap, 2),
        "month_left_gb": round(month_left, 1),
        "hours_left": round(hours_left, 2),
        "pace_gb_h": round(pace, 2),
        "allow_gb_h": round(allow, 2),
        "window_sec": int(window),
    })

    # 2026-12-02 用户要求：当月度余量只剩最后 100GB 时，放慢到约 3Mbps，
    # 把尾部额度摊开用（100GB @3Mbps ≈ 74 小时），而不是几小时冲完。
    # 实现方式：不精确控速（Telethon 上传没有限速参数），而是**拉开任务间隔**：
    # 每个任务之后等 1 小时再领下一个，等效吞吐降到 ~1 个任务/小时。
    _tail_gb = env_f("TG_BUDGET_TAIL_GB", 100.0)
    if month_left <= _tail_gb and month_left > min_stop:
        out.update({"rc": 75, "ok": False, "reason": "throttle_tail",
                    "throttle_mbps": 3,
                    "wait_sec": int(env_f("TG_BUDGET_TAIL_WAIT", 3600))})
        return out

    if remaining <= min_stop:
        # E473（2026-12-11）：日额度零点重置，等待不许跨过它。跨日那一次是纯白等
        # （12-10 23:54 睡到 00:24，2 条 lane 每天白丢 ~25min），但仍要留 60s 下限。
        out.update({"rc": 3, "ok": False, "reason": "daily_exhausted",
                    "wait_sec": cap_wait_to_reset(
                        env_f("TG_BUDGET_DAILY_WAIT", 1800),
                        secs_to_day_reset(now))})
    elif remaining_eff <= min_stop:
        # E472：日额度还有剩，但**已被在飞的 claim 吃掉**（12-10 20:24 之后
        # 就是这个形状：remaining 还是正的，claim 一落地就变成超支）。
        # 不再领新活，等在飞落地后重算；不用 1800s 的长睡，落地通常十几分钟。
        out.update({"rc": 3, "ok": False, "reason": "budget_committed",
                    "wait_sec": int(env_f("TG_BUDGET_COMMITTED_WAIT", 600))})
    elif month_left <= min_stop:
        # E473：月额度 1 号 00:00 重置，等待同样夹到重置点（月末最后一小时不再睡 3600s）。
        out.update({"rc": 3, "ok": False, "reason": "month_exhausted",
                    "wait_sec": cap_wait_to_reset(
                        env_f("TG_BUDGET_MONTH_WAIT", 3600),
                        secs_to_month_reset(now))})
    elif allow <= 0.0:
        out.update({"rc": 75, "ok": False, "reason": "reserve_new",
                    "wait_sec": 900 + random.randint(0, 120)})
    elif _pacing and used_eff >= allow:
        # 2026-12-09（E435）：这条「超速」判据只在开启 pacing 时成立。
        # pacing 关掉时 allow = 日剩余额度（GB/天），而 used_eff 是**滑动窗口落盘量**
        # （GB/小时），量纲不同：今天 1 小时落盘 228GB（大量零出站转存）≥ allow 220
        # → 闸门报 pacing 连续拒片，可本机出口只用了 97.7/318GB。
        # 关掉 pacing 的语义就是「日额度有剩就全速」，所以这里必须跳过。
        wait = max(300, int(window / 4) + random.randint(0, 90))
        out.update({"rc": 75, "ok": False, "reason": "pacing", "wait_sec": wait})
    else:
        out.update({"rc": 0, "ok": True, "reason": "ok", "wait_sec": 0})
    return out


def state_path():
    """闸门状态文件路径（env 可覆盖，测试用）。"""
    return os.environ.get("TG_BUDGET_STATE") or os.path.join(
        PIPE, "logs", ".budget_gate_state.json")


def write_state(d):
    """把这次的决策落盘，给 autoops 判「没产出是不是设计内的」。

    为什么要有（E153，2026-11-16 11:41）
    ------------------------------------
    日预算见底后 run_one.sh 按设计 `IDLE_BUDGET_PAUSE` 睡 30 分钟，这段时间
    一集也不会落地。但 autoops 的 `output_stalled` 只认「45 分钟没新片」→
    11:38 与 12:11 各来一次 reap+restart，11:41 还升级成
    `output_stalled_unfixed` 告警。重启只会重新落进同一个 BUDGET_WAIT，
    纯属空转；判据必须知道闸门此刻在「按预算停」。

    写失败不能影响放行/拦截决策，所以这里吞异常。
    """
    try:
        p = state_path()
        tmp = p + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(d, f, ensure_ascii=False)
        os.replace(tmp, p)
    except Exception:                                              # noqa: BLE001
        pass


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--lane", default=os.environ.get("RUNNER_LANE", "") or "new")
    ap.add_argument("--json", action="store_true", help="只打 JSON（默认也是）")
    a = ap.parse_args()
    if os.environ.get("TG_BUDGET_GATE", "1") == "0":
        d = {"ok": True, "rc": 0, "reason": "gate_disabled",
             "wait_sec": 0, "ts": int(time.time())}
        write_state(d)
        print(json.dumps(d, ensure_ascii=False))
        return 0
    d = evaluate(a.lane)
    write_state(d)
    print(json.dumps(d, ensure_ascii=False))
    return int(d.get("rc", 0))


if __name__ == "__main__":
    sys.exit(main())
