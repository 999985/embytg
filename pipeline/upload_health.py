#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""upload_health.py —— 上传结果台账 + 断流闸门（E182）。

为什么要有它
------------
2026-11-19 03:42–05:41 实测：**连续 2 小时零落地**，而四条 lane 一直在领片。
每一条 claim 的路径都一样：从源站下完一整集（烧的是硬顶配额）→ 上传到 TG
时 `worker 超时（1800s）`、`ZERO_PROGRESS 0 个分片落地` → 释放 claim →
下一条 lane 立刻领下一集，重复。六个 claim、约 12GB 源站流量，产出 0。

`stall_watch` 那 94/115 分钟两条 P1 只写了「配额仍余 2590/3075、各源可用」——
它看得见「没有产出」，看不见「产出死在哪一段」。诊断要从头再查一遍 runner 日志。

判据为什么放在「结果」而不是「速度」
------------------------------------
速度是噪声：同一个账号 03:44 是 0.12MB/s、05:41 是 6MB/s。
拿速度预测「这一单传不传得完」的尝试（E139/E147/E167/E174）全都在和噪声搏斗。
**结果**是确定的：一个分片都没落地就是没落地。所以闸门只看
`零进展失败（rc=3/6）` 的连续次数，不预测速度、也不改并发/分片（那是用户的
「跑满速，撞到额度就休息」决定，不能顺手推翻）。

规则
----
1. 连续 3 次零进展失败、且来自 **≥2 条不同 lane**、且发生在 90 分钟内 → 开闸（hold）。
   （单条 lane 连败可能只是它自己的会话坏了，池子冷却会处理，不该拖停全局。）
2. 开闸后 10 分钟起、每次再失败翻倍（10/20/30 分钟封顶）。
   任一上传成功 → 立刻关闸，连续计数归零。
3. 闸门到期不是全放：**每 3 分钟只放一条 lane 去探一次**（flock 令牌），
   探针失败就继续按住 —— 否则四条 lane 同时领片，就是 03:44 那次的重演。
4. `fill` 没有豁免：它同样会从源站下载。闸门只挡「领新活」，
   已经在 `_keep` 里的字节由下一轮 fill 复用，不产生新配额开销。

用法
----
    python3 upload_health.py --record ok   --bytes 123 --claim RUN --lane new2
    python3 upload_health.py --record fail --rc 6  --bytes 123 --claim RUN --lane new2 --err "..."
    python3 upload_health.py --gate --slot 2      # rc=0 放行 / rc=75 按住（stdout 是 JSON）
    python3 upload_health.py --status             # 人看的摘要
    python3 upload_health.py --reset              # 人工解除（改完 TG 侧之后）

环境变量
--------
    TG_UPLOAD_BREAKER=0        关闭闸门（记账照旧）
    UPLOAD_HEALTH_LEDGER=...   台账路径（测试用）
    UPLOAD_HEALTH_STATE=...    闸门状态路径（测试用）
"""
import argparse
import fcntl
import json
import os
import re
import sys
import time
from collections import Counter

HERE = os.path.dirname(os.path.abspath(__file__))
LEDGER = os.environ.get("UPLOAD_HEALTH_LEDGER") or os.path.join(HERE, "logs", "upload_health.jsonl")
STATE = os.environ.get("UPLOAD_HEALTH_STATE") or os.path.join(HERE, "logs", ".upload_breaker.json")
LOCK = STATE + ".lock"

ZERO_RCS = (3, 6)          # 3=QuotaRest（按秒休息）/ 6=零进展（一个分片都没落地）
TRIP_FAILS = 3             # 连续多少次零进展失败开闸
TRIP_WINDOW_SEC = 90 * 60  # **最近 TRIP_FAILS 次**失败必须落在多长的窗口内（滑动窗口）
TRIP_MIN_LANES = 2         # 至少来自几条不同 lane
HOLD_BASE_SEC = 600        # 首次按住 10 分钟
HOLD_MAX_SEC = 1800
PROBE_GAP_SEC = 180        # 到期后每 3 分钟放一条 lane 探一次
RECENT_SEC = 6 * 3600      # 只保留/只看最近 6 小时的记录
MAX_LINES = 4000

# --- 槽位级闸门（2026-11-25，E207）-------------------------------------
# 事故：近 6h slot1 0/12、slot3 0/6、slot4 0/7 零进展，slot2 却 38/12 正常。
# 全局闸门按「≥2 条 lane」判，于是 slot2 的成功把三条坏槽位一起放行：
# 每个 claim 都先从源站下完整集（1.4–2.5GB 硬顶配额）→ 上传 0 分片 → 释放 → 再领。
# 判据错在两处：①窗口用 first→last 跨度（连续滴漏 2.6h > 90min 就判 window_expired，
# 哪怕最近三次只隔 10 分钟）；②只看 lane，不看 slot，一条好 lane 掩盖三条死槽位。
# 会话是**按槽位**坏的（每个槽位一个独立 session），所以判据也必须按槽位。
SLOT_TRIP_FAILS = 2        # 同一槽位连续多少次零进展就按住它自己
SLOT_WINDOW_SEC = 90 * 60  # 且最后一次必须发生在这么久之内（否则是旧账）
SLOT_HOLD_BASE_SEC = 600   # 首次 10 分钟，逐次翻倍
SLOT_HOLD_MAX_SEC = 1800
# 全局按住（停整个池子）只在**整池都传不上去**时成立：45 分钟内只要有任何一条
# 槽位成功过，就说明通道还在，坏的只是某几个会话 —— 那是上面槽位级闸门的活。
# 否则一条好槽位的产出会被三条死槽位的失败拖停（11-25 07:00 实况：slot2 近 6h
# 38 成功，若按旧全局判据仍会整池按住 30 分钟，白丢约 7 集产能）。
GLOBAL_OK_GRACE_SEC = 45 * 60


# ------------------------------------------------------------------ 基础 IO

def _now(now=None):
    return float(now if now is not None else time.time())


def _enabled():
    return os.environ.get("TG_UPLOAD_BREAKER", "1") != "0"


def _ensure_dir(path):
    d = os.path.dirname(path)
    if d:
        os.makedirs(d, exist_ok=True)


def _read_records(path=None, cutoff=None):
    path = path or LEDGER
    out = []
    try:
        with open(path, encoding="utf-8") as fh:
            for line in fh:
                line = line.strip()
                if not line:
                    continue
                try:
                    r = json.loads(line)
                except ValueError:
                    continue
                if not isinstance(r, dict):
                    continue
                try:
                    r["ts"] = float(r.get("ts") or 0)
                except (TypeError, ValueError):
                    continue
                if cutoff is not None and r["ts"] < cutoff:
                    continue
                out.append(r)
    except FileNotFoundError:
        pass
    out.sort(key=lambda r: r["ts"])
    return out


def _load_state(path=None):
    path = path or STATE
    try:
        with open(path, encoding="utf-8") as fh:
            d = json.load(fh)
        return d if isinstance(d, dict) else {}
    except Exception:                                          # noqa: BLE001
        return {}


def _save_state(d, path=None):
    path = path or STATE
    _ensure_dir(path)
    tmp = "%s.%d.tmp" % (path, os.getpid())
    with open(tmp, "w", encoding="utf-8") as fh:
        json.dump(d, fh, ensure_ascii=False, indent=1)
    os.replace(tmp, path)


def _with_lock(fn, path=None):
    """state 的读-改-写整段加锁（多 lane 并发写，E093 的教训）。"""
    lk = (path or STATE) + ".lock"
    _ensure_dir(lk)
    with open(lk, "a") as fh:
        fcntl.flock(fh.fileno(), fcntl.LOCK_EX)
        try:
            return fn()
        finally:
            fcntl.flock(fh.fileno(), fcntl.LOCK_UN)


# ------------------------------------------------------------------ 判据（纯函数，可单测）

def trip_decision(records, now=None):
    """根据台账判断此刻该不该开闸/按住多久。

    返回 dict：
        consecutive  最近一次成功之后的零进展失败数
        lanes        这些失败涉及的 lane 集合（排序后）
        first_ts     这批失败里最早的时间
        hold_sec     若开闸，按住多久（0=不开）
        reason       not_tripped / tripped / window_expired / single_lane
    """
    now = _now(now)
    recs = [r for r in records if r.get("ts", 0) >= now - RECENT_SEC]
    last_ok = 0.0
    for r in recs:
        if r.get("result") == "ok":
            last_ok = max(last_ok, r["ts"])
    fails = [r for r in recs if r.get("result") == "fail" and r["ts"] > last_ok]
    zero = [r for r in fails if int(r.get("rc") or 0) in ZERO_RCS]
    lanes = sorted({str(r.get("lane") or "?") for r in zero})
    out = {"consecutive": len(zero), "lanes": lanes,
           "first_ts": zero[0]["ts"] if zero else 0.0,
           "last_ts": zero[-1]["ts"] if zero else 0.0,
           "hold_sec": 0, "reason": "not_tripped"}
    if len(zero) < TRIP_FAILS:
        return out
    # E207：窗口必须看**最近 TRIP_FAILS 次**（滑动），不能用 first→last 跨度。
    # 旧判据在「连续滴漏」下永远 window_expired：11-25 07:00 实况 7 次连续零进展
    # 跨 2.6h → 判过期 → 全体槽位放行，于是三条死槽位继续每单烧一整集源站配额。
    tail = zero[-TRIP_FAILS:]
    if tail[-1]["ts"] - tail[0]["ts"] > TRIP_WINDOW_SEC:
        out["reason"] = "window_expired"
        return out
    if len({str(r.get("lane") or "?") for r in tail}) < TRIP_MIN_LANES:
        out["reason"] = "single_lane"
        return out
    # E207：整池还有成功 → 只可能是部分会话坏，交给槽位级闸门，别停全池。
    last_ok = max([r["ts"] for r in recs if r.get("result") == "ok"], default=0.0)
    if last_ok and now - last_ok <= GLOBAL_OK_GRACE_SEC:
        out["reason"] = "some_slot_ok"
        return out
    n = len(zero) - TRIP_FAILS
    out["hold_sec"] = min(HOLD_MAX_SEC, HOLD_BASE_SEC * (2 ** min(n, 4)))
    out["reason"] = "tripped"
    return out


def _slot_of(r):
    """记录属于哪个槽位：优先显式字段，旧台账从 claim 名里抠 `-slotN-`。"""
    try:
        s = int(r.get("slot") or 0)
    except (TypeError, ValueError):
        s = 0
    if s:
        return s
    m = re.search(r"-slot(\d+)-", str(r.get("claim") or ""))
    return int(m.group(1)) if m else 0


def slot_trip(records, slot, now=None):
    """单个槽位自己的「连续零进展」判决（E207）。与全局闸门互不影响。

    只看这个槽位**自己上次成功之后**的零进展失败：会话是按槽位的（每槽一个
    session），一条 lane 好不代表另一条槽位没死；反过来，死槽位的账也不能
    拖住好槽位。返回 {slot, n, last_ts, hold_sec, reason}。
    """
    now = _now(now)
    out = {"slot": int(slot or 0), "n": 0, "last_ts": 0.0,
           "hold_sec": 0, "reason": "ok"}
    if not slot:
        return out
    recs = [r for r in records if r.get("ts", 0) >= now - RECENT_SEC]
    mine = [r for r in recs if _slot_of(r) == int(slot)]
    last_ok = max([r["ts"] for r in mine if r.get("result") == "ok"], default=0.0)
    zero = [r for r in mine
            if r.get("result") == "fail" and int(r.get("rc") or 0) in ZERO_RCS
            and r["ts"] > last_ok]
    out["n"] = len(zero)
    if len(zero) < SLOT_TRIP_FAILS:
        return out
    out["last_ts"] = zero[-1]["ts"]
    if now - zero[-1]["ts"] > SLOT_WINDOW_SEC:
        out["reason"] = "slot_window_expired"
        return out
    n = len(zero) - SLOT_TRIP_FAILS
    out["hold_sec"] = min(SLOT_HOLD_MAX_SEC, SLOT_HOLD_BASE_SEC * (2 ** min(n, 4)))
    out["reason"] = "tripped"
    return out


def _slot_gate(out, records, state, slot, now):
    """把槽位级判决叠加到 out 上（只在全局已放行时生效）。"""
    st = slot_trip(records, slot, now)
    if not slot:
        return out
    su = state.get("slot_until")
    if not isinstance(su, dict):
        su = {}
        state["slot_until"] = su
    key = str(int(slot))
    out["slot_n"] = st["n"]
    out["slot_reason"] = st["reason"]
    if st["reason"] == "tripped":
        want = st["last_ts"] + st["hold_sec"]
        if want > float(su.get(key) or 0):
            su[key] = want
    until = float(su.get(key) or 0)
    if until and now < until:
        out.update(allow=False, reason="slot_holding",
                   wait_sec=int(until - now) + 20, slot_until=until)
    elif until:
        su.pop(key, None)          # 到期即清，旧的失败账不许无限按住
    return out


def gate_decision(records, state, slot=0, now=None):
    """闸门时刻表。返回 {allow, reason, wait_sec, consecutive, ...}。

    probe 令牌放在 state 里（读-改-写已在调用方加锁），保证「到期后只有一条 lane
    能领活」，其余 lane 按 slot 错开等待。
    """
    now = _now(now)
    d = trip_decision(records, now)
    out = {"allow": True, "reason": "ok", "wait_sec": 0,
           "consecutive": d["consecutive"], "lanes": d["lanes"],
           "open_until": 0, "slot": slot}
    if d["reason"] != "tripped":
        if state.get("open_until"):
            state["open_until"] = 0
        out["reason"] = d["reason"]
        return _slot_gate(out, records, state, slot, now)

    # 开闸时刻 = 最后一次零进展失败 + hold。状态里记 open_until，跨进程一致。
    open_until = float(state.get("open_until") or 0)
    want_until = d["last_ts"] + d["hold_sec"]
    if want_until > open_until:
        open_until = want_until
        state["open_until"] = open_until
    out["open_until"] = open_until

    if now < open_until:
        out.update(allow=False, reason="holding",
                   wait_sec=int(open_until - now) + 45 * max(0, int(slot) - 1))
        return out

    # 到期：每 PROBE_GAP_SEC 只放一条 lane 做探针
    last_probe = float(state.get("probe_ts") or 0)
    if now - last_probe < PROBE_GAP_SEC:
        out.update(allow=False, reason="probe_gap",
                   wait_sec=int(PROBE_GAP_SEC - (now - last_probe)) + 30 * max(0, int(slot) - 1))
        return out
    state["probe_ts"] = now
    out.update(allow=True, reason="probe")
    return _slot_gate(out, records, state, slot, now)


# ------------------------------------------------------------------ 落盘入口

def record(result, rc=0, nbytes=0, claim="", lane="", err="", now=None, path=None,
           slot=0):
    """记一条上传结果，并顺手维护闸门状态。返回写入的记录。"""
    now = _now(now)
    rec = {"ts": round(now, 3), "result": result, "rc": int(rc or 0),
           "bytes": int(nbytes or 0), "claim": str(claim or "")[:80],
           "lane": str(lane or "")[:24], "err": str(err or "")[:200],
           "slot": int(slot or 0)}
    path = path or LEDGER
    _ensure_dir(path)
    try:
        with open(path, "a", encoding="utf-8") as fh:
            fh.write(json.dumps(rec, ensure_ascii=False) + "\n")
    except OSError as e:                                       # noqa: BLE001
        print("upload_health: 台账写入失败: %s" % e, file=sys.stderr)
    _trim(path, now)

    def _update():
        st = _load_state()
        if result == "ok":
            st.update(open_until=0, probe_ts=0, consecutive=0)
            _save_state(st)
            return
        d = trip_decision(_read_records(path), now)
        st["consecutive"] = d["consecutive"]
        st["lanes"] = d["lanes"]
        st["last_reason"] = d["reason"]
        if d["reason"] == "tripped":
            st["open_until"] = max(float(st.get("open_until") or 0), d["last_ts"] + d["hold_sec"])
        _save_state(st)
    if path == LEDGER:
        _with_lock(_update)
    else:
        _update()
    return rec


def _trim(path, now):
    """台账只留最近 RECENT_SEC，防止无限长。"""
    try:
        if os.path.getsize(path) < 3_000_000:
            return
        recs = _read_records(path, cutoff=now - RECENT_SEC)
        recs = recs[-MAX_LINES:]
        tmp = "%s.%d.tmp" % (path, os.getpid())
        with open(tmp, "w", encoding="utf-8") as fh:
            for r in recs:
                fh.write(json.dumps(r, ensure_ascii=False) + "\n")
        os.replace(tmp, path)
    except OSError:
        pass


def gate(slot=0, now=None):
    """给 run_one.sh 用的判据。返回 (allow, info)。"""
    now = _now(now)
    if not _enabled():
        return True, {"allow": True, "reason": "disabled", "wait_sec": 0}
    recs = _read_records(cutoff=now - RECENT_SEC)

    def _decide():
        st = _load_state()
        info = gate_decision(recs, st, slot=slot, now=now)
        _save_state(st)
        return info
    info = _with_lock(_decide)
    return bool(info.get("allow")), info


def _err_code(err):
    """失败原因只取结构化前缀（ETA_TOO_SLOW / STALL_NO_PART / ZERO_PROGRESS …）。

    台账里的 err 是「CODE 说明文字」，说明文字里带剩余字节/速率等噪声，
    按整串计数会把同一类失败拆成几十个桶（复盘官按 code 判断「哪类失败最多」）。
    """
    s = str(err or "").strip()
    if not s:
        return "no_err"
    return s.split()[0][:32]


def stats(now=None, window_sec=86400, path=None):
    """窗口内的成败计数 / 失败率 / 失败原因 —— 给 retro_report 的「失败率」用。

    为什么放在生产者里（2026-12-13 E550）：复盘报告的失败率一直读
    pertitle_migrate.log，而那条链路 2026-12-09 就收尾了，窗口内 0 条 →
    报 0.0%（假绿）。台账的唯一真源在这里，计数口径必须与 gate/trip 同源，
    否则「失败率」会变成第二套实现。
    """
    now = _now(now)
    recs = _read_records(path=path, cutoff=now - window_sec)
    ok = fail = 0
    reasons = Counter()
    lanes = {}
    for r in recs:
        lane = str(r.get("lane") or "?")
        d = lanes.setdefault(lane, {"ok": 0, "fail": 0})
        if r.get("result") == "ok":
            ok += 1
            d["ok"] += 1
        else:
            fail += 1
            d["fail"] += 1
            reasons[_err_code(r.get("err"))] += 1
    n = ok + fail
    return {"attempts": n, "ok": ok, "fail": fail,
            # 零分母报 None：0/0 = 0.0% 会被读成「没有失败」
            "fail_rate": (round(100.0 * fail / n, 1) if n else None),
            "top_reasons": reasons.most_common(5),
            "by_lane": lanes,
            "window_h": round(window_sec / 3600.0, 1)}


def outage(now=None, window_sec=3 * 3600):
    """窗口内的「上传断流」事实（给 runner_report / 巡检看）。

    返回 {n, first_ts, last_ts, lanes, last_ok_ts}。
    只数**零进展**失败（rc=3/6）——实测 rc=1 的两单其实已经传了 40/59、1/8 个分片，
    把它们算成「断流」会把慢当成死（E171 的同一类错误）。
    """
    now = _now(now)
    recs = _read_records(cutoff=now - window_sec)
    zero = [r for r in recs
            if r.get("result") == "fail" and int(r.get("rc") or 0) in ZERO_RCS]
    oks = [r["ts"] for r in recs if r.get("result") == "ok"]
    return {"n": len(zero),
            "first_ts": zero[0]["ts"] if zero else 0.0,
            "last_ts": zero[-1]["ts"] if zero else 0.0,
            "lanes": sorted({str(r.get("lane") or "?") for r in zero}),
            "last_ok_ts": max(oks) if oks else 0.0}


def summary(now=None):
    """给 stall_watch / 巡检用的摘要。"""
    now = _now(now)
    recs = _read_records(cutoff=now - RECENT_SEC)
    d = trip_decision(recs, now)
    st = _load_state()
    last = None
    for r in reversed(recs):
        last = r
        break
    return {
        "consecutive": d["consecutive"],
        "lanes": d["lanes"],
        "reason": d["reason"],
        "open_until": float(st.get("open_until") or 0),
        "holding": float(st.get("open_until") or 0) > now,
        "last": last,
    }


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--record", choices=("ok", "fail"))
    ap.add_argument("--rc", type=int, default=0)
    ap.add_argument("--bytes", type=int, default=0, dest="nbytes")
    ap.add_argument("--claim", default="")
    ap.add_argument("--lane", default="")
    ap.add_argument("--err", default="")
    ap.add_argument("--gate", action="store_true")
    ap.add_argument("--status", action="store_true")
    ap.add_argument("--reset", action="store_true")
    ap.add_argument("--slot", type=int, default=0)
    a = ap.parse_args()

    if a.record:
        rec = record(a.record, a.rc, a.nbytes, a.claim, a.lane, a.err, slot=a.slot)
        print(json.dumps(rec, ensure_ascii=False))
        return 0
    if a.reset:
        _with_lock(lambda: _save_state({}))
        print("breaker reset")
        return 0
    if a.gate:
        allow, info = gate(a.slot)
        print(json.dumps(info, ensure_ascii=False))
        return 0 if allow else 75
    if a.status:
        s = summary()
        print(json.dumps(s, ensure_ascii=False, indent=1))
        return 0
    ap.print_help()
    return 2


if __name__ == "__main__":
    sys.exit(main())
