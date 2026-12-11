#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""slow_slot.py —— 领活前的「慢号别领 / 慢号只领小片」闸门（E235 → E348）

背景
----
实测 upload 失败里 15/16 是 ETA_TOO_SLOW，且全部落在 slot1（0.03MB/s）：
领到一集、传了 20 分钟、剩余 280MB 按 0.03MB/s 要 8453s > 预算 6000s，
主动放弃 —— 放弃是对的，但**这一集本该落到能跑的号上**。

E348（2026-12-04 12:00 告警）：只有「让路」不够。slot3 的号实测 0.27MB/s，
比 0.08 的地板高 → 判 go → 领 2.2–2.8GB 的集 → 下完 2.8GB 再按 ETA 闸门
放弃，一天白烧十几 GB 源站配额 + 每小时一条 P1。真正的判据不是「够不够快」，
而是「按本号实测速度，预算内能不能传完这一集」：能传完多少就只领多大的。

判据
----
cap_gb = 实测MB/s × 预算(6000s) × 余量(0.8) / 1000
  · 无实测（0）→ 不设上限（慢号恢复后唯一的重测入口）
  · cap < MIN_VIABLE(0.25GB) → skip；但样本年龄 > PROBE_SEC(3h) 且距上次重测
    > PROBE_SEC 时，放一次 `go 0.25`（最小可干量）去拿新样本
  · 其余 → go <cap_gb>，调用方把它当 --max-size-gb 传下去

E383（2026-12-06 18:20）：**删掉 floor/GOOD 让路，给真传不完的号留重测入口。**
现场：aws slot3 池表 mbps=0.16、last=0.072（新鲜）→ cap=0.34GB（在 0.25 最小
可干量之上，预算内真的传得完），却因为「0.07 < floor 0.08 且其它最好 1.89MB/s」
判 skip。那个 1.89 是 slot2 两天前（12-03）的陈样本、本机根本没有这条 lane，
永远不会来接这一集 —— 拿幽灵对手把自己饿死。slot3 从 15:38 起每 3'45" 醒一次、
一次都不领，NRestarts=41、产出 0。
  · 有 cap 之后「比别的号慢」≠「不该干」：各号独立限速，慢号按 cap 领小片与
    快号并行，不抢快号的活；所以让路分支删除，只留能力判据（cap）。
  · cap < MIN_VIABLE 才是真干不了；此时若样本已过期，必须允许一次最小片重测，
    否则样本永远旧 → 永远 skip → 永远没有新样本（自我实现的预言）。

用法（run_one.sh 调用）：`./venv/bin/python slow_slot.py <slot>`
输出第一行：`skip` 或 `go [cap_gb]`；退出码恒 0。
"""
import json
import os
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

HERE = os.path.dirname(os.path.realpath(__file__))


def _probe_due(slot, sample_age, probe_sec, min_gap=1800.0):
    """真传不完的号：允许领一次最小片重测。

    E390（2026-12-06 23:10）：`updated` 每次失败都会刷新，拿它当「样本年龄」
    等于**永不过期** —— slot4 一轮零进展把 mbps 半衰到 0.05（cap 0.24 < 0.25
    最小可干量），此后每 3'45" 醒一次、一次都不领，4 小时零产出。
    「样本」只认真的搬过字节那一刻（tg_pool 的 sample_ts）；旧版池表没有
    sample_ts 时退回 updated（否则会把「新鲜样本也不许放行」这条判据废掉）。
    两者都没有（怪表）才按 min_gap 放一次探针。返回 (due, 说明)。
    """
    if probe_sec <= 0:
        return False, "重测已关闭"
    d = os.environ.get("SLOW_SLOT_PROBE_STATE") or os.path.join(HERE, "logs")
    p = os.path.join(d, "slow_slot_probe.%d.json" % slot)
    now = time.time()
    last = 0.0
    try:
        with open(p, encoding="utf-8") as fh:
            last = float((json.load(fh) or {}).get("ts") or 0)
    except Exception:                                          # noqa: BLE001
        last = 0.0
    have_real = sample_age is not None
    if have_real and sample_age <= probe_sec:
        return False, "真实样本未过期"
    gap = probe_sec if have_real else min_gap
    if last and now - last < gap:
        return False, "上次重测 %d 秒前" % (now - last)
    try:
        os.makedirs(d, exist_ok=True)
        tmp = p + ".tmp.%d" % os.getpid()
        with open(tmp, "w", encoding="utf-8") as fh:
            json.dump({"ts": now, "slot": slot,
                       "sample_age": (-1 if sample_age is None else sample_age)}, fh)
        os.replace(tmp, p)
    except Exception:                     # noqa: BLE001
        pass                              # 记不下也放行一次，不能因写盘坏了继续饿着
    if have_real:
        return True, "真实样本已过期 %.1fh" % (sample_age / 3600.0)
    return True, "池表无真实吞吐样本（只有失败衰减）"


def main():
    slot = int(sys.argv[1]) if len(sys.argv) > 1 else 0
    budget = float(os.environ.get("EMBYTG_LANE_UPLOAD_BUDGET_SEC", "6000"))
    margin = float(os.environ.get("EMBYTG_UPLOAD_BUDGET_MARGIN", "0.8"))
    min_viable = float(os.environ.get("EMBYTG_MIN_VIABLE_JOB_GB", "0.25"))
    probe_sec = float(os.environ.get("SLOW_SLOT_PROBE_SEC", str(3 * 3600)))
    try:
        import tg_pool as TP
        snap = {int(r.get("slot") or 0): r for r in TP.snapshot()}
    except Exception:                                          # noqa: BLE001
        print("go")            # 读不到池表就照常领，绝不因为监控坏了停产
        return 0
    mine = snap.get(slot) or {}
    me = float(mine.get("mbps") or 0)            # 池表 EWMA（对突发限速滞后）
    last = float(mine.get("last_mbps") or 0)     # 最近一次真实上传速率
    if me <= 0:
        print("go")
        return 0
    # 样本年龄只存在池表原始文件里（snapshot() 不暴露 updated）
    # E390：cap 计算沿用 updated（任何回填都算「这条 lane 刚动过」），
    # 但**重测闸门只认真实样本时刻 sample_ts** —— 失败也会刷新 updated，
    # 用它判「样本过期」会让零进展的号永远 skip（自我实现的预言）。
    sample_age = None          # 真实吞吐样本年龄（重测闸门用）
    stale = float(os.environ.get("SLOW_SLOT_STALE_SEC", str(3 * 3600)))
    stale_hit = False
    try:
        _d = json.load(open(TP.POOL, encoding="utf-8"))
        _e = ((_d.get("nodes") or {}).get(str(slot)) or {})
        _upd = float(_e.get("updated") or 0)
        _sts = float(_e.get("sample_ts") or 0)
        # E500（2026-12-11）：整集平均吞吐作为**速率证据**，优先于最后一段。
        # 现场：slot2 用 4549s 传完 278MB（整集 0.061MB/s，预算内），最后一段
        # 只有 0.042 → cap 0.19GB < 0.25 → 判 skip，之后每 180s 醒一次不领活，
        # 6 小时 30 个零字节轮。整集 bytes/secs 才是预算判据的物理量。
        _job = float(_e.get("job_mbps") or 0)
        _jts = float(_e.get("job_ts") or 0)
        if _sts:
            sample_age = max(0.0, time.time() - _sts)
        elif _upd:
            # 旧版池表没有 sample_ts：退回 updated（历史行为，保住「新鲜样本仍
            # 不许放行」这条判据）；下一次真实上传回填 sample_ts 后即转新口径。
            sample_age = max(0.0, time.time() - _upd)
        # 陈样本不许变成永久笼子：超过 STALE_SEC 时用 last_mbps（最近一次真实观测）
        # 当上限放它重测一次 —— 不许直接放开成「不设上限」，否则每 3 小时仍会
        # 白下一整集 2.8GB。小片传成功后 mbps 被真实值覆盖，两轮内回到正常档。
        if _upd and stale > 0 and (time.time() - _upd) > stale:
            stale_hit = True
            _last = float(_e.get("last_mbps") or 0)
            if _last > me:
                print("  slot%d 样本已过期 %.1fh，按最近一次实测 %.2fMB/s 重测"
                      % (slot, (time.time() - _upd) / 3600.0, _last), file=sys.stderr)
                me = _last
    except Exception:                                          # noqa: BLE001
        pass
    # 2026-12-06（E374）：**样本新鲜，但 EWMA 追不上突发限速。**
    # 现场：aws slot4 池表 mbps=0.175（半衰自 3.87），最近一次真实上传只有
    # 0.098MB/s → 按 0.175 算上限 0.82GB，而 0.098 在 6000s 预算里只能传
    # 0.47GB → 领 0.8GB 的集必撞 ETA_TOO_SLOW，白下一次整集源站流量。
    # 代价不对称：上限估高 = 一次整集下载 + 一条 P1；估低 = 只领小片。
    # 所以新鲜样本取 min(EWMA, 最近实测)；估低的一轮传成功后 mbps/last_mbps
    # 立刻被真实值覆盖，不会把快号长期关在笼子里。
    # E500：证据优先级 = 整集平均（新鲜时）> 最后一段。整集样本过期或不存在
    # 时才退回 last_mbps —— 单段速率含 TG 尾部延迟，用它代表整轮会把「已经
    # 传完一整集」的号判成干不动。
    _evid = last
    _evid_src = "最近一段"
    try:
        _fresh_sec = float(os.environ.get("SLOW_SLOT_JOB_EVIDENCE_SEC", str(6 * 3600)))
    except (TypeError, ValueError):
        _fresh_sec = 6 * 3600.0
    if _job > 0 and _jts > 0 and (time.time() - _jts) <= _fresh_sec:
        _evid = _job
        _evid_src = "最近整集平均（%.1fh 前）" % ((time.time() - _jts) / 3600.0)
    if not stale_hit and 0 < _evid < me:
        print("  slot%d 池表 %.2fMB/s 滞后于%s %.2fMB/s → 按 %.2f 算上限"
              % (slot, me, _evid_src, _evid, _evid), file=sys.stderr)
        me = _evid
    cap = me * max(60.0, budget) * margin / 1000.0
    if cap < min_viable:
        due, why = _probe_due(slot, sample_age, probe_sec)
        if due:
            print("go %.2f" % min_viable)
            print("  slot%d 实测 %.2fMB/s → 预算内只能传 %.2fGB（< %.2fGB），但%s；"
                  "放一次最小片重测，否则永远没有新样本"
                  % (slot, me, cap, min_viable, why), file=sys.stderr)
            return 0
        print("skip")
        print("  慢号让路：slot%d 实测 %.2fMB/s → 预算内只能传 %.2fGB < %.2fGB 最小可干量（%s）"
              % (slot, me, cap, min_viable, why), file=sys.stderr)
        return 0
    print("go %.2f" % cap)
    return 0


if __name__ == "__main__":
    sys.exit(main())
