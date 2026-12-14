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

「实测MB/s」取哪个数（E374 → E500 → E554）
---------------------------------------
  · 最后一轮**报告是失败** → 只认这次失败自己的实测（last_mbps），它是硬上限，
    不许被更早的成功整集平均/EWMA 抬回去（E554，见 main() 里的现场）；
  · 最后一轮是成功 → 整集平均（job_mbps，6h 内）优先于最后一段（E500）；
  · 样本超过 STALE_SEC(3h) → 按 last_mbps 重测一次，不许放开成「无上限」。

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
输出第一行：`skip <secs>`（secs = 下次值得再问的秒数，见 E510）或 `go [cap_gb]`；退出码恒 0。
"""
import json
import os
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

HERE = os.path.dirname(os.path.realpath(__file__))


def _probe_path(slot):
    """(状态目录, 探针状态文件) —— 读写的唯一口径，避免两边各拼一份路径。"""
    d = os.environ.get("SLOW_SLOT_PROBE_STATE") or os.path.join(HERE, "logs")
    return d, os.path.join(d, "slow_slot_probe.%d.json" % slot)


def _last_probe(slot):
    """上一次「放最小片重测」的时刻（epoch 秒，没有则 0）。"""
    _, p = _probe_path(slot)
    try:
        with open(p, encoding="utf-8") as fh:
            return float((json.load(fh) or {}).get("ts") or 0)
    except Exception:                                          # noqa: BLE001
        return 0.0


def _skip_wait(slot, sample_age, probe_sec, min_gap=1800.0):
    """判 skip 之后，隔多久再问一次才可能得到不同答案（秒）。

    E510（2026-12-12 03:5x）：**skip 的等待时间要等于「下一次有机会放行」。**
    现场：slot6 的号实测 0.05MB/s → cap 0.24GB < 0.25GB 最小可干量，
    `run_one.sh` 里固定 `sleep 180` → 每 3'45" 醒一次、必然再 skip，
    3.5 小时 54 轮、0 字节，每轮还各花一次 LEASE_ACQUIRED + PROVISION(36 文件)。
    E390 只修了「样本永远不过期」，没修「问的节奏」——同一个自我实现的预言
    换了个位置：答案不变，问题却问了 480 次/天。

    · 样本新鲜：等它过期（`_probe_due` 的唯一放行闸门）；
    · 样本已过期：等上次重测间隔满（没有真实样本时用 min_gap）。
    上下夹：>=SKIP_WAIT_MIN（探针就快到期时别拖）、<=SKIP_WAIT_MAX
    （watch_lanes 判「无日志」是 45 分钟，20 分钟留一倍余量）。
    """
    now = time.time()
    waits = []
    if sample_age is not None and sample_age <= probe_sec:
        waits.append(probe_sec - sample_age)
    gap = probe_sec if sample_age is not None else min_gap
    last = _last_probe(slot)
    if last:
        waits.append(max(0.0, gap - (now - last)))
    wait = max(waits) if waits else 0.0
    lo = float(os.environ.get("SLOW_SLOT_SKIP_WAIT_MIN", "120"))
    hi = float(os.environ.get("SLOW_SLOT_SKIP_WAIT_MAX", "1200"))
    return int(max(lo, min(hi, wait)))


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
    now = time.time()
    d, p = _probe_path(slot)
    last = _last_probe(slot)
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
    last_was_fail = False      # E554：最后一轮报告是失败 → 失败实测就是硬上限
    try:
        _d = json.load(open(TP.POOL, encoding="utf-8"))
        _e = ((_d.get("nodes") or {}).get(str(slot)) or {})
        _upd = float(_e.get("updated") or 0)
        _sts = float(_e.get("sample_ts") or 0)
        # E554（2026-12-13 04:2x–04:5x，slot5 26 分钟 3 连败 / 白下 9.4GB / 0 产出）：
        # 「最后一轮报告是失败吗」必须能被判出来。tg_pool.report() 成功时把
        # fails/cooldown 清零，失败时 fails+1；失败多到进冷却后 fails 归零但
        # cooldown_until 在未来 —— 两个信号合起来覆盖全部失败态，且不需要新字段。
        _fails = float(_e.get("fails") or 0)
        _cool = float(_e.get("cooldown_until") or 0)
        last_was_fail = (_fails > 0) or (_cool > time.time())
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
    if last_was_fail and 0 < last:
        # E554：**最后一轮失败，失败实测就是硬上限。**
        # 现场（12-12 20:28–20:54 UTC slot5）：账号一小时前还有 5–6MB/s，TG 限速
        # 掉到 0.13；04:28 的 STALL 报回 last_mbps=0.13，但池表 EWMA 只到 0.25
        # （ALPHA=0.3 稀释），而「最近整集平均 0.25」又是更早成功那单的，优先级
        # 高于最后一段 → 下一轮仍判 1.20GB，0.13MB/s 跑 10 分钟必撞 ETA 闸门；
        # 26 分钟 3 连败、白下 9.4GB、0 产出。代价不对称（估高=整集下载+P1，
        # 估低=只领小片），所以失败后的下一轮只认这次失败自己的实测。
        # 成功一次后 fails 归零，E500 的「整集平均」口径立刻恢复。
        _evid = last
        _evid_src = "最后一轮失败实测"
    elif _job > 0 and _jts > 0 and (time.time() - _jts) <= _fresh_sec:
        _evid = _job
        _evid_src = "最近整集平均（%.1fh 前）" % ((time.time() - _jts) / 3600.0)
    if not stale_hit and 0 < _evid < me:
        print("  slot%d 池表 %.2fMB/s 滞后于%s %.2fMB/s → 按 %.2f 算上限"
              % (slot, me, _evid_src, _evid, _evid), file=sys.stderr)
        me = _evid
    cap = me * max(60.0, budget) * margin / 1000.0
    if cap < min_viable:
        # E618（2026-12-14）：FORCE_GO 槽（「不摘掉，慢慢传」）要的是**上限**，不是「让路」。
        # 现场：slot2 池表 0.03–0.04MB/s，默认 6000s 预算下 cap 0.19GB < 0.25 最小可干量
        # → skip；run_one 的 FORCE_GO 分支把它改写成裸 `go`（不带 cap），于是每轮领
        # 1.12GB / 759MB，传 2 段就撞 ETA_TOO_SLOW（33156s/22235s > 预算 21300s），
        # 0 字节入库 —— E563 说的「cap 随之落到 0.36GB」在代码路径上从未发生。
        # 强制领片时仍要交出真实 cap（可能小于最小可干量）：宁可领不到（no_job，
        # 一轮只花一次索引查询）也不要领一集必然传不完的（整集下载 + 一条 P1）。
        if os.environ.get("SLOW_SLOT_FORCE_CAP") == "1":
            print("go %.2f" % cap)
            print("  slot%d 强制领片（FORCE_GO，预算 %.0fs）：预算内只能传 %.2fGB"
                  "（< %.2f 最小可干量），本轮只领 <=%.2fGB 的片"
                  % (slot, max(60.0, budget), cap, min_viable, cap), file=sys.stderr)
            return 0
        due, why = _probe_due(slot, sample_age, probe_sec)
        if due:
            print("go %.2f" % min_viable)
            print("  slot%d 实测 %.2fMB/s → 预算内只能传 %.2fGB（< %.2fGB），但%s；"
                  "放一次最小片重测，否则永远没有新样本"
                  % (slot, me, cap, min_viable, why), file=sys.stderr)
            return 0
        wait = _skip_wait(slot, sample_age, probe_sec)
        print("skip %d" % wait)
        print("  慢号让路：slot%d 实测 %.2fMB/s → 预算内只能传 %.2fGB < %.2fGB 最小可干量（%s；%ds 后再判）"
              % (slot, me, cap, min_viable, why, wait), file=sys.stderr)
        return 0
    print("go %.2f" % cap)
    return 0


if __name__ == "__main__":
    sys.exit(main())
