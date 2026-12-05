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
  · cap < MIN_VIABLE(0.25GB) → skip（物理上传不完，领了必失败）
  · 本号 < FLOOR(0.08) 且别的号最好 >= GOOD(0.30) → skip（让路）
  · 其余 → go <cap_gb>，调用方把它当 --max-size-gb 传下去

用法（run_one.sh 调用）：`./venv/bin/python slow_slot.py <slot>`
输出第一行：`skip` 或 `go [cap_gb]`；退出码恒 0。
"""
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))


def main():
    slot = int(sys.argv[1]) if len(sys.argv) > 1 else 0
    floor = float(os.environ.get("SLOW_SLOT_MBPS", "0.08"))
    good = float(os.environ.get("SLOW_SLOT_GOOD_MBPS", "0.30"))
    budget = float(os.environ.get("EMBYTG_LANE_UPLOAD_BUDGET_SEC", "6000"))
    margin = float(os.environ.get("EMBYTG_UPLOAD_BUDGET_MARGIN", "0.8"))
    min_viable = float(os.environ.get("EMBYTG_MIN_VIABLE_JOB_GB", "0.25"))
    try:
        import tg_pool as TP
        snap = {int(r.get("slot") or 0): r for r in TP.snapshot()}
    except Exception:                                          # noqa: BLE001
        print("go")            # 读不到池表就照常领，绝不因为监控坏了停产
        return 0
    mine = snap.get(slot) or {}
    me = float(mine.get("mbps") or 0)            # 池表 EWMA（对突发限速滞后）
    last = float(mine.get("last_mbps") or 0)     # 最近一次真实上传速率
    others = [float(r.get("mbps") or 0) for k, r in snap.items() if k != slot]
    best = max(others) if others else 0.0
    if me <= 0:
        print("go")
        return 0
    # 陈样本不许变成永久笼子：lane 一旦被收窄到没活可领，就不会再产生上传样本，
    # 池里那格永远是「慢」→ 永远领不到活（自我实现的预言）。超过 STALE_SEC 时
    # 用 last_mbps（最近一次真实观测）当上限放它重测一次 —— 不许直接放开成
    # 「不设上限」，否则每 3 小时仍会白下一整集 2.8GB。
    # 小片传成功后 mbps 被真实值覆盖，上限自然变宽，两轮内回到正常档。
    stale = float(os.environ.get("SLOW_SLOT_STALE_SEC", str(3 * 3600)))
    stale_hit = False
    try:
        import json
        import time
        _d = json.load(open(TP.POOL, encoding="utf-8"))
        _e = ((_d.get("nodes") or {}).get(str(slot)) or {})
        _upd = float(_e.get("updated") or 0)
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
    if not stale_hit and 0 < last < me:
        print("  slot%d 池表 %.2fMB/s 滞后于最近实测 %.2fMB/s → 按 %.2f 算上限"
              % (slot, me, last, last), file=sys.stderr)
        me = last
    cap = me * max(60.0, budget) * margin / 1000.0
    if cap < min_viable:
        print("skip")
        print("  慢号让路：slot%d 实测 %.2fMB/s → 预算内只能传 %.2fGB < %.2fGB 最小可干量"
              % (slot, me, cap, min_viable), file=sys.stderr)
        return 0
    if me < floor and best >= good:
        print("skip")
        print("  慢号让路：slot%d 实测 %.2fMB/s < %.2f，其它最好 %.2fMB/s"
              % (slot, me, floor, best), file=sys.stderr)
        return 0
    print("go %.2f" % cap)
    return 0


if __name__ == "__main__":
    sys.exit(main())
