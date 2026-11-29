#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""slow_slot.py —— 领活前的「慢号别领」闸门（E235，2026-11-29）

背景
----
实测 upload 失败里 15/16 是 ETA_TOO_SLOW，且全部落在 slot1（0.03MB/s）：
领到一集、传了 20 分钟、剩余 280MB 按 0.03MB/s 要 8453s > 预算 6000s，
主动放弃 —— 放弃是对的，但**这一集本该落到能跑的号上**。

判据
----
本号实测吞吐 < FLOOR（默认 0.08MB/s）**且**其它号里最好的 >= GOOD（默认 0.30MB/s）
→ 输出 skip。两个条件缺一不可：
  · 只判自己慢 → 四个号都慢时全都不领，产线停死；
  · 只有别人快才让路 → 保证「让出去有人接」。

用法（run_one.sh 调用）：`./venv/bin/python slow_slot.py <slot>`
输出 skip / go，退出码恒 0。
"""
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))


def main():
    slot = int(sys.argv[1]) if len(sys.argv) > 1 else 0
    floor = float(os.environ.get("SLOW_SLOT_MBPS", "0.08"))
    good = float(os.environ.get("SLOW_SLOT_GOOD_MBPS", "0.30"))
    try:
        import tg_pool as TP
        rows = {int(r.get("slot") or 0): float(r.get("mbps") or 0) for r in TP.snapshot()}
    except Exception:                                          # noqa: BLE001
        print("go")            # 读不到池表就照常领，绝不因为监控坏了停产
        return 0
    me = rows.get(slot, 0.0)
    others = [v for k, v in rows.items() if k != slot]
    best = max(others) if others else 0.0
    if 0 < me < floor and best >= good:
        print("skip")
        print("  慢号让路：slot%d 实测 %.2fMB/s < %.2f，其它最好 %.2fMB/s"
              % (slot, me, floor, best), file=sys.stderr)
    else:
        print("go")
    return 0


if __name__ == "__main__":
    sys.exit(main())
