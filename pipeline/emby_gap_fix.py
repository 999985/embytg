#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""emby_gap_fix.py —— 台账里有、Emby 里没有的文件，自动补扫回来。

为什么要它（2026-12-03 实测）：
  gha_finish 只校验 `scraped_at`（NFO 写没写），**不校验 emby_at**。
  TargetedScan 偶发失败时只往 stderr 打一行，claim 照样判成功 ——
  文件、NFO、台账全都在，就是 Emby 没有这条，直到 C1 完整性契约
  几小时后报「缺 Emby 1 条」才被发现（凄厉人师 (2025) 1444382 就是这样）。

  这里不改正片入库流程（生产路径不动），只做**幂等补偿**：
  台账 vs Emby 差集 → 逐个 scan_paths → 复查 → 记账。

用法：
  python3 emby_gap_fix.py                 # 只看差集（dry）
  python3 emby_gap_fix.py --apply         # 补扫
  python3 emby_gap_fix.py --apply --limit 50 --min-age 600
"""
import argparse
import json
import os
import sqlite3
import sys
import time

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)

LOG = os.path.join(HERE, "logs", "emby_gap_fix.jsonl")
PROD_LOG = LOG                      # 生产默认路径（E675/E692 测试进程守卫比较用）
LOG_ENV = "TG_EMBY_GAP_FIX_LOG"     # 用例/排查把日志指到临时文件


def log(rec):
    p = os.environ.get(LOG_ENV) or LOG
    try:
        import quality_gate as _QG
        if _QG.refuse_prod_log("emby_gap_fix", LOG_ENV, PROD_LOG, p):
            return
    except Exception:                                  # noqa: BLE001
        pass                                           # 守卫故障不改记账行为
    os.makedirs(os.path.dirname(p), exist_ok=True)
    with open(p, "a", encoding="utf-8") as f:
        f.write(json.dumps(rec, ensure_ascii=False) + "\n")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--apply", action="store_true")
    ap.add_argument("--limit", type=int, default=40)
    ap.add_argument("--min-age", type=int, default=600,
                    help="只补 landed_at 早于 N 秒的行（避免和在传的抢）")
    a = ap.parse_args()

    import integrity_contract as I
    try:
        eb = I.emby_paths()
    except I.EmbyUnavailable as e:
        # 2026-12-09（E437）：Emby 自重启窗口（插件自动更新 / 启动中 503）
        # 不是「Entry 全丢」，更不是本单元的故障 —— 跳过，等下一轮（每 15 分钟）。
        log({"ts": int(time.time()), "skip": "emby_unavailable", "err": str(e)[:200]})
        print("  ! Emby 不可达（%s）—— 重启窗口按设计让路，本轮跳过" % str(e)[:120])
        return 0
    if not eb:
        print("  Emby 接口没返回条目，跳过（不误判成全部缺失）")
        return 2
    con = sqlite3.connect("file:%s?mode=ro" % os.path.join(HERE, "tg.db"),
                          uri=True, timeout=30)
    rows = con.execute(
        "select rel, coalesce(landed_at,0) from resource_state "
        "where rel like '%.mp4' or rel like '%.mkv' or rel like '%.ts'").fetchall()
    con.close()

    now = time.time()
    age_ok = lambda t: (now - (t or 0)) > a.min_age                       # noqa: E731
    miss = [r for r, t in rows if ("/mnt/embytg/" + r.lstrip("/")) not in eb and age_ok(t)]
    print("  Emby %d 条 / 台账视频 %d 条 / 缺 %d 条"
          % (len(eb), len(rows), len(miss)))
    if not miss:
        return 0
    for p in miss[:a.limit]:
        print("    - %s" % p[:100])
    if not a.apply:
        print("  [dry] 加 --apply 才补扫")
        return 0
    if len(miss) > a.limit:
        print("  本轮只处理前 %d 条（共 %d）" % (a.limit, len(miss)))

    import emby_scan as S
    ok = 0
    for p in miss[:a.limit]:
        full = "/mnt/embytg/" + p.lstrip("/")
        try:
            res = S.scan_paths([full])
        except Exception as e:                                          # noqa: BLE001
            res = {"error": str(e)[:100]}
        time.sleep(1.5)
        eb2 = I.emby_paths()
        got = full in eb2
        ok += 1 if got else 0
        log({"ts": int(time.time()), "rel": p, "scan": res, "in_emby": got})
        print("    %s %s" % ("✓" if got else "✗", p[:88]))
    print("  本轮补齐 %d / %d" % (ok, min(len(miss), a.limit)))
    return 0


if __name__ == "__main__":
    sys.exit(main())
