#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""入库质量定时巡检（2026-12-13，用户口径「定时任务看看入库质量，不要到时候还得 upgrade，不要停工」）。

数据来源是**落地终检**已经写好的账：`logs/quality_floor_endcheck.jsonl`
（gha_finish 每落地一集就记一条，含 tier / mbps / 实测宽高 / 体积 / 时长）。

这个脚本只做三件事，**绝不拦片、绝不停工**：
  ① 增量读（按字节偏移游标），只报新落地的；
  ② 分两档判：低于**地板**（不该入库）与低于**标准档**（现在能用、将来大概率要 upgrade）；
  ③ 有新的低于地板 → P1 告警；低于标准档占比过高 → P2 一条汇总。

用法：
    python3 quality_watch.py                 # 人看的简报
    python3 quality_watch.py --json          # 给 status_now / 巡检用
    python3 quality_watch.py --hours 24      # 只看最近 24h（默认：只看游标之后的新记录）
    python3 quality_watch.py --reset-cursor  # 游标损坏时重置
"""
import argparse
import json
import os
import sys
import time

HERE = os.path.dirname(os.path.abspath(__file__))
LOG = os.path.join(HERE, "logs", "quality_floor_endcheck.jsonl")
CURSOR = os.path.join(HERE, "logs", ".quality_watch_cursor")

if HERE not in sys.path:
    sys.path.insert(0, HERE)
import best_pick as BP          # noqa: E402

# E592：标准档只认 best_pick.STD（原来手抄一份 + 一句「改那边这里同步」= 已知漂移点）。
STD = BP.STD
# 旧的 FLOOR（准入线 3.0/1.5/0.6）在本文件里**没有任何读者**：classify() 用的是生产者写进
# 账里的 below_floor（gha_finish 落地终检的结论）。没人读的常量就是第二把尺子，删掉。


def _tier(rec):
    import quality_gate as QG
    try:
        if int(rec.get('w') or 0) > 0 and int(rec.get('h') or 0) > 0:
            return QG.tier_canon(rec['w'], rec['h'])
    except (TypeError, ValueError):
        pass
    t = (rec.get("tier") or rec.get("tier_qg") or rec.get("quality") or "").lower()
    for k in QG.RANK:
        if t.startswith(k):
            return k
    try:
        h = int(rec.get("h") or 0)
    except (TypeError, ValueError):
        h = 0
    return QG.tier_canon(h, h)


def read_new(reset=False):
    """从游标处读新记录；文件被轮转/变短则从头读。"""
    if not os.path.exists(LOG):
        return []
    size = os.path.getsize(LOG)
    off = 0
    if not reset and os.path.exists(CURSOR):
        try:
            off = int(open(CURSOR).read().strip() or 0)
        except (OSError, ValueError):
            off = 0
        if off > size:
            off = 0
    rows = []
    with open(LOG, encoding="utf-8", errors="replace") as fh:
        fh.seek(off)
        for line in fh:
            line = line.strip()
            if not line:
                continue
            try:
                rows.append(json.loads(line))
            except ValueError:
                continue
        new_off = fh.tell()
    try:
        tmp = CURSOR + ".tmp"
        with open(tmp, "w") as fh:
            fh.write(str(new_off))
        os.replace(tmp, CURSOR)
    except OSError:
        pass
    return rows


def classify(rows):
    below_floor, sub_std = [], []
    ok = 0
    for r in rows:
        t = _tier(r)
        try:
            mb = float(r.get("mbps") or 0)
        except (TypeError, ValueError):
            mb = 0.0
        if r.get("below_floor"):
            below_floor.append((r, mb, t))
        elif mb and mb < STD.get(t, 0):
            sub_std.append((r, mb, t))
        else:
            ok += 1
    return below_floor, sub_std, ok


def brief(rows, verbose=True):
    bf, ss, ok = classify(rows)
    n = len(rows)
    out = {
        "checked": n, "ok": ok, "below_floor": len(bf), "sub_std": len(ss),
        "sub_std_ratio": round(len(ss) / n, 3) if n else 0.0,
        "floor_top": [(str((r.get("series") or "")[:16]), t, round(mb, 2))
                      for r, mb, t in bf[:5]],
        "std_top": [(str((r.get("series") or "")[:16]), t, round(mb, 2))
                    for r, mb, t in ss[:5]],
    }
    if verbose:
        print("== 入库质量巡检 ==  新落地 %d 条" % n)
        if not n:
            print("  游标之后没有新记录（质量闸门在落地时就记账，没有落地就没有账）")
            return out
        print("  达标 %d / 低于标准档 %d (%.0f%%) / 低于地板 %d"
              % (ok, len(ss), 100.0 * len(ss) / n, len(bf)))
        if bf:
            print("  ⛔ 低于地板（不该入库）：")
            for s, t, mb in out["floor_top"]:
                print("     %-18s %-6s %.2f Mbps" % (s, t, mb))
        if ss:
            print("  ⚠ 低于标准档（能用，将来大概率要 upgrade）：")
            for s, t, mb in out["std_top"]:
                print("     %-18s %-6s %.2f Mbps" % (s, t, mb))
    return out


def alert(res):
    """有新的低于地板 → P1；低于标准档占比过高 → P2 汇总。绝不拦片。"""
    try:
        import alert as A
    except Exception:                                       # noqa: BLE001
        return
    if res["below_floor"]:
        try:
            A.alert("P1", "quality_below_floor",
                    "入库低于地板 %d 条（落地终检实录）：%s"
                    % (res["below_floor"], res["floor_top"][:3]),
                    {"src": "quality_watch"})
        except Exception:                                   # noqa: BLE001
            pass
    if res["checked"] >= 20 and res["sub_std_ratio"] >= 0.6:
        try:
            A.alert("P2", "quality_sub_std_spike",
                    "本批 %.0f%% 新落地只到地板（%d/%d），这批将来都要 upgrade"
                    % (100 * res["sub_std_ratio"], res["sub_std"], res["checked"]),
                    {"src": "quality_watch"})
        except Exception:                                   # noqa: BLE001
            pass




REPAIR = os.path.join(HERE, "logs", "lowq_repair_queue.json")


def feed_repair_queue(items, verbose=True):
    """把「低于标准档」的新落地写进低画质修复队列（build_three_queues 的唯一入口）。

    2026-12-13 用户口径：「不要到时候还得 upgrade」。

    实测：库里 71 条新落地只到地板（2160p 7.73 / 1080p 1.49 …），
    **一条都不在 upgrade 队列里** —— 因为注入只认「存量地板」（2160p<2.0），
    而这些高于地板、低于标准档。原来的审计 audit_bitrate_backfill 一天只跑一次
    （01:11），队列文件 mtime 还停在 12-11。
    所以这里按 30 分钟的节奏补：落地 → 记进修复队列 → 下一次队列重建（每 2 小时）
    就排进 upgrade，不需要等到明天那次全量审计。
    """
    try:
        q = json.load(open(REPAIR, encoding="utf-8"))
        if not isinstance(q, dict):
            q = {}
    except (OSError, ValueError):
        q = {}
    added = 0
    for r, mb, t in items:
        rel = str(r.get("rel") or "")
        series = str(r.get("series") or "").strip()
        if not rel or not series:
            continue
        try:
            season, ep = int(r.get("season") or 0), int(r.get("ep") or 0)
        except (TypeError, ValueError):
            continue
        k = "%s|S%dE%d" % (series, season, ep)
        if k in q:
            continue
        q[k] = {"series": series, "season": str(season), "ep": str(ep), "rel": rel,
                "queued_at": str(int(time.time())), "state": "pending",
                "mbps": round(mb, 2), "size": str(r.get("size") or 0),
                "why": "sub_std" if r.get("below_floor") is not True else "below_floor",
                "tier": t, "source": "quality_watch"}
        added += 1
    if added:
        try:
            tmp = REPAIR + ".tmp"
            with open(tmp, "w", encoding="utf-8") as fh:
                json.dump(q, fh, ensure_ascii=False, indent=1)
            os.chmod(tmp, 0o600)
            os.replace(tmp, REPAIR)
        except OSError:
            added = 0
    if verbose and added:
        print("  → 已记进低画质修复队列 %d 条（下一轮队列重建即进 upgrade）" % added)
    return added

def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--json", action="store_true")
    ap.add_argument("--hours", type=float, default=0,
                    help="只看最近 N 小时（0=只看游标之后的新记录）")
    ap.add_argument("--reset-cursor", action="store_true")
    ap.add_argument("--no-alert", action="store_true")
    ap.add_argument("--no-feed", action="store_true",
                    help="只报不记（默认把低于标准档的新落地记进修复队列）")
    a = ap.parse_args()

    if a.hours:
        cut = time.time() - a.hours * 3600
        rows = []
        if os.path.exists(LOG):
            with open(LOG, encoding="utf-8", errors="replace") as fh:
                for line in fh:
                    try:
                        d = json.loads(line)
                    except ValueError:
                        continue
                    if float(d.get("ts") or 0) >= cut:
                        rows.append(d)
    else:
        rows = read_new(reset=a.reset_cursor)

    res = brief(rows, verbose=not a.json)
    if rows and not a.no_feed:
        bf, ss, _ok = classify(rows)
        res["fed"] = feed_repair_queue(bf + ss, verbose=not a.json)
    if not a.no_alert and rows:
        alert(res)
    if a.json:
        print(json.dumps(res, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    sys.exit(main())
