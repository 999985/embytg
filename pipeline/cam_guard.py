#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""cam_guard.py —— 枪版 / 抢先版识别闸门（2027-01-01，用户问「复仇者联盟5是枪版，有办法避免吗」）。

背景（实测）：库内《复仇者联盟5 (2026) {tmdb=1003596}》= 2486x1080 / 60fps / HEVC 1.97Mbps /
AAC 2.0 / 8867s（TMDB 165min=9900s）/ 2.40GB，landed 2026-12-17（TMDB 上映日 2026-12-16，status
Post Production）。数字版不可能在上映次日出现 → 枪版。这类片不是「低画质」，是**内容不对**，
所以不归 quality_gate（那只管码率），单独一条闸。

判据分两层（全部只用台账字段，零额外请求；有 ffprobe 时补 fps/声道）：

  硬信号（一票否决）
    H1  TMDB status 不是 Released/Ended（Post Production / In Production / Planned…）
        → 还没正式上映就有片，必假
    H2  landed_at < release_date（还没上映就入库）
        → 不可能，必假

  软信号（打分，≥3 判 cam_suspect，=2 判 watch）
    H3  上映后 30 天内入库（院线期；数字版通常 45–90 天）            +2
    H4  时长与 TMDB runtime 差 > 5%（枪版常缺片尾/被剪）              +1
    H5  宽度非标准（不在 640/720/854/960/1024/1280/1440/1920/2048/2560/3840/4096） +1
        —— 实测枪版宽度常见 1800/2050/2160/2486/2516/2592（裁切/翻拍缩放）
    H6  1080p 且码率 < 3.0 Mbps（大片正片数字版不会这么低）            +1
    H7  fps ≥ 50（电影 23.976/24/25；手机翻拍 50/60）                  +1
    H8  音频 2.0（大片正片多为 5.1/Atmos）                              +0.5

用法：
    import cam_guard as CG
    v = CG.judge(rec)          # rec: dict（见 judge 的字段）
    ok, why = CG.admit(rec)    # (True, 'clean') / (False, 'cam: ...')

CLI（只读扫库，给复盘/告警用）：
    python3 cam_guard.py            # 扫 resource_state 里全部电影，打印可疑清单
    python3 cam_guard.py --json out.json
"""
from __future__ import annotations

import argparse
import datetime
import json
import sqlite3
import sys

DB = "/opt/embytg/pipeline/tg.db"
GB = 1e9

STANDARD_W = {640, 720, 854, 960, 1024, 1280, 1440, 1920, 2048, 2560, 3840, 4096}
RELEASED = {"Released", "Ended"}
THEATRICAL_WINDOW_DAYS = 30
RUNTIME_TOL = 0.05


def _d(ts):
    return datetime.datetime.fromtimestamp(ts).date()


def _date(s):
    try:
        return datetime.date.fromisoformat(str(s)[:10])
    except Exception:  # noqa: BLE001
        return None


def judge(rec):
    """rec 字段：status, release_date, runtime(分), landed_at(epoch), dur_sec, width, height,
    size(bytes), fps(可选), audio_channels(可选), mbps(可选)。
    返回 {verdict, score, reasons[]}；verdict ∈ cam / cam_suspect / watch / clean。
    """
    reasons = []
    score = 0.0
    hard = False

    st = str(rec.get("status") or "")
    if st and st not in RELEASED:
        reasons.append("status=%s" % st)
        hard = True

    rd = _date(rec.get("release_date"))
    landed = rec.get("landed_at")
    delta = None
    if rd and landed:
        try:
            delta = (_d(float(landed)) - rd).days
        except Exception:  # noqa: BLE001
            delta = None
    if delta is not None and delta < 0:
        reasons.append("landed_before_release(%dd)" % delta)
        hard = True

    if delta is not None and 0 <= delta < THEATRICAL_WINDOW_DAYS:
        reasons.append("theatrical_window(+%dd)" % delta)
        score += 2
        recent = True
    else:
        recent = bool(delta is not None and delta < 60)

    if not recent:
        # 老片（上映 >60 天）的低码率/怪宽高是「低画质存量」，不是枪版 —— 只认硬信号
        return {
            "verdict": "cam" if hard else "clean",
            "score": score, "reasons": reasons, "delta_days": delta,
        }

    rt = float(rec.get("runtime") or 0)
    dur = float(rec.get("dur_sec") or 0)
    if rt > 0 and dur > 0:
        diff = abs(dur / 60.0 - rt) / rt
        if diff > RUNTIME_TOL:
            reasons.append("runtime_mismatch(%.0fs vs %.0fmin)" % (dur, rt))
            score += 1

    w = int(rec.get("width") or 0)
    if w > 0 and w not in STANDARD_W:
        reasons.append("nonstandard_width(%d)" % w)
        score += 1

    mbps = rec.get("mbps")
    if not mbps and rec.get("size") and dur:
        mbps = float(rec["size"]) * 8 / dur / 1e6
    if mbps and float(mbps) < 3.0 and int(rec.get("height") or 0) >= 1000:
        reasons.append("low_bitrate(%.2fMbps)" % float(mbps))
        score += 1

    fps = rec.get("fps")
    if fps and float(fps) >= 50:
        reasons.append("high_fps(%.0f)" % float(fps))
        score += 1

    ch = rec.get("audio_channels")
    if ch and int(ch) <= 2:
        reasons.append("stereo_audio(%dch)" % int(ch))
        score += 0.5

    if hard:
        verdict = "cam"
    elif score >= 3:
        verdict = "cam_suspect"
    elif score >= 2:
        verdict = "watch"
    else:
        verdict = "clean"
    return {"verdict": verdict, "score": score, "reasons": reasons, "delta_days": delta}


def admit(rec):
    v = judge(rec)
    if v["verdict"] in ("cam", "cam_suspect"):
        return False, "cam(%s): %s" % (v["verdict"], ",".join(v["reasons"]))
    return True, v["verdict"] + (":" + ",".join(v["reasons"]) if v["reasons"] else "")


def scan_library():
    c = sqlite3.connect("file:%s?mode=ro" % DB, uri=True)
    rows = c.execute(
        """select r.title, r.tmdb, r.size, r.landed_at, r.dur_sec, r.width, r.height, r.acodec,
                  c.date, c.runtime, c.status, c.kind
           from resource_state r left join catalog c
                on c.tmdb_id = r.tmdb and c.kind = 'movie'
           where r.kind='movie'"""
    )
    out = []
    # 已换成正版的（cam_replace.py 状态 done）不再报，否则 4K 正版也会被「上映窗口」软信号打到
    done_tmdb = set()
    try:
        import os
        p = "/opt/embytg/pipeline/logs/cam_replace_state.json"
        if os.path.exists(p):
            for _rel, _s in json.load(open(p, encoding="utf-8")).items():
                if isinstance(_s, dict) and _s.get("status") == "done" and _s.get("tmdb"):
                    done_tmdb.add(int(_s["tmdb"]))
    except Exception:  # noqa: BLE001
        done_tmdb = set()
    for (title, tmdb, size, landed, dur, w, h, ac, date, rt, st, kind) in rows:
        if tmdb in done_tmdb:
            continue
        rec = {
            "title": title, "tmdb": tmdb, "size": size, "landed_at": landed,
            "dur_sec": dur, "width": w, "height": h, "release_date": date,
            "runtime": rt, "status": st,
        }
        v = judge(rec)
        if v["verdict"] != "clean":
            out.append({
                "title": title, "tmdb": tmdb, "verdict": v["verdict"],
                "score": v["score"], "reasons": v["reasons"],
                "gb": round((size or 0) / GB, 2), "delta_days": v["delta_days"],
                "release_date": date, "landed": _d(landed).isoformat() if landed else "",
            })
    order = {"cam": 0, "cam_suspect": 1, "watch": 2}
    out.sort(key=lambda x: (order.get(x["verdict"], 9), -(x["score"] or 0)))
    return out


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--json")
    ap.add_argument("--quiet", action="store_true")
    ap.add_argument("--alert", action="store_true",
                    help="与上次扫描比对，新出现的 cam/cam_suspect 走 alert.py 告警（每日 cron 用）")
    a = ap.parse_args()
    res = scan_library()
    if a.alert:
        import os
        prev_path = "/opt/embytg/pipeline/logs/cam_scan_prev.json"
        prev = set()
        if os.path.exists(prev_path):
            try:
                prev = {x.get("tmdb") for x in json.load(open(prev_path))}
            except Exception:  # noqa: BLE001
                prev = set()
        new = [x for x in res if x.get("tmdb") not in prev]
        try:
            json.dump(res, open(prev_path, "w"), ensure_ascii=False)
        except OSError:
            pass
        if new:
            try:
                import alert as A
                A.alert("P1", "cam_new",
                        "新入库疑似枪版 %d 部：%s" % (
                            len(new), "; ".join("%s(%s)" % (x["title"], x["verdict"]) for x in new[:5])),
                        {"items": new[:20]})
            except Exception as e:  # noqa: BLE001
                print("alert 失败: %s" % e)
            print("新疑似枪版 %d 部" % len(new))
        else:
            print("无新增疑似枪版")
    if a.json:
        json.dump(res, open(a.json, "w"), ensure_ascii=False, indent=1)
    if not a.quiet:
        from collections import Counter
        cnt = Counter(x["verdict"] for x in res)
        print("电影扫描：cam=%d cam_suspect=%d watch=%d" % (
            cnt.get("cam", 0), cnt.get("cam_suspect", 0), cnt.get("watch", 0)))
        for x in res[:60]:
            print("  [%s %.1f] %s | %s | %s" % (
                x["verdict"], x["score"], x["title"], x["release_date"], ",".join(x["reasons"])))
    return 0


if __name__ == "__main__":
    sys.exit(main())
