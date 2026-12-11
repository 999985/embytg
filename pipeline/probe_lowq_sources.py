#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""probe_lowq_sources.py —— 只读探测：源站有没有「同分辨率、码率 ≥1.3×」的替换版。

不下载、不写库、不动媒体；只复用 source_pull 的搜索/列集函数与 quality_gate 的判档，
按剧集逐源列出候选的真实码率。用于回答「存量假 4K 到底有没有药」。

用法:
    python3 probe_lowq_sources.py --rel "TV/港台剧/侠医传奇 (2011) {tmdb=203509}/Season 01/侠医传奇 S01E19 - 2160p.mp4"
    python3 probe_lowq_sources.py --series 侠医传奇 --season 1 --ep 19 --cur-mbps 0.74
    python3 probe_lowq_sources.py --top 3                 # 从 .lowq_library.json 取最低码率 3 条
    python3 probe_lowq_sources.py --top 3 --all-sources   # 不因「已见 2160p」提前收工，尽量看满每源
"""
import argparse
import json
import os
import re
import sys

HERE = "/opt/embytg/pipeline"
sys.path.insert(0, HERE)

import gha_state as GS          # noqa: E402
import source_pull as SP        # noqa: E402
import src_guard as SG          # noqa: E402
import quality_gate as QG       # noqa: E402

LOW = os.path.join(HERE, ".lowq_library.json")
SE = re.compile(r"[Ss](\d{1,2})[Ee](\d{1,4})")
TMDB = re.compile(r"\{tmdb=(\d+)\}")
RATIO = 1.3


def parse_rel(rel):
    """TV/<lib>/<dir>/Season XX/<file> -> (series, season, ep, tmdb)."""
    parts = (rel or "").split("/")
    if len(parts) < 5:
        raise SystemExit("bad rel: %s" % rel)
    d = parts[2]
    series = d.split(" (")[0]
    m = TMDB.search(d)
    sm = SE.search(parts[-1])
    if not sm:
        raise SystemExit("no SxxExx in %s" % rel)
    season = int(sm.group(1))
    sm2 = re.search(r"Season\s*(\d+)", parts[3], re.I)
    if sm2:
        season = int(sm2.group(1))
    return series, season, int(sm.group(2)), int(m.group(1)) if m else 0


def mbps_of(c):
    q = c.get("quality") or {}
    b = float(q.get("bitrate") or 0)
    if b > 0:
        return b / 1e6
    dur = float(q.get("runtime") or 0)
    if not dur:
        dur = float((c.get("episode") or {}).get("duration") or 0)
    return QG.mbps(int(c.get("size") or 0), dur)


def collect_all(g, series, season, ep, year, tmdb, allowed, cap_sources=0):
    """像 resolve_candidates，但**不因见到 2160p 提前 break**，看满每个可用源。"""
    order = SP._ordered_sources(g, set(), 0, allowed, series=series)
    rows, errs = [], []
    for st in order:
        try:
            items = SP.search_series(g, st, series)
        except Exception as e:                                  # noqa: BLE001
            errs.append((st.label, "search:%s" % str(e)[:60]))
            continue
        if not items:
            continue
        tgt = SP._norm_title(series)
        items.sort(key=lambda x: (
            0 if SP._norm_title(x.get("Name")) == tgt else 1,
            abs(int(x.get("ProductionYear") or 0) - int(year or 0)) if year else 0,
            str(x.get("Id") or ""),
        ))
        items = [x for x in items if not SP._series_identity_conflict(x, year, tmdb)]
        if not items:
            continue
        sid = items[0]["Id"]
        import urllib.parse
        try:
            q = urllib.parse.urlencode({"Season": season,
                                        "Fields": "MediaSources,RunTimeTicks,ProviderIds"})
            eps = SP._ep_get(g, st, "/Shows/%s/Episodes?%s" % (sid, q)).get("Items", [])
        except Exception as e:                                  # noqa: BLE001
            errs.append((st.label, "episodes:%s" % str(e)[:60]))
            continue
        SP._list_mem_put(st.label, series, len(eps))
        hit = [x for x in eps if x.get("IndexNumber") == ep]
        if not hit:
            errs.append((st.label, "no_ep"))
            continue
        e = hit[0]
        qual = SP.quality_of(e)
        size = int(qual.get("size") or 0)
        if size <= 0:
            errs.append((st.label, "size0"))
            continue
        rows.append({"label": st.label, "size": size, "quality": qual,
                     "episode": e, "year": int(items[0].get("ProductionYear") or 0)})
        if cap_sources and len(rows) >= cap_sources:
            break
    return rows, errs


def cur_mbps_of(rel):
    """这台机器上这一集现在的真实码率（Mbps）；查不到返回 0。

    先查 `.lowq_library.json`（Emby RunTimeTicks 口径算出来的，daily_ops 生成），
    再退回台账 `resource_state` 的 size/dur_sec —— 两个都是本地事实，不发请求。
    """
    try:
        for x in json.load(open(LOW, encoding="utf-8")):
            if (x.get("rel") or "") == rel:
                return float(x.get("mbps") or 0)
    except Exception:                                          # noqa: BLE001
        pass
    try:
        import sqlite3
        con = sqlite3.connect("file:%s/pipeline/tg.db?mode=ro" % os.path.dirname(HERE),
                              uri=True, timeout=15)
        try:
            r = con.execute("select size, dur_sec from resource_state where rel=?",
                            (rel,)).fetchone()
        finally:
            con.close()
        if r and r[0] and r[1]:
            return float(r[0]) * 8 / 1e6 / float(r[1])
    except Exception:                                          # noqa: BLE001
        pass
    return 0.0


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--rel")
    ap.add_argument("--series")
    ap.add_argument("--season", type=int, default=1)
    ap.add_argument("--ep", type=int, default=0)
    ap.add_argument("--cur-mbps", type=float, default=0.0)
    ap.add_argument("--top", type=int, default=0, help="从 .lowq_library.json 取最低码率 N 条")
    ap.add_argument("--all-sources", action="store_true")
    ap.add_argument("--cap-sources", type=int, default=0)
    a = ap.parse_args()

    jobs = []
    if a.rel:
        s, se, ep, tmdb = parse_rel(a.rel)
        # 2026-12-11（E494c）：`--rel` 不传 --cur-mbps 时，现值恒 0 → 每个候选的
        # ratio 恒 0、库存表 cur_mbps 恒 0，「有药/没药」只能看绝对值，选片会挑
        # 22Mbps/9.7GB 的大件而不是 3.4Mbps/1.4GB 的够用件（实测 12:1x 就是这样）。
        # 现值真源两个：.lowq_library.json（rel 精确匹配）＞ 台账 size/dur。
        cur = float(a.cur_mbps or 0)
        if cur <= 0:
            cur = cur_mbps_of(a.rel)
        jobs.append({"series": s, "season": se, "ep": ep, "tmdb": tmdb,
                     "mbps": cur, "rel": a.rel})
    elif a.series and a.ep:
        jobs.append({"series": a.series, "season": a.season, "ep": a.ep,
                     "tmdb": 0, "mbps": a.cur_mbps})
    elif a.top:
        low = json.load(open(LOW, encoding="utf-8"))
        low.sort(key=lambda x: float(x.get("mbps") or 0))
        for x in low[:a.top]:
            # E389：清单现在带 season（多季剧原先一律按 S01 探，S04 的集永远探错季）
            jobs.append({"series": x["series"], "season": int(x.get("season") or 1), "ep": int(x["ep"]),
                         "tmdb": 0, "mbps": float(x.get("mbps") or 0),
                         "rel": x.get("rel")})
    else:
        raise SystemExit("give --rel / --series+--ep / --top N")

    g = SG.Guard(verbose=False)
    allowed = GS.eligible_sources(sorted(g.states), set(), load={})
    print("可用源 %d/%d: %s" % (len(allowed), len(g.states), ", ".join(allowed)))
    out = []
    for j in jobs:
        # 从 rel 补 tmdb / season
        if j.get("rel"):
            s, se, ep, tmdb = parse_rel(j["rel"])
            j.update(series=s, season=se, ep=ep, tmdb=tmdb)
        print("\n=== %s S%02dE%02d  current=%.2fMbps tmdb=%s" % (
            j["series"], j["season"], j["ep"], j["mbps"], j["tmdb"]))
        if a.all_sources:
            rows, errs = collect_all(g, j["series"], j["season"], j["ep"],
                                     0, j["tmdb"], allowed, a.cap_sources)
        else:
            stats = {}
            rows = SP.resolve_candidates(
                g, j["series"], j["season"], j["ep"], exclude=frozenset(),
                max_hosts=0, year=0, order_labels=allowed, stats=stats,
                tmdb=j["tmdb"] or 0)
            errs = [("stats", json.dumps(stats, ensure_ascii=False))]
        rec = {"job": j, "cands": [], "errs": errs}
        for c in sorted(rows, key=lambda x: -(x.get("size") or 0)):
            q = c["quality"]
            m = mbps_of(c)
            ratio = (m / j["mbps"]) if j["mbps"] else 0
            # 2026-12-11（E490）：两条取候选的路径返回的形状不同 ——
            # collect_all() 给 {"label": …}，SP.resolve_candidates() 给 {"st": <源对象>}。
            # 旧代码只认前者，默认路径（不加 --all-sources）一有候选就 KeyError: 'label'，
            # 于是「存量假 4K 到底有没有药」这个问题**从来没被这个工具回答过**。
            _src = (c.get("label") or getattr(c.get("st"), "label", "")
                    or c.get("source") or "")
            item = {"source": _src, "label": q.get("label"),
                    "w": q.get("width"), "h": q.get("height"),
                    "size_gb": round(int(c["size"]) / 1e9, 2),
                    "dur_s": round(float((c.get("episode") or {}).get("duration") or 0), 1),
                    "mbps": round(m, 2), "ratio": round(ratio, 2),
                    "vcodec": (c.get("episode") or {}).get("vcodec") or ""}
            rec["cands"].append(item)
            print("  %-24s %-6s %4dx%-4d %6.2fGB %6.0fs %5.2fMbps x%.2f  %s" % (
                item["source"], item["label"], item["w"] or 0, item["h"] or 0,
                item["size_gb"], item["dur_s"], item["mbps"], item["ratio"], item["vcodec"]))
        if errs:
            print("  源侧备注: %s" % "; ".join("%s=%s" % e for e in errs[:8]))
        if not rows:
            # 空结果不是异常：它就是「没有药」这个结论本身，必须让人一眼看到。
            print("  无候选：可用源都没有这一集的版本")
        out.append(rec)
    p = os.environ.get("LOWQ_PROBE_OUT") or "/opt/embytg/pipeline/logs/lowq_probe.json"
    _now = int(__import__("time").time())
    try:
        os.makedirs(os.path.dirname(p), exist_ok=True)
        json.dump({"ts": _now, "ratio": RATIO, "probes": out},
                  open(p, "w", encoding="utf-8"), ensure_ascii=False, indent=1)
        print("\n结果已写 %s" % p)
    except Exception as e:                                      # noqa: BLE001
        print("写日志失败: %s" % e, file=sys.stderr)
    # 2026-12-11（E493）：探测结果**累积**成库存表，而不是每次覆盖。
    # 745 集要逐剧探（102 部剧），探过一轮再探一轮就是把源站请求白烧一遍；
    # state/fake4k_probe.json 按 rel 记 {ts, mbps, medicine, cands}，
    # 「有药/无药」一眼可查，7 天后才重探（源站会变，永久缓存也会骗人）。
    try:
        INV = os.environ.get("LOWQ_PROBE_INV") or \
            "/opt/embytg/pipeline/state/fake4k_probe.json"
        inv = {}
        if os.path.exists(INV):
            try:
                inv = json.load(open(INV, encoding="utf-8")) or {}
            except Exception:                                   # noqa: BLE001
                inv = {}
        os.makedirs(os.path.dirname(INV), exist_ok=True)
        for rec in out:
            j = rec.get("job") or {}
            rel = j.get("rel") or ""
            if not rel:
                continue
            best = None
            for c in rec.get("cands") or []:
                if best is None or (c.get("mbps") or 0) > (best.get("mbps") or 0):
                    best = c
            inv[rel] = {"ts": _now, "cur_mbps": j.get("mbps"),
                        "medicine": bool(best), "best": best,
                        "n_cands": len(rec.get("cands") or [])}
        tmp = INV + ".tmp"
        json.dump(inv, open(tmp, "w", encoding="utf-8"), ensure_ascii=False, indent=0)
        os.replace(tmp, INV)
        print("库存表已更新 %s（%d 条）" % (INV, len(inv)))
    except Exception as e:                                      # noqa: BLE001
        print("写库存表失败: %s" % e, file=sys.stderr)


if __name__ == "__main__":
    main()
