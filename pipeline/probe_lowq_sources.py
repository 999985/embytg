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
import sqlite3
import sys
import time

HERE = "/opt/embytg/pipeline"
sys.path.insert(0, HERE)

import gha_state as GS          # noqa: E402
import source_pull as SP        # noqa: E402
import src_guard as SG          # noqa: E402
import quality_gate as QG       # noqa: E402
import stream_alive as SA       # noqa: E402  E544：候选可下载性（Range 0-1023）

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


# ── E496（2026-12-11 16:1x 指挥官）：什么算「药」 ────────────────────────────
# 现场：库存表 `medicine` 原本是 `bool(best)`，而 best 只按**码率最高**挑，
# 于是两条真实条目被标成「有药」，可它们都不是升级：
#   · 诡秘之主 S01E09（库里 2160p 1.6Mbps）→ best = **1080p** 8.12Mbps（1920x816）：
#     码率涨了、分辨率降一档，客户端看到的是 1080p，与「上最高画质」正好相反；
#   · 猎罪现场 S01E18（cur_mbps=0 未取到）→ best = 2160p 1.27Mbps：与现值同档同量级，
#     换过去等于白花一次 2GB 下载。
# 这两个错判会被 745 集的批量直接消费（死胡同名单 / 候选清单），
# 所以判据必须落在「同档或更高档 + 达到该档兜底线 + ≥1.3× 现值」三条同时成立。
# 判档口径不另造一套：真身取台账 width/height 交给 quality_gate.tier()，
# 取不到才退到文件名画质段；竖屏按短边（与 lowq_replace_batch.tier_of 同）。
FLOOR_MBPS = {"2160p": 2.0, "1440p": 2.0, "1080p": 0.8, "720p": 0.4, "sd": 0.2}
_RANK = {"sd": 0, "720p": 1, "1080p": 2, "1440p": 3, "2160p": 4}
_NAMETIER = ((re.compile(r"2160|4k|uhd", re.I), "2160p"),
             (re.compile(r"1440", re.I), "1440p"),
             (re.compile(r"1080", re.I), "1080p"),
             (re.compile(r"720", re.I), "720p"))


def tier_of(w, h):
    """宽高 → 画质档（竖屏按短边）；判不出返回 ""。

    E556：委托唯一口径 `quality_gate.tier_canon`（不是闸门 `tier()`）——
    闸门更严，1916x798 这类 2.4:1 宽银幕 1080p 会被判成 720p，于是「现值 720p」
    让一个 720p 候选也能过「档位不降」，等于把降档当升级。本模块 FLOOR_MBPS
    有 1440p 键，真 1440p 保留。
    """
    w, h = int(w or 0), int(h or 0)
    if not w and not h:
        return ""                       # 没有分辨率就没有档，别让 QG.tier 兜成 sd
    return QG.tier_canon(w, h) or ""


def label_tier(name):
    """文件名/标签里的画质段 → 档；判不出返回 ""。"""
    fn = str(name or "").rsplit("/", 1)[-1]
    for rx, t in _NAMETIER:
        if rx.search(fn):
            return t
    return ""


def cur_tier_of(rel):
    """库里这一集当前是哪个档：台账 width/height 优先，文件名画质段兜底。"""
    try:
        con = sqlite3.connect("file:%s/tg.db?mode=ro" % HERE, uri=True, timeout=15)
        try:
            r = con.execute("select width,height from resource_state where rel=?",
                            (rel,)).fetchone()
        finally:
            con.close()
        t = tier_of(r[0], r[1]) if r else ""
        if t:
            return t
    except Exception:                                          # noqa: BLE001
        pass
    return label_tier(rel)


def cur_mbps_best(rel, stored=0.0):
    """现值码率 → (mbps, 来源)。库存里存 0 时从本地事实补（零源站请求）。

    E496 现场：6 条真实记录里 4 条 cur_mbps=0，于是「≥1.3× 现值」这条判据
    **静默失效**——同档同量级的候选照样被判成 medicine。码率是可本地复算的
    （.lowq_library / 台账 size/dur），没有理由让它当 0 用。
    """
    try:
        s = float(stored or 0)
    except (TypeError, ValueError):
        s = 0.0
    if s > 0:
        return s, "stored"
    m = 0.0
    try:
        m = float(cur_mbps_of(rel) or 0)
    except Exception:                                          # noqa: BLE001
        m = 0.0
    return (m, "local") if m > 0 else (0.0, "none")


def judge(cur_mbps, cur_tier, cand):
    """单条候选是不是药 → (bool, 原因)。三条判据都过才算。"""
    t = tier_of(cand.get("w") or 0, cand.get("h") or 0) or label_tier(cand.get("label"))
    if not t:
        return False, "no_tier"
    if cur_tier and _RANK.get(t, -1) < _RANK.get(str(cur_tier).lower(), -1):
        return False, "downgrade"
    m = float(cand.get("mbps") or 0)
    if m < FLOOR_MBPS.get(t, 0.4):
        return False, "below_floor"
    if cur_mbps and float(cur_mbps) > 0 and m < float(cur_mbps) * RATIO:
        return False, "not_better"
    return True, "ok"


def summarise(cur_mbps, cur_tier, cands):
    """候选列表 → (verdict, best_upgrade, n_upgrade, 拒绝原因直方图, best_any)。

    verdict 就是给批量/死胡同名单用的结论：
      medicine 有真升级 / no_candidate 源侧没有 / downgrade_only 只有更低档 /
      below_floor 都不够该档兜底线 / not_better 没到 1.3× 现值 / unknown 判不出档。
    """
    best = best_any = None
    up = 0
    rej = {}
    for c in cands or []:
        if best_any is None or (c.get("mbps") or 0) > (best_any.get("mbps") or 0):
            best_any = c
        ok, why = judge(cur_mbps, cur_tier, c)
        if ok:
            up += 1
            if best is None or (c.get("mbps") or 0) > (best.get("mbps") or 0):
                best = c
        else:
            rej[why] = rej.get(why, 0) + 1
    n = len(cands or [])
    if best:
        v = "medicine"
    elif not n:
        v = "no_candidate"
    elif rej.get("downgrade"):
        v = "downgrade_only"
    elif rej.get("below_floor"):
        v = "below_floor"
    elif rej.get("not_better"):
        v = "not_better"
    else:
        v = "unknown"
    return v, best, up, rej, best_any


# ── E544（2026-12-12 22:xx 指挥官）：medicine 只是元数据事实 ──────────────
# E541/E542 真跑 4 个样本，3 个死在源侧（lite 老 id 直链 rc=22、分段 0.0%）。
# 探针现在给**升级候选**补一次廉价可下载性（首段 Range 0-1023 → 200/206），
# 只问最可能被施工的那几个（码率降序、第一个活的就停）：
#   · 全死 → verdict=dead_links（1 天后再探，不进 7 天死胡同名单）；
#   · 没问成（no_token/401/429/5xx）→ 保持原判，**不**记死链（M57 同型）。
ALIVE_ENABLED = os.environ.get("LOWQ_ALIVE", "1") != "0"
ALIVE_MAX = int(os.environ.get("LOWQ_ALIVE_MAX") or 3)
ALIVE_TIMEOUT = float(os.environ.get("LOWQ_ALIVE_TIMEOUT") or 30)
_ALIVE_SPENT = [0]      # 本进程已发的可下载性请求数（[次数, 已打印到额提示]"


def annotate_alive(rec, cur_mbps, cur_tier, cap=0, probe_fn=None):
    """给「过 judge 且带 id」的候选打 alive 三态；≤cap 个请求/集，第一个活的就停。

    只探升级候选：非升级的候选施工侧本来也不会选；没有 id 的探不了（返回 None 语义
    由调用方按「未验」处理，不写 dead_links）。
    """
    cands = rec.get("cands") or []
    ups = [c for c in cands if c.get("id") and judge(cur_mbps, cur_tier, c)[0]]
    ups.sort(key=lambda c: -(c.get("mbps") or 0))
    cap = int(cap or ALIVE_MAX)
    probed = 0
    rec["n_upg"] = len(ups)
    if not ALIVE_ENABLED:
        rec["alive_probed"], rec["n_alive"] = 0, 0
        return 0, 0
    # 全轮请求预算：一个进程可能探很多集（--top N），不能每集都 3 个直链请求。
    # 到额就退回「按元数据下结论」，不写死链（观测不到 ≠ 坏了）。
    left = int(os.environ.get("LOWQ_ALIVE_RUN_MAX") or 30) - _ALIVE_SPENT[0]
    if left <= 0:
        rec["alive_probed"], rec["n_alive"] = 0, 0
        if not _ALIVE_SPENT[1:]:
            _ALIVE_SPENT.append(1)
            print("  可下载性: 本轮到额（LOWQ_ALIVE_RUN_MAX）→ 后续只按元数据判，不记死链")
        return 0, 0
    if cap <= 0:
        cap = left
    cap = min(cap, left)
    for c in ups[:cap]:
        r = (probe_fn or SA.probe)(c.get("source"), c.get("id"), timeout=ALIVE_TIMEOUT)
        c["alive"] = r.get("ok")
        c["alive_status"] = r.get("status")
        c["alive_why"] = r.get("why") or ""
        probed += 1
        if r.get("ok") is True:
            break                      # 施工也是拿最高码率的活件：够了
    _ALIVE_SPENT[0] += probed
    rec["alive_probed"] = probed
    rec["n_alive"] = sum(1 for c in ups if c.get("alive") is True)
    # 升级候选总数：只有「全部探过且全死」才算 dead_links —— cap 截断时剩下的
    # 还是未知，不能写成死胡同（否则第一次探 3 个就替整集下了结论）。
    rec["n_upg"] = len(ups)
    return probed, rec["n_alive"]


INV_DEFAULT = "/opt/embytg/pipeline/state/fake4k_probe.json"
# E496 DoD③：库存是「源侧事实」的缓存，不是永久真理 —— 7 天后必须重探。
# 没有这条 TTL，745 集的批量会把一轮探测结果当成永久结论：源站后来补了真 4K
# 也永远看不见；反过来，每晚重探同一批死胡同又白烧源站请求（电影侧
# lowq_reject 已经踩过这个坑，口径一致：7 天）。
INV_TTL_DAYS = float(os.environ.get("LOWQ_PROBE_TTL_DAYS") or 7)
# dead_links 是**直链健康度**，不是元数据事实：24h 后重探（源站修好了要能看见），
# 不与 7 天的元数据 TTL 共用（E544）。
DL_TTL_DAYS = float(os.environ.get("LOWQ_DL_TTL_DAYS") or 1)
REJECT_VERDICTS = ("no_candidate", "downgrade_only", "below_floor", "not_better",
                   "dead_links")


def _stats_of(rec):
    """从探测记录的 errs 里取 stats（resolve_candidates 填的源侧计数）。"""
    for tag, payload in rec.get("errs") or []:
        if tag == "stats":
            try:
                return json.loads(payload) or {}
            except (TypeError, ValueError):
                return {}
    return {}


def inventory_verdict(rec, j):
    """库存表用的判定：把「一个源都没答」与「源答了没有」分开。

    2026-12-12 实测（同一集连跑两次）：玫瑰丛生 S01E15 第一次 5 个源被问、
    拿到 lite 14.93Mbps；第二次 src_guard 节流只剩 2 个可用源、且两个都
    `catalog_skip` → stats `listed=0` —— 旧代码照样写 `no_candidate`，
    等于把「没问」记成「没有」，7 天 TTL 内 --plan 会把有药的集当死胡同跳过。
    判据：`no_candidate` 只有在**至少一个源真的列过集**（listed>0）时才算数；
    listed=0 一律 `unverified`（下次重探）。
    """
    v, best, up, rej, any_ = summarise(j.get("mbps") or 0, j.get("tier") or "",
                                       rec.get("cands") or [])
    st = _stats_of(rec)
    if v == "no_candidate" and st and int(st.get("listed") or 0) <= 0:
        v = "unverified"
    # E544：元数据有药 ≠ 直链能取到字节。alive_probed>0 才用实测覆盖结论：
    # 全死 → dead_links（1 天后重探）；有活的 → best 指向**活的**最高码率件。
    _probed = int(rec.get("alive_probed") or 0)
    if _probed > 0:
        alive = [c for c in (rec.get("cands") or []) if c.get("alive") is True]
        dead = [c for c in (rec.get("cands") or []) if c.get("alive") is False]
        if alive:
            best = max(alive, key=lambda c: c.get("mbps") or 0)
        elif v == "medicine" and dead and len(dead) == _probed \
                and _probed >= int(rec.get("n_upg") or _probed):
            # 全部升级候选都探过、全都取不到字节 → 才是死链（1 天后重探）。
            # 有未知（no_token/429/5xx）或 cap 截断 → 保持 medicine，让批量去试。
            v = "dead_links"
            best = None
    return v, best, up, rej, any_


def inv_path():
    return os.environ.get("LOWQ_PROBE_INV") or INV_DEFAULT


def load_inv(path=None):
    """读库存表；坏文件/不存在都返回 {}（探测侧不能因为缓存坏了就停）。"""
    p = path or inv_path()
    try:
        d = json.load(open(p, encoding="utf-8"))
        return d if isinstance(d, dict) else {}
    except Exception:                                          # noqa: BLE001
        return {}


def inv_due(rel, inv, now=None, ttl_days=None):
    """库存里这条还要不要探 → (due, why)。why ∈ missing / stale / fresh:<verdict>。

    TTL 以**探测时刻 ts** 计，不以 rejudge 时刻计：重判只换判据，不刷新源侧事实。
    """
    now = time.time() if now is None else float(now)
    ttl = float(ttl_days if ttl_days is not None else INV_TTL_DAYS) * 86400.0
    v = (inv or {}).get(rel)
    if not isinstance(v, dict):
        return True, "missing"
    ts = float(v.get("ts") or 0)
    vd = v.get("verdict") or ("medicine" if v.get("medicine") else "unknown")
    # dead_links 只说明直链此刻坏了：按 1 天 TTL 重探，不跟着元数据的 7 天走。
    if vd == "dead_links":
        ttl = min(ttl, float(DL_TTL_DAYS) * 86400.0)
    if ts <= 0 or now - ts >= ttl:
        return True, "stale"
    return False, "fresh:%s" % vd


def inv_lists(inv, now=None, ttl_days=None):
    """库存 → 三份**互斥**名单，供批量车道直接消费（判据只认 verdict，不认 bool(best)）。

    candidates：verdict=medicine 且档位已验 —— 唯一可以拿去换片的名单；
    deadends  ：verdict 属确定性拒绝 —— TTL 内不再探测、也不进候选；
    unverified：unknown / tier_unverified —— 既不能当药也不能当死胡同，先重探。
    过期行哪份都不进（due 里列出）。
    """
    now = time.time() if now is None else float(now)
    out = {"candidates": [], "deadends": [], "unverified": [], "due": []}
    for rel, v in (inv or {}).items():
        if not isinstance(v, dict):
            out["due"].append((rel, "missing"))
            continue
        due, why = inv_due(rel, inv, now, ttl_days)
        if due:
            out["due"].append((rel, why))
            continue
        vd = v.get("verdict") or ""
        # cur_unverified：现值码率拿不到 → 1.3× 那条判据没生效，结论同样「别信」
        _doubt = bool(v.get("tier_unverified") or v.get("cur_unverified"))
        if vd == "medicine" and not _doubt:
            out["candidates"].append(rel)
        elif vd in REJECT_VERDICTS and not _doubt:
            out["deadends"].append(rel)
        else:
            out["unverified"].append(rel)
    for k in ("candidates", "deadends", "unverified"):
        out[k].sort()
    out["due"].sort()
    return out


def select_due(low, inv, n, now=None, ttl_days=None):
    """按 mbps 升序的待探清单 → 只留**库存不新鲜**的前 n 条（跳过有账的）。

    返回 (jobs, skipped)。skipped 只用于一行日志：跳过的每一条都零源站请求。
    """
    jobs = []
    skipped = {"fresh_medicine": 0, "fresh_deadend": 0}
    for x in low or []:
        rel = x.get("rel") or ""
        due, why = inv_due(rel, inv, now, ttl_days)
        if not due:
            skipped["fresh_medicine" if why.endswith("medicine") else "fresh_deadend"] += 1
            continue
        jobs.append(x)
        if n and len(jobs) >= n:
            break
    return jobs, skipped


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
    ap.add_argument("--rejudge", action="store_true",
                    help="只按库存表里已存的 best 重判「有药/没药」（零源站请求），修正旧口径留下的错判")
    ap.add_argument("--plan", action="store_true",
                    help="零请求：按库存表+TTL 列出「候选/死胡同/不可信/该重探」四份名单")
    ap.add_argument("--plan-json", action="store_true", help="--plan 的机器可读输出")
    ap.add_argument("--ignore-inventory", action="store_true",
                    help="--top 不跳过库存内新鲜的条目（名单丢了/源站大更新时用）")
    ap.add_argument("--ttl-days", type=float, default=0.0,
                    help="库存新鲜期（默认 LOWQ_PROBE_TTL_DAYS=7 天）")
    a = ap.parse_args()

    if a.plan:
        # E496 DoD①/③：批量车道要的两份名单（候选 / 死胡同）和「谁该重探」，
        # 必须从**同一份判据**长出来，不能各自再写一遍 bool(best)。
        inv = load_inv()
        L = inv_lists(inv, ttl_days=a.ttl_days or None)
        low = []
        try:
            low = json.load(open(LOW, encoding="utf-8"))
        except Exception:                                      # noqa: BLE001
            pass
        known = len(inv)
        need = [x.get("rel") or "" for x in low if inv_due(x.get("rel") or "", inv, ttl_days=a.ttl_days or None)[0]]
        if a.plan_json:
            print(json.dumps({"inv": known, "ttl_days": a.ttl_days or INV_TTL_DAYS,
                              "candidates": L["candidates"], "deadends": L["deadends"],
                              "unverified": L["unverified"],
                              "due": [r for r, _ in L["due"]],
                              "lowq_total": len(low), "lowq_due": need},
                             ensure_ascii=False, indent=1))
        else:
            print("库存 %d 条 / TTL %.0f 天 / .lowq_library %d 条"
                  % (known, a.ttl_days or INV_TTL_DAYS, len(low)))
            _dl = sum(1 for r in L["deadends"] if ((inv.get(r) or {}).get("verdict") == "dead_links"))
            print("候选 medicine(档已验) %d / 死胡同 %d（其中直链全死 %d）/ 不可信 %d / 该重探 %d"
                  % (len(L["candidates"]), len(L["deadends"]), _dl,
                     len(L["unverified"]), len(L["due"])))
            for tag, key in (("候选", "candidates"), ("死胡同", "deadends")):
                for rel in L[key][:10]:
                    print("  %s %s" % (tag, rel))
            print("  .lowq_library 里库存不新鲜/未探的 %d 条" % len(need))
        return

    if a.rejudge:
        # E496：旧口径（best 只按码率挑 + medicine=bool(best)）在库存表里留下了错判。
        # 这里不发任何源站请求，只用已存的 best 重跑新判据，把 medicine/verdict/cur_tier 补齐。
        INV = os.environ.get("LOWQ_PROBE_INV") or \
            "/opt/embytg/pipeline/state/fake4k_probe.json"
        inv = json.load(open(INV, encoding="utf-8")) if os.path.exists(INV) else {}
        flip = 0
        for rel, v in list(inv.items()):
            t = cur_tier_of(rel)
            # E496：库存里 cur_mbps=0 的行让 1.3× 判据静默失效；这里用本地事实补，
            # 补不到就打 cur_unverified（名单侧不再当候选）。
            cur, csrc = cur_mbps_best(rel, v.get("cur_mbps") or 0)
            cands = v.get("cands")
            if isinstance(cands, list) and cands:
                # 有完整候选明细：与探测路径**同一个** summarise，重判可反复跑（幂等）
                verdict, keep, up, rej, any_ = summarise(cur, t, cands)
            else:
                # 旧行没有候选明细：拿 best（升级件）/best_any（最高码率件）重判一次。
                # 这条退路只会把行判到「不是药」那一侧，绝不会凭空造出 medicine。
                probe_c = v.get("best") or v.get("best_any")
                n = int(v.get("n_cands") or 0)
                if probe_c:
                    ok, why = judge(cur, t, probe_c)
                    verdict = "medicine" if ok else ("downgrade_only" if why == "downgrade" else why)
                    keep = probe_c if ok else None
                    up = 1 if ok else 0
                    rej = {} if ok else {why: 1}
                    any_ = v.get("best_any") or probe_c
                else:
                    verdict, keep, up, rej, any_ = ("no_candidate" if not n else "unknown"), None, 0, {}, None
            if bool(v.get("medicine")) != bool(keep):
                flip += 1
            v.update({"cur_tier": t, "cur_mbps": cur, "cur_src": csrc,
                      "medicine": bool(keep), "best": keep,
                      "best_any": any_ or v.get("best_any"),
                      "n_upgrade": up, "reject": rej,
                      "verdict": verdict, "tier_unverified": not bool(t),
                      "cur_unverified": not bool(cur),
                      "rejudged_ts": int(time.time())})
            inv[rel] = v
        tmp = "%s.%d.tmp" % (INV, os.getpid())   # E547：并发探针不许共写同一个 tmp
        with open(tmp, "w", encoding="utf-8") as fh:
            json.dump(inv, fh, ensure_ascii=False, indent=0)
        os.replace(tmp, INV)
        print("重判 %d 条，medicine 翻转 %d 条 → %s" % (len(inv), flip, INV))
        for rel, v in sorted(inv.items()):
            print("  %-6s %-18s %s" % (v.get("medicine"), v.get("verdict"),
                                       rel.split("/")[-1][:60]))
        return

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
                     "mbps": cur, "rel": a.rel,
                     # E496：现值档位与现值码率同源，判「药」要它
                     "tier": cur_tier_of(a.rel)})
    elif a.series and a.ep:
        jobs.append({"series": a.series, "season": a.season, "ep": a.ep,
                     "tmdb": 0, "mbps": a.cur_mbps, "tier": ""})
    elif a.top:
        low = json.load(open(LOW, encoding="utf-8"))
        low.sort(key=lambda x: float(x.get("mbps") or 0))
        # E496 DoD③：库存里 7 天内已判过的条目不再重探 —— 否则每晚把同一批死胡同
        # 重探一遍（电影侧 lowq_replace_batch 的同族问题，口径同为 7 天）。
        _inv = {} if a.ignore_inventory else load_inv()
        _sel, _skipped = select_due(low, _inv, a.top, ttl_days=a.ttl_days or None)
        if _skipped["fresh_medicine"] or _skipped["fresh_deadend"]:
            print("跳过 %d 条库存新鲜（无药 %d / 有药 %d，TTL %.0f 天内不重探；--ignore-inventory 可强制）"
                  % (sum(_skipped.values()), _skipped["fresh_deadend"],
                     _skipped["fresh_medicine"], a.ttl_days or INV_TTL_DAYS))
        for x in _sel:
            # E389：清单现在带 season（多季剧原先一律按 S01 探，S04 的集永远探错季）
            jobs.append({"series": x["series"], "season": int(x.get("season") or 1), "ep": int(x["ep"]),
                         "tmdb": 0, "mbps": float(x.get("mbps") or 0),
                         "rel": x.get("rel"),
                         "tier": cur_tier_of(x.get("rel") or "")})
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
            # 2026-12-12：批量车道要 `--src-id`，而候选里从来没有 id —— 库存里「有药」
            # 也施工不了（swap_batch 因此只能现场重探）。把源站 item id 一起记下来。
            _eid = str((c.get("episode") or {}).get("Id") or c.get("id") or "")
            item = {"source": _src, "label": q.get("label"), "id": _eid,
                    "w": q.get("width"), "h": q.get("height"),
                    "size_gb": round(int(c["size"]) / 1e9, 2),
                    # 源站列集常不带时长（lite 只给 bitrate）→ 退到 quality.runtime
                    "dur_s": round(float((c.get("episode") or {}).get("duration")
                                         or q.get("runtime") or 0), 1),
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
        # E544：先给升级候选补可下载性（≤3 个请求/集，第一个活的就停），
        # 再判「有药/没药」——「元数据有」和「现在下得动」是两件事。
        _ap, _alive = annotate_alive(rec, j.get("mbps") or 0, j.get("tier") or "")
        if _ap:
            print("  可下载性: 探 %d 个候选 → 活 %d 个%s"
                  % (_ap, _alive, "" if _alive else "（全死 → 记 24h 死链，1 天后重探）"))
        # E496：把「有药/没药」当场判出来，别让人从码率表里自己猜档位。
        _v, _best, _up, _rej, _any = summarise(j.get("mbps") or 0,
                                               j.get("tier") or "", rec["cands"])
        print("  判据: %s  cur_tier=%s  n_cands=%d  n_upgrade=%d%s"
              % (_v, j.get("tier") or "?", len(rec["cands"]), _up,
                 ("  拒绝=" + json.dumps(_rej, ensure_ascii=False)) if _rej else ""))
        # 库存判定与上面这行可能不同（listed=0 = 这轮没问成）。必须打出来，
        # 否则「这轮没问成」在控制台看起来和「源侧真没有」一模一样（观测不到）。
        _inv_v = inventory_verdict(rec, j)[0]
        if _inv_v != _v:
            print("  库存判定: %s（%s）" % (_inv_v, "listed=0：这轮没问成，不算死胡同"))
        rec["verdict"] = _inv_v
        rec["n_upgrade"] = _up
        rec["reject"] = _rej
        out.append(rec)
    p = os.environ.get("LOWQ_PROBE_OUT") or "/opt/embytg/pipeline/logs/lowq_probe.json"
    _now = int(__import__("time").time())
    try:
        os.makedirs(os.path.dirname(p), exist_ok=True)
        # 2026-12-13（E547）：原子写。原先直接 open(p,"w") 先截断再写 1–2 MB，
        # 并发读者（swap_batch）在窗口里读到半截 JSON，靠 ValueError 兜成
        # 「探源失败」，或者在更早的窗口读到**上一个进程**的内容（串台）。
        tmp = "%s.%d.tmp" % (p, os.getpid())
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump({"ts": _now, "ratio": RATIO, "probes": out},
                      f, ensure_ascii=False, indent=1)
        os.replace(tmp, p)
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
            # E496：库存表的 medicine 必须是「真升级」，不是「有候选」。
            # 旧口径 bool(best) + 按码率挑 best 会把 1080p 当 2160p 的药（见 judge）。
            # 判据走 inventory_verdict：一个源都没答的运行不许写成死胡同。
            _v, best, _up, _rej, _any = inventory_verdict(rec, j)
            # E544：旧的 dead_links / dead_why 必须保留 —— 这一行每次重探都会整体重写，
            # 不继承就等于把 swap_batch 记下的死链记忆清空（同一条会一直被撞）。
            _prev = inv.get(rel)
            _old = _prev if isinstance(_prev, dict) else {}
            _dead = dict(_old.get("dead_links") or {})
            for c in rec.get("cands") or []:
                if c.get("alive") is False and c.get("id"):
                    _dead["%s|%s" % (c.get("source"), c.get("id"))] = _now
            inv[rel] = {"ts": _now, "cur_mbps": j.get("mbps"),
                        "cur_src": "stored" if j.get("mbps") else "none",
                        "cur_tier": j.get("tier") or "",
                        "medicine": bool(best), "best": best, "best_any": _any,
                        "n_cands": len(rec.get("cands") or []),
                        # 候选明细一起存：--rejudge 必须能**幂等**重跑（只留 best 的话
                        # 第一次重判把 best 清成 None，第二次就退化成 unknown）
                        "cands": rec.get("cands") or [],
                        "n_upgrade": _up, "reject": _rej,
                        # 档位判不出来的（--series 模式无 rel、台账也无宽高）不许当批量依据
                        "tier_unverified": not bool(j.get("tier")),
                        "cur_unverified": not bool(j.get("mbps")),
                        # verdict 直接当死胡同名单的依据：no_candidate / downgrade_only /
                        # below_floor / not_better 都不该再被逐日重探（7 天 TTL 到期再看）。
                        "verdict": _v,
                        # E544：可下载性实测（三态；None=没问成，不记死链）
                        "alive_probed": int(rec.get("alive_probed") or 0),
                        "n_alive": int(rec.get("n_alive") or 0),
                        "n_upg": int(rec.get("n_upg") or 0),
                        "best_alive": best if (rec.get("alive_probed") or 0) else None,
                        "dead_links": _dead,
                        "dead_why": _old.get("dead_why") or "",
                        # 观测到的源侧证据：listed=0 = 这轮没问成，不是「没有」
                        "no_answer": _v == "unverified" and not (rec.get("cands") or [])}
        tmp = "%s.%d.tmp" % (INV, os.getpid())   # E547：并发探针不许共写同一个 tmp
        json.dump(inv, open(tmp, "w", encoding="utf-8"), ensure_ascii=False, indent=0)
        os.replace(tmp, INV)
        print("库存表已更新 %s（%d 条）" % (INV, len(inv)))
    except Exception as e:                                      # noqa: BLE001
        print("写库存表失败: %s" % e, file=sys.stderr)


if __name__ == "__main__":
    main()
