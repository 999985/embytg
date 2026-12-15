#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""nfo_name_to_emby.py —— 按 E007 的「NFO 是唯一真源 + 直写」把 Episode 的 Name 写成 NFO 里的 <title>

为什么需要它（文档依据）：
  - PROJECT.md §一：刮削是 `nfo_gen.py` 直接生成 NFO 写进 TG 挂载，**不靠 Emby 刮**；
    Emby 扫描只是本地文件 IO。所以「Emby 里 Name 不对」不是刮削没跑，而是 NFO 没被读。
  - ERRORS E007：**别再指望 Refresh Metadata 重读本地 NFO**（本环境 provider 阶段不跑），
    要按 Luke 的做法 `GET /Users/{uid}/Items/{id}` 取完整对象 → 覆盖字段 → `POST /Items/{id}` → 复核。

与已有脚本的分工：
  - `nfo_to_emby.py`  → Overview / Genres（Series/Movie 级）
  - `todb_meta.py`    → Name/Overview/PremiereDate（走 TODB 在线查询，慢、且季错位时查不到）
  - 本脚本            → Episode **Name**，直接读磁盘 NFO，规模无关、不联网、不依赖季结构

用法：
  cd /opt/embytg/pipeline
  python3 nfo_name_to_emby.py --scan                 # 只统计差异
  python3 nfo_name_to_emby.py --apply --workers 8
  python3 nfo_name_to_emby.py --apply --lib 综艺
"""
import argparse
import json
import os
import re
import sys
import threading
import time
import urllib.parse
import urllib.request
from concurrent.futures import ThreadPoolExecutor

c = json.load(open("/opt/embytg/config.json"))
T = c["emby_token"]
B = c.get("emby_url", "http://127.0.0.1:8096").rstrip("/")
HOST = "/opt/embytg/mnt/embytg"
CTR = "/mnt/embytg"
TITLE_RE = re.compile(r"<title>(.*?)</title>", re.S)
# 2026-12-15（E645）：定向模式每 10 分钟跑一次，2601 集里 99.9% 是 same，
# 但每轮都要把 2601 个 NFO 从 rclone 挂载读一遍（实测 200 个 0.96s → 12s/轮；
# 20 万集时更离谱）。NFO 在 rclone 上 stat 只要 0.05ms（读的 1/100），
# 所以缓存「(集 Id → Emby Name, NFO mtime_ns, NFO size)」：三者都没变
# 就直接判 same，不读文件；Name 变了 / NFO 改了 / 新集 → 照常读盘判定。
SEEN_FILE = os.path.join(os.path.dirname(os.path.abspath(__file__)),
                         "cache", "name_repair_seen.json")
_SEEN = {}
PLOT_RE = re.compile(r"<plot>(.*?)</plot>", re.S)


def api(path, method="GET", body=None, timeout=120):
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(B + path, data=data, method=method,
                                 headers={"X-Emby-Token": T, "Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            raw = r.read().decode("utf-8", "ignore")
            return r.status, (json.loads(raw) if raw.strip().startswith(("{", "[")) else raw)
    except Exception as e:
        return 0, str(e)[:120]


def admin_uid():
    _, us = api("/Users")
    for u in us if isinstance(us, list) else []:
        if (u.get("Policy") or {}).get("IsAdministrator") or u.get("Name") == "admin":
            return u.get("Id")
    return (us or [{}])[0].get("Id")


def libs():
    _, d = api("/Library/MediaFolders")
    return [x for x in (d.get("Items") or []) if x.get("CollectionType") == "tvshows"]


def episodes(lib_id):
    out, start = [], 0
    while True:
        q = urllib.parse.urlencode({"ParentId": lib_id, "Recursive": "true", "IncludeItemTypes": "Episode",
                                    "Fields": "Name,Path", "Limit": 500, "StartIndex": start})
        _, d = api("/Items?" + q)
        it = d.get("Items") or []
        out += it
        if len(out) >= (d.get("TotalRecordCount") or 0) or not it:
            return out
        start += len(it)


def episodes_of_series(series_id):
    """一部剧的全部集（`/Shows/{id}/Episodes` 一次拿完，不翻全库）。"""
    q = urllib.parse.urlencode({"Fields": "Name,Path"})
    _, d = api("/Shows/%s/Episodes?%s" % (series_id, q))
    return (d.get("Items") or []) if isinstance(d, dict) else []


def series_with_path(lib_id):
    """一个剧库里的全部 Series（带 Path），翻页取全。"""
    out, start = [], 0
    while True:
        q = urllib.parse.urlencode({"ParentId": lib_id, "Recursive": "true",
                                    "IncludeItemTypes": "Series", "Fields": "Path",
                                    "Limit": 500, "StartIndex": start})
        _, d = api("/Items?" + q)
        it = (d.get("Items") or []) if isinstance(d, dict) else []
        out += it
        if len(out) >= (d.get("TotalRecordCount") or 0) or not it:
            return out
        start += len(it)


def episodes_in_dirs(lib_id, filters):
    """定向模式：只查落在 filters 剧目录下的剧的集。

    2026-12-15（E645）：原来不管有没有 filters 都把整个剧库的集翻页拉一遍
    （24h 定向集 2601，全库 24338 集 / 49 页 / 9.5s，每 10 分钟跑一次）。
    改法：先按 Path 匹配出目标剧（Series 数远小于集数），再按剧取集
    （`/Shows/{id}/Episodes` 一次一部）。耗时只与「近 N 小时落盘的剧数」相关，
    与库容无关（20 万集时仍是 ~123 次小查询）。
    """
    fl = [f.rstrip("/") for f in filters]
    out = []
    for s in series_with_path(lib_id):
        sp = (s.get("Path") or "").rstrip("/")
        if not sp:
            continue
        if any(sp == f or sp.startswith(f + "/") for f in fl):
            out += episodes_of_series(s["Id"])
    return out


def nfo_title(path):
    host = path.replace(CTR, HOST)
    nfo = os.path.splitext(host)[0] + ".nfo"
    if not os.path.exists(nfo):
        return None, "no_nfo"
    try:
        with open(nfo, encoding="utf-8", errors="ignore") as f:
            s = f.read()
    except OSError:
        return None, "nfo_unreadable"
    m = TITLE_RE.search(s)
    if not m or not m.group(1).strip():
        return None, "no_title"
    # NFO 是 XML：`&quot;` / `&amp;` 必须还原，否则会把原始实体写进 Emby Name。
    # 2026-11-30 实测 5 条 Episode Name 里带 &quot;/&amp;（周检「Name==NFO」才发现）。
    import html as _html
    return _html.unescape(m.group(1)).strip(), "ok"


def nfo_plot(path):
    """<plot> 原文（NFO 是唯一真源；没有就返回空串）。"""
    host = path.replace(CTR, HOST)
    nfo = os.path.splitext(host)[0] + ".nfo"
    try:
        with open(nfo, encoding="utf-8", errors="ignore") as f:
            s = f.read()
    except OSError:
        return ""
    m = PLOT_RE.search(s)
    if not m or not m.group(1).strip():
        return ""
    import html as _html
    return _html.unescape(m.group(1)).strip()


def _nfo_stat(path):
    nfo = os.path.splitext(path.replace(CTR, HOST))[0] + ".nfo"
    try:
        st = os.stat(nfo)
        return st.st_mtime_ns, st.st_size
    except OSError:
        return None


def fix_one(uid, e, apply, with_overview=False):
    cur = (e.get("Name") or "").strip()
    sig = _nfo_stat(e.get("Path") or "")
    if sig and not with_overview:
        hit = _SEEN.get(e.get("Id") or "")
        if hit and hit[0] == cur and hit[1] == sig[0] and hit[2] == sig[1]:
            return "same"
    want, why = nfo_title(e.get("Path") or "")
    if want and sig and not with_overview:
        _SEEN[e.get("Id") or ""] = [cur, sig[0], sig[1]]
    if not want:
        return why
    plot = nfo_plot(e.get("Path") or "") if with_overview else ""
    if cur == want and not plot:
        return "same"
    if not apply:
        return "dry"
    st, full = api("/Users/%s/Items/%s" % (uid, e["Id"]))
    if st != 200 or not isinstance(full, dict):
        return "get_fail:%s" % st
    changed = False
    if cur != want:
        full["Name"] = want
        changed = True
    # 2026-12-09：电影→剧转库时条目先被 TargetedScan 建出来、NFO 后写，
    # Name/Overview 都停在文件名口径。Name 由本脚本负责，Overview 用 --with-overview
    # 才写（默认不动，避免批量把全库 Overview 按 NFO 重写一遍）。
    if plot and (full.get("Overview") or "").strip() != plot:
        full["Overview"] = plot
        changed = True
    if not changed:
        return "same"
    st2, _ = api("/Items/%s" % e["Id"], "POST", full, timeout=180)
    if st2 not in (200, 204):
        return "post_fail:%s" % st2
    sig2 = _nfo_stat(e.get("Path") or "")
    if sig2 and not with_overview:
        _SEEN[e.get("Id") or ""] = [want, sig2[0], sig2[1]]
    return "ok"


def run(apply=False, lib=None, workers=8, series_dirs=None, with_overview=False):
    global _SEEN
    try:
        with open(SEEN_FILE, encoding="utf-8") as fh:
            _SEEN = json.load(fh)
        if not isinstance(_SEEN, dict):
            _SEEN = {}
    except Exception:                                        # noqa: BLE001
        _SEEN = {}
    uid = admin_uid()
    print("admin uid=%s" % uid, flush=True)
    stats, lock = {}, threading.Lock()
    _SEEN_IDS = set()
    t0 = time.time()
    filters = [x.rstrip("/") for x in (series_dirs or []) if x]
    # 宿主路径（/opt/embytg/mnt/embytg/...）与容器路径（/mnt/embytg/...）都收：
    # Emby 的 Item.Path 是容器路径，传宿主路径会静默匹配 0 条（2026-11-24 踩过一次，
    # 看着「定向集=0」以为没缺口，实际是根本没查）。
    filters = [f.replace(HOST, CTR, 1) if f.startswith(HOST) else f for f in filters]
    _matched = 0
    for L in libs():
        name = L.get("Name")
        if lib and name != lib:
            continue
        if filters:
            eps = episodes_in_dirs(L["Id"], filters)
            _matched += len(eps)
            print("== %-8s 定向集=%d（过滤 %d 剧目录）" % (
                name, len(eps), len(filters)), flush=True)
        else:
            eps = episodes(L["Id"])
        if not eps:
            continue
        with ThreadPoolExecutor(max_workers=workers) as ex:
            res = list(ex.map(lambda e: fix_one(uid, e, apply, with_overview), eps))
        _SEEN_IDS.update(e.get("Id") or "" for e in eps)
        with lock:
            for r in res:
                stats[r] = stats.get(r, 0) + 1
        print("== %-8s 集=%-5d 累计=%s  %.0fs" % (name, len(eps), stats, time.time() - t0), flush=True)
    if _SEEN:
        try:
            keep = {k: v for k, v in _SEEN.items() if k in _SEEN_IDS}
            os.makedirs(os.path.dirname(SEEN_FILE), exist_ok=True)
            tmp = "%s.tmp.%d" % (SEEN_FILE, os.getpid())
            with open(tmp, "w", encoding="utf-8") as fh:
                json.dump(keep, fh)
            os.replace(tmp, SEEN_FILE)
        except Exception:                                    # noqa: BLE001
            pass
    if filters and _matched == 0:
        print("! 过滤目录一条都没匹配上（Emby Item.Path 是容器路径 %s/...）：%s"
              % (CTR, filters), file=sys.stderr)
    print("\n结果: %s  耗时 %.0fs" % (stats, time.time() - t0), flush=True)


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--scan", action="store_true")
    ap.add_argument("--apply", action="store_true")
    ap.add_argument("--lib")
    ap.add_argument("--series-dir", action="append", default=[],
                    help="只处理路径包含该目录的集（可重复，post_ingest 定向收尾用）")
    ap.add_argument("--workers", type=int, default=8)
    ap.add_argument("--with-overview", action="store_true",
                    help="同时按 NFO 的 <plot> 写 Episode Overview（默认不动，避免全库重写）")
    a = ap.parse_args()
    run(apply=a.apply, lib=a.lib, workers=a.workers, series_dirs=a.series_dir,
        with_overview=a.with_overview)
