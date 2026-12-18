#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""webapp.py —— 片库管理控制台。

路由：
  /                      → 唯一管理后台入口
  /coverage              → 库覆盖看板（缺集/队列未入库）
  /api/list?tab=&q=&page= → 卡片数据（tab: all/tv/movie/tmdb/todb/deleted/media）
  /api/fav               → POST {tmdb,kind} 收藏（落 cat_fav）
  /api/sync               → 触发一次 TMDB 目录同步（后台，60s 冷却）

token：?t=xxx 或 cookie cvg_token（首次带 t 就种 cookie，方便点链接不乱跳）。
"""
import http.server
import json
import os
import re
import socketserver
import sqlite3
import subprocess
import sys
import threading
import time
import urllib.parse

_PIPE = os.path.dirname(os.path.abspath(__file__))
if _PIPE not in sys.path:
    sys.path.insert(0, _PIPE)
from pathlib import Path
import catalog_v2
import catalog_controls
import catalog_admin
import catalog_tasks
import catalog_repairs
import catalog_infra
import catalog_health
import catalog_control_tower
import catalog_todb_library
import catalog_library
import quality_gate as QG       # noqa: E402  E592：兜底线唯一真源

PORT = 8899
ROOT = "/opt/embytg/www"
PIPE = "/opt/embytg/pipeline"
DB = os.path.join(PIPE, "tg.db")
TOKEN_FILE = "/opt/embytg/config/coverage_token.txt"
# 2026-12-09（用户）：进片库要密码 5261，30 天不活动自动失效。
PASS_CODE = os.environ.get("CVG_PASS") or "5261"
SECRET_FILE = "/opt/embytg/config/.catalog_secret"
AUTH_COOKIE = "cvg_auth"
AUTH_MAX_AGE = 30 * 86400          # 30 天滑动窗口：每次访问都续期


def _secret():
    try:
        return Path(SECRET_FILE).read_text(encoding="utf-8").strip()
    except Exception:                                          # noqa: BLE001
        pass
    try:
        import secrets as _sec
        v = _sec.token_hex(32)
        os.makedirs(os.path.dirname(SECRET_FILE), exist_ok=True)
        with open(SECRET_FILE, "w", encoding="utf-8") as f:
            f.write(v)
        os.chmod(SECRET_FILE, 0o600)
        return v
    except Exception:                                          # noqa: BLE001
        return "cvg-fallback-secret"


def _auth_value():
    import hashlib
    return hashlib.sha256((_secret() + "|" + PASS_CODE).encode()).hexdigest()[:40]


def _cookie_auth(headers):
    ck = headers.get("Cookie") or ""
    m = re.search(r"(?:^|;\s*)" + AUTH_COOKIE + r"=([0-9a-f]{40})", ck)
    return bool(m) and m.group(1) == _auth_value()


LOGIN_HTML = """<!DOCTYPE html><html lang="zh-CN"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1"><title>片库 · 验证</title>
<style>body{margin:0;height:100vh;display:grid;place-items:center;background:#f5f6f8;
font:15px/1.5 -apple-system,"PingFang SC","Microsoft YaHei",sans-serif;color:#2a2f36}
.box{background:#fff;border:1px solid #e6e8eb;border-radius:14px;padding:30px 28px;width:min(92vw,340px);
box-shadow:0 10px 30px rgba(20,30,50,.07)}h1{font-size:17px;margin:0 0 4px}
p{color:#7a8089;font-size:13px;margin:0 0 18px}input{width:100%;box-sizing:border-box;padding:11px 12px;
border:1px solid #dfe2e7;border-radius:9px;font-size:16px;letter-spacing:2px}
button{margin-top:14px;width:100%;padding:11px;border:0;border-radius:9px;background:#111;color:#fff;
font-size:15px;cursor:pointer}.err{color:#c0392b;font-size:13px;margin-top:10px}</style></head><body>
<form class="box" method="POST" action="/login"><h1>片库</h1><p>请输入访问密码</p>
<input name="p" type="password" inputmode="numeric" autofocus autocomplete="current-password" placeholder="密码">
<button type="submit">进入</button>__ERR__</form></body></html>"""

_sync_lock = threading.Lock()
_last_sync = [0.0]


def token():
    try:
        return Path(TOKEN_FILE).read_text(encoding="utf-8").strip()
    except OSError:
        return ""


_res_idx = {"ts": 0.0, "map": {}}


def resource_index(ttl=120):
    """tmdb → 资源数。电影按文件数，剧按集数。缓存 2 分钟。"""
    if time.time() - _res_idx["ts"] < ttl and _res_idx["map"]:
        return _res_idx["map"]
    m, ts = {}, {}
    try:
        con = sqlite3.connect("file:%s?mode=ro" % DB, uri=True, timeout=20)
        for rel, landed in con.execute("select rel, coalesce(landed_at,0) from resource_state"):
            g = re.search(r"\{tmdb=(\d+)\}", rel)
            if not g:
                continue
            key = (int(g.group(1)), "tv" if rel.startswith("TV/") else "movie")
            m[key] = m.get(key, 0) + 1
            if landed and landed > ts.get(key, 0):
                ts[key] = landed
        con.close()
    except Exception:                                          # noqa: BLE001
        pass
    _res_idx.update({"ts": time.time(), "map": m, "landed": ts})
    return m


def api_list(qs):
    tab = (qs.get("tab") or ["all"])[0]
    q = (qs.get("q") or [""])[0].strip()
    page = int((qs.get("page") or ["0"])[0])
    sort = (qs.get("sort") or ["hot"])[0]
    size = 60
    idx = resource_index()
    landed_map = _res_idx.get("landed") or {}
    con = sqlite3.connect("file:%s?mode=ro" % DB, uri=True, timeout=20)
    where, args = [], []
    if tab == "tv":
        where.append("kind='tv'")
    elif tab == "movie":
        where.append("kind='movie'")
    elif tab == "todb":
        where.append("source='todb'")
    elif tab in ("tmdb",):
        where.append("source='tmdb'")
    genre = (qs.get("genre") or [""])[0]
    year = (qs.get("year") or [""])[0]
    todb = (qs.get("todb") or [""])[0] in ("1","true","yes")
    if genre:
        where.append("genres like ?")
        args.append("%%%s%%" % genre)
    kindf = (qs.get("kind") or [""])[0]
    if kindf in ("movie", "tv"):
        where.append("kind=?")
        args.append(kindf)
    if year:
        where.append("substr(date,1,4)=?")
        args.append(year)
    if q:
        where.append("(title like ? or orig_title like ? or cast(tmdb_id as text)=?)")
        args += ["%%%s%%" % q, "%%%s%%" % q, q]
    if todb:
        where.append("todb_id is not null")
    w = (" where " + " and ".join(where)) if where else ""
    rows = con.execute("select tmdb_id,kind,title,date,poster,overview,source,"
                       "coalesce(vote,0),coalesce(seasons,0),coalesce(eps_total,0),coalesce(genres,''),"
                       "coalesce(runtime,0),coalesce(todb_id,0) from catalog" + w, args).fetchall()
    favs = {(r[0], r[1]) for r in con.execute("select tmdb_id,kind from cat_fav")}
    con.close()
    pool = []
    for tid, kind, title, date, poster, overview, src, vote, seasons, eps_total, genres, runtime, todb_id in rows:
        n = idx.get((tid, kind), 0)
        if tab == "media" and n == 0:
            continue
        if tab == "deleted" and n > 0:
            continue
        pool.append((tid, kind, title, date, poster, overview, src, n, vote, seasons, eps_total, genres, runtime, todb_id,
                     landed_map.get((tid, kind), 0)))
    if sort == "landed":
        pool.sort(key=lambda x: (-x[14], x[2] or ""))
    elif sort == "res":
        pool.sort(key=lambda x: (-x[7], x[2] or ""))
    elif sort == "new":
        pool.sort(key=lambda x: (x[3] or "", x[0]), reverse=True)
    elif sort == "old":
        pool.sort(key=lambda x: (x[3] or "", x[0]))
    elif sort == "vote":
        pool.sort(key=lambda x: (-x[8], x[2] or ""))
    else:
        pool.sort(key=lambda x: (-(x[7] > 0), x[2] or ""))
    total, have = len(pool), sum(1 for x in pool if x[7])
    items = []
    for tid, kind, title, date, poster, overview, src, n, vote, seasons, eps_total, genres, runtime, todb_id, landed_ts in pool[page * size:(page + 1) * size]:
        local = bool(poster and poster.startswith("local:"))
        items.append({"tmdb": tid, "kind": kind, "title": title, "date": date,
                      "poster": ("" if local else poster), "local": local, "have": n, "src": src,
                      "vote": round(vote, 1), "seasons": seasons, "eps_total": eps_total,
                      "genres": genres, "runtime": runtime,
                      "todb": bool(todb_id), "landed": int(landed_ts or 0), "fav": (tid, kind) in favs})
    return {"total": total, "have": have, "items": items, "page": page}


def api_meta():
    con = sqlite3.connect("file:%s?mode=ro" % DB, uri=True, timeout=20)
    rows = con.execute("select genres from catalog where genres is not null and genres!=''").fetchall()
    from collections import Counter
    cnt = Counter()
    for (g,) in rows:
        for x in (g or "").split(","):
            x = x.strip()
            if x:
                cnt[x] += 1
    years = [r[0] for r in con.execute(
        "select distinct substr(date,1,4) from catalog where date!='' order by 1 desc") if r[0]]
    tot = con.execute("select count(*) from catalog").fetchone()[0]
    con.close()
    return {"genres": cnt.most_common(24), "years": years, "total": tot}


def api_title(qs):
    work_id = int((qs.get("work") or ["0"])[0] or 0)
    if work_id:
        return catalog_library.detail(DB, work_id)
    todb_id = int((qs.get("todb") or ["0"])[0] or 0)
    work_id = int((qs.get("work") or ["0"])[0] or 0)
    if todb_id:
        return catalog_todb_library.detail(DB, todb_id)
    tid = int((qs.get("tmdb") or ["0"])[0])
    kind = (qs.get("kind") or ["movie"])[0]
    idx = resource_index()
    con = sqlite3.connect("file:%s?mode=ro" % DB, uri=True, timeout=20)
    r = con.execute("select title,date,poster,overview,genres,vote,runtime,seasons,eps_total,status,lang,tagline,"
                    "coalesce(backdrop,''),coalesce(todb_id,0) from catalog where tmdb_id=? and kind=?", (tid, kind)).fetchone()
    if not r:
        con.close()
        return {"ok": False}
    (title, date, poster, overview, genres, vote, runtime, seasons, eps_total,
     status, lang, tagline, backdrop, todb_id) = r
    eps = []
    hits = []
    like = "%%{tmdb=%d}%%" % tid
    for (rel, size, dur, w, h) in con.execute(
            "select rel,size,dur_sec,width,height from resource_state where rel like ?", (like,)):
        hits.append({"rel": rel, "gb": round(size / 1e9, 2),
                     "tier": QG.qual_from_dims(w, h),
                     "mbps": round((size * 8 / 1e6) / dur, 2) if dur else 0})
        m = re.search(r"S(\d+)E(\d+)", rel)
        if m:
            eps.append((int(m.group(1)), int(m.group(2))))
    fav = con.execute("select 1 from cat_fav where tmdb_id=? and kind=?", (tid, kind)).fetchone()
    new_rule = catalog_controls.snapshot('new')[0].get(str(tid))
    new_rules = {key.split(':',1)[1]:value for key,value in catalog_controls.snapshot('new')[0].items()
                 if key.startswith(f'{tid}:')}
    fill_rule = catalog_controls.snapshot('fill')[0].get(str(tid))
    # TODB is authoritative. Fall back to catalog_ep so season 0 specials
    # remain visible when only one metadata source has the row.
    episode_map = {}
    try:
        for s, e, n, a in con.execute(
                "select e.season_number,e.episode_number,e.title,e.date_air "
                "from todb_episode e join catalog c on c.todb_id=e.video_id "
                "where c.tmdb_id=? and c.kind='tv' and e.season_number>=0 "
                "and e.episode_number>0 order by e.season_number,e.episode_number",
                (tid,)):
            episode_map[(int(s), int(e))] = {"season": int(s), "ep": int(e),
                                              "name": n or "", "air_date": a or ""}
    except sqlite3.OperationalError:
        pass
    try:
        for s, e, n, a in con.execute(
                "select season,ep,name,air_date from catalog_ep where tmdb_id=? "
                "and season>=0 and ep>0 order by season,ep", (tid,)):
            episode_map.setdefault((int(s), int(e)),
                                   {"season": int(s), "ep": int(e),
                                    "name": n or "", "air_date": a or ""})
    except sqlite3.OperationalError:
        pass
    episodes = list(episode_map.values())[:1000]
    con.close()
    seasons_map = {}
    for s_, e_ in eps:
        seasons_map.setdefault(s_, []).append(e_)
    return {"ok": True, "tmdb": tid, "kind": kind, "title": title, "date": date,
            "poster": ("" if (poster or "").startswith("local:") else poster),
            "local": bool((poster or "").startswith("local:")),
            "overview": overview or "", "genres": genres or "", "vote": round(vote or 0, 1),
            "runtime": runtime or 0, "seasons": seasons or 0, "eps_total": eps_total or 0,
            "status": status or "", "have": idx.get((tid, kind), 0),
            "files": hits[:60], "season_map": {str(k): sorted(v) for k, v in seasons_map.items()},
            "episodes": episodes,
            "backdrop": backdrop or "", "todb": bool(todb_id), "todb_id": todb_id or 0,
            "fav": bool(fav), "new_rule": new_rule, "new_rules": new_rules, "fill_rule": fill_rule}


_COV = {"ts": 0, "data": None}


def coverage_data(ttl=120):
    """覆盖看板数据（与 coverage_page.py 同一套算法，进程内缓存 2 分钟）。"""
    if _COV["data"] and time.time() - _COV["ts"] < ttl:
        return _COV["data"]
    try:
        import coverage_page as CP
        rows = CP.load()
        movies, series = CP.build(rows)
        names = [s["show"] for s in series]
        qmiss = CP.queue_missing(movies, names)
    except Exception as e:                                     # noqa: BLE001
        return {"err": str(e)[:120]}
    low = sum(1 for m in movies if m["low"])
    tiers = {}
    for m in movies:
        tiers[m["tier"]] = tiers.get(m["tier"], 0) + 1
    longrun = sum(1 for x in series if x.get("longrun"))
    data = {"movies": movies, "series": series, "qmiss": qmiss,
            "summary": {"movies": len(movies), "series": len(series),
                        "gap": sum(1 for s in series if s["gaps"]), "low": low,
                        "queue": sum(len(v) for v in qmiss.values()),
                        "longrun": longrun,
                        "t2160": tiers.get("2160p", 0), "t1080": tiers.get("1080p", 0)}}
    _COV.update({"ts": time.time(), "data": data})
    return data


def api_idcheck(qs):
    """认片核验数据（idcheck_page.py 生成时落盘，避免每次拉 TMDB）。"""
    fp = os.path.join(ROOT, "idcheck.json")
    try:
        d = json.load(open(fp, encoding="utf-8"))
    except Exception as e:                                      # noqa: BLE001
        return {"err": "核验数据未生成，请先跑 idcheck_page.py: %s" % str(e)[:80]}
    q = (qs.get("q") or [""])[0].strip().lower()
    items = d.get("items") or []
    if q:
        items = [x for x in items if q in (x.get("title") or "").lower()
                 or q in str(x.get("year", "")) or q in (x.get("rel") or "").lower()]
    return {"gen": d.get("gen"), "items": items, "total": len(items)}


def api_coverage(qs):
    d = coverage_data()
    if d.get("err"):
        return {"ok": False, "why": d["err"]}
    view = (qs.get("view") or ["movie"])[0]
    page = int((qs.get("page") or ["0"])[0] or 0)
    size = int((qs.get("size") or ["50"])[0] or 50)
    q = (qs.get("q") or [""])[0].strip().lower()
    if view == "movie":
        cols = ["片名", "TMDB", "画质", "码率", "大小"]
        rows = [[m["name"], m["tmdb"], m["tier"], "%.1f Mbps" % m["mbps"], "%.2f GB" % m["gb"]]
                for m in d["movies"]]
    elif view == "series":
        cols = ["剧名", "TMDB", "季", "已有集", "最大集号", "缺口"]
        rows = [[s["show"], s["tmdb"], s["season"], s["have"], s["max"],
                 ("缺 %d" % len(s["gaps"])) if s["gaps"] else "齐"]
                for s in d["series"]]
    elif view == "low":
        cols = ["片名", "TMDB", "画质", "码率", "兜底线", "差距"]
        rows = []
        for m in d["movies"]:
            if not m["low"]:
                continue
            floor = QG.STOCK_MIN_MBPS.get(m["tier"], QG.STOCK_MIN_MBPS["720p"])
            rows.append([m["name"], m["tmdb"], m["tier"], "%.2f Mbps" % m["mbps"],
                         "%.1f Mbps" % floor, "%.2f Mbps" % (m["mbps"] - floor)])
        rows.sort(key=lambda r: float(r[5].split()[0]))
    elif view == "gap":
        cols = ["剧名", "TMDB", "季", "已有", "缺哪些集"]
        rows = [[s["show"], s["tmdb"], s["season"], s["have"],
                 ", ".join(str(x) for x in s["gaps"][:14]) + (" …" if len(s["gaps"]) > 14 else "")]
                for s in d["series"] if s["gaps"]]
    elif view in ("qnew", "qfill", "qupg"):
        lane = {"qnew": "new", "qfill": "fill", "qupg": "upgrade"}[view]
        cols = ["片名"]
        rows = [[t] for t in d["qmiss"].get(lane, [])]
    else:
        return {"ok": False, "why": "unknown view"}
    if q:
        rows = [r for r in rows if q in " ".join(str(c) for c in r).lower()]
    total = len(rows)
    return {"ok": True, "view": view, "cols": cols, "total": total, "page": page,
            "rows": rows[page * size:(page + 1) * size], "summary": d["summary"]}


def api_favlist(qs):
    """收藏清单：与 api_list 同一种 item 形状，前端复用同一套卡片。"""
    kind = (qs.get("kind") or ["fav"])[0]
    if kind != "fav":
        raise ValueError("unknown personal list")
    table = "cat_fav"
    idx = resource_index()
    con = sqlite3.connect("file:%s?mode=ro" % DB, uri=True, timeout=20)
    try:
        rows = con.execute(
            "select c.tmdb_id,c.kind,c.title,c.date,c.poster,c.overview,c.source,"
            "coalesce(c.vote,0),coalesce(c.seasons,0),coalesce(c.eps_total,0),"
            "coalesce(c.genres,''),coalesce(c.runtime,0),coalesce(c.todb_id,0),t.ts "
            "from %s t join catalog c on c.tmdb_id=t.tmdb_id and c.kind=t.kind "
            "order by t.ts desc" % table).fetchall()
    except Exception:                                          # noqa: BLE001
        rows = []
    con.close()
    items = []
    for tid, k, title, date, poster, overview, src, vote, seasons, eps_total, genres, runtime, todb_id, ts in rows:
        local = bool(poster and poster.startswith("local:"))
        items.append({"tmdb": tid, "kind": k, "title": title, "date": date,
                      "poster": ("" if local else poster), "local": local,
                      "have": idx.get((tid, k), 0), "src": src,
                      "vote": round(vote, 1), "seasons": seasons, "eps_total": eps_total,
                      "genres": genres, "runtime": runtime, "todb": bool(todb_id),
                      "fav": True, "ts": ts})
    return {"total": len(items), "have": sum(1 for x in items if x["have"]), "items": items, "page": 0}


def api_deleted():
    """仅已删除：state_key 登记过（曾入库）但 resource_state 里已经没有的条目。
    这类条目多半不在 catalog 里（老片/换过 id），所以标题直接用入库时记的 name。"""
    idx = resource_index()
    con = sqlite3.connect("file:%s?mode=ro" % DB, uri=True, timeout=20)
    ever = {}
    try:
        for k, v in con.execute("select k, val from state_key"):
            g = re.search(r"\|id:(\d+)\|", k)
            if not g:
                continue
            tid = int(g.group(1))
            kind = "tv" if k.startswith("tv") else "movie"
            if (tid, kind) in idx:
                continue
            try:
                meta = json.loads(v or "{}")
            except Exception:                                  # noqa: BLE001
                meta = {}
            nm = (meta.get("name") or "").strip()
            cur = ever.get((tid, kind))
            if not cur or (nm and not cur["title"]):
                ever[(tid, kind)] = {"tmdb": tid, "kind": kind, "title": nm,
                                     "ch": meta.get("ch") or "", "ts": meta.get("ts") or 0}
    except Exception:                                          # noqa: BLE001
        pass
    con.close()
    items = []
    for (tid, kind), it in ever.items():
        title = re.sub(r"\.(mkv|mp4|mov|m4v|avi)$", "", it["title"] or "")
        title = re.sub(r"\s*-\s*(2160p|1080p|720p|SD).*$", "", title, flags=re.I)
        items.append({"tmdb": tid, "kind": kind, "title": title or ("#%d" % tid),
                      "date": "", "poster": "", "local": False, "have": 0,
                      "src": it["ch"], "vote": 0, "seasons": 0, "eps_total": 0,
                      "genres": "", "runtime": 0, "todb": False,
                      "fav": False, "deleted": True})
    items.sort(key=lambda x: (x["title"] or ""))
    return {"total": len(items), "have": 0, "items": items, "page": 0}


def api_toggle(kind, body):
    if kind != "fav":
        raise ValueError("unknown toggle")
    tid, k = int(body.get("tmdb")), body.get("kind") or "movie"
    table = "cat_fav"
    con = sqlite3.connect(DB, timeout=20)
    row = con.execute("select 1 from %s where tmdb_id=? and kind=?" % table, (tid, k)).fetchone()
    if row:
        con.execute("delete from %s where tmdb_id=? and kind=?" % table, (tid, k))
        on = False
    else:
        con.execute("insert into %s(tmdb_id,kind,ts) values(?,?,?)" % table, (tid, k, time.time()))
        on = True
    con.commit()
    con.close()
    return {"ok": True, "on": on}


class H(http.server.SimpleHTTPRequestHandler):
    def __init__(self, *a, **kw):
        super().__init__(*a, directory=ROOT, **kw)

    def _tok_ok(self, qs, headers):
        want = token()
        if not want:
            return True
        given = (qs.get("t") or [""])[0]
        if given == want:
            return True
        ck = headers.get("Cookie") or ""
        return ("cvg_token=%s" % want) in ck

    def do_GET(self):
        u = urllib.parse.urlparse(self.path)
        qs = urllib.parse.parse_qs(u.query)
        if u.path not in ("/", "", "/poster") and not u.path.startswith(("/api/", "/fonts/")):
            self.send_error(404)
            return
        if u.path in ("/", "") and not _cookie_auth(self.headers):
            login = LOGIN_HTML.replace("__ERR__", "")
            login = login.replace('action="/login"', 'action="/login?next=home"')
            body = login.encode()
            self.send_response(200)
            self.send_header("Content-Type", "text/html; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.send_header("Cache-Control", "no-store")
            self.end_headers()
            self.wfile.write(body)
            return
        if not (_cookie_auth(self.headers) or self._tok_ok(qs, self.headers)):
            self.send_error(403, "password required")
            return
        path = u.path
        if path == "/poster":
            self._poster(qs)
            return
        # Keep the complete preloaded catalogue on an explicit route.  This
        # bypasses the legacy section dispatcher, whose broad 400 handler can
        # turn a valid TODB query into a generic Bad Request page.
        if path in ("/api/v3/todb-library", "/api/v2/todb-library"):
            try:
                self._json(catalog_todb_library.query(DB, qs))
            except (ValueError, KeyError, OverflowError) as exc:
                self.send_error(400, "invalid todb-library query: %s" % exc)
            except (sqlite3.Error, OSError) as exc:
                self.send_error(503, "todb-library unavailable: %s" % exc)
            return
        if path in ("/api/v3/work-library", "/api/v2/work-library"):
            try:
                self._json(catalog_library.query(DB, qs))
            except (ValueError, KeyError, OverflowError) as exc:
                self.send_error(400, "invalid work-library query: %s" % exc)
            except (sqlite3.Error, OSError) as exc:
                self.send_error(503, "work-library unavailable: %s" % exc)
            return
        if path.startswith("/api/"):
            if path.startswith(("/api/v2/", "/api/v3/")):
                try:
                    section = path[8:]
                    if section=='infra' and not _cookie_auth(self.headers):
                        return self.send_error(403)
                    if section == 'requests':
                        return self.send_error(404)
                    if section == 'events':
                        return catalog_admin.stream(self, DB)
                    if section == 'todb-library':
                        return self._json(catalog_todb_library.query(DB, qs))
                    if section == 'todb-title':
                        return self._json(catalog_todb_library.detail(DB, (qs.get('id') or ['0'])[0]))
                    readers = {'task-center': lambda params: catalog_tasks.report(DB,params),
                               'repairs': lambda params: catalog_repairs.report(DB,params),
                               'infra': lambda params: catalog_infra.report(DB,params),
                               'title': api_title, 'meta': lambda params: api_meta(), 'coverage': api_coverage,
                               'health': lambda params: catalog_health.report(DB, params),
                               'control-tower': lambda params: catalog_control_tower.collect(DB),
                               'audit': lambda params: catalog_admin.audit(DB, params)}
                    payload = readers[section](qs) if section in readers else catalog_v2.query(DB, section, qs)
                except (ValueError, KeyError, OverflowError):
                    self.send_error(400)
                    return
                except (sqlite3.Error, OSError):
                    self.send_error(503)
                    return
                self._json(payload)
            elif path == "/api/list":
                self._json(api_list(qs))
            elif path == "/api/meta":
                self._json(api_meta())
            elif path == "/api/title":
                self._json(api_title(qs))
            elif path == "/api/coverage":
                    self._json(api_coverage(qs))
            elif path == "/api/idcheck":
                self._json(api_idcheck(qs))
            elif path == "/api/favlist":
                self._json(api_favlist(qs))
            elif path == "/api/deleted":
                self._json(api_deleted())
            elif path == "/api/sync":
                self._json(self._do_sync())
            else:
                self.send_error(404)
            return
        if path.startswith("/fonts/"):
            name = os.path.basename(path)
            fp = os.path.join(ROOT, "fonts", name)
            if name.endswith(".woff2") and os.path.exists(fp):
                body = Path(fp).read_bytes()
                self.send_response(200)
                self.send_header("Content-Type", "font/woff2")
                self.send_header("Content-Length", str(len(body)))
                self.send_header("Cache-Control", "public, max-age=31536000, immutable")
                self.end_headers()
                self.wfile.write(body)
                return
            self.send_error(404)
            return
        fname = "v2.html" if path in ("/", "") else None
        if fname:
            fp = os.path.join(ROOT, fname)
            if not os.path.exists(fp):
                self.send_error(404, "not generated yet")
                return
            body = Path(fp).read_bytes()
            self.send_response(200)
            self.send_header("Content-Type", "text/html; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            # 2026-12-09：页面必须不缓存。否则改了默认排序/样式，用户浏览器还在用旧 HTML，
            # 表现成「选项写着最新入库、列表其实是旧的」——这类问题最难查。
            self.send_header("Cache-Control", "no-store, no-cache, must-revalidate, max-age=0")
            self.send_header("Pragma", "no-cache")
            self.send_header("Expires", "0")
            if qs.get("t"):
                self.send_header("Set-Cookie", "cvg_token=%s; Path=/; Max-Age=2592000" % qs["t"][0])
            if _cookie_auth(self.headers):
                # 每次访问都续期：30 天不活动才失效
                self.send_header("Set-Cookie",
                                 "%s=%s; Path=/; Max-Age=%d; HttpOnly; SameSite=Lax"
                                 % (AUTH_COOKIE, _auth_value(), AUTH_MAX_AGE))
            self.end_headers()
            self.wfile.write(body)
            return
        self.send_error(404)

    def do_POST(self):
        u = urllib.parse.urlparse(self.path)
        qs = urllib.parse.parse_qs(u.query)
        if u.path == "/login":
            ln = int(self.headers.get("Content-Length") or 0)
            raw = self.rfile.read(ln).decode("utf-8", "ignore") if ln else ""
            form = urllib.parse.parse_qs(raw)
            given = (form.get("p") or [""])[0].strip()
            if given == PASS_CODE:
                self.send_response(302)
                self.send_header('Location', '/')
                # 30 天滑动：每次登录/访问都续期，超过 30 天不活动才失效
                self.send_header("Set-Cookie",
                                 "%s=%s; Path=/; Max-Age=%d; HttpOnly; SameSite=Lax"
                                 % (AUTH_COOKIE, _auth_value(), AUTH_MAX_AGE))
                self.send_header("Content-Length", "0")
                self.end_headers()
                return
            login = LOGIN_HTML.replace("__ERR__", '<div class="err">密码不对</div>')
            login = login.replace('action="/login"', 'action="/login?next=home"')
            body = login.encode()
            self.send_response(200)
            self.send_header("Content-Type", "text/html; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.send_header("Cache-Control", "no-store")
            self.end_headers()
            self.wfile.write(body)
            return
        if not (_cookie_auth(self.headers) or self._tok_ok(qs, self.headers)):
            self.send_error(403)
            return
        if u.path.startswith(('/api/v2/','/api/v3/')) or u.path == '/api/fav':
            if self.headers.get('Sec-Fetch-Site') in ('cross-site','same-site'):
                self.send_error(403)
                return
            if u.path.startswith(('/api/v2/','/api/v3/')) and self.headers.get_content_type() != 'application/json':
                self.send_error(415)
                return
        ln = int(self.headers.get("Content-Length") or 0)
        try:
            body = json.loads(self.rfile.read(ln).decode() or "{}")
        except Exception:                                      # noqa: BLE001
            body = None
        handlers = {'task-center':catalog_tasks.command,'health':catalog_health.launch,'controls':catalog_v2.control_action,
                    'repairs':catalog_repairs.launch,
                    'infra':catalog_infra.change,
                    'identity':catalog_v2.identity_action, 'maintenance':catalog_v2.catalog_maintenance.launch,
                    'watchlist':lambda database, data: catalog_v2.watchlist(data),
                    'fav':lambda database, data: api_toggle('fav', data)}
        area = u.path[8:] if u.path.startswith(('/api/v2/','/api/v3/')) else 'fav' if u.path == '/api/fav' else ''
        if area in handlers:
            if area=='infra' and not _cookie_auth(self.headers):
                return self.send_error(403)
            try:
                actor = 'admin' if _cookie_auth(self.headers) else 'api'
                status, payload = catalog_admin.execute(DB, actor, area, body, handlers[area])
            except (OSError,sqlite3.Error):
                return self.send_error(503)
            if status != 200:
                return self.send_error(status)
            self._json(payload)
        else:
            self.send_error(404)

    def _poster(self, qs):
        """从挂载里直接吐本地海报（比 TMDB CDN 快，也不依赖外网）。"""
        try:
            tid = int((qs.get("tmdb") or ["0"])[0])
            kind = (qs.get("kind") or ["movie"])[0]
            todb_id = int((qs.get("todb") or ["0"])[0])
            work_id = int((qs.get("work") or ["0"])[0])
        except ValueError:
            self.send_error(400)
            return
        con = sqlite3.connect("file:%s?mode=ro" % DB, uri=True, timeout=10)
        row = con.execute("select poster from catalog where tmdb_id=? and kind=?", (tid, kind)).fetchone() if tid else None
        if work_id and (not row or not row[0]):
            row = con.execute("select poster,poster_key from work_catalog where work_id=?", (work_id,)).fetchone()
        if work_id and (not row or not row[0]):
            row = con.execute("select poster from catalog where tmdb_id=(select tmdb_id from work_catalog where work_id=?) and kind=?", (work_id,kind)).fetchone()
        if todb_id and (not row or not row[0]):
            row = con.execute("select poster from catalog where todb_id=? and kind=? order by tmdb_id limit 1",
                              (todb_id,kind)).fetchone()
        con.close()
        rel = (row[0] or "") if row else ""
        if work_id and row and len(row)>1 and row[1]:
            self.send_response(302)
            self.send_header("Location", "https://image.theotherdb.org/w500/" + row[1])
            self.send_header("Cache-Control", "public, max-age=86400")
            self.send_header("Content-Length", "0")
            self.end_headers()
            return
        if work_id:
            try:
                from urllib.request import Request, urlopen
                req = Request("https://theotherdb.org/api/video/%d" % work_id,
                              headers={"accept":"application/json","user-agent":"Mozilla/5.0"})
                with urlopen(req, timeout=8) as response:
                    metadata = json.loads(response.read().decode("utf-8", "replace"))
                poster_key = str(metadata.get("image_poster") or "")
                if poster_key:
                    con = sqlite3.connect(DB, timeout=10)
                    con.execute("update work_catalog set poster_key=? where work_id=?", (poster_key, work_id))
                    con.commit(); con.close()
                    self.send_response(302)
                    self.send_header("Location", "https://image.theotherdb.org/w500/" + poster_key)
                    self.send_header("Cache-Control", "public, max-age=86400")
                    self.send_header("Content-Length", "0")
                    self.end_headers(); return
            except (OSError, ValueError, KeyError, sqlite3.Error):
                pass
        if not rel.startswith(("local:", "/")) and tid > 0:
            # Records only in the preloaded TODB catalogue can still reuse a
            # poster already present in the local TMDB metadata index.
            try:
                con = sqlite3.connect("file:%s?mode=ro" % DB, uri=True, timeout=10)
                row = con.execute("select poster from catalog where tmdb_id=? and kind=?", (tid, kind)).fetchone()
                con.close()
                rel = (row[0] or "") if row else ""
            except sqlite3.Error:
                rel = ""
        if not rel and (tid > 0 or todb_id > 0 or work_id > 0):
            # Recover mapped TODB-only entries through the local catalog bridge.
            try:
                con = sqlite3.connect("file:%s?mode=ro" % DB, uri=True, timeout=10)
                row = con.execute("select todb_id from catalog where tmdb_id=? and kind=?", (tid, kind)).fetchone() if tid else None
                todb_id = todb_id or (int(row[0] or 0) if row else 0)
                if work_id and not todb_id:
                    row=con.execute("select tmdb_id from work_catalog where work_id=?",(work_id,)).fetchone(); tid=int(row[0] or 0) if row else tid
                con.close()
            except sqlite3.Error:
                todb_id = 0
            if todb_id:
                from urllib.request import Request, urlopen
                try:
                    req = Request("https://theotherdb.org/api/video/%d" % todb_id,
                                  headers={"accept":"application/json","user-agent":"Mozilla/5.0"})
                    with urlopen(req, timeout=8) as response:
                        metadata = json.loads(response.read().decode("utf-8", "replace"))
                    poster_key = str(metadata.get("image_poster") or "")
                    if poster_key:
                        self.send_response(302)
                        self.send_header("Location", "https://image.theotherdb.org/w500/" + poster_key)
                        self.send_header("Cache-Control", "public, max-age=86400")
                        self.send_header("Content-Length", "0")
                        self.end_headers()
                        return
                except (OSError, ValueError, KeyError):
                    pass
        # 2026-12-09：三种情况都要能出图
        #   ① local: 且文件在 → 直接吐（最快）
        #   ② local: 但文件名变了（改名批次后 catalog 里的路径是旧的）→ 同目录按 tmdb 找一次
        #   ③ 存的是 TMDB 路径（catalog 里 271 条）→ 302 到 CDN，别直接 404
        if rel.startswith("local:"):
            fp = os.path.join("/opt/embytg/mnt/embytg", rel[6:])
            if not os.path.exists(fp):
                _dir = os.path.dirname(fp)
                _hit = ""
                try:
                    for _f in os.listdir(_dir):
                        if "{tmdb=%d}" % tid in _f and "poster" in _f.lower():
                            _hit = os.path.join(_dir, _f)
                            break
                except OSError:
                    _hit = ""
                if _hit:
                    fp = _hit
        elif rel.startswith("/"):
            self.send_response(302)
            self.send_header("Location", "https://image.tmdb.org/t/p/w342" + rel)
            self.send_header("Cache-Control", "max-age=86400")
            self.send_header("Content-Length", "0")
            self.end_headers()
            return
        else:
            self.send_error(404, "no poster")
            return
        try:
            body = Path(fp).read_bytes()
        except OSError:
            self.send_error(404, "poster missing on disk")
            return
        self.send_response(200)
        self.send_header("Content-Type", "image/jpeg")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "max-age=86400")
        self.end_headers()
        self.wfile.write(body)

    def _do_sync(self):
        with _sync_lock:
            if time.time() - _last_sync[0] < 60:
                return {"ok": False, "why": "刚同步过，稍等"}
            _last_sync[0] = time.time()
            subprocess.Popen([sys.executable, os.path.join(PIPE, "catalog.py"),
                              "--sync", "--pages", "2"],
                             stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
                             cwd=PIPE)
        return {"ok": True, "why": "已开始同步，约 1 分钟后刷新"}

    def _json(self, obj):
        b = json.dumps(obj, ensure_ascii=False).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(b)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(b)

    def log_message(self, *a):
        pass


def main():
    socketserver.TCPServer.allow_reuse_address = True
    with socketserver.ThreadingTCPServer(("127.0.0.1", PORT), H) as srv:
        threading.Thread(target=catalog_repairs.automatic_loop,args=(DB,),daemon=True).start()
        print("  webapp on :%d" % PORT)
        sys.stdout.flush()
        srv.serve_forever()


if __name__ == "__main__":
    raise SystemExit(main())
