#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""webapp.py —— 片库 Web 服务：/catalog（1:1 仿 EMOS /video）+ /coverage（覆盖看板）。

路由：
  /                      → 跳 /catalog
  /catalog               → 片库卡片页（海报墙）
  /coverage              → 库覆盖看板（缺集/队列未入库）
  /api/list?tab=&q=&page= → 卡片数据（tab: all/tv/movie/tmdb/todb/deleted/media）
  /api/fav | /api/req     → POST {tmdb,kind} 收藏 / 求片（落 cat_fav / cat_req）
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

PORT = 8899
ROOT = "/opt/embytg/www"
PIPE = "/opt/embytg/pipeline"
DB = os.path.join(PIPE, "tg.db")
TOKEN_FILE = "/opt/embytg/config/coverage_token.txt"
_sync_lock = threading.Lock()
_last_sync = [0.0]


def token():
    try:
        return open(TOKEN_FILE, encoding="utf-8").read().strip()
    except OSError:
        return ""


_res_idx = {"ts": 0.0, "map": {}}


def resource_index(ttl=120):
    """tmdb → 资源数。电影按文件数，剧按集数。缓存 2 分钟。"""
    if time.time() - _res_idx["ts"] < ttl and _res_idx["map"]:
        return _res_idx["map"]
    m = {}
    try:
        con = sqlite3.connect("file:%s?mode=ro" % DB, uri=True, timeout=20)
        for rel, in con.execute("select rel from resource_state"):
            g = re.search(r"\{tmdb=(\d+)\}", rel)
            if not g:
                continue
            key = (int(g.group(1)), "tv" if rel.startswith("TV/") else "movie")
            m[key] = m.get(key, 0) + 1
        con.close()
    except Exception:                                          # noqa: BLE001
        pass
    _res_idx.update({"ts": time.time(), "map": m})
    return m


def api_list(qs):
    tab = (qs.get("tab") or ["all"])[0]
    q = (qs.get("q") or [""])[0].strip()
    page = int((qs.get("page") or ["0"])[0])
    size = 60
    idx = resource_index()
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
    if q:
        where.append("(title like ? or orig_title like ? or cast(tmdb_id as text)=?)")
        args += ["%%%s%%" % q, "%%%s%%" % q, q]
    w = (" where " + " and ".join(where)) if where else ""
    rows = con.execute("select tmdb_id,kind,title,date,poster,overview,source from catalog"
                       + w + " order by popularity desc, tmdb_id desc", args).fetchall()
    favs = {(r[0], r[1]) for r in con.execute("select tmdb_id,kind from cat_fav")}
    reqs = {(r[0], r[1]) for r in con.execute("select tmdb_id,kind from cat_req")}
    con.close()
    items, total, have = [], 0, 0
    for tid, kind, title, date, poster, overview, src in rows:
        n = idx.get((tid, kind), 0)
        if tab == "media" and n == 0:
            continue
        if tab == "deleted" and n > 0:
            continue
        total += 1
        if n:
            have += 1
        if total <= page * size or total > (page + 1) * size:
            continue
        items.append({"tmdb": tid, "kind": kind, "title": title, "date": date,
                      "poster": poster, "have": n, "src": src,
                      "fav": (tid, kind) in favs, "req": (tid, kind) in reqs})
    return {"total": total, "have": have, "items": items, "page": page}


def api_toggle(kind, body):
    tid, k = int(body.get("tmdb")), body.get("kind") or "movie"
    table = "cat_fav" if kind == "fav" else "cat_req"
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
        if not self._tok_ok(qs, self.headers):
            self.send_error(403, "token required: /catalog?t=...")
            return
        path = u.path
        if path.startswith("/api/"):
            if path == "/api/list":
                self._json(api_list(qs))
            elif path == "/api/sync":
                self._json(self._do_sync())
            else:
                self.send_error(404)
            return
        if path in ("/", ""):
            self.send_response(302)
            self.send_header("Location", "/catalog?t=%s" % qs.get("t", [""])[0])
            self.end_headers()
            return
        fname = {"catalog": "catalog.html", "coverage": "coverage.html"}.get(path.strip("/"))
        if fname:
            fp = os.path.join(ROOT, fname)
            if not os.path.exists(fp):
                self.send_error(404, "not generated yet")
                return
            body = open(fp, "rb").read()
            self.send_response(200)
            self.send_header("Content-Type", "text/html; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            if qs.get("t"):
                self.send_header("Set-Cookie", "cvg_token=%s; Path=/; Max-Age=2592000" % qs["t"][0])
            self.end_headers()
            self.wfile.write(body)
            return
        self.send_error(404)

    def do_POST(self):
        u = urllib.parse.urlparse(self.path)
        qs = urllib.parse.parse_qs(u.query)
        if not self._tok_ok(qs, self.headers):
            self.send_error(403)
            return
        ln = int(self.headers.get("Content-Length") or 0)
        try:
            body = json.loads(self.rfile.read(ln).decode() or "{}")
        except Exception:                                      # noqa: BLE001
            body = {}
        if u.path == "/api/fav":
            self._json(api_toggle("fav", body))
        elif u.path == "/api/req":
            self._json(api_toggle("req", body))
        else:
            self.send_error(404)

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
        self.end_headers()
        self.wfile.write(b)

    def log_message(self, *a):
        pass


def main():
    socketserver.TCPServer.allow_reuse_address = True
    with socketserver.ThreadingTCPServer(("0.0.0.0", PORT), H) as srv:
        print("  webapp on :%d" % PORT)
        sys.stdout.flush()
        srv.serve_forever()


if __name__ == "__main__":
    raise SystemExit(main())
