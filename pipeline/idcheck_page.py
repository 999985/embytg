#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""idcheck_page.py —— 生成「无 TMDB 影片人工核验页」（单文件 HTML，零依赖）。

数据源：
  · resource_state 里 kind='movie' 且 tmdb=0 的片（当前 33 部）
  · 每部的 TMDB 搜索候选（复用 id_match.cands，含中文别名）
  · 研究判定：自动可认 / 只能人工（附理由）

输出：/opt/embytg/www/idcheck.html —— 供用户按 token 打开逐部核对，
      在候选里勾出正确 id 后走固定命令链落地。
"""
import html
import json
import os
import re
import sqlite3
import sys
import time

PIPE = "/opt/embytg/pipeline"
sys.path.insert(0, PIPE)
sys.path.insert(0, os.path.join(PIPE, "tmp"))
DB = os.path.join(PIPE, "tg.db")
OUT = "/opt/embytg/www/idcheck.html"

import tgpipe as TP  # noqa: E402


def norm(s):
    return re.sub(r"[^0-9a-z\u4e00-\u9fff]+", "", (s or "").lower())


def movies():
    c = sqlite3.connect("file:%s?mode=ro" % DB, uri=True)
    rows = c.execute("select rel,dur_sec,size,width,height from resource_state "
                     "where kind='movie' and coalesce(tmdb,0)=0 order by title").fetchall()
    c.close()
    out = []
    for rel, dur, size, w, h in rows:
        f = rel.split("/")[-1]
        m = re.match(r"^(.+?) \((\d{4})\)", f)
        if not m:
            continue
        tier = "2160p" if (w or 0) >= 3000 or (h or 0) >= 1800 else \
               "1080p" if (w or 0) >= 1700 or (h or 0) >= 1000 else \
               "720p" if (w or 0) >= 1200 or (h or 0) >= 700 else "SD"
        out.append({"rel": rel, "title": m.group(1), "year": int(m.group(2)),
                    "min": round((dur or 0) / 60), "gb": round((size or 0) / 1e9, 2),
                    "tier": tier})
    return out


def cands(title):
    try:
        rs = TP.tmdb_search_raw("movie", title, 0, limit=10) or []
    except Exception:
        return []
    out = []
    for r in rs:
        try:
            d = TP.http_json("%s/movie/%s?language=zh-CN" % (TP.TMDB_API, r["id"]),
                             TP.TMDB_TK) or {}
        except Exception:
            continue
        aliases = []
        try:
            al = TP.http_json("%s/movie/%s/alternative_titles?language=zh-CN"
                              % (TP.TMDB_API, r["id"]), TP.TMDB_TK) or {}
            ts = al.get("titles") or []
            if isinstance(ts, list):
                aliases = [x.get("title") for x in ts if isinstance(x, dict)]
        except Exception:
            pass
        out.append({"id": r["id"], "title": d.get("title") or d.get("name") or "",
                    "orig": d.get("original_title") or "",
                    "date": (d.get("release_date") or "")[:10],
                    "runtime": d.get("runtime") or 0,
                    "vote": d.get("vote_average") or 0,
                    "aliases": aliases[:8]})
    return out


def main():
    t0 = time.time()
    todo = movies()
    print("无 TMDB 影片 %d 部，拉候选中…" % len(todo), flush=True)
    data = []
    for i, mv in enumerate(todo):
        cs = cands(mv["title"])
        # 判定：标题（主/原名/别名，双向包含）+ 片长≤3 + 年差≤1，唯一命中=可自动
        n = norm(mv["title"])
        def tmatch(c):
            names = [norm(x) for x in
                     [c["title"], c["orig"]] + c["aliases"] if x]
            return any(n == x or (len(n) >= 3 and (n in x or x in n)) for x in names)
        hit = [c for c in cs if tmatch(c) and c["runtime"]
               and abs(c["runtime"] - mv["min"]) <= 3
               and (not c["date"] or abs(int(c["date"][:4]) - mv["year"]) <= 1)]
        mv["verdict"] = ("auto" if len(hit) == 1 else
                         "multi" if len(hit) > 1 else "manual")
        mv["cands"] = cs
        data.append(mv)
        if (i + 1) % 10 == 0:
            print("  %d/%d  %.0fs" % (i + 1, len(todo), time.time() - t0), flush=True)

    auto = sum(1 for x in data if x["verdict"] == "auto")
    print("完成：可自动 %d / 需人工 %d  (%.0fs)" %
          (auto, len(data) - auto, time.time() - t0), flush=True)

    payload = json.dumps({"gen": time.strftime("%Y-%m-%d %H:%M"),
                          "items": data}, ensure_ascii=False)
    page = HTML.replace("__DATA__", payload).replace("__N__", str(len(data)))
    page = page.replace("__AUTO__", str(auto)).replace("__GEN__", time.strftime("%Y-%m-%d %H:%M"))
    os.makedirs(os.path.dirname(OUT), exist_ok=True)
    open(OUT, "w", encoding="utf-8").write(page)
    # 同时落 JSON，供 webapp /api/idcheck 直接读（避免每次请求都拉 TMDB）
    DATA_JSON = os.path.join(os.path.dirname(OUT), "idcheck.json")
    json.dump({"gen": time.strftime("%Y-%m-%d %H:%M"), "items": data},
              open(DATA_JSON, "w", encoding="utf-8"), ensure_ascii=False)
    print("→", OUT, "(%d bytes) + %s" % (len(page.encode()), DATA_JSON))


HTML = r'''<!DOCTYPE html><html lang="zh-CN"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>无 TMDB 影片核验</title>
<style>
:root{--bg:#f5f6f8;--card:#fff;--line:#e6e8eb;--txt:#2a2f36;--mut:#7a8089;--acc:#2b7cff;--warn:#d97706;--ok:#16a34a}
*{box-sizing:border-box}body{margin:0;background:var(--bg);color:var(--txt);
font:14px/1.6 -apple-system,"PingFang SC","Microsoft YaHei",sans-serif}
header{position:sticky;top:0;background:#fff;border-bottom:1px solid var(--line);padding:14px 18px;z-index:5}
h1{font-size:17px;margin:0 0 8px}.sub{color:var(--mut);font-size:12px;margin-bottom:10px}
input,select{padding:8px 10px;border:1px solid var(--line);border-radius:8px;font:inherit;background:#fff}
#q{width:min(360px,70vw)}
.wrap{padding:16px 18px;max-width:1100px;margin:0 auto}
.card{background:var(--card);border:1px solid var(--line);border-radius:12px;margin-bottom:12px;padding:14px 16px}
.tt{font-size:15px;font-weight:600}.meta{color:var(--mut);font-size:12px;margin:4px 0 10px}
.badge{display:inline-block;padding:2px 8px;border-radius:6px;font-size:11px;margin-left:8px}
.auto{background:#dcfce7;color:var(--ok)}.manual{background:#fef3c7;color:var(--warn)}
.cand{border-top:1px dashed var(--line);padding:8px 0;font-size:13px}
.cand .cid{font-family:monospace;color:var(--acc);font-weight:600}
.cand .cinfo{color:var(--mut);font-size:12px}
.cand .alias{color:#8b5cf6;font-size:11px}
.hint{background:#eff6ff;border:1px solid #bfdbfe;border-radius:8px;padding:10px 12px;font-size:12px;margin-bottom:14px;color:#1e40af}
code{background:#f1f5f9;padding:1px 5px;border-radius:4px;font-size:12px}
</style></head><body>
<header><h1>无 TMDB 影片 · 人工核验 <span id="cnt"></span></h1>
<div class="sub">生成 __GEN__ · 共 __N__ 部，其中自动可认 __AUTO__ 部 · 按片名/年份筛选</div>
<input id="q" placeholder="搜片名…"><select id="f"><option value="all">全部</option><option value="auto">可自动</option><option value="manual">需人工</option></select>
</header>
<div class="wrap">
<div class="hint">勾出正确 TMDB id 后，落地命令链：<code>movie_tmdb_match.py --set "片名=ID"</code> → <code>retitle_tmdb.py --rel "&lt;完整rel含目录级&gt;" --new-name "&lt;片名 (年) {tmdb=ID} - 画质.mkv&gt;" --apply</code> → 清幽灵 <code>clean_ghost_movies.py --apply</code>。<b>注意 --rel 必须含目录级</b>，否则登记到父目录。</div>
<div id="list"></div></div>
<script>
const D=__DATA__;
document.getElementById('cnt').textContent='('+D.items.length+')';
function esc(s){return (s||'').replace(/[&<>]/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;'}[c]))}
function render(){
 const q=document.getElementById('q').value.trim().toLowerCase();
 const f=document.getElementById('f').value;
 const items=D.items.filter(x=>(!q||x.title.toLowerCase().includes(q)||String(x.year).includes(q))
   &&(f==='all'||x.verdict===f));
 document.getElementById('list').innerHTML=items.map(x=>{
  const v=x.verdict==='auto'?'<span class="badge auto">可自动认</span>':'<span class="badge manual">需人工</span>';
  const cs=(x.cands||[]).map(c=>{
   const alias=(c.aliases||[]).filter(a=>/[\u4e00-\u9fff]/.test(a)).slice(0,3).join(' / ');
   return `<div class="cand"><span class="cid">${c.id}</span> <b>${esc(c.title)}</b>
     <span class="cinfo">${esc(c.orig)} · ${esc(c.date)} · ${c.runtime}min · ★${c.vote}</span>
     ${alias?`<div class="alias">别名: ${esc(alias)}</div>`:''}</div>`}).join('')||'<div class="cand cinfo">TMDB 无搜索结果</div>';
  return `<div class="card"><div class="tt">${esc(x.title)} (${x.year})${v}</div>
   <div class="meta">${x.min}min · ${x.tier} · ${x.gb}GB · ${esc(x.rel.split('/').slice(0,2).join('/'))}</div>${cs}</div>`
 }).join('')||'<div class="card">无匹配</div>';
}
document.getElementById('q').oninput=render;document.getElementById('f').onchange=render;render();
</script></body></html>'''


if __name__ == "__main__":
    main()
