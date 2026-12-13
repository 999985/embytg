#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""coverage_page.py —— 生成「我的库覆盖看板」（对标 EMOS /video 的 有资源/无资源）。

用户需求（2026-12-07）：
  「emya.wwzb.de/video 里面记录了库里哪些有资源、哪些没有资源，我也想要一个一样的，
    能看到我自己库里哪些有哪些没有。」

数据全部来自本地，不外呼：
  · 剧集：resource_state 里按 (剧目录, 季) 聚合 → 已有集数 / 集号范围 / 集号缺口
  · 电影：resource_state 全部 Movies/ → 画质 / 码率 / 是否有 NFO
  · 未入库：三个队列（new / fill / upgrade）里**还没进库**的片名 → 类比「无资源」

输出：单文件 HTML（自带搜索、筛选、排序，零依赖），默认写 /opt/embytg/www/coverage.html
"""
import html
import json
import os
import re
import sqlite3
import subprocess
import time

import quality_gate as QG

PIPE = "/opt/embytg/pipeline"
DB = os.path.join(PIPE, "tg.db")
OUT = "/opt/embytg/www/coverage.html"
# E592：达标线只认 quality_gate.STOCK_MIN_MBPS（展示口径不许自成一套，M54/M57 同型）。
FLOOR = QG.STOCK_MIN_MBPS


def clean_name(name):
    """把文件名洗成「片名 (年份)」——去掉 tmdb 标记、画质后缀、压制组参数。

    实测库里名字长这样：
      极速：伪装者 (2026) [1080p][HDR10][H.265][DDP5.1][Atmos][内封中字].mkv
      小丑回魂：德里故事 (2026) {tmdb=1813355} [tmdbid-1813355].mkv
      空枪 (2026) {tmdb=1567937} - 2160p.mkv
    看板上只需要「片名 (年份)」，否则片名列又长又乱，还把画质标签和真画质搞冲突。
    """
    s = os.path.splitext(name)[0]
    s = re.sub(r"\s*[\{\[]tmdb(id)?[=\-]\d+[\}\]]", "", s)
    s = re.sub(r"\s*-\s*(2160p|1080p|720p|SD)\b.*$", "", s, flags=re.I)
    s = re.sub(r"\s*\[[^\]]*\]", "", s)          # [1080p][HDR10]…
    s = re.sub(r"\s+", " ", s).strip()
    return s


def tier(w, h):
    """四档粗表（1440p 折成 1080p，属往低报）。

    E556：判档委托唯一口径 `quality_gate.tier_canon` —— 手抄的 `w>=1700` 会把
    1728x720 当 1080p、竖屏 1080x1920 会因没换边当 2160p。
    """
    t = QG.tier_canon(w or 0, h or 0)
    return "SD" if t == "sd" else ("1080p" if t == "1440p" else t)


def load():
    con = sqlite3.connect("file:%s?mode=ro" % DB, uri=True, timeout=30)
    rows = con.execute("select rel,size,dur_sec,width,height from resource_state").fetchall()
    con.close()
    return rows


def build(rows):
    movies, series = [], {}
    for rel, size, dur, w, h in rows:
        if rel.startswith("Movies/"):
            name = os.path.basename(rel)
            m = (re.search(r"\{tmdb=(\d+)\}", name)
                 or re.search(r"\[tmdbid[-=](\d+)\]", name)
                 or re.search(r"\[tmdb=(\d+)\]", name))
            t = tier(w or 0, h or 0)
            mbps = (size * 8 / 1e6) / dur if dur and dur > 0 else 0
            movies.append({
                "name": clean_name(name),
                "tmdb": m.group(1) if m else "",
                "tier": t, "mbps": round(mbps, 2), "gb": round(size / 1e9, 2),
                "low": bool(mbps and mbps < FLOOR.get(t, 0.4)),
            })
        elif rel.startswith("TV/"):
            parts = rel.split("/")
            if len(parts) < 3:
                continue
            show = parts[2]
            m = re.search(r"\{tmdb=(\d+)\}", show)
            mt = re.search(r"S(\d+)E(\d+)", os.path.basename(rel))
            key = (show, mt.group(1) if mt else "0")
            s = series.setdefault(key, {"show": show, "tmdb": m.group(1) if m else "",
                                        "season": int(mt.group(1)) if mt else 0, "eps": []})
            if mt:
                s["eps"].append(int(mt.group(2)))
    out = []
    for (show, _), s in series.items():
        eps = sorted(set(s["eps"]))
        if not eps:
            continue
        # 长期连载（最大集号 > 200）不计缺口：按 1..max 补集只会得到「1,2,3…1157」的噪音
        if max(eps) > 200:
            gaps, longrun = [], True
        else:
            gaps = [e for e in range(1, max(eps) + 1) if e not in eps]
            longrun = False
        out.append({"show": show, "tmdb": s["tmdb"], "season": s["season"],
                    "have": len(eps), "max": max(eps), "gaps": gaps, "longrun": longrun})
    out.sort(key=lambda x: (-len(x["gaps"]), -x["have"]))
    return movies, out


def queue_missing(movies, series_names):
    """队列里还没入库的片名 —— 类比「无资源」那一栏。"""
    have = {re.sub(r"\s*\{tmdb=\d+\}.*$", "", m["name"]).strip() for m in movies}
    have |= {re.sub(r"\s*\{tmdb=\d+\}.*$", "", s.split(" (")[0]).strip() for s in series_names}
    res = {"new": [], "fill": [], "upgrade": []}
    for lane in ("new", "fill", "upgrade"):
        p = os.path.join(PIPE, ".gha_queue_%s.json" % lane)
        if not os.path.exists(p):
            continue
        try:
            items = json.load(open(p, encoding="utf-8")).get("items") or []
        except Exception:                                      # noqa: BLE001
            items = []
        seen = set()
        for it in items:
            title = (it.get("series") or it.get("title") or "").strip()
            if not title or title in have or title in seen:
                continue
            seen.add(title)
            res[lane].append(title)
    return {k: v[:400] for k, v in res.items()}


def render(movies, series, qmiss):
    low = sum(1 for m in movies if m["low"])
    gap_series = sum(1 for s in series if s["gaps"])
    tiers = {}
    for m in movies:
        tiers[m["tier"]] = tiers.get(m["tier"], 0) + 1
    data = json.dumps({"movies": movies,
                       "series": [{k: v for k, v in s.items() if k != "gaps"} | {"gap": len(s["gaps"]),
                                                                                    "gap_list": s["gaps"][:12]}
                                   for s in series],
                       "queue": qmiss}, ensure_ascii=False)
    return """<!DOCTYPE html><html lang="zh-CN"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>库覆盖看板</title>
<style>
:root{--bg:#f7f8fa;--card:#fff;--fg:#1f2329;--dim:#8a8f99;--ok:#15803d;--warn:#b45309;--bad:#b42318;--line:#e7e9ed}
*{box-sizing:border-box}body{margin:0;background:var(--bg);color:var(--fg);font:14px/1.5 -apple-system,"Segoe UI",Roboto,"Helvetica Neue",Arial,"PingFang SC","Microsoft YaHei",sans-serif}
.wrap{max-width:1280px;margin:0 auto;padding:20px}
h1{font-size:19px;margin:0 0 4px;letter-spacing:.01em}.sub{color:var(--dim);font-size:12px;margin-bottom:16px}
.cards{display:grid;grid-template-columns:repeat(auto-fit,minmax(150px,1fr));gap:12px;margin-bottom:18px}
.card{background:var(--card);border:1px solid var(--line);border-radius:12px;padding:12px}
.card b{display:block;font-size:22px;margin-top:2px}.card span{color:var(--dim);font-size:12px}
.tabs{display:flex;gap:8px;margin-bottom:12px;flex-wrap:wrap}
.tab{padding:6px 12px;border:1px solid var(--line);border-radius:999px;cursor:pointer;color:var(--dim);font-size:13px}
.tab.on{background:#f2f3f5;border-color:#e5e7eb;color:#111827;font-weight:600;box-shadow:0 1px 2px rgba(0,0,0,.04)}
.bar{display:flex;align-items:center;gap:10px;margin:0 0 12px}
.sbox{position:relative;flex:1;max-width:420px}
.sbox input{width:100%;padding:9px 12px 9px 32px;background:#fff;border:1px solid var(--line);border-radius:10px;color:var(--fg);font-size:13px;outline:none}
.sbox input:focus{border-color:#c9ccd2}
.sbox .i{position:absolute;left:11px;top:9px;color:#9aa1ab;font-size:12px}
.cnt{color:var(--dim);font-size:12.5px}
table{width:100%;border-collapse:collapse;font-size:13px}
.tbl{background:#fff;border:1px solid var(--line);border-radius:12px;overflow:hidden}
th,td{padding:9px 12px;border-bottom:1px solid #f0f1f3;text-align:left;white-space:nowrap}td:first-child,th:first-child{max-width:560px;overflow:hidden;text-overflow:ellipsis}td:not(:first-child){text-align:right;font-variant-numeric:tabular-nums}
th{color:#5b616b;font-weight:600;font-size:12.5px;position:sticky;top:0;background:#fafbfc;cursor:pointer;border-bottom:1px solid var(--line)}
td{font-variant-numeric:tabular-nums}
tr:hover td{background:#f4f5f7}
.ok{color:var(--ok)}.warn{color:var(--warn)}.bad{color:var(--bad)}.dim{color:var(--dim)}
.pill{display:inline-block;padding:1px 7px;border-radius:999px;font-size:11px;border:1px solid var(--line)}
.mono{font-variant-numeric:tabular-nums}
.top{position:sticky;top:0;z-index:10;display:flex;align-items:center;gap:14px;height:56px;padding:0 22px;
  background:#fff;border-bottom:1px solid var(--line);margin-bottom:0}
.brand{display:flex;align-items:center;gap:9px;font-size:15px;font-weight:600;color:var(--fg);text-decoration:none}
.logo{width:26px;height:26px;border-radius:8px;background:#111827;color:#fff;display:grid;place-items:center;font-size:13px;font-weight:700}
.crumb{color:var(--dim);font-size:13px}.crumb b{color:var(--fg);font-weight:600}
</style></head><body>
<div class="top"><a class="brand" href="/"><span class="logo">E</span> 片库</a>
<span class="crumb">首页 / <b>覆盖看板</b></span></div>
<div class="wrap">
<h1>库覆盖看板</h1><div class="sub">数据源：本地台账 resource_state + 三个队列；生成时间 __TS__</div>
<div class="cards">
<div class="card"><span>电影</span><b>__NM__</b></div>
<div class="card"><span>剧集</span><b>__NS__</b></div>
<div class="card"><span>有缺口剧集</span><b class="warn">__NG__</b></div>
<div class="card"><span>低于兜底线电影</span><b class="__LOWC__">__LOW__</b></div>
<div class="card"><span>队列待入库</span><b>__NQ__</b></div>
<div class="card"><span>2160p / 1080p</span><b>__T2160__ / __T1080__</b></div>
</div>
<div class="tabs" id="tabs"></div>
<div class="bar"><div class="sbox"><span class="i">🔍</span><input type="search" id="q" placeholder="搜索片名 / TMDB ID"></div><span class="cnt" id="cnt"></span></div>
<div class="tbl"><table id="t"><thead></thead><tbody></tbody></table></div>
<script>
const D=__DATA__;
const VIEWS={
 movie:{label:'电影（有资源）',cols:['片名','TMDB','画质','码率','大小'],rows:D.movies.map(m=>[m.name,m.tmdb,m.tier,(+m.mbps).toFixed(1)+' Mbps',m.gb+' GB']),raw:D.movies.map(m=>m.name+' '+m.tmdb)},
 series:{label:'剧集（有资源）',cols:['剧名','TMDB','季','已有集','最大集号','缺口'],rows:D.series.map(s=>[s.show,s.tmdb,s.season,s.have,s.max,s.gap?('<span class="warn">缺'+s.gap+'</span>'):'<span class="ok">齐</span>']),raw:D.series.map(s=>s.show+' '+s.tmdb)},
 gap:{label:'缺集明细',cols:['剧名','季','已有','缺哪些集'],rows:D.series.filter(s=>s.gap).map(s=>[s.show,s.season,s.have,s.gap_list.join(', ')+(s.gap>12?' …':'')]),raw:D.series.filter(s=>s.gap).map(s=>s.show)},
 qnew:{label:'队列·新片未入库',cols:['片名'],rows:D.queue.new.map(t=>[t]),raw:D.queue.new},
 qfill:{label:'队列·补缺未入库',cols:['片名'],rows:D.queue.fill.map(t=>[t]),raw:D.queue.fill}
};
let cur='movie';
function draw(){
  const v=VIEWS[cur],th=document.querySelector('#t thead'),tb=document.querySelector('#t tbody');
  th.innerHTML='<tr>'+v.cols.map(c=>'<th>'+c+'</th>').join('')+'</tr>';
  tb.innerHTML=v.rows.map(r=>'<tr>'+r.map(c=>'<td>'+c+'</td>').join('')+'</tr>').join('');
  document.querySelectorAll('.tab').forEach(e=>e.classList.toggle('on',e.dataset.k===cur));
  document.getElementById('cnt').textContent='共 '+v.rows.length+' 条';
}
const tabs=document.getElementById('tabs');
Object.entries(VIEWS).forEach(([k,v])=>{const b=document.createElement('div');b.className='tab';b.dataset.k=k;b.textContent=v.label+' ('+v.rows.length+')';b.onclick=()=>{cur=k;draw();};tabs.appendChild(b);});
document.getElementById('q').oninput=e=>{
  const s=e.target.value.trim().toLowerCase();
  const v=VIEWS[cur],tb=document.querySelector('#t tbody');
  const hit=v.rows.filter((r,i)=>(v.raw[i]||'').toLowerCase().includes(s));
  tb.innerHTML=hit.map(r=>'<tr>'+r.map(c=>'<td>'+c+'</td>').join('')+'</tr>').join('');
  document.getElementById('cnt').textContent=s?('命中 '+hit.length+' 条'):('共 '+v.rows.length+' 条');
};
draw();
</script></div></body></html>""".replace("__DATA__", data).replace("__TS__", time.strftime("%F %H:%M")) \
        .replace("__NM__", str(len(movies))).replace("__NS__", str(len(series))) \
        .replace("__NG__", str(gap_series)).replace("__LOW__", str(low)) \
        .replace("__LOWC__", "bad" if low else "ok") \
        .replace("__NQ__", str(sum(len(v) for v in qmiss.values()))) \
        .replace("__T2160__", str(tiers.get("2160p", 0))).replace("__T1080__", str(tiers.get("1080p", 0)))


def main():
    rows = load()
    movies, series = build(rows)
    qmiss = queue_missing(movies, [s["show"] for s in series])
    os.makedirs(os.path.dirname(OUT), exist_ok=True)
    with open(OUT, "w", encoding="utf-8") as f:
        f.write(render(movies, series, qmiss))
    print("  已生成 %s（%.0f KB）" % (OUT, os.path.getsize(OUT) / 1024))
    print("  电影 %d / 剧集 %d / 缺集剧 %d / 队列未入库 %d"
          % (len(movies), len(series), sum(1 for s in series if s["gaps"]),
             sum(len(v) for v in qmiss.values())))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
