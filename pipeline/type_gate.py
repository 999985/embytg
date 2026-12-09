#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""type_gate.py —— 入库类型闸：电影库里混进「剧」的两种形态，入库后立刻查出来。

为什么需要（2026-12-09）：`moviewatch.kind` 来自 TMDB 自己的列表，计划内不会错；
错的是**源站分类**——源把一部剧标成「电影」，runner 就按 `Movies/<题材>/` 落盘，
控制面只接收 rel，没有任何第二道判定。出过的 4 部（A18）是事后手工搬的。

判据分两档，都不猜：
  A. **硬证据**：`Movies/<题材>/<片名 (年) {tmdb=N}>/` 目录里有 ≥2 个视频文件
     —— 一部电影不可能有 2 个正片，这是剧。直接进「待转 TV」队列。
  B. **软证据**：单文件电影，TMDB `/movie/{id}` 404 而 `/tv/{id}` 200
     —— 只报给人看，不自动搬（TMDB 的 movie/tv id 是两套命名空间，数字会撞车）。

用法：
  python3 type_gate.py            # 只报告
  python3 type_gate.py --json out.json
"""
import argparse
import json
import os
import sqlite3
import subprocess
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
import tgpipe as TP                       # noqa: E402

TGDB = os.path.join(HERE, "tg.db")
PSQL = ["docker", "exec", "-i", "teldrive-postgres", "psql", "-U", "teldrive",
        "-d", "teldrive", "-Atq", "-F", "\x01"]


def psql(sql):
    p = subprocess.run(PSQL, input=sql, capture_output=True, text=True, timeout=180)
    if p.returncode != 0:
        raise RuntimeError((p.stderr or "").strip()[:200])
    return [ln.split("\x01") for ln in p.stdout.splitlines() if ln.strip()]


MULTI_SQL = """
with recursive p as (
  select id, name::text as path, 0 as d from files
  where parent_id is null and kind='folder'
  union all
  select f.id, p.path||'/'||f.name, p.d+1 from files f join p on f.parent_id=p.id
  where f.kind='folder' and f.status='active' and p.d<4
)
select p.path, count(c.id)
from p join files c on c.parent_id=p.id
where p.path like 'Movies/%/%' and p.d=2 and c.kind='file' and c.status='active'
  and c.name ~* '\\.(mkv|mp4|m4v|ts|mov)$'
group by p.path having count(c.id) >= 2 order by 2 desc
"""


def multi_video_dirs():
    return [{"path": r[0], "videos": int(r[1])} for r in psql(MULTI_SQL)]


def tmdb_kind(tmdb, kind):
    """True=存在, False=404, None=查询失败（不猜）。"""
    ep = "movie" if kind == "movie" else "tv"
    try:
        TP.http_json("%s/%s/%s?language=zh-CN" % (TP.TMDB_API, ep, tmdb), TP.TMDB_TK)
        return True
    except Exception as e:                                   # noqa: BLE001
        s = str(e)
        if "404" in s:
            return False
        return None


def soft_cases(limit=200):
    c = sqlite3.connect("file:%s?mode=ro" % TGDB, uri=True)
    rows = c.execute("select rel, tmdb from resource_state where kind='movie' "
                     "and tmdb>0 order by landed_at desc limit ?", (limit,)).fetchall()
    c.close()
    out = []
    for rel, tmdb in rows:
        if not tmdb:
            continue
        if tmdb_kind(tmdb, "movie") is False and tmdb_kind(tmdb, "tv") is True:
            out.append({"rel": rel, "tmdb": int(tmdb)})
    return out


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--json")
    ap.add_argument("--soft-limit", type=int, default=0, help="软证据抽查条数（0=不查，省 TMDB 额度）")
    a = ap.parse_args()
    hard = multi_video_dirs()
    soft = soft_cases(a.soft_limit) if a.soft_limit else []
    print("== 硬证据（电影目录里有 ≥2 个视频）: %d" % len(hard))
    for h in hard[:10]:
        print("   ", h["videos"], h["path"])
    if a.soft_limit:
        print("== 软证据（TMDB 只有 tv 条目）: %d（抽查 %d 部）" % (len(soft), a.soft_limit))
        for s in soft[:10]:
            print("   ", s["tmdb"], s["rel"][-60:])
    if a.json:
        with open(a.json, "w", encoding="utf-8") as f:
            json.dump({"multi_video": hard, "soft_tv_only": soft}, f, ensure_ascii=False, indent=1)
        print("→", a.json)
    return 0 if not hard and not soft else 1


if __name__ == "__main__":
    sys.exit(main())
