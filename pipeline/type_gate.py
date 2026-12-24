#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""type_gate.py —— 入库类型闸：电影库里混进「剧」的两种形态，入库后立刻查出来。

为什么需要（2026-12-09）：`moviewatch.kind` 来自 TMDB 自己的列表，计划内不会错；
错的是**源站分类**——源把一部剧标成「电影」，runner 就按 `Movies/<题材>/` 落盘，
控制面只接收 rel，没有任何第二道判定。出过的 4 部（A18）是事后手工搬的。

判据分两档，都不猜：
  A. **硬证据**：`Movies/<题材>/<片名 (年) {tmdb=N}>/` 目录里折叠画质版本后缀后
     仍有 ≥2 部不同作品，或出现集号文件（SxxExx / Exx）—— 一部电影不可能有
     2 部正片/分集，这是剧。直接进「待转 TV」队列。
     E631（2026-12-15）：旧判据只数视频文件个数，把合法的
     `- 1080p.mp4 + - 1080p-HQ.mp4` 双版本同存误判成剧（用户政策：升级只做
     多版本同存、旧片不删）。现在先折叠 ` - 2160p/1080p/... [-HQ/-hq/ HQ/低码/旧]`
     后缀，折叠后是同一部就不报；集号与不同片名仍能检出，不牺牲真剧检出能力。
  B. **软证据**：单文件电影，TMDB `/movie/{id}` 404 而 `/tv/{id}` 200
     —— 只报给人看，不自动搬（TMDB 的 movie/tv id 是两套命名空间，数字会撞车）。

用法：
  python3 type_gate.py            # 只报告
  python3 type_gate.py --json out.json
"""
import argparse
import json
import os
import re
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


# E631：文件名末尾的画质版本后缀（同一部片的多版本同存，不是剧）。
# 拼写与 invariant_audit.COEX_SUFFIXES（" HQ"/"-HQ"/"-hq"）同口径，不另造一套（M68）。
# 覆盖：` - 1080p` / ` - 1080p-HQ` / ` - 2160p HQ` / ` - 1080p-hq` / ` - 720p 低码` / ` - SD 旧`
# 注意年份 `(2026)` 与 tmdb 花括号不会误伤：只剥末尾「空格/连字符 + 分辨率档 [+版本词]」整段。
_VER_TAIL = re.compile(
    r"(?:\s+-\s+|\s+)(?:2160p|1440p|1080p|720p|480p|sd)"     # 分辨率档
    r"(?:\s*[- ]\s*(?:HQ|hq|SD|sd|低码|旧))?$",                # 可选版本词
    re.I,
)
# 集号：SxxExx / Exx（段首或分隔符后，避免把 tmdb 数字 / 年份当集号）
_EPISODE = re.compile(r"(?:^|[\s\-_{(])S\d{1,2}E\d{1,4}(?!\d)|(?:^|[\s\-_{(])E\d{1,4}(?!\d)", re.I)


def fold_titles(names):
    """把一组视频文件名折叠成 (唯一作品名集合, 是否有集号文件)。

    E631：同一部片的 `1080p` / `1080p-HQ` / `2160p HQ` 多版本折叠成同一个 stem；
    折叠后仍 ≥2 部 = 真混进多部；任何文件名带 SxxExx/Exx = 真剧集。两者任一命中即硬证据。
    """
    titles = set()
    ep = False
    for name in names:
        if _EPISODE.search(name):
            ep = True
        stem = os.path.splitext(os.path.basename(name))[0]
        titles.add(_VER_TAIL.sub("", stem).strip())
    return titles, ep


MULTI_SQL = """
with recursive p as (
  select id, name::text as path, 0 as d from files
  where parent_id is null and kind='folder'
  union all
  select f.id, p.path||'/'||f.name, p.d+1 from files f join p on f.parent_id=p.id
  where f.kind='folder' and f.status='active' and p.d<4
)
select p.path, string_agg(c.name, chr(31) order by c.name)
from p join files c on c.parent_id=p.id
where p.path like 'Movies/%' and p.d in (1,2) and c.kind='file' and c.status='active'
  and c.name ~* '\\.(mkv|mp4|m4v|ts|mov)$'
group by p.path having count(c.id) >= 2 order by 2 desc
"""


def multi_video_dirs():
    """E631：返回折叠后仍多作品 / 含集号的目录（真·剧混进电影库）。

    返回行多两个字段便于告警正文点名：works=折叠后作品数, episode=是否有集号。
    """
    out = []
    for path, agg in psql(MULTI_SQL):
        names = [n for n in (agg or "").split(chr(31)) if n]
        titles, ep = fold_titles(names)
        if len(titles) >= 2 or ep:
            out.append({"path": path, "videos": len(names),
                        "works": len(titles), "episode": ep})
    return out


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
    print("== 硬证据（电影目录折叠后仍 ≥2 部 / 含集号）: %d" % len(hard))
    for h in hard[:10]:
        print("   ", h["videos"], "视频/%d 作品" % h["works"],
              ("集号" if h["episode"] else ""), h["path"])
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
