#!/usr/bin/env python3
"""fake_movie_to_tv.py —— 把「其实是剧」的单集文件转进 TV 库（一次一部，带验证）。

背景：2026-12-09 查到 6 部被当电影收的条目其实是 TMDB 的 TV 条目。
把 tv id 写进电影文件名会绑到 movie 命名空间下的另一部片，所以只能转库：
    TV/<库>/<名> (<年>) {tmdb=<tv_id>}/Season 01/<名> S01E01 - <画质>.<ext>

用法（一次一部，先 --dry-run 看计划）：
    python3 fake_movie_to_tv.py --rel "Movies/其他片/麦卡托·骑士 (2026) - 1080p.mp4" \
        --tv 320075 --year 2026 --lib 日韩剧 --apply
"""
import argparse
import json
import os
import sqlite3
import subprocess
import sys
import time
import uuid

HERE = os.path.dirname(os.path.abspath(__file__))
DB = os.path.join(HERE, "tg.db")
MNT = "/opt/embytg/mnt/embytg"
RCLONE = "http://127.0.0.1:5572"
sys.path.insert(0, HERE)


def sh(cmd, timeout=180):
    r = subprocess.run(cmd, shell=True, capture_output=True, text=True, timeout=timeout)
    return r.returncode, (r.stdout or ""), (r.stderr or "")


def sqlq(v):
    return "'" + str(v).replace("'", "''") + "'"


def psql(sql):
    # 2026-12-09：用 -c 传中文 SQL 会被 shell 吞掉（实测返回空），
    # 改成把 SQL 从 stdin 喂给 psql -f -，与语言无关、不受引号影响。
    import subprocess as _sp
    r = _sp.run(["docker", "exec", "-i", "teldrive-postgres",
                 "psql", "-U", "teldrive", "-d", "teldrive", "-t", "-A", "-f", "-"],
                input=sql, capture_output=True, text=True, timeout=120)
    rc, out, err = r.returncode, r.stdout or "", r.stderr or ""
    if rc != 0:
        raise RuntimeError("psql 失败：%s" % (err or out)[-200:])
    return [x for x in out.splitlines() if x.strip()]


def vfs(action, path, recursive=False):
    body = json.dumps({"dir": path, "recursive": "true" if recursive else "false"})
    return sh("curl -s -X POST %s/vfs/%s -H 'Content-Type: application/json' -d %s"
              % (RCLONE, action, json.dumps(body)))


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--rel", required=True)
    ap.add_argument("--tv", required=True, type=int)
    ap.add_argument("--year", required=True)
    ap.add_argument("--lib", required=True, help="日韩剧 / 国产剧 / 欧美剧 …")
    ap.add_argument("--apply", action="store_true")
    a = ap.parse_args()

    con = sqlite3.connect(DB, timeout=60)
    row = con.execute("select rel,size,width,height from resource_state where rel=?", (a.rel,)).fetchone()
    if not row:
        print("台账里没有这条 rel：%s" % a.rel)
        return 2
    rel, size, w, h = row

    fname = os.path.basename(rel)
    stem, ext = os.path.splitext(fname)
    import re
    q = re.search(r"-\s*(\d{3,4}p|SD)\s*$", stem)
    quality = q.group(1) if q else ("2160p" if (w or 0) >= 3000 else "1080p" if (w or 0) >= 1700 else "720p")
    title = re.sub(r"\s*\(\d{4}\)\s*(\{tmdb=\d+\})?.*$", "", stem).strip()
    series = "%s (%s) {tmdb=%d}" % (title, a.year, a.tv)
    ep_name = "%s S01E01 - %s%s" % (title, quality, ext)
    new_dir = "TV/%s/%s/Season 01" % (a.lib, series)
    new_rel = "%s/%s" % (new_dir, ep_name)

    print("  计划：%s\n     → %s" % (rel, new_rel))
    if not a.apply:
        print("  （--dry-run，未改动）")
        return 0

    old_path = os.path.join(MNT, rel)
    new_path = os.path.join(MNT, new_rel)
    if not os.path.exists(old_path):
        print("  旧路径不存在，停手（避免误操作）：%s" % old_path)
        return 2

    # 1) 建目录行（series / Season 01）
    # 2026-12-09：等值比较会漏（名字里的「·」与库里字符不完全一致），
    # 改为先按标题模糊找候选，再在 Python 里挑最接近的那一行。
    cand = psql("select id,parent_id,name from files where kind='file' and name like %s"
                % sqlq("%" + title.replace("'", "''") + "%"))
    parent = []
    for line in cand:
        parts = line.split("|")
        if len(parts) == 3 and parts[2].startswith(title) and parts[2].endswith(ext):
            parent = [parts[1]]
            break
    if not parent:
        print("  teldrive 里找不到该文件行：%s" % fname)
        return 2
    lib_parent = psql("select parent_id from files where id=%s" % sqlq(parent[0]))[0]
    series_id, season_id = str(uuid.uuid4()), str(uuid.uuid4())
    psql("insert into files(id,user_id,parent_id,name,kind,status,created_at,updated_at) "
         "select '%s', user_id, '%s', %s, 'folder', 'active', now(), now() "
         "from files where id='%s' limit 1" % (series_id, lib_parent, sqlq(series), parent[0]))
    psql("insert into files(id,user_id,parent_id,name,kind,status,created_at,updated_at) "
         "select '%s', user_id, '%s', 'Season 01', 'folder', 'active', now(), now() "
         "from files where id='%s' limit 1" % (season_id, series_id, parent[0]))
    # 2) 文件与侧车挂到 Season 01
    psql("update files set parent_id='%s', updated_at=now() where parent_id='%s' and kind='file'"
         % (season_id, parent[0]))
    # 3) 台账
    con.execute("update resource_state set rel=?, path=? where rel=?",
                (new_rel, "/opt/embytg/mnt/embytg/" + new_rel, rel))
    con.commit()
    # 4) VFS
    vfs("forget", "/TV/" + a.lib, True)
    time.sleep(2)
    vfs("refresh", "/TV/" + a.lib, False)
    time.sleep(3)
    print("  新路径存在：%s" % os.path.exists(new_path))
    print("  旧路径消失：%s" % (not os.path.exists(old_path)))
    con.close()
    return 0


if __name__ == "__main__":
    sys.exit(main())
