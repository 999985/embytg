#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""merge_dup_series.py —— 同 tmdb 跨库双目录合并（daily_ops 5.99 红项的唯一修法）

## 为什么要它
`daily_ops 5.99` 只**检测**「同 tmdb 两个 Series」，ERRORS E433 记的是那时的修法：
手工搬几集 + 停容器删库行。8~10 部剧一起红的时候手工做不起，而且漏一步就变幽灵。

## 做什么（全部可回滚，不重启 teldrive，不删字节）
1. teldrive：源剧目录下的季目录/文件行 `parent_id` 改到规范库剧目录（季目录不存在就建）；
   展平后源目录整树 `status='trashed'`；两级目录 size 重算。
2. `tg.db`：`resource_state.rel/path/lib` + `subs_emb.rel` + `read_verify.path` 随行迁移。
3. VFS：`vfs/forget` → `vfs/refresh(recursive="true")`（E434 口径），验证不吞错。
4. Emby：只删**源路径下**的 Series 子树库行（`clean_dup_items.delete_items_by_id`，
   停容器一次 + 含 WAL 备份），**绝不 API DELETE**（E020/E412 会级联删文件）。
5. 送扫新路径（`emby_scan.scan_paths`，TargetedScan 逐集建条目）。

## 判据（修完必须全绿）
- `daily_ops 5.99` = 0 组；`reconcile` 该剧无 ghost/unregistered；
- 新路径 `ls` 可见、旧路径已消失；Emby 该 Series 集数 = 搬完后 teldrive 视频数。

## 用法
    python3 merge_dup_series.py --pairs pairs.json           # dry，只打印计划
    python3 merge_dup_series.py --pairs pairs.json --apply   # 真做，写 journal 到 /tmp
pairs.json: [{"tmdb":206343,"src":"TV/国产剧/X (2022) {tmdb=206343}","dst":"TV/国漫/X (2022) {tmdb=206343}"}]

## 边界
- 只处理**同一部剧两个库目录**（源目录整树搬空后 trash）；不处理同目录多版本/同集多画质。
- 目标季目录已有同名文件时**直接拒绝**（防覆盖），不猜。
- 需要 ops_lock（写 teldrive/tg.db/library.db）。跑完 teldrive 不重启，VFS 已刷。
"""
import argparse
import json
import os
import sqlite3
import subprocess
import sys
import time
import uuid

PSQL = ["docker", "exec", "-i", "teldrive-postgres", "psql", "-U", "teldrive",
        "-d", "teldrive", "-Atq", "-F", "\x01"]
VID_EXT = (".mp4", ".mkv", ".ts", ".m4v", ".webm", ".avi")
MNT = "/opt/embytg/mnt/embytg"
TGDB = "/opt/embytg/pipeline/tg.db"
LDB = "/var/lib/docker/volumes/embytg_embydata/_data/data/library.db"


def q(s):
    return "'" + str(s).replace("'", "''") + "'"


def psql(sql):
    p = subprocess.run(PSQL, input=sql, capture_output=True, text=True, timeout=300)
    if p.returncode != 0:
        raise RuntimeError((p.stderr or "").strip()[:400])
    return [ln.split("\x01") for ln in p.stdout.splitlines() if ln.strip()]


TREE_SQL = """with recursive p as (
  select id, name::text path, parent_id, status, kind, 0 d from files
   where parent_id is null and kind='folder'
  union all
  select f.id, p.path||'/'||f.name, f.parent_id, f.status, f.kind, p.d+1
    from files f join p on f.parent_id=p.id
   where f.kind='folder' and p.d<5)
select f.id, f.name, f.kind, f.status, f.size, p.path from files f join p on f.parent_id=p.id
 where p.path=%s and p.status='active' and f.status='active' order by f.kind desc, f.name;"""


def folder_id(path):
    parent, name = path.rsplit("/", 1)
    rows = psql(TREE_SQL % q(parent))
    return [r[0] for r in rows if r[2] == "folder" and r[1] == name]


def children(path):
    return [dict(id=r[0], name=r[1], kind=r[2], size=int(r[4] or 0))
            for r in psql(TREE_SQL % q(path))]


def dir_size(rel):
    r = psql("""with recursive p as (
        select id, name::text path, 0 d from files where parent_id is null and kind='folder'
        union all select f.id, p.path||'/'||f.name, p.d+1 from files f join p on f.parent_id=p.id
          where f.kind='folder' and f.status='active' and p.d<5)
        select coalesce(sum(f.size),0) from files f join p on f.parent_id=p.id
         where p.path=%s and f.status='active';""" % q(rel))
    return int(r[0][0]) if r else 0


def plan_one(pr):
    tmdb, src, dst = pr["tmdb"], pr["src"], pr["dst"]
    sids, dids = folder_id(src), folder_id(dst)
    if len(sids) != 1 or len(dids) != 1:
        raise RuntimeError("目录歧义：源 %d / 目标 %d 个" % (len(sids), len(dids)))
    p = dict(tmdb=tmdb, src=src, dst=dst, sid=sids[0], did=dids[0], moves=[], seasons=[])
    for n in children(src):
        if n["kind"] == "folder":
            if n["name"] not in p["seasons"]:
                p["seasons"].append(n["name"])
            for f in children(src + "/" + n["name"]):
                p["moves"].append(dict(id=f["id"], name=f["name"], kind=f["kind"], season=n["name"]))
        else:
            p["moves"].append(dict(id=n["id"], name=n["name"], kind=n["kind"], season=None))
    return p


def vfs_refresh(rel):
    body = json.dumps({"dir": rel})
    subprocess.run(["curl", "-sS", "-X", "POST", "http://127.0.0.1:5572/vfs/forget",
                    "-H", "Content-Type: application/json", "-d", body],
                   capture_output=True, timeout=90)
    r = subprocess.run(["curl", "-sS", "-X", "POST", "http://127.0.0.1:5572/vfs/refresh",
                        "-H", "Content-Type: application/json",
                        "-d", json.dumps({"dir": rel, "recursive": "true"})],
                       capture_output=True, text=True, timeout=180)
    ok = '"OK"' in (r.stdout or "")
    if not ok:
        print("   ⚠ vfs refresh 未确认 %s: %s" % (rel, (r.stdout or r.stderr or "")[:100]))
    return ok


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--pairs", required=True)
    ap.add_argument("--apply", action="store_true")
    a = ap.parse_args()
    pairs = json.load(open(a.pairs, encoding="utf-8"))
    plans = [plan_one(pr) for pr in pairs]
    for p in plans:
        vids = [m for m in p["moves"] if m["name"].lower().endswith(VID_EXT)]
        print("== %s → %s  季 %s  条目 %d（视频 %d）" % (p["src"], p["dst"], p["seasons"],
                                                    len(p["moves"]), len(vids)))
    if not a.apply:
        print("[dry] 未改动")
        return 0

    journal = dict(ts=time.strftime("%Y%m%d_%H%M%S"), pairs=[])
    jpath = "/tmp/embytg-1412/merge_journal_%s.json" % journal["ts"]

    for p in plans:
        names = {m["name"] for m in p["moves"] if m["kind"] == "file"}
        for s in p["seasons"]:
            for f in children(p["dst"] + "/" + s):
                if f["name"] in names:
                    raise RuntimeError("目标已存在同名文件，拒绝: %s/%s" % (s, f["name"]))
        uid = psql("select user_id from files where id=%s" % q(p["sid"]))[0][0]
        stmts, season_ids, new_folders = [], {}, []
        for s in p["seasons"]:
            cand = folder_id(p["dst"] + "/" + s)
            if cand:
                season_ids[s] = cand[0]
            else:
                nid = str(uuid.uuid4())
                season_ids[s] = nid
                new_folders.append(nid)
                stmts.append("insert into files(id,user_id,parent_id,name,kind,size,mod_time,generation,status,created_at,updated_at)"
                             " values('%s','%s','%s',%s,'folder',0,now(),1,'active',now(),now());"
                             % (nid, uid, p["did"], q(s)))
        for m in p["moves"]:
            pid = season_ids[m["season"]] if m["season"] else p["did"]
            stmts.append("update files set parent_id='%s', updated_at=now() where id='%s';" % (pid, m["id"]))
        stmts.append("update files set status='trashed', deleted_at=now(), updated_at=now()"
                     " where parent_id='%s' and status='active';" % p["sid"])
        stmts.append("update files set status='trashed', deleted_at=now(), updated_at=now()"
                     " where id='%s';" % p["sid"])
        psql("\n".join(stmts))
        sz = []
        for s in p["seasons"]:
            sz.append("update files set size=%d where id='%s';" % (dir_size(p["dst"] + "/" + s), season_ids[s]))
        sz.append("update files set size=%d where id='%s';" % (dir_size(p["dst"]), p["did"]))
        psql("\n".join(sz))
        print("   ✔ teldrive 行搬家 %s（新建季目录 %d）" % (p["src"], len(new_folders)))
        journal["pairs"].append(dict(tmdb=p["tmdb"], src=p["src"], dst=p["dst"], sid=p["sid"],
                                     new_folders=new_folders, seasons=p["seasons"],
                                     moves=[m["id"] for m in p["moves"]]))
        json.dump(journal, open(jpath, "w", encoding="utf-8"), ensure_ascii=False, indent=1)

        c = sqlite3.connect(TGDB, timeout=60)
        try:
            n = 0
            for m in p["moves"]:
                if m["kind"] != "file" or not m["name"].lower().endswith(VID_EXT):
                    continue
                old_rel = "%s/%s/%s" % (p["src"], m["season"], m["name"])
                new_rel = "%s/%s/%s" % (p["dst"], m["season"], m["name"])
                n += c.execute("update resource_state set rel=?, path=?, lib=? where rel=?",
                               (new_rel, MNT + "/" + new_rel, p["dst"].rsplit("/", 1)[0], old_rel)).rowcount
                c.execute("update subs_emb set rel=? where rel=?", (new_rel, old_rel))
                c.execute("update read_verify set path=? where path=?", (MNT + "/" + new_rel, MNT + "/" + old_rel))
            c.commit()
            print("   ✔ 台账迁移 %d 行" % n)
        finally:
            c.close()
        vfs_refresh(p["dst"])
        vfs_refresh(p["src"])

    # Emby：删旧 Series 子树（库行，绝不走 API DELETE）
    c = sqlite3.connect("file:%s?mode=ro" % LDB, uri=True, timeout=30)
    kill = []
    for p in plans:
        rows = c.execute("select Id from MediaItems where type=6 and Path like ?",
                         ("/mnt/embytg/" + p["src"] + "%",)).fetchall()
        for (sid,) in rows:
            kill.append(sid)
            kill += [r[0] for r in c.execute("select Id from MediaItems where SeriesId=?", (sid,))]
            kill += [r[0] for r in c.execute("select Id from MediaItems where ParentId=?", (sid,))]
    kill = sorted(set(kill))
    c.close()
    print("   Emby 待删条目 %d（旧 Series 子树）" % len(kill))
    if kill:
        sys.path.insert(0, "/opt/embytg/pipeline")
        import clean_dup_items as CD
        print("   ", CD.delete_items_by_id(kill))

    sys.path.insert(0, "/opt/embytg/pipeline")
    import emby_scan as ES
    new_rels = []
    for p in plans:
        for m in p["moves"]:
            if m["kind"] == "file" and m["name"].lower().endswith(VID_EXT):
                new_rels.append("%s/%s/%s" % (p["dst"], m["season"], m["name"]))
    r = ES.scan_paths(new_rels)
    print("   送扫 %d 条 → Created %s / Refreshed %s / PathNotFound %s"
          % (len(new_rels), r.get("Created"), r.get("Refreshed"), r.get("PathNotFound")))
    print("journal →", jpath)
    return 0


if __name__ == "__main__":
    sys.exit(main())
