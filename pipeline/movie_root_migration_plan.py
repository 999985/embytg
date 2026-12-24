#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""Dry-only planner for moving movie title folders under Movies/.

This tool deliberately has no apply mode. It records the exact folder and file
mapping that a future transactional mover must use after Emby's single-root
library cutover has been tested.
"""
from __future__ import annotations

import argparse
import json
import os
import sqlite3
import subprocess
import sys
from collections import defaultdict

HERE = os.path.dirname(os.path.abspath(__file__))
DB = os.path.join(HERE, "tg.db")
if HERE not in sys.path:
    sys.path.insert(0, HERE)
from movie_layout import parse_movie_rel

PSQL = ["docker", "exec", "-i", "teldrive-postgres", "psql", "-U", "teldrive",
        "-d", "teldrive", "-Atq", "-F", "\x01", "-v", "ON_ERROR_STOP=1"]


def psql(sql: str):
    # Send SQL through stdin so a full-library folder list does not exceed
    # execve's argument-size limit.
    p = subprocess.run(PSQL, input=sql, capture_output=True, text=True, timeout=300)
    if p.returncode:
        raise RuntimeError((p.stderr or p.stdout).strip()[:500])
    return [line.split("\x01") for line in p.stdout.splitlines() if line.strip()]


def q(value):
    return "'" + str(value).replace("'", "''") + "'"


def target_plan(limit: int = 0):
    con = sqlite3.connect(f"file:{DB}?mode=ro", uri=True, timeout=30)
    con.row_factory = sqlite3.Row
    rows = [dict(r) for r in con.execute(
        "select rel,tmdb,title,lib,size,emby_item from resource_state "
        "where kind='movie' order by rel")]
    con.close()
    by_folder = defaultdict(list)
    malformed = []
    for row in rows:
        parsed = parse_movie_rel(row["rel"])
        if not parsed or parsed["mode"] != "genre_title":
            malformed.append(row["rel"])
            continue
        by_folder[parsed["folder"]].append((row, parsed))

    plans = []
    for old_folder, items in sorted(by_folder.items()):
        anchor = old_folder.rsplit("/", 1)[-1]
        new_folder = f"Movies/{anchor}"
        plans.append({
            "old_folder": old_folder,
            "new_folder": new_folder,
            "genre": old_folder.split("/")[1],
            "tmdb": int(items[0][1]["tmdb"]),
            "files": [
                {"old_rel": row["rel"], "new_rel": f"{new_folder}/{row['rel'].rsplit('/', 1)[-1]}",
                 "size": int(row["size"] or 0), "emby_item": row["emby_item"]}
                for row, _ in items
            ],
        })
    if limit:
        plans = plans[:limit]
    return plans, malformed


def enrich_teldrive(plans):
    if not plans:
        return
    names = [p["old_folder"] for p in plans]
    sql = "with recursive tree as ("           " select id,parent_id,name::text path,kind,size,status from files "           " where parent_id is null and kind='folder' and deleted_at is null"           " union all select f.id,f.parent_id,t.path||'/'||f.name,f.kind,f.size,f.status"           " from files f join tree t on f.parent_id=t.id where f.deleted_at is null) "           " select id,parent_id,path,kind,size,status from tree where path like 'Movies/%' "
    rows = psql(sql)
    by_path = {r[2]: r for r in rows if r[2] in set(names)}
    folder_ids = [r[0] for r in by_path.values()]
    children_by_parent = defaultdict(list)
    parts_by_file = defaultdict(list)
    if folder_ids:
        children = psql("select id,parent_id,name,kind,size,status from files where parent_id in (%s) order by parent_id,name" % ",".join(q(x) for x in folder_ids))
        child_ids = [r[0] for r in children if r[3] == "file"]
        for row in children:
            children_by_parent[row[1]].append(row)
        if child_ids:
            parts = psql("select file_id,part_no,message_id,plain_size from file_parts where file_id in (%s) order by file_id,part_no" % ",".join(q(x) for x in child_ids))
            for row in parts:
                parts_by_file[row[0]].append(row)
    for plan in plans:
        folder = by_path.get(plan["old_folder"])
        plan["teldrive"] = {"folder_id": folder[0] if folder else "",
                             "old_parent_id": folder[1] if folder else "",
                             "folder_size": int(folder[4] or 0) if folder else 0,
                             "children": []}
        if not folder:
            plan["blocked"] = ["teldrive_source_folder_missing"]
            continue
        for child in children_by_parent.get(folder[0], []):
            plan["teldrive"]["children"].append({
                "id": child[0], "name": child[2], "kind": child[3], "size": int(child[4] or 0),
                "status": child[5],
                "parts": [{"part_no": int(x[1]), "message_id": int(x[2]), "plain_size": int(x[3])}
                          for x in parts_by_file.get(child[0], [])],
            })


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--limit", type=int, default=0)
    ap.add_argument("--json", default="")
    ap.add_argument("--apply", action="store_true",
                    help="迁移影片目录（严格单批，需 EMBYTG_MOVIE_MIGRATION=enabled）")
    ap.add_argument("--batch", type=int, default=1)
    a = ap.parse_args()
    if a.apply:
        raise SystemExit("apply is disabled until Emby cutover is prepared and code review is complete")
    plans, malformed = target_plan(a.limit)
    enrich_teldrive(plans)
    targets = {}
    for plan in plans:
        targets.setdefault(plan["new_folder"], []).append(plan["old_folder"])
        plan["blocked"] = list(plan.get("blocked") or [])
        if plan["new_folder"] in targets and len(targets[plan["new_folder"]]) > 1:
            plan["blocked"].append("root_target_collision")
        plan["blocked"].append("emby_root_library_not_verified")
        plan["blocked"].append("apply_disabled_in_code")
    result = {
        "apply_supported": False,
        "reason": "Emby root library cutover and item/userdata retention are not verified",
        "movie_title_folders": len(plans),
        "malformed_paths": malformed,
        "cross_genre_target_collisions": sum(1 for v in targets.values() if len(v) > 1),
        "multi_version_folders": sum(1 for p in plans if len(p["files"]) > 1),
        "plans": plans,
    }
    text = json.dumps(result, ensure_ascii=False, indent=1)
    print(text)
    if a.json:
        with open(a.json, "w", encoding="utf-8") as fh:
            fh.write(text + "\n")
    return 0 if not malformed and not result["cross_genre_target_collisions"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
