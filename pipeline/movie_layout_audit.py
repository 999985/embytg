#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""Read-only audit and dry planning for the two supported movie layouts."""
from __future__ import annotations

import argparse
import json
import os
import sqlite3
import sys
from collections import Counter, defaultdict

HERE = os.path.dirname(os.path.abspath(__file__))
DB = os.path.join(HERE, "tg.db")
if HERE not in sys.path:
    sys.path.insert(0, HERE)

from movie_layout import parse_movie_rel


def audit():
    con = sqlite3.connect(f"file:{DB}?mode=ro", uri=True, timeout=30)
    con.row_factory = sqlite3.Row
    rows = [dict(r) for r in con.execute(
        "select rel,tmdb,title,lib,size,emby_item from resource_state "
        "where kind='movie' order by rel")]
    con.close()

    layouts = Counter()
    folders = defaultdict(list)
    tmdb_folders = defaultdict(set)
    malformed = []
    lib_mismatch = []
    for row in rows:
        parsed = parse_movie_rel(row["rel"])
        if not parsed:
            malformed.append(row["rel"])
            continue
        layouts[parsed["mode"]] += 1
        folders[parsed["folder"]].append(row)
        if parsed["tmdb"] and int(row["tmdb"] or 0) != parsed["tmdb"]:
            malformed.append(row["rel"])
        expected_lib = f"Movies/{parsed['genre']}" if parsed["mode"] == "genre_title" else "Movies"
        if row["lib"] != expected_lib:
            lib_mismatch.append({"rel": row["rel"], "lib": row["lib"], "expected": expected_lib})
        tmdb_folders[int(row["tmdb"] or 0)].add(parsed["folder"])

    root_targets = defaultdict(set)
    for folder, items in folders.items():
        anchor = folder.rsplit("/", 1)[-1]
        root_targets[f"Movies/{anchor}"].add(folder)
    collisions = {k: sorted(v) for k, v in root_targets.items() if len(v) > 1}
    multi_version = {
        folder: len(items) for folder, items in folders.items() if len(items) > 1
    }
    duplicate_tmdb_folders = {
        str(k): sorted(v) for k, v in tmdb_folders.items()
        if k and len(v) > 1
    }
    return {
        "movie_rows": len(rows),
        "distinct_tmdb": len({int(r["tmdb"]) for r in rows if r["tmdb"]}),
        "title_folders": len(folders),
        "layouts": dict(layouts),
        "malformed_paths": malformed,
        "lib_mismatch": lib_mismatch,
        "root_target_folders": len(root_targets),
        "cross_source_root_collisions": collisions,
        "multi_version_folders": multi_version,
        "duplicate_tmdb_across_folders": duplicate_tmdb_folders,
    }


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--json", default="")
    a = ap.parse_args()
    result = audit()
    text = json.dumps(result, ensure_ascii=False, indent=1)
    print(text)
    if a.json:
        with open(a.json, "w", encoding="utf-8") as fh:
            fh.write(text + "\n")
    return 0 if not result["malformed_paths"] and not result["lib_mismatch"] and not result["cross_source_root_collisions"] and not result["duplicate_tmdb_across_folders"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
