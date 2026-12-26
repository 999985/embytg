#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""Guarded migration for a legacy movie folder containing multiple versions.

This path moves one complete Teldrive folder to Movies/<title>/ while keeping
all versions in one folder. It deliberately does not delete old Emby items.
Those rows are recorded for the reviewed library.db cleanup worker.
"""
from __future__ import annotations

import argparse
import json
import os
import sqlite3
import subprocess
import sys
import time
import urllib.parse
import urllib.request
from pathlib import Path

HERE = Path(__file__).resolve().parent
DB = HERE / "tg.db"
BACKUPS = HERE / "backups"
STATE = HERE / "state" / "movie_cleanup_pending.jsonl"
PREFIX = "/mnt/embytg"
MNT = "/opt/embytg/mnt/embytg"

if str(HERE) not in sys.path:
    sys.path.insert(0, str(HERE))

import movie_root_migrate_one as M
from movie_layout import parse_movie_rel


def _json(value):
    return json.dumps(value, ensure_ascii=False, indent=1)


def _folder_from_rel(rel_folder: str) -> str:
    folder = str(rel_folder or "").strip().strip("/")
    parsed = parse_movie_rel(folder + "/__movie__.mp4")
    if not parsed or parsed.get("mode") != "genre_title":
        raise RuntimeError("--rel-folder must be a legacy Movies/<genre>/<title> folder")
    return parsed["folder"]


def _legacy_rows(folder: str):
    con = sqlite3.connect(f"file:{DB}?mode=ro", uri=True, timeout=30)
    con.row_factory = sqlite3.Row
    try:
        rows = [dict(row) for row in con.execute(
            "select * from resource_state where kind='movie' and rel like ?",
            (folder + "/%",),
        )]
    finally:
        con.close()
    rows = [row for row in rows if str(row.get("rel") or "").rsplit("/", 1)[0] == folder]
    rows.sort(key=lambda row: str(row.get("rel") or ""))
    if len(rows) < 2:
        raise RuntimeError("multi-version folder must have at least two resource_state rows: %s (%d)" % (folder, len(rows)))
    tmdbs = {str(row.get("tmdb") or "") for row in rows}
    if len(tmdbs) != 1 or "" in tmdbs:
        raise RuntimeError("resource_state rows do not share one TMDB: %s" % sorted(tmdbs))
    if any(str(row.get("stage") or "") != "emby" for row in rows):
        raise RuntimeError("all resource_state rows must be stage=emby")
    return rows, int(next(iter(tmdbs)))


def _folder_for_tmdb(tmdb: int) -> str:
    con = sqlite3.connect(f"file:{DB}?mode=ro", uri=True, timeout=30)
    try:
        rows = con.execute(
            "select rel from resource_state where kind='movie' and tmdb=? and rel like 'Movies/%/%/%'",
            (int(tmdb),),
        ).fetchall()
    finally:
        con.close()
    folders = sorted({str(rel).rsplit("/", 1)[0] for (rel,) in rows})
    if len(folders) != 1:
        raise RuntimeError("--tmdb must resolve to one legacy folder: tmdb=%s folders=%s" % (tmdb, folders))
    return _folder_from_rel(folders[0])


def _snapshot_db(folder: str, tmdb: int, old_items):
    old_ids = {str(item.get("Id") or "") for item in old_items if item.get("Id")}
    con = sqlite3.connect(f"file:{DB}?mode=ro", uri=True, timeout=30)
    con.row_factory = sqlite3.Row
    try:
        resource = [dict(row) for row in con.execute(
            "select * from resource_state where kind='movie' and rel like ?",
            (folder + "/%",),
        ) if str(row["rel"] or "").rsplit("/", 1)[0] == folder]
        read_verify = [dict(row) for row in con.execute(
            "select * from read_verify where path=? or path like ?",
            (folder + "/%", folder + "/%"),
        )]
        catalog = [dict(row) for row in con.execute(
            "select * from catalog where kind='movie' and tmdb_id=?", (tmdb,)
        )]
        subs = []
        if old_ids:
            marks = ",".join("?" for _ in old_ids)
            subs.extend(dict(row) for row in con.execute(
                "select * from subs_emb where item_id in (%s)" % marks,
                tuple(sorted(old_ids)),
            ))
        rels = {str(row.get("rel") or "") for row in resource}
        if rels:
            marks = ",".join("?" for _ in rels)
            subs.extend(dict(row) for row in con.execute(
                "select * from subs_emb where rel in (%s)" % marks,
                tuple(sorted(rels)),
            ))
        unique_subs = {}
        for row in subs:
            key = row.get("rowid")
            if key is None:
                key = (row.get("item_id"), row.get("rel"))
            unique_subs[key] = row
        return {"resource_state": resource, "read_verify": read_verify,
                "catalog": catalog, "subs_emb": list(unique_subs.values())}
    finally:
        con.close()


def _root_info(anchor: str):
    rows = M.psql("select id from files where parent_id is null and kind='folder' and name='Movies' and deleted_at is null")
    if len(rows) != 1:
        raise RuntimeError("Movies root is not unique")
    root_id = rows[0][0]
    target_rows = M.psql("select id from files where parent_id=%s and kind='folder' and name=%s and deleted_at is null" % (M.q(root_id), M.q(anchor)))
    if target_rows:
        raise RuntimeError("Teldrive root target already exists: Movies/%s" % anchor)
    return root_id


def _old_items(rows):
    items = []
    for row in rows:
        item_id = str(row.get("emby_item") or "")
        if not item_id:
            raise RuntimeError("resource_state row has no emby_item: %s" % row.get("rel"))
        item = M.emby_item(item_id)
        if not item:
            raise RuntimeError("old Emby item is missing: %s" % item_id)
        expected = PREFIX + "/" + str(row["rel"])
        got_path = str(item.get("Path") or "")
        got_tmdb = str((item.get("ProviderIds") or {}).get("Tmdb") or "")
        if got_path != expected or got_tmdb != str(row["tmdb"]):
            raise RuntimeError("old Emby item mismatch id=%s path=%s tmdb=%s" % (item_id, got_path, got_tmdb))
        M.assert_all_user_state_clear(item_id, row["tmdb"])
        items.append(item)
    return items


def _plan(folder: str):
    rows, tmdb = _legacy_rows(folder)
    parsed = parse_movie_rel(str(rows[0]["rel"]))
    if not parsed or parsed.get("mode") != "genre_title":
        raise RuntimeError("legacy folder path cannot be parsed: %s" % folder)
    anchor = parsed["anchor"]
    new_dir = "Movies/" + anchor
    old_items = _old_items(rows)
    tree = M.tree_snapshot(folder)
    root_id = _root_info(anchor)
    snap = _snapshot_db(folder, tmdb, old_items)
    for row in rows:
        target = MNT + "/" + new_dir + "/" + str(row["rel"]).rsplit("/", 1)[-1]
        if os.path.exists(target):
            raise RuntimeError("root target file already exists: %s" % target)
    return {
        "folder": folder,
        "new_dir": new_dir,
        "anchor": anchor,
        "tmdb": tmdb,
        "rows": rows,
        "old_items": old_items,
        "tree": tree,
        "root_id": root_id,
        "db": snap,
    }


def _write_plan(plan, prefix="movie_root_multi_preflight"):
    stamp = time.strftime("%Y%m%d_%H%M%S") + "_%06d" % int((time.time() % 1) * 1000000)
    out_dir = BACKUPS / (prefix + "_" + stamp + "_" + str(plan["tmdb"]))
    out_dir.mkdir(parents=True, exist_ok=True)
    serial = dict(plan)
    serial["rows"] = [dict(row) for row in plan["rows"]]
    serial["old_items"] = plan["old_items"]
    (out_dir / "snapshot.json").write_text(_json(serial) + "\n", encoding="utf-8")
    return out_dir


def _wait_tree_visibility(plan, moved=True):
    old_files = [MNT + "/" + str(row["rel"]) for row in plan["rows"]]
    new_files = [MNT + "/" + plan["new_dir"] + "/" + str(row["rel"]).rsplit("/", 1)[-1] for row in plan["rows"]]
    deadline = time.time() + 180
    while time.time() < deadline:
        old_ok = all(not os.path.exists(path) for path in old_files) if moved else all(os.path.exists(path) for path in old_files)
        new_ok = all(os.path.exists(path) for path in new_files) if moved else all(not os.path.exists(path) for path in new_files)
        if old_ok and new_ok:
            return
        time.sleep(2)
    raise RuntimeError("VFS old/new visibility check failed")


def _stage2(plan, new_items):
    rows = plan["rows"]
    subs = plan["db"]["subs_emb"]
    new_by_rel = {rel: item for rel, item in new_items.items()}
    def apply(con):
        for row in rows:
            old_rel = str(row["rel"])
            new_rel = plan["new_dir"] + "/" + old_rel.rsplit("/", 1)[-1]
            item = new_by_rel.get(new_rel)
            if not item:
                raise RuntimeError("new Emby item missing for %s" % new_rel)
            result = con.execute(
                "update resource_state set emby_item=?,emby_at=?,stage='emby' where rel=?",
                (str(item["Id"]), int(time.time()), new_rel),
            )
            if result.rowcount != 1:
                raise RuntimeError("resource_state target row is not unique: %s (%d)" % (new_rel, result.rowcount))
        seen = set()
        for sub in subs:
            old_rel = str(sub.get("rel") or "")
            target_rel = M.remap_path(old_rel, plan["folder"], plan["new_dir"])
            if not target_rel or target_rel in seen:
                raise RuntimeError("subs_emb target is duplicated or empty: %s" % target_rel)
            seen.add(target_rel)
            item = new_by_rel.get(target_rel)
            if not item:
                raise RuntimeError("subs_emb target has no new Emby item: %s" % target_rel)
            candidates = con.execute("select rowid from subs_emb where rel=?", (target_rel,)).fetchall()
            if len(candidates) != 1:
                raise RuntimeError("subs_emb target row is not unique: %s (%d)" % (target_rel, len(candidates)))
            con.execute("update subs_emb set item_id=? where rowid=?", (str(item["Id"]), candidates[0][0]))
    M.tg_tx(apply)


def _restore_db(plan, new_items=None):
    """Restore the complete pre-move snapshot without single-version path mapping."""
    old_dir = plan["folder"]
    new_dir = plan["new_dir"]
    snap = plan["db"]
    rows = plan["rows"]
    def apply(con):
        target_rels = [new_dir + "/" + str(row["rel"]).rsplit("/", 1)[-1] for row in rows]
        for rel in target_rels:
            con.execute("delete from resource_state where rel=?", (rel,))
        for row in snap.get("resource_state") or []:
            cols = list(row.keys())
            con.execute("insert or replace into resource_state(%s) values(%s)" %
                        (",".join(cols), ",".join("?" for _ in cols)),
                        tuple(row[col] for col in cols))

        old_paths = {str(row.get("path") or "") for row in snap.get("read_verify") or []}
        new_paths = {M.remap_path(path, old_dir, new_dir) for path in old_paths}
        for path in new_paths:
            con.execute("delete from read_verify where path=?", (path,))
        for row in snap.get("read_verify") or []:
            cols = list(row.keys())
            con.execute("insert or replace into read_verify(%s) values(%s)" %
                        (",".join(cols), ",".join("?" for _ in cols)),
                        tuple(row[col] for col in cols))

        catalog_rows = snap.get("catalog") or []
        for row in catalog_rows:
            con.execute("delete from catalog where tmdb_id=? and kind=?",
                        (row.get("tmdb_id"), row.get("kind")))
        for row in catalog_rows:
            cols = list(row.keys())
            con.execute("insert into catalog(%s) values(%s)" %
                        (",".join(cols), ",".join("?" for _ in cols)),
                        tuple(row[col] for col in cols))

        subs_rows = snap.get("subs_emb") or []
        new_sub_rels = {M.remap_path(str(row.get("rel") or ""), old_dir, new_dir)
                        for row in subs_rows if row.get("rel")}
        new_sub_ids = set()
        for item in (new_items or {}).values():
            if item.get("Id"):
                new_sub_ids.add(str(item["Id"]))
        for rel in new_sub_rels:
            con.execute("delete from subs_emb where rel=?", (rel,))
        for item_id in new_sub_ids:
            con.execute("delete from subs_emb where item_id=?", (item_id,))
        for row in subs_rows:
            cols = list(row.keys())
            con.execute("insert into subs_emb(%s) values(%s)" %
                        (",".join(cols), ",".join("?" for _ in cols)),
                        tuple(row[col] for col in cols))
    M.tg_tx(apply)


def stream_206_explicit(item_id, media_source_id):
    """Probe one exact Emby media source with a Range request."""
    base, token = M.emby_config()
    params = urllib.parse.urlencode({
        "static": "true",
        "MediaSourceId": str(media_source_id),
        "api_key": token,
    })
    url = "%s/Videos/%s/stream?%s" % (
        base,
        urllib.parse.quote(str(item_id)),
        params,
    )
    request = urllib.request.Request(
        url,
        headers={"Range": "bytes=0-1023", "X-Emby-Token": token},
    )
    try:
        with urllib.request.urlopen(request, timeout=60) as response:
            response.read(64)
            return response.status == 206
    except Exception:
        return False


def _stream_206_with_wait(item_id, dirs, probe=None):
    """Retry a cold Range probe while refreshing the mounted target directories."""
    probe = probe or (lambda: M.stream_206(item_id))
    if probe():
        return True
    refresh_dirs = ["/Movies"]
    for directory in dirs or []:
        value = str(directory or "").strip().strip("/")
        if value:
            refresh_dirs.append("/" + value)
    for _ in range(12):
        M.refresh_dirs(*refresh_dirs)
        time.sleep(10)
        if probe():
            return True
    return False


def _stream_206_for_item(item, dirs):
    """Use the media source whose path exactly matches the Emby item path."""
    item_id = str(item.get("Id") or "")
    item_path = str(item.get("Path") or "")
    matches = [
        source for source in (item.get("MediaSources") or [])
        if str(source.get("Path") or "") == item_path and source.get("Id")
    ]
    if len(matches) != 1 or not item_id:
        return False
    source_id = str(matches[0]["Id"])
    return _stream_206_with_wait(
        item_id,
        dirs,
        probe=lambda: stream_206_explicit(item_id, source_id),
    )


def _run_checks():
    c1 = subprocess.run([sys.executable, str(HERE / "pertitle_c1_gate.py"), "--json"], cwd=HERE, capture_output=True, text=True, timeout=240)
    c1_value = None
    c1_output = (c1.stdout or "").strip()
    try:
        candidate = json.loads((c1.stdout or "").strip())
    except json.JSONDecodeError:
        candidate = None
    if isinstance(candidate, dict):
        c1_value = candidate
    if c1_value is None:
        c1_text = c1_output.splitlines()
        for line in reversed(c1_text):
            try:
                candidate = json.loads(line)
            except json.JSONDecodeError:
                continue
            if isinstance(candidate, dict):
                c1_value = candidate
                break
    if not c1_value or not c1_value.get("pass"):
        raise RuntimeError("movie C1 failed: %s" % ((c1.stdout or c1.stderr)[-2000:]))
    audit = subprocess.run([sys.executable, str(HERE / "movie_layout_audit.py")], cwd=HERE, capture_output=True, text=True, timeout=240)
    if audit.returncode:
        raise RuntimeError("movie layout audit failed: %s" % ((audit.stdout or audit.stderr)[-2000:]))
    try:
        audit_value = json.loads(audit.stdout)
    except json.JSONDecodeError as exc:
        raise RuntimeError("movie layout audit returned invalid JSON: %s" % exc)
    if audit_value.get("malformed_paths") or audit_value.get("duplicate_tmdb_across_folders") or audit_value.get("cross_source_root_collisions"):
        raise RuntimeError("movie layout audit found conflicts: %s" % _json(audit_value))
    return c1_value, audit_value


def _truncate_cleanup(path, offset):
    if offset is None or not path.exists():
        return
    try:
        with path.open("r+b") as fh:
            fh.truncate(offset)
    except OSError:
        pass


def _append_cleanup(plan):
    STATE.parent.mkdir(parents=True, exist_ok=True)
    offset = STATE.stat().st_size if STATE.exists() else 0
    for item in plan["old_items"]:
        M.record_cleanup_pending(item.get("Id"), item.get("Path"), plan["tmdb"], "old_item_after_root_move")
    return offset


def apply_plan(plan):
    if os.environ.get("EMBYTG_MOVIE_MIGRATION") != "enabled":
        raise RuntimeError("apply disabled: set EMBYTG_MOVIE_MIGRATION=enabled after review")
    if not M.playback_allowed():
        raise RuntimeError("playback gate denied migration")
    for row in plan["rows"]:
        blocked = M.active_movie_mutation(str(row["rel"]))
        if blocked:
            raise RuntimeError("active claim touches movie: %s" % blocked)
    backup_dir = _write_plan(plan, prefix="movie_root_multi")
    batch_backup = ""
    if os.environ.get("EMBYTG_MOVIE_BATCH_BACKUP") == "1":
        batch_backup = os.environ.get("EMBYTG_MOVIE_BATCH_DB_BACKUP", "").strip()
    item_db = backup_dir / "tg.db"
    if batch_backup and os.path.isfile(batch_backup):
        M.link_batch_db_backup(batch_backup, str(item_db))
    else:
        M.sqlite_backup(str(item_db))
    moved = False
    db1 = False
    cleanup_offset = None
    new_items = {}
    discovered_items = {}
    try:
        tree = plan["tree"]
        M.move_folder(tree["folder_id"], tree["old_parent_id"], plan["root_id"])
        moved = True
        M.refresh_dirs("/Movies/" + plan["folder"].split("/", 2)[1], "/Movies/" + plan["folder"], "/Movies/" + plan["new_dir"] , "/Movies")
        _wait_tree_visibility(plan)
        M.stage1(plan["folder"], plan["new_dir"], plan["db"], plan["tmdb"])
        db1 = True
        M.compare_tree(tree, plan["new_dir"])
        scan_paths = [PREFIX + "/" + plan["new_dir"]]
        scan_paths.extend(PREFIX + "/" + plan["new_dir"] + "/" + str(row["rel"]).rsplit("/", 1)[-1]
                          for row in plan["rows"])
        previous_scan_verify_media = os.environ.get("EMBYTG_SCAN_VERIFY_MEDIA")
        os.environ["EMBYTG_SCAN_VERIFY_MEDIA"] = "0"
        try:
            M.emby_scan(scan_paths)
        finally:
            if previous_scan_verify_media is None:
                os.environ.pop("EMBYTG_SCAN_VERIFY_MEDIA", None)
            else:
                os.environ["EMBYTG_SCAN_VERIFY_MEDIA"] = previous_scan_verify_media
        deadline = time.time() + 240
        while time.time() < deadline:
            new_items = {}
            ready = True
            for row in plan["rows"]:
                new_rel = plan["new_dir"] + "/" + str(row["rel"]).rsplit("/", 1)[-1]
                exact = M.emby_exact(PREFIX + "/" + new_rel)
                if len(exact) != 1:
                    ready = False
                    break
                discovered_items[new_rel] = exact[0]
                item = M.wait_media_ready(str(exact[0]["Id"]))
                if str((item.get("ProviderIds") or {}).get("Tmdb") or "") != str(plan["tmdb"]):
                    raise RuntimeError("new Emby TMDB mismatch for %s" % new_rel)
                if not _stream_206_for_item(item, [plan["new_dir"]]):
                    raise RuntimeError("new Emby Range did not return 206 for %s" % new_rel)
                new_items[new_rel] = item
            if ready and len(new_items) == len(plan["rows"]):
                break
            time.sleep(3)
        if len(new_items) != len(plan["rows"]):
            raise RuntimeError("new Emby items were not unique after scan")
        _stage2(plan, new_items)
        cleanup_offset = STATE.stat().st_size if STATE.exists() else 0
        for item in plan["old_items"]:
            M.record_cleanup_pending(item.get("Id"), item.get("Path"), plan["tmdb"], "old_item_after_root_move")
        c1, audit = _run_checks()
        serial = {"ok": True, "backup": str(backup_dir), "tmdb": plan["tmdb"],
                  "old_items": [str(x.get("Id")) for x in plan["old_items"]],
                  "new_items": {key: str(value["Id"]) for key, value in new_items.items()},
                  "range": 206, "c1": c1, "layout": audit}
        print(_json(serial))
        return 0
    except Exception as exc:
        rollback_errors = []
        try:
            if moved:
                current = M.tree_snapshot(plan["new_dir"])
                M.compare_tree(plan["tree"], plan["new_dir"])
                M.restore_folder(plan["tree"]["folder_id"], plan["tree"]["old_parent_id"], plan["root_id"])
                M.refresh_dirs("/Movies/" + plan["folder"].split("/", 2)[1], "/Movies/" + plan["folder"], "/Movies/" + plan["new_dir"], "/Movies")
                _wait_tree_visibility(plan, moved=False)
        except Exception as rb:
            rollback_errors.append("teldrive=%s" % str(rb)[:300])
        try:
            if db1:
                _restore_db(plan, new_items)
        except Exception as rb:
            rollback_errors.append("sqlite=%s" % str(rb)[:300])
        if cleanup_offset is not None:
            _truncate_cleanup(STATE, cleanup_offset)
        rollback_items = {}
        for item in discovered_items.values():
            if item.get("Id"):
                rollback_items[str(item["Id"])] = item
        for item in new_items.values():
            if item.get("Id"):
                rollback_items[str(item["Id"])] = item
        for item in rollback_items.values():
            try:
                M.record_cleanup_pending(item.get("Id"), item.get("Path"), plan["tmdb"], "rollback_new_item_after_restore")
            except Exception as rb:
                rollback_errors.append("cleanup=%s" % str(rb)[:300])
        detail = "; ".join(rollback_errors) if rollback_errors else "ok"
        raise RuntimeError("multi-version migration failed: %s; rollback=%s" % (exc, detail))


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--rel-folder", default="")
    ap.add_argument("--tmdb", type=int, default=0)
    ap.add_argument("--apply", action="store_true")
    ap.add_argument("--dry-run", action="store_true")
    args = ap.parse_args()
    if bool(args.rel_folder) == bool(args.tmdb):
        raise SystemExit("choose exactly one of --rel-folder or --tmdb")
    folder = _folder_for_tmdb(args.tmdb) if args.tmdb else _folder_from_rel(args.rel_folder)
    with M.migration_lock():
        with M.movie_mutation_lock():
            plan = _plan(folder)
            if not args.apply:
                out = {"ok": True, "apply": False, "folder": plan["folder"], "new_dir": plan["new_dir"],
                       "tmdb": plan["tmdb"], "rows": [dict(row) for row in plan["rows"]],
                       "old_items": [{"Id": item.get("Id"), "Path": item.get("Path")} for item in plan["old_items"]],
                       "tree_folder_id": plan["tree"]["folder_id"], "tree_files": len(plan["tree"].get("children") or []),
                       "tree_size": plan["tree"].get("folder_size"), "root_id": plan["root_id"]}
                print(_json(out))
                return 0
            return apply_plan(plan)


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except Exception as exc:
        print(_json({"ok": False, "error": str(exc)}), file=sys.stderr)
        raise SystemExit(1)
