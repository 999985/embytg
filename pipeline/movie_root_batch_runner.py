#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""Serial, guarded runner for the transactional movie root migration."""
from __future__ import annotations

import argparse
import fcntl
import hashlib
import importlib.util
import json
import os
import sqlite3
import subprocess
import sys
import time
import urllib.parse
from datetime import datetime, timezone
from pathlib import Path

HERE = Path(__file__).resolve().parent
DB = HERE / "tg.db"
MIGRATION = HERE / "movie_root_migrate_one.py"
C1 = HERE / "pertitle_c1_gate.py"
LAYOUT = HERE / "movie_layout_audit.py"
PLAYBACK_GATE = HERE / "playback_upload_gate.py"
RUN_LOCK = Path("/run/embytg-movie-root-batch.lock")
LOG = HERE / "logs" / "movie_root_batch_runner.jsonl"
RETRY_COOLDOWN_SEC = 3600
# 2026-12-27 E707: 单部迁移失败不再打死整批/定时器——失败 rel 由 recent_rel_block 冷却 1h，
# 继续下一部；连续 N 部失败才停（防整站故障热循环）。
MAX_CONSECUTIVE_FAILURES = int(os.environ.get("EMBYTG_MOVIE_MAX_CONSECUTIVE_FAILURES", "3"))


def load_migrator():
    spec = importlib.util.spec_from_file_location("movie_root_migrate_one_batch", MIGRATION)
    if spec is None or spec.loader is None:
        raise RuntimeError("cannot load movie_root_migrate_one.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def prepare_batch_backup(migrator, max_items):
    if os.environ.get("EMBYTG_MOVIE_BATCH_BACKUP") != "1":
        return None
    # Keep one stable baseline. A completed replacement is written through a
    # temporary file, so a failed backup leaves the previous baseline intact
    # and repeated oneshot runs do not accumulate 618MB directories.
    # The baseline itself is outside movie_root_one_* and remains intact.
    # Old per-item copies are pruned only after the new baseline is verified.
    backup_dir = HERE / "backups" / "movie_root_batch_current"
    backup_dir.mkdir(parents=True, exist_ok=True)
    db_path = backup_dir / "tg.db"
    manifest_path = backup_dir / "manifest.json"
    temp_db = backup_dir / ("tg.db.tmp.%s" % os.getpid())
    temp_manifest = backup_dir / ("manifest.json.tmp.%s" % os.getpid())
    try:
        for path in (temp_db, temp_manifest):
            try:
                path.unlink()
            except FileNotFoundError:
                pass
        migrator.sqlite_backup(str(temp_db))
        digest = hashlib.sha256()
        with temp_db.open("rb") as fh:
            for chunk in iter(lambda: fh.read(1024 * 1024), b""):
                digest.update(chunk)
        manifest = {
            "created_at": datetime.now(timezone.utc).isoformat(),
            "pid": os.getpid(),
            "max_items": int(max_items),
            "database": str(db_path),
            "size": temp_db.stat().st_size,
            "sha256": digest.hexdigest(),
        }
        temp_manifest.write_text(
            json.dumps(manifest, ensure_ascii=False, indent=1) + "\n",
            encoding="utf-8",
        )
        os.replace(temp_db, db_path)
        os.replace(temp_manifest, manifest_path)
        migrator.prune_old_db_backups(keep=0)
    except Exception:
        for path in (temp_db, temp_manifest):
            try:
                path.unlink()
            except FileNotFoundError:
                pass
        raise
    return db_path
def write_log(event, **fields):
    LOG.parent.mkdir(parents=True, exist_ok=True)
    row = {"ts": datetime.now(timezone.utc).isoformat(), "event": event, **fields}
    with LOG.open("a", encoding="utf-8") as fh:
        fh.write(json.dumps(row, ensure_ascii=False) + "\n")
    print(json.dumps(row, ensure_ascii=False), flush=True)


def command_json(command, timeout=240, env=None, ok_codes=(0,)):
    proc = subprocess.run(command, cwd=HERE, capture_output=True, text=True, timeout=timeout, env=env)
    if proc.returncode not in tuple(ok_codes):
        raise RuntimeError("command failed rc=%d: %s\n%s" % (proc.returncode, " ".join(command), (proc.stderr or proc.stdout)[-2000:]))
    text = proc.stdout.strip()
    try:
        value = json.loads(text)
    except json.JSONDecodeError:
        lines = [line.strip() for line in text.splitlines() if line.strip()]
        value = None
        for line in reversed(lines):
            try:
                candidate = json.loads(line)
            except json.JSONDecodeError:
                continue
            if isinstance(candidate, dict):
                value = candidate
                break
        if value is None:
            raise RuntimeError("command returned no JSON: %s" % " ".join(command))
    if isinstance(value, dict):
        return value
    raise RuntimeError("command returned non-object JSON: %s" % " ".join(command))


def playback_status():
    proc = subprocess.run([sys.executable, str(PLAYBACK_GATE)], cwd=HERE,
                          capture_output=True, text=True, timeout=90)
    if proc.returncode not in (0, 75):
        raise RuntimeError("command failed rc=%d: %s\n%s" % (proc.returncode, " ".join([sys.executable, str(PLAYBACK_GATE)]), (proc.stderr or proc.stdout)[-2000:]))
    text = proc.stdout.strip()
    lines = [line.strip() for line in text.splitlines() if line.strip()]
    value = None
    for line in reversed(lines):
        try:
            candidate = json.loads(line)
        except json.JSONDecodeError:
            continue
        if isinstance(candidate, dict):
            value = candidate
            break
    if value is None:
        raise RuntimeError("playback gate returned no JSON: %s" % " ".join([sys.executable, str(PLAYBACK_GATE)]))
    return value


def played_tmdb(migrator):
    users = migrator.emby_users()
    if not users:
        return set()
    params = urllib.parse.urlencode({
        "Recursive": "true",
        "IncludeItemTypes": "Movie",
        "Fields": "ProviderIds,UserData",
        "Limit": "5000",
        "StartIndex": "0",
    })
    result = set()
    for user in users:
        code, data = migrator.emby_request("/Users/%s/Items?%s" % (user["Id"], params))
        if code != 200 or not data:
            raise RuntimeError("Emby movie state query failed for user %s: %s" % (user.get("Name") or user["Id"], code))
        for item in data.get("Items") or []:
            user_data = item.get("UserData") or {}
            if any(user_data.get(key) for key in ("PlaybackPositionTicks", "Played", "PlayCount", "IsFavorite")):
                tmdb = (item.get("ProviderIds") or {}).get("Tmdb")
                if tmdb is not None:
                    result.add(str(tmdb))
    return result


def recent_rel_block(rel, now=None):
    """Return a recent failure/stale block for this exact legacy rel."""
    now = time.time() if now is None else float(now)
    if not LOG.exists():
        return ""
    try:
        lines = LOG.read_text(encoding="utf-8", errors="ignore").splitlines()
    except OSError:
        return ""
    for line in reversed(lines[-2000:]):
        try:
            row = json.loads(line)
        except json.JSONDecodeError:
            continue
        if row.get("rel") != rel:
            continue
        event = str(row.get("event") or "")
        if event not in ("stale_skip", "failed"):
            continue
        try:
            stamp = datetime.fromisoformat(str(row.get("ts")).replace("Z", "+00:00")).timestamp()
        except (TypeError, ValueError):
            continue
        if now - stamp < RETRY_COOLDOWN_SEC:
            return event
        return ""
    return ""


def candidates(played, retry_rel=""):
    con = sqlite3.connect("file:%s?mode=ro" % DB, uri=True, timeout=30)
    con.row_factory = sqlite3.Row
    try:
        rows = [dict(row) for row in con.execute(
            "select rel,tmdb,title,size,emby_item from resource_state "
            "where kind='movie' and rel like 'Movies/%' order by size,rel"
        )]
    finally:
        con.close()
    grouped = {}
    for row in rows:
        parts = (row.get("rel") or "").split("/")
        if len(parts) != 4 or parts[0] != "Movies":
            continue
        tmdb = str(row.get("tmdb"))
        if tmdb in played:
            continue
        folder = "/".join(parts[:3])
        grouped.setdefault(folder, []).append(row)
    result = []
    for folder, items in grouped.items():
        # Multi-version folders need a separate migration proof because one
        # old Emby item must not be used to bind several new items implicitly.
        if len(items) != 1:
            continue
        if retry_rel and items[0].get("rel") == retry_rel:
            # Explicit retry reaches run_one after a fresh source-tree check.
            result.append(items[0])
            continue
        if recent_rel_block(items[0].get("rel"), now=time.time()):
            continue
        result.append(items[0])
    return result


def idempotent_root_state(row):
    """True when this TMDB already has one completed root_title resource."""
    tmdb = row.get("tmdb")
    if tmdb in (None, ""):
        return False
    con = sqlite3.connect("file:%s?mode=ro" % DB, uri=True, timeout=30)
    try:
        rows = con.execute(
            "select rel,stage from resource_state where kind='movie' and tmdb=?",
            (int(tmdb),),
        ).fetchall()
    finally:
        con.close()
    if len(rows) != 1 or str(rows[0][1] or "") != "emby":
        return False
    rel = str(rows[0][0] or "")
    parts = rel.split("/")
    return len(parts) == 3 and parts[0] == "Movies"


def movie_c1(migrator):
    result = command_json([sys.executable, str(C1), "--json"], timeout=240)
    movie = result.get("movie") or {}
    keys = ("only_td", "only_led", "only_emby", "missing_emby")
    values = {key: movie.get(key) for key in keys}
    values["inflight_pairs"] = movie.get("inflight_pairs", 0)
    if any(values[key] != 0 for key in keys):
        raise RuntimeError("movie C1 failed: %s" % json.dumps(values, ensure_ascii=False))
    return values


def layout_audit():
    result = command_json([sys.executable, str(LAYOUT)], timeout=240)
    layouts = result.get("layouts") or {}
    summary = {
        "root_title": layouts.get("root_title"),
        "genre_title": layouts.get("genre_title"),
        "malformed": len(result.get("malformed_paths") or []),
        "duplicate_tmdb": len(result.get("duplicate_tmdb_across_folders") or {}),
        "root_collisions": len(result.get("cross_source_root_collisions") or {}),
    }
    if any(summary[key] for key in ("malformed", "duplicate_tmdb", "root_collisions")):
        raise RuntimeError("movie layout audit failed: %s" % json.dumps(summary, ensure_ascii=False))
    return summary


def run_one(migrator, row, env):
    rel = row["rel"]
    gate = playback_status()
    if not gate.get("allow"):
        write_log("playback_wait", rel=rel, gate=gate)
        return "wait"
    blocked = migrator.active_movie_mutation(rel)
    if blocked:
        write_log("mutation_wait", rel=rel, blocked=blocked)
        return "wait"
    current = migrator.sqlite3.connect("file:%s?mode=ro" % migrator.DB, uri=True, timeout=30)
    try:
        current_row = current.execute("select rel,tmdb,emby_item from resource_state where kind=\"movie\" and rel=?", (rel,)).fetchone()
    finally:
        current.close()
    if current_row is None:
        write_log("stale_skip", rel=rel, tmdb=row.get("tmdb"), reason="resource_state_rel_missing")
        return "skip"
    if str(current_row[1]) != str(row.get("tmdb")):
        write_log("stale_skip", rel=rel, tmdb=row.get("tmdb"), reason="resource_state_tmdb_changed")
        return "skip"
    old_dir = rel.rsplit("/", 1)[0]
    root_rel = "Movies/" + old_dir.rsplit("/", 1)[-1]
    old_mount = migrator.MNT + "/" + rel
    root_mount = migrator.MNT + "/" + root_rel + "/" + rel.rsplit("/", 1)[-1]
    if not migrator.os.path.exists(old_mount) and migrator.os.path.exists(root_mount):
        item_id = str(current_row[2] or row.get("emby_item") or "")
        expected_path = migrator.PREFIX + "/" + rel
        queued = False
        mismatch = "missing_item_id"
        if item_id:
            try:
                item = migrator.emby_item(item_id) or {}
                item_path = str(item.get("Path") or "")
                item_tmdb = str((item.get("ProviderIds") or {}).get("Tmdb") or "")
                expected_tmdb = str(row.get("tmdb") or current_row[1] or "")
                if item_path == expected_path and item_tmdb == expected_tmdb:
                    migrator.record_cleanup_pending(item_id, item_path, int(expected_tmdb),
                                                    "stale_root_target_present")
                    queued = True
                else:
                    mismatch = "path_or_tmdb_mismatch"
            except Exception as exc:
                mismatch = "emby_lookup_failed:%s" % str(exc)[:160]
        reason = "stale_root_target_present" if queued else                  "stale_root_target_present_mismatch:%s" % mismatch
        write_log("stale_skip", rel=rel, tmdb=row.get("tmdb"), reason=reason)
        return "skip"
    if migrator.os.path.exists(old_mount) and not migrator.os.path.exists(root_mount):
        write_log("start", rel=rel, tmdb=row.get("tmdb"), size=row.get("size"), old_item=row.get("emby_item"))
    elif not migrator.os.path.exists(old_mount) and not migrator.os.path.exists(root_mount):
        write_log("stale_skip", rel=rel, tmdb=row.get("tmdb"), reason="source_and_root_missing")
        return "skip"
    else:
        write_log("stale_skip", rel=rel, tmdb=row.get("tmdb"), reason="source_and_root_both_present")
        return "skip"
    try:
        migrator.tree_snapshot(old_dir)
    except RuntimeError as exc:
        message = str(exc)
        if "source folder not unique" in message and "(0)" in message:
            write_log("stale_skip", rel=rel, tmdb=row.get("tmdb"), reason="teldrive_source_folder_missing")
            return "skip"
        raise
    # Emby's list endpoint UserData lags behind direct item reads (seen
    # 2026-12-26: /Users/{id}/Items/207641 reported PlayCount=1 for admin while
    # the movie list returned PlayCount=0), so played_tmdb() misses recently
    # played titles and the migrator guard aborts the whole batch every tick.
    # Verify fresh per-user state here and skip the title instead.
    guard_item = str(current_row[2] or row.get("emby_item") or "")
    if guard_item:
        try:
            migrator.assert_all_user_state_clear(guard_item, row.get("tmdb"))
        except RuntimeError as exc:
            message = str(exc)
            if "playback/favorite state" in message:
                write_log("stale_skip", rel=rel, tmdb=row.get("tmdb"),
                          reason="emby_user_state_present", detail=message[:200])
                return "skip"
            raise
    proc = subprocess.run(
        [sys.executable, str(MIGRATION), "--rel", rel, "--apply"],
        cwd=HERE,
        capture_output=True,
        text=True,
        timeout=900,
        env=env,
    )
    if proc.stdout:
        write_log("migration_output", rel=rel, output=proc.stdout[-8000:])
    if proc.stderr:
        write_log("migration_stderr", rel=rel, output=proc.stderr[-4000:])
    if proc.returncode:
        # The source folder may disappear from the Teldrive/VFS listing between
        # the preflight snapshot above and the migrator subprocess.  This exact
        # zero-row condition means the old resource is already gone, so skip it
        # and let the next candidate proceed. Other migration failures retain
        # the existing stop and rollback behavior.
        migration_text = "\n".join((proc.stdout or "", proc.stderr or ""))
        # Only classify a direct migrator source-folder zero-row failure as
        # stale.  If rollback later reports the same text after another
        # failure, the primary failure must remain failed so it is retried and
        # audited instead of being silently treated as a vanished source.
        primary = migration_text.split("rollback=", 1)[0]
        if "source folder not unique" in primary and "(0)" in primary:
            write_log("stale_skip", rel=rel, tmdb=row.get("tmdb"),
                      reason="teldrive_source_folder_missing_after_apply",
                      rc=proc.returncode)
            return "skip"
        write_log("failed", rel=rel, rc=proc.returncode)
        return "stop"
    c1 = movie_c1(migrator)
    audit = layout_audit()
    write_log("success", rel=rel, tmdb=row.get("tmdb"), movie_c1=c1, layout=audit)
    return "success"


def start_preflight(rel, env):
    if not rel:
        return None
    try:
        return subprocess.Popen(
            [sys.executable, str(MIGRATION), "--rel", rel, "--preflight"],
            cwd=HERE, env=env, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
            text=True,
        )
    except Exception as exc:
        write_log("preflight_start_failed", rel=rel, error=str(exc)[:300])
        return None


def finish_preflight(proc, rel, timeout=30):
    if proc is None:
        return
    try:
        stdout, stderr = proc.communicate(timeout=timeout)
    except subprocess.TimeoutExpired:
        proc.kill()
        stdout, stderr = proc.communicate()
        write_log("preflight_timeout", rel=rel)
        return
    if proc.returncode == 0:
        try:
            value = json.loads(stdout.strip().splitlines()[-1])
        except Exception:
            value = {"output": (stdout or "")[-2000:]}
        write_log("preflight_ready", rel=rel, result=value)
    else:
        write_log("preflight_failed", rel=rel, rc=proc.returncode,
                  output=((stderr or stdout) or "")[-2000:])


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--max-items", type=int, default=20)
    parser.add_argument("--sleep-sec", type=int, default=1)
    parser.add_argument("--wait-sec", type=int, default=60)
    args = parser.parse_args()
    RUN_LOCK.parent.mkdir(parents=True, exist_ok=True)
    fd = os.open(RUN_LOCK, os.O_CREAT | os.O_RDWR, 0o644)
    try:
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            write_log("already_running")
            return 2
        migrator = load_migrator()
        env = os.environ.copy()
        env["EMBYTG_MOVIE_MIGRATION"] = "enabled"
        batch_backup = prepare_batch_backup(migrator, args.max_items)
        if batch_backup is not None:
            env["EMBYTG_MOVIE_BATCH_BACKUP"] = "1"
            env["EMBYTG_MOVIE_BATCH_DB_BACKUP"] = str(batch_backup)
            write_log("batch_backup_ready", path=str(batch_backup), size=batch_backup.stat().st_size)
        else:
            env.pop("EMBYTG_MOVIE_BATCH_BACKUP", None)
            env.pop("EMBYTG_MOVIE_BATCH_DB_BACKUP", None)
        successes = 0
        waits = 0
        failures = 0
        preflight_proc = None
        preflight_rel = ""
        while successes < args.max_items:
            rows = candidates(played_tmdb(migrator))
            if not rows:
                if preflight_proc is not None:
                    finish_preflight(preflight_proc, preflight_rel)
                write_log("complete", successes=successes)
                return 0
            current_rel = rows[0]["rel"]
            if preflight_proc is not None:
                # Consume the preparation result before considering this title.
                # It is advisory validation only. The apply path still performs
                # its own fresh snapshot, full backup and transactional checks.
                finish_preflight(preflight_proc, preflight_rel)
                preflight_proc = None
                preflight_rel = ""
            if len(rows) > 1:
                next_rel = rows[1]["rel"]
                preflight_proc = start_preflight(next_rel, env)
                preflight_rel = next_rel
            result = run_one(migrator, rows[0], env)
            if result == "success":
                successes += 1
                waits = 0
                failures = 0
                if successes < args.max_items:
                    time.sleep(max(0, args.sleep_sec))
                continue
            if result == "skip":
                waits = 0
                continue
            if result == "wait":
                waits += 1
                time.sleep(max(5, args.wait_sec))
                continue
            failures += 1
            write_log("failure_isolated", successes=successes, failures=failures,
                      max_consecutive=MAX_CONSECUTIVE_FAILURES, rel=rows[0].get("rel"))
            if failures >= MAX_CONSECUTIVE_FAILURES:
                write_log("stopped", successes=successes, reason="migration_failed")
                return 1
            time.sleep(max(0, args.sleep_sec))
            continue
        write_log("max_items_reached", successes=successes)
        return 0
    finally:
        fcntl.flock(fd, fcntl.LOCK_UN)
        os.close(fd)


if __name__ == "__main__":
    raise SystemExit(main())