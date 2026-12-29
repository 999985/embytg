#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""Transactional migration of one movie title folder to Movies/<title>/.

This is intentionally separate from pertitle_migrate.py. It moves only the
Teldrive folder parent_id, keeps every file and file_part ID, and refuses to
run for an item with playback state until the user-data replay path is proven.
"""
from __future__ import annotations

import argparse
import contextlib
import fcntl
import glob
import json
from datetime import datetime, timezone
import os
import shutil
import sqlite3
import subprocess
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path

HERE = os.path.dirname(os.path.abspath(__file__))
DB = os.path.join(HERE, "tg.db")
MNT = "/opt/embytg/mnt/embytg"
PREFIX = "/mnt/embytg"
RC_URL = "http://127.0.0.1:5572"
BACKUPS = os.path.join(HERE, "backups")
MIGRATION_LOCK = "/run/embytg-movie-root.lock"
MOVIE_MUTATION_LOCK = "/run/embytg-movie-mutation.lock"
PSQL = ["docker", "exec", "-i", "teldrive-postgres", "psql", "-U", "teldrive",
        "-d", "teldrive", "-Atq", "-F", "\x01", "-v", "ON_ERROR_STOP=1"]
if HERE not in sys.path:
    sys.path.insert(0, HERE)

from movie_layout import parse_movie_rel


def q(value):
    return "'" + str(value).replace("'", "''") + "'"


def psql(sql, timeout=180):
    proc = subprocess.run(PSQL, input=sql, capture_output=True, text=True, timeout=timeout)
    if proc.returncode:
        raise RuntimeError((proc.stderr or proc.stdout).strip()[:500])
    return [line.split("\x01") for line in proc.stdout.splitlines() if line.strip()]


def tg_connect():
    con = sqlite3.connect(DB, timeout=60, isolation_level=None)
    con.row_factory = sqlite3.Row
    con.execute("pragma busy_timeout=60000")
    return con


def tg_tx(fn):
    """Run one SQLite write transaction with layered bounded lock retries."""
    import tgstore
    delay = 1.0
    last = None
    for attempt in range(12):
        con = tg_connect()
        try:
            try:
                return tgstore._write_tx(con, fn)
            except sqlite3.OperationalError as exc:
                last = exc
                text = str(exc).lower()
                if 'locked' not in text and 'busy' not in text:
                    raise
                if attempt >= 11:
                    raise
                time.sleep(delay)
                delay = min(delay * 2.0, 30.0)
        finally:
            con.close()
    raise last or RuntimeError('SQLite write transaction failed')


def emby_config():
    import embytg_conf as C
    return (C.cfg("emby_url", "http://127.0.0.1:8096") or "http://127.0.0.1:8096").rstrip("/"), (C.cfg("emby_api_key") or C.cfg("emby_token") or "")


def emby_request(path, method="GET", body=None, timeout=60):
    base, token = emby_config()
    sep = "&" if "?" in path else "?"
    url = base + path + sep + urllib.parse.urlencode({"api_key": token})
    data = json.dumps(body).encode() if body is not None else None
    method_upper = (method or "GET").upper()
    req = urllib.request.Request(url, method=method_upper, data=data,
                                 headers={"X-Emby-Token": token, "Content-Type": "application/json"})
    attempts = 3 if method_upper == "GET" else 1
    delays = (1, 2)
    for attempt in range(attempts):
        try:
            with urllib.request.urlopen(req, timeout=timeout) as fh:
                raw = fh.read()
                return fh.status, (json.loads(raw) if raw else None)
        except urllib.error.HTTPError as exc:
            if method_upper == "GET" and exc.code in (502, 503, 504) and attempt + 1 < attempts:
                time.sleep(delays[attempt])
                continue
            return exc.code, None
        except (urllib.error.URLError, TimeoutError, ConnectionError) as exc:
            if method_upper != "GET":
                raise
            reason = getattr(exc, "reason", exc)
            reason_text = str(reason).lower()
            transient = isinstance(exc, (TimeoutError, ConnectionError)) or isinstance(reason, (TimeoutError, ConnectionError))
            transient = transient or any(token in reason_text for token in (
                "timed out", "connection reset", "connection refused"))
            if not transient:
                raise
            if attempt + 1 < attempts:
                time.sleep(delays[attempt])
                continue
            raise


def emby_users():
    code, data = emby_request("/Users")
    if code != 200 or not data:
        raise RuntimeError("Emby /Users failed: %s" % code)
    return data


def emby_item(item_id, user_id=None):
    uid = user_id or emby_users()[0]["Id"]
    code, data = emby_request("/Users/%s/Items/%s?Fields=Path,ProviderIds,Genres,ProductionYear,UserData,PresentationUniqueKey,ParentId,MediaSources,RunTimeTicks" % (uid, item_id))
    return data if code == 200 else None


def assert_all_user_state_clear(item_id, tmdb):
    for user in emby_users():
        item = emby_item(item_id, user["Id"]) or {}
        user_data = item.get("UserData") or {}
        if any(user_data.get(key) for key in ("PlaybackPositionTicks", "Played", "PlayCount", "IsFavorite")):
            raise RuntimeError("movie has playback/favorite state for user %s (tmdb=%s), use a tested user-data replay flow first" % (user.get("Name") or user["Id"], tmdb))


def emby_exact(path):
    uid = emby_users()[0]["Id"]
    params = urllib.parse.urlencode({"Recursive": "true", "IncludeItemTypes": "Movie",
                                     "Fields": "Path,ProviderIds,Genres,ProductionYear,UserData,PresentationUniqueKey,ParentId",
                                     "Path": path, "Limit": "20"})
    code, data = emby_request("/Users/%s/Items?%s" % (uid, params))
    if code != 200 or not data:
        return []
    return [x for x in (data.get("Items") or []) if x.get("Path") == path]


def emby_scan(paths):
    sys.path.insert(0, HERE)
    import emby_scan as ES
    return ES.scan_paths(paths)


def record_cleanup_pending(item_id, path, tmdb, reason):
    pending = os.path.join(HERE, "state", "movie_cleanup_pending.jsonl")
    os.makedirs(os.path.dirname(pending), exist_ok=True)
    row = {"ts": time.strftime("%Y-%m-%dT%H:%M:%S%z"),
           "item_id": str(item_id or ""), "path": str(path or ""),
           "tmdb": int(tmdb or 0), "reason": str(reason or "")}
    with open(pending, "a", encoding="utf-8") as fh:
        fh.write(json.dumps(row, ensure_ascii=False) + "\n")


def emby_delete(item_id):
    code, _ = emby_request("/Items/%s" % item_id, method="DELETE")
    if code not in (200, 204, 404):
        raise RuntimeError("delete old Emby item %s -> %s" % (item_id, code))


def wait_media_ready(item_id, timeout=180):
    started = time.time()
    deadline = started + timeout
    while time.time() < deadline:
        data = emby_item(item_id) or {}
        if data.get("MediaSources") and (data.get("RunTimeTicks") or 0) > 0:
            return data
        delay = 1 if time.time() - started < 10 else 3
        time.sleep(min(delay, max(0, deadline - time.time())))
    return emby_item(item_id) or {}


def stream_206(item_id, retries=5):
    base, token = emby_config()
    url = "%s/Videos/%s/stream?static=true&api_key=%s" % (base, item_id, urllib.parse.quote(token))
    last = None
    for attempt in range(retries):
        req = urllib.request.Request(url, headers={"Range": "bytes=0-1023", "X-Emby-Token": token})
        try:
            with urllib.request.urlopen(req, timeout=60) as fh:
                fh.read(64)
                if fh.status == 206:
                    return True
                last = "HTTP %s" % fh.status
        except Exception as exc:
            last = str(exc)[:160]
        time.sleep(3 * (attempt + 1))
    return False


def rc_post(endpoint, body):
    req = urllib.request.Request(RC_URL + "/" + endpoint, method="POST",
                                 data=json.dumps(body).encode(),
                                 headers={"Content-Type": "application/json"})
    with urllib.request.urlopen(req, timeout=60) as fh:
        return fh.read()


def compare_tree(expected, folder):
    actual = tree_snapshot(folder)
    exp_children = {(x['id'], x['name'], x['kind'], x['size'], x['status'],
                     tuple((p['part_no'], p['message_id'], p['plain_size']) for p in x['parts']))
                    for x in expected['children']}
    act_children = {(x['id'], x['name'], x['kind'], x['size'], x['status'],
                     tuple((p['part_no'], p['message_id'], p['plain_size']) for p in x['parts']))
                    for x in actual['children']}
    if exp_children != act_children or expected['folder_size'] != actual['folder_size']:
        raise RuntimeError("Teldrive child/file_parts snapshot mismatch")
    return actual


def refresh_dirs(*dirs):
    for directory in dirs:
        try:
            rc_post("vfs/forget", {"dir": directory})
        except Exception:
            pass
        try:
            rc_post("vfs/refresh", {"dir": directory, "recursive": "true"})
        except Exception:
            pass


def wait_paths(old_file, new_file, old_exists, timeout=180):
    deadline = time.time() + timeout
    checks = 0
    while time.time() < deadline:
        old_ok = os.path.exists(old_file)
        new_ok = os.path.exists(new_file)
        if old_ok is old_exists and new_ok is (not old_exists):
            return True
        checks += 1
        delay = 1 if checks <= 10 else 3
        time.sleep(min(delay, max(0, deadline - time.time())))
    return False


@contextlib.contextmanager
def movie_mutation_lock():
    if os.environ.get("EMBYTG_MOVIE_MUTATION_LOCK_HELD") == "1":
        yield
        return
    fd = os.open(MOVIE_MUTATION_LOCK, os.O_CREAT | os.O_RDWR, 0o644)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX)
        yield
    finally:
        fcntl.flock(fd, fcntl.LOCK_UN)
        os.close(fd)


@contextlib.contextmanager
def migration_lock():
    fd = os.open(MIGRATION_LOCK, os.O_CREAT | os.O_RDWR, 0o644)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        os.close(fd)
        raise RuntimeError("another movie root migration is running")
    try:
        yield
    finally:
        fcntl.flock(fd, fcntl.LOCK_UN)
        os.close(fd)


ACTIVE_DIR = os.path.join(HERE, "state", "movie_mutation_active")


@contextlib.contextmanager
def active_mutation_marker(rel, tmdb=None):
    """在「真正动文件」的那段窗口里挂一块牌子：哪部片正在被我搬。

    2026-12-29（E710）：搬家和低码率换片是两条都会动电影路径的流水线。
    换片 12-29 那轮 死无对证 2.6GB / 好东西 6.2GB 下载校验都过了，到登记时
    才发现目标已被搬家移走 → rc=15，下载全白费。搬家这边只在最后一道锁上
    串行，窗口外没有任何「这部片正在被搬」的标记，换片开下载前无从判断。
    牌子里带 status=running + rel，active_movie_mutation() 会读到它。
    """
    os.makedirs(ACTIVE_DIR, exist_ok=True)
    path = os.path.join(ACTIVE_DIR, "migrate.%d.json" % os.getpid())
    payload = {"status": "running", "rel": rel, "pid": os.getpid(),
               "tmdb": tmdb, "ts": time.time()}
    try:
        with open(path, "w", encoding="utf-8") as fh:
            json.dump(payload, fh, ensure_ascii=False)
        yield path
    finally:
        try:
            os.unlink(path)
        except OSError:
            pass


def active_movie_mutation(rel):
    """Block concurrent writes that name this exact movie path or folder.

    Claims are the authoritative per-run markers. Upgrade/swap state is checked
    only when it explicitly says an operation is active and contains the old or
    new folder/file path. Historical result files therefore do not block a move.
    """
    rel = (rel or "").replace("\\", "/").strip("/")
    if not rel:
        return ""
    old_dir = rel.rsplit("/", 1)[0]
    new_dir = "Movies/" + old_dir.rsplit("/", 1)[-1].split("{tmdb=", 1)[0].rstrip()
    targets = {rel, old_dir, new_dir}
    active = {"running", "active", "claimed", "downloading", "in_progress", "working", "processing"}

    def matches(data):
        if not isinstance(data, dict):
            return False
        state = str(data.get("status") or data.get("state") or data.get("phase") or "").lower()
        if state not in active:
            return False
        values = []
        for key in ("target_rel", "rel", "path", "old_rel", "new_rel", "source_rel", "dest_rel", "folder", "folders", "dir"):
            value = data.get(key)
            if isinstance(value, str):
                values.append(value)
            elif isinstance(value, list):
                values.extend(x for x in value if isinstance(x, str))
        for value in values:
            value = value.replace("\\", "/").strip("/")
            if value in targets or value.startswith(old_dir + "/") or value.startswith(new_dir + "/"):
                return True
        return False

    for path in glob.glob(os.path.join(ACTIVE_DIR, "*.json")):
        try:
            with open(path, encoding="utf-8") as fh:
                data = json.load(fh)
        except Exception:
            continue
        # 进程没了就是残留牌子，别让它把一部片永久判成「正在被搬」
        try:
            pid = int(data.get("pid") or 0)
            age = time.time() - float(data.get("ts") or 0)
        except Exception:
            pid, age = 0, 999999
        if pid and pid == os.getpid():
            # E710 自锁：apply 路径先挂 migrate.<pid>.json 再进 _run 检查，
            # 不跳过自己就会永远报 active claim touches movie。
            continue
        if (pid and not os.path.exists("/proc/%d" % pid)) or age > 3600:
            try:
                os.unlink(path)
            except OSError:
                pass
            continue
        if matches(data):
            return path

    for path in glob.glob(os.path.join(HERE, ".gha_claims", "*.json")):
        try:
            with open(path, encoding="utf-8") as fh:
                data = json.load(fh)
        except Exception:
            continue
        if matches(data):
            return path

    for path in (os.path.join(HERE, "logs", "movie_upgrade_state.json"),):
        try:
            with open(path, encoding="utf-8") as fh:
                data = json.load(fh)
        except Exception:
            continue
        if isinstance(data, dict):
            for key, value in data.items():
                if isinstance(value, dict):
                    probe = dict(value)
                    probe.setdefault("rel", key)
                    if matches(probe):
                        return path

    for path in glob.glob(os.path.join(HERE, "state", "swap", "*.json")):
        try:
            with open(path, encoding="utf-8") as fh:
                data = json.load(fh)
        except Exception:
            continue
        if matches(data):
            return path
    return ""


def playback_allowed():
    proc = subprocess.run([sys.executable, os.path.join(HERE, "playback_upload_gate.py")],
                          capture_output=True, text=True, timeout=60)
    try:
        return bool(json.loads(proc.stdout).get("allow"))
    except Exception:
        return False


def tree_snapshot(old_folder):
    rows = psql("with recursive tree as ("
                " select id,parent_id,name::text path,kind,size,status from files"
                " where parent_id is null and kind='folder' and deleted_at is null"
                " union all select f.id,f.parent_id,t.path||'/'||f.name,f.kind,f.size,f.status"
                " from files f join tree t on f.parent_id=t.id where f.deleted_at is null)"
                " select id,parent_id,path,kind,size,status from tree where path=%s" % q(old_folder))
    if len(rows) != 1:
        raise RuntimeError("source folder not unique: %s (%d)" % (old_folder, len(rows)))
    folder = rows[0]
    children = psql("select id,name,kind,size,status from files where parent_id=%s order by name" % q(folder[0]))
    child_ids = [r[0] for r in children if r[2] == "file"]
    parts = psql("select file_id,part_no,message_id,plain_size from file_parts where file_id in (%s) order by file_id,part_no" % ",".join(q(x) for x in child_ids)) if child_ids else []
    parts_by = {}
    for row in parts:
        parts_by.setdefault(row[0], []).append({"part_no": int(row[1]), "message_id": int(row[2]), "plain_size": int(row[3])})
    return {"folder_id": folder[0], "old_parent_id": folder[1], "folder_size": int(folder[4] or 0),
            "children": [{"id": r[0], "name": r[1], "kind": r[2], "size": int(r[3] or 0),
                          "status": r[4], "parts": parts_by.get(r[0], [])} for r in children]}


def remap_path(value, old_dir, new_dir):
    value = value or ""
    old_prefix = old_dir + "/"
    new_prefix = new_dir + "/"
    for prefix in ("", PREFIX + "/", MNT + "/"):
        p = prefix + old_prefix
        if value.startswith(p):
            return prefix + new_prefix + value[len(p):]
    old_folderless = old_dir + " - "
    new_folderless = new_dir + " - "
    for prefix in ("", PREFIX + "/", MNT + "/"):
        p = prefix + old_folderless
        if value.startswith(p):
            return prefix + new_folderless + value[len(p):]
    return value


def db_snapshot(old_dir, tmdb, old_item):
    con = sqlite3.connect(f"file:{DB}?mode=ro", uri=True, timeout=30)
    con.row_factory = sqlite3.Row
    try:
        rs = [dict(x) for x in con.execute("select * from resource_state where kind='movie' and rel like ?", (old_dir + "/%",))]
        rv = [dict(x) for x in con.execute("select * from read_verify where path=? or path like ?", (old_dir + "/%", old_dir + "/%"))]
        cat = [dict(x) for x in con.execute("select * from catalog where kind='movie' and tmdb_id=?", (tmdb,))]
        old_id = str(old_item.get("Id") if old_item else "-")
        old_rel = rs[0]["rel"] if rs else old_dir
        old_file_name = old_rel.rsplit("/", 1)[-1]
        folderless_rel = old_dir + " - " + old_file_name.split(" - ", 1)[-1]
        candidate_rels = {old_rel, PREFIX + "/" + old_rel, MNT + "/" + old_rel,
                          PREFIX + "/" + old_dir + "/" + old_file_name,
                          MNT + "/" + old_dir + "/" + old_file_name,
                          folderless_rel, PREFIX + "/" + folderless_rel, MNT + "/" + folderless_rel}
        placeholders = ",".join("?" for _ in candidate_rels)
        subs = [dict(x) for x in con.execute(
            "select * from subs_emb where item_id=? or rel in (%s)" % placeholders,
            tuple([old_id] + sorted(candidate_rels)))]
        return {"resource_state": rs, "read_verify": rv, "catalog": cat, "subs_emb": subs}
    finally:
        con.close()


def sqlite_backup(path):
    src = sqlite3.connect(DB)
    dst = sqlite3.connect(path)
    try:
        src.backup(dst)
    finally:
        dst.close(); src.close()


def batch_db_backup_path():
    if os.environ.get("EMBYTG_MOVIE_BATCH_BACKUP") != "1":
        return ""
    path = os.environ.get("EMBYTG_MOVIE_BATCH_DB_BACKUP", "").strip()
    if not path:
        return ""
    if not os.path.isfile(path) or os.path.getsize(path) <= 0:
        raise RuntimeError("batch database backup is missing or empty: %s" % path)
    return path


def link_batch_db_backup(source, target):
    try:
        os.link(source, target)
    except OSError as exc:
        raise RuntimeError("cannot link batch database backup: %s" % exc) from exc


def prune_old_db_backups(keep=1):
    """Keep only the newest N full tg.db snapshots.

    Each movie migration writes a full tg.db copy (~590MB); the root flatten
    plan has ~4000 movies -> 2.3TB if every item keeps its own copy.  The
    per-item rollback record is snapshot.json; the db copy is only a safety
    net, so one rolling copy is enough.
    """
    paths = sorted(glob.glob(os.path.join(BACKUPS, "movie_root_one_*", "tg.db")),
                   key=os.path.getmtime, reverse=True)
    for old in paths[keep:]:
        try:
            os.remove(old)
        except OSError:
            pass


def stage1(old_dir, new_dir, snap, tmdb):
    old_prefix = old_dir + "/"
    new_prefix = new_dir + "/"
    def apply(con):
        for row in snap["resource_state"]:
            old_rel = row["rel"]
            new_rel = new_prefix + old_rel[len(old_prefix):]
            con.execute("update resource_state set rel=?,path=?,lib=? where rel=?",
                        (new_rel, MNT + "/" + new_rel, "Movies", old_rel))
        for row in snap["read_verify"]:
            p = row["path"]
            np = new_prefix + p[len(old_prefix):] if p.startswith(old_prefix) else p
            if np != p:
                # A previous interrupted attempt may have left the target key.
                # Remove that stale row before the unique-key update.
                con.execute("delete from read_verify where path=?", (np,))
            con.execute("update read_verify set path=? where path=?", (np, p))
        for row in snap["catalog"]:
            poster = row.get("poster") or ""
            if poster.startswith("local:" + old_prefix):
                con.execute("update catalog set poster=? where tmdb_id=? and kind='movie'",
                            ("local:" + new_prefix + poster[len("local:" + old_prefix):], tmdb))
        for row in snap["subs_emb"]:
            rel = row.get("rel") or ""
            np = remap_path(rel, old_dir, new_dir)
            con.execute("update subs_emb set rel=? where item_id=? and rel=?",
                        (np, row["item_id"], rel))
    tg_tx(apply)


def stage2(old_dir, new_dir, new_rel, old_item_id, new_item_id, subs_snapshot):
    def apply(con):
        result = con.execute("update resource_state set emby_item=?,emby_at=? where rel=?",
                             (str(new_item_id), int(time.time()), new_rel))
        if result.rowcount != 1:
            raise RuntimeError("resource_state target row is not unique: %s (%d)" %
                               (new_rel, result.rowcount))
        seen = set()
        for sub in subs_snapshot:
            old_rel = sub.get("rel") or ""
            target_rel = remap_path(old_rel, old_dir, new_dir)
            if target_rel in seen:
                raise RuntimeError("duplicate subs_emb snapshot target: %s" % target_rel)
            seen.add(target_rel)
            rows = con.execute("select rowid,item_id,rel from subs_emb where rel=?",
                               (target_rel,)).fetchall()
            if len(rows) != 1:
                raise RuntimeError("subs_emb target row is not unique: %s (%d)" %
                                   (target_rel, len(rows)))
            result = con.execute("update subs_emb set item_id=?,rel=? where rowid=?",
                                 (str(new_item_id), target_rel, rows[0][0]))
            if result.rowcount != 1:
                raise RuntimeError("subs_emb update did not affect exactly one row: %s (%d)" %
                                   (target_rel, result.rowcount))
    tg_tx(apply)


def rollback_db(old_dir, snap):
    def current_rel(old_rel):
        parts = (old_rel or "").split("/")
        if len(parts) >= 4 and parts[0] == "Movies":
            return "/".join(["Movies", parts[2]] + parts[3:])
        return old_rel
    def current_value(old_value):
        return remap_path(old_value, old_dir, "Movies/" + old_dir.rsplit("/", 1)[-1])
    def apply(con):
        for row in snap["resource_state"]:
            old_rel = row["rel"]; new_rel = current_rel(old_rel)
            con.execute("delete from resource_state where rel=? or path=?", (new_rel, MNT + "/" + new_rel))
            cols = list(row.keys())
            con.execute("insert or replace into resource_state(%s) values(%s)" %
                        (",".join(cols), ",".join("?" for _ in cols)), tuple(row[c] for c in cols))
        for row in snap["read_verify"]:
            old_path = row["path"]; new_path = current_value(old_path)
            con.execute("delete from read_verify where path=?", (new_path,))
            cols = list(row.keys())
            con.execute("insert or replace into read_verify(%s) values(%s)" %
                        (",".join(cols), ",".join("?" for _ in cols)), tuple(row[c] for c in cols))
        for row in snap["catalog"]:
            con.execute("delete from catalog where tmdb_id=? and kind=?", (row["tmdb_id"], row["kind"]))
            cols = list(row.keys())
            con.execute("insert into catalog(%s) values(%s)" %
                        (",".join(cols), ",".join("?" for _ in cols)), tuple(row[c] for c in cols))
        for row in snap["subs_emb"]:
            old_rel = row.get("rel") or ""; new_rel = current_value(old_rel)
            con.execute("delete from subs_emb where item_id=? or rel=?", (row["item_id"], new_rel))
            cols = list(row.keys())
            con.execute("insert into subs_emb(%s) values(%s)" %
                        (",".join(cols), ",".join("?" for _ in cols)), tuple(row[c] for c in cols))
    tg_tx(apply)


def move_folder(folder_id, old_parent, new_parent):
    rows = psql("begin; update files set parent_id=%s,updated_at=now(),generation=generation+1 "
                "where id=%s and parent_id=%s and kind='folder' and status='active' returning id; commit;"
                % (q(new_parent), q(folder_id), q(old_parent)))
    if not rows:
        raise RuntimeError("Teldrive folder parent update did not return the folder")


def restore_folder(folder_id, old_parent, new_parent):
    psql("begin; update files set parent_id=%s,updated_at=now(),generation=generation+1 "
         "where id=%s and parent_id=%s and kind='folder' and status='active'; commit;"
         % (q(old_parent), q(folder_id), q(new_parent)))


def resource_state_lock(fn):
    """Serialize resource_state mutations and always release the lock."""
    def wrapped(rel, apply=False):
        if not apply:
            return fn(rel, apply=False)
        scan_lock = os.path.join(HERE, ".resource_state.lock")
        scan_fd = os.open(scan_lock, os.O_CREAT | os.O_RDWR, 0o644)
        deadline = time.time() + 900
        try:
            while True:
                try:
                    fcntl.flock(scan_fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                    break
                except BlockingIOError:
                    if time.time() >= deadline:
                        raise RuntimeError("resource_state scan/write lock is busy after 900s")
                    time.sleep(2)
            return fn(rel, apply=True)
        finally:
            try:
                fcntl.flock(scan_fd, fcntl.LOCK_UN)
            finally:
                os.close(scan_fd)
    return wrapped


@resource_state_lock
def _run(rel, apply=False):
    parsed = parse_movie_rel(rel)
    if not parsed or parsed["mode"] != "genre_title":
        raise RuntimeError("--rel must be a legacy Movies/<genre>/<title>/<file> path")
    old_dir = parsed["folder"]
    new_dir = "Movies/" + parsed["anchor"]
    old_file = MNT + "/" + rel
    new_rel = new_dir + "/" + rel.rsplit("/", 1)[-1]
    new_file = MNT + "/" + new_rel
    con = sqlite3.connect(f"file:{DB}?mode=ro", uri=True, timeout=30); con.row_factory = sqlite3.Row
    row = con.execute("select * from resource_state where rel=?", (rel,)).fetchone(); con.close()
    if row is None:
        raise RuntimeError("resource_state row missing")
    old_item = emby_item(row["emby_item"])
    assert_all_user_state_clear(row["emby_item"], row["tmdb"])
    tree = tree_snapshot(old_dir)
    if tree["old_parent_id"] == "":
        raise RuntimeError("Teldrive old parent missing")
    root_rows = psql("select id from files where parent_id is null and kind='folder' and name='Movies' and deleted_at is null")
    if len(root_rows) != 1:
        raise RuntimeError("Movies root is not unique")
    snap = db_snapshot(old_dir, int(row["tmdb"]), old_item or {})
    plan = {"old_dir": old_dir, "new_dir": new_dir, "old_rel": rel, "new_rel": new_rel,
            "old_item": old_item, "tree": tree, "db": snap, "root_id": root_rows[0][0]}
    if not apply:
        print(json.dumps({"apply": False, "plan": plan}, ensure_ascii=False, indent=1))
        return 0
    if os.environ.get("EMBYTG_MOVIE_MIGRATION") != "enabled":
        raise RuntimeError("apply disabled: set EMBYTG_MOVIE_MIGRATION=enabled after review")
    if not playback_allowed():
        raise RuntimeError("playback gate denied migration")
    blocked = active_movie_mutation(rel)
    if blocked:
        raise RuntimeError("active claim touches movie: %s" % blocked)
    stamp = time.strftime("%Y%m%d_%H%M%S")
    backup_dir = os.path.join(BACKUPS, "movie_root_one_%s_%s" % (stamp, int(row["tmdb"])))
    os.makedirs(backup_dir, exist_ok=True)
    item_db_backup = os.path.join(backup_dir, "tg.db")
    batch_db_backup = batch_db_backup_path()
    if batch_db_backup:
        # The batch runner created one immutable baseline while holding the
        # batch lock. Each item still gets a tg.db path for inspection, but it
        # is a hard link to that baseline and consumes no second copy.
        prune_old_db_backups(keep=0)
        link_batch_db_backup(batch_db_backup, item_db_backup)
    else:
        sqlite_backup(item_db_backup)
        prune_old_db_backups(keep=1)
    with open(os.path.join(backup_dir, "snapshot.json"), "w", encoding="utf-8") as fh:
        json.dump(plan, fh, ensure_ascii=False, indent=1)
    moved = db1 = old_deleted = False
    new_item_id = ""
    try:
        move_folder(tree["folder_id"], tree["old_parent_id"], root_rows[0][0]); moved = True
        refresh_dirs("/Movies/" + old_dir.split("/", 2)[1], "/Movies/" + old_dir, "/Movies")
        deadline = time.time() + 180
        visibility_checks = 0
        while time.time() < deadline:
            if not os.path.exists(old_file) and os.path.exists(new_file): break
            visibility_checks += 1
            delay = 1 if visibility_checks <= 10 else 3
            time.sleep(min(delay, max(0, deadline - time.time())))
        if os.path.exists(old_file) or not os.path.exists(new_file): raise RuntimeError("VFS old/new visibility check failed")
        stage1(old_dir, new_dir, snap, int(row["tmdb"])); db1 = True
        compare_tree(tree, new_dir)
        previous_scan_verify_media = os.environ.get("EMBYTG_SCAN_VERIFY_MEDIA")
        os.environ["EMBYTG_SCAN_VERIFY_MEDIA"] = "0"
        try:
            result = emby_scan([PREFIX + "/" + new_dir, PREFIX + "/" + new_rel])
        finally:
            if previous_scan_verify_media is None:
                os.environ.pop("EMBYTG_SCAN_VERIFY_MEDIA", None)
            else:
                os.environ["EMBYTG_SCAN_VERIFY_MEDIA"] = previous_scan_verify_media
        deadline = time.time() + 180; new_items = []
        while time.time() < deadline:
            new_items = emby_exact(PREFIX + "/" + new_rel)
            if len(new_items) == 1: break
            time.sleep(3)
        if len(new_items) != 1: raise RuntimeError("new Emby item not unique after scan: %r" % result)
        new_item = new_items[0]
        new_item_id = str(new_item.get("Id") or "")
        new_item = wait_media_ready(new_item_id)
        if str(new_item.get("ProviderIds", {}).get("Tmdb")) != str(row["tmdb"]): raise RuntimeError("new Emby TMDB mismatch")
        if not stream_206(new_item_id): raise RuntimeError("new Emby Range did not return 206")
        if old_item and old_item.get("Id") != new_item_id:
            record_cleanup_pending(old_item.get("Id"), old_item.get("Path") or PREFIX + "/" + rel,
                                   row["tmdb"], "old_item_after_root_move")
        stage2(old_dir, new_dir, new_rel, row["emby_item"], new_item_id, snap["subs_emb"])
        print(json.dumps({"ok": True, "backup": backup_dir, "old_item": row["emby_item"], "new_item": new_item["Id"], "range": 206}, ensure_ascii=False, indent=1))
        return 0
    except Exception as exc:
        rollback_error = None
        cleanup_error = None
        try:
            # Restore the Teldrive source first.  Emby DELETE can trigger a
            # backend cleanup of the newly scanned path, so deleting before
            # restoring the folder can make the old tree unrecoverable.
            if moved:
                current = tree_snapshot(new_dir)
                compare_tree(tree, new_dir)
                restore_folder(tree["folder_id"], tree["old_parent_id"], root_rows[0][0])
                refresh_dirs("/Movies/" + old_dir.split("/", 2)[1], "/Movies/" + old_dir, "/Movies")
            if new_item_id:
                old_id = str((old_item or {}).get("Id") or row["emby_item"] or "")
                candidate = emby_item(new_item_id) or {}
                expected_path = PREFIX + "/" + new_rel
                candidate_path = str(candidate.get("Path") or "")
                # Never delete from Emby during rollback.  Keep an exact cleanup
                # request for a separate, reviewed worker after the source tree
                # and SQLite state are fully restored.
                cleanup_path = candidate_path or expected_path
                reason = ("rollback_old_id_collision" if str(new_item_id) == old_id
                          else "rollback_new_item_after_restore")
                record_cleanup_pending(new_item_id, cleanup_path, row["tmdb"], reason)
                cleanup_error = "new Emby cleanup queued without deletion: %s" % cleanup_path
            if db1: rollback_db(old_dir, snap)
            if old_deleted:
                # Recreate old item, wait for its exact path, then bind the new ID.
                emby_scan([PREFIX + "/" + old_dir, PREFIX + "/" + snap["resource_state"][0]["rel"]])
                deadline = time.time() + 180
                restored = []
                while time.time() < deadline:
                    restored = emby_exact(PREFIX + "/" + snap["resource_state"][0]["rel"])
                    if len(restored) == 1: break
                    time.sleep(3)
                if len(restored) != 1:
                    raise RuntimeError("old Emby item was not recreated")
                old_new_id = restored[0]["Id"]
                def fix_old(con):
                    con.execute("update resource_state set emby_item=?,emby_at=? where rel=?",
                                (str(old_new_id), int(time.time()), snap["resource_state"][0]["rel"]))
                    for sub in snap["subs_emb"]:
                        con.execute("update subs_emb set item_id=? where rel=?", (str(old_new_id), sub["rel"]))
                tg_tx(fix_old)
        except Exception as rb:
            rollback_error = str(rb)
        if cleanup_error:
            rollback_error = (rollback_error + "; " if rollback_error else "") + cleanup_error
        raise RuntimeError("migration failed: %s; rollback=%s" % (exc, rollback_error or "ok"))


def preflight_plan(rel):
    """Prepare one migration candidate without moving files or mutating ledgers.

    This is safe to overlap with the current migration. It validates the exact
    source tree, user state, Movies root and database snapshot, then writes a
    small independent JSON rollback plan. The full SQLite backup is still made
    immediately before apply, so preflight never consumes a second full-database
    copy or changes the live migration transaction.
    """
    parsed = parse_movie_rel(rel)
    if not parsed or parsed["mode"] != "genre_title":
        raise RuntimeError("--rel must be a legacy Movies/<genre>/<title>/<file> path")
    old_dir = parsed["folder"]
    new_dir = "Movies/" + parsed["anchor"]
    old_file = MNT + "/" + rel
    new_rel = new_dir + "/" + rel.rsplit("/", 1)[-1]
    new_file = MNT + "/" + new_rel
    con = sqlite3.connect(f"file:{DB}?mode=ro", uri=True, timeout=30)
    con.row_factory = sqlite3.Row
    try:
        row = con.execute("select * from resource_state where rel=?", (rel,)).fetchone()
    finally:
        con.close()
    if row is None:
        raise RuntimeError("resource_state row missing")
    if not os.path.exists(old_file):
        raise RuntimeError("source media path missing: %s" % old_file)
    if os.path.exists(new_file):
        raise RuntimeError("root target already exists: %s" % new_file)
    if not playback_allowed():
        raise RuntimeError("playback gate denied preflight")
    old_item = emby_item(row["emby_item"])
    assert_all_user_state_clear(row["emby_item"], row["tmdb"])
    tree = tree_snapshot(old_dir)
    if not tree["old_parent_id"]:
        raise RuntimeError("Teldrive old parent missing")
    root_rows = psql("select id from files where parent_id is null and kind='folder' and name='Movies' and deleted_at is null")
    if len(root_rows) != 1:
        raise RuntimeError("Movies root is not unique")
    snap = db_snapshot(old_dir, int(row["tmdb"]), old_item or {})
    plan = {"old_dir": old_dir, "new_dir": new_dir, "old_rel": rel,
            "new_rel": new_rel, "old_item": old_item, "tree": tree,
            "db": snap, "root_id": root_rows[0][0],
            "prepared_at": time.strftime("%Y-%m-%dT%H:%M:%S%z"),
            "full_db_backup": "created_at_apply"}
    stamp = time.strftime("%Y%m%d_%H%M%S") + "_%06d" % int((time.time() % 1) * 1000000)
    backup_dir = os.path.join(BACKUPS, "movie_root_preflight_%s_%s" % (stamp, int(row["tmdb"])))
    os.makedirs(backup_dir, exist_ok=True)
    with open(os.path.join(backup_dir, "snapshot.json"), "w", encoding="utf-8") as fh:
        json.dump(plan, fh, ensure_ascii=False, indent=1)
    print(json.dumps({"ok": True, "preflight": True, "backup": backup_dir,
                      "old_rel": rel, "new_rel": new_rel,
                      "tree_files": len(tree.get("children") or []),
                      "tmdb": int(row["tmdb"])}, ensure_ascii=False, indent=1))
    return 0


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--rel", required=True)
    ap.add_argument("--dry-run", action="store_true")
    ap.add_argument("--apply", action="store_true")
    ap.add_argument("--preflight", action="store_true")
    a = ap.parse_args()
    modes = sum(bool(x) for x in (a.dry_run, a.apply, a.preflight))
    if modes != 1:
        raise SystemExit("choose exactly one of --dry-run, --preflight or --apply")
    if a.preflight:
        return preflight_plan(a.rel)
    with migration_lock():
        if a.apply:
            with movie_mutation_lock():
                with active_mutation_marker(a.rel):
                    return _run(a.rel, apply=True)
        return _run(a.rel, apply=False)


if __name__ == "__main__":
    raise SystemExit(main())
