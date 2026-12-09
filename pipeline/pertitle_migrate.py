#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""pertitle_migrate.py —— 扁平电影 → per-title 目录，逐部事务迁移（可重复执行）

配方来源：docs/PERTITLE_RUNBOOK.md（2026-12-09 单部端到端实测通过）。
本脚本只做已验证过的步骤，顺序与 runbook 一致：

  选片  resource_state(kind='movie') 中 rel 为
        Movies/<题材>/<片名 (年) {tmdb=N} - <画质>.<ext>（扁平，父目录是题材库），
        按 size 升序。
  每部  1) teldrive 建 folder 行（size=子文件之和），把视频 + 全部同名侧车
           （.nfo / -poster.jpg / .srt / -thumb.jpg …）的 parent_id 指过去；
        2) docker restart teldrive → /vfs/forget + /vfs/refresh（recursive 传字符串）；
        3) 等旧扁平路径 os.path.exists 为假、新目录可见；
        4) 同步 4 处台账：resource_state.rel/.path/.emby_item、read_verify.path、
           catalog.poster(local:…)、subs_emb.rel/.item_id；
        5) 确认旧路径不存在后 DELETE 旧 Emby 条目；
        6) emby_scan.scan_paths([新目录])，按 Path 精确回查新条目；
        7) 侧车齐全 + 年份/Tmdb 正确 + stream Range 0-1023 = 206。
        任一步失败 → 该部回滚（parent_id/台账/Emby），继续下一部。

用法：
  python3 pertitle_migrate.py --dry-run [--limit 5]
  python3 pertitle_migrate.py --apply   [--limit 5]
  python3 pertitle_migrate.py --apply --limit 10 --genre 剧情片   # 题材 worker

约束：
  · 只动选中的片；只改显式列出的 teldrive 行（视频 + 同名侧车）；
  · 旧 Emby 条目只在旧路径确认不存在后删除；
  · 不碰字幕内容（字幕文件只随目录搬家，字节不变）；
  · 串行模式（无 --genre）全程持有 pipeline/.resource_state.lock，避免与全量台账重建交错。
  · 题材模式（--genre）持 /run/embytg-pertitle-<题材>.lock，同一题材不会并发；
    另持 /run/embytg-pertitle.lock 的共享锁，与串行服务互斥（二者只能活一个）。
    台账锁改为“每次 DB 写入短暂持排他锁”，否则 4 个 worker 会把 --scan 饿死。
"""
import argparse
import contextlib
import fcntl
import json
import os
import re
import sqlite3
import subprocess
import sys
import time
import urllib.error
import urllib.parse
import urllib.request

HERE = os.path.dirname(os.path.abspath(__file__))
DB = os.path.join(HERE, "tg.db")
MNT = "/opt/embytg/mnt/embytg"
PREFIX = "/mnt/embytg"
LOGDIR = os.path.join(HERE, "logs")
LOG = os.path.join(LOGDIR, "pertitle_migrate.log")
JOURNAL_DIR = os.path.join(HERE, "tmp", "pertitle_journal")
RS_LOCK = os.path.join(HERE, ".resource_state.lock")
RUN_LOCK = os.path.join(HERE, ".pertitle_migrate.lock")
SKIP_FILE = os.path.join(HERE, "pertitle_skip.txt")   # 一行一个 rel；# 开头是注释
GLOBAL_LOCK = "/run/embytg-pertitle.lock"          # 串行 loop 的锁；题材 worker 只取共享锁
PARALLEL_MODE = False                              # --genre 时置 True：台账锁降为“写时短暂持锁”
RC = "http://127.0.0.1:5572"

PSQL = ["docker", "exec", "-i", "teldrive-postgres", "psql", "-U", "teldrive",
        "-d", "teldrive", "-Atq", "-F", "\x01", "-v", "ON_ERROR_STOP=1"]

VIDEO_EXT = ("mp4", "mkv", "m4v", "ts", "mov")
# 扁平电影：Movies/<题材>/<片名 (年) {tmdb=N}> - <画质>.<ext>
MOVIE_RE = re.compile(
    r"^Movies/(?P<genre>[^/]+)/"
    r"(?P<title>.+ \((?P<year>\d{4})\) \{tmdb=(?P<tmdb>\d+)\})"
    r"(?P<qual> - [^/]+)\.(?P<ext>" + "|".join(VIDEO_EXT) + r")$")


# ---------------------------------------------------------------- 基础工具
def say(msg):
    print(msg, flush=True)


def log_result(msg):
    os.makedirs(LOGDIR, exist_ok=True)
    line = time.strftime("%Y-%m-%dT%H:%M:%S%z") + " " + msg
    with open(LOG, "a", encoding="utf-8") as f:
        f.write(line + "\n")
    say(line)


def qs(v):
    return "'" + str(v).replace("'", "''") + "'"


def sh(cmd, timeout=180):
    p = subprocess.run(cmd, capture_output=True, text=True, timeout=timeout)
    if p.returncode != 0:
        raise RuntimeError("%s -> rc=%s %s" %
                           (" ".join(cmd[:3]), p.returncode,
                            (p.stderr or p.stdout).strip()[:400]))
    return p.stdout


def psql(sql, timeout=120):
    p = subprocess.run(PSQL + ["-c", sql], capture_output=True, text=True,
                       timeout=timeout)
    if p.returncode != 0:
        raise RuntimeError("psql: " + (p.stderr or p.stdout).strip()[:500])
    return [l.split("\x01") for l in p.stdout.splitlines() if l.strip()]


def tg_connect():
    con = sqlite3.connect(DB, timeout=60, isolation_level=None)
    con.row_factory = sqlite3.Row
    con.execute("pragma busy_timeout=60000")
    return con


def tg_tx(fn):
    con = tg_connect()
    try:
        con.execute("begin immediate")
        try:
            out = fn(con)
            con.execute("commit")
            return out
        except Exception:
            con.execute("rollback")
            raise
    finally:
        con.close()


def pexists(p):
    try:
        return os.path.exists(p)
    except OSError:
        return None


@contextlib.contextmanager
def rs_guard():
    """台账写锁。

    串行模式：main() 已全程持有排他锁，这里什么都不做。
    题材模式：只在真正读/写 tg.db 的瞬间持排他锁。若像串行那样整轮持锁，
    4 个 worker 会把 resource_state.py --scan（同一把锁）饿死；改成写时短暂
    持锁后，--scan 在两次写之间就能插进来。
    """
    if not PARALLEL_MODE:
        yield
        return
    fd = os.open(RS_LOCK, os.O_CREAT | os.O_RDWR, 0o644)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX)
        yield
    finally:
        fcntl.flock(fd, fcntl.LOCK_UN)
        os.close(fd)


def wait_until(fn, timeout, interval=3.0):
    """轮询到 fn() 返回真值；超时返回最后一次结果。"""
    t0 = time.time()
    last = None
    while time.time() - t0 < timeout:
        last = fn()
        if last:
            return last
        time.sleep(interval)
    return last


# ---------------------------------------------------------------- Emby
_EMBY = {}


def emby_init():
    if _EMBY:
        return
    sys.path.insert(0, HERE)
    import emby_scan as ES
    _EMBY["E"] = ES.E.rstrip("/")
    _EMBY["T"] = ES.T
    _EMBY["ES"] = ES


def emby_req(path, method="GET", timeout=60, api_key_query=False):
    emby_init()
    url = _EMBY["E"] + path
    sep = "&" if "?" in path else "?"
    if api_key_query:
        url += sep + urllib.parse.urlencode({"api_key": _EMBY["T"]})
        req = urllib.request.Request(url, method=method)
    else:
        req = urllib.request.Request(url, method=method,
                                     headers={"X-Emby-Token": _EMBY["T"]})
    try:
        with urllib.request.urlopen(req, timeout=timeout) as f:
            body = f.read()
            return f.status, (json.loads(body) if body.strip() else None)
    except urllib.error.HTTPError as e:
        return e.code, None


def emby_user_id():
    if "uid" not in _EMBY:
        code, d = emby_req("/Users")
        if code != 200 or not d:
            raise RuntimeError("Emby /Users 不可用: %s" % code)
        _EMBY["uid"] = d[0]["Id"]
    return _EMBY["uid"]


def emby_find_movie(path):
    """按精确 Path 查 Movie 条目，返回唯一 item dict 或 None。"""
    hits = emby_find_items(path, "Movie")
    if len(hits) > 1:
        raise RuntimeError("同一 Path 有 %d 条 Emby 条目: %s"
                           % (len(hits), [h.get("Id") for h in hits]))
    return hits[0] if hits else None


def emby_find_items(path, types="Movie"):
    params = urllib.parse.urlencode({
        "Recursive": "true", "IncludeItemTypes": types,
        "Fields": "Path,ProductionYear,ProviderIds,Name",
        "Limit": "20", "Path": path})
    code, d = emby_req("/Items?" + params)
    if code != 200 or not d:
        return []
    return [i for i in (d.get("Items") or []) if (i.get("Path") or "") == path]


def emby_item_by_id(item_id):
    code, d = emby_req("/Users/%s/Items/%s?Fields=Path,ProductionYear,ProviderIds,Name"
                       % (emby_user_id(), item_id))
    if code == 404:
        return None
    if code != 200:
        raise RuntimeError("Emby 取条目 %s 失败: %s" % (item_id, code))
    return d


def emby_delete(item_id):
    code, _ = emby_req("/Items/%s" % item_id, method="DELETE", api_key_query=True)
    if code not in (200, 204):
        raise RuntimeError("DELETE Emby 条目 %s -> %s" % (item_id, code))
    return code


def stream_code(item_id):
    emby_init()
    url = "%s/Videos/%s/stream?static=true&api_key=%s" % (_EMBY["E"], item_id, _EMBY["T"])
    req = urllib.request.Request(url, headers={"Range": "bytes=0-1023"})
    try:
        with urllib.request.urlopen(req, timeout=30) as f:
            code = f.status
            f.read(64)
            return code
    except urllib.error.HTTPError as e:
        return e.code
    except Exception:
        return 0


# ---------------------------------------------------------------- 选片 / 计划
def pg_tree_id(path):
    rows = psql(
        "with recursive down as ("
        " select id, name::text as path from files"
        " where parent_id is null and kind='folder' and deleted_at is null"
        " union all"
        " select f.id, d.path || '/' || f.name::text from files f"
        " join down d on f.parent_id = d.id where f.deleted_at is null)"
        " select id from down where path = %s" % qs(path))
    if len(rows) != 1:
        raise RuntimeError("teldrive 路径不唯一/不存在: %s (%d)" % (path, len(rows)))
    return rows[0][0]


def td_children(parent_id):
    rows = psql("select id,name,size,kind from files where parent_id=%s "
                "and status='active' order by name" % qs(parent_id))
    return [{"id": r[0], "name": r[1], "size": int(r[2] or 0), "kind": r[3]}
            for r in rows]


def build_plan(rel, size, emby_item, m):
    genre = m.group("genre")
    folder_name = m.group("title")
    fname = os.path.basename(rel)
    file_stem = fname[: -len(m.group("ext")) - 1]
    new_rel = "Movies/%s/%s/%s" % (genre, folder_name, fname)
    return {
        "rel": rel,
        "size": int(size or 0),
        "emby_item": emby_item or "",
        "genre": genre,
        "folder_name": folder_name,
        "fname": fname,
        "file_stem": file_stem,
        "quality": m.group("qual")[3:],
        "ext": m.group("ext"),
        "tmdb": int(m.group("tmdb")),
        "year": int(m.group("year")),
        "title_expected": folder_name.rsplit(" (", 1)[0],
        "old_path": MNT + "/" + rel,
        "new_rel": new_rel,
        "new_path": MNT + "/" + new_rel,
        "new_dir_host": MNT + "/Movies/%s/%s" % (genre, folder_name),
        "new_dir_container": PREFIX + "/Movies/%s/%s" % (genre, folder_name),
    }


def load_skip():
    """显式跳过名单（命名/年份本身有问题、迁不动的片）。

    2026-12-09 实例：`天上再见 (2019) {tmdb=430424}` 的 NFO 写 2017（TMDB 430424
    确实是 2017 的 Au revoir là-haut），文件名年份错。迁移的身份校验会（正确地）拒绝，
    每一块都要白等 180s 才回滚 —— 这种片进名单，等改名后再迁。
    """
    out = set()
    try:
        with open(SKIP_FILE, encoding="utf-8") as f:
            for line in f:
                line = line.strip()
                if line and not line.startswith("#"):
                    out.add(line)
    except FileNotFoundError:
        pass
    return out


def select_plans(limit, genre=None, cache=None):
    """选出可迁的扁平电影。

    cache：同一轮选片内共享的 {"gid": {...}, "kids": {...}, "planned": set()}。
    以前每个候选都要跑一次整树递归查 genre_id + 一次 td_children，20 部就是 20 次
    全树递归（实测占批量前期 ~10s）。genre 目录 id 不会在选片期变，缓存即可。
    """
    cache = cache if cache is not None else {}
    gid_cache = cache.setdefault("gid", {})
    kids_cache = cache.setdefault("kids", {})
    planned = cache.setdefault("planned", set())
    con = tg_connect()
    try:
        sql = ("select rel,size,emby_item from resource_state "
               "where kind='movie' and rel like 'Movies/%' "
               "and (length(rel)-length(replace(rel,'/','')))=2 ")
        args = []
        if genre:
            sql += "and rel like ? "
            args.append("Movies/%s/%%" % genre)
        rows = con.execute(sql + "order by size asc, rel asc", args).fetchall()
    finally:
        con.close()
    out, skipped = [], []
    skip = load_skip()
    for rel, size, item in rows:
        m = MOVIE_RE.match(rel)
        if not m:
            continue
        if rel in skip:
            skipped.append((rel, "在 pertitle_skip.txt 名单里"))
            continue
        p = build_plan(rel, size, item, m)
        g = p["genre"]
        try:
            gid = gid_cache.get(g)
            if gid is None:
                gid = pg_tree_id("Movies/" + g)
                gid_cache[g] = gid
            kids = kids_cache.get(g)
            if kids is None:
                kids = td_children(gid)
                kids_cache[g] = kids
        except Exception as e:                                # noqa: BLE001
            skipped.append((rel, "teldrive 读取失败: %s" % str(e)[:80]))
            continue
        if any(k["kind"] == "folder" and k["name"] == p["folder_name"] for k in kids) \
                or p["folder_name"] in planned:
            skipped.append((rel, "目标目录已存在"))
            continue
        if pexists(p["new_dir_host"]):
            skipped.append((rel, "目标目录在挂载上已存在"))
            continue
        p["genre_id"] = gid
        p["children"] = kids
        p["sidecars"] = sidecar_rows(p, kids)
        if not p["sidecars"]:
            skipped.append((rel, "无侧车（NFO/海报），不符合 C4 前提"))
            continue
        planned.add(p["folder_name"])
        out.append(p)
        if len(out) >= limit:
            break
    return out, skipped


def select_batch_plans(n):
    """批量选片：先按「该题材最小一部的 size」排序，整批尽量只落在一个题材。

    一次 refresh 的题材数越少，批量越省；跨题材时也能退化成 2-3 个题材。
    """
    con = tg_connect()
    try:
        rows = con.execute(
            "select rel,size,emby_item from resource_state where kind='movie' "
            "and rel like 'Movies/%' "
            "and (length(rel)-length(replace(rel,'/','')))=2").fetchall()
    finally:
        con.close()
    per = {}
    for rel, size, item in rows:
        m = MOVIE_RE.match(rel)
        if not m:
            continue
        per.setdefault(m.group("genre"), []).append(int(size or 0))
    order = sorted(per, key=lambda g: min(per[g]))
    cache = {}
    out, skipped = [], []
    for g in order:
        need = n - len(out)
        if need <= 0:
            break
        pl, sk = select_plans(need, g, cache)
        out += pl
        skipped += sk
    return out, skipped


def sidecar_rows(plan, kids):
    """视频行 + 同 stem 的侧车（stem.xxx / stem-xxx）。"""
    stem = plan["file_stem"]
    res = []
    for k in kids:
        if k["kind"] != "file":
            continue
        n = k["name"]
        if n == plan["fname"] or n.startswith(stem + ".") or n.startswith(stem + "-"):
            res.append(k)
    return res


# ---------------------------------------------------------------- teldrive 变更
def td_move(plan):
    """建 folder + 搬视频与侧车。返回 (folder_id, moved_ids, moved_names)。"""
    gid = plan["genre_id"]
    stem = plan["file_stem"]
    like_prefix = stem + "%"
    # 事务内自洽：插入的 size = 同一快照里被搬走的子文件之和
    sql = """
BEGIN;
WITH src AS (
  SELECT id, size FROM files
  WHERE parent_id = %(gid)s AND status = 'active' AND kind = 'file'
    AND (name = %(fname)s
         OR left(name, length(%(stem)s) + 1) IN (%(dot)s, %(dash)s))
), ins AS (
  INSERT INTO files (user_id, parent_id, name, kind, mime_type, size,
                     status, mod_time, generation)
  SELECT (SELECT user_id FROM files WHERE id = %(vid)s), %(gid)s, %(folder)s, 'folder',
         NULL, coalesce(sum(size), 0), 'active', now(), 1
  FROM src
  RETURNING id
), mv AS (
  UPDATE files SET parent_id = (SELECT id FROM ins),
                   updated_at = now(), generation = generation + 1
  WHERE id IN (SELECT id FROM src)
  RETURNING id, name
)
SELECT (SELECT id FROM ins),
       (SELECT count(*) FROM mv),
       coalesce((SELECT string_agg(name, '|') FROM mv), '');
COMMIT;""" % {
        "gid": qs(gid), "fname": qs(plan["fname"]), "stem": qs(stem),
        "dot": qs(stem + "."), "dash": qs(stem + "-"),
        "vid": qs(plan["video_id"]) if plan.get("video_id") else "NULL",
        "folder": qs(plan["folder_name"]),
    }
    rows = psql(sql, timeout=120)
    if not rows or len(rows[0]) < 2:
        raise RuntimeError("建目录/搬家没有返回结果")
    folder_id, n, names = rows[0][0], int(rows[0][1]), rows[0][2]
    moved = [x for x in names.split("|") if x]
    if n != len(plan["sidecars"]):
        raise RuntimeError("搬家行数不符：预期 %d 实际 %d" % (len(plan["sidecars"]), n))
    return folder_id, moved


def td_rollback(plan, folder_id):
    sql = """
BEGIN;
UPDATE files SET parent_id = %(gid)s, updated_at = now(), generation = generation + 1
 WHERE parent_id = %(fid)s AND status = 'active';
DELETE FROM files WHERE id = %(fid)s AND kind = 'folder';
COMMIT;""" % {"gid": qs(plan["genre_id"]), "fid": qs(folder_id)}
    psql(sql, timeout=120)


def td_restart():
    sh(["docker", "restart", "teldrive"], timeout=240)
    for _ in range(30):
        try:
            out = sh(["docker", "inspect", "-f", "{{.State.Running}}", "teldrive"]).strip()
            if out == "true":
                break
        except Exception:                                     # noqa: BLE001
            pass
        time.sleep(1)
    time.sleep(8)


def rc_post(ep, body, timeout=300):
    req = urllib.request.Request(RC + "/" + ep, method="POST",
                                 data=json.dumps(body).encode(),
                                 headers={"Content-Type": "application/json"})
    with urllib.request.urlopen(req, timeout=timeout) as f:
        return f.read()


def vfs_refresh(genre):
    """刷新题材目录。recursive 必须传字符串 "true"（传 bool 会 500）。

    大题材库（剧情片/动作片 1000+ 条目）首次全递归刷新可能 >30s，HTTP 会超时，
    但 rclone 侧仍在继续做 —— 超时不当失败处理，真正的判据是后面的可见性轮询。
    """
    d = "/Movies/" + genre
    try:
        rc_post("vfs/forget", {"dir": d}, timeout=60)
    except Exception as e:                                    # noqa: BLE001
        say("  ⚠ vfs/forget 失败: %s" % str(e)[:100])
    try:
        rc_post("vfs/refresh", {"dir": d, "recursive": "true"}, timeout=300)
    except Exception as e:                                    # noqa: BLE001
        say("  ⚠ vfs/refresh 未在 HTTP 超时内返回（rclone 侧可能仍在刷新）: %s"
            % str(e)[:100])


# ---------------------------------------------------------------- 台账（tg.db）
def snapshot_db(plan):
    with rs_guard():
        return _snapshot_db(plan)


def _snapshot_db(plan):
    con = tg_connect()
    try:
        rs = con.execute("select * from resource_state where rel=?", (plan["rel"],)).fetchone()
        if rs is None:
            raise RuntimeError("resource_state 无此 rel: %s" % plan["rel"])
        old_abs = plan["old_path"]
        new_abs = plan["new_path"]
        old_stem_abs = os.path.splitext(old_abs)[0]
        rv = [dict(r) for r in con.execute(
            "select * from read_verify where path=? or path like ? or path like ?",
            (plan["rel"], old_stem_abs + ".%", old_stem_abs + "-%")).fetchall()]
        cat = con.execute("select poster from catalog where tmdb_id=? and kind='movie'",
                          (plan["tmdb"],)).fetchone()
        subs = [dict(r) for r in con.execute(
            "select * from subs_emb where item_id=? or rel=?",
            (plan["emby_item"] or "-", old_abs)).fetchall()]
        return {
            "rs": dict(rs), "rs_cols": list(rs.keys()),
            "rv": rv, "poster": (cat["poster"] if cat else None),
            "subs": subs,
        }
    finally:
        con.close()


def db_stage1(plan, snap):
    """改 rel/path、read_verify、catalog.poster（此时还不知道新 Emby id）。"""
    old_rel, new_rel = plan["rel"], plan["new_rel"]
    old_abs, new_abs = plan["old_path"], plan["new_path"]
    old_dir = old_rel.rsplit("/", 1)[0] + "/"
    new_dir = new_rel.rsplit("/", 1)[0] + "/"

    def _do(con):
        n = con.execute("update resource_state set path=?, rel=? where rel=?",
                        (new_abs, new_rel, old_rel)).rowcount
        if n != 1:
            # 题材并行时 resource_state.py --scan 可能恰好在“搬家完成”与“本更新”
            # 之间重建了台账，此时行已经是 new_rel（挂载上路径已存在）。只有
            # “新旧两行都不在”才算真失败 —— 否则这里会把一部好片误回滚。
            n_new = con.execute("select count(*) from resource_state where rel=?",
                                (new_rel,)).fetchone()[0]
            if not (n == 0 and n_new == 1):
                raise RuntimeError("resource_state 更新 %d 行（预期 1；new_rel 命中 %d 行）"
                                   % (n, n_new))
        for r in snap["rv"]:
            p = r["path"]
            np = p
            if p == old_rel:
                np = new_rel
            elif p.startswith(old_dir):
                np = new_dir + p[len(old_dir):]
            con.execute("update read_verify set path=? where path=?", (np, p))
        # catalog.poster 形如 local:Movies/<题材>/<…>-poster.jpg
        poster = snap["poster"]
        if poster and poster.startswith("local:" + old_dir):
            con.execute("update catalog set poster=? where tmdb_id=? and kind='movie'",
                        ("local:" + new_dir + poster[len("local:" + old_dir):],
                         plan["tmdb"]))

    with rs_guard():
        tg_tx(_do)


def db_stage2(plan, new_item_id, old_item_id=None):
    """新条目建好后补 emby_item / subs_emb.item_id。"""
    new_abs = plan["new_path"]
    old_abs = plan["old_path"]
    old_id = str(old_item_id or plan.get("emby_item") or "-")

    def _do(con):
        con.execute("update resource_state set emby_item=?, emby_at=? where rel=?",
                    (str(new_item_id), int(time.time()), plan["new_rel"]))
        # subs_emb.rel 在 stage1 没动（那时还不知道新 item id），这里按旧 rel/旧 id 一起定位
        con.execute("update subs_emb set item_id=?, rel=? where rel=? or item_id=?",
                    (str(new_item_id), new_abs, old_abs, old_id))

    with rs_guard():
        tg_tx(_do)


def db_fix_item_id(plan, item_id):
    """旧条目重扫后 Emby 会给新 id：台账里的 emby_item/subs_emb.item_id 必须跟着换。

    2026-12-09 受控演练发现：回滚把旧条目重建成了 186974，台账却还写着被删的
    85736 —— C1 只比 rel 集合所以看不出来，但后续按 id 找条目会全部落空。
    """
    def _do(con):
        con.execute("update resource_state set emby_item=?, emby_at=? where rel=?",
                    (str(item_id), int(time.time()), plan["rel"]))
        con.execute("update subs_emb set item_id=? where rel=?",
                    (str(item_id), plan["old_path"]))

    with rs_guard():
        tg_tx(_do)


def db_restore(plan, snap, new_item_id=None):
    old_rel, new_rel = plan["rel"], plan["new_rel"]
    old_abs, new_abs = plan["old_path"], plan["new_path"]
    old_dir = old_rel.rsplit("/", 1)[0] + "/"
    new_dir = new_rel.rsplit("/", 1)[0] + "/"
    old_stem_abs = os.path.splitext(old_abs)[0]
    new_stem_abs = os.path.splitext(new_abs)[0]

    def _do(con):
        con.execute("delete from resource_state where rel=? or path=? or path=?",
                    (new_rel, new_abs, old_abs))
        cols = snap["rs_cols"]
        con.execute("insert or replace into resource_state (%s) values (%s)"
                    % (",".join(cols), ",".join("?" * len(cols))),
                    [snap["rs"][c] for c in cols])
        # read_verify：删掉新路径（含侧车），按快照恢复旧路径
        con.execute("delete from read_verify where path=? or path like ? or path like ?",
                    (new_rel, new_stem_abs + ".%", new_stem_abs + "-%"))
        for r in snap["rv"]:
            con.execute("insert or replace into read_verify (path,ok_at,fail_at,err,tries) "
                        "values (?,?,?,?,?)",
                        (r["path"], r["ok_at"], r["fail_at"], r["err"], r["tries"]))
        poster = snap["poster"]
        if poster is not None:
            con.execute("update catalog set poster=? where tmdb_id=? and kind='movie'",
                        (poster, plan["tmdb"]))
        con.execute("delete from subs_emb where item_id=? or rel=?",
                    (str(new_item_id) if new_item_id else "-", new_abs))
        for r in snap["subs"]:
            con.execute("insert or replace into subs_emb (item_id,rel,emb,ext,langs,ts) "
                        "values (?,?,?,?,?,?)",
                        (r["item_id"], r["rel"], r["emb"], r["ext"], r["langs"], r["ts"]))

    with rs_guard():
        tg_tx(_do)


# ---------------------------------------------------------------- 单部迁移
def preflight(plan):
    rows = psql("select id,name,size from files where parent_id=%s and status='active' "
                "and kind='file' and name=%s"
                % (qs(plan["genre_id"]), qs(plan["fname"])))
    if len(rows) != 1:
        raise RuntimeError("teldrive 视频行 %d 条（预期 1）: %s" % (len(rows), plan["fname"]))
    plan["video_id"] = rows[0][0]
    plan["video_size"] = int(rows[0][2])
    kids = td_children(plan["genre_id"])
    plan["children"] = kids
    plan["sidecars"] = sidecar_rows(plan, kids)
    names = {k["name"] for k in plan["sidecars"]}
    if plan["fname"] not in names:
        raise RuntimeError("侧车集合里没有视频行")
    sib = [k for k in kids if k["kind"] == "folder" and k["name"] == plan["folder_name"]]
    if sib:
        raise RuntimeError("目标目录已存在: %s" % plan["folder_name"])
    if pexists(plan["new_dir_host"]):
        raise RuntimeError("目标目录在挂载上已存在: %s" % plan["new_dir_host"])
    if pexists(plan["old_path"]) is not True:
        raise RuntimeError("旧路径不存在或挂载异常: %s" % plan["old_path"])


def old_emby_item(plan):
    """返回 (item_id, item_dict) 或 (None, None)。只认 Path 完全匹配的条目。"""
    it = emby_find_movie(PREFIX + "/" + plan["rel"])
    if it:
        return it["Id"], it
    if not plan["emby_item"]:
        return None, None
    byid = emby_item_by_id(plan["emby_item"])
    if byid is None:
        return None, None
    if (byid.get("Path") or "") != PREFIX + "/" + plan["rel"]:
        raise RuntimeError("台账 emby_item=%s 的 Path 不是旧路径，拒绝删除" % plan["emby_item"])
    return byid["Id"], byid


def verify_sidecars(plan):
    bad = []
    for k in plan["sidecars"]:
        hp = os.path.join(plan["new_dir_host"], k["name"])
        try:
            st = os.stat(hp)
        except OSError as e:
            bad.append("%s: %s" % (k["name"], e))
            continue
        if st.st_size != k["size"]:
            bad.append("%s: size %d != %d" % (k["name"], st.st_size, k["size"]))
    if bad:
        raise RuntimeError("侧车校验失败: " + "; ".join(bad[:3]))
    # 旧扁平路径必须全部消失
    left = [k["name"] for k in plan["sidecars"]
            if pexists(os.path.join(MNT, os.path.dirname(plan["rel"]), k["name"])) is not False]
    if left:
        raise RuntimeError("旧路径仍可见: %s" % left[:3])


def journal_write(plan, state):
    os.makedirs(JOURNAL_DIR, exist_ok=True)
    p = os.path.join(JOURNAL_DIR, re.sub(r"[^\w.-]+", "_", plan["fname"])[:120] + ".json")
    tmp = p + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump({"plan": {k: v for k, v in plan.items() if k not in ("children", "sidecars")},
                   "sidecars": plan.get("sidecars", []), "state": state,
                   "ts": time.strftime("%Y-%m-%dT%H:%M:%S%z")},
                  f, ensure_ascii=False, indent=1)
    os.replace(tmp, p)
    return p


def migrate_one(plan, dry=False):
    t0 = time.time()
    T = {"t0": t0}

    def mark(k):
        T[k] = time.time()

    def phases():
        keys = [("pre", "t0", "pre"), ("move", "pre", "move"), ("refresh", "move", "refresh"),
                ("vis", "refresh", "vis"), ("db1", "vis", "db1"), ("del", "db1", "del"),
                ("scan", "del", "scan"), ("find", "scan", "find"), ("verify", "find", "verify")]
        out = []
        for name, a, b in keys:
            if a in T and b in T:
                out.append("%s=%.1f" % (name, T[b] - T[a]))
        return " ".join(out)

    old_short = plan["rel"]
    if dry:
        say("[DRY] %s" % old_short)
        say("      -> %s" % plan["new_rel"])
        extras = [k["name"] for k in plan["sidecars"] if k["name"] != plan["fname"]]
        say("      侧车 %d: %s" % (len(extras), ", ".join(extras)))
        say("      size=%d tmdb=%d year=%d old_item=%s"
            % (plan["size"], plan["tmdb"], plan["year"], plan["emby_item"]))
        return None

    st = {"phase": "preflight", "folder_id": None, "old_deleted": False,
          "db1": False, "new_item": None}
    snap = None
    jpath = None
    try:
        preflight(plan)
        snap = snapshot_db(plan)
        old_id, old_item = old_emby_item(plan)
        st["old_item"] = old_id
        jpath = journal_write(plan, st)
        mark("pre")

        say("  [%s] 建目录并搬家 (%d 行)" % (plan["folder_name"], len(plan["sidecars"])))
        st["phase"] = "move"
        folder_id, moved = td_move(plan)
        st["folder_id"] = folder_id
        st["moved"] = moved
        journal_write(plan, st)
        mark("move")
        if len(moved) != len(plan["sidecars"]):
            raise RuntimeError("搬运行数不符: %d != %d" % (len(moved), len(plan["sidecars"])))

        st["phase"] = "restart"
        # 2026-12-09 实测：teldrive 每次请求都直接读 Postgres，改完 name/parent_id
        # 只要 vfs/forget+refresh 就能看到新路径，**不需要重启容器**。
        # 之前每部都 docker restart（~15s/部），4040 部等于白烧 17 小时。
        if os.environ.get("PERTITLE_RESTART", "0") == "1":
            say("  restart teldrive（按环境变量要求）")
            td_restart()
        else:
            say("  vfs refresh（不重启 teldrive）")
        vfs_refresh(plan["genre"])
        mark("refresh")

        def _visible():
            return (pexists(plan["old_path"]) is False
                    and pexists(plan["new_dir_host"]) is True)

        if not wait_until(_visible, 60, 2.0):
            raise RuntimeError("刷新后旧路径仍存在或新目录不可见 (old=%s new=%s)"
                               % (pexists(plan["old_path"]), pexists(plan["new_dir_host"])))
        mark("vis")

        st["phase"] = "db1"
        db_stage1(plan, snap)
        st["db1"] = True
        journal_write(plan, st)
        mark("db1")

        # 删旧条目前再确认一次：路径必须不存在
        if pexists(plan["old_path"]) is not False:
            raise RuntimeError("旧路径仍存在，拒绝删除 Emby 条目")
        if old_id:
            st["phase"] = "emby_delete"
            emby_delete(old_id)
            st["old_deleted"] = True
            journal_write(plan, st)
        mark("del")

        st["phase"] = "scan"
        say("  送扫新目录 + 文件路径")
        # runbook/PERTITLE_RUNBOOK + TASKS.md 实测：**只喂目录只会建 Folder 空壳**，
        # Movie 条目必须同时把视频文件路径交给 TargetedScan（2026-12-09 复现：
        # 目录扫描只 created Folder 186098，文件路径扫描 created Movie 186099）。
        r = _EMBY["ES"].scan_paths([plan["new_dir_container"]])
        st["scan_dir"] = r
        if r.get("Failed") or r.get("PathNotFound") or r.get("ParentNotFound"):
            raise RuntimeError("目录送扫失败: %s" % r)
        r2 = _EMBY["ES"].scan_paths([PREFIX + "/" + plan["new_rel"]])
        st["scan_file"] = r2
        if r2.get("Failed") or r2.get("PathNotFound") or r2.get("ParentNotFound"):
            raise RuntimeError("文件送扫失败: %s" % r2)
        mark("scan")

        def _find():
            return emby_find_movie(PREFIX + "/" + plan["new_rel"])

        item = wait_until(_find, 120, 3.0)
        if not item:
            raise RuntimeError("送扫后 120s 内未按 Path 查到新 Movie 条目")
        st["new_item"] = item["Id"]
        journal_write(plan, st)
        mark("find")

        def _ident():
            it = emby_find_movie(PREFIX + "/" + plan["new_rel"])
            if not it:
                return None
            year = it.get("ProductionYear")
            tmdb = (it.get("ProviderIds") or {}).get("Tmdb")
            if not plan["tmdb"]:
                # 无 TMDB 锚点的片（短剧/网大，TMDB 没有条目）：只能校验年份
                return it if str(year) == str(plan["year"]) else None
            if str(year) == str(plan["year"]) and str(tmdb) == str(plan["tmdb"]):
                return it
            return None

        item = wait_until(_ident, 60, 3.0) or item
        st["phase"] = "db2"
        db_stage2(plan, item["Id"], st.get("old_item"))
        journal_write(plan, st)

        st["phase"] = "verify"
        verify_sidecars(plan)
        year = item.get("ProductionYear")
        tmdb = (item.get("ProviderIds") or {}).get("Tmdb")
        if not plan["tmdb"]:
            # 无锚点片：只校年份；tmdb 只能记 None（不臆造 id）
            if str(year) != str(plan["year"]):
                raise RuntimeError("年份不符: %s（预期 %s，无 tmdb 锚点）" % (year, plan["year"]))
            say("  ⚠ 无 tmdb 锚点：只校验了年份 %s，Emby Tmdb=%s" % (year, tmdb))
        elif str(year) != str(plan["year"]) or str(tmdb) != str(plan["tmdb"]):
            raise RuntimeError("身份不符: year=%s tmdb=%s（预期 %s/%s）"
                               % (year, tmdb, plan["year"], plan["tmdb"]))
        code = wait_until(lambda: (stream_code(item["Id"]) == 206) and 206, 90, 4.0)
        if code != 206:
            raise RuntimeError("验播失败: stream=%s" % stream_code(item["Id"]))
        mark("verify")

        st["phase"] = "done"
        try:
            if jpath and os.path.exists(jpath):
                os.remove(jpath)
        except OSError:
            pass
        title_ok = (item.get("Name") or "").strip().startswith(plan["title_expected"].strip())
        n_side = len([k for k in plan["sidecars"] if k["name"] != plan["fname"]])
        log_result(
            "OK old=%s new=%s folder=%s old_item=%s new_item=%s stream=206 year=%s "
            "tmdb=%s sidecars=%d title=%s title_ok=%d elapsed=%.1fs phases=[%s]"
            % (json.dumps(plan["rel"], ensure_ascii=False),
               json.dumps(plan["new_rel"], ensure_ascii=False), folder_id,
               st.get("old_item") or "-", item["Id"], year, tmdb,
               n_side, json.dumps(item.get("Name") or "", ensure_ascii=False),
               1 if title_ok else 0, time.time() - t0, phases()))
        return {"ok": True, "new_item": item["Id"], "stream": 206,
                "year": year, "tmdb": tmdb, "title": item.get("Name"),
                "title_ok": title_ok, "sidecars": n_side}
    except Exception as e:                                    # noqa: BLE001
        st["error"] = str(e)[:300]
        say("  ✗ 失败: %s" % st["error"])
        rb = rollback(plan, st, snap)
        log_result(
            "FAIL old=%s err=%s rollback=%s elapsed=%.1fs phases=[%s]"
            % (json.dumps(plan["rel"], ensure_ascii=False),
               json.dumps(st["error"], ensure_ascii=False), rb, time.time() - t0, phases()))
        return {"ok": False, "error": st["error"], "rollback": rb}


def rollback(plan, st, snap):
    """把这一部恢复到迁移前：teldrive → 台账 → Emby。返回 ok/partial/na。"""
    say("  回滚中…")
    notes = []
    try:
        if st.get("folder_id"):
            try:
                td_rollback(plan, st["folder_id"])
            except Exception as e:                            # noqa: BLE001
                notes.append("td:%s" % str(e)[:100])
            try:
                if os.environ.get("PERTITLE_RESTART", "0") == "1":
                    td_restart()
                vfs_refresh(plan["genre"])
            except Exception as e:                            # noqa: BLE001
                notes.append("refresh:%s" % str(e)[:100])
            ok = wait_until(lambda: (pexists(plan["old_path"]) is True
                                     and pexists(plan["new_dir_host"]) is False), 60, 2.0)
            if not ok:
                notes.append("路径未恢复")
        if snap is not None and st.get("db1"):
            try:
                db_restore(plan, snap, st.get("new_item"))
            except Exception as e:                            # noqa: BLE001
                notes.append("db:%s" % str(e)[:120])
        # Emby：新路径已消失才删新条目；旧条目被删过就重扫旧路径
        try:
            if plan["new_path"] and pexists(plan["new_path"]) is False:
                it = emby_find_movie(PREFIX + "/" + plan["new_rel"])
                if it:
                    emby_delete(it["Id"])
            # 目录扫描会留下一个 Folder 空壳；目录已回滚掉就把它也清掉，避免幽灵条目
            if pexists(plan["new_dir_host"]) is False:
                for it in emby_find_items(plan["new_dir_container"], "Folder"):
                    emby_delete(it["Id"])
            if st.get("old_deleted") and pexists(plan["old_path"]) is True:
                _EMBY["ES"].scan_paths([PREFIX + "/" + plan["rel"]])
                it = wait_until(lambda: emby_find_movie(PREFIX + "/" + plan["rel"]), 90, 3.0)
                if not it:
                    notes.append("旧条目未重建")
                else:
                    # 重扫会分配新 id：台账必须跟上，否则指着一个已删除的条目
                    try:
                        db_fix_item_id(plan, it["Id"])
                    except Exception as e:                # noqa: BLE001
                        notes.append("台账 id:%s" % str(e)[:80])
        except Exception as e:                                # noqa: BLE001
            notes.append("emby:%s" % str(e)[:120])
    except Exception as e:                                    # noqa: BLE001
        notes.append("fatal:%s" % str(e)[:120])
    if notes:
        say("  ⚠ 回滚未完全干净: %s" % "; ".join(notes))
        return "partial(" + ";".join(notes)[:160] + ")"
    say("  回滚完成")
    return "ok"


# ---------------------------------------------------------------- 批量迁移
def batch_prepare(p):
    """选片→快照→建目录+搬家（不做 refresh、不送扫、不动 Emby）。"""
    preflight(p)
    snap = snapshot_db(p)
    old_id, _old_item = old_emby_item(p)
    st = {"phase": "batch_prepare", "folder_id": None, "old_deleted": False,
          "db1": False, "new_item": None, "old_item": old_id}
    jpath = journal_write(p, st)
    st["phase"] = "move"
    folder_id, moved = td_move(p)
    st["folder_id"] = folder_id
    st["moved"] = moved
    journal_write(p, st)
    if len(moved) != len(p["sidecars"]):
        raise RuntimeError("搬运行数不符: %d != %d" % (len(moved), len(p["sidecars"])))
    st["phase"] = "moved"
    return snap, st, jpath


def _visible(p):
    return pexists(p["old_path"]) is False and pexists(p["new_dir_host"]) is True


def migrate_batch(plans):
    """批量：N 部搬家全做完 → 每个题材一次 refresh → 一次送扫 → 逐个回查/验播。

   2026-12-09 改造原因：单部一次 refresh(≈4-7s) + 一次 scan_paths，单部中位 9.4s。
   批量后 refresh/扫描成本被 N 摊薄，实测目标 ≤3s/部。逐部事务与回滚不变：
   任何一部失败只回滚它自己，绝不整批回滚。
   """
    t0 = time.time()
    items = []
    T = {"prepare": 0.0, "refresh": 0.0, "visit": 0.0, "db1": 0.0, "del": 0.0,
         "scan": 0.0, "find": 0.0, "db2": 0.0, "verify": 0.0}

    def stamp(k, a):
        T[k] = T.get(k, 0.0) + (time.time() - a)

    def drop(it, err, kind="fail"):
        it["alive"] = False
        it["error"] = str(err)[:300]
        say("  ✗ [%s] %s" % (it["p"]["folder_name"], it["error"]))

    # ---- 1) 全部搬家（4 线程：每部自己的 psql 事务互不相干，refresh/扫描仍未开始）
    a = time.time()

    def _prep(p):
        it = {"p": p, "snap": None, "st": {"phase": "batch_prepare", "folder_id": None,
                                          "old_deleted": False, "db1": False,
                                          "new_item": None}, "jpath": None,
              "alive": True, "item": None, "error": "", "rb": "na", "t0": time.time()}
        try:
            it["snap"], it["st"], it["jpath"] = batch_prepare(p)
            say("  [move] %s ← %d 行" % (p["folder_name"], len(it["st"]["moved"])))
        except Exception as e:                                # noqa: BLE001
            it["st"]["error"] = str(e)[:300]
            it["alive"] = False
            it["error"] = str(e)[:300]
            say("  ✗ [%s] %s" % (p["folder_name"], it["error"]))
        return it

    emby_init()
    from concurrent.futures import ThreadPoolExecutor
    with ThreadPoolExecutor(max_workers=4) as ex:
        items = list(ex.map(_prep, plans))
    stamp("prepare", a)
    alive = [it for it in items if it["alive"]]
    if not alive:
        return items, (time.time() - t0), T

    # ---- 2) 每个题材一次 forget+refresh（本批涉及的题材目录）
    a = time.time()
    genres = sorted({it["p"]["genre"] for it in alive})
    say("  刷新题材 %d 个: %s" % (len(genres), "、".join(genres)))
    for g in genres:
        vfs_refresh(g)
    stamp("refresh", a)

    # ---- 3) 可见性：旧扁平路径消失 + 新目录出现
    a = time.time()
    deadline = time.time() + 120
    while time.time() < deadline:
        pend = [it for it in alive if not _visible(it["p"])]
        if not pend:
            break
        time.sleep(2.0)
    for it in list(alive):
        if not _visible(it["p"]):
            drop(it, "刷新后旧路径仍存在或新目录不可见 (old=%s new=%s)"
                 % (pexists(it["p"]["old_path"]), pexists(it["p"]["new_dir_host"])))
            alive.remove(it)
    stamp("visit", a)
    if not alive:
        return items, (time.time() - t0), T

    # ---- 4) 台账 stage1（rel/path/read_verify/catalog.poster）
    a = time.time()
    for it in list(alive):
        try:
            db_stage1(it["p"], it["snap"])
            it["st"]["db1"] = True
            it["st"]["phase"] = "db1"
            journal_write(it["p"], it["st"])
        except Exception as e:                                # noqa: BLE001
            drop(it, "台账 stage1: %s" % e)
            alive.remove(it)
    stamp("db1", a)

    # ---- 5) 删旧 Emby 条目（旧路径已确认不存在）
    a = time.time()
    for it in list(alive):
        try:
            if pexists(it["p"]["old_path"]) is not False:
                raise RuntimeError("旧路径仍存在，拒绝删除 Emby 条目")
            old_id = it["st"].get("old_item")
            if old_id:
                it["st"]["phase"] = "emby_delete"
                emby_delete(old_id)
                it["st"]["old_deleted"] = True
                journal_write(it["p"], it["st"])
        except Exception as e:                                # noqa: BLE001
            drop(it, "删旧条目: %s" % e)
            alive.remove(it)
    stamp("del", a)

    # ---- 6) 一次送扫：N 个新目录 + N 个视频文件
    if alive:
        a = time.time()
        paths = []
        for it in alive:
            paths.append(it["p"]["new_dir_container"])
            paths.append(PREFIX + "/" + it["p"]["new_rel"])
        say("  一次送扫 %d 条路径（%d 部）" % (len(paths), len(alive)))
        try:
            r = _EMBY["ES"].scan_paths(paths)
        except Exception as e:                                # noqa: BLE001
            r = {"Failed": len(alive), "err": str(e)[:200]}
        say("  扫描结果: %s" % {k: v for k, v in r.items() if k != "ids"})
        stamp("scan", a)

    # ---- 7) 按 Path 逐个回查（双向差集：拿不到的部单独回滚）
    a = time.time()
    if alive:
        deadline = time.time() + 180
        while time.time() < deadline:
            pend = [it for it in alive if not it["item"]]
            if not pend:
                break
            for it in pend:
                try:
                    it["item"] = emby_find_movie(PREFIX + "/" + it["p"]["new_rel"])
                except Exception:                             # noqa: BLE001
                    it["item"] = None
            if alive and not [it for it in alive if not it["item"]]:
                break
            time.sleep(3.0)
        for it in list(alive):
            if not it["item"]:
                drop(it, "送扫后 180s 内未按 Path 查到新 Movie 条目")
                alive.remove(it)
    stamp("find", a)

    # ---- 8) 台账 stage2 + 侧车/身份校验
    a = time.time()
    for it in list(alive):
        try:
            p, item = it["p"], it["item"]
            year = item.get("ProductionYear")
            tmdb = (item.get("ProviderIds") or {}).get("Tmdb")
            if str(year) != str(p["year"]) or str(tmdb) != str(p["tmdb"]):
                raise RuntimeError("身份不符: year=%s tmdb=%s（预期 %s/%s）"
                                   % (year, tmdb, p["year"], p["tmdb"]))
            db_stage2(p, item["Id"], it["st"].get("old_item"))
            it["st"]["phase"] = "db2"
            it["st"]["new_item"] = item["Id"]
            journal_write(p, it["st"])
            verify_sidecars(p)
        except Exception as e:                                # noqa: BLE001
            drop(it, "stage2/侧车: %s" % e)
            alive.remove(it)
    stamp("db2", a)

    # ---- 9) 并行验播 206（每部都验，并发 6，仍逐部判定）
    a = time.time()
    if alive:
        from concurrent.futures import ThreadPoolExecutor
        def _chk(it):
            return wait_until(lambda: (stream_code(it["item"]["Id"]) == 206) and 206,
                              90, 3.0) == 206
        with ThreadPoolExecutor(max_workers=6) as ex:
            oks = list(ex.map(_chk, alive))
        for it, ok in zip(list(alive), oks):
            if not ok:
                drop(it, "验播失败: stream=%s" % stream_code(it["item"]["Id"]))
                alive.remove(it)
    stamp("verify", a)

    # ---- 10) 逐部记账；失败只回滚自己
    batch_elapsed = time.time() - t0
    for it in items:
        p = it["p"]
        if it["alive"]:
            it["st"]["phase"] = "done"
            try:
                if it["jpath"] and os.path.exists(it["jpath"]):
                    os.remove(it["jpath"])
            except OSError:
                pass
            item = it["item"]
            title_ok = (item.get("Name") or "").strip().startswith(p["title_expected"].strip())
            n_side = len([k for k in p["sidecars"] if k["name"] != p["fname"]])
            log_result(
                "OK batch=%d/%d old=%s new=%s old_item=%s new_item=%s stream=206 "
                "year=%s tmdb=%s sidecars=%d title_ok=%d elapsed=%.1fs"
                % (len(plans), len(items), json.dumps(p["rel"], ensure_ascii=False),
                   json.dumps(p["new_rel"], ensure_ascii=False),
                   it["st"].get("old_item") or "-", item["Id"],
                   item.get("ProductionYear"), (item.get("ProviderIds") or {}).get("Tmdb"),
                   n_side, 1 if title_ok else 0, time.time() - it["t0"]))
            it["ok"] = True
        else:
            try:
                it["rb"] = rollback(p, it["st"], it["snap"]) if it["snap"] else "na"
            except Exception as e:                            # noqa: BLE001
                it["rb"] = "partial(%s)" % str(e)[:120]
            log_result(
                "FAIL batch=%d/%d old=%s err=%s rollback=%s elapsed=%.1fs"
                % (len(plans), len(items), json.dumps(p["rel"], ensure_ascii=False),
                   json.dumps(it["error"], ensure_ascii=False), it["rb"],
                   time.time() - it["t0"]))
            it["ok"] = False
    say("\n=== 批量完成：成功 %d / 失败 %d，%.1fs，单部均 %.2fs ===\n  阶段: %s"
        % (sum(1 for it in items if it["ok"]), sum(1 for it in items if not it["ok"]),
           batch_elapsed, batch_elapsed / max(1, len(items)),
           " ".join("%s=%.1f" % (k, v) for k, v in T.items())))
    return items, batch_elapsed, T


def batch_c1_check():
    """批后 C1 核对（只判 Movies/ 四方差集）。失败返回 False，绝不“继续跑着看”。"""
    sys.path.insert(0, HERE)
    try:
        import pertitle_c1_gate as G
        res = G.compute()
    except Exception as e:                                    # noqa: BLE001
        say("  ⚠ C1 取数失败（按不通过处理）: %s" % str(e)[:200])
        return False
    m = res.get("movie") or {}
    ok = bool(res.get("pass"))
    say("  C1 电影侧: only_td=%s only_led=%s only_emby=%s missing_emby=%s -> %s"
        % (m.get("only_td"), m.get("only_led"), m.get("only_emby"),
           m.get("missing_emby"), "PASS" if ok else "FAIL"))
    if not ok:
        log_result("C1_FAIL movie=%s" % json.dumps(m, ensure_ascii=False)[:400])
    return ok


# ---------------------------------------------------------------- main
def main():
    global PARALLEL_MODE
    ap = argparse.ArgumentParser()
    ap.add_argument("--limit", type=int, default=5)
    ap.add_argument("--batch", type=int, default=20,
                    help="批量大小：N 部一起搬家/刷新/送扫（1=旧单部模式）")
    ap.add_argument("--genre", default="", help="只迁该题材（Movies/<genre>），并改用题材锁")
    g = ap.add_mutually_exclusive_group()
    g.add_argument("--dry-run", action="store_true")
    g.add_argument("--apply", action="store_true")
    ap.add_argument("--count", action="store_true",
                    help="只打印「真正可迁」的部数（给 pertitle_loop.sh 判停用）")
    a = ap.parse_args()
    if a.count:
        # 2026-12-09（E437）：loop 原来用 SQL 数 resource_state 里还剩多少扁平电影，
        # 而真正能迁的还要过 skip 名单 / tmdb 身份 / 侧车 等筛子 —— 两个数永远对不上，
        # 剩 26 部时 loop 每 7 秒空转一块、最后报 P2「迁移停住」假警。
        # 判停必须问迁移器自己「还能选几部」。
        plans, _ = select_plans(10 ** 6)
        print(len(plans))
        return 0
    apply = bool(a.apply)
    genre = (a.genre or "").strip().strip("/")
    if a.limit <= 0:
        say("--limit 必须 > 0")
        return 2
    if a.batch < 1:
        say("--batch 必须 >= 1")
        return 2

    # 单实例：串行用全局锁；题材模式用题材锁（同题材不并发，不同题材可并行）
    if genre:
        safe = re.sub(r"[^\w\u4e00-\u9fff.-]+", "_", genre)
        run_lock_path = "/run/embytg-pertitle-%s.lock" % safe
    else:
        run_lock_path = RUN_LOCK
    run_fd = os.open(run_lock_path, os.O_CREAT | os.O_RDWR, 0o644)
    try:
        fcntl.flock(run_fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except OSError:
        say("另一个 pertitle_migrate 正在跑（%s 被占用）" % run_lock_path)
        return 3

    global_fd = None
    if genre:
        # 题材 worker 只持全局锁的“共享”份：彼此可共存，但串行 loop 的独占锁
        # 会立刻失败 → 串行服务与并行 worker 永远不会同时动库。
        global_fd = os.open(GLOBAL_LOCK, os.O_CREAT | os.O_RDWR, 0o644)
        try:
            fcntl.flock(global_fd, fcntl.LOCK_SH | fcntl.LOCK_NB)
        except OSError:
            say("串行 per-title 服务正在跑（%s 被独占），题材 worker 退出" % GLOBAL_LOCK)
            return 3
        PARALLEL_MODE = True
        try:
            pg_tree_id("Movies/" + genre)
        except Exception as e:                                # noqa: BLE001
            say("题材不存在或 teldrive 读取失败: %s" % str(e)[:200])
            return 2

    if apply:
        if sh(["systemctl", "is-active", "embytg-mount"]).strip() != "active":
            say("embytg-mount 不在 active，先修挂载再跑")
            return 4
        if sh(["docker", "inspect", "-f", "{{.State.Running}}", "teldrive"]).strip() != "true":
            say("teldrive 容器未运行")
            return 4
        # 上次被 kill 留下的半截 journal：先补完/清理，状态含糊就停手。
        # 这一步会写 tg.db，必须持台账锁（串行 rs_guard 是空操作，锁在这里显式拿）。
        if a.batch > 1:
            import pertitle_resume as R
            rfd = os.open(RS_LOCK, os.O_CREAT | os.O_RDWR, 0o644)
            try:
                fcntl.flock(rfd, fcntl.LOCK_EX)
                rc_r = R.run_all(apply=True)
            finally:
                fcntl.flock(rfd, fcntl.LOCK_UN)
                os.close(rfd)
            if rc_r != 0:
                say("!! 残留 journal 状态不明，先人工处理再跑批量")
                return 6

    if a.batch > 1 and not genre:
        plans, skipped = select_batch_plans(a.limit)
    else:
        plans, skipped = select_plans(a.limit, genre or None)
    say("=== 选中 %d 部（--limit %d%s）%s ==="
        % (len(plans), a.limit, (" --genre " + genre) if genre else "",
           "DRY-RUN" if not apply else "APPLY"))
    for p in plans:
        say("  %8.1fMB %s" % (p["size"] / 1e6, p["rel"]))
    for rel, why in skipped[:10]:
        say("  [skip] %s | %s" % (rel, why))
    if len(plans) < a.limit:
        say("⚠ 可选片不足：只找到 %d 部" % len(plans))

    if not apply:
        for p in plans:
            migrate_one(p, dry=True)
        return 0

    # 全量台账重建与本脚本互斥（--scan 也 flock 同一文件）。
    # 串行：整轮持排他锁（原行为不变）。题材并行：db 写入处由 rs_guard() 短暂持锁。
    rs_fd = None
    if not PARALLEL_MODE:
        rs_fd = os.open(RS_LOCK, os.O_CREAT | os.O_RDWR, 0o644)
        t_wait = time.time()
        fcntl.flock(rs_fd, fcntl.LOCK_EX)
        if time.time() - t_wait > 2:
            say("（等待 resource_state --scan 释放锁 %.0fs）" % (time.time() - t_wait))
    try:
        results = []
        if a.batch > 1:
            # 批量模式：每批 N 部，批内 refresh/送扫各一次；批后立刻核对 C1。
            for i in range(0, len(plans), a.batch):
                chunk = plans[i:i + a.batch]
                say("\n=== 第 %d 批（%d 部） ===" % (i // a.batch + 1, len(chunk)))
                items, el, ph = migrate_batch(chunk)
                results.extend([{"ok": bool(it.get("ok"))} for it in items])
                g = batch_c1_check()
                if not g:
                    say("!!! 本批 C1 不平衡，停止后续批次（已成功的部不回滚，先人工看）")
                    return 5
                say("批耗时 %.1fs / %d 部 = %.2fs/部"
                    % (el, len(items), el / max(1, len(items))))
        else:
            for i, p in enumerate(plans, 1):
                say("\n=== [%d/%d] %s ===" % (i, len(plans), p["rel"]))
                results.append(migrate_one(p))
        ok = sum(1 for r in results if r and r.get("ok"))
        say("\n=== 完成：成功 %d / 失败 %d ===" % (ok, len(results) - ok))
        return 0 if ok == len(plans) else 1
    finally:
        if rs_fd is not None:
            fcntl.flock(rs_fd, fcntl.LOCK_UN)
            os.close(rs_fd)


if __name__ == "__main__":
    sys.exit(main())
