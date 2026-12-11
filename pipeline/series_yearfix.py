#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""series_yearfix.py —— 剧集目录「(未知)」→ 真实年份，逐剧事务迁移

背景
----
2026-12-09 早上直接改了 167 个剧集目录名，Emby 条目的 Path 不随存储改名更新，
1483 集全部 404，已回滚。本脚本按已验证的 per-title 电影配方重做：

  1) teldrive 建新 folder 行（新年份名），把旧目录的全部直接子项（Season 目录、
     tvshow.nfo、poster）parent_id 指过去；旧 folder 行软删（trashed），
     不 DELETE —— upload_sessions 对旧 folder 有 FK RESTRICT。
  2) /vfs/forget + /vfs/refresh 递归到库根 TV/国产剧（recursive 必须传字符串）。
  3) 等旧路径 os.path.exists=False、新目录=True。
  4) 同步 4 处台账：resource_state.rel/.path/.emby_item、read_verify.path、
     catalog.poster（顺带 title 的 (未知)）、subs_emb.rel/.item_id。
  5) 旧路径确认不存在后，删旧 Emby Episode/Season/Series（逐条显式删，防孤儿）。
  6) 送扫新目录 + 每个新集文件路径；按 Path 精确回查 Series/Episode。
  7) 逐集验播 206；侧车齐、尺寸不变、身份（tmdb/年）一致。
  8) 失败只回滚该剧；批后跑 C1 闸门。

年份只取 catalog.date（TMDB 首播日），没有 date / kind != tv / 目录名冲突的
一律记 pipeline/series_skip.txt，不猜。

用法
----
  python3 series_yearfix.py --dry-run --limit 1
  python3 series_yearfix.py --apply --limit 1 --batch 1
  python3 series_yearfix.py --apply --limit 10 --batch 10
  python3 series_yearfix.py --apply --limit 50 --batch 50
  python3 series_yearfix.py --gate          # 只跑迁移范围 C1 闸门
  python3 series_yearfix.py --recover       # 处理残留 journal
"""
import argparse
import contextlib
import fcntl
import json
import os
import re
import sqlite3
import sys
import time
import urllib.error
import urllib.parse
import urllib.request

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)

import pertitle_migrate as PM                                  # noqa: E402
from concurrent.futures import ThreadPoolExecutor              # noqa: E402

DB = PM.DB
MNT = PM.MNT
PREFIX = PM.PREFIX
LIB = "TV/国产剧"
LOG = os.path.join(HERE, "logs", "series_yearfix.log")
JOURNAL_DIR = os.path.join(HERE, "tmp", "series_yearfix_journal")
MANIFEST = os.path.join(HERE, "tmp", "series_yearfix_manifest.json")
SKIP_FILE = os.path.join(HERE, "series_skip.txt")
VIDEO_EXT = (".mp4", ".mkv", ".m4v", ".ts", ".mov")
YEAR_BAD_RE = re.compile(r"\(未知\)")
TMDB_RE = re.compile(r"\{tmdb=(\d+)\}")


def say(msg):
    print(msg, flush=True)


def log_result(msg):
    os.makedirs(os.path.dirname(LOG), exist_ok=True)
    with open(LOG, "a", encoding="utf-8") as f:
        f.write(time.strftime("%Y-%m-%dT%H:%M:%S%z") + " " + msg + "\n")


def qs(v):
    return "'" + str(v).replace("'", "''") + "'"


def psql(sql, timeout=120):
    return PM.psql(sql, timeout=timeout)


def tg_connect():
    return PM.tg_connect()


def tg_tx(fn):
    return PM.tg_tx(fn)


def wait_until(fn, timeout, interval=3.0):
    return PM.wait_until(fn, timeout, interval)


@contextlib.contextmanager
def rs_lock():
    # 串行模式：main() 已全程持锁，这里不重复 flock（同进程第二个 fd 会死锁）
    if not PM.PARALLEL_MODE:
        yield
        return
    fd = os.open(PM.RS_LOCK, os.O_CREAT | os.O_RDWR, 0o644)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX)
        yield
    finally:
        fcntl.flock(fd, fcntl.LOCK_UN)
        os.close(fd)


# ---------------------------------------------------------------- teldrive
def td_lib_id():
    return PM.pg_tree_id(LIB)


def td_children(parent_id):
    return PM.td_children(parent_id)


def td_folder_row(folder_id):
    rows = psql("select id,user_id,parent_id,name,size,status,coalesce(deleted_at::text,'') "
                "from files where id=%s" % qs(folder_id))
    if len(rows) != 1:
        raise RuntimeError("teldrive folder 行不存在: %s" % folder_id)
    r = rows[0]
    return {"id": r[0], "user_id": r[1], "parent_id": r[2], "name": r[3],
            "size": int(r[4] or 0), "status": r[5], "deleted_at": r[6]}


def td_rename(plan):
    """原地改 folder 行 name（不建/不删行，避免 teldrive 后台递归回收误伤子项）。

    2026-12-09 实测：对 folder 行 status/删除 会触发后台任务按旧 parent 递归
    标 trashed，已搬到新目录的 Season 也被连带回收。folder 改名只是一行 UPDATE，
    VFS forget/refresh 后新名即可见；Emby 侧仍按配方删旧树/送扫。
    """
    old = td_folder_row(plan["folder_id"])
    if old["status"] != "active" or old["deleted_at"]:
        raise RuntimeError("旧 folder 不是 active: %s" % old)
    if old["name"] != plan["old_name"]:
        raise RuntimeError("旧 folder 名不符: %r != %r" % (old["name"], plan["old_name"]))
    if old["parent_id"] != plan["parent_id"]:
        raise RuntimeError("旧 folder 父目录不符")
    rows = psql("UPDATE files SET name=%s, updated_at=now(), "
                "generation=generation+1 WHERE id=%s AND name=%s AND status='active' "
                "RETURNING id" % (qs(plan["new_name"]), qs(plan["folder_id"]),
                                  qs(plan["old_name"])), timeout=120)
    if len(rows) != 1:
        raise RuntimeError("folder 改名 %d 行（预期 1）" % len(rows))
    return plan["folder_id"]


def td_restore(plan, new_folder_id):
    """原地把 folder 行 name 改回旧名。"""
    rows = psql("UPDATE files SET name=%s, updated_at=now(), "
                "generation=generation+1 WHERE id=%s AND name=%s AND status='active' "
                "RETURNING id" % (qs(plan["old_name"]), qs(new_folder_id),
                                  qs(plan["new_name"])), timeout=120)
    if len(rows) != 1:
        # 可能已经改回（重复回滚）：名字等于旧名也算成功
        cur = td_folder_row(new_folder_id)
        if cur["name"] == plan["old_name"]:
            return new_folder_id
        raise RuntimeError("folder 回滚改名 %d 行（预期 1）" % len(rows))
    return rows[0][0]


def vfs_forget(d):
    try:
        PM.rc_post("vfs/forget", {"dir": d}, timeout=60)
    except Exception as e:                                     # noqa: BLE001
        say("  ⚠ vfs/forget %s: %s" % (d, str(e)[:100]))


def vfs_refresh_dir(d, timeout=90):
    """只刷新一个目录（非递归）。recursive 必须是字符串 "false"。"""
    try:
        return PM.rc_post("vfs/refresh", {"dir": d, "recursive": "false"},
                          timeout=timeout)
    except Exception as e:                                     # noqa: BLE001
        say("  ⚠ vfs/refresh %s: %s" % (d, str(e)[:100]))
        return None


def vfs_refresh_plans(plans):
    """刷新这一批涉及的目录。

    不要对 TV/国产剧 做 recursive=true：1489 个子目录 × 25k 文件会让
    rclone 发几千个 listing，teldrive API 被拖到 14s/请求（2026-12-09 实测）。
    正确做法：forget 每个旧/新剧目录 + 库根，再逐个 refresh 非递归。
    """
    parent = "/" + LIB
    dirs = set()
    for p in plans:
        dirs.add("/" + p["old_rel"])
        dirs.add("/" + p["new_rel"])
    for d in sorted(dirs):
        vfs_forget(d)
    vfs_forget(parent)
    vfs_refresh_dir(parent, timeout=120)
    for p in plans:
        vfs_refresh_dir("/" + p["new_rel"])
        vfs_refresh_dir("/" + p["old_rel"])


def visible_ok(plan):
    return (PM.pexists(plan["old_path"]) is False
            and PM.pexists(plan["new_dir_host"]) is True)


# ---------------------------------------------------------------- Emby
def emby_series(path):
    hits = PM.emby_find_items(path, "Series")
    if len(hits) > 1:
        raise RuntimeError("同一 Path 有 %d 个 Series: %s" % (len(hits), path))
    return hits[0] if hits else None


LIBDB = "/var/lib/docker/volumes/embytg_embydata/_data/data/library.db"


def _emby_db_items(series_id, typ):
    """从 Emby library.db 直接列子项（/Shows/{id}/Episodes 刚扫完会短暂返回 0）。"""
    try:
        con = sqlite3.connect("file:%s?mode=ro" % LIBDB, uri=True, timeout=20)
        try:
            return [{"Id": str(r[0]), "Path": r[1] or "", "Name": r[2] or ""}
                    for r in con.execute(
                        "select Id,Path,Name from MediaItems where SeriesId=? and type=? "
                        "order by ParentIndexNumber,IndexNumber,Id", (str(series_id), typ))]
        finally:
            con.close()
    except Exception:                                          # noqa: BLE001
        return []


def emby_episodes(sid):
    out, start = [], 0
    try:
        while True:
            code, d = PM.emby_req("/Shows/%s/Episodes?Fields=Path,Name,IndexNumber,"
                                  "ParentIndexNumber,SeriesId&Limit=1000&StartIndex=%d"
                                  % (sid, start))
            if code != 200 or not d:
                break
            items = d.get("Items") or []
            out.extend(items)
            if len(items) < 1000:
                break
            start += len(items)
    except Exception:                                          # noqa: BLE001
        out = []
    db = _emby_db_items(sid, 8)
    if len(db) > len(out):
        # 合并，按 Id 去重
        seen = {str(x.get("Id")) for x in out}
        for x in db:
            if str(x["Id"]) not in seen:
                out.append(x)
    return out


def emby_seasons(sid):
    try:
        code, d = PM.emby_req("/Shows/%s/Seasons?Fields=Path,Name,IndexNumber&Limit=100"
                              % sid)
        if code == 200 and d and d.get("Items"):
            return d.get("Items")
    except Exception:                                          # noqa: BLE001
        pass
    return _emby_db_items(sid, 7)


def emby_delete_tolerant(item_id):
    code, _ = PM.emby_req("/Items/%s" % item_id, method="DELETE", api_key_query=True)
    if code not in (200, 204, 404):
        raise RuntimeError("DELETE Emby 条目 %s -> %s" % (item_id, code))
    return code


def emby_delete_tree(plan):
    """删旧 Series 及其 Episode/Season；逐条显式删，避免孤儿。"""
    it = PM.emby_item_by_id(plan["series_id"])
    if it is None:
        return 0
    if (it.get("Path") or "").rstrip("/") != plan["old_container"].rstrip("/"):
        raise RuntimeError("旧 Series %s 的 Path 不是旧目录，拒绝删除: %s"
                           % (plan["series_id"], it.get("Path")))
    eps = emby_episodes(plan["series_id"])
    seasons = emby_seasons(plan["series_id"])
    # 先把所有集的路径校验完，再开始删；否则删到一半失败会留下半截树
    bad = []
    for ep in eps:
        p = (ep.get("Path") or "").rstrip("/")
        # 只允许旧路径：新路径是真实文件，删 Emby 条目可能连带删文件
        if not p.startswith(plan["old_container"] + "/"):
            bad.append((ep.get("Id"), p))
    if bad:
        raise RuntimeError("Episode 的 Path 不在旧目录，拒绝删除: %s" % bad[:3])
    for ep in eps:
        emby_delete_tolerant(ep["Id"])
    for se in seasons:
        emby_delete_tolerant(se["Id"])
    emby_delete_tolerant(plan["series_id"])
    # 旧目录下的 Folder 空壳（如果有）也一并清掉；此时旧路径已不存在
    if PM.pexists(plan["old_path"]) is False:
        for sh in PM.emby_find_items(plan["old_container"], "Folder"):
            emby_delete_tolerant(sh["Id"])
    left = []
    for ep in eps:
        if PM.emby_item_by_id(ep["Id"]) is not None:
            left.append(ep["Id"])
    if PM.emby_item_by_id(plan["series_id"]) is not None:
        left.append(plan["series_id"])
    if left:
        # 2026-12-09（E441/E443）：Emby 4.10 的 DELETE /Items 要先删磁盘文件，
        # 而改名后旧路径已不存在 → 恒回 404，删旧树在这里必然留残余。
        # 唯一出口是库行删除（clean_dup_items.delete_items_by_id：flock → 停容器 →
        # 含 WAL 备份 → 只删行 → 起容器），与 clean_ghost_movies 同一把锁。
        import clean_dup_items as CD
        res = CD.delete_items_by_id(left)
        if res.get("skipped"):
            raise RuntimeError("库行删除被锁占用，稍后重试: %s" % res)
        left = [i for i in left if PM.emby_item_by_id(i) is not None]
    if left:
        raise RuntimeError("旧 Emby 条目未删净: %s" % left[:5])
    return len(eps)


def emby_clean_path(plan):
    """清掉自动扫描在新路径下建出的条目（稍后我们会统一重建）。"""
    n = 0
    it = emby_series(plan["new_container"])
    if it:
        for ep in emby_episodes(it["Id"]):
            emby_delete_tolerant(ep["Id"])
            n += 1
        for se in emby_seasons(it["Id"]):
            emby_delete_tolerant(se["Id"])
        emby_delete_tolerant(it["Id"])
    for typ in ("Folder", "Season", "Episode"):
        for x in PM.emby_find_items(plan["new_container"], typ):
            emby_delete_tolerant(x["Id"])
            n += 1
    return n


def scan_plan(plan):
    paths = [plan["new_container"]] + [PREFIX + "/" + e["new_rel"] for e in plan["episodes"]]
    r = _EMBY_ES.scan_paths(paths)
    bad = {k: r.get(k) for k in ("Failed", "PathNotFound", "ParentNotFound") if r.get(k)}
    if bad:
        raise RuntimeError("送扫失败: %s" % bad)
    # 2026-12-09（E443/E444 同族）：`Created` 只代表 Emby 插了行，不代表**能播**。
    # 新条目要 probe 完才有字节，紧接着 verify 会读到空 → 判 206 失败；
    # 批末 C1 也会因「Emby 少几集」假红（实测 9 != 13、16 != 18 都是这一件事）。
    # 这里等 media.gap 收敛再交棒；重复 ScanPath 是幂等的。
    for _ in range(8):
        gap = (r.get("media") or {}).get("gap") or []
        if not gap:
            break
        time.sleep(15)
        r = _EMBY_ES.scan_paths(paths)
        say("  [scan] 等 probe 收敛：gap %d" % len(gap))
    return r


def find_new_series(plan):
    it = emby_series(plan["new_container"])
    if not it:
        return None
    if str(it.get("ProductionYear")) != str(plan["year"]):
        raise RuntimeError("新 Series 年份 %s != %s" % (it.get("ProductionYear"), plan["year"]))
    tmdb = (it.get("ProviderIds") or {}).get("Tmdb")
    if str(tmdb) != str(plan["tmdb"]):
        raise RuntimeError("新 Series tmdb %s != %s" % (tmdb, plan["tmdb"]))
    return it


def new_episode_map(plan, sid):
    eps = emby_episodes(sid)
    out = {}
    for e in eps:
        p = (e.get("Path") or "").rstrip("/")
        if p.startswith(plan["new_container"] + "/"):
            out[p] = e
    return out


# ---------------------------------------------------------------- 台账
def snapshot_db(plan):
    con = tg_connect()
    try:
        rs = [dict(r) for r in con.execute(
            "select * from resource_state where rel like ?", (plan["old_rel"] + "/%",))]
        if len(rs) != len(plan["episodes"]):
            raise RuntimeError("台账集数 %d != 计划 %d" % (len(rs), len(plan["episodes"])))
        rv = [dict(r) for r in con.execute(
            "select * from read_verify where path like ?", (plan["old_rel"] + "/%",))]
        cat = con.execute("select * from catalog where tmdb_id=? and kind='tv'",
                          (plan["tmdb"],)).fetchone()
        if cat is None:
            raise RuntimeError("catalog 无 tv/%s" % plan["tmdb"])
        old_ids = [str(r["emby_item"]) for r in rs if r["emby_item"]]
        subs = []
        if old_ids:
            for i in range(0, len(old_ids), 500):
                chunk = old_ids[i:i + 500]
                subs.extend(dict(r) for r in con.execute(
                    "select * from subs_emb where rel like ? or rel like ? or item_id in (%s)"
                    % ",".join("?" * len(chunk)),
                    (PREFIX + "/" + plan["old_rel"] + "/%", plan["old_rel"] + "/%",
                     *chunk)))
        else:
            subs = [dict(r) for r in con.execute(
                "select * from subs_emb where rel like ? or rel like ?",
                (PREFIX + "/" + plan["old_rel"] + "/%", plan["old_rel"] + "/%"))]
        # 去重（同一行可能被两个条件命中）
        uniq = {}
        for r in subs:
            uniq[(r["item_id"], r["rel"])] = r
        return {"rs": rs, "rs_cols": list(rs[0].keys()) if rs else [],
                "rv": rv, "cat": dict(cat), "subs": list(uniq.values())}
    finally:
        con.close()


def db_stage1(plan, snap):
    old_dir, new_dir = plan["old_rel"] + "/", plan["new_rel"] + "/"
    old_host = MNT + "/" + old_dir
    new_host = MNT + "/" + new_dir
    old_cont = PREFIX + "/" + old_dir
    new_cont = PREFIX + "/" + new_dir

    def _do(con):
        n = con.execute(
            "update resource_state set rel=?||substr(rel,?+1), path=?||substr(path,?+1) "
            "where rel like ?||'%'",
            (new_dir, len(old_dir), new_host, len(old_host), old_dir)).rowcount
        if n != len(snap["rs"]):
            raise RuntimeError("resource_state 更新 %d 行（预期 %d）" % (n, len(snap["rs"])))
        rv_n = con.execute(
            "update read_verify set path=?||substr(path,?+1) where path like ?||'%'",
            (new_dir, len(old_dir), old_dir)).rowcount
        if rv_n != len(snap["rv"]):
            raise RuntimeError("read_verify 更新 %d 行（预期 %d）" % (rv_n, len(snap["rv"])))
        for r in snap["subs"]:
            rel = r["rel"]
            if rel.startswith(old_cont):
                nrel = new_cont + rel[len(old_cont):]
            elif rel.startswith(old_dir):
                nrel = new_dir + rel[len(old_dir):]
            else:
                continue
            con.execute("update subs_emb set rel=? where item_id=? and rel=?",
                        (nrel, r["item_id"], rel))
        cat = snap["cat"]
        poster = cat.get("poster") or ""
        if poster.startswith("local:" + old_dir):
            con.execute("update catalog set poster=? where tmdb_id=? and kind='tv'",
                        ("local:" + new_dir + poster[len("local:" + old_dir):],
                         plan["tmdb"]))
        title = cat.get("title") or ""
        if "(未知)" in title:
            con.execute("update catalog set title=? where tmdb_id=? and kind='tv'",
                        (title.replace("(未知)", "(%d)" % plan["year"], 1), plan["tmdb"]))

    with rs_lock():
        tg_tx(_do)


def db_stage2(plan, new_sid, epmap):
    miss = [e["new_rel"] for e in plan["episodes"] if PREFIX + "/" + e["new_rel"] not in epmap]
    if miss:
        raise RuntimeError("缺少新集条目 %d 条" % len(miss))

    def _do(con):
        for e in plan["episodes"]:
            it = epmap[PREFIX + "/" + e["new_rel"]]
            n = con.execute("update resource_state set emby_item=?, emby_at=? where rel=?",
                            (str(it["Id"]), int(time.time()), e["new_rel"])).rowcount
            if n != 1:
                raise RuntimeError("resource_state emby_item 更新 %d 行: %s" % (n, e["new_rel"]))
            # subs_emb 行已在 stage1 改到新 rel；先清掉同 rel 的重复行和撞 item_id 的旧行
            nrel = PREFIX + "/" + e["new_rel"]
            con.execute("delete from subs_emb where rel=? and item_id<>?",
                        (nrel, str(it["Id"])))
            con.execute("delete from subs_emb where item_id=? and rel<>?",
                        (str(it["Id"]), nrel))
            con.execute("update subs_emb set item_id=? where rel=?",
                        (str(it["Id"]), nrel))

    with rs_lock():
        tg_tx(_do)


def db_restore(plan, snap, new_sid=None, new_ep_ids=None):
    old_dir, new_dir = plan["old_rel"] + "/", plan["new_rel"] + "/"
    old_host = MNT + "/" + old_dir
    new_host = MNT + "/" + new_dir
    old_cont = PREFIX + "/" + old_dir
    new_cont = PREFIX + "/" + new_dir
    new_ids = [str(x) for x in (new_ep_ids or []) if x]

    def _do(con):
        con.execute("delete from resource_state where rel like ?||'%' or path like ?||'%'",
                    (new_dir, new_host))
        cols = snap["rs_cols"]
        for r in snap["rs"]:
            con.execute("insert or replace into resource_state (%s) values (%s)"
                        % (",".join(cols), ",".join("?" * len(cols))),
                        [r[c] for c in cols])
        con.execute("delete from read_verify where path like ?||'%'", (new_dir,))
        for r in snap["rv"]:
            con.execute("insert or replace into read_verify (path,ok_at,fail_at,err,tries) "
                        "values (?,?,?,?,?)",
                        (r["path"], r["ok_at"], r["fail_at"], r["err"], r["tries"]))
        con.execute("update catalog set poster=?, title=? where tmdb_id=? and kind='tv'",
                    (snap["cat"].get("poster"), snap["cat"].get("title"), plan["tmdb"]))
        con.execute("delete from subs_emb where rel like ?||'%'", (new_cont,))
        if new_ids:
            con.execute("delete from subs_emb where item_id in (%s)" % ",".join("?" * len(new_ids)),
                        new_ids)
        for r in snap["subs"]:
            con.execute("insert or replace into subs_emb (item_id,rel,emb,ext,langs,ts) "
                        "values (?,?,?,?,?,?)",
                        (r["item_id"], r["rel"], r["emb"], r["ext"], r["langs"], r["ts"]))

    with rs_lock():
        tg_tx(_do)


def db_fix_ids_after_old_rescan(plan, epmap):
    """回滚重扫旧目录后 Emby 会给新 id：台账按旧 rel 跟到新 id。"""
    def _do(con):
        for e in plan["episodes"]:
            it = epmap.get(PREFIX + "/" + e["old_rel"])
            if not it:
                continue
            nrel = PREFIX + "/" + e["old_rel"]
            con.execute("update resource_state set emby_item=?, emby_at=? where rel=?",
                        (str(it["Id"]), int(time.time()), e["old_rel"]))
            con.execute("delete from subs_emb where rel=? and item_id<>?", (nrel, str(it["Id"])))
            con.execute("delete from subs_emb where item_id=? and rel<>?", (str(it["Id"]), nrel))
            con.execute("update subs_emb set item_id=? where rel=?", (str(it["Id"]), nrel))
    with rs_lock():
        tg_tx(_do)


# ---------------------------------------------------------------- 选剧
def load_skip():
    out = {}
    try:
        with open(SKIP_FILE, encoding="utf-8") as f:
            for line in f:
                line = line.strip()
                if not line or line.startswith("#"):
                    continue
                parts = re.split(r"\t+|\s+\|\s+", line, 1)
                out[parts[0].strip()] = parts[1].strip() if len(parts) > 1 else ""
    except FileNotFoundError:
        pass
    return out


def append_skip(rel, reason):
    os.makedirs(os.path.dirname(SKIP_FILE), exist_ok=True)
    with open(SKIP_FILE, "a", encoding="utf-8") as f:
        f.write("%s\t%s\n" % (rel, reason))


def series_dirs_from_ledger():
    con = tg_connect()
    try:
        rows = con.execute("select rel from resource_state where kind='episode' "
                           "and rel like ?", (LIB + "/%",)).fetchall()
    finally:
        con.close()
    out = {}
    for (rel,) in rows:
        p = os.path.dirname(rel)
        parts = p.split("/")
        sd = "/".join(parts[:-1]) if re.match(r"^Season \d+$", parts[-1], re.I) else p
        out.setdefault(sd, []).append(rel)
    return out


def select_plans(limit, only_rel=None):
    lib_id = td_lib_id()
    kids = td_children(lib_id)
    folders = {k["name"]: k for k in kids if k["kind"] == "folder"}
    by = series_dirs_from_ledger()
    skip = load_skip()
    plans, skipped = [], []
    con = tg_connect()
    try:
        for d, rels in by.items():
            old_name = d.split("/")[-1]
            if not YEAR_BAD_RE.search(old_name):
                continue
            if only_rel and d != only_rel:
                continue
            if d in skip:
                skipped.append((d, "skip 名单: " + skip[d]))
                continue
            m = TMDB_RE.search(old_name)
            if not m:
                skipped.append((d, "目录名无 {tmdb=N}"))
                append_skip(d, "目录名无 tmdb id")
                continue
            tmdb = int(m.group(1))
            cat = con.execute("select date,kind,title from catalog where tmdb_id=?",
                              (tmdb,)).fetchone()
            if not cat or cat["kind"] != "tv":
                skipped.append((d, "catalog 无 tv/%s" % tmdb))
                append_skip(d, "catalog 无 tv 记录（不是剧）")
                continue
            date = (cat["date"] or "").strip()
            if not re.match(r"^\d{4}-\d{2}-\d{2}", date):
                skipped.append((d, "catalog.date 不可用: %r" % date))
                append_skip(d, "catalog.date 不可用: %r" % date)
                continue
            year = int(date[:4])
            if not (1900 <= year <= 2100):
                skipped.append((d, "年份越界: %s" % year))
                append_skip(d, "年份越界: %s" % year)
                continue
            new_name = YEAR_BAD_RE.sub("(%d)" % year, old_name, count=1)
            if YEAR_BAD_RE.search(new_name):
                skipped.append((d, "替换后仍有 (未知)"))
                append_skip(d, "替换后仍有 (未知)")
                continue
            new_rel = LIB + "/" + new_name
            if new_name in folders:
                skipped.append((d, "teldrive 目标目录已存在"))
                append_skip(d, "目标目录已存在: " + new_name)
                continue
            if PM.pexists(MNT + "/" + new_rel):
                skipped.append((d, "挂载上目标目录已存在"))
                append_skip(d, "挂载上目标目录已存在")
                continue
            if con.execute("select count(*) from resource_state where rel like ?",
                           (new_rel + "/%",)).fetchone()[0]:
                skipped.append((d, "台账已有目标目录"))
                append_skip(d, "台账已有目标目录")
                continue
            folder = folders.get(old_name)
            if not folder:
                skipped.append((d, "teldrive 无旧目录行"))
                append_skip(d, "teldrive 无旧目录行")
                continue
            eps = []
            for r in con.execute("select rel,path,size,emby_item from resource_state "
                                 "where rel like ? order by rel", (d + "/%",)):
                eps.append({"old_rel": r["rel"], "size": int(r["size"] or 0),
                            "emby_item": r["emby_item"] or ""})
            plan = {
                "old_rel": d, "new_rel": new_rel, "old_name": old_name,
                "new_name": new_name, "year": year, "tmdb": tmdb,
                "folder_id": folder["id"], "parent_id": lib_id,
                "old_path": MNT + "/" + d, "new_dir_host": MNT + "/" + new_rel,
                "old_container": PREFIX + "/" + d,
                "new_container": PREFIX + "/" + new_rel,
                "episodes": eps, "n_eps": len(eps),
                "children": [], "series_id": "", "old_ep_ids": [],
            }
            plans.append(plan)
    finally:
        con.close()
    plans.sort(key=lambda p: (p["n_eps"], p["old_rel"]))
    if only_rel:
        return plans, skipped
    return plans[:limit], skipped


# ---------------------------------------------------------------- 单剧事务
def ensure_episode_paths(plan):
    """补全新 rel（journal 里的旧 plan 可能没有这个字段）。"""
    tail = plan["old_rel"] + "/"
    for e in plan.get("episodes", []):
        if e.get("new_rel"):
            continue
        if not e["old_rel"].startswith(tail):
            raise RuntimeError("集 rel 不在旧目录: %s" % e["old_rel"])
        e["new_rel"] = plan["new_rel"] + "/" + e["old_rel"][len(tail):]


def preflight(plan):
    ensure_episode_paths(plan)
    row = td_folder_row(plan["folder_id"])
    if row["status"] != "active" or row["deleted_at"]:
        raise RuntimeError("旧 folder 非 active")
    if row["name"] != plan["old_name"] or row["parent_id"] != plan["parent_id"]:
        raise RuntimeError("旧 folder 行与计划不符")
    kids = td_children(plan["folder_id"])
    plan["children"] = kids
    if not kids:
        raise RuntimeError("旧目录是空的")
    # 新目录不能已存在
    sib = [k for k in td_children(plan["parent_id"])
           if k["kind"] == "folder" and k["name"] == plan["new_name"]]
    if sib:
        raise RuntimeError("teldrive 新目录已存在")
    if PM.pexists(plan["new_dir_host"]) is not False:
        raise RuntimeError("挂载上新目录已存在/状态不明: %s" % PM.pexists(plan["new_dir_host"]))
    if PM.pexists(plan["old_path"]) is not True:
        raise RuntimeError("旧目录不存在/挂载异常: %s" % plan["old_path"])
    # 旧目录直接子项：Season 目录 + 侧车；把 Season 里的视频集合与台账对齐
    vids = {}
    for k in kids:
        if k["kind"] == "folder":
            for f in td_children(k["id"]):
                if f["kind"] == "file" and f["name"].lower().endswith(VIDEO_EXT):
                    vids[k["name"] + "/" + f["name"]] = f
    for e in plan["episodes"]:
        rel_tail = e["old_rel"][len(plan["old_rel"]) + 1:]
        if rel_tail not in vids:
            raise RuntimeError("teldrive 缺集文件: %s" % rel_tail)
        e["td_size"] = vids[rel_tail]["size"]
        hp = MNT + "/" + e["old_rel"]
        if PM.pexists(hp) is not True:
            raise RuntimeError("旧集路径不存在: %s" % e["old_rel"])
        if os.path.getsize(hp) != e["size"]:
            raise RuntimeError("旧集尺寸不符: %s" % e["old_rel"])
    if len(vids) != len(plan["episodes"]):
        raise RuntimeError("teldrive 视频数 %d != 台账 %d" % (len(vids), len(plan["episodes"])))
    # 旧 Series 必须唯一且 Path 精确
    it = emby_series(plan["old_container"])
    if not it:
        raise RuntimeError("Emby 按旧 Path 找不到 Series")
    if str(it.get("ProductionYear")) != str(plan["year"]):
        raise RuntimeError("旧 Series 年份 %s != catalog %s" % (it.get("ProductionYear"), plan["year"]))
    tmdb = (it.get("ProviderIds") or {}).get("Tmdb")
    if str(tmdb) != str(plan["tmdb"]):
        raise RuntimeError("旧 Series tmdb %s != %s" % (tmdb, plan["tmdb"]))
    plan["series_id"] = it["Id"]
    old_eps = emby_episodes(it["Id"])
    plan["old_ep_ids"] = [e["Id"] for e in old_eps]
    # 允许旧 Emby 缺集（C1 存量差异）；但已有的旧集必须能播 206
    old_by_path = {(e.get("Path") or "").rstrip("/"): e for e in old_eps}
    for e in plan["episodes"]:
        it2 = old_by_path.get(PREFIX + "/" + e["old_rel"])
        if it2 and PM.stream_code(it2["Id"]) != 206:
            raise RuntimeError("迁移前旧集不能播 206: %s" % e["old_rel"])
    return plan


def journal_path(plan):
    safe = re.sub(r"[^\w.-]+", "_", plan["old_rel"].split("/")[-1])[:120]
    return os.path.join(JOURNAL_DIR, safe + ".json")


def journal_write(plan, st, snap):
    os.makedirs(JOURNAL_DIR, exist_ok=True)
    p = journal_path(plan)
    tmp = p + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump({"plan": plan, "state": st, "snap": snap,
                   "ts": time.strftime("%Y-%m-%dT%H:%M:%S%z")},
                  f, ensure_ascii=False)
    os.replace(tmp, p)
    return p


def journal_remove(plan):
    try:
        os.remove(journal_path(plan))
    except OSError:
        pass


def migrate_one(plan):
    t0 = time.time()
    st = {"phase": "preflight", "folder_id": None, "db1": False,
          "old_deleted": False, "new_sid": None}
    snap = None
    jp = None
    try:
        preflight(plan)
        snap = snapshot_db(plan)
        jp = journal_write(plan, st, snap)

        st["phase"] = "move"
        new_fid = td_rename(plan)
        st["folder_id"] = new_fid
        journal_write(plan, st, snap)
        say("  [move] %s → %s（%d 子项）" % (plan["old_name"], plan["new_name"],
                                            len(plan["children"])))

        st["phase"] = "refresh"
        vfs_refresh_plans([plan])
        if not wait_until(lambda: visible_ok(plan), 120, 2.0):
            raise RuntimeError("刷新后旧路径仍存在/新目录不可见")

        st["phase"] = "db1"
        db_stage1(plan, snap)
        st["db1"] = True
        journal_write(plan, st, snap)

        if PM.pexists(plan["old_path"]) is not False:
            raise RuntimeError("旧路径仍存在，拒绝删除 Emby 条目")
        st["phase"] = "emby_delete"
        n_del = emby_delete_tree(plan)
        st["old_deleted"] = True
        journal_write(plan, st, snap)
        say("  [del] 旧 Emby 集 %d 条 + 季/剧" % n_del)

        st["phase"] = "scan"
        r = scan_plan(plan)
        say("  [scan] %s" % {k: v for k, v in r.items() if k != "ids"})

        st["phase"] = "find"
        it = wait_until(lambda: find_new_series(plan), 180, 3.0)
        if not it:
            raise RuntimeError("送扫后 180s 内未按 Path 查到新 Series")
        st["new_sid"] = it["Id"]
        want = {PREFIX + "/" + e["new_rel"] for e in plan["episodes"]}
        def _allen():
            got = new_episode_map(plan, it["Id"])
            return got if want <= set(got) else None
        epmap = wait_until(_allen, 180, 3.0)
        if not epmap:
            got = new_episode_map(plan, it["Id"])
            raise RuntimeError("新集未齐: %d/%d" % (len(want & set(got)), len(want)))
        extra = set(epmap) - want
        if extra:
            raise RuntimeError("新目录下多出 %d 条 Emby 集: %s"
                               % (len(extra), list(extra)[:2]))
        st["phase"] = "db2"
        db_stage2(plan, it["Id"], epmap)
        journal_write(plan, st, snap)

        st["phase"] = "verify"
        # 侧车/子项：新目录的直接子项应与旧目录同名同大小
        new_kids = td_children(new_fid)
        old_sig = sorted((k["name"], k["size"], k["kind"]) for k in plan["children"])
        new_sig = sorted((k["name"], k["size"], k["kind"]) for k in new_kids)
        if old_sig != new_sig:
            raise RuntimeError("新目录子项与旧目录不一致")
        for k in plan["children"]:
            hp = os.path.join(plan["new_dir_host"], k["name"])
            if PM.pexists(hp) is not True:
                raise RuntimeError("新目录缺子项: %s" % k["name"])
            if k["kind"] == "file" and os.path.getsize(hp) != k["size"]:
                raise RuntimeError("新侧车尺寸不符: %s" % k["name"])
        # 逐集尺寸 + 206
        bad = []
        def _chk(e):
            hp = MNT + "/" + e["new_rel"]
            if PM.pexists(hp) is not True:
                return "%s: 路径不存在" % e["new_rel"]
            if os.path.getsize(hp) != e["size"]:
                return "%s: 尺寸不符" % e["new_rel"]
            it2 = epmap[PREFIX + "/" + e["new_rel"]]
            code = wait_until(lambda: (PM.stream_code(it2["Id"]) == 206) and 206, 90, 3.0)
            if code != 206:
                return "%s: stream=%s" % (e["new_rel"], PM.stream_code(it2["Id"]))
            return ""
        with ThreadPoolExecutor(max_workers=6) as ex:
            for r in ex.map(_chk, plan["episodes"]):
                if r:
                    bad.append(r)
        if bad:
            raise RuntimeError("验播失败: " + "; ".join(bad[:3]))
        if PM.pexists(plan["old_path"]) is not False:
            raise RuntimeError("完成后旧路径仍可见")
        st["phase"] = "done"
        journal_write(plan, st, snap)
        journal_remove(plan)
        log_result("OK old=%s new=%s eps=%d old_item=%s new_item=%s year=%d tmdb=%d elapsed=%.1fs"
                   % (json.dumps(plan["old_rel"], ensure_ascii=False),
                      json.dumps(plan["new_rel"], ensure_ascii=False), plan["n_eps"],
                      plan["series_id"], it["Id"], plan["year"], plan["tmdb"],
                      time.time() - t0))
        return {"ok": True, "new_sid": it["Id"], "elapsed": time.time() - t0}
    except Exception as e:                                     # noqa: BLE001
        st["error"] = str(e)[:300]
        say("  ✗ 失败: %s" % st["error"])
        rb = rollback_plan(plan, st, snap) if snap else "na"
        log_result("FAIL old=%s err=%s rollback=%s elapsed=%.1fs"
                   % (json.dumps(plan["old_rel"], ensure_ascii=False),
                      json.dumps(st["error"], ensure_ascii=False), rb,
                      time.time() - t0))
        return {"ok": False, "error": st["error"], "rollback": rb}


def rollback_plan(plan, st, snap):
    say("  回滚 %s…" % plan["old_name"])
    ensure_episode_paths(plan)
    notes = []
    new_fid = st.get("folder_id")
    # 1) teldrive
    if new_fid:
        try:
            td_restore(plan, new_fid)
            vfs_refresh_plans([plan])
            if not wait_until(lambda: (PM.pexists(plan["old_path"]) is True
                                        and PM.pexists(plan["new_dir_host"]) is False),
                              120, 2.0):
                notes.append("路径未恢复")
        except Exception as e:                                 # noqa: BLE001
            notes.append("td:%s" % str(e)[:100])
    # 2) 台账
    if st.get("db1"):
        try:
            db_restore(plan, snap, st.get("new_sid"))
        except Exception as e:                                 # noqa: BLE001
            notes.append("db:%s" % str(e)[:120])
    # 3) Emby：新路径已消失才删新树；旧树被删过就重扫旧路径
    try:
        if PM.pexists(plan["new_dir_host"]) is False:
            it = emby_series(plan["new_container"])
            if it:
                for ep in emby_episodes(it["Id"]):
                    emby_delete_tolerant(ep["Id"])
                for se in emby_seasons(it["Id"]):
                    emby_delete_tolerant(se["Id"])
                emby_delete_tolerant(it["Id"])
            for sh in PM.emby_find_items(plan["new_container"], "Folder"):
                emby_delete_tolerant(sh["Id"])
        # 不管 old_deleted 标记有没有落盘，都以“旧树是否完整”为准：
        # 删旧树可能删到一半抛错，此时标记还是 False，但集已经少了。
        if PM.pexists(plan["old_path"]) is True:
            it = emby_series(plan["old_container"])
            want = {PREFIX + "/" + e["old_rel"] for e in plan["episodes"]}
            def _old_count_ok():
                if not it:
                    return False
                got = {(x.get("Path") or "").rstrip("/") for x in emby_episodes(it["Id"])}
                return want <= got
            if not _old_count_ok():
                paths = [plan["old_container"]] + [PREFIX + "/" + e["old_rel"]
                                                   for e in plan["episodes"]]
                _EMBY_ES.scan_paths(paths)
                it = wait_until(lambda: emby_series(plan["old_container"]), 180, 3.0)
            if not it:
                notes.append("旧 Series 未重建")
            else:
                def _oldall():
                    got = {}
                    for x in emby_episodes(it["Id"]):
                        p = (x.get("Path") or "").rstrip("/")
                        if p.startswith(plan["old_container"] + "/"):
                            got[p] = x
                    return got if want <= set(got) else None
                epmap = wait_until(_oldall, 180, 3.0)
                if not epmap:
                    notes.append("旧集未齐")
                else:
                    try:
                        db_fix_ids_after_old_rescan(plan, epmap)
                    except Exception as e:                 # noqa: BLE001
                        notes.append("台账 id:%s" % str(e)[:80])
                    bad = []
                    for e in plan["episodes"]:
                        it2 = epmap[PREFIX + "/" + e["old_rel"]]
                        code = wait_until(lambda: (PM.stream_code(it2["Id"]) == 206) and 206,
                                          90, 3.0)
                        if code != 206:
                            bad.append(e["old_rel"])
                    if bad:
                        notes.append("旧集 %d 条不能播" % len(bad))
    except Exception as e:                                     # noqa: BLE001
        notes.append("emby:%s" % str(e)[:120])
    if notes:
        say("  ⚠ 回滚不干净: %s" % "; ".join(notes))
        return "partial(" + ";".join(notes)[:180] + ")"
    say("  回滚完成")
    return "ok"


# ---------------------------------------------------------------- 批量
def _item_drop(it, err):
    it["alive"] = False
    it["error"] = str(err)[:300]
    say("  ✗ [%s] %s" % (it["p"]["old_name"], it["error"]))


def _item_rollback(it):
    if it.get("rollback_done"):
        return it.get("rollback", "na")
    it["rollback_done"] = True
    try:
        rb = rollback_plan(it["p"], it["st"], it["snap"]) if it.get("snap") else "na"
    except Exception as e:                                     # noqa: BLE001
        rb = "partial(%s)" % str(e)[:150]
    it["rollback"] = rb
    if rb == "ok":
        journal_remove(it["p"])
    return rb


def _prepare_item(p):
    it = {"p": p, "snap": None, "st": {"phase": "preflight", "folder_id": None,
                                       "db1": False, "old_deleted": False,
                                       "new_sid": None},
          "alive": True, "error": "", "rollback": "na", "epmap": None, "t0": time.time()}
    try:
        preflight(p)
        it["snap"] = snapshot_db(p)
        journal_write(p, it["st"], it["snap"])
        it["st"]["phase"] = "move"
        nf = td_rename(p)
        it["st"]["folder_id"] = nf
        journal_write(p, it["st"], it["snap"])
    except Exception as e:                                     # noqa: BLE001
        _item_drop(it, e)
        if it.get("snap") and it["st"].get("folder_id"):
            _item_rollback(it)
    return it


def _finish_item(it):
    """成功后记账 + 写 manifest。返回 (plan, new_sid) 或 None。"""
    p = it["p"]
    it["st"]["phase"] = "done"
    journal_write(p, it["st"], it["snap"])
    journal_remove(p)
    nit = it.get("new_item") or {}
    log_result("OK old=%s new=%s eps=%d old_item=%s new_item=%s year=%d tmdb=%d elapsed=%.1fs"
               % (json.dumps(p["old_rel"], ensure_ascii=False),
                  json.dumps(p["new_rel"], ensure_ascii=False), p["n_eps"],
                  p["series_id"], nit.get("Id"), p["year"], p["tmdb"],
                  time.time() - it["t0"]))
    return (p, nit.get("Id"))


def migrate_batch(plans):
    """批：全部搬家 → 一次 refresh → 一次送扫 → 逐个回查/验播。

    单剧事务不变；失败只回滚自己。批量只摊薄 refresh/scan 的固定成本。
    """
    t0 = time.time()
    items = [_prepare_item(p) for p in plans]
    alive = [it for it in items if it["alive"]]
    if not alive:
        return 0, [(it["p"]["old_rel"], it["error"], it.get("rollback", "na")) for it in items], []

    # 一次 refresh
    a = time.time()
    vfs_refresh_plans([it["p"] for it in alive])
    say("  [refresh] 库根+每剧目录（%.1fs），等可见性…" % (time.time() - a))
    deadline = time.time() + 180
    while time.time() < deadline:
        pend = [it for it in alive if not visible_ok(it["p"])]
        if not pend:
            break
        time.sleep(2.0)
    for it in list(alive):
        if not visible_ok(it["p"]):
            _item_drop(it, "刷新后旧路径仍存在/新目录不可见")
            alive.remove(it)

    # 台账 stage1
    a = time.time()
    for it in list(alive):
        try:
            db_stage1(it["p"], it["snap"])
            it["st"]["db1"] = True
            it["st"]["phase"] = "db1"
            journal_write(it["p"], it["st"], it["snap"])
        except Exception as e:                                 # noqa: BLE001
            _item_drop(it, "台账 stage1: %s" % e)
            alive.remove(it)
    say("  [db1] %d 部（%.1fs）" % (len(alive), time.time() - a))

    # 删旧 Emby 树
    a = time.time()
    for it in list(alive):
        try:
            if PM.pexists(it["p"]["old_path"]) is not False:
                raise RuntimeError("旧路径仍存在，拒绝删除 Emby 条目")
            it["st"]["phase"] = "emby_delete"
            it["n_del"] = emby_delete_tree(it["p"])
            it["st"]["old_deleted"] = True
            journal_write(it["p"], it["st"], it["snap"])
        except Exception as e:                                 # noqa: BLE001
            _item_drop(it, "删旧 Emby: %s" % e)
            alive.remove(it)
    say("  [del] 旧树 %d 部（%.1fs）" % (len(alive), time.time() - a))

    # 不清理新路径下自动扫描建出的 Emby 条目：删 Series 会连带删真实文件。
    # 若 Emby 已自动建好新树，find_new_series 会直接复用并验播。

    # 一次送扫
    if alive:
        a = time.time()
        paths = []
        for it in alive:
            paths.append(it["p"]["new_container"])
            paths.extend(PREFIX + "/" + e["new_rel"] for e in it["p"]["episodes"])
        say("  [scan] 一次送扫 %d 条路径（%d 部）" % (len(paths), len(alive)))
        try:
            r = _EMBY_ES.scan_paths(paths)
        except Exception as e:                                 # noqa: BLE001
            r = {"Failed": len(paths), "err": str(e)[:200]}
        say("  [scan] %s" % {k: v for k, v in r.items() if k != "ids"})
        if r.get("Failed") or r.get("PathNotFound") or r.get("ParentNotFound"):
            say("  ⚠ 送扫有失败计数；随后按 Path 回查，拿不到的单独回滚")

    # 按 Path 回查 Series + 集
    a = time.time()
    for it in list(alive):
        p = it["p"]
        sit = wait_until(lambda: find_new_series(p), 180, 3.0)
        if not sit:
            _item_drop(it, "送扫后未按 Path 查到新 Series")
            alive.remove(it)
            continue
        it["new_item"] = sit
        it["st"]["new_sid"] = sit["Id"]
        want = {PREFIX + "/" + e["new_rel"] for e in p["episodes"]}
        def _epall():
            got = new_episode_map(p, sit["Id"])
            return got if want <= set(got) else None
        epmap = wait_until(_epall, 180, 3.0)
        if not epmap:
            got = new_episode_map(p, sit["Id"])
            _item_drop(it, "新集未齐 %d/%d" % (len(want & set(got)), len(want)))
            alive.remove(it)
            continue
        extra = set(epmap) - want
        if extra:
            _item_drop(it, "新目录多出 Emby 集 %d 条" % len(extra))
            alive.remove(it)
            continue
        it["epmap"] = epmap
        it["st"]["phase"] = "find"
        journal_write(p, it["st"], it["snap"])
    say("  [find] %d 部（%.1fs）" % (len(alive), time.time() - a))

    # 台账 stage2
    a = time.time()
    for it in list(alive):
        try:
            db_stage2(it["p"], it["new_item"]["Id"], it["epmap"])
            it["st"]["phase"] = "db2"
            journal_write(it["p"], it["st"], it["snap"])
        except Exception as e:                                 # noqa: BLE001
            _item_drop(it, "台账 stage2: %s" % e)
            alive.remove(it)
    say("  [db2] %d 部（%.1fs）" % (len(alive), time.time() - a))

    # 侧车 + 逐集 206（并发 6）
    a = time.time()
    def _verify(it):
        p = it["p"]
        try:
            new_fid = it["st"]["folder_id"]
            new_kids = td_children(new_fid)
            old_sig = sorted((k["name"], k["size"], k["kind"]) for k in p["children"])
            new_sig = sorted((k["name"], k["size"], k["kind"]) for k in new_kids)
            if old_sig != new_sig:
                raise RuntimeError("新目录子项与旧目录不一致")
            for k in p["children"]:
                hp = os.path.join(p["new_dir_host"], k["name"])
                if PM.pexists(hp) is not True:
                    raise RuntimeError("新目录缺子项: %s" % k["name"])
                if k["kind"] == "file" and os.path.getsize(hp) != k["size"]:
                    raise RuntimeError("新侧车尺寸不符: %s" % k["name"])
            bad = []
            for e in p["episodes"]:
                hp = MNT + "/" + e["new_rel"]
                if PM.pexists(hp) is not True:
                    bad.append("%s: 路径不存在" % e["new_rel"])
                    continue
                if os.path.getsize(hp) != e["size"]:
                    bad.append("%s: 尺寸不符" % e["new_rel"])
                    continue
                it2 = it["epmap"][PREFIX + "/" + e["new_rel"]]
                code = wait_until(lambda: (PM.stream_code(it2["Id"]) == 206) and 206, 90, 3.0)
                if code != 206:
                    bad.append("%s: stream=%s" % (e["new_rel"], PM.stream_code(it2["Id"])))
            if bad:
                raise RuntimeError("验播失败: " + "; ".join(bad[:3]))
            if PM.pexists(p["old_path"]) is not False:
                raise RuntimeError("完成后旧路径仍可见")
            return ""
        except Exception as e:                                 # noqa: BLE001
            return str(e)[:300]

    with ThreadPoolExecutor(max_workers=6) as ex:
        errs = list(ex.map(_verify, alive))
    for it, err in zip(list(alive), errs):
        if err:
            _item_drop(it, err)
    alive[:] = [it for it in alive if it["alive"]]
    say("  [verify] %d 部（%.1fs）" % (len(alive), time.time() - a))

    successes = []
    fail = []
    for it in items:
        if it["alive"]:
            successes.append(_finish_item(it))
        else:
            rb = _item_rollback(it)
            log_result("FAIL old=%s err=%s rollback=%s elapsed=%.1fs"
                       % (json.dumps(it["p"]["old_rel"], ensure_ascii=False),
                          json.dumps(it["error"], ensure_ascii=False), rb,
                          time.time() - it["t0"]))
            fail.append((it["p"]["old_rel"], it["error"], rb))
    say("\n=== 批完成：成功 %d / 失败 %d，%.1fs ===" % (len(successes), len(fail),
                                                     time.time() - t0))
    return len(successes), fail, successes


def manifest_update(plan, new_sid):
    data = {}
    try:
        data = json.load(open(MANIFEST, encoding="utf-8"))
    except Exception:                                          # noqa: BLE001
        pass
    data[plan["old_rel"]] = {
        "old_rel": plan["old_rel"], "new_rel": plan["new_rel"],
        "year": plan["year"], "tmdb": plan["tmdb"], "new_sid": new_sid,
        "episodes": [{"old_rel": e["old_rel"], "new_rel": e["new_rel"],
                      "size": e["size"]} for e in plan["episodes"]],
        "at": time.strftime("%Y-%m-%dT%H:%M:%S%z"),
    }
    os.makedirs(os.path.dirname(MANIFEST), exist_ok=True)
    tmp = MANIFEST + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(data, f, ensure_ascii=False, indent=1)
    os.replace(tmp, MANIFEST)


# ---------------------------------------------------------------- gate
def scope_problems(man, td, led, eb):
    """迁移范围的判据（纯函数，可单测）。

    2026-12-11：旧判据是 `s != exp`（三方各自等于迁移当时的集数），而剧还在连载 ——
    迁移后新集落地，三方都变成 6 集、exp 仍是 3 集 → 判 FAIL。这不是数据错乱，
    是判据把「快照时刻」当成了不变量：迁移的契约只有两条
      ① 新前缀下 teldrive / 台账 / Emby **三方相等**（差集必须 0）；
      ② 迁移当时的每一集仍在（exp ⊆ 三方集合，允许后续新增）；
      ③ 旧前缀三方残留 0。
    """
    bad = []
    for old, e in man.items():
        new = e["new_rel"]
        exp = {x["new_rel"] for x in e["episodes"]}
        td_s = {p for p in td if p.startswith(new + "/")}
        led_s = {p for p in led if p.startswith(new + "/")}
        eb_s = {p for p in eb if p.startswith(new + "/")}
        if not (td_s == led_s == eb_s):
            bad.append((new, "三方不等", (len(td_s), len(led_s), len(eb_s)), len(exp)))
        missing = exp - td_s
        if missing:
            bad.append((new, "迁移集缺失", len(missing), 0))
        # 旧前缀必须彻底消失
        for name, s in (("td", td), ("led", led), ("emby", eb)):
            left = [p for p in s if p.startswith(old + "/")]
            if left:
                bad.append((old, "residue-" + name, len(left), 0))
    return bad


def gate(check_global=True):
    sys.path.insert(0, HERE)
    import integrity_contract as IC
    try:
        man = json.load(open(MANIFEST, encoding="utf-8"))
    except Exception:                                          # noqa: BLE001
        say("无 manifest，先跑迁移")
        return False
    td, _newcomer = IC.teldrive_video_paths()
    con = sqlite3.connect("file:%s?mode=ro" % DB, uri=True, timeout=60)
    led = {r[0] for r in con.execute("select rel from resource_state")}
    con.close()
    eb = {IC.norm(p) for p in IC.emby_paths()}
    bad = scope_problems(man, td, led, eb)
    if bad:
        say("C1 迁移范围 FAIL：%d 项" % len(bad))
        for b in bad[:20]:
            say("  %s | %s %d != %d" % b)
        return False
    say("C1 迁移范围 PASS：%d 部 / %d 集三方完全相等，旧前缀 0 残留"
        % (len(man), sum(len(e["episodes"]) for e in man.values())))
    if check_global:
        import subprocess
        try:
            out = subprocess.run([sys.executable, os.path.join(HERE, "integrity_contract.py"),
                                  "--json"], capture_output=True, text=True, timeout=300)
            d = json.loads(out.stdout)
            c1 = d.get("C1") or {}
            say("全局 C1 参考：only_td=%s only_led=%s only_emby=%s missing_emby=%s "
                "（迁移范围外差异不判负）"
                % (c1.get("n_only_td"), c1.get("n_only_led"),
                   c1.get("n_only_emby"), c1.get("n_missing_emby")))
        except Exception as ex:                                # noqa: BLE001
            say("  ⚠ 全局 integrity_contract 读取失败: %s" % str(ex)[:120])
    return True


def recover_move_journal(plan, st, snap):
    """恢复“只改了 teldrive 名字、台账/Emby 还没动”的残留 journal。

    这类 journal 是批量进程被 kill 留下的：folder 行被旧版 td_rename 删过，
    子项已经搬到新名 folder；旧版 td_restore 可能又建了一个旧名 folder，
    但 teldrive 后台回收把 Season 连带标了 trashed。这里按名字找回 folder、
    原地改名、复活最近被回收的子树，再从 journal 快照恢复台账并重扫旧路径。
    """
    say("  [recover-move] %s" % plan["old_name"])
    ensure_episode_paths(plan)
    old_fid = None
    try:
        old_fid = PM.pg_tree_id(plan["old_rel"])
    except Exception:                                          # noqa: BLE001
        old_fid = None
    fid = old_fid
    if not fid:
        try:
            cur = td_folder_row(st.get("folder_id"))
        except Exception:                                      # noqa: BLE001
            cur = None
        if cur and cur["name"] == plan["new_name"]:
            psql("UPDATE files SET name=%s, updated_at=now(), generation=generation+1 "
                 "WHERE id=%s RETURNING id" % (qs(plan["old_name"]), qs(cur["id"])))
            fid = cur["id"]
        else:
            try:
                fid = PM.pg_tree_id(plan["new_rel"])
                psql("UPDATE files SET name=%s, updated_at=now(), generation=generation+1 "
                     "WHERE id=%s RETURNING id" % (qs(plan["old_name"]), qs(fid)))
            except Exception as e:                             # noqa: BLE001
                raise RuntimeError("找不到旧名/新名 folder: %s" % str(e)[:120])
    # 复活 2026-12-09 09:00 以后被后台回收的子树（只动这棵剧目录）
    psql("""
WITH RECURSIVE d AS (
  SELECT id FROM files WHERE id = %(fid)s
  UNION ALL
  SELECT f.id FROM files f JOIN d ON f.parent_id = d.id
)
UPDATE files SET status='active', deleted_at=NULL, updated_at=now(),
                 generation=generation+1
 WHERE id IN (SELECT id FROM d)
   AND (status <> 'active' OR deleted_at IS NOT NULL)
   AND (deleted_at IS NULL OR deleted_at >= timestamp '2026-12-09 09:00:00')
""" % {"fid": qs(fid)}, timeout=120)
    vfs_refresh_plans([plan])
    if not wait_until(lambda: (PM.pexists(plan["old_path"]) is True
                                and PM.pexists(plan["new_dir_host"]) is False), 120, 2.0):
        raise RuntimeError("恢复后旧路径不可见")
    # 台账：不管 db1 标记，按快照恢复（并发 scan 可能已经把旧行改/删）
    db_restore(plan, snap)
    # 重扫旧路径 + 按 Path 回查
    paths = [plan["old_container"]] + [PREFIX + "/" + e["old_rel"] for e in plan["episodes"]]
    _EMBY_ES.scan_paths(paths)
    it = wait_until(lambda: emby_series(plan["old_container"]), 180, 3.0)
    if not it:
        raise RuntimeError("旧 Series 未重建")
    want = {PREFIX + "/" + e["old_rel"] for e in plan["episodes"]}
    def _got():
        out = {}
        for e in plan["episodes"]:
            hits = PM.emby_find_items(PREFIX + "/" + e["old_rel"], "Episode")
            if len(hits) == 1:
                out[PREFIX + "/" + e["old_rel"]] = hits[0]
        return out if want <= set(out) else None
    epmap = wait_until(_got, 180, 3.0)
    if not epmap:
        raise RuntimeError("旧集未齐")
    db_fix_ids_after_old_rescan(plan, epmap)
    # 2026-12-09（实战）：206 是「文件真能播」的硬判据，但**刚重扫完的条目第一次读
    # 经常是冷的**（Emby 还没 probe 完 + FUSE 冷读），单次判定会把「已经恢复好的」
    # 误判成坏 → recover 抛错、journal 不删 → 下一轮又回滚同一部剧，永远卡在开头。
    # 实测 15 个残留 journal 全卡在这里（旧集明明在盘上、台账一致、C1 相等）。
    # 改成 3 次 × 20s 重试，仍不过才算坏。
    bad = []
    for _try in range(3):
        bad = [e["old_rel"] for e in plan["episodes"]
               if PM.stream_code(epmap[PREFIX + "/" + e["old_rel"]]["Id"]) != 206]
        if not bad:
            break
        time.sleep(20)
    if bad:
        raise RuntimeError("旧集不能播 206: %s" % bad[:3])
    journal_remove(plan)
    say("  [recover-move] 完成 %d 集" % len(epmap))
    return "ok"


# ---------------------------------------------------------------- 恢复
def recover():
    if not os.path.isdir(JOURNAL_DIR):
        say("无 journal")
        return 0
    files = sorted(f for f in os.listdir(JOURNAL_DIR) if f.endswith(".json"))
    if not files:
        say("无 journal")
        return 0
    say("发现 %d 个残留 journal，开始回滚" % len(files))
    for f in files:
        p = os.path.join(JOURNAL_DIR, f)
        d = json.load(open(p, encoding="utf-8"))
        plan, st, snap = d.get("plan"), d.get("state") or {}, d.get("snap")
        if st.get("phase") == "done":
            os.remove(p)
            continue
        if not snap:
            say("✗ %s 无快照，人工处理" % f)
            return 6
        if not st.get("folder_id"):
            os.remove(p)
            continue
        if st.get("phase") == "move" and not st.get("db1"):
            try:
                rb = recover_move_journal(plan, st, snap)
            except Exception as e:                                 # noqa: BLE001
                rb = "partial(%s)" % str(e)[:180]
        else:
            rb = rollback_plan(plan, st, snap)
        if rb != "ok":
            say("✗ %s 回滚不干净: %s" % (f, rb))
            return 6
        if os.path.exists(p):
            os.remove(p)
    say("journal 恢复完成")
    return 0


# ---------------------------------------------------------------- main
def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--limit", type=int, default=1)
    ap.add_argument("--batch", type=int, default=1,
                    help="每批剧数；1=逐剧跑（仍逐剧事务）")
    ap.add_argument("--rel", default="", help="只处理指定旧 rel（调试用）")
    ap.add_argument("--dry-run", action="store_true")
    ap.add_argument("--apply", action="store_true")
    ap.add_argument("--gate", action="store_true")
    ap.add_argument("--recover", action="store_true")
    a = ap.parse_args()

    try:
        import emby_scan as ES
    except Exception as e:                                     # noqa: BLE001
        say("emby_scan 导入失败: %s" % e)
        return 4
    global _EMBY_ES
    _EMBY_ES = ES

    if a.gate:
        return 0 if gate() else 1
    if a.recover:
        rfd = os.open(PM.RS_LOCK, os.O_CREAT | os.O_RDWR, 0o644)
        fcntl.flock(rfd, fcntl.LOCK_EX)
        try:
            return recover()
        finally:
            fcntl.flock(rfd, fcntl.LOCK_UN)
            os.close(rfd)
    if a.dry_run and a.apply:
        say("--dry-run/--apply 只能选一个")
        return 2
    if a.limit <= 0 or a.batch < 1:
        return 2

    rs_fd = None
    if a.apply:
        if PM.sh(["systemctl", "is-active", "embytg-mount"]).strip() != "active":
            say("embytg-mount 不在 active")
            return 4
        if PM.sh(["docker", "inspect", "-f", "{{.State.Running}}", "teldrive"]).strip() != "true":
            say("teldrive 未运行")
            return 4
        # 先拿台账锁，再 recover/选剧：避免 rsscan 在选剧与快照之间重建台账
        rs_fd = os.open(PM.RS_LOCK, os.O_CREAT | os.O_RDWR, 0o644)
        fcntl.flock(rs_fd, fcntl.LOCK_EX)
        rc = recover()
        if rc:
            fcntl.flock(rs_fd, fcntl.LOCK_UN)
            os.close(rs_fd)
            return rc

    plans, skipped = select_plans(a.limit, a.rel.strip().strip("/") or None)
    say("=== 选中 %d 部（limit=%d batch=%d）%s ==="
        % (len(plans), a.limit, a.batch, "DRY-RUN" if not a.apply else "APPLY"))
    for p in plans:
        say("  %3d 集  %s  →  (%d)" % (p["n_eps"], p["old_rel"], p["year"]))
    for d, why in skipped[:10]:
        say("  [skip] %s | %s" % (d, why))
    if not plans:
        if rs_fd is not None:
            fcntl.flock(rs_fd, fcntl.LOCK_UN)
            os.close(rs_fd)
        return 0
    if not a.apply:
        for p in plans:
            say("  [DRY] %s → %s" % (p["old_rel"], p["new_rel"]))
        return 0

    ok_total = 0
    fail_all = []
    try:
        for i in range(0, len(plans), a.batch):
            chunk = plans[i:i + a.batch]
            say("\n########## 第 %d 批 / %d 部 ##########" % (i // a.batch + 1, len(chunk)))
            ok, fail, successes = migrate_batch(chunk)
            ok_total += ok
            for p, sid in successes:
                try:
                    manifest_update(p, sid)
                except Exception as e:                         # noqa: BLE001
                    say("  ⚠ manifest 记录失败: %s" % str(e)[:80])
            if fail:
                fail_all += fail
                break
            if not gate(check_global=True):
                say("!!! C1 迁移范围不平衡，停止后续批次")
                return 5
    finally:
        fcntl.flock(rs_fd, fcntl.LOCK_UN)
        os.close(rs_fd)
    say("\n=== 全部完成：成功 %d / 失败 %d ===" % (ok_total, len(fail_all)))
    return 0 if not fail_all else 1


_EMBY_ES = None

if __name__ == "__main__":
    sys.exit(main())
