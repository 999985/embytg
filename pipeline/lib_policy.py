#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""同一 tmdb 只许一个库目录（落库入口的唯一判据）。

2026-12-12（E534）：`merge_dup_series.py` 修的是**存量**分裂（同 tmdb 两个 Series
文件夹），但新集仍在往旧库落 —— 实测 吞噬星空 S01E248 / 逆天邪神 S01E56 都落到
`TV/国产剧/`，而库里该 tmdb 全量在 `TV/国漫/`。原因不是分类器算错，是**分类和落库
是两件事**：`classify_lib` / `lib_from_item` 每次只看这一条新片的元数据（来源站
把国创归在「国产剧」库里、或 TODB 缺 genre 字段），算出的 lib 和该剧在库里的历史
位置无关；于是同一部剧的第二棵树被新建出来，只能靠事后 merge 追。

判据只有一条：**该 tmdb 在库里已有的 (lib, 剧目录) 就是答案。**
  · 无历史行            → 按传入值落（新剧，正常）
  · 唯一 lib            → 改道到它（含目录名，年份写法不同也不新建第二棵）
  · 已有两个以上 lib     → 拒收（存量已分裂，先 merge 再落，绝不再造第三棵）

只读 tg.db 的 resource_state（台账，逐集行），不碰 teldrive、不连网络。
"""
import os
import sqlite3

HERE = os.path.dirname(os.path.abspath(__file__))
TGDB = os.path.join(HERE, "tg.db")

_CACHE = {"key": None, "index": {}}


class LibConflict(RuntimeError):
    """库里该 tmdb 已经分布在多个库目录，落库必须先合并。"""


def _bare(lib):
    return str(lib or "").strip().split("/")[-1]


def build_index(db=None):
    """tmdb -> {(lib, 剧目录): 行数}。整表 27k 行 group by，一次读入即可。"""
    db = db or TGDB
    con = sqlite3.connect("file:%s?mode=ro" % db, uri=True, timeout=30)
    try:
        rows = con.execute(
            "select tmdb, lib, title, count(*) from resource_state "
            "where kind='episode' and tmdb is not null "
            "and lib is not null and title is not null "
            "group by tmdb, lib, title"
        ).fetchall()
    finally:
        con.close()
    idx = {}
    for tmdb, lib, title, n in rows:
        try:
            tmdb = int(tmdb)
        except (TypeError, ValueError):
            continue
        if not tmdb:
            continue
        key = (_bare(lib), str(title))
        bucket = idx.setdefault(tmdb, {})
        bucket[key] = bucket.get(key, 0) + int(n or 0)
    return idx


def index(db=None):
    """带失效的进程内缓存：tg.db 变了就重建（mtime+size 当指纹）。"""
    db = db or TGDB
    try:
        st = os.stat(db)
        stamp = (db, int(st.st_mtime), int(st.st_size))
    except OSError:
        stamp = None
    if _CACHE["key"] != stamp:
        try:
            _CACHE["index"] = build_index(db)
        except Exception:                              # noqa: BLE001
            _CACHE["index"] = {}                       # 读不出来就别拦着落库
        _CACHE["key"] = stamp
    return _CACHE["index"]


def resolve(tmdb, lib, folder, db=None):
    """返回 (status, lib, folder, note)。

    status: no_history / same / reroute。已有多个库时抛 LibConflict。
    """
    lib = _bare(lib)
    folder = str(folder or "")
    try:
        tmdb = int(tmdb or 0)
    except (TypeError, ValueError):
        tmdb = 0
    if not tmdb:
        return "no_history", lib, folder, "无 tmdb"
    bucket = index(db).get(tmdb) or {}
    if not bucket:
        return "no_history", lib, folder, "库里无此 tmdb"
    libs = {k[0] for k in bucket if k[0]}
    if len(libs) > 1:
        raise LibConflict("tmdb=%d 已在 %s 多个库（先 merge_dup_series）"
                          % (tmdb, "/".join(sorted(libs))))
    want_lib = libs.pop() if libs else lib
    dirs = {k[1]: n for k, n in bucket.items()}
    want_dir = max(dirs.items(), key=lambda kv: (kv[1], kv[0]))[0] if dirs else folder
    if want_lib == lib and want_dir == folder:
        return "same", want_lib, want_dir, "已在唯一库"
    return ("reroute", want_lib, want_dir,
            "唯一库 %s/%s（台账 %d 行）" % (want_lib, want_dir, sum(dirs.values())))


def resolve_tv_path(folders, target_rel, tmdb, lib=None, folder=None, db=None):
    """给「TV/<lib>/<剧目录>/Season xx/<文件>」这种相对路径做改道。

    返回 (status, folders, target_rel, note)，路径形状不变，只换 lib/目录段。
    """
    folders = str(folders or "").replace("\\", "/").strip("/")
    target_rel = str(target_rel or "").replace("\\", "/").strip("/")
    parts = folders.split("/")
    if len(parts) < 3 or parts[0] != "TV":
        return "no_history", folders, target_rel, "非 TV 剧集路径"
    lib = _bare(lib or parts[1])
    folder = folder or parts[2]
    status, nlib, ndir, note = resolve(tmdb, lib, folder, db=db)
    if status != "reroute":
        return status, folders, target_rel, note
    old_head = "TV/%s/%s/" % (parts[1], parts[2])
    new_head = "TV/%s/%s/" % (nlib, ndir)
    if folders + "/" not in (old_head,):
        folders = new_head + folders[len(old_head):]
    if target_rel.startswith(old_head):
        target_rel = new_head + target_rel[len(old_head):]
    return status, folders.strip("/"), target_rel.strip("/"), note
