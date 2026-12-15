#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""pertitle_normalize.py —— 单部扁平电影：规范化命名 → per-title 目录（复用既有配方）

背景：最后 26 部扁平电影的 rel 不符合 pertitle_migrate.MOVIE_RE，三类：
  1) `片名 (年) {tmdb=N} [1080p][HDR10][H.265]….mkv`   方括号标签
  2) `片名 (年) {tmdb=N} [tmdbid-N].mkv`                重复 id 写法
  3) `片名 (年) - 画质.mp4`                             文件名里没有 tmdb id
本脚本只补「改名」这一段，其余全部调用 pertitle_migrate 里已实测的函数：
建 per-title 目录 / 搬家 / refresh / 台账 4 处 / 删旧条目 / 送扫 / 回查 / 验播 206。

顺序（单部事务，失败回到原状）：
  1 快照台账（resource_state 整行 + read_verify + catalog.poster + subs_emb）
  2 挂载上改名：视频 + 同名侧车 → `片名 (年) {tmdb=N} - 画质.ext`（同目录，纯元数据）
     —— **不 SQL 改 teldrive 的 name**（E215 会断挂载）；改名走 nfo_sidecar
  3 vfs refresh，确认旧名消失、新名可见
  4 台账 stage1：rel/path、read_verify、catalog.poster、subs_emb.rel → 规范扁平名
  5 pertitle_migrate.migrate_one()：建目录 + 搬家 + 送扫 + 新条目回查 + 身份/侧车校验 + 206
     （plan["emby_item"]="" —— 旧 Emby 条目留到最后再删，失败回滚时它仍然能播）
  6 新条目 206 后，删掉仍指向旧丑名的 Emby 条目（先确认旧路径不存在）
  7 复核新 Path / 年份 / Tmdb / 206

用法：
  python3 pertitle_normalize.py --rel "<旧 rel>" --tmdb 80662 [--title 恋之罪] [--year 2011] [--apply]
  不给 --title/--year 时从旧文件名解析；--quality 默认按台账 width/height 用
  quality_gate.qual_from_dims 判（实测口径，标签只作兜底）。
"""
import argparse
import fcntl
import json
import os
import re
import sys
import time

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)

import pertitle_migrate as PM            # noqa: E402
from nfo_sidecar import rename_with_sidecars  # noqa: E402
import identity_notes as IDN             # noqa: E402  E656：「TMDB 无此片」唯一词表

JOURNAL_DIR = os.path.join(HERE, "tmp", "pertitle_normalize_journal")
RS_LOCK = PM.RS_LOCK
GLOBAL_LOCK = PM.GLOBAL_LOCK


def say(msg):
    print(msg, flush=True)


def parse_rel(rel):
    """从旧 rel 解析 (genre, 片名, 年, ext, 旧画质标签)。"""
    genre = rel.split("/")[1]
    fname = rel.rsplit("/", 1)[-1]
    stem, ext = os.path.splitext(fname)
    m = re.match(r"^(?P<title>.+?) \((?P<year>\d{4})\)", stem)
    if not m:
        raise RuntimeError("文件名里没有 `(年)`: %s" % fname)
    q = re.search(r"(2160p|1440p|1080p|720p|SD)", stem, re.I)
    return genre, m.group("title").strip(), int(m.group("year")), ext.lstrip("."), (q.group(1) if q else "")


def quality_of(rel, fallback):
    """画质档：**文件名已有规范位 ` - <画质>` 就用它**（那是入库时定的档）；
    没有（方括号标签 / [tmdbid-]）才按台账实测宽高判，口径同 quality_gate.tier。

    2026-12-09 实测：`[1080p]` 这种方括号标签是源站描述，4 部 3840x1918~3840x1600
    的文件全被标成 1080p；ffprobe 与台账宽高都是 4K。标签不可信，实测为准。
    """
    stem = os.path.splitext(rel.rsplit("/", 1)[-1])[0]
    m = re.search(r" - (2160p|1440p|1080p|720p|SD)$", stem, re.I)
    if m:
        return ("SD" if m.group(1).lower() == "sd" else m.group(1).lower()), "name-suffix"
    con = PM.tg_connect()
    try:
        row = con.execute("select width,height from resource_state where rel=?", (rel,)).fetchone()
    finally:
        con.close()
    w, h = (int(row[0] or 0), int(row[1] or 0)) if row else (0, 0)
    if w and h:
        import quality_gate as QG
        if h > w:                       # 竖屏：按短边判档
            w, h = h, w
        return QG.qual_from_dims(w, h), "%dx%d" % (row[0], row[1])
    if fallback:
        return ("SD" if fallback.lower() == "sd" else fallback.lower()), "name-tag"
    raise RuntimeError("台账无 width/height，文件名也无画质标签")


def full_snapshot(rel):
    """整行快照 + 三张侧表（比 PM.snapshot_db 多存整行，供任意阶段还原）。"""
    snap = PM.snapshot_db({"rel": rel, "old_path": PM.MNT + "/" + rel,
                           "new_path": "", "tmdb": 0, "emby_item": ""})
    # snapshot_db 用 tmdb=0 查 catalog 会拿到 None；单独按台账 tmdb 再查一次
    con = PM.tg_connect()
    try:
        tmdb = con.execute("select tmdb from resource_state where rel=?", (rel,)).fetchone()
        if tmdb and tmdb[0]:
            row = con.execute("select poster from catalog where tmdb_id=? and kind='movie'",
                              (tmdb[0],)).fetchone()
            snap["poster"] = row["poster"] if row else None
    finally:
        con.close()
    return snap


def db_restore_all(rels, abss, snap, item_ids):
    """按快照把三套 rel/abs 全部清掉，再整行还原。"""
    def _do(con):
        for rel, ab in zip(rels, abss):
            con.execute("delete from resource_state where rel=? or path=?", (rel, ab))
        cols = snap["rs_cols"]
        con.execute("insert or replace into resource_state (%s) values (%s)"
                    % (",".join(cols), ",".join("?" * len(cols))),
                    [snap["rs"][c] for c in cols])
        for rel, ab in zip(rels, abss):
            stem = os.path.splitext(ab)[0]
            con.execute("delete from read_verify where path=? or path like ? or path like ?",
                        (rel, stem + ".%", stem + "-%"))
        for r in snap["rv"]:
            con.execute("insert or replace into read_verify (path,ok_at,fail_at,err,tries) "
                        "values (?,?,?,?,?)", (r["path"], r["ok_at"], r["fail_at"], r["err"], r["tries"]))
        if snap["poster"] is not None:
            con.execute("update catalog set poster=? where tmdb_id=? and kind='movie'",
                        (snap["poster"], snap["rs"]["tmdb"]))
        for ab in abss:
            con.execute("delete from subs_emb where rel=?", (ab,))
        for i in item_ids:
            if i:
                con.execute("delete from subs_emb where item_id=?", (str(i),))
        for r in snap["subs"]:
            con.execute("insert or replace into subs_emb (item_id,rel,emb,ext,langs,ts) "
                        "values (?,?,?,?,?,?)",
                        (r["item_id"], r["rel"], r["emb"], r["ext"], r["langs"], r["ts"]))

    with PM.rs_guard():
        PM.tg_tx(_do)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--rel", required=True)
    ap.add_argument("--tmdb", type=int, required=True)
    ap.add_argument("--title", default="")
    ap.add_argument("--year", type=int, default=0)
    ap.add_argument("--quality", default="")
    ap.add_argument("--apply", action="store_true")
    a = ap.parse_args()

    rel = a.rel.strip().strip("/")
    genre, title, year, ext, qtag = parse_rel(rel)
    title = a.title or title
    year = a.year or year
    quality, qsrc = (a.quality, "arg") if a.quality else quality_of(rel, qtag)
    if quality.lower() == "sd":
        quality = "SD"
    canonical = "%s (%d) {tmdb=%d} - %s.%s" % (title, year, a.tmdb, quality, ext)
    flat_rel = "Movies/%s/%s" % (genre, canonical)
    old_abs = PM.MNT + "/" + rel
    flat_abs = PM.MNT + "/" + flat_rel
    if rel == flat_rel:
        say("已经是规范名，无需改名：%s" % rel)
        return 0

    m = PM.MOVIE_RE.match(flat_rel)
    if not m:
        say("规范名不匹配 MOVIE_RE，拒绝：%s" % flat_rel)
        return 2
    plan = PM.build_plan(flat_rel, 0, "", m)
    plan["genre_id"] = PM.pg_tree_id("Movies/" + genre)
    plan["children"] = PM.td_children(plan["genre_id"])
    plan["sidecars"] = PM.sidecar_rows(plan, plan["children"])
    # 改名前侧车还是旧名：dry-run 的清单按旧 stem 数（真正搬家时 preflight 会按新名重算）
    old_stem = os.path.splitext(rel.rsplit("/", 1)[-1])[0]
    pre_side = [k["name"] for k in plan["children"] if k["kind"] == "file"
                and (k["name"] == os.path.basename(rel)
                     or k["name"].startswith(old_stem + ".")
                     or k["name"].startswith(old_stem + "-"))]

    say("=== 规范化 %s" % rel)
    say("    片名=%s 年=%d tmdb=%d 画质=%s(%s)" % (title, year, a.tmdb, quality, qsrc))
    say("    → %s" % flat_rel)
    say("    → per-title %s" % plan["new_rel"])
    say("    侧车 %d: %s" % (len(pre_side) - 1,
                          ", ".join(n for n in pre_side if n != os.path.basename(rel)) or "-"))

    # ---- 前置校验（任何一条不满足就不动）
    if not os.path.exists(old_abs):
        say("✗ 旧路径不存在：%s" % old_abs)
        return 3
    if os.path.exists(flat_abs):
        say("✗ 目标扁平名已存在：%s" % flat_abs)
        return 3
    con = PM.tg_connect()
    try:
        row = con.execute("select size,emby_item,tmdb from resource_state where rel=?", (rel,)).fetchone()
    finally:
        con.close()
    if row is None:
        say("✗ 台账无此 rel")
        return 3
    size, old_item, led_tmdb = int(row[0] or 0), row[1], row[2]
    plan["size"] = size
    old_it = PM.emby_find_movie(PM.PREFIX + "/" + rel)
    if not old_it:
        say("✗ Emby 里按旧 Path 找不到条目（不猜，停手）")
        return 3
    if str(old_it.get("Id")) != str(old_item or ""):
        say("⚠ 台账 emby_item=%s，Emby 实际=%s（以 Emby 为准，台账稍后覆盖）"
            % (old_item, old_it.get("Id")))
    old_id = old_it["Id"]
    # 目标目录：teldrive 里已存在就只接受“空目录”（上次回滚留下的幽灵），否则拒绝
    ghost = [k for k in plan["children"] if k["kind"] == "folder" and k["name"] == plan["folder_name"]]
    if ghost:
        kids = PM.td_children(ghost[0]["id"])
        if kids:
            say("✗ 目标目录已存在且非空：%s (%d 项)" % (plan["folder_name"], len(kids)))
            return 3
        say("  目标目录是空幽灵（%s），先删掉" % ghost[0]["id"])
        if a.apply:
            PM.psql("delete from files where id=%s and kind='folder'" % PM.qs(ghost[0]["id"]))
        plan["children"] = [k for k in plan["children"] if k["id"] != ghost[0]["id"]]

    if not a.apply:
        say("  [dry] 未改动")
        return 0

    # ---- 单实例 + 台账锁（与 pertitle_loop / resource_state --scan 互斥）
    gfd = os.open(GLOBAL_LOCK, os.O_CREAT | os.O_RDWR, 0o644)
    try:
        fcntl.flock(gfd, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except OSError:
        say("✗ per-title 迁移服务正在跑，退出")
        return 4
    rfd = os.open(RS_LOCK, os.O_CREAT | os.O_RDWR, 0o644)
    fcntl.flock(rfd, fcntl.LOCK_EX)

    os.makedirs(JOURNAL_DIR, exist_ok=True)
    jp = os.path.join(JOURNAL_DIR, re.sub(r"[^\w.-]+", "_", canonical)[:120] + ".json")
    st = {"phase": "snapshot", "old_rel": rel, "flat_rel": flat_rel,
          "new_rel": plan["new_rel"], "old_item": old_id, "ts": time.strftime("%F %T")}

    def journal():
        tmp = jp + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(st, f, ensure_ascii=False, indent=1)
        os.replace(tmp, jp)

    snap = full_snapshot(rel)
    journal()
    try:
        # ---- 2) 挂载改名（视频 + 同名侧车）
        st["phase"] = "rename"
        journal()
        say("  挂载改名 → %s" % canonical)
        rename_with_sidecars(old_abs, flat_abs)
        if os.path.exists(old_abs) or not os.path.exists(flat_abs):
            raise RuntimeError("改名后路径状态不对 (old=%s new=%s)"
                               % (os.path.exists(old_abs), os.path.exists(flat_abs)))

        # ---- 3) 刷新 + 可见性
        st["phase"] = "refresh"
        journal()
        PM.vfs_refresh(genre)
        ok = PM.wait_until(lambda: (PM.pexists(old_abs) is False
                                    and PM.pexists(flat_abs) is True), 90, 2.0)
        if not ok:
            raise RuntimeError("刷新后旧名仍可见或新名不可见 (old=%s new=%s)"
                               % (PM.pexists(old_abs), PM.pexists(flat_abs)))

        # ---- 4) 台账 stage1：旧丑名 → 规范扁平名
        st["phase"] = "db1"
        journal()
        p1 = dict(plan)
        p1.update({"rel": rel, "new_rel": flat_rel,
                   "old_path": old_abs, "new_path": flat_abs, "emby_item": str(old_id)})
        PM.db_stage1(p1, snap)
        # subs_emb.rel 存的是容器路径（/mnt/embytg/…），不是宿主挂载路径 ——
        # 这是 db_stage2 的既有盲点（它按 plan["old_path"]=/opt/embytg/mnt/… 匹配，
        # 只在能按旧 item_id 命中时才生效）。这里显式跟一次，两种前缀都覆盖。
        def _subs_rel(con):
            con.execute("update subs_emb set rel=? where rel in (?,?)",
                        (PM.PREFIX + "/" + flat_rel, PM.PREFIX + "/" + rel, old_abs))
        with PM.rs_guard():
            PM.tg_tx(_subs_rel)

        # ---- 5) 既有迁移配方（旧 Emby 条目留到最后删）
        st["phase"] = "migrate"
        journal()
        res = PM.migrate_one(plan)
        st["migrate"] = res
        journal()
        if not res or not res.get("ok"):
            raise RuntimeError("migrate_one 失败：%s" % (res or {}).get("error"))

        # ---- 6) 删旧条目（旧路径已不存在才删）
        st["phase"] = "del_old"
        journal()
        if PM.pexists(old_abs) is not False:
            raise RuntimeError("旧路径仍存在，拒绝删除旧 Emby 条目")
        if PM.emby_item_by_id(old_id):
            PM.emby_delete(old_id)
            say("  已删旧条目 %s（旧丑名 Path）" % old_id)

        # ---- 6b) subs_emb 跟到新 item + 新路径（容器前缀）
        new_id = str((st.get("migrate") or {}).get("new_item") or "")

        def _subs_fix(con):
            con.execute("update subs_emb set item_id=?, rel=? where item_id=? or rel in (?,?)",
                        (new_id, PM.PREFIX + "/" + plan["new_rel"], str(old_id),
                         PM.PREFIX + "/" + rel, PM.PREFIX + "/" + flat_rel))
        with PM.rs_guard():
            PM.tg_tx(_subs_fix)

        # ---- 7) 台账补 tmdb：无 TMDB 确认标记（identity_notes 的两个值）确认 id 后必须去掉，
        #        否则 invariant_audit A5 永久不再报、按 tmdb 判重的 lane 也当它不存在。
        def _idfix(con):
            con.execute("update resource_state set tmdb=?, "
                        "note=case when note in %s then '' else note end "
                        "where rel=? and (tmdb is null or tmdb=0 or tmdb=?)"
                        % IDN.NO_TMDB_SQL_IN,
                        (a.tmdb, plan["new_rel"], a.tmdb))
        with PM.rs_guard():
            PM.tg_tx(_idfix)

        # ---- 8) 复核
        st["phase"] = "verify"
        journal()
        item = PM.emby_find_movie(PM.PREFIX + "/" + plan["new_rel"])
        if not item:
            raise RuntimeError("按新 Path 找不到 Movie 条目")
        year_got = item.get("ProductionYear")
        tmdb_got = (item.get("ProviderIds") or {}).get("Tmdb")
        if str(year_got) != str(year) or str(tmdb_got) != str(a.tmdb):
            raise RuntimeError("身份不符: year=%s tmdb=%s（预期 %s/%s）"
                               % (year_got, tmdb_got, year, a.tmdb))
        code = PM.stream_code(item["Id"])
        if code != 206:
            code = PM.wait_until(lambda: (PM.stream_code(item["Id"]) == 206) and 206, 90, 4.0)
        if code != 206:
            raise RuntimeError("验播失败: stream=%s" % PM.stream_code(item["Id"]))
        left = [k["name"] for k in plan["sidecars"]
                if PM.pexists(os.path.join(PM.MNT, os.path.dirname(rel), k["name"])) is not False]
        if left:
            raise RuntimeError("旧扁平路径仍有残留侧车: %s" % left[:3])
        st["phase"] = "done"
        st["new_item"] = item["Id"]
        journal()
        say("  ✓ %s" % plan["new_rel"])
        say("    item %s→%s  year=%s tmdb=%s stream=206" % (old_id, item["Id"], year_got, tmdb_got))
        try:
            os.remove(jp)
        except OSError:
            pass
        return 0
    except Exception as e:                                     # noqa: BLE001
        say("  ✗ %s" % str(e)[:300])
        say("  回滚中…")
        notes = []
        # 1) 名字改回旧丑名（此时应处于规范扁平名；若已进 per-title，migrate_one 自己已回滚）
        try:
            if PM.pexists(flat_abs) is True and PM.pexists(old_abs) is False:
                rename_with_sidecars(flat_abs, old_abs)
            elif PM.pexists(old_abs) is not True:
                notes.append("旧名未恢复")
        except Exception as e2:                                # noqa: BLE001
            notes.append("rename:%s" % str(e2)[:100])
        # 2) 台账整行还原（三套 rel/abs 全清）
        try:
            db_restore_all([rel, flat_rel, plan["new_rel"]],
                           [old_abs, flat_abs, plan["new_path"]], snap,
                           [old_id, st.get("new_item"), st.get("migrate", {}).get("new_item")])
        except Exception as e2:                                # noqa: BLE001
            notes.append("db:%s" % str(e2)[:120])
        # 3) 刷新 + 确认旧路径回来
        try:
            PM.vfs_refresh(genre)
            if not PM.wait_until(lambda: PM.pexists(old_abs) is True, 60, 2.0):
                notes.append("路径未恢复")
        except Exception as e2:                                # noqa: BLE001
            notes.append("refresh:%s" % str(e2)[:100])
        # 4) 旧条目还在（最后才删）→ 确认能播
        try:
            if PM.emby_item_by_id(old_id):
                c = PM.stream_code(old_id)
                say("  旧条目 %s stream=%s" % (old_id, c))
            else:
                notes.append("旧条目已被删")
        except Exception as e2:                                # noqa: BLE001
            notes.append("emby:%s" % str(e2)[:100])
        st["phase"] = "rolled_back"
        st["notes"] = notes
        journal()
        say("  回滚%s" % ("完成" if not notes else "不干净: " + "; ".join(notes)))
        return 5
    finally:
        fcntl.flock(rfd, fcntl.LOCK_UN)
        os.close(rfd)
        fcntl.flock(gfd, fcntl.LOCK_UN)
        os.close(gfd)


if __name__ == "__main__":
    sys.exit(main())
