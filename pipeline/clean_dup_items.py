#!/usr/bin/env python3
"""clean_dup_items.py —— 清理 Emby library.db 里「同 Path 重复条目」（E115 遗留）。

为什么不用 API：`DELETE /Items/{id}` 会级联把 teldrive 文件软删（实测过一次，
36 个谷雨视频当场下架）。这批重复条目**指向同一个文件**，用 API 删一个会把
文件一起带走。所以直接改 library.db：只删多余的 Items 行和它的附属行，不碰文件。

安全措施：
  ① 先停容器（避免 WAL 冲突/半写）
  ② 写前再备份一次（含 WAL）
  ③ 每组只保留一条：优先保留被 UserDatas 引用过的那条（观影记录不丢），否则保留最小 rowid
  ④ 删除引用表里指向被删条目的行
  ⑤ 起容器后校验：Emby 集数 == teldrive 视频数（五账差异 0）

用法：
    python3 clean_dup_items.py            # dry-run，列出会删哪些
    python3 clean_dup_items.py --apply    # 真删（会自己停/起容器）
"""
import argparse
import os
import re
import shutil
import sqlite3
import subprocess
import time

DB = "/var/lib/docker/volumes/embytg_embydata/_data/data/library.db"
BK = "/opt/embytg/backup/emby_db"
BK_KEEP = 3          # 每次库行操作都备份 136M；无保留策略时 37 份 = 4.5G（2026-12-10 实测）
REFS = ["MediaStreams2", "AncestorIds2", "Chapters3", "ItemLinks2", "ItemPeople2",
        "UserDataKeys2", "UserItemShares", "ItemExtradata"]


def _snapshot_library(stamp):
    """含 WAL 的库快照 + 保留策略：只留最近 BK_KEEP 组（stamp 为单位）。

    备份是给「刚做的那一次库行操作」回滚用的，不是长期归档 —— 更老的组没有
    回滚价值，只会把磁盘吃光。按 stamp 分组删，避免 -wal/-shm 半组残留。
    """
    for ext in ("", "-wal", "-shm"):
        src = DB + ext
        if os.path.exists(src):
            shutil.copy2(src, "%s/library.db.%s%s" % (BK, stamp, ext))
    groups = {}
    try:
        for f in os.listdir(BK):
            m = re.match(r"^library\.db\.(\d{8}_\d{6})(-wal|-shm)?$", f)
            if m:
                groups.setdefault(m.group(1), []).append(os.path.join(BK, f))
    except OSError:
        return
    for old in sorted(groups, reverse=True)[BK_KEEP:]:
        for p in groups[old]:
            try:
                os.unlink(p)
            except OSError:
                pass


def connect(ro=False):
    if ro:
        return sqlite3.connect("file:%s?mode=ro" % DB, uri=True, timeout=30)
    return sqlite3.connect(DB, timeout=60)


def dups(con):
    return con.execute(
        "select Path, group_concat(Id) from MediaItems "
        "where Path is not null and Path!='' group by Path having count(*)>1").fetchall()


def plan(con):
    out = []
    for path, ids in dups(con):
        ids = ids.split(",")
        keep = None
        _has_ud = _has(con, "UserDatas") and \
            "ItemId" in [r[1] for r in con.execute("pragma table_info(UserDatas)").fetchall()]
        for i in ids:
            n = 0
            if _has_ud:
                try:
                    n = con.execute("select count(*) from UserDatas where ItemId=?", (i,)).fetchone()[0]
                except sqlite3.Error:
                    n = 0
            if n:
                keep = i
                break
        keep = keep or min(ids)
        out.append((path, keep, [i for i in ids if i != keep]))
    return out


def _has(con, table):
    return bool(con.execute("select 1 from sqlite_master where type='table' and name=?",
                            (table,)).fetchone())


def _reparent(con, old_id, keep_id):
    """删除重复项之前，把它的子项挂到保留项上（E413，2026-12-08）。

    事故：12-07 22:05 一次库级 Recursive Refresh 把「同志亦凡人」的 Season 02
    （168644）从库里删掉（FUSE 抖动被当成目录消失），而它的子集 168645 没有跟着
    走 —— 全库唯一一条孤儿集。之后每次库级刷新枚举 Season 02 都找不到它，
    就再建一条同 Path 新条目（177376→177467→…→184975），clean 完下一轮又回来，
    每次清理都要停一次 Emby。根因是**删父项不迁子项**。

    两处都要改：
      · MediaItems.ParentId      —— 直接子项（季下的集、剧下的季）
      · AncestorIds2.AncestorId  —— 更深后代的祖先链（删剧时，集仍指着被删的剧）
    两项同 Path、同层级，Distance 不变，直接替换即可。
    """
    _cols = {r[1] for r in con.execute("pragma table_info(MediaItems)")}
    n_child = 0
    if "ParentId" in _cols:          # 老/极简 schema（单测夹具）没有这列
        n_child = con.execute("update MediaItems set ParentId=? where ParentId=?",
                              (keep_id, old_id)).rowcount
    n_anc = 0
    if _has(con, "AncestorIds2"):
        n_anc = con.execute("update AncestorIds2 set AncestorId=? where AncestorId=?",
                            (keep_id, old_id)).rowcount
    return n_child, n_anc


def _tmdb_of(path):
    """从 {tmdb=NNN} 目录标记取 tmdb id；没有返回 None。"""
    m = re.search(r"\{tmdb=(\d+)\}", path or "")
    return m.group(1) if m else None


def orphan_items(con):
    """父项已不存在的 Episode(8)/Season(7) 行。"""
    return con.execute(
        "select c.Id,c.type,c.Path,c.ParentId from MediaItems c "
        "left join MediaItems p on p.Id=c.ParentId "
        "where c.ParentId is not null and p.Id is null and c.type in (7,8)").fetchall()


def repair_orphans(con):
    """把孤儿集/季挂回同目录的现存父项，返回 (fixed, unresolved)。

    判据只看**目录 Path**：集的父是 Path==dirname(集) 的 Season；季的父是
    Path==dirname(季) 的 Series。找不到就留给人看（unresolved），绝不猜。
    """
    fixed, unresolved = [], []
    for cid, ctype, path, old in orphan_items(con):
        if not path:
            unresolved.append((cid, "no_path"))
            continue
        want = os.path.dirname(path)
        ptype = 7 if ctype == 8 else 6
        row = con.execute("select Id from MediaItems where type=? and Path=? order by Id limit 1",
                          (ptype, want)).fetchone()
        if not row and ctype == 7:
            # 2026-12-09：剧目录改名（繁→简 / 补 {tmdb=}）后，旧 Season 行的
            # dirname 已不存在，Path 精确匹配永远失败（实测水星領航員→水星领航员）。
            # tmdb id 是项目的唯一身份（判重键一律用 tmdb，不用文件名），
            # 同 tmdb 的 Series 恰好一个时挂回去不算猜；多个 = 歧义，仍留给人工。
            tm = _tmdb_of(path)
            if tm:
                cand = con.execute(
                    "select Id from MediaItems where type=6 and Path like ? order by Id",
                    ("%%{tmdb=%s}%%" % tm,)).fetchall()
                if len(cand) == 1:
                    row = cand[0]
                else:
                    unresolved.append((cid, "tmdb_ambiguous:%s(%d)" % (tm, len(cand))))
                    continue
        # 集只挂 Season：挂到 Series 不解决问题（下一次扫描仍按季找不到它，照样重建
        # 同 Path 新条目），还会让层级错位 —— 所以宁可报 unresolved 也不猜。
        if not row:
            unresolved.append((cid, "no_parent_for:" + want))
            continue
        new = row[0]
        con.execute("update MediaItems set ParentId=? where Id=?", (new, cid))
        if _has(con, "AncestorIds2"):
            con.execute("update AncestorIds2 set AncestorId=? where ItemId=? and AncestorId=?",
                        (new, cid, old))
        fixed.append((cid, old, new))
    return fixed, unresolved


LOCK = "/opt/embytg/pipeline/logs/.clean_dup.lock"


def apply_for_paths(paths=None, max_groups=50, settle=15):
    """清「同 Path 重复」多余行；paths=None 清全库，否则只清给定 Path。

    给 reconcile.py --repair 当自愈钩子用（2026-11-24）：--repair 原先只管
    series/episode 两类差异，dup_path 只能等人工跑本脚本 → 条目级差异会挂在
    status_now 上「超 30 分钟未愈」永不消。这里返回统计供调用方记账。

    安全语义与 CLI 一致：停容器 → 含 WAL 备份 → 只删 library.db 行（绝不碰文件、
    绝不走 API DELETE）→ 起容器 → 复核。并发保护用 flock，抢不到直接 skip。
    """
    import fcntl
    lk = None
    try:
        os.makedirs(os.path.dirname(LOCK), exist_ok=True)
        lk = open(LOCK, "a+")
        fcntl.flock(lk.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
    except Exception:                                       # noqa: BLE001
        return {"skipped": "locked", "groups": 0, "items_deleted": 0}
    try:
        con = connect(ro=True)
        todo = plan(con)
        con.close()
        if paths is not None:
            want = set(paths)
            todo = [t for t in todo if t[0] in want]
        todo = todo[:max_groups]
        if not todo:
            return {"groups": 0, "items_deleted": 0, "ref_rows": 0, "left": 0}

        os.makedirs(BK, exist_ok=True)
        stamp = time.strftime("%Y%m%d_%H%M%S")
        subprocess.run(["docker", "stop", "emby"], capture_output=True, timeout=120)
        time.sleep(3)
        _snapshot_library(stamp)

        con = connect()
        n_items = n_ref = 0
        try:
            try:
                for path, keep, kill in todo:
                    for i in kill:
                        # E413：先迁子项再删，否则删季/删剧会留下孤儿，
                        # 下一次扫描又把它建成同 Path 新条目（clean 完还会回来）。
                        _reparent(con, int(i), int(keep))
                        con.execute("delete from MediaItems where Id=?", (i,))
                        n_items += 1
                        for t in REFS:
                            if not _has(con, t):
                                continue
                            for col in ("ItemId", "Id"):
                                cols = [r[1] for r in
                                        con.execute("pragma table_info(%s)" % t).fetchall()]
                                if col in cols and not (t == "MediaItems"):
                                    try:
                                        n_ref += con.execute(
                                            "delete from %s where %s=?" % (t, col), (i,)).rowcount
                                    except sqlite3.Error:
                                        pass
                                    break
                con.commit()
                con.execute("pragma wal_checkpoint(TRUNCATE)")
            finally:
                con.close()
        finally:
            # 无论删行成功与否都必须把 Emby 起回来：这个函数会在 15 分钟巡检里
            # 被自动调用，异常路径把容器留在停止状态 = 全站停播（E413 同轮加固）。
            subprocess.run(["docker", "start", "emby"], capture_output=True, timeout=180)
            time.sleep(settle)
        con = connect(ro=True)
        left = len(dups(con))
        con.close()
        return {"groups": len(todo), "items_deleted": n_items, "ref_rows": n_ref,
                "left": left, "backup": "library.db." + stamp}
    finally:
        try:
            import fcntl
            fcntl.flock(lk.fileno(), fcntl.LOCK_UN)
        finally:
            lk.close()


def apply_repair_orphans(settle=15):
    """修孤儿父项（E413）。安全语义与 apply_for_paths 一致：
    flock → 停容器 → 含 WAL 备份 → 只改 library.db 行 → 起容器 → 复核。"""
    import fcntl
    lk = None
    try:
        os.makedirs(os.path.dirname(LOCK), exist_ok=True)
        lk = open(LOCK, "a+")
        fcntl.flock(lk.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
    except Exception:                                       # noqa: BLE001
        return {"skipped": "locked", "fixed": 0}
    try:
        con = connect(ro=True)
        todo = orphan_items(con)
        con.close()
        if not todo:
            return {"fixed": 0, "unresolved": [], "left": 0}
        os.makedirs(BK, exist_ok=True)
        stamp = time.strftime("%Y%m%d_%H%M%S")
        subprocess.run(["docker", "stop", "emby"], capture_output=True, timeout=120)
        time.sleep(3)
        _snapshot_library(stamp)
        con = connect()
        try:
            fixed, unresolved = repair_orphans(con)
            con.commit()
            con.execute("pragma wal_checkpoint(TRUNCATE)")
        finally:
            con.close()
            subprocess.run(["docker", "start", "emby"], capture_output=True, timeout=180)
            time.sleep(settle)
        con = connect(ro=True)
        left = len(orphan_items(con))
        con.close()
        return {"fixed": len(fixed), "moved": fixed, "unresolved": unresolved,
                "left": left, "backup": "library.db." + stamp}
    finally:
        try:
            fcntl.flock(lk.fileno(), fcntl.LOCK_UN)
        finally:
            lk.close()


def _wait_api(settle=15, timeout=120):
    """等 Emby API 真的应答（200/401 都算活着）。返回 True/False。"""
    import urllib.error
    import urllib.request
    url = "http://127.0.0.1:8096/System/Info"
    deadline = time.time() + timeout
    time.sleep(min(settle, 15))
    while time.time() < deadline:
        try:
            with urllib.request.urlopen(url, timeout=8) as f:
                if f.status in (200, 401):
                    return True
        except urllib.error.HTTPError as e:
            if e.code in (200, 401, 403):
                return True
        except Exception:                                    # noqa: BLE001
            pass
        time.sleep(5)
    return False


def delete_items_by_id(ids, settle=15):
    """按 ItemId 删 library.db 行（幽灵电影用）。**绝不走 API DELETE**。

    2026-12-07 事故（E412）：clean_ghost_movies 原来用 `DELETE /Items/{id}`，
    而 Emby 4.10 带 admin token 的删除会**级联删磁盘**（经 rclone 挂载 → teldrive
    软删目录），一次把 21 个电影目录连同 29 个旧侧车带走。这个项目里
    「绝不用 API DELETE」是铁律，幽灵清理也必须只删库行。

    安全语义与 apply_for_paths 完全一致：flock → 停容器 → 含 WAL 备份 →
    删 MediaItems + 引用表 → 起容器 → 复核（调用方复核）。
    """
    import fcntl
    ids = [str(i) for i in ids if i]
    if not ids:
        return {"items_deleted": 0, "ref_rows": 0}
    lk = None
    try:
        os.makedirs(os.path.dirname(LOCK), exist_ok=True)
        lk = open(LOCK, "a+")
        fcntl.flock(lk.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
    except Exception:                                       # noqa: BLE001
        return {"skipped": "locked", "items_deleted": 0}
    try:
        os.makedirs(BK, exist_ok=True)
        stamp = time.strftime("%Y%m%d_%H%M%S")
        subprocess.run(["docker", "stop", "emby"], capture_output=True, timeout=120)
        time.sleep(3)
        _snapshot_library(stamp)
        con = connect()
        n_items = n_ref = 0
        try:
            for i in ids:
                n_items += con.execute("delete from MediaItems where Id=?", (i,)).rowcount
                for t in REFS:
                    if not _has(con, t):
                        continue
                    cols = [r[1] for r in
                            con.execute("pragma table_info(%s)" % t).fetchall()]
                    for col in ("ItemId", "Id"):
                        if col in cols:
                            try:
                                n_ref += con.execute(
                                    "delete from %s where %s=?" % (t, col), (i,)).rowcount
                            except sqlite3.Error:
                                pass
                            break
            con.commit()
            con.execute("pragma wal_checkpoint(TRUNCATE)")
        finally:
            con.close()
        subprocess.run(["docker", "start", "emby"], capture_output=True, timeout=180)
        # 2026-12-09 实战：`docker start` 返回 0 ≠ Emby 起来了。s6 监督进程偶尔卡在
        # `s6-ipcclient: unable to connect to s6rc-oneshot-runner`，容器 Up、服务死着，
        # 而这里原来只 sleep(settle) 就返回 → 清理任务报成功，全站却打不开（当晚实测
        # http=000，重启容器才恢复）。所以必须探到 API 真的应答才算完成。
        if not _wait_api(settle):
            subprocess.run(["docker", "restart", "emby"], capture_output=True, timeout=180)
            if not _wait_api(settle, timeout=180):
                raise RuntimeError("Emby 重启后 API 仍不可达（已再重启一次，需人工）")
        return {"items_deleted": n_items, "ref_rows": n_ref, "backup": "library.db." + stamp}
    finally:
        try:
            fcntl.flock(lk.fileno(), fcntl.LOCK_UN)
        finally:
            lk.close()


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--apply", action="store_true")
    ap.add_argument("--repair-orphans", action="store_true",
                    help="修父项已不存在的集/季（E413）")
    a = ap.parse_args()

    if a.repair_orphans:
        con = connect(ro=True)
        todo = orphan_items(con)
        con.close()
        print("  孤儿集/季 %d 条" % len(todo))
        for r in todo[:10]:
            print("   id=%s type=%s parent=%s %s" % (r[0], r[1], r[3], (r[2] or "")[-60:]))
        if not a.apply:
            print("  （dry-run，加 --apply 执行）")
            return 0
        r = apply_repair_orphans(settle=30)
        print("  已修 %s 条（剩余 %s，备份 %s）" % (r.get("fixed"), r.get("left"), r.get("backup")))
        if r.get("unresolved"):
            print("  无法自动修 %d 条：%s" % (len(r["unresolved"]), r["unresolved"][:3]))
        return 0 if not r.get("left") else 1

    con = connect(ro=True)
    todo = plan(con)
    con.close()
    print("  重复 Path %d 组，计划删除 %d 条" % (len(todo), sum(len(x[2]) for x in todo)))
    for p, keep, kill in todo[:5]:
        print("   %-46s 留 %s 删 %d" % (p.split("/")[-1][:46], keep[:8], len(kill)))
    if not a.apply:
        print("  （dry-run，加 --apply 执行）")
        return 0

    r = apply_for_paths(None, max_groups=10000, settle=30)
    print("  已删 Items %s 条，附属行 %s 条（备份 %s）"
          % (r.get("items_deleted"), r.get("ref_rows"), r.get("backup")))
    print("  复核：剩余重复组 %s" % r.get("left"))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
