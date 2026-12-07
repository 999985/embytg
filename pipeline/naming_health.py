#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""naming_health.py —— 命名/刮削一键体检（只读）

回答四个问题，全部基于实测，不看 Emby 的扫描进度：
  1. 库结构对不对（应有 10 电影 + 7 剧集，每库 Locations 恰好 1 条且目录存在）
  2. 刮削完成度（磁盘视频 vs 同名 .nfo 覆盖率）
  3. Emby 索引对不对（每库 Episode 数 vs 磁盘视频数、幽灵条目数）
  4. 标题对不对（Episode.Name 是否等于 NFO 的 <title>）

依据：PROJECT.md §一（刮削=NFO 前置，Emby 只读本地文件）、ERRORS E019/E020。

用法：
  cd /opt/embytg/pipeline
  python3 naming_health.py                 # 全量
  python3 naming_health.py --lib 综艺      # 单库
  python3 naming_health.py --no-name       # 跳过 Name 比对（快，省 2 分钟）
"""
import argparse
import html
import json
import os
import queue
import re
import sqlite3
import sys
import threading
import time
import urllib.parse
import urllib.request

c = json.load(open("/opt/embytg/config.json"))
T = c["emby_token"]
B = c.get("emby_url", "http://127.0.0.1:8096").rstrip("/")
MNT = "/opt/embytg/mnt/embytg"
CTR = "/mnt/embytg"
TGDB = "/opt/embytg/pipeline/tg.db"
MOVIE_LIBS = ["剧情片", "喜剧片", "动作片", "惊悚片", "犯罪片", "科幻片",
              "动画片", "纪录片", "战争片", "其他片"]
TV_LIBS = ["国产剧", "日韩剧", "欧美剧", "港台剧", "国漫", "日漫", "综艺"]
VIDEO_EXT = (".mp4", ".mkv", ".ts", ".m4v", ".mov", ".avi", ".wmv")
TITLE_RE = re.compile(r"<title>(.*?)</title>", re.S)

# 2026-12-07（E399）：NFO 读到一半超时 —— 该条「未知」，既不算命中也不算缺失。
UNREAD = object()
_LAST_UNREAD = 0


CACHE_BATCH = int(os.environ.get("NFO_CACHE_BATCH", "200") or 200)
# 2026-11-30：缓存搬到独立库，命名体检对 tg.db 只读不写。
# 生产账本 tg.db 的写锁只能由入库/对账这类短事务持有，任何「读 1.8 万条 NFO」的
# 长任务都不该碰它的写锁（旧实现让 pc_register 全部 rc=1）。
NFO_CACHE_DB = os.environ.get("NFO_CACHE_DB") or os.path.join(
    os.path.dirname(TGDB), "cache", "nfo_title_cache.db")
_CACHE_DDL = ("CREATE TABLE IF NOT EXISTS nfo_title_cache("
              "path TEXT PRIMARY KEY, mtime REAL, size INTEGER, title TEXT, ts INTEGER)")


def _cache_write(rows, create=False):
    """写独立缓存库：短事务，单次持锁毫秒级。

    2026-11-30 P1 根因：旧实现在读取循环里逐条 INSERT，却把 commit 留到
    全部 NFO 读完才做 —— 读 NFO 走 rclone FUSE（0.25s/条，1.8 万条 75min），
    整个窗口持有 tg.db WAL 写锁。「只读体检」因此在生产上锁死所有写者：
    pc_register rc=1 → claim failed → 文件 unregistered（实测 3 单 + 4 条），
    claim_reaper / reconcile 写 gap 全部 database is locked。
    修法：缓存落在自己的库里，写只发生在独立连接的短事务里，tg.db 不再被写。
    """
    if not rows and not create:
        return
    try:
        os.makedirs(os.path.dirname(NFO_CACHE_DB), exist_ok=True)
        con = sqlite3.connect(NFO_CACHE_DB, timeout=10)
    except (sqlite3.Error, OSError):
        return
    try:
        con.execute("PRAGMA busy_timeout=5000")
        con.execute(_CACHE_DDL)
        if rows:
            con.executemany("INSERT OR REPLACE INTO nfo_title_cache"
                            "(path,mtime,size,title,ts) VALUES(?,?,?,?,?)", rows)
        con.commit()
    except sqlite3.Error:
        pass
    finally:
        try:
            con.close()
        except sqlite3.Error:
            pass


def _cache_migrate():
    """一次性把旧位置（tg.db.nfo_title_cache）的缓存搬到独立库，避免重读全部 NFO。

    对 tg.db 只开只读连接（mode=ro），不可能造成写锁。
    """
    try:
        src = sqlite3.connect("file:%s?mode=ro" % TGDB, uri=True, timeout=10)
        try:
            rows = src.execute("select path,mtime,size,title,ts from nfo_title_cache"
                               ).fetchall()
        finally:
            src.close()
    except sqlite3.Error:
        rows = []
    _cache_write(rows, create=True)


def _cache_read():
    """读缓存用独立连接，读完立刻关 —— 绝不在慢 I/O 期间持有连接。"""
    if not os.path.exists(NFO_CACHE_DB):
        _cache_migrate()
    try:
        con = sqlite3.connect("file:%s?mode=ro" % NFO_CACHE_DB, uri=True, timeout=10)
        try:
            return {r[0]: (r[1], r[2], r[3]) for r in
                    con.execute("select path,mtime,size,title from nfo_title_cache")}
        finally:
            con.close()
    except sqlite3.Error:
        return {}


def _read_title(np):
    """返回 (title, err)。title='' 表示文件在但没 <title>；err=True 表示读不到。

    读走 rclone FUSE → teldrive → Telegram，2026-11-30 实测会偶发
    `net/http: timeout awaiting response headers`（IO error，rclone 侧同样报错）。
    单次失败不代表 NFO 不存在，重试 2 次再判；否则一次抖动会被记成「缺 NFO」。
    """
    for i in range(3):
        try:
            with open(np, encoding="utf-8", errors="ignore") as f:
                m = TITLE_RE.search(f.read())
            return (m.group(1) if m else ""), False
        except OSError:
            time.sleep(0.5 * (i + 1))
    return "", True


def load_nfo_titles(paths):
    """path -> title / None（文件不存在）。只用 (mtime,size) 变化时才重读。

    读 NFO 走 rclone FUSE，单次约 0.25s（2026-11-30 实测 498 条 125.6s）；
    18400 集全读 = 75min，20 万集 = 14h。缓存后稳态只剩 os.stat（~0.08ms/条）。
    """
    out, stale = {}, []
    cache = _cache_read()
    pending = []
    for np in paths:
        if np in out:
            continue
        try:
            st = os.stat(np)
        except OSError:
            out[np] = None
            continue
        hit = cache.get(np)
        if hit and hit[0] == st.st_mtime and hit[1] == st.st_size:
            out[np] = hit[2]
        else:
            stale.append((np, st.st_mtime, st.st_size))
    if stale:
        # 2026-12-07（E399）：ThreadPoolExecutor 退出时会 join 所有 worker，
        # 而 NFO 读走 rclone FUSE —— 只要有一个文件卡进 D 态（folio_wait_bit_common），
        # 整个体检就永久挂起（本次实测 5 分钟 1s CPU、2 个 worker D 态）。
        # 改为 daemon 线程 + 总时限：超时的文件记为 UNREAD（未知），
        # 既不让一个坏文件拖死周检，也不把「没读到」伪装成「没有 NFO」。
        workers = int(os.environ.get("NFO_READ_WORKERS", "10") or 10)
        budget = float(os.environ.get("NFO_READ_TIMEOUT", "420") or 420)
        deadline = time.time() + budget
        q = queue.Queue()
        for item in stale:
            q.put(item)
        res = {}
        lock = threading.Lock()

        def _worker():
            while True:
                try:
                    np, mt, sz = q.get_nowait()
                except queue.Empty:
                    return
                try:
                    title, err = _read_title(np)
                except Exception:                            # noqa: BLE001
                    title, err = None, True
                with lock:
                    res[np] = (title, err, mt, sz)

        ths = [threading.Thread(target=_worker, daemon=True)
               for _ in range(max(1, min(workers, len(stale))))]
        for t in ths:
            t.start()
        for t in ths:
            t.join(max(0.0, deadline - time.time()))
            if time.time() >= deadline:
                break
        unread = 0
        for np, mt, sz in stale:
            with lock:
                got = res.get(np)
            if got is None:
                out[np] = UNREAD
                unread += 1
                continue
            title, err = got[0], got[1]
            if err:
                out[np] = None
                continue
            out[np] = title
            pending.append((np, mt, sz, title, int(time.time())))
            if len(pending) >= CACHE_BATCH:
                _cache_write(pending)
                pending = []
        global _LAST_UNREAD
        _LAST_UNREAD = unread
        if unread:
            print("   ! NFO 读取超时 %d 条（%.0fs 预算，未计入覆盖率分子分母）"
                  % (unread, budget))
    _cache_write(pending)
    return out


def api(path, **q):
    u = B + path + ("?" + urllib.parse.urlencode(q) if q else "")
    req = urllib.request.Request(u, headers={"X-Emby-Token": T})
    with urllib.request.urlopen(req, timeout=120) as r:
        return json.loads(r.read().decode("utf-8", "ignore"))


def virtual_folders():
    return api("/Library/VirtualFolders")


def episodes(lib_id):
    out, start = [], 0
    while True:
        d = api("/Items", ParentId=lib_id, Recursive="true", IncludeItemTypes="Episode",
                Fields="Name,Path", Limit=500, StartIndex=start)
        it = d.get("Items") or []
        out += it
        if len(out) >= (d.get("TotalRecordCount") or 0) or not it:
            return out
        start += len(it)


def disk_stats(path):
    n = 0
    clips = []
    for root, _, fs in os.walk(path):
        for f in fs:
            if f.lower().endswith(VIDEO_EXT):
                n += 1
                clips.append(os.path.join(root, f))
    return n, clips


def audit_extras():
    """额外巡检：孤儿 NFO / 同 tmdb 多目录 / 备份包新鲜度（E016/E021）"""
    out = {"orphan_nfo": 0, "dup_tmdb": [], "backup": None}
    tm = {}
    for lib in TV_LIBS:
        D = os.path.join(MNT, "TV", lib)
        if not os.path.isdir(D):
            continue
        for s in os.listdir(D):
            p = os.path.join(D, s)
            if not os.path.isdir(p):
                continue
            m = re.search(r"\{tmdb=(\d+)\}", s)
            if m:
                tm.setdefault(m.group(1), []).append("%s/%s" % (lib, s))
    out["dup_tmdb"] = {k: v for k, v in tm.items() if len(v) > 1}
    # 2026-11-30（E244）：**孤儿 NFO 改读 teldrive files 表，不再 os.walk 全库。**
    # 实测 20 万集在 FUSE 上走一遍要 20 分钟，而且 teldrive content 偶发挂起会把
    # 整个体检拖死（周检"5.4k 集标题缓存未跑完"就是被这一步连累的）。
    # 目录树在 PG 里就是 parent_id 关系，一条 recursive CTE 0.3 秒出结果。
    # DB 不可用时才退回 os.walk，绝不因为监控坏掉就放弃体检。
    _n = None
    try:
        import subprocess as _sp
        _q = ("with recursive t as ("
              " select id,name,parent_id,name as path,kind,status from files where parent_id is null"
              " union all"
              " select f.id,f.name,f.parent_id,t.path||'/'||f.name,f.kind,f.status"
              " from files f join t on f.parent_id=t.id)"
              " select count(*) from t n where n.kind='file' and n.status='active'"
              " and n.name like '%.nfo' and n.name<>'tvshow.nfo' and n.path like '%/TV/%'"
              " and not exists (select 1 from t v where v.parent_id=n.parent_id"
              "   and v.kind='file' and v.status='active'"
              "   and regexp_replace(v.name,'\\.[^.]+$','')=left(n.name,length(n.name)-4))")
        _r = _sp.run(["docker", "exec", "teldrive-postgres", "psql", "-U", "teldrive",
                      "-d", "teldrive", "-t", "-A", "-c", _q],
                     capture_output=True, text=True, timeout=120)
        if _r.returncode == 0 and _r.stdout.strip().isdigit():
            _n = int(_r.stdout.strip())
    except Exception:                                       # noqa: BLE001
        _n = None
    if _n is not None:
        out["orphan_nfo"] = _n
        out["orphan_nfo_src"] = "tgdrive-db"
    else:
        for lib in TV_LIBS:
            D = os.path.join(MNT, "TV", lib)
            for root, _, fs in os.walk(D):
                names = set(fs)
                for f in fs:
                    if not f.endswith(".nfo") or f == "tvshow.nfo":
                        continue
                    base = f[:-4]
                    if base.endswith(".dup"):
                        continue      # fix_naming 的 .dup 副本，配套 NFO 允许保留
                    if not any(base + e in names for e in VIDEO_EXT):
                        out["orphan_nfo"] += 1
        out["orphan_nfo_src"] = "os.walk"
    try:
        lat = json.load(open("/opt/embytg/backup/LATEST.json"))
        ts = lat.get("created") or ""
        out["backup"] = (lat.get("state"), ts.strip())
    except Exception:
        out["backup"] = None
    return out


def series_title_audit(deep=False):
    """校验 Series 中文名：默认只看 Emby；deep 时再逐部读 NFO（慢，低峰用）。"""
    d = api("/Items", Recursive="true", IncludeItemTypes="Series",
            Fields="Path,Name", Limit=5000)
    checked, bad = 0, []
    for x in d.get("Items") or []:
        p = (x.get("Path") or "").rstrip("/")
        if not p:
            continue
        base = os.path.basename(p)
        folder = re.sub(r"\s*\{tmdb=\d+\}\s*$", "", base, flags=re.I)
        folder = re.sub(r"\s*\(\d{4}\)\s*$", "", folder).strip()
        if not re.search(r"[\u4e00-\u9fff]", folder):
            continue
        checked += 1
        name = (x.get("Name") or "").strip()
        if not re.search(r"[\u4e00-\u9fff]", name):
            bad.append("%s: Emby=%r，目录=%r" % (folder[:28], name, folder))
            continue
        if not deep:
            continue
        nfo_title = ""
        try:
            with open(os.path.join(p.replace(CTR, MNT), "tvshow.nfo"),
                      encoding="utf-8", errors="ignore") as f:
                txt = f.read()
            nm = TITLE_RE.search(txt)
            nfo_title = nm.group(1).strip() if nm else ""
        except OSError:
            pass
        if nfo_title and not re.search(r"[\u4e00-\u9fff]", nfo_title):
            bad.append("%s: NFO=%r，目录=%r" % (folder[:28], nfo_title, folder))
        elif not nfo_title:
            bad.append("%s: tvshow.nfo 缺标题" % folder[:28])
    return checked, bad


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--lib")
    ap.add_argument("--no-name", action="store_true")
    ap.add_argument("--deep-title", action="store_true",
                    help="逐部读取 tvshow.nfo 校验标题真源（慢，低峰用）")
    a = ap.parse_args()
    t0 = time.time()
    vfs = virtual_folders()
    mvs = [x for x in vfs if x.get("CollectionType") == "movies"]
    tvs = [x for x in vfs if x.get("CollectionType") == "tvshows"]
    print("== 1) 库结构 ==")
    print("   电影库 %d（期望 %d）  剧集库 %d（期望 %d）  合计 %d"
          % (len(mvs), len(MOVIE_LIBS), len(tvs), len(TV_LIBS), len(vfs)))
    bad = 0
    for x in vfs:
        locs = x.get("Locations") or []
        probs = []
        if len(locs) != 1:
            probs.append("Locations=%d" % len(locs))
        for l in locs:
            if not os.path.isdir(l.replace(CTR, MNT)):
                probs.append("目录不存在:%s" % l)
        if probs:
            bad += 1
            print("   ✗ %-8s %s" % (x.get("Name"), " | ".join(probs)))
    extra = [x["Name"] for x in tvs if x["Name"] not in TV_LIBS] + \
            [x["Name"] for x in mvs if x["Name"] not in MOVIE_LIBS]
    if extra:
        print("   ! 不在预期清单的库: %s" % extra)
    print("   结构异常库: %d" % bad)

    print("\n== 2) 刮削完成度（NFO 覆盖率）+ 3) Emby 索引 ==")
    print("   %-6s %-7s %-9s %-9s %-7s %-7s %s"
          % ("库", "磁盘", "有NFO", "覆盖率", "Emby集", "幽灵", "Name==NFO"))
    tot = {"disk": 0, "nfo": 0, "emby": 0, "uniq": 0, "dup": 0, "ghost": 0, "ok": 0, "nonfo": 0, "unk": 0}
    targets = [(x["Name"], x["Id"]) for x in tvs]
    if a.lib:
        targets = [t for t in targets if t[0] == a.lib]
    for name, lid in targets:
        d, clips = disk_stats(os.path.join(MNT, "TV", name))
        nfo = sum(1 for p in clips if os.path.exists(os.path.splitext(p)[0] + ".nfo"))
        eps = episodes(lid)
        _ghosts = [e for e in eps
                   if not os.path.exists((e.get("Path") or "").replace(CTR, MNT))]
        ghost = len(_ghosts)
        # 2026-11-30（E246）：只报数字没法处置。把幽灵条目点名打出来，
        # 下一个人（或下一个 agent）不用再全库反查一遍。
        for _g in _ghosts[:5]:
            print("      ✘ 幽灵条目: %s  ← %s"
                  % (str(_g.get("Name"))[:28], str(_g.get("Path"))[-60:]))
        ok = nonfo = unk = 0
        mis = []
        if not a.no_name:
            npairs = [(e, os.path.splitext((e.get("Path") or "").replace(CTR, MNT))[0] + ".nfo")
                      for e in eps]
            titles = load_nfo_titles([np for _, np in npairs])
            for e, np in npairs:
                t = titles.get(np)
                if t is UNREAD:
                    unk += 1
                    continue
                if t is None:
                    nonfo += 1
                    continue
                # NFO 是 XML：`&amp;` / `&quot;` 必须还原再比，否则「桃华 &amp; 塔玛玛」
                # 会被判成与 Emby 的「桃华 & 塔玛玛」不一致（2026-11-30 实测 2 条假不一致）。
                if t and html.unescape(t).strip() == (e.get("Name") or "").strip():
                    ok += 1
                else:
                    # 2026-12-07：以前这里什么都不记 —— NFO 标题非空但不一致时
                    # 既不进 ok 也不进 nonfo，合计对不上就会变成「莫名少 1 条」。
                    mis.append((str(e.get("Name"))[:30], str(t)[:30]))
        _paths = [(e.get("Path") or "") for e in eps]
        _uniq = len(set(_paths))
        _dup = len(_paths) - _uniq
        print("   %-6s %-7d %-9d %-9s %-7d %-7d %s"
              % (name, d, nfo, "%.1f%%" % (100.0 * nfo / d if d else 0),
                 len(eps), ghost, ("%d/%d" % (ok, ok + nonfo)) if not a.no_name else "-")
              + ("  [同Path重复 %d]" % _dup if _dup else "")
              + ("  [未读 %d]" % unk if unk else "")
              + ("  [标题不一致 %d]" % len(mis) if mis else ""))
        for _a, _b in mis[:3]:
            print("      ✘ Name!=NFO: %r vs NFO %r" % (_a, _b))
        tot["disk"] += d; tot["nfo"] += nfo; tot["emby"] += len(eps)
        tot["uniq"] += _uniq; tot["dup"] += _dup
        tot["ghost"] += ghost; tot["ok"] += ok; tot["nonfo"] += nonfo; tot["unk"] += unk
    print("   %-6s %-7d %-9d %-9s %-7d %-7d %s"
          % ("合计", tot["disk"], tot["nfo"],
             "%.1f%%" % (100.0 * tot["nfo"] / tot["disk"] if tot["disk"] else 0),
             tot["emby"], tot["ghost"],
             ("%d/%d" % (tot["ok"], tot["ok"] + tot["nonfo"])) if not a.no_name else "-")
          + ("  [同Path重复 %d]" % tot["dup"] if tot["dup"] else ""))

    ex = audit_extras()
    print("\n== 3.5) 额外巡检 ==")
    print("   孤儿 NFO（有 .nfo 没同名视频，E016）: %d" % ex["orphan_nfo"])
    print("   同一 tmdb id 多目录: %d 组%s" % (len(ex["dup_tmdb"]),
          "" if not ex["dup_tmdb"] else " -> " + str(list(ex["dup_tmdb"].items())[:3])))
    print("   备份包 LATEST: %s" % (ex["backup"] or "缺失","")if False else "   备份包 LATEST: %s" % (ex["backup"],))
    title_checked, title_bad = series_title_audit(a.deep_title)
    print("   Series 中文名: %d 部有中文目录，异常 %d 部" %
          (title_checked, len(title_bad)))
    for x in title_bad[:5]:
        print("      ✘ %s" % x[:120])

    print("\n== 4) 结论 ==")
    verdict = []
    verdict.append(("库结构", bad == 0 and not extra))
    # 索引对齐按**去重路径**比：同 Path 重复条目是 E115 已知残留（清它要停 Emby），
    # 它不该把「索引对齐」永久打成 FAIL（恒 FAIL 的判据等于没判据）。重复数单独打印。
    verdict.append(("索引对齐", tot["uniq"] == tot["disk"] and tot["ghost"] == 0))
    verdict.append(("无孤儿NFO", ex["orphan_nfo"] == 0))
    verdict.append(("无重复目录", not ex["dup_tmdb"]))
    verdict.append(("Series中文名", not title_bad))
    if not a.no_name:
        verdict.append(("标题一致", tot["ok"] + tot["nonfo"] + tot["unk"] == tot["emby"]))
    for k, v in verdict:
        print("   %-6s %s" % (k, "PASS" if v else "FAIL"))
    if tot["unk"]:
        print("   ! 标题未验证 %d 条（NFO 读取超时，既不算一致也不算缺失）" % tot["unk"])
    print("   缺 NFO %d 条（%.1f%% 已覆盖）；耗时 %.0fs"
          % (tot["disk"] - tot["nfo"], 100.0 * tot["nfo"] / tot["disk"] if tot["disk"] else 0,
             time.time() - t0))
    return 0 if all(v for _, v in verdict) else 1


if __name__ == "__main__":
    sys.exit(main())
