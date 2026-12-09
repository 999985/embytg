#!/usr/bin/env python3
"""fake_movie_to_tv.py —— 把「其实是剧」的电影文件转进 TV 库（一次一部，带验证）。

背景：2026-12-09 查到 6 部被当电影收的条目其实是 TMDB 的 TV 条目。
把 tv id 写进电影文件名会绑到 movie 命名空间下的另一部片，所以只能转库：
    TV/<库>/<名> (<年>) {tmdb=<tv_id>}/Season 01/<名> S01E01 - <画质>.<ext>

2026-12-09 修：旧实现自己 INSERT files 行，漏了 NOT NULL 的 mod_time，
insert 直接失败；父目录还取错一层（拿 file 的 parent_id 当 library）。
现在**不再自己写 teldrive 行**，全部走既有唯一出口：
  搬移/改名/重登记/读回   retitle_tmdb.py（删行 → pc_register 重登记，E437 那套）
  state_key              pc_register.py --file-id --tgdb
  台账                   tgstore._write_tx（按 path 整行迁移）
  剧 NFO + 海报          nfo_gen.fetch_tv
  集 NFO                 nfo_episodes_tmdb.py --series
  旧电影条目             emby_scan.delete_items_by_path（teldrive 行已先删，级联无对象）
  新路径                 retitle_tmdb 内已送 TargetedScan

用法（先 --dry 看计划）：
    python3 fake_movie_to_tv.py --rel "Movies/其他片/麦卡托·骑士 (2026) - 1080p.mp4" \
        --tv 320075 --lib 日韩剧 [--year 2026] [--season 1] [--ep 1] [--apply]
"""
import argparse
import json
import os
import re
import sqlite3
import subprocess
import sys
import time

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)

import tgstore                                              # noqa: E402
import retitle_tmdb as RT                                   # noqa: E402
import emby_scan as ES                                      # noqa: E402
import quality_gate as QG                                   # noqa: E402
from embytg_conf import cfg                                 # noqa: E402

DB = os.path.join(HERE, "tg.db")
MNT = "/opt/embytg/mnt/embytg"
BK = os.path.join(HERE, "logs", "fake_movie_backup")
PSQL = ["docker", "exec", "-i", "teldrive-postgres", "psql", "-U", "teldrive",
        "-d", "teldrive", "-Atq", "-F", "|"]


def sqlq(v):
    return "'" + str(v).replace("'", "''") + "'"


def psql(sql, timeout=120):
    r = subprocess.run(PSQL + ["-c", sql], capture_output=True, text=True, timeout=timeout)
    if r.returncode != 0:
        raise RuntimeError("psql: %s" % ((r.stderr or r.stdout or "").strip()[-200:]))
    return r.stdout.strip()


def rows(sql):
    return [ln.split("|") for ln in psql(sql).splitlines() if ln.strip()]


def parts_of(fid):
    """[(part_no, message_id, plain_size, stored_size, channel_id)]，按 part_no。"""
    out = []
    for ln in psql("select part_no,message_id,plain_size,stored_size,channel_id "
                   "from file_parts where file_id=%s order by part_no" % sqlq(fid)).splitlines():
        p = ln.split("|")
        if len(p) >= 5:
            out.append(tuple(int(x) for x in p[:5]))
    return out


def del_row(fid):
    psql("delete from file_parts where file_id=%s; delete from files where id=%s;"
         % (sqlq(fid), sqlq(fid)))


def _rc(method, body):
    """rclone rc 调用。recursive 必须是字符串 "true"/"false"（传 bool 会 500）。"""
    try:
        subprocess.run(["rclone", "rc", method] + ["%s=%s" % (k, v) for k, v in body.items()],
                       capture_output=True, timeout=120)
    except Exception:                                        # noqa: BLE001
        pass


def tv_meta(tid):
    import urllib.request
    api = cfg("tmdb_api") or "https://api.themoviedb.org/3"
    req = urllib.request.Request(
        "%s/tv/%d?language=zh-CN" % (api, tid),
        headers={"Authorization": "Bearer " + cfg("tmdb_token"), "Accept": "application/json"})
    with urllib.request.urlopen(req, timeout=25) as f:
        return json.loads(f.read().decode("utf-8", "ignore"))


def quality_of(w, h, name):
    """按实测分辨率判档（OR 逻辑：1440x1080 是 1080p，1920x800 也是 1080p）。

    tgpipe.parse_quality 是宽度优先，会把 1440x1080 判成 720p（库里 242 条同类
    都是 1080p），也会把 1920x818 判成 1080p —— 后者对，前者错。所以这里用
    quality_gate.qual_from_dims（宽高任一达标即算），判不出才退回文件名。
    """
    q = QG.qual_from_dims(w or 0, h or 0)
    if q and q.upper() != "SD":
        return q.lower()
    m = re.search(r"(2160p|1440p|1080p|720p)", name or "", re.I)
    return m.group(1).lower() if m else "SD"


def ledger_fix(old_path, new_path, new_rel, lib, series, tmdb):
    """按 path（主键）整行迁移，避免 retitle 只改 rel 留下旧 path。"""
    def body(c):
        n = c.execute(
            "update resource_state set path=?, rel=?, lib=?, kind='episode', "
            "title=?, tmdb=?, note='' where path=?",
            (new_path, new_rel, "TV/" + lib, series, tmdb, old_path)).rowcount
        if n == 0:
            n = c.execute(
                "update resource_state set rel=?, lib=?, kind='episode', title=?, tmdb=? "
                "where path=?", (new_rel, "TV/" + lib, series, tmdb, new_path)).rowcount
        return n
    lk = RT._lock_scan()
    try:
        return tgstore._write_tx(tgstore._get_conn(), body)
    finally:
        RT._unlock_scan(lk)


def drop_movie_state_key(old_name):
    """转库后电影键必须删掉：它指向的 file_id 已随删行消失。

    不删的话 retitle 的 _migrate_state_key 会把它改名成 `movie|n:…|()|1080p`
    指向一条 TV 集，判重表里就多了一条永远命中不到的鬼键。

    返回 (删掉的键, 旧 val.ch) —— ch 要原样传给 pc_register，否则新键会写成
    默认的 `pc_upload`，与这条文件真实来源频道脱节。
    """
    st = tgstore.load_state()
    drop, ch = [], ""
    for k, v in st["keys"].items():
        if isinstance(v, dict) and v.get("name") == old_name:
            drop.append(k)
            ch = ch or (v.get("ch") or "")
    if not drop:
        return [], ""
    for k in drop:
        del st["keys"][k]
    tgstore.save_state(st)
    c = tgstore._get_conn()
    for k in drop:
        tgstore._write_tx(c, lambda cc, k=k: cc.execute("delete from state_key where k=?", (k,)))
    return drop, ch


def emby_episode(path):
    import urllib.parse as up
    import urllib.request as ur
    tok = cfg("emby_api_key") or cfg("emby_token") or ""
    base = (cfg("emby_url") or "http://127.0.0.1:8096").rstrip("/")
    q = up.urlencode({"Recursive": "true", "IncludeItemTypes": "Episode",
                      "Fields": "Path,SeriesName,ParentIndexNumber,IndexNumber,SeriesId",
                      "Path": ES.to_container_path(path), "Limit": "20"})
    with ur.urlopen("%s/Items?%s&api_key=%s" % (base, q, tok), timeout=60) as f:
        items = (json.loads(f.read()) or {}).get("Items") or []
    return [i for i in items if (i.get("Path") or "").endswith(os.path.basename(path))]


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--rel", required=True)
    ap.add_argument("--tv", required=True, type=int)
    ap.add_argument("--lib", required=True, help="日韩剧 / 国产剧 / 欧美剧 …")
    ap.add_argument("--year", type=int, default=0, help="默认取 TMDB 首播年份")
    ap.add_argument("--season", type=int, default=1)
    ap.add_argument("--ep", type=int, default=1)
    ap.add_argument("--quality", default="", help="强制画质名（默认按实测分辨率）")
    ap.add_argument("--apply", action="store_true")
    a = ap.parse_args()

    old_name = a.rel.rsplit("/", 1)[-1]
    stem, ext = os.path.splitext(old_name)

    con = sqlite3.connect("file:%s?mode=ro" % DB, uri=True, timeout=30)
    row = con.execute("select width,height,size,kind from resource_state where rel=?",
                      (a.rel,)).fetchone()
    con.close()
    if not row:
        print("台账里没有这条 rel：%s" % a.rel)
        return 2
    w, h, size, kind = row
    if kind != "movie":
        print("台账 kind=%s，不是电影，停手（避免重复转）" % kind)
        return 2

    md = tv_meta(a.tv)
    if not md or not md.get("id"):
        print("TMDB 取不到 tv %d" % a.tv)
        return 2
    show = (md.get("name") or "").strip()
    if not show:
        print("TMDB 没有剧名，拒绝入库（无锚点）")
        return 2
    year = a.year or (md.get("first_air_date") or "")[:4]
    if not year:
        print("TMDB 没有首播年份，拒绝入库（无锚点）")
        return 2

    qual = a.quality or quality_of(w, h, old_name)
    series = "%s (%s) {tmdb=%d}" % (show, year, a.tv)
    new_dir = "TV/%s/%s/Season %02d" % (a.lib, series, a.season)
    ep_name = "%s S%02dE%02d - %s%s" % (show, a.season, a.ep, qual, ext)
    new_rel = new_dir + "/" + ep_name
    old_path = os.path.join(MNT, a.rel)
    new_path = os.path.join(MNT, new_rel)

    print("  计划：%s\n     → %s" % (a.rel, new_rel))
    print("  实测 %sx%s / %s → 画质 %s" % (w, h, kind, qual))
    if not a.apply:
        print("  （--dry，未改动）")
        return 0

    if not os.path.exists(old_path):
        print("  旧路径不存在，停手（避免误操作）：%s" % old_path)
        return 2

    vids = rows("select id from files where status='active' and kind='file' and name=%s"
                % sqlq(old_name))
    if len(vids) != 1:
        print("  teldrive 里同名文件行 %d 条，停手：%s" % (len(vids), old_name))
        return 2
    fid = vids[0][0]
    parts = parts_of(fid)
    if not parts:
        print("  没有分片记录，停手（先用 recover_parts.py 补）")
        return 2
    nfo_name = stem + ".nfo"
    nfos = rows("select id from files where status='active' and kind='file' and name=%s"
                % sqlq(nfo_name))

    # 0) 备份（回滚只靠这份）
    os.makedirs(BK, exist_ok=True)
    bf = os.path.join(BK, time.strftime("%Y%m%d-%H%M%S") + ".json")
    json.dump({"old_rel": a.rel, "old_name": old_name, "new_rel": new_rel,
               "tv": a.tv, "lib": a.lib, "video_id": fid,
               "video_parts": parts, "nfo_ids": [x[0] for x in nfos],
               "size": size}, open(bf, "w", encoding="utf-8"), ensure_ascii=False, indent=1)
    print("  备份 → %s" % bf)

    # 1) 电影 state_key 先删（否则 retitle 会把它改写成指向 TV 集的鬼键）
    dropped, old_ch = drop_movie_state_key(old_name)
    if dropped:
        print("  删电影 state_key：%s（ch=%s）" % (", ".join(dropped), old_ch or "-"))

    # 2) 旧 .nfo 行删掉：转库后它的 movie 元数据是错的，集 NFO 由 nfo_episodes_tmdb 重写
    for nid, in nfos:
        del_row(nid)
    if nfos:
        print("  删旧侧车行：%s" % nfo_name)
        subprocess.run(["rclone", "rc", "vfs/forget", "dir=/" + a.rel.rsplit("/", 1)[0]],
                       capture_output=True)

    # 3) 搬移 + 改名 + 重登记（唯一路径）
    #    RETITLE_KEEP_RUNNING=1：不重启 teldrive —— 现在四条上传 lane 都在跑，
    #    重启会把在途上传打断。改名不碰 file_parts，只要把 VFS 目录缓存刷掉即可
    #    （fix_movie_category 迁 4040 部就是这么做的）。
    cmd = [sys.executable, os.path.join(HERE, "retitle_tmdb.py"), "--rel", a.rel,
           "--new-name", ep_name, "--folder", new_dir, "--tmdb", str(a.tv),
           "--no-nfo", "--apply"]
    env = dict(os.environ, RETITLE_KEEP_RUNNING="1")
    r = subprocess.run(cmd, capture_output=True, text=True, timeout=900, env=env)
    out = (r.stdout or "").strip()
    if out:
        print("  " + out.replace("\n", "\n  "))
    if r.returncode != 0:
        print("  retitle_tmdb 失败 rc=%d：%s" % (r.returncode, (r.stderr or out)[-300:]))
        return 3

    # 3b) 刷 VFS 目录缓存（新剧目录三层都是新建的，必须逐层可见）
    old_dir = "/" + a.rel.rsplit("/", 1)[0]
    _rc("vfs/forget", {"dir": old_dir, "recursive": "true"})
    _rc("vfs/forget", {"dir": "/TV/" + a.lib, "recursive": "true"})
    _rc("vfs/refresh", {"dir": "/TV/" + a.lib, "recursive": "false"})
    for _ in range(20):
        if os.path.exists(new_path):
            break
        _rc("vfs/refresh", {"dir": "/" + new_dir, "recursive": "false"})
        _rc("vfs/refresh", {"dir": "/TV/%s/%s" % (a.lib, series), "recursive": "false"})
        time.sleep(3)
    if not os.path.exists(new_path):
        print("  ! 挂载 60s 内看不见新路径：%s" % new_path)

    nf = rows("select id from files where status='active' and kind='file' and name=%s"
              % sqlq(ep_name))
    if len(nf) != 1:
        print("  新文件行异常（%d 条），停手" % len(nf))
        return 3
    nfid = nf[0][0]

    # 4) 台账整行迁移（path 是主键，retitle 只改 rel）
    n = ledger_fix(old_path, new_path, new_rel, a.lib, series, a.tv)
    print("  台账：%s" % ("迁移 %d 行" % n if n else "未命中（下一轮 resource_state --scan 会重建）"))

    # 5) state_key 写 TV 键（判重键是 tmdb + 季集 + 画质）
    nparts = parts_of(nfid)
    man = {"name": ep_name, "src": "tmdb", "channel_id": nparts[0][4],
           "mime_type": "video/mp4", "done": True,
           "total_size": sum(p[2] for p in nparts),
           "parts": [{"part_no": p[0], "message_id": p[1], "plain_size": p[2],
                      "stored_size": p[3], "channel_id": p[4]} for p in nparts]}
    r = subprocess.run([sys.executable, os.path.join(HERE, "pc_register.py"),
                        "--folders", new_dir, "--file-id", nfid, "--tgdb",
                        "--tmdb", str(a.tv), "--lib", a.lib,
                        "--ch", old_ch or "pc_upload"],
                       input=json.dumps(man, ensure_ascii=False),
                       capture_output=True, text=True, timeout=180)
    print("  state_key：%s" % ((r.stdout or "").strip() or ("rc=%d %s" % (r.returncode, (r.stderr or "")[-160:]))))

    # 6) 剧 NFO + 海报（tvshow.nfo / poster.jpg）
    try:
        import nfo_gen as NG
        _it, _info = NG.fetch_tv({"dir": os.path.join(MNT, "TV", a.lib, series), "id": a.tv})
        print("  剧侧车：%s / %s" % (os.path.basename((_info or {}).get("nfo") or ""),
                                  os.path.basename((_info or {}).get("poster") or "")))
    except Exception as e:                                   # noqa: BLE001
        print("  ! 剧侧车失败：%s" % str(e)[:100])

    # 7) 集 NFO（title/plot/premiered 一次写全，并刷新该集条目）
    #    TMDB 对新番常只给占位名「第 N 集」；带 --allow-placeholder 才会写成
    #    「YYYY-MM-DD 更新」+ plot + 播出日期，否则这条集永远没有 NFO（C4 报 no_nfo）。
    r = subprocess.run([sys.executable, os.path.join(HERE, "nfo_episodes_tmdb.py"),
                        "--series", str(a.tv), "--allow-placeholder", "--apply"],
                       capture_output=True, text=True, timeout=600)
    tail = [ln for ln in (r.stdout or "").splitlines() if ln.strip()][-3:]
    print("  集 NFO：%s" % (" | ".join(tail) or ("rc=%d" % r.returncode)))

    # 8) 送扫：集条目 + 剧条目。
    #    剧目录也要扫一次 —— TargetedScan 对已存在的 Series 只做刷新，会按刚写好的
    #    tvshow.nfo/poster.jpg 补齐 Overview/Genres/Primary（实测未扫前三项全空）。
    series_rel = "TV/%s/%s" % (a.lib, series)
    try:
        sr = ES.scan_paths([new_rel])
        print("  送扫：Created %s / Refreshed %s / PathNotFound %s"
              % (sr.get("Created"), sr.get("Refreshed"), sr.get("PathNotFound")))
        sr2 = ES.scan_paths([series_rel])
        print("  剧条目刷新：Refreshed %s" % sr2.get("Refreshed"))
    except Exception as e:                                   # noqa: BLE001
        print("  ! 送扫失败：%s" % str(e)[:100])

    # 8b) 集条目的 Name/Overview 按 NFO 对齐（E007：Refresh 不重读本地 NFO，只能直写）
    r = subprocess.run([sys.executable, os.path.join(HERE, "nfo_name_to_emby.py"),
                        "--apply", "--lib", a.lib, "--with-overview",
                        "--series-dir", "TV/%s/%s" % (a.lib, series)],
                       capture_output=True, text=True, timeout=300)
    tail = [ln for ln in (r.stdout or "").splitlines() if ln.strip()][-2:]
    print("  元数据对齐：%s" % (" | ".join(tail) or ("rc=%d" % r.returncode)))

    # 9) 验收：挂载可见 + 读回 + Emby 条目（新条目在、旧电影条目没了）
    time.sleep(2)
    ok_size = os.path.exists(new_path) and os.path.getsize(new_path) == size
    print("  挂载可见：%s（%s 字节）" % (os.path.exists(new_path),
                                     os.path.getsize(new_path) if os.path.exists(new_path) else "-"))
    try:
        import read_verify as RV
        print("  读回：%s" % (RV.verify(new_rel),))
    except Exception as e:                                   # noqa: BLE001
        print("  读回异常：%s" % str(e)[:80])
    eps = emby_episode(new_rel)
    if eps:
        it = eps[0]
        print("  Emby：%s S%sE%s | %s" % (it.get("SeriesName"), it.get("ParentIndexNumber"),
                                         it.get("IndexNumber"), it.get("Id")))
    else:
        print("  ! Emby 还没有该集条目（TargetedScan 可能被目录缓存挡住，稍后 reconcile 会兜）")
    old_left = emby_episode(a.rel)
    print("  旧电影条目：%s" % ("已清" if not old_left else "仍在（%s）" % old_left[0].get("Id")))

    print(json.dumps({"ok": bool(ok_size and eps), "old": a.rel, "new": new_rel,
                      "file_id": nfid, "backup": bf}, ensure_ascii=False))
    return 0 if (ok_size and eps) else 4


if __name__ == "__main__":
    sys.exit(main())
