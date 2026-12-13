#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""sidecar_selfcheck.py —— 「视频在，同名 .nfo 不可读」的复核与即时自愈（E504 / M51）

## 事故

2026-12-11 22:30:04，并存版本 `糖衣 S01E16 - 第 16 集 - 2160p HQ.nfo` 被一次
**经挂载的删除**清掉（teldrive 日志：`DELETE /api/v1/files/d20dc0d7`，
`user_agent=rclone/v1.75.4`；同一窗口只有这一条 DELETE）。直到 23:35
`naming_health` 才报「缺 NFO 1 条」——1.5 小时的盲区。

M51 当初的假设「旧 .nfo 与新 .nfo 共享 TG message，删旧消息连带删新字节」
已被证伪：`file_parts` 的 `(channel_id, message_id)` 在 199,093 条上是 1:1
（65,184 个文件，没有任何 message 被两个 file_id 共用）。所以不是消息级联，
而是某条走挂载的删除路径直接 unlink 了那条侧车。

## 判据（为什么不逐个 stat 挂载）

首版按挂载逐个 `os.stat`：未命中 dir-cache 的路径每次触发一次 teldrive 目录
列举（实测单次十几秒），48h 窗口十几分钟跑不完，等于给 teldrive 上压力。
现在**存在性只查 teldrive 库**（一次 SQL 取全部 active `.nfo` 名字，零挂载 IO），
只有真要重建时才碰挂载（几百字节）。20 万集时同样只取增量。

## 用法

    python3 sidecar_selfcheck.py                # 只报（默认近 48h）
    python3 sidecar_selfcheck.py --apply        # 缺了就按标准写法重建
    python3 sidecar_selfcheck.py --hours 6 --limit 100

`audit_group(rel)`：drop_old 删完旧片后**立刻**对同集其它版本做同一检查
（M51 规则②：删旧片的侧车后，同集其它版本的同名侧车必须仍可读）。
"""
import argparse
import fcntl
import json
import os
import re
import sqlite3
import subprocess
import sys
import time

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
DB = os.path.join(HERE, "tg.db")
MNT = "/opt/embytg/mnt/embytg"
LOCK = os.path.join(HERE, "state", "sidecar_selfcheck.lock")
SE = re.compile(r"[Ss](\d{1,2})[Ee](\d{1,4})")
TMDB = re.compile(r"\{tmdb=(\d+)\}")
VIDEO_EXT = (".mp4", ".mkv", ".m4v", ".avi", ".ts")
DEFAULT_HOURS = float(os.getenv("SIDECAR_CHECK_HOURS", "48"))


def _full(rel):
    return os.path.join(MNT, rel.lstrip("/"))


def _psql(sql):
    r = subprocess.run(["docker", "exec", "teldrive-postgres", "psql", "-U", "teldrive",
                        "-d", "teldrive", "-t", "-A", "-F", "|", "-c", sql],
                       capture_output=True, text=True, timeout=180)
    return [l for l in (r.stdout or "").splitlines() if l.strip()]


def sidecar_index():
    """teldrive 里全部 active `.nfo` 的文件名 → {name: size}。一次查询，零挂载 IO。"""
    out = {}
    for line in _psql("select name, coalesce(size,0) from files "
                      "where status='active' and deleted_at is null and kind='file' "
                      "and name like '%.nfo'"):
        nm, _, sz = line.rpartition("|")
        out[nm] = int(sz or 0)
    return out


def nfo_ok(rel, index=None):
    """同名 .nfo 是否可读。index 给了就查库（零 IO），没给就 stat 挂载。"""
    nm = os.path.basename(os.path.splitext(rel)[0]) + ".nfo"
    if index is not None:
        if nm not in index:
            return False, "missing"
        if index[nm] <= 0:
            return False, "empty"
        return True, "ok"
    p = os.path.splitext(_full(rel))[0] + ".nfo"
    try:
        st = os.stat(p)
    except OSError:
        return False, "missing"
    if st.st_size <= 0:
        return False, "empty"
    try:
        with open(p, "rb") as f:
            f.read(1)
    except OSError:
        return False, "unreadable"
    return True, "ok"


def series_ep(rel):
    m = SE.search(os.path.basename(rel))
    return (int(m.group(1)), int(m.group(2))) if m else None


def tmdb_of(rel):
    m = TMDB.search(rel)
    return int(m.group(1)) if m else 0


QUAL_TOK = re.compile(r"\b(?:2160p|1080p|720p|480p|SD|4K|UHD|HQ|HDR|DV|WEB|WEB-DL|BluRay)\b", re.I)
YEAR_RE = re.compile(r"[（(](\d{4})[）)]")


def _is_tag(p):
    """整段只由画质/版本 token 组成（`1080p`、`2160p HQ`）→ 不是标题。"""
    return not QUAL_TOK.sub("", p).strip(" -")


def title_year(rel):
    """文件名 → (片名, 年份)。**只是兜底**：有 tmdb 时必须走 nfo_gen.fetch_movie。

    2026-12-13（M84）：最小 NFO 原来把整个文件名当片名写进去，于是
    `什么意思夫妇 (2026) {tmdb=1563608} - 1080p.nfo` 里
    `<title>什么意思夫妇 (2026) {tmdb=1563608} - 1080p</title>`、`<year></year>`。
    文件名里的 `{tmdb=}`/画质/版本标签是**入库标记**，不是片名；写 NFO 前必须剥掉。
    剧集名（`剧 S01E05 - 标题 - 1080p`）取 SE 之后的第一段，没有标题段才退回剧名。
    """
    base = os.path.basename(os.path.splitext(rel)[0])
    name = TMDB.sub("", base).strip()
    year = ""
    y = YEAR_RE.search(name)
    if y:
        year = y.group(1)
    se = SE.search(name)
    rest = name[se.end():] if se else name
    parts = [p.strip() for p in rest.split(" - ") if p.strip()]
    parts = [p for p in parts if not _is_tag(p)]
    title = parts[0] if parts else ""
    if not title:
        head = name[:se.start()] if se else name
        title = YEAR_RE.sub("", head).strip(" -")
    title = YEAR_RE.sub("", title).strip(" -")
    return title, year


def repair(rel):
    """缺 .nfo 就地重建。返回写入路径或 None。唯一写入器，不自己拼 XML。"""
    ext = os.path.splitext(rel)[1].lower()
    if ext not in VIDEO_EXT:
        return None
    se = series_ep(rel)
    tid = tmdb_of(rel)
    if se and tid:
        import nfo_std
        s, e = se
        # 2026-12-13（cron 巡检）：**拿不到真标题就不写占位**。
        # 以前无条件传 fallback_title="第 N 集"：一次 TMDB 15s 超时就把这一集永久写成
        # 「第 5 集」，而同目录 1080p 版是「岩玄大师」——库里同一个 (S,E) 两版标题不一致，
        # post_ingest 抽样必判 FAIL，且没人再回头修（=静默坏数据）。
        # 现在：重试一次；仍无真标题 → 返回 None，由 main() 记 unfixable + P1 告警，
        # 下一轮扫描继续重试（NFO 缺失是可重试状态，写错标题是不可重试的污染）。
        info = nfo_std.episode_info(tid, s, e)
        if not info.get("title"):
            time.sleep(2)
            info = nfo_std.episode_info(tid, s, e)
        if not info.get("title"):
            return None
        return nfo_std.write_episode_nfo_info(_full(rel), s, e, info)
    import nfo_gen
    if tid:                                   # 电影：有 tmdb 就有真元数据，别写文件名
        try:
            _it, res = nfo_gen.fetch_movie({"kind": "movie", "id": int(tid),
                                            "media": _full(rel)})
            if (res or {}).get("nfo"):
                return res["nfo"]
        except Exception as e:                                  # noqa: BLE001
            print("  NFO: fetch_movie 失败 %s → 落最小 NFO" % str(e)[:70], flush=True)
    title, year = title_year(rel)
    return nfo_gen.write_minimal_nfo(_full(rel), title=title, year=year)


def audit_group(rel, apply=True):
    """同目录同 (S,E) 的**其它版本**：同名 .nfo 必须仍可读。缺失即重建。

    drop_old 删完旧片后调用（M51 规则②）。返回
    {"checked":n,"missing":[...],"repaired":[...],"unfixable":[...]}。
    """
    out = {"checked": 0, "missing": [], "repaired": [], "unfixable": []}
    se = series_ep(rel)
    if not se:
        return out
    d = os.path.dirname(_full(rel))
    try:
        names = os.listdir(d)
    except OSError:
        return out
    for nm in names:
        if not nm.lower().endswith(VIDEO_EXT):
            continue
        if nm == os.path.basename(rel):
            continue                      # 被删的那份不算
        m = SE.search(nm)
        if not m or (int(m.group(1)), int(m.group(2))) != se:
            continue
        sib = rel.replace(os.path.basename(rel), nm)
        out["checked"] += 1
        ok, why = nfo_ok(sib)             # 同目录只读一个文件，走挂载
        if ok:
            continue
        out["missing"].append({"rel": sib, "reason": why})
        if not apply:
            continue
        p = repair(sib)
        if p and nfo_ok(sib)[0]:
            out["repaired"].append(sib)
        else:
            out["unfixable"].append(sib)
    return out


def recent(hours=DEFAULT_HOURS):
    con = sqlite3.connect("file:%s?mode=ro" % DB, uri=True, timeout=20)
    try:
        cut = int(time.time() - hours * 3600)
        rows = con.execute(
            "select rel from resource_state where landed_at >= ? "
            "and (rel like 'TV/%' or rel like 'Movies/%')", (cut,)).fetchall()
    finally:
        con.close()
    return [r[0] for r in rows]


def take_lock(path=LOCK):
    """单实例锁（E506）：手工探针 × timer 并发会同时压挂载/库，还会互相把 NFO 写两遍。

    拿不到返回 None（调用方打印一行跳过并 rc=0）。锁不快照、不重试 ——
    自检本身 0.2s，真撞上说明另一个实例正在干活，本轮让路即可。
    """
    try:
        os.makedirs(os.path.dirname(path), exist_ok=True)
        fd = os.open(path, os.O_CREAT | os.O_RDWR, 0o644)
    except OSError:
        return None
    try:
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except OSError:
        os.close(fd)
        return None
    try:
        os.ftruncate(fd, 0)
        os.write(fd, ("%d\n" % os.getpid()).encode())
    except OSError:
        pass
    return fd


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--apply", action="store_true")
    ap.add_argument("--hours", type=float, default=DEFAULT_HOURS)
    ap.add_argument("--limit", type=int, default=0)
    a = ap.parse_args()

    lock = take_lock()
    if lock is None:
        print("%s skipped=another_instance_running" % time.strftime("%F %T"), flush=True)
        return 0

    rels = [r for r in recent(a.hours)
            if os.path.splitext(r)[1].lower() in VIDEO_EXT]
    if a.limit:
        rels = rels[:a.limit]
    idx = sidecar_index()
    miss = [r for r in rels if not nfo_ok(r, index=idx)[0]]
    fixed, bad = [], []
    for rel in miss:
        if not a.apply:
            continue
        p = repair(rel)
        if p and nfo_ok(rel)[0]:
            fixed.append(rel)
        else:
            bad.append(rel)
    print("%s scanned=%d missing=%d repaired=%d unfixable=%d"
          % (time.strftime("%F %T"), len(rels), len(miss), len(fixed), len(bad)), flush=True)
    for m in miss[:10]:
        print("  ✗ %s（%s）" % (m, nfo_ok(m, index=idx)[1]), flush=True)
    if bad:
        try:
            import alert
            alert.alert("P1", "sidecar_missing",
                        "sidecar_selfcheck：%d 条视频缺 NFO 且重建失败（例：%s）"
                        % (len(bad), bad[0]))
        except Exception:                                    # noqa: BLE001
            pass
    return 1 if bad else 0


if __name__ == "__main__":
    sys.exit(main())
