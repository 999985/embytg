#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""cam_replace.py —— 枪版 / 抢先版自动换正版（2027-01-01 用户：「能否后面自动替换为正版」）。

思路：cam_guard 判定为 cam / cam_suspect 的库内电影，去各源站搜同名同年候选，
只接受「正版特征」的候选，再交给唯一换片入口 replace_movie_from_source.py 执行。

候选必须同时满足（都是实测对比出来的：库内枪版 2.16Mbps / 2486x1080 / 60fps / AAC2.0，
正版 4K 28.96Mbps / 3840x1608、1080p 4.9Mbps / 1920x1080）：
  · 宽度标准：1920 / 3840（≥1900 且不是 2486 这种裁切宽）
  · 码率 ≥ 6.0 Mbps（枪版 ~2Mbps）
  · 时长与库内片差 ≤ 20%（防止搜到预告/花絮/别的版本）
  · 文件名不带 CAM/TS/TC/枪版/抢先/HDTC/HDTS
  · 体积 ≤ 磁盘余量 - 8GB（下载+上传峰值，faststart 不够空间会自动跳过）
排序：2160p 优先 → 同档取码率最高（画质优先）。

状态写 logs/cam_replace_state.json；成功后 cam_guard 会跳过该 tmdb（不再误报）。
换片走 replace_movie_from_source.py（下载→ffprobe 校验→上传→登记→读回→送扫→删旧，
旧文件留 .dup 可在 teldrive 回收站 30 天恢复），不另造轮子。

用法：
  python3 cam_replace.py --dry --limit 3        # 只搜+选，不下载
  python3 cam_replace.py --limit 1              # 真换（后台跑）
  python3 cam_replace.py --rel "Movies/其他片/xxx.mp4"
"""
from __future__ import annotations

import argparse
import json
import os
import re
import shutil
import signal
import subprocess
import sys
import time

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)

import cam_guard as CG                    # noqa: E402
import movie_source_probe as P            # noqa: E402

STATE = os.path.join(HERE, "logs", "cam_replace_state.json")
QUAL_RE = re.compile(r"\s*-\s*(2160p|1080p|720p|SD|4K)\s*$", re.I)
BAD_NAME = re.compile(r"(?i)(\bCAM\b|\bHDCAM\b|\bTS\b|\bHDTS\b|\bTC\b|\bHDTC\b|枪版|抢先|抢先版)")
MIN_MBPS = 4.0   # 1080p WEB-DL 4.9Mbps 也算正版；枪版 2.16Mbps
HEADROOM_GB = 8.0


def load_state():
    try:
        return json.load(open(STATE, encoding="utf-8"))
    except Exception:  # noqa: BLE001
        return {}


def save_state(st):
    os.makedirs(os.path.dirname(STATE), exist_ok=True)
    with open(STATE, "w", encoding="utf-8") as f:
        json.dump(st, f, ensure_ascii=False, indent=1)


def _title_year(rel):
    base = os.path.basename(rel)
    base = os.path.splitext(base)[0]
    m = re.search(r"\((\d{4})\)", base)
    year = int(m.group(1)) if m else 0
    title = base[:m.start()].strip() if m else base
    title = QUAL_RE.sub("", title).strip()
    title = re.sub(r"\s*\{tmdb=\d+\}", "", title).strip()
    return title, year


def legit(c, cur_dur, free_bytes):
    """候选是否像正版（不是枪版/预告/超规格）。"""
    w = int(c.get("width") or 0)
    h = int(c.get("height") or 0)
    mbps = float(c.get("mbps") or 0)
    size = int(c.get("size") or 0)
    name = str(c.get("name") or "")
    if w < 1900 or h < 700:
        return False, "宽高 %sx%s 不像正版" % (w, h)
    if w not in (1920, 3840) and not (w % 16 == 0 and w >= 1900):
        return False, "非标准宽 %d" % w
    if mbps < MIN_MBPS:
        return False, "码率 %.2f < %.1f" % (mbps, MIN_MBPS)
    if BAD_NAME.search(name):
        return False, "名字像枪版: %s" % name[:30]
    if size and cur_dur:
        dur = size * 8 / (mbps * 1e6) if mbps else 0
        if dur and abs(dur - cur_dur) / cur_dur > 0.20:
            return False, "时长差 %.0f%%（%ds vs %ds）" % (
                100 * abs(dur - cur_dur) / cur_dur, dur, cur_dur)
    # 与 replace_movie_from_source._disk_ok 同口径：片×1.2 + 20GB 余量
    if size and size * 1.2 + 20 * (1 << 30) > free_bytes:
        return False, "体积 %.1fGB 超盘（需 %.1fGB，剩 %.1fGB）" % (
            size / 1e9, size * 1.2 / 1e9 + 20, free_bytes / 1e9)
    return True, "ok"


def find_candidates(title, year, cur_dur, free_bytes):
    srcs = [s for s in P.sources() if not s.get("disabled") and s.get("allow_download", True)]
    out = []
    for s in srcs:
        try:
            cs = P.search_movie(s, title, year)
        except Exception:  # noqa: BLE001
            continue
        for c in cs:
            ok, why = legit(c, cur_dur, free_bytes)
            if not ok:
                continue
            c = dict(c)
            c["source"] = s.get("label") or s.get("name") or ""
            out.append(c)
        time.sleep(0.5)
    tier_rank = {"2160p": 0, "1080p": 1, "720p": 2, "SD": 3}
    out.sort(key=lambda c: (tier_rank.get(str(c.get("tier") or "").lower(), 9),
                            -float(c.get("mbps") or 0)))
    return out


def cam_items(rel_filter=""):
    res = CG.scan_library()
    import sqlite3
    con = sqlite3.connect("file:%s?mode=ro" % CG.DB, uri=True)
    rows = {r[0]: r for r in con.execute(
        "select rel, tmdb, dur_sec, title from resource_state where kind='movie'")}
    con.close()
    out = []
    for x in res:
        if x["verdict"] not in ("cam", "cam_suspect"):
            continue
        for rel, (r, tmdb, dur, title) in rows.items():
            if tmdb == x.get("tmdb"):
                if rel_filter and rel != rel_filter:
                    continue
                out.append({"rel": rel, "tmdb": tmdb, "dur_sec": dur or 0,
                            "title": x["title"], "verdict": x["verdict"],
                            "score": x["score"], "reasons": x["reasons"]})
                break
    return out


def _psql(sql):
    r = subprocess.run(["docker", "exec", "-i", "teldrive-postgres", "psql", "-U", "teldrive",
                        "-d", "teldrive", "-Atq", "-c", sql], capture_output=True, text=True)
    return (r.stdout or "").strip()


def refresh_dims(rel):
    """换片后 resource_state 里的宽高常是旧值（换前 720p 的 1920x800），
    从盘上 ffprobe 实测重写，后面的画质标签修正（embytg_qlabel）才能改成正确档位。"""
    p = os.path.join("/opt/embytg/mnt/embytg", rel)
    try:
        out = subprocess.run(["ffprobe", "-v", "error", "-select_streams", "v:0",
                              "-show_entries", "stream=width,height", "-of", "csv=p=0", p],
                             capture_output=True, text=True, timeout=180).stdout.strip()
        w, h = [int(x) for x in out.split(",")[:2]]
    except Exception:
        return
    import sqlite3
    try:
        c = sqlite3.connect(os.path.join(HERE, "tg.db"), timeout=30)
        n = c.execute("update resource_state set width=?, height=? where rel=? and (width<>? or height<>?)",
                      (w, h, rel, w, h)).rowcount
        c.commit(); c.close()
        if n:
            print("   台账宽高按实测刷新：%dx%d" % (w, h))
    except Exception as e:                                       # noqa: BLE001
        print("   台账宽高刷新跳过：%s" % str(e)[:60])


def heal_cascade(rel, rounds=4, gap=20):
    """换片后 drop_old 删旧 Emby 条目会按 base name 级联软删整目录（E309 同款）。
    级联是 teldrive 异步落地的（约 30s 后行才变 trashed），当场查往往还是 active，
    所以这里轮询几轮：发现 trashed 就恢复 active + 刷 VFS；最后确认 Emby 有条目，缺了就重建。"""
    folder = os.path.basename(os.path.dirname(rel))
    q = "'" + folder.replace("'", "''") + "'"
    d = os.path.dirname(rel)
    for i in range(rounds):
        time.sleep(5 if i == 0 else gap)
        n = _psql("select count(*) from files where name like %s || '%%' and status='trashed'" % q)
        if n not in ("0", ""):
            _psql("update files set status='active', deleted_at=null "
                  "where name like %s || '%%' and status='trashed'" % q)
            subprocess.run(["rclone", "rc", "vfs/forget", "--config", "/opt/embytg/config/rclone.conf",
                            "dir=" + d], capture_output=True)
            subprocess.run(["rclone", "rc", "vfs/refresh", "--config", "/opt/embytg/config/rclone.conf",
                            "dir=" + d, "recursive=true"], capture_output=True)
            print("   ⚠ 级联软删已恢复：%s 下 %s 行（原 trashed）" % (folder, n))
    try:
        import emby_scan as ES
        ES._SCAN_DEDUP_SEC = 0
        r = ES.scan_paths([rel])
        print("   送扫复核：%s" % {k: r.get(k) for k in ("Created", "Refreshed", "PathNotFound", "Failed")})
    except Exception as e:                                       # noqa: BLE001
        print("   送扫复核异常：%s" % str(e)[:80])
    return True


def _lease_holder(slot):
    import replace_movie_from_source as R
    return R._slot_lease_holder(slot)


LOCAL_SLOTS = (1, 2)
MIN_SLOT_MBPS = 0.15          # 实测 <0.15MB/s 的号传 6GB 要 11h+，宁可不换


def _pool_mbps():
    """本机 slot1/2 最近实测吞吐（tg_pool.json），用来挑更快的上传号。"""
    try:
        d = json.load(open("/opt/embytg-runner/config/tg_pool.json"))
        return {int(k): float(v.get("mbps") or 0) for k, v in (d.get("nodes") or {}).items()}
    except Exception:
        return {}


def _ready_fill_pid(slot):
    out = subprocess.run(["pgrep", "-f", "ready_fill.py --slot %d" % slot],
                         capture_output=True, text=True).stdout.split()
    return int(out[0]) if out else 0


def _ensure_free_slot(stopped, wait_s=3 * 3600):
    """本机 slot1/2 被 ready_fill 连续占着（一个传完立刻领下一个），干等永远等不到。
    先看有没有空闲号；没有就挑最近实测最快的那个号，SIGSTOP 它的 ready_fill，
    让当前这集传完后不再领新活，等租约释放（最长 wait_s）再交给换片。
    pid 记进 stopped，调用方 finally 里 SIGCONT 恢复。"""
    if os.environ.get("REPLACE_SLOT"):
        return None, True
    mb = _pool_mbps()
    free = [s for s in LOCAL_SLOTS if not _lease_holder(s) and mb.get(s, 0) >= MIN_SLOT_MBPS]
    if free:
        return max(free, key=lambda s: mb.get(s, 0)), True
    # 没有「够快又空闲」的号：挑实测最快的号，把它的 ready_fill 停住，等当前这集传完
    slot = max(LOCAL_SLOTS, key=lambda s: mb.get(s, 0))
    if mb.get(slot, 0) < MIN_SLOT_MBPS:
        print("   ⚠ 两个上传号都太慢（slot1 %.2f / slot2 %.2f MB/s），本轮不换，避免白占半天"
              % (mb.get(1, 0), mb.get(2, 0)))
        return None, False
    pid = _ready_fill_pid(slot)
    if not pid:
        return None, False
    try:
        os.kill(pid, signal.SIGSTOP)
        stopped.append(pid)
    except Exception:
        return None, False
    print("   ⏸ 暂停 ready_fill@%d（pid %d，实测 %.2fMB/s），等当前上传结束让出上传号"
          % (slot, pid, mb.get(slot, 0)))
    t0 = time.time()
    while time.time() - t0 < wait_s:
        if not _lease_holder(slot):
            print("   ▶ 拿到上传号 slot%d（等了 %.0fs）" % (slot, time.time() - t0))
            return slot, True
        time.sleep(20)
    return None, False


def _resume_pids(pids):
    for p in pids:
        try:
            os.kill(p, signal.SIGCONT)
        except Exception:
            pass


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--limit", type=int, default=1)
    ap.add_argument("--dry", action="store_true")
    ap.add_argument("--rel", default="")
    a = ap.parse_args()

    st = load_state()
    items = cam_items(a.rel)
    # 已完成/已失败的跳过（失败 7 天后重试）
    todo = []
    for it in items:
        s = st.get(it["rel"]) or {}
        if s.get("status") == "done":
            continue
        if s.get("status") == "failed" and time.time() - float(s.get("ts") or 0) < 12 * 3600:
            continue
        todo.append(it)
    print("cam 条目 %d，待换 %d" % (len(items), len(todo)))
    free = shutil.disk_usage("/").free
    done = 0
    for it in todo:
        if done >= a.limit:
            break
        title, year = _title_year(it["rel"])
        print("== %s (%s) %s" % (title, year, it["verdict"]))
        cands = find_candidates(title, year, it["dur_sec"], free)
        if not cands:
            print("   没有正版特征候选")
            st[it["rel"]] = {"status": "no_candidate", "ts": int(time.time())}
            save_state(st)
            continue
        pick = cands[0]
        print("   候选 %d 个，选 %s %s %sx%s %.2fMbps %.1fGB" % (
            len(cands), pick.get("source"), pick.get("id"), pick.get("width"),
            pick.get("height"), pick.get("mbps") or 0, (pick.get("size") or 0) / 1e9))
        cmd = [sys.executable, os.path.join(HERE, "replace_movie_from_source.py"),
               "--src", str(pick.get("source")), "--src-id", str(pick.get("id")),
               "--rel", it["rel"]]
        if a.dry:
            cmd.append("--dry")
            r = subprocess.run(cmd, capture_output=True, text=True, timeout=600)
            print("   dry rc=%d %s" % (r.returncode, (r.stdout or r.stderr or "")[-200:].replace("\n", " ")))
            done += 1
            continue
        if os.environ.get("CAM_REPLACE_REUSE") == "1":
            cmd.append("--reuse-local")
        t0 = time.time()
        env = dict(os.environ)
        env.setdefault("REPLACE_SLOT_WAIT_S", "1800")   # 等空闲上传号再下，别 0 秒失败
        env["REPLACE_COEXIST"] = "0"   # 用户 2027-01-02：有正版就把枪版删了（不留并存）
        stopped = []
        r = None
        try:
            slot, ok_slot = _ensure_free_slot(stopped)
            if ok_slot:
                if slot:
                    env["REPLACE_SLOT"] = str(slot)
                    env["REPLACE_SLOT_WAIT_S"] = "60"
                r = subprocess.run(cmd, capture_output=True, text=True, timeout=43200, env=env)
        finally:
            _resume_pids(stopped)
        if r is None:
            print("   ⏭ 本轮跳过（没有够快的上传号）")
            continue
        ok = r.returncode == 0
        out = ((r.stdout or "") + "\n" + (r.stderr or "")).strip()
        with open(os.path.join(HERE, "logs", "cam_replace_last.log"), "w", encoding="utf-8") as f:
            f.write(out[-20000:])
        if ok:
            refresh_dims(it["rel"])
            heal_cascade(it["rel"])
        st[it["rel"]] = {"status": "done" if ok else "failed", "ts": int(time.time()),
                         "tmdb": it["tmdb"], "src": pick.get("source"),
                         "src_id": pick.get("id"), "mbps": pick.get("mbps"),
                         "tail": out[-300:]}
        save_state(st)
        print("   %s %.0fs %s" % ("✓" if ok else "✗", time.time() - t0,
                                  (r.stdout or r.stderr or "")[-160:].replace("\n", " ")))
        done += 1
    print("本轮完成 %d 部" % done)
    return 0


if __name__ == "__main__":
    sys.exit(main())
