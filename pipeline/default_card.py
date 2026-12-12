#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""default_card.py —— 「多版本里谁做默认卡」的唯一验证口（E542，2026-12-12 21:4x）

为什么需要它
------------
tgpipe 在 upgrade（新 HQ 以 `-HQ` 名并存）落地后，会按「Emby 取 mtime 最早那条做
卡片 Default」的旧认识 `os.utime` 回拨新片 mtime，并且为此**阻塞等 12 秒**（6×2s）
等 FUSE 刷出文件；刷不出就打一行「! 回拨 mtime 失败（Default 可能仍是旧片）」。

2026-12-12 21:3x 现场实测（本机 Emby 4.10.2）：
  · 全库 11 组 coexist 对（HQ 名 + 旧名），HQ 的 mtime 比旧片晚 2h ~ 3 天；
  · 用户作用域 11/11 都是 1 张卡，`PlaybackInfo` 的 `Type=Default` **全是 HQ**
    （码率 3.77–9.29 Mbps），没有一组把这个「晚到的」HQ 判成副版本。
  · 19:20 那批 3 次 ENOENT（云初令 E10/E11、此刻的生活 E21）事后复查，默认卡仍然
    是 HQ —— 那条「Default 可能仍是旧片」的警告是**假警报**。

结论（机制层）：回拨 mtime 在当前 Emby 上**不是必需**的；真正缺的是**断言**——
落地后没有任何地方去问 Emby「用户点开播的是哪一份」，于是①假警报吓人，
②真错位也不会被发现。

本模块：
  · `judge_default()`  纯函数判据（默认源路径 == 期望文件）；
  · `check_one(rel)`   查用户作用域卡片 + PlaybackInfo（唯一证据来源，同
                       replace_movie_from_source._finish_coexist 的口径）；
  · `apply_backoff()`  回拨 mtime（保留兼容旧 Emby 的兜底手段），**不再阻塞等 VFS**，
                       等不到就返回 False，由 pending 队列在批次末复核；
  · pending 队列 `state/default_backoff_pending.json`：tgpipe 回拨没成功只登记，
    `emby_media_updated()` 之后统一复核 —— 默认卡是 HQ 就销账（假警报不会外发），
    不是就 refresh 条目再查，仍不对才告警。

用法：
  python3 default_card.py --scan            # 全库 coexist 对体检（只读，表格输出）
  python3 default_card.py --rel REL [...]   # 指定条目
  python3 default_card.py --pending         # 处理 tgpipe 登记的待办
  python3 default_card.py --pending --apply # 同上，失败时尝试回拨/刷新并告警
"""
from __future__ import annotations

import argparse
import json
import os
import re
import sys
import time

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
MNT = "/opt/embytg/mnt/embytg"
PENDING = os.path.join(HERE, "state", "default_backoff_pending.json")
VIDEO_EXT = (".mp4", ".mkv", ".m4v", ".avi", ".ts")
BACKOFF_S = int(os.environ.get("COEXIST_MTIME_BACKOFF_S", "3600") or 0)
EP_RE = re.compile(r"S(\d{1,2})E(\d{1,4})", re.I)


def _norm(p):
    p = (p or "").strip()
    if p.startswith("/mnt/embytg/"):
        p = p[len("/mnt/embytg/"):]
    return p.lstrip("/")


def judge_default(default_path, want_path):
    """默认源是不是我们想要的那份。纯函数。

    只比路径尾名（同一目录内唯一），不比码率：码率是「值不值得」的判据，
    默认卡是「用户点开播哪一份」的事实 —— 两件事不能互相顶替（M53 同型）。
    """
    d, w = _norm(default_path), _norm(want_path)
    if not d:
        return False, "拿不到 Type=Default 的源"
    if not w:
        return False, "期望文件为空（不判）"
    if d.rsplit("/", 1)[-1] != w.rsplit("/", 1)[-1]:
        return False, "默认是 %s（应为 %s）" % (d.rsplit("/", 1)[-1], w.rsplit("/", 1)[-1])
    return True, "默认=期望文件"


def _sib_for(host_dir, name, episode=None):
    """同目录里与 name 属于**同一集**的其他视频（按 SxxExx 比，不按字符串包含猜）。"""
    out = []
    for f in os.listdir(host_dir):
        if f == name or not f.lower().endswith(VIDEO_EXT):
            continue
        if episode is not None and not _same_ep(f, name):
            continue
        out.append(f)
    return out


def _same_ep(a, b):
    """文件名里的 SxxExx 相同才算同一集（同一季目录下按集号，不按名字猜）。"""
    ma, mb = EP_RE.search(a), EP_RE.search(b)
    if ma and mb:
        return (ma.group(1).zfill(2), ma.group(2).zfill(4)) == \
               (mb.group(1).zfill(2), mb.group(2).zfill(4))
    return False


def apply_backoff(host_path, episode=None, budget_s=3.0, step_s=1.0, mark_s=None):
    """把新片 mtime 回拨到「比旧片最早还早」——**不阻塞**，等不到就返回 False。

    旧实现 6×2s=12s 全阻塞在入库主循环里，且失败消息把「可能仍是旧片」当成事实。
    这里最多等 budget_s（默认 3s，够覆盖常态 FUSE 延迟），剩下一律交给 pending。
    """
    mark_s = BACKOFF_S if mark_s is None else mark_s
    _deadline = time.time() + max(0.0, float(budget_s))
    while not os.path.exists(host_path) and time.time() < _deadline:
        time.sleep(step_s)
    if not os.path.exists(host_path):
        return False, "VFS 未刷出（%s）" % os.path.basename(host_path)
    d, bn = os.path.dirname(host_path), os.path.basename(host_path)
    try:
        sib = _sib_for(d, bn, episode)
        if not sib:
            return True, "无同集旧版，不需要回拨"
        if mark_s <= 0:
            return True, "COEXIST_MTIME_BACKOFF_S=0，跳过回拨"
        olds = [os.stat(os.path.join(d, x)).st_mtime for x in sib]
        tgt = min(olds) - mark_s
        os.utime(host_path, (tgt, tgt))
        return True, "回拨 %ds（旧片最早 %d）" % (mark_s, min(olds))
    except OSError as e:
        return False, "utime/listdir 失败：%s" % str(e)[:80]


def check_one(rel):
    """查用户卡片 + PlaybackInfo：返回 (ok, why, mbps, sources)。"""
    import replace_movie_from_source as R
    try:
        items = R._emby_user_items(rel)
    except Exception as e:                                  # noqa: BLE001
        return False, "Emby 查询失败：%s" % str(e)[:70], 0.0, 0
    if not items:
        return False, "Emby 查不到条目（可能未送扫）", 0.0, 0
    try:
        pb = R._playback_info(items[0]["Id"])
    except Exception as e:                                  # noqa: BLE001
        return False, "PlaybackInfo 失败：%s" % str(e)[:70], 0.0, 0
    srcs = pb.get("MediaSources") or []
    dflt = R._default_source_path(pb) or ""
    ok, why = judge_default(dflt, rel)
    mbps = 0.0
    for s in srcs:
        if str(s.get("Type") or "").lower() == "default":
            mbps = float(s.get("Bitrate") or 0) / 1e6
            break
    if ok and len(srcs) < 2:
        return False, "MediaSources=%d（多版本没折叠成 1 卡 2 源）" % len(srcs), mbps, len(srcs)
    return ok, why, mbps, len(srcs)


def refresh_item(rel):
    """让 Emby 重读这一集的文件信息（不改元数据）。"""
    import urllib.request as ur
    import replace_movie_from_source as R
    try:
        items = R._emby_user_items(rel)
        if not items:
            return False
        b, t = R._emby_url()
        body = json.dumps({"MetadataRefreshMode": "None", "ImageRefreshMode": "None",
                           "ReplaceAllMetadata": False, "ReplaceAllImages": False}).encode()
        req = ur.Request("%s/Items/%s/Refresh?api_key=%s" % (b, items[0]["Id"], t),
                         data=body, headers={"Content-Type": "application/json"}, method="POST")
        with ur.urlopen(req, timeout=60):
            return True
    except Exception:                                       # noqa: BLE001
        return False


# ---------------- pending 队列 ----------------
def load_pending():
    try:
        with open(PENDING, encoding="utf-8") as f:
            return json.load(f) or {}
    except (OSError, ValueError):
        return {}


def save_pending(d):
    os.makedirs(os.path.dirname(PENDING), exist_ok=True)
    tmp = PENDING + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(d, f, ensure_ascii=False, indent=1, sort_keys=True)
    os.replace(tmp, PENDING)


def add_pending(rel, why=""):
    d = load_pending()
    e = d.get(rel) or {"tries": 0}
    e["tries"] = int(e.get("tries", 0)) + 1
    e["ts"] = int(time.time())
    e["why"] = why[:160]
    d[rel] = e
    save_pending(d)
    return e


def drop_pending(rel):
    d = load_pending()
    if rel in d:
        del d[rel]
        save_pending(d)


def resolve(rel, apply=False, wait_s=0.0):
    """复核一条：默认卡是期望文件 → True。apply=True 时失败会回拨/刷新再判一次。"""
    ok, why, mbps, n = check_one(rel)
    if ok:
        return True, "%s（%.2f Mbps / %d 源）" % (why, mbps, n)
    if not apply:
        return False, why
    hp = os.path.join(MNT, _norm(rel))
    bo, note = apply_backoff(hp, _ep_of(rel))
    if wait_s:
        time.sleep(wait_s)
    refresh_item(rel)
    time.sleep(1.0)
    ok2, why2, mbps2, n2 = check_one(rel)
    if ok2:
        return True, "refresh 后 %s（%.2f Mbps / %d 源；回拨 %s）" % (why2, mbps2, n2, note)
    return False, "%s；refresh+回拨后仍 %s" % (note, why2)


def _ep_of(rel):
    m = EP_RE.search(rel.rsplit("/", 1)[-1])
    return int(m.group(2)) if m else None


def check_pending(apply=False, quiet=True):
    """tgpipe 批次末调用：把 pending 里的条目问一遍 Emby。"""
    d = load_pending()
    if not d:
        return 0, 0
    fixed = bad = 0
    # 一次最多复核 PENDING_MAX 条：tgpipe 每批都会调它，不能让 Emby 慢查询拖住入库。
    cap = int(os.environ.get("DEFAULT_CARD_MAX", "20") or 20)
    for rel in list(d)[:cap]:
        ok, why = resolve(rel, apply=apply)
        if ok:
            drop_pending(rel)
            fixed += 1
            if not quiet:
                print("  ✓ 默认卡 %s：%s" % (rel.rsplit("/", 1)[-1][:50], why), flush=True)
        else:
            bad += 1
            if not quiet:
                print("  ! 默认卡 %s：%s" % (rel.rsplit("/", 1)[-1][:50], why),
                      file=sys.stderr, flush=True)
    if bad:
        try:
            import alert as A
            A.alert("P2", "默认卡不是HQ",
                    "%d 组多版本的用户默认卡不是 HQ（已回拨+refresh 复判）"
                    % bad, {"pending": {k: d[k] for k in list(d)[:5]}})
        except Exception:                                   # noqa: BLE001
            pass
    return fixed, bad


# ---------------- 全库体检 ----------------
def scan_pairs(db=None):
    """全库 coexist 对：**走台账索引**，不 os.walk FUSE（20 万集时 walk 会分钟级）。

    台账 `resource_state` 一行一个 rel；带 COEX 标记的那份就是「并存的新/旧版」。
    同目录、同 SxxExx 的其它行即为对照（不需要 stat 文件系统）。
    """
    import sqlite3
    import invariant_audit as IA
    db = db or os.path.join(HERE, "tg.db")
    con = sqlite3.connect("file:%s?mode=ro" % db, uri=True, timeout=20)
    try:
        rows = [r[0] for r in con.execute("select rel from resource_state where rel is not null")]
    finally:
        con.close()
    by_group, out = {}, []
    for rel in rows:
        name = rel.rsplit("/", 1)[-1]
        m = EP_RE.search(name)
        k = (rel.rsplit("/", 1)[0], (m.group(1).zfill(2), m.group(2).zfill(4)) if m else ("M", name))
        by_group.setdefault(k, []).append(rel)
    for _k, rels in by_group.items():
        if len(rels) < 2:
            continue
        marked = [r for r in rels if IA._stem(r).endswith(IA.COEX_SUFFIXES)]
        if len(marked) == 1:
            out.append(marked[0])
    return sorted(out)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--scan", action="store_true", help="全库 coexist 对体检（只读）")
    ap.add_argument("--rel", nargs="*", default=[], help="指定条目")
    ap.add_argument("--pending", action="store_true", help="处理 tgpipe 登记的待办")
    ap.add_argument("--apply", action="store_true", help="失败时回拨/刷新再判（并告警）")
    ap.add_argument("--json", action="store_true")
    a = ap.parse_args()

    if a.pending:
        fixed, bad = check_pending(apply=a.apply, quiet=False)
        print("# pending：销账 %d / 仍不对 %d" % (fixed, bad))
        return 0 if bad == 0 else 1

    rels = list(a.rel)
    if a.scan:
        rels += scan_pairs()
    if not rels:
        rels = sorted(load_pending())
    rows = []
    bad = 0
    for rel in rels:
        ok, why, mbps, n = check_one(rel)
        if not ok and a.apply:
            ok, why = resolve(rel, apply=True)
        bad += 0 if ok else 1
        rows.append({"rel": rel, "ok": ok, "why": why, "mbps": round(mbps, 2), "sources": n})
    if a.json:
        print(json.dumps(rows, ensure_ascii=False, indent=1))
    else:
        for r in rows:
            print("%s %-52s %s" % ("✓" if r["ok"] else "✗",
                                   r["rel"].rsplit("/", 1)[-1][:52], r["why"]))
        print("# %d 组：OK %d / 不对 %d" % (len(rows), len(rows) - bad, bad))
    return 0 if bad == 0 else 1


if __name__ == "__main__":
    sys.exit(main())
