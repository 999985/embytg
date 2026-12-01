#!/usr/bin/python3
"""Emby 与文件树对账：删幽灵条目、补缺条目。

为什么需要
----------
改名（删行重登记）后，Emby 里旧路径的条目会变幽灵；新路径的条目要等挂载
刷新 + 送扫才会出现。这两个方向的差异不会自己消失：
  · 幽灵 → 搜索里占位、点开播不了（C1 的 only_emby）
  · 缺失 → 文件在库里但客户端看不到（C1 的 missing_emby）

做法
----
  1. 读台账 rel（视频）作为真源
  2. 读 Emby 全部 Movie/Episode 的 Path
  3. Emby 有、台账没有 → 删条目（只删索引行，不碰文件）
  4. 台账有、Emby 没有 → 对该路径送扫

用法
  python3 emby_reconcile.py            # 只报
  python3 emby_reconcile.py --apply
"""
import argparse
import json
import os
import sqlite3
import sys
import time

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
import emby_scan as ES                                    # noqa: E402
import embytg_conf as C                                   # noqa: E402

DB = os.path.join(HERE, "tg.db")
ROOT = os.path.join(os.path.dirname(HERE), "mnt", "embytg")


def ledger_paths():
    con = sqlite3.connect("file:%s?mode=ro" % DB, uri=True, timeout=30)
    rows = [r[0] for r in con.execute("select rel from resource_state")]
    con.close()
    return set(rows)


def emby_items():
    import urllib.parse
    import urllib.request
    tok = C.cfg("emby_api_key") or C.cfg("emby_token") or ""
    base = (C.cfg("emby_url") or "http://127.0.0.1:8096").rstrip("/")
    out = {}
    start = 0
    while True:
        q = urllib.parse.urlencode({"Recursive": "true", "IncludeItemTypes": "Movie,Episode",
                                    "Fields": "Path", "Limit": "5000",
                                    "StartIndex": str(start)})
        req = urllib.request.Request(base + "/Items?" + q, headers={"X-Emby-Token": tok})
        d = json.loads(urllib.request.urlopen(req, timeout=60).read().decode())
        items = d.get("Items") or []
        for it in items:
            p = it.get("Path") or ""
            out[p] = it.get("Id")
        if len(items) < 5000:
            break
        start += len(items)
    return out


def rel_of(p):
    """Emby 的 Path → 台账 rel（去掉两种可能的库根前缀）。"""
    for pre in ("/mnt/embytg/", "/opt/embytg/mnt/embytg/"):
        if p.startswith(pre):
            return p[len(pre):]
    return p.lstrip("/")


VIDEO_EXT = (".mp4", ".mkv", ".ts", ".mov", ".m4v")


def classify(ledger, emby_paths, exists, fresh=None):
    """fresh(rel) 为真表示「文件刚落地，台账重建还没轮到」，不算缺口。"""
    """纯函数：给定台账、Emby 路径、文件存在性判断，分出三类。

    抽出来的原因：这段判定曾经写错一次（按台账判幽灵），导致「删条目 → 送扫
    建回来 → 再判幽灵」的无限拉锯，还误删了正常的条目（乐队的夏天 S01E05）。
    判定逻辑必须是可单测的纯函数，不能埋在 IO 里。

      ghosts     条目在、文件没了 → 删条目
      ledger_gap 文件在、台账无   → 只报，不许删
      missing    台账有、Emby 无、文件在 → 送扫补建
    """
    ghosts, ledger_gap, missing = [], [], []
    emby_rels = set()
    for p, iid in emby_paths.items():
        rel = rel_of(p)
        if not rel:
            continue
        emby_rels.add(rel)
        if rel in ledger:
            continue
        if exists(rel):
            if not (fresh and fresh(rel)):
                ledger_gap.append(rel)
        else:
            ghosts.append((rel, iid, p))
    for rel in ledger:
        if rel in emby_rels or not rel.lower().endswith(VIDEO_EXT):
            continue
        if exists(rel):
            missing.append(rel)
    return ghosts, ledger_gap, missing


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--apply", action="store_true")
    a = ap.parse_args()

    led = ledger_paths()
    items = emby_items()
    def _fresh(rel):
        # 在连载剧集边下边上，台账 30 分钟重建一次，永远会有一条「文件在、台账无」。
        # 用文件 mtime 判在途：1 小时内落盘的不算缺口（2026-12-01 实测
        # 航海王 S01E132→S01E133 每轮换一条，全是正在入库的那一集）。
        try:
            return (time.time() - os.path.getmtime(os.path.join(ROOT, rel))) < 3600
        except OSError:
            return False

    ghosts, ledger_gap, missing = classify(
        led, items, lambda rel: os.path.exists(os.path.join(ROOT, rel)), _fresh)

    print("  幽灵条目（条目在、文件没了）: %d" % len(ghosts))
    if ledger_gap:
        print("  台账缺口（文件在、台账无）: %d ← 只报不删" % len(ledger_gap))
        for g in ledger_gap[:5]:
            print("   ?", g[-52:])
    for g in ghosts[:8]:
        print("   ✗", g[0][-52:])
    print("  缺失条目（台账有、Emby 无）: %d" % len(missing))
    for m in missing[:8]:
        print("   +", m[-52:])
    if not a.apply:
        return 0

    if ghosts:
        n = ES.delete_items_by_path([g[2] for g in ghosts])
        print("  已删幽灵: %d" % n)
    if missing:
        r = ES.scan_paths([os.path.join(ROOT, m) for m in missing[:200]])
        print("  已送扫: %s" % {k: v for k, v in (r or {}).items() if k in
                                ("Created", "Refreshed", "PathNotFound")})
    return 0


if __name__ == "__main__":
    sys.exit(main())
