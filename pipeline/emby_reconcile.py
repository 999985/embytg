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
    tok = C.cfg("emby_api_key") or C.cfg("emby_token") or ""
    base = (C.cfg("emby_url") or "http://127.0.0.1:8096").rstrip("/")
    return _inventory_from_pages(
        lambda start: _inventory_page(base, tok, start, 5000)
    )


def _inventory_page(base, token, start, limit):
    import urllib.parse
    import urllib.request

    query = urllib.parse.urlencode({
        "Recursive": "true", "IncludeItemTypes": "Movie,Episode",
        "Fields": "Path,MediaSources", "Limit": str(limit), "StartIndex": str(start),
        "EnableTotalRecordCount": "true",
    })
    request = urllib.request.Request(
        base + "/Items?" + query, headers={"X-Emby-Token": token},
    )
    return json.loads(urllib.request.urlopen(request, timeout=60).read().decode())


def _item_path(item):
    path = str(item.get("Path") or "")
    if path:
        return path
    for source in item.get("MediaSources") or []:
        candidate = str(source.get("Path") or "")
        if candidate:
            return candidate
    return ""


def _inventory_from_pages(page):
    """Read until the reported total, and reject a partial index snapshot.

    Emby can return a short final page even when its reported total has more
    entries. Stopping merely because len(items) < page_size can therefore omit
    newly indexed media. Keep paging by the actual returned count; an empty
    page or a short final inventory is an error rather than proof of absence.
    """
    out = {}
    seen_ids = set()
    start = 0
    total = None
    pages = 0
    while True:
        data = page(start)
        if not isinstance(data, dict) or not isinstance(data.get("Items"), list):
            raise RuntimeError("invalid Emby item page")
        if total is None:
            total = int(data.get("TotalRecordCount") or 0)
        items = data["Items"]
        if not items:
            break
        for item in items:
            path = _item_path(item)
            item_id = str(item.get("Id") or "")
            if not path or not item_id:
                continue
            out[path] = item_id
            seen_ids.add(item_id)
        start += len(items)
        pages += 1
        if total and start >= total:
            break
        if pages > 10000:
            raise RuntimeError("Emby item pagination exceeded safety limit")
    if total is not None and (len(seen_ids) < total or start < total):
        raise RuntimeError(
            f"incomplete Emby item inventory: {len(seen_ids)} / {total} at {start}"
        )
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


def ledger_ids():
    """台账里的 (rel → emby_item)。只读，用于查 id 漂移。"""
    con = sqlite3.connect("file:%s?mode=ro" % DB, uri=True, timeout=30)
    rows = dict(con.execute(
        "select rel, coalesce(emby_item,'') from resource_state").fetchall())
    con.close()
    return rows


def id_drift(items, led_ids, root_prefix="/mnt/embytg/"):
    """台账 emby_item 与 Emby 实际条目 id 不一致的行 → [(rel, old, new)]。

    E548b（2026-12-13）：改名 / 换字节都会「删旧条目 + 建新条目」，id 必然变。
    retitle_tmdb 现在自己写回（入口挡住），但历史数据与别的重建路径仍会漂：
    台账指着一个已被删除的 id，任何按 id 取条目（PlaybackInfo/海报/卡片）都 404，
    看起来像「文件坏了」。C1 只比 rel 集合，这类漂移它天生看不见 —— 所以单独查。
    """
    out = []
    for rel, old in led_ids.items():
        if not old:
            continue
        cur = items.get(root_prefix + rel) or items.get(rel)
        if cur and str(cur) != str(old):
            out.append((rel, str(old), str(cur)))
    return out


def apply_id_drift(drift):
    """把漂移的 emby_item 改回真值（只动 emby_item/emby_at 两列）。"""
    if not drift:
        return 0
    import tgstore
    def _do(c):
        n = 0
        for rel, _old, new in drift:
            n += c.execute(
                "update resource_state set emby_item=?, emby_at=? where rel=?",
                (new, int(time.time()), rel)).rowcount
        return n
    return tgstore._write_tx(tgstore._get_conn(), _do)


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
    drift = id_drift(items, ledger_ids())
    print("  台账 id 漂移（emby_item 指向已删条目）: %d" % len(drift))
    for d in drift[:8]:
        print("   ~", d[0][-52:], d[1], "→", d[2])
    if not a.apply:
        return 0

    if ghosts:
        n = ES.delete_items_by_path([g[2] for g in ghosts])
        print("  已删幽灵: %d" % n)
    if missing:
        r = ES.scan_paths([os.path.join(ROOT, m) for m in missing[:200]])
        print("  已送扫: %s" % {k: v for k, v in (r or {}).items() if k in
                                ("Created", "Refreshed", "PathNotFound")})
    if drift:
        print("  已修 id 漂移: %d 行" % apply_id_drift(drift))
    return 0


if __name__ == "__main__":
    sys.exit(main())
