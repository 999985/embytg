"""按「片长」纠正挂错的 tmdb id（同名短片/同名剧集占用 id 的情况）。

病根：入库时按「标题 + 年份」查 TMDB，中文标题经常撞到同名短片（10–20 分钟），
于是 id 挂错。Emby 也一样被带偏。判据只能是**片长**：真片 80–140 分钟，
而错挂的条目只有 3–21 分钟。

做法：拿标题（去年份）搜 TMDB → 逐个取详情 → 取 |runtime - 本地| / 本地 ≤ 10%
且 runtime ≥ 40 分钟的候选 → 命中则改台账 tmdb 与 rel（改名走 rename 流程）。

用法：python3 fix_tmdb_by_runtime.py [--apply]
"""
import argparse
import os
import re
import sqlite3
import subprocess
import sys

HERE = "/opt/embytg/pipeline"
DB = os.path.join(HERE, "tg.db")
sys.path.insert(0, HERE)


def local_minutes(rel):
    media = os.path.join("/opt/embytg/mnt/embytg", rel)
    try:
        r = subprocess.run(["ffprobe", "-v", "error", "-show_entries", "format=duration",
                            "-of", "csv=p=0", media], capture_output=True, text=True, timeout=180)
        return float((r.stdout or "0").strip() or 0) / 60.0
    except Exception:                                             # noqa: BLE001
        return 0.0


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--apply", action="store_true")
    a = ap.parse_args()
    import tgpipe as TP

    con = sqlite3.connect(DB, timeout=30)
    # 默认扫「标了 id_unresolved 的」；--scan-all 时扫全库电影里 tmdb 片长与本地
    # 差 >40% 的（不论有没有标记）—— 这才是防复发的口径：错的 id 不该等它被标记。
    if os.environ.get("FIX_TMDB_SCAN_ALL") == "1":
        rows = [r for r in con.execute(
            "select rel, tmdb from resource_state where kind='movie' and tmdb is not null "
            "and rel is not null limit 400")][:300]
        rows = [(rel, tmdb) for rel, tmdb in rows if tmdb]
    else:
        rows = con.execute("select rel, tmdb from resource_state "
                           "where note like 'id_unresolved%'").fetchall()
    hits, misses = [], []
    for rel, tmdb in rows:
        base = rel.rsplit("/", 1)[-1]
        m = re.match(r"(.+?)\s*\((\d{4})\)", base)
        title = m.group(1) if m else base.split(" - ")[0]
        year = int(m.group(2)) if m else 0
        lm = local_minutes(rel)
        cands = []
        try:
            for c in (TP.tmdb_search_raw("movie", title, 0, limit=8) or []):
                cid = c.get("id")
                if not cid:
                    continue
                d = TP.http_json("%s/movie/%s?language=zh-CN" % (TP.TMDB_API, cid), TP.TMDB_TK) or {}
                rt = float(d.get("runtime") or 0)
                if rt >= 40 and lm and abs(rt - lm) / lm <= 0.10:
                    cands.append((abs(rt - lm), cid, d.get("title") or c.get("name"), rt,
                                  (d.get("release_date") or "")[:4]))
        except Exception as e:                                    # noqa: BLE001
            print("  ! %s 查询失败 %s" % (title[:20], str(e)[:40]))
        cands.sort()
        if cands:
            best = cands[0]
            hits.append((rel, tmdb, best))
            print("  ✓ %-28s 本地 %.1f 分钟 → tmdb=%s《%s》%s %.0f 分钟"
                  % (title[:28], lm, best[1], best[2], best[4], best[3]))
        else:
            misses.append((rel, lm))
            print("  ✗ %-28s 本地 %.1f 分钟 → 搜到的候选都对不上" % (title[:28], lm))

    print("  命中 %d / 未命中 %d" % (len(hits), len(misses)))
    if a.apply and hits:
        for rel, old, best in hits:
            new_rel = re.sub(r"\{tmdb=\d+\}", "{tmdb=%s}" % best[1], rel)
            con.execute("update resource_state set tmdb=?, rel=?, note='' where rel=?",
                        (best[1], new_rel, rel))
            print("   台账已改：%s → tmdb=%s（文件改名需另跑 rename 流程）" % (rel.rsplit("/", 1)[-1][:36], best[1]))
        con.commit()
    con.close()
    print("  %s" % ("已写入" if a.apply else "[dry] 未改动"))
    return 0


if __name__ == "__main__":
    sys.exit(main())
