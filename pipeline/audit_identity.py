"""全库影片身份审计：本地时长 vs TMDB 片长。

为什么需要（2026-12-03）：连查三部「认不出」的片子，全是**片名从源头就是错的**：
  绿皮火车 → 实为韩国《火车》(화차, 2012)
  我的水鬼爸爸 → 实为一部韩国片（111.8 分钟，ASCENDIO 出品），而真正的《我的水鬼爸爸》
                 是 2022 屏东电影节首奖的台湾短片
片名、年份、tmdb id 三样都可能是错的，唯一稳定的物理量是**片长**。

做法：拿台账里的 dur_sec 与 TMDB runtime 对比，按偏差分档：
  ≤10%        正常（编码/版本差异）
  10%–30%     版本不同（导演剪辑版等），需人工看
  >30%        高度可疑：很可能挂错片（短片 vs 长片最典型）
输出 logs/identity_audit.json，并可给出待做画面核验的清单。

用法：
  python3 audit_identity.py [--limit N] [--refresh]
"""
import argparse
import json
import os
import sqlite3
import sys
import time
import urllib.request

HERE = "/opt/embytg/pipeline"
DB = os.path.join(HERE, "tg.db")
CACHE = os.path.join(HERE, "logs", "tmdb_runtime_cache.json")
OUT = os.path.join(HERE, "logs", "identity_audit.json")
sys.path.insert(0, HERE)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--limit", type=int, default=0)
    ap.add_argument("--refresh", action="store_true")
    a = ap.parse_args()
    import tgpipe as TP

    cache = {}
    if os.path.exists(CACHE) and not a.refresh:
        try:
            cache = json.load(open(CACHE, encoding="utf-8"))
        except Exception:                                          # noqa: BLE001
            cache = {}

    con = sqlite3.connect(f"file:{DB}?mode=ro", uri=True, timeout=30)
    rows = con.execute("select rel, tmdb, dur_sec, title from resource_state "
                       "where kind='movie' and tmdb is not null and dur_sec>0").fetchall()
    con.close()
    print("  待审电影 %d 部" % len(rows))

    need = [r for r in rows if str(r[1]) not in cache]
    if a.limit:
        need = need[: a.limit]
    print("  需补 TMDB 片长 %d 部（缓存已有 %d）" % (len(need), len(cache)))
    for i, (rel, tmdb, dur, title) in enumerate(need, 1):
        try:
            d = TP.http_json("%s/movie/%s?language=zh-CN" % (TP.TMDB_API, tmdb), TP.TMDB_TK) or {}
            rt = d.get("runtime") or 0
            cache[str(tmdb)] = {"runtime": rt, "title": d.get("title"),
                                "date": (d.get("release_date") or "")[:10]}
        except Exception:                                          # noqa: BLE001
            cache[str(tmdb)] = {"runtime": 0, "err": 1}
        if i % 200 == 0:
            json.dump(cache, open(CACHE, "w", encoding="utf-8"), ensure_ascii=False)
            print("    进度 %d/%d" % (i, len(need)), flush=True)
        time.sleep(0.03)
    os.makedirs(os.path.dirname(CACHE), exist_ok=True)
    json.dump(cache, open(CACHE, "w", encoding="utf-8"), ensure_ascii=False)

    ok, cut, wrong, unknown = [], [], [], []
    for rel, tmdb, dur, title in rows:
        c = cache.get(str(tmdb)) or {}
        rt = float(c.get("runtime") or 0)
        local = dur / 60.0
        if not rt:
            unknown.append({"rel": rel, "tmdb": tmdb, "local_min": round(local, 1)})
            continue
        diff = abs(local - rt) / rt
        item = {"rel": rel, "tmdb": tmdb, "local_min": round(local, 1),
                "tmdb_min": rt, "tmdb_title": c.get("title"), "diff": round(diff, 3)}
        (ok if diff <= 0.10 else cut if diff <= 0.30 else wrong).append(item)

    wrong.sort(key=lambda x: -x["diff"])
    cut.sort(key=lambda x: -x["diff"])
    json.dump({"generated": int(time.time()), "ok": len(ok), "cut": cut,
               "wrong": wrong, "unknown": unknown},
              open(OUT, "w", encoding="utf-8"), ensure_ascii=False, indent=1)
    print("  ── 结果 ──")
    print("  正常（≤10%%）      %d" % len(ok))
    print("  版本差异（10-30%%）%d" % len(cut))
    print("  高度可疑（>30%%）  %d" % len(wrong))
    print("  TMDB 无片长        %d" % len(unknown))
    print("  报告 → %s" % OUT)
    for x in wrong[:15]:
        print("   ✗ %-42s 本地 %5.1f / TMDB %5.1f《%s》"
              % (x["rel"].rsplit("/", 1)[-1][:42], x["local_min"], x["tmdb_min"],
                 (x["tmdb_title"] or "")[:14]))
    return 0


if __name__ == "__main__":
    sys.exit(main())
