#!/usr/bin/python3
"""按片长纠正挂错的 tmdb id。

判据（2026-12-01 归纳）
----------------------
TMDB 说某片只有 3–21 分钟，本地却有 79–143 分钟 —— 不是片子残缺，
是 id 挂到了同名的短片/条目上（实测 13 部）。这类片子在 Emby 里
显示的是别人的海报和简介，比「没有元数据」更误导。

做法
  ① 只处理「TMDB 片长 < 40 分钟 且 本地 > 60 分钟」的（其余是内容残缺，不归这里管）
  ② 按片名+年份重新搜 TMDB，取片长与本地误差 ≤25% 的候选
  ③ 找到 → 改台账 tmdb + 重写 NFO；找不到 → note=id_unresolved 挂账等人工
  ④ 目录名里的 {tmdb=} 不动（改名要走「删行重登记」，风险大、收益低）；
     台账以 note 标明真实 id 与目录名不一致，下次全库重建也不会丢

用法
  python3 fix_wrong_tmdb_id.py            # 只报告
  python3 fix_wrong_tmdb_id.py --apply    # 落库
"""
import argparse
import json
import os
import sqlite3
import sys
import time

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
import tgpipe as TP                                       # noqa: E402
import nfo_gen as NG                                      # noqa: E402

DB = os.path.join(HERE, "tg.db")
SUS = os.path.join(HERE, "logs", "movie_identity_suspect.json")
OUT = os.path.join(HERE, "logs", "wrong_tmdb_fix.json")


def title_year(rel):
    base = os.path.basename(rel)
    name = base.split(" - ")[0]
    year = 0
    if "(" in name and ")" in name:
        try:
            year = int(name[name.rindex("(") + 1:name.rindex(")")][:4])
        except Exception:                                  # noqa: BLE001
            year = 0
        name = name[:name.rindex("(")].strip()
    return name, year


def runtime_of(tid):
    d = TP.http_json("%s/movie/%s?language=zh-CN" % (TP.TMDB_API, tid), TP.TMDB_TK)
    return (d.get("runtime") or 0), (d.get("title") or ""), ((d.get("release_date") or "")[:4])


def search(title, year):
    out = []
    for q in (title,):
        try:
            for lang in ("zh-CN", "en-US"):
                u = "%s/search/movie?query=%s&language=%s" % (
                    TP.TMDB_API, __import__("urllib.parse", fromlist=["quote"]).quote(q), lang)
                if year:
                    u += "&year=%d" % year
                d = TP.http_json(u, TP.TMDB_TK)
                for r in (d.get("results") or [])[:6]:
                    out.append({"id": r.get("id"), "title": r.get("title") or r.get("original_title"),
                                "year": (r.get("release_date") or "")[:4]})
                time.sleep(0.12)
        except Exception:                                  # noqa: BLE001
            pass
    seen, uniq = set(), []
    for c in out:
        if c["id"] and c["id"] not in seen:
            seen.add(c["id"])
            uniq.append(c)
    return uniq


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--apply", action="store_true")
    a = ap.parse_args()

    sus = json.load(open(SUS, encoding="utf-8"))
    targets = [x for x in sus if x["tmdb_min"] and x["tmdb_min"] < 40 and x["local_min"] > 60]
    print("待纠 %d 部" % len(targets), flush=True)

    con = sqlite3.connect(DB, timeout=30)
    fixed, unresolved = [], []
    for x in targets:
        rel, old = x["rel"], x["tmdb"]
        title, year = title_year(rel)
        best = None
        for c in search(title, year):
            rt, t2, y2 = runtime_of(c["id"])
            time.sleep(0.12)
            if not rt:
                continue
            ratio = x["local_min"] / rt
            if 0.75 <= ratio <= 1.33:
                best = {"id": c["id"], "title": t2 or c["title"], "runtime": rt, "ratio": round(ratio, 2)}
                break
        if best:
            fixed.append({"rel": rel, "old": old, "new": best})
            print("  ✔ %-30s %s(%d分) → %s(%d分) %.2f×"
                  % (os.path.basename(rel)[:30], x["tmdb_title"][:10], x["tmdb_min"],
                     best["title"][:12], best["runtime"], best["ratio"]), flush=True)
            if a.apply:
                con.execute("update resource_state set tmdb=?, note=? where rel=?",
                            (best["id"], "id_fixed:%d->%d" % (old, best["id"]), rel))
                con.commit()
                row = con.execute("select path from resource_state where rel=?", (rel,)).fetchone()
                p = (row[0] if row else os.path.join(os.path.dirname(HERE), "mnt", "embytg", rel))
                try:
                    NG.fetch_movie({"id": best["id"], "media": p})
                except Exception as e:                     # noqa: BLE001
                    print("     NFO 重写失败: %s" % str(e)[:50], flush=True)
        else:
            unresolved.append({"rel": rel, "old": old, "tmdb_min": x["tmdb_min"],
                               "local_min": x["local_min"], "tmdb_title": x["tmdb_title"]})
            print("  ✗ %-30s 找不到片长匹配的候选（旧 id %s 说 %d 分钟）"
                  % (os.path.basename(rel)[:30], old, x["tmdb_min"]), flush=True)
            if a.apply:
                con.execute("update resource_state set note=? where rel=?",
                            ("id_unresolved:old=%d" % old, rel))
                con.commit()

    json.dump({"fixed": fixed, "unresolved": unresolved}, open(OUT, "w", encoding="utf-8"),
              ensure_ascii=False, indent=1)
    print("== 可修 %d / 待人工 %d → %s ==" % (len(fixed), len(unresolved), OUT), flush=True)
    con.close()
    return 0


if __name__ == "__main__":
    sys.exit(main())
