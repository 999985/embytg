"""认片用的 TMDB 小命令行（给子智能体/脚本用，输出 JSON）。

用法：
  python3 tmdb_cli.py search "The Beach House" [--year 2019] [--kind movie|tv]
  python3 tmdb_cli.py movie 632304
  python3 tmdb_cli.py discover --lang ko --minutes 111 [--year-from 2019] [--year-to 2025] [--genre 27]
  python3 tmdb_cli.py sheet --rel "Movies/剧情片/xxx.mp4"     # 生成片头/片尾接触印
"""
import argparse
import json
import os
import subprocess
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)


def main():
    ap = argparse.ArgumentParser()
    sub = ap.add_subparsers(dest="cmd", required=True)
    s = sub.add_parser("search")
    s.add_argument("query")
    s.add_argument("--year", type=int, default=0)
    s.add_argument("--kind", default="movie")
    s.add_argument("--limit", type=int, default=6)
    m = sub.add_parser("movie")
    m.add_argument("id", type=int)
    d = sub.add_parser("discover")
    d.add_argument("--lang", default="")
    d.add_argument("--minutes", type=int, default=0)
    d.add_argument("--tol", type=int, default=3)
    d.add_argument("--year-from", type=int, default=0)
    d.add_argument("--year-to", type=int, default=0)
    d.add_argument("--genre", type=int, default=0)
    d.add_argument("--limit", type=int, default=25)
    sh = sub.add_parser("sheet")
    sh.add_argument("--rel", required=True)
    a = ap.parse_args()

    if a.cmd == "sheet":
        return subprocess.call([sys.executable, os.path.join(HERE, "audit_contact.py"), "--rel", a.rel])

    import tgpipe as TP
    if a.cmd == "search":
        out = []
        for r in (TP.tmdb_search_raw(a.kind, a.query, a.year, limit=a.limit) or []):
            ep = "movie" if a.kind == "movie" else "tv"
            det = TP.http_json("%s/%s/%s?language=zh-CN" % (TP.TMDB_API, ep, r["id"]), TP.TMDB_TK) or {}
            out.append({"id": r["id"], "title": det.get("title") or det.get("name"),
                        "original": det.get("original_title") or det.get("original_name"),
                        "date": (det.get("release_date") or det.get("first_air_date") or "")[:10],
                        "runtime": det.get("runtime")})
        print(json.dumps(out, ensure_ascii=False, indent=1))
        return 0
    if a.cmd == "movie":
        det = TP.http_json("%s/movie/%s?language=zh-CN" % (TP.TMDB_API, a.id), TP.TMDB_TK) or {}
        print(json.dumps({"id": a.id, "title": det.get("title"), "original": det.get("original_title"),
                          "date": (det.get("release_date") or "")[:10], "runtime": det.get("runtime"),
                          "overview": (det.get("overview") or "")[:300],
                          "poster": ("https://image.tmdb.org/t/p/w500" + (det.get("poster_path") or ""))},
                         ensure_ascii=False, indent=1))
        return 0
    if a.cmd == "discover":
        q = ["%s/discover/movie?language=zh-CN&sort_by=popularity.desc" % TP.TMDB_API]
        if a.lang:
            q.append("with_original_language=%s" % a.lang)
        if a.minutes:
            q.append("with_runtime.gte=%d" % (a.minutes - a.tol))
            q.append("with_runtime.lte=%d" % (a.minutes + a.tol))
        if a.year_from:
            q.append("primary_release_date.gte=%d-01-01" % a.year_from)
        if a.year_to:
            q.append("primary_release_date.lte=%d-12-31" % a.year_to)
        if a.genre:
            q.append("with_genres=%d" % a.genre)
        out = []
        for p in (1, 2):
            det = TP.http_json("&".join(q) + "&page=%d" % p, TP.TMDB_TK) or {}
            for r in (det.get("results") or [])[: a.limit]:
                out.append({"id": r.get("id"), "title": r.get("title"),
                            "original": r.get("original_title"),
                            "date": (r.get("release_date") or "")[:4],
                            "poster": ("https://image.tmdb.org/t/p/w342" + (r.get("poster_path") or ""))})
        print(json.dumps(out[: a.limit], ensure_ascii=False, indent=1))
        return 0
    return 2


if __name__ == "__main__":
    sys.exit(main())
