#!/usr/bin/env python3
"""pt_search.py —— 财神（cspt.cc）搜索：按片名找种子，带体积/促销/做种数/发布时间。

用途：把 PT 当额外源用。只做**搜索与挑选**，下载走 pt_fetch.py。

2026-12-09 重写解析：站点把列表换成了 tailwind 类名，旧实现按「数字/数字」抓做种数、
按「免费」两字抓促销，全部失效（做种数恒 0/0、体积恒 0）。现在按 class 抓：
    torrent-info-text-name / -size / -seeders / -leechers / -finished / -added
    img.pro_free / pro_2up / pro_50pct / pro_30pct
    torrent-info-text-small_name（中文名 + 集数 + 字幕）

用法：
    python3 pt_search.py 遮天
    python3 pt_search.py Banshee --max-gb 8 --seeds 5
    python3 pt_search.py 藏海传 --json
"""
import argparse
import html as _html
import json
import re
import subprocess
import sys
import urllib.parse

CK = "/opt/embytg/config/.cspt_cookies.txt"
UA = "Mozilla/5.0 (Windows NT 10.0; Win64; x64)"


import pt_providers as PP                                        # noqa: E402


def fetch(url):
    """按 URL 取页面（走默认站点，带它的凭据/UA）。"""
    return PP.get().get(url)


def parse(html):
    """解析列表页。实现搬到 pt_providers.Cspt.search_parse —— 加站点不再改这里。"""
    return PP.get().search_parse(html)


def search(title, incldead=0):
    """按片名搜。站点差异（域名/凭据/DOM）全在 pt_providers 里。"""
    return PP.get().search(title)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("title")
    ap.add_argument("--max-gb", type=float, default=0)
    ap.add_argument("--min-gb", type=float, default=0)
    ap.add_argument("--seeds", type=int, default=0, help="最少做种数")
    ap.add_argument("--free", action="store_true", help="只看免费")
    ap.add_argument("--ep", default="", help="只看某集，如 S03E05")
    ap.add_argument("--limit", type=int, default=15)
    ap.add_argument("--json", action="store_true")
    a = ap.parse_args()

    rows = [r for r in search(a.title) if r["name"]]
    if a.max_gb:
        rows = [r for r in rows if r["gb"] <= a.max_gb]
    if a.min_gb:
        rows = [r for r in rows if r["gb"] >= a.min_gb]
    if a.seeds:
        rows = [r for r in rows if r["seeds"] >= a.seeds]
    if a.free:
        rows = [r for r in rows if r["free"]]
    if a.ep:
        up = a.ep.upper()
        rows = [r for r in rows if up in (r["ep"] or "") or up in r["name"].upper()]

    rows.sort(key=lambda r: (-r["seeds"], -r["gb"]))
    if a.json:
        print(json.dumps(rows[:a.limit], ensure_ascii=False, indent=1))
        return 0
    print("=== %s 命中 %d ===" % (a.title, len(rows)))
    for r in rows[:a.limit]:
        print("  %-7s %6.2fGB %-8s 种%3d/下载%3d 完成%3d %-9s %s" % (
            r["id"], r["gb"], "+".join(r["promo"]) or "-", r["seeds"], r["leech"],
            r["snatches"], r["added"], r["name"][:70]))
    return 0


if __name__ == "__main__":
    sys.exit(main())
