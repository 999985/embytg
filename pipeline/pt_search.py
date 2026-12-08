#!/usr/bin/env python3
"""pt_search.py —— 财神（cspt.cc）搜索：按片名找种子，带体积/促销/做种数。

用途：把 PT 当第四个源用（用户 2026-12-09：「现在多一个渠道 资源更丰富」）。
只做**搜索与挑选**，不下载——下载走 pt_fetch（后续）。

用法：
    python3 pt_search.py 云之羽
    python3 pt_search.py 藏海传 --max-gb 8 --promo free
"""
import argparse
import re
import subprocess
import sys
import urllib.parse

CK = "/opt/embytg/config/.cspt_cookies.txt"
UA = "Mozilla/5.0 (Windows NT 10.0; Win64; x64)"


def fetch(url):
    try:
        ck = open(CK, encoding="utf-8").read().strip()
    except Exception:                                          # noqa: BLE001
        return ""
    r = subprocess.run(["curl", "-s", "-H", "Cookie: " + ck, "-A", UA,
                        "--max-time", "30", url], capture_output=True, text=True)
    return r.stdout or ""


def parse(html):
    """从列表页抽 (id, 标题, 体积GB, 促销, 做种, 下载中)。"""
    out = []
    # 每个种子都有一段以 id=NNN 开头、含 details 链接的区块
    blocks = re.split(r'(?=<a[^>]+(?:details|download)\.php\?id=\d+)', html)
    for b in blocks:
        m = re.search(r'(?<!user)details\.php\?id=(\d+)', b)
        if not m:
            continue
        tid = m.group(1)
        txt = re.sub(r"\s+", " ", re.sub(r"<[^>]+>", " ", b)).strip()
        if len(txt) < 20:
            continue
        sz = re.search(r"([\d.]+)\s*(GB|MB|TB)", txt)
        gb = 0.0
        if sz:
            v, u = float(sz.group(1)), sz.group(2)
            gb = {"TB": v * 1024, "GB": v, "MB": v / 1024.0}[u]
        promo = []
        for k in ("免费", "2x", "50%", "30%"):
            if k in txt:
                promo.append(k)
        seeds = re.search(r"(\d+)\s*/\s*(\d+)", txt)
        out.append({"id": tid, "gb": round(gb, 2), "promo": promo,
                    "peers": (int(seeds.group(1)), int(seeds.group(2))) if seeds else (0, 0),
                    "text": txt[:110]})
    # 去重
    seen, uniq = set(), []
    for x in out:
        if x["id"] in seen:
            continue
        seen.add(x["id"])
        uniq.append(x)
    return uniq


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("title")
    ap.add_argument("--max-gb", type=float, default=0)
    ap.add_argument("--promo", default="", help="free / 2x 过滤")
    ap.add_argument("--limit", type=int, default=12)
    a = ap.parse_args()

    q = urllib.parse.quote(a.title)
    rows = parse(fetch("https://cspt.cc/torrents.php?search=%s&incldead=0" % q))
    print("=== %s 命中 %d ===" % (a.title, len(rows)))
    n = 0
    for r in rows:
        if a.max_gb and r["gb"] > a.max_gb:
            continue
        if a.promo and a.promo not in r["promo"]:
            continue
        print("  %-8s %6.2fGB %-10s %2d/%2d  %s" % (
            r["id"], r["gb"], "+".join(r["promo"]) or "-", r["peers"][0], r["peers"][1],
            r["text"][:80]))
        n += 1
        if n >= a.limit:
            break
    if not n:
        print("  （没有符合筛选的）")
    return 0


if __name__ == "__main__":
    sys.exit(main())
