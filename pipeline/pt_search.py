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


def fetch(url):
    try:
        ck = open(CK, encoding="utf-8").read().strip()
    except Exception:                                          # noqa: BLE001
        return ""
    r = subprocess.run(["curl", "-sL", "-H", "Cookie: " + ck, "-A", UA,
                        "--max-time", "30", url], capture_output=True, text=True)
    return r.stdout or ""


def _txt(s):
    return re.sub(r"\s+", " ", _html.unescape(re.sub(r"<[^>]+>", " ", s or ""))).strip()


def _size_gb(s):
    m = re.search(r"([\d.]+)\s*(TB|GB|MB|KB)", s or "")
    if not m:
        return 0.0
    v, u = float(m.group(1)), m.group(2)
    return {"TB": v * 1024, "GB": v, "MB": v / 1024.0, "KB": v / 1048576.0}[u]


def _num(s):
    m = re.search(r"(\d+)", _txt(s))
    return int(m.group(1)) if m else 0


PROMO_ICON = {"pro_free": "免费", "pro_2up": "2x", "pro_50pct": "50%",
              "pro_30pct": "30%", "pro_2xfree": "2x免费", "pro_2x50pct": "2x50%"}


def parse(html):
    """从列表页抽种子行。

    按行容器 `torrent-table-sub-info` 切块——不能按 `details.php?id=` 切：
    同一行里 name/seeders/snatches 各有一个 details 链接，按 id 切会把一行切碎，
    结果 seeders 落在下一块里（表现为「种 0/下载 0」）。
    """
    out, seen = [], set()
    blocks = re.split(r'(?=<div class="[^"]*torrent-table-sub-info)', html)
    for block in blocks:
        m = re.search(r'details\.php\?id=(\d+)', block)
        if not m:
            continue
        tid = m.group(1)
        if tid in seen:
            continue
        seen.add(tid)

        def grab(cls):
            # class 可能用单引号也可能双引号（站点两种都用）
            mm = re.search(r'class=["\'][^"\']*\b%s\b[^"\']*["\'][^>]*>(.*?)</div>'
                           % re.escape(cls), block, re.S)
            return _txt(mm.group(1)) if mm else ""

        name = grab("torrent-info-text-name")
        if name:
            mb = re.search(r'<b[^>]*>(.*?)</b>', block, re.S)
            if mb and _txt(mb.group(1)):
                name = _txt(mb.group(1))
        if not name:
            mm = re.search(r'title="([^"]{8,220})"', block)
            name = _html.unescape(mm.group(1)) if mm else ""
        if not name:
            continue
        size = _size_gb(grab("torrent-info-text-size"))
        seeds = _num(grab("torrent-info-text-seeders"))
        leech = _num(grab("torrent-info-text-leechers"))
        snaps = _num(grab("torrent-info-text-finished"))
        added = grab("torrent-info-text-added")
        small = grab("torrent-info-text-small_name")
        promo = [v for k, v in PROMO_ICON.items()
                 if re.search(r'class="[^"]*\b%s\b' % re.escape(k), block)]
        mc = re.search(r'\?cat=(\d+)', block)
        cat = mc.group(1) if mc else ""
        me = re.search(r"(S\d{1,2}(?:E\d{1,4})?|第\s*\d{1,3}\s*集)", name, re.I)
        ep = me.group(1).upper().replace(" ", "") if me else ""
        out.append({"id": tid, "name": name, "gb": round(size, 2),
                    "seeds": seeds, "leech": leech, "snatches": snaps,
                    "promo": promo, "free": ("免费" in promo or "2x免费" in promo),
                    "added": added, "cn": small[:120], "cat": cat, "ep": ep})
    return out


def search(title, incldead=0):
    q = urllib.parse.quote(title)
    return parse(fetch("https://cspt.cc/torrents.php?search=%s&incldead=%d" % (q, incldead)))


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
