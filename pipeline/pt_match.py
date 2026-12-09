#!/usr/bin/env python3
"""pt_match.py —— 把「某剧的某集」映射到财神（cspt.cc）的种子，严格匹配。

为什么需要它
-----------
直接拿中文名搜 PT 会撞一堆同名/无关条目（实测：`死神有约 S01E03` 搜出
`Reasonable Doubt 2026 S04E03`）。所以匹配必须三道硬条件：

1. **原名**：用 TMDB 的 `original_name` 搜（中文译名只做补充搜索）；
2. **季集号**：种名里必须出现 `S{season:02d}E{ep:02d}`；多集包 `E01-E03` 也算，
   但季号必须相等（`S04E03` 不能顶 `S01E03`）；
3. **片长**：下完用 ffprobe 比 TMDB 该集时长（±3 分钟），不一致就丢掉——
   这是唯一能挡住「同名不同片」的判据（与电影认片同一套纪律）。

单集种优先于季包（季包体积大，本机只有 ~37G）；免费种优先（省分享率）。

用法
----
    python3 pt_match.py --tmdb 41727 --season 3 --ep 5
    python3 pt_match.py --tmdb 41727 --season 3 --ep 5 --json --max-gb 8
"""
import argparse
import json
import re
import sys
import urllib.request

sys.path.insert(0, "/opt/embytg/pipeline")
import pt_search as PS                                          # noqa: E402

try:
    import embytg_conf as C
    TOK = str(C.cfg("tmdb_token") or "")
except Exception:                                              # noqa: BLE001
    TOK = ""


def tmdb_tv(tmdb_id):
    if not TOK:
        return {}
    u = "https://api.themoviedb.org/3/tv/%s?language=zh-CN" % tmdb_id
    r = urllib.request.Request(u, headers={"Authorization": "Bearer " + TOK})
    try:
        return json.load(urllib.request.urlopen(r, timeout=20))
    except Exception:                                          # noqa: BLE001
        return {}


def _ep_patterns(season, ep):
    s2, e2 = int(season), int(ep)
    pats = [
        r"S%02d\s*E%02d" % (s2, e2),
        r"S%02dE%02d" % (s2, e2),
        r"第\s*%d\s*集" % e2,
    ]
    return [re.compile(p, re.I) for p in pats]


def _season_ok(name, season):
    """种名里出现别的季号就排除（S04E03 不能顶 S01E03）。"""
    m = re.search(r"S(\d{1,2})\s*E\d", name, re.I)
    if m:
        return int(m.group(1)) == int(season)
    return True                                                # 没写季号的不排除


RANGE_RE = re.compile(r"S(\d{1,2})\s*E(\d{1,3})\s*[-~]\s*(?:S\d{1,2})?E?(\d{1,3})", re.I)


def _multi_ep_ok(name, season, ep):
    """E01-E03 这种多集包，ep 落在区间里才算。"""
    m = RANGE_RE.search(name)
    if not m:
        return None
    if int(m.group(1)) != int(season):
        return False
    return int(m.group(2)) <= int(ep) <= int(m.group(3))


STOP = {"the", "of", "and", "a", "an", "season", "complete", "s01", "s02", "s03",
        "web", "dl", "webdl", "bluray", "remux", "h264", "h265", "hevc", "x264",
        "x265", "aac", "ddp", "truehd", "atmos", "proper", "repack", "part"}


def _title_ok(name, titles):
    """种名里必须出现剧名的一个特征词——否则就是同季同集号的不同剧。

    实测反例：`亚托莉 S01E11` 会撞上 `Fool in Love S01E10-E16`（季集号对、
    剧名完全无关）。这一层是必需的，不能只靠季集号。
    """
    n = re.sub(r"[^0-9a-z\u4e00-\u9fff]+", " ", name.lower())
    for t in titles:
        tl = (t or "").lower()
        # 中日文：整串或前 3 字出现即可（译名常有后缀差异）
        cjk = re.sub(r"[^\u4e00-\u9fff]+", "", tl)
        if len(cjk) >= 2:
            if cjk in re.sub(r"[^\u4e00-\u9fff]+", "", name):
                return True
            if len(cjk) >= 3 and cjk[:3] in re.sub(r"[^\u4e00-\u9fff]+", "", name):
                return True
        # 拉丁：至少一个 >=3 字的实词出现在种名里
        toks = [w for w in re.split(r"[^0-9a-z]+", tl) if len(w) >= 3 and w not in STOP]
        if toks and any(w in n for w in toks):
            return True
    return False


def _res(name):
    for r, v in (("2160p", 4), ("1080p", 3), ("720p", 2), ("480p", 1)):
        if r in name.lower():
            return v
    return 0


def rank(rows, season, ep, max_gb=12.0, min_seeds=1, titles=()):
    """过滤 + 排序。返回 (ranked, 丢弃原因计数)。"""
    pats = _ep_patterns(season, ep)
    out, why = [], {"季号不符": 0, "无集号": 0, "体积超限": 0, "做种不足": 0}
    for r in rows:
        n = r["name"] + " " + (r.get("cn") or "")
        # 先判季号：`S04E03` 拿来顶 `S01E03` 时，原因应记「季号不符」而不是「无集号」
        if not _season_ok(r["name"], season):
            why["季号不符"] += 1
            continue
        multi = _multi_ep_ok(r["name"], season, ep)
        if multi is False:
            why["季号不符"] += 1
            continue
        # 关键：`S01E21-S01E22` 里也能匹配到 `S01E22`，所以「有区间」一律不算单集。
        # 2026-12-09 实测漏判：钢铁森林/毛骨悚然的恋爱/心间错 三集都是多集包被当成单集。
        _rng = RANGE_RE.search(r["name"])
        single = any(p.search(r["name"]) for p in pats) and not _rng
        if not single and multi is None:
            why["无集号"] += 1
            continue
        if titles and not _title_ok(n, titles):
            why["剧名不符"] = why.get("剧名不符", 0) + 1
            continue
        if r["gb"] > max_gb:
            why["体积超限"] += 1
            continue
        if r["seeds"] < min_seeds:
            why["做种不足"] += 1
            continue
        out.append(dict(r, single=bool(single), res=_res(r["name"])))
    out.sort(key=lambda r: (r["single"], 1 if r["free"] else 0, r["res"], r["seeds"], -r["gb"]),
             reverse=True)
    return out, why


def find(tmdb_id, season, ep, max_gb=12.0, min_seeds=1, extra_titles=()):
    d = tmdb_tv(tmdb_id)
    titles = [t for t in [d.get("original_name"), d.get("name")] + list(extra_titles) if t]
    rows, seen = [], set()
    for t in titles[:3]:
        for r in PS.search(t):
            if r["name"] and r["id"] not in seen:
                seen.add(r["id"])
                rows.append(r)
    ranked, why = rank(rows, season, ep, max_gb, min_seeds, titles)
    return ranked, why, titles


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--tmdb", type=int, required=True)
    ap.add_argument("--season", type=int, required=True)
    ap.add_argument("--ep", type=int, required=True)
    ap.add_argument("--max-gb", type=float, default=12.0)
    ap.add_argument("--min-seeds", type=int, default=1)
    ap.add_argument("--title", default="", help="补充搜索词（中文名）")
    ap.add_argument("--json", action="store_true")
    a = ap.parse_args()
    extra = [a.title] if a.title else []
    ranked, why, titles = find(a.tmdb, a.season, a.ep, a.max_gb, a.min_seeds, extra)
    if a.json:
        print(json.dumps({"titles": titles, "why": why,
                          "picks": [{k: r[k] for k in ("id", "name", "gb", "seeds",
                                                       "promo", "free", "ep", "res", "single")}
                                    for r in ranked[:6]]}, ensure_ascii=False, indent=1))
        return 0
    print("== tmdb=%s S%02dE%02d  搜过：%s" % (a.tmdb, a.season, a.ep, " / ".join(titles)))
    print("   丢弃：%s" % why)
    if not ranked:
        print("   ✘ 没有严格匹配的种子")
        return 1
    for r in ranked[:6]:
        print("   %-7s %6.2fGB 种%3d %-7s %s %s" % (
            r["id"], r["gb"], r["seeds"], "+".join(r["promo"]) or "-",
            "单集" if r["single"] else "多集", r["name"][:62]))
    return 0


if __name__ == "__main__":
    sys.exit(main())
