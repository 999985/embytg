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

    2026-12-10：CJK 改成**按词比对**（`_title_match`），不再用子串包含。
    旧实现把 `后西游记 | 第09集`（Beyond Wukong 2026）认成《西游记》(2010)
    ——「西游记」是「后西游记」的子串，结果会把别的剧的集装进本剧。
    用户红线：宁可少收，不污染库。
    这里只认**强匹配**（全等）；弱匹配要年份闸，由 rank() 处理。
    """
    return _title_match(name, titles) == "exact"


def _cjk_tokens(s):
    """把串里的 CJK 连续段切成词：`后西游记 | 第09集` → [后西游记, 第, 集]。"""
    return [t for t in re.split(r"[^\u4e00-\u9fff]+", s or "") if t]


YEAR_RE = re.compile(r"(?<![\dx])(19\d{2}|20\d{2})(?![\dx])")


def _year_ok(name, years):
    """种名里的年份是否落在剧的播出年份窗内。

    返回 True / False / None（种名没写年份，判不了）。
    窗 = [首播年-1, 末播年+1]；长寿综艺（2015–2020）里 2017 的种仍然合法。
    分辨率 `1920x1080` 里的 1920 不算年份（前后带 x 的已排除）。
    """
    first, last = (years or (0, 0))[:2]
    if not first:
        return None
    yrs = [int(y) for y in YEAR_RE.findall(name or "")]
    if not yrs:
        return None
    lo, hi = int(first) - 1, int(last or first) + 1
    return any(lo <= y <= hi for y in yrs)


def _title_match(name, titles):
    """返回 'exact' / 'weak' / None。

    exact：种名里有一个 CJK 词与标题全等，或拉丁实词命中 → 直接认；
    weak ：CJK 词是标题的前后缀（译名后缀差异，如「亚托莉」vs「亚托莉 -我挚爱的时光-」）
           → **必须**再过年份闸（种名要有年份且落在播出窗内），否则不认；
    None ：剧名不符。
    """
    n = re.sub(r"[^0-9a-z\u4e00-\u9fff]+", " ", (name or "").lower())
    toks = _cjk_tokens(name)
    best = None
    for t in titles:
        tl = (t or "").lower()
        cjk = re.sub(r"[^\u4e00-\u9fff]+", "", tl)
        if len(cjk) >= 2:
            if cjk in toks:
                return "exact"
            for tok in toks:
                if tok.startswith(cjk) or tok.endswith(cjk):
                    best = best or "weak"
                elif len(tok) >= 3 and cjk.startswith(tok):
                    best = best or "weak"
        # 拉丁：至少一个 >=3 字的实词出现在种名里
        wt = [w for w in re.split(r"[^0-9a-z]+", tl) if len(w) >= 3 and w not in STOP]
        if wt and any(w in n for w in wt):
            best = best or "exact"
    return best


def _res(name):
    for r, v in (("2160p", 4), ("1080p", 3), ("720p", 2), ("480p", 1)):
        if r in name.lower():
            return v
    return 0


def rank(rows, season, ep, max_gb=12.0, min_seeds=1, titles=(), years=None):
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
        if titles:
            m = _title_match(n, titles)
            if not m:
                why["剧名不符"] = why.get("剧名不符", 0) + 1
                continue
            y = _year_ok(r["name"], years) if years else None
            if y is False:
                why["年份不符"] = why.get("年份不符", 0) + 1
                continue
            if m == "weak" and y is None:
                # 弱匹配（剧名只是前缀/后缀）必须靠年份定身份；没有年份就不认
                why["剧名不符"] = why.get("剧名不符", 0) + 1
                continue
        if r["gb"] > max_gb:
            why["体积超限"] += 1
            continue
        if r["seeds"] < min_seeds:
            why["做种不足"] += 1
            continue
        out.append(dict(r, single=bool(single), res=_res(r["name"])))
    # 2026-12-12 用户口径：「PT 也记得用起来，最好双倍上传、免费下载」。
    # 但画质政策优先于促销：原来 `free` 排在 `res` 前面，一个免费 720p 会压过
    # 付费 2160p，等于用画质换配额——而账号分享率 36.9（上传 100GB/下载 2.7GB），
    # 根本不需要为配额牺牲画质。次序改为 单集 > 画质 > 促销分 > 做种 > 体积小。
    out.sort(key=lambda r: (r["single"], r["res"], r.get("promo_rank", 0),
                            r["seeds"], -r["gb"]),
             reverse=True)
    return out, why


def find(tmdb_id, season, ep, max_gb=12.0, min_seeds=1, extra_titles=()):
    d = tmdb_tv(tmdb_id)
    titles = [t for t in [d.get("original_name"), d.get("name")] + list(extra_titles) if t]
    # 年份窗：首播..末播（长寿剧的中间年份种仍然合法）；认不出年份返回 None 跳过闸
    _first = (d.get("first_air_date") or "")[:4]
    _last = (d.get("last_air_date") or "")[:4] or _first
    years = (int(_first), int(_last)) if _first.isdigit() else None
    rows, seen = [], set()
    for t in titles[:3]:
        for r in PS.search(t):
            if r["name"] and r["id"] not in seen:
                seen.add(r["id"])
                rows.append(r)
    ranked, why = rank(rows, season, ep, max_gb, min_seeds, titles, years)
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
