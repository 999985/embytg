#!/usr/bin/env python3
"""naming_audit.py —— 按 Emby 官方命名规范体检库内文件（只读，不改动）。

规范来源（2026-12-09 抓取官方文档）：
  电影   https://emby.media/support/articles/Movie-Naming.html
    · 每部电影一个独立文件夹：`Movies/<分类>/<片名 (年) [{id}]/<片名 (年) [{id}].mp4`
    · 分类目录（我们用的 <库>）官方允许，不算违规
    · 多版本：必须同处该电影文件夹，且文件名 = 文件夹名 + " - " + 版本
      例 `300 (2006)/300 (2006) - 4K.mkv`，最多 8 个版本
  剧集   https://emby.media/support/articles/TV-Naming.html
    · `TV/<剧名 (年)>/Season 1/<剧名 S01E01>.mp4`
    · ID 标签支持 {tmdb=xxxx} / [tmdbid=xxxx] 等
  字幕   https://emby.media/support/articles/Subtitles.html
    · 与视频同名：`<视频名>.srt` / `<视频名>.<lang>.srt`
    · 修饰词：.default / .forced（或 .foreign）/ .sdh
    · 格式：ass srt ssa sub/idx vtt

输出：每类违规计数 + 样例 + 风险等级（改不动的标出来）。
用法：python3 naming_audit.py [--json]
"""
import argparse
import json
import os
import re
import sqlite3
import sys
import time

DB = "/opt/embytg/pipeline/tg.db"
MNT = "/opt/embytg/mnt/embytg"
BASE = "/opt/embytg/pipeline/logs/naming_baseline.json"

# per-title 迁移会让同一文件的 rel 变形，比对键用与 invariant_audit 同一套归一函数，
# 免得「文件没变、路径变了」被报成新增违例（2026-12-09 实测 A2 精确互换 3+3）。
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
try:
    from invariant_audit import norm_key as _norm_key
except Exception:                                              # noqa: BLE001
    def _norm_key(rel):
        return rel
ISO2 = {"zh", "en", "ja", "ko", "fr", "de", "es", "ru", "it", "pt", "th", "vi", "ar"}
ISO3 = {"zho", "chi", "eng", "jpn", "kor", "fra", "fre", "deu", "ger", "spa",
        "rus", "ita", "por", "tha", "vie", "ara", "cht", "chs"}


def rows(genre=None):
    con = sqlite3.connect("file:%s?mode=ro" % DB, uri=True, timeout=30)
    if genre:
        r = con.execute("select rel, kind from resource_state where rel like ?",
                        ("Movies/%s/%%" % genre,)).fetchall()
    else:
        r = con.execute("select rel, kind from resource_state").fetchall()
    con.close()
    return r


def check_movie(rel):
    """返回违规码或 None。rel 形如 Movies/科幻片/片名 (年) {tmdb=N} - 1080p.mp4"""
    parts = rel.split("/")
    bad = []
    if len(parts) < 3:
        return ["M_folder_depth"]
    fname = parts[-1]
    parent = parts[-2]
    if not re.search(r"\(\d{4}\)", parent) and "{tmdb=" not in parent:
        # 父目录是分类库（科幻片），说明没有 per-title 文件夹
        bad.append("M_no_title_folder")
        return bad
    stem = os.path.splitext(fname)[0]
    base = re.sub(r" - .+$", "", stem)
    if base != parent:
        bad.append("M_file_not_matching_folder")
    return bad or None


def check_episode(rel):
    parts = rel.split("/")
    bad = []
    if len(parts) < 4:
        return ["T_folder_depth"]
    fname = parts[-1]
    season_dir = parts[-2]
    series_dir = parts[-3]
    if not re.match(r"^Season \d{1,2}$", season_dir, re.I):
        bad.append("T_season_dir")
    if not re.search(r"\(\d{4}\)", series_dir):
        bad.append("T_no_year_in_series")
    if not re.search(r"S\d{1,2}E\d{1,3}", fname, re.I):
        bad.append("T_no_sexexx")
    stem = os.path.splitext(fname)[0]
    if not stem.startswith(series_dir.split(" (")[0]):
        bad.append("T_name_mismatch")
    return bad or None


_DIR_CACHE = {}


def _listdir(d):
    if d in _DIR_CACHE:
        return _DIR_CACHE[d]
    try:
        _DIR_CACHE[d] = os.listdir(d)
    except OSError:
        _DIR_CACHE[d] = []
    return _DIR_CACHE[d]


def subtitle_issues(rel, fname):
    """检查同目录字幕文件命名（只统计明显违规的）。目录只列一次，FUSE 上很慢。"""
    d = os.path.dirname(os.path.join(MNT, rel))
    stem = os.path.splitext(fname)[0]
    bad = []
    names = _listdir(d)
    if not names:
        return bad
    for n in names:
        low = n.lower()
        if not low.endswith((".srt", ".ass", ".ssa", ".vtt", ".idx", ".sub")):
            continue
        base = n[: -len(os.path.splitext(n)[1])]
        if not base.startswith(stem):
            bad.append("S_name_mismatch")
            continue
        tail = base[len(stem):].lstrip(".")
        for tok in [t for t in tail.split(".") if t]:
            tl = tok.lower()
            if tl in ("default", "forced", "foreign", "sdh"):
                continue
            if re.fullmatch(r"[a-z]{2,3}", tl) and (tl in ISO2 or tl in ISO3):
                continue
            if re.fullmatch(r"[A-Za-z]+", tok):      # English / Spanish 这类全名，官方允许
                continue
            bad.append("S_bad_lang_tag:%s" % tok[:8])
    return bad


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--json", action="store_true")
    ap.add_argument("--limit", type=int, default=5)
    ap.add_argument("--genre", default="", help="只体检 Movies/<genre>/ 下的条目")
    ap.add_argument("--no-write", action="store_true", help="不动基线")
    a = ap.parse_args()

    genre = (a.genre or "").strip().strip("/")
    counts, samples, keys = {}, {}, {}
    rows_all = rows(genre or None)
    for rel, kind in rows_all:
        fname = os.path.basename(rel)
        bad = check_movie(rel) if kind == "movie" else check_episode(rel)
        bad = list(bad or [])
        bad += subtitle_issues(rel, fname)
        for b in bad:
            counts[b] = counts.get(b, 0) + 1
            keys["%s\t%s" % (b, _norm_key(rel))] = rel
            if len(samples.setdefault(b, [])) < a.limit:
                samples[b].append(rel)

    # 增量对比：只报相对基线的「新增」，存量不重复吵（用户口径：不要从海里找错误）
    old = {}
    if not genre:
        try:
            old = json.load(open(BASE, encoding="utf-8"))
            old = {k: v for k, v in old.items() if k != "_meta"}
        except Exception:                                        # noqa: BLE001
            old = {}
    new_keys = {k: rel for k, rel in keys.items() if k not in old}
    gone = len(old) - (len(keys) - len(new_keys))

    if a.json:
        print(json.dumps({"genre": genre, "counts": counts, "samples": samples,
                          "new": {k.split("\t")[0]: sum(1 for x in new_keys if x.split("\t")[0] == k.split("\t")[0]) for k in new_keys},
                          "new_total": len(new_keys), "fixed": max(gone, 0)},
                         ensure_ascii=False, indent=1))
    else:
        print("=== 命名规范体检（官方文档口径）%s ===" % (("· " + genre) if genre else ""))
        for k in sorted(counts, key=lambda x: -counts[x]):
            nn = sum(1 for x in new_keys if x.split("\t")[0] == k)
            print("  %-26s %5d  新增 %3d" % (k, counts[k], nn))
            for s in [new_keys[x] for x in sorted(new_keys) if x.split("\t")[0] == k][:2]:
                print("      ↑ %s" % s[-88:])
        print("  合计条目: %d  新增违例: %d  已修: %d" % (len(rows_all), len(new_keys), max(gone, 0)))

    if not a.no_write and not genre:
        payload = {k: v for k, v in keys.items()}
        payload["_meta"] = {"at": time.strftime("%F %T"), "total": len(keys)}
        os.makedirs(os.path.dirname(BASE), exist_ok=True)
        tmp = BASE + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(payload, f, ensure_ascii=False, indent=1)
        os.replace(tmp, BASE)
    return 0


if __name__ == "__main__":
    sys.exit(main())
