#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""id_learn.py —— 从用户人工纠正的认片样本里学习，增强自动识片。

用法（用户给"片名=TMDB_ID"，一行一个或空格分隔）：
    python3 id_learn.py "午夜车库=123456" "他在看着你=789012"
    python3 id_learn.py --file corrections.txt      # 从文件读
    python3 id_learn.py --show                       # 看已学样本
    python3 id_learn.py --stats                      # 看规则归类分布

做三件事：
  1. 对每个样本，查 TMDB 详情+别名，判断"旧判据为什么没认出"，归类 rule：
       alias_exact      中文名 == 某个 TMDB 别名（旧判据没拉别名）
       title_contains   本片名与候选名双向包含（旧判据只认全等）
       original_exact   中文名 == 原名（如 India favolosa）
       runtime_year     标题对不上，但年差0+片长≤3 且搜索唯一（强锚）
       manual_only      TMDB 无可靠对应（纯人工兜底，记 id 供直接命中）
  2. 写学习样本库 cache/id_learn.json（片名规范化 → {tmdb, title, rule, date, runtime, by}）
  3. id_match.py 认片时先查此库：命中即最高可信直接认（不再走规则）

样本库是"越用越准"的资产：用户纠正过的片永不再问，且 rule 分布告诉
我们该优先扩哪条规则。
"""
import argparse
import json
import os
import re
import sys
import time

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
import tgpipe as TP  # noqa: E402

STORE = os.path.join(HERE, "cache", "id_learn.json")


def norm(s):
    return re.sub(r"[^0-9a-z\u4e00-\u9fff]+", "", (s or "").lower())


def load():
    try:
        return json.load(open(STORE, encoding="utf-8"))
    except Exception:
        return {}


def save(d):
    os.makedirs(os.path.dirname(STORE), exist_ok=True)
    tmp = STORE + ".tmp"
    json.dump(d, open(tmp, "w", encoding="utf-8"), ensure_ascii=False, indent=1)
    os.replace(tmp, STORE)


def tmdb_detail(tid):
    d = TP.http_json("%s/movie/%s?language=zh-CN" % (TP.TMDB_API, tid), TP.TMDB_TK) or {}
    aliases = []
    try:
        al = TP.http_json("%s/movie/%s/alternative_titles?language=zh-CN"
                          % (TP.TMDB_API, tid), TP.TMDB_TK) or {}
        ts = al.get("titles") or []
        if isinstance(ts, list):
            aliases = [x.get("title") for x in ts if isinstance(x, dict)]
    except Exception:
        pass
    return d, aliases


def classify(name, d, aliases):
    """判断旧判据为什么没认出这部，归类 rule。"""
    n = norm(name)
    title = norm(d.get("title"))
    orig = norm(d.get("original_title"))
    alias_n = [norm(a) for a in aliases if a]
    if n in alias_n or any(n in a or a in n for a in alias_n if len(a) >= 3 and len(n) >= 3):
        return "alias_exact"
    if n == orig or (len(n) >= 3 and (n in orig or orig in n)):
        return "original_exact"
    if n == title or (len(n) >= 3 and (n in title or title in n)):
        return "title_contains"
    return "manual_only"


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("pairs", nargs="*", help='片名=TMDB_ID，如 "午夜车库=123456"')
    ap.add_argument("--file", help="从文件读，每行一个 片名=ID")
    ap.add_argument("--show", action="store_true")
    ap.add_argument("--stats", action="store_true")
    a = ap.parse_args()

    store = load()
    if a.show:
        for k, v in store.items():
            print("%-28s → %-9s %-14s %s" %
                  (v["name"][:28], v["tmdb"], v.get("rule", "?"), v.get("title", "")))
        print("共 %d 条" % len(store))
        return 0
    if a.stats:
        from collections import Counter
        c = Counter(v.get("rule", "?") for v in store.values())
        print("学习样本 %d 条，规则分布：" % len(store))
        for k, n in c.most_common():
            print("  %-16s %d" % (k, n))
        return 0

    specs = list(a.pairs)
    if a.file:
        for ln in open(a.file, encoding="utf-8"):
            ln = ln.strip()
            if ln and not ln.startswith("#"):
                specs.append(ln)
    if not specs:
        print("用法: id_learn.py '片名=ID' ... | --show | --stats")
        return 1

    added = 0
    for spec in specs:
        m = re.search(r"(?:themoviedb\.org/movie/|tmdb[:=])?(\d+)", spec.split("=")[-1])
        tid = int(m.group(1)) if m else 0
        name = spec.partition("=")[0].strip()
        if not name or not tid:
            print("  ✘ 解析失败: %s" % spec[:50])
            continue
        d, aliases = tmdb_detail(tid)
        if not d:
            print("  ✘ TMDB 查不到 id=%d（%s）" % (tid, name))
            continue
        rule = classify(name, d, aliases)
        key = norm(name)
        store[key] = {"name": name, "tmdb": tid, "title": d.get("title"),
                      "orig": d.get("original_title"), "date": (d.get("release_date") or "")[:10],
                      "runtime": d.get("runtime"), "rule": rule,
                      "aliases": aliases[:8], "by": "user", "ts": int(time.time())}
        added += 1
        print("  ✔ %-24s → %-8d %-16s [%s]" % (name[:24], tid, (d.get("title") or "")[:16], rule))
    save(store)
    print("已学习 %d 条，样本库共 %d 条 → %s" % (added, len(store), STORE))
    return 0


if __name__ == "__main__":
    sys.exit(main())
