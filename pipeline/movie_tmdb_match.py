#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""movie_tmdb_match.py —— 给「台账里没有 tmdb id」的电影补 ID（只补能确定的）。

背景（2026-11-30，E253）：全库 101 部电影 `resource_state.tmdb = 0`，其中
  · 4 部文件名里就写着 `[tmdbid-N]`（解析没落库，纯 bug）
  · 97 部完全没有 ID（要按片名+年份去 TMDB 认）

认片规则（三条都满足才自动落库，否则只出候选给人看）：
  1. 片名规范化后**完全相等**（tgpipe.norm_title，去掉标点/空格/繁简差异之外的全等）
  2. 年份差 ≤ 1（原片名常常差一年，例如跨年上映）
  3. TMDB 返回的是电影（tmdb_search 内部已按 kind=movie 查）

用法：
    python3 movie_tmdb_match.py                  # 只出清单，不改库
    python3 movie_tmdb_match.py --apply          # 高置信度的直接落库
    python3 movie_tmdb_match.py --json out.json  # 落清单
"""
from __future__ import annotations

import argparse
import json
import os
import re
import sqlite3
import sys
import time

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)

import tgpipe as TP          # noqa: E402

DB = os.path.join(HERE, "tg.db")
RE_YEAR = re.compile(r"\((\d{4})\)")
RE_TMDB = re.compile(r"\[tmdbid-(\d+)\]", re.I)


def parse_rel(rel):
    """从 Movies/<分类>/<片名> (<年>) [ - 画质].<ext> 里取 (片名, 年)。"""
    base = os.path.basename(rel)
    m = RE_YEAR.search(base)
    year = int(m.group(1)) if m else 0
    title = base[:m.start()].strip() if m else os.path.splitext(base)[0]
    title = re.sub(r"\s*\[tmdbid-\d+\]", "", title, flags=re.I).strip()
    # 没有年份的片名里会残留 " - 1080p"，必须剥掉，否则搜不到
    title = re.sub(r"\s*-\s*(2160p|1080p|720p|SD|4K|HDR)\b.*$", "", title,
                   flags=re.I).strip()
    return title, year


def _db():
    return sqlite3.connect(DB, timeout=30)


def find_missing():
    con = sqlite3.connect("file:%s?mode=ro" % DB, uri=True, timeout=20)
    try:
        return con.execute(
            "select rel, coalesce(tmdb,0) from resource_state "
            "where kind='movie' and coalesce(tmdb,0)=0 order by rel").fetchall()
    finally:
        con.close()


def confidence(got_name, got_year, want_title, want_year):
    """返回 (等级, 说明)。auto = 可以自动落库。"""
    if not got_name:
        return "none", "TMDB 无结果"
    same = TP.norm_title(got_name) == TP.norm_title(want_title)
    dy = abs((got_year or 0) - (want_year or 0)) if (got_year and want_year) else 99
    if same and dy <= 1:
        return "auto", "片名全等、年份差 %d" % dy
    if same:
        return "review", "片名全等但年份差 %d 年" % dy
    return "review", "片名不一致"


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--apply", action="store_true")
    ap.add_argument("--json", default="")
    ap.add_argument("--sleep", type=float, default=1.2)
    a = ap.parse_args()

    rows = find_missing()
    print("  台账缺 tmdb 的电影: %d 部" % len(rows))
    out, n_auto, n_review = [], 0, 0
    for rel, _ in rows:
        base = os.path.basename(rel)
        fixed = None
        m = RE_TMDB.search(base)
        if m:                                   # 文件名自带 ID，直接采信
            fixed = {"id": int(m.group(1)), "name": parse_rel(rel)[0],
                     "year": parse_rel(rel)[1], "conf": "auto", "why": "文件名自带 tmdbid"}
        else:
            title, year = parse_rel(rel)
            got = TP.tmdb_search("movie", title, year)
            # 中文片名常见「双名并列」（细骨旅店 小骨头旅馆 / 谋杀干预组第一案 命中第一案），
            # 整串搜不到时按分隔符拆开逐个试；仍找不到才判 none。
            if not got:
                for _part in re.split(r"[\s，,、:：/]+", title):
                    _part = _part.strip()
                    if len(_part) < 2 or _part == title:
                        continue
                    got = TP.tmdb_search("movie", _part, year)
                    time.sleep(a.sleep * 0.5)
                    if got:
                        break
            if got and not got.get("err"):
                lvl, why = confidence(got.get("name"), got.get("year"), title, year)
                fixed = {"id": got.get("id"), "name": got.get("name"),
                         "year": got.get("year"), "conf": lvl, "why": why,
                         "want": title, "want_year": year}
            else:
                fixed = {"id": 0, "name": "", "year": 0, "conf": "none",
                         "why": (got or {}).get("err") or "无结果",
                         "want": title, "want_year": year}
            time.sleep(a.sleep)
        fixed["rel"] = rel
        out.append(fixed)
        if fixed["conf"] == "auto":
            n_auto += 1
        else:
            n_review += 1
            print("    [%s] %-44s → %s (%s) %s" % (
                fixed["conf"], os.path.basename(rel)[:44],
                str(fixed.get("name"))[:22], fixed.get("year") or "?",
                fixed.get("why")))
    print("  可自动落库 %d 部 / 需人工确认 %d 部" % (n_auto, n_review))

    if a.apply and n_auto:
        con = _db()
        try:
            n = 0
            for x in out:
                if x["conf"] != "auto" or not x.get("id"):
                    continue
                n += con.execute(
                    "update resource_state set tmdb=? where rel=? and coalesce(tmdb,0)=0",
                    (int(x["id"]), x["rel"])).rowcount
            con.commit()
            print("  已落库 %d 条（只写空值，不覆盖）" % n)
        finally:
            con.close()

    if a.json:
        with open(a.json, "w", encoding="utf-8") as f:
            json.dump({"generated_at": int(time.time()), "items": out},
                      f, ensure_ascii=False, indent=1)
        print("  清单已写入 %s" % a.json)


if __name__ == "__main__":
    main()
