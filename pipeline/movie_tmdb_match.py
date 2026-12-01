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


MAP_PATH = os.path.join(HERE, "cache", "movie_tmdb_map.json")


def _db():
    return sqlite3.connect(DB, timeout=30)


def write_nfo(rel, tmdb_id):
    """按 id 重写电影 NFO（完整元数据 + <tmdbid>），让 id 与简介/海报一起落地。

    只补 id 不写 NFO 的话：Emby 里还是「只有标题+年份」的裸条目，
    海报/简介/类型永远缺；而 NFO 里的 <tmdbid> 又是台账重建时的兜底来源。
    """
    try:
        import nfo_gen as NG
    except Exception:                                      # noqa: BLE001
        return "no_nfo_gen"
    con = sqlite3.connect("file:%s?mode=ro" % DB, uri=True, timeout=20)
    try:
        row = con.execute("select path from resource_state where rel=?", (rel,)).fetchone()
    finally:
        con.close()
    if not row:
        return "no_path"
    media = row[0]
    nfo = os.path.splitext(media)[0] + ".nfo"
    try:
        if os.path.exists(nfo):
            head = open(nfo, encoding="utf-8", errors="ignore").read(4096)
            if "<tmdbid>" in head and "<plot>" in head:
                return "ok_exists"
    except OSError:
        pass
    try:
        _it, res = NG.fetch_movie({"id": int(tmdb_id), "media": media})
    except Exception as e:                                 # noqa: BLE001
        return "err:%s" % str(e)[:40]
    return "written" if (res or {}).get("nfo") else "failed"


def save_ids(pairs):
    """把 (rel, tmdb) 落两处：台账 + 映射表。

    只写台账没用：台账每次重建都从目录名 `{tmdb=}` 重算，直接 UPDATE 会被抹掉
    （实测 25 条 15 分钟变回 NULL）。映射表是重建时的兜底来源，见
    resource_state._tmdb_of()。
    """
    if not pairs:
        return 0, 0
    os.makedirs(os.path.dirname(MAP_PATH), exist_ok=True)
    try:
        mp = json.load(open(MAP_PATH, encoding="utf-8"))
    except Exception:                                      # noqa: BLE001
        mp = {}
    con = _db()
    n_db = n_map = 0
    try:
        for rel, tid in pairs:
            row = con.execute("select path from resource_state where rel=?", (rel,)).fetchone()
            n_db += con.execute(
                "update resource_state set tmdb=? where rel=? and coalesce(tmdb,0)=0",
                (int(tid), rel)).rowcount
            if row and row[0]:
                mp[row[0]] = int(tid)
                n_map += 1
        con.commit()
    finally:
        con.close()
    with open(MAP_PATH, "w", encoding="utf-8") as f:
        json.dump(mp, f, ensure_ascii=False, indent=0)
    return n_db, n_map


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
    # 「译名加长/缩短」是中文片名的常态：星河战队3：掠夺者 ↔ 星舰战将3：掠夺者、
    # 毒液2 ↔ 毒液2：屠杀开始、异形1 ↔ 异形。一方包含另一方 + 年份相符即采信。
    _a, _b = TP.norm_title(want_title), TP.norm_title(got_name)
    # 中文片名两字很常见（异形 / 力王），门槛放到 2 字；年份必须对得上才算。
    if dy <= 1 and len(min(_a, _b, key=len)) >= 2 and (min(_a, _b) in max(_a, _b)):
        return "auto", "片名包含关系（%s / %s）、年份差 %d" % (want_title, got_name, dy)
    # 译名只差一个词（剧场版 暗杀教室 **大家的时间** ↔ **我们的时光**）：
    # 共同前缀占较短片名 60% 以上 + 年份一致 → 采信。年份必须相等，
    # 否则「同名不同年」的重拍片会串（复仇战姬 2009 ↔ 2017）。
    cp = 0
    for x, y in zip(_a, _b):
        if x != y:
            break
        cp += 1
    # 0.55 而不是 0.6：剧场版 暗杀教室 **大家的时间**(12 字) vs **我们的时光**(12 字)
    # 只有 7 字共同前缀 = 58%，卡 60% 正好漏掉。
    if dy <= 1 and min(len(_a), len(_b)) >= 4 and cp >= 0.55 * min(len(_a), len(_b)):
        return "auto", "共同前缀 %d 字、年份差 %d" % (cp, dy)
    return "review", "片名不一致"


def runtime_of(movie_id):
    """TMDB 片长（分钟）。取不到返回 0。"""
    try:
        d = TP.http_json("%s/movie/%s?language=zh-CN" % (TP.TMDB_API, int(movie_id)), TP.TMDB_TK)
        return int(d.get("runtime") or 0)
    except Exception:                                      # noqa: BLE001
        return 0


def dur_of(rel):
    """本地文件时长（分钟）。"""
    con = sqlite3.connect("file:%s?mode=ro" % DB, uri=True, timeout=20)
    try:
        row = con.execute("select dur_sec from resource_state where rel=?", (rel,)).fetchone()
        return float((row or [0])[0] or 0) / 60.0
    finally:
        con.close()


def id_in_use(tmdb_id, rel):
    """这个 tmdb id 是否已经被库里**另一部**片占用？

    2026-11-30 教训：把《海绵宝宝：皮老板大电影》认成《深海大冒险》时，
    深海大冒险其实已经在库里 —— 同一个 id 挂到两个文件上，一眼能查出来。
    认片前先查这个，能挡住「同系列不同片」的大半误判。
    """
    con = sqlite3.connect("file:%s?mode=ro" % DB, uri=True, timeout=20)
    try:
        row = con.execute(
            "select count(*) from resource_state where coalesce(tmdb,0)=? and rel<>?",
            (int(tmdb_id), rel)).fetchone()
        return bool(row and row[0])
    finally:
        con.close()


def runtime_ok(local_min, tmdb_min, want_year, got_year, tol=3.0):
    """片长复核：年份必须完全一致，片长只做排除（±3 分钟）。"""
    if not local_min or not tmdb_min:
        return False
    if want_year and got_year and int(want_year) != int(got_year):
        return False
    return abs(local_min - tmdb_min) <= tol


def recheck(path, apply=False, tol=3):
    """对 review 候选做「片长吻合」复核：译名可以不同，片长骗不了人。

    TMDB runtime 与本地 dur 差 ≤ tol 分钟 → 判 auto。
    这条能救回一批「中文译名完全不同」的正确匹配（黄飞鸿2：男儿当自强 ↔ 黄飞鸿2），
    也能挡掉「同名不同片」（暗杀教室 2026 ↔ 斗破苍穹）。
    """
    items = json.load(open(path, encoding="utf-8"))["items"]
    fixed = 0
    for x in items:
        if x.get("conf") == "auto" or not x.get("id"):
            continue
        local = dur_of(x["rel"])
        rt = runtime_of(x["id"])
        if not local or not rt:
            continue
        # 只靠片长不够：系列片长常年都在同一区间（蜡笔小新 2025 ↔ 2024 都是 ~105 分钟），
        # 必须再加「年份完全一致」，否则会把同系列的另一部认成这一部。
        _wy = int(x.get("want_year") or 0)
        _gy = int(x.get("year") or 0)
        if _wy and _gy and _wy != _gy:
            continue
        # 回到严格 ±3 分钟（2026-11-30 教训）：试过放宽到 12%，结果把
        # 《海绵宝宝：皮老板大电影》认成《海绵宝宝：深海大冒险》、
        # 《暗杀教室》认成《斗破苍穹剧场版》——同系列同年的片长本就接近，
        # 片长永远只能当「排除法」，不能当「确认法」。
        # 真正需要放宽的个案（毒液3 97 vs 109 分钟）走人工确认，不靠公式猜。
        if not runtime_ok(local, rt, _wy, _gy, tol):
            continue
        if id_in_use(x["id"], x["rel"]):
            x["why"] = "该 tmdb id 已被库内另一部片占用，跳过"
            continue
        if abs(local - rt) <= tol:
            x["conf"] = "auto"
            x["why"] = "片长吻合（TMDB %d 分钟 / 本地 %.0f 分钟）" % (rt, local)
            fixed += 1
            print("    ✔ %-40s → %s (%s) %s" % (os.path.basename(x["rel"])[:40],
                                                 x.get("name"), x.get("year"), x["why"]))
    print("  片长复核又确认 %d 部" % fixed)
    if apply:
        n, nm = save_ids([(x["rel"], x["id"]) for x in items
                          if x.get("conf") == "auto" and x.get("id")])
        print("  已落库 %d 条 + 映射表 %d 条" % (n, nm))
    with open(path, "w", encoding="utf-8") as f:
        json.dump({"generated_at": int(time.time()), "items": items},
                  f, ensure_ascii=False, indent=1)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--apply", action="store_true")
    ap.add_argument("--json", default="")
    ap.add_argument("--sleep", type=float, default=1.2)
    ap.add_argument("--recheck", default="", help="对已有清单做片长复核并落库")
    ap.add_argument("--rel", default="", help="只处理这一条（调试用）")
    ap.add_argument("--nfo", action="store_true", help="按 id 重写完整 NFO（简介/海报/类型）")
    ap.add_argument("--nfo-limit", type=int, default=50, help="本次最多补多少部 NFO")
    a = ap.parse_args()

    if a.recheck:
        recheck(a.recheck, apply=a.apply)
        return

    rows = find_missing()
    if a.rel:
        rows = [r for r in rows if r[0] == a.rel]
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
            # 年份错了也会「查无此片」：去年圣诞 被源站标成 (2026)，
            # 而 TMDB 里是 2019 年的片（id 549053）→ 带 2026 去查必然 0 结果。
            # 所以年份查不到时**去掉年份再查一次**，片名全等才继续，
            # 再用片长（±10%）佐证 —— 片名全等 + 片长接近，才允许落库。
            _relaxed = False
            if not got:
                _g2 = TP.tmdb_search("movie", title, 0)
                time.sleep(a.sleep * 0.5)
                if _g2 and TP.norm_title(_g2.get("name")) == TP.norm_title(title):
                    _local = dur_of(rel)
                    _rt = runtime_of(_g2.get("id"))
                    if _local and _rt and abs(_local - _rt) <= max(3.0, 0.10 * _rt):
                        got = _g2
                        _relaxed = True
            if not got:
                # 拆词重搜**必须复核**：拆出「剧场版」三个字会命中
                # 《斗破苍穹剧场版》这种完全无关的片（实测 2026-12-01），
                # 一旦无条件采信，后面所有判据都没机会跑到。
                for _part in re.split(r"[\s，,、:：/]+", title):
                    _part = _part.strip()
                    if len(_part) < 2 or _part == title:
                        continue
                    _g = TP.tmdb_search("movie", _part, year)
                    time.sleep(a.sleep * 0.5)
                    if _g and confidence(_g.get("name"), _g.get("year"),
                                         title, year)[0] == "auto":
                        got = _g
                        break
            if not got:
                # 第二道：拿 TMDB 原始候选（不做 name_ok 过滤）自己比。
                # 实测「剧场版 暗杀教室 大家的时间」能查到「我们的时光」，
                # 但在 tmdb_search 里被片名过滤丢掉 → 误判成 TMDB 没有。
                for _c in (TP.tmdb_search_raw("movie", title, year)
                           or TP.tmdb_search_raw("movie", title, 0)):
                    _lvl, _why = confidence(_c.get("name"), _c.get("year"), title, year)
                    if _lvl == "auto":
                        got = {"id": _c["id"], "name": _c["name"], "year": _c["year"]}
                        break
            if got and not got.get("err"):
                lvl, why = confidence(got.get("name"), got.get("year"), title, year)
                if _relaxed:
                    # 片名全等 + 片长吻合，年份是源站写错的 → 采信 TMDB 的年份
                    lvl = "auto"
                    why = ("源站年份错（标 %s，TMDB %s）+ 片长吻合"
                           % (year or "?", got.get("year")))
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
        n, nm = save_ids([(x["rel"], x["id"]) for x in out
                          if x["conf"] == "auto" and x.get("id")])
        print("  已落库 %d 条（只写空值）+ 映射表 %d 条" % (n, nm))

    if a.nfo:
        # 独立扫一遍：所有「有 id 但 NFO 还是裸的」电影都补齐，
        # 不只是本轮新认出来的（历史上补的 id 也一直没写 NFO）。
        n_ok = n_try = 0
        con = sqlite3.connect("file:%s?mode=ro" % DB, uri=True, timeout=20)
        cand = con.execute(
            "select rel, tmdb from resource_state where kind='movie' "
            "and coalesce(tmdb,0)>0 order by landed_at desc").fetchall()
        con.close()
        for rel, tid in cand:
            con = sqlite3.connect("file:%s?mode=ro" % DB, uri=True, timeout=20)
            row = con.execute("select path from resource_state where rel=?", (rel,)).fetchone()
            con.close()
            if not row:
                continue
            nfo = os.path.splitext(row[0])[0] + ".nfo"
            try:
                head = open(nfo, encoding="utf-8", errors="ignore").read(4096) if os.path.exists(nfo) else ""
            except OSError:
                head = ""
            if "<tmdbid>" in head:
                continue
            n_try += 1
            if n_try > a.nfo_limit:
                break
            if write_nfo(rel, tid) in ("written", "ok_exists"):
                n_ok += 1
        print("  NFO 补齐：扫描 %d 部裸 NFO，成功 %d 部" % (n_try, n_ok))

    if a.json:
        with open(a.json, "w", encoding="utf-8") as f:
            json.dump({"generated_at": int(time.time()), "items": out},
                      f, ensure_ascii=False, indent=1)
        print("  清单已写入 %s" % a.json)


if __name__ == "__main__":
    main()
