#!/usr/bin/env python3
"""dedupe_movies.py —— 同一部电影多份文件时留最优、其余直接删。

用户 2026-11-19：「机器人这个有点问题 很多结果有两部电影甚至更多」。
根因：电影的去重键没统一 —— 机器人转存落地成 `片名 (年) {tmdb=N} - 1080p.mp4`，
源站下载落地成 `片名 (年) [tmdbid-N].mkv` 或 `片名 (年) {tmdb=N} [2160p][H.265]…`，
三种写法同一部片互相认不出，于是一部片进三条。

本脚本按 **tmdb id 优先**（三种写法都能抽出来）+ 片名年份兜底分组，
每组保留**分辨率档最高、同档体积最大**的一份（`_better_key`），其余走 drop_old 五处清理。

口径（2026-12-12 指挥官，E513，与 C6 统一成一份判据）：
    **合法多版本不删**，只收「真重复」。判定不在这里写第二份，直接调
    `invariant_audit.classify_identity_group`（C6/A7 同一函数）：
      · 同目录、档位不同（1080p + 2160p 并存）→ version，保留
      · 同目录、同档但带 ` HQ` 且码率 ≥1.3×（假 4K 换真 4K）→ version，保留
      · 跨目录同 tmdb（错挂/重复下载）、同档同码率、档位不可知 → dup，收掉
    以前这里「同片多文件一律删」，把用户口径「高画质并存、低画质不删」
    在生产里做成了相反的事实。

用法：
    python3 dedupe_movies.py --dry-run
    python3 dedupe_movies.py --limit 10 --apply
    python3 dedupe_movies.py --apply
"""
import argparse
import collections
import os
import re
import sqlite3
import subprocess
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
import invariant_audit as IA                                   # noqa: E402  C6 同一判据

DB = os.path.join(HERE, "tg.db")


def tmdb_of(rel):
    for pat in (r"\{tmdb=(\d+)\}", r"\[tmdbid-(\d+)\]", r"tmdb=(\d+)"):
        m = re.search(pat, rel)
        if m:
            return m.group(1)
    return ""


def label_of(name):
    n = name.lower()
    if "2160" in n or "4k" in n:
        return "2160p"
    if "1080" in n:
        return "1080p"
    if "720" in n:
        return "720p"
    return "sd"


_TIER = {"2160p": 3, "1080p": 2, "720p": 1, "sd": 0}


def _better_key(i):
    """保留谁：先分辨率档，再体积（同档体积≈码率），最后时长。

    2026-11-28 日终实测：原来直接用 `best_pick.rank_candidates`，它按体积打分，
    于是《门徒 (2007)》留了 2185MB 的 720p —— **把 1080p 删掉留 720p**，与用户
    「能上最高画质就上最高画质、低画质不删」的红线正好相反。体积只能同档内比。
    """
    return (_TIER.get(i["label"], 0), i["size"] or 0, i["duration"] or 0)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--apply", action="store_true")
    ap.add_argument("--dry-run", action="store_true")
    ap.add_argument("--limit", type=int, default=0)
    a = ap.parse_args()

    con = sqlite3.connect("file:%s?mode=ro" % DB, uri=True, timeout=25)
    rows = con.execute("select rel, size, dur_sec, width, height, vcodec "
                       "from resource_state where kind='movie'").fetchall()
    con.close()

    groups = collections.defaultdict(list)
    for rel, size, dur, w, h, vc in rows:
        tid = tmdb_of(rel)
        if tid:
            key = ("tmdb", tid)
        else:
            m = re.match(r"^(.*?)\s*\((\d{4})\)", os.path.basename(rel))
            key = ("name", (m.group(1).strip(), m.group(2))) if m else ("one", rel)
        groups[key].append({"rel": rel, "size": size or 0, "duration": dur or 0,
                            "vcodec": vc or "", "width": w or 0, "height": h or 0,
                            "label": label_of(os.path.basename(rel))})

    multi = {k: v for k, v in groups.items() if len(v) > 1}
    # 口径统一（E513）：合法多版本（同目录高低画质并存 / ` HQ` 真 4K 换假 4K）
    # 由 C6 的同一判据认出，不删；只收真重复（跨目录同 tmdb、同档同码率、档位不可知）。
    def _cls(items):
        return IA.classify_identity_group(
            [(i["rel"], i["width"], i["height"], i["size"], i["duration"]) for i in items])

    legal = {k: v for k, v in multi.items() if _cls(v) == "version"}
    dups = {k: v for k, v in multi.items() if k not in legal}
    print("  同片多版本 %d 组（合法多版本 %d 组保留），可删 %d 个真重复"
          % (len(multi), len(legal), sum(len(v) - 1 for v in dups.values())))
    for key in sorted(legal):
        print("  保留 %-34s：合法多版本 %d 份（C6 同判据，不删）"
              % (os.path.basename(legal[key][0]["rel"])[:34], len(legal[key])))
    done = 0
    freed = 0
    for key in sorted(dups, key=lambda k: -len(dups[k])):
        if a.limit and done >= a.limit:
            break
        items = dups[key]
        ranked = sorted(items, key=_better_key, reverse=True)
        if not ranked:
            continue
        win = ranked[0]
        keep = win["rel"]
        kill = [i for i in items if i["rel"] != keep]
        print("  留 %-34s %5dMB，删 %d 个" % (os.path.basename(keep)[:34],
              next(i["size"] for i in items if i["rel"] == keep) / 1e6, len(kill)))
        if not a.apply:
            done += 1
            continue
        for k in kill:
            subprocess.run([sys.executable, os.path.join(HERE, "drop_old.py"),
                            "--path", k["rel"], "--force"], capture_output=True, text=True, timeout=300)
            freed += k["size"]
        done += 1
    print("  处理 %d 组%s%s" % (done, "，释放 %.1fGB" % (freed / 1e9) if a.apply else "",
                               "" if a.apply else "（dry-run）"))
    return 0


if __name__ == "__main__":
    sys.exit(main())
