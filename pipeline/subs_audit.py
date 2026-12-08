#!/usr/bin/env python3
"""subs_audit.py —— 真实字幕覆盖统计（区分内封 / 外挂）。

2026-12-09 用户纠正：「字幕很多都是内封的，我没碰到没有字幕的」。
此前台账里的「有字幕 4231 / 25018 = 16.9%」只统计了**外挂侧车**，
完全没算容器内的内封字幕轨 —— 抽样 60 条实测：内封 26 / 仅外挂 0 / 无 34，
也就是说真实覆盖率远高于 16.9%，而且主力是内封。

本脚本从 Emby 的 MediaStreams 读真实字幕轨（Emby 已扫描过，权威），落表：
    subs_emb(item_id TEXT primary key, rel TEXT, emb INT, ext INT, langs TEXT, ts REAL)

用法：
    python3 subs_audit.py            # 统计并写表
    python3 subs_audit.py --report   # 只读表出报表
"""
import argparse
import json
import os
import sqlite3
import sys
import time
import urllib.parse
import urllib.request

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
DB = os.path.join(HERE, "tg.db")


def emby():
    import emby_scan as ES
    return "http://127.0.0.1:8096", ES.T


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--report", action="store_true")
    ap.add_argument("--page", type=int, default=300)
    a = ap.parse_args()

    con = sqlite3.connect(DB, timeout=60)
    con.execute("""create table if not exists subs_emb(
        item_id text primary key, rel text, emb int, ext int, langs text, ts real)""")
    con.commit()

    if not a.report:
        base, tok = emby()
        start = 0
        total = 0
        while True:
            q = urllib.parse.urlencode({"Recursive": "true", "IncludeItemTypes": "Movie,Episode",
                                        "Fields": "MediaStreams,Path", "Limit": str(a.page),
                                        "StartIndex": str(start)})
            try:
                with urllib.request.urlopen("%s/Items?%s&api_key=%s" % (base, q, tok),
                                            timeout=120) as f:
                    d = json.loads(f.read().decode("utf-8", "ignore"))
            except Exception as e:                                 # noqa: BLE001
                print("  取页失败 start=%d：%s" % (start, str(e)[:80]))
                break
            its = d.get("Items") or []
            if not its:
                break
            rows = []
            for it in its:
                subs = [s for s in (it.get("MediaStreams") or []) if s.get("Type") == "Subtitle"]
                emb = [s for s in subs if s.get("IsExternal") is False]
                ext = [s for s in subs if s.get("IsExternal")]
                langs = ",".join(sorted({str(s.get("Language") or "") for s in subs if s.get("Language")}))
                rows.append((str(it["Id"]), (it.get("Path") or "")[-200:],
                             len(emb), len(ext), langs[:80], time.time()))
            con.executemany("insert or replace into subs_emb values(?,?,?,?,?,?)", rows)
            con.commit()
            total += len(its)
            start += len(its)
            print("  已扫 %d 条" % total)
            if len(its) < a.page:
                break
        print("  落表完成：%d 条" % total)

    n = con.execute("select count(*) from subs_emb").fetchone()[0]
    emb = con.execute("select count(*) from subs_emb where emb>0").fetchone()[0]
    ext = con.execute("select count(*) from subs_emb where emb=0 and ext>0").fetchone()[0]
    none = con.execute("select count(*) from subs_emb where emb=0 and ext=0").fetchone()[0]
    zh = con.execute("select count(*) from subs_emb where langs like '%zh%' or langs like '%chi%'").fetchone()[0]
    print("=== 真实字幕覆盖 ===")
    print("  有内封字幕   %6d  (%.1f%%)" % (emb, 100.0 * emb / max(n, 1)))
    print("  只有外挂     %6d  (%.1f%%)" % (ext, 100.0 * ext / max(n, 1)))
    print("  完全没有     %6d  (%.1f%%)" % (none, 100.0 * none / max(n, 1)))
    print("  含中文字幕   %6d  (%.1f%%)" % (zh, 100.0 * zh / max(n, 1)))
    print("  合计         %6d" % n)
    return 0


if __name__ == "__main__":
    sys.exit(main())
