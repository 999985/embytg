#!/usr/bin/python3
"""路径漂移体检：台账 rel 与 teldrive 实际路径不一致的条目。

为什么重要
----------
2026-12-01 全库可读性抽检报「爱丁顿」EIO，查下去不是分片坏了，而是：
  台账/挂载缓存认为它在  Movies/剧情片/爱丁顿…
  teldrive 实际放在    Movies/动作片/爱丁顿…
rclone 的目录缓存里还留着旧路径，应用按旧路径打开 → 后端 not found →
FUSE 把 ENOENT 报成 EIO。表现出来和「文件损坏」一模一样。

判据
----
以 teldrive PG 的文件树为字节真源，列出「台账里有、teldrive 里同路径没有」的条目，
再按文件名在 teldrive 里找它的真实位置（同名的另一条路径）。

用法
  python3 path_drift.py            # 只报告
  python3 path_drift.py --json out.json
"""
import argparse
import json
import os
import sqlite3
import subprocess
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
DB = os.path.join(HERE, "tg.db")
VIDEO = r"\.(mp4|mkv|m4v|ts|mov)$"


def teldrive_paths():
    sql = ("with recursive down as ("
           "  select id, name::text as path from files"
           "  where parent_id is null and kind='folder' and deleted_at is null"
           "  union all"
           "  select f.id, d.path || '/' || f.name::text from files f"
           "  join down d on f.parent_id = d.id where f.deleted_at is null)"
           " select path from down where path ~* '%s'" % VIDEO)
    out = subprocess.run(
        ["docker", "exec", "-i", "teldrive-postgres", "psql", "-U", "teldrive",
         "-d", "teldrive", "-Atq", "-c", sql],
        capture_output=True, text=True)
    return [l.strip() for l in out.stdout.splitlines() if l.strip()]


def ledger_paths():
    con = sqlite3.connect("file:%s?mode=ro" % DB, uri=True, timeout=30)
    rows = [r[0] for r in con.execute("select rel from resource_state")]
    con.close()
    return rows


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--json", default=os.path.join(HERE, "logs", "path_drift.json"))
    a = ap.parse_args()

    td = set(teldrive_paths())
    led = ledger_paths()
    print("teldrive %d 个视频 / 台账 %d 条" % (len(td), len(led)), flush=True)

    by_name = {}
    for p in td:
        by_name.setdefault(p.rsplit("/", 1)[-1], []).append(p)

    missing, drifted = [], []
    for rel in led:
        if rel in td:
            continue
        cand = by_name.get(rel.rsplit("/", 1)[-1]) or []
        if cand:
            drifted.append({"ledger": rel, "actual": cand[0]})
        else:
            missing.append(rel)

    print("== 台账有、teldrive 无此路径 ==")
    print("  同名文件搬到了别处（可修）：%d" % len(drifted))
    print("  完全找不到同名文件（真丢）：%d" % len(missing))
    for d in drifted[:10]:
        print("   ↪ %s\n       现在在 %s" % (d["ledger"][-56:], d["actual"][-56:]))
    for m in missing[:10]:
        print("   ✗ %s" % m[-70:])

    json.dump({"drifted": drifted, "missing": missing},
              open(a.json, "w", encoding="utf-8"), ensure_ascii=False, indent=1)
    print("→ %s" % a.json)
    return 0


if __name__ == "__main__":
    sys.exit(main())
