"""标记对账：note 是「写进去就再也不清」的一次性判断，这里按当前事实重判。

为什么需要（2026-12-03）：库里 35 条标着 `no_tmdb`，可它们的路径和 tmdb 列里
**都写着 tmdb id**（米奇的杀戮屋 1393056 等）。原因是当初判 no_tmdb 时那一列为空，
后来 TMDB 回填补上了，标记却没人清 —— E275 又特意让标记跨重建保留，于是错误
标记永久留了下来。用户看到的「60 部缺元数据」大部分是这类假警报。

规则（只清「条件已经不成立」的，不新加判断）
  no_tmdb        tmdb 列非空        → 清
  id_unresolved  与 TMDB 片长差 ≤25% → 清（id 其实是准的）
  incomplete:*   不在这里处理（要看结尾帧，另有 check_endings.py）
  cut_variant    不在这里处理（是时长口径差异，不是错）

用法：python3 note_reconcile.py [--apply]
"""
import argparse
import os
import sqlite3
import subprocess
import sys

HERE = "/opt/embytg/pipeline"
DB = os.path.join(HERE, "tg.db")
sys.path.insert(0, HERE)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--apply", action="store_true")
    a = ap.parse_args()

    con = sqlite3.connect(DB, timeout=30)
    cleared = {"no_tmdb": 0, "id_unresolved": 0}
    kept = {"id_unresolved": []}

    # ① no_tmdb：tmdb 列有值就说明不成立
    rows = con.execute("select rel, tmdb from resource_state "
                       "where note='no_tmdb'").fetchall()
    for rel, tmdb in rows:
        if tmdb:
            cleared["no_tmdb"] += 1
            if a.apply:
                con.execute("update resource_state set note='' where rel=?", (rel,))
    print("  no_tmdb：%d 条里 %d 条其实有 tmdb → 清标记"
          % (len(rows), cleared["no_tmdb"]))

    # ② id_unresolved：拿 TMDB 片长和本地时长再对一次
    rows = con.execute("select rel, tmdb from resource_state "
                       "where note like 'id_unresolved%'").fetchall()
    import tgpipe as TP
    for rel, tmdb in rows:
        media = os.path.join("/opt/embytg/mnt/embytg", rel)
        try:
            r = subprocess.run(["ffprobe", "-v", "error", "-show_entries",
                                "format=duration", "-of", "csv=p=0", media],
                               capture_output=True, text=True, timeout=180)
            local = float((r.stdout or "0").strip() or 0) / 60.0
        except Exception:                                     # noqa: BLE001
            local = 0
        claim = 0
        try:
            # tgpipe 没有 movie detail 的封装，直接打 TMDB
            d = TP.http_json("%s/movie/%s?language=zh-CN" % (TP.TMDB_API, tmdb), TP.TMDB_TK)
            claim = float((d or {}).get("runtime") or 0)
        except Exception:                                     # noqa: BLE001
            claim = 0
        if local and claim and abs(local - claim) / max(claim, 1) <= 0.25:
            cleared["id_unresolved"] += 1
            if a.apply:
                con.execute("update resource_state set note='' where rel=?", (rel,))
            print("   ✓ %-44s 本地 %.1f / TMDB %.1f 分钟 → id 其实是准的" % (rel.rsplit("/", 1)[-1][:44], local, claim))
        else:
            kept["id_unresolved"].append((rel, local, claim))
    print("  id_unresolved：%d 条里 %d 条可以清，%d 条仍存疑"
          % (len(rows), cleared["id_unresolved"], len(kept["id_unresolved"])))
    for rel, local, claim in kept["id_unresolved"][:8]:
        print("   ? %-40s 本地 %.1f / TMDB %.1f 分钟" % (rel.rsplit("/", 1)[-1][:40], local, claim))

    if a.apply:
        con.commit()
    con.close()
    print("  %s" % ("已写入" if a.apply else "[dry] 未改动"))
    return 0


if __name__ == "__main__":
    sys.exit(main())
