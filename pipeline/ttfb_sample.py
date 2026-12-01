"""TTFB 测量：冷读单个文件的首字节耗时（不分片大小，只测真实体验）。

背景：2026-12-01 发现部分文件读 64KB 要 120 秒然后 EIO。要分清是
「存储形态问题（单条大消息一律慢）」还是「个别文件问题」，
唯一可靠的办法是随机抽样、测首次读取的耗时。

用法：ttfb_sample.py [样本数]
"""
import os
import sqlite3
import subprocess
import sys
import time

sys.path.insert(0, "/opt/embytg/pipeline")
ROOT = "/opt/embytg/mnt/embytg"


def sample_names(n):
    sql = ("select f.name, count(fp.*) parts, max(fp.plain_size) mx from files f "
           "join file_parts fp on fp.file_id=f.id "
           "where f.status='active' and f.kind='file' and f.name ~* '\\.(mp4|mkv)$' "
           "group by f.id, f.name order by random() limit %d" % (n * 3))
    out = subprocess.run(["docker", "exec", "-i", "teldrive-postgres", "psql",
                          "-U", "teldrive", "-d", "teldrive", "-Atq", "-F", "|", "-c", sql],
                         capture_output=True, text=True).stdout.strip().splitlines()
    rows = [l.split("|") for l in out if l.count("|") == 2]
    con = sqlite3.connect("file:/opt/embytg/pipeline/tg.db?mode=ro", uri=True, timeout=20)
    seen = {r[0] for r in con.execute("select path from read_verify")}
    con.close()
    picked = []
    for name, parts, mx in rows:
        rels = [r for r in seen if r.endswith("/" + name)]
        if rels:
            continue                      # 已经验过（可能在缓存里），要测冷的
        picked.append((name, int(parts), int(mx)))
        if len(picked) >= n:
            break
    return picked


def main():
    n = int(sys.argv[1]) if len(sys.argv) > 1 else 6
    targets = sample_names(n)
    print("  冷样本 %d 个" % len(targets), flush=True)
    for name, parts, mx in targets:
        sql = ("with recursive down as (select id, name::text as path from files "
               "where parent_id is null and kind='folder' and deleted_at is null union all "
               "select f.id, d.path||'/'||f.name::text from files f join down d on "
               "f.parent_id=d.id where f.deleted_at is null) select path from down "
               "where path like '%%%s'" % name.replace("'", "''").replace("%", "%%"))
        out = subprocess.run(["docker", "exec", "-i", "teldrive-postgres", "psql",
                              "-U", "teldrive", "-d", "teldrive", "-Atq", "-c", sql],
                             capture_output=True, text=True).stdout.strip().splitlines()
        if not out:
            continue
        p = os.path.join(ROOT, out[0])
        t0 = time.time()
        try:
            r = subprocess.run([sys.executable, "/opt/embytg/pipeline/_read_probe.py", p, "65536"],
                               capture_output=True, text=True, timeout=180)
            dt = time.time() - t0
            print("  %-34s 分片%d 最大%4.0fMB  %6.1fs  %s"
                  % (name[:34], parts, mx / 1048576, dt,
                     "OK" if r.returncode == 0 else (r.stderr or "").strip()[:36]), flush=True)
        except subprocess.TimeoutExpired:
            print("  %-34s 超时 >180s" % name[:34], flush=True)


if __name__ == "__main__":
    main()
