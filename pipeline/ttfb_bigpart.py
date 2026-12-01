"""专测「单分片 >2GB」的冷读首字节：判定问题在存储形态还是在个别文件。

2026-12-01：随机的 6 个冷文件（最大分片 32MB–1.47GB）全部 2–5 秒可读，
说明「大分片必然慢」是错的。这里专门挑 >2GB 的分片再测一轮，
如果这一档也正常，那 120 秒 EIO 的那批就只是个别坏文件，不是形态问题。
"""
import os
import sqlite3
import subprocess
import sys
import time

sys.path.insert(0, "/opt/embytg/pipeline")
ROOT = "/opt/embytg/mnt/embytg"


def pick(n):
    sql = ("with recursive down as ("
           " select id, name::text as path from files where parent_id is null "
           "   and kind='folder' and deleted_at is null"
           " union all"
           " select f.id, d.path||'/'||f.name::text from files f join down d on "
           "   f.parent_id=d.id where f.deleted_at is null)"
           " select d.path, t.mx from down d join ("
           "   select f.id, max(fp.plain_size) mx from files f join file_parts fp "
           "   on fp.file_id=f.id where f.status='active' group by f.id) t on t.id=d.id "
           "where d.path ~* '\\.(mp4|mkv)$' and t.mx > 2147483648 "
           "order by random() limit %d" % (n * 4))
    rows = [l.split("|") for l in subprocess.run(
        ["docker", "exec", "-i", "teldrive-postgres", "psql", "-U", "teldrive",
         "-d", "teldrive", "-Atq", "-F", "|", "-c", sql],
        capture_output=True, text=True).stdout.strip().splitlines() if l.count("|") == 1]
    con = sqlite3.connect("file:/opt/embytg/pipeline/tg.db?mode=ro", uri=True, timeout=20)
    seen = {r[0] for r in con.execute("select path from read_verify")}
    con.close()
    return [(p, int(mx)) for p, mx in rows if p not in seen][:n]


def main():
    n = int(sys.argv[1]) if len(sys.argv) > 1 else 5
    for path, mx in pick(n):
        p = os.path.join(ROOT, path)
        t0 = time.time()
        try:
            r = subprocess.run([sys.executable, "/opt/embytg/pipeline/_read_probe.py",
                                p, "65536"], capture_output=True, text=True, timeout=200)
            print("  %-40s 分片%5.0fMB  %6.1fs  %s"
                  % (path[-40:], mx / 1048576, time.time() - t0,
                     "OK" if r.returncode == 0 else (r.stderr or "").strip()[:34]), flush=True)
        except subprocess.TimeoutExpired:
            print("  %-40s 超时 >200s" % path[-40:], flush=True)


if __name__ == "__main__":
    main()
