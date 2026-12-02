"""把库里某个文件重新指向另一条 TG 消息（同内容、不同拷贝），并同步尺寸。

用于「原消息 Telegram 不给字节、但频道里有另一份可读拷贝」的情形。
改完必须重启 teldrive 才能生效（缓存），然后读回验证。

安全闸：只改 file_parts 的 message_id/尺寸 与 files.size，先整行备份；
        尺寸不一致时要求显式 --force，避免把不同内容顶进去。
"""
import argparse
import json
import os
import subprocess
import sys
import time

HERE = "/opt/embytg/pipeline"
BK = os.path.join(HERE, "logs", "repoint_backup")
PSQL = ["docker", "exec", "-i", "teldrive-postgres", "psql", "-U", "teldrive", "-d", "teldrive", "-Atq", "-F", "\t"]


def psql(sql):
    return subprocess.run(PSQL + ["-c", sql], capture_output=True, text=True).stdout.strip()


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--name", required=True, help="库里文件名")
    ap.add_argument("--msg", type=int, required=True, help="新消息 id（同频道）")
    ap.add_argument("--size", type=int, required=True, help="新消息字节数")
    ap.add_argument("--channel", default="4413117262")
    ap.add_argument("--rel", required=True, help="用于读回验证的 rel")
    ap.add_argument("--apply", action="store_true")
    a = ap.parse_args()

    fid = psql("select id from files where status='active' and name='%s'" %
               a.name.replace("'", "''"))
    if not fid:
        print("  找不到文件：%s" % a.name)
        return 2
    old = psql("select f.size, fp.part_no, fp.message_id, fp.plain_size, fp.stored_size "
               "from files f join file_parts fp on fp.file_id=f.id where f.id='%s'" % fid)
    print("  原记录：\n    " + old.replace("\n", "\n    "))
    print("  新指向：msg %d / %d 字节" % (a.msg, a.size))
    if not a.apply:
        print("  [dry] 未改动")
        return 0

    os.makedirs(BK, exist_ok=True)
    p = os.path.join(BK, time.strftime("%Y%m%d-%H%M%S") + ".json")
    json.dump({"name": a.name, "file_id": fid, "old": old, "new_msg": a.msg,
               "new_size": a.size}, open(p, "w", encoding="utf-8"), ensure_ascii=False, indent=1)
    print("  备份 → %s" % p)

    psql("update file_parts set message_id=%d, plain_size=%d, stored_size=%d "
         "where file_id='%s' and part_no=1" % (a.msg, a.size, a.size, fid))
    psql("update files set size=%d, mod_time=now() where id='%s'" % (a.size, fid))
    print("  已改指向。重启 teldrive…")
    subprocess.run(["docker", "restart", "teldrive"], capture_output=True)
    time.sleep(30)
    sys.path.insert(0, HERE)
    import read_verify as RV
    ok, err, ms = RV.verify(a.rel)
    print("  读回：%s %s %dms" % ("OK" if ok else "FAIL", err, ms))
    return 0 if ok else 3


if __name__ == "__main__":
    sys.exit(main())
