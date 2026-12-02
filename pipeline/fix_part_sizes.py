"""按 TG 消息的真实字节数修正 teldrive 的 part 尺寸。

为什么：`file_parts.plain_size` 错了，teldrive 就按错的偏移切区间，取回来的
字节全错位 → 播放到某处就断/读挂死。冰湖重生 S37 就是典型：库里 6 片全记
128MiB，而消息真实大小是 0.23–1.76GB。

判据只认 TG 消息的 file.size（唯一的真值），并在修正后重启 teldrive + 读回验证。
"""
import argparse
import asyncio
import json
import os
import subprocess
import sys
import time

PSQL = ["docker", "exec", "-i", "teldrive-postgres", "psql", "-U", "teldrive", "-d", "teldrive", "-Atq", "-F", "\t"]


def psql(sql):
    return subprocess.run(PSQL + ["-c", sql], capture_output=True, text=True).stdout.strip()


async def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--name", required=True, help="库里的文件名")
    ap.add_argument("--rel", default="", help="读回验证用 rel")
    ap.add_argument("--dry", action="store_true")
    a = ap.parse_args()

    from telethon import TelegramClient
    from telethon.sessions import StringSession

    rows = [l.split("\t") for l in psql(
        "select fp.part_no, fp.channel_id, fp.message_id, fp.plain_size "
        "from files f join file_parts fp on fp.file_id=f.id "
        "where f.status='active' and f.name='%s' order by fp.part_no"
        % a.name.replace("'", "''")).splitlines() if l.strip()]
    if not rows:
        print("  找不到 %s" % a.name)
        return 2
    print("  %d 个分片，库内记 %d 字节" % (len(rows), sum(int(r[3]) for r in rows)))

    fixed, total = [], 0
    async with TelegramClient(StringSession(os.environ["TG_SESSION_STRING"]),
                              int(os.environ.get("TG_API_ID") or 0),
                              os.environ.get("TG_API_HASH")) as c:
        ent = await c.get_entity(int("-100%s" % rows[0][1]))
        for no, ch, mid, old in rows:
            m = (await c.get_messages(ent, ids=[int(mid)]))[0]
            if not m or not m.file:
                print("   part %s msg %s 不存在" % (no, mid))
                continue
            real = int(m.file.size or 0)
            total += real
            if real != int(old):
                fixed.append((int(no), int(mid), int(old), real))
    print("  需要修正 %d 片，真实合计 %.2f GB" % (len(fixed), total / 1e9))
    for no, mid, old, real in fixed:
        print("   part %-3d msg %-8d %d → %d（%.2f GB）" % (no, mid, old, real, real / 1e9))
    if not fixed:
        print("  尺寸都对，无需修正")
        return 0
    if a.dry:
        print("  [dry] 未改动")
        return 0

    bk = "/opt/embytg/pipeline/logs/part_size_backup_%s.json" % time.strftime("%Y%m%d-%H%M%S")
    json.dump({"name": a.name, "rows": rows}, open(bk, "w", encoding="utf-8"),
              ensure_ascii=False, indent=1)
    print("  备份 → %s" % bk)
    for no, mid, old, real in fixed:
        psql("update file_parts set plain_size=%d, stored_size=%d where part_no=%d and "
             "message_id=%d" % (real, real, no, mid))
    # files.size 也要跟着改，否则对账还是对不上
    psql("update files set size=%d where status='active' and name='%s'"
         % (total, a.name.replace("'", "''")))
    print("  已修正。重启 teldrive…")
    subprocess.run(["docker", "restart", "teldrive"], capture_output=True)
    time.sleep(30)
    if a.rel:
        sys.path.insert(0, "/opt/embytg/pipeline")
        import read_verify as RV
        ok, err, ms = RV.verify(a.rel)
        print("  读回：%s %s %dms" % ("OK" if ok else "FAIL", err, ms))
        return 0 if ok else 3
    return 0


if __name__ == "__main__":
    sys.exit(asyncio.run(main()))
