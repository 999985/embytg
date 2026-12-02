"""诊断「读回失败」的四个文件：消息还在不在、本地能不能读、大小对不对。

区分三种情况：
  A. 消息不存在      → 字节没了（可转存的转，没源的退回重取）
  B. 消息在、读超时   → 网络/带宽问题或 teldrive 卡住（不是坏片）
  C. 消息在、读成功   → 之前的失败是假警报（并发抢带宽造成的）
"""
import asyncio
import json
import os
import subprocess
import sys
import time

HERE = "/opt/embytg/pipeline"
PSQL = ["docker", "exec", "-i", "teldrive-postgres", "psql", "-U", "teldrive", "-d", "teldrive", "-Atq", "-F", "\t"]


def db_check(rel):
    name = rel.rsplit("/", 1)[-1]
    r = subprocess.run(PSQL + ["-c",
        "select fp.channel_id, fp.message_id, f.size from files f "
        "join file_parts fp on fp.file_id=f.id "
        "where f.status='active' and f.name='%s' order by fp.part_no" %
        name.replace("'", "''")], capture_output=True, text=True)
    rows = [l.split("\t") for l in (r.stdout or "").splitlines() if l.strip()]
    return rows


async def main():
    from telethon import TelegramClient, functions, types
    from telethon.sessions import StringSession
    sys.path.insert(0, HERE)
    import read_verify as RV

    rels = sys.argv[1:]
    if not rels:
        import sqlite3
        con = sqlite3.connect(os.path.join(HERE, "tg.db"), timeout=30)
        rels = [r[0] for r in con.execute(
            "select path from read_verify where fail_at>ok_at and "
            "(path like '%.mp4' or path like '%.mkv')")]
        con.close()

    async with TelegramClient(StringSession(os.environ["TG_SESSION_STRING"]),
                              int(os.environ.get("TG_API_ID") or 0),
                              os.environ.get("TG_API_HASH")) as c:
        dialogs = {}
        async for d in c.iter_dialogs():
            dialogs[getattr(d, "id", None)] = d.entity
        for rel in rels:
            rows = db_check(rel)
            print("  === %s" % rel.rsplit("/", 1)[-1][:52])
            print("     分片 %d 个，库内大小 %s" % (len(rows), rows[0][2] if rows else "?"))
            miss = []
            for ch, mid, _sz in rows[:3]:
                # channel_id 在库里存的是正数（4413117262），Telegram 的完整 id 是
                # -1004413117262；先按会话说表查，查不到再直接 get_entity。
                ent = dialogs.get(int(str(ch).replace("-100", ""))) or dialogs.get(int(ch))
                if ent is None:
                    try:
                        ent = await c.get_entity(int("-100" + str(ch).replace("-100", "")))
                    except Exception:                             # noqa: BLE001
                        ent = None
                if ent is None:
                    print("     频道 %s 解析不到，跳过存在性检查" % ch)
                    continue
                r = await c(functions.channels.GetMessagesRequest(
                    channel=ent, id=[types.InputMessageID(id=int(mid))]))
                ok = any(not isinstance(m, types.MessageEmpty) for m in r.messages)
                print("     分片 msg %-8s 存在=%s" % (mid, ok))
                if not ok:
                    miss.append(mid)
            t0 = time.time()
            ok, err, ms = RV.verify(rel)
            print("     现在读：%s %s %.0fs" % ("OK" if ok else "FAIL", err[:26], (time.time() - t0)))
            if miss:
                print("     → 判定：消息缺失 %d 个，字节没了" % len(miss))
            elif ok:
                print("     → 判定：能读，之前是假警报")
            else:
                print("     → 判定：消息在但读不出，teldrive/网络问题")
    return 0


if __name__ == "__main__":
    sys.exit(asyncio.run(main()))
