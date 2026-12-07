"""核对读不出来的文件：分片消息到底还在不在。

区分两种「读不出来」：
  A 消息还在 → 字节在，只是取不快（可自救：重下重传）
  B 消息已被删 → 字节没了（不可自救：只能等片源重新出现，或删条目）

用法（需要 runner venv，有 telethon）：
  ./venv/bin/python check_parts_alive.py
输出 logs/parts_alive.json，并在台账给 B 类打 note=bytes_lost
"""
import asyncio
import json
import os
import sqlite3
import subprocess
import sys

sys.path.insert(0, "/opt/embytg/pipeline")
DB = "/opt/embytg/pipeline/tg.db"
OUT = "/opt/embytg/pipeline/logs/parts_alive.json"


def fails():
    con = sqlite3.connect("file:%s?mode=ro" % DB, uri=True, timeout=20)
    rows = [r[0] for r in con.execute(
        "select path from read_verify where fail_at>ok_at order by fail_at desc")]
    con.close()
    return rows


def parts_of(name):
    """返回 [(channel_id, message_id)]，按 part_no 排序。

    E407：message_id 只在**本频道**唯一，库里三个存储频道都在用
    （4413117262 / 4302394874 / 4399400532）。旧版只拿主频道去 get_messages，
    别的频道的分片全部返回 None，会把好文件判成「字节已删」并写 bytes_lost。
    """
    sql = ("select fp.channel_id, fp.message_id from files f "
           "join file_parts fp on fp.file_id=f.id "
           "where f.name='%s' and f.status='active' order by fp.part_no"
           % name.replace("'", "''"))
    out = subprocess.run(["docker", "exec", "-i", "teldrive-postgres", "psql",
                          "-U", "teldrive", "-d", "teldrive", "-Atq", "-F", "|", "-c", sql],
                         capture_output=True, text=True).stdout.strip().splitlines()
    parts = []
    for line in out:
        f = line.split("|")
        if len(f) == 2 and f[0].strip().lstrip("-").isdigit() and f[1].strip().isdigit():
            parts.append((int(f[0]), int(f[1])))
    return parts


def peer_of(channel_id):
    """库里的 channel_id 存裸 id（4413117262），TG 侧是 -100<裸 id>；两种都认。"""
    bare = abs(int(channel_id))
    if bare >= 10 ** 12:
        bare -= 10 ** 12
    return -(10 ** 12 + bare)


async def main():
    from telethon import TelegramClient
    from telethon.sessions import StringSession
    rels = fails()
    todo = {}
    for rel in rels:
        todo[rel] = parts_of(rel.rsplit("/", 1)[-1])
    print("  待核 %d 个文件" % len(todo), flush=True)

    alive, dead = {}, []
    async with TelegramClient(StringSession(os.environ["TG_SESSION_STRING"]),
                              int(os.environ.get("TG_API_ID") or 0),
                              os.environ.get("TG_API_HASH")) as c:
        for rel, parts in todo.items():
            if not parts:
                dead.append({"rel": rel, "why": "没有分片行"})
                continue
            by_ch = {}
            for ch, mid in parts:
                by_ch.setdefault(ch, []).append(mid)
            got = {}
            for ch, ids in by_ch.items():
                ms = await c.get_messages(peer_of(ch), ids=ids)
                for mid, m in zip(ids, ms):
                    got[(ch, mid)] = m
            missing = [(ch, mid) for ch, mid in parts if got.get((ch, mid)) is None]
            if not missing:
                alive[rel] = parts
            else:
                dead.append({"rel": rel, "why": "缺消息 %s" % missing[:5]})

    print("  消息还在: %d" % len(alive), flush=True)
    print("  消息已删: %d" % len(dead), flush=True)
    for d in dead:
        print("   ✗ %-50s %s" % (d["rel"][-50:], d["why"]), flush=True)

    con = sqlite3.connect(DB, timeout=30)
    for d in dead:
        con.execute("update resource_state set note=? where rel=?",
                    ("bytes_lost", d["rel"]))
    con.commit()
    con.close()

    json.dump({"alive": list(alive), "dead": dead}, open(OUT, "w", encoding="utf-8"),
              ensure_ascii=False, indent=1)
    print("→ %s" % OUT)


if __name__ == "__main__":
    asyncio.run(main())
