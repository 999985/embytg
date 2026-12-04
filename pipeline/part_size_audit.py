#!/usr/bin/env python3
"""分片字节数核对：teldrive 行里记的 plain_size 与 TG 消息真实大小是否一致。

为什么需要单独一项
------------------
五账对账比的是「集合」和「台账里的 size」，可这些都是**我们自己写的数字**。
如果 file_parts.plain_size 与消息里的真实文件大小不符，账目依然全绿：
  · 集合一致
  · 台账 size == 行 size（两边都错成一样）
  · 读回可能也能读（读到一半截断，播放器自己容错）

只有拿 TG 那边的 file.size 比一次，才能证明「记的就是真的」。

抽样策略：每次抽 N 条分片，优先挑没被验过的文件；一天一次，几周覆盖全库。
每次只发一次 get_messages（批量），成本极低。

用法（需 runner venv，有 telethon）
  ./venv/bin/python part_size_audit.py --limit 200
输出 logs/part_size_audit.json
"""
import argparse
import asyncio
import json
import os
import sqlite3
import subprocess
import sys

PIPE = "/opt/embytg/pipeline"
TG_CH = -1004413117262
OUT = os.path.join(PIPE, "logs", "part_size_audit.json")


def sample(n):
    sql = ("select f.name, fp.part_no, fp.message_id, fp.plain_size, fp.channel_id "
           "from files f join file_parts fp on fp.file_id=f.id "
           "where f.status='active' and f.kind='file' "
           "  and f.name ~* '\\.(mp4|mkv|ts|mov|m4v)$' "
           "order by random() limit %d" % n)
    out = subprocess.run(["docker", "exec", "-i", "teldrive-postgres", "psql",
                          "-U", "teldrive", "-d", "teldrive", "-Atq", "-F", "|", "-c", sql],
                         capture_output=True, text=True).stdout.strip().splitlines()
    rows = []
    for line in out:
        p = line.split("|")
        if len(p) == 5:
            rows.append({"name": p[0], "part_no": int(p[1]), "message_id": int(p[2]),
                         "plain_size": int(p[3]), "channel_id": int(p[4])})
    return rows


async def check(rows):
    from telethon import TelegramClient
    from telethon.sessions import StringSession
    bad = []
    sess = os.environ.get("TG_SESSION_STRING")
    if not sess:
        raise SystemExit("缺 TG_SESSION_STRING（先 source runner.env）")
    async with TelegramClient(StringSession(sess), int(os.environ.get("TG_API_ID") or 0),
                              os.environ.get("TG_API_HASH")) as c:
        # 必须按分片自己的 channel_id 去查：库里分片分散在 3 个频道
        # （4413117262 / 4302394874 / 4399400532），message_id 只在频道内唯一。
        # 2026-12-01 第一版固定用主频道查，把「别的频道的分片」全判成
        # 大小不符/消息不存在（150 抽样 95 条假警），差点当成全库腐坏。
        got = {}
        by_ch = {}
        for r in rows:
            by_ch.setdefault(r["channel_id"], []).append(r["message_id"])
        for ch, ids in by_ch.items():
            # 库里存裸 id（4413117262），TG 侧是 -100<裸 id>
            bare = abs(int(ch))
            if bare >= 10 ** 12:
                bare -= 10 ** 12
            peer = -(10 ** 12 + bare)
            for i in range(0, len(ids), 100):
                ms = await c.get_messages(peer, ids=ids[i:i + 100])
                for mid, m in zip(ids[i:i + 100], ms):
                    got[(ch, mid)] = (m.file.size if (m and m.file) else None)
        for r in rows:
            real = got.get((r["channel_id"], r["message_id"]))
            if real is None:
                bad.append({**r, "why": "消息不存在"})
            elif int(real) != int(r["plain_size"]):
                bad.append({**r, "why": "大小不符 记 %d / 实 %d"
                                        % (r["plain_size"], int(real))})
    return bad


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--limit", type=int, default=200)
    a = ap.parse_args()
    rows = sample(a.limit)
    print("  抽样 %d 个分片" % len(rows), flush=True)
    bad = asyncio.run(check(rows))
    print("  不一致 %d 条" % len(bad), flush=True)
    for b in bad[:15]:
        print("   ✗ %-40s 第%d片 %s" % (b["name"][:40], b["part_no"], b["why"]), flush=True)
    # 「消息不存在」= 字节真没了，必须当场交给修复链（read_verify + bytes_lost +
    # msg_alive）。原来这里只发告警，抽到的那条要等 15 分钟哨兵随机撞上
    # （全库 2.4 天一轮）才进 read_verify —— 期间用户点开就是转圈。
    dead = [(b["name"], b["channel_id"], b["message_id"])
            for b in bad if b["why"] == "消息不存在"]
    if dead:
        sys.path.insert(0, PIPE)
        import dead_msg_watch as W
        print("  已挂账 %d 条 → requeue_dead 会捡到" % W.mark_lost(dead), flush=True)
    json.dump({"ts": asyncio.get_event_loop().time() if False else 0,
               "sampled": len(rows), "bad": bad}, open(OUT, "w", encoding="utf-8"),
              ensure_ascii=False, indent=1)
    print("→ %s" % OUT)
    return 1 if bad else 0


if __name__ == "__main__":
    sys.exit(main())
