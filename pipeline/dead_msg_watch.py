"""15 分钟档的「消息还在不在」哨兵。

为什么需要（2026-12-02）：平台删消息目前只能等次日 daily_ops 才发现 —— 中间
十几个小时里，Emby 上那部片子是「点得开、播不动」。今天 9 条就是这么过的夜。

做法：轮转抽一批文件，查它们**首分片的消息**是否存在（channels.GetMessages，
一次 100 个，1 次请求/轮）。不读字节，所以不受带宽影响。
  - 消息不存在   → 立即记进 dead_msgs，并标进 read_verify（fail_at），
                   下一次 repair/requeue 就会捡到
  - 消息存在     → 只更新 last_checked

时间预算：100 个/15 分钟 = 9,600/天 → 全库 22.9k 约 2.4 天走完一轮。
"""
import argparse
import asyncio
import os
import sqlite3
import subprocess
import sys
import time

HERE = "/opt/embytg/pipeline"
DB = os.path.join(HERE, "tg.db")
PSQL = ["docker", "exec", "-i", "teldrive-postgres", "psql", "-U", "teldrive",
        "-d", "teldrive", "-Atq", "-F", "\t"]

DDL = """
CREATE TABLE IF NOT EXISTS msg_alive (
  name TEXT PRIMARY KEY,
  channel TEXT,
  msg_id INTEGER,
  ok_at INTEGER DEFAULT 0,
  dead_at INTEGER DEFAULT 0,
  checked_at INTEGER DEFAULT 0
);
CREATE INDEX IF NOT EXISTS idx_msg_alive_checked ON msg_alive(checked_at);
"""


def mark_lost(pairs):
    """把「消息已不存在」的文件挂成已知欠账，供 repair/requeue 自动捡到。

    一次判定必须同时写三处，缺任何一处就会漏进修复链：
      · msg_alive    —— dead_at，下一轮抽样不再把它当正常样本；
      · read_verify  —— requeue_dead --from read_verify 的口径；
      · 台账 bytes_lost —— 契约 C5 才会当「已知欠账」而不是新故障。

    2026-12-05（part_size 告警 谜案拼图 S01E21）：核对脚本只发告警不回写，
    那一条要等 15 分钟哨兵随机撞上（全库 2.4 天一轮）才进 read_verify，
    期间用户点开就是「转圈」。凡检测点已确认字节没了，必须当场交给修复链。

    pairs: [(name, channel, msg_id), ...]；返回挂上 read_verify 的条数。
    """
    con = sqlite3.connect(DB, timeout=30)
    con.executescript(DDL)
    now = int(time.time())
    n = 0
    for name, ch, mid in pairs:
        con.execute("INSERT INTO msg_alive(name,channel,msg_id,dead_at,checked_at) "
                    "VALUES(?,?,?,?,?) ON CONFLICT(name) DO UPDATE SET "
                    "dead_at=excluded.dead_at, checked_at=excluded.checked_at",
                    (name, str(ch), int(mid), now, now))
        row = con.execute("select rel from resource_state where rel like ?",
                          ("%" + name,)).fetchone()
        if row:
            con.execute("INSERT INTO read_verify(path,ok_at,fail_at,err,tries) "
                        "VALUES(?,0,?,?,1) ON CONFLICT(path) DO UPDATE SET "
                        "fail_at=excluded.fail_at, err=excluded.err",
                        (row[0], now, "平台已删消息（核对发现）"))
            con.execute("UPDATE resource_state SET note = trim(coalesce(note,'') || ' bytes_lost') "
                        "WHERE rel = ? AND coalesce(note,'') NOT LIKE '%bytes_lost%'",
                        (row[0],))
            n += 1
    con.commit()
    con.close()
    return n


def candidates(limit):
    """最久没查过的文件（首分片）。"""
    sql = ("select f.name, fp.channel_id, fp.message_id from files f "
           "join file_parts fp on fp.file_id=f.id and fp.part_no=1 "
           "where f.status='active' and f.kind='file' order by random() limit %d" % limit)
    r = subprocess.run(PSQL + ["-c", sql], capture_output=True, text=True)
    return [l.split("\t") for l in (r.stdout or "").splitlines() if l.count("\t") == 2]


async def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--limit", type=int, default=100)
    ap.add_argument("--dry", action="store_true")
    a = ap.parse_args()

    con = sqlite3.connect(DB, timeout=30)
    con.executescript(DDL)
    con.commit()
    # 优先查最久没查过的
    done = {r[0] for r in con.execute(
        "select name from msg_alive where checked_at > ?", (int(time.time()) - 86400 * 6,))}
    rows = [c for c in candidates(a.limit * 6) if c[0] not in done][:a.limit]
    if not rows:
        print("  全部近期查过，本轮跳过")
        return 0

    from telethon import TelegramClient, functions, types
    from telethon.sessions import StringSession
    dead = []
    now = int(time.time())
    async with TelegramClient(StringSession(os.environ["TG_SESSION_STRING"]),
                              int(os.environ.get("TG_API_ID") or 0),
                              os.environ.get("TG_API_HASH")) as c:
        by_ch = {}
        for name, ch, mid in rows:
            by_ch.setdefault(str(ch), []).append((name, int(mid)))
        for ch, items in by_ch.items():
            try:
                ent = await c.get_entity(int("-100%s" % str(ch).replace("-100", "")))
            except Exception:                                     # noqa: BLE001
                continue
            for i in range(0, len(items), 100):
                chunk = items[i:i + 100]
                try:
                    res = await c(functions.channels.GetMessagesRequest(
                        channel=ent, id=[types.InputMessageID(id=m) for _n, m in chunk]))
                except Exception as e:                            # noqa: BLE001
                    print("  ! 批次失败 %s" % str(e)[:50])
                    continue
                alive = {m.id for m in res.messages if not isinstance(m, types.MessageEmpty)}
                for name, mid in chunk:
                    if mid in alive:
                        con.execute("INSERT INTO msg_alive(name,channel,msg_id,ok_at,checked_at) "
                                    "VALUES(?,?,?,?,?) ON CONFLICT(name) DO UPDATE SET "
                                    "ok_at=excluded.ok_at, checked_at=excluded.checked_at, dead_at=0",
                                    (name, ch, mid, now, now))
                    else:
                        dead.append((name, ch, mid))
                        con.execute("INSERT INTO msg_alive(name,channel,msg_id,dead_at,checked_at) "
                                    "VALUES(?,?,?,?,?) ON CONFLICT(name) DO UPDATE SET "
                                    "dead_at=excluded.dead_at, checked_at=excluded.checked_at",
                                    (name, ch, mid, now, now))
                con.commit()
    print("  查了 %d 个文件，消息不存在 %d 个" % (len(rows), len(dead)))
    con.close()
    if dead:
        for n, _ch, _mid in dead[:10]:
            print("   ✗ %s" % n[-50:])
        # 判定当场交给修复链（msg_alive + read_verify + 台账 bytes_lost），
        # 口径统一在 mark_lost 里，别再各写一份。
        print("  已挂账 %d 条 → requeue_dead 会捡到" % mark_lost(dead))
    return 0


if __name__ == "__main__":
    sys.exit(asyncio.run(main()))
