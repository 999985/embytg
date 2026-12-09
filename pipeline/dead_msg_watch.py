"""15 分钟档的「消息还在不在」哨兵。

为什么需要（2026-12-02）：平台删消息目前只能等次日 daily_ops 才发现 —— 中间
十几个小时里，Emby 上那部片子是「点得开、播不动」。今天 9 条就是这么过的夜。

做法：轮转抽一批文件，查它们**首分片的消息**是否存在（channels.GetMessages，
一次 100 个，1 次请求/轮）。不读字节，所以不受带宽影响。
  - 消息不存在   → 立即记进 dead_msgs，并标进 read_verify（fail_at），
                   下一次 repair/requeue 就会捡到
  - 消息存在     → 只更新 last_checked

只查**视频**：.nfo/.jpg 这些侧车同样躺在 teldrive（.nfo 25,800、海报 5,854），
但它们的消息被删不会让用户「点开转圈」，而且 NFO 缺失有 nfoheal、海报可重抓。
旧版把侧车和正片混在一个队列里抽，等于把一半的检查预算花在可再生文件上。

时间预算：100 个/15 分钟 = 9,600/天 → 2.4 万个视频约 2.5 天走完一轮（LRU 确定覆盖）。
"""
import argparse
import asyncio
import json
import os
import sqlite3
import subprocess
import sys
import time

HERE = "/opt/embytg/pipeline"
DB = os.path.join(HERE, "tg.db")
if HERE not in sys.path:
    sys.path.insert(0, HERE)
import tgstore                                              # noqa: E402


def _tx(con, body):
    """所有写都走 tgstore._write_tx（BEGIN IMMEDIATE + 指数退避）。

    2026-12-09（E437）：12-08 18:12 本轮在 `delete from msg_alive` 上撞
    `sqlite3.OperationalError: database is locked`（连接写了 timeout=30 也不生效）。
    根因是裸写走 **DEFERRED**：先拿读快照，写时才升级写锁，中间只要有别的进程
    提交过就立刻 BUSY_SNAPSHOT —— busy_timeout 不参与等待（E237/E417 同一类）。
    全项目已经有唯一正确写法（tgstore._write_tx），本文件不要再各写一份。
    """
    return tgstore._write_tx(con, body)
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

    def _body(c):
        n = 0
        for name, ch, mid in pairs:
            c.execute("INSERT INTO msg_alive(name,channel,msg_id,dead_at,checked_at) "
                      "VALUES(?,?,?,?,?) ON CONFLICT(name) DO UPDATE SET "
                      "dead_at=excluded.dead_at, checked_at=excluded.checked_at",
                      (name, str(ch), int(mid), now, now))
            row = c.execute("select rel from resource_state where rel like ?",
                            ("%" + name,)).fetchone()
            if row:
                c.execute("INSERT INTO read_verify(path,ok_at,fail_at,err,tries) "
                          "VALUES(?,0,?,?,1) ON CONFLICT(path) DO UPDATE SET "
                          "fail_at=excluded.fail_at, err=excluded.err",
                          (row[0], now, "平台已删消息（核对发现）"))
                c.execute("UPDATE resource_state SET note = trim(coalesce(note,'') || ' bytes_lost') "
                          "WHERE rel = ? AND coalesce(note,'') NOT LIKE '%bytes_lost%'",
                          (row[0],))
                n += 1
        return n

    try:
        # 三处写必须同生同死（msg_alive / read_verify / 台账），单事务 + 排队拿写锁
        return _tx(con, _body)
    finally:
        con.close()


MEDIA = ("mp4", "mkv", "mov", "ts", "m4v", "avi", "webm", "wmv", "flv", "iso", "rmvb", "mpg")
MEDIA_SQL = "(" + " or ".join("name like '%%.%s'" % e for e in MEDIA) + ")"
MIN_RECHECK = 1800          # 刚查过的 30 分钟内不重复查（防抖动）
DEAD_RECHECK = 7 * 86400    # 判死的再复查间隔（换片/重传会把消息 id 换新，能救回）
SEED_MIN = 200              # 台账落后真源多少条才补种（否则每轮白扫一遍 postgres）
SEED_FULL_SEC = 6 * 3600    # 无论落后与否，每 6h 做一次全量对齐（清旧名，防 have 虚高）
SEED_PAGE = 5000


def pick_names(con, limit, now):
    """按「最久没查过」取样本（LRU），不再 random()。

    2026-12-05（E370）：原来是 `order by random() limit 600`，再在 Python 里
    过滤「6 天内查过的」。两个后果：
      ① 覆盖不确定 —— 9000/天 的检查力对 5.2 万文件是 5.8 天一轮，随机抽样
         6 天窗口下每轮只真正覆盖约一半，剩下的一半可能连续十几天轮不到，
         平台删消息就十几天发现不了（用户点开是转圈）；
      ② `order by random()` 每次要对全表排序，5.5 万行 77ms，20 万集会随着
         文件数线性涨，而这件事每 15 分钟做一次。
    改成 checked_at 升序：没查过的（checked_at=0）先查，之后严格轮转，
    每一轮覆盖是确定的；判死的 7 天复查一次（若期间换片重传，rows_for()
    取到的是**当前**消息 id，会把 dead_at 清回来）。
    """
    floor = int(now) - MIN_RECHECK
    dead_floor = int(now) - DEAD_RECHECK
    return [(r[0], r[1], r[2]) for r in con.execute(
        "select name, channel, msg_id from msg_alive "
        "where " + MEDIA_SQL + " "
        "and ((dead_at=0 and checked_at < ?) or (dead_at>0 and checked_at < ?)) "
        "order by checked_at asc limit ?",
        (floor, dead_floor, int(limit)))]


def _sql_lit(s):
    return "'" + str(s).replace("'", "''") + "'"


def _psql(sql):
    r = subprocess.run(PSQL + ["-c", sql], capture_output=True, text=True, timeout=60)
    return [l.split("\t") for l in (r.stdout or "").splitlines() if l.count("\t") == 2]


def rows_for(names):
    """用**当前**的 channel/message_id 回填样本；库中已不存在的名字顺手清掉。

    回填是必须的：换片/升级会换 file_parts.message_id 而不换名字，拿
    msg_alive 里存的旧 id 去查必然「不存在」，会把好片误判成平台删消息。
    """
    if not names:
        return []
    out, found = [], set()
    for i in range(0, len(names), 200):
        chunk = names[i:i + 200]
        where = ",".join(_sql_lit(n) for n, _c, _m in chunk)
        for row in _psql(
                "select f.name, fp.channel_id, fp.message_id from files f "
                "join file_parts fp on fp.file_id=f.id and fp.part_no=1 "
                "where f.status='active' and f.kind='file' and f.name in (%s)" % where):
            out.append(row)
            found.add(row[0])
    gone = [n for n, _c, _m in names if n not in found]
    if gone:
        con = sqlite3.connect(DB, timeout=30)
        try:
            _tx(con, lambda c: c.executemany(
                "delete from msg_alive where name=?", [(n,) for n in gone]))
        finally:
            con.close()
    return out


def pg_total():
    r = subprocess.run(PSQL + ["-c", "select count(*) from files f join file_parts fp "
                               "on fp.file_id=f.id and fp.part_no=1 where f.status='active' "
                               "and f.kind='file' and (%s)" % (
                                   " or ".join("f.name like '%%.%s'" % e for e in MEDIA))],
                       capture_output=True, text=True, timeout=30)
    try:
        return int((r.stdout or "0").strip() or 0)
    except ValueError:
        return 0


SEED_MIN = 200              # 台账落后真源多少条才整体对齐（否则每轮白扫一遍 postgres）


def _seed_sql(limit=None):
    return "select f.name, fp.channel_id, fp.message_id from files f " \
           "join file_parts fp on fp.file_id=f.id and fp.part_no=1 " \
           "where f.status='active' and f.kind='file' and (%s) " \
           "order by f.created_at%s" % (
               " or ".join("f.name like '%%.%s'" % e for e in MEDIA),
               (" limit %d" % limit) if limit else "")


def _insert_fresh(con, rows):
    """rows: [(name, channel, message_id)] → 只插入未登记的，返回条数。"""
    inserted = 0
    names = [r[0] for r in rows]
    known = set()
    for i in range(0, len(names), 500):
        chunk = names[i:i + 500]
        q = ",".join("?" * len(chunk))
        known |= {r[0] for r in con.execute(
            "select name from msg_alive where name in (%s)" % q, chunk)}
    seen = set()
    fresh = []
    for r in rows:
        if r[0] in known or r[0] in seen:
            continue
        seen.add(r[0])
        fresh.append(r)
    if fresh:
        _tx(con, lambda c: c.executemany(
            "insert or ignore into msg_alive(name,channel,msg_id,checked_at) "
            "values(?,?,?,0)", [(r[0], r[1], int(r[2])) for r in fresh]))
        inserted = len(fresh)
    return inserted


def seed_missing(con, force=False):
    """把 msg_alive 与 teldrive 真源对齐（新文件必须尽快进巡检范围）。

    2026-12-05 实测：真源 24,069 个视频，msg_alive 只有 18,846 行 —— 旧逻辑靠
    `random()` 抽样顺带发现新名字，覆盖率是随机的。巡检改成 LRU 之后，补给
    必须是确定的：这里按「真源里还没登记的名字」整体补齐（只补视频，见文件头）。

    只在落后 > SEED_MIN 条时才扫一次真源（一次 ~2MB 行集，20 万集约 8MB），
    对齐后每轮只做两次 COUNT，不再动数据。--seed-all 可强制立即对齐。

    2026-12-09（本轮实测踩到）：改名/换片会在 msg_alive 留下旧名字，`have`
    只涨不跌 → 一旦 have > total，`total - have <= SEED_MIN` 永远成立，
    **新文件再也进不了哨兵**（水星领航员 S01E05 改名后消息被平台删除，哨兵
    从没查过它，直到用户点开转圈）。改成：每 6 小时做一次全量对齐（补新 +
    删掉 teldrive 已不存在的旧名），`have` 因此保持诚实。
    """
    total = pg_total()
    have = con.execute("select count(*) from msg_alive where " + MEDIA_SQL).fetchone()[0]
    try:
        row = con.execute("select val from meta where k='msg_alive_seed_at'").fetchone()
        last_full = float(row[0]) if row and row[0] else 0.0
    except Exception:                                            # noqa: BLE001
        last_full = 0.0
    behind = total - have > SEED_MIN
    due = (time.time() - last_full) >= SEED_FULL_SEC
    if not force and not behind and not due:
        return 0
    rows = _psql(_seed_sql())
    inserted = _insert_fresh(con, rows)
    # 全量对齐时顺手清掉真源已不存在的旧名（改名/换片/删除留下的僵尸行）。
    # 只清视频行；msg_alive 本来就只登记视频（见文件头）。
    cur = {r[0] for r in rows}
    stale = [r[0] for r in con.execute(
        "select name from msg_alive where " + MEDIA_SQL) if r[0] not in cur]
    if stale:
        _tx(con, lambda c: c.executemany(
            "delete from msg_alive where name=?", [(n,) for n in stale]))
    try:
        _tx(con, lambda c: c.execute(
            "insert into meta(k,val) values('msg_alive_seed_at',?) "
            "on conflict(k) do update set val=excluded.val", (str(time.time()),)))
    except Exception:                                            # noqa: BLE001
        pass
    if stale:
        print("  台账清理 %d 条旧名（teldrive 已不存在）" % len(stale))
    return inserted



async def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--limit", type=int, default=100)
    ap.add_argument("--dry", action="store_true")
    ap.add_argument("--seed-all", action="store_true",
                    help="把 msg_alive 与 teldrive 真源全量对齐（部署后手工跑一次）")
    a = ap.parse_args()

    con = sqlite3.connect(DB, timeout=30)
    con.executescript(DDL)
    con.commit()
    seeded = seed_missing(con, force=a.seed_all)
    if seeded:
        print("  台账补种 %d 条（msg_alive 落后真源）" % seeded)
    picks = pick_names(con, a.limit * 2, int(time.time()))
    rows = rows_for(picks)[:a.limit]
    if not rows:
        print("  全部近期查过，本轮跳过")
        return 0
    if a.dry:
        for name, _ch, _mid in rows:
            print("  [dry] %s" % name[-60:])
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
                dead.extend((n, ch, mid) for n, mid in chunk if mid not in alive)

                def _write_batch(c, chunk=tuple(chunk), alive=alive, ch=ch, now=now):
                    for name, mid in chunk:
                        if mid in alive:
                            c.execute("INSERT INTO msg_alive(name,channel,msg_id,ok_at,checked_at) "
                                      "VALUES(?,?,?,?,?) ON CONFLICT(name) DO UPDATE SET "
                                      "ok_at=excluded.ok_at, checked_at=excluded.checked_at, dead_at=0",
                                      (name, ch, mid, now, now))
                        else:
                            c.execute("INSERT INTO msg_alive(name,channel,msg_id,dead_at,checked_at) "
                                      "VALUES(?,?,?,?,?) ON CONFLICT(name) DO UPDATE SET "
                                      "dead_at=excluded.dead_at, checked_at=excluded.checked_at",
                                      (name, ch, mid, now, now))

                _tx(con, _write_batch)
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
