#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""forward_import.py —— 频道里已有的片，**零上行**入库。

原理：Telegram 的转发是**服务端复制**，文件字节不经本机网络。所以只要源频道
里已经有这部片，转发到存储频道 + 登记即可，完全不消耗上传带宽。

（tgsrc_copy.py 是「下载再上传」，那要吃掉一整集的流量；这里走转发。）

用法：
    python3 forward_import.py --channel yfqh06 --msg 2165 \
        --dir "Movies/动漫电影/斗破苍穹剧场版：双帝之战 (2026)" \
        --name "斗破苍穹剧场版：双帝之战 (2026) - 2160p.mp4" \
        --tmdb 1374700 --lib "Movies/动漫电影" --year 2026 --apply

不加 --apply 只做检查（转发前先看清楚）。
"""
import argparse
import asyncio
import json
import os
import re
import time
import sys
import urllib.request

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
sys.path.insert(0, "/opt/embytg-runner")

import tgpipe as TP                    # noqa: E402  (teldrive 登记)
import emos_import as EI               # noqa: E402  (tg.db 登记 / NFO / 扫描)
import gha_state as GS                 # noqa: E402
from movie_layout import canonical_movie_folder
import identity_notes as IDN           # noqa: E402  E656：「TMDB 无此片」唯一词表
from telethon import TelegramClient    # noqa: E402
from telethon.sessions import StringSession  # noqa: E402

RUNNER_ENV = "/opt/embytg-runner/runner.env"
STORE_CH = -1004413117262   # 存储频道（必须带 -100 前缀，否则被当成用户）
MNT = "/opt/embytg/mnt/embytg"


def load_env():
    env = {}
    for line in open(RUNNER_ENV, encoding="utf-8"):
        m = re.match(r"^([A-Z0-9_]+)=(.*)$", line.strip())
        if m:
            env[m.group(1)] = m.group(2).strip().strip('"').strip("'")
    return env


def pick_slot():
    rid = "fwd-%d" % os.getpid()
    for n in (1, 2, 3, 4):
        if GS.slot_lease(n, rid, ttl=1800):
            return n, rid
    raise SystemExit("没有空闲 slot")


async def do_forward(env, slot, channel, msg, name):
    sess = env.get("TG_SESSION_STRING" if slot == 1 else "TG_SESSION_STRING_%d" % slot) \
        or env["TG_SESSION_STRING"]
    c = TelegramClient(StringSession(sess), int(env["TG_API_ID"]), env["TG_API_HASH"])
    await c.connect()
    try:
        src = await c.get_entity(channel)
        new = await c.forward_messages(STORE_CH, msg, from_peer=src)
        if isinstance(new, list):
            new = new[0]
        f = new.file
        return {"message_id": new.id, "size": (f.size if f else 0),
                "name": (f.name if f else name)}
    finally:
        await c.disconnect()


def write_movie_nfo(dir_path, name, tmdb, title, year):
    base = os.path.splitext(name)[0]
    p = os.path.join(dir_path, base + ".nfo")
    xml = ("<?xml version=\"1.0\" encoding=\"utf-8\"?>\n<movie>\n"
           "  <title>%s</title>\n  <year>%s</year>\n"
           "  <uniqueid type=\"tmdb\" default=\"true\">%s</uniqueid>\n"
           "</movie>\n" % (title, year or "", tmdb or ""))
    with open(p, "w", encoding="utf-8") as fh:
        fh.write(xml)
    return p


def _register_movie_tgdb(a, fid, part):
    """电影直写 tg.db 台账（register_tgdb 经 pc_register --tgdb 只认季集，电影会拒）。"""
    import sqlite3 as _s
    mid, sz = part
    rel = "%s/%s" % (a.dir.strip("/"), a.name)
    path = "/opt/embytg/mnt/embytg/" + rel
    now = int(time.time())
    title = a.title or os.path.splitext(a.name)[0]
    try:
        c = _s.connect("/opt/embytg/pipeline/tg.db", timeout=30)
        c.execute("""insert or replace into resource_state
            (path,rel,lib,kind,title,tmdb,size,landed_at,probed_at,width,height,dur_sec,vcodec,acodec,subs,stage,note)
            values(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
            (path, rel, a.lib, "movie", title, int(a.tmdb or 0), sz, now, now,
             0, 0, 0, "", "", 0, "ingested", "forward_import"))
        val = {"ch": a.channel, "msg": mid, "name": a.name, "file_id": fid,
               "parts": [mid], "src": "tmdb" if a.tmdb else "forward",
               "mid": int(a.tmdb or 0), "lib": a.lib, "ts": now}
        c.execute("insert or replace into state_key(k,val) values(?,?)",
                  ("movie|n:%s|()|%s" % (a.title or title, os.path.splitext(a.name)[1]),
                   json.dumps(val, ensure_ascii=False)))
        c.commit(); c.close()
        return True
    except Exception as e:                                          # noqa: BLE001
        print("  电影台账登记失败：%s" % str(e)[:120], flush=True)
        return False


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--channel", required=True)
    ap.add_argument("--msg", type=int, required=True)
    ap.add_argument("--dir", required=True)
    ap.add_argument("--name", required=True)
    ap.add_argument("--tmdb", default="")
    ap.add_argument("--lib", default="Movies")
    ap.add_argument("--title", default="")
    ap.add_argument("--year", default="")
    ap.add_argument("--apply", action="store_true")
    ap.add_argument("--force", action="store_true",
                    help="无 tmdb 也强行入库（会在台账留 identity_unknown，等于埋一条噪音）")
    a = ap.parse_args()

    if a.dir.strip('/').startswith('Movies/'):
        try:
            a.dir = canonical_movie_folder(a.dir)
        except ValueError as exc:
            print(f"✘ 电影目标路径不符合布局策略: {exc}", flush=True)
            return 2

    # 用户口径（2026-12-10）：「查不到 tmdb 的转存就算了」。
    # 没有 tmdb 就转发，等于往库里塞一条**无法判重、无法认片**的条目：
    # teldrive 有行、Emby 有条目，台账却因为 `if a.tmdb:` 根本没登记
    # → 三方对不上，最后只能靠人肉认片或整条删掉（16 部就是这么来的）。
    # 所以在唯一的转发入口直接挡住。
    if not a.tmdb.strip() and not a.force:
        print("✘ 没有 --tmdb：查不到 tmdb 的转存不入库（用户 2026-12-10 口径）。\n"
              "  先认片拿到 tmdb id；确要强行入库加 --force。", flush=True)
        return 2

    env = load_env()
    slot, rid = pick_slot()
    try:
        print("  用 slot%d 转发 @%s msg=%d → 存储频道" % (slot, a.channel, a.msg),
              flush=True)
        if not a.apply:
            print("  DRY：目标 %s/%s" % (a.dir, a.name))
            return 0
        r = asyncio.run(do_forward(env, slot, a.channel, a.msg, a.name))
        print("  转发完成: 新 msg=%s  %.2f GB" % (r["message_id"], r["size"] / 1e9))

        parent = None
        for seg in a.dir.strip("/").split("/"):
            parent = TP.ensure_folder(seg, parent)
        fid, total = TP.register(parent, a.name, [(r["message_id"], r["size"])])
        print("  teldrive 已登记: %s  %.2f GB" % (fid[:8], total / 1e9))

        # 台账必须登记，**跟有没有 tmdb 无关**：不登记就会出现
        # 「teldrive 有行 / Emby 有条目 / 台账没有」——三方对不上，判重和巡检都看不见它。
        # 2026-12-12 修两个 bug：
        #   ① register_tgdb 期望 parts=[(message_id,size)] tuple，旧代码传 dict 列表 →
        #      ValueError: too many values to unpack，登记永远失败、留半成品。
        #   ② register_tgdb 走 pc_register --tgdb，那个入口强制要 Season/SxxExx，
        #      电影（name 无季集）必然被拒。电影改为直接写 resource_state + state_key。
        parts = [(int(r["message_id"]), int(r["size"]))]
        if re.search(r'S\d{1,2}E\d{1,4}', a.name, re.I):
            ok = EI.register_tgdb(a.dir, fid, a.name, parts, int(a.tmdb or 0), a.lib)
            print("  tg.db 登记:", "OK" if ok else "失败")
        else:
            ok = _register_movie_tgdb(a, fid, parts[0])
            print("  tg.db 登记(电影):", "OK" if ok else "失败")
        if not a.tmdb:
            # --force 强行入库的：明确标成 identity_unknown，巡检会跳过而不是天天报
            import sqlite3 as _s
            _rel = "%s/%s" % (a.dir.strip("/"), a.name)
            _c = _s.connect("/opt/embytg/pipeline/tg.db", timeout=30)
            _c.execute("update resource_state set note=? where rel=?", (IDN.NO_TMDB_NOTE, _rel))
            _c.commit()
            _c.close()
            print("  已标记 identity_unknown（无 tmdb）")

        dest_dir = os.path.join(MNT, a.dir)
        os.makedirs(dest_dir, exist_ok=True)
        nfo = write_movie_nfo(dest_dir, a.name, a.tmdb,
                              a.title or a.name.rsplit(" - ", 1)[0], a.year)
        print("  NFO:", nfo)
        EI.scan_one("/mnt/embytg/%s/%s" % (a.dir.strip("/"), a.name))
        print("  已触发 Emby 扫描")
        return 0
    finally:
        GS.slot_release(slot, rid)


if __name__ == "__main__":
    sys.exit(main())
