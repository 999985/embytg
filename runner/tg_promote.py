#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""tg_promote.py —— 用管理员号给某个账号开频道发帖权。

2026-12-11：新号 ccone 加入三个存储频道后仍是「普通成员」，而广播频道只有
管理员能发 —— 不授这个权，第一批活必然 CHAT_WRITE_FORBIDDEN。

用法（在管理员号所在机器）：
    python3 tg_promote.py --env /opt/embytg-runner/runner.env --user 9192499989
    python3 tg_promote.py --env ... --user 9192499989 --dry-run   # 只看现状

只授最小集合：post_messages（发帖）+ delete_messages（换片时要删旧消息）。
不给 ban/add_admins 这类危险权限。
"""
from __future__ import annotations

import argparse
import asyncio
import re
import sys

from telethon import TelegramClient
from telethon.sessions import StringSession
from telethon.tl.functions.channels import EditAdminRequest, GetParticipantRequest
from telethon.tl.types import ChatAdminRights


def load_env(path):
    d = {}
    for line in open(path, encoding="utf-8"):
        line = line.strip()
        if "=" in line and not line.startswith("#"):
            k, _, v = line.partition("=")
            d[k.strip()] = v.strip().strip('"').strip("'")
    return d


def session_of(env):
    m = re.search(r"(\d+)", env.get("RUNNER_SLOT") or "")
    slot = m.group(1) if m else "1"
    return env.get("TG_SESSION_STRING_%s" % slot) or env.get("TG_SESSION_STRING") or ""


def _peer(cid):
    cid = int(cid)
    return cid if cid < 0 else int("-100%d" % cid)


async def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--env", default="/opt/embytg-runner/runner.env")
    ap.add_argument("--user", type=int, required=True)
    ap.add_argument("--dry-run", action="store_true")
    a = ap.parse_args()

    env = load_env(a.env)
    sess = session_of(env)
    client = TelegramClient(StringSession(sess), int(env["TG_API_ID"]), env["TG_API_HASH"])
    await client.connect()
    try:
        me = await client.get_me()
        print("管理员：%s (id=%s) → 目标 user=%s" % (me.first_name or "", me.id, a.user))
        chans = [int(x) for x in (env.get("TG_STORE_CH") or "").split(",") if x.strip()]
        rights = ChatAdminRights(post_messages=True, delete_messages=True)
        for cid in chans:
            try:
                ent = await client.get_entity(_peer(cid))
                title = getattr(ent, "title", str(cid))
                # 管理员号没有目标账号的 access hash（从没对话过），
                # 但目标已入频道 → 从参与者列表里把 User 实体捞出来再授权。
                user_ent = None
                try:
                    async for u in client.iter_participants(ent, limit=500):
                        if u.id == a.user:
                            user_ent = u
                            break
                except Exception:                      # noqa: BLE001
                    pass
                if user_ent is None:
                    print("  ✘ %s 频道成员里找不到 user=%s（还没加入？）"
                          % (getattr(ent, "title", cid), a.user))
                    continue
                try:
                    p = await client(GetParticipantRequest(channel=ent, participant=user_ent))
                    cur = getattr(getattr(p, "participant", None), "admin_rights", None)
                    have = bool(cur and (getattr(cur, "post_messages", False)
                                         or getattr(cur, "is_admin", False)))
                except Exception:                          # noqa: BLE001
                    have = False
                if have:
                    print("  · %-10s 已有发帖权" % title)
                    continue
                if a.dry_run:
                    print("  △ %-10s 需要授权（dry-run 未执行）" % title)
                    continue
                await client(EditAdminRequest(channel=ent, user_id=user_ent,
                                              admin_rights=rights, rank="uploader"))
                print("  ✔ %-10s 已授权发帖 + 删消息" % title)
            except Exception as e:                         # noqa: BLE001
                print("  ✘ %s 失败：%s: %s" % (cid, type(e).__name__, str(e)[:100]))
        return 0
    finally:
        await client.disconnect()


if __name__ == "__main__":
    sys.exit(asyncio.run(main()))
