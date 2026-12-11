#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""tg_admin_invite.py —— 管理员号生成频道邀请链接（用于把新号拉进存储频道）。

2026-12-11：新号 ccone 加好了 session 却传不了 —— 它不在 TG_STORE_CH 那三个
频道里。要拉人，管理员号必须和目标号在同一台机器上，而我们的规矩是
**session 绝不跨机复制**（双 IP 封号）。所以用邀请链接：管理员生成、
新号加入、用完撤销，两边 session 都不用动。

用法（在管理员号所在机器上跑）：
    python3 tg_admin_invite.py --env /opt/embytg-runner/runner.env
输出：每个频道一行  <channel_id> <invite_link>   （同时写 /tmp/tg_invites.txt 0600）
"""
from __future__ import annotations

import argparse
import asyncio
import os
import re
import sys

from telethon import TelegramClient
from telethon.sessions import StringSession
from telethon.tl.functions.messages import ExportChatInviteRequest


def _peer(cid):
    """频道 id 在 Telethon 里要带 -100 前缀；直接传裸 id 会被当成 User。"""
    cid = int(cid)
    return cid if cid < 0 else int("-100%d" % cid)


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


async def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--env", default="/opt/embytg-runner/runner.env")
    ap.add_argument("--revoke", help="撤销指定链接（传链接本身）")
    a = ap.parse_args()

    env = load_env(a.env)
    sess = session_of(env)
    if not sess:
        print("✘ env 里没有 session")
        return 2
    client = TelegramClient(StringSession(sess), int(env["TG_API_ID"]), env["TG_API_HASH"])
    await client.connect()
    try:
        me = await client.get_me()
        print("管理员号：%s (id=%s)" % (me.first_name or "", me.id))

        if a.revoke:
            from telethon.tl.functions.messages import EditExportedChatInviteRequest
            ent = await client.get_entity(int(a.revoke.split()[0]))
            await client(EditExportedChatInviteRequest(
                peer=ent, link=a.revoke.split()[1], revoked=True))
            print("已撤销 %s" % a.revoke.split()[0])
            return 0

        chans = [int(x) for x in (env.get("TG_STORE_CH") or "").split(",") if x.strip()]
        lines = []
        for cid in chans:
            try:
                ent = await client.get_entity(_peer(cid))
                inv = await client(ExportChatInviteRequest(peer=ent, title="add-account"))
                lines.append("%s %s" % (cid, inv.link))
                print("%s %s" % (cid, inv.link))
            except Exception as e:                             # noqa: BLE001
                print("%s ✘ 生成失败：%s: %s" % (cid, type(e).__name__, str(e)[:90]))
        if lines:
            p = "/tmp/tg_invites.txt"
            with open(p, "w", encoding="utf-8") as f:
                f.write("\n".join(lines) + "\n")
            os.chmod(p, 0o600)
            print("已写 %s（0600，%d 条）" % (p, len(lines)))
        return 0
    finally:
        await client.disconnect()


if __name__ == "__main__":
    sys.exit(asyncio.run(main()))
