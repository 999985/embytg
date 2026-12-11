#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""tg_chcheck.py —— 检查/修复某个 session 对存储频道的成员资格与发帖权。

2026-12-11 用户问：「我刚才的号没加入频道吧 怎么上传」
——对。新号只拿到 session 不等于能上传：runner 是把文件发到 TG_STORE_CH
里那三个频道，账号必须是成员（且最好有发帖权），否则第一批活就会
CHAT_NOT_FOUND / CHAT_WRITE_FORBIDDEN。

用法：
    python3 tg_chcheck.py --env /opt/embytg-runner-6/runner.env            # 只体检
    python3 tg_chcheck.py --env ... --admin-env /opt/embytg-runner/runner.env --fix
                                                                          # 用管理员号拉进频道

判定三档：
    member=yes + can_post=yes   → 可上传
    member=yes + can_post=no    → 是成员但没发帖权（普通成员），上传会 403
    member=no                   → 不在频道里
"""
from __future__ import annotations

import argparse
import asyncio
import os
import sys

from telethon import TelegramClient
from telethon.sessions import StringSession
from telethon.tl.functions.channels import InviteToChannelRequest, JoinChannelRequest
from telethon.tl.functions.messages import ImportChatInviteRequest
from telethon.tl.types import Channel


def _peer(cid):
    """频道 id 在 Telethon 里要带 -100 前缀；裸 id 会被当成 User。"""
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


def slot_of(env):
    import re
    m = re.search(r"(\d+)", env.get("RUNNER_SLOT") or "")
    return m.group(1) if m else ""


def session_of(env):
    s = slot_of(env)
    return env.get("TG_SESSION_STRING_%s" % s) or env.get("TG_SESSION_STRING") or ""


async def check(env, verbose=True):
    chans = [int(x) for x in (env.get("TG_STORE_CH") or "").split(",") if x.strip()]
    sess = session_of(env)
    if not sess:
        print("✘ 这个 env 里没有 session")
        return None
    client = TelegramClient(StringSession(sess), int(env["TG_API_ID"]), env["TG_API_HASH"])
    await client.connect()
    try:
        me = await client.get_me()
        print("账号 %s (id=%s)" % (me.first_name or "", me.id))
        out = {}
        for cid in chans:
            try:
                ent = await client.get_entity(_peer(cid))
            except Exception as e:                             # noqa: BLE001
                out[cid] = {"member": False, "can_post": False,
                            "why": "get_entity 失败: %s" % type(e).__name__}
                if verbose:
                    print("  %-14s ✘ 拿不到实体（%s）" % (cid, type(e).__name__))
                continue
            title = getattr(ent, "title", str(cid))
            try:
                part = await client.get_permissions(ent, me)
                member = True
                can_post = bool(getattr(part, "is_admin", False)
                                or getattr(part, "post_messages", False))
                why = "admin" if getattr(part, "is_admin", False) else (
                    "post_messages" if can_post else "普通成员")
            except Exception as e:                             # noqa: BLE001
                member, can_post = False, False
                why = "不是成员(%s)" % type(e).__name__
            out[cid] = {"member": member, "can_post": can_post, "why": why,
                        "title": title}
            if verbose:
                mark = "✔" if (member and can_post) else ("△" if member else "✘")
                print("  %s %-22s %-14s member=%-3s can_post=%-3s %s"
                      % (mark, title[:22], cid, member, can_post, why))
        return out
    finally:
        await client.disconnect()


async def join(env, links):
    sess = session_of(env)
    client = TelegramClient(StringSession(sess), int(env["TG_API_ID"]), env["TG_API_HASH"])
    await client.connect()
    try:
        me = await client.get_me()
        print("用 %s (id=%s) 加入频道" % (me.first_name or "", me.id))
        for ln in links:
            try:
                # 邀请链接必须走 ImportChatInvite（JoinChannel 只认 @username 或 InputChannel）
                h = ""
                if "t.me/+" in ln:
                    h = ln.split("t.me/+", 1)[1].split("?")[0].strip("/")
                if h:
                    await client(ImportChatInviteRequest(h))
                else:
                    await client(JoinChannelRequest(ln))
                print("  ✔ 已加入 %s" % ln[:38])
            except Exception as e:                             # noqa: BLE001
                n = type(e).__name__
                if "UserAlreadyParticipant" in n:
                    print("  · 已在频道 %s" % ln[:38])
                else:
                    print("  ✘ %s：%s: %s" % (ln[:38], n, str(e)[:90]))
        return 0
    finally:
        await client.disconnect()


async def fix(target_env, admin_env):
    """用管理员号把目标账号拉进缺的频道；已在频道但无发帖权的只报告。"""
    chans = [int(x) for x in (target_env.get("TG_STORE_CH") or "").split(",") if x.strip()]
    tsess = session_of(target_env)
    asess = session_of(admin_env)
    if not tsess or not asess:
        print("✘ 目标或管理员 env 缺 session")
        return 2
    tc = TelegramClient(StringSession(tsess), int(target_env["TG_API_ID"]),
                        target_env["TG_API_HASH"])
    ac = TelegramClient(StringSession(asess), int(admin_env["TG_API_ID"]),
                        admin_env["TG_API_HASH"])
    await tc.connect()
    await ac.connect()
    try:
        me = await tc.get_me()
        for cid in chans:
            try:
                ent = await ac.get_entity(_peer(cid))
            except Exception as e:                             # noqa: BLE001
                print("  %s 管理员也拿不到实体：%s" % (cid, type(e).__name__))
                continue
            try:
                part = await tc.get_permissions(ent, me)
                print("  %s 已是成员（%s），跳过" % (cid, "可发帖" if (
                    getattr(part, "is_admin", False) or getattr(part, "post_messages", False))
                    else "但无发帖权"))
                continue
            except Exception:                                  # noqa: BLE001
                pass
            # 不是成员 → 管理员拉人
            try:
                await ac(InviteToChannelRequest(channel=ent, users=[me]))
                print("  %s 已邀请 %s 入频道" % (cid, me.first_name or me.id))
            except Exception as e:                             # noqa: BLE001
                print("  %s 邀请失败：%s: %s" % (cid, type(e).__name__, str(e)[:100]))
        return 0
    finally:
        await tc.disconnect()
        await ac.disconnect()


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--env", required=True)
    ap.add_argument("--admin-env")
    ap.add_argument("--fix", action="store_true")
    ap.add_argument("--join", action="append", default=[],
                    help="邀请链接，可重复；用本 env 的账号加入")
    a = ap.parse_args()
    env = load_env(a.env)
    if a.join:
        return asyncio.run(join(env, a.join))
    if a.fix:
        if not a.admin_env:
            print("✘ --fix 需要 --admin-env")
            return 2
        return asyncio.run(fix(env, load_env(a.admin_env)))
    asyncio.run(check(env))
    return 0


if __name__ == "__main__":
    sys.exit(main())
