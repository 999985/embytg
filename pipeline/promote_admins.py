#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""promote_admins.py —— 用频道创建者把号提成管理员（存储频道里唯一能授予权限的人）。

为什么要有（2026-12-05）：
  slot6（9169138902）在 lane6 上报 `NO_ADMIN_CHANNEL 本号在所有候选频道都没有发帖权限`，
  整条 lane 空转。之前 12-04 提过一次权，但代码是临时写在 scratch 里的，清掉就没了。
  用户的原则是「加一个号就该自动生效」，所以这一步必须是常驻工具，不是一次性脚本。

做法：
  · 用 slot1（存储频道创建者）登录；
  · 对每个频道 `iter_participants(aggressive=True)` 拿到目标号的 entity
    （只有 user_id 拿不到 entity，缺 access_hash —— 这是上次踩过的坑）；
  · `EditAdminRequest` 授予 post_messages + edit_messages + delete_messages；
  · 最后用 `GetParticipantRequest` 复核 `admin_rights.post_messages`，不信 API 返回 200。

用法：
  python3 promote_admins.py --users 9169138902            # 默认三个存储频道
  python3 promote_admins.py --users 9169138902 --dry
  python3 promote_admins.py --users all                   # 从 runner.env 里取全部号
"""
import argparse
import asyncio
import os
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)

CHANNELS = [-1004413117262, -1004399400532, -1004302394874]   # emby / emby-3 / emby-2
CHANNEL_NAMES = {-1004413117262: "emby", -1004399400532: "emby-3", -1004302394874: "emby-2"}


def _env():
    d = {}
    for line in open("/opt/embytg-runner/runner.env", encoding="utf-8", errors="ignore"):
        if "=" in line and not line.lstrip().startswith("#"):
            k, v = line.rstrip("\n").split("=", 1)
            d[k.strip()] = v.strip().strip('"').strip("'")
    return d


async def run(users, dry):
    from telethon import TelegramClient
    from telethon.sessions import StringSession
    from telethon.tl.functions.channels import EditAdminRequest, GetParticipantRequest
    from telethon.tl.types import ChatAdminRights

    env = _env()
    sess = env.get("TG_SESSION_STRING") or ""
    if not sess:
        print("  取不到 slot1 的 session（runner.env 没有 TG_SESSION_STRING）")
        return 2

    rights = ChatAdminRights(post_messages=True, edit_messages=True,
                             delete_messages=True, invite_users=True,
                             pin_messages=True, manage_topics=True)
    c = TelegramClient(StringSession(sess), int(env["TG_API_ID"]), env["TG_API_HASH"])
    await c.connect()

    ok_all = True
    for ch in CHANNELS:
        name = CHANNEL_NAMES.get(ch, str(ch))
        try:
            ent = await c.get_entity(ch)
        except Exception as e:                                 # noqa: BLE001
            print("  [%s] 取频道失败：%s" % (name, str(e)[:70]))
            ok_all = False
            continue
        # user_id -> entity（缺 access_hash 时必须从参与者里捞）
        want = set(users)
        found = {}
        try:
            async for u in c.iter_participants(ent, aggressive=True):
                if u.id in want:
                    found[u.id] = u
        except Exception as e:                                 # noqa: BLE001
            print("  [%s] 取参与者失败：%s" % (name, str(e)[:70]))
        for uid in users:
            u = found.get(uid)
            if u is None:
                print("  [%s] %s 不在频道成员里（先让它加入）" % (name, uid))
                ok_all = False
                continue
            if dry:
                print("  [%s] %s 将提为管理员（dry）" % (name, uid))
                continue
            try:
                await c(EditAdminRequest(channel=ent, user_id=u, admin_rights=rights,
                                         rank="embytg"))
            except Exception as e:                             # noqa: BLE001
                print("  [%s] %s 提权失败：%s" % (name, uid, str(e)[:80]))
                ok_all = False
                continue
            # 复核（不信 200）
            try:
                p = await c(GetParticipantRequest(channel=ent, participant=u))
                ar = getattr(getattr(p, "participant", None), "admin_rights", None)
                got = bool(ar and getattr(ar, "post_messages", False))
                print("  [%s] %s 发帖权限=%s" % (name, uid, "OK" if got else "NO"))
                ok_all = ok_all and got
            except Exception as e:                             # noqa: BLE001
                print("  [%s] %s 复核失败：%s" % (name, uid, str(e)[:70]))
                ok_all = False
    await c.disconnect()
    return 0 if ok_all else 1


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--users", default="", help="逗号分隔的 user_id，或 all")
    ap.add_argument("--dry", action="store_true")
    a = ap.parse_args()
    if a.users.strip().lower() == "all":
        users = []
        for k, v in _env().items():
            if k.startswith("TG_SESSION_STRING_") and v:
                users.append(int(k.rsplit("_", 1)[1]))
        users = [u for u in users if u > 2]
    else:
        users = [int(x) for x in a.users.replace(" ", "").split(",") if x.strip().isdigit()]
    if not users:
        print("  没给用户（--users 9169138902 或 --users all）")
        return 2
    print("  目标号：%s  频道：%s" % (users, [CHANNEL_NAMES[c] for c in CHANNELS]))
    return asyncio.run(run(users, a.dry))


if __name__ == "__main__":
    raise SystemExit(main())
