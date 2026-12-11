#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""tg_login.py —— 非交互式 TG 登录（两段式）+ 直接装进指定 slot。

为什么重写（2026-12-11，用户要求「添加一个 tg 号，按之前流程，优化之前流程」）
------------------------------------------------------------------------------
旧版是纯 `input()` 交互脚本：只能在终端里人肉敲手机号和验证码，且固定写到
`/tmp/tg_session_new.txt`，装进 runner 全靠手工 sed。实际用起来三个问题：

  1. agent / cron 里跑不了（没有 TTY，input() 直接 EOF）；
  2. 验证码是一次性等待 —— 人一离开就得从头再来，还会撞 TG 频率限制；
  3. 写完不登记、不校验，「装进去了」和「能用」之间没有证据。

新版拆成两段，任何一段都能由不同的人/进程在任意时间完成：

    --send            发验证码，把 phone_code_hash 存进该 slot 私有的 pending 文件
    --code N          提交验证码，拿到 session（成功写 .session.pending）
    --install         把 session 写成该 slot 的 TG_SESSION_STRING_N（原子替换）
    --check           读回并 GetMe + 一次真实上传探测，证明这个号真能用

安全约定：
  · session 只落文件/写进 env，**永不打到 stdout**；
  · pending 与 env 都是 0600；
  · `--install` 拒绝覆盖已有非空 session（除非 --force），避免把好号顶掉；
  · session 必须在**它将要运行的那台机器**上生成 —— 跨机复制 = 双 IP = 封号
    （E452 已经吃过一次这个亏）。
"""
from __future__ import annotations

import argparse
import asyncio
import json
import os
import re
import sys
import time

ENV_DEFAULT = "/opt/embytg-runner/runner.env"


def load_env(path):
    d = {}
    for line in open(path, encoding="utf-8"):
        line = line.strip()
        if "=" in line and not line.startswith("#"):
            k, _, v = line.partition("=")
            d[k.strip()] = v.strip().strip('"').strip("'")
    return d


def slot_of(path):
    d = load_env(path)
    m = re.search(r"(\d+)", d.get("RUNNER_SLOT") or "")
    return m.group(1) if m else ""


def pending_path(env_path):
    return os.path.join(os.path.dirname(os.path.abspath(env_path)), ".login_pending.json")


def half_path(env_path):
    """发起验证码时的半成品 session（同一把 auth key，第二段必须复用）。"""
    return os.path.join(os.path.dirname(os.path.abspath(env_path)), ".pending_session")


def session_path(env_path):
    return os.path.join(os.path.dirname(os.path.abspath(env_path)), ".session.pending")


def _write_private(path, text):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    tmp = path + ".tmp"
    fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    with os.fdopen(fd, "w", encoding="utf-8") as f:
        f.write(text)
    os.chmod(tmp, 0o600)
    os.replace(tmp, path)


def _read_private(path):
    try:
        return open(path, encoding="utf-8").read().strip()
    except Exception:                                          # noqa: BLE001
        return ""


async def do_send(env, phone):
    from telethon import TelegramClient
    from telethon.sessions import StringSession

    # 2026-12-11 根因：验证码绑定在「发起请求的那把 auth key」上。
    # 旧的两段式每次新建 StringSession → 第二段换了一把 key → TG 一律
    # 回 PHONE_CODE_EXPIRED（哪怕只隔 48 秒）。所以这里必须把半成品
    # session 落盘，--code 复用同一把，登录才成立。
    client = TelegramClient(StringSession(), int(env["TG_API_ID"]), env["TG_API_HASH"])
    await client.connect()
    try:
        sent = await client.send_code_request(phone)
        _write_private(half_path(env["_path"]), client.session.save())
        _write_private(pending_path(env["_path"]),
                       json.dumps({"phone": phone,
                                   "phone_code_hash": sent.phone_code_hash,
                                   "type": type(sent.type).__name__,
                                   "ts": int(time.time())}, ensure_ascii=False))
        print("✔ 验证码已发出：phone=%s type=%s at %s"
              % (phone, type(sent.type).__name__, time.strftime("%H:%M:%S")))
        print("  ⚠ 每次补发都会让上一条码作废 —— 请只认**最新一条**。")
        print("  收到码后：tg_login.py --env %s --code <验证码> --install" % env["_path"])
        return 0
    finally:
        await client.disconnect()


async def do_code(env, code):
    from telethon import TelegramClient
    from telethon.sessions import StringSession

    st = {}
    try:
        st = json.loads(_read_private(pending_path(env["_path"])) or "{}")
    except Exception:                                          # noqa: BLE001
        pass
    phone, h = st.get("phone"), st.get("phone_code_hash")
    if not (phone and h):
        print("✘ 没有 pending 记录：先在同一台机器、同一个 --env 上跑 --send")
        return 2

    half = _read_private(half_path(env["_path"]))
    if not half:
        print("✘ 没有半成品 session（--send 那一步没留下钥匙）：重新 --send 一次")
        return 2
    client = TelegramClient(StringSession(half), int(env["TG_API_ID"]), env["TG_API_HASH"])
    await client.connect()
    try:
        try:
            await client.sign_in(phone=phone, code=code, phone_code_hash=h)
        except Exception as e:                                 # noqa: BLE001
            name = type(e).__name__
            if "SessionPasswordNeeded" in name:
                print("✘ 该号开了两步验证：本流程按「无 2FA」设计，需人工处理")
                return 3
            # 2026-12-11 实测：人隔几分钟再给码就会过期（PhoneCodeExpiredError），
            # 旧流程到这里就死。现在自动补发一次，让用户只重新看一次码即可。
            if os.environ.get("TG_LOGIN_NO_RESEND") == "1":
                print("！验证码已过期（%s）。当前设置了 TG_LOGIN_NO_RESEND=1，"
                      "**不补发**，避免把用户手上那条新码又作废。" % name)
                print("  需要新码请显式跑 --send。")
                return 5
            if "PhoneCodeExpired" in name or "CodeExpired" in name:
                try:
                    sent = await client.send_code_request(phone)
                    _write_private(pending_path(env["_path"]),
                                   json.dumps({"phone": phone,
                                               "phone_code_hash": sent.phone_code_hash,
                                               "type": type(sent.type).__name__,
                                               "ts": int(time.time())}, ensure_ascii=False))
                    print("！验证码已过期（%s），已自动补发新码：type=%s"
                          % (name, type(sent.type).__name__))
                    print("  重新给一次新码即可，其余不用动。")
                    return 5
                except Exception as e2:                        # noqa: BLE001
                    n2 = type(e2).__name__
                    if "FloodWait" in n2:
                        print("！补发被限流：请等 %s 秒后再试" % getattr(e2, "seconds", "?"))
                    else:
                        print("！补发失败：%s: %s" % (n2, str(e2)[:100]))
                    return 6
            print("✘ 验证码失败：%s: %s" % (name, str(e)[:120]))
            return 4
        me = await client.get_me()
        sess = client.session.save()
        _write_private(session_path(env["_path"]), sess)
        print("✔ 登录成功：%s (@%s) id=%s" % (me.first_name or "", me.username or "-", me.id))
        print("  session 已写 %s（600，%d 字符）" % (session_path(env["_path"]), len(sess)))
        return 0
    finally:
        await client.disconnect()


def do_install(env_path, force=False):
    sess = _read_private(session_path(env_path))
    if not sess:
        print("✘ 没有待安装 session（先完成 --send / --code）")
        return 2
    slot = slot_of(env_path)
    if not slot:
        print("✘ 这个 env 里没有 RUNNER_SLOT，拒绝装（不知道装到哪一槽）")
        return 2
    key = "TG_SESSION_STRING_%s" % slot
    text = open(env_path, encoding="utf-8").read()
    cur = load_env(env_path).get(key, "")
    if cur and not force:
        print("✘ %s 已有非空值（%d 字符），拒绝覆盖。确认要换再 --force" % (key, len(cur)))
        return 3
    if re.search(r"^%s=.*$" % re.escape(key), text, re.M):
        new = re.sub(r"^%s=.*$" % re.escape(key), "%s=%s" % (key, sess), text,
                     count=1, flags=re.M)
    else:
        new = text if (text.endswith("\n") or not text) else text + "\n"
        new += "%s=%s\n" % (key, sess)
    tmp = env_path + ".tmp"
    fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    with os.fdopen(fd, "w", encoding="utf-8") as f:
        f.write(new)
    os.chmod(tmp, 0o600)
    os.replace(tmp, env_path)                  # 原子替换，绝不原地 truncate
    print("✔ 已写入 %s → %s（%d 字符，env 仍 600）"
          % (os.path.basename(env_path), key, len(sess)))
    print("  下一步：重启该槽 runner 让它生效 → tg_login.py --env %s --check" % env_path)
    return 0


async def do_check(env_path):
    from telethon import TelegramClient
    from telethon.sessions import StringSession

    env = load_env(env_path)
    slot = slot_of(env_path)
    key = "TG_SESSION_STRING_%s" % slot
    sess = env.get(key, "")
    if not sess:
        print("✘ %s 是空的" % key)
        return 2
    client = TelegramClient(StringSession(sess), int(env["TG_API_ID"]), env["TG_API_HASH"])
    await client.connect()
    try:
        if not await client.is_user_authorized():
            print("✘ session 存在但未授权（可能已失效/被顶）")
            return 3
        me = await client.get_me()
        print("✔ 授权正常：%s (@%s) id=%s" % (me.first_name or "", me.username or "-", me.id))
        try:
            msg = await client.send_file("me", b"\x00", file_name="embytg_probe.bin",
                                         caption="embytg login probe")
            await msg.delete()
            print("✔ 上传探测通过（1 字节发到收藏夹并删除）")
        except Exception as e:                                 # noqa: BLE001
            print("⚠ 上传探测失败：%s: %s" % (type(e).__name__, str(e)[:100]))
            return 4
        return 0
    finally:
        await client.disconnect()


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--env", default=ENV_DEFAULT)
    ap.add_argument("--phone")
    ap.add_argument("--send", action="store_true")
    ap.add_argument("--code")
    ap.add_argument("--install", action="store_true")
    ap.add_argument("--check", action="store_true")
    ap.add_argument("--force", action="store_true")
    a = ap.parse_args()

    if not os.path.exists(a.env):
        print("✘ env 不存在：%s" % a.env)
        return 2
    env = load_env(a.env)
    env["_path"] = a.env
    for k in ("TG_API_ID", "TG_API_HASH"):
        if not env.get(k):
            print("✘ %s 缺 %s" % (a.env, k))
            return 2

    if a.send:
        phone = a.phone or ""
        if not phone.startswith("+"):
            print("✘ 手机号要带国家号，例如 +573008317800")
            return 2
        return asyncio.run(do_send(env, phone))
    if a.code:
        return asyncio.run(do_code(env, a.code.strip()))
    if a.install:
        return do_install(a.env, a.force)
    if a.check:
        return asyncio.run(do_check(a.env))
    ap.print_help()
    return 0


if __name__ == "__main__":
    sys.exit(main())
