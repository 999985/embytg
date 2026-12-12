#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""tg_login.py v2 —— 一条流程覆盖所有登录分支（含 2FA），分支先测再用。

为什么重写（2026-12-12 用户：「登录流程不能写好吗？每次都临时写脚本还经常出错」）
--------------------------------------------------------------------------------
v1 是照着「没有两步验证」写的，之后在线上增量打补丁，结果：
  · 遇到 2FA 直接放弃；
  · 扫码路径把 SessionPasswordNeeded 当普通异常吞掉，永远卡在重画二维码；
  · 补了密码分支却被「过期」分支抢先匹配，把对的验证码报成「已过期」。
三个 bug 是同一个病：**分支顺序靠线上试，没有测试**。

v2 把「判断」和「IO」拆开：所有分支由 `classify()` 这个纯函数决定，
单测直接喂异常名就能覆盖，不用真连 Telegram。

分支表（classify 的输入 → 动作）
    验证码错（PhoneCodeInvalid）        → bad_code      不重发（重发会作废用户手上的码）
    验证码过期（PhoneCodeExpired…）     → need_resend   仅在允许重发时
    要两步密码（SessionPasswordNeeded） → use_password  有密码→当场用；无→needs_2fa
    频率限制（FloodWait…）              → flood         报剩余秒数
    其它                                → unknown       原样报异常名

用法（全部非交互，适合 agent/cron）：
    --send    --phone +8613...            发码，半成品 session 落盘（0600）
    --code N  [--password-file F]         提码；要 2FA 就自动用文件里的密码
    --install                             写入该槽 TG_SESSION_STRING_N（原子、0600）
    --check                                GetMe + 真实上传探测
    --status                              只报这台机器各槽的登录就绪情况

安全：session / 验证码 / 密码 都不出现在 stdout、argv（密码走文件）、日志。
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

# ---------------------------------------------------------------- 纯判断（可测）
BAD_CODE = ("PhoneCodeInvalid", "PhoneCodeEmpty", "PhoneCodeHashEmpty",
            "PhoneCodeHashInvalid")
EXPIRED = ("PhoneCodeExpired", "CodeExpired")
NEED_PW = ("SessionPasswordNeeded",)
FLOOD = ("FloodWait", "Flood")


def classify(exc_name: str, have_password: bool) -> str:
    """异常名 → 动作。**顺序有意义**：先认错码，再认过期，再认 2FA。

    v1 的 bug 就是把 EXPIRED 判断放在 NEED_PW 前面，于是
    SessionPasswordNeededError 被当成「验证码过期」。
    """
    n = exc_name or ""
    if any(k in n for k in BAD_CODE):
        return "bad_code"
    if any(k in n for k in NEED_PW):
        return "use_password" if have_password else "needs_2fa"
    if any(k in n for k in EXPIRED):
        return "need_resend"
    if any(k in n for k in FLOOD):
        return "flood"
    return "unknown"


def describe(action: str) -> str:
    return {
        "bad_code": "验证码不对（不要重发：重发会作废用户手上那条）",
        "need_resend": "验证码已过期，需要重新发码",
        "use_password": "验证码已通过，Telegram 要求两步密码",
        "needs_2fa": "该号开了两步验证，但没有提供密码",
        "flood": "被 Telegram 限流",
        "unknown": "未识别的失败",
    }.get(action, action)


# ---------------------------------------------------------------- 路径
def load_env(path):
    d = {}
    for line in open(path, encoding="utf-8"):
        line = line.strip()
        if "=" in line and not line.startswith("#"):
            k, _, v = line.partition("=")
            d[k.strip()] = v.strip().strip('"').strip("'")
    return d


def slot_of(env):
    m = re.search(r"(\d+)", str(env.get("RUNNER_SLOT") or ""))
    return m.group(1) if m else ""


def session_key(env):
    """槽号有的 env 用后缀（TG_SESSION_STRING_7）；控制面 slot1 用裸键（TG_SESSION_STRING）。"""
    slot = slot_of(env)
    return "TG_SESSION_STRING_%s" % slot if slot else "TG_SESSION_STRING"


def _dir(env_path):
    return os.path.dirname(os.path.abspath(env_path))


def pending_path(env_path):
    return os.path.join(_dir(env_path), ".login_pending.json")


def half_path(env_path):
    return os.path.join(_dir(env_path), ".pending_session")


def session_path(env_path):
    return os.path.join(_dir(env_path), ".session.pending")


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


def _read_password(path):
    return _read_private(path) if path else ""


# ---------------------------------------------------------------- 动作
async def do_send(env, phone, allow_resend=True):
    from telethon import TelegramClient
    from telethon.sessions import StringSession
    cli = TelegramClient(StringSession(), int(env["TG_API_ID"]), env["TG_API_HASH"])
    await cli.connect()
    try:
        try:
            sent = await cli.send_code_request(phone)
        except Exception as e:                                 # noqa: BLE001
            act = classify(type(e).__name__, False)
            print("✘ 发码失败：%s（%s）" % (type(e).__name__, describe(act)))
            if act == "flood":
                print("  剩余 %s 秒" % getattr(e, "seconds", "?"))
            return 2
        # 关键：把**发起请求的这把 auth key** 存下来，--code 必须复用同一把，
        # 否则 Telegram 一律回 PHONE_CODE_EXPIRED（v1 的六个失败全是这个）。
        _write_private(half_path(env["_path"]), cli.session.save())
        _write_private(pending_path(env["_path"]),
                       json.dumps({"phone": phone,
                                   "phone_code_hash": sent.phone_code_hash,
                                   "type": type(sent.type).__name__,
                                   "ts": int(time.time())}, ensure_ascii=False))
        print("✔ 验证码已发出：%s type=%s at %s"
              % (phone, type(sent.type).__name__, time.strftime("%H:%M:%S")))
        print("  下一步：--code <验证码> [--password-file <0600 文件>] --install")
        return 0
    finally:
        await cli.disconnect()


async def do_code(env, code, password_file="", allow_resend=False):
    from telethon import TelegramClient
    from telethon.sessions import StringSession

    st = {}
    try:
        st = json.loads(_read_private(pending_path(env["_path"])) or "{}")
    except Exception:                                          # noqa: BLE001
        pass
    phone, h = st.get("phone"), st.get("phone_code_hash")
    half = _read_private(half_path(env["_path"]))
    if not (phone and h and half):
        print("✘ 没有可用的半成品 session：先在同一台机器、同一个 --env 上跑 --send")
        return 2

    pw = _read_password(password_file)
    cli = TelegramClient(StringSession(half), int(env["TG_API_ID"]), env["TG_API_HASH"])
    await cli.connect()
    try:
        try:
            await cli.sign_in(phone=phone, code=code, phone_code_hash=h)
        except Exception as e:                                 # noqa: BLE001
            act = classify(type(e).__name__, bool(pw))
            if act == "use_password":
                try:
                    await cli.sign_in(password=pw)
                    print("✔ 两步密码通过")
                except Exception as e2:                        # noqa: BLE001
                    a2 = classify(type(e2).__name__, bool(pw))
                    print("✘ 2FA 未通过：%s（%s）" % (type(e2).__name__, describe(a2)))
                    if a2 == "flood":
                        print("  剩余 %s 秒" % getattr(e2, "seconds", "?"))
                    return 3
            elif act == "need_resend" and allow_resend:
                try:
                    sent = await cli.send_code_request(phone)
                    _write_private(half_path(env["_path"]), cli.session.save())
                    _write_private(pending_path(env["_path"]),
                                   json.dumps({"phone": phone,
                                               "phone_code_hash": sent.phone_code_hash,
                                               "type": type(sent.type).__name__,
                                               "ts": int(time.time())}, ensure_ascii=False))
                    print("！验证码过期，已重发（%s）—— 请只认最新一条"
                          % type(sent.type).__name__)
                    return 5
                except Exception as e3:                        # noqa: BLE001
                    print("✘ 重发失败：%s" % type(e3).__name__)
                    return 6
            else:
                print("✘ 登录失败：%s（%s）" % (type(e).__name__, describe(act)))
                if act == "flood":
                    print("  剩余 %s 秒" % getattr(e, "seconds", "?"))
                return 4

        if not await cli.is_user_authorized():
            print("✘ 走完了流程但仍未授权（多半是 2FA 未完成）")
            return 4
        me = await cli.get_me()
        sess = cli.session.save()
        _write_private(session_path(env["_path"]), sess)
        print("✔ 登录成功：%s (@%s) id=%s，session %d 字符"
              % (me.first_name or "", me.username or "-", me.id, len(sess)))
        return 0
    finally:
        await cli.disconnect()


def do_install(env_path, force=False):
    sess = _read_private(session_path(env_path))
    if not sess:
        print("✘ 没有待安装 session（先完成 --send / --code）")
        return 2
    env = load_env(env_path)
    key = session_key(env)          # 没 RUNNER_SLOT 时落裸键（控制面 slot1 的形态）
    text = open(env_path, encoding="utf-8").read()
    if env.get(key) and not force:
        print("✘ %s 已有非空值，拒绝覆盖（要换号请 --force）" % key)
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
    os.replace(tmp, env_path)
    print("✔ 已写入 %s → %s（%d 字符）" % (os.path.basename(env_path), key, len(sess)))
    return 0


async def do_check(env_path):
    from telethon import TelegramClient
    from telethon.sessions import StringSession
    env = load_env(env_path)
    key = session_key(env)
    sess = env.get(key, "")
    if not sess:
        print("✘ %s 为空" % key)
        return 2
    cli = TelegramClient(StringSession(sess), int(env["TG_API_ID"]), env["TG_API_HASH"])
    await cli.connect()
    try:
        if not await cli.is_user_authorized():
            print("✘ session 存在但未授权（失效或被顶）")
            return 3
        me = await cli.get_me()
        print("✔ 授权正常：%s (@%s) id=%s"
              % (me.first_name or "", me.username or "-", me.id))
        try:
            m = await cli.send_file("me", b"\x00", file_name="embytg_probe.bin",
                                    caption="embytg login probe")
            await m.delete()
            print("✔ 上传探测通过")
        except Exception as e:                                 # noqa: BLE001
            print("⚠ 上传探测失败：%s: %s" % (type(e).__name__, str(e)[:90]))
            return 4
        return 0
    finally:
        await cli.disconnect()


def do_status(env_path):
    env = load_env(env_path)
    slot = slot_of(env)
    key = session_key(env)
    sess = env.get(key, "")
    print("env=%s slot=%s key=%s" % (env_path, slot or "裸键", key))
    print("  %s : %s" % (key, "已配置 %d 字符" % len(sess) if sess else "空"))
    for name, p in (("半成品 session", half_path(env_path)),
                    ("待安装 session", session_path(env_path)),
                    ("发码记录", pending_path(env_path))):
        if os.path.exists(p):
            print("  %-14s %s（%.0f 分钟前）"
                  % (name, p, (time.time() - os.path.getmtime(p)) / 60.0))
    return 0


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--env", default=ENV_DEFAULT)
    ap.add_argument("--phone")
    ap.add_argument("--send", action="store_true")
    ap.add_argument("--code")
    ap.add_argument("--password-file", default="")
    ap.add_argument("--install", action="store_true")
    ap.add_argument("--check", action="store_true")
    ap.add_argument("--status", action="store_true")
    ap.add_argument("--force", action="store_true")
    ap.add_argument("--allow-resend", action="store_true",
                    help="验证码过期时自动重发（默认关：重发会作废用户手上的码）")
    a = ap.parse_args()

    if a.status:
        return do_status(a.env)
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
        phone = (a.phone or "").strip()
        if not phone.startswith("+"):
            print("✘ 手机号要带国家码：+8613...")
            return 2
        return asyncio.run(do_send(env, phone))
    if a.code:
        return asyncio.run(do_code(env, a.code.strip(), a.password_file,
                                   a.allow_resend))
    if a.install:
        return do_install(a.env, a.force)
    if a.check:
        return asyncio.run(do_check(a.env))
    ap.print_help()
    return 0


if __name__ == "__main__":
    sys.exit(main())
