#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""tg_qr_login.py —— 扫码登录（不输验证码，专治「读错那条码 / 码过期」）。

2026-12-11 加：验证码流程在真人高延迟下反复失败（把码发出 48 秒就报 expired，
说明读到的是更早那条）。扫码把「读数字」换成「扫一下」，没有码有效期、
没有多消息歧义。

用法（在**将要跑这个号的那台机器**上执行）：
    python3 tg_qr_login.py --env /opt/embytg-runner-6/runner.env

行为：
  · 生成一张 QR 图到 /tmp/tg_qr.png（0600），并持续刷新（令牌约 30-60 秒一轮）
  · 同时把当前令牌写成文本 /tmp/tg_qr.url，供无法看图时手工打开
  · 扫码确认成功后：拿 session → 装进该槽 env → 记一行日志 → 退出
  · 最多等 --wait 秒（默认 600），超时退出码 7

安全：session/令牌都不打到 stdout；图与令牌文件 0600。
"""
from __future__ import annotations

import argparse
import asyncio
import os
import sys
import time

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)

QR_PNG = "/tmp/tg_qr.png"
QR_URL = "/tmp/tg_qr.url"
LOG = "/tmp/tg_qr_login.log"


def log(msg):
    line = "%s %s" % (time.strftime("%F %T"), msg)
    print(line, flush=True)
    try:
        with open(LOG, "a", encoding="utf-8") as f:
            f.write(line + "\n")
    except Exception:                                          # noqa: BLE001
        pass


def load_env(path):
    d = {}
    for line in open(path, encoding="utf-8"):
        line = line.strip()
        if "=" in line and not line.startswith("#"):
            k, _, v = line.partition("=")
            d[k.strip()] = v.strip().strip('"').strip("'")
    return d


def render(url):
    import qrcode
    q = qrcode.QRCode(border=2, box_size=9)
    q.add_data(url)
    q.make(fit=True)
    img = q.make_image(fill_color="black", back_color="white")
    img.save(QR_PNG)
    os.chmod(QR_PNG, 0o600)
    tmp = QR_URL + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        f.write(url)
    os.chmod(tmp, 0o600)
    os.replace(tmp, QR_URL)


async def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--env", default="/opt/embytg-runner/runner.env")
    ap.add_argument("--wait", type=int, default=600)
    ap.add_argument("--password-file", default="",
                    help="2FA 密码文件（0600）。扫码后若 Telegram 要密码，从这里读，"
                         "绝不走命令行参数/日志。用后由调用方删除。")
    a = ap.parse_args()

    from telethon import TelegramClient
    from telethon.sessions import StringSession
    from telethon.errors import SessionPasswordNeededError

    env = load_env(a.env)
    client = TelegramClient(StringSession(), int(env["TG_API_ID"]), env["TG_API_HASH"])
    await client.connect()
    deadline = time.time() + a.wait
    try:
        qr = await client.qr_login()
        render(qr.url)
        log("QR 已生成，等待扫码（每次刷新约 30-60 秒）")
        while time.time() < deadline:
            try:
                await qr.wait(timeout=20)
                break                                  # 已确认
            except SessionPasswordNeededError:
                # 2026-12-12 实测：**扫码确认那一下就会抛这个**，
                # 不是「等不到」也不是「刷新失败」。必须在这里 break，
                # 让后面的 sign_in(password=...) 完成 —— 直接当异常吞掉
                # 就会一直重画二维码，用户扫多少次都没用。
                log("扫码已确认，Telegram 要求 2FA 密码 → 转密码分支")
                break
            except Exception as e:                     # noqa: BLE001
                # 2026-12-11：只捕 asyncio.TimeoutError 时，实际抛的是
                # TimeoutError（内建）→ 循环静默卡死、令牌一直不换，等于发一张
                # 永远过期的图。改成捕所有异常并记录类型。
                if not isinstance(e, (asyncio.TimeoutError, TimeoutError)):
                    log("等待中异常（继续刷新）：%s: %s" % (type(e).__name__, str(e)[:80]))
                try:
                    await qr.recreate()
                    render(qr.url)
                    log("QR 已刷新（令牌换新）")
                except Exception as e2:                # noqa: BLE001
                    log("刷新失败：%s: %s" % (type(e2).__name__, str(e2)[:80]))
        else:
            log("超时未扫码，退出")
            return 7

        if not await client.is_user_authorized():
            # 2026-12-12：实测该号扫完码直接被要 2FA（SessionPasswordNeeded）。
            # 密码从 0600 文件读，不进 argv、不进日志。
            pw = ""
            if a.password_file:
                try:
                    pw = open(a.password_file, encoding="utf-8").read().strip()
                except Exception as e:                         # noqa: BLE001
                    log("读密码文件失败：%s" % str(e)[:60])
            try:
                await client.sign_in(password=pw or None)
            except SessionPasswordNeededError:
                log("该号需要两步密码（2FA），但没有可用密码 → 需人工提供")
                return 3

        me = await client.get_me()
        sess = client.session.save()
        log("扫码登录成功：%s (@%s) id=%s session=%d 字符"
            % (me.first_name or "", me.username or "-", me.id, len(sess)))

        # 直接写进该槽 env（原子替换，0600）
        import re
        slot = ""
        m = re.search(r"(\d+)", env.get("RUNNER_SLOT") or "")
        if m:
            slot = m.group(1)
        if not slot:
            log("env 里没有 RUNNER_SLOT，session 只留在内存，退出")
            return 2
        key = "TG_SESSION_STRING_%s" % slot
        text = open(a.env, encoding="utf-8").read()
        if re.search(r"^%s=.*$" % re.escape(key), text, re.M):
            new = re.sub(r"^%s=.*$" % re.escape(key), "%s=%s" % (key, sess),
                         text, count=1, flags=re.M)
        else:
            new = text if (text.endswith("\n") or not text) else text + "\n"
            new += "%s=%s\n" % (key, sess)
        tmp = a.env + ".tmp"
        fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
        with os.fdopen(fd, "w", encoding="utf-8") as f:
            f.write(new)
        os.chmod(tmp, 0o600)
        os.replace(tmp, a.env)
        log("已写入 %s → %s" % (os.path.basename(a.env), key))
        return 0
    finally:
        await client.disconnect()


if __name__ == "__main__":
    sys.exit(asyncio.run(main()))
