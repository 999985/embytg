#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""add_session.py —— 把一个新的 Telegram 号加成上传 lane 的 session。

用法：
    python3 add_session.py --phone +6282325580579 \
        --code-url https://api.didiapi.uk/getcode?id=xxxx --slot 5

流程：
    1. 读 runner.env 里的 TG_API_ID / TG_API_HASH
    2. Telegram 侧发一次登录验证码（send_code_request）
    3. 轮询接码站页面拿验证码（对方限流时会按它给的秒数等）
    4. sign_in 换 session；如果账号开了二级密码，会明确报出来（这里不猜密码）
    5. 把 StringSession 写进 runner.env 的 TG_SESSION_STRING_<slot>（先备份原文件）

安全：session 字符串等同于账号密码，只在写文件时出现，不打印到 stdout。
"""
import argparse
import json
import os
import re
import shutil
import subprocess
import sys
import time

from telethon.sync import TelegramClient
from telethon.sessions import StringSession
from telethon.errors import SessionPasswordNeededError, PhoneCodeInvalidError, PhoneCodeExpiredError

RUNNER_ENV = "/opt/embytg-runner/runner.env"
UA = ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
      "(KHTML, like Gecko) Chrome/136.0.0.0 Safari/537.36")


def load_env(path):
    d = {}
    for line in open(path, encoding="utf-8"):
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        k, v = line.split("=", 1)
        d[k] = v
    return d


def fetch_code(url):
    """返回 (code or None, 说明)"""
    raw = subprocess.run(["curl", "-sL", "--max-time", "25", "-A", UA, url],
                         capture_output=True).stdout.decode("utf-8", "ignore")
    # 验证码在 <input id="code" value="62731"> 里，不是可见文本，必须从属性里取
    m = re.search(r'id="code"[^>]*value="(\d{4,6})"', raw)
    if m:
        t = re.search(r'value="(20\d\d-\d\d-\d\d \d\d:\d\d:\d\d)"', raw)
        # 有些号开了二级密码，接码站会一起给出来（id="pass2fa"）
        pw = re.search(r'id="pass2fa"[^>]*value="([^"]*)"', raw)
        pwd = pw.group(1).strip() if pw else ""
        return (m.group(1), pwd), "ok（短信时间 %s）" % (t.group(1) if t else "?")

    text = re.sub(r"(?is)<(script|style).*?</\1>", " ", raw)
    text = re.sub(r"<[^>]+>", " ", text)
    text = re.sub(r"\s+", " ", text)

    m = re.search(r"等待\s*(\d+)\s*秒", text)
    if m:
        return None, "限流，等 %s 秒" % m.group(1)

    # 常见两种排版：单独一个大数字，或「验证码：12345」
    m = re.search(r"(?:验证码|code)[^\d]{0,12}(\d{4,6})", text, re.I)
    if m:
        return m.group(1), "ok"
    cands = re.findall(r"(?<![\d])(\d{5})(?![\d])", text)
    for c in cands:
        if c not in ("00000", "99999", "86888", "64113"):   # 页面广告/JS 里的假数字
            return c, "ok"
    return None, "页面里没看到验证码（短信可能还没到）"


def upsert_env(path, key, value):
    shutil.copy2(path, path + ".bak_%s" % time.strftime("%Y%m%d_%H%M%S"))
    lines = open(path, encoding="utf-8").read().split("\n")
    hit = False
    for i, line in enumerate(lines):
        if line.startswith(key + "="):
            lines[i] = "%s=%s" % (key, value)
            hit = True
            break
    if not hit:
        lines.append("%s=%s" % (key, value))
    open(path, "w", encoding="utf-8").write("\n".join(lines))


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--phone", default="")
    ap.add_argument("--code-url", default="")
    ap.add_argument("--slot", required=True)
    ap.add_argument("--password", default="", help="二级密码（有就传，没有别传）")
    ap.add_argument("--wait", type=int, default=300, help="等验证码的最长秒数")
    ap.add_argument("--send-only", action="store_true",
                    help="只发验证码并保存未授权 session，等人工 --use-pending 补码")
    ap.add_argument("--use-pending", default="",
                    help="用 --send-only 存下的状态补验证码完成登录")
    ap.add_argument("--force-sms", action="store_true",
                    help="强制走短信验证码（默认可能发到已有登录设备，接码页就收不到）")
    a = ap.parse_args()

    env = load_env(RUNNER_ENV)
    api_id = int(env["TG_API_ID"])
    api_hash = env["TG_API_HASH"]

    # ── 2026-12-05 新增：两段式登录（验证码由人给）──────────────────────
    # 接码页面收不到码（slot5 两次共 25 分钟空白），但码其实会到人手里。
    # --send-only：发码 + 把「未授权 session + phone_code_hash」存盘，立刻退出；
    # --use-pending CODE：用存盘状态补 code 完成登录。这样人贴码的几秒内就能签完，
    # 不会因为等脚本轮询而把码放过期。
    pending = os.path.join(os.path.dirname(os.path.abspath(RUNNER_ENV)), ".pending_login.json")

    if getattr(a, "use_pending", ""):
        try:
            st = json.load(open(pending, encoding="utf-8"))
        except Exception:                                      # noqa: BLE001
            print("[x] 没有待登录状态（先跑 --send-only）")
            return 6
        client = TelegramClient(StringSession(st["session"]), api_id, api_hash,
                                device_model="Hills", system_version="1.5.1")
        client.connect()
        try:
            client.sign_in(st["phone"], code=a.use_pending.strip(),
                           phone_code_hash=st["hash"])
        except SessionPasswordNeededError:
            pwd = a.password or st.get("pwd") or ""
            if not pwd:
                print("[x] 这个号开了二级密码，需要 --password 提供")
                return 3
            client.sign_in(password=pwd)
        except PhoneCodeInvalidError:
            print("[x] 验证码不对")
            return 4
        except PhoneCodeExpiredError:
            print("[x] 验证码过期了（重新 --send-only 再发一次）")
            return 5
        me = client.get_me()
        print("[+] 登录成功：id=%s phone=%s" % (me.id, me.phone))
        s = StringSession.save(client.session)
        key = "TG_SESSION_STRING" if a.slot == "1" else "TG_SESSION_STRING_%s" % a.slot
        upsert_env(RUNNER_ENV, key, s)
        print("[+] 已写入 %s 的 %s（长度 %d）" % (RUNNER_ENV, key, len(s)))
        client.disconnect()
        try:
            os.unlink(pending)
        except OSError:
            pass
        return 0

    client = TelegramClient(StringSession(), api_id, api_hash,
                            device_model="Hills", system_version="1.5.1")
    client.connect()

    # 2026-12-05：默认可能走「发到已有登录设备」而不是短信，接码页面就永远空白
    # （slot5 实测等 13 分钟页面一个字都没有）。--force-sms 强制短信。
    if getattr(a, "force_sms", False):
        try:
            sent = client.send_code_request(a.phone, force_sms=True)
        except TypeError:
            sent = client.send_code_request(a.phone)
    else:
        sent = client.send_code_request(a.phone)
    print("[+] 已向 %s 发送验证码（phone_code_hash=%s...）" % (a.phone, sent.phone_code_hash[:8]))

    if getattr(a, "send_only", False):
        from telethon.sessions import StringSession as _SS
        import json as _json
        st = {"phone": a.phone, "hash": sent.phone_code_hash,
              "session": _SS.save(client.session), "slot": a.slot,
              "ts": time.time(), "pwd": a.password or ""}
        p = os.path.join(os.path.dirname(os.path.abspath(RUNNER_ENV)), ".pending_login.json")
        with open(p, "w", encoding="utf-8") as f:
            _json.dump(st, f)
        print("[+] 已存待登录状态 → %s（验证码到了就跑 --use-pending <码>）" % p)
        client.disconnect()
        return 0

    deadline = time.time() + a.wait
    code = None
    page_pwd = ""
    while time.time() < deadline:
        got, why = fetch_code(a.code_url)
        if got:
            code, page_pwd = got
            print("[+] 拿到验证码 %s%s" % (code, "，页面同时给了二级密码" if page_pwd else ""))
            break
        m = re.search(r"等 (\d+) 秒", why)
        wait = int(m.group(1)) + 3 if m else 12
        print("    %s，%d 秒后再查" % (why, wait))
        time.sleep(wait)

    if not code:
        print("[x] 超时没拿到验证码")
        return 2

    try:
        client.sign_in(a.phone, code=code, phone_code_hash=sent.phone_code_hash)
    except SessionPasswordNeededError:
        pwd = a.password or page_pwd
        if pwd:
            client.sign_in(password=pwd)
            print("[+] 二级密码通过（来源：%s）" % ("参数" if a.password else "接码页面"))
        else:
            print("[x] 这个号开了二级密码，页面也没给，需要手工提供")
            return 3
    except PhoneCodeInvalidError:
        print("[x] 验证码不对（可能是上一个号残留的码）")
        return 4
    except PhoneCodeExpiredError:
        print("[x] 验证码过期了")
        return 5

    me = client.get_me()
    print("[+] 登录成功：id=%s username=%s phone=%s" % (me.id, me.username, me.phone))

    s = StringSession.save(client.session)
    key = "TG_SESSION_STRING" if a.slot == "1" else "TG_SESSION_STRING_%s" % a.slot
    upsert_env(RUNNER_ENV, key, s)
    print("[+] 已写入 %s 的 %s（长度 %d）" % (RUNNER_ENV, key, len(s)))
    client.disconnect()
    return 0


if __name__ == "__main__":
    sys.exit(main())
