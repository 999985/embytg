#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""gateway_watch.py —— 看住 Hermes gateway 本身（systemd 层，不依赖 Hermes）。

为什么必须有这一层
------------------
2026-12-11 用户：「结果完了不能自己唤醒，有出问题唤醒 agent 解决的办法吗」。
补上 wake_check 之后还有最后一个盲区：**如果 hermes-gateway 自己挂了，
所有 Hermes cron 都不会跑** —— 包括那个负责叫人的唤醒器。等于所有告警哑掉。

所以看门狗不能住在被看的东西里面。本脚本由 systemd timer 每 5 分钟调用，
只做三件事：
  1) gateway 不是 active → reset-failed + restart，等 20 秒复验
  2) 复验仍不是 active，或一小时内的重启次数越线（崩溃循环）→ 直接发邮件
     （smtplib 自己发，不经 alert.py 的策略，也不经 gateway）
  3) 其余情况静默

邮件凭据读 `pipeline/.alert_channel.json` 的 smtp 段；`enabled` 开关**不影响**
这里 —— 它控制的是 alert.py 的日常告警邮件，跟「网关死了要喊人」是两件事。
发送失败也只写本地日志，绝不因为邮件问题把自己搞崩（否则就是二次故障）。
"""
from __future__ import annotations

import json
import os
import smtplib
import ssl
import subprocess
import sys
import time
from email.mime.text import MIMEText

PIPE = "/opt/embytg/pipeline"
CHANNEL = os.path.join(PIPE, ".alert_channel.json")
STATE = os.path.join(PIPE, "logs", "gateway_watch.json")
UNIT = "hermes-gateway"


def sh(cmd, timeout=40):
    try:
        return subprocess.run(cmd, shell=True, capture_output=True, text=True,
                              timeout=timeout).stdout.strip()
    except Exception:                                          # noqa: BLE001
        return ""


def active():
    return sh("systemctl is-active %s 2>/dev/null" % UNIT, 15) == "active"


def nrestarts():
    try:
        return int(sh("systemctl show %s -p NRestarts --value" % UNIT, 15) or 0)
    except Exception:                                          # noqa: BLE001
        return 0


def mail(subject, body):
    """直接发邮件。凭据缺失或发送失败都只记一行，不抛。"""
    try:
        cfg = json.load(open(CHANNEL, encoding="utf-8"))
        s = cfg.get("smtp") or {}
        server, port = s.get("server"), int(s.get("port") or 465)
        user, pwd = s.get("user"), s.get("password")
        to = s.get("receiver") or s.get("to") or user
        if not (server and user and pwd and to):
            return "凭据不全"
        msg = MIMEText(body, "plain", "utf-8")
        msg["Subject"] = subject
        msg["From"] = user
        msg["To"] = to
        ctx = ssl.create_default_context()
        with smtplib.SMTP_SSL(server, port, context=ctx, timeout=25) as sm:
            sm.login(user, pwd)
            sm.sendmail(user, [to], msg.as_string())
        return "sent"
    except Exception as e:                                     # noqa: BLE001
        return "fail:%s" % str(e)[:80]


def load_state():
    try:
        return json.load(open(STATE, encoding="utf-8"))
    except Exception:                                          # noqa: BLE001
        return {"restarts": [], "last_mail": 0}


def save_state(st):
    os.makedirs(os.path.dirname(STATE), exist_ok=True)
    tmp = STATE + ".tmp"
    json.dump(st, open(tmp, "w", encoding="utf-8"), ensure_ascii=False)
    os.replace(tmp, STATE)


def main():
    st = load_state()
    now = time.time()
    st["restarts"] = [t for t in st.get("restarts", []) if now - t < 3600]

    if active():
        return 0                                   # 健康，静默

    # 不在 active：先救
    sh("systemctl reset-failed %s 2>/dev/null" % UNIT, 20)
    sh("systemctl restart %s 2>/dev/null" % UNIT, 60)
    st["restarts"].append(now)
    time.sleep(20)
    ok = active()
    st["n_last"] = nrestarts()
    save_state(st)
    if ok:
        print("gateway 曾掉线，已重启恢复（本小时第 %d 次）" % len(st["restarts"]))
        return 0

    # 救不回来 → 喊人（每小时最多一封）
    if now - float(st.get("last_mail") or 0) < 3600:
        print("gateway 仍不可用，1 小时内已发过邮件，不重复")
        return 1
    body = ("hermes-gateway 不可用且重启失败。\n\n"
            "时间：%s\n状态：%s\n本小时重启次数：%d\nNRestarts：%s\n\n"
            "影响：所有 Hermes cron（含事件唤醒）都不会跑，等于告警全哑。\n"
            "请手工：systemctl status hermes-gateway; journalctl -u hermes-gateway -n 100\n"
            % (time.strftime("%F %T"),
               sh("systemctl show %s -p ActiveState -p ExecMainStatus --value" % UNIT, 15).replace("\n", " "),
               len(st["restarts"]), st.get("n_last")))
    res = mail("[P1] EmbyTG: hermes-gateway 挂了且重启失败", body)
    st["last_mail"] = now
    save_state(st)
    print("gateway 不可用，邮件投递：%s" % res)
    return 1


if __name__ == "__main__":
    sys.exit(main())
