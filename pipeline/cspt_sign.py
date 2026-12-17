#!/usr/bin/env python3
"""cspt.cc 每日签到 + 新手考核进度探针（2026-12-13）。

签到机制：NexusPHP 定制版，签到按钮在未签时才渲染；已签时页面只有补签 modal。
判据：attendance.php 日历里今日 className 含 attendance-bg-signed = 已签。
未签时依次尝试 NexusPHP 常见签到端点，直到日历变 signed。

用法：
  python3 cspt_sign.py            # 查状态（只读）
  python3 cspt_sign.py --sign     # 执行签到（未签才动）
  python3 cspt_sign.py --task     # 查新手考核进度
"""
import argparse
import datetime
import json
import os
import re
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import cspt_watch as W  # noqa: E402

LOG = Path(__file__).resolve().parent / "logs" / "cspt_sign.log"
PROD_LOG = LOG                      # 生产默认路径（E675/E692 测试进程守卫比较用）
LOG_ENV = "TG_CSPT_SIGN_LOG"        # 用例/排查把日志指到临时文件
STATE = Path(__file__).resolve().parent / ".cspt_sign_state.json"


def log(msg):
    line = f"{datetime.datetime.now():%Y-%m-%d %H:%M:%S} {msg}"
    p = os.environ.get(LOG_ENV) or LOG
    try:
        import quality_gate as _QG
        if _QG.refuse_prod_log("cspt_sign", LOG_ENV, PROD_LOG, p):
            return
    except Exception:                                  # noqa: BLE001
        pass                                           # 守卫故障不改记账行为
    with open(p, "a", encoding="utf-8") as f:
        f.write(line + "\n")
    print(line)


def today_signed(html=None):
    """从 attendance.php 日历判断今日是否已签。返回 (bool, 今日元宝)。"""
    h = html if html is not None else W.fetch("attendance.php")
    today = datetime.date.today().isoformat()
    signed = False
    pts = 0
    # 日历事件: {"start":"2026-12-13",...,"className":"attendance-bg-signed"}
    # 和 {"start":"2026-12-13","title":15,"className":"attendance-points-event"}
    for m in re.finditer(r'\{[^{}]*"start":"' + re.escape(today) + r'"[^{}]*\}', h):
        ev = m.group(0)
        if "attendance-bg-signed" in ev:
            signed = True
        tm = re.search(r'"title":(\d+)', ev)
        if tm and "points-event" in ev:
            pts = int(tm.group(1))
    return signed, pts


def do_sign():
    signed, pts = today_signed()
    if signed:
        log(f"今日已签到（得 {pts} 元宝），跳过")
        return True
    log("今日未签，尝试签到...")
    # NexusPHP 常见签到端点（按优先级），逐个试到日历变 signed
    attempts = [
        "attendance.php?action=sign",
        "attendance.php?action=qiandao",
        "attendance.php?action=checkin",
        "attendance.php?action=attendance",
    ]
    for a in attempts:
        W.fetch(a)
        signed, pts = today_signed()
        if signed:
            log(f"签到成功 via {a}（得 {pts} 元宝）")
            return True
    log("所有端点均未签到成功——需人工确认签到按钮端点")
    return False


def task_progress():
    t = W._text(W.fetch("task.php"))
    # 提取任务指标段（名称/指标/目标）
    seg = t[t.find("任务 名称"):] if "任务 名称" in t else t
    # 账号数字
    acct = W.parse_usercp(W.fetch("usercp.php"))
    print("=== 账号 ===")
    print(f"  上传 {acct['uploaded']}GB / 下载 {acct['downloaded']}GB / "
          f"分享率 {acct['ratio']} / 做种 {acct['seeding']} / H&R {acct['hr']}")
    print("=== 任务页（前600字）===")
    print(seg[:600])


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--sign", action="store_true")
    ap.add_argument("--task", action="store_true")
    a = ap.parse_args()
    if a.task:
        task_progress()
    elif a.sign:
        do_sign()
    else:
        signed, pts = today_signed()
        print(f"今日{'已签' if signed else '未签'}（元宝 +{pts}）")


if __name__ == "__main__":
    main()
