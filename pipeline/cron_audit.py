#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""cron_audit.py —— 调度层自己的体检（谁在空转、谁在重复、谁在烧钱）。

2026-12-12 用户：「这种定时任务和主动唤起的任务也需要一个管理和优化的 agent」。
今天暴露的问题全在这一层：告警队列只写不读、每轮空唤醒 16 分钟、两种误报判据。
但没有任何东西去看「这些任务本身值不值得跑」。

本脚本只出**事实**（不判断、不改配置），给「调度官」那一档 agent 做判断依据：

  · 每个 Hermes cron  job：频率、最近状态、总轮次、被门控跳过数、
    静默数、真正动手数、空转率、最近一次非静默输出
  · systemd timer 总量与最近失败
  · 同一分钟被多个任务挤占（调度冲突）

判定口径（写在输出里，避免误读）：
  空转率 = (门控跳过 + 回静默) / 总轮次
  真正动手 = 输出既不是 [SILENT]/[静默]，也不是 no_change
"""
from __future__ import annotations

import json
import os
import re
import subprocess
import sys
import time
from collections import Counter, defaultdict

CRON = os.path.expanduser("~/.hermes/cron")
JOBS = os.path.join(CRON, "jobs.json")
OUT = os.path.join(CRON, "output")
SILENT = ("[SILENT]", "[静默]", "SILENT")


def load_jobs():
    try:
        d = json.load(open(JOBS, encoding="utf-8"))
        return d.get("jobs", d) if isinstance(d, dict) else d
    except Exception:                                          # noqa: BLE001
        return []


def scan_output(job_id, no_agent=False):
    """扫一个 job 的历史输出，返回 (轮次, 门控跳过, 静默, 动手, 最近非静默摘要)。

    no_agent 脚本作业的输出**不是** "## Response" 段：正文直接跟在 header 的
    `---` 分隔线后面（例：Emby 每日简报 每天 60+ 行日报）。旧实现只认
    "## Response"，把所有脚本任务的正文都记成「静默」—— 实测 Emby 每日简报
    7 轮全有内容却被记 7 静默/0 动手，等于把干了活的判成没干活（假 FAIL 的翻版）。
    """
    d = os.path.join(OUT, job_id)
    if not os.path.isdir(d):
        return 0, 0, 0, 0, ""
    files = sorted(os.listdir(d))
    total = skipped = silent = acted = 0
    last_action = ""
    for fn in files:
        if not fn.endswith(".md"):
            continue
        total += 1
        try:
            txt = open(os.path.join(d, fn), encoding="utf-8", errors="ignore").read()
        except Exception:                                      # noqa: BLE001
            continue
        if "no_change (agent run suppressed)" in txt:
            skipped += 1
            continue
        if re.search(r"^\*\*Status:\*\*\s*silent", txt, re.M) or \
                re.search(r"^Status:\s*silent", txt, re.M):
            silent += 1
            continue
        body = ""
        m = re.search(r"##\s*Response\s*\n(.*)$", txt, re.S)
        if m:
            body = m.group(1)
        else:
            # 脚本作业：正文在 header 之后的第一个 `---` 分隔线后面
            parts = re.split(r"^---\s*$", txt, maxsplit=1, flags=re.M)
            if len(parts) == 2:
                body = parts[1]
        body = body.strip()
        if not body or body.strip("[] \n") in ("SILENT", "静默"):
            silent += 1
        else:
            acted += 1
            if no_agent or m is None:
                lines = [ln.strip() for ln in body.splitlines() if ln.strip()]
                last_action = (lines[-1] if lines else "")[:150]
            else:
                last_action = " ".join(body.split())[:150]
    return total, skipped, silent, acted, last_action


def sched_text(sched):
    """jobs.json 里 schedule 可能是 dict（{kind,expr,display}），统一取字符串。"""
    if isinstance(sched, dict):
        return str(sched.get("expr") or sched.get("display") or sched.get("value") or "")
    return str(sched or "")


def schedule_minute(sched):
    """cron 表达式的分钟位（用于查调度拥挤）。"""
    parts = sched_text(sched).split()
    return parts[0] if len(parts) >= 5 else ""


def main():
    jobs = load_jobs()
    now = time.time()
    print("=== Hermes cron 调度体检 %s ===" % time.strftime("%F %H:%M"))
    print("口径：空转率=(门控跳过+静默)/总轮次；「动手」= 输出既非静默也非 no_change")
    print("注：no_agent 脚本任务的正文在 header 的 --- 之后（不是 ## Response），已按真实内容计动手；"
          "它们只看「有没有干活」，不参与空转考核")
    print("注：带 monitor_script 的门控任务，跳过=门控判「无变化」不叫醒模型（不花 token）；"
          "只考核真被叫醒的轮次，行尾标 [gate]")
    rows = []
    minute_count = Counter()
    for j in jobs:
        jid = j.get("id") or j.get("job_id") or ""
        name = (j.get("name") or "")[:26]
        sched = sched_text(j.get("schedule"))
        total, skipped, silent, acted, last = scan_output(jid, bool(j.get("no_agent")))
        idle = skipped + silent
        rate = (idle / total * 100.0) if total else 0.0
        rows.append({
            "id": jid, "name": name, "sched": sched, "enabled": j.get("enabled"),
            "status": j.get("last_status"), "last_run": j.get("last_run_at"),
            "total": total, "skipped": skipped, "silent": silent,
            "acted": acted, "idle_rate": rate, "last_action": last,
            "monitor": bool(j.get("monitor_script") or j.get("monitor_url")),
            "no_agent": bool(j.get("no_agent")),
            "gated": bool(j.get("monitor_script")),
        })
        if j.get("enabled") and sched:
            minute_count[schedule_minute(sched)] += 1

    rows.sort(key=lambda r: (-(r["idle_rate"]), -r["total"]))
    print("%-26s %-14s %5s %5s %5s %5s %6s %s"
          % ("任务", "频率", "轮次", "跳过", "静默", "动手", "空转率", "状态"))
    for r in rows:
        print("%-26s %-14s %5d %5d %5d %5d %5.0f%% %s%s"
              % (r["name"], r["sched"][:14], r["total"], r["skipped"], r["silent"],
                 r["acted"], r["idle_rate"],
                 "停用 " if not r["enabled"] else "",
                 (r["status"] or "-") + (" [gate]" if r["gated"] else "")))

    print("\n--- 优先处理候选 ---")
    flags = 0
    for r in rows:
        if not r["enabled"]:
            continue
        if r["status"] not in (None, "ok"):
            print("  ⚠ %s 最近失败：%s" % (r["name"], r["status"]))
            flags += 1
        # no_agent 脚本型任务「静默」是**设计如此**（看门狗模式：有事才输出），
        # 它们几乎不花模型钱，拿空转率去考核它们就是罚对了人 ——
        # 与「假 FAIL 比没检查更坏」同一个错误。只考核 LLM 型任务。
        if r["no_agent"]:
            continue
        if r["gated"]:
            # 门控任务：monitor.py 比对输出未变就抑制 agent，跳过不烧模型。
            # 拿「门控跳过」算空转率等于罚对了人（与 no_agent 同一个错误）——
            # 只考核真被叫醒的轮次。
            woke = r["total"] - r["skipped"]
            woke_rate = (r["silent"] / woke * 100.0) if woke else 0.0
            if woke >= 8 and woke_rate >= 95 and r["acted"] == 0:
                print("  ⚠ %s 门控叫醒 %d 轮、一次没动手（醒后静默 %.0f%%）—— 查门控判据是否过宽"
                      % (r["name"], woke, woke_rate))
                flags += 1
            continue
        if r["total"] >= 8 and r["idle_rate"] >= 95 and r["acted"] == 0:
            print("  ⚠ %s 跑了 %d 轮、一次没动手（空转 %.0f%%）—— 该加门控或降频"
                  % (r["name"], r["total"], r["idle_rate"]))
            flags += 1
        if r["total"] == 0 and r["enabled"]:
            print("  ⚠ %s 从没跑过" % r["name"])
            flags += 1
    for minute, n in minute_count.items():
        if minute in ("*", "*/5", "*/30", "0", "20", "40", "10", "50") and n >= 5:
            print("  ⚠ 分钟位 %s 挤了 %d 个任务（同时醒，撞模型限流）" % (minute, n))
            flags += 1
    if not flags:
        print("  无（没有明显的空转/失败/拥挤）")

    # systemd 侧
    tl = subprocess.run("systemctl list-timers --all --no-legend 2>/dev/null",
                        shell=True, capture_output=True, text=True).stdout
    n_timer = sum(1 for ln in tl.splitlines() if ".timer" in ln)
    failed = subprocess.run("systemctl --failed --no-legend --plain 2>/dev/null",
                            shell=True, capture_output=True, text=True).stdout
    n_failed = sum(1 for ln in failed.splitlines() if ln.strip())
    print("\n=== systemd ===\n  timer %d 个，失败单元 %d 个" % (n_timer, n_failed))
    for ln in failed.splitlines()[:5]:
        if ln.strip():
            print("  ⚠ " + ln.split()[0])

    print("\n--- 最近动手记录（看看它们在做什么）---")
    for r in rows:
        if r["acted"] and r["last_action"]:
            print("  %-22s %s" % (r["name"], r["last_action"][:110]))
    return 0


if __name__ == "__main__":
    sys.exit(main())
