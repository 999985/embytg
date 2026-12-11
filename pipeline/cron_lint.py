#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""cron_lint.py —— 定时任务自检（防止"任务引用了不存在的脚本"这类静默失效）

为什么需要：2026-11-11 我把 `gha_report.py` 改名成 `runner_report.py`，
三个 cron prompt 还写着旧名字 —— 任务照常"运行成功"，实际什么都没做。
定时任务是**纯文本 prompt**，没有编译期检查，改名/删文件不会报错。

本工具做 6 类检查
-----------------
1. **prompt 里引用的脚本是否存在**（`xxx.py` 出现在 prompt 中 → 必须存在于 pipeline/）
2. **cron 表达式合法**（5 段；分钟/小时/日/月/星期在范围内）
3. **timeout 与周期不冲突**（timeout < 周期，否则会叠加）
4. **silent 合理性**（每 4h 的任务建议 silent）
5. **systemd/cron.d 里引用的脚本是否存在**
6. **重复调度**（两个任务同刻且同会话 → 冲突）

用法：
    python3 cron_lint.py            # 体检，退出码 0=PASS / 1=FAIL
    python3 cron_lint.py --json
"""
import glob
import json
import os
import re
import subprocess
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
# 2026-11-13 交接：qwenpaw 停用，改读 Hermes cron 任务表（/root/.hermes/cron/jobs.json）
HERMES_CRON_JOBS = "/root/.hermes/cron/jobs.json"
# 2026-12-11（E491）：Hermes 任务的 pre-run 脚本住在 ~/.hermes/scripts/，
# 探测链的 embytg_precheck.py 就在那儿。旧判据只查 pipeline/ 四处，
# 把「写对了的真实路径」判成 missing_script，daily_ops 68 项里天天红 1 条。
HOME_SCRIPTS = os.path.expanduser("~/.hermes/scripts")


def script_dirs():
    """脚本引用允许解析的目录（顺序无关，命中即算存在）。"""
    return [HERE, os.path.join(HERE, "tests"), os.path.dirname(HERE),
            "/opt/embytg-runner", HOME_SCRIPTS]


def script_exists(name):
    return any(os.path.exists(os.path.join(d, name)) for d in script_dirs())
SCRIPT_RE = re.compile(r"\b([a-zA-Z_][a-zA-Z0-9_]*\.py)\b")
CRON_RE = re.compile(r"^(\S+)\s+(\S+)\s+(\S+)\s+(\S+)\s+(\S+)$")


def hermes_jobs():
    try:
        with open(HERMES_CRON_JOBS, encoding="utf-8") as f:
            data = json.load(f)
    except Exception:                                              # noqa: BLE001
        return []
    return data if isinstance(data, list) else (data or {}).get("jobs", [])


def job_text(j):
    return (j.get("prompt") or "").strip()


def is_silent(j):
    """是否静默：① prompt 明确写「静默」；② monitor-script 事件门控——
    输出(精确字节)不变时整轮抑制 agent run，高频也不刷屏（wake_check.py 无时间戳）。"""
    return ("静默" in job_text(j)) or bool(j.get("monitor_script"))


def check_cron_expr(expr):
    m = CRON_RE.match(expr.strip())
    if not m:
        return "段数不是 5"
    ranges = [(0, 59), (0, 23), (1, 31), (1, 12), (0, 7)]
    for part, (lo, hi) in zip(m.groups(), ranges):
        if part == "*":
            continue
        for tok in part.split(","):
            base = tok.split("/")[0]
            if base == "*":
                continue
            if "-" in base:
                a, b = base.split("-")[:2]
                if not (a.isdigit() and b.isdigit()):
                    return "区间非法 %r" % tok
                if not (lo <= int(a) <= hi and lo <= int(b) <= hi):
                    return "越界 %r" % tok
            elif base.isdigit():
                if not (lo <= int(base) <= hi):
                    return "越界 %r" % tok
            else:
                if not re.fullmatch(r"[a-zA-Z]{3}", base):
                    return "无法解析 %r" % tok
    return None


def unit_syntax_problems(dirs=None):
    """7) systemd unit 的「静默失效」检查（2026-12-05 E361）

    为什么需要：systemd 对写错的键**不报错、只 ignore**，任务照常跑，能力悄悄消失。
    实测两例（都在本文档同一台机上）：
      - `Documentation=/opt/embytg/docs/INDEX.md` → 每次启动刷一行
        `Invalid URL, ignoring`（rsscan 一天 96 次）；Documentation 只收 URI。
      - `StartLimitIntervalSec/Burst` 写在 [Service] → 被忽略，真实值退回默认
        10s/5 次：崩溃 5 次即永久 failed，本该是 600s 窗口。
    判据只认「机读可验证」的两种，避免误报。
    """
    dirs = dirs or [d for d in (os.environ.get("EMBYTG_UNIT_DIR") or
                                "/etc/systemd/system:/etc/systemd/system/multi-user.target.wants").split(":") if d]
    unit_only = {"StartLimitIntervalSec", "StartLimitBurst", "StartLimitAction"}
    uri_re = re.compile(r"^(https?|file|info|man):", re.I)
    out = []
    seen = set()
    for d in dirs:
        # 2026-12-07（E405）：drop-in（<unit>.service.d/*.conf）与主 unit 同样会被
        # systemd 读，写错段位一样静默忽略。E404 的 nostorm.conf 就因此让 600s
        # 窗口退回 10s 默认值，而这里只扫主 unit → 检查看不见。一并扫。
        for f in sorted(glob.glob(os.path.join(d, "embytg-*.service")) +
                        glob.glob(os.path.join(d, "txquota*.service")) +
                        glob.glob(os.path.join(d, "embytg-*.service.d", "*.conf")) +
                        glob.glob(os.path.join(d, "txquota*.service.d", "*.conf"))):
            real = os.path.realpath(f)
            if real in seen:
                continue
            seen.add(real)
            sec = None
            with open(real, encoding="utf-8", errors="ignore") as fh:
                lines = fh.read().splitlines()
            for ln in lines:
                ln = ln.strip()
                if ln.startswith("["):
                    sec = ln
                    continue
                if ln.startswith("#") or "=" not in ln:
                    continue
                k, v = ln.split("=", 1)
                k, v = k.strip(), v.strip()
                if k == "Documentation":
                    for tok in v.split():
                        if not uri_re.match(tok):
                            out.append({"job": os.path.basename(real), "kind": "unit_bad_doc_uri",
                                        "detail": "Documentation=%s 会被 systemd 忽略（需 http:/file: 前缀）" % tok})
                elif sec == "[Service]" and k in unit_only:
                    out.append({"job": os.path.basename(real), "kind": "unit_key_misplaced",
                                "detail": "%s 在 [Service] 无效（应放 [Unit]），systemd 静默忽略" % k})
    return out


def main():
    js = hermes_jobs()
    problems = []
    rows = []
    for j in js:
        name = j.get("name", "?")
        sched = (j.get("schedule") or {}).get("expr")
        t = job_text(j)
        silent = is_silent(j)        # prompt 语义「静默」或 monitor-script 事件门控
        # 1) 脚本存在性
        for s in sorted(set(SCRIPT_RE.findall(t))):
            if s in ("main.py",):
                continue
            # 2026-11-15（E127）：**脚本引用要按项目真实布局解析，不能只看 pipeline/ 根目录。**
            # 实测「告警自愈」任务的 prompt 里写了 pipeline/tests/test_regressions.py
            # （那是要求 agent 补回归测试的正确指引），却被判 missing_script ——
            # 判据只查 HERE/s，而测试文件本来就在 HERE/tests/ 下。
            # 一个检查如果会把「写对了的指引」判成故障，错的是检查。
            # 2026-11-30（E258）：runner 是**另一个仓库**（/opt/embytg-runner），
            # 定时器里合法地会引用 pc_upload.py / gha_upload.py 这类脚本。
            # 只在 pipeline 里找会把「写对了的绝对路径」判成 missing_script。
            _ok = script_exists(s)
            if not _ok:
                problems.append({"job": name, "kind": "missing_script", "detail": s})
        # 2) cron 合法
        if sched:
            err = check_cron_expr(sched)
            if err:
                problems.append({"job": name, "kind": "bad_cron", "detail": "%s (%s)" % (sched, err)})
        # 3) timeout 与周期
        timeout = None                # Hermes cron 不暴露 per-job timeout
        period = None
        if sched:
            try:
                minute, hour = sched.split()[:2]
                if minute.startswith("*/"):
                    period = int(minute[2:]) * 60
                elif hour.startswith("*/"):
                    period = int(hour[2:]) * 3600
                elif minute.isdigit() and hour == "*":
                    period = 3600
                else:
                    period = 86400
            except Exception:                                      # noqa: BLE001
                period = None
        if timeout and period and timeout >= period:
            problems.append({"job": name, "kind": "timeout_ge_period",
                             "detail": "timeout=%ss ≥ 周期 %ss" % (timeout, period)})
        # 4) 高频任务应 silent
        if period and period <= 4 * 3600 and not silent:
            problems.append({"job": name, "kind": "noisy_high_freq", "detail": "周期 %ss 未 silent" % period})
        rows.append({"name": name, "cron": sched, "timeout": timeout,
                     "silent": silent, "scripts": len(set(SCRIPT_RE.findall(t)))})
        rows[-1]["enabled"] = bool(j.get("enabled", True))

    # 5) systemd / cron.d 引用的脚本
    #
    # 2026-11-30（E258）：runner 是**另一个仓库**（/opt/embytg-runner），
    # 定时器合法地会引用 pc_upload.py / gha_upload.py。原判据只查 pipeline/，
    # 于是把我自己写对的绝对路径判成 missing_script —— 检查错了，不是配置错了。
    for unit in glob.glob("/etc/systemd/system/embytg-*.service") + glob.glob("/etc/cron.d/embytg_*"):
        txt = open(unit, encoding="utf-8", errors="ignore").read()
        for s in set(SCRIPT_RE.findall(txt)):
            if not (script_exists(s)
                    or os.path.exists(os.path.join("/opt/embytg-runner/venv/bin", s))):
                problems.append({"job": os.path.basename(unit), "kind": "missing_script", "detail": s})

    # 7) systemd unit 静默失效
    problems.extend(unit_syntax_problems())

    # 6) 同刻同会话
    slots = {}
    for j in js:
        sched = (j.get("schedule") or {}).get("expr")
        if not sched:
            continue
        key = sched
        if key in slots:
            problems.append({"job": j.get("name"), "kind": "same_slot",
                             "detail": "与 %s 同 cron 同会话" % slots[key]})
        else:
            slots[key] = j.get("name")

    res = {"jobs": len(js), "rows": rows, "problems": problems,
           "verdict": "PASS" if not problems else "FAIL"}
    if "--json" in sys.argv:
        print(json.dumps(res, ensure_ascii=False, indent=1))
    else:
        print("== 定时任务自检（%d 个任务）==" % len(js))
        for r in rows:
            print("  %-24s %-13s timeout=%-5s silent=%-5s 引用脚本=%d"
                  % (r["name"][:24], r["cron"], r["timeout"], r["silent"], r["scripts"]))
        print()
        if problems:
            print("  问题 %d 条：" % len(problems))
            for p in problems:
                print("    ✘ [%s] %s：%s" % (p["kind"], p["job"], p["detail"]))
        else:
            print("  ✅ PASS：无失效引用、cron 合法、timeout 与周期不冲突、高频任务已静默、无同刻冲突")
    return 0 if not problems else 1


if __name__ == "__main__":
    sys.exit(main())
