#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""wake_check.py —— 事件唤醒器（快，<3 秒，只判断「有没有事」，不做深检）。

用户 2026-12-11：「你有时候说结果出来会报，但结果完了不能自己唤醒。
有出问题唤醒 agent 解决的办法吗」

答案要成立，就必须有一条**不依赖会话存活**的链路。所以这里只做一件事：

    每 5 分钟被调度器跑一次（几乎零成本），输出当前「有没有需要动手的事」。
    输出与上轮完全相同 → 调度器直接跳过模型（monitor 门控）；
    变了（新告警 / 单元失败 / 挂载掉 / lane 停滞 / 磁盘见底）→ 立刻叫醒 agent。

它刻意**不做**深检（契约、探测链 25 秒那套留给 30 分钟那一档），
只抓「硬故障信号」，保证每次都 <3 秒。

输出必须是纯确定性的（不带时间戳、不带精确余量），否则每轮都像「变了」。
"""
from __future__ import annotations

import json
import os
import re
import subprocess
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
LOGS = os.path.join(HERE, "logs")
MOUNT_HINT = "/opt/embytg/mnt/embytg"


def sh(cmd, timeout=8):
    try:
        return subprocess.run(cmd, shell=True, capture_output=True, text=True,
                              timeout=timeout).stdout
    except Exception:                                          # noqa: BLE001
        return ""


def unhandled_alerts():
    p = os.path.join(LOGS, "alerts_agent_queue.jsonl")
    h = os.path.join(LOGS, "alerts_handled.json")
    try:
        handled = json.load(open(h, encoding="utf-8")) or {}
    except Exception:                                          # noqa: BLE001
        handled = {}
    import hashlib
    ids = []
    try:
        for line in open(p, encoding="utf-8", errors="ignore"):
            line = line.strip()
            if not line:
                continue
            try:
                r = json.loads(line)
            except Exception:                                  # noqa: BLE001
                continue
            key = "%s|%s|%s" % (r.get("ts"), r.get("code"), r.get("msg"))
            i = hashlib.sha1(key.encode("utf-8", "ignore")).hexdigest()[:12]
            if i not in handled:
                ids.append(i)
    except Exception:                                          # noqa: BLE001
        pass
    return sorted(ids)


def failed_units():
    out = sh("systemctl --failed --no-legend --plain 2>/dev/null", 8)
    return sorted({ln.split()[0] for ln in out.splitlines() if ln.split()})


def mount_state():
    return "ok" if subprocess.run("ls %s >/dev/null 2>&1" % MOUNT_HINT,
                                  shell=True).returncode == 0 else "down"


def disk_state():
    out = sh("df -Pk / | awk 'NR==2{print $4}'", 5).strip()
    try:
        free_gb = int(out) / 1048576.0
    except Exception:                                          # noqa: BLE001
        return "unknown"
    if free_gb < 12:
        return "critical"
    if free_gb < 20:
        return "low"
    return "ok"


def stale_claims():
    """claim 文件存在但对应进程不在 → lane 死了没人管。"""
    n = 0
    for base in ("/opt/embytg-runner", "/opt/embytg-runner-3",
                 "/opt/embytg-runner-4", "/opt/embytg-runner-5"):
        d = os.path.join(base, "claims")
        if not os.path.isdir(d):
            continue
        for f in os.listdir(d):
            if not f.endswith(".json"):
                continue
            try:
                if os.path.getmtime(os.path.join(d, f)) and \
                        (os.path.getmtime(os.path.join(d, f)) < __import__("time").time() - 1800):
                    n += 1
            except Exception:                                  # noqa: BLE001
                pass
    # 本机只认本机目录；远程节点由它们自己的 runner 管，这里不误报
    return "stale" if n else "ok"


def main():
    a = unhandled_alerts()
    u = failed_units()
    print("alerts=%s" % (",".join(a) if a else "-"))
    print("failed=%s" % (",".join(u) if u else "-"))
    print("mount=%s" % mount_state())
    print("disk=%s" % disk_state())
    print("claims=%s" % stale_claims())
    return 0


if __name__ == "__main__":
    sys.exit(main())
