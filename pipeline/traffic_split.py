#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""traffic_split.py —— 本机出口按「去向」拆账（nftables 计数器）。

为什么要有它
------------
`vnstat` 只给网卡总量，分不出「发往 Telegram」和「发往别处」。2026-12-10 排查
「一上午烧掉 80% 日额度」时，只能拿 `RUN_SUMMARY bytes=` 去比网卡 tx，得出
「1.48 倍、68GB 废流量」的结论 —— **那是错的**：`bytes=` 只覆盖成功作业，
台账今日落地 217 条而成功作业只有 173 单，差额被算成了「废流量」。
真正要回答「流量去哪了」，必须在链路层按目标分类计数。

口径
----
`/etc/nftables.d/acct.nft` 在 `hook output priority -5` 上只做计数、不改判包，
并且 `oifname != enp0s6 return` —— **只统计真正出网卡的字节**（loopback 和
docker 网桥一律不算，否则会把 22TB 的内部流量算进来，实测覆盖率 653%）。

分类（互斥，按顺序命中即 return）：
    tg_out    Telegram 数据中心（上传/下载控制）
    hy_out    hysteria 代理（UDP 443）
    xray_out  xray 代理（TCP 44771）
    ssh_out   SSH 会话（22323）
    web_out   nginx HTTPS（443）
    rest_out  其余

用法：
    python3 traffic_split.py              # 今日拆账（相对零点基线）
    python3 traffic_split.py --snapshot   # 记基线（建议每天 00:00 跑）
    python3 traffic_split.py --json
"""
from __future__ import annotations

import argparse
import datetime
import json
import os
import subprocess
import sys

BASE = "/opt/embytg/pipeline/logs/traffic_baseline.json"
LABELS = {
    "tg_out": "Telegram 上传",
    "hy_out": "hysteria 代理",
    "xray_out": "xray 代理",
    "ssh_out": "SSH 会话",
    "web_out": "nginx HTTPS",
    "rest_out": "其它",
}


def read_counters():
    r = subprocess.run(["nft", "list", "counters"], capture_output=True, text=True, timeout=30)
    if r.returncode != 0:
        raise RuntimeError("nft 读不到：%s" % (r.stderr or "").strip()[:80])
    out, cur = {}, None
    for line in (r.stdout or "").splitlines():
        s = line.strip()
        if s.startswith("counter "):
            cur = s.split()[1]
        elif cur and "bytes " in s:
            # 实际格式是「packets 62069 bytes 163601595」，不是以 bytes 开头
            out[cur] = int(s.split("bytes ", 1)[1].split()[0])
            cur = None
    return out


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--snapshot", action="store_true", help="记录当前值为今日基线")
    ap.add_argument("--json", action="store_true")
    a = ap.parse_args()

    now = read_counters()
    today = datetime.date.today().isoformat()

    if a.snapshot:
        os.makedirs(os.path.dirname(BASE), exist_ok=True)
        json.dump({"date": today, "ts": datetime.datetime.now().isoformat(timespec="seconds"),
                   "counters": now}, open(BASE, "w", encoding="utf-8"), ensure_ascii=False)
        print("基线已记：%s（%d 个计数器）" % (today, len(now)))
        return 0

    base, note = {}, ""
    try:
        d = json.load(open(BASE, encoding="utf-8"))
        if d.get("date") == today:
            base = d.get("counters") or {}
        else:
            note = "基线是 %s 的，今天还没记 —— 下面是**开机以来**的累计" % d.get("date")
    except Exception:                                          # noqa: BLE001
        note = "没有基线文件 —— 下面是**开机以来**的累计"

    rows = []
    for k, v in now.items():
        delta = max(0, v - base.get(k, 0))
        rows.append((delta, k))
    rows.sort(reverse=True)
    total = sum(d for d, _ in rows) or 1

    if a.json:
        print(json.dumps({"date": today, "note": note,
                          "split_gb": {k: round(d / 1e9, 2) for d, k in rows},
                          "total_gb": round(total / 1e9, 2)}, ensure_ascii=False))
        return 0

    print("== 本机出口拆账 %s ==" % today)
    if note:
        print("   ⚠ " + note)
    for d, k in rows:
        print("  %-14s %8.2f GB  %5.1f%%" % (LABELS.get(k, k), d / 1e9, 100.0 * d / total))
    print("  %-14s %8.2f GB" % ("合计", total / 1e9))
    return 0


if __name__ == "__main__":
    sys.exit(main())
