#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""lane_keeper.py —— 远程 lane 保活（加一个槽就该自动被看着，不用人守）。

2026-12-11 加：给 qwen 加 slot6 时暴露出一整类问题——
  · `start_lane.sh` 是 nohup+setsid 起的，**没有任何东西看着它**；
  · 进程一死（kill、OOM、容器重启）就只是「日志不动了」，没人知道；
  · 我手工起了 4 次，结果起了 4 份，互相抢锁刷 "already active"。
supervisord 只管容器里的 app/xvfb，不管网关 lane。

本脚本每 5 分钟（systemd timer，独立于 Hermes）：
  1) 读 config/nodes.json（唯一真源）拿每个远程节点的 lanes；
  2) ssh 过去数「本槽目录下的 start_lane.sh 进程」；
  3) 0 个 → 拉起一个；>1 个 → 只留最早的那个，其余 kill；
  4) 一切正常就静默。

判据用 **cwd 等于该槽目录**，不用命令行匹配（否则会数到别的槽）。
"""
from __future__ import annotations

import json
import os
import subprocess
import sys

PIPE = "/opt/embytg/pipeline"
NODES = os.path.join(PIPE, "config", "nodes.json")
SSH = ["ssh", "-i", "/root/.ssh/nodes_ed25519", "-p", "2202",
       "-o", "StrictHostKeyChecking=no", "-o", "ConnectTimeout=10"]
REMOTE = "root@127.0.0.1"


def sh(argv, timeout=90):
    try:
        return subprocess.run(argv, capture_output=True, text=True, timeout=timeout).stdout
    except Exception:                                          # noqa: BLE001
        return ""


def remote_lanes(lanes):
    """在远程机上核对每个槽的 start_lane 进程数，必要时修正。"""
    # 一次性 ssh，把判断和修正都做在远端，减少往返
    script = r'''
for D in %s; do
  base=/opt/embytg-runner-$D
  [ -d "$base" ] || { echo "slot$D 目录不存在"; continue; }
  n=0; keep=""
  # 只数真正的 `bash .../start_lane.sh`（argv 恰好两个）。
  # pgrep -f 会把 `bash -c "...start_lane.sh..."` 这种包装器也算进来，
  # 于是「1 个真进程 + 1 个包装器」被误判成重复，去重时杀掉真进程，
  # 下一轮又拉起 → 每 5 分钟抖一次（2026-12-11 实测）。
  for p in $(ps -eo pid=,args= | awk '$2 ~ /bash$/ && $3 ~ /start_lane\.sh$/ {print $1}'); do
    c=$(readlink /proc/$p/cwd 2>/dev/null)
    [ "$c" = "$base" ] || continue
    n=$((n+1)); [ -z "$keep" ] && keep=$p
  done
  if [ "$n" -eq 0 ]; then
    [ -f "$base/.lane_offline" ] && { echo "slot$D offline(设计如此)"; continue; }
    cd "$base" && setsid bash start_lane.sh >> "$base/logs/slot$D.out" 2>&1 < /dev/null &
    echo "slot$D 拉起(原本 0 个)"
  elif [ "$n" -gt 1 ]; then
    for p in $(ps -eo pid=,args= | awk '$2 ~ /bash$/ && $3 ~ /start_lane\.sh$/ {print $1}'); do
      c=$(readlink /proc/$p/cwd 2>/dev/null); [ "$c" = "$base" ] || continue
      [ "$p" = "$keep" ] || { kill -9 $p 2>/dev/null; }
    done
    echo "slot$D 去重(原 $n 个，留 $keep)"
  else
    echo "slot$D ok"
  fi
done
''' % " ".join(str(x) for x in lanes)
    return sh(SSH + [REMOTE, script], timeout=120)


def main():
    try:
        d = json.load(open(NODES, encoding="utf-8"))
    except Exception as e:                                     # noqa: BLE001
        print("读不到 nodes.json：%s" % e)
        return 1
    bad = []
    for n in d.get("nodes", []):
        if n.get("local"):
            continue
        lanes = n.get("lanes") or []
        if not lanes:
            continue
        out = remote_lanes(lanes)
        for ln in out.splitlines():
            ln = ln.strip()
            if not ln:
                continue
            if ln.endswith("ok") or "offline" in ln:
                continue          # 正常不吵
            print("%s: %s" % (n.get("name"), ln))
            bad.append(ln)
    if bad:
        return 2
    return 0


if __name__ == "__main__":
    sys.exit(main())
