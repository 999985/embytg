#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""把 node2-qwen 的槽位池表合并进控制面（只做观测口径，不参与判据）。

背景（2026-12-14）：
  `tg_pool.py` 的池表是**每台机器各一份** —— qwen 的 pc_upload 写
  `/opt/embytg-runner-6/config/tg_pool.json`，控制面写
  `/opt/embytg-runner/config/tg_pool.json`。于是控制面那份只有 1/2（本机槽）
  加历史上传过来的 3-6，**slot7 从来没有**：
      $ python3 -c "import json;print(list(json.load(open('config/tg_pool.json'))['nodes']))"
      ['1','2','3','4','5','6']      ← 而 slot7 当天干了 122 单 / 164.89GB
  巡检/日报读的是控制面这份，所以「slot7 的吞吐/停泊」在报表里一直是空白。

  判据本身没问题：slow_slot.py 在**每台机器本地**读自己的池表（qwen 那份有 1-7），
  所以慢号让路在 qwen 上是准的。这里补的是控制面的**观测副本**。

做法：ssh 拉 qwen 的池表，只合并 3-7，且只在对方的 sample_ts 更新时覆盖
（避免把旧数据盖到新数据上）。失败静默退出，绝不影响上传。

用法：
    python3 pool_sync.py            # 同步
    python3 pool_sync.py --dry      # 只打印会改什么
"""
import argparse
import json
import os
import subprocess
import sys
import time

BASE = os.getenv("EMBYTG_RUNNER_BASE", "/opt/embytg-runner")
LOCAL_POOL = os.path.join(BASE, "config", "tg_pool.json")
SSH_HOST = os.getenv("EMBYTG_QWEN_SSH", "127.0.0.1")
SSH_PORT = os.getenv("EMBYTG_QWEN_PORT", "2202")
SSH_KEY = os.getenv("EMBYTG_QWEN_KEY", "/root/.ssh/nodes_ed25519")
REMOTE_POOLS = [
    "/opt/embytg-runner-6/config/tg_pool.json",
    "/opt/embytg-runner-7/config/tg_pool.json",
]
REMOTE_SLOTS = ("3", "4", "5", "6", "7")


def fetch_remote():
    """拉远端池表；多份取 sample_ts 最新的那个槽。返回 {slot: entry}。"""
    best = {}
    for path in REMOTE_POOLS:
        try:
            out = subprocess.run(
                ["ssh", "-i", SSH_KEY, "-p", SSH_PORT,
                 "-o", "StrictHostKeyChecking=no", "-o", "BatchMode=yes",
                 "-o", "ConnectTimeout=8", "root@" + SSH_HOST, "cat " + path],
                capture_output=True, timeout=20, check=False)
            if out.returncode != 0 or not out.stdout:
                continue
            d = json.loads(out.stdout.decode("utf-8", "replace"))
        except Exception:                                   # noqa: BLE001
            continue
        for slot, ent in (d.get("nodes") or {}).items():
            if str(slot) not in REMOTE_SLOTS or not isinstance(ent, dict):
                continue
            ts = float(ent.get("sample_ts") or 0)
            if str(slot) not in best or ts > float(best[str(slot)].get("sample_ts") or 0):
                best[str(slot)] = ent
    return best


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--dry", action="store_true")
    a = ap.parse_args()

    try:
        local = json.load(open(LOCAL_POOL, encoding="utf-8"))
    except (OSError, ValueError):
        print("本地池表读不到，跳过", file=sys.stderr)
        return 0
    nodes = local.setdefault("nodes", {})
    remote = fetch_remote()
    if not remote:
        print("远端池表取不到（ssh 失败或文件不存在），跳过", file=sys.stderr)
        return 0

    changed = []
    for slot, ent in remote.items():
        old = nodes.get(slot) or {}
        if float(ent.get("sample_ts") or 0) < float(old.get("sample_ts") or 0):
            continue
        if old.get("mbps") != ent.get("mbps") or old.get("ok") != ent.get("ok") \
                or float(old.get("park_until") or 0) != float(ent.get("park_until") or 0):
            changed.append((slot, old.get("mbps"), ent.get("mbps")))
        nodes[slot] = ent

    print("槽位:", ",".join(sorted(nodes, key=lambda x: int(x))))
    for slot, ob, nb in changed:
        print("  slot%-2s mbps %s → %s" % (slot, ob, nb))
    if not changed:
        print("  无变化")
    if a.dry or not changed:
        return 0

    tmp = LOCAL_POOL + ".tmp"
    with open(tmp, "w", encoding="utf-8") as fh:
        json.dump(local, fh, ensure_ascii=False, indent=1)
    os.chmod(tmp, 0o600)
    os.replace(tmp, LOCAL_POOL)
    return 0


if __name__ == "__main__":
    sys.exit(main())
