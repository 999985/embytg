#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""probe_chain.py —— 固定探测链（一次一项，遇到异常就报，供 cron 处置）。

为什么要有它（2026-12-11 用户：「能不能定时任务解决，一个探测接着一个来」）
--------------------------------------------------------------------------
「告警自愈」cron 靠模型自己记得跑六个检查，模型说一句「静默」就没人知道
它到底跑没跑。于是把探测做成确定性脚本：

  · 每轮必跑，无论有没有告警
  · 每次运行都写心跳 logs/probe_chain.last.json（时间 + 每项结论）
  · 全过 → 不输出（cron 可据此静默）
  · 有异常 → 每项一行 `PROBE <name> <证据>`，cron 据此逐条处置

六项（顺序固定，与 cron prompt 第四步一致）：
  containers / units / disk / contract / mount / upload

用法：
    python3 probe_chain.py                  # 跑全链，只打异常
    python3 probe_chain.py --all            # 六项结论全打（人工排查用）
    python3 probe_chain.py --heartbeat      # 只报上次运行距今多少分钟
"""
from __future__ import annotations

import json
import os
import re
import subprocess
import sys
import time

HERE = os.path.dirname(os.path.abspath(__file__))
LAST = os.path.join(HERE, "logs", "probe_chain.last.json")
ENV = os.path.join(HERE, "runner.env")

# 设计上就该停着、不算异常的容器（按名匹配）
STOPPED_OK = {"ptseed-run"}


def sh(cmd, timeout=90):
    try:
        return subprocess.run(cmd, shell=True, capture_output=True, text=True,
                              timeout=timeout).stdout
    except Exception:                                          # noqa: BLE001
        return ""


def probe_containers():
    out = sh("docker ps -a --format '{{.Names}}\t{{.Status}}'", 30)
    bad = []
    for ln in out.splitlines():
        if "\t" not in ln:
            continue
        name, st = ln.split("\t", 1)
        if name in STOPPED_OK:
            continue
        low = st.lower()
        if low.startswith("exited") or low.startswith("dead") or "unhealthy" in low:
            bad.append("PROBE containers %s %s" % (name, st[:70]))
    return bad


def probe_units():
    bad = []
    failed = sh("systemctl --failed --no-legend --plain 2>/dev/null", 40)
    for ln in failed.splitlines():
        parts = ln.split()
        if parts:
            bad.append("PROBE units 失败 %s" % parts[0])
    # 死 timer：列在 list-timers 里但下次执行是 n/a
    tl = sh("systemctl list-timers --all --no-legend 2>/dev/null", 40)
    for ln in tl.splitlines():
        if "n/a" in ln and ".timer" in ln:
            m = re.search(r"(\S+\.timer)", ln)
            if m:
                bad.append("PROBE units 死timer %s" % m.group(1))
    return bad


def probe_disk():
    out = sh("df -Pk / | awk 'NR==2{print $2\" \"$4}'", 20).split()
    if len(out) != 2:
        return ["PROBE disk 读不到 df 输出"]
    total_gb = int(out[0]) / 1048576.0
    free_gb = int(out[1]) / 1048576.0
    if free_gb < 20:
        return ["PROBE disk / 剩 %.1fG（共 %.0fG）" % (free_gb, total_gb)]
    return []


def probe_contract():
    out = sh("cd %s && timeout 300 python3 integrity_contract.py 2>&1 | tail -3" % HERE, 330)
    if "PASS" in out:
        return []
    return ["PROBE contract 未 PASS：%s" % out.strip().replace("\n", " | ")[-160:]]


def mount_target(info):
    """从 systemctl show ExecStart 里解析挂载点（可测）。"""
    m = re.search(r"path=(\S+)", info) or re.search(r"argv\[\]=\S+ (.*)", info)
    if not m:
        return "/opt/embytg/mnt/embytg"
    parts = m.group(1).split()
    cand = [p for p in parts if p.startswith("/") and "rclone" not in p
            and not p.startswith("/opt/embytg/config")]
    return cand[0] if cand else "/opt/embytg/mnt/embytg"


def probe_mount():
    """挂载点从 unit 里读，不写死路径 —— 2026-12-11 首版写死 /mnt/embytg，
    真实挂载点是 /opt/embytg/mnt/embytg，于是每轮都假报「不可读」。
    假 FAIL 比没检查更坏：它会把真异常淹掉。"""
    info = sh("systemctl show embytg-mount -p ExecStart --value 2>/dev/null", 20)
    target = mount_target(info)
    rc = subprocess.run("ls %s >/dev/null 2>&1" % target, shell=True).returncode
    if rc == 0:
        return []
    state = sh("systemctl show embytg-mount -p ExecMainStatus -p ActiveState "
               "-p NRestarts 2>/dev/null", 20)
    return ["PROBE mount %s 不可读 %s" % (target, state.replace("\n", " ")[:90])]


RUNS = os.environ.get("EMBYTG_RUNNER_RUN", "/opt/embytg-runner/run")
# run_one.sh 本机每 30s / 远端每 60s 刷一次 run/<run_id>.hb；10 分钟没刷 = 进程已死
HB_STALE_SEC = 600
# 落盘间隔实测（12-14~16 共 794 条）：中位 3.4 / p99 29 / 最大 37 分钟；>2× 最大值才算真停
STALL_GAP_MIN = 90


def claim_run_ids(out):
    """从 status_now 的 `[队列] ... claim=N a.json,b.json` 取 run_id 列表。"""
    m = re.search(r"claim=(\d+)(?: ([^\s]+))?", out)
    if not m or int(m.group(1)) <= 0 or not m.group(2):
        return []
    ids = []
    for x in m.group(2).split(","):
        x = os.path.basename(x.strip())
        if x.endswith(".json"):
            x = x[:-5]
        for pfx in ("fill.", "new.", "upgrade."):       # 文件名=<lane>.<run_id>.json
            if x.startswith(pfx):
                x = x[len(pfx):]
                break
        if x:
            ids.append(x)
    return ids


def hb_age_sec(run_id, runs=None, now=None):
    """run/<run_id>.hb 心跳年龄（秒）；文件不存在/读不了返回 None。"""
    path = os.path.join(runs or RUNS, run_id + ".hb")
    try:
        with open(path, encoding="utf-8") as f:
            ts = int(f.read().strip() or 0)
    except Exception:                                          # noqa: BLE001
        return None
    if ts <= 0:
        try:
            ts = int(os.path.getmtime(path))
        except Exception:                                      # noqa: BLE001
            return None
    return max(0, int((now if now is not None else time.time()) - ts))


def last_video_age_min():
    """teldrive 里最近一个活跃视频是哪分钟前入库的；读不到返回 None。"""
    q = ("docker exec -i teldrive-postgres psql -U teldrive -d teldrive -At -c "
         "\"select coalesce(floor(extract(epoch from now()-max(created_at))/60), -1) "
         "from files where status='active' and lower(name) ~ '\\\\.(mp4|mkv|avi|ts|mov)$'\"")
    out = sh(q, 30).strip()
    try:
        return int(out.splitlines()[0].strip())
    except Exception:                                          # noqa: BLE001
        return None


def probe_upload():
    """lanes 在跑但真停摆 —— 判据看「还活着没」+「多久没落盘」。

    E683（2026-12-17）：旧判据「有 claim 且近 30 分钟入库 0」在任何一批慢槽
    领片后的正常等待期都命中：5 条 claim 都是 23:28~00:11 刚领的长单（slot1
    0.26MB/s 一集 74 分钟），心跳每 30s 在刷、紧邻的 00:00 还有落盘 →
    假异常淹真异常。改为：claim 有新鲜心跳(≤10min) 且距上次落盘 <90 分钟
    → 正常推进不报；心跳全停，或心跳在刷但 >90 分钟零落盘 → 才报。
    """
    out = sh("cd %s && timeout 120 python3 status_now.py 2>&1" % HERE, 150)
    bad = []
    m = re.search(r"近30分钟 .*?视频\+(\d+)", out)
    new = int(m.group(1)) if m else -1
    claims = re.search(r"claim=(\d+)", out)
    nclaim = int(claims.group(1)) if claims else 0
    if "结论: 【稳定】" not in out and "结论: 【" not in out:
        bad.append("PROBE upload status_now 无结论行（输出异常）")
    if nclaim <= 0 or new > 0:
        return bad
    ids = claim_run_ids(out)
    ages = [hb_age_sec(r) for r in ids]
    fresh = [a for a in ages if a is not None and a <= HB_STALE_SEC]
    if not ids or not fresh:
        old = [a for a in ages if a is not None]
        why = ("，最老 %d 分钟" % (max(old) // 60)) if old else "（无 hb 文件）"
        bad.append("PROBE upload %d 条 claim 心跳全停%s（近 30 分钟入库 0）"
                   % (nclaim, why))
        return bad
    gap = last_video_age_min()
    if gap is not None and gap > STALL_GAP_MIN:
        bad.append("PROBE upload %d 条 claim 心跳在刷但已 %d 分钟零入库（>%d）"
                   % (nclaim, gap, STALL_GAP_MIN))
    return bad


PROBES = [
    ("containers", probe_containers),
    ("units", probe_units),
    ("disk", probe_disk),
    ("contract", probe_contract),
    ("mount", probe_mount),
    ("upload", probe_upload),
]


def main(argv):
    if "--heartbeat" in argv:
        try:
            d = json.load(open(LAST, encoding="utf-8"))
            age = (time.time() - float(d.get("ts", 0))) / 60.0
            print("探测链上次运行 %.1f 分钟前，异常 %d 项" % (age, len(d.get("findings") or [])))
        except Exception:                                      # noqa: BLE001
            print("探测链从未运行过（%s 不存在）" % LAST)
        return 0

    show_all = "--all" in argv
    findings, per = [], {}
    for name, fn in PROBES:
        try:
            got = fn()
        except Exception as e:                                 # noqa: BLE001
            got = ["PROBE %s 探测本身异常：%s" % (name, str(e)[:80])]
        per[name] = "fail" if got else "ok"
        findings.extend(got)
        if show_all:
            print("%-11s %s%s" % (name, "OK" if not got else "异常",
                                  "" if not got else "  " + " / ".join(got)[:100]))

    os.makedirs(os.path.dirname(LAST), exist_ok=True)
    tmp = LAST + ".tmp"
    json.dump({"ts": time.time(), "at": time.strftime("%F %T"),
               "per": per, "findings": findings},
              open(tmp, "w", encoding="utf-8"), ensure_ascii=False, indent=1)
    os.replace(tmp, LAST)

    for f in findings:
        print(f)
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
