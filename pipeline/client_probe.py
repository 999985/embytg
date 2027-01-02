#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""client_probe.py —— 在**客户端节点**（AWS / PC / 以后的任何机器）本地跑，输出一份 JSON。

为什么要它（2026-12-03 用户要求）：
  「最好是客户端的日志服务端定时检查，上传有问题及时发现。」
  上传跑在客户端，日志也在客户端；服务端不主动去看，就只能等人发现片子没进来。

  AWS 上真实发生过：20:49–21:54 合计 45 次 ZERO_PROGRESS，服务端只看到
  「今天少了几集」，看不到「哪个 lane 在上传这一步反复失败」。

输出（单行 JSON，便于 ssh 直接取）：
  {ts, host, disk_free_gb, lanes:[{slot, unit, active, restarts, last_ts, last_event,
   claimed, done, failed:{reason:count}, err_tail}], worker_err:{size, mtime, tail}}

用法：
  python3 client_probe.py                     # 全部 lane
  python3 client_probe.py --window 1800       # 只看最近 30 分钟的事件
"""
import argparse
import glob
import json
import os
import re
import shlex
import socket
import subprocess
import time

BASE = os.environ.get("EMBYTG_BASE", "/opt/embytg-runner")
LANE_DIRS = sorted(glob.glob("/opt/embytg-runner-*"))
# 控制面才做「远程归属槽」过滤：AWS 节点上没有这个目录，且同样的
# TG_NODE_SLOTS 在那边语义不同（它的 lane 单元叫 embytg-lane@N）。
CONTROL_PLANE = os.path.isdir("/opt/embytg/pipeline")


def remote_slots():
    """控制面：runner.env 的 TG_NODE_SLOTS 声明哪些槽归别的机器。

    2026-12-03：3/4/5/6 划给 AWS 后，本机日志里那几条 lane 会慢慢变陈旧，
    探针会把它们报成 lane_dead（实际是「本机不该有这条 lane」）。
    非控制面一律返回空集 —— 不能拿控制面的归属表去过滤 AWS 自己的 lane。
    """
    if not CONTROL_PLANE:
        return set()
    try:
        with open(os.path.join(BASE, "runner.env"), encoding="utf-8", errors="replace") as fh:
            for line in fh:
                if line.startswith("TG_NODE_SLOTS="):
                    return {int(x) for x in re.findall(r"\d+", line.split("=", 1)[1])}
    except Exception:                                        # noqa: BLE001
        pass
    return set()


def unit_candidates(slot):
    """同一个槽在不同机器上的 unit 名不同：控制面 embytg-runner@N，
    AWS 节点 embytg-lane@N。按候选表逐个看 LoadState，不能写死。"""
    if slot == 1:
        return ["embytg-runner.service"]
    return ["embytg-lane@%d.service" % slot,
            "embytg-runner@%d.service" % slot,
            "embytg-runner%d.service" % slot]


def unit_state(slot):
    """返回 {unit, active, restarts, file_state}：优先取真正 active 的那个候选。"""
    fallback = None
    for u in unit_candidates(slot):
        # 2026-12-05：Result/ExecMainStatus 用来区分「崩溃重启」和「干完活正常
        # 退出后被 Restart=always 再拉起」。只给 NRestarts 的话，一条空闲 lane
        # 每 65 秒一轮 rc=0 的正常再启会被服务端误判成崩溃风暴。
        out = sh("systemctl show %s -p LoadState -p ActiveState -p NRestarts "
                 "-p UnitFileState -p Result -p ExecMainStatus "
                 "-p ExecMainStartTimestamp 2>/dev/null" % u)
        d = dict(ln.split("=", 1) for ln in out.splitlines() if "=" in ln)
        if d.get("LoadState") != "loaded":
            continue
        # 2026-12-06：**「从未启动」的模板空壳不能当候选。** AWS 上同时存在
        # embytg-lane@N（真 lane）和残留的 embytg-runner@N（disabled、从未启动）。
        # lane 处在 RestartSec 的 45s 间隙时，真 unit 报 inactive，探针就退到这个
        # 空壳上，拿回 NRestarts=0；12 秒后真 unit 又 active，服务端看到 0→7 的
        # 计数器跳变，判成「0 分钟 35 次/分的空转」（2026-12-06 22:01 假告警）。
        # 判据：inactive + 没有 ExecMainStartTimestamp + NRestarts=0 = 从没跑过。
        if (d.get("ActiveState") in ("inactive", "failed")
                and not (d.get("ExecMainStartTimestamp") or "").strip()
                and int(d.get("NRestarts") or 0) == 0):
            continue
        info = {"unit": u, "active": d.get("ActiveState") or "unknown",
                "restarts": int(d.get("NRestarts") or 0),
                "last_result": d.get("Result") or "unknown",
                "exec_status": d.get("ExecMainStatus") or "",
                "file_state": d.get("UnitFileState") or "unknown"}
        if info["active"] in ("active", "activating", "reloading"):
            return info
        if fallback is None:
            fallback = info
    # 一个能用的候选都没有（systemctl 瞬时失败 / 只剩空壳）：如实报 unknown，
    # **不许编一个 restarts=0** —— 那会让下一次扫描把真实计数算成 0→16。
    return fallback or {"unit": unit_candidates(slot)[0], "active": "unknown",
                        "restarts": None, "last_result": "unknown", "exec_status": "",
                        "file_state": "unknown"}


def sh(cmd):
    try:
        return subprocess.run(cmd, shell=True, capture_output=True, text=True,
                              timeout=20).stdout.strip()
    except Exception:                                       # noqa: BLE001
        return ""


def staging_gb():
    """本机**可回收**的暂存空间（GiB）：media.slot* / _partials.slot* / _keep / work。

    2026-12-10（E457）：node2 是 30G 盘跑 3 条 lane，三条同时下传时 df 只剩 9G，
    探针按「剩余 < 10G」报了两次 P1。但那 15G 是 media.slotN 的**在传暂存**——
    run_one.sh 下一单开头就 `rm -rf $MEDIA_DIR`，_keep 还有 TTL/容量双闸。
    按裸 free 判「盘满」，等于把「三条 lane 正在干活」报成故障。

    判据改成「回收后还剩多少」：free + staging。所以探针必须把 staging 量出来。
    只统计 lane 自己能删的目录，别把挂载点/系统目录算进来（那才是真占满）。
    """
    paths = []
    seen = set()
    for root in [BASE] + LANE_DIRS:
        for pat in ("media.slot*", "_partials.slot*", "_keep", "work"):
            for p in glob.glob(os.path.join(root, pat)):
                rp = os.path.realpath(p)
                if rp in seen or not os.path.isdir(rp):
                    continue
                seen.add(rp)
                paths.append(p)
    if not paths:
        return 0.0
    # 一次 du 走完：这些目录里只有几个大文件，du -sb 只 stat 不读内容。
    out = sh("du -sb -- " + " ".join(shlex.quote(p) for p in paths) + " 2>/dev/null")
    total = 0
    for ln in out.splitlines():
        head = ln.split("\t", 1)[0].strip()
        if head.isdigit():
            total += int(head)
    return round(total / float(1 << 30), 1)


def lane_logs():
    """本机所有 lane 的 runner.log（slot1 在 BASE/logs，模板实例在 runner-N/logs）。"""
    out = []
    p = os.path.join(BASE, "logs", "runner.log")
    if os.path.exists(p):
        out.append(p)
    for d in LANE_DIRS:
        for p in glob.glob(os.path.join(d, "logs", "runner*.log")):
            out.append(p)
    return out


TS = re.compile(r"^(\d{4}-\d\d-\d\d \d\d:\d\d:\d\d) \[slot(\d+)\] (.*)$")

# 下载阶段的硬失败也是失败（2026-12-12 E505）。
# 事故：runner-6 是新建 lane，root 里没有指向控制面的脚本软链，每一单都在 14–30 秒
# 内 `DOWNLOAD failed rc=2`（gha_download.py 不存在）退出。可是 failed{} 只认
# `UPLOAD_FAILED` —— 下载阶段一条都没有 → upload_fail / upload_zero 判据全哑，
# 唯一还能响的是 claim_no_done：白领 3 次（~20 分钟）、报一句「领 3 次、0 次成功」
# 还不带原因，得让人去翻节点日志才知道是缺文件。
# 不算失败的三种收尾（都是按设计让路，不是故障）：
#   rc=3 / 124 —— 源太慢，主动放弃（cancel_claim source_too_slow）
#   rc=5       —— 真画质探针拒绝，宁可不收（cancel_claim quality_rejected）
_DL_QUIET_RC = {"3", "124", "5"}


def fail_key(msg):
    """把一行失败事件映射成 failed{} 的键；None = 这一行不算失败。

    下载与上传共用一张表：judge 的 upload_fail（窗口内 ≥5 次 P1）与
    upload_zero（零进展连败 P2，键受 ZERO_REASONS 限制）都读 failed{}/failed_since_done，
    所以下载硬失败必须进同一张表，否则那条 lane 出事时判据一声不响。
    """
    if msg.startswith("UPLOAD_FAILED"):
        m = re.search(r"reason=(\w+)", msg)
        return m.group(1) if m else "UNKNOWN"
    if msg.startswith("DOWNLOAD resume scan failed"):
        return "DL_RESUME"
    if msg.startswith("DOWNLOAD failed"):
        m = re.search(r"rc=(-?\d+)", msg)
        rc = m.group(1) if m else "?"
        return None if rc in _DL_QUIET_RC else "DL_RC%s" % rc
    # 2026-12-14（E601）：收尾失败必须进同一张表。它是**最贵**的失败 —— 字节
    # 已经整集传完（11.09GB 实测），只是没登记，判据却只看见「0 次成功」。
    # 只认终态那一行 `FINISH failed; claim kept...`；`FINISH attempt N failed`
    # 是重试中的中间态，数进去会把一次失败算成三次。
    if msg.startswith("FINISH failed"):
        return "FINISH_FAILED"
    return None


def parse_log(path, since):
    rows = []
    try:
        with open(path, encoding="utf-8", errors="replace") as fh:
            for line in fh:
                m = TS.match(line)
                if not m:
                    continue
                try:
                    t = time.mktime(time.strptime(m.group(1), "%Y-%m-%d %H:%M:%S"))
                except Exception:                           # noqa: BLE001
                    continue
                rows.append((t, int(m.group(2)), m.group(3).rstrip()))
    except Exception:                                       # noqa: BLE001
        return []
    # 只看尾部：日志可能几十万行
    rows = rows[-8000:]
    return [r for r in rows if r[0] >= since]


def summarize(rows, remote=(), order_rows=None):
    """把 (ts, slot, msg) 事件汇总成 per-slot 计数。

    2026-12-06（E381）：除窗口计数外，还要给出**事件顺序**——
    `last_done_ts` / `last_fail_ts` / `failed_since_done`。
    窗口计数只能说明「最近 30 分钟出过错」，说不出「现在还在错」：
    oracle slot2 12:49 rc=6、12:57 rc=7 之后，13:08:20 已经成功落片，
    13:08:40 的扫描仍按窗口里那 2 次报了 P2 —— lane 明明已经自己恢复。
    `failed_since_done` 在每次 DONE 时清零，服务端据此只报仍在持续的连败。

    2026-12-10（E464）：`failed_since_done` 的「DONE」**不能受 --window 限制**。
    秒级慢号（slot5 实测 0.10–0.22MB/s）按 slow_slot 的 cap 只领 ≤1GB 的片，
    单周期 40–100 分钟 > 扫描窗口 30 分钟 → 上一次 DONE 永远落在窗口之外 →
    探针看到的 done 恒为 0、failed_since_done 只会做加法，永远不会清零。
    结果：17:27 slot5 明明 17:24 还在落盘（当天 95 条 / 132GB），却被按
    「零进展 4 次」升级告警。判据变成「任意窗口内累计失败数」，与 E381
    的「只看当前连败」正好相反 —— 231 次/天的告警里全是这一类。
    现在 order_rows（全历史事件，main 里本来就要为 all_last 解析一遍）用于
    判定 last_done_ts 与「DONE 之后的失败」，窗口计数（failed/done）不变。
    """
    lanes = {}
    for t, slot, msg in rows:
        if slot in remote:       # 本机不该有这条 lane（归远程节点）
            continue
        d = lanes.setdefault(slot, {"slot": slot, "events": 0, "failed": {},
                                    "failed_since_done": {},
                                    "claimed": 0, "done": 0,
                                    "last_ts": 0, "last_event": "",
                                    "last_claim_ts": 0, "last_exit_ts": 0,
                                    "last_done_ts": 0, "last_fail_ts": 0})
        d["events"] += 1
        if t >= d["last_ts"]:
            d["last_ts"], d["last_event"] = t, msg[:120]
        if msg.startswith("CLAIMED"):
            d["claimed"] += 1
            d["last_claim_ts"] = t
        elif msg.startswith("DONE"):
            d["done"] += 1
            d["last_done_ts"] = t
            d["failed_since_done"] = {}
        elif msg.startswith("EXIT"):
            d["last_exit_ts"] = t
        elif msg.startswith(("UPLOAD_FAILED", "DOWNLOAD", "FINISH")):
            # E505（下载）/ E601（收尾）：失败分类只有 `fail_key` 一份实现，
            # 三条路径都从这里进 failed{}/failed_since_done，判据才看得见死在哪一阶段。
            k = fail_key(msg)
            if k:
                d["failed"][k] = d["failed"].get(k, 0) + 1
                d["failed_since_done"][k] = d["failed_since_done"].get(k, 0) + 1
                d["last_fail_ts"] = t

    # E464：用全历史事件重算「最后一次 DONE」与「其后的失败」。
    if order_rows is not None:
        last_done, since_done = {}, {}
        for t, slot, msg in order_rows:
            if slot in remote:
                continue
            if msg.startswith("DONE"):
                last_done[slot] = t
                since_done[slot] = {}
            else:
                k = fail_key(msg)      # E505：下载与上传同表；非失败行返回 None
                if k:
                    s = since_done.setdefault(slot, {})
                    s[k] = s.get(k, 0) + 1
        for slot, d in lanes.items():
            if slot in last_done:
                d["last_done_ts"] = last_done[slot]
            d["failed_since_done"] = dict(since_done.get(slot) or {})
    return lanes


def in_flight(last_claim_ts, last_exit_ts, now=None, max_age=2700):
    """最近一次 CLAIMED 还没有对应 EXIT 收尾 → 这一单正在跑，不算「0 次成功」。

    E343（2026-12-04 05:05 告警）：`claim_no_done` 判据把**在飞的那一单**
    当成失败计数 —— slot5 20:52 领了一集（21:12 才 DONE），21:05 探针在
    「领 3 次、0 次成功」上报 P1，7 分钟后同一单成功。长任务（~20 分钟）
    在窗口里必然被误报。超过 max_age 还没有 EXIT 的，按「已收尾的失败」计。
    """
    try:
        lc = float(last_claim_ts or 0)
        le = float(last_exit_ts or 0)
    except (TypeError, ValueError):
        return False
    if lc <= le or lc <= 0:
        return False
    return ((now if now is not None else time.time()) - lc) < float(max_age)


def offline_reasons():
    """计划内停机的槽 → 原因。

    标记有两种落点：独占目录（runner-N）里用 `.lane_offline`；本机多槽共用的
    BASE 目录（slot1/2 都在 /opt/embytg-runner）里用 `.lane_offline.<slot>`，
    否则单文件分不清是哪个槽。
    """
    out = {}
    for d in [BASE] + LANE_DIRS:
        m = re.search(r"-(\d+)$", d)
        dir_slot = int(m.group(1)) if m else None
        for name in os.listdir(d) if os.path.isdir(d) else []:
            mm = re.match(r"^\.lane_offline(?:\.(\d+))?$", name)
            if not mm:
                continue
            slot = int(mm.group(1)) if mm.group(1) else (dir_slot or 1)
            try:
                with open(os.path.join(d, name), encoding="utf-8",
                          errors="replace") as fh:
                    txt = fh.read().strip()
            except Exception:                                # noqa: BLE001
                txt = ""
            out[slot] = txt.splitlines()[0][:160] if txt else ""
    return out


def offline_slots():
    """计划内停机的槽集合（兼容旧调用）。"""
    return set(offline_reasons())


def planned_offline(slot, unit, reasons):
    """这个槽现在算不算「计划内停机」。

    两个来源：`.lane_offline` 标记（lane_ctl.py 起停时自动维护），以及 unit
    被 disable（停机是刻意的，重启后也不会自己起来）。

    **只对确实没在跑的 unit 生效**：标记忘删、lane 又被拉起来时必须按正常
    lane 判，否则一个陈旧标记会把真实故障藏起来（2026-12-04 slot3 的教训）。
    """
    if (unit or {}).get("active") in ("active", "activating", "reloading"):
        return False
    return slot in reasons or (unit or {}).get("file_state") == "disabled"


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--window", type=int, default=1800)
    ap.add_argument("--slots", default="",
                    help="只报这些槽（逗号分隔）。服务端按 nodes.json 的归属传，"
                         "避免把节点上遗留的历史槽目录报成 lane_dead（E408）")
    a = ap.parse_args()
    want = {int(x) for x in re.findall(r"\d+", a.slots or "")}
    since = time.time() - a.window

    _remote = remote_slots()
    _offline = offline_reasons()
    # E464：一次解析拿全历史（本来就为 all_last 解析一遍），窗口计数从同一份
    # 事件里过滤出来 —— 避免「窗口里看不到 DONE」把 failed_since_done 变成
    # 只增不清的累计器。
    _all_rows = []
    for path in lane_logs():
        _all_rows.extend(parse_log(path, 0))
    # 多份 lane 日志合并后必须按时间排序：runner-N 目录里可能残留别的 slot 的
    # 历史行（如 runner-4/logs/runner.log 里有 slot3 旧行），文件顺序会把
    # 旧失败排在最新 DONE 之后 → failed_since_done 永远清不掉。
    _all_rows.sort(key=lambda r: r[0])
    _rows = [r for r in _all_rows if r[0] >= since]
    lanes = summarize(_rows, _remote, order_rows=_all_rows)

    # 全时段最后一次活动（窗口内没有也说清楚），用于判断「这条 lane 是不是死了」
    all_last = {}
    for t, slot, msg in _all_rows:
        if slot in _remote:
            continue
        if t > all_last.get(slot, 0):
            all_last[slot] = t

    out_lanes = []
    for slot in sorted(lanes):
        if want and slot not in want:
            continue
        d = lanes[slot]
        us = unit_state(slot)
        _lc = int(d.get("last_claim_ts") or 0)
        _le = int(d.get("last_exit_ts") or 0)
        _inflight = in_flight(_lc, _le)
        out_lanes.append({
            "slot": slot, "unit": us["unit"], "active": us["active"],
            "restarts": us["restarts"],
            "last_result": us.get("last_result"),
            "exec_status": us.get("exec_status"),
            "events": d["events"], "claimed": d["claimed"],
            "ended": max(0, d["claimed"] - (1 if _inflight else 0)),
            "in_flight": _inflight, "done": d["done"],
            "failed": d["failed"],
            "failed_since_done": d["failed_since_done"],
            "last_done_ts": int(d.get("last_done_ts") or 0),
            "last_fail_ts": int(d.get("last_fail_ts") or 0),
            "last_event_ts": int(d["last_ts"]),
            "last_event": d["last_event"],
            "last_any_ts": int(all_last.get(slot, 0)),
            "offline": planned_offline(slot, us, _offline),
            "offline_reason": _offline.get(slot, ""),
        })

    # 窗口内一条事件都没有的 lane 也要报（它可能正在长时间上传）
    for slot, t in all_last.items():
        if want and slot not in want:
            continue
        if slot not in lanes and slot not in _remote:
            us = unit_state(slot)
            out_lanes.append({
                "slot": slot, "unit": us["unit"],
                "active": us["active"], "restarts": us["restarts"],
                "last_result": us.get("last_result"),
                "exec_status": us.get("exec_status"),
                "events": 0, "claimed": 0, "ended": 0, "in_flight": False,
                "done": 0, "failed": {}, "failed_since_done": {},
                "last_done_ts": 0, "last_fail_ts": 0,
                "last_event_ts": 0, "last_event": "",
                "last_any_ts": int(t),
                "offline": planned_offline(slot, us, _offline),
                "offline_reason": _offline.get(slot, ""),
            })

    disk = sh("df -BG --output=avail / | tail -1 | tr -dc '0-9'") or "0"
    werr = os.path.join(BASE, "logs", "worker.err.log")
    werr_info = {"size": 0, "mtime": 0, "tail": ""}
    if os.path.exists(werr):
        st = os.stat(werr)
        werr_info = {"size": st.st_size, "mtime": int(st.st_mtime),
                     "tail": open(werr, encoding="utf-8", errors="replace").read()[-1200:]}

    # 在传的文件 mtime 才是「真的在干活」的证据：长上传期间 lane 一行日志都不打，
    # 只看日志会把正在跑 2 小时的大文件误判成「lane 死了」（12-03 实测误报一次）。
    work_mtime = 0
    # E408：node2 的 work 目录在 /opt/embytg-runner-4/work，旧代码只扫
    # BASE/work 与 runner 根目录 → node2 的长上传「一行日志都没有」时被
    # 误判成 lane_dead（没有 systemd，active=unknown，只剩这一个证据）。
    _work_roots = [os.path.join(BASE, "work"), "/opt/embytg-runner"]
    _work_roots += [os.path.join(d, "work") for d in LANE_DIRS]
    for root in _work_roots:
        if not os.path.isdir(root):
            continue
        for name in os.listdir(root):
            p2 = os.path.join(root, name)
            if name.startswith("media.slot") or re.match(r"^\d{8}_\d{6}-", name):
                try:
                    work_mtime = max(work_mtime, int(os.stat(p2).st_mtime))
                    if os.path.isdir(p2):
                        for sub in os.listdir(p2):
                            work_mtime = max(work_mtime,
                                             int(os.stat(os.path.join(p2, sub)).st_mtime))
                except Exception:                          # noqa: BLE001
                    pass

    print(json.dumps({
        "ts": int(time.time()), "host": socket.gethostname(),
        "work_mtime": work_mtime,
        "disk_free_gb": int(disk), "window": a.window,
        "staging_gb": staging_gb(),
        "lanes": out_lanes, "worker_err": werr_info,
    }, ensure_ascii=False))


if __name__ == "__main__":
    main()
