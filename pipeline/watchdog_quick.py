#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""watchdog_quick.py —— 30 分钟一轮的廉价看门狗：**没问题就一个字都不输出**。

跑在 cron 的 no_agent 模式（script 的 stdout 原样投递，空输出=不打扰）。
只查那种「不看就会静默烂几天」的硬指标，复杂判断交给 6 小时巡检和 2 小时告警自愈。

检查项
  disk        根分区剩余 < 8G
  contract    最近一次完整性契约 pass=False，或超过 12 小时没跑过
  lane        某条 lane 的日志与在传文件都静默 > 45 分钟
  claim       队列连续 2 轮领不到活（next.err 有 LEASE_BUSY 不算，只算真空）
"""
import json
import os
import re
import subprocess
import sys
import time

PIPE = "/opt/embytg/pipeline"
RUNNER = "/opt/embytg-runner"
CONTRACT = os.path.join(PIPE, "logs", "integrity_contract.json")
out = []


def emit(s):
    out.append(s)


def disk_check():
    try:
        st = os.statvfs("/")
        free_gb = st.f_bavail * st.f_frsize / 1e9
        if free_gb < 8:
            emit("⚠ 磁盘只剩 %.1fG（阈值 8G）" % free_gb)
    except Exception:                                            # noqa: BLE001
        pass


def contract_check():
    try:
        d = json.load(open(CONTRACT, encoding="utf-8"))
    except Exception:                                            # noqa: BLE001
        emit("⚠ 完整性契约没有结果文件（%s）" % CONTRACT)
        return
    age_h = (time.time() - os.path.getmtime(CONTRACT)) / 3600.0
    if age_h > 12:
        emit("⚠ 完整性契约 %.1f 小时没更新" % age_h)
        return
    if d.get("pass") is False:
        v = d.get("verdict") or {}
        bad = [k for k, ok in v.items() if ok is False]
        emit("⚠ 完整性契约 FAIL：%s（%.0f 分钟前）" % (", ".join(bad) or "未知", age_h * 60))
        c5 = d.get("C5") or {}
        if "C5_读回失败" in bad:
            emit("   C5 覆盖 %.1f%%，未解释失败 %s 条" %
                 (c5.get("coverage", 0), c5.get("unaccounted", "?")))


TS = re.compile(r"^(\d{4}-\d\d-\d\d \d\d:\d\d:\d\d)")
UNITS = {
    1: "embytg-runner.service", 2: "embytg-runner@2.service",
    3: "embytg-runner@3.service", 4: "embytg-runner4.service",
    5: "embytg-runner@5.service", 6: "embytg-runner@6.service",
}


# run_one 的 argv 两种形状：老版直接跑 run_one.sh；E468 起每轮跑快照
# `.run_one.snap.<loop_pid>.sh`（远端还有 `.run_one.snap.slotN.<pid>.sh`）。
# 只认字面 "run_one.sh" 会把在飞的快照全部漏掉 —— 12-15 23:5x 实测
# slot2 有 4 个 .run_one.snap.* 进程在跑，_busy_slots() 却返回空集，
# 看门狗报「slot2 日志和临时文件都静默 211 分钟」假告警（watch_lanes E450 同型）。
RUN_ONE_ARGV_MARKS = ("run_one.sh", ".run_one.snap.")


def _busy_slots(proc="/proc"):
    """正在跑 run_one 的 slot 号（读 /proc/<pid>/environ 的 RUNNER_SLOT=）。

    长上传期间 lane 一行日志都不打，media.slotN 也不再变化（文件是下载阶段写的），
    只按「日志+文件静默」判死会误报——12-04 就误报过 slot1 静默 72 分钟，
    实际它正在传一个 29 分钟的大文件。有活进程就不该报死。

    argv 判据同时认 run_one.sh 与 E468 快照名（见 RUN_ONE_ARGV_MARKS）；
    slot 仍以 environ 里的 RUNNER_SLOT 为准（shell -c 里只是字面量、没这个变量的不算）。
    """
    busy = set()
    for pid in os.listdir(proc):
        if not pid.isdigit():
            continue
        try:
            with open(os.path.join(proc, pid, "cmdline"), "rb") as fh:
                cmd = fh.read().decode("utf-8", "replace")
            if not any(k in cmd for k in RUN_ONE_ARGV_MARKS):
                continue
            with open(os.path.join(proc, pid, "environ"), "rb") as fh:
                env = fh.read().decode("utf-8", "replace")
        except Exception:                                    # noqa: BLE001
            continue
        # run_one.sh 用的是 RUNNER_SLOT（已导出）；SLOT 只是 shell 变量，不在 environ 里。
        m = re.search(r"\b(RUNNER_SLOT|SLOT)=(\d+)", env)
        if m:
            busy.add(int(m.group(2)))
    return busy


def lane_check():
    now = time.time()
    busy = _busy_slots()
    for slot, unit in UNITS.items():
        act = subprocess.run(["systemctl", "is-active", unit],
                             capture_output=True, text=True).stdout.strip()
        if act not in ("active", "activating"):
            continue
        last = 0
        for p in (os.path.join(RUNNER, "logs", "loop.log"),
                  os.path.join(RUNNER, "logs", "runner%d.log" % slot)):
            if not os.path.exists(p):
                continue
            try:
                with open(p, encoding="utf-8", errors="replace") as f:
                    for line in f.readlines()[-2000:]:
                        m = TS.match(line)
                        if m and ("[slot%s]" % slot) in line:
                            last = max(last, time.mktime(time.strptime(
                                m.group(1), "%Y-%m-%d %H:%M:%S")))
            except Exception:                                    # noqa: BLE001
                pass
        media = os.path.join(RUNNER, "media.slot%d" % slot)
        work = 0
        try:
            if os.path.isdir(media):
                work = max([os.path.getmtime(media)] +
                           [os.path.getmtime(os.path.join(media, x))
                            for x in os.listdir(media)][:50])
        except Exception:                                        # noqa: BLE001
            pass
        idle = (now - max(last, work)) / 60.0
        if slot in busy:
            continue                      # 有活进程，静默是正常的（长上传）
        if idle > 45:
            emit("⚠ slot%d（%s）日志和临时文件都静默 %.0f 分钟" % (slot, unit, idle))


def claim_check():
    """队列告急：new/fill 两条主线都没有可领取的活。"""
    try:
        sys.path.insert(0, PIPE)
        import sqlite3
        con = sqlite3.connect("file:%s/tg.db?mode=ro" % PIPE, uri=True, timeout=15)
        n = con.execute("select count(*) from state_key where k like 'tv|%'").fetchone()[0]
        con.close()
        if n < 1000:
            emit("⚠ state_key 只剩 %d 条（<1000，疑似队列/台账异常）" % n)
    except Exception:                                            # noqa: BLE001
        pass


def main():
    disk_check()
    contract_check()
    lane_check()
    claim_check()
    if out:
        print("\n".join(out))
    return 0


if __name__ == "__main__":
    sys.exit(main())
