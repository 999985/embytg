#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""lane_keeper.py —— 远程 lane 保活（加一个槽就该自动被看着，不用人守）。

2026-12-11 加：给 qwen 加 slot6 时暴露出一整类问题——
  · `start_lane.sh` 是 nohup+setsid 起的，**没有任何东西看着它**；
  · 进程一死（kill、OOM、容器重启）就只是「日志不动了」，没人知道；
  · 我手工起了 4 次，结果起了 4 份，互相抢锁刷 "already active"。
supervisord 只管容器里的 app/xvfb，不管网关 lane。

本脚本每 5 分钟（systemd timer，独立于 Hermes）：
  1) 读 config/nodes.json（唯一真源）拿每个远程节点、每个 **master**；
  2) ssh 过去数「cwd 等于 master 目录、且**父进程不是 start_lane 自己**的
     start_lane.sh 进程」（= 根进程，见 E506）；
  3) 根 0 个 → 拉起一个；正常就静默；多个根 → **只报不杀**。

2026-12-12（E506）「保活变杀手」：node2 的 start_lane.sh 是**多槽版**
（`for s in 3 4 5; do run_slot $s & done`），三个后台 subshell 的 argv 与父进程
完全一样（都是 `bash start_lane.sh`）、cwd 也继承 → 旧判据按 cwd 数出「runner-4
里有 4 个」，判定重复并 `kill -9` 掉 3 个，被杀的正是**正在跑 run_one 的 subshell**：
run_one 收到 TERM → 杀掉自己的 python 子进程（E448）→ 下载/上传返回 rc=143 →
claim 被 cancel（source_download_failed）→ 每 5 分钟烧一次在飞的活。
实测 16:22/16:25 slot4、slot5 连续 download_rc_143，slot4 一小时「领 4 次、0 次成功」。
同时旧的「0 个就拉起」在 runner-3/runner-5 这类**不持有 master 的目录**上永远成立，
于是又起一份多槽 master → 同一批槽两份 worker 抢锁。

所以两个判据都改了：
  · **只数根进程**（ppid 不在 start_lane 集合里），subshell 不再算一份；
  · **不再 kill**：杀一个内含在飞 run_one 的 master，代价（丢在飞的分片 + 烧 claim）
    远大于留一份重复（重复那份抢不到租约，只会 idle）。重复只打印等人工收敛；
  · **master 清单来自 nodes.json 的 lane_masters**（目录 → 覆盖的槽），没写的
    节点退回「每个槽目录各一个 master」的旧行为。多槽 master 只会在自己的目录里
    被拉起一次，不会再对 runner-3/runner-5 各拉一份。

退出码（2026-12-31）：自愈成功（已补齐农场 / 已拉起 master）→ 0，不把单元标 failed；
只有没修好的阻塞（补齐失败 / 目录不存在 / 多 master 待收敛）才 2，读不到 nodes.json 为 1。
systemd oneshot 的非 0 = failed，wake_check 会据此叫醒代理——自愈不是故障，别叫醒。
"""
from __future__ import annotations

import json
import os
import re
import subprocess
import sys

PIPE = "/opt/embytg/pipeline"
NODES = os.path.join(PIPE, "config", "nodes.json")
SSH = ["ssh", "-i", "/root/.ssh/nodes_ed25519", "-p", "2202",
       "-o", "StrictHostKeyChecking=no", "-o", "ConnectTimeout=10"]
REMOTE = "root@127.0.0.1"

# 只认 `bash <...>/start_lane.sh`（argv 恰好两段）；`bash -c "...start_lane.sh..."`
# 这类包装器不算（2026-12-11 实测会被误判成重复）。


def sh(argv, timeout=120):
    try:
        return subprocess.run(argv, capture_output=True, text=True, timeout=timeout).stdout
    except Exception:                                          # noqa: BLE001
        return ""


def parse_survey(out):
    """把 survey 输出解析成 [(pid, ppid, cwd)]，只留根进程（subshell 归并到父）。

    返回 (roots, all_procs)。roots 里的 ppid 不在 start_lane 集合内——
    也就是「一个 master（含它派的 subshell）」只算一个。
    """
    procs = []
    for line in (out or "").splitlines():
        parts = line.split()
        if len(parts) >= 4 and parts[0] == "proc":
            try:
                procs.append((int(parts[1]), int(parts[2]), parts[3]))
            except ValueError:
                continue
    pids = {p[0] for p in procs}
    roots = [p for p in procs if p[1] not in pids]
    return roots, procs


def masters_of(node):
    """节点该有几个 master：优先 nodes.json 的 lane_masters，否则每槽一个目录。"""
    got = node.get("lane_masters")
    if isinstance(got, list) and got:
        out = []
        for m in got:
            d = (m or {}).get("dir")
            if not d:
                continue
            out.append({"dir": d, "slots": list(m.get("slots") or [])})
        if out:
            return out
    return [{"dir": "/opt/embytg-runner-%s" % s, "slots": [s]}
            for s in (node.get("lanes") or [])]


FARM_PROBE = "/opt/embytg-runner/bootstrap_slot.sh"


def survey(dirs, slots=()):
    """一次 ssh：master 进程 + 目录/在离线标记 + **每个槽的脚本农场体检**（E507）。"""
    farm = ""
    if slots:
        farm = r'''
for s in %s; do
  o=$(bash /opt/embytg-runner/bootstrap_slot.sh $s --check --no-venv 2>&1 | tail -1); rc=${PIPESTATUS[0]}
  echo "farm $s $rc $o"
done
''' % " ".join(str(s) for s in slots)
    script = r'''
for D in %s; do
  base="$D"
  [ -d "$base" ] || { echo "missing $base"; continue; }
  [ -f "$base/.lane_offline" ] && echo "offline $base"
  for p in $(ps -eo pid=,args= | awk '$2 ~ /bash$/ && $3 ~ /start_lane\.sh$/ {print $1}'); do
    c=$(readlink /proc/$p/cwd 2>/dev/null)
    [ "$c" = "$base" ] || continue
    echo "proc $p $(ps -o ppid= -p $p | tr -d ' ') $c"
  done
done
''' % " ".join('"%s"' % d for d in dirs)
    return sh(SSH + [REMOTE, script + farm], timeout=120)


def parse_farm(out):
    """把 `farm <slot> <rc> <msg>` 解析成 {slot: (rc, msg)}。取不到就是 {}（不假设健康）。"""
    got = {}
    for m in re.finditer(r"^farm (\d+) (\d+) ?(.*)$", out or "", re.M):
        got[int(m.group(1))] = (int(m.group(2)), m.group(3).strip())
    return got


def farm_plan(farm):
    """要自愈的槽：rc!=0 **或** 输出不是 CHECK ok。

    两个判据并联是故意的：rc 走的是 `cmd | tail` 这条管线，只认管尾状态会把
    「缺件」看成 0（2026-12-12 02:2x 现场：probe 报 0 但正文是 CHECK missing，
    保活因此一条都不补）。正文是组件的自述，rc 是外壳的状态，任一不健康都补。
    """
    return sorted(s for s, (rc, m) in (farm or {}).items()
                  if rc != 0 or "CHECK ok" not in (m or ""))


def heal_farm(slot, probe=FARM_PROBE):
    """幂等补齐一个槽的脚本农场，返回 (再体检 rc, 补齐输出尾两行)。"""
    script = ("cd /opt/embytg-runner && bash %s %d --no-venv 2>&1 | tail -2" % (probe, slot))
    out = sh(SSH + [REMOTE, script], timeout=240).strip()
    rc = sh(SSH + [REMOTE, "bash %s %d --check --no-venv >/dev/null 2>&1; echo $?" % (probe, slot)],
            timeout=120).strip()
    try:
        return int(rc or 1), out
    except ValueError:
        return 1, out


def start_master(d):
    """拉起一个 master（目录里必须有 start_lane.sh）。"""
    script = ('cd "%s" || exit 1; [ -f .lane_offline ] && exit 0; '
              'setsid bash start_lane.sh >> logs/slot.out 2>&1 < /dev/null & echo started' % d)
    return sh(SSH + [REMOTE, script], timeout=60)


def remote_node(node):
    """核对一个远程节点的 master，必要时拉起。返回要打印的行（正常时为空）。"""
    name = node.get("name")
    wants = masters_of(node)
    dirs = [m["dir"] for m in wants]
    slots = sorted({s for m in wants for s in (m.get("slots") or [])})
    out = survey(dirs, slots)
    roots, _all = parse_survey(out)
    missing = set(re.findall(r"^missing (\S+)$", out or "", re.M))
    offline = set(re.findall(r"^offline (\S+)$", out or "", re.M))
    lines = []
    # E507：脚本农场先于 master 判活 —— 农场不全时拉起 master 只会白领单（rc=2、0 字节）。
    farm = parse_farm(out)
    for slot in farm_plan(farm):
        rc, msg = heal_farm(slot)
        if rc == 0:
            lines.append("%s: slot%d 农场缺件 → 已补齐（%s）"
                         % (name, slot, (farm[slot][1] or "?")[:90]))
        else:
            lines.append("%s: slot%d 农场缺件且补齐失败 rc=%d → 阻塞：%s"
                         % (name, slot, rc, " ".join(msg.split())[:140]))
    for m in wants:
        d = m["dir"]
        if d in missing:
            lines.append("%s: %s 目录不存在" % (name, d))
            continue
        here = [r for r in roots if r[2] == d]
        if len(here) == 0:
            if d in offline:
                continue          # 计划内停机，不吵
            start_master(d)
            lines.append("%s: %s 拉起(原本 0 个根)" % (name, d))
        elif len(here) > 1:
            # E506：不杀。杀的可能是正跑 run_one 的 master/subshell，
            # 代价是丢在飞的分片 + claim 被 cancel；重复那份会撞租约后 idle。
            lines.append("%s: %s 有 %d 个 master（pid %s）→ 只报不杀，需收敛"
                         % (name, d, len(here), ",".join(str(r[0]) for r in here)))
    return lines


KEEPER_LOG = os.path.join(PIPE, "logs", "lane_keeper.log")

# 自愈成功 = 这不是故障（不该让 systemd 把单元标 failed、不该叫醒代理）。
# 只有不在这个清单里的输出（补齐失败/目录不存在/多 master 待收敛）才是阻塞。
SELFHEAL_MARKS = ("已补齐", "拉起(原本 0 个根)")


def is_blocker(line):
    """这条输出是「保活已自愈」还是「要人收敛」。

    2026-12-31 15:15 现场：node2 runner-4 的 master 死了，lane_keeper 正确拉起，
    却因 main() 把「做了事」当 rc=2 → systemd 单元 failed → wake_check 的
    failed_unit 闸把代理叫醒。保活自愈是它的本职，成功自愈必须 exit 0。
    """
    return not any(k in (line or "") for k in SELFHEAL_MARKS)


def note(lines):
    """把本轮有动作/有阻塞的行追加进 logs/lane_keeper.log（journal 之外留一份取证）。"""
    if not lines:
        return
    try:
        os.makedirs(os.path.dirname(KEEPER_LOG), exist_ok=True)
        with open(KEEPER_LOG, "a", encoding="utf-8") as f:
            ts = __import__("time").strftime("%F %T")
            for ln in lines:
                f.write("%s %s\n" % (ts, ln))
    except Exception:                                          # noqa: BLE001
        pass


def main():
    try:
        d = json.load(open(NODES, encoding="utf-8"))
    except Exception as e:                                     # noqa: BLE001
        print("读不到 nodes.json：%s" % e)
        return 1
    bad, seen = [], []
    for n in d.get("nodes", []):
        if n.get("local"):
            continue
        if not (n.get("lanes") or n.get("lane_masters")):
            continue
        for ln in remote_node(n):
            print(ln)
            seen.append(ln)
            if is_blocker(ln):
                bad.append(ln)
    note(seen)
    if bad:
        return 2
    return 0


if __name__ == "__main__":
    sys.exit(main())
