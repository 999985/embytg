#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""lane_ctl.py —— 上传 lane 起停的唯一入口：systemd 状态与「计划内停机」标记一起动。

为什么要有它（2026-12-04 20:40 告警）：
  slot5 的 session 被 AuthKeyDuplicated 吊销后，只执行了
  `systemctl stop embytg-lane@5`，没写 `.lane_offline`。半小时后
  client_logscan 把停机前那 3 次失败照旧判成「领 3 次、0 次成功」，
  同一件事又喊了一遍 —— 并且会每 6 小时继续喊。

  约定成两条腿的东西（systemd 停了 / 探针知道这是计划内停机）必须一起做，
  所以收成一个入口；以后停 lane 只走这里，别再手敲 systemctl。

用法：
  python3 lane_ctl.py stop  --node node2-qwen --slot 4 --reason "session 被吊销，待人工重登" --disable
  python3 lane_ctl.py start --node node2-qwen --slot 4
  python3 lane_ctl.py status --node node2-qwen --slot 4
"""
import argparse
import json
import shlex
import subprocess
import sys
import time

def _node_prefixes():
    """节点 → ssh 前缀（None = 本机）。唯一真源是 config/nodes.json。

    2026-12-11：原来写死 oracle/aws/pc —— AWS 12-07 已退役还留在表里
    （`--node aws` 会 ssh 一台死机），加节点/改名也要改代码。现在数据面节点
    取 node_registry.nodes()，间歇节点取 intermittent 段 + 别名表。
    """
    out = {}
    try:
        import node_registry as NR
        for n in NR.nodes():
            out[n["name"]] = n["ssh"]
        for i in NR.intermittent():
            alias = i.get("ssh_alias") or i["name"]
            out.setdefault(i["name"],
                           "ssh -o BatchMode=yes -o ConnectTimeout=6 %s" % alias)
    except Exception:                                          # noqa: BLE001
        out = {"oracle": None}
    return out


NODES = _node_prefixes()
BASE = "/opt/embytg-runner"


def unit_candidates(slot):
    if slot == 1:
        return ["embytg-runner.service"]
    return ["embytg-lane@%d.service" % slot,
            "embytg-runner@%d.service" % slot,
            "embytg-runner%d.service" % slot]


def marker_name(slot, pair_dir_exists):
    """独占目录（runner-N）用 .lane_offline；共用 BASE 用 .lane_offline.<slot>。"""
    return ".lane_offline" if pair_dir_exists else ".lane_offline.%d" % slot


def marker_path(slot, pair_dir_exists):
    d = "%s-%d" % (BASE, slot) if pair_dir_exists else BASE
    return "%s/%s" % (d, marker_name(slot, pair_dir_exists))


def _probe_shell(slot):
    """在目标机器上判断目录形态并给出 marker 路径（lane 目录可能未建）。"""
    return ('if [ -d %s-%d ]; then echo %s-%d/.lane_offline; '
            'else echo %s/.lane_offline.%d; fi'
            % (BASE, slot, BASE, slot, BASE, slot))


def _resolve_shell(slot):
    cands = " ".join(shlex.quote(u) for u in unit_candidates(slot))
    return ('for u in %s; do '
            'if systemctl show "$u" -p LoadState 2>/dev/null | grep -q "^LoadState=loaded"; '
            'then echo "$u"; break; fi; done' % cands)


def start_cmd(unit):
    """start 的 shell 命令：先把 enable 补回来（stop --disable 会摘掉自启）。

    停机只走 lane_ctl，起机也只走它 —— 否则「重登完 systemctl start」
    会把一个 disabled 的 unit 起起来，下次重启又悄悄没了。
    """
    q = shlex.quote(unit)
    # 2026-12-11（E483）：**撞过 StartLimitBurst 的 unit 必须先 reset-failed。**
    # mount 12-10 连崩 83 次后加了 StartLimitBurst=5，处于 start-limit-hit 的 unit
    # 会被 systemd 直接拒绝 start/restart（"start request repeated too quickly"），
    # 恢复路径只发 start 就会「日志说重启了、lane 实际没起」，停到 10 分钟窗口过去。
    # 只在真的 failed（start-limit-hit / 上一次失败）时才 reset —— NRestarts 是
    # daily_ops 判「自己把自己重启死」的唯一依据，活着的 unit 不能清计数器。
    return ("if [ \"$(systemctl is-failed %s)\" = failed ]; "
            "then systemctl reset-failed %s >/dev/null 2>&1 || true; fi; "
            "systemctl enable %s >/dev/null 2>&1 || true; systemctl start %s"
            % (q, q, q, q))


def stop_cmd(unit, disable):
    """stop（可选 disable）的 shell 命令。独立出来是为了能测 —— 第一版把
    `systemctl stop` 和 `systemctl disable` 拼成一句，丢了 unit 名，
    真跑时报 "Too few arguments."。"""
    q = shlex.quote(unit)
    cmd = "systemctl stop %s" % q
    if disable:
        cmd += " && systemctl disable %s" % q
    return cmd


def run(node, cmd, timeout=90):
    prefix = NODES[node]
    # 远程：ssh 会把参数用空格拼成一条命令交给远端 shell，所以 cmd 作为**单个**
    # 参数传过去，内部的引号原样保留。本机：显式 bash -c。
    argv = (shlex.split(prefix) + [cmd]) if prefix else ["bash", "-c", cmd]
    r = subprocess.run(argv, capture_output=True, text=True, timeout=timeout)
    return r.returncode, (r.stdout or "").strip(), (r.stderr or "").strip()


def resolve_unit(node, slot):
    rc, out, err = run(node, _resolve_shell(slot))
    if rc != 0 or not out:
        raise SystemExit("找不到 slot%d 对应的 systemd unit（%s）：%s"
                         % (slot, node, err or out or "rc=%d" % rc))
    return out.splitlines()[-1].strip()


def marker_path_remote(node, slot):
    rc, out, err = run(node, _probe_shell(slot))
    if rc != 0 or not out:
        raise SystemExit("取 marker 路径失败（%s slot%d）：%s" % (node, slot, err or out))
    return out.splitlines()[-1].strip()


def _slot_uid(slot):
    """这个槽**现在**绑的号 id（台账是唯一真源）。取不到就 0 —— 不猜。"""
    try:
        import accounts
        return int(accounts.load()["accounts"].get(str(slot), {}).get("user_id") or 0)
    except Exception:                                                # noqa: BLE001
        return 0


def write_marker(node, slot, reason):
    path = marker_path_remote(node, slot)
    # E603：标记必须带 uid。槽是锁槽、号是流动的（slot2-6 换过号），
    # 只按 slot 记状态会让「上个号被冻结」的标记跟着新号一直活下去。
    payload = "%s (lane_ctl %s, node=%s, slot=%d, uid=%d)" % (
        reason or "planned offline", time.strftime("%F %T"), node, slot, _slot_uid(slot))
    rc, out, err = run(node, "printf '%%s\\n' %s > %s && cat %s"
                       % (shlex.quote(payload), shlex.quote(path), shlex.quote(path)))
    if rc != 0:
        raise SystemExit("写停机标记失败：%s" % (err or out))
    return path


def clear_marker(node, slot):
    path = marker_path_remote(node, slot)
    run(node, "rm -f %s" % shlex.quote(path))
    # 兼容旧位置（两种形态都清，避免陈旧标记把重启后的 lane 藏起来）
    run(node, "rm -f %s-%d/.lane_offline %s/.lane_offline.%d %s/.lane_offline"
        % (BASE, slot, BASE, slot, BASE if slot == 1 else "%s-%d" % (BASE, slot)))
    return path


def cmd_stop(a):
    unit = resolve_unit(a.node, a.slot)
    rc, out, err = run(a.node, stop_cmd(unit, a.disable), timeout=120)
    if rc != 0:
        raise SystemExit("systemctl stop %s 失败：%s" % (unit, err or out))
    path = write_marker(a.node, a.slot, a.reason)
    rc2, act, _ = run(a.node, "systemctl is-active %s || true" % shlex.quote(unit))
    print(json.dumps({"ok": act.strip() != "active", "node": a.node, "slot": a.slot,
                      "unit": unit, "active": act.strip(), "marker": path,
                      "reason": a.reason}, ensure_ascii=False))


def cmd_start(a):
    unit = resolve_unit(a.node, a.slot)
    path = clear_marker(a.node, a.slot)
    rc, out, err = run(a.node, start_cmd(unit), timeout=120)
    time.sleep(2)
    _, act, _ = run(a.node, "systemctl is-active %s || true" % shlex.quote(unit))
    print(json.dumps({"ok": act.strip() in ("active", "activating"), "node": a.node,
                      "slot": a.slot, "unit": unit, "active": act.strip(),
                      "marker_cleared": path, "err": (err or "")[:200]}, ensure_ascii=False))
    return 0 if act.strip() in ("active", "activating") else 1


def cmd_status(a):
    unit = resolve_unit(a.node, a.slot)
    _, act, _ = run(a.node, "systemctl is-active %s || true" % shlex.quote(unit))
    _, en, _ = run(a.node, "systemctl is-enabled %s || true" % shlex.quote(unit))
    path = marker_path_remote(a.node, a.slot)
    _, have, _ = run(a.node, "test -f %s && cat %s || true"
                     % (shlex.quote(path), shlex.quote(path)))
    print(json.dumps({"node": a.node, "slot": a.slot, "unit": unit,
                      "active": act.strip(), "enabled": en.strip(),
                      "marker": path, "marker_text": have.strip()[:200]},
                     ensure_ascii=False))


def main():
    ap = argparse.ArgumentParser(description="上传 lane 起停（systemd + 停机标记）")
    ap.add_argument("action", choices=["stop", "start", "status"])
    ap.add_argument("--node", default="oracle", choices=sorted(NODES))
    ap.add_argument("--slot", type=int, required=True)
    ap.add_argument("--reason", default="", help="停机原因（写进 .lane_offline）")
    ap.add_argument("--disable", action="store_true", help="同时 disable，重启后不自起")
    a = ap.parse_args()
    if a.action == "stop":
        cmd_stop(a)
        return 0
    if a.action == "start":
        return cmd_start(a)
    cmd_status(a)
    return 0


if __name__ == "__main__":
    sys.exit(main())
