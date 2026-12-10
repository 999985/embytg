#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""node_registry.py —— 上片节点注册表读取器（E408）。

背景（2026-12-07）
------------------
「节点地址的唯一真源」是 pipeline/config/nodes.json（2026-12-07 E407 起），
但当时只有 acc_perm_all.sh 真正在读它；client_logscan / runner_parity /
ops_facts / tunnel_heal 仍写死 `awsnode`/2201。AWS 退役后后果立刻出现：

  · 每 15 分钟一条 P1 node_unreachable（aws 已退役，不是故障）；
  · 真正在跑的 node2-qwen（slot4）不在任何探针里，它的 pc_upload.py 停在
    12-06 旧版（缺 E406 跨机租约闸门）也没人发现；
  · runner_parity 只比 oracle/aws，node2 的代码漂移永远不可见。

本模块只做一件事：把 nodes.json 变成所有脚本共用的一份「活跃节点」视图。
退役节点（retired）永远不会出现在结果里 —— 退役就该停止探测，而不是继续
每分钟 ssh 一台已关机的机器。

设计约束：
  · 纯标准库，客户端节点也会考这份文件（client_probe 不 import 它，但
    client_logscan 会把它推到远端）；
  · 路径可用 EMBYTG_NODES_JSON 覆盖（测试/新机器）；
  · 文件缺失/坏掉时返回空列表，调用方各自决定回退（不允许「猜一个地址」）。
"""
import json
import os
import re
import time

HERE = os.path.dirname(os.path.abspath(__file__))
DEFAULT_PATH = os.path.join(HERE, "config", "nodes.json")


def path():
    return os.environ.get("EMBYTG_NODES_JSON") or DEFAULT_PATH


def load(p=None):
    """读注册表；坏文件返回 {"nodes": [], "retired": []}，不抛异常。"""
    try:
        with open(p or path(), encoding="utf-8") as fh:
            d = json.load(fh)
    except Exception:                                          # noqa: BLE001
        return {"nodes": [], "retired": []}
    if not isinstance(d, dict):
        return {"nodes": [], "retired": []}
    if not isinstance(d.get("nodes"), list):
        d["nodes"] = []
    if not isinstance(d.get("retired"), list):
        d["retired"] = []
    return d


def ssh_args(n):
    """节点 → ssh 参数列表（不含远程命令）。缺地址返回 []。"""
    host = str(n.get("ssh_host") or n.get("ip") or "").strip()
    if not host:
        return []
    out = ["ssh", "-o", "BatchMode=yes", "-o", "ConnectTimeout=10",
           "-o", "StrictHostKeyChecking=no"]
    port = n.get("ssh_port")
    if port:
        out += ["-p", str(int(port))]
    key = n.get("ssh_key")
    if key:
        out += ["-i", str(key)]
    out.append("%s@%s" % (n.get("ssh_user") or "root", host))
    return out


def scp_args(n):
    """节点 → scp 参数列表（不含源/目标）。ssh 端口在 scp 里是 -P。"""
    host = str(n.get("ssh_host") or n.get("ip") or "").strip()
    if not host:
        return []
    out = ["scp", "-q", "-o", "BatchMode=yes", "-o", "ConnectTimeout=10",
           "-o", "StrictHostKeyChecking=no"]
    port = n.get("ssh_port")
    if port:
        out += ["-P", str(int(port))]
    key = n.get("ssh_key")
    if key:
        out += ["-i", str(key)]
    out.append("%s@%s:" % (n.get("ssh_user") or "root", host))
    return out


def ssh_cmd(n):
    """ssh 参数列表 → 可直接 .split() 的字符串（沿用既有调用方）。"""
    return " ".join(ssh_args(n))


def nodes(p=None):
    """活跃节点（local + 远程），字段已归一化。退役节点永不返回。"""
    out = []
    for n in load(p).get("nodes") or []:
        if not isinstance(n, dict):
            continue
        name = str(n.get("name") or "").strip()
        if not name:
            continue
        local = bool(n.get("local"))
        item = {
            "name": name,
            "local": local,
            "lanes": sorted({int(x) for x in (n.get("lanes") or [])
                             if str(x).strip().lstrip("-").isdigit()}),
            "lanes_service": str(n.get("lanes_service") or
                                 ("systemd" if local else "")),
            "runner_root": str(n.get("runner_root") or "/opt/embytg-runner"),
            "tunnel_port": int(n["tunnel_port"]) if str(n.get("tunnel_port") or "").strip().isdigit() else None,
            "ssh": None,
            "scp": [],
            "ip": str(n.get("ip") or "").strip(),
            "note": str(n.get("note") or ""),
        }
        if not local:
            args = ssh_args(n)
            if not args:
                # 不是本机、又没有地址 = 配置残缺；宁可跳过也不猜。
                continue
            item["ssh"] = " ".join(args)
            item["scp"] = scp_args(n)
        out.append(item)
    return out


def local(p=None):
    for n in nodes(p):
        if n["local"]:
            return n
    return None


def retired(p=None):
    """退役节点清单（原样返回，含 client_dir / retired_at / reason）。"""
    return [x for x in (load(p).get("retired") or []) if isinstance(x, dict)]


def retired_client_dirs(p=None):
    """退役节点 → 客户端日志目录名集合。

    2026-12-08：AWS 退役后 `logs/clients/aws` 目录还在，ops_facts 每天照旧打印
    「aws 最后上报 12-07 01:34」—— 已退役节点被当成活节点读（§7.8.6 的同类事故）。
    目录名优先取注册表里的 `client_dir`（显式，不猜）；没写才回落到 name 第一段
    （`aws-us-east-1` → `aws`），回落只是兜底，新退役节点请显式写 client_dir。
    """
    out = set()
    for n in retired(p):
        d = str(n.get("client_dir") or "").strip()
        if not d:
            d = str(n.get("name") or "").strip().split("-")[0]
        if d:
            out.add(d)
    return out


def intermittent(p=None):
    """间歇节点（不进数据面、不走 ssh 探活，只把自己推回来的探针结果交上来）。

    2026-12-11：`pc` 只在 client_logscan / lane_ctl 里各写死一份 `_EXTRA_NODES`，
    而它的日志目录 `logs/clients/pc` 需要被 ops_facts 认成「活节点」—— 结果
    「哪些客户端目录算数」这件事散落在三个脚本里，`node2` 改名后就漏了个
    旧目录在 FACTS 里冒充节点。现在节点名/目录名只在这份注册表的
    `intermittent` 段写一次；地址仍由各脚本的 ssh 别名提供（那是机器地址，
    不是节点名单）。

    返回归一化字段：name / ssh_alias / client_dir / note。
    """
    out = []
    for n in load(p).get("intermittent") or []:
        if not isinstance(n, dict):
            continue
        name = str(n.get("name") or "").strip()
        if not name:
            continue
        out.append({
            "name": name,
            "ssh_alias": str(n.get("ssh_alias") or name).strip(),
            "client_dir": str(n.get("client_dir") or name).strip(),
            "note": str(n.get("note") or ""),
        })
    return out


def client_dirs(p=None):
    """活跃客户端日志目录名集合 = 数据面节点名 + 间歇节点目录名。

    `logs/clients/<dir>` 里只有落在这个集合里的目录才算活节点；不在
    nodes/intermittent 里、也不在 retired 里的，是改名前/试装留下的历史目录
    （2026-12-11 的 `node2` vs `node2-qwen`），不许当节点探活。
    """
    out = {n["name"] for n in nodes(p)}
    for i in intermittent(p):
        out.add(i["client_dir"])
    return out


def by_name(name, p=None):
    for n in nodes(p):
        if n["name"] == name:
            return n
    return None


# ── 槽位归属（E433）────────────────────────────────────────────────────
# runner.env 里的 `TG_NODE_SLOTS` 只是这份注册表的**投影**，不是真源。
# 2026-12-09 02:07 现场：有人把「本机跑 1/2/3/5」按字面写成 `TG_NODE_SLOTS=3 4 5 6`
# （该变量的语义是「远程节点持有的槽」），02:16 本机 lane 3/5 被 ensure_lanes 当
# 远程号 stop，02:20 session_guard 更把 3/5 的 session 从 runner.env 里**摘掉**，
# 1.5 小时里产能只剩一半，而注册表（本文件）从头到尾没变过：oracle 1/2/3/5、
# node2 4。同一个变量被四种代码各读一遍，只有注册表是唯一的账。
def remote_slots(p=None):
    """远程节点持有的槽 = 注册表里 local!=true 的节点的 lanes 并集。

    文件缺失/坏掉时返回空集，调用方必须自己决定回退（不许猜一个槽）。
    """
    out = set()
    for n in load(p).get("nodes") or []:
        if isinstance(n, dict) and not n.get("local"):
            for s in n.get("lanes") or []:
                try:
                    out.add(int(s))
                except (TypeError, ValueError):
                    pass
    return out


def local_slots(p=None):
    """本机（local=true）应该持有的槽。"""
    out = set()
    for n in load(p).get("nodes") or []:
        if isinstance(n, dict) and n.get("local"):
            for s in n.get("lanes") or []:
                try:
                    out.add(int(s))
                except (TypeError, ValueError):
                    pass
    return out


def parse_node_slots(txt):
    """从 runner.env 文本解析 TG_NODE_SLOTS → set(int)。缺失=空集。"""
    m = re.search(r"^TG_NODE_SLOTS=(.*)$", txt, re.M)
    if not m:
        return set()
    return {int(x) for x in re.findall(r"\d+", m.group(1))}


def sync_env_slots(env_path, apply=True, p=None):
    """把 runner.env 的 TG_NODE_SLOTS 校正为注册表推导值。

    返回 (old, want, changed)。注册表为空（文件缺失）时 changed=False 且不动文件 ——
    「观测不到」不能写成「正常」，更不能把配置改成空。
    """
    want = remote_slots(p)
    if not want:
        return (set(), set(), False)
    try:
        with open(env_path, encoding="utf-8", errors="replace") as fh:
            txt = fh.read()
    except OSError:
        return (set(), want, False)
    old = parse_node_slots(txt)
    if old == want:
        return (old, want, False)
    if not apply:
        return (old, want, True)
    lines = []
    for ln in txt.splitlines():
        if ln.startswith("TG_NODE_SLOTS="):
            lines.append('TG_NODE_SLOTS="%s"' % " ".join(str(x) for x in sorted(want)))
        else:
            lines.append(ln)
    tmp = env_path + ".tmp"
    with open(tmp, "w", encoding="utf-8") as fh:
        fh.write("\n".join(lines) + "\n")
    os.chmod(tmp, 0o600)
    try:
        import shutil
        shutil.copy2(env_path, env_path + ".bak.slotsync_%s" % time.strftime("%Y%m%d_%H%M%S"))
    except OSError:
        pass
    os.replace(tmp, env_path)
    return (old, want, True)


if __name__ == "__main__":
    import sys
    d = load()
    print("registry:", path())
    for n in nodes():
        print("  %-12s local=%-5s lanes=%-12s tunnel=%-5s %s"
              % (n["name"], n["local"], n["lanes"], n["tunnel_port"],
                 "本机" if n["local"] else n["ssh"]))
    print("  retired:", ", ".join(str(x.get("name")) for x in d.get("retired") or []))
    sys.exit(0)
