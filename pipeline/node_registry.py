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


def by_name(name, p=None):
    for n in nodes(p):
        if n["name"] == name:
            return n
    return None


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
