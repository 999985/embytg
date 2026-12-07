#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""ops_facts.py —— 定时任务专用的「事实清单」。**脚本生成，模型只许引用，不许改写。**

为什么需要（2026-12-03 用户反馈「定时任务很多幻觉」）：
  定时任务在全新会话里跑，没有上下文，模型会自己"估"数字：
  写出「今日 681.6/300 GB（2.3×）」「产量全来自韩国 runner」这种不存在的结论。
  根治办法不是让模型更小心，而是**把事实先用代码算好**，模型只做解释和决策。

输出是纯文本，cron 的 script 字段会把 stdout 注入 prompt。
每一行都可追溯到一条命令或一张表。
"""
import json
import os
import re
import sqlite3
import subprocess
import sys
import time

PIPE = "/opt/embytg/pipeline"
# E409：本脚本由 ~/.hermes/scripts/ops_facts.py 用 runpy.run_path 执行，
# run_path 不会把脚本目录放进 sys.path，`import node_registry` 直接
# ModuleNotFoundError，FACTS 从「本机 lane」段起全部缺失（2026-12-07 15:30）。
if PIPE not in sys.path:
    sys.path.insert(0, PIPE)
RUNNER = "/opt/embytg-runner"
TGDB = os.path.join(PIPE, "tg.db")
TODAY = time.strftime("%F")


def sh(cmd, timeout=15):
    try:
        return subprocess.run(cmd, shell=True, capture_output=True, text=True,
                              timeout=timeout).stdout.strip()
    except Exception:                                          # noqa: BLE001
        return ""


MISS = []


def node_last_seen(node_dir):
    """节点最后落盘时间：取「文件 mtime」与「目录 mtime」的最大值。

    为什么不能只看文件：客户端用 rsync -a 推送，文件 mtime 保留的是**源端生成时间**，
    目录 mtime 才是推送到达时间。只看文件会把「15:50 还在推」误报成「11:10 就断了」，
    上次连「AWS 失联」的假象就是从这来的（2026-12-04）。
    """
    newest = 0
    for root, _dirs, files in os.walk(node_dir):
        try:
            newest = max(newest, os.path.getmtime(root))
        except OSError:
            pass
        for f in files:
            try:
                newest = max(newest, os.path.getmtime(os.path.join(root, f)))
            except OSError:
                pass          # 断链/已删文件：跳过，不因一条坏链丢掉整节点的时间
    return newest


def miss(msg):
    """显式记「未取到」——留白会让模型自己猜，必须写成它看得见的缺失。"""
    MISS.append(msg)
    print("  " + msg)


def sec(t):
    print("\n[%s]" % t)


def main():
    print("=== FACTS %s（脚本生成，只可引用，不可改写/估算）===" % time.strftime("%F %T"))

    sec("磁盘")
    try:
        st = os.statvfs("/")
        print("  / 可用 %.1f GB / 总 %.1f GB" % (
            st.f_bavail * st.f_frsize / 1e9, st.f_blocks * st.f_frsize / 1e9))
    except Exception as e:                                     # noqa: BLE001
        print("  读取失败: %s" % e)

    sec("完整性契约")
    p = os.path.join(PIPE, "logs", "integrity_contract.json")
    try:
        d = json.load(open(p, encoding="utf-8"))
        age = (time.time() - os.path.getmtime(p)) / 60
        bad = [k for k, v in (d.get("verdict") or {}).items() if v is False]
        c5 = (d.get("C5") or {})
        c1 = (d.get("C1") or {})
        print("  pass=%s  更新于 %.0f 分钟前  失败项=%s"
              % (d.get("pass"), age, ",".join(bad) or "无"))
        print("  C1 三方: teldrive %s / 台账 %s / Emby %s（缺Emby %s，仅Emby %s）"
              % (c1.get("teldrive"), c1.get("ledger"), c1.get("emby"),
                 c1.get("n_missing_emby"), c1.get("n_only_emby")))
        print("  C5 读回覆盖 %.1f%%，未解释失败 %s" % (c5.get("coverage", 0), c5.get("unaccounted", "?")))
    except Exception as e:                                     # noqa: BLE001
        print("  没有结果文件或解析失败: %s" % str(e)[:60])

    sec("今日落盘（.landings，按 worker）")
    lp = os.path.join(PIPE, ".landings", "%s.jsonl" % TODAY)
    if os.path.exists(lp):
        import collections
        cnt, gb, last = collections.Counter(), collections.defaultdict(float), 0
        for line in open(lp, encoding="utf-8"):
            try:
                r = json.loads(line)
            except Exception:                                  # noqa: BLE001
                continue
            w = r.get("worker") or "?"
            cnt[w] += 1
            gb[w] += (r.get("size") or 0) / 1e9
            last = max(last, r.get("ts") or 0)
        tot = sum(cnt.values())
        print("  合计 %d 条 / %.1f GB；最后一条 %s" % (
            tot, sum(gb.values()),
            time.strftime("%H:%M", time.localtime(last)) if last else "无"))
        for w in sorted(cnt):
            print("    %-8s %3d 条 %6.1f GB" % (w, cnt[w], gb[w]))
        n3h = sum(1 for line in open(lp, encoding="utf-8")
                  if (json.loads(line).get("ts") or 0) > time.time() - 10800) \
            if tot else 0
        print("  近 3 小时: %d 条" % n3h)
    else:
        print("  今日没有落盘记录")

    sec("队列深度")
    for lane, f in (("new", ".gha_queue_new.json"), ("fill", ".gha_queue_fill.json"),
                    ("upgrade", ".gha_queue_upgrade.json")):
        p2 = os.path.join(PIPE, f)
        try:
            q = json.load(open(p2, encoding="utf-8"))
            print("  %-8s %d 条" % (lane, len(q) if isinstance(q, list) else len(q.get("items", []))))
        except Exception:                                      # noqa: BLE001
            print("  %-8s 读不到" % lane)

    sec("租约（cred_leases）")
    try:
        con = sqlite3.connect("file:%s?mode=ro" % TGDB, uri=True, timeout=10)
        now = time.time()
        for k, slot, owner, exp, note in con.execute(
                "select key, slot, owner, expires, note from cred_leases order by key"):
            print("  %-10s slot%-3s %-22s 剩 %5.0fs  %s" % (
                k, slot, (owner or "")[:22], max(0, exp - now), note or ""))
        con.close()
    except Exception as e:                                     # noqa: BLE001
        print("  读取失败: %s" % str(e)[:60])

    # E408：lane 名单来自 config/nodes.json（唯一真源）。旧代码写死 1/2/3/5/6
    # 与固定 `ssh` 到 AWS 别名：AWS 退役后 FACTS 每天都是「AWS 未取到」，而真正在跑的
    # node2-qwen(slot4) 从不出现在清单里。
    import node_registry as NR
    _nodes = NR.nodes()
    sec("本机 lane")
    _local = next((n for n in _nodes if n["local"]), None)
    for slot in (_local or {}).get("lanes") or []:
        unit = "embytg-runner.service" if slot == 1 else "embytg-runner@%d.service" % slot
        print("  %-26s %s" % (unit, sh("systemctl is-active %s" % unit) or "unknown"))

    sec("远程 lane")
    if not any(not n["local"] for n in _nodes):
        print("  无（注册表里没有远程节点）")
    for n in _nodes:
        if n["local"]:
            continue
        lanes = n["lanes"]
        if str(n.get("lanes_service") or "") == "systemd":
            cmd = "; ".join("printf \"slot%d %%s\\n\" $(systemctl is-active embytg-lane@%d)"
                            % (x, x) for x in lanes)
            out = sh("%s '%s'" % (n["ssh"], cmd), 20)
        else:
            lane_dir = "%s-%d" % (n["runner_root"], lanes[0]) if lanes else n["runner_root"]
            out = sh("%s 'pgrep -c -f start_lane.sh | sed \"s/^/start_lane procs=/\"; "
                     "tail -1 %s/logs/runner.log 2>/dev/null | cut -c1-110'"
                     % (n["ssh"], lane_dir), 20)
        if out:
            print("  [%s] %s" % (n["name"], out.replace("\n", "\n  ")))
        else:
            miss("%s 未取到（ssh 连不上或超时）" % n["name"])

    sec("告警（近 24h）")
    ap = os.path.join(PIPE, "logs", "alerts.jsonl")
    if os.path.exists(ap):
        import collections
        c = collections.Counter()
        now = time.time()
        for line in open(ap, encoding="utf-8").readlines()[-3000:]:
            try:
                r = json.loads(line)
            except Exception:                                  # noqa: BLE001
                continue
            try:
                t = time.mktime(time.strptime(r.get("ts", ""), "%Y-%m-%d %H:%M:%S"))
            except Exception:                                  # noqa: BLE001
                continue
            if now - t <= 86400:
                c[r.get("level")] += 1
        print("  近 24h: " + (" / ".join("%s %d" % (k, v) for k, v in sorted(c.items())) or "无"))
    else:
        print("  没有 alerts.jsonl")

    sec("客户端上报")
    base = "/opt/embytg/logs/clients"   # 注意：仓库根 logs/，不是 pipeline/logs/
    _nodes = sorted(os.listdir(base)) if os.path.isdir(base) else []
    if not _nodes:
        miss("未取到（目录不存在或无节点：%s）" % base)
    for node in _nodes:
        newest = node_last_seen(os.path.join(base, node))
        if newest:
            print("  %-6s 最后上报 %s" % (node, time.strftime("%m-%d %H:%M",
                                                             time.localtime(newest))))
        else:
            # 空目录也要说出来：留白会让模型自己猜「大概没上报吧」。
            miss("%-6s 未取到（该节点没有任何上报文件）" % node)

    # 自检：有缺失就明说几项，模型只能照抄「未取到」，没得编。
    print("\n[自检] 未取到 %d 项%s" % (len(MISS), ("：" + "；".join(MISS)) if MISS else ""))
    print("\n=== FACTS END ===")

    # 自检：本段之外出现的任何数字，都必须能在这里找到来源。
    return 0


if __name__ == "__main__":
    sys.exit(main())
