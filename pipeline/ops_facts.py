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

# 2026-12-12 E524：与 client_logscan.SHIP_STALE_S 同源同口径，默认 3×上报周期
# （30min → 90min）。原来的 6h 太宽：03:00 断链、3.5h 真空，FACTS 还在说
# 「最后上报 03:00」而不给判据，读的人得自己算才知道回传停了。
SHIP_PERIOD_S = int(os.environ.get("EMBYTG_SHIP_PERIOD_S", "1800"))
SHIP_STALE_S = int(os.environ.get("EMBYTG_SHIP_STALE_S",
                                  str(SHIP_PERIOD_S * 3)))


def classify_landings(rows, event_rels, day0):
    """把 resource_state 当日 `landed_at` 的行分成三类（A24 口径）。

    rows: [(rel, landed_at, scraped_at), ...]；event_rels: `.landings` 里真实
    上传事件的 rel 集合；day0: 当日 00:00 epoch。

    返回 (event, new_no_event, rereg)：
      - event       有上传事件（runner/gha_finish 真落盘）
      - new_no_event 无事件但 scraped_at 也在当日 —— 转发/远程/PC 新件
      - rereg       两者都不是 —— 旧件被改名/relabel 重登记，landed_at 被刷成 now

    为什么必须分：2026-12-09 实测 2725 行里 2215 行是重登记，直接 count(*)
    会把产能报成 5 倍（真新增 510）。改名链路走「删行+register」，没有事件可查，
    所以用 scraped_at 当第二判据：新件的 NFO 一定在落地当天写，旧件不会。
    """
    ev = new = 0
    for rel, _la, sc in rows:
        if rel in event_rels:
            ev += 1
        elif (sc or 0) >= day0:
            new += 1
    return ev, new, len(rows) - ev - new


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


def split_client_dirs(names, retired_dirs):
    """客户端日志目录 → (活跃, 已退役)。退役判定只认 nodes.json 的 retired。

    2026-12-08：AWS 12-07 退役，`logs/clients/aws` 目录还在，旧代码把它当活节点
    每天打印「最后上报 12-07 01:34」。退役节点不该再出现在「谁在上报」的清单里，
    但也不能静默丢弃 —— 已退役的单独一行说明，免得读的人以为目录被误删。
    """
    rd = {str(x) for x in (retired_dirs or ())}
    live = [n for n in names if n not in rd]
    dead = [n for n in names if n in rd]
    return live, dead


def classify_client_dirs(names, live_names, retired_dirs):
    """客户端日志目录 → (活跃, 已退役, 历史遗留)。判据只有 nodes.json。

    2026-12-11：`logs/clients/node2` 是节点改名（node2 → node2-qwen）前的旧目录，
    既不在 `nodes` 也不在 `retired`。旧代码只排除 retired，于是每轮 FACTS 都把它
    当活节点打印「node2 最后上报 12-10 16:51｜心跳 06:17（日志回传停了）」——
    心跳还是靠前缀匹配从 node2-qwen **借**来的，读的人会以为有第二个节点半死，
    而实际只有一个节点。与 E408 同一口径：**是不是 nodes.json 里的节点**才是判据，
    目录存在与否不是。历史目录单列一行说明（不静默丢，也不当节点探活）。
    """
    ln = {str(x) for x in (live_names or ())}
    rd = {str(x) for x in (retired_dirs or ())}
    live = [n for n in names if n in ln]
    dead = [n for n in names if n in rd]
    orphan = [n for n in names if n not in ln and n not in rd]
    return live, dead, orphan


def hb_match(hb, name):
    """心跳按节点名**精确**取。

    旧写法 `k.startswith(name) or name.startswith(k.split("-")[0])` 会让
    `node2` 命中 `node2-qwen` 的心跳 —— 2026-12-11 那条「node2 最后上报
    12-10 16:51｜心跳 06:17（日志回传停了）」就是这么烘出来的：一个已经改名的
    旧目录借了现节点的脉搏，看上去像「有第二个节点半死」。
    client_health.json 的键本来就是 client_logscan 按注册表节点名写的，
    精确匹配就够；匹配不上宁可不报心跳（缺数据好过借错数据）。
    """
    if not hb:
        return None
    if name in hb:
        return float(hb[name])
    return None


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

    # 2026-12-12（E534）：**同 tmdb 只许一个库目录**的巡检判据。
    # 入口已在 gha_finish/tgpipe 挡住（lib_policy），这里给「已经分裂了几组」一个
    # 30 分钟可见的数（原来只有 daily_ops 5.99 一天一次），避免再靠事后全库找人捞。
    sec("库目录唯一（同 tmdb 一个 lib）")
    try:
        import sqlite3
        con = sqlite3.connect("file:%s?mode=ro" % os.path.join(PIPE, "tg.db"),
                              uri=True, timeout=10)
        try:
            split = con.execute(
                "select tmdb, count(distinct lib) from resource_state "
                "where kind='episode' and tmdb is not null and lib is not null "
                "group by tmdb having count(distinct lib) > 1").fetchall()
        finally:
            con.close()
        print("  同 tmdb 多 lib: %d 组%s → lib_policy 入口已挡，存量分裂走 merge_dup_series"
              % (len(split), ("：" + ",".join(str(t[0]) for t in split[:5])) if split else ""))
    except Exception as e:                                     # noqa: BLE001
        print("  查不出来: %s" % str(e)[:60])

    sec("今日落盘（.landings，只含 gha_finish 的落盘）")
    lp = os.path.join(PIPE, ".landings", "%s.jsonl" % TODAY)
    if os.path.exists(lp):
        import collections
        cnt, gb, last = collections.Counter(), collections.defaultdict(float), 0
        n3h, t3 = 0, time.time() - 10800
        for line in open(lp, encoding="utf-8"):
            try:
                r = json.loads(line)
            except Exception:                                  # noqa: BLE001
                continue
            w = r.get("worker") or "?"
            cnt[w] += 1
            gb[w] += (r.get("size") or 0) / 1e9
            ts = r.get("ts") or 0
            last = max(last, ts)
            if ts > t3:
                n3h += 1
        tot = sum(cnt.values())
        print("  合计 %d 条 / %.1f GB；最后一条 %s" % (
            tot, sum(gb.values()),
            time.strftime("%H:%M", time.localtime(last)) if last else "无"))
        for w in sorted(cnt):
            print("    %-8s %3d 条 %6.1f GB" % (w, cnt[w], gb[w]))
        print("  近 3 小时: %d 条" % n3h)
    else:
        print("  今日没有落盘记录")
    # 2026-12-08：上面那个数**只是本机 runner 经 gha_finish 落的那部分**。
    # tgpipe 频道转发（零出口）、PC 与 node2-qwen 的上传都不写 .landings，
    # 实测今天 117 条 vs 全库 236 集 —— 只报一个数会把产能看少一半。
    #
    # 2026-12-09（A24 口径）：resource_state.landed_at 会被**改名/relabel 重登记**
    # 刷成 now（今日实测 2725 行里 2215 行是旧件重登记，真新增只有 510）。
    # 直接 count(*) 会把产能报成 5 倍。判据：有 .landings 事件 = 真上传；
    # 无事件但 scraped_at 也在当日 = 转发/远程/PC 新件；两者都不是 = 重登记，不计。
    try:
        _d0 = int(time.mktime(time.strptime(TODAY, "%Y-%m-%d")))
        _c = sqlite3.connect("file:%s?mode=ro" % TGDB, uri=True, timeout=10)
        _rows = _c.execute(
            "select rel, landed_at, scraped_at from resource_state "
            "where landed_at>=? and landed_at<?", (_d0, _d0 + 86400)).fetchall()
        _c.close()
        _ev = set()
        if os.path.exists(lp):
            for line in open(lp, encoding="utf-8"):
                try:
                    _ev.add(json.loads(line).get("rel"))
                except Exception:                              # noqa: BLE001
                    continue
        _ev_n, _new_n, _re_n = classify_landings(_rows, _ev, _d0)
        _t3 = time.time() - 10800
        _n3 = sum(1 for rel, la, sc in _rows
                  if la >= _t3 and (rel in _ev or (sc or 0) >= _d0))
        print("  真新增 %d 集（全来源：上传事件 %d + 无事件新件 %d；旧件重登记 %d 不计）"
              " / 近 3 小时 %d 集"
              % (_ev_n + _new_n, _ev_n, _new_n, _re_n, _n3))
    except Exception as e:                                     # noqa: BLE001
        miss("全来源落盘未取到（resource_state 读失败：%s）" % str(e)[:60])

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
            # 2026-12-13（E552）：远程节点的 runner.log 时间戳是**节点本地时区**。
            # node2-qwen 的容器是 UTC，本机是 CST(+8)：同一行 `2026-12-12 20:28:04`
            # 在本机读起来像「8 小时前」，实际只差几秒 —— 本轮据此差点判出
            # 「node2 日志 8 小时不写」，一查 fd/inode/`date` 才发现是纯时区错觉。
            # 判据改正：末尾那行只作人读上下文，另给两个**无时区歧义**的量 ——
            # 节点时区标签 + 日志新鲜度（秒，节点自己算，跨机时钟无关）。
            out = sh("%s 'printf \"[TZ=%%s] \" \"$(date +%%Z)\"; "
                     "pgrep -c -f start_lane.sh | sed \"s/^/start_lane procs=/\"; "
                     "f=%s/logs/runner.log; "
                     "echo \"log_age=$(( $(date +%%s) - $(stat -c %%Y \"$f\" 2>/dev/null || date +%%s) ))s\"; "
                     "tail -1 \"$f\" 2>/dev/null | cut -c1-110'"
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
    _dirs = sorted(os.listdir(base)) if os.path.isdir(base) else []
    if not _dirs:
        miss("未取到（目录不存在或无节点：%s）" % base)
    # 2026-12-08：退役节点的目录还在（AWS 12-07 退役，logs/clients/aws 没删），
    # 旧代码照旧打印「aws 最后上报 12-07 01:34」—— 一个已退役节点被当成活节点读，
    # 与 E408 同一类事故（退役了还在被监控）。判定只认 config/nodes.json 的 retired。
    # 2026-12-11：再补一类 —— 改名前留下的旧目录（node2 vs node2-qwen）也不许当活节点。
    _live_names = NR.client_dirs()   # 数据面节点 + 间歇节点（nodes.json 唯一真源）
    _live, _dead, _orphan = classify_client_dirs(
        _dirs, _live_names, NR.retired_client_dirs())
    # 心跳真源：client_logscan 每 30 分钟写 pipeline/logs/client_health.json。
    # 2026-12-10：node2 的日志回传停在 12-09 12:01（ship 通道断了），FACTS 只报
    # 「最后上报 12-09 12:01」→ 读的人以为节点失联 28h，而 lane 一直在跑。
    # 判活要两行都给：日志回传（诊断可见性）不等于节点活着（心跳）。
    _hb = {}
    try:
        with open(os.path.join(PIPE, "logs", "client_health.json"),
                  encoding="utf-8") as _f:
            for _k, _v in (json.load(_f).get("nodes") or {}).items():
                if _v.get("ts"):
                    _hb[str(_k)] = float(_v["ts"])
    except Exception:                                          # noqa: BLE001
        _hb = {}

    for node in _live:
        newest = node_last_seen(os.path.join(base, node))
        hb = hb_match(_hb, node)
        bits = []
        if newest:
            bits.append("最后上报 %s" % time.strftime("%m-%d %H:%M",
                                                     time.localtime(newest)))
        if hb:
            bits.append("心跳 %s" % time.strftime("%m-%d %H:%M",
                                                 time.localtime(hb)))
        if not bits:
            # 空目录也要说出来：留白会让模型自己猜「大概没上报吧」。
            miss("%-6s 未取到（该节点没有任何上报文件）" % node)
            continue
        tail = ""
        if newest and hb and hb - newest > SHIP_STALE_S:
            _gap = int((hb - newest) // 60)
            tail = ("（日志回传停了 %d 分钟，心跳正常：节点在跑，只是看不到它的日志）"
                    % _gap)
            # 单列进「未取到」自检（MISS 里的条目在末尾统一打印）：这条不是
            # 推测，是「看不到」的观测缺口，读 FACTS 的模型与人都在自检行看到。
            # 这里不调 miss()——tail 已经把同一件事写在同一行了，重复打印是噪音。
            MISS.append("%s 日志回传停摆 %dmin（阈值 %dmin）"
                        % (node, _gap, SHIP_STALE_S // 60))
        print("  %-6s %s%s" % (node, "｜".join(bits), tail))
    if _orphan:
        _desc = []
        for n in _orphan:
            _ts = node_last_seen(os.path.join(base, n))
            _desc.append("%s（最后 %s）" % (
                n, time.strftime("%m-%d %H:%M", time.localtime(_ts)) if _ts else "无文件"))
        print("  历史目录 %d 个（不在 nodes.json，已忽略）：%s"
              % (len(_orphan), "、".join(_desc)))
    if _dead:
        print("  已退役 %d 个目录（%s）→ 按 nodes.json 忽略，不再探活"
              % (len(_dead), ",".join(_dead)))

    # 自检：有缺失就明说几项，模型只能照抄「未取到」，没得编。
    print("\n[自检] 未取到 %d 项%s" % (len(MISS), ("：" + "；".join(MISS)) if MISS else ""))
    print("\n=== FACTS END ===")

    # 自检：本段之外出现的任何数字，都必须能在这里找到来源。
    return 0


if __name__ == "__main__":
    sys.exit(main())
