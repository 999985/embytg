#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""daily_brief.py —— Emby 私服每日简报（确定性输出，不靠模型归纳）。

用户 2026-12-04 定的每日强制任务：
  容器状态 / Emby 日志 24h 错误 / 磁盘 / 新入库 / 未识别文件 /
  转码失败 / 缓存增长；简报必须含：今日新入库、磁盘使用率、失败与异常、
  需立即处理、今日已做的优化。

全部数字由本脚本从系统与台账直接算出，cron 用 no_agent 原样投递。
"""
import glob
import json
import os
import re
import sys
import socket
import sqlite3
import subprocess
import time

PIPE = "/opt/embytg/pipeline"
TGDB = os.path.join(PIPE, "tg.db")
TODAY = time.strftime("%F")
OUT = []


def sh(cmd, timeout=30):
    try:
        return subprocess.run(cmd, shell=True, capture_output=True, text=True,
                              timeout=timeout).stdout.strip()
    except Exception:                                          # noqa: BLE001
        return ""


def line(s=""):
    OUT.append(s)


def sec(t):
    line("")
    line("【%s】" % t)


def disk():
    sec("磁盘")
    out = sh("df -P / 2>/dev/null | tail -n +2")
    worst = 0
    seen = set()
    for row in out.splitlines():
        parts = row.split()
        if len(parts) < 6:
            continue
        pct = int(parts[4].rstrip("%"))
        worst = max(worst, pct)
        if parts[5] in seen:
            continue
        seen.add(parts[5])
        line("  %s 已用 %.0fG / 共 %.0fG（%d%%，剩 %.0fG）"
             % (parts[5], int(parts[2]) / 1048576, int(parts[1]) / 1048576,
                pct, int(parts[3]) / 1048576))
    big = []
    for d in ("/opt/embytg/cache", "/opt/embytg/logs", "/var/lib/docker/volumes"):
        s = sh("du -sh %s 2>/dev/null | cut -f1" % d, 60)
        if s:
            big.append("%s %s" % (d, s))
    if big:
        line("  主要占用: " + " | ".join(big))
    # 未轮转大日志（E366：/var/log/messages 130M 不在 logrotate 清单，三周无人发现）
    bl = sh("find /var/log -maxdepth 1 -type f -size +100M -printf '%f:%s\\n' 2>/dev/null")
    if bl:
        items = []
        for r in bl.splitlines():
            n, _, sz = r.partition(":")
            # 已轮转的历史文件(.1/.2/.gz)不算「未轮转」：logrotate 按 size 100M 正常切过
            if n.endswith(".gz") or ("." in n and n.rsplit(".", 1)[-1].isdigit()):
                continue
            if sz.isdigit():
                items.append("%s %.0fM" % (n, int(sz) / 1048576))
        if items:
            txt = ", ".join(items)
            line("  ⚠ 未轮转大日志: " + txt)
            sh("%s %s/alert.py --level P2 --code log_unrotated --msg \"未轮转大日志: %s\""
               % (sys.executable, PIPE, txt), 60)
    return worst


def containers():
    sec("容器")
    ps = sh("docker ps -a --format '{{.Names}}\t{{.Status}}\t{{.RunningFor}}'")
    bad = []
    for row in ps.splitlines():
        p = row.split("\t")
        if len(p) < 3:
            continue
        name, status, ran = p[0], p[1], p[2]
        mark = ""
        if not status.startswith("Up"):
            mark = "  ← 不在运行"
            bad.append(name)
        elif "unhealthy" in status:
            mark = "  ← 不健康"
            bad.append(name)
        line("  %-18s %-28s %s%s" % (name, status[:28], ran, mark))
    return bad


def emby_log():
    sec("Emby 日志（24h）")
    f = sh("docker exec emby sh -c 'ls -t /config/logs/*.txt 2>/dev/null | head -1'")
    if not f:
        line("  读不到日志文件")
        return 0
    cnt = sh("docker exec emby sh -c \"grep -acE '\\[ERR\\]|database is locked|Permission denied' %s 2>/dev/null\"" % f)
    line("  最新日志 %s：ERR/锁/权限 共 %s 行" % (os.path.basename(f), cnt or "0"))
    tail = sh("docker exec emby sh -c \"grep -aE '\\[ERR\\]|database is locked|Permission denied' %s 2>/dev/null | tail -3\"" % f)
    for t in (tail or "").splitlines()[:3]:
        line("   ! %s" % t[:110])
    trans = sh("docker exec emby sh -c \"grep -ac 'Transcode.*fail' %s 2>/dev/null\"" % f)
    line("  转码失败: %s 行" % (trans or "0"))
    # 2026-12-29：原来把 'Error processing request' 也算进「转码失败相关」，
    # 结果 pertitle_c1_gate 对 1308 条已删 pending item 逐条 404 的 6.6 万行
    # 被当成转码失败。两个指标分开报，谁涨一眼看得出。
    errreq = sh("docker exec emby sh -c \"grep -ac 'Error processing request' %s 2>/dev/null\"" % f)
    line("  请求处理报错(Error processing request): %s 行" % (errreq or "0"))
    return int(cnt or 0)


def ingests():
    sec("今日新入库")
    p = os.path.join(PIPE, ".landings", "%s.jsonl" % TODAY)
    if not os.path.exists(p):
        line("  今天还没有落片记录")
        return 0
    n = 0
    gb = 0.0
    by = {}
    last = 0
    for row in open(p, encoding="utf-8"):
        try:
            r = json.loads(row)
        except Exception:                                      # noqa: BLE001
            continue
        n += 1
        gb += (r.get("size") or 0) / 1e9
        w = r.get("worker") or "?"
        by[w] = by.get(w, 0) + 1
        last = max(last, r.get("ts") or 0)
    line("  %d 条 / %.1f GB" % (n, gb))
    line("  分布: " + " ".join("%s %d" % (k, v) for k, v in sorted(by.items())))
    if last:
        line("  最后一次: %s" % time.strftime("%H:%M", time.localtime(last)))
    return n


def contract():
    sec("完整性契约")
    p = os.path.join(PIPE, "logs", "integrity_contract.json")
    try:
        d = json.load(open(p, encoding="utf-8"))
    except Exception:                                          # noqa: BLE001
        line("  没有结果文件（今天还没跑）")
        return None
    age = (time.time() - os.path.getmtime(p)) / 3600
    bad = [k for k, v in (d.get("verdict") or {}).items() if v is False]
    c1 = d.get("C1") or {}
    c5 = d.get("C5") or {}
    line("  %s（%.1f 小时前）  失败项: %s" % ("PASS" if d.get("pass") else "FAIL", age,
                                             ",".join(bad) or "无"))
    line("  三方 teldrive %s / 台账 %s / Emby %s；读回覆盖 %.1f%%"
         % (c1.get("teldrive"), c1.get("ledger"), c1.get("emby"), c5.get("coverage", 0)))
    return bool(d.get("pass"))


def quality():
    sec("画质（库体检）")
    try:
        import subprocess as sp
        out = sp.run([sys.executable, os.path.join(PIPE, "library_census.py")],
                     capture_output=True, text=True, timeout=300).stdout
        for row in (out or "").splitlines()[:4]:
            line("  " + row.strip())
    except Exception as e:                                     # noqa: BLE001
        line("  体检失败: %s" % str(e)[:60])


def unrecognized(limit=5):
    sec("未识别/不一致")
    try:
        con = sqlite3.connect("file:%s?mode=ro" % TGDB, uri=True, timeout=20)
        n = con.execute("select count(*) from resource_state where coalesce(emby_at,0)=0").fetchone()[0]
        line("  台账有、Emby 尚未收录: %d 条" % n)
        con.close()
    except Exception as e:                                     # noqa: BLE001
        line("  查询失败: %s" % str(e)[:60])
    try:
        con = sqlite3.connect("file:%s?mode=ro" % TGDB, uri=True, timeout=20)
        rows = con.execute("select count(*) from resource_state where kind='movie' and rel like 'Movies/%'").fetchone()[0]
        con.close()
        if rows:
            line("  台账电影文件: %d 个（布局无关）" % rows)
    except Exception as e:
        line("  电影文件计数失败: %s" % str(e)[:60])


def _aid(rec):
    """与 alert_drain.aid 同算法（同一条告警必须算出同一个 id）。"""
    import hashlib
    key = "%s|%s|%s" % (rec.get("ts"), rec.get("code"), rec.get("msg"))
    return hashlib.sha1(key.encode("utf-8", "ignore")).hexdigest()[:12]


def _handled():
    try:
        return json.load(open(os.path.join(PIPE, "logs", "alerts_handled.json"),
                               encoding="utf-8")) or {}
    except Exception:                                          # noqa: BLE001
        return {}


def _queue_ids():
    """agent 队列里的 id 集合 —— 只有入队的告警才需要「处置」。

    告警有去重（P1 6h / P2 24h）：窗口内重复的同一件事**仍写 alerts.jsonl
    但不入队**。所以 24h 里看到的条数 ≠ 待办数。用队列当唯一待办源，
    否则日报会一直喊「未处置 11 条」而其实那 11 条全是被去重掉的重复。
    """
    import sys as _s
    if PIPE not in _s.path:
        _s.path.insert(0, PIPE)
    try:
        import alert_drain
        return {alert_drain.aid(r) for r in alert_drain.load_queue()}
    except Exception:                                          # noqa: BLE001
        return set()


def alerts():
    """24h 告警分类，并标注每条是否已有处置结论（alert_drain 协议）。

    2026-12-11：旧版只数条数，于是「P1 告警 10 条」直接进「需要立即处理」，
    而其中 9 条早就修完了 —— 用户看到的就是「一堆没人管的红字」，只能自己来催。
    任务要求：简报只把**真的还没关闭**的推到人面前。
    """
    sec("告警（24h）")
    p = os.path.join(PIPE, "logs", "alerts.jsonl")
    if not os.path.exists(p):
        line("  无 alerts.jsonl")
        return {}, 0, 0
    cnt = {}
    h = _handled()
    qids = _queue_ids()
    now = time.time()
    pend = esc = rep = 0
    for row in open(p, encoding="utf-8").readlines()[-1200:]:
        try:
            r = json.loads(row)
            t = time.mktime(time.strptime(r.get("ts", ""), "%Y-%m-%d %H:%M:%S"))
        except Exception:                                      # noqa: BLE001
            continue
        if now - t > 86400:
            continue
        k = "%s %s" % (r.get("level"), r.get("code"))
        slot = cnt.setdefault(k, {"n": 0, "done": 0, "pend": 0})
        slot["n"] += 1
        i = _aid(r)
        st = h.get(i, {}).get("state")
        if st:
            slot["done"] += 1
            if st == "escalated":
                esc += 1
        elif i in qids:
            slot["pend"] += 1
            pend += 1
        else:
            rep += 1                     # 去重后的重复行，不需要处置
    if not cnt:
        line("  无")
    for k, v in sorted(cnt.items(), key=lambda x: -x[1]["pend"] or -x[1]["n"])[:6]:
        if v["pend"]:
            mark = "⚠ 待处置 %d" % v["pend"]
        elif v["done"]:
            mark = "✅ 已处置 %d" % v["done"]
        else:
            mark = "重复 %d（已去重）" % v["n"]
        line("  %-24s %d（%s）" % (k, v["n"], mark))
    line("  待处置 %d 条 · 未解决 %d 条 · 去重重复 %d 条" % (pend, esc, rep))
    return cnt, pend, esc


def optimizations():
    sec("今日已做的优化")
    log = os.path.join(os.path.dirname(PIPE), "docs", "ops-log.md")
    n = 0
    if os.path.exists(log):
        today = time.strftime("%F")
        for row in open(log, encoding="utf-8"):
            if row.startswith("- ") and today in row:
                line("  " + row[2:].strip()[:110])
                n += 1
    git = sh("cd /opt/embytg && git log --since='24 hours ago' --oneline 2>/dev/null | head -8")
    for g in (git or "").splitlines():
        line("  · %s" % g[:100])
        n += 1
    if not n:
        line("  无（今天还没留下改进痕迹）")
    return n


def main():
    line("📋 Emby 私服日报 %s" % time.strftime("%F %H:%M"))
    line("主机 %s  负载 %s" % (socket.gethostname(),
                              open("/proc/loadavg").read().split()[0]))
    worst = disk()
    bad = containers()
    errs = emby_log()
    n_in = ingests()
    ok = contract()
    quality()
    unrecognized()
    al, pend, esc = alerts()
    n_opt = optimizations()

    sec("需要立即处理")
    todo = []
    if worst >= 85:
        todo.append("磁盘使用率 %d%%（≥85%%）" % worst)
    if bad:
        todo.append("容器异常：%s" % ",".join(bad))
    if ok is False:
        todo.append("完整性契约 FAIL")
    if pend:
        todo.append("告警未处置 %d 条（告警自愈 cron 还没跑完，见上）" % pend)
    if esc:
        todo.append("告警未解决 %d 条（已判 escalated，需要人）" % esc)
    if errs >= 20:
        todo.append("Emby 日志错误 %d 行" % errs)
    if not todo:
        line("  ✅ 无需立即处理")
    for t in todo:
        line("  ⚠ " + t)

    line("")
    line("—— 今日 %d 条入库 / 磁盘 %d%% / 优化动作 %d 项 ——" % (n_in, worst, n_opt))
    # 用户 2026-12-30：定时任务统一简短格式——发消息原因 / 结果 放最前
    head = [
        "发消息原因：每日 09:00 定时简报",
        "结果：入库 %d 条 / 磁盘 %d%% / 待处置告警 %d 条 / 契约 %s"
        % (n_in, worst, pend + esc,
           "PASS" if ok else ("FAIL" if ok is False else "未知")),
    ]
    print("\n".join(head) + "\n\n" + "\n".join(OUT))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
