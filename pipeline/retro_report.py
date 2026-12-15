#!/usr/bin/env python3
"""retro_report.py —— 递归自我改进的「数据面」。

没有数据就没有改进，只有感想。这个脚本把系统自己的运行痕迹算成指标：

  1  吞吐趋势       resource_state.landed_at 的落地集数（集/分、集/日）——**不是**迁移进度
  2  单部成本       迁移日志里每条 OK 自报的 elapsed= 中位数（没有才回落到相邻行时间差）
  3  失败率         现网上传台账 upload_health.jsonl 的 OK/FAIL 比与失败原因；
                   零样本报 None（迁移日志的失败率只作历史对照，不作现状）
  4  契约健康       contract_history.jsonl 里 C1 相等的比例
  5  告警密度       alerts.jsonl 最近 24 小时按 kind 计数
  6  回归情况       最近 3 次提交里有没有 fix/revert 字样（修得越多说明问题越多）

输出：给人看的摘要 + --json 给机器用。
复盘官每轮拿它当输入，挑「影响最大的那一条」去改根因，改完用同一指标验效果。
"""
import argparse
import json
import os
import re
import sqlite3
import statistics
import subprocess
import sys
import time
from collections import Counter

HERE = os.path.dirname(os.path.abspath(__file__))
LOGS = os.path.join(HERE, "logs")
# 契约历史的生产方在仓库根 logs/（cron-contract 写），复盘官以前只读 pipeline/logs/
# → 契约指标恒 null。这里保留两级读取，测试可清空 EXTRA 模拟「两边都没有」。
CONTRACT_EXTRA = ("/opt/embytg/logs/contract_history.jsonl",)


def read_jsonl(path, limit=None):
    out = []
    try:
        with open(path, encoding="utf-8") as f:
            for line in f:
                line = line.strip()
                if not line:
                    continue
                try:
                    out.append(json.loads(line))
                except Exception:                              # noqa: BLE001
                    continue
    except FileNotFoundError:
        return []
    return out[-limit:] if limit else out


DB = os.path.join(HERE, "tg.db")


def _legacy_flat_slope():
    """旧口径：metrics.jsonl 的 `flat` 斜率。

    `flat` 是「扁平电影条目数」（metrics_snapshot.flat_count 的 SQL：Movies/ 下
    rel 深度为 2 的 movie 条目），是**旧电影迁移的进度计数器**，不是产能。
    A1 收尾后它从 3960 掉到 0，于是「(f0-f1)/dt」变成 3960 除以整个窗口 ——
    2026-12-11 实测报 1.35 部/分（≈1944 集/日），而真实落地 425 集/24h。
    保留这个函数只为让旧数字可见（`legacy_flat`），不许再拿来当吞吐。
    """
    rows = read_jsonl(os.path.join(LOGS, "metrics.jsonl"), 500)
    pts = [(r["ts"], r["flat"]) for r in rows if "ts" in r and "flat" in r and r["flat"] >= 0]
    if len(pts) < 2:
        return None
    t0, f0 = pts[0]
    t1, f1 = pts[-1]
    dt = (t1 - t0) / 60.0
    if dt <= 0:
        return None
    return {"per_min": round((f0 - f1) / dt, 2), "span_min": round(dt, 1),
            "from": f0, "to": f1}


def _landed_count(hours, now=None, db=None):
    """窗口内落地的**集数**。landed_at 存 epoch（生产方 resource_state 写）。"""
    now = time.time() if now is None else float(now)
    lo = int(now - float(hours) * 3600)
    con = sqlite3.connect("file:%s?mode=ro" % (db or DB), uri=True, timeout=20)
    try:
        return int(con.execute(
            "select count(*) from resource_state where landed_at > ?", (lo,)).fetchone()[0])
    finally:
        con.close()


def throughput(hours=24, now=None, db=None):
    """产能 = 落地集数 / 时间。**不是**迁移进度，也不再读 metrics 的 flat。

    为什么改（2026-12-11 06:0x，M43）：旧实现量的是 `flat` 斜率 —— 一个已经
    收尾的迁移计数器从 3960 掉到 0，斜率因此把「窗口内清零」读成「1.35 部/分」，
    折 1944 集/日；同一时刻 stage_report/runner_report 的真实口径是 425 集/24h。
    乐观 4.6 倍的假数字会让「产能是否达标（500/日）」这一问永远判绿
    —— SELF_IMPROVE §1 第 3 问「哪里在骗我」里最贵的一种。
    口径与 runner_report/stage_report 对齐：resource_state.landed_at。
    """
    leg = _legacy_flat_slope()
    try:
        n = _landed_count(hours, now=now, db=db)
        n6 = _landed_count(min(6.0, float(hours)), now=now, db=db)
    except Exception as e:                                     # noqa: BLE001
        if not leg:
            return None
        return {"source": "metrics_flat(legacy)", "warning": str(e)[:200],
                "per_min": leg["per_min"], "per_day": round(leg["per_min"] * 1440, 1),
                "span_min": leg["span_min"], "from": leg["from"], "to": leg["to"],
                "legacy_flat": leg}
    h = float(hours)
    return {"source": "resource_state.landed_at", "window_h": h, "count": n,
            "per_min": round(n / (h * 60.0), 3),
            "per_day": round(n / h * 24.0, 1),
            "recent_6h": n6, "per_hour_6h": round(n6 / 6.0, 2),
            "legacy_flat": leg}


_ELAPSED_RE = re.compile(r"\belapsed=([0-9.]+)s")

## 2026-12-15（E637 指挥官）：记账提交（docs/chore/test 前缀）不是修复。
## 现场：12:45 现网 15 条里 14 条判 True，其中 4 条是 docs 记账（bf8d169 / 456abf7 /
## 7f0651d / a3c7893）——「修/根因/收口」词根在记账正文里同样出现，于是 fix 占比
## 14/15=93.3% 虚高成「九成在还债」，第④信号变成常亮。前缀是提交自己声明的身份，
## 比正文词根更硬：docs/chore/test 一律不算修复（混写 `docs(...)+fix(...)` 也按保守
## 方向算非修复；要记修复请把代码改动单独成一条 fix 提交）。
# 2026-12-14（E604）：fix 占比的判据按**本仓实际用词**来。旧正则
# `\bfix|revert|回滚|修正` 在中文提交上恒 0：24h 15 条里 12 条是修复
# （E591/E595/E596/E597/E598/E599/E600…），报告却写「fix/revert 0 条」——
# 第④信号（fix 占比高 → 找共同根因）永远不响，读起来还正好相反。
# 这是**代理指标**：只用于趋势，不做门禁；`拆` 会命中「拆解/拆两半」这类
# 口径修正，也可能命中「拆分」这类重构 —— 统计上可接受，别拿它判对错。
# 2026-12-14 18:5x（复盘官）：词表快照会衰减 —— 06:45 按当天 15 条手工挑的词，
# 到 18:45 的 15 条新提交上只认出 5/15（人工读 13/15），第④信号从「80% 在还债」
# 掉成「33%」，又是 M43/M35/M5「拿一页样本当全库、给一个自信的错数」。
# 修法：不再枚举复合词，改认**字级通用修复词根**（中文单字/短词不随具体事故改名而失效），
# 并由回归测试钉住两个不同时刻的真实 git 窗口 + 现网窗口下限（见 test_e604_git_fix_like）。
_NON_FIX_PREFIX_RE = re.compile(r"^(?:[0-9a-f]{7,40}\s+)?(docs|chore|test)\b", re.I)

FIX_LIKE_RE = re.compile(
    r"\bfix|revert|回滚|修正|修复|修好|补记|补登|收口|拆|饿死|隐形|白占|白烧|"
    r"白下|误杀|死代码|卡死|卡单|失败|漏|坏|错|止血|只能压小|判死|作废"
    # 下面是通用词根，不是某天的事故词：修/补/误/绕/白/抹/淹/静默 …
    r"|修|补|误|绕|白|废|冻|抹|淹|静默|只认|从未实现|发不出去|零产出|算成重复|"
    r"去重|冷却|回落|根因|事故|改前|改后|默认静音|不自带|永不|回退", re.I)

# 2026-12-12（E515，复盘官）：**窗口化**。旧实现把整份日志（含 12-09 一次
# 收尾批次的 3995 部）当成「今天的单部成本」，报告中位恒为 39.0 秒 ——
# 而那批迁移 12-09 22:19 就结束了，今天窗口内一条都没有。
# 后果：复盘官按「单部成本高 → 找最贵的一步」去优化 pertitle_migrate 的
# refresh/verify 两阶段（占 41% / 32%），而那两段今天**一次都没跑**，
# 等于拿一个死了三天的数字指导今天的工作（SELF_IMPROVE §1 第 3 问「哪里在骗我」）。
# 判据：只统计窗口内的行；窗口内 0 条时显式报「日志属 YYYY-MM-DD 批次」，
# 不再把历史中位当现状。全量数字保留在 all_* 里做对照，只作参考不作目标。
MIGRATE_WINDOW_H = float(os.environ.get("RETRO_MIGRATE_WINDOW_H", "24"))

# 2026-12-13（E550，复盘官）：**失败率换真源**。`fail_rate` 一直从
# pertitle_migrate.log 算，而那条链路 2026-12-09 22:19 就收尾了 —— 窗口内
# 0 条，`_stat_block` 的 `fail / max(ok+fail, 1)` 把它算成 **0.0%**，正好压在
# 改进顺序第①项「失败率 → 0.05%」上：一个永远达标的假绿（SELF_IMPROVE §1
# 第 3 问「哪里在骗我」里最贵的一种）。
# 现网真正的失败面是 upload_health.jsonl（每单一条 ok/fail，带 rc 与结构化
# err），台账唯一真源是 upload_health.py —— 这里只读它，不另算一套。
INGEST_WINDOW_H = float(os.environ.get("RETRO_INGEST_WINDOW_H", "24"))

# 2026-12-15 00:45（复盘官，E627）：**失败率必须分清「还在发生」与「已修的历史」。**
# 同一份 upload_health.jsonl 的 24h 窗口报 3.4%（14/410，ZERO_PROGRESS×7 居首），
# 按改进顺序第①项「失败率高 → 修出现次数最多的那类失败」会把复盘官指向
# ZERO_PROGRESS —— 而 14 条里 11 条集中在 slot2，根因（FORCE_GO 抹掉 slow_slot 的
# cap）已在 12-14 17:42 由 E618/E620 修掉，此后 6.5h 零失败、slot2 已在传小片。
# 单窗指标没有「当下」概念：修复后的整个回滚期都继续把死故障当成头号待修
# （同 E515/E550/M43/M5：拿一页历史样本当全库现状）。
# 判据：另一个短窗（默认 6h）从**同一份台账、同一个 stats()** 取数，
# 报告显式给出 live_fail_rate 与 basis（live / historical），
# 让「失败率高」这条规则只读还在发生的那一部分，不再追已消失的失败。
INGEST_LIVE_WINDOW_H = float(os.environ.get("RETRO_INGEST_LIVE_WINDOW_H", "6"))

# 2026-12-13（E560，自我改进）：**契约指标窗口化**。contract_health() 原来把
# 200 行尾巴里的**每一次**采样都算进相等率 —— 包括 2026-12-09 12:06 那条
# `td=25156 / led=25156 / emby=25357`（Emby 索引多出 201 条幽灵，同日 19:35
# 已自愈）。后果：四天后复盘报的仍是「26 次采样 / 相等率 80.8% / 真不一致 1」，
# 而窗口内 26 行里最近 21 行全相等 —— 拿一个三天前自愈的瞬时抖动指导今天的
# 工作（SELF_IMPROVE §1 第 3 问「哪里在骗我」）。同文件的 ingest_health /
# migrate_stats 都早已窗口化，这里是最后一条没窗的。
# 判据：① 只统计窗口内采样；② 窗口外的整段**显式折叠成一行**（不许静默丢，
# 否则「观测不到」就成了「正常」）；③ 窗口内 0 次采样时退回全量并置
# window_fallback（生产者停写本身就是信号，不能报成 null/空白）。
CONTRACT_WINDOW_H = float(os.environ.get("RETRO_CONTRACT_WINDOW_H", "24"))


def _stat_block(cost, ok, fail, reasons, fail_elapsed, elapsed_only=None):
    n = ok + fail
    return {
        "ok": ok, "fail": fail, "attempts": n,
        # 零分母必须报 None：0/0 报成 0.0% 是「乐观方向的假 PASS」，
        # 读者会以为「没有失败」，其实是「没有样本」。
        "fail_rate": (round(100.0 * fail / n, 1) if n else None),
        "median_sec": round(statistics.median(cost), 1) if cost else None,
        "mean_sec": round(statistics.mean(cost), 1) if cost else None,
        "p90_sec": round(sorted(cost)[min(len(cost) - 1, int(0.9 * len(cost)))], 1) if cost else None,
        "cost_n": len(cost),
        "fail_median_sec": round(statistics.median(fail_elapsed), 1) if fail_elapsed else None,
        # total_h 只累加自报的 elapsed=：墙钟差回落时它是「行间距之和」，
        # 报成累计耗时会让「累计 46 小时」这种数字失真（E515 回归钉住）。
        "total_h": (round(sum(elapsed_only) / 3600.0, 2)
                    if elapsed_only else None),
        "top_reasons": reasons.most_common(5),
    }


def migrate_stats(window_h=None):
    """迁移吞吐与「单部成本」，**只看窗口内的行**。

    单部成本优先取生产方每行自报的 `elapsed=`（pertitle_migrate.log_result 必写），
    只有整份日志都没有 elapsed= 时才回落到「相邻 OK 行的墙钟差」。

    为什么（2026-12-10 00:00 实测）：批量模式同一秒内写多行 OK，墙钟差中位恒为
    0.0 秒，报告连续多轮显示「单部中位 0.0 秒」—— 一个看起来完美的假数字；
    后来改成读 elapsed= 的中位 39.0 秒（n=3995）。

    为什么再改（2026-12-12 06:5x）：那 3995 部全部属于 **2026-12-09** 那一次
    收尾批次（日志最后一行 12-09 22:19），今天窗口内 0 条 —— 报告却持续把
    39.0 秒当成「当前单部成本」，逼着复盘去优化今天根本没跑的两个阶段。
    「零样本」与「贵」是相反结论，必须分开报：窗口内无样本 → median=None +
    batch_last，绝不用历史中位冒充现状。
    """
    path = os.path.join(LOGS, "pertitle_migrate.log")
    win = MIGRATE_WINDOW_H if window_h is None else float(window_h)
    cut = time.time() - win * 3600.0 if win > 0 else 0.0
    ok = fail = 0
    cost_elapsed = []
    fail_elapsed = []
    wall = []
    reasons = Counter()
    # 全量（全部历史）对照口径
    a_ok = a_fail = 0
    a_cost = []
    a_reasons = Counter()
    last_ts = 0.0
    try:
        with open(path, encoding="utf-8", errors="ignore") as f:
            lines = f.read().splitlines()
    except FileNotFoundError:
        return None
    prev = None
    for ln in lines:
        m = re.match(r"(\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d)", ln)
        if not m:
            continue
        ts = time.mktime(time.strptime(m.group(1), "%Y-%m-%dT%H:%M:%S"))
        last_ts = max(last_ts, ts)
        e = _ELAPSED_RE.search(ln)
        inwin = ts >= cut
        if " OK " in ln:
            a_ok += 1
            if e:
                a_cost.append(float(e.group(1)))
            if not inwin:
                continue
            ok += 1
            if e:
                cost_elapsed.append(float(e.group(1)))
            if prev:
                wall.append(ts - prev)
            prev = ts
        elif " FAIL " in ln:
            a_fail += 1
            mm = re.search(r'err="([^"]{0,60})', ln)
            a_reasons[mm.group(1) if mm else "unknown"] += 1
            if not inwin:
                continue
            fail += 1
            if e:
                fail_elapsed.append(float(e.group(1)))
            reasons[mm.group(1) if mm else "unknown"] += 1
            prev = ts
    cost = cost_elapsed or wall
    src = "elapsed" if cost_elapsed else ("wallclock" if wall else "none")
    out = _stat_block(cost, ok, fail, reasons, fail_elapsed, elapsed_only=cost_elapsed)
    out.update({
        "window_h": win,
        "cost_src": src,
        "batch_last": (time.strftime("%Y-%m-%d", time.localtime(last_ts))
                       if last_ts else None),
        # 窗口内有失败但 0 条 OK 成本样本时，别把「没干活」当成「很快」
        "stale": bool(last_ts and last_ts < cut) if win > 0 else False,
        "all_ok": a_ok, "all_fail": a_fail,
        "all_cost_n": len(a_cost),
        "all_median_sec": round(statistics.median(a_cost), 1) if a_cost else None,
        "all_total_h": round(sum(a_cost) / 3600.0, 2) if a_cost else None,
        "all_top_reasons": a_reasons.most_common(5),
    })
    return out


def _contract_paths():
    """契约历史的读取顺序：本地 logs/ → 生产方实际目录。

    2026-12-10 实测（本轮根因）：生产方（cron-contract）写
    `/opt/embytg/logs/contract_history.jsonl`，而复盘官只读 `pipeline/logs/`
    （该文件不存在）→ `contract` 恒 null，C1 这条五账红线整段趋势不可见。
    """
    return [os.path.join(LOGS, "contract_history.jsonl")] + [
        p for p in CONTRACT_EXTRA if p]


def _c1_nums(r):
    """取 C1 三元组：优先生产方真实字段 td/led/emby，兼容旧的 "a/b/c" 字符串。

    只改路径不改 schema 会得到 0.0%（假红）：旧实现只找 `r["c1"]`，生产方写的却是
    三个数字 + `c1_strict_equal`。指标从 null 变成 0% 比 null 更坏 —— 它会把
    「五账相等」报成「全不一致」。
    """
    try:
        return [int(r[k]) for k in ("td", "led", "emby")]
    except (KeyError, TypeError, ValueError):
        pass
    got = [int(x) for x in re.findall(r"\d+", str(r.get("c1") or ""))]
    return got[:3] if len(got) >= 3 else None


def _row_epoch(r):
    """采样行的时刻（epoch 秒）。生产方写本地时间串 `iso`，老 schema 是 `ts`。

    取不到返回 None —— 这类行**没有时效**，一律留在窗口内（折叠掉等于隐瞒）。
    老 schema 的 `ts` 若小到不是现实时间（如测试里的 1 / 2），同样按「无时效」处理。
    """
    raw = r.get("iso")
    if raw is None:
        raw = r.get("ts")
    if isinstance(raw, (int, float)) and not isinstance(raw, bool):
        v = float(raw)
        if v > 1e11:                        # 毫秒
            v /= 1000.0
        return v if v > 1e8 else None
    s = str(raw or "").strip().replace("T", " ")
    if len(s) < 16:
        return None
    try:
        return time.mktime(time.strptime(s[:19], "%Y-%m-%d %H:%M:%S"))
    except (ValueError, TypeError):
        return None


def _c1_count(rows):
    """按 C1 三元组分类计数。滞后 ≠ 真不一致：刚落地的行还没进台账时，生产方
    用 grace_skip 记账；只有差集超过宽限、或生产方已判 pass=false，才算红线破了
    （C1 相等率低时要分清这两种，否则每次批量落地都会把红线刷成「不一致」）。
    """
    equal = lag = mismatch = unknown = 0
    last_mismatch = None
    for r in rows:
        nums = _c1_nums(r)
        if nums is None:
            unknown += 1
            continue
        if len(set(nums)) == 1 and r.get("c1_strict_equal") is not False:
            equal += 1
            continue
        try:
            grace = int(r.get("grace_skip") or 0)
        except (TypeError, ValueError):
            grace = 0
        if r.get("pass") is not False and grace > 0 and (max(nums) - min(nums)) <= grace:
            lag += 1
        else:
            mismatch += 1
            last_mismatch = r.get("iso") or r.get("ts")
    return {"equal": equal, "lag": lag, "mismatch": mismatch,
            "unknown": unknown, "last_mismatch": last_mismatch}


def contract_health(win_h=None):
    """C1 契约健康：只统计**窗口内**采样；窗口外的采样折叠成一行显式报出。

    2026-12-13（E560）：窗口化 —— 一个三天前就自愈的瞬时差值（[td/led/emby]
    201 条幽灵）不该永久占着「真不一致 1 条」，把今天的相等率压到 80.8%。
    折叠不是隐藏：`folded` 里带条数、真不一致数、最近一次时间，报告照样印出来。
    """
    rows, used = [], None
    for p in _contract_paths():
        rows = read_jsonl(p, 200)
        if rows:
            used = p
            break
    if not rows:
        return None
    win = CONTRACT_WINDOW_H if win_h is None else float(win_h)
    now = time.time()
    recent, older = [], []
    for r in rows:
        t = _row_epoch(r)
        # 无时效的行 + 窗口内的行 → 窗口内（宁可多算，不许静默丢）
        if t is None or (now - t) <= win * 3600.0:
            recent.append(r)
        else:
            older.append(r)
    fallback = False
    if not recent:                          # 生产者停写：退回全量，但标记出来
        recent, older, fallback = rows, [], True
    cur = _c1_count(recent)
    old = _c1_count(older)
    stamps = [t for t in (_row_epoch(r) for r in rows) if t is not None]
    out = {"source": used, "window_h": win, "window_fallback": fallback,
           "stale_h": round((now - max(stamps)) / 3600.0, 1) if stamps else None,
           "folded": {"samples": old["equal"] + old["lag"] + old["mismatch"],
                      "mismatch": old["mismatch"], "lag": old["lag"],
                      "last_mismatch": old["last_mismatch"]},
           "equal": cur["equal"], "lag": cur["lag"], "mismatch": cur["mismatch"],
           "unknown": cur["unknown"]}
    n = cur["equal"] + cur["lag"] + cur["mismatch"]
    if not n:
        out.update({"samples": len(recent), "equal_ratio": None,
                    "settled_ratio": None})
        return out
    last = rows[-1]
    out.update({
        "samples": n, "equal_ratio": round(100.0 * cur["equal"] / n, 1),
        "settled_ratio": round(100.0 * (cur["equal"] + cur["lag"]) / n, 1),
        "latest": {"iso": last.get("iso"), "td": last.get("td"),
                   "led": last.get("led"), "emby": last.get("emby"),
                   "pass": last.get("pass")}})
    return out


def _alert_kind(r):
    """告警类型：生产方 `alert.py` 写的是 `code`，老行可能是 `kind`。

    2026-12-10 12:00 实测（本轮根因）：复盘官只读 `kind`，而生产方最近 24h 的
    **48/48** 条都只写 `code` → `by_kind` 恒 `[[None, 48]]`，12 个真实类型
    （veto_state 16 / watch_lanes 11 / 入库不变量 9 …）一个都看不见，
    「哪里在漏」这一问等于没有输入。按 `code` 优先读、`kind` 兼容旧行。
    """
    for k in ("code", "kind"):
        v = r.get(k)
        if v:
            return str(v)
    return "unknown"


def alert_density():
    rows = read_jsonl(os.path.join(LOGS, "alerts.jsonl"))
    cut = time.time() - 86400
    def _ts(r):
        v = r.get("ts")
        try:
            return float(v)
        except (TypeError, ValueError):
            try:                                               # '2026-11-11 19:19:14'
                return time.mktime(time.strptime(str(v)[:19], "%Y-%m-%d %H:%M:%S"))
            except Exception:                                  # noqa: BLE001
                return 0.0
    recent = [r for r in rows if _ts(r) >= cut]
    # 记账 ≠ 送达：alert.py 对去重命中的告警仍写一行，但 channels.skipped=dedupe。
    # 只数行数会把「记了 48 条」说成「发了 48 条」——实测 22/48（45.8%）被去重拦下。
    deduped = sum(1 for r in recent
                  if str((r.get("channels") or {}).get("skipped") or "") == "dedupe")
    levels = Counter(str(r.get("level") or "?").upper() for r in recent)
    return {"last24h": len(recent), "sent": len(recent) - deduped, "deduped": deduped,
            "by_level": levels.most_common(),
            "by_kind": Counter(_alert_kind(r) for r in recent).most_common(5)}


def ingest_health(window_h=None):
    """现网上传失败率 —— 只读 upload_health.py 的台账（唯一真源）。

    2026-12-13 实测（本轮根因）：报告头部的「失败率」来自 pertitle_migrate.log，
    而那条链路 12-09 就收尾了 → 窗口内 0 条 → 打印 **0.0%**。同一时刻现网
    24h 真实是 upload_health.jsonl 里 477 次上传、8 次失败（1.7%，全是
    ETA_TOO_SLOW / STALL_NO_PART / ZERO_PROGRESS 的慢号类）。
    失败率是改进顺序第①项，读错源等于「永远达标」。
    """
    win = INGEST_WINDOW_H if window_h is None else float(window_h)
    try:
        import upload_health as U
    except Exception as e:                                     # noqa: BLE001
        return {"source": None, "window_h": win, "error": str(e)[:200]}
    try:
        st = U.stats(window_sec=int(win * 3600))
    except Exception as e:                                     # noqa: BLE001
        return {"source": getattr(U, "LEDGER", None), "window_h": win,
                "error": str(e)[:200]}
    st["source"] = getattr(U, "LEDGER", None)
    st["window_h"] = win
    # E627：第二个（短）窗口从同一份台账、同一个 stats() 取数，不另算一套。
    # 失败率规则只读 live 那部分：24h 高但 6h 归零 = 已修的历史，不是当下故障。
    live_h = INGEST_LIVE_WINDOW_H if float(INGEST_LIVE_WINDOW_H) > 0 else 0.0
    if live_h > 0:
        try:
            lv = U.stats(window_sec=int(live_h * 3600))
            st["live_window_h"] = live_h
            st["live_attempts"] = lv["attempts"]
            st["live_fail"] = lv["fail"]
            st["live_fail_rate"] = lv["fail_rate"]      # 零分母 None，不是 0.0
            st["live_top_reasons"] = lv["top_reasons"]
            st["basis"] = ("live" if lv["fail"] else
                           ("historical" if st.get("fail") else "clean"))
        except Exception as e:                                  # noqa: BLE001
            st["live_error"] = str(e)[:200]
            st["basis"] = "unknown"
    return st


def is_fix_like(subject):
    """这条提交主题是不是「修复类」。**代理指标**，只用于趋势，不做门禁。

    2026-12-14（E604，复盘官）：旧判据 `\\bfix|revert|回滚|修正` 在本仓恒 0 ——
    24h 的 15 条提交里 12 条是修复（E591/E595/E596/E597/E598/E599/E600…），
    报告却写 `fix_like=0`，第④信号（fix 占比高 → 找共同根因）**永远不响**，
    而且读起来正好相反：「0 条 fix = 在加功能，不是在还债」。
    判据要按本仓实际用词来（修复/补记/补登/收口/拆/饿死/隐形/白占/误杀/判死…）。
    这是 M43/M75/M35 同族：指标不随数据形状更新，给出一个自信的错数。
    """
    # E637：记账提交的先验身份。`git log --oneline` 形如 `5534802 docs(ops-log): ...`，
    # hash 可有可无（测试快照常不带）。docs/chore/test 前缀 = 账本/杂务/测试，不算修复。
    if _NON_FIX_PREFIX_RE.match(str(subject or "")):
        return False
    return bool(FIX_LIKE_RE.search(str(subject or "")))


def git_churn(n=15):
    try:
        out = subprocess.run(["git", "-C", "/opt/embytg", "log", "--oneline", "-%d" % n],
                             capture_output=True, text=True, timeout=30).stdout
    except Exception:                                          # noqa: BLE001
        return None
    lines = [x for x in out.splitlines() if x.strip()]
    fixes = sum(1 for x in lines if is_fix_like(x))
    # 零分母报 None（无数据 ≠ 0%）：同 _stat_block 的规则。
    return {"commits": len(lines), "fix_like": fixes,
            "fix_like_ratio": (round(100.0 * fixes / len(lines), 1) if lines else None)}


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--json", action="store_true")
    a = ap.parse_args()
    data = {"ts": time.time(), "throughput": throughput(), "migrate": migrate_stats(),
            "ingest": ingest_health(), "contract": contract_health(),
            "alerts": alert_density(), "git": git_churn()}
    if a.json:
        print(json.dumps(data, ensure_ascii=False))
        return 0
    tp, mg, ig, ct, al, gt = (data["throughput"], data["migrate"], data["ingest"],
                              data["contract"], data["alerts"], data["git"])
    print("=== 自我改进数据面 ===")
    if tp:
        if tp.get("source") == "resource_state.landed_at":
            print("  吞吐      %.2f 集/分 ≈ %.0f 集/日（近 %dh 落地 %d 集；近 6h %d 集 = %.2f/时；来源 %s）"
                  % (tp["per_min"], tp["per_day"], tp["window_h"], tp["count"],
                     tp["recent_6h"], tp["per_hour_6h"], tp["source"]))
        else:
            print("  吞吐      %.2f 集/分（⚠ 来源 %s：%s）"
                  % (tp["per_min"], tp.get("source"), tp.get("warning", "")))
    if mg:
        if mg.get("stale"):
            print("  迁移      窗口 %gh 内 0 条（日志最后一行为 %s 的收尾批次："
                  "全量 n=%d、中位 %s 秒）—— 这是历史，不是今天的成本"
                  % (mg.get("window_h", 0), mg.get("batch_last"),
                     mg.get("all_cost_n") or 0, mg.get("all_median_sec")))
        else:
            _fr = ("%.1f%%" % mg["fail_rate"]) if mg.get("fail_rate") is not None else "无样本"
            print("  迁移      窗口 %gh 内 OK %d / FAIL %d（失败率 %s），单部中位 %s 秒"
                  "（均值 %s / p90 %s，n=%d，来源 %s%s）"
                  % (mg.get("window_h", 0), mg["ok"], mg["fail"], _fr,
                     mg["median_sec"], mg["mean_sec"], mg["p90_sec"], mg["cost_n"],
                     mg["cost_src"],
                     "，累计 %.2f 小时" % mg["total_h"] if mg.get("total_h") else ""))
        if mg["cost_src"] == "wallclock":
            print("  单部成本  日志里没有 elapsed=，已回落到墙钟差 —— 批量同秒写会失真，先查生产方")
        elif mg["cost_src"] == "none" and not mg.get("stale"):
            print("  单部成本  窗口内没有可用的成本样本（无数据 ≠ 0 秒）")
        if mg["top_reasons"]:
            print("  失败原因  " + "; ".join("%s×%d" % (k[:28], v) for k, v in mg["top_reasons"]))
    if ig:
        if ig.get("error"):
            print("  失败率    读不到上传台账（%s）：%s"
                  % (ig.get("source") or "-", ig["error"]))
        elif ig.get("attempts"):
            _rs = " ".join("%s×%d" % (k[:24], v) for k, v in ig.get("top_reasons") or [])
            print("  失败率    入库上传 %d 次：OK %d / FAIL %d = %.1f%%（窗口 %gh%s）"
                  "  来源 upload_health.jsonl"
                  % (ig["attempts"], ig["ok"], ig["fail"], ig["fail_rate"],
                     ig.get("window_h", 0), "；" + _rs if _rs else ""))
        else:
            print("  失败率    窗口 %gh 内没有上传样本（无数据 ≠ 0%%）" % ig.get("window_h", 0))
        # E627：把「还在发生」的单列一行，别让 24h 的历史失败当现状指挥复盘。
        if ig.get("live_window_h"):
            if ig.get("live_error"):
                print("  当下失败  近 %gh 读不到：%s" % (ig["live_window_h"], ig["live_error"]))
            elif ig.get("live_attempts"):
                _lr = " ".join("%s×%d" % (k[:24], v)
                               for k, v in ig.get("live_top_reasons") or [])
                print("  当下失败  近 %gh：%d 次 / 失败 %d = %s%%（%s；%s）"
                      % (ig["live_window_h"], ig["live_attempts"], ig["live_fail"],
                         ("%.1f" % ig["live_fail_rate"]) if ig["live_fail_rate"] is not None else "无样本",
                         ig.get("basis", "?"), _lr or "无原因"))
            else:
                print("  当下失败  近 %gh 无上传样本（无数据 ≠ 0%%）" % ig["live_window_h"])
    if ct:
        detail = ""
        if ct.get("lag") is not None:
            detail = "（相等 %d / 滞后 %d / 真不一致 %d%s）" % (
                ct["equal"], ct["lag"], ct["mismatch"],
                "，无法解析 %d" % ct["unknown"] if ct.get("unknown") else "")
        fold = ""
        if ct.get("folded", {}).get("mismatch"):
            fold = "；窗口外 %d 次已折叠（真不一致 %d，最近一次 %s）" % (
                ct["folded"]["samples"], ct["folded"]["mismatch"],
                ct["folded"].get("last_mismatch") or "未知")
        if ct.get("window_fallback"):
            fold += "；窗口 %gh 内 0 次采样，已退回全量（最新 %s 小时前）" % (
                ct.get("window_h") or 0, ct.get("stale_h"))
        print("  契约      %d 次采样，C1 相等率 %s%%%s%s%s"
              % (ct["samples"], ct["equal_ratio"], detail,
                 "，来源 %s" % os.path.relpath(ct["source"], "/opt/embytg")
                 if ct.get("source") else "", fold))
    if al:
        lv = " ".join("%s %d" % (k, v) for k, v in al.get("by_level") or []) or "-"
        print("  告警 24h  %d 条（送达 %d / 去重 %d）%s；类型 %s"
              % (al["last24h"], al.get("sent", al["last24h"]), al.get("deduped", 0),
                 lv, al["by_kind"]))
    if gt:
        _fr = ("%.0f%%" % gt["fix_like_ratio"]) if gt.get("fix_like_ratio") is not None else "无样本"
        print("  提交      %d 条，其中 fix/revert %d 条（%s；比例高说明在还债，不是在加功能）"
              % (gt["commits"], gt["fix_like"], _fr))
    return 0


if __name__ == "__main__":
    sys.exit(main())
