#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""self_audit.py —— 每日自审：把自己的日志变成「改进清单」

用户 2026-11-10：「你需要想办法自醒……全靠脚本可能靠不住，你每天应该还有一个任务，
就是优化自己手里的脚本，提高自己的效率，让自己越来越强大。」

它读自己的运行痕迹，回答三个问题：
  1. **哪里在漏**：成功率、失败原因分布（HTTP 404 / 无此剧 / 超时 / 预算拦截）
  2. **哪里在磨**：每轮耗时、单集下载速度、重复劳动（同一集反复失败）
  3. **该先修什么**：按「影响 × 频次 ÷ 成本」出 Top-5 清单，落到 `.self_backlog.json`

输出：
  - `pipeline/logs/self_review_<date>.md`（当天自审报告）
  - `pipeline/.self_backlog.json`（带优先级的待办，autoops 每轮读一次提示）

只读日志，不改任何生产状态。
"""
import argparse
import collections
import json
import os
import re
import statistics
import subprocess
import time

HERE = os.path.dirname(os.path.abspath(__file__))
LOGS = os.path.join(HERE, "logs")
OUT_MD = os.path.join(LOGS, "self_review_%s.md" % time.strftime("%Y%m%d"))
BACKLOG = os.path.join(HERE, ".self_backlog.json")
# 单槽多久没产出算「空转」（小时）。env 可覆盖，不写死。
IDLE_LANE_H = float(os.environ.get("SELF_IDLE_LANE_H", "6"))


def tail_jsonl(name, n=5000):
    p = os.path.join(LOGS, name)
    out = []
    if not os.path.exists(p):
        return out
    for line in open(p, encoding="utf-8", errors="ignore").read().strip().splitlines()[-n:]:
        try:
            out.append(json.loads(line))
        except Exception:                                          # noqa: BLE001
            pass
    return out


def classify(tail):
    if not tail:
        return "未知"
    # 新：source_pull 的机器标记优先（2026-11-11）。此前 no_source 的 tail
    # 里带有多源搜索的 "HTTP Error 404"，被误判成 404，导致改进清单指向错方向。
    if "RESULT=no_source_series" in tail:
        return "源没有这部剧（整部不在任何源 → 需 TG 补源）"
    if "RESULT=no_source_episode" in tail:
        return "无源可提供（源有剧但缺这一集 → 需 TG 补源）"
    if "RESULT=direct_link_fail" in tail:
        return "源直链 404（元数据在、文件不在）"
    if "RESULT=budget_blocked" in tail:
        return "被预算闸门拦下"
    if "没有源提供这一集" in tail or "没有源提供" in tail:
        return "无源可提供（源有剧但缺这一集 → 需 TG 补源）"
    if "无此剧" in tail:
        return "源没有这部剧（整部不在任何源 → 需 TG 补源）"
    if "所有源都失败（直链不可用）" in tail:
        return "源直链 404（元数据在、文件不在）"
    if "HTTP Error 404" in tail:
        return "源直链 404（元数据在、文件不在）"
    if "HTTP Error 401" in tail or "HTTP Error 403" in tail:
        return "鉴权失效/被封"
    if "无 E" in tail:
        return "源该季缺这一集"
    if "超限" in tail:
        return "被预算闸门拦下"
    if "搜索失败" in tail:
        return "源搜索接口异常"
    if "timeout" in tail.lower() or "timed out" in tail.lower():
        return "超时"
    return "其它"


def review(days=7):
    """7 天回归复查：指标趋势 + 这段时间改过哪些脚本（验证"进化"是否真的有效）

    2026-11-18：指标从「成功率」换成「次/集」（quota_history 口径）。

    2026-12-04：**不再从 self_review_*.md 里正则抓数**。那行是「N 天共落地 X 集」的
    **滚动 7 天均值**，被当成「逐日值」打印 → 12-03 实际 6.96 的那天显示 12.4，
    还得出「8.09 → 12.44（+4.35）恶化」的假结论（其实是旧事故被滚进均值）。
    现在直接读 quota_history.jsonl —— 一天一行、口径唯一，partial 日单独标注且
    不参与"最新 vs 此前"的比较。
    """
    import quota_history as Q
    rows = [r for r in Q.load_hist() if r.get("day")][-days:]
    print("== 改进有效性复查（近 %d 天）==" % days)
    if len(rows) >= 2:
        full = [r for r in rows if r.get("per_ep") and not r.get("partial")]
        print("  逐日（次/集，* = 当天未结束）："
              + "  ".join("%s=%.2f(%d集)%s"
                          % (str(r["day"])[5:], r["per_ep"], int(r.get("episodes") or 0),
                             "*" if r.get("partial") else "")
                          for r in rows if r.get("per_ep")))
        if len(full) >= 2:
            prev = full[:-1]
            base = sum(float(r["per_ep"]) for r in prev) / len(prev)
            last = float(full[-1]["per_ep"])
            print("  最新完整日 %s：%.2f vs 此前完整日均值 %.2f → %s"
                  % (full[-1]["day"], last, base,
                     "改善" if last < base else "变差"))
    else:
        print("  快照不足（至少两天 quota_history 才能比）")
    try:
        out = subprocess.run(["git", "-C", "/opt/embytg", "log",
                              "--since=%d.days" % days, "--pretty=%h %ad %s",
                              "--date=format:%m-%d %H:%M", "--", "pipeline/*.py"],
                             capture_output=True, text=True, timeout=60).stdout.strip()
        lines = out.splitlines()
        print("  期间脚本改动 %d 次（最近 6 条）：" % len(lines))
        for l in lines[:6]:
            print("    " + l[:96])
    except Exception as e:                                         # noqa: BLE001
        print("  git 查询失败：%s" % str(e)[:50])
    return 0


from src_guard import is_dead_connect as _is_dead_connect   # 唯一口径在审计写入方


def source_health(reqs):
    """按源汇总请求/成功率。`dead` = 本地没建连的行（status=0 且 dur_ms=0）。

    2026-12-13（E558）：以前把死连接算进分母，yuntv 24h 106 行里 99 行是
    DNS/连接被拒（源站一次都没收到），却被写成"请求 106 次、可用率 0%"——
    把本地网络故障记在源站头上，进而误导"换源/停源"的决策。现在 n 只数真的
    发出的请求，dead 单列：dead 高且 n 小 = 我们这边连不上，不是源挂了。
    """
    per_host = collections.defaultdict(lambda: [0, 0, 0.0, 0, 0])
    for r in reqs:
        h = r.get("label") or r.get("host")
        st = r.get("status") or 0
        dur = r.get("dur_ms") or 0
        if _is_dead_connect(r):
            per_host[h][4] += 1        # dead：本地未建连（源站没收到），只留痕
            continue
        per_host[h][0] += 1
        if 200 <= st < 300:
            per_host[h][1] += 1
        if st == 404:
            per_host[h][3] += 1        # 缺片：源没这部剧，不是源故障
        per_host[h][2] += dur / 1000.0
    # rate = 含 404 的原始成功率；rate_ok = 剔除 404 后的"源可用率"（判故障用）
    return {h: {"n": v[0], "ok": v[1], "miss": v[3], "dead": v[4],
                "rate": round(v[1] * 100.0 / v[0], 1) if v[0] else 0,
                "rate_ok": round(v[1] * 100.0 / max(1, v[0] - v[3]), 1) if v[0] else 0,
                "avg_ms": round(v[2] * 1000 / v[0]) if v[0] else 0}
            for h, v in per_host.items()}


def ep_id_human(video_id):
    """把两种历史失败键格式变成人可读的一行（报表要点名到具体集）。

    `tv|id:37270|(1, 2)|1080p` / `fill-ep:49294:S1:E5` → `tmdb37270 S01E02`。
    解析不了就原样返回（宁可难看，不要丢条目）。
    """
    try:
        import gha_state as _GS
        ident = _GS.parse_ep_identity(video_id)
        if ident:
            return "tmdb%d S%02dE%02d" % ident
    except Exception:                                          # noqa: BLE001
        pass
    return str(video_id or "?")


def ep_fail_breakdown(ep_fail, now=None):
    """把按集失败表按「原因类别 × 退避阶梯」拆开 —— 报表与改进清单的**唯一判据**。

    两次踩过的坑，都是把不同性质的东西数在一起，导致清单指错方向：
      · 2026-11-19（类别维度）：upload_failed（我方 TG 上传抖动）被写成「源站缺片」。
      · 2026-12-14（时间维度）：只要 `next_check` 没到期就数进「源站缺片退避」，
        于是刚失败 1~2 次、冷却 1 天的**正常重试**每天把这条抬到 P1（505/622/62/37），
        建议「标 DEAD 60 天」—— 正确做法是等它自己升级。
    长期与否只认退避阶梯本身（`gha_state.ep_cool_days`），不另定阈值：
    冷却天数 >= `EP_FAIL_LONG_DAYS`（默认 3 天，env 可覆盖）才算长期缺片。
    """
    import gha_state as _GS
    now = time.time() if now is None else now
    cooling = [k for k, v in (ep_fail or {}).items()
               if isinstance(v, dict) and now < float(v.get("next_check") or 0)]
    cls_of = {k: _GS.ep_fail_class((ep_fail.get(k) or {}).get("reason")) for k in cooling}
    src = [k for k in cooling if cls_of.get(k) == "src"]
    slow = [k for k in cooling if cls_of.get(k) == "slow"]
    ours = [k for k in cooling if k not in set(src) and k not in set(slow)]

    def _cool_days_of(k):
        r = ep_fail.get(k) or {}
        try:
            n = int(r.get("fails_cls") or r.get("fails") or 0)
        except (TypeError, ValueError):
            n = 0
        try:
            return float(_GS.ep_cool_days(n))
        except Exception:                                          # noqa: BLE001
            return 0.0

    long_days = float(_GS.EP_FAIL_LONG_DAYS)
    src_long = [k for k in src if _cool_days_of(k) >= long_days]
    src_short = [k for k in src if k not in set(src_long)]
    return {"cooling": cooling, "cls_of": cls_of, "src": src, "slow": slow,
            "ours": ours, "src_long": src_long, "src_short": src_short,
            "long_days": long_days}


def ep_long_backlog(rep_ep_fail):
    """长期缺片才派 P1 活，且点名到集；短退避再多也不派（会自愈）。

    阈值 `EMBYTG_SELF_AUDIT_LONG_MIN`（默认 5）。返回 None = 无此项。
    """
    n_long = int(rep_ep_fail.get("cooling_src_long") or 0)
    if n_long < int(os.environ.get("EMBYTG_SELF_AUDIT_LONG_MIN") or 5):
        return None
    names = "、".join(ep_id_human(k) for k in (rep_ep_fail.get("long_items") or [])[:5]) or "—"
    return {"p": 1,
            "item": "%d 集在**源站缺片长期退避**里（另有 %d 集短退避=正常重试）"
                    % (n_long, int(rep_ep_fail.get("cooling_src_short") or 0)),
            "why": "冷却已按阶梯拉到 >=%.0f 天：这些集在多个冷却周期都下不动，再撞只是烧配额。"
                   "点名：%s" % (float(rep_ep_fail.get("long_days") or 3), names),
            "fix": "逐条先在源站复核该集是 404 缺片还是路径/画质选错（src_guard 点名搜）；"
                   "确认源站真没有才标 DEAD（60 天），有片则换源重试。短退避不要动",
            "cost": "小"}


def src_latency_ordering_present(src=None):
    """慢源后置是否真的在排序里（判据与实现同源，避免清单指向已完成的事）。

    2026-11-25 起 `gha_state.eligible_sources()` 的排序键第三位是
    `slow = 1 if lat_ms >= SRC_SLOW_MS`；`src_guard.order()` 同口径。
    这里读那段源码做判断：**被回退/重写掉时清单会自动重新派活**，
    不需要在文档里再抄一份「已实现」的结论（抄了必然漂）。
    """
    if src is None:
        try:
            import inspect
            import gha_state as _GS
            src = inspect.getsource(_GS.eligible_sources)
        except Exception:                                          # noqa: BLE001
            return True      # 读不到就别派活（宁可少报，不制造重复劳动）
    return ("lat_ms" in src) and ("slow" in src)


def lane_util(window_days=7, idle_h=None):
    """每槽产出与空转（2026-12-17 自省加）。

    旧版 self_audit 完全没有「按槽」视角：2026-12-16~17 slot4 的账号实测
    0.05MB/s 被 SLOW_SLOT_SKIP 让路、slot5 被「双 IP 闸」拒绝，整槽 0 产出
    连续 1~2 天，而自审仍报「一切正常」——只有人去翻 node2 的 runner.log /
    slow_slot.err 才发现。丢的不是一集，是一整条车道。

    这里用 upload_health.jsonl 的 (slot, ts) 算每槽最后一次成功落盘；声明
    车道来自 config/nodes.json（唯一真源，加机器自动出现）。超过 idle_h
    小时无产出即标空转，让「丢失的产能」变成机器报的增量违例。只读，不改状态。
    """
    ilh = IDLE_LANE_H if idle_h is None else idle_h
    cutoff = time.time() - window_days * 86400
    agg = {}                       # slot -> [ok, last_ts, bytes]
    for r in tail_jsonl("upload_health.jsonl", 20000):
        if r.get("result") != "ok":
            continue
        try:
            slot = int(r.get("slot") or 0)
            ts = float(r.get("ts") or 0)
        except Exception:                                      # noqa: BLE001
            continue
        if slot <= 0 or ts < cutoff:
            continue
        a = agg.setdefault(slot, [0, 0.0, 0])
        a[0] += 1
        a[1] = max(a[1], ts)
        a[2] += int(r.get("bytes") or 0)
    declared = []
    try:
        nd = json.load(open(os.path.join(HERE, "config", "nodes.json"), encoding="utf-8"))
        for n in nd.get("nodes", []):
            if n.get("offline") or n.get("retired"):
                continue
            if isinstance(n.get("lanes"), list):
                declared.extend(int(x) for x in n["lanes"])
    except Exception:                                          # noqa: BLE001
        declared = sorted(agg)
    declared = sorted(set(declared) | set(agg))
    now = time.time()
    out = []
    for slot in declared:
        ok, last, b = agg.get(slot, [0, 0.0, 0])
        ago_h = round((now - last) / 3600.0, 1) if last else None
        idle = (last == 0.0) or ((now - last) / 3600.0 > ilh)
        out.append({"slot": slot, "ok": ok, "bytes_gb": round(b / 1e9, 1),
                    "last_ago_h": ago_h, "idle": bool(idle)})
    out.sort(key=lambda x: x["slot"])
    return out


def failure_reasons_line(e):
    """失败原因正文行：今日窗 + 累计窗同源并排，历史窗不许冒充当日判断（E633）。

    2026-12-15：正文原来只渲染 `by_reason`（全表 463 条累计，
    source_download_failed ×168 / source_too_slow ×90 / upload_failed ×89...），
    而下方改进清单用 `by_reason_today`（今日 38 条，
    source_too_slow ×12 / download_throttled ×9 / source_preflight_not_video ×7）。
    同一事实两把尺子（M57，E627/E560 同族）：照正文会把「换源」当今日主病，
    真病其实是慢号/限流。两窗都给出并标明口径与分母，读者自己看差异。
    缺今日字段时只出累计（兼容旧账本），两窗都空返回 None（正文不打印）。
    """
    parts = []
    _today = e.get("by_reason_today") or []
    if _today:
        parts.append("今日 %s 条：%s" % (
            e.get("today", 0),
            "；".join("%s ×%d" % (r, n) for r, n in _today)))
    _cum = e.get("by_reason") or []
    if _cum:
        parts.append("累计 %s 条：%s" % (
            e.get("total", 0),
            "；".join("%s ×%d" % (r, n) for r, n in _cum)))
    return "- 失败原因：" + " | ".join(parts) if parts else None


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--window-days", type=int, default=7)
    ap.add_argument("--review", action="store_true", help="只看 7 天改进有效性")
    a = ap.parse_args()
    if a.review:
        return review(a.window_days)
    cutoff = time.time() - a.window_days * 86400
    rep = {"ts": time.strftime("%F %T"), "window_days": a.window_days}

    # ---- 1) 入库产能（真源：logs/quota_history.jsonl） ----
    # 2026-11-18（自省）：原来这里读 autoingest.log 里「带 ok 字段的尝试」算成功率。
    # 但 autoingest.py --loop 已随 GHA 链路退役（ps 无进程、cron 无条目），
    # 实测 7 天窗口 tries=0 / success_rate=None —— 这一节每天都是空的，
    # 等于**监控指着退役链路**（AGENTS.md §7.8.6 的同一类错误：文档改了、判据没改）。
    #
    # 现在改读 quota_history.jsonl（daily_ops 每轮刷新，一天一行，tg.db 记账派生）：
    #   episodes = 当日落地集数，requests = 当日源请求数，
    #   per_ep   = 每集消耗请求数 —— 这才是 AGENTS.md §0.2 定的产能第一指标。
    prod_rows = []
    qh = os.path.join(LOGS, "quota_history.jsonl")
    if os.path.exists(qh):
        for line in open(qh, encoding="utf-8", errors="ignore"):
            try:
                r = json.loads(line)
            except Exception:                                      # noqa: BLE001
                continue
            if r.get("day") and ts2epoch(str(r["day"]) + " 00:00:00") >= cutoff - 86400:
                prod_rows.append(r)
    prod_rows.sort(key=lambda r: str(r.get("day")))
    full = [r for r in prod_rows if not r.get("partial")]
    ep_sum = sum(int(r.get("episodes") or 0) for r in prod_rows)
    req_sum = sum(int(r.get("requests") or 0) for r in prod_rows)
    rep["prod"] = {
        "days": len(prod_rows),
        "episodes": ep_sum,
        "requests": req_sum,
        "per_ep": round(req_sum / ep_sum, 2) if ep_sum else None,
        # 只拿「完整日」算基线：当天 partial 会把 per_ep 拉偏（请求已发、集还没落完）
        "full_days": len(full),
        "full_per_ep": (round(sum(int(r["requests"]) for r in full)
                              / max(1, sum(int(r["episodes"]) for r in full)), 2)
                        if full and sum(int(r["episodes"]) for r in full) else None),
        "today": (prod_rows[-1] if prod_rows else {}),
    }
    # autoingest.log 仍在写（duplicate / skip 事件由 gha_next3 打），只取事件计数
    ing_all = [r for r in tail_jsonl("autoingest.log") if ts2epoch(r.get("ts", "")) >= cutoff]
    skipped = [r for r in ing_all if "ok" not in r]
    dup_n = len([r for r in skipped if r.get("event") == "duplicate"])
    rep["ingest"] = {
        "episodes": ep_sum, "requests": req_sum, "per_ep": rep["prod"]["per_ep"],
        "duplicate": dup_n,
        # 每落地 1 集付出的 duplicate 扫描条数（§0.2 的 KPI，越低越好）
        "dup_per_ep": round(dup_n / ep_sum, 3) if ep_sum else None,
        "non_attempt": len(skipped),
    }
    rep["non_attempt_events"] = collections.Counter(
        (r.get("event") or "?") + ("/" + str(r.get("reason")) if r.get("reason") else "")
        for r in skipped).most_common(6)
    rep["fail_causes"] = []       # 失败原因已由 quota_history.queue.reasons 体现（见 §4）

    # ---- 2) 源服健康 ----
    reqs = [r for r in tail_jsonl("source_requests.log", 20000) if ts2epoch(r.get("ts", "")) >= cutoff]
    rep["sources"] = source_health(reqs)

    # ---- 2b) 每槽产出 / 空转（2026-12-17 自省加，补上「按槽」盲区） ----
    rep["lanes"] = lane_util(a.window_days)

    # ---- 3) 巡检/自愈 ----
    cycles = [r for r in tail_jsonl("autoops_audit.jsonl", 20000)
              if r.get("kind") == "cycle" and ts2epoch(r.get("ts", "")) >= cutoff]
    actions = [r for r in tail_jsonl("autoops_audit.jsonl", 20000)
               if r.get("kind") == "action" and ts2epoch(r.get("ts", "")) >= cutoff]
    rep["ops"] = {"cycles": len(cycles), "actions": len(actions),
                  "avg_sec": round(statistics.mean([c.get("dur", 0) for c in cycles]), 1) if cycles else 0,
                  "findings": collections.Counter(
                      c for r in cycles
                      for c in (r.get("findings") if isinstance(r.get("findings"), list) else [])).most_common(6),
                  "findings_total": sum(r.get("findings") for r in cycles
                                        if isinstance(r.get("findings"), int))}

    # ---- 4) 失败记忆（真源：.gha_ep_fail.json） ----
    # 2026-11-18（自省）：原来读 `.autoingest_failed.json` —— 那是 autoingest.py 的表，
    # 随 GHA 链路退役后**冻结在 2026-11-15**，永远 43 条。于是 P1「43 个死集反复失败」
    # 连续几天挂在改进清单上，指向一个没人再跑的文件，真问题反而看不见（§7.8.6 同一类）。
    #
    # 现在读 live 的按集退避表（gha_state.record_episode_failure 写、gha_next3 落 claim 前读）：
    #   total     = 表内条数
    #   cooling   = next_check 未到期（正在退避，本来就不该被领 —— 不领才是对的）
    #   today     = 今天又失败过（退避到期后又撞了一次 → 该换源/换画质，不是再等一天）
    #   by_reason = 原因分布：upload_failed 找 runner，source_* 找源站
    ep_fail = {}
    try:
        ep_fail = json.load(open(os.path.join(HERE, ".gha_ep_fail.json"), encoding="utf-8"))
    except Exception:                                              # noqa: BLE001
        ep_fail = {}
    _now = time.time()
    _today = time.strftime("%Y-%m-%d")
    _b = ep_fail_breakdown(ep_fail, _now)
    _cooling = _b["cooling"]
    _cls_of = _b["cls_of"]
    _cool_src = _b["src"]
    _cool_slow = _b["slow"]
    _cool_ours = _b["ours"]
    _cool_src_long = _b["src_long"]
    _cool_src_short = _b["src_short"]
    _today_fail = [k for k, v in ep_fail.items()
                   if isinstance(v, dict)
                   and time.strftime("%Y-%m-%d", time.localtime(float(v.get("last") or 0))) == _today]
    legacy_n = 0
    try:
        legacy_n = len(json.load(open(os.path.join(HERE, ".autoingest_failed.json"),
                                      encoding="utf-8")))
    except Exception:                                              # noqa: BLE001
        pass
    rep["ep_fail"] = {
        "total": len(ep_fail), "cooling": len(_cooling), "today": len(_today_fail),
        "cooling_src": len(_cool_src), "cooling_slow": len(_cool_slow),
        "cooling_ours": len(_cool_ours),
        # 2026-12-14：比例分开报 —— 短退避是正常重试，长期才是缺口
        "cooling_src_long": len(_cool_src_long),
        "cooling_src_short": len(_cool_src_short),
        "long_days": float(_b["long_days"]),
        "long_items": sorted(_cool_src_long)[:8],
        "by_reason": collections.Counter(
            str(v.get("reason") or "?")[:40] for v in ep_fail.values()
            if isinstance(v, dict)).most_common(5),
        # 今日新增失败的原因要单独统计：全表分布会被历史条目带偏（改进清单要能指向当天的病）
        "by_reason_today": collections.Counter(
            str((ep_fail.get(k) or {}).get("reason") or "?")[:40] for k in _today_fail).most_common(5),
        "legacy_retired": legacy_n,     # 退役链路的旧表，只做留痕，不再派活
    }
    # 队列停泊原因（quota_history 当日行）：no_source / series_complete / fill_ep_present
    _q = (rep["prod"]["today"] or {}).get("queue") or {}
    rep["parked"] = {
        "total": _q.get("total"), "parked": _q.get("parked"),
        "top": sorted((_q.get("reasons") or {}).items(), key=lambda x: -x[1])[:5],
    }

    # ---- 5) 改进清单（影响 × 频次 ÷ 成本） ----
    bl = []
    _per_ep = rep["prod"]["per_ep"]
    # 2026-12-04：次/集 高时必须直接说清贵在哪一段，否则清单只会写
    # 「先量化搜索/列集占比」—— 而这个量化本身以前是错的（ParentId 列集被算进 other）。
    _t0 = rep["prod"].get("today") or {}
    _req_tot = int(_t0.get("requests") or 0)
    _shr = {k: (int(_t0.get(k) or 0) * 100.0 / _req_tot if _req_tot else 0)
            for k in ("search", "episodes_req", "catalog", "media")}
    _split = ("今日 %d 次请求拆分：搜索 %d（%.0f%%）/ 列集 %d（%.0f%%，其中 ParentId 改写 %s）/ "
              "目录 %d / 下载 %d"
              % (_req_tot, _t0.get("search") or 0, _shr["search"],
                 _t0.get("episodes_req") or 0, _shr["episodes_req"],
                 _t0.get("ep_listing", "?"), _t0.get("catalog") or 0,
                 _t0.get("media") or 0)) if _req_tot else ""
    _advice = ("搜索占 %.0f%% → 用 cache/source_catalog 的 tmdb→源 索引把新剧发现"
               "从「每剧 4.3 个源改名搜」降到 1 个点名源直取" % _shr["search"]) \
        if _shr["search"] >= 45 else \
        ("列集占 %.0f%% → 同一部剧多集/多 lane 复用同一份列集结果（_ep_get 已有 24h 缓存，"
         "查为何没命中）" % _shr["episodes_req"]) \
        if _shr["episodes_req"] >= 35 else \
        ("目录分页占 %.0f%% → 目录（StartIndex 分页）只服务 new 队列，按天错峰即可"
         % _shr["catalog"]) if _shr["catalog"] >= 15 else "按拆分看最大那段"
    if _per_ep is not None and _per_ep > 15:
        bl.append({"p": 1, "item": "每集消耗 %.1f 次源请求（>15，配额被烧穿）" % _per_ep,
                   "why": "%d 集烧了 %d 次请求；配额是硬顶，次/集 高就是白烧。%s"
                          % (rep["prod"]["episodes"], rep["prod"]["requests"], _split),
                   "fix": _advice,
                   "cost": "中"})
    elif _per_ep is not None and _per_ep > 8:
        bl.append({"p": 2, "item": "每集消耗 %.1f 次源请求（目标 ≤5）" % _per_ep,
                   "why": "配额约 1950 次/天 → 次/集 决定日产能上限；当前 %d 集/7 天。%s"
                          % (rep["prod"]["episodes"], _split),
                   "fix": _advice,
                   "cost": "中"})
    # 2026-12-14：**只对「长期」派活**，且点名到集（判据在 ep_long_backlog 单处）。
    _long_item = ep_long_backlog(rep["ep_fail"])
    if _long_item:
        bl.append(_long_item)
    if rep["ep_fail"].get("cooling_slow", 0) >= 3:
        _n_slow = rep["ep_fail"]["cooling_slow"]
        bl.append({"p": 1 if _n_slow >= 10 else 2,
                   "item": "%d 集因**源站太慢**退避（文件在，不是缺片）" % _n_slow,
                   "why": "下载速度低于 TG_MIN_DOWNLOAD_MBPS 被速度闸掐断；罚的应该是源"
                          "（download_fails 降额 + 10min 冷却），集本身换个源就能下",
                   "fix": "已按 slow 档 1h→2h→4h（6h 封顶）重试；同一集连续慢 "
                          "EP_FAIL_SLOW_HARD 次才转长退避。反复出现就看 runner 日志 "
                          "SOURCE_TOO_SLOW 的源名分布（多半是夜间带宽或某个慢源被反复选中）",
                   "cost": "小"})
    if rep["ep_fail"].get("cooling_ours", 0) >= 10:
        bl.append({"p": 1, "item": "%d 集在**我方失败**退避里（上传/会话，不是源站缺片）"
                               % rep["ep_fail"]["cooling_ours"],
                   "why": "这些集源站有片，是上传/收尾环节失败被冷却；长期封禁等于白丢产能",
                   "fix": "看 runner 的 upload 日志与 TG 通道健康；这类退避已限 ≤6h",
                   "cost": "小"})
    if rep["ep_fail"]["today"] >= 3:
        bl.append({"p": 2, "item": "今日 %d 集新进失败记忆" % rep["ep_fail"]["today"],
                   "why": "原因：" + "；".join("%s ×%d" % (r, n)
                                              for r, n in rep["ep_fail"]["by_reason_today"][:3]),
                   "fix": "upload_failed→看 runner 日志/orphan_finish；source_*→换源",
                   "cost": "小"})
    slow = [h for h, v in rep["sources"].items() if v["avg_ms"] > 3000]
    # 2026-12-14（自省）：**改进清单不许指向已经存在的机制。** 这条从 12-11 起
    # 每天重复「在 src_guard 里按 avg 延迟加权排序（慢源后置）」，可它 2026-11-25
    # 就上线了：`gha_state.eligible_sources()` 的排序键第三位就是
    # `slow = 1 if lat_ms >= SRC_SLOW_MS`（EMA 由 charge_guard 落盘、跨日保留），
    # `src_guard.order()` 同口径。照着这条「再实现一遍」只会改坏现有排序。
    # 判据与代码同源：先读那段的实现，确实没有才派活（被回退时会自动重新出现）。
    if slow and not src_latency_ordering_present():
        bl.append({"p": 2, "item": "源响应慢：%s（且慢源后置未实现）" % ",".join(slow[:3]),
                   "why": "平均 > 3s，拖慢整条入库链；eligible_sources 里没有按延迟排序",
                   "fix": "在 gha_state.eligible_sources / src_guard.order 的排序键加 lat_ms，"
                          "阈值用 SRC_SLOW_MS（env 可覆盖）；先跑单测再上生产",
                   "cost": "小"})
    lowsrc = [h for h, v in rep["sources"].items()
              if v["n"] - v.get("miss", 0) >= 5 and v.get("rate_ok", v["rate"]) < 50]
    if lowsrc:
        bl.append({"p": 2, "item": "源成功率低：%s" % ",".join(lowsrc[:3]),
                   "why": "剔除 404 缺片后仍低于 50%（鉴权/限流/路径）",
                   "fix": "逐个确认 401 换 token；连续失败加长熔断",
                   "cost": "中"})
    # 2026-12-17（自省）：**按槽空转必须进清单**。以前自审只有「整体产能」，
    # 一整条车道停摆（慢号让路 / 双 IP 闸 / 掉线）会被其它槽的平均数盖住。
    # 空转 >24h 记 P1（丢整槽产能），6~24h 记 P2；声明自 config/nodes.json。
    _idle = [x for x in rep.get("lanes", []) if x.get("idle")]
    if _idle:
        _idle.sort(key=lambda x: (x.get("last_ago_h") is not None, x.get("last_ago_h") or 0))
        _worst = _idle[0]
        _names = "、".join("slot%d(%s)" % (x["slot"],
                          ("%.1fh" % x["last_ago_h"]) if x["last_ago_h"] is not None else "0 产出")
                          for x in _idle)
        bl.append({"p": 1 if (_worst["last_ago_h"] is None or _worst["last_ago_h"] > 24) else 2,
                   "item": "车道空转：%s（最后一次成功落盘距今已超 %.0fh）" % (_names, IDLE_LANE_H),
                   "why": "整槽 0 产出被其它槽的平均数掩盖。常见原因：慢号让路(SLOW_SLOT_SKIP)、"
                          "双 IP 闸(GUARD_BLOCK)、lane 掉线。丢的是一整条车道不是一集",
                   "fix": "去该 node 看 logs/runner.log、slow_slot.err、start_lane.out：慢号换号或持续让路、"
                          "guard 复位/确认租约归属、掉线用 lane_keeper 拉起；慢号属账号资产问题需换号或补号",
                   "cost": "小"})
    if not bl:
        bl.append({"p": 3, "item": "本轮无高优先级问题",
                   "why": "成功率与源健康都在阈值内",
                   "fix": "继续扩展覆盖面（TODB 覆盖率盘点），或压缩单集平均耗时",
                   "cost": "中"})
    # 2026-12-09（递归自省）：`verify_improvements.py --feed` 把「改过的判据又长回去了」
    # 写进本文件的 `improvements` 段；而这里原来是**整文件覆盖** —— 每天 09:15 就把回归
    # 清单静默抹掉（E144 同一形状：状态住在会被每日重置的文件里，rm 一次只该丢用量、
    # 不该丢规则）。现在保留并置顶：验出来的回归必须先于当天新发现的问题。
    try:
        _old = json.load(open(BACKLOG, encoding="utf-8"))
    except Exception:                                          # noqa: BLE001
        _old = {}
    _imp = _old.get("improvements") or []
    for x in reversed(_imp):
        bl.insert(0, {"p": 1 if x.get("prio") == "P1" else 2,
                      "item": "[回归] %s" % (x.get("id") or ""),
                      "why": (x.get("why") or "")[:160],
                      "fix": (x.get("how") or "")[:160],
                      "cost": "小"})
    rep["improvements"] = _imp
    if _old.get("improvements_ts"):
        rep["improvements_ts"] = _old["improvements_ts"]
    bl.sort(key=lambda x: x["p"])
    rep["backlog"] = bl
    json.dump(rep, open(BACKLOG, "w", encoding="utf-8"), ensure_ascii=False, indent=1)

    # ---- 输出 ----
    lines = ["# 自审报告 %s（近 %d 天）" % (rep["ts"], a.window_days), ""]
    i = rep["ingest"]
    p = rep["prod"]
    lines.append("## 入库（真源 quota_history）")
    lines.append("- %d 天共落地 **%d 集**，烧 %d 次源请求，**%.2f 次/集**（目标 ≤5）"
                 % (p["days"], p["episodes"], p["requests"], p["per_ep"] or 0))
    if p.get("full_per_ep") is not None:
        lines.append("- 完整日基线 **%.2f 次/集**（%d 天；当天 partial 不计）"
                     % (p["full_per_ep"], p["full_days"]))
    t = p.get("today") or {}
    if t:
        lines.append("- 今天：%s 集 / %s 次请求 / %s 次每集%s"
                     % (t.get("episodes"), t.get("requests"), t.get("per_ep"),
                        "（未结束）" if t.get("partial") else ""))
        # 2026-12-04：次/集 高时必须能拆开看是"搜索贵"还是"列集贵"。
        # 旧口径把 ParentId 列集算进 other，导致改进清单连续几天指错方向。
        if t.get("ep_shows") is not None or t.get("catalog") is not None:
            lines.append("- 今日请求拆分：搜索 %s / 列集 %s（/Shows %s + ParentId %s）/ "
                         "目录 %s / 下载 %s / 其它 %s"
                         % (t.get("search"), t.get("episodes_req"),
                            t.get("ep_shows", "?"), t.get("ep_listing", "?"),
                            t.get("catalog", "?"), t.get("media", "?"), t.get("other")))
    lines.append("- duplicate %d 条 → **%.2f 条/集**（§0.2 产能比，越低越好）"
                 % (i["duplicate"], i["dup_per_ep"] or 0))
    if i.get("non_attempt"):
        lines.append("- 非尝试事件 %d 条：%s"
                     % (i["non_attempt"], "；".join("%s ×%d" % (k, v) for k, v in rep["non_attempt_events"])))
    lines.append("")
    lines.append("## 源服")
    for h, v in sorted(rep["sources"].items(), key=lambda x: -x[1]["n"])[:8]:
        lines.append("- %-24s %4d 次  成功率 %5.1f%%（剔除404 %5.1f%%，缺片 %d）  平均 %d ms"
                     % (h, v["n"], v["rate"], v.get("rate_ok", v["rate"]), v.get("miss", 0), v["avg_ms"]))
    if rep["sources"]:
        _sl = [h for h, v in rep["sources"].items() if v.get("avg_ms", 0) > 3000]
        if _sl:
            lines.append("- 慢源（avg>3s）：%s —— 已在 eligible_sources 排序里后置"
                         "（lat_ms 第三顺位，%s）"
                         % ("、".join(_sl[:4]),
                            "实现已确认" if src_latency_ordering_present() else "实现缺失→见改进清单"))
    lines.append("")
    lines.append("## 车道产能（按槽，近 %d 天）" % a.window_days)
    _ln = rep.get("lanes") or []
    for x in _ln:
        _ago = ("%.1fh 前" % x["last_ago_h"]) if x.get("last_ago_h") is not None else "0 产出"
        lines.append("- slot%-2d %s %4d 集 %6.1f GB，最后一次 %s%s"
                     % (x["slot"], "⚠空转" if x.get("idle") else "  ok ", x.get("ok", 0),
                        x.get("bytes_gb", 0), _ago, ""))
    _idle_n = len([x for x in _ln if x.get("idle")])
    if _idle_n:
        lines.append("- **%d 条车道空转**（>%.0fh 无产出）→ 见改进清单「车道空转」" % (_idle_n, IDLE_LANE_H))
    lines.append("")
    lines.append("## 巡检/自愈")
    o = rep["ops"]
    lines.append("- %d 轮，%d 个动作，平均 %.1fs/轮" % (o["cycles"], o["actions"], o["avg_sec"]))
    if o["findings"]:
        lines.append("- 命中问题：" + "；".join("%s ×%d" % (k, v) for k, v in o["findings"]))
    lines.append("")
    lines.append("## 失败记忆 / 队列停泊")
    e = rep["ep_fail"]
    lines.append("- 按集退避表 %d 条：冷却中 %d（源站长期 %d / 源站短 %d = 正常重试）/ 今日新增失败 %d"
                 "（旧表 `.autoingest_failed` %d 条属退役链路，只留痕不派活）"
                 % (e["total"], e["cooling"], e.get("cooling_src_long", 0),
                    e.get("cooling_src_short", 0), e["today"], e["legacy_retired"]))
    if e.get("long_items"):
        lines.append("- 长期缺片点名（>=%.0f 天退避）：%s"
                     % (e.get("long_days") or 3,
                        "、".join(ep_id_human(k) for k in e["long_items"])))
    _reason_line = failure_reasons_line(e)
    if _reason_line:
        lines.append(_reason_line)
    pk = rep.get("parked") or {}
    if pk.get("parked") is not None:
        lines.append("- 队列 %s 条，停泊 %s 条；主因：%s"
                     % (pk.get("total"), pk.get("parked"),
                        "；".join("%s ×%d" % (k, v) for k, v in (pk.get("top") or []))))
    lines.append("")
    lines.append("## 今日改进清单（自己给自己派活）")
    for idx, b in enumerate(bl, 1):
        lines.append("%d. **[P%d] %s**  \n   - 为什么：%s  \n   - 怎么改：%s（成本 %s）"
                     % (idx, b["p"], b["item"], b["why"], b["fix"], b["cost"]))
    open(OUT_MD, "w", encoding="utf-8").write("\n".join(lines) + "\n")
    print("\n".join(lines))
    print("\n→ 报告 %s\n→ 清单 %s" % (OUT_MD, BACKLOG))
    return 0


def ts2epoch(ts):
    try:
        return time.mktime(time.strptime(ts, "%Y-%m-%d %H:%M:%S"))
    except Exception:                                              # noqa: BLE001
        return 0


if __name__ == "__main__":
    raise SystemExit(main())
