#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""runner_report.py —— 远程上片日报 / 健康检查（五路 runner 数据面）

背景：GitHub Actions 与韩国阿里云已退役；当前数据面固定为 PC `new`、Oracle
`new2`、MCP `main` `new3`、`box2` `new4`、`box3` `new5`。
甲骨文控制面负责 claim / 登记 / NFO / Refresh / 台账。文件名里的 `gha_` 是历史命名。
原来的 `ingest_review.py` 读 `logs/autoingest.log`（本机拉片日志），现在会是空的，
所以**日报要读五路共享状态文件**：

  .gha_claims/            领片记录（每次 gha_next 一个）
  .gha_new_done.json      new lane 完成登记
  .gha_queue_{new,fill,upgrade}.json   三条队列
  .gha_src_budget.json    每源日配额（daily/burst/冷却）
  .gha_cursor_*           各 lane 游标

输出：健康判定（PASS/WARN/FAIL）+ 今日/近 3h 完成数 + 队列余量 + 卡单检测 + 源配额。

用法：
    python3 runner_report.py             # 文本
    python3 runner_report.py --json
"""
import argparse
import collections
import datetime
import glob
import json
import os
import sqlite3
import subprocess
import sys
import time
import urllib.parse
import urllib.request
import gate_history
import gha_state as GS

HERE = os.path.dirname(os.path.abspath(__file__))
CFG = json.load(open("/opt/embytg/config.json", encoding="utf-8"))
EMBY = (CFG.get("emby_url") or "http://127.0.0.1:8096").rstrip("/")
TOKEN = CFG["emby_token"]
HIST = os.path.join(HERE, ".gha_report_history.json")
STALE_CLAIM_MIN = 720         # 可被 .thresholds.json 覆盖（adapt_thresholds.py）
try:
    import adapt_thresholds as _AT2
    STALE_CLAIM_MIN = int(_AT2.load()["claim_stale_min"])
except Exception:                                                  # noqa: BLE001
    pass
# 五路 runner 共享 Oracle 控制面；同一个物理 slot 号可在不同云电脑复用。
# 慢源单集可跑数小时（实测 4h+），系统层超时 13–27h；>12h 才算卡单。
SLOW_PROGRESS_MIN = 15        # 远端 download.log 15min 内有写入 = 慢但在跑，不判卡单
NO_FINISH_HOURS = 3           # 3 小时没有任何完成 → 告警
THROUGHPUT_RATIO = 0.30       # 近 3h 产能低于「过去 24h 均值」的 30% → 产能塌陷（2026-11-13）
ORPHAN_CLAIM_MIN = 90         # 同 lane 有更新 claim 且旧记录超过 90min → 疑似孤儿候选
# 2026-11-20（巡检 08:45）：**产能判据必须看供给侧。**
#   实测当日 08:45：每源日额度 6 个源已打满，只剩 bangumi 111 次 + aaa 39 次 ≈ 150 次请求，
#   按 5.5 次/集折合约 27 集上界；而 24h 均值是 17.8 集/h（3h 要 53 集），
#   物理上不可能达成 —— 这不是产能塌陷，是源站请求预算见底（NOJOB 正常）。
#   以前只比条数 → 每天额度用完后必假红，和 E160「预算允许量当物理产能」是同一类错。
REQ_PER_EP = float(os.environ.get("TG_REQ_PER_EP") or 5.5)   # 实测每集约 5.5 次源请求


def summarize_worker_progress(rows, now=None, max_age=300):
    """Return fresh upload progress rows for the administrator report."""
    now = time.time() if now is None else float(now)
    out = []
    for row in rows or ():
        try:
            stamp = float(row.get('last_ts') or 0)
            done = int(row.get('progress_done') or 0)
            total = int(row.get('progress_total') or 0)
        except (TypeError, ValueError):
            continue
        if stamp <= 0 or now - stamp > float(max_age) or total <= 0 or done < 0 or done >= total:
            continue
        out.append({
            'worker': str(row.get('worker') or ''),
            'run_id': str(row.get('run_id') or ''),
            'updated_ts': stamp,
            'age_sec': round(max(0.0, now - stamp), 1),
            'progress_done': done,
            'progress_total': total,
            'progress_pct': round(100.0 * done / total, 2),
            'progress_speed': row.get('progress_speed'),
            'progress_eta': row.get('progress_eta'),
            'title': str(row.get('progress_title') or ''),
            'episode': str(row.get('progress_episode') or ''),
        })
    return sorted(out, key=lambda item: (item['worker'], item['run_id']))


def emby_episodes():
    q = urllib.parse.urlencode({"Recursive": "true", "IncludeItemTypes": "Episode",
                                "Limit": "1", "EnableTotalRecordCount": "true"})
    req = urllib.request.Request(EMBY + "/Items?" + q, headers={"X-Emby-Token": TOKEN})
    return json.loads(urllib.request.urlopen(req, timeout=60).read().decode()).get("TotalRecordCount")


# ── Emby 条目数 vs 台账 key 数：两种量纲，差值不能一律叫「同 Path 重复」 ──────
# 2026-12-12 18:5x（E539）实测：日报写「Emby 比台账多 13 条（同 Path 重复条目，
# E125 口径，不计入故障）」，而 clean_dup_items.py dry-run 是 **0 组**；13 条全部
# 是今天落地的合法多版本（`-HQ` / ` 低码` 与旧片同 key 不同 rel：剑来 5、诛仙 2…）。
# 根因是量纲：Emby 的 Episode 计数**逐文件**，而 reconcile.ledger_tgdb() **按身份键
# 去重** —— 合法多版本天然让差值为正。旧备注把这段差值固定归因为「同 Path 重复」，
# 等于给真正的重复条目发了一张永久免罪符（E107 数集/数剧、E523 secs=429 同族）。
SURPLUS_GRACE = 2          # 与旧口径一致：±2 条属落地/扫描在途，不判


def count_version_extra(rels, key_of):
    """台账 rel 列表里「同一身份键多份 rel」的额外份数（纯函数，便于单测）。"""
    seen = {}
    for rel in rels:
        k = key_of(rel)
        if k:
            seen[k] = seen.get(k, 0) + 1
    return sum(n - 1 for n in seen.values() if n > 1)


def _ledger_version_extra():
    """合法多版本的额外份数：同 key 不同 rel（`-HQ`/` 低码` 与旧片并存）。

    读 tg.db 只读连接（O(行数)，27k 行实测 <0.1s）；失败返回 None，由
    surplus_verdict 降级成「需要人工核对」而不是瞎猜。
    """
    try:
        import reconcile as _RC
        con = sqlite3.connect("file:%s?mode=ro" % _RC.TGDB, uri=True, timeout=30)
        try:
            rows = [r[0] for r in con.execute(
                "select rel from resource_state where rel is not null")]
        finally:
            con.close()
        return count_version_extra(rows, _RC.key_of)
    except Exception:                                          # noqa: BLE001
        return None


def surplus_verdict(surplus, versions):
    """把「Emby 条目数 − 台账 key 数」拆成成因，返回 (level, text)。

    level ∈ {"problem", "note", None}：
      problem —— 差值无法用合法多版本解释（疑似同 Path 重复 / 幽灵条目）
      note    —— 差值全部/几乎全部是合法多版本，或宽限内
      None    —— 差值在 ±SURPLUS_GRACE 内，什么都不用说

    判据顺序固定：先扣合法多版本，再看剩余 —— 不能先假定「Emby 多出来的都是重复」，
    也不能反过来把真重复当多版本放过。
    """
    if surplus is None or surplus <= SURPLUS_GRACE:
        return None, ""
    if versions is None:
        return "note", ("Emby 比台账多 %d 条，台账多版本计数不可读；"
                        "先跑 clean_dup_items.py（dry-run）核对" % surplus)
    unexplained = surplus - versions
    if unexplained > SURPLUS_GRACE:
        return "problem", ("Emby 比台账多 %d 条：合法多版本 %d 条，仍有 %d 条解释不了"
                           "（疑似同 Path 重复/幽灵条目）；先跑 clean_dup_items.py（dry-run）"
                           "与 reconcile.py --json 的 dup_path" %
                           (surplus, versions, unexplained))
    if unexplained < 0:
        # 多版本还没被 Emby 扫到：差值小于多版本数，属在途，不是故障。
        return "note", ("Emby 比台账多 %d 条 = 合法多版本 %d 条中已进 Emby 的 %d 条，"
                        "其余 %d 条尚未扫描（在途）" %
                        (surplus, versions, surplus, -unexplained))
    return "note", ("Emby 比台账多 %d 条 = 合法多版本 %d 条（同 key 不同 rel：-HQ/低码 并存），"
                    "其余 %d 条在宽限内（不算故障）" % (surplus, versions, unexplained))


def load(p, default):
    try:
        return json.load(open(os.path.join(HERE, p), encoding="utf-8"))
    except Exception:                                              # noqa: BLE001
        return default


def claim_live(run_id, proc="/proc"):
    """这个 claim 在本机还有活的 runner/上传进程吗？

    2026-11-15：**年龄不是卡单证据，活进程才是「没卡」的证据。**
    实测 辐射 E2 在 TG 限速 0.3 MB/s 下单集要传 1 小时+，claim 年龄 160 分钟，
    报表把它报成「卡单 1」，而 gha_upload 正在传第 190/214 段 —— 照着这条去
    gha_cancel 会把两个小时的上传直接砍掉。

    E653（2026-12-16）：判据统一走 `claim_reap.claim_run_live`（扫 /proc 认
    `.run_one.snap.*.sh` 快照本体 + 按槽判活）。旧的进程名字面量查找
    在快照纯 bash 阶段命中不到 → 活 claim 被报「待核对/卡单」，与 claim_reap 结论相反。
    """
    try:
        import claim_reap as _CR
        return _CR.claim_run_live(run_id, proc=proc)
    except Exception:                                      # noqa: BLE001
        return False


def claim_meta(path):
    """读一条 claim 的 run_id / ts / series；坏了就当空 dict，不阻断日报。"""
    try:
        j = json.load(open(path, encoding="utf-8"))
    except Exception:                                              # noqa: BLE001
        return {}
    return j if isinstance(j, dict) else {}


def _is_running_claim(claim):
    """Only an active lease can be an orphan/stale running claim.

    Terminal files are reported by failed_claims or terminal TTL cleanup;
    mixing them into orphan/stale makes one historical failure produce two
    alerts and falsely says claim_reap will release it immediately.
    """
    return str((claim or {}).get("status") or "").lower() == "running"


def _settled_failed_claim(claim):
    """Return True only when a failed claim has independent landed evidence.

    A stale failed file is usually a retry artifact, but it can also mean a
    real unfinished ingest.  The read-only resource ledger and state_key must
    both agree before it stops affecting health; any read error stays unsafe.
    """
    if str((claim or {}).get("status") or "").lower() != "failed":
        return False
    rel = str((claim or {}).get("target_rel") or "")
    key = str((claim or {}).get("key") or "")
    if not rel or not key:
        return False
    try:
        con = sqlite3.connect("file:%s?mode=ro" % os.path.join(HERE, "tg.db"),
                             uri=True, timeout=10)
        try:
            resource = con.execute(
                "select stage,emby_item from resource_state where rel=?", (rel,)).fetchone()
            state = con.execute("select 1 from state_key where k=?", (key,)).fetchone()
        finally:
            con.close()
        return bool(resource and resource[0] == "emby" and resource[1] and state)
    except Exception:                                      # noqa: BLE001
        return False


def lane_of(run_id):
    """run_id 形如 20261112_213559-slot3-new5-da8003 → runner lane。"""
    parts = str(run_id or "").split("-")
    for part in parts:
        if part in {"new", "new2", "new3", "new4", "new5", "fill", "upgrade", "upgrade2"}:
            return part
    return ""


def duplicate_today():
    """今日 autoingest.log 的 duplicate 事件数 + 重复最多的剧。

    2026-11-13：队列里已入库的条目被反复扫（装甲骑兵 VOTOMS E1 一天扫 14 次），
    5 分钟一轮的 runner 把槽位耗在重复确认上，完成量从 20/h 掉到 1/h，
    而旧判定只看「近 3h 有完成」→ 报 PASS。空转必须单独暴露。

    同日改进：只统计**最近 3 小时**的 duplicate，并给出「完成/重复」比值。
    原因：全天累计数字会把修复前的历史（今日一度 1107 条）一直带进日报，
    让「已经修好了」看起来还像没修。判据应该是当下是否还在空转。
    """
    n = 0
    n_3h = 0
    _batches3h = set()
    cnt = collections.Counter()
    p = os.path.join(HERE, "logs", "autoingest.log")
    day = time.strftime("%Y-%m-%d")
    cutoff = time.time() - 3 * 3600
    # 2026-11-13：修复分界。判重逻辑改过几轮（66a1011 / a081137 等），
    # 每改一次，旧窗口里的历史 duplicate 都会继续把日报压成「还在空转」——
    # 观测到修复生效后 19 点只剩 2 条，日报仍报 432 条（17 点那批 228 条还在窗口内）。
    # 这里读一个可选分界文件：存在时，统计起点取「3h 前」与「分界时刻」中较晚者，
    # 让日报反映「当前代码是否还在空转」，而不是被修好的历史数据拖住。
    # 文件内容为一行 epoch 秒；写它的时机 = 确认修复已全链路生效那一刻。
    _fix_epoch = 0.0
    _fp = os.path.join(HERE, "docs", "DUP_FIX_EPOCH")
    try:
        if os.path.exists(_fp):
            _fix_epoch = float((open(_fp, encoding="utf-8").read() or "0").strip() or 0)
    except Exception:                                          # noqa: BLE001
        _fix_epoch = 0.0
    if _fix_epoch > cutoff:
        cutoff = _fix_epoch
    # 2026-11-13：**在途剧的重复扫描不算空转**。一部剧有 claim 在跑时，源站每轮都会把
    # 整部剧重新列一遍（连载剧尤其明显），这些 duplicate 是预期行为，把它算进"空转"
    # 会让判据长期假 FAIL（实测 3h 76 条里有 70 条来自正在下载的两部剧）。
    # 判据应该是：**没有 claim 的剧还在被反复扫** = 真的在烧配额。
    _busy_series = set()
    try:
        for _f in glob.glob(os.path.join(HERE, ".gha_claims", "*.json")):
            _d = json.load(open(_f, encoding="utf-8"))
            _s = (_d.get("series") or "").strip()
            if _s and (_d.get("status") or "") == "running":
                _busy_series.add(_s)
    except Exception:                                          # noqa: BLE001
        pass
    # 2026-11-13 再收紧一层：**在冷却期的剧也不算空转**。
    # 实测娘道 3h 内 47 条 duplicate，全在 21:49 写入 series_complete 冷却（7 天）之前——
    # 也就是"已经修好但历史还在窗口里"。判据要问的是：既没在跑、也没在冷却的剧，
    # 还在被反复扫 = 真的在烧配额。冷却映射走 .gha_new_done.json(video_id) + 队列(video_id→series)。
    _cool_series = set()
    try:
        _done = json.load(open(os.path.join(HERE, ".gha_new_done.json"), encoding="utf-8"))
        _now = time.time()
        _cool_ids = {str(k) for k, v in _done.items()
                     if float((v or {}).get("next_check") or 0) > _now}
        if _cool_ids:
            _q = json.load(open(os.path.join(HERE, ".gha_queue_new.json"), encoding="utf-8"))
            _items = _q.get("items") if isinstance(_q, dict) else _q
            for _i in (_items or []):
                if str(_i.get("video_id")) in _cool_ids and _i.get("series"):
                    _cool_series.add(_i["series"].strip())
    except Exception:                                          # noqa: BLE001
        pass
    if os.path.exists(p):
        for line in open(p, encoding="utf-8", errors="ignore"):
            if day not in line[:24]:
                continue
            try:
                r = json.loads(line)
            except Exception:                                      # noqa: BLE001
                continue
            if r.get("event") == "duplicate":
                # 2026-11-13 修：一条 duplicate 日志是**一集**，不是"一次扫描"。
                # 一部 10 集的剧重扫一遍会产生 9 行 duplicate，按行数统计会把
                # "扫了 3 次"读成"浪费了 30 次"，判据必然假 FAIL。
                # 正确的量纲是**扫描批次**：同一秒 + 同一剧 = 一次扫描。
                n += 1
                cnt[r.get("series") or "?"] += 1
                _batch = ((r.get("ts") or "")[:19], r.get("series") or "?")
                try:
                    ts = time.mktime(time.strptime(r.get("ts", "")[:19], "%Y-%m-%d %H:%M:%S"))
                except Exception:                                  # noqa: BLE001
                    ts = 0
                if (ts >= cutoff and (r.get("series") or "") not in _busy_series
                        and (r.get("series") or "") not in _cool_series):
                    _batches3h.add(_batch)
    # n_3h 用批次口径（"重扫了几次"），不再是"重复了几集"
    return n, cnt.most_common(3), len(_batches3h)


def new_done_cold_count():
    """待扫 new 队列里有多少条已被 new_done 冷却挡住（7 天内不会再扫）。

    冷却项不是待办：报「待办 1926」会把已收完/无源的剧算成积压，
    导致产能评估虚高、重复扫描的锅甩给 runner。
    """
    try:
        q = json.load(open(os.path.join(HERE, ".gha_queue_new.json"), encoding="utf-8"))
        items = q.get("items") if isinstance(q, dict) else q
    except Exception:                                          # noqa: BLE001
        return 0, 0
    try:
        done = json.load(open(os.path.join(HERE, ".gha_new_done.json"), encoding="utf-8"))
    except Exception:                                          # noqa: BLE001
        done = {}
    now = time.time()
    cold = 0
    for it in items or []:
        rec = done.get(str(it.get("video_id"))) or {}
        try:
            if now < float(rec.get("next_check") or 0):
                cold += 1
        except Exception:                                      # noqa: BLE001
            continue
    return cold, len(items or [])


def upload_outage(window_sec=None):
    """近 N 小时「上传断流」的事实（E182）。

    2026-11-19 03:42–05:41 实测：6 条 claim 全部下完却传不上去，产能 0，而
    `throughput_verdict` 只会判「产能塌陷」——那会把一场**已经恢复的传输故障**
    记成能力问题，下一轮窗口滑过去才自己变绿。这里只提供事实，
    是否豁免产能判据由 `_upload_outage_explains()` 决定（要求 ≥3 次零进展失败，
    且最后一次失败之后已经有落地 —— 没恢复就照报）。
    """
    try:
        import upload_health as U
        return U.outage(window_sec=int(window_sec or NO_FINISH_HOURS * 3600))
    except Exception:                                          # noqa: BLE001
        return {}


def _upload_outage_explains(o, last_finish):
    """上传断流能否解释本轮产能塌陷：次数够 + 之后确实恢复了。"""
    if not o or int(o.get("n") or 0) < 3 or not o.get("last_ts"):
        return False
    if not last_finish:
        return False
    try:
        lf = time.mktime(time.strptime(last_finish, "%Y-%m-%d %H:%M:%S"))
    except (ValueError, TypeError):
        return False
    return lf > float(o["last_ts"]) + 60


def gate_blocked_window(window_sec=None):
    """近 N 小时预算闸门「按设计停」占了多少秒（E160）。

    为什么要这个数：`max_3h_eps` 是**预算口径**的允许量（allow_gb_h×3÷单集），
    预算一充裕它就涨到物理不可能（2026-11-17 00:46 实测 429.6 集/3h，
    而历史最好一天 243 集）。用它当产能下限 = 每天凌晨必假红。
    同理，窗口里若跨了前晚的硬停（22:36 daily_exhausted → 00:00 重置），
    这 3 小时里有一半时间根本不许领片，拿它跟 24h 均值比也是错判。

    解析器只有一个：`gate_history.blocked_window()`（stall_watch 也用它，E161）。
    读不到日志 → 返回 None（判据回落到原有逻辑，绝不假装 0）。
    """
    window_sec = float(window_sec if window_sec is not None else NO_FINISH_HOURS * 3600)
    return gate_history.blocked_window(window_sec)


def throughput_verdict(done_3h, rate_24h_per_h, bb, blocked=None, supply=None):
    """产能判据：预算视角优先（见 byte_budget 的说明）。

    没有预算视图时才回落到「近 3h vs 过去 24h 均值」的老判据。

    闸门正在拒（rc=75/3）时直接 PASS —— 理由不是「宽容」，是**物理不可能**：
    这四个 lane 连 claim 都不许领，产出必然是 0；而 `max_3h_eps` 在「不节流」
    口径下等于「剩余总额 ÷ 单集」，闸门拒的恰恰是「这一小时再放就超」，
    两者互相矛盾。2026-11-16 22:30 实测：剩 5.52GB → max_3h_eps 9.2 →
    门槛 5.5 集，而闸门一集都不放 → 每晚预算用完后 daily_ops 必红。

    两个下限取**较小**的那个（E160）：预算允许 429 集/3h 不代表 lane 能跑 429，
    历史 24h 均值代表可持续产能。要求「同时跑赢预算和历史」会把充裕预算
    变成不可能任务；正确的门是「不要低于两者中更宽松的那条」。
    """
    if isinstance(bb, dict) and (bb.get("gate_holding") or bb.get("exhausted")):
        return True
    # 供给侧优先：源码/源站请求额度见底时，「近 3h 达不到 24h 均速」是物理必然。
    # 只降级产能判据，不放宽「近 3h 零登记」——那条在上游单独判（done_3h == 0）。
    if isinstance(supply, dict) and supply.get("supply_bound"):
        return True
    # 窗口里跨了硬停、且刚放开不到 90 分钟：恢复期不给产能定罪（E160）。
    # 下一轮窗口不再含硬停时判据自行恢复，最多跳过一次。
    if isinstance(blocked, dict) and blocked.get("secs") \
            and blocked["secs"] >= 0.2 * NO_FINISH_HOURS * 3600 \
            and blocked.get("last_end") is not None and blocked["last_end"] < 5400:
        return True
    needs = []
    if rate_24h_per_h * NO_FINISH_HOURS >= 6:
        needs.append(THROUGHPUT_RATIO * rate_24h_per_h * NO_FINISH_HOURS)
    if isinstance(bb, dict) and bb.get("max_3h_eps") is not None \
            and rate_24h_per_h * NO_FINISH_HOURS >= 6:
        needs.append(0.6 * float(bb["max_3h_eps"]))
    if needs and done_3h < min(needs):
        return False
    return True


def runner_events(start, end):
    day = datetime.date.fromtimestamp(start)
    events = {}
    while day <= datetime.date.fromtimestamp(end):
        path = os.path.join(HERE, '.landings', day.isoformat() + '.jsonl')
        try:
            with open(path, encoding='utf-8') as stream:
                for line in stream:
                    row = json.loads(line)
                    run = row['run_id']
                    stamp = row['ts']
                    if not isinstance(run, str) or not run or type(stamp) is not int:
                        return None
                    if start <= stamp <= end:
                        events.setdefault(run, row)
        except (OSError, ValueError, KeyError, TypeError):
            return None
        day += datetime.timedelta(days=1)
    return sorted(events.values(), key=lambda row: row['ts'])


def completion_events(start, end):
    rows = runner_events(start, end)
    try:
        import ingest_events
        ledger = ingest_events.verified(os.path.join(HERE, '.landings'), start, end)
    except (ImportError, OSError, sqlite3.Error, ValueError):
        return rows, 'landings' if rows is not None else 'ledger_estimate'
    if rows is None:
        return ledger, 'event_store_unconfirmed'
    by_run = {row['run_id']: row for row in ledger}
    if by_run == {row['run_id']: row for row in rows}:
        return ledger, 'event_store'
    for row in rows:
        by_run.setdefault(row['run_id'], row)
    return sorted(by_run.values(), key=lambda row: row['ts']), 'event_store_mismatch'


def upload_totals(events):
    totals = dict(uploaded_bytes=0, unknown=0, zero_bytes=0, measured=0, lanes={})
    for row in events:
        lane = str(row.get('lane') or 'unknown')
        totals['lanes'][lane] = totals['lanes'].get(lane, 0) + 1
        amount = row.get('uploaded_bytes')
        if type(amount) is not int or amount < 0:
            totals['unknown'] += 1
        else:
            totals['uploaded_bytes'] += amount
            totals['measured'] += 1
            totals['zero_bytes'] += int(amount == 0)
    return totals


def _req_per_ep_recent(now=None, window_h=24, completed=None):
    """近 24h 实测「每集消耗多少次源站请求」。

    供给侧判据必须用实测比值，不能用想当然的常数：实测 11-19 是 3.14 次/集
    （源站连着给整季），11-20 上午是 16.8 次/集（缺集要逐个探）。差 5 倍，
    用固定常数会把「其实还有额度」判成见底，或者反过来。
    """
    now = now or time.time()
    if completed is None:
        events, _ = completion_events(now - window_h * 3600, now)
        completed = len(events or [])
    if not completed:
        return REQ_PER_EP
    req = 0
    try:
        for ln in open(os.path.join(HERE, "logs", "source_requests.log"),
                       encoding="utf-8", errors="ignore"):
            ln = ln.strip()
            if not ln:
                continue
            try:
                r = json.loads(ln)
                t = r.get("ts")
                try:
                    t = float(t)
                except (TypeError, ValueError):
                    t = time.mktime(time.strptime(str(t), "%Y-%m-%d %H:%M:%S"))
            except Exception:                                  # noqa: BLE001
                continue
            if now - window_h * 3600 <= t <= now:
                req += 1
    except Exception:                                          # noqa: BLE001
        return REQ_PER_EP
    if not req:
        return REQ_PER_EP
    return max(1.0, min(20.0, req / float(completed)))


def source_supply(rate_24h_per_h=0.0, hours=None, req_per_ep=None):
    """源站**请求额度**视图（每源 daily_cap − day）—— 供给侧能不能支撑 24h 均速。

    为什么必须有这一项（2026-11-20 巡检）：
      `throughput_verdict` 只比「近 3h 条数 vs 24h 均值」。但 discovery 的硬顶是
      **每源日请求额度**：额度用完后 runner 会诚实地 NOJOB source_budget（正常，
      不是故障）。此时继续按条数判产能 = 要求它用 0 次请求产出 53 集。
      实测 08:45：10 个源里 8 个已打满，剩 bangumi 111 + aaa 39 = 150 次请求，
      按 5.5 次/集 ≈ 27 集上界；而 24h 均值要 3h 出 53 集 → 物理不可能。
    判据只读额度，不猜源好坏；`disabled` 源不计入余额。
    """
    hours = float(hours if hours is not None else NO_FINISH_HOURS)
    rpe = float(req_per_ep if req_per_ep is not None else _req_per_ep_recent())
    b = load(".gha_src_budget.json", {})
    limits = b.get("limits") or {}
    daily = int(limits.get("daily") or 300)
    rows, remaining, usable = {}, 0, 0
    for label, rec in (b.get("sources") or {}).items():
        if not isinstance(rec, dict) or rec.get("disabled"):
            continue
        cap = rec.get("daily_cap")
        cap = daily if cap in (None, 0, "0") else int(cap)
        day = int(rec.get("day") or 0)
        left = max(0, cap - day)
        rows[str(label)] = {"cap": cap, "day": day, "left": left}
        remaining += left
        if left > 0:
            usable += 1
    need = float(rate_24h_per_h or 0.0) * hours * rpe
    return {"remaining": remaining,
            "usable_sources": usable,
            "total_sources": len(rows),
            "req_per_ep": round(rpe, 2),
            "max_eps_3h": round(remaining / rpe, 1),
            "need_requests": round(need),
            "supply_bound": bool(need > 0 and remaining < need),
            "detail": rows}


def _gate_eval(lane="new"):
    """直接问 runner 侧闸门「此刻放不放行」（E156）。

    为什么必须问它而不是自己算：2026-11-16 起 `budget_gate.py` 的日额度是
    **自动跟随月度余额**的（`month_left / 剩余天数`，实测当日 456GB），
    而本报告沿用的是 `ingest_quota.cfg().daily_gb` 写死的 300GB。
    于是同一时刻闸门还剩 28GB（照常放行、四个 lane 都在上传），
    报告却算出 -128GB 并写「预算已用完、runner 按闸门暂停领片」——
    假“按设计停”，而且它会把 `done_3h == 0` 的真停摆吞掉（那个分支在 elif 后面）。
    判据只能有一个来源：闸门本身。
    """
    try:
        import importlib.util
        p = os.environ.get("TG_BUDGET_GATE_PY") or "/opt/embytg-runner/budget_gate.py"
        spec = importlib.util.spec_from_file_location("runner_budget_gate", p)
        if spec is None or spec.loader is None:
            return None
        m = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(m)                            # 只读库，不写 state
        # budget_gate.evaluate() 会 print "# 日额度自动：…"（给人看的）；
        # 混进 stdout 会让 `runner_report.py --json` 不再是合法 JSON（2026-11-30 实测
        # 外层解析直接 JSONDecodeError）。报告自己的 stdout 只留结果，说明文字走 stderr。
        import contextlib
        with contextlib.redirect_stdout(sys.stderr):
            d = m.evaluate(lane)
        return d if isinstance(d, dict) and d.get("daily_gb") else None
    except Exception:                                          # noqa: BLE001
        return None


def byte_budget():
    """当日字节预算视图 —— 唯一口径是 runner 侧 budget_gate.evaluate()（E148/E156）。

    为什么判定必须读它：装上预算闸门以后，产能不再由带宽/队列决定，而是由
    「剩余预算 ÷ 剩余小时」决定。此时拿过去 24h 均值判「产能塌陷」就是判据错 ——
    实测 2026-11-16 09:10 已用 255.9/300GB，剩 44GB/14.8h = 3.0GB/h，
    物理上就只能出 1~2 集/h；真正的故障是「前 5h 41GB/h、之后 19h 空转」，
    而那正是闸门要消灭的形状。

    口径漂移史（别再各算一套）：固定 300 → 自动月均（E156）。
    """
    gate = _gate_eval()
    if gate:
        daily = float(gate["daily_gb"])
        # 用闸门自己的计量：它算的是 resource_state 的 kind/size 口径，
        # 和它据以放行的数字必须是同一个，否则「报告说超了、闸门说没超」。
        d_gb = float(gate.get("used_today_gb") or 0.0)
        remaining = float(gate.get("remaining_gb") or 0.0)
        hours_left = float(gate.get("hours_left") or 0.5)
        pace = float(gate.get("pace_gb_h") or 0.0)
        allow = float(gate.get("allow_gb_h") or 0.0)
        reason = str(gate.get("reason") or "")
        # 判定只认闸门的拒绝理由，不认我们自己减出来的负数
        exhausted = reason in ("daily_exhausted", "month_exhausted")
        throttled = reason in ("pacing", "reserve_new") or (0.0 < remaining < daily * 0.10)
        avg_gb = 1.8
        try:
            _c = sqlite3.connect("file:%s?mode=ro" % os.path.join(HERE, "tg.db"),
                                 uri=True, timeout=20)
            row = _c.execute(
                "select coalesce(sum(size),0), count(*) from resource_state "
                "where kind in ('episode','movie') and "
                "date(landed_at,'unixepoch','localtime')=?", (today_iso(),)).fetchone()
            _c.close()
            if row and row[1] and row[0]:
                avg_gb = max(0.2, float(row[0]) / row[1] / 1e9)
        except Exception:                                      # noqa: BLE001
            pass
        return {
            "source": "budget_gate",
            "gate_reason": reason,
            "gate_holding": bool(int(gate.get("rc") or 0) != 0),
            "used_today_gb": round(d_gb, 1),
            "daily_gb": round(daily, 1),
            "remaining_gb": round(remaining, 1),
            "month_left_gb": round(float(gate.get("month_left_gb") or 0.0), 1),
            "hours_left": round(hours_left, 1),
            "pace_gb_h": round(pace, 2),
            "allow_gb_h": round(allow, 2),
            "avg_ep_gb": round(avg_gb, 2),
            "max_3h_eps": round(allow * NO_FINISH_HOURS / avg_gb, 1),
            "exhausted": exhausted,
            "throttled": throttled,
        }
    try:
        import ingest_quota as Q
        c = Q.cfg()
        daily = float(c.get("daily_gb") or 300.0)
        d_gb, _d_n, m_gb, _m_n = Q.usage()
    except Exception:                                          # noqa: BLE001
        return None
    now = time.time()
    mid = datetime.datetime.combine(datetime.date.today() + datetime.timedelta(days=1),
                                    datetime.time.min)
    hours_left = max(0.5, (time.mktime(mid.timetuple()) - now) / 3600.0)
    remaining = daily - d_gb
    pace = max(0.0, remaining) / hours_left
    avg_gb = 1.8
    try:
        _c = sqlite3.connect("file:%s?mode=ro" % os.path.join(HERE, "tg.db"),
                             uri=True, timeout=20)
        row = _c.execute(
            "select coalesce(sum(size),0), count(*) from resource_state "
            "where kind in ('episode','movie') and "
            "date(landed_at,'unixepoch','localtime')=?", (today_iso(),)).fetchone()
        _c.close()
        if row and row[1] and row[0]:
            avg_gb = max(0.2, float(row[0]) / row[1] / 1e9)
    except Exception:                                          # noqa: BLE001
        pass
    allow = max(pace, float(os.environ.get("TG_BUDGET_MIN_RATE_GB_H", "2.0")))
    even = daily / 24.0
    return {
        "source": "ingest_quota(fallback)",
        "used_today_gb": round(d_gb, 1),
        "daily_gb": round(daily, 1),
        "remaining_gb": round(remaining, 1),
        "hours_left": round(hours_left, 1),
        "pace_gb_h": round(pace, 2),
        "allow_gb_h": round(allow, 2),
        "avg_ep_gb": round(avg_gb, 2),
        "max_3h_eps": round(allow * NO_FINISH_HOURS / avg_gb, 1),
        "exhausted": remaining <= 1.0,
        "throttled": pace < even * 0.8,
    }


def today_iso():
    return datetime.date.today().isoformat()


def real_landing_rows(rows):
    """(landed_at, scraped_at) 列表 → 真新增的 landed_at 列表 + 重登记条数。

    判据（A24 同口径）：scraped_at 与 landed_at 同期 = 新件；scraped_at 远早
    于 landed_at = 改名/重登记把 landed_at 刷成了 now，不是新片。scraped_at=0
    （刚落账未刮削）必须算新件。
    """
    out, rr = [], 0
    for la, sc in rows:
        if sc and sc < la - 3600:
            rr += 1
            continue
        out.append(la)
    return out, rr


def robust_rate_per_h(base_ts, now=None, hours=21.0, cap_per_h=None):
    """24h 均速的**稳健口径**：按整小时分桶取中位数，再用预算可支撑速率封顶。

    为什么不能用算术均值（2026-12-13 E553 实测）：12-12 14:00 这一小时有 **841 集**
    的批量重登记（53 部剧 × ~50 集，scraped_at 只比 landed_at 晚 8s，A24 口径
    认它们是「新件」）。于是「过去 24h 均值」被抬到 **65.9 集/h = 1581 集/日**，
    而当天真实小时产能是 10–25 集/h（中位 ~19）。拿 66 当基线 → 04:30 判
    「产能塌陷：近 3h 38 条，仅 19%」，让 daily_ops 红着、让人去修一个不存在的
    故障。同族 M75/M76：读数没错，尺子选错（均值对单点爆炸没有免疫力）。

    判据：
      ① 每个整小时都算一个样本（没落盘的小时是真 0，不许只在「有落盘的小时」上取中位）；
      ② 取中位数而不是均值 —— 一个小时刷 841 条不该定义「可持续产能」；
      ③ 上限 = 预算能养得起的速率（max_3h_eps/3）：24h 均值再高，也不代表物理上可持续。
    """
    now = time.time() if now is None else float(now)
    end_h = int((now - NO_FINISH_HOURS * 3600) // 3600)      # 基线窗口的右端（整点）
    n_h = max(1, int(round(hours)))
    buckets = {}
    for t in base_ts or ():
        h = int(t // 3600)
        if end_h - n_h < h <= end_h:
            buckets[h] = buckets.get(h, 0) + 1
    counts = [buckets.get(h, 0) for h in range(end_h - n_h + 1, end_h + 1)]
    counts.sort()
    mid = len(counts) // 2
    med = counts[mid] if len(counts) % 2 else 0.5 * (counts[mid - 1] + counts[mid])
    rate = float(med)
    if cap_per_h is not None and cap_per_h > 0:
        rate = min(rate, float(cap_per_h))
    return round(rate, 2)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--json", action="store_true")
    a = ap.parse_args()

    rep = {"ts": datetime.datetime.now().strftime("%F %T")}  # type: dict[str, object]

    # 0.5) 当前上传进度（只读 worker_stat；不影响 verdict）。
    rep['active_progress'] = []
    try:
        con = sqlite3.connect("file:%s?mode=ro" % os.path.join(HERE, "tg.db"), uri=True, timeout=10)
        con.row_factory = sqlite3.Row
        cols = {row[1] for row in con.execute('pragma table_info(worker_stat)')}
        needed = {'worker', 'last_ts', 'run_id', 'progress_done', 'progress_total'}
        if needed.issubset(cols):
            rows = [dict(row) for row in con.execute('select * from worker_stat where progress_total is not null')]
            rep['active_progress'] = summarize_worker_progress(rows)
        con.close()
    except Exception:
        rep['active_progress'] = []

    # 1) 完成量
    # 2026-11-14 修：`done_today` 原来数的是 `.gha_new_done.json` 里**剧级完成/冷却**的记录，
    # 不是集数。实测 11-13 真实落地 287 集，而它报 249 —— 两个不同量纲混在一个名字下，
    # 任何"产能是涨是跌"的判断都会错。现在统一到 tg.db.resource_state.landed_at
    # （对账器 reconcile 用的同一本账），剧级完成另存 series_done_today。
    done = load(".gha_new_done.json", {})
    ts_list = sorted(v.get("ts", 0) for v in done.values() if isinstance(v, dict) and v.get("ts"))
    today = datetime.date.today()
    rep["series_done_today"] = sum(
        1 for t in ts_list if datetime.datetime.fromtimestamp(t).date() == today)
    rep["series_done_total"] = len(ts_list)
    _ep_ts = []
    ep_list = []
    _rr = 0
    _rows_rr = []
    try:
        _c = sqlite3.connect("file:%s?mode=ro" % os.path.join(HERE, "tg.db"),
                             uri=True, timeout=30)
        # 2026-12-10（A24 同口径）：landed_at 会被**改名/重登记**刷成 now，
        # 直接拿它数产能会把 24h 均值抬高 5 倍（实测窗口内 2733 行只有 516 行
        # 是真新增，其余是重登记）。判据：scraped_at 与 landed_at 同期 = 新件；
        # scraped_at 远早于 landed_at = 旧件重登记，不计入产能。
        # scraped_at=0 表示刚落账还没刮削 —— 那是新件，必须计。
        # 不要按扩展名过滤：resource_state 本来就只装视频，而库里 .mkv 占多数，
        # 写死 '%.mp4' 会把 mkv 全漏掉（实测王冠 S01E01 就是 mkv，导致今日计 0）。
        for _la, _sc in _c.execute(
                "SELECT landed_at, scraped_at FROM resource_state WHERE landed_at > 0"):
            _rows_rr.append((_la, _sc))
        _c.close()
        _ep_ts, _rr = real_landing_rows(_rows_rr)
    except Exception:                                       # noqa: BLE001
        pass
    rep["reregistered"] = _rr
    if _ep_ts:
        ep_list = sorted(_ep_ts)
        rep["done_total"] = len(ep_list)
        rep["done_today"] = sum(
            1 for t in ep_list
            if datetime.datetime.fromtimestamp(t).date() == today)
    else:
        rep["done_total"] = 0
        rep["done_today"] = 0
    now = time.time()
    events, rep['completion_source'] = completion_events(now - 86400, now)
    rep['uploads_today'] = None
    _rate_src = [stamp for stamp in ep_list if now - 86400 <= stamp <= now]
    if events is not None:
        _rate_src = [row['ts'] for row in events]
        daily = [row for row in events if datetime.date.fromtimestamp(row['ts']) == today]
        rep['done_today'] = len(daily)
        rep['uploads_today'] = upload_totals(daily)
    rep["done_3h"] = sum(1 for t in _rate_src if 0 <= now - t < NO_FINISH_HOURS * 3600)
    rep["last_finish"] = (datetime.datetime.fromtimestamp(_rate_src[-1]).strftime("%F %T") if _rate_src else None)

    # 1.1) 产能趋势：近 3h 完成数 vs 过去 24h（剔除近 3h）每小时均值
    # 2026-12-13（E553）：基线从「算术均值」改成「整点分桶中位数 + 预算封顶」。
    # 12-12 14:00 那一小时有 841 集批量重登记，把 24h 均值抬到 65.9 集/h
    # （=1581 集/日，物理上不可能），于是每天 04:3x 都判「产能塌陷 19%」。
    # 均值对单点爆炸没有免疫力；中位数 + 物理上限才是「可持续产能」的尺子。
    base = [t for t in _rate_src if 3 * 3600 <= now - t < 24 * 3600]
    _bb = byte_budget()
    _cap_h = None
    if isinstance(_bb, dict) and _bb.get("max_3h_eps"):
        _cap_h = float(_bb["max_3h_eps"]) / float(NO_FINISH_HOURS)
    rep["rate_24h_mean_per_h"] = round(len(base) / 21.0, 2)
    rep["rate_24h_per_h"] = robust_rate_per_h(base, now=now, hours=21.0, cap_per_h=_cap_h)
    rep["rate_24h_cap_per_h"] = round(_cap_h, 2) if _cap_h else None
    rep["rate_3h_per_h"] = round(rep["done_3h"] / float(NO_FINISH_HOURS), 2)
    rep["byte_budget"] = _bb
    rep["gate_blocked_3h"] = gate_blocked_window()
    _supply = source_supply(rep["rate_24h_per_h"], req_per_ep=_req_per_ep_recent(now, completed=len(events or [])))
    rep["source_supply"] = _supply
    rep["throughput_ok"] = throughput_verdict(rep["done_3h"], rep["rate_24h_per_h"],
                                              _bb, rep["gate_blocked_3h"], _supply)

    # 2) 队列
    q = {}
    for lane in ("new", "fill", "upgrade"):
        d = load(".gha_queue_%s.json" % lane, {})
        items = d.get("items") if isinstance(d, dict) else d
        q[lane] = len(items or [])
    rep["queues"] = q

    # 3) 卡单：有 claim 但超过 40 分钟没完成
    claims = []
    cd = os.path.join(HERE, ".gha_claims")
    if os.path.isdir(cd):
        for f in sorted(glob.glob(os.path.join(cd, "*.json")), key=os.path.getmtime)[-20:]:
            j = claim_meta(f)
            claims.append({"file": os.path.basename(f),
                           "age_min": round((time.time() - os.path.getmtime(f)) / 60, 1),
                           "run_id": j.get("run_id") or "",
                           "lane": j.get("lane") or lane_of(j.get("run_id")),
                           "series": j.get("series") or "",
                           "status": j.get("status") or "",
                           "error": str(j.get("error") or "")[:60],
                           "target_rel": j.get("target_rel") or "",
                           "key": j.get("key") or "",
                           "ts": float(j.get("ts") or 0)})
    # 2026-11-15：有活进程的 claim 不算卡单（慢上传 ≠ 卡死）。
    # 必须在孤儿判定**之前**算 live —— 2026-11-23 巡检实测：
    # 局部 S01E16（slot2，405MB）在 0.06MB/s 的号上跑了 116min，同 lane 又有
    # slot5 的新 claim，于是被判「疑似孤儿」→ daily_ops 假 FAIL。
    # 年龄 + 同 lane 有更新 claim 都不是孤儿证据：一条 lane 本来就可以有多个
    # slot 并行（fill 同时跑 slot2/slot5 是常态）。唯一可信的判据是「没有活进程」。
    for c in claims:
        c["live"] = claim_live(c.get("run_id"))
        try:
            c["hb"] = GS.hb_state(c.get("run_id") or "")
        except Exception:                                      # noqa: BLE001
            c["hb"] = "missing"
        c["settled"] = _settled_failed_claim(c)
    # 3.0) 孤儿 claim：同一 runner lane 上已有更新 claim **且本机已无活进程**。
    # 不能按物理 slot 分组：不同云电脑会重复使用 slot3。
    # 2026-11-30：**判据必须和 claim_reap 用同一个阈值、同一套证据。**
    # 原来这里 90 分钟就报「疑似孤儿」并判 FAIL，而唯一能动手的 claim_reap
    # 要到 150 分钟才回收 —— 同一条 claim 必然有 60 分钟「红着但谁也动不了」，
    # 每次外部节点掉线都白报一次。现在：
    #   · 心跳 stale（文件在但 30 分钟没更新）→ 可证明已死，立刻算孤儿；
    #   · 没有心跳文件 → 只有超过 claim_reap 的回收阈值才算，因为那时它真的会被回收。
    SAFE_AGE_MIN = 150
    try:
        from claim_reap import SAFE_AGE_MIN as _SAFE      # 单一真源
        SAFE_AGE_MIN = _SAFE
    except Exception:                                      # noqa: BLE001
        pass
    newest = {}
    for c in claims:
        if c["lane"] and c["ts"] > newest.get(c["lane"], 0):
            newest[c["lane"]] = c["ts"]
    rep["orphan_claims"] = [c for c in claims if _is_running_claim(c) and c["lane"] and not c["live"]
                            and not c.get("hb") == "fresh"
                            and (c.get("hb") == "stale"
                                 or c["age_min"] > SAFE_AGE_MIN)]
    # Oracle cannot directly inspect every runner's work directory. Age alone is
    # not proof of a stale job, so report candidates for remote job/manifest review.
    # A fresh heartbeat is the only control-plane proof available for a
    # remote runner whose process tree is invisible here.  claim_reap gives
    # the same evidence precedence; do not report the same live upload as
    # stale merely because its wall clock age exceeds 150 minutes.
    old = [c for c in claims if _is_running_claim(c)
           and c["age_min"] > STALE_CLAIM_MIN and not c["live"]
           and c.get("hb") != "fresh"]
    rep["live_claims"] = [c for c in claims if c["live"]]
    rep["stale_claims"] = old
    # 3.1) 失败 claim：status=failed 的文件没人释放就一直占着 lane。
    # 2026-11-13：gha_cancel 用的是 find_claim() 默认参（只认 running），
    # 导致 new4 的加油吧威基基 S1E6 以 [Errno 32] Broken pipe 失败后卡 8.5 小时，
    # 那个 lane 一直显示有 claim 却不出片。失败态必须单独暴露出来。
    # 2026-11-14：failed 要持续一段时间才算真失败。
    # run_one.sh 的 finish 是"失败重试"模型：attempt 1 失败会把 claim 标成 failed，
    # 几秒后 attempt 2 往往成功并自己清掉。这个窗口里 daily_ops 撞上就会报
    # "失败 claim 未释放"，实测 new5/噬血狂襲 就是这么误报的（查到时报 1 条，
    # 两分钟后再看文件已经消失）。真失败的特征是**没人管、一直在**，
    # 所以加 10 分钟宽限期：retry 在秒级完成，10 分钟还挂着才是真卡住。
    FAILED_GRACE_MIN = 10
    rep["failed_claims"] = [c for c in claims
                            if c["status"] == "failed"
                            and c.get("age_min", 0) > FAILED_GRACE_MIN]
    rep["unresolved_failed_claims"] = [c for c in rep["failed_claims"]
                                       if not c.get("settled")]
    rep["slow_claims"] = []

    # 4) 源配额
    b = load(".gha_src_budget.json", {})
    lim = (b.get("limits") or {}).get("daily", 0)
    used = {k: (v.get("day") or 0) for k, v in (b.get("sources") or {}).items()}
    # 2026-12-11（深挖·产能）：**「已用满」必须按该源真正的上限算。**
    # 旧判据 `v >= lim`（lim=全局礼貌值 300）不看 sources[k].daily_cap：
    # 本项目所有源都是 daily_cap=0（不限量，用户 2026-11-21 口径），
    # 于是 bangumi=536、lite=377 被报成「源日配额已用满」——名字和 SQL 对不上，
    # 与 M43 同一个错。真正会挡源的是 `_eff_cap_of()`（显式 daily_cap 或失败惩罚额度）。
    _sat = []
    for _k, _v in used.items():
        _rec = (b.get("sources") or {}).get(_k) or {}
        try:
            _eff = GS._eff_cap_of(_rec, b.get("limits") or {}, time.time())
        except Exception:                                  # noqa: BLE001
            _eff = None
        if _eff and _eff < 100000000 and _v >= _eff:
            _sat.append(_k)
    rep["budget"] = {"daily_limit": lim, "used": used, "saturated": _sat}

    # 5) Emby 增长（与上次快照比）—— 同时记台账键数：
    #    只有「Emby 掉了、台账没掉」才是异常；Emby 回落到台账 = 同 Path 重复条目
    #    被清理后的**收敛**（E115/E125 口径），不是丢数据。
    ep = emby_episodes()
    try:
        import reconcile as _RC
        ledger_n = len(_RC.ledger_tgdb())
    except Exception:                                          # noqa: BLE001
        ledger_n = None
    hist = load(".gha_report_history.json", {})
    prev = None
    for d in sorted(hist):
        if d < today.isoformat():
            prev = (d, hist[d].get("episodes"), hist[d].get("ledger"))
    rep["emby_episodes"] = ep
    rep["ledger_keys"] = ledger_n
    rep["emby_surplus"] = (ep - ledger_n) if ledger_n else None
    # E539：差值拆成「合法多版本」与「解释不了」两段。台账按 key 去重、Emby 逐文件
    # 计数，`-HQ`/` 低码` 并存天然贡献 +1；只有扣掉它仍有剩余才是真异常。
    rep["emby_versions"] = _ledger_version_extra()
    rep["emby_unexplained"] = (
        (rep["emby_surplus"] - rep["emby_versions"])
        if (rep["emby_surplus"] is not None and rep["emby_versions"] is not None)
        else None)
    rep["emby_delta"] = (ep - prev[1]) if prev and prev[1] else None
    hist[today.isoformat()] = {"episodes": ep, "ledger": ledger_n, "ts": rep["ts"]}
    json.dump(hist, open(HIST, "w", encoding="utf-8"), ensure_ascii=False, indent=1)

    # 6) 判定
    dup_n, dup_top, dup_3h = duplicate_today()
    rep["dup_today"] = dup_n
    rep["dup_3h"] = dup_3h
    rep["dup_top"] = [{"series": s, "n": n} for s, n in dup_top]
    problems = []
    notes = []
    _bb0 = rep.get("byte_budget")
    _bb = _bb0 if isinstance(_bb0, dict) else {}
    _exhausted = bool(_bb.get("exhausted"))
    if _exhausted:
        # 预算见底的 0 产出是闸门在正常工作，不是故障：明日 00:00 自动重置。
        notes.append("今日字节预算已用完（%.0f/%.0fGB），runner 按闸门暂停领片，"
                     "明日 00:00 自动恢复" % (_bb.get("used_today_gb") or 0,
                                             _bb.get("daily_gb") or 0))
    elif rep["done_3h"] == 0 and not _bb.get("gate_holding"):
        problems.append("近 %d 小时没有新集登记（检查五路 runner 队列和源站预算）" % NO_FINISH_HOURS)
    if _bb.get("throttled"):
        notes.append("配额节流中（预算闸门）：剩 %.0fGB / %.1fh → %.1fGB/h，"
                     "物理上限约 %.1f 集/%dh（洗版 lane 已让路给新增集）"
                     % (_bb.get("remaining_gb") or 0, _bb.get("hours_left") or 0,
                        _bb.get("pace_gb_h") or 0, _bb.get("max_3h_eps") or 0,
                        NO_FINISH_HOURS))
    if _bb.get("gate_holding"):
        notes.append("预算闸门在拒（reason=%s，余 %.1f/%.1fGB）→ 近 %dh 产出不作为产能判据"
                     % (_bb.get("gate_reason") or "-", _bb.get("remaining_gb") or 0,
                        _bb.get("daily_gb") or 0, NO_FINISH_HOURS))
        # 但「预算还有一大半却一集不放」是另一回事：那是闸门口径/闸门本身卡住，
        # 必须报，否则闸门自己停摆也能一路绿。
        if not _exhausted and float(_bb.get("daily_gb") or 0) > 0 and \
                float(_bb.get("remaining_gb") or 0) > 0.30 * float(_bb.get("daily_gb") or 1):
            problems.append("闸门在拒但预算仍余 %.0f/%.0fGB（pace %.1fGB/h）："
                            "不是预算不足，是闸门口径或闸门本身卡住"
                            % (_bb.get("remaining_gb") or 0, _bb.get("daily_gb") or 0,
                               _bb.get("pace_gb_h") or 0))
    if isinstance(_supply, dict) and _supply.get("supply_bound"):
        # 供给侧的「没活」不是故障：额度用尽后 runner 会 NOJOB source_budget。
        # 这条 note 必须带数字，否则下一个人只能看到「产能低」却不知道为什么。
        notes.append("源站请求额度见底：今日剩余 %d 次（%d/%d 源有余额，按近24h实测 %.2f 次/集 ≈ 上限 %.0f 集），"
                     "维持 24h 均速需 %d 次 → 低产出是供给受限，不是管线停摆"
                     % (_supply.get("remaining") or 0, _supply.get("usable_sources") or 0,
                        _supply.get("total_sources") or 0, _supply.get("req_per_ep") or REQ_PER_EP,
                        _supply.get("max_eps_3h") or 0, _supply.get("need_requests") or 0))
    _gb = rep.get("gate_blocked_3h")
    _gb = _gb if isinstance(_gb, dict) else {}
    if _gb.get("secs", 0) >= 0.2 * NO_FINISH_HOURS * 3600 \
            and _gb.get("last_end") is not None and _gb["last_end"] < 5400:
        notes.append("近 %dh 里预算闸门按设计停了 %.0f 分钟（%s），刚放开 %.0f 分钟 → "
                     "产能判据本轮不适用，下一轮自动恢复"
                     % (NO_FINISH_HOURS, _gb["secs"] / 60.0,
                        ",".join(_gb.get("reasons") or []) or "-",
                        _gb["last_end"] / 60.0))
    if not rep["throughput_ok"]:
        _uho = upload_outage()
        rep["upload_outage"] = _uho
        if _upload_outage_explains(_uho, rep.get("last_finish")):
            notes.append("上传断流：近 %dh 有 %d 次零进展失败（%s–%s，lane=%s），"
                         "最后一次之后已恢复（最新落地 %s）→ 产能判据本轮不适用，下一轮自动恢复"
                         % (NO_FINISH_HOURS, _uho["n"],
                            time.strftime("%H:%M", time.localtime(_uho["first_ts"])),
                            time.strftime("%H:%M", time.localtime(_uho["last_ts"])),
                            ",".join(_uho.get("lanes") or []) or "-", rep["last_finish"]))
        else:
            problems.append("产能塌陷：近 %d h %d 条，24h 中位 %.1f 条/h（算术均值 %.1f，%s）"
                            "（仅 %.0f%%）"
                            % (NO_FINISH_HOURS, rep["done_3h"], rep["rate_24h_per_h"],
                               rep.get("rate_24h_mean_per_h") or 0.0,
                               ("预算上限 %.1f 条/h" % rep["rate_24h_cap_per_h"])
                               if rep.get("rate_24h_cap_per_h") else "均值含批量重登记",
                               100.0 * rep["done_3h"] / max(1e-9, rep["rate_24h_per_h"] * NO_FINISH_HOURS)))
    # 判据改成「近 3h 的 duplicate」，并同时参考完成数。
    # 全天累计会把修复前的历史一直带进来（今日一度 1107 条，修好后仍是 1107），
    # 让「已经好了」持续报警；真正该问的是「现在还在空转吗」。
    if dup_3h > max(30, 3 * rep["done_3h"]):
        problems.append("队列空转：近 3h %d 条 duplicate 扫描 vs 完成 %d 条（今日累计 %d，最多 %s）"
                        % (dup_3h, rep["done_3h"], dup_n,
                           ", ".join("%s×%d" % (s, n) for s, n in dup_top) or "-"))
    if rep["orphan_claims"]:
        problems.append("%d 个已确认孤儿 claim（心跳 stale 或无心跳且超回收阈值，claim_reap 15 分钟内释放）：%s"
                        % (len(rep["orphan_claims"]),
                           ", ".join("%s/%s(%s,%.0fmin)" % (c["file"], c["lane"],
                                                              c["series"] or "-", c["age_min"])
                                     for c in rep["orphan_claims"][:3])))
    q = dict(q) if not isinstance(q, dict) else q
    cold, total = new_done_cold_count()
    rep["queue_new_cold"] = cold
    rep["queue_new_scannable"] = max(0, total - cold)
    if not a.json:
        print("  [queue] new 队列 %d 条，其中 %d 条在 new_done 冷却中（7 天内不再扫），实际待扫 %d 条"
              % (total, cold, max(0, total - cold)))
    if rep.get('active_progress'):
        notes.append('当前有 %d 个上传任务正在落分片（见 active_progress）' % len(rep['active_progress']))
    if rep["stale_claims"]:
        problems.append("%d 个 claim 超过 %d 分钟待核对（年龄不是卡单证据；先查对应远端 job/manifest，不自动清理）"
                        % (len(rep["stale_claims"]), STALE_CLAIM_MIN))
    if rep.get("unresolved_failed_claims"):
        problems.append("失败 claim 超过 %d 分钟仍未释放（占着 lane 不出片，需 gha_cancel --run-id 释放）：%s"
                        % (FAILED_GRACE_MIN,
                           ", ".join("%s/%s(%s)" % (c["lane"], c["series"][:10],
                                                    c["error"][:24] or "failed")
                                     for c in rep["unresolved_failed_claims"][:3])))
    if q.get("fill", 0) == 0 and rep["done_today"]:
        problems.append("fill lane 队列已空（需要补队列，否则 fill 停摆）")
    if rep["budget"]["saturated"]:
        # 2026-11-13：配额打满本身不是故障 —— 每源 300/天是硬顶，用满说明在满负荷跑。
        # 真正的问题是「配额满了产能还没起来」，那已经被上面的 throughput_ok 抓住了。
        # 这里降级为提示：写进 notes，不进 problems，避免每天固定几条假 FAIL。
        sat = [str(x) for x in (rep["budget"]["saturated"] or [])]
        notes.append("源已到有效上限（显式 daily_cap 或下载失败惩罚额度；次日 00:00 CST 重置）：%s"
                     % ",".join(sat[:3]))
    _surplus = rep.get("emby_surplus")
    _surplus = int(_surplus) if isinstance(_surplus, (int, float)) else None
    if rep["emby_delta"] is not None and rep["emby_delta"] < 0:
        drop = abs(int(rep["emby_delta"]))
        surplus = _surplus
        prev_led = prev[2] if prev and len(prev) > 2 else None
        led_drop = (prev_led - rep["ledger_keys"]) if (prev_led and rep.get("ledger_keys")) else 0
        if led_drop > 0:
            problems.append("台账减少 %d 条（真实删除，查 drop_old / td_sweep 记录）" % led_drop)
        elif surplus is not None and abs(surplus) <= 2:
            _v = rep.get("emby_versions") or 0
            if _v:
                # E539：台账里有多版本（同 key 多 rel）时，Emby 条目数本就应比 key 数多，
                # 「对齐」可能是版本条目消失，不能默认是同 Path 重复被清掉。
                notes.append("Emby 集数 −%d 后与台账 key 数对齐（%d≈%d；台账多版本额外 %d 条）"
                             "—— Emby 逐文件计数，若多版本条目随之消失需核对，"
                             "不能默认是同 Path 重复清理" % (drop, ep, rep["ledger_keys"], _v))
            else:
                notes.append("Emby 集数 −%d 已收敛到台账（%d=%d，同 Path 重复条目清理，非丢失）"
                             % (drop, ep, rep["ledger_keys"]))
        else:
            problems.append("Emby 集数下降 %d（Emby 与台账差 %s）" % (drop, surplus))
    elif _surplus is not None and _surplus > 2:
        # E539：先扣合法多版本，再判剩余 —— 不能把差值一律写成「同 Path 重复」。
        _lvl, _txt = surplus_verdict(_surplus, rep.get("emby_versions"))
        if _lvl == "problem":
            problems.append(_txt)
        elif _lvl:
            notes.append(_txt)
    rep["verdict"] = "PASS" if not problems else ("FAIL" if rep["done_3h"] == 0 else "WARN")
    rep["problems"] = problems
    rep["notes"] = notes

    if a.json:
        print(json.dumps(rep, ensure_ascii=False, indent=1))
        return 0 if rep["verdict"] == "PASS" else (1 if rep["verdict"] == "WARN" else 2)

    print("== 远程上片日报（五路 runner）（%s）—— %s ==" % (rep["ts"], rep["verdict"]))
    print("  完成（%s）今日 %d 条 / 近 3h %d 条 / 近 24h 最后一次 %s"
          % (rep['completion_source'], rep["done_today"], rep["done_3h"], rep["last_finish"] or "无"))
    uploads = rep['uploads_today']
    if uploads is not None:
        print('  今日已计量上传 %.2f GiB（已测 %d 条，其中零字节 %d 条，另有 %d 条未知）'
              % (uploads['uploaded_bytes'] / 2**30, uploads['measured'], uploads['zero_bytes'], uploads['unknown']))
    print("  队列：new %d / fill %d / upgrade %d" % (q["new"], q["fill"], q["upgrade"]))
    print("  产能：近 %dh %.1f 条/h，过去 24h %.1f 条/h；duplicate 近3h %d / 今日累计 %d%s"
          % (NO_FINISH_HOURS, rep["rate_3h_per_h"], rep["rate_24h_per_h"], dup_3h, dup_n,
             ("（今日最多 %s）" % ", ".join("%s×%d" % (s, n) for s, n in dup_top)) if dup_top else ""))
    print("  Emby 集数 %d（较上次快照 %s）" % (ep, ("%+d" % rep["emby_delta"]) if rep["emby_delta"] is not None else "n/a"))
    print("  源配额：礼貌值 %s/天（daily_cap=0=不限）；已用 %s；请求余额 %s 次（%s 源可用）"
          % (rep["budget"]["daily_limit"],
             ", ".join("%s=%d" % kv for kv in list(used.items())[:4]) or "-",
             (_supply or {}).get("remaining", "?"),
             (_supply or {}).get("usable_sources", "?")))
    if rep["stale_claims"]:
        print("  待核对 claim（不可仅凭年龄清理）：%s" % ", ".join("%s/%s(%.0fmin)" % (c["file"], c["lane"] or "unknown", c["age_min"]) for c in rep["stale_claims"][:5]))
    if rep.get("slow_claims"):
        print("  慢但在跑：%s" % ", ".join("%s(%.0fmin，%.0fmin前有进度)"
                                          % (c["file"], c["age_min"], c["progress_min"]) for c in rep["slow_claims"][:5]))
    if problems:
        print("  问题：")
        for p in problems:
            print("    ✘", p)
    else:
        print("  ✅ 正常：有完成、无卡单、队列有余量、Emby 与台账一致")
    for n in notes:
        print("  ℹ", n)
    return 0 if rep["verdict"] == "PASS" else (1 if rep["verdict"] == "WARN" else 2)


if __name__ == "__main__":
    sys.exit(main())
