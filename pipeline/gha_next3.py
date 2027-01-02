#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""gha_next3.py — claim one task from the new/fill/upgrade lanes.

The three lanes share one global claim lock and one source-lease namespace:

  new      : whole series absent from the TG library, highest real quality
  fill     : missing episodes in an existing series, current series quality
  upgrade  : existing episode below 2160p, replace only with higher resolution
  upgrade2 : second runner shard of the same upgrade queue; a stable hash
             partition keeps the two shards from claiming the same episode

No media is downloaded here. stdout is JSON only; it is redirected to the
runner's private job file and must not be printed in Actions logs.
"""
import argparse
import atexit
import contextlib
import fcntl
import hashlib
import json
import os
import random
import re
import sqlite3
import subprocess
import sys
import time
import urllib.parse

import requests
import urllib3

# E622：probe_source() 的 verify=False 每次探测都会让 urllib3 发一条
# InsecureRequestWarning。cf.sfcj.org 一次失败的 fill 就在 next.err 里刷了
# 32779 条（占该文件 67%，~8MB），把真错误淹没、还随 logship 白传。
# 只屏蔽这一类警告，不改 verify=False 的行为（源站证书本来就无法校验）。
urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)

HERE = os.path.dirname(os.path.abspath(__file__))

RUNNER_ENV = "/opt/embytg-runner/runner.env"


def remote_slots():
    """远程节点持有的 TG 槽号（语义见 docs/NODES.md：TG_NODE_SLOTS = 远程槽）。

    2026-12-05（E364）：外部判据原来写死 `slot([5-9])`，把 AWS 的 slot3/slot4
    当成「本机槽」，于是去本机 runner.env 找 session → 永远 no_session，
    lane3/lane4 从 12-03 起空转 74 次重启（acc_perm 实测两号 ok=true）。
    槽号归属改成读配置：加一台机器/换一个槽号只改 TG_NODE_SLOTS，不再改代码。
    """
    v = os.environ.get("EMBYTG_REMOTE_SLOTS")
    if v is None:
        try:
            with open(RUNNER_ENV, encoding="utf-8", errors="ignore") as fh:
                for line in fh:
                    if line.startswith("TG_NODE_SLOTS="):
                        v = line.split("=", 1)[1].strip().strip('"').strip("'")
                        break
        except OSError:
            v = None
    if v is None:          # 配置缺失：保持 PC（slot5+）能跑的历史行为
        return {5, 6, 7, 8, 9}
    return {int(x) for x in re.findall(r"\d+", v)}


def is_external_run(run_id=None):
    """这个 claim 是否用「调用方自己的 session」（远端节点/PC），而不是本机槽。

    判据顺序：EMBYTG_EXTERNAL 显式声明 → EMBYTG_RUN_SLOT → run_id 里的 slotN。
    """
    if os.environ.get("EMBYTG_EXTERNAL") == "1" or os.environ.get("EMBYTG_WORKER") == "pc-bot":
        return True
    slot = 0
    try:
        slot = int(os.environ.get("EMBYTG_RUN_SLOT") or 0)
    except (TypeError, ValueError):
        slot = 0
    if not slot:
        m = re.search(r"slot(\d+)", str(run_id or ""))
        slot = int(m.group(1)) if m else 0
    return slot in remote_slots()

sys.path.insert(0, HERE)
import autoingest as A          # noqa: E402
import gha_state as GS          # noqa: E402
import post_ingest as P         # noqa: E402
import source_pull as SP        # noqa: E402
import src_guard as SG          # noqa: E402
import lane_queue as LQ         # noqa: E402
import quality_gate as QG       # noqa: E402 —— 画质判据唯一入口（两条线：STOCK/ADMIT）
import veto as _VETO            # noqa: E402 —— 假 4K 持久拒绝

LOCK = os.path.join(HERE, ".gha_next.lock")

# --- lane 锁看门狗 + 阶段标记（2026-11-25，E211） -------------------------
# 事故：fill 的 selector 卡在一个**没有超时**的 TLS 读上（ESTAB 到源站，
# 3h20m 零字节、无子进程），期间一直持有 `.gha_next.fill.lock`。三条 fill lane
# 每轮等满 --lock-wait 900s 后以 `reason=busy` 退出 —— 洗版整条线 3 小时
# 一次活都没领到，而 loop.log 里只有「GLOBAL_STOP reason=busy」，看不出是谁
# 卡住、卡在哪一步。判据错在「锁拿到就一直算健康」：锁没有租期、没有持有者、
# 没有阶段。现在三件事补齐：
#   ① socket 默认超时（兜住无 timeout 的裸读，任何一次读不再能挂死整条 lane）；
#   ② 看门狗写 `.gha_next.<lane>.lock.holder`（pid/持有秒数/阶段），超过
#      EMBYTG_LANE_LOCK_MAX_SEC 主动退出交回锁（flock 随进程退出释放）；
#   ③ timer_audit 读这个文件，持有超时 = 告警（不再等人去 fuser）。
LANE_LOCK_MAX_SEC = int(os.getenv("EMBYTG_LANE_LOCK_MAX_SEC", "1200"))
LANE_LOCK_BEAT_SEC = int(os.getenv("EMBYTG_LANE_LOCK_BEAT_SEC", "15"))
# 2026-12-13 04:2x（巡检 04:05）：claim 写完后的「豁免」不能是无限期。
# 证据：03:06–03:36 slot1、03:10–03:40 slot2 两端都等满 --lock-wait 1800s 才拿到
#   `reason=busy`，而它的两道旁路都不成立（lane 分片不存在；看门狗 1200s 会杀）。
#   推论只有一条：持锁进程 stage=claim_written（emit 之后）后卡住没退，看门狗
#   因为「claim 已写盘，别打断 runner」整段豁免 → fill 锁被一个卡死进程占 30 分钟，
#   同 lane 的 8 条 slot 全部 0 字节空转（近 3h 产能只剩 21%，daily_ops FAIL）。
#   正确做法：claim 写盘到进程退出之间只该有毫秒级工作，给 60s 宽限够了；
#   超过宽限说明它卡在退出路径上，claim 文件已在盘上，可以安全退出把锁交回。
LANE_LOCK_CLAIM_GRACE_SEC = int(os.getenv("EMBYTG_LANE_LOCK_CLAIM_GRACE_SEC", "60"))
_STAGE = {"name": "init"}


def stage(name):
    """记录当前阶段，写进 holder 健康文件 —— 出事时一眼看出卡在哪。"""
    _STAGE["name"] = name


def _start_lock_watchdog(lane):
    import threading
    holder = os.path.join(HERE, ".gha_next.%s.lock.holder" % lane)
    t0 = time.time()

    def _beat():
        while True:
            held = time.time() - t0
            st = _STAGE["name"]
            try:
                with open(holder, "w", encoding="utf-8") as fh:
                    json.dump({"pid": os.getpid(), "lane": lane,
                               "start": int(t0), "updated": int(time.time()),
                               "held_sec": int(held), "stage": st,
                               "max_sec": LANE_LOCK_MAX_SEC}, fh)
            except Exception:                            # noqa: BLE001
                pass
            # claim 写盘后给 60s 宽限（emit→退出是毫秒级）；超过仍不退＝卡在退出路径，
            # claim 文件已在盘上，安全退出交锁。否则卡死进程会让整条 lane 等满 1800s。
            over = held > LANE_LOCK_MAX_SEC and st != "claim_written"
            over_claimed = (st == "claim_written"
                            and held > LANE_LOCK_MAX_SEC + LANE_LOCK_CLAIM_GRACE_SEC)
            if over or over_claimed:
                print("  ! lane=%s 锁持有 %ds 超过上限 %ds（stage=%s）"
                      " → 主动退出把锁交回池子"
                      % (lane, held, LANE_LOCK_MAX_SEC, st),
                      file=sys.stderr, flush=True)
                os._exit(3)
            time.sleep(LANE_LOCK_BEAT_SEC)

    th = threading.Thread(target=_beat, daemon=True)
    th.start()
    return holder


def lock_holder_health(path=None):
    """给巡检用：返回 {"lane":..,"held_sec":..,"stage":..,"alive":bool} 或 None。"""
    try:
        if path is None:
            return None
        with open(path, encoding="utf-8") as fh:
            d = json.load(fh)
        pid = int(d.get("pid") or 0)
        alive = False
        if pid:
            try:
                os.kill(pid, 0)
                alive = True
            except OSError:
                alive = False
        d["alive"] = alive
        d["stale_sec"] = int(time.time() - float(d.get("updated") or 0))
        return d
    except Exception:                                    # noqa: BLE001
        return None


# 2026-11-13 软租约改造后，源解析不再整源排除被占用的源（那会让第 4/5 台
# 机器永远 NOJOB）。这里保留一个模块级硬排除集合，留空；将来若某个源彻底
# 不可用需要全局禁用，就往这里加，不要再用「被 claim 占用」当排除理由。
HARD_EXCLUDE = frozenset()
PAUSE_FILE = os.path.join(HERE, ".gha_paused")
CHANNELS_FILE = os.path.join(HERE, ".gha_channels.json")
CHANNEL_RR = os.path.join(HERE, ".gha_channel_rr")
CHANNEL_LOCK = os.path.join(HERE, ".gha_channel.lock")
NEW_DONE = os.path.join(HERE, ".gha_new_done.json")

# E410（2026-12-07 18:40）：**一次目录故障不许升级成两千条 7 天停泊。**
# 12-02 06:32–06:34 三分钟，emos 一口气写了 711 条 `hint_no_episodes`；
# 每条都是一次「200 + 0 集」的列集应答 —— 那是**源的目录坏了**，不是这 711
# 部剧都没有集。E401 已经把「不可信源的 0 集」从判据里摘掉，但**已经写下的
# 停泊**没人回收：实测 2,375 条仍在 7 天停泊里（2,351 条来自 emos），而停泊键
# 是 video_id（身份级），一个坏源可以因此把整部剧在**所有源**上冷藏一周。
# 这里加两道闸：① 写侧 —— 同源同 reason 在 300s 内已经写了 ≥50 条时，
# 本次**不升级**到 escalate_days（只写短冷却，让 6h 后那条正常的判定再来一次）；
# ② 读侧 —— `unpark_burst_parks()` 把历史上按爆发写下的 7 天停泊改回短冷却并
# 打散（24–72h），由 unpark_burst_parks.py / daily_ops 调用。
NEW_DONE_BURST_N = max(1, int(os.environ.get("NEW_DONE_BURST_N") or 50))
NEW_DONE_BURST_WIN = max(1, int(os.environ.get("NEW_DONE_BURST_WIN") or 300))
BURST_STAT = os.path.join(HERE, "logs", ".new_done_burst.json")

# E419（2026-12-08 自省）：停泊表是**整份读写**的，规模闸门必须在这里。
# 实测 20,540 条 / 2.5MB：单次读 36ms、单次写 101ms（全程持排它锁），而 18,765 条
# （91%）的 next_check 早已过去 —— 停泊已结束，记录只贡献体积与写放大。
# ① 过期超过 NEW_DONE_PRUNE_DAYS 天的记录在写入时顺手删掉（停泊本身早结束，
#    升级判定只在过期后很短时间内才需要 prev）；
# ② 读侧按 (路径, mtime, size) 快照缓存 60s：`new_done_hot()` 原来**每次调用**
#    都整份 json.load，而 run_new 的「源全饱和」分支对 items[:200] 逐条调它 →
#    一轮 7.2s 纯解析，5 万集时 200×90ms=18s。
NEW_DONE_PRUNE_DAYS = float(os.environ.get("NEW_DONE_PRUNE_DAYS") or 1.0)
NEW_DONE_PRUNE_AT = max(0, int(os.environ.get("NEW_DONE_PRUNE_AT") or 4000))
NEW_DONE_CACHE_TTL = float(os.environ.get("NEW_DONE_CACHE_TTL") or 60)

# 2026-11-17（E160）：「源站没有这一集」的按集冷却时长（小时）。
# 之前这种负证据一条都不落，同一集每轮重搜（今日 335 次源请求里 238 次
# 落在重复 target 上）。默认 6h：新上架的集最多晚 6h 被补到，
# 而重复请求从「每小时几十次」降到「每天 4 次」。
FILL_NO_SOURCE_COOL_HOURS = float(os.environ.get("FILL_NO_SOURCE_COOL_HOURS") or 6)

# 2026-12-13（自省，E557）：**「源站本轮不可用」要短退避，不是零退避、也不是 6h。**
# 事故形状（今日 aaa.yusen6.ccwu.cc 实测）：源站间歇性无应答（每镜像 25s 超时）时，
# 同一路径在 2 分钟内被连撞 5 次（00:02:13 / 02:39 / 03:06 / 03:33 / 04:00，
# 5+5+8 三轮爆发），46 次 status=0 累计 **1154 秒纯等待**。
# 根因不是熔断没生效，是这条「非缺片」分支**一条冷却都不落**（见 try_fill 里
# `_all_err` 分支）——原意是「别把源站故障记成缺片 6h」，结果推到另一极端：
# 零冷却 = 下一条 lane 立刻重撞，25s×N 白烧。
# 修法：源站本轮不可用 → 按集记 **分钟级** 冷却（默认 8 分钟，可用
# FILL_SOFT_FAIL_COOL_MIN 覆盖），既不让它冻半天，也不允许同一集被连撞。
SOFT_FAIL_COOL_MIN = float(os.environ.get("FILL_SOFT_FAIL_COOL_MIN") or 8)


def soft_unavailable(why):
    """这个 why 表示「源站本轮不可用（超时/坏应答/连不上）」而不是「源说有/没有」。"""
    return str(why or "").startswith("sources_unavailable")

# 这些 why 意味着「根本没向源站发请求」，不应占用 --max-attempts 名额。
CHARGE_FREE_WHY = {
    "cooldown", "series_active", "no_missing",           # 本地判据即可跳
    "hint_source_busy", "source_budget",                  # 预算/租约/源级熔断
    "hint_source_dead",                                   # 源已被判定列不出集（E228）
    "hint_no_episodes",                                   # 源成功列集但 0 集（E233）
    "hint_parked_source",                                 # 该源对这部剧已明确无集（E239）
    "hint_fetch_failed",                                  # 点名源当次取不到（30min 后重试）
    "existing_series",                                     # new 候选已在库，交给 fill
    "tmdb_kind_conflict",                                  # source Series 误用 movie TMDB
    "ep_backoff",                                         # 按集失败记忆冷却中（E516）
    "authoritative_episode_missing",                      # 源站列出的集不在权威季集表
}
NEW_BUILDER = os.path.join(HERE, "build_three_queues.py")
NEW_REFRESH = os.path.join(HERE, ".gha_new_refresh.json")
# 2026-11-15（E131）：老身份名 Codex-Korea-Ingest 是韩国节点时代的遗留，
# 它让协作日志看起来「一直有个 Codex 在干活」，实际是这三条脚本的机械写入。
# 用户已确认现在只有 hermes-ops 在维护，改成中性名以免误导排查。
AGENT = "embytg-pipeline"
# 授权闸门的自动重试间隔（6 小时）：够长不白烧配额，够短能自愈
GATE_RETRY_SEC = int(os.environ.get("GATE_RETRY_SEC", "21600"))
PLACEHOLDER = re.compile(r"^第\s*\d+\s*[集期]$")
CHANNEL_PART_LIMIT = 480000
# 2026-11-15（E106）：**lane 不再写死，从 config/scale.json 动态生成。**
#
# 原来 LANES/CURSOR_FILES/QUEUE_FILES 三张表都手写 new/new2/new3/new4/new5，
# 加一台机器就得改三处代码，而且 mode 与 lane 名的映射散落在十几处
# `if lane in ("new","new2",...)` 里 —— 加 new6 时漏改一处就是静默 bug。
#
# 现在：lane 名、归属机器、领哪个队列，全部来自配置文件。
# 加机器 = 往 config/scale.json 的 lanes.items 加一行，代码不用动。
def _load_scale():
    try:
        with open(os.path.join(HERE, "config", "scale.json"), encoding="utf-8") as fh:
            return json.load(fh) or {}
    except Exception:                                      # noqa: BLE001
        return {}


_SCALE = _load_scale()
_LANE_ITEMS = [x for x in (_SCALE.get("lanes", {}).get("items") or [])
               if isinstance(x, dict) and x.get("lane") and x.get("enabled", True)]

# lane → 领哪个队列（new/fill/upgrade）
LANE_MODE = {x["lane"]: (x.get("mode") or "new") for x in _LANE_ITEMS}
# 配置里没有时兜底，保证老逻辑仍能跑
if not LANE_MODE:
    LANE_MODE = {"new": "new", "new2": "new", "new3": "new", "new4": "new",
                 "new5": "new", "fill": "fill", "upgrade": "upgrade",
                 "upgrade2": "upgrade"}

LANES = tuple(LANE_MODE.keys())
CURSOR_FILES = {ln: os.path.join(HERE, ".gha_cursor_%s" % ln) for ln in LANES}
_QF = os.path.join(HERE, ".gha_queue_%s.json")
QUEUE_FILES = {ln: (_QF % LANE_MODE[ln]) for ln in LANES}
Q_RANK = QG.RANK
SE_RE = re.compile(r"[Ss](\d{1,2})[Ee](\d{1,4})")
VIDEO_MAGIC = (b"\x1aE\xdf\xa3", b"RIFF", b"\xff\xd8")
_EMBY_EP_CACHE = {}
_EMBY_NAME_CACHE = {}
# 2026-11-14：负结果不能永久缓存。
# 原来 `_EMBY_EP_CACHE[want] = ({}, "")` 对「Emby 里还没这部剧」写死进进程内字典，
# 同一进程后续调用全部命中空 mapping → 该剧每一集都被判「缺」→ 逐集探测 → duplicate 洪水。
# 王冠（tmdb 65494）今天 00:11–04:23 因此被记 160 条 duplicate：剧是**刚入库**，
# 六条 lane 每轮都撞一次，直到 new_done 冷却才停。
# 规则：空 mapping 只缓存 EMBY_NEG_TTL 秒；有内容的按 EMBY_POS_TTL 秒。
EMBY_NEG_TTL = float(os.environ.get("EMBYTG_EMBY_NEG_TTL", "90"))
EMBY_POS_TTL = float(os.environ.get("EMBYTG_EMBY_POS_TTL", "1800"))


class BadSource(RuntimeError):
    def __init__(self, label, reason, key=""):
        super().__init__(reason)
        self.label = str(label or "")
        self.reason = str(reason or "source_preflight_failed")[:200]
        # 这一集的去重键（state_key）：预检失败要按**条目**退避，
        # 不能只罚源（2026-12-10 自省，见 gha_state.record_preflight_failure）
        self.key = str(key or "")


class TooBig(RuntimeError):
    """M80（2026-12-13）：**实测**体积超过本轮单集上限。

    为什么它不能借用 BadSource：源没坏，它只是太大。

      · 记源失败 → 好源被自冻 10~30 分钟（E549 已经踩过：rc=5 记死链冻 24h）；
      · 记条目退避 → 这一集被冻 1~30 天，慢号一恢复就白等（上限是**本轮**的，
        换到快号 / 换到余量够的时段自然就够大）。

    事故原型（M79 的另一半，2026-12-12 20:54）：claim 上写着 slot5 单集上限
    1.20GB，实际建出 5.78GB 的单 —— 闸门只卡了源站**声明**的体积，
    而 make_job 自己后面又会用 probe 的实测体积覆盖它，覆盖完没人再比一次。
    """

    def __init__(self, label, reason, key="", cap_gb=None, actual_gb=None):
        super().__init__(reason)
        self.label = str(label or "")
        self.reason = str(reason or "oversize_after_probe")[:200]
        self.key = str(key or "")
        self.cap_gb = float(cap_gb or 0.0)
        self.actual_gb = float(actual_gb or 0.0)


# 2026-12-11（每日深挖·产能）：**一次运行内也要有上限。**
# 实测 slot1 15:15 那一轮：lite.cn2gias.uk 连续 6 条都是
# source_preflight_not_video（探针 total=0 magic=BAD），而 escalated 恒 False
# （30 分钟内有过成功下载 → 按设计不升级源级），于是同一轮把 6 个尝试名额
# 全烧在同一个坏响应上，最后 no_candidate 收场：121s + 6 次请求、零产出。
# 源级冷却会误伤健康源（lite 一天 100 次成功），但「**本轮**不再试它」是零成本的：
# 同源条目 continue 跳过，别的源照常跑；下一轮（约 2 分钟后）它自动回到候选。
PREFLIGHT_RUN_SKIP = int(os.environ.get("EMBYTG_PREFLIGHT_RUN_SKIP") or 2)

# 2026-12-12（E519）：**「这个源给出不是视频」不等于「这一集收不到」。**
# 实测：今天两班 163 条 `new: source preflight rejected`（lite 89 / goemby 10 /
# cf.sfcj.org 10 / ct.cdn 8 / 39.96 8 / aaa 7 / ibukifuko 4），而 `try_new` 拿到
# BadSource 后**直接把整条 item 放弃**（fill 车道早在 E132c 就改成换下一个候选，
# new 一直没跟上）。同一次 `resolve_series_all` 已经拿到 8 个源的集列表，
# 同一集在别的源上就在手里，却因为排在第一的源给了一个坏响应而白丢；
# 调用方还会顺手给这一集记一次长退避（第 3 次起 1 天）—— 841 条
# `source_preflight_not_video` 里有 458 条只失败过 1 次，就是这么来的。
# 修法：按 `valid_candidates` 已经算好的顺序，依次换下一个源的同一集；
# 只有**全部候选都失败**才把 BadSource 抛给调用方（那时才是「这集真没有」）。
# 上限用环境变量可覆盖：多试一个源的代价是一次预检（≤6s），
# 收益是一整集（3-5GB 下载 + 源配额下一轮再烧一次）。
NEW_PREFLIGHT_ALTS = int(os.environ.get("EMBYTG_NEW_PREFLIGHT_ALTS") or 2)


def make_job_first_ok(tries, make):
    """依次尝试多个候选，返回第一个 make() 成功的结果。

    前 N-1 次 BadSource 只打一行日志（源/候选、第几次），**最后一次**原样抛出，
    让调用方按「条目级缺陷」计费（E519）。`tries` 为空时直接抛 BadSource，
    调用方会走与原来相同的失败路径，不会静默返回 None。
    """
    last = None
    for i, t in enumerate(tries):
        try:
            return make(t)
        except (BadSource, TooBig) as bs:
            last = bs
            if i + 1 >= len(tries):
                raise
            if isinstance(bs, TooBig):
                print("new: %s 实测 %.2fGB > 本轮上限 %.2fGB，换下一个候选（M80 %d/%d）"
                      % (bs.label[:60], bs.actual_gb, bs.cap_gb, i + 2, len(tries)),
                      file=sys.stderr, flush=True)
            else:
                print("new: %s 不是视频，换下一个候选（E519 %d/%d）"
                      % (bs.label[:60], i + 2, len(tries)), file=sys.stderr, flush=True)
    raise last or BadSource("", "source_preflight_no_alternates")


def _note_preflight_run_skip(label, reason, escalated, counter, skip_labels,
                             allowed, limit=None):
    """记一次预检失败，返回 (skip_labels, allowed, 本轮是否已跳过该源)。

    只处理「不是视频」这一类条目级缺陷；escalated=True 说明已经升级为源级
    冷却（由调用方统一过滤），这里不重复记。
    """
    if escalated or not str(reason or "").startswith("source_preflight_not_video"):
        return skip_labels, allowed, False
    label = str(label or "")
    if not label:
        return skip_labels, allowed, False
    n = int(counter.get(label, 0)) + 1
    counter[label] = n
    lim = PREFLIGHT_RUN_SKIP if limit is None else int(limit)
    if n < lim:
        return skip_labels, allowed, False
    skip_labels.add(label)
    return skip_labels, [x for x in allowed if x != label], True


# 2026-11-14（E075）：本次进程持有的 TG session 租约 (slot, run_id) 或 None。
# 领片成功 → 交给 claim（由 gha_cancel/gha_finish 归还）；
# 领片失败 / 异常 → 由 finally 里的 release_held_lease() 立刻归还。
_HELD_LEASE = None


def hold_lease(slot, rid):
    global _HELD_LEASE
    _HELD_LEASE = (slot, rid)


def release_held_lease():
    """归还本进程仍持有的租约（成功领片后调用 clear_held_lease 避免误还）。"""
    global _HELD_LEASE
    if _HELD_LEASE is None:
        return
    slot, rid = _HELD_LEASE
    _HELD_LEASE = None
    try:
        GS.slot_release(slot, rid)
    except Exception:                                  # noqa: BLE001
        pass


def clear_held_lease():
    """领片成功：租约随 claim 走，本进程不再负责归还。"""
    global _HELD_LEASE
    _HELD_LEASE = None


def emit(obj):
    stage("claim_written" if (isinstance(obj, dict) and obj.get("ok") and obj.get("job"))
          else "emit_%s" % (obj.get("reason") if isinstance(obj, dict) else "?"))
    print(json.dumps(obj, ensure_ascii=False), flush=True)


def read_claim(lane="fill"):
    return GS.read_claim(lane)


def read_claims():
    return GS.read_claims()


def write_claim(lane, job, discovered_at=None, *, worker=None):
    if worker:
        job['worker'] = worker
    GS.write_claim(lane, job)
    try:
        import ingest_events
        owner = sweep_owner(str(job.get('run_id') or ''))
        ingest_events.lifecycle('claimed', dict(job, sweep_owner=owner, discovered_at=discovered_at),
                                os.path.join(HERE, '.landings'))
    except Exception as error:
        print('claim event unavailable', job.get('run_id'), error, file=sys.stderr)


def refresh_new_queue(limit=500, cooldown=3600):
    """Refill the permanent new lane from TODB without touching fill/upgrade."""
    try:
        last = float(json.load(open(NEW_REFRESH, encoding="utf-8")).get("ts") or 0)
    except Exception:                                      # noqa: BLE001
        last = 0
    if time.time() - last < cooldown:
        return {"ok": False, "reason": "new_builder_cooldown"}
    if not os.path.exists(NEW_BUILDER):
        return {"ok": False, "reason": "new_builder_missing"}
    try:
        p = subprocess.run(
            [sys.executable, NEW_BUILDER, "--lane", "new",
             "--new-limit", str(limit)],
            cwd=HERE, capture_output=True, text=True, timeout=300)
        row = {"ts": int(time.time()), "rc": p.returncode,
               "stdout": (p.stdout or "")[-500:],
               "stderr": (p.stderr or "")[-500:]}
        with open(NEW_REFRESH, "w", encoding="utf-8") as fh:
            json.dump(row, fh, ensure_ascii=False)
        os.chmod(NEW_REFRESH, 0o600)
        return {"ok": p.returncode == 0, "reason": "built" if p.returncode == 0
                else "new_builder_failed", "detail": row}
    except Exception as e:                                 # noqa: BLE001
        return {"ok": False, "reason": "new_builder_failed",
                "detail": str(e)[:200]}


def broadcast(msg):
    try:
        subprocess.run([sys.executable, os.path.join(HERE, "agent_log.py"), "note",
                        "--name", AGENT, "--task", "五路 runner 上片",
                        "--broadcast", msg],
                       capture_output=True, text=True, timeout=30)
    except Exception:                                      # noqa: BLE001
        pass


def dedupe_new_items(items):
    """Deduplicate new-lane series without collapsing source identities."""
    merged = {}
    order = []
    for raw in items:
        if not isinstance(raw, dict):
            continue
        item = dict(raw)
        source = str(item.get("source_label") or "")
        source_id = str(item.get("source_series_id") or "")
        video_id = str(item.get("video_id") or "")
        tmdb = str(item.get("tmdb") or "")
        if source and source_id:
            key = ("source", source, source_id)
        elif video_id:
            key = ("video", video_id)
        elif tmdb:
            key = ("episode", tmdb, str(item.get("season") or ""),
                   str(item.get("ep") or ""),
                   str(item.get("priority_target") or ""))
        else:
            key = ("title", str(item.get("series") or ""),
                   str(item.get("year") or ""), str(item.get("lib") or ""))
        if key not in merged:
            merged[key] = item
            order.append(key)
            continue
        current = merged[key]
        if not current.get("source_label") and item.get("source_label"):
            current["source_label"] = item["source_label"]
        if not current.get("source_series_id") and item.get("source_series_id"):
            current["source_series_id"] = item["source_series_id"]
        old_missing = current.get("missing")
        new_missing = item.get("missing")
        if isinstance(old_missing, list) or isinstance(new_missing, list):
            current["missing"] = sorted({int(ep) for ep in (old_missing or [])}
                                         | {int(ep) for ep in (new_missing or [])})
    return [merged[key] for key in order]


def ingest_busy():
    try:
        p = subprocess.run(["pgrep", "-af", "autoingest.py --run|source_pull.py"],
                           capture_output=True, text=True, timeout=10)
        return any(("autoingest.py --run" in x or "source_pull.py" in x)
                   and "gha_" not in x for x in (p.stdout or "").splitlines())
    except Exception:                                      # noqa: BLE001
        return False


def duplicate_log(item, ep, key, target, why, season=None):
    try:
        with open(os.path.join(HERE, "logs", "autoingest.log"), "a", encoding="utf-8") as f:
            f.write(json.dumps({"ts": time.strftime("%F %T"), "event": "duplicate",
                                "source": "github_actions",
                                "lane": item.get("lane"), "series": item["series"],
                                # 2026-11-14：以前取 item.get("season")，但命中 duplicate 时
                                # item2 还没设置 season → 王冠 160 条日志全是 season:null，
                                # 无法区分「S01E1 还是 S02E1 被判重」，排查成本翻倍。
                                # 优先用调用方给的 season（来自 by_ep 的 key）。
                                "season": (season if season is not None
                                           else item.get("season")),
                                "ep": ep, "key": key,
                                "why": why, "target": target},
                               ensure_ascii=False) + "\n")
    except Exception:                                      # noqa: BLE001
        pass


def channel_pool():
    channels = []
    limit = CHANNEL_PART_LIMIT
    try:
        data = json.load(open(CHANNELS_FILE, encoding="utf-8"))
        limit = int(data.get("part_limit") or limit)
        for row in data.get("channels") or []:
            cid = int(row.get("id") or 0)
            if cid and cid not in channels:
                channels.append(cid)
    except Exception:                                      # noqa: BLE001
        pass
    if not channels:
        try:
            cid = int(A.CFG.get("store_channel_id") or 0)
            if cid:
                channels.append(cid)
        except Exception:                                  # noqa: BLE001
            pass
    return channels, limit


def choose_store_channel():
    channels, part_limit = channel_pool()
    if not channels:
        return 0, []
    with open(CHANNEL_LOCK, 'a+', encoding='utf-8') as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        counts = {}
        try:
            rows = A.psql_rows(
                "select channel_id,count(*) from file_parts group by channel_id;")
            for line in rows.splitlines():
                f = line.split("|")
                if len(f) >= 2:
                    counts[int(f[0])] = int(f[1])
        except Exception:
            counts = {}
        usable = [c for c in channels if counts.get(c, 0) < part_limit]
        if not usable:
            raise RuntimeError("所有存储频道都接近分片上限，需先加频道")
        try:
            idx = int(open(CHANNEL_RR, encoding="utf-8").read().strip() or 0)
        except Exception:
            idx = 0
        ordered = usable[idx % len(usable):] + usable[:idx % len(usable)]
        selected = min(ordered, key=lambda cid: counts.get(cid, 0))
        tmp = CHANNEL_RR + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            f.write(str((usable.index(selected) + 1) % len(usable)))
        os.chmod(tmp, 0o600)
        os.replace(tmp, CHANNEL_RR)
    return selected, usable


def load_cursor(lane):
    try:
        return max(0, int(open(CURSOR_FILES[lane], encoding="utf-8").read().strip() or 0))
    except Exception:                                      # noqa: BLE001
        return 0


def save_cursor(lane, value):
    path = CURSOR_FILES[lane]
    tmp = path + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        f.write(str(int(value)))
    os.chmod(tmp, 0o600)
    os.replace(tmp, path)


def sweep_owner(run_id):
    owner = 'gha' if run_id.startswith('gha-auto-slot') else str(rate_slot_of(0, run_id))
    node = os.environ.get('EMBYTG_SWEEP_OWNER', '').strip()
    if node and owner != 'gha':
        owner += '-' + hashlib.sha256(node.encode()).hexdigest()[:16]
    return owner


def priority_path(lane, run_id):
    return os.path.join(HERE, 'logs', '.priority-%s-%s.json' % (lane, sweep_owner(run_id)))


def pending_higher_lane(lane, run_id):
    higher = []
    if lane != 'fill':
        higher.append('fill')
    if lane.startswith('new'):
        higher.extend(name for name in ('upgrade', 'upgrade2') if name in LANES)
    for name in higher:
        marker = priority_path(name, run_id)
        if not os.path.exists(marker):
            continue
        qpath = QUEUE_FILES.get(name)
        if not qpath or not os.path.exists(qpath):
            continue
        try:
            with open(qpath, encoding='utf-8') as stream:
                payload = json.load(stream) or {}
            items = [GS.norm_job(item) for item in (payload.get('items') or [])]
            if name == 'fill':
                items = list(fill_batches(items, 2, set(), set()))
            current = {sweep_key(item) for item in items}
            with open(marker, encoding='utf-8') as stream:
                seen = json.load(stream) or []
            marked = {token.partition(':')[0] for token in seen
                      if isinstance(token, str) and token}
        except (OSError, TypeError, ValueError, AttributeError):
            continue
        if current and (not marked or (current & marked and current - marked)):
            return name
    return None


def sweep_key(item):
    identity = [item.get(field) for field in ('tmdb', 'series', 'season', 'ep', 'current_rel',
                                              'current_quality', 'current_size', 'target_quality',
                                              'source_label', 'source_series_id', 'missing', 'lib', 'dir')]
    return hashlib.sha256(json.dumps(identity, sort_keys=True).encode()).hexdigest()


def fill_batches(items, limit, hot, resident, forced=()):
    limit = max(1, limit)
    forced = set(forced or ())
    # Build each series' batches first, then interleave one batch per series.
    # This prevents a long-running series from consuming the whole bounded scan.
    per_series = []
    for item in items:
        kept = item_keep_eps(item, resident)
        episodes = sorted({int(ep) for ep in item.get('missing') or []}, reverse=True)
        pending = [ep for ep in episodes if ep in kept or f"{item.get('tmdb')}:{item.get('season')}:{ep}" in forced or not ep_cooled(hot, item, item['season'], ep)]
        pending.sort(key=lambda ep: ep not in kept)
        batches = []
        for offset in range(0, len(pending), limit):
            batch = pending[offset:offset + limit]
            batches.append(dict(item, missing=batch,
                                _partial_season=len(batch) < len(episodes),
                                _forced_fill=any(f"{item.get('tmdb')}:{item.get('season')}:{ep}" in forced for ep in batch)))
        if batches:
            per_series.append(batches)
    for round_index in range(max((len(batches) for batches in per_series), default=0)):
        for batches in per_series:
            if round_index < len(batches):
                yield batches[round_index]


SIZE_HINT_DB = os.environ.get("EMBYTG_SIZE_HINT_DB") or os.path.join(HERE, ".size_hint.db")
SIZE_HINT_TTL_SEC = float(os.environ.get("EMBYTG_SIZE_HINT_TTL_SEC", str(14 * 86400)))


def _size_hint_url_fp(url):
    try:
        parsed = urllib.parse.urlsplit(str(url or ""))
        token = "%s://%s%s" % (parsed.scheme, parsed.netloc, parsed.path)
    except Exception:
        token = str(url or "")
    return hashlib.sha256(token.encode("utf-8", "replace")).hexdigest()[:20]


def _size_hint_write(source_label, tmdb, season, ep, quality, source_id, size, url, status="ok"):
    # Advisory only; real Range probe and quality gates remain authoritative.
    if not source_label or not tmdb or not season or not ep or not size:
        return
    con = None
    try:
        con = sqlite3.connect(SIZE_HINT_DB, timeout=1.0)
        con.execute("PRAGMA busy_timeout=1000")
        con.execute("PRAGMA journal_mode=WAL")
        con.execute("CREATE TABLE IF NOT EXISTS size_hint (source_label TEXT NOT NULL, tmdb INTEGER NOT NULL, season INTEGER NOT NULL, ep INTEGER NOT NULL, quality TEXT NOT NULL, source_id TEXT NOT NULL, size INTEGER NOT NULL, observed_at REAL NOT NULL, url_fp TEXT, probe_status TEXT, PRIMARY KEY(source_label,tmdb,season,ep,quality,source_id))")
        con.execute("INSERT INTO size_hint(source_label,tmdb,season,ep,quality,source_id,size,observed_at,url_fp,probe_status) VALUES(?,?,?,?,?,?,?,?,?,?) ON CONFLICT(source_label,tmdb,season,ep,quality,source_id) DO UPDATE SET size=excluded.size,observed_at=excluded.observed_at,url_fp=excluded.url_fp,probe_status=excluded.probe_status", (str(source_label), int(tmdb), int(season), int(ep), str(quality or "na"), str(source_id or ""), int(size), time.time(), _size_hint_url_fp(url), str(status)))
        con.commit()
    except Exception as exc:
        print("SIZE_HINT_WRITE_IGNORED %s" % type(exc).__name__, file=sys.stderr, flush=True)
        try:
            if con is not None:
                con.rollback()
        except Exception:
            pass
    finally:
        if con is not None:
            con.close()


def _size_hint_samples(tmdbs):
    out = {}
    if not tmdbs or not os.path.exists(SIZE_HINT_DB):
        return out
    con = None
    try:
        con = sqlite3.connect("file:%s?mode=ro" % SIZE_HINT_DB, uri=True, timeout=2.0)
        cutoff = time.time() - SIZE_HINT_TTL_SEC
        unique = sorted({int(x) for x in tmdbs if x})
        for offset in range(0, len(unique), 400):
            batch = unique[offset:offset + 400]
            marks = ",".join("?" for _ in batch)
            rows = con.execute("SELECT source_label,tmdb,season,size FROM size_hint WHERE observed_at>=? AND probe_status=? AND tmdb IN (%s)" % marks, [cutoff, "probed"] + batch)
            for source, tmdb, season, size in rows:
                try:
                    out.setdefault((int(tmdb), int(season), str(source)), []).append(int(size))
                except (TypeError, ValueError):
                    continue
    except Exception:
        return {}
    finally:
        if con is not None:
            con.close()
    return out


def _size_hint_episode_samples(tmdbs):
    """Return recent real probe sizes keyed by work/season/episode/source.

    This is advisory ordering only.  Runtime source resolution and all quality
    and size gates remain authoritative in try_fill().
    """
    out = {}
    if not tmdbs or not os.path.exists(SIZE_HINT_DB):
        return out
    con = None
    try:
        con = sqlite3.connect("file:%s?mode=ro" % SIZE_HINT_DB, uri=True, timeout=2.0)
        cutoff = time.time() - SIZE_HINT_TTL_SEC
        unique = sorted({int(x) for x in tmdbs if x})
        for offset in range(0, len(unique), 400):
            batch = unique[offset:offset + 400]
            marks = ",".join("?" for _ in batch)
            rows = con.execute(
                "SELECT source_label,tmdb,season,ep,size FROM size_hint "
                "WHERE observed_at>? AND probe_status=? AND tmdb IN (%s)" % marks,
                [cutoff, "probed"] + batch)
            for source, tmdb, season, ep, size in rows:
                try:
                    key = (int(tmdb), int(season), int(ep), str(source))
                    out.setdefault(key, []).append(int(size))
                except (TypeError, ValueError):
                    continue
    except Exception:
        return {}
    finally:
        if con is not None:
            con.close()
    return out


def order_fill_for_size(items, cap_bytes, resident, forced, priority_targets):
    """Prioritize seasons likely to fit a slow slot's measured byte cap."""
    if not items or cap_bytes <= 0:
        return items
    tmdbs = sorted({int(x.get('tmdb') or 0) for x in items if x.get('tmdb')})
    if not tmdbs:
        return items
    by_season = {}
    con = sqlite3.connect('file:%s?mode=ro' % A.TGDB, uri=True, timeout=5)
    try:
        for offset in range(0, len(tmdbs), 400):
            batch = tmdbs[offset:offset + 400]
            marks = ','.join('?' for _ in batch)
            rows = con.execute(
                "select tmdb,rel,size from resource_state where kind='episode' "
                "and tmdb in (%s) and size>0" % marks, batch)
            for tmdb, rel, size in rows:
                match = re.search(r'/Season[ ]*([0-9]+)', str(rel or ''), re.I)
                if match:
                    season = int(match.group(1))
                else:
                    match = re.search(r'[Ss]([0-9]{1,2})[Ee][0-9]{1,4}', str(rel or ''))
                    season = int(match.group(1)) if match else 0
                by_season.setdefault((int(tmdb), season), []).append(int(size))
    finally:
        con.close()
    hint_by_season = _size_hint_samples(tmdbs)
    hint_by_episode = _size_hint_episode_samples(tmdbs)
    ranked = []
    eligible = 0
    for index, item in enumerate(items):
        _tmdb = int(item.get('tmdb') or 0)
        _season = int(item.get('season') or 0)
        samples = by_season.get((_tmdb, _season), ())
        if not samples:
            _hint_values = []
            _source = str(item.get('source_label') or "")
            if _source:
                _hint_values.extend(hint_by_season.get((_tmdb, _season, _source), ()))
            else:
                for (_ht, _hs, _hl), _vals in hint_by_season.items():
                    if _ht == _tmdb and _hs == _season:
                        _hint_values.extend(_vals)
            samples = _hint_values
        if not samples:
            size_rank = (2, 0)
        else:
            ordered = sorted(samples)
            median = ordered[len(ordered) // 2]
            # For a slow lane, fitting smaller files completes more episodes
            # within the same Telegram budget and reduces lease occupancy.
            size_rank = (0, median) if median <= cap_bytes else (1, median)
            eligible += int(median <= cap_bytes)

        # A season-level median cannot choose among the small batches produced
        # by fill_batches(): try_fill() still examines the first two episodes
        # in each batch. Use recent real probe sizes for the concrete missing
        # episodes so a known 163MB episode is reached before unknown/large
        # episodes in the same season. This changes ordering only; try_fill()
        # still performs a fresh probe and all normal gates.
        _source = str(item.get('source_label') or '')
        episode_values = []
        for _ep in item.get('missing') or []:
            _vals = hint_by_episode.get((_tmdb, _season, int(_ep), _source), ()) if _source else ()
            if not _vals:
                _vals = [v for (_ht, _hs, _he, _hl), values in hint_by_episode.items()
                         if _ht == _tmdb and _hs == _season and _he == int(_ep)
                         for v in values]
            episode_values.extend(_vals)
        _fit_episode = [v for v in episode_values if v <= cap_bytes]
        if _fit_episode:
            episode_rank = (0, min(_fit_episode))
        elif episode_values:
            episode_rank = (1, min(episode_values))
        else:
            episode_rank = (2, 0)
        keep_rank = 0 if item_keep_eps(item, resident) else 1
        priority_rank = 0 if (str(item.get('tmdb')) in priority_targets or any(
            f"{item.get('tmdb')}:{item.get('season')}:{ep}" in forced
            for ep in item.get('missing') or [])) else 1
        # Small historical files are useful only when the queued item has a
        # source that can be probed immediately. Dynamic-search items without
        # a label otherwise consume the slow slot's entire scan window.
        source_rank = 0 if item.get('source_label') else 1
        ranked.append((keep_rank, priority_rank, source_rank, *episode_rank, *size_rank, index, item))
    if eligible:
        print('fill: slot%d 容量优先（可完成小集优先）%d / %d 季（cap=%.0fMB）'
              % (int(os.environ.get('EMBYTG_RUN_SLOT') or 0), eligible,
                 len(items), cap_bytes / 1e6), file=sys.stderr, flush=True)
    return [entry[-1] for entry in sorted(ranked)]


def remember_retry_size(item, size):
    if item is not None and '_retry_size' in item and size > 0:
        item['_retry_size'] = min(item['_retry_size'] or size, size)


def sweep_pending(items, path, max_bytes=0):
    # Queue files are rebuilt independently from this fairness marker.  A
    # stale marker from an older queue can mark every current item as already
    # scanned and leave all uploaders at attempts=0/no_job. Expire it before
    # applying the marker so a fresh queue is consumable again.
    try:
        marker_age = time.time() - os.path.getmtime(path)
        marker_ttl = float(os.environ.get("GHA_SWEEP_MARKER_TTL", "900"))
        if marker_age > max(60.0, marker_ttl):
            os.unlink(path)
    except (OSError, ValueError, TypeError):
        pass
    try:
        with open(path, encoding='utf-8') as stream:
            seen = set(json.load(stream))
    except (OSError, ValueError, TypeError):
        seen = set()
    keys = {id(item): sweep_key(item) for item in items}
    current = set(keys.values())
    retained = set()
    scanned = set()
    for token in seen:
        if not isinstance(token, str):
            continue
        key, separator, threshold = token.partition(':')
        if key not in current:
            continue
        if separator and (not threshold.isdecimal() or len(threshold) > 20 or max_bytes >= int(threshold)):
            continue
        retained.add(token)
        scanned.add(key)
    return [item for item in items if keys[id(item)] not in scanned], keys, retained


def save_sweep(path, seen):
    if not seen:
        try:
            os.unlink(path)
        except FileNotFoundError:
            pass
        return
    os.makedirs(os.path.dirname(path), exist_ok=True)
    temp = path + '.tmp'
    with open(temp, 'w', encoding='utf-8') as stream:
        json.dump(sorted(seen), stream)
    os.replace(temp, path)


def _session_speeds(now_min=180):
    """每个 session 的实测上传速率（MB/s）→ {slot: mbps}。

    2026-11-15（E134）：**选槽不能只看「谁最闲」，TG 会按账号当天流量限速。**
    实测 session1 当天已上传约 200GB，18:35 起从 4~5 MB/s 掉到 1.25 MB/s，
    而分配逻辑仍按「最闲优先」把活派给它 → 1.46GB 一集要传 19 分钟，
    近 3h 产能从 12 集/h 掉到 3 集/h（同机 session2 一直是 3.8 MB/s）。
    速率本来就记在 upload.log 里（`合计 X GB` / `用时 Ns`），读出来用即可。

    量法：**只看已完成任务**的 effective MB/s（合计/用时），每槽取最新一份；
    没有完成样本的在飞任务用「累计 MB/s」兜底。在飞长任务的累计值是全程
    平均，尾部变慢时会低估，不能当现状。
    """
    base = os.environ.get("EMBYTG_RUNNER_WORK", "/opt/embytg-runner/work")
    now = time.time()
    done, live = {}, {}
    try:
        names = os.listdir(base)
    except OSError:
        return {}
    for nm in names:
        p = os.path.join(base, nm, "upload.log")
        try:
            mt = os.path.getmtime(p)
            age = now - mt
            if age > now_min * 60:
                continue
            txt = open(p, encoding="utf-8", errors="ignore").read()[-6000:]
        except OSError:
            continue
        ss = re.findall(r"session=(\d+)", txt)
        if not ss:
            continue
        try:
            slot = int(ss[-1])
        except ValueError:
            continue
        if slot <= 0:
            continue
        _sz = re.findall(r"合计\s+([\d.]+)\s*GB", txt)
        _du = re.findall(r"用时\s+([\d.]+)s", txt)
        spd = None
        if _sz and _du and float(_du[-1]) > 0:
            spd = float(_sz[-1]) * 1024.0 / float(_du[-1])
            if slot not in done or mt > done[slot][0]:
                done[slot] = (mt, spd)
        else:
            _c = re.findall(r"累计\s+([\d.]+)\s*MB/s", txt)
            if _c and float(_c[-1]) > 0 and (slot not in live or mt > live[slot][0]):
                live[slot] = (mt, float(_c[-1]))
    out = {k: v[1] for k, v in live.items()}
    out.update({k: v[1] for k, v in done.items()})     # 完成样本优先
    return out


def _demote_throttled(order, speeds, ratio=0.5):
    """把被限速的 session 压到候选队尾（不是拉黑）。

    判据：本次速率 < ratio × 同机**最快**账号的速率 → 这次排最后。
    用相对值而不是绝对阈值：线路整体变慢时不会把全班都判死。
    一个健康候选都不剩（全班一起慢）→ 退回原顺序，排序不能让 lane 停摆；
    没有样本的槽视为健康（宁可试一下，也不能因为没数据就饿死账号）。
    """
    if not speeds or len(order) < 2:
        return list(order)
    top = max(speeds.values() or [0])
    if top <= 0:
        return list(order)
    good = [s for s in order if not (0 < speeds.get(s, 0) < ratio * top)]
    bad = [s for s in order if s not in good]
    return good + bad if good else list(order)


def pool_cooling(path=None, now=None):
    """正在冷却中的账号槽 → 剩余秒数（读 /opt/embytg-runner/config/tg_pool.json）。

    2026-11-27（E224）：**冷却记录必须真的影响派活，否则等于没有。**

    事故形状（08:05 的「整单失败×39」主因）：slot2 的号上传时「675s 零区段落地」，
    pc_upload 按 E221 正确记了 stall_no_part，连败两次 → tg_pool 给它 30 分钟
    cooldown。**但冷却只作用在 pc_upload 的多会话权重上**，而四条 lane 各自
    `--session-slot` 单会话，权重恒为 1.0 —— 冷却对派活毫无作用。于是冷却一到点
    又被派 1.4–3.1GB 的集，再空转 11 分钟、再烧一次源站下载（实测 slot2 占了
    历史失败的最大头）。判据错在「选槽只看谁最闲 + 最近速率样本」，
    「刚才一段都没传上去」这个**已记录的失败**根本没进候选排序。
    """
    p = path or os.getenv("EMBYTG_TG_POOL", "/opt/embytg-runner/config/tg_pool.json")
    t = time.time() if now is None else float(now)
    out = {}
    try:
        with open(p, encoding="utf-8") as fh:
            d = json.load(fh)
    except Exception:                                       # noqa: BLE001
        return out
    for k, e in (d.get("nodes") or {}).items():
        if not isinstance(e, dict):
            continue
        try:
            # E588（2026-12-14）：运营停泊 `park_until` 与自动冷却分开存，但**都要挡派活**。
            # 21:30 给 slot2 设的 6h 停泊被 23:27 一单在飞作业的收尾成功擦掉（那单 21:10 就在飞），
            # 23:30 它又领了一单 2.3h/520MB。停泊只能被时间或人解除。
            left = max(float(e.get("cooldown_until") or 0),
                       float(e.get("park_until") or 0)) - t
            slot = int(k)
        except (TypeError, ValueError):
            continue
        if left > 0 and slot > 0:
            out[slot] = left
    return out


def pool_parked(path=None, now=None):
    """运营停泊中的账号槽 → 剩余秒数（只看 park_until，不含自动冷却）。

    2027-01-02：**停泊必须挡 fill lane。** `pool_cooling()` 把 park_until 与
    cooldown_until 并成一个字典，而 session_slot 的钉死分支为了「fill 可以试
    小片」把冷却槽整个放行 → 人工停泊也被一起放行。实测 slot1 昨天 12:30 停泊
    12h，期间仍 CLAIMED 17 单（0.03MB/s 小片），限速窗口根本没等到过期；
    slot4/5/6 同理。停泊是运营决定（等 TG 限速窗口过期/避让），与自动冷却
    （fill 可试小片）语义不同，必须单独挡。
    """
    p = path or os.getenv("EMBYTG_TG_POOL", "/opt/embytg-runner/config/tg_pool.json")
    t = time.time() if now is None else float(now)
    out = {}
    try:
        with open(p, encoding="utf-8") as fh:
            d = json.load(fh)
    except Exception:                                       # noqa: BLE001
        return out
    for k, e in (d.get("nodes") or {}).items():
        if not isinstance(e, dict):
            continue
        try:
            left = float(e.get("park_until") or 0) - t
            slot = int(k)
        except (TypeError, ValueError):
            continue
        if left > 0 and slot > 0:
            out[slot] = left
    return out


def filter_cooling(order, cooling):
    """去掉冷却中的槽；全在冷却 → 按剩余冷却从短到长（不停摆）。返回 (order, dropped)。"""
    if not cooling:
        return list(order), []
    warm = [s for s in order if s not in cooling]
    cool = [s for s in order if s in cooling]
    if not warm:
        cool.sort(key=lambda s: (cooling[s], s))
        return cool, []
    return warm, cool


def _no_slot_diag(order, run_id):
    """全槽都租不到时，把每个候选槽的现场压成一行打到 stderr（E439 遗留项）。

    为什么要有：`no_session` 只告诉调用方「没号」，不告诉人「为什么没号」。
    2026-12-09 slot5 连续 15 轮 no_session（约 30 分钟零产量）时，事后只能
    翻 `.gha_slots` 猜是 TTL 没到、心跳过期但 claim 还在、还是预约旗挡着。
    诊断只读：不回收、不改判据（改判据前必须先有这个现场数据）。
    """
    try:
        now = time.time()
        segs = []
        for s in order:
            pth = GS._slot_path(s)
            try:
                with open(pth, encoding="utf-8") as fh:
                    cur = json.load(fh) or {}
            except FileNotFoundError:
                segs.append("slot%d=空(抢锁竞争失败)" % s)
                continue
            except Exception as e:                          # noqa: BLE001
                segs.append("slot%d=读不动(%s)" % (s, str(e)[:24]))
                continue
            rid = str(cur.get("run_id") or "")
            ts = float(cur.get("ts") or 0)
            ttl = float(cur.get("ttl") or 0)
            age = int(now - ts) if ts else -1
            # 预约旗先判：预约期内这个槽本来就不许别人拿，此时再说「孤儿证据成立
            # (应可回收)」是自相矛盾（2026-12-11 02:1x 实测：emos-night 持有 slot2、
            # 进程活着但 hb=missing，旧文案建议回收 —— 照做就会两进程撞同一个号）。
            try:
                reserved = bool(GS._reserve_active(s))
            except Exception:                               # noqa: BLE001
                reserved = False
            if reserved:
                verdict = "预约占用中(不可回收)"
            elif ts and now >= ts + ttl:
                verdict = "TTL过期(应可回收)"
            elif GS._orphan_evidence(rid):
                verdict = "孤儿证据成立(应可回收)"
            else:
                verdict = "持有者活"
            flags = "hb=%s" % GS.hb_state(rid)
            if reserved:
                flags += ",预约旗"
            try:
                if GS.find_claim(rid)[0]:
                    flags += ",claim在"
            except Exception:                               # noqa: BLE001
                pass
            segs.append("slot%d run=%s age=%ds ttl=%ds %s %s"
                        % (s, rid[:40] or "-", age, int(ttl), verdict, flags))
        print("session_slot: 无空闲槽（%s）— %s"
              % (run_id or "-", " | ".join(segs)), file=sys.stderr)
    except Exception:                                       # noqa: BLE001
        pass


def session_slot(active, run_id=None):
    """挑一个**真正空闲**的 TG session 并独占它，返回 slot 号（1 起）。

    2026-11-14（E075）：旧版只统计 claim 里的 slot 标签取最小值。
    标签不等于占用 —— 两台机器会算出同一个"最小"，然后拿同一个 TG 账号
    从两个 IP 同时上传，TG 报 AuthKeyDuplicatedError 直接作废授权。

    现在必须拿到租约才算数；全被占则返回 0（调用方当 no_job 处理）。
    2026-11-15（E134）：租约顺序之后再过一道「限速降级」，见 _demote_throttled。
    """
    # 先按 claim 标签排个偏好顺序（省得每次都从 1 试起）
    counts = {}
    for d in active:
        try:
            slot = int(d.get("tg_session_slot") or 0)
        except Exception:                                  # noqa: BLE001
            slot = 0
        if slot:
            counts[slot] = counts.get(slot, 0) + 1
    # 2026-11-14（E075）：slot 数量必须跟实际配置的 TG 账号数一致。
    # 代码里写死 (1, 2) 是错的 —— 实测 runner.env 里 TG_SESSION_STRING_2 是空值，
    # 只有 1 个账号，于是"slot2"会把同一个账号第二次发出去，照样撞车。
    # 2026-12-08（E414）：候选槽必须来自「真实存在的 session 键名」，不能是
    # range(1, 账号数+1)。本机持 1/2/3/5（4 号归 node2-qwen），旧算法 n=4 →
    # 候选 1/2/3/4：slot5 永远轮不到，slot4 又被远程租约占死。三条本机 lane
    # 占满 1/2/3 后 slot5 连续 53 轮 no_session（02:25–03:2x，产量 0）。
    _cand = _session_slots()
    # 2026-11-24：**先试自己编号的槽。** 每条 lane 自带 EMBYTG_RUN_SLOT，
    # 优先租同号槽可避免「slot3 的进程租到 slot4 的号」这种交叉占用 ——
    # 交叉会让收尾时按 run_id 释放别人的号，增加 no_session 抖动
    # （实测 09:00-09:33 有 13 次 no_session，四个号全在忙时尤其明显）。
    _mine = 0
    try:
        _mine = int(os.environ.get("EMBYTG_RUN_SLOT") or 0)
    except Exception:                                      # noqa: BLE001
        _mine = 0
    if not _mine:
        # 兜底：run_id 里就带着 slotN（run_one.sh 生成），不依赖环境变量是否传进来。
        import re as _re2
        _m2 = _re2.search(r"slot(\d+)", str(run_id or ""))
        if _m2:
            _mine = int(_m2.group(1))
    # E564（2026-12-13 13:23 现场）：**本机 lane 的号必须钉死，不许借号。**
    # 事故：slot2 的 lane（池表 0.066MB/s）领活时 slot1 的号空着 →
    # session_slot 按「最闲 + 限速降级」把 1 排在前面并租到它（job.json
    # tg_session_slot=1），于是 E174 的尺寸闸按 **slot1 的 1.13MB/s** 算出 4.0GB，
    # 领下一个 1.70GB 的 2160p；而 gha_upload.upload_session_slot() 对绑定了
    # RUNNER_SLOT 的 lane 一律用**自己的号**（--session-slot 2, 0.066MB/s）→
    # ETA 24000s > 预算 6900s，传 3 段即弃、白下 1.7GB 源站流量。
    # 借号对上传零帮助（上传恒定用 RUNNER_SLOT），只会让尺寸闸按别人的速度算。
    # 判据：有归属槽就只租它；它忙/冷却/不存在 → no_session（等地，不借）。
    if _mine:
        if _mine not in _cand:
            print("session_slot: 自己的槽 %d 不在本机 session 键里（拒绝借号）"
                  % _mine, file=sys.stderr)
            return 0
        try:
            _cool0 = pool_cooling()
        except Exception:                                  # noqa: BLE001
            _cool0 = {}
        try:
            _parked0 = pool_parked()
        except Exception:                                  # noqa: BLE001
            _parked0 = {}
        if _mine in _parked0:
            # 2027-01-02：运营停泊优先于 fill 的「冷却试小片」旁路。停泊期间
            # 任何 lane 都不许领活 —— 否则 12h 停泊窗口里照样 0.03MB/s 小片
            # 不停传，TG 限速窗口永远不会过期（slot1 实测停泊 12h 仍 CLAIMED 17 单）。
            print("session_slot: 自己的槽 slot%d 在运营停泊中（剩 %d 分），不派活"
                  % (_mine, round(_parked0[_mine] / 60.0)), file=sys.stderr)
            return 0
        if _mine in _cool0:
            # Upload priority: fill may use a cooled slow account for jobs
            # that the later rate gate proves can finish. Upgrade/new still
            # wait for cooldown so large work never re-enters this lane.
            _lane = str(os.environ.get("RUNNER_LANE") or "").lower()
            if _lane != "fill" and not _lane.startswith("fill"):
                print("session_slot: 自己的槽 slot%d 在池冷却中（剩 %d 分，不借号）"
                      % (_mine, round(_cool0[_mine] / 60.0)), file=sys.stderr)
                return 0
            print("session_slot: fill 允许冷却槽 slot%d 试小片（剩 %d 分，后续吞吐闸限体积）"
                  % (_mine, round(_cool0[_mine] / 60.0)), file=sys.stderr)
        if GS.slot_lease(_mine, run_id or ("next3-%d" % os.getpid())):
            return _mine
        _no_slot_diag([_mine], run_id)
        return 0
    if _mine and _mine in _cand:
        order = [_mine] + [s for s in sorted(_cand, key=lambda s: (counts.get(s, 0), s))
                           if s != _mine]
    else:
        order = sorted(_cand, key=lambda s: (counts.get(s, 0), s))
    # 2026-11-15（E134）：先按「最闲」排，再把被 TG 限速的账号压到队尾。
    try:
        _before = list(order)
        order = _demote_throttled(order, _session_speeds())
        if order != _before:
            print("session_slot: 限速降级 %s → %s" % (_before, order), file=sys.stderr)
    except Exception:                                      # noqa: BLE001
        pass                                               # 量速失败不影响领活

    # 2026-11-27（E224）：被池子冷却的号**真的一单都别派**（见 pool_cooling）。
    try:
        _cool = pool_cooling()
        if _cool:
            _b2 = list(order)
            order, _dropped = filter_cooling(order, _cool)
            if _dropped:
                print("session_slot: 池冷却跳过 %s（剩 %s）候选 %s → %s" % (
                    ["slot%d" % s for s in _dropped],
                    ["%d分" % round(_cool[s] / 60.0) for s in _dropped],
                    _b2, order), file=sys.stderr)
    except Exception:                                      # noqa: BLE001
        pass

    for slot in order:
        if GS.slot_lease(slot, run_id or ("next3-%d" % os.getpid())):
            return slot
    _no_slot_diag(order, run_id)
    return 0


def reserved_slots():
    """被别的进程预留的账号槽（例如 tgpipe 独占某个账号做转存）。

    2026-11-14（E082）：**不能只依赖环境变量**。
    实测云盒上跑的是旧版 run_one.sh，不会导出 RUNNER_RESERVED_SLOTS，
    于是 new4/new5 双双拿到 slot=3，同一个 TG 账号被两个进程同时用 ——
    这正是 AuthKeyDuplicated 的成因。
    所以这里「环境变量优先，读不到就直接读 runner.env」。
    """
    raw = os.environ.get("RUNNER_RESERVED_SLOTS", "").strip()
    if not raw:
        envf = os.environ.get("EMBYTG_RUNNER_ENV", "/opt/embytg-runner/runner.env")
        try:
            for line in open(envf, encoding="utf-8"):
                line = line.strip()
                if line.startswith("RUNNER_RESERVED_SLOTS="):
                    raw = line.split("=", 1)[1].strip().strip('"').strip("'")
                    break
        except Exception:                                  # noqa: BLE001
            raw = ""
    return {int(x) for x in raw.split(",") if x.strip().isdigit()}


def _session_count(default=1):
    """本机供**上传**使用的 TG session 数量。

    优先读 runner.env 里非空的 TG_SESSION_STRING[_N]；读不到就保守返回 1
    （单账号串行，宁可慢也不撞 AuthKeyDuplicated）。

    2026-11-14（E081）：`RUNNER_RESERVED_SLOTS` 可把若干槽位留给别的进程
    （例如 tgpipe 用账号3 做频道转存）。被预留的槽不算进上传池，
    避免两个进程抢同一个账号 —— 那样 TG 会作废整个授权。
    """
    envf = os.environ.get("EMBYTG_RUNNER_ENV", "/opt/embytg-runner/runner.env")
    reserved = reserved_slots()
    try:
        n = 0
        seen = set()
        for line in open(envf, encoding="utf-8"):
            line = line.strip()
            if not line.startswith("TG_SESSION_STRING"):
                continue
            _, _, v = line.partition("=")
            v = v.strip().strip('"').strip("'")
            if v and v not in seen:
                seen.add(v)
                n += 1
        # 注意：这里返回**账号总数**，预留只在 session_slot 的候选列表里去重。
        # 早先把预留扣在这里，又在下游加回来，导致范围算错（只拿到 slot1）。
        return n or default
    except Exception:                                  # noqa: BLE001
        return default


def _session_slots():
    """本机真正可用的 TG 槽号（有非空 session、未被预留、不归远程节点）。

    2026-12-08（E414）：候选槽曾用 range(1, _session_count()+1)，把「账号数」
    当成「槽号」。本机持 1/2/3/5（4 归 node2-qwen），n=4 → 候选 1/2/3/4：
    slot5 永远不是候选，slot4 又被远程租约占着。02:25 起本机三条 lane 占满
    1/2/3，slot5 连续 53 轮 no_session 空转（约 1 小时零产量）；反过来若远程
    租约过期，本机还会去租 slot4，再因 TG_SESSION_STRING_4 为空白跑一轮。
    槽号必须从键名解析（TG_SESSION_STRING→1、_N→N），并剔除 reserved/remote。
    """
    envf = os.environ.get("EMBYTG_RUNNER_ENV", "/opt/embytg-runner/runner.env")
    slots, seen = set(), set()
    try:
        with open(envf, encoding="utf-8", errors="ignore") as fh:
            for line in fh:
                line = line.strip()
                if not line.startswith("TG_SESSION_STRING"):
                    continue
                k, _, v = line.partition("=")
                v = v.strip().strip('"').strip("'")
                if not v or v in seen:  # 同一个 session 写两遍只算一个槽
                    continue
                seen.add(v)
                suf = k[len("TG_SESSION_STRING"):]
                if not suf:
                    slots.add(1)
                elif suf.startswith("_") and suf[1:].isdigit():
                    slots.add(int(suf[1:]))
    except OSError:
        return []
    # 2026-12-14：**账号级隔离**。`accounts.json` 里 needs_relogin/parked/disabled
    # 的槽不参与候选 —— AuthKeyDuplicated 会作废整个授权，只靠 worker_health 剔除
    # 「worker」挡不住同一个号换台机器再试一次。台账是账号的唯一真源。
    #
    # E625：台账**读不出来**时按「一个槽都别用」处理（宁可这一轮空转），
    # 不许 `except: _blocked=set()` —— 那等于「没有任何号被隔离」，
    # 会让已判死的号再被派活（AuthKeyDuplicated 是永久废号，红线）。
    try:
        import accounts as ACC
        _blocked = ACC.blocked_slots()
    except Exception as _e:                                # noqa: BLE001
        print("ACCOUNTS_UNREADABLE %s：本轮不派活（账号隔离状态未知）" % str(_e)[:160],
              file=sys.stderr, flush=True)
        # 静默空转等于慢性停摆：必须让人看到（P1 去重按 code，6h 最多一条）
        # 只对**生产账本**报警：EMBYTG_ACCOUNTS 被指到临时文件时是脚本/自检在跑，
        # 否则一次 dry-run 就往告警流里塞一条假 P1（2026-12-14 22:10 实际发生过 3 条）。
        try:
            _al = os.path.join(HERE, "alert.py")
            if os.path.exists(_al) and not os.environ.get("EMBYTG_ACCOUNTS"):
                subprocess.run([sys.executable, _al, "--level", "P1",
                                "--code", "accounts_ledger_unreadable",
                                "--msg", "账号台账读不出来，全部槽暂停派活，先人工修 accounts.json：%s"
                                         % str(_e)[:200]],
                               capture_output=True, timeout=60)
        except Exception:                                  # noqa: BLE001
            pass
        return []
    return sorted(slots - reserved_slots() - remote_slots() - _blocked)


def strip_lib(lib):
    return (lib or "").split("/")[-1] or "国产剧"


def ext_of(episode):
    c = str(SP.best_ms(episode).get("Container")
            or episode.get("Container") or "").lower()
    if "mkv" in c:
        return ".mkv"
    if "mp4" in c or "m4v" in c:
        return ".mp4"
    return ".mkv"


def magic_ok(head):
    return head[:4] in VIDEO_MAGIC or b"ftyp" in head[:32]


def probe_source(job):
    """Read total size, first bytes and a short throughput sample.

    A 4MB Range sample with a 6s deadline rejects sources that connect but
    deliver bytes far below the floor (measured: ct.cdn.bgp.yt 0.06MB/s held
    a lane for hours).  The same probe still validates size/type before the
    bulk transfer starts.
    """
    url = str(job.get('source_url') or '')
    if not url:
        return 0, False
    sample = max(1 << 20, int(os.getenv('CLAIM_SPEED_BYTES', str(4 << 20))))
    min_mbps = float(os.getenv('CLAIM_MIN_MBPS', '1.0'))
    window = float(os.getenv('CLAIM_SPEED_SEC', '6'))
    headers = {
        'User-Agent': job.get('source_ua') or '',
        'Accept': '*/*',
        'Accept-Encoding': 'identity',
        'Range': 'bytes=0-%d' % (sample - 1),
    }
    # E227：有的源（lite）要求 Emby 客户端身份头，缺了直接 404
    headers.update(job.get('source_headers') or {})
    label = job.get('source_label') or '?'
    t0 = time.time()
    got = 0
    head = b''
    total = 0
    timed_out = False
    try:
        with requests.Session() as s:
            s.trust_env = False
            r = s.get(url, headers=headers, stream=True,
                      timeout=(window, window), allow_redirects=True, verify=False)
            try:
                # E526（2026-12-12 复盘官）：**429 concurrency_limit 不是「这一集不是视频」。**
                # 实测 lite.cn2gias.uk 的 stream 在用户并发额度占满时回
                # `429 {"ErrorCode":"concurrency_limit","Message":"The playback concurrency
                # limit has been reached."}`；旧代码走 else→total=0→读 body→head 是 JSON→
                # magic_ok=False→raise source_preflight_not_video→按 cls=src 给**这一集**
                # 记 1/2/4/8/16/30 天冷却。`.gha_ep_fail.json` 里 1032 条、749 条仍在冷却、
                # 124 条躺在 30 天。同一 URL 在额度空出来后 206 + `ftypisom`（真 mp4）。
                # 判据：非 200/206 一律不碰「这一集」的账 —— 这是请求/额度问题。
                if r.status_code not in (200, 206):
                    body = b''
                    try:
                        body = next(r.iter_content(256), b'')[:256]
                    except Exception:                       # noqa: BLE001
                        body = b''
                    _key = str(job.get('key') or '')
                    if r.status_code == 429 or b'concurrency_limit' in body:
                        raise BadSource(label, 'source_busy:429', _key)
                    raise BadSource(label, 'source_http:%d' % r.status_code, _key)
                if r.status_code == 206:
                    match = re.search(r'/\s*(\d+)\s*$', r.headers.get('Content-Range') or '')
                    total = int(match.group(1)) if match else 0
                elif r.status_code == 200:
                    total = int(r.headers.get('Content-Length') or 0)
                else:
                    total = 0
                for block in r.iter_content(65536):
                    if not block:
                        continue
                    if len(head) < 64:
                        head += block[:64 - len(head)]
                    got += len(block)
                    if got >= sample or time.time() - t0 >= window:
                        break
            finally:
                r.close()
    except requests.exceptions.Timeout:
        timed_out = True
    except BadSource:
        # E526：BadSource 是给上层的「这批字节不是视频/源忙」判据，不能被
        # SOURCE_SIZE_PROBE_FAILED 的兜底吞掉（吞掉就等于 return 0,False → 又记 not_video）。
        raise
    except Exception as exc:
        print('SOURCE_SIZE_PROBE_FAILED source=%s error=%r' % (label, exc),
              file=sys.stderr, flush=True)
        return 0, False
    elapsed = max(time.time() - t0, 0.05)
    rate = got / elapsed / 1e6
    if total >= 8 * 1024 * 1024 and (timed_out or got >= (1 << 20) or elapsed >= window):
        if rate < min_mbps:
            raise BadSource(label, 'source_too_slow:%.2fMB/s' % rate)
    if timed_out and got == 0:
        raise BadSource(label, 'source_too_slow:no_data_%ds' % int(window))
    # E526：2xx 但头是 JSON/HTML（WAF 页、登录页、错误 JSON）不是「文件不是视频」。
    # 只把「真的是二进制但魔数不认识」留给 not_video（那才可能是 iso/zip/私有容器）。
    if not magic_ok(head) and head.lstrip()[:1] in (b'{', b'<'):
        _key = str(job.get('key') or '')
        if b'concurrency_limit' in head:
            raise BadSource(label, 'source_busy:200concurrency', _key)
        raise BadSource(label, 'source_bad_answer:markup', _key)
    if total < 20 * 1024 * 1024 or total > 12 * 1024 * 1024 * 1024:
        print('SOURCE_SIZE_PROBE_IGNORED total=%d magic=%s source=%s' % (
            total, 'OK' if magic_ok(head) else 'BAD', label),
            file=sys.stderr, flush=True)
        total = 0
    return total, magic_ok(head)



def target_existing(item, ep):
    return A.target_path(item, ep)


def target_with_quality(lib, dirname, series, season, ep, quality, ext):
    return os.path.join(
        A.MNT, strip_lib(lib), dirname, "Season %02d" % int(season),
        "%s S%02dE%02d - %s%s" % (series, int(season), int(ep), quality, ext))


def rank_of(label):
    return Q_RANK.get((label or "sd").lower(), 0)


def upgrade_shard(item):
    """Stable two-way partition; pruning the queue cannot move an item."""
    raw = "%s|%s|%s|%s" % (
        item.get("tmdb"), item.get("season"), item.get("ep"),
        item.get("current_rel") or item.get("series") or "")
    return int(hashlib.sha1(raw.encode("utf-8")).hexdigest()[:8], 16) % 2


def new_shard(item, shards=2):
    """Stable partition of the new queue (new / new2 / new3 / new4 / new5)."""
    raw = "%s|%s|%s|%s" % (
        item.get("tmdb"), item.get("source_series_id"),
        item.get("series") or "", item.get("year") or "")
    return int(hashlib.sha1(raw.encode("utf-8")).hexdigest()[:8], 16) % max(2, int(shards))


def invalid_candidate(episode, size, min_bytes, max_bytes):
    name = str(episode.get("Name") or "").strip()
    if not size or int(size) < min_bytes:
        return "size=%s" % size
    # 2026-11-23：**占位集名不再否决候选。**
    # 实测「地面师」「【我推的孩子】」「太太太厉害」等 56 部剧，源站每集都叫「第 N 集」，
    # 于是每集都在这里被判 placeholder → 整部剧 no_candidate → 每轮重扫 90 次、永不入库，
    # 而它们的文件其实是 2GB 的 1080p（画质完全合格）。
    # 占位名是**正常态**：docs/ERRORS.md 里 `placeholder` 就定义为「NFO 是第 7 集、TMDB 有真名」，
    # 下游 nfo_episodes_tmdb 会补真名，且我们的目标文件名本来就不取源站显示名。
    # 需要恢复旧行为时置 ALLOW_PLACEHOLDER_CANDIDATE=0。
    if PLACEHOLDER.match(name) and os.environ.get("ALLOW_PLACEHOLDER_CANDIDATE", "1") != "1":
        return "placeholder=%s" % name
    if int(size) > max_bytes:
        return "too_big=%.2fGB" % (int(size) / 1e9)
    return ""


def check_existing(item, season, ep, target, quality):
    if not target:
        return None, "no_target"
    if os.path.exists(target):
        return None, "path_exists"
    qual = quality or A.qual_of(os.path.basename(target))
    key = A.state_key_for(item["tmdb"], season, ep, os.path.basename(target))
    try:
        has_state = A.state_key_exists(key)
        has_res = A.resource_has_episode(
            {"tmdb": item["tmdb"], "season": season}, ep, qual)
        has_td = A.td_path_exists(target)
    except Exception as e:                                 # noqa: BLE001
        return key, "check_fail:%s" % str(e)[:80]
    why = ",".join(x for x, ok in (("state_key", has_state),
                                   ("resource_state", has_res),
                                   ("teldrive", has_td)) if ok)
    return key, why


def _series_abs(item):
    return os.path.normpath(os.path.join(
        A.MNT, strip_lib(item["lib"]), item["dir"]))


def emby_real_series_name(item):
    """Series name Emby actually exposes for this local folder, or "".

    The queue's ``series`` field is the source站's title (``装甲骑兵 VOTOMS``);
    Emby shows the TMDB title (``装甲骑兵 波德姆兹``).  Looking the folder up by
    the queue name silently finds nothing, so Emby cross-check degrades to 0
    and the same already-ingested series gets rescanned every cursor cycle.
    """
    want = _series_abs(item)
    if want in _EMBY_NAME_CACHE:
        return _EMBY_NAME_CACHE[want]
    name = ""
    try:
        q = urllib.parse.urlencode({
            "Recursive": "true", "IncludeItemTypes": "Series",
            "Fields": "Path", "Limit": "5000",
        })
        for series in (P.emby("/Items?" + q) or {}).get("Items", []):
            got = os.path.normpath(P.emby_path_to_local(series.get("Path") or ""))
            if got == want:
                name = series.get("Name") or ""
                break
    except Exception:                                      # noqa: BLE001
        name = ""
    _EMBY_NAME_CACHE[want] = name
    return name


def emby_effective_episodes(item):
    """Map Emby's effective (season, episode) to the indexed paths.

    A file can live in ``Season 02`` while its sidecar NFO says
    ``<season>1</season>``.  Path-only dedupe then misses the duplicate that
    Emby actually shows as S01.  NFO is the project's source of truth and Emby
    is its indexed result, so this map is the authoritative cross-check.
    """
    want = _series_abs(item)
    _hit = _EMBY_EP_CACHE.get(want)
    if _hit is not None:
        _mapping, _why, _ts = _hit
        _ttl = EMBY_NEG_TTL if not _mapping else EMBY_POS_TTL
        if time.time() - _ts < _ttl:
            return _mapping, _why
    try:
        q = urllib.parse.urlencode({
            "Recursive": "true", "IncludeItemTypes": "Series",
            "Fields": "Path,Name", "Limit": "5000",
        })
        rows = (P.emby("/Items?" + q) or {}).get("Items", [])
        sid = None
        by_path, by_name = {}, {}
        for series in rows:
            got = os.path.normpath(P.emby_path_to_local(series.get("Path") or ""))
            by_path[got] = series
            name = (series.get("Name") or "").strip().lower()
            if name:
                by_name.setdefault(name, series)
        hit = by_path.get(want)
        if not hit:
            # 目录名里的标题（去掉年份/tmdb 后缀）与 Emby Name 对不上时退一步按名字找
            folder = os.path.basename(want)
            guess = folder.split(" (")[0].strip().lower()
            hit = by_name.get(guess)
            if hit:
                _EMBY_NAME_CACHE[want] = hit.get("Name") or ""
        if not hit:
            # 2026-11-14：这里返回的 why 以前是 ""，等于告诉调用方
            # 「Emby 查到了、只是零集」。真相是「Emby 里根本没有这部剧」——
            # 刚入库的剧组会长时间处于这个状态。上层必须能区分，
            # 否则「没有这个 Series」会被当成「每一集都缺」→ 逐集探测 → duplicate 洪水。
            _EMBY_EP_CACHE[want] = ({}, "emby_series_absent", time.time())
            return {}, "emby_series_absent"
        sid = hit.get("Id")
        q = urllib.parse.urlencode({
            "ParentId": sid, "Recursive": "true", "IncludeItemTypes": "Episode",
            "Limit": "10000",
            "Fields": "Path,ParentIndexNumber,IndexNumber,MediaStreams,Size",
        })
        episodes = (P.emby("/Items?" + q) or {}).get("Items", [])
        mapping = {}
        for episode in episodes:
            try:
                season = int(episode.get("ParentIndexNumber"))
                ep = int(episode.get("IndexNumber"))
            except (TypeError, ValueError):
                continue
            # Season 0 is the official specials season and follows the same
            # claim, path and finish protocol as regular seasons.
            if season < 0 or ep <= 0:
                continue
            local = os.path.normpath(P.emby_path_to_local(episode.get("Path") or ""))
            video = QG.first_video_stream(episode.get("MediaStreams"))
            mapping.setdefault((season, ep), []).append({
                "path": local,
                "width": int(video.get("Width") or 0),
                "height": int(video.get("Height") or 0),
                "size": int(episode.get("Size") or 0),
                "id": episode.get("Id"),
            })
        _EMBY_EP_CACHE[want] = (mapping, "", time.time())
    except Exception as e:                                 # noqa: BLE001
        _EMBY_EP_CACHE[want] = ({}, "check_fail:emby:%s" % str(e)[:100], time.time())
    _mapping, _why, _ = _EMBY_EP_CACHE[want]
    return _mapping, _why


def effective_position(item, rel):
    """Return the season/episode Emby actually exposes for one local path."""
    mapping, why = emby_effective_episodes(item)
    if why:
        return int(item["season"]), int(item["ep"]), why
    old_abs = os.path.normpath(os.path.join(
        A.MNT_ROOT, str(rel or "").replace("/", os.sep)))
    for (season, ep), rows in mapping.items():
        if any(os.path.normpath(row["path"]) == old_abs for row in rows):
            return season, ep, ""
    return int(item["season"]), int(item["ep"]), ""


def probe_failed(hits):
    """探测失败 ≠ 已存在 —— check_fail 前缀不能当作「在库」的证据。

    2026-11-23 事故：06:08 Emby 容器重启，9 秒内 46 次判重全部拿到
    `check_fail:emby:<Connection refused>`。旧代码只看 `if hits:`，于是
      - new 车道：整季 `_miss` 全被判成已入库 → series_complete → 7 天冷却；
      - fill 车道：47 集记 duplicate + fill_ep_present（7 天）/ 23 部剧
        fill_all_present（12h）→ 这些集可能真的缺，却再也不会重试。
    一次 9 秒的重启就吞掉两天产量。判据应当是：只有 state_key /
    resource_state / teldrive / emby_effective 才算命中，check_fail 只说明
    「这次没判断成」，必须按「未知」处理 —— 不记 duplicate、不落任何冷却。
    """
    return any(str(h).startswith("check_fail") for h in (hits or []))


def episode_anywhere(item, season, ep):
    """Return the reasons/list path when this episode already exists at ANY quality."""
    hits = []
    season, ep = int(season), int(ep)
    prefix = "tv|id:%d|(%d, %d)|" % (int(item["tmdb"]), season, ep)
    try:
        con = _tgdb_ro()
        # 2026-11-13 可扩展性：原来用 `k LIKE 'prefix%'`。SQLite 对 LIKE 的
        # 前缀优化在有索引时通常生效，但实测 20 万行库里，命中排在后面的 tmdb
        # 时要 20ms/次、命中前面只要 0.07ms —— 差 300 倍，而且随行数放大。
        # 改用范围查询（k >= prefix AND k < prefix_upper），稳定走主键索引：
        # 20 万行实测 0.01ms/次，与位置无关。
        hi = prefix[:-1] + chr(ord(prefix[-1]) + 1)
        # 2026-11-20：命中要带**落地锚点**才作数。tgpipe 的频道清点键
        # 形状相同但没有 file_id/src（"只在频道里见过"），把它当已入库
        # 会让 6362 集永远补不进来（267 部剧），还每天刷 duplicate。
        for (val,) in con.execute(
                "select val from state_key where k>=? and k<? limit 8", (prefix, hi)):
            try:
                d = json.loads(val) if val else {}
            except Exception:                              # noqa: BLE001
                d = {}
            if isinstance(d, dict) and (d.get("file_id") or d.get("src")):
                hits.append("state_key")
                break
        # 2026-11-13 可扩展性：原来对「本剧所有 rel」逐条正则匹配，超长剧是 O(N²)。
        # 改成先按剧目录建一次索引（_ep_index_for），再 O(1) 查表。
        root_prefix = "TV/%s/%s/Season %02d/" % (
            strip_lib(item["lib"]), item["dir"], season)
        if _ep_index_for(item, root_prefix).get((season, ep)):
            hits.append("resource_state")
    except Exception as e:                                 # noqa: BLE001
        return ["check_fail:%s" % str(e)[:80]], None
    mapping, emby_why = emby_effective_episodes(item)
    if emby_why == "emby_series_absent":
        # 剧还没进 Emby（刚入库 / 索引滞后）：不能拿「Emby 零集」当判据，
        # 但也不能直接返回「没有」。真正的判据是本地账本与 teldrive 索引，
        # 上面已经查过 state_key 与 _ep_index_for，走到这里说明它俩也没命中。
        # 此时返回 hits + 这一条 why，让上层知道是 Emby 缺剧而不是文件缺。
        rel = _ep_index_for(item, root_prefix).get((season, ep))
        if rel:
            hits.append("teldrive")
            return hits, rel
        return hits, None
    if emby_why:
        hits.append(emby_why)
        return hits, None
    effective = mapping.get((season, ep)) or []
    if effective:
        hits.append("emby_effective")
        return hits, effective[0]["path"]
    try:
        rel = _ep_index_for(item, root_prefix).get((season, ep))
        if rel:
            hits.append("teldrive")
            return hits, rel
    except Exception as e:                                 # noqa: BLE001
        return ["check_fail:%s" % str(e)[:80]], None
    return hits, None


def _tgdb_ro():
    """进程内复用只读连接。

    2026-11-13 可扩展性：episode_anywhere() 每次调用都 sqlite3.connect() 一次，
    超长剧一轮扫描上千次就是上千次 open/close。实测单集 2.78ms 里大头在这里。
    连接按 mtime 失效（tg.db 被写入后自动重连），避免读到陈旧视图。
    """
    global _TGDB_CONN, _TGDB_MTIME
    try:
        mt = os.path.getmtime(A.TGDB)
    except OSError:
        mt = 0
    if _TGDB_CONN is not None and _TGDB_MTIME == mt:
        return _TGDB_CONN
    try:
        if _TGDB_CONN is not None:
            _TGDB_CONN.close()
    except Exception:                                      # noqa: BLE001
        pass
    _TGDB_CONN = sqlite3.connect("file:%s?mode=ro" % A.TGDB, uri=True,
                                 timeout=30, check_same_thread=False)
    _TGDB_MTIME = mt
    return _TGDB_CONN


_TGDB_CONN = None
_TGDB_MTIME = None


def _close_tgdb():
    """进程级缓存连接必须在退出时关：否则解释器关停阶段才被 GC，
    会在别人的 stderr 捕获里冒 `unclosed database`（全量回归实测最后 1 条）。"""
    global _TGDB_CONN
    c, _TGDB_CONN = _TGDB_CONN, None
    if c is not None:
        try:
            c.close()
        except Exception:                                  # noqa: BLE001
            pass


atexit.register(_close_tgdb)


def _ep_index_for(item, root_prefix):
    """为「一部剧」建一次路径索引，避免逐集遍历全库。

    2026-11-13 可扩展性修复（目标：十万到二十万集，海贼王/柯南这种超长剧）：
    旧实现在 episode_anywhere() 尾部 `for rel in paths.values()` 遍历**全库**
    所有路径来找某一集。实测：全库 4.3 万条时，连续判断 20 集要 60ms；
    按 20 万条 × 1000 集推算要 14 秒 —— 一轮领片扫描几十集就是几分钟，
    五路并发直接把 IO 打满。
    改成：一次遍历全库，只保留该剧目录下、且能解析出 (season, ep) 的路径，
    建成 {(season, ep): rel} 字典。之后每集 O(1) 查表。
    索引按 root_prefix 缓存在进程内（同一轮领片所有集共用）。
    """
    import re as _re
    key = root_prefix
    cache = _EP_PATH_CACHE.get(key)
    if cache is not None and time.time() - cache["ts"] < 30:
        return cache["map"]
    m = {}
    try:
        _, paths = A.td_snapshot()
        for rel in paths.values():
            if not rel.startswith(root_prefix):
                continue
            name = rel.rsplit("/", 1)[-1]
            if not name.lower().endswith((".mp4", ".mkv", ".m4v", ".avi", ".ts", ".mov")):
                continue
            hit = SE_RE.search(name)
            if hit:
                m.setdefault((int(hit.group(1)), int(hit.group(2))), rel)
    except Exception:                                      # noqa: BLE001
        pass
    _EP_PATH_CACHE[key] = {"ts": time.time(), "map": m}
    return m


_EP_PATH_CACHE = {}


def _rank_dims(width, height):
    """分辨率等级 —— 统一走 quality_gate 的 OR 判档。

    2026-11-19：原先这里按 `h>=1800 or w>=3000` 判 4K，会把 3840x1608 的宽银幕 4K
    判成 4 级、把 1440x1080 判成 2 级以外的档位；现在单一真源在 quality_gate.tier()：
      width≥3840 **或** height≥2160 → 2160p
      width≥1920 **或** height≥1080 → 1080p
    """
    return QG.rank_of_dims(width, height)


def upgrade_duplicate(item, target, quality, old_rel):
    """Check upgrade target without being fooled by the old filename's fake quality."""
    season, ep = int(item["season"]), int(item["ep"])
    base = os.path.basename(target)
    key = A.state_key_for(item["tmdb"], season, ep, base)
    mapping, emby_why = emby_effective_episodes(item)
    if emby_why:
        return key, emby_why
    try:
        con = sqlite3.connect("file:%s?mode=ro" % A.TGDB, uri=True, timeout=30)
        want_rank = rank_of(quality)
        old_abs = os.path.normpath(os.path.join(
            A.MNT_ROOT, old_rel.replace("/", os.sep)))
        path_to_effective = {}
        for (effective_season, effective_ep), rows in mapping.items():
            for row in rows:
                path_to_effective[os.path.normpath(row["path"])] = (
                    effective_season, effective_ep)
        for rel, width, height in con.execute(
                "select rel,width,height from resource_state where tmdb=? and rel is not null",
                (int(item["tmdb"]),)):
            abs_rel = os.path.normpath(os.path.join(
                A.MNT_ROOT, (rel or "").replace("/", os.sep)))
            if abs_rel == old_abs:
                continue
            m = SE_RE.search(rel or "")
            effective = path_to_effective.get(abs_rel)
            if effective:
                if effective != (season, ep):
                    continue
            elif not m or int(m.group(1)) != season or int(m.group(2)) != ep:
                continue
            if _rank_dims(width, height) >= want_rank:
                return key, "resource_state=%s" % rel
        con.close()
    except Exception as e:                                 # noqa: BLE001
        return key, "check_fail:%s" % str(e)[:80]
    try:
        if A.td_path_exists(target):
            return key, "teldrive"
    except Exception as e:                                 # noqa: BLE001
        return key, "check_fail:%s" % str(e)[:80]
    return key, ""


def _pick_max_hosts():
    """一集最多问几个源（0 = 全部）。

    2026-12-13 用户口径：「我要一次性最好，而不是频道优先」。
    原来 fill=6 / upgrade=5 / series=8 —— 拿到 6 个源的候选就收工，
    第 7 个源的高码率文件永远轮不到；而「查一次源」是毫秒级 HTTP，
    比一次下载（GB 级、分钟级）便宜两个数量级，没理由在这里省。
    """
    try:
        return max(0, int(os.environ.get("EMBYTG_PICK_MAX_HOSTS", "0")))
    except (TypeError, ValueError):
        return 0


def valid_candidates(cands, min_bytes, max_bytes, item=None, ctx=None):
    """体积/接口校验 + 画质闸门（quality_gate，两条线）。

    `ctx`（E554，2026-12-13）：只用于**记账的身份前缀**（`剧名 (tmdb=…) SxEy`）。
    原先 new 车道的假 4K 记录只写源站集名（「第 21 集」），一天里 4 条 flagged
    记录没有任何一列能把它们对回剧集 —— 质量官无法逐条核实「真被拦住」。
    `ctx` 不参与任何判据：判决仍只看 `candidate_verdict`（item 仍按调用方传入，
    不许为了让日志好看而多传 item——那会改变时长兜底 → 改变判决）。

    * 假 4K（2160p 但 <2.0Mbps）**一票否决**，直接不进候选
    * 其余候选打两个标：`qg_admit`（达新源准入线）/ `qg_stock_ok`（不低于存量线）
    * 排序：先按「过准入线」再按 score，避免拿"分辨率对了但码率更差"的那份
    """
    out = []
    reasons = []
    # 2026-12-14（B-03）：**冷却/disabled 的源不进候选。** 冷却只在
    # `eligible_sources()` 判，而 fill 只拿它排序 → 冷却期照样逐候选 probe
    # （goemby 16 分钟 778 次、lite 17 分钟 3350 次）。这里整条剔除，
    # 全被剔除时上层得到空候选（本轮无货），而不是「换下一个候选」空转。
    try:
        _cooled = GS.cooled_sources(
            [str((c.get("st").label if c.get("st") else "") or "") for c in cands])
    except Exception:                                   # noqa: BLE001
        _cooled = set()
    for c in cands:
        _lab = str((c.get("st").label if c.get("st") else "") or "")
        if _lab and _lab in _cooled:
            reasons.append("%s:source_cooled" % _lab)
            continue
        why = invalid_candidate(c["episode"], c["size"], min_bytes, max_bytes)
        if why:
            if why.startswith('too_big=') and item is not None and '_retry_size' in item:
                size = int(c['size'])
                remember_retry_size(item, size)
            reasons.append("%s:%s" % (c["st"].label, why))
            continue
        try:
            admit = QG.candidate_verdict(c, item, line="admit")
            stock = QG.candidate_verdict(c, item, line="stock")
            c["qg"] = admit
            c["qg_admit"] = bool(admit.get("ok"))
            c["qg_stock_ok"] = not stock.get("ok")      # stock.ok=True 表示"该洗"= 不达标
            if admit.get("reason") == "fake_4k":
                # 2026-11-23：**不能在这里丢**。原先直接 continue，导致「整部剧只有假4K」
                # 的条目在 fill/new 里变成 no_candidate → 每轮重扫（实测 2322 次拦截、
                # 56 部剧 × 90 轮）。规格是「假4K 不用于首收/洗版」，不是「连兜底都不许」——
                # 兜底条款允许「收入当前最高码率版本防空集」。所以保留候选、排到最后、
                # 只在没有更好选择时被选中，并在兜底账本标注 reason=fake_4k。
                c["qg_fake4k"] = True
                reasons.append("%s:fake_4k(%sMbps)" % (c["st"].label, admit.get("mbps")))
                _nm = (c.get("episode") or {}).get("Name", "")
                if ctx:                                    # E554：记账必须能对回剧集
                    _nm = "%s · %s" % (ctx, _nm) if _nm else str(ctx)
                QG.log_reject("candidate", _nm,
                              c.get("size"), 0, admit.get("tier"), admit.get("mbps"), "fake_4k")
                out.append(c)
                continue
        except Exception as e:                          # noqa: BLE001
            # 闸门自身出错不许卡死选源：退化成"未过线"，仍可兜底
            c["qg"] = {"ok": False, "reason": "gate_error:%s" % str(e)[:60]}
            c["qg_admit"] = False
            c["qg_stock_ok"] = True
        out.append(c)
    out.sort(key=lambda c: (bool(c.get("qg_admit")), not c.get("qg_fake4k"),
                            (c.get("qg") or {}).get("rank", 0),
                            c["quality"]["score"]), reverse=True)
    return out, reasons


def _stock_ok(c, item=None):
    """候选是否不低于「存量线」（2160p 2.0 / 1080p 0.8 / 720p 0.4）。

    valid_candidates 会把结论写在 `qg_stock_ok`；少数路径（重试单候选）拿到的
    dict 若没带这个键，就现算一次。算不出来时不误杀（返回 True），
    与闸门自身出错时的既有做法一致。
    """
    v = c.get("qg_stock_ok")
    if v is not None:
        return bool(v)
    try:
        return not QG.candidate_verdict(c, item, line="stock").get("ok")
    except Exception:                                          # noqa: BLE001
        return True


def _size_cap_bytes():
    """选片的体积软上限（默认 30GB）。

    2026-12-13 用户口径：「虽然选最好的，是 30GB 以内最好的；如果只有超过 30GB
    的版本，选最低的」。所以体积不是硬拒绝条件，而是**分层偏好**：
      ① 30GB 以内有候选 → 只在其中挑最好（超大的那份哪怕画质更好也不要）
      ② 全都超过 30GB   → 取**最小**的那份，别把这一集留成空
    这样既不被一部 60GB 的片挤爆盘/额度，也不会因为“太大”而永远缺集。
    """
    try:
        return float(os.environ.get("EMBYTG_PICK_SIZE_CAP_GB", "30")) * 1e9
    except (TypeError, ValueError):
        return 30e9


def apply_size_pref(cands):
    """按体积软上限做分层：返回 (候选列表, 模式)。"""
    cap = _size_cap_bytes()
    within, over = [], []
    for c in cands or []:
        try:
            sz = int(c.get("size") or 0)
        except (TypeError, ValueError):
            sz = 0
        (within if 0 < sz <= cap else over).append(c)
    if within:
        return within, "within_cap"
    if over:
        return [min(over, key=lambda c: int(c.get("size") or 0))], "only_oversize"
    return cands or [], ""


def fill_target(item, ep, cands, min_bytes, max_bytes):
    if not target_existing(item, ep):
        return None, "no_target"
    cands, _szmode = apply_size_pref(cands)
    _maxb = max_bytes
    if _szmode == "only_oversize" and cands:
        # 只有超大版本时，体积硬闸不能把唯一候选也毙掉 —— 但**不做第二个例外**：
        # 其它所有闸（画质地板/假 4K/做种）照旧。
        _maxb = max(int(_maxb or 0), int(cands[0].get("size") or 0))
        print("  ⚠ %s S%sE%s 只有超过 %.0fGB 的版本，取最小的 %.2fGB"
              % (item.get("series"), item.get("season"), ep,
                 _size_cap_bytes() / 1e9, int(cands[0].get("size") or 0) / 1e9),
              file=sys.stderr, flush=True)
    good, reasons = valid_candidates(cands, min_bytes, _maxb, item=item,
                                     ctx="%s (tmdb=%s) S%sE%s" % (
                                         item.get("series"), item.get("tmdb"),
                                         item.get("season"), ep))

    # 2026-12-14（E590，质量官）：**假 4K 的持久拒绝要在排序之前摘。**
    # 事故：下面 2026-12-08 的 `if c.get("qg_fake4k")` 判的是 `good[0]`，
    # 但 2026-11-30 引入的 rank 重建（`good = [good[i] for i in _idx]`）会先用
    # `best_pick.admit()` 把「2160p 但 <FLOOR 3.0」的候选丢掉 —— 假 4K 必然 <2.0，
    # 于是 `good` 变空、函数在 `if not good: return no_valid_source` 就返回，
    # 那句 `_VETO.mark` 成了死代码。后果：只有假 4K 的集一次否决都不记，
    # 每轮重搜（12-13 实测 36 个键 96 条 reject，veto 表 where=fill 只 1 条）。
    # 与 upgrade_target 同一做法：先把 fake 摘出来，摘完为空才算「整集只有假 4K」。
    # 只要还有非假候选（哪怕被尺寸闸/地板拒），就不 mark —— 否决必须由证据给。
    _fake = [c for c in good if c.get("qg_fake4k")]
    if _fake:
        good = [c for c in good if not c.get("qg_fake4k")]
        if not good:
            for _f in _fake:
                _VETO.mark(item.get("tmdb"), item.get("season"), ep,
                           {"where": "fill",
                            "label": ((_f.get("quality") or {}).get("label")),
                            "mbps": (_f.get("qg") or {}).get("mbps")})
                QG.log_reject("fill_veto",
                              "%s S%sE%s" % (item.get("series"), item.get("season"), ep),
                              _f.get("size"), 0, (_f.get("quality") or {}).get("label"),
                              (_f.get("qg") or {}).get("mbps"), "fake_4k_veto")
            return None, "fake_4k_veto"

    # 2026-11-30：fill 采用 best_pick 的标准档排序与兜底下限（与 upgrade 口径一致）。
    # 低于 FLOOR（2160p 3.0 / 1080p 1.5 / 720p 0.6）的候选被丢弃；
    # 排序按「标准档优先 → 画质档 → 编码 → 码率」，避免补集时收进「标 4K 但糊」的版本。
    try:
        import best_pick as _BP
        _view = [{"label": ((c.get("quality") or {}).get("label") or ""),
                  "size": int(c.get("size") or 0),
                  "duration": float((c.get("episode") or {}).get("duration") or 0),
                  "vcodec": ((c.get("episode") or {}).get("vcodec") or "")} for c in good]
        _ranked = _BP.rank_candidates(_view)
        _idx = []
        for o in _ranked:
            for i, v in enumerate(_view):
                if i not in _idx and v["label"] == o["label"] and v["size"] == o["size"]:
                    _idx.append(i)
                    break
        good = [good[i] for i in _idx]
    except Exception:                                          # noqa: BLE001
        pass
    if not good:
        # 2026-11-21：**「没搜到」≠「源站没有」。**
        # 实测大量集被标成 no_valid_source 后锁 6 小时，实际原因是那一轮
        # 源站在 429 / 超时（yuntv 熔断、bangumi 证书告警等），根本没真正搜成。
        # 这种情况下小时级冷却会把整个队列冻住 —— 用户看到的「没活」就是这么来的。
        # 凡是原因里含 429 / timeout / proxy / ssl 的，一律归为「暂时不可用」，
        # 走分钟级短退避，等源缓过来立刻重试。
        _r = " ".join(str(x).lower() for x in (reasons or []))
        # 2026-12-14（B-03）：候选全被「源在冷却/disabled」剔掉 ≠ 源站没有这一集。
        # 按 6h 无源冷却会把真缺口冻半天；冷却源通常分钟级就回池 → 走短退避。
        _soft = any(k in _r for k in ("429", "timeout", "timed out", "proxy",
                                      "ssl", "certificate", "connection", "refused",
                                      "source_cooled"))
        if _soft:
            return None, "sources_unavailable" + ((":" + ",".join(reasons[:4])) if reasons else "")
        return None, "no_valid_source" + ((":" + ",".join(reasons[:4])) if reasons else "")
    c = good[0]
    q = c["quality"]["label"]
    if rank_of(q) < 1:
        return None, "below_720"
    if c.get("qg_fake4k"):
        # 2026-12-08（用户红线：假 4K 不入库）：不再兜底收进，记持久拒绝防反复搜
        _VETO.mark(item.get("tmdb"), item.get("season"), ep,
                   {"where": "fill", "label": q,
                    "mbps": (c.get("qg") or {}).get("mbps")})
        QG.log_reject("fill_veto", "%s S%sE%s" % (item.get("series"), item.get("season"), ep),
                      c.get("size"), 0, q, (c.get("qg") or {}).get("mbps"), "fake_4k_veto")
        return None, "fake_4k_veto"
    if not _stock_ok(c, item):
        # 2026-12-10（用户口径「宁可少收也不污染库」/ GOAL 兜底线）：
        # **兜底只能兜「达标但不够惊艳」，不能兜「低于存量线」。**
        # 旧行为：只要不是假 4K，`qg_admit=False` 就一律兜底入库（只记一笔账）。
        # 但剧集没有洗版车道（build_three_queues 的 UPGRADE_LANE 政策关闭），
        # 一旦 0.5Mbps 的集进来就永远修不掉（红线：低画质不删）——
        # 实测 12-10 莫斯科行动 E01/E02/E03/E31（0.52–0.64Mbps）、
        # 12-09 圆桌派 4 集（0.68–0.77Mbps）都是这么进库的。
        # 现在低于「该洗」线（2160p<2.0 / 1080p<0.8 / 720p<0.4）直接拒收并留证；
        # 拒收原因会落集级冷却（gha_next3 fill 调用方），不会每轮重搜。
        _m = (c.get("qg") or {}).get("mbps")
        QG.log_reject("fill_below_stock",
                      "%s S%sE%s" % (item.get("series"), item.get("season"), ep),
                      c.get("size"), 0, q, _m, "below_stock_floor")
        return None, "below_stock_floor(%sMbps)" % (("%.2f" % float(_m)) if _m else "?")
    if not c.get("qg_admit") and os.environ.get("FILL_WAIT_BETTER", "1") == "1":
        # 2026-12-13（用户：「最好的 fill 入库就是质量已经很好、不需要升级」）：
        # **只到地板的那一版先不收，等一轮好版。**
        # 依据：画质达标的编码批次一般在开播后数小时内到齐，而库里多一集 地板版
        # 就等于将来多一次整集重下 + 并存一份（今天 45% 的新落地都是这么来的）。
        # 代价被限制成**一次等待**：等过一轮（FILL_WAIT_HOURS，默认 6h）之后
        # 无论有没有更好的版本都照收（fill-wait:… 标记 7 天内有效），
        # 所以老缺口最多晚一轮，不会无限期空着（漏集红线不破）。
        try:
            _wk = "fill-wait:%d:S%d:E%d" % (int(item["tmdb"]), int(item["season"]), int(ep))
        except (KeyError, TypeError, ValueError):
            _wk = ""
        _waited = bool(_wk) and _wk in new_done_hot_set()
        if not _waited:
            if _wk:
                try:
                    mark_new_done(_wk, days=7, reason="fill_wait_better")
                except Exception:                          # noqa: BLE001
                    pass
            _m = (c.get("qg") or {}).get("mbps")
            print("fill: 只到地板，等一轮好版 %s S%sE%s（%s Mbps，%s 小时后再收）"
                  % (str(item.get("series"))[:20], item.get("season"), ep,
                     ("%.2f" % float(_m)) if _m else "?", os.environ.get("FILL_WAIT_HOURS", "6")),
                  file=sys.stderr, flush=True)
            return None, "wait_better_std(%sMbps)" % (("%.2f" % float(_m)) if _m else "?")
    if not c.get("qg_admit"):
        # 无高画质源兜底：收入当前最高版本防空集，单独记账，不计入达标产出
        QG.log_fallback("fill", {"series": item.get("series"), "season": item.get("season"),
                                 "ep": ep, "label": q,
                                 "mbps": (c.get("qg") or {}).get("mbps"),
                                 "reason": (c.get("qg") or {}).get("reason")})
    target = target_with_quality(
        item["lib"], item["dir"], item["series"], item["season"], ep,
        q, ext_of(c["episode"]))
    return (target, c), ""


def same_label_better(c, cur_size, ratio=None):
    """同画质但明显更大的文件 = 更高码率 = 更好画质。

    2026-11-19（用户口径「upgrade 能上最高画质就应该上最高画质」）：
    原判据只比分辨率等级，`1080p 0.63GB` 与 `1080p 3GB` 在它眼里完全等价 →
    再好的版本也永远不会替换。这里补一条：同标签且体积 ≥ 当前 × ratio 时也算可升级。
    ratio 默认 1.5（`UPGRADE_SAME_LABEL_RATIO` 可覆盖），避免轻微差异来回洗版。
    """
    try:
        r = float(ratio if ratio is not None else
                  os.environ.get("UPGRADE_SAME_LABEL_RATIO", "1.5"))
    except Exception:                                       # noqa: BLE001
        r = 1.5
    sz = int(c.get("size") or 0)
    cur = int(cur_size or 0)
    return bool(cur) and sz >= cur * r


def cand_score(c, item):
    """候选排序键：分辨率 → 码率 → 帧率（用户 2026-11-19：三者都要看，选最好的）。

    码率用「体积 × 8 / 时长」算真实值；拿不到时长就用条目 runtime（默认 40 分钟）。
    帧率取源站给的 fps（有就比，没有按 0，不会因此把候选压下去）。
    """
    q = c.get("quality") or {}
    res = rank_of(q.get("label"))
    size = float(c.get("size") or 0)
    dur = 0
    for k in ("duration", "runtime", "duration_sec"):
        try:
            dur = float((c.get("episode") or {}).get(k) or q.get(k) or c.get(k) or 0)
        except (TypeError, ValueError):
            dur = 0
        if dur:
            break
    if not dur:
        try:
            dur = float(item.get("runtime") or 0) * 60
        except (TypeError, ValueError):
            dur = 0
    mbps = (size * 8 / dur / 1e6) if (dur and size) else 0.0
    try:
        fps = float(q.get("fps") or (c.get("episode") or {}).get("fps") or 0)
    except (TypeError, ValueError):
        fps = 0.0
    return (res, round(mbps, 2), round(fps, 1))


def _current_mbps(item):
    """当前在库版本的 (码率 Mbps, vcodec)。查不到返回 (0, "")，调用方不拦。"""
    rel = str(item.get("current_rel") or "")
    size = int(item.get("current_size") or 0)
    dur, codec = 0.0, ""
    if rel:
        try:
            _dbp = os.path.join(HERE, "tg.db")
            con = sqlite3.connect("file:%s?mode=ro" % _dbp, uri=True, timeout=20)
            row = con.execute(
                "select coalesce(size,0), coalesce(dur_sec,0), coalesce(vcodec,'') "
                "from resource_state where rel=? order by landed_at desc limit 1", (rel,)).fetchone()
            con.close()
            if row:
                size = size or int(row[0] or 0)
                dur = float(row[1] or 0)
                codec = str(row[2] or "")
        except Exception:                                   # noqa: BLE001
            pass
    if not size or not dur:
        return 0.0, codec
    return size * 8 / dur / 1e6, codec


# 跨档升级的码率比门槛 —— 依据不是拍脑袋，是两家的公开规范：
#   · Apple HLS Authoring Spec：HEVC 1080p 4.5–5.8 Mbps，HEVC 2160p 11.6–16.8 Mbps
#     → 真 4K 的码率是 1080p 的 2.6–2.9 倍
#   · YouTube 上传建议（H.264）：1080p 8 Mbps，2160p 35–45 Mbps → 4.4–5.6 倍
# 考虑 HEVC 相对 H.264 约 40–50% 的编码效率优势，取 1.3 倍（同/优编码）与
# 1.8 倍（编码不占优）作为「跨一档」的最低要求；低于 1.0 倍一律判插值。
TIER_JUMP_MIN_RATIO = 1.3
TIER_JUMP_MIN_RATIO_SLOW = 1.8
_BETTER_CODEC = {"hevc", "h265", "h.265", "av1"}


def _upscale_need_ratio(new_codec, cur_codec):
    """跨档候选要越过的最低码率倍数（同一份判据给过滤与日志文案用）。"""
    _new_codec = str(new_codec or "").strip().lower()
    _cur_ok = str(cur_codec or "").strip().lower() in _BETTER_CODEC
    return (TIER_JUMP_MIN_RATIO if _new_codec in _BETTER_CODEC and not _cur_ok
            else TIER_JUMP_MIN_RATIO_SLOW)


def _filter_upscale_risk(cands, cur_mbps, cur_codec="", ratio=None):
    """剔除「档位更高但码率不足以支撑该档位」的候选（疑似插值/劣化 4K）。

    判错一次的代价：「白下几 GB 换到更糊的版本」或「把好版本删掉」。
    规范参考见上方常量注释（Apple HLS / YouTube 官方码率表）。
    """
    if cur_mbps <= 0:
        return list(cands), []
    import best_pick as _BP
    keep, drop = [], []
    for c in cands or []:
        mbps = _BP.estimate_mbps(int(c.get("size") or 0),
                                 float((c.get("episode") or {}).get("duration") or 0))
        if not mbps:
            keep.append(c)
            continue
        _new_codec = str((c.get("episode") or {}).get("vcodec")
                         or (c.get("quality") or {}).get("vcodec") or "").strip().lower()
        _need = _upscale_need_ratio(_new_codec, cur_codec)
        if ratio:
            _need = float(ratio)
        if mbps < _need * cur_mbps:
            drop.append((c, mbps))
        else:
            keep.append(c)
    return keep, drop


def _cand_mbps(c):
    """候选真实码率（Mbps）：优先源站 BitRate，其次体积 ÷ 时长。取不到返回 0。"""
    q = c.get("quality") or {}
    b = float(q.get("bitrate") or 0)
    if b > 0:
        return b / 1e6
    dur = float(q.get("runtime") or 0)
    if not dur:
        dur = float((c.get("episode") or {}).get("duration") or 0)
    if not dur:
        return 0.0
    return QG.mbps(int(c.get("size") or 0), dur)


def upgrade_target(item, cands, min_bytes, max_bytes):
    # 2026-12-13：体积软上限同样适用于升级（30GB 以内挑最好；只有超大的取最小）。
    cands, _szmode = apply_size_pref(cands)
    if _szmode == "only_oversize" and cands:
        max_bytes = max(int(max_bytes or 0), int(cands[0].get("size") or 0))
        print("  ⚠ 升级 %s 只有超过 %.0fGB 的版本，取最小的 %.2fGB"
              % (item.get("series"), _size_cap_bytes() / 1e9,
                 int(cands[0].get("size") or 0) / 1e9), file=sys.stderr, flush=True)
    current_rank = rank_of(item.get("current_quality"))
    good = [c for c in cands if rank_of(c["quality"]["label"]) > current_rank]
    # 注意：同画质替换的目标文件名与现有文件**完全相同**（都是 `S01E01 - 1080p.mkv`），
    # 直接被 check_existing 的 path_exists 挡住；强行覆盖又要先删旧文件（不可逆）。
    # 所以这条默认关闭，只有显式 UPGRADE_SAME_LABEL=1 且下游支持「原地替换」时才开。
    # 2026-11-19：P1 洗版主路径。同画质但码率高 1.5 倍以上也算升级，
    # 落地名加 -hq 后缀（`SxxExx - 2160p-hq.mp4`），与旧文件同 base 不同 version，
    # Emby 会合并成同一集的多个版本 —— 满足「低画质不删、默认高画质」的红线。
    # ⚠ 2026-11-19 实测：Emby 4.10 **不会**把同 base 不同 version 的剧集文件合并成多版本
    # （幻视任务 E1-E7：2 个文件 → 2 条独立条目，各 1 个 MediaSource）。
    # 所以 -hq 落地会产生重复条目，默认关闭；要开必须用户在「重复条目」和「保留低画质」之间选。
    if item.get("current_size") and os.environ.get("UPGRADE_SAME_LABEL", "0") == "1":
        # 同画质更优版本（高码率）也纳入，按体积比判
        good += [c for c in cands
                 if rank_of(c["quality"]["label"]) == current_rank
                 and same_label_better(c, item.get("current_size"))]
        good.sort(key=lambda c: -(c.get("size") or 0))
    # 2026-12-04（low_bitrate 专项）：**存量假 4K 的替换必须允许同档位。**
    # 假 4K 的 current_quality 已经是 2160p —— 全库最高档，按
    # `rank > current_rank` 永远筛不出候选，这条路以前 100% no_higher_quality。
    # 这里只对 reason=low_bitrate（build_three_queues 从 .lowq_library.json 注入）
    # 放开「同分辨率、码率 ≥ 旧版 ×1.3」；resolution 路径完全不受影响。
    # 落地名带 `-hq`（见下方 _suffix）：不同名 → gha_finish 先把旧片改名 .dup，
    # 新片验证通过后 drop_old 删旧 → Emby 始终只有一条路径（不产生重复条目）。
    _lowq_same = []
    _cur_mbps, _cur_codec = _current_mbps(item)
    if str(item.get("reason") or "") in ("low_bitrate", "manual_priority"):
        try:
            _lowq_ratio = float(os.environ.get("UPGRADE_LOWQ_RATIO", "1.3"))
        except (TypeError, ValueError):
            _lowq_ratio = 1.3
        _cur_size = int(item.get("current_size") or 0)
        for c in cands:
            if rank_of(c["quality"]["label"]) != current_rank:
                continue
            _m = _cand_mbps(c)
            _ok = (_m >= _lowq_ratio * _cur_mbps) if _cur_mbps > 0 else \
                same_label_better(c, _cur_size, ratio=_lowq_ratio)
            if _ok:
                _lowq_same.append(c)
        if _lowq_same:
            good += _lowq_same
    # 2026-11-30（E247）：**2160p 不等于更好。**
    # 实测：恋爱小行星 S01E10 旧 1080p 635MB/1421s = 3.57Mbps，
    # 新 2160p 427MB = 2.40Mbps —— 单位像素信息量只有旧的 1/5，
    # 大概率是 1080p 插值上去的「高分低码」，换过去反而更糊。
    # 规则：档位更高但码率不足「旧版 × 插值风险线」的候选一律不接（判 upscale_risk），
    # 线由 `_upscale_need_ratio` 给出（换到更好的编码 1.3×，同编码 1.8×），
    # 让这一集留在原版本；真正该升的（原生 4K）码率不会比 1080p 低这么多。
    # 同档位的 low_bitrate 候选已由上面按 1.3× 旧码率筛过，不再吃这条 1.8× 闸。
    if _cur_mbps > 0:
        _same_ids = {id(c) for c in _lowq_same}
        _cross = [c for c in good if id(c) not in _same_ids]
        _cross, _dropped = _filter_upscale_risk(_cross, _cur_mbps, _cur_codec)
        good = _cross + [c for c in good if id(c) in _same_ids]
        for _c, _mbps in _dropped[:3]:
            _need = _upscale_need_ratio((_c.get("episode") or {}).get("vcodec")
                                        or (_c.get("quality") or {}).get("vcodec"), _cur_codec)
            print("upgrade: 跳过疑似插值版 %s E%s（%.2fMbps < 旧版 %.2fMbps × %.1f）"
                  % (str(item.get("series"))[:18], item.get("ep"), _mbps, _cur_mbps, _need),
                  file=sys.stderr, flush=True)
    good, reasons = valid_candidates(good, min_bytes, max_bytes, item=item,
                                     ctx="%s (tmdb=%s) S%sE%s" % (
                                         item.get("series"), item.get("tmdb"),
                                         item.get("season"), item.get("ep")))
    if not good:
        # E574（2026-12-13）：**「候选全被尺寸闸拒掉」≠「源站没有更好版本」。**
        # 事故：slot2 实测 0.06MB/s → 本轮单集上限被压到 0.35GB → 所有 4K/1GB+ 候选
        # 都 `too_big` → 旧代码一律返回 no_higher_quality → 调用方按集写 7 天（阶梯
        # 到 60 天）冷却。一天内把 341 条 upgrade 队列条目全钉死（08:38–15:14），
        # 「745 集存量假 4K 没有修复车道」的真正原因就是这个自锁，而不是源站没药。
        # 判据分解：**每一个**被拒候选都是 `too_big=` 才算尺寸问题（换台快号就能干）；
        # 混进 `size=0`（源站没文件）等其他原因仍按「没有更高版本」处理。
        _only_big = bool(reasons) and all("too_big=" in r for r in reasons)
        _tag = "capped_by_budget" if _only_big else "no_higher_quality"
        if _only_big:
            print("upgrade: 候选全超本轮单集上限 %s E%s（%s）"
                  % (str(item.get("series"))[:20], item.get("ep"),
                     ",".join(reasons[:3])), file=sys.stderr, flush=True)
        return None, _tag + ((":" + ",".join(reasons[:4])) if reasons else "")
    # 2026-12-08（用户红线：假 4K 不入库）：洗版也不许换成假 4K
    fake = [c for c in good if c.get("qg_fake4k")]
    if fake:
        for _f in fake:
            _VETO.mark(item.get("tmdb"), item.get("season"), item.get("ep"),
                       {"where": "upgrade", "label": ((_f.get("quality") or {}).get("label")),
                        "mbps": (_f.get("qg") or {}).get("mbps")})
        good = [c for c in good if not c.get("qg_fake4k")]
        if not good:
            return None, "fake_4k_veto"

    # 排序（红线 1）：先看质量门禁是否放行，再按 best_pick 的
    # 「真2160p > 达标1080p > 同档 HEVC/AV1 > 更高码率」排。
    try:
        import best_pick as _BP
        _view = [{"label": ((c.get("quality") or {}).get("label") or ""),
                  "size": int(c.get("size") or 0),
                  "duration": float((c.get("episode") or {}).get("duration") or 0),
                  "vcodec": ((c.get("episode") or {}).get("vcodec") or "")} for c in good]
        _ranked = _BP.rank_candidates(_view)
        if _ranked:
            _idx = []
            for o in _ranked:
                for i, v in enumerate(_view):
                    if i not in _idx and v["label"] == o["label"] and v["size"] == o["size"]:
                        _idx.append(i)
                        break
            good = [good[i] for i in _idx]
            if len(_idx) < len(_view):
                reasons = list(reasons) + ["fake4k_veto=%d" % (len(_view) - len(_idx))]
    except Exception:                                          # noqa: BLE001
        pass
    good.sort(key=lambda c: (bool(c.get("qg_admit")), cand_score(c, item)), reverse=True)
    c = good[0]
    q = c["quality"]["label"]
    if rank_of(q) < 2:
        return None, "below_1080"
    if not _stock_ok(c, item):
        # 2026-12-10：升级车道同样不许把「低于存量线」的版本当交付（洗版本意是变好）。
        _m = (c.get("qg") or {}).get("mbps")
        QG.log_reject("upgrade_below_stock",
                      "%s S%sE%s" % (item.get("series"), item.get("season"), item.get("ep")),
                      c.get("size"), 0, q, _m, "below_stock_floor")
        return None, "below_stock_floor(%sMbps)" % (("%.2f" % float(_m)) if _m else "?")
    if not c.get("qg_admit"):
        QG.log_fallback("upgrade", {"series": item.get("series"), "season": item.get("season"),
                                    "ep": item.get("ep"), "label": q,
                                    "mbps": (c.get("qg") or {}).get("mbps"),
                                    "reason": (c.get("qg") or {}).get("reason")})
    _suffix = "-hq" if rank_of(q) == current_rank else ""
    target = target_with_quality(
        item["lib"], item["dir"], item["series"], item["season"], item["ep"],
        q + _suffix, ext_of(c["episode"]))
    return (target, c), ""


def _new_done_sig():
    try:
        st = os.stat(NEW_DONE)
        # inode 必须进签名：本机文件系统 mtime_ns 粒度粗到同一毫秒内的两次
        # os.replace 会给出**完全相同**的 mtime，只靠 (mtime,size) 会把刚写完的
        # 新内容当成旧快照（实测 78 字节前后同尺寸时 100% 复现）。
        return (NEW_DONE, st.st_ino, st.st_mtime_ns, st.st_size)
    except OSError:
        return (NEW_DONE, None, None, None)


_ND_SNAP = {"sig": None, "ts": 0.0, "d": {}, "hot": set()}


def _new_done_snapshot():
    """整份停泊表读一次，按 (路径, mtime, size) 缓存；60s 后重算 hot 集合。

    2026-12-08（E419）：`new_done_hot()` 原来**每次调用都 json.load 整份文件**。
    实测 20,540 条 / 2.5MB 单次解析 36ms；`run_new` 的「源全饱和」分支对
    `items[:200]` 逐条调它 → 一轮 7.2s 纯解析（5 万集时 200×90ms=18s）。
    改快照后同一轮只解析一次；写方 `mark_new_done` 用 os.replace 换文件，
    mtime/size 必变 → 下一次读自动重载，不存在脏读。
    """
    sig = _new_done_sig()
    now = time.time()
    c = _ND_SNAP
    if c["sig"] == sig and now - c["ts"] < NEW_DONE_CACHE_TTL:
        return c["d"]
    try:
        d = json.load(open(NEW_DONE, encoding="utf-8"))
    except Exception:                                      # noqa: BLE001
        d = {}
    c["sig"] = sig
    c["ts"] = now
    c["d"] = d
    c["hot"] = {str(k) for k, v in d.items()
                if isinstance(v, dict) and now < float(v.get("next_check") or 0)}
    return d


def prune_new_done(d, now=None, days=None):
    """删掉「停泊早已结束」的记录，返回删除条数（原地改 d）。

    只删 next_check 已经过去超过 `days` 天（默认 1）的条目：停泊本身早就结束，
    升级判定（同 reason 连续两次 → 7 天）只在过期后很短时间内才需要 prev，
    再往前的记录既不影响领片也不影响冷却，只让每次写入多搬一份字节。
    """
    now = time.time() if now is None else now
    days = NEW_DONE_PRUNE_DAYS if days is None else float(days)
    cut = now - days * 86400
    drop = []
    for k, v in d.items():
        try:
            nc = float((v or {}).get("next_check") or 0)
        except Exception:                                  # noqa: BLE001
            continue
        if 0 < nc < cut:
            drop.append(k)
    for k in drop:
        d.pop(k, None)
    return len(drop)


def new_done_hot(video_id):
    try:
        d = _new_done_snapshot()
        rec = d.get(str(video_id)) or {}
        return time.time() < float(rec.get("next_check") or 0)
    except Exception:                                      # noqa: BLE001
        return False


def new_done_hot_set():
    """一次读出所有在冷却中的 video_id。

    2026-11-14：`new_done_hot()` 每条都重读一次 JSON（30 次/轮），
    而选源时需要"这个源还有没有未冷却的条目"——必须批量算。
    2026-12-08（E419）：改走进程内快照，同一轮不再重复解析。
    """
    try:
        _new_done_snapshot()
        return set(_ND_SNAP["hot"])
    except Exception:                                      # noqa: BLE001
        return set()


def fill_item_key(item):
    """fill/upgrade 条目的稳定冷却键。

    2026-11-15 根因（狂怒追缉 17 条 / 王冠 3 条 duplicate 反复）：
    `.gha_queue_fill.json` 的条目**没有 video_id**（build_three_queues.load_fill
    只搬 lib/dir/series/season/missing/tmdb）。而冷却有两个出口都只认 video_id：
      ① 队列过滤 `items = [x for x in items if str(x.get("video_id")) not in _hot]`
      ② try_fill 里 `mark_new_done(item.get("video_id") or ...)`
    于是 fill 条目**永远不可能被冷却**：写进去的键是 `fill:<tmdb>:S<n>`，
    过滤时读的是 `None`，两边对不上。一条"声称缺、其实全在库"的 fill 条目
    会一直待在队列里，每轮游标转到就重查一遍并记一条 duplicate。

    用 (tmdb, season) 做键：季是 fill 的最小粒度（missing 是某季的集号列表），
    同一剧换季要各自判定，用 tmdb 单键会把 S1 的冷却误伤 S2。
    """
    tmdb = item.get("tmdb")
    season = item.get("season")
    if tmdb is None or season is None:
        return ""
    try:
        return "fill:%d:S%d" % (int(tmdb), int(season))
    except (TypeError, ValueError):
        return ""


def ep_cool_key(item, season, ep):
    """fill 车道的**按集**冷却键（E128）。

    2026-11-15 根因（今日 53 条 duplicate 全是 lane=fill、why=三本账全命中）：
    `try_fill()` 遇到「这一集其实已在库」只 `duplicate_log()` 就 continue，
    **不写任何冷却**。季级冷却（fill_item_key）只在「声明的 missing 全部在库」
    时才触发；而现实是某季 9 集里 8 集已在库、只剩 1 集真缺 ——
    季级永远不满足，于是每轮游标转回来都把这 8 集重查一遍并各记一条 duplicate。
    实测：绝望写手 19 条、狂怒追缉 17 条、行尸走肉 8 条，合计占当日 duplicate 的 83%。

    键用 (tmdb, season, ep) —— 同一集不同季必须分开，否则会误伤。
    """
    tmdb = item.get("tmdb")
    if tmdb in (None, "", "None") or season is None or ep is None:
        return ""
    try:
        return "fill-ep:%d:S%d:E%d" % (int(tmdb), int(season), int(ep))
    except (TypeError, ValueError):
        return ""


def ep_cooled(hot, item, season, ep):
    k = ep_cool_key(item, season, ep)
    return bool(k) and k in hot


def season_present_eps(tmdb, season):
    """该季「已在库」的集号集合 —— 一次范围查询，替代逐集四路探测。

    2026-12-03 根因（今日 18 条 duplicate 全在 lane=fill：我的新上司是天然呆 7 条、
    良医 The Good Doctor 4 条、无所畏惧 4 条、神盾局特工 3 条）：`try_fill()` 对
    队列里的每一集都调 `episode_anywhere()`（state_key → resource_state → teldrive
    快照 → Emby 四路），命中就记一条 duplicate。可这些集在 state_key 里**早就登记过**
    （实例：tmdb 234740 S1 的 E1..E12 全在），每轮只是在重复确认「已经确认过的事」，
    每集付 4 次查询 + 1 条日志。

    按 AGENTS §0.2「逐集验证改差集判断」：先用一条 range 查询把该季已登记的集号整批
    取出来，差集之外的根本不进探测循环。state_key 是入库完成当刻同步写入的去重台账，
    也是 episode_anywhere() 的第一个分支 —— 所以「批量查得到」⇔「逐集查也会命中」，
    这里只可能少记 duplicate 日志，不可能漏收真集。

    返回 None = 查不了（tg.db 不可读），调用方回落旧的逐集路径，不吞掉判断。
    """
    try:
        tid = int(tmdb)
        se = int(season)
    except (TypeError, ValueError):
        return None
    prefix = "tv|id:%d|(%d, " % (tid, se)
    upper = prefix[:-1] + chr(ord(prefix[-1]) + 1)   # 前缀范围查询，不用 LIKE（20 万集）
    out = set()
    try:
        con = _tgdb_ro()
        for (k,) in con.execute(
                "select k from state_key where k >= ? and k < ?", (prefix, upper)):
            parts = (k or "").split("|")
            if len(parts) != 4:
                continue
            try:
                _s, _e = [int(x) for x in parts[2].strip("()").split(",")]
            except ValueError:
                continue
            if _s == se:
                out.add(_e)
    except Exception:                                      # noqa: BLE001
        return None
    return out


def mark_new_done_many(keys, days: float = 7, reason=""):
    """批量写冷区（一次 flock + 一次落盘）。

    差集一次可能跳过十几集，逐集调 mark_new_done 会把 1.8 万条的 JSON 重写十几遍。
    """
    keys = [str(k) for k in keys if k]
    if not keys:
        return 0
    import fcntl
    now = int(time.time())
    nxt = int(now + float(days) * 86400)
    with open(NEW_DONE + ".lock", "a+") as lk:
        fcntl.flock(lk.fileno(), fcntl.LOCK_EX)
        try:
            try:
                d = json.load(open(NEW_DONE, encoding="utf-8"))
            except Exception:                              # noqa: BLE001
                d = {}
            # E419：按规模闸门清掉早已结束的停泊（批量写没有 prev 语义）。
            if len(d) > NEW_DONE_PRUNE_AT:
                prune_new_done(d)
            for k in keys:
                d[k] = {"ts": now, "next_check": nxt, "reason": str(reason or "")[:80]}
            tmp = NEW_DONE + ".tmp.%d" % os.getpid()
            with open(tmp, "w", encoding="utf-8") as f:
                json.dump(d, f, ensure_ascii=False, indent=1)
            os.chmod(tmp, 0o600)
            os.replace(tmp, NEW_DONE)
        finally:
            fcntl.flock(lk.fileno(), fcntl.LOCK_UN)
    return len(keys)


def item_cool_key(item):
    """队列条目在冷却表里的键：new 车道用 video_id，fill/upgrade 用 fill:tmdb:S季。"""
    vid = item.get("video_id")
    if vid not in (None, "", "None"):
        return str(vid)
    return fill_item_key(item)


_PARKED_REASONS = ("hint_no_episodes", "hint_not_found", "no_source_probe")


# 2026-12-11（自省 E488）：**停泊的前提会失效，读侧必须复核。**
#
# `.gha_new_done.json` 的键只是 video_id（new 车道），记录里只有 reason 与到期时间；
# 而有些 reason 描述的其实是**队列条目当时的状态**，不是源站的状态：
#   no_tmdb / bad_tmdb  前提 =「这条队列项自己也没有 tmdb」
#   no_missing          前提 =「条目 missing 为空」
# 队列每天重建、TODB 补配会填上 tmdb、fill 的 missing 也会变 —— 停泊却按 video_id
# 记了 30 天，没有任何一处复核前提。实测（2026-12-11）：424 条 no_tmdb 停泊里
# 170 条仍在队列，其中 **139 条的队列项已经带 tmdb**（合计 6369 集），
# 被一条早就失效的停泊挡在门外，最长的还要再挡 29 天。
def park_premise_ok(item, rec=None):
    """这条停泊对**当前**队列项是否仍成立（reason 的前提是否还活着）。"""
    why = str((rec or {}).get("reason") or "")
    if why.startswith(("no_tmdb", "bad_tmdb")):
        try:
            return not int(item.get("tmdb") or 0)
        except (TypeError, ValueError):
            return True
    if why == "no_missing":
        # New-lane series rows intentionally omit missing until source
        # resolution. A historical no_missing marker from the old dedupe bug
        # must not park such a row. Only an explicit empty list proves the
        # premise, while a non-empty list disproves it.
        if "missing" not in item:
            return False
        mf = item.get("missing")
        return isinstance(mf, list) and not mf
    return True


def item_parked(item, hot=None):
    """队列项当前是否真在停泊（前提已失效的停泊不算）。

    与 `item_cool_key(x) not in hot` 的区别只有一条：命中后复核前提。
    hot 为 None 时走快照（一轮只解析一次）。
    """
    hot = new_done_hot_set() if hot is None else hot
    if not hot:
        return False
    k = item_cool_key(item) or str(item.get("video_id") or "")
    if not k or k not in hot:
        return False
    return park_premise_ok(item, _new_done_snapshot().get(k))


def unpark_premise_dead(items, hot=None):
    """把前提已失效的停泊记录删掉（返回删除条数）。

    只删「当前队列项证明它不成立」的键：no_tmdb 但条目已有 tmdb。
    读侧 item_parked() 已经不会挡它，这里是为了让 `queue_state()` 的停泊
    口径与实际一致（否则日报一直说「424 条停泊」，其中 139 条根本不该算），
    **不推迟/不清除任何仍然成立的停泊**。写侧仍走 .lock + os.replace。
    """
    hot = new_done_hot_set() if hot is None else hot
    if not hot or not items:
        return 0
    snap = _new_done_snapshot()
    dead = set()
    for it in items:
        k = item_cool_key(it) or str(it.get("video_id") or "")
        if k and k in hot and not park_premise_ok(it, snap.get(k)):
            dead.add(k)
    if not dead:
        return 0
    import fcntl
    n = 0
    with open(NEW_DONE + ".lock", "a+") as lk:
        fcntl.flock(lk.fileno(), fcntl.LOCK_EX)
        try:
            try:
                d = json.load(open(NEW_DONE, encoding="utf-8"))
            except Exception:                              # noqa: BLE001
                return 0
            for k in dead:
                if d.pop(k, None) is not None:
                    n += 1
            if n:
                tmp = NEW_DONE + ".tmp.%d" % os.getpid()
                with open(tmp, "w", encoding="utf-8") as f:
                    json.dump(d, f, ensure_ascii=False, indent=1)
                os.chmod(tmp, 0o600)
                os.replace(tmp, NEW_DONE)
        finally:
            fcntl.flock(lk.fileno(), fcntl.LOCK_UN)
    if n:
        print("unpark: 前提已失效的停泊 %d 条已撤销（no_tmdb 但队列项已有 tmdb）" % n,
              file=sys.stderr, flush=True)
    return n


def parked_pairs(now=None):
    """(tmdb, 源标签) 的负缓存集合 —— 只在还没到期时返回。

    2026-11-30（E239）：E233 的 hint_no_episodes 按 video_id 停泊，而 video_id
    是 crc32(源|series_id)，同一部剧换个源换条窗口就绕过了冷却。实测停泊 1058 条
    之后，同一部剧仍会被另一个源重新搜一遍（每部剧 11~26 次请求的大头之一）。
    这里按 (tmdb, 源) 给出"这个源对这部剧已明确没有集"的集合，
    fill/upgrade 解析前零成本跳过。
    """
    now = time.time() if now is None else now
    out = set()
    try:
        d = json.load(open(NEW_DONE, encoding="utf-8"))
    except Exception:                                       # noqa: BLE001
        return out
    for rec in d.values():
        if not isinstance(rec, dict):
            continue
        if now >= float(rec.get("next_check") or 0):
            continue
        if not str(rec.get("reason") or "").startswith(_PARKED_REASONS):
            continue
        t = rec.get("tmdb")
        s = rec.get("source")
        if t and s:
            out.add((str(t), str(s)))
    return out


_PARK_CACHE = {"ts": 0.0, "pairs": set()}


def parked_pairs_cached(ttl=60.0):
    """进程内缓存 60s：一份 run 通常只领一单，但一次解析会问很多次。"""
    now = time.time()
    if now - float(_PARK_CACHE["ts"]) > ttl:
        _PARK_CACHE["pairs"] = parked_pairs(now)
        _PARK_CACHE["ts"] = now
    return _PARK_CACHE["pairs"]



def _same_source_burst(d, source, reason, now, win=None):
    """同一 (源, reason) 在 ±win 秒内已写的负记录条数（含刚写的）。E410。"""
    win = NEW_DONE_BURST_WIN if win is None else win
    src = str(source)
    why = str(reason or "")[:80]
    n = 0
    for rec in d.values():
        if not isinstance(rec, dict):
            continue
        if str(rec.get("source") or "") != src:
            continue
        if not str(rec.get("reason") or "").startswith(why):
            continue
        try:
            if abs(float(rec.get("ts") or 0) - now) <= win:
                n += 1
        except (TypeError, ValueError):
            continue
    return n


def _bump_burst_stat(source, reason):
    """把「这次升级被爆发闸门按住」留痕（供 daily_ops 观测，失败不影响主路径）。"""
    try:
        rec = {}
        try:
            with open(BURST_STAT, encoding="utf-8") as f:
                rec = json.load(f) or {}
        except Exception:                                  # noqa: BLE001
            rec = {}
        key = "%s|%s" % (str(source)[:64], str(reason or "")[:40])
        rec[key] = {"ts": int(time.time()), "n": int(rec.get(key, {}).get("n") or 0) + 1}
        os.makedirs(os.path.dirname(BURST_STAT), exist_ok=True)
        tmp = BURST_STAT + ".tmp.%d" % os.getpid()
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(rec, f, ensure_ascii=False, indent=1)
        os.replace(tmp, BURST_STAT)
    except Exception:                                      # noqa: BLE001
        pass


def mark_new_done(video_id, days: float = 7, reason="", escalate_days: float = 0,
                  tmdb=None, source=None, ladder=None):
    # 2026-11-15（E128）：**读-改-写必须加 flock。**
    # 五条 lane 并发写同一份 .gha_new_done.json，无锁时「后写覆盖先写」，
    # 刚记的冷却会凭空消失（同 E095 那族静默失效）。锁文件独立，避免动数据文件本身。
    #
    # 2026-11-29（E233）：``escalate_days`` —— 同一 reason 连续第二次出现就升级冷却。
    # 用于「源成功列集但 0 集」：第一次 6 小时后再确认一次，仍是 0 集就按周处理。
    # 只这一个 reason 用得上，prev 从刚读到的条目里取，不额外读盘。
    days = float(days)
    import fcntl
    lock_path = NEW_DONE + ".lock"
    with open(lock_path, "a+") as lk:
        fcntl.flock(lk.fileno(), fcntl.LOCK_EX)
        try:
            try:
                d = json.load(open(NEW_DONE, encoding="utf-8"))
            except Exception:                              # noqa: BLE001
                d = {}
            prev = d.get(str(video_id)) or {}
            # E419：prev 已取到，按规模闸门清掉早已结束的停泊再写回。
            if len(d) > NEW_DONE_PRUNE_AT:
                prune_new_done(d)
            # 2026-12-13（用户：「画质不高的按阶梯时间检测升级，比如 7 天、14 天」）：
            # ladder=(base_days, cap_days) 时按**几何退避**算下次检查时间：
            #   第 1 次 base，第 2 次 2×base，第 3 次 4×base …，封顶 cap，
            #   再叠 ±10% 抖动，避免同一批集在同一秒一起回来砸源站。
            # 理由：源站补片的概率随时间衰减 —— 刚查过没有，隔一天再查基本还是
            # 没有；越往后新增版本的概率越低，检查间隔就该越长（等价于
            # 「在固定重试预算下，把查询次数按其期望收益分配」）。
            if ladder and ladder[0]:
                try:
                    _base, _cap = float(ladder[0]), float(ladder[1])
                except (TypeError, ValueError, IndexError):
                    _base, _cap = 7.0, 60.0
                _n = int(prev.get("n") or 0) + 1 if prev.get("reason") == str(reason) else 1
                _d = min(_base * (2 ** (_n - 1)), _cap)
                _d *= 1.0 + (random.random() - 0.5) * 0.2
                days = max(float(days), _d)
                _ladder_n = _n
            else:
                _ladder_n = 0
            if escalate_days and prev.get("reason") == str(reason):
                # E410：爆发闸门 —— 同一源在窗口内已经有一大批同 reason 的负记录，
                # 说明是目录故障（一次坏应答可以连坐几千条），不是「逐条确认」。
                _now = int(time.time())
                if source and _same_source_burst(d, source, reason, _now) >= NEW_DONE_BURST_N:
                    _bump_burst_stat(source, reason)
                else:
                    days = max(days, float(escalate_days))
            _rec = {"ts": int(time.time()),
                    "next_check": int(time.time() + float(days) * 86400),
                    "reason": str(reason or "")[:80]}
            if _ladder_n:
                _rec["n"] = _ladder_n
            # 2026-11-30（E239）：**负缓存要能按 (剧, 源) 查。**
            # 同一个 video_id 只属于队列里的那一条（crc32(源|series_id)），
            # 同一部剧换个源就是另一个 id —— 于是 hint_no_episodes 停泊了
            # 1058 条，同一部剧仍会从别的源、别的窗口再进队重搜。
            # 记下 tmdb + 源标签，fill/upgrade 解析前就能零成本跳过。
            if tmdb not in (None, "", 0, "0"):
                _rec["tmdb"] = str(tmdb)
            if source:
                _rec["source"] = str(source)[:64]
            d[str(video_id)] = _rec
            tmp = NEW_DONE + ".tmp.%d" % os.getpid()
            with open(tmp, "w", encoding="utf-8") as f:
                json.dump(d, f, ensure_ascii=False, indent=1)
            os.chmod(tmp, 0o600)
            os.replace(tmp, NEW_DONE)
        finally:
            fcntl.flock(lk.fileno(), fcntl.LOCK_UN)


def unpark_burst_parks(apply=False, now=None, min_n=None, win=None):
    """回收「一次目录故障连坐出来」的周级停泊（E410）。

    判据只有一条、且全用本地已存数据：同源同 reason 的负记录在 ±win 秒内
    ≥min_n 条 → 那批停泊来自一次坏应答（目录故障），不是逐条确认。
    处理：只动「写的时候就是周级」的条目（next_check-ts ≥3 天），把 next_check
    改成 now + U(0, 原剩余时间)：**绝不推迟任何一条**，只把同一批的到期点
    按原窗口重新铺开（不额外多烧请求，总量与原计划相同，只是把「同一分钟
    写下的 261 条」铺成一天内均匀分布）。reason 前缀保持 hint_no_episodes
    （parked_pairs / 展示口径不变），另记 unpark=burst_recheck 留痕。

    返回 dict：{"parked_week": n, "burst": m, "unparked": k, "sources": {...}}
    """
    now = time.time() if now is None else float(now)
    min_n = NEW_DONE_BURST_N if min_n is None else int(min_n)
    win = NEW_DONE_BURST_WIN if win is None else int(win)
    out = {"parked_week": 0, "burst": 0, "unparked": 0, "sources": {}}
    try:
        d = json.load(open(NEW_DONE, encoding="utf-8"))
    except Exception:                                      # noqa: BLE001
        return out
    rows = []
    for k, rec in d.items():
        if not isinstance(rec, dict):
            continue
        why = str(rec.get("reason") or "")
        if not why.startswith("hint_no_episodes"):
            continue
        try:
            nxt = float(rec.get("next_check") or 0)
            ts = float(rec.get("ts") or 0)
        except (TypeError, ValueError):
            continue
        if nxt <= now:
            continue
        out["parked_week"] += 1
        # 只处理「还压着 ≥3 天」的周级停泊：6h 的短冷却让它自己到期；
        # 已经回收过的（unpark=burst_recheck）不再重复处理，保证幂等。
        if (nxt - ts) / 86400.0 < 3.0 or rec.get("unpark") == "burst_recheck":
            continue
        rows.append((k, rec, ts, nxt, str(rec.get("source") or "")))

    # 同源按 ts 排序后滑窗：O(N log N)，20 万条也是秒级
    by_src = {}
    for i, (k, rec, ts, nxt, src) in enumerate(rows):
        by_src.setdefault(src, []).append((ts, i))
    burst_idx = set()
    for src, lst in by_src.items():
        if not src:
            continue
        lst.sort()
        j = 0
        for i, (ts, idx) in enumerate(lst):
            while j < len(lst) and lst[j][0] < ts - win + 1:
                j += 1
            if (i - j + 1) >= min_n:
                for _ts, _idx in lst[j:i + 1]:
                    burst_idx.add(_idx)
    out["burst"] = len(burst_idx)

    if apply and burst_idx:
        import fcntl
        lock_path = NEW_DONE + ".lock"
        with open(lock_path, "a+") as lk:
            fcntl.flock(lk.fileno(), fcntl.LOCK_EX)
            try:
                try:
                    d = json.load(open(NEW_DONE, encoding="utf-8"))
                except Exception:                      # noqa: BLE001
                    d = {}
                for idx in burst_idx:
                    k, rec, ts, nxt, src = rows[idx]
                    cur = d.get(k)
                    if not isinstance(cur, dict):
                        continue
                    # 非推迟：在「原剩余窗口」内随机重铺（0 ~ 原剩余），均值提前一半
                    cur["next_check"] = int(now + random.uniform(0.0, max(0.0, nxt - now)))
                    cur["unpark"] = "burst_recheck"
                    d[k] = cur
                    out["unparked"] += 1
                    out["sources"][src] = out["sources"].get(src, 0) + 1
                tmp = NEW_DONE + ".tmp.%d" % os.getpid()
                with open(tmp, "w", encoding="utf-8") as f:
                    json.dump(d, f, ensure_ascii=False, indent=1)
                os.chmod(tmp, 0o600)
                os.replace(tmp, NEW_DONE)
            finally:
                fcntl.flock(lk.fileno(), fcntl.LOCK_UN)
    return out


TMDB_VALID = os.path.join(HERE, ".tmdb_id_valid.json")
_tmdb_memo = {}


def tmdb_id_valid(tmdb, kind="tv", ttl_ok=30 * 86400, ttl_bad=7 * 86400):
    """TMDB 锚点到底存不存在：True / False / None（无法判定，不拦）。

    2026-11-15 根因（slot1 20261115_133536「Mattaku Saikin…」连跑 144 次）：
    队列条目自带 `tmdb: 295123`，而 TMDB 里根本没有这个 id（404 status_code 34）。
    一路没人校验：源站解析 → 下载 1.4GB → 上传 → 入库 → 收尾要求「剧集 NFO +
    tvshow.nfo + Series 身份」，而 NFO 生成靠的正是这个锚点 —— 于是
    `todb_resolve`/`nfo_episodes_tmdb` 都报「可补 0 条」，post_ingest 永远
    rc=2，claim 永远收不掉。**一集坏数据能把一条 lane 锁死一整晚。**

    正确的拦截点在「落 claim 之前」：不存在的锚点根本不该开工。
    三态而不是布尔：TMDB 429/5xx/网络断**不能**判死，否则接口抖一下
    就把好剧冷藏 7 天；只有明确的 404 才判 False。

    缓存：正的 30 天（TMDB id 不会变），负的 7 天（真的不存在）。
    """
    try:
        tid = int(tmdb)
    except (TypeError, ValueError):
        return None
    if tid <= 0:
        return None
    mkey = (kind, tid)
    if mkey in _tmdb_memo:
        return _tmdb_memo[mkey]
    key = "%s:%d" % (kind, tid)
    now = time.time()
    rec = {}
    try:
        with open(TMDB_VALID, encoding="utf-8") as f:
            rec = (json.load(f) or {}).get(key) or {}
    except Exception:                                      # noqa: BLE001
        rec = {}
    if rec and now < float(rec.get("until") or 0):
        val = bool(rec.get("ok"))
        _tmdb_memo[mkey] = val
        return val
    try:
        from embytg_conf import cfg
        tk = cfg("tmdb_token")
        api = (cfg("tmdb_api") or "https://api.themoviedb.org/3").rstrip("/")
    except Exception:                                      # noqa: BLE001
        tk, api = "", "https://api.themoviedb.org/3"
    if not tk:
        return None
    val = None
    try:
        r = requests.get("%s/%s/%d" % (api, kind, tid),
                         headers={"Authorization": "Bearer " + tk,
                                  "Accept": "application/json"}, timeout=12)
        if r.status_code == 200:
            val = True
        elif r.status_code == 404:
            val = False
        # 401/403/429/5xx → None：配置或限流问题，不能拿来判剧不存在
    except Exception:                                      # noqa: BLE001
        val = None
    if val is None:
        return None
    try:
        import fcntl
        with open(TMDB_VALID + ".lock", "a+") as lk:
            fcntl.flock(lk.fileno(), fcntl.LOCK_EX)
            try:
                try:
                    with open(TMDB_VALID, encoding="utf-8") as f:
                        d = json.load(f)
                except Exception:                          # noqa: BLE001
                    d = {}
                d[key] = {"ok": bool(val), "ts": int(now),
                          "until": int(now + (ttl_ok if val else ttl_bad))}
                if len(d) > 8000:                          # 防无限膨胀
                    cut = sorted(d.items(), key=lambda kv: kv[1].get("ts") or 0)
                    d = dict(cut[-6000:])
                tmp = TMDB_VALID + ".tmp.%d" % os.getpid()
                with open(tmp, "w", encoding="utf-8") as f:
                    json.dump(d, f, ensure_ascii=False)
                os.chmod(tmp, 0o600)
                os.replace(tmp, TMDB_VALID)
            finally:
                fcntl.flock(lk.fileno(), fcntl.LOCK_UN)
    except Exception:                                      # noqa: BLE001
        pass
    _tmdb_memo[mkey] = val
    return val


def job_tmdb_kind(job):
    rel = str(job.get("target_rel") or "")
    return "movie" if rel.startswith("Movies/") or "/Movies/" in rel else "tv"


_IDENT_RE_YEAR = re.compile(r"\s*\((\d{4})\)")
_IDENT_RE_ANCHOR = re.compile(r"\s*\{tmdb=\d+\}", re.I)
_IDENT_RE_SEASON = re.compile(
    r"\s*(?:第[一二三四五六七八九十0-9]+季|Season\s*\d+|S\d{1,2})$", re.I)
_IDENT_RE_PUNCT = re.compile(r"[\s\-_·:：!！?？.,，'\"“”‘’（）()\[\]【】]+")
_IDENT_RE_TAILDIGIT = re.compile(r"[0-9]{1,2}$")
_IDENT_IDX = None
_IDENT_IDX_AT = 0.0


def series_identity(name):
    """剧名 → (归一 key, 年份字符串)。tmdb id 不参与身份判定。

    2026-11-30：TODB 对同一部剧可能有多个条目，各自带不同 tmdb
    （法证先锋：TODB 1171 → tmdb 254090 六季；TODB 58094 → tmdb 4114 只有一季）。
    以前按 tmdb 精确查目录，查不到就新建 → 同一部剧劈成两个目录，Emby 里出现
    两个同名 Series、各只有一半集，fill 还会以为另一半不存在。身份必须是
    「剧名 + 年份」，tmdb 只是别名之一。
    """
    s = str(name or "")
    m = _IDENT_RE_YEAR.search(s)
    y = m.group(1) if m else ""
    s = _IDENT_RE_YEAR.sub("", s)
    s = _IDENT_RE_ANCHOR.sub("", s)
    s = _IDENT_RE_SEASON.sub("", s)
    s = _IDENT_RE_PUNCT.sub("", s).lower()
    return s, y


def series_identity_loose(name):
    """剧名的宽松身份：再剥掉结尾 1–2 位裸数字。

    TODB 里同一部剧的别名常用「剧名+季号」当标题（法证先锋 / 法证先锋1）。
    裸数字结尾的标题当独立剧名的概率极低，但为防误并，调用方只在
    「精确身份查不到 + 年份相同」时才用宽松键，且精确命中优先。
    """
    key, y = series_identity(name)
    if len(key) > 2:
        key = _IDENT_RE_TAILDIGIT.sub("", key)
    return key, y


def _identity_index():
    """已入库剧的 (身份 key, 年, lib, 目录名, tmdb) 索引，进程内 10 分钟缓存。

    只取每个目录一行（group by），规模 = 剧数（~1.4k），与集数无关；
    200k 集时仍是千行级，符合 SCALING.md「不按集遍历全库」。
    """
    global _IDENT_IDX, _IDENT_IDX_AT
    now = time.time()
    if _IDENT_IDX is not None and now - _IDENT_IDX_AT < 600:
        return _IDENT_IDX
    idx = []
    try:
        con = sqlite3.connect("file:%s?mode=ro" % A.TGDB, uri=True, timeout=30)
        try:
            rows = con.execute(
                "select lib,title,tmdb from resource_state where kind='episode' "
                "and title is not null and tmdb is not null group by tmdb,lib,title"
            ).fetchall()
        finally:
            con.close()
        for lib, title, t in rows:
            k, y = series_identity(title)
            if k:
                idx.append((k, y, strip_lib(lib), title, int(t or 0)))
    except Exception:                                      # noqa: BLE001
        idx = []
    _IDENT_IDX, _IDENT_IDX_AT = idx, now
    return idx


def _catalog_year(tmdb):
    """E501：tmdb → 年份，只读本地 catalog（零请求）。

    node2 上没有 tg.db（A.TGDB 打不开）→ 返回 0，由调用方 fail-closed。
    远程节点拿到的队列条目已经由控制面补好 year，这条只是兜底。
    """
    if not tmdb:
        return 0
    try:
        con = sqlite3.connect("file:%s?mode=ro" % A.TGDB, uri=True, timeout=15)
        try:
            row = con.execute("select date from catalog where tmdb_id=? and kind='tv'",
                              (int(tmdb),)).fetchone()
        finally:
            con.close()
    except Exception:                                          # noqa: BLE001
        return 0
    m = re.match(r"^(\d{4})", str((row or [""])[0] or ""))
    if not m:
        return 0
    y = int(m.group(1))
    return y if 1900 <= y <= 2100 else 0


def existing_dir(tmdb, series_name=None, year=0):
    """返回 (lib, 目录名, 规范 tmdb)。找不到返回 (None, None, tmdb)。

    先按 tmdb 精确命中（最快、最常见）；未命中再按「剧名+年份」找同一部剧的
    既有目录，并把 tmdb 归一到该目录的 id —— 否则调用方会以别名为 id
    新建第二个目录并写出 {tmdb=<别名>} 的 state_key，导致重复下载。
    """
    tmdb = int(tmdb or 0)
    if tmdb:
        try:
            con = sqlite3.connect("file:%s?mode=ro" % A.TGDB, uri=True, timeout=30)
            try:
                row = con.execute(
                    "select lib,title,tmdb from resource_state where tmdb=? "
                    "and kind='episode' and title is not null limit 1",
                    (tmdb,)).fetchone()
            finally:
                con.close()
            if row:
                return strip_lib(row[0]), row[1], int(row[2] or tmdb)
        except Exception:                                  # noqa: BLE001
            pass
    key, y_in = series_identity(series_name)
    if key:
        try:
            year = int(year or 0)
        except (TypeError, ValueError):
            year = 0
        idx = _identity_index()
        loose, _ly = series_identity_loose(series_name)
        # 两轮：精确身份优先，全部落空才用「剥结尾数字」的宽松身份。
        for want in ([key] if loose == key else [key, loose]):
            for k, y_dir, lib, title, t in idx:
                if k != want:
                    continue
                if year and y_dir and year != int(y_dir):
                    continue
                return lib, title, (t or tmdb)
    return None, None, tmdb


def new_series_existing(item):
    """Return an existing TV-series match for a new-lane candidate.

    TMDB numbers are shared by movie and TV namespaces.  A source Series row
    must only be blocked by an existing episode resource or an explicit TV
    catalog identity.  An existing movie with the same numeric id is allowed
    to continue, since it is a different work.
    """
    if not isinstance(item, dict):
        return False, ""
    if item.get("priority_target") or item.get("manual"):
        return False, ""
    if str(item.get("lane") or item.get("queue_lane") or "") in ("fill", "upgrade", "upgrade2"):
        return False, ""
    if item.get("season") not in (None, "", 0) or item.get("ep") not in (None, "", 0):
        return False, ""
    try:
        tmdb = int(item.get("tmdb") or 0)
    except (TypeError, ValueError):
        tmdb = 0
    if not tmdb and not str(item.get("series") or "").strip():
        return False, ""
    # TMDB ids are shared by movie and TV namespaces.  A source Series
    # candidate is a TV item, so an existing movie with the same number is
    # not proof that this series is already stored.  Confirm the TV namespace
    # when the local catalog has it.  If catalog metadata is absent, retain the
    # episode ledger fallback.
    if tmdb:
        try:
            row = _tgdb_ro().execute(
                "select 1 from catalog where tmdb_id=? and kind='tv' limit 1",
                (tmdb,)).fetchone()
            if row:
                return True, "tmdb_catalog_tv"
            row = _tgdb_ro().execute(
                "select 1 from resource_state where tmdb=? and kind='episode' "
                "and rel is not null limit 1",
                (tmdb,)).fetchone()
        except Exception:
            row = None
        if row:
            return True, "tmdb"
        # The catalog is the metadata authority for TV-vs-movie identity.
        # A movie-only match is deliberately ignored here.
        try:
            kinds = {str(r[0] or "").lower() for r in _tgdb_ro().execute(
                "select kind from catalog where tmdb_id=?", (tmdb,))}
        except Exception:
            kinds = set()
        if "tv" in kinds:
            return True, "catalog_tv"
    try:
        lib, dirname, canonical = existing_dir(
            tmdb, item.get("series"), item.get("year") or 0)
    except Exception:
        return False, ""
    if not lib or not dirname:
        return False, ""
    if tmdb and int(canonical or tmdb) == tmdb:
        return True, "tmdb"
    return True, "series_identity"


def new_tmdb_movie_only(item):
    """Whether a new series hint collides only with the movie namespace."""
    if not isinstance(item, dict):
        return False
    try:
        tmdb = int(item.get("tmdb") or 0)
    except (TypeError, ValueError):
        return False
    if tmdb <= 0:
        return False
    try:
        con = _tgdb_ro()
        catalog_kinds = {str(row[0] or "").lower() for row in con.execute(
            "select kind from catalog where tmdb_id=?", (tmdb,))}
        if "tv" in catalog_kinds:
            return False
        if "movie" in catalog_kinds:
            return True
        resource_kinds = {str(row[0] or "").lower() for row in con.execute(
            "select kind from resource_state where tmdb=? and rel is not null",
            (tmdb,))}
        return "movie" in resource_kinds and "episode" not in resource_kinds
    except Exception:
        return False


def _order_by_standard(good):
    """首收就取最好：new/fill 的候选也按 best_pick 的标准档优先排。

    2026-11-30（E259，用户原话「不要现在上传了一遍到时候又升级一遍」）：
    new 的排序原来是 (qg_admit, rank, score)，标准档不参与比较 ——
    于是「5Mbps 的 2160p」和「11Mbps 的 1080p」同时存在时可能先收 4K 那份，
    过一阵又按画质标准把它洗掉，等于同一集下载两次、上传两次。
    排序沿用 best_pick.rank_key：达标 1080p 优先于不达标 4K，同档再看编码/码率。
    """
    try:
        import best_pick as _BP
        view = [{"label": ((c.get("quality") or {}).get("label") or ""),
                 "size": int(c.get("size") or 0),
                 "duration": float((c.get("episode") or {}).get("duration") or 0),
                 "vcodec": ((c.get("episode") or {}).get("vcodec") or "")}
                for c in good]
        ranked = _BP.rank_candidates(view)
        if not ranked:
            return good
        out, used = [], set()
        for o in ranked:
            for i, v in enumerate(view):
                if i in used:
                    continue
                if v["label"] == o["label"] and v["size"] == o["size"]:
                    used.add(i)
                    out.append(good[i])
                    break
        return out or good
    except Exception:                                      # noqa: BLE001
        return good


def _classify_unpickable(bad_quality, bad_size):
    """整部剧一个候选都选不出时，判这是「源只有低画质」还是「尺寸/时长异常」。

    quality_floor = 源站给的版本全部低于画质门槛 → 短期内不会再变好，
                    冷却 24h（可环境变量覆盖），别每 3 小时去问一次；
    no_candidate = 尺寸/时长之类的异常，源站补档后可能自愈 → 保持 3h。
    """
    if bad_quality and not bad_size:
        return "quality_floor"
    return "no_candidate"


def pick_new_episode(item, sources, min_bytes, max_bytes):
    # 2026-11-14：**不要只看源站的 ProviderIds**。
    #
    # 原来：没有任何源返回 ProviderIds.Tmdb → 直接判 no_tmdb 弃掉。
    # 实测 06:00 那轮 30 次尝试**全部**是 no_tmdb —— 而那些条目自带
    # `tmdb` 字段（建队列时已经用 TODB/TMDB 匹配过，98% 有值）。
    # 就像 series_id 那个坑一样：**手里有确定的 ID，却去依赖源站的可选字段**。
    # 顺序：源站 ProviderIds → 队列条目自带 tmdb。两个都没有才算真的 no_tmdb。
    provider_src = next((s for s in sources if (s.get("provider_ids") or {}).get("Tmdb")), None)
    tmdb = 0
    if provider_src:
        try:
            tmdb = int(provider_src["provider_ids"]["Tmdb"])
        except Exception:                                  # noqa: BLE001
            tmdb = 0
    if not tmdb:
        try:
            tmdb = int(item.get("tmdb") or 0)
        except Exception:                                  # noqa: BLE001
            tmdb = 0
    if not tmdb:
        return None, None, "no_tmdb"
    series_name = (provider_src or {}).get("series_name") or item["series"]
    year = int((provider_src or {}).get("year") or item.get("year") or 0)
    lib, old_dir, canon_tmdb = existing_dir(tmdb, series_name, year or item.get("year") or 0)
    if canon_tmdb and int(canon_tmdb) != tmdb:
        # 同一部剧的另一个 TODB/TMDB 条目（别名）：并入已存在目录，
        # 后续 state_key / 判重 / TODB 查集标题统一用规范 id，否则会重复下载。
        tmdb = int(canon_tmdb)
    if not old_dir and year <= 0:
        # 2026-12-11（E501）：源站只给 tmdb、不给年份时，旧代码把 `未知` 写进目录名
        # （`TV/国产剧/家有女友 (未知) {tmdb=83103}`，S01E01/E02 现场），而 `(未知)`
        # 是命名审计的违例、且不会自己变好。有 tmdb 时年份是确定的：先查本地
        # catalog（零请求）；查不到就 **不入库**（no_year），让控制面下一轮重建
        # 队列时补年份 —— 宁可不收，也不要在库里造一个错目录。
        year = _catalog_year(tmdb)
        if year <= 0:
            return None, None, "no_year"
    dirname = old_dir or ("%s (%s) {tmdb=%d}" % (series_name, year, tmdb))
    item2 = {
        **item, "tmdb": tmdb, "series": series_name,
        "year": year, "lib": lib or item.get("lib") or "国产剧",
        "dir": dirname,
    }
    by_ep = {}
    dup_hits = []
    for s in sources:
        for row in s.get("episodes") or []:
            by_ep.setdefault((int(row["season"]), int(row["ep"])), []).append((s, row))

    # 2026-11-13 根因修复：源站把整部剧都列出来时，逐集调 episode_anywhere() 会
    # 对「已经入库的每一集」各打一条 duplicate 日志，并且每次都重查 state_key +
    # resource_state + teldrive 快照 + Emby。娘道 E1 一天被记 32 次就是这么来的：
    # 剧还在连载（E15/E17 陆续补进来），每轮都要把 E1..E14 重新确认一遍。
    #
    # 修复思路不是「不查」，而是「先算差集」：源站集数 - 库内集数 = 待补集数。
    #   - 差 0（源站该给的都给了）→ series_complete，7 天冷却，不逐集验证
    #   - 差 <= 2 且库里已经有很多集 → 只验证差的那些，不遍历已入库的
    #   - 差 > 2 → 正常逐集流程（新连载剧，需要精细判断）
    _have, _emby_why = emby_effective_episodes(item2)
    _have_keys = set(_have.keys()) if _have else set()
    if _emby_why == "emby_series_absent" and by_ep:
        # 2026-11-14 根因修复（王冠 160 条 duplicate / 4 小时）：
        # 剧刚入库、Emby 还没建 Series 时，emby_effective_episodes 返回空 mapping，
        # 下面 `_miss = [k for k in by_ep if k not in _have_keys]` 会把**每一集**
        # 都算成缺失，然后逐集调 episode_anywhere() —— 每次都命中 state_key，
        # 于是每轮刷出 N 条 duplicate，直到 new_done 冷却才停。
        # 正确判据：Emby 缺这部剧时，用本地账本 state_key 算差集（那才是入库真相）。
        # 判据与 episode_anywhere 的 state_key 分支完全一致（范围查询，不用 LIKE）。
        try:
            _con = _tgdb_ro()
            for _k in by_ep:
                _p = "tv|id:%d|(%d, %d)|" % (int(item2["tmdb"]), _k[0], _k[1])
                _hi = _p[:-1] + chr(ord(_p[-1]) + 1)
                if _con.execute("select 1 from state_key where k>=? and k<? limit 1",
                                (_p, _hi)).fetchone():
                    _have_keys.add(_k)
        except Exception:                                  # noqa: BLE001
            pass
    _have_n = len(_have_keys)
    # 2026-12-10：**否决名单在探测之前生效。**
    # 这里先整集摘掉名单命中的集：它们不该进 `_miss` 的逐集探测（那是
    # Emby/tg.db/teldrive 四连查，每集每次），也不该进主循环重新取候选。
    # 只统计不探测；剩下的缺口若全是它们，尾部会判 quality_floor（24h）。
    _veto_skipped = 0
    _below_stock = 0
    _bad_quality = 0
    _bad_size = 0
    _backoff_skipped = 0
    if by_ep:
        _veto_keys = [k for k in by_ep if _VETO.denied(item2.get("tmdb"), k[0], k[1])]
        if _veto_keys:
            _veto_skipped = len(_veto_keys)
            _bad_quality = _veto_skipped
            for _k in _veto_keys:
                by_ep.pop(_k, None)
    # 2026-12-12（E516）：**按集失败记忆同样要在探测之前生效。**
    # 旧代码只在落 claim 前拿 `_jk` 做一次原始字符串比对，而 job 是 try_new
    # 先搜源站、先过预检才造出来的 —— 拦在 claim 只是「不落 claim」，请求已经付了；
    # 且键有两种格式（state_key / fill-ep），fill 写的那 206 条在 new 车道永远不匹配。
    # 这里按 (tmdb, season, ep) 归一、整集摘掉：不搜源站、不预检、不四连查。
    # 尾部若一集不剩，返回 charge-free 的 `ep_backoff`（不是 series_complete ——
    # 那会冻 7 天，冷却到期也不会自己回来）。
    if by_ep:
        _blk_idx = GS.episode_blocked_index()
        _blk_rows = [k for k in by_ep
                     if k[1] in _blk_idx.get((int(item2.get("tmdb") or 0), k[0]), {})]
        if _blk_rows:
            _backoff_skipped = len(_blk_rows)
            for _k in _blk_rows:
                by_ep.pop(_k, None)
            print("new: 按集退避跳过 %d 集 %s（%s，0 次探测）"
                  % (_backoff_skipped, series_name[:30],
                     ", ".join("S%dE%d" % (a, b) for a, b in _blk_rows[:6])),
                  file=sys.stderr, flush=True)
    if not by_ep and _backoff_skipped:
        return item2, None, "ep_backoff"
    if by_ep:
        _miss = [k for k in by_ep if k not in _have_keys]
        if not _miss:
            # 有集被「按集退避」摘掉时不能说 series_complete（7 天冻整部剧），
            # 否则冷却到期后也不会自己回来 —— 交给 charge-free 的 ep_backoff。
            if _backoff_skipped:
                return item2, None, "ep_backoff"
            return item2, None, "series_complete"
        # 2026-11-13 二次修正：Emby 索引滞后于 teldrive 入库。刚 finish 的集
        # 在库里已经有 state_key/resource_state，但 Emby 还没建条目，于是这里
        # 判成「缺」，逐集流程又一集集重新确认（亚托莉 E6 刚入库那轮就是这情况）。
        # 所以「缺」不等于「真缺」：对每个候选缺集再走一次 episode_anywhere()，
        # 命中的从 _miss 里剔除；只有确实查不到的才算真缺。
        _real_miss = []
        _probe_broken = False
        for k in _miss:
            hits, _p = episode_anywhere(item2, k[0], k[1])
            if probe_failed(hits):
                # 判断没做成（Emby/tg.db 短暂不可用）：本地账本已查过没命中，
                # 按真缺处理；但绝不能由此判 series_complete（7 天冷却）。
                _probe_broken = True
                _real_miss.append(k)
                continue
            if hits:
                continue                      # 已入库，只是 Emby 索引还没跟上
            _real_miss.append(k)
        if _probe_broken:
            return item2, None, "probe_unavailable"
        if not _real_miss:
            return item2, None, "series_complete"
        if _have_n >= 5 and len(_real_miss) <= 2:
            # 只对「确认库里没有的」那几集做完整判定，已入库的一律不碰
            by_ep = {k: by_ep[k] for k in _real_miss}
        elif len(_real_miss) < len(_miss):
            # 部分是真缺：只扫真缺的，避免把索引滞后误判成 duplicate 洪水
            by_ep = {k: by_ep[k] for k in _real_miss}
        # 2026-11-14 根因修复（哆啦A梦 06:17–06:38 被记 93 条 duplicate）：
        # 上面两支只在「有一部分命中」时才收缩 by_ep。当 _miss 全部是真缺
        # （_have 很少、源站列的集多数还没入库），by_ep 仍是**源站全集**，
        # 下面逐个 episode_anywhere() 就会把已经入库的那几集再确认一遍并各记一条
        # duplicate —— 而它们在上面的 _miss 循环里已经被判定为「已入库」了，
        # 这是纯粹的重查 + 重复日志（每轮重来一次，直到 new_done 冷却）。
        # 真正的判据只有一条：by_ep 只保留「确认库里没有的集」。
        by_ep = {k: by_ep[k] for k in _real_miss}

    # 2026-11-30（E251）：记录「为什么这集没法收」。
    # 以前所有情况都落 no_candidate，3 小时后再去问一遍源站 ——
    # 但「源站只有不达标的版本」这件事 3 小时不会变，白烧请求；
    # 而「尺寸/时长异常」才是可能自愈的。两者必须分开。
    # 计数沿用上面预过滤的结果（_veto_skipped / _bad_quality / _bad_size 已初始化）
    for (season, ep) in sorted(by_ep):
        # 兜底：预过滤之后另一个 lane 也可能刚写了否决（并发），这里再查一次，
        # 命中同样整集跳过、不探测、不重复记 new_veto。
        if _VETO.denied(item2.get("tmdb"), season, ep):
            _veto_skipped += 1
            _bad_quality += 1
            continue
        hits, _ = episode_anywhere(item2, season, ep)
        if probe_failed(hits):
            # 判断没做成：不记 duplicate、不落冷却，整部本轮放弃，下一轮再来。
            return item2, None, "probe_unavailable"
        if hits:
            dup_hits.append((ep, hits))
            duplicate_log(item2, ep, None, None, ",".join(hits), season=season)
            continue
        cands = []
        for s, row in by_ep[(season, ep)]:
            cands.append({
                "st": s["st"], "episode": row["episode"], "size": row["size"],
                "quality": row["quality"],
            })
        _good0, _why = valid_candidates(cands, min_bytes, max_bytes,
                                        ctx="%s (tmdb=%s) S%sE%s" % (
                                            series_name, item2.get("tmdb"), season, ep))
        good = _order_by_standard(_good0)
        if not good:
            for _w in (_why or []):
                if "fake_4k" in _w or "mbps" in _w or "low" in _w:
                    _bad_quality += 1
                else:
                    _bad_size += 1
            continue
        c = good[0]
        q = c["quality"]["label"]
        if rank_of(q) < 2:
            _bad_quality += 1
            continue
        if c.get("qg_fake4k"):
            # 2026-12-08（用户红线：假 4K 不入库）：new 车道同样不兜底
            _VETO.mark(item2.get("tmdb"), season, ep,
                       {"where": "new", "label": q,
                        "mbps": (c.get("qg") or {}).get("mbps")})
            QG.log_reject("new_veto", "%s S%sE%s" % (series_name, season, ep),
                          c.get("size"), 0, q, (c.get("qg") or {}).get("mbps"), "fake_4k_veto")
            _bad_quality += 1
            continue
        if not _stock_ok(c, item2):
            # 2026-12-10：new 车道同样不兜底「低于存量线」的版本
            # （新剧首收 0.5Mbps 的集进来后没有任何修补路径 → 永久污染）。
            _below_stock += 1
            QG.log_reject("new_below_stock", "%s S%sE%s" % (series_name, season, ep),
                          c.get("size"), 0, q, (c.get("qg") or {}).get("mbps"),
                          "below_stock_floor")
            continue
        if not c.get("qg_admit"):
            # 2026-11-25：new 车道漏记兜底账 —— fill/upgrade 早就写了，new 没写，
            # 于是 daily_ops 把「设计内的兜底入库」数成闸门漏网（近24h 11 条无法归因）。
            # 兜底本身允许（无更高画质源时保覆盖率），但必须留账，否则无法区分
            # 「兜底」和「闸门被绕过」。
            QG.log_fallback("new", {"series": series_name, "season": season,
                                    "ep": ep, "label": q,
                                    "mbps": (c.get("qg") or {}).get("mbps"),
                                    "reason": (c.get("qg") or {}).get("reason")})
        target = target_with_quality(
            item2["lib"], dirname, series_name, season, ep, q, ext_of(c["episode"]))
        key, why = check_existing(item2, season, ep, target, q)
        if why:
            if why not in ("path_exists",) and not why.startswith("check_fail"):
                duplicate_log(item2, ep, key, target, why, season=season)
            continue
        item2 = {**item2, "season": season}
        # E519：把同一个 (season, ep) 在**其它源**上的候选按已排好的顺序带出去，
        # 由 try_new 在预检失败时依次换源（见 NEW_PREFLIGHT_ALTS 注释）。
        return item2, {"target": target, "candidate": c,
                       "season": season, "ep": ep, "key": key,
                       "alts": good[1:1 + max(0, NEW_PREFLIGHT_ALTS)]}, ""
    # 2026-12-10：剩下的缺口全是「已否决 / 源站只有低于存量线」的集
    # （_bad_quality 全部来自 veto 命中；_below_stock 是低于兜底线被拒收）
    # → 与「源站只有低画质」同义，落 quality_floor 24h 冷却。
    # 不加这一支会落到下面的 series_partial_done（12h）反复重扫；
    # 而 by_ep 里没有任何 dup_hits 时又会落到 no_candidate（3h）。
    if (_veto_skipped or _below_stock) and not _bad_size \
            and _bad_quality == _veto_skipped:
        return item2, None, "quality_floor"
    # 全部候选集都已存在：整部剧在源站能给的范围内已经收完。
    # 之前这里直接 return "series_complete"（无条件），却不落 new_done 冷却，
    # 导致每次游标轮转到它都重跑一遍源站探测 + N 次 dedupe（伪装者 134 次/2h）。
    if by_ep and dup_hits:
        if len(dup_hits) == len(by_ep):
            return item2, None, "series_complete"
        # 源站只列了部分集、其余都是已入库的重复：新集要么源站没有、要么尺寸/画质不合格。
        # 这一支以前落到 no_candidate 不落 new_done → 每 5 分钟把同样 N 条 duplicate 重写一遍
        # （娘道 14 分钟 2 轮）。给短冷却等源站补集。
        return item2, None, "series_partial_done"
    return item2, None, _classify_unpickable(_bad_quality, _bad_size)


def _lane_gated(path):
    """该 lane 的授权闸门要不要生效。

    2026-11-15（E107）：**闸门必须能自己解。** 用户要求可扩展性 ——
    一个需要人工 `rm` 文件才能恢复的状态机，机子多了就是灾难。

    实测教训：box2 的 session 作废是真，但同一天它网络也退化了
    （只有 cbonline 169.254.1.1，无公网 IPv4 路由），光重登 session
    解决不了；闸门一旦落下就永久挡着，网络恢复后也没人记得去删文件。

    规则：文件不存在 → 不拦；存在但超过 GATE_RETRY_SEC → 允许再试一次
    （重试若仍失败，gha_cancel 会刷新文件时间，自动重新计）；
    刚落下 → 拦。
    """
    if not os.path.exists(path):
        return False
    # E116：授权类错误（AuthKeyDuplicated/Unregistered/SESSION_REVOKED）是 TG 侧永久吊销，
    # 重试一万次也不会成功，只能人工重登。闸门文件以 `permanent` 开头=永不放行；
    # 只有「网络类」失败才允许 GATE_RETRY_SEC 后放行再试（那才可能自愈）。
    try:
        head = open(path, encoding="utf-8").read(16)
    except OSError:
        head = ""
    if head.startswith("permanent"):
        return True
    try:
        age = time.time() - os.path.getmtime(path)
    except OSError:
        return True
    if age > GATE_RETRY_SEC:
        try:
            print(json.dumps({"ok": True, "gate_retry": os.path.basename(path),
                              "gate_age_min": round(age / 60, 1)}), flush=True)
        except Exception:                                  # noqa: BLE001
            pass
        return False
    return True


def _lane_scan_gated(lane):
    """resume_scan 连环失败熔断（E129）。

    与授权闸门（_lane_gated）同一纪律、不同策略：这是**客户端配置问题**
    （远端机器没设 TG_RESUME_SCAN_MODE=skip），修好即自愈，
    所以窗口短（默认 3600s），到期自动放行一次；再连败会刷新计时。
    """
    if not lane:
        return False
    path = os.path.join(HERE, ".gha_lane_scan_broken", str(lane))
    if not os.path.exists(path):
        return False
    try:
        retry = float(os.environ.get("SCAN_GATE_RETRY_SEC", "3600"))
    except Exception:                                      # noqa: BLE001
        retry = 3600.0
    try:
        age = time.time() - os.path.getmtime(path)
    except OSError:
        return True
    if age > retry:
        try:
            print(json.dumps({"ok": True, "scan_gate_retry": str(lane),
                              "gate_age_min": round(age / 60, 1)}), flush=True)
        except Exception:                                  # noqa: BLE001
            pass
        return False
    return True


def _source_url(st, episode_id, media_source_id=""):
    """拼一个能真正取到字节的直链。

    2026-11-28（E227）：lite.cn2gias.uk 的 stream 端点**强制要求 MediaSourceId**，
    少了它一律 404（实测 /Videos/2637384/stream?Static=true&api_key=… → 404，
    带上 MediaSourceId=mediasource_2637384 → 206 + EBML 头）。这就是它
    「目录能搜、命中永远 0」的最后一环：预检拿到 404 判 source_preflight_not_video。
    """
    if getattr(st, "label", "") == "emos.enic65.eu.org":
        import emos_direct
        return emos_direct.direct_url(st.host, st.token, episode_id)
    # chapanda（YiYi-play-agent）：流 Id 在 DirectStreamUrl 里（ep-XXXX），
    # 用聚合 Id（agg-XXX）去取只会回 6 秒占位片。见 chapanda_direct.py。
    if getattr(st, "label", "") == "live.chapanda.sbs":
        import chapanda_direct
        return chapanda_direct.direct_url(st.host, st.token, episode_id)
    # E228：lite 实测「带 api_key 反而 404、把 token 放 X-Emby-Authorization 里
    # 才 206」，所以这类源用 auth_via_header 开关，URL 不带 api_key。
    if _auth_via_header(getattr(st, "label", "")):
        url = "%s/Videos/%s/stream?Static=true" % (st.host.rstrip("/"), episode_id)
    else:
        url = "%s/Videos/%s/stream?Static=true&api_key=%s" % (
            st.host.rstrip("/"), episode_id, st.token)
    # **只给需要的源加** MediaSourceId：实测 emby.bangumi.ca 带上它反而 400
    # （Value ...），所以不能一刀切。开关放 config/sources.json 的 require_msid，
    # 加新源时改配置就生效，不写死在代码里。
    if media_source_id and _needs_media_source_id(getattr(st, "label", "")):
        url += "&MediaSourceId=" + str(media_source_id)
    return url


_MSID_FLAGS = {}
_PLAYBACK_UID = {}
_PB_FLAGS = {}
_AH_FLAGS = {}


def _auth_via_header(label):
    """config/sources.json: {"label": ..., "auth_via_header": true}"""
    if not _AH_FLAGS:
        try:
            import json as _json
            _cfg = _json.load(open(os.path.join(os.path.dirname(os.path.abspath(__file__)),
                                                "config", "sources.json"), encoding="utf-8"))
            for _e in _cfg:
                if isinstance(_e, dict) and _e.get("label"):
                    _AH_FLAGS[str(_e["label"])] = bool(_e.get("auth_via_header"))
        except Exception:                                   # noqa: BLE001
            _AH_FLAGS["__loaded__"] = False
    return bool(_AH_FLAGS.get(str(label)))


def _needs_playback_prime(label):
    """config/sources.json: {"label": ..., "require_playbackinfo": true}"""
    if not _PB_FLAGS:
        try:
            import json as _json
            _cfg = _json.load(open(os.path.join(os.path.dirname(os.path.abspath(__file__)),
                                                "config", "sources.json"), encoding="utf-8"))
            for _e in _cfg:
                if isinstance(_e, dict) and _e.get("label"):
                    _PB_FLAGS[str(_e["label"])] = bool(_e.get("require_playbackinfo"))
        except Exception:                                   # noqa: BLE001
            _PB_FLAGS["__loaded__"] = False
    return bool(_PB_FLAGS.get(str(label)))


def _prime_playback(st, episode_id):
    """给「必须先建播放会话才肯给字节」的源开一次会话。

    2026-11-28（E228）实测 lite.cn2gias.uk：
      · 直接 GET /Videos/{id}/stream?Static=true&MediaSourceId=… → 404
      · 先 POST /Items/{id}/PlaybackInfo?UserId=…，同一个 stream → 206 + EBML
    也就是说它的 stream 端点绑在播放会话上。这里返回建会话拿到的
    MediaSourceId / PlaySessionId，拼进直链。
    """
    import json as _json
    import requests
    label = str(getattr(st, "label", ""))
    base = str(getattr(st, "host", "") or "").rstrip("/")
    tok = getattr(st, "token", "") or ""
    if not (base and tok):
        return "", ""
    auth = ('Emby Client="Hills", Device="Windows", DeviceId="hills-embytg", '
            'Version="1.5.1", Token="%s"' % tok)
    hdr = {"User-Agent": getattr(st, "ua", "") or "", "X-Emby-Authorization": auth,
           "Content-Type": "application/json"}
    uid = _PLAYBACK_UID.get(label)
    if not uid:
        r = requests.get(base + "/Users/Me", headers=hdr, timeout=20, verify=False)
        if r.status_code != 200:
            return "", ""
        uid = r.json().get("Id")
        _PLAYBACK_UID[label] = uid
    r = requests.post(base + "/Items/%s/PlaybackInfo?UserId=%s" % (episode_id, uid),
                      headers=hdr, data=_json.dumps({"UserId": uid}),
                      timeout=25, verify=False)
    if r.status_code != 200:
        return "", ""
    d = r.json()
    # 2026-12-10：多版本源（lite 同集两个 MediaSource）必须选码率最高的，
    # 否则 prime 返回低画质版的 MediaSourceId，直链就锁死在低码率版本。
    ms = SP.best_ms(d)
    return str(ms.get("Id") or ""), str(d.get("PlaySessionId") or "")


def _needs_media_source_id(label):
    """config/sources.json: {"label": ..., "require_msid": true}"""
    if not _MSID_FLAGS:
        try:
            import json as _json
            _cfg = _json.load(open(os.path.join(os.path.dirname(os.path.abspath(__file__)),
                                                "config", "sources.json"), encoding="utf-8"))
            for _e in _cfg:
                if isinstance(_e, dict) and _e.get("label"):
                    _MSID_FLAGS[str(_e["label"])] = bool(_e.get("require_msid"))
        except Exception:                                   # noqa: BLE001
            _MSID_FLAGS["__loaded__"] = False
    return bool(_MSID_FLAGS.get(str(label)))


def make_job(lane, item, season, ep, target, candidate, key, store_ch, store_channels,
             slot, run_id, upgrade=False, cap_bytes=None):
    episode = candidate["episode"]
    quality = candidate["quality"]["label"]
    # 2026-12-10：多版本源（lite 同集多个 MediaSource）必须选码率最高的那个，
    # 与 source_pull.quality_of 的评分口径一致，否则按高码率评分却下了低码率版。
    ms = SP.best_ms(episode)
    runtime = int(episode.get("RunTimeTicks") or ms.get("RunTimeTicks") or 0)
    rel = os.path.relpath(target, A.MNT_ROOT).replace("\\", "/")
    # E228：需要播放会话的源，先建会话再拼直链（lite 的 stream 绑会话）
    _src_url = _source_url(candidate["st"], episode["Id"], ms.get("Id") or "")
    if _needs_playback_prime(candidate["st"].label):
        _pmsid, _psid = _prime_playback(candidate["st"], episode["Id"])
        if _pmsid:
            _src_url += "&MediaSourceId=" + _pmsid
        if _psid:
            _src_url += "&PlaySessionId=" + _psid
    job = {
        "job_id": "%s-%s" % (time.strftime("%Y%m%d_%H%M%S"), os.urandom(3).hex()),
        "run_id": run_id,
        "lane": lane,
        # 2026-12-13 用户口径「升级画质是多版本同存」：upgrade 车道必须告诉收尾
        # 「旧片会留着」，否则 verify_upgrade_emby 仍按「old 必须消失」判，
        # 销等 300s 必失败（实测 长生契 S01E05 00:39 stage=failed）。
        "coexist": bool(str(lane).startswith("upgrade")
                        and os.environ.get("UPGRADE_COEXIST", "1") == "1"),
        "queue_lane": ("upgrade" if lane == "upgrade2" else
                       ("new" if lane in ("new2", "new3", "new4", "new5") else lane)),
        "series": item["series"],
        "tmdb": int(item["tmdb"]),
        "lib": strip_lib(item["lib"]),
        "dir": os.path.basename(os.path.dirname(os.path.dirname(target))),
        "season": int(season),
        "ep": int(ep),
        "key": key,
        "target_rel": rel,
        "folders": os.path.dirname(rel),
        "name": os.path.basename(target),
        "size": int(candidate["size"] or 0),
        "runtime": runtime,
        "quality": quality,
        "store_channel_id": store_ch,
        "store_channels": store_channels,
        "tg_session_slot": slot,
        "source_label": candidate["st"].label,
        "source_ua": candidate["st"].ua,
        "source_url": _src_url,
        # lite 这类源要求 Emby 客户端身份头，否则 stream 直接 404（E227）
        "source_headers": {
            "X-Emby-Authorization": (
                'Emby Client="Hills", Device="Windows", DeviceId="hills-embytg", '
                'Version="1.5.1", Token="%s"' % (candidate["st"].token or "")
            ),
        },
        "status": "running",
        "ts": int(time.time()),
    }
    # 2026-12-07（19:40）：**外部执行方的 claim 必须自带来源，否则控制面把它当本机
    # 槽位判死。** 个人 PC 间歇上片时借用 slot5 这个名字（`-slot5-fill-xxx`），而
    # 本机 runner@5 也叫 slot5 → `is_local_claim()` 认成本机 → 控制面看不到它的
    # work 目录/进程（都在 PC 上）→ 30 分钟就被 claim_reap 当空壳回收。实测
    # 19:27:45 PC 领走《尘封十三载》E15（3.0GB），19:57 就会被砍，白烧 3GB。
    # 外部机器的 gha_next3 是由 run_one.sh 用 ssh 在控制面上执行的，sshd 会把
    # 对端 IP 放进 SSH_CLIENT；本机自跑没有这个变量。判据只认这个事实，不猜。
    _ssh_client = (os.environ.get("SSH_CLIENT") or "").split()
    if _ssh_client:
        job["ext_ip"] = _ssh_client[0]
        job["worker"] = os.environ.get("EMBYTG_WORKER") or ""
    reported_size = int(job.get("size") or 0)
    actual_size, valid_video = probe_source(job)
    if not valid_video:
        raise BadSource(candidate["st"].label, "source_preflight_not_video", key)
    if actual_size and actual_size != reported_size:
        job["source_reported_size"] = reported_size
        job["size"] = actual_size
        print("SOURCE_SIZE_CORRECTED reported=%d actual=%d source=%s" % (
            reported_size, actual_size, job.get("source_label") or "?"),
            file=sys.stderr, flush=True)
    if actual_size:
        _size_hint_write(job.get("source_label"), job.get("tmdb"), job.get("season"),
                         job.get("ep"), job.get("quality"), episode.get("Id") or "",
                         actual_size, job.get("source_url"), status="probed")
    # 2026-12-13（M80）：**闸门必须卡在实测体积上。**
    # 上面这段自己就在把声明体积换成实测体积 —— 换完不比一次，等于「声明小就放行」。
    # 慢号会挑「源站写着 300MB」而实际 5.78GB 的集：领片过了、下载超时、
    # 出口余量与磁盘预算全按 1.20GB 记的账，实际花掉 5.78GB。
    if cap_bytes:
        _cap_b = int(float(cap_bytes))
        job["cap_gb"] = round(_cap_b / 1e9, 3)
        _real = int(job.get("size") or 0)
        if _cap_b > 0 and _real > _cap_b:
            raise TooBig(job.get("source_label") or "",
                         "oversize_after_probe:actual=%.2fGB>cap=%.2fGB"
                         % (_real / 1e9, _cap_b / 1e9), key,
                         cap_gb=_cap_b / 1e9, actual_gb=_real / 1e9)
    if upgrade:
        job["upgrade"] = True
        job["old_rel"] = item.get("current_rel")
        job["old_quality"] = item.get("current_quality")
        # 2026-12-04：同档位（low_bitrate）替换需要旧体积做 1.3× 码率判据 ——
        # 下载器的「画质未提升」闸只看分辨率，同分辨率会被它一票否决。
        job["old_size"] = int(item.get("current_size") or 0)
        job["reason"] = item.get("reason") or ""
    return job



def make_keep_job(lane, item, season, ep, fname, store_ch, store_channels,
                  slot, run_id, keep_files=None, cap_bytes=None):
    """用**提问方** `_keep` 里已下好的整集文件造一个 job（代传，不需要源站）。

    2026-12-13 用户口径：「下载了不能说白下吧，不是能重复利用吗，或者让其他号代传」。

    慢号整集下完却传不上去时，run_one 会 KEEP_SAVE 把文件挪进 `_keep`。
    以前这些字节再也没有被用过（队列游标继续往后走）。这里直接用文件名造 job：
    size 取真实文件大小 → run_one 的 KEEP_HIT(`EXPECT_SIZE == HAVE_SIZE`）命中，
    硬链接回工作目录，**跳过源站下载**，只走上传。换哪个号来跑都行。

    2026-12-14（E612）：size 不再 `os.path.getsize(控制面 _keep)` 取 —— 字节在
    **提问方那台机器**上（node2 各 lane 自己的 `_keep`），控制面看不见。清单由
    run_one 用 `--keep-b64` 上报，这里只查清单；清单里没有这一份就返回 None。

    E619（2026-12-14 17:30）：**代传单也必须过本轮的实测体积闸（M80）。**
    现场：slot2 实测 0.04MB/s → 本轮单集上限 0.70GB，`make_keep_job` 却照旧从
    `_keep` 清单里造出 1.12GB 的单（cap_gb 还被写成 1.12 = 文件大小），
    1.12GB ÷ 0.04MB/s = 28000s > 21300s 预算 → 必然 ETA_TOO_SLOW；
    结果这条 lane 每小时只落地 16MB、六小时零登记，还把 1.12GB 出口额度烧成废字节。
    源站路径早就有 M80，代传路径是唯一漏网的后门 —— 慢号因此反复领到
    「自己的速度永远传不完」的活。cap_bytes 超了抛 TooBig（不记源/条目的罚），
    由调用方跳过这一集，让够快的号来代传。
    """
    root = A.MNT_ROOT
    lib = strip_lib(item["lib"])
    # 目录**必须用队列项里已有的那个**（形如「希尔达 (2018) {tmdb=82456}」）。
    # 自己拼会漏掉年份 → 传完变成一个新的剧目录，库里多出一部假剧。
    dirname = item.get("dir") or "%s {tmdb=%s}" % (item["series"], item["tmdb"])
    # 2026-12-14（E598）：库根 `TV/` 必须由**唯一判据**给出 —— 与 gha_finish 的
    # 「越过已领取剧集目录」守卫同源（`GS.ep_rel_prefix`）。手拼过一次就漏过 TV/，
    # 结果是每次收尾都判越界、字节传了 7 遍没一集登记。
    rel = GS.ep_rel_prefix(lib, dirname, season) + fname
    path = os.path.join(root, rel.replace("/", os.sep))
    files = keep_files if keep_files is not None else keep_files_for_call(slot)
    size = int(files.get(fname) or 0)
    if not size:
        try:
            size = os.path.getsize(os.path.join(_keep_dir(), fname))
        except OSError:
            return None
    m = re.search(r"-\s*(%s|576p|480p)\b" % '|'.join(Q_RANK), fname, re.I)
    quality = (m.group(1).lower() if m else "")
    if not quality or not size:
        return None
    # E619：代传单过 M80（本轮实测体积闸）。超了抛 TooBig，让调用方换号/等余量。
    if cap_bytes:
        _cap = int(float(cap_bytes or 0))
        if _cap > 0 and int(size) > _cap:
            raise TooBig("local_keep",
                         "keep_oversize:actual=%.2fGB>cap=%.2fGB"
                         % (int(size) / 1e9, _cap / 1e9),
                         "", cap_gb=_cap / 1e9, actual_gb=int(size) / 1e9)
    key = A.state_key_for(int(item["tmdb"]), int(season), int(ep), fname)
    return {
        "job_id": "%s-%s" % (time.strftime("%Y%m%d_%H%M%S"), os.urandom(3).hex()),
        "run_id": run_id, "lane": lane, "coexist": False, "queue_lane": lane,
        "series": item["series"], "tmdb": int(item["tmdb"]), "lib": lib,
        "dir": dirname, "season": int(season), "ep": int(ep), "key": key,
        "target_rel": rel, "folders": os.path.dirname(rel), "name": fname,
        "size": int(size), "runtime": 0, "quality": quality,
        "store_channel_id": store_ch, "store_channels": store_channels,
        "source_label": "local_keep", "source_ua": "", "source_url": "",
        "source_headers": {}, "tg_session_slot": slot,
        "cap_gb": (round(float(cap_bytes) / 1e9, 2) if cap_bytes
                   else round(int(size) / 1e9, 2)), "from_keep": True,
        # 2026-12-14（E598）：claim 必须自带 status/ts —— gha_finish.find_claim 只认
        # status=="running"，缺字段 → 收尾永远「找不到可恢复 claim」→ 这一集不记 done
        # → 每 5 分钟重领重传同一个 1.38GB（实测 8 次 11.09GB）。
        # 主修在 gha_state.write_claim 的 setdefault（唯一入口兜底）；这里显式声明，
        # 让 claim 文件自身可读，不依赖下游补字段。
        "status": "running", "ts": int(time.time()),
    }

def keep_allowed(slot):
    """「_keep 代传单」只发得给**字节确实在它机器上**的槽位。

    2026-12-14 现场：外部 worker 在 main 里 slot=0（用它自己的 session），
    却照样领到 from_keep 单；那份字节在控制面 `/opt/embytg-runner/_keep`，
    远端节点本地没有 → run_one 的 KEEP_HIT 不命中 → `没有可下载的 job` →
    download rc=1，同一单 20 秒一轮无限重领（node2 slot3「茶煲世家 S01E16」
    窗口内 8 次，期望 675005777 字节 / 本地 0）。

    2026-12-14（E612）：判据从「slot>0」改成「这个槽位的机器**上报了**可复用字节」
    —— 上报清单来自 run_one 本机 `_keep`（`--keep-b64`），因此远端 lane 自己的
    字节也能被发单（E587 ①），而没有字节的机器一条都拿不到。
    """
    try:
        if int(slot or 0) <= 0:
            return False
    except (TypeError, ValueError):
        return False
    return bool(keep_files_for_call(slot))


def fill_make_job_first_ok(item, season, ep, target, candidate, key, cands,
                           make, check, min_bytes, max_bytes, log=None,
                           record=None, max_tries=None, max_per_label=None):
    """fill 车道：候选预检失败时换下一个候选，**每个候选最多试一次**（E607）。

    2026-12-14 事故（slot2，07:54–08:11）：`try_fill` 的候选重试循环从
    `_cands_left` 里挑出下一个候选后**没有把它摘掉**，同一个坏候选被重试
    3350 次（next.err 3350 行同一源、job.json 0 字节、17 分钟 0 产出，
    最后被 `lane=fill 锁持有 1200s 超过上限` 杀掉）。每轮只走纯 Python 分支，
    连源站请求都不发 —— 所以从「请求量」和「冷却账」两头都看不出问题。

    规则（本函数是 fill 换候选的唯一实现，调用方只处理返回值）：
      ① 选中即摘除：失败过的候选绝不再次进入 make；
      ② 单源失败达 `FILL_CAND_PER_LABEL`（默认 2）次 → 余下同源候选本轮作废
         （与 new 车道 `_note_preflight_run_skip` 同口径）；
      ③ 总尝试封顶 `FILL_CAND_TRIES`（默认 6），封顶时打一行，不无声空转；
      ④ 记账失败只打一行、继续换候选 —— 吞异常等于让状态账静默失真。
    返回 job；None = 本轮这些候选都拿不到（调用方继续处理别的集）。
    """
    if log is None:
        def log(m):
            print(m, file=sys.stderr, flush=True)
    if record is None:
        def record(bs):
            if isinstance(bs, TooBig):
                return                       # M80：上限是本轮的，源/集都不记罚
            reason = str(getattr(bs, "reason", "") or "")
            label = str(getattr(bs, "label", "") or "")
            if not label:
                return
            if reason.startswith("source_preflight_not_video"):
                GS.record_preflight_failure(
                    label, ep_cool_key(item, season, ep) or getattr(bs, "key", "") or "",
                    reason)
            elif reason.startswith("source_busy"):
                return                       # E526：429 是我们自己的并发额度，不是源坏
            else:
                GS.record_source_failure(label, reason)
    try:
        _lim_tries = int(max_tries if max_tries is not None
                         else os.environ.get("FILL_CAND_TRIES", "6"))
    except (TypeError, ValueError):
        _lim_tries = 6
    try:
        _lim_per = int(max_per_label if max_per_label is not None
                       else os.environ.get("FILL_CAND_PER_LABEL", "2"))
    except (TypeError, ValueError):
        _lim_per = 2
    _lim_tries = max(1, _lim_tries)
    _lim_per = max(1, _lim_per)

    def _label_of(x):
        try:
            return str(x["st"].label or "")
        except Exception:                    # noqa: BLE001
            return ""

    left = [x for x in (cands or []) if x is not candidate]
    seen = {}
    rec_err = False
    c = candidate
    tries = 0
    while True:
        tries += 1
        if tries > _lim_tries:
            log("fill: 候选尝试达上限 %d 次，本轮放弃 %s S%dE%d（最后失败源 %s，E607）"
                % (_lim_tries, item.get("series"), int(season), int(ep),
                   _label_of(c) or "?"))
            return None
        try:
            return make("fill", item, season, ep, target, c, key)
        except (BadSource, TooBig) as _bs:
            lab = str(getattr(_bs, "label", "") or "") or _label_of(c)
            try:
                record(_bs)
            except Exception as _rec:        # noqa: BLE001
                if not rec_err:
                    rec_err = True
                    log("fill: 失败状态没记上（%s），本轮继续换候选但该源/集不会被冷却"
                        % str(_rec)[:120])
            seen[lab] = int(seen.get(lab, 0)) + 1
            if isinstance(_bs, TooBig):
                log("fill: %s 实测 %.2fGB > 本轮上限 %.2fGB，换下一个候选（M80）"
                    % (lab[:40], _bs.actual_gb, _bs.cap_gb))
            elif str(getattr(_bs, "reason", "") or "").startswith("source_busy"):
                log("fill: 源 %s 并发额度占满(429)，换下一个候选（E526）" % lab)
            else:
                log("fill: 源 %s 不是视频，换下一个候选（E132c，%s）"
                    % (lab, str(getattr(_bs, "reason", "") or "")[:40]))
            if seen[lab] >= _lim_per:
                _before = len(left)
                left = [x for x in left if _label_of(x) != lab]
                if len(left) != _before:
                    log("fill: 源 %s 本轮先失败 %d 次，余下 %d 个同源候选作废（E607）"
                        % (lab, seen[lab], _before - len(left)))
            nxt = None
            while left:
                _x = left.pop(0)             # 选中即摘除：失败过的不再进 make
                _ch, _w = fill_target(item, ep, [_x], min_bytes, max_bytes)
                if _ch:
                    nxt = _ch
                    break
            if not nxt:
                return None
            target, c = nxt
            key, why = check(item, int(season), ep, target, c["quality"]["label"])
            if why:
                return None


def try_fill(item, available_labels, leased, min_bytes, max_bytes, run_id,
             store_ch, store_channels, slot, max_eps_scan=2, leased_load=None,
             keep_slot=None):
    """`slot` = 用哪个 session（远端 lane 是 0，用它自带 session）；
    `keep_slot` = 这一单会在**哪台机器的槽位**上跑（判 `_keep` 字节只认它，
    远端 lane 的 slot 是 0 但它的机器有自己编号 —— E612）。"""
    # 2026-12-14 用户口径：「补集的时候补的是整个剧集、同季补、并且最新优先」。
    #   同季 : item 本身就是「一部剧的一季」，这一个 item 补完才轮到下一季 —— 不再
    #          用 30 分钟轮转把同一季的集打散到不同轮次（旧行为：缺 10 集时每轮随机
    #          取 2 集，一季要跨好几小时才补完，中间还插进别的剧）。
    #   最新 : 集号**降序**（正在播的剧，最新一集最要紧），季与剧的先后由队列排序决定
    #          （build_three_queues.load_fill：年份↓、季↓）。
    missing = sorted({int(x) for x in (item.get("missing") or [])}, reverse=True)
    # 2026-12-13（用户：「下载了不能说白下」）：本机 `_keep` 已有字节的集先试。
    # 这些集上次已整集下完、只是上传没成 —— 再领时走 KEEP_HIT，跳过源站下载，
    # 换一个号（代传）也能直接把这堆字节送上去。轮转只作用在「没有现成字节」那部分。
    # 2026-12-14：`_keep` 字节只在**本机**（控制面 `/opt/embytg-runner/_keep`）存在。
    # 外部 worker 在 main 里 slot=0（用它自己的 session），领到 from_keep 单时本地
    # 根本没有这份字节 → run_one 的 KEEP_HIT 不命中 → download rc=1 空转。
    # 现场：node2 slot3 05:20 前连领 8 次「茶煲世家 S01E16」（本机 0 字节，期望 675005777），
    # 每次 20 秒失败 → 同一单无限重领。只有本机槽（slot>=1）能领代传单。
    _ks = slot if keep_slot is None else keep_slot
    _keps = item_keep_eps(item, slot=_ks) if keep_allowed(_ks) else set()
    if _keps:
        _first = [e for e in missing if e in _keps]
        missing = _first + [e for e in missing if e not in _keps]
        print("fill: _keep 复用优先 %s S%s %s（本机已有字节）"
              % (str(item.get("series"))[:20], item.get("season"), sorted(_keps)[:6]),
              file=sys.stderr, flush=True)
        # **代传**：本机已有整集文件 → 直接造 job，不碰源站。谁跑到这一条谁就传，
        # 慢号下好的字节由快号送上去（run_one 的 KEEP_HIT 会硬链接回来跳过下载）。
        for _e in _first:
            _fn = keep_filename(item, _e, slot=_ks)
            if not _fn:
                continue
            try:
                _kj = make_keep_job("fill", item,
                                    int(item.get("season")), _e, _fn,
                                    store_ch, store_channels, slot, run_id,
                                    keep_files=keep_files_for_call(_ks),
                                    cap_bytes=max_bytes)
            except TooBig as _bs:
                remember_retry_size(item, round(_bs.actual_gb * 1e9))
                # E619：这一集的本机字节比本轮上限还大，本号按实测吞吐必然传不完。
                # 只跳过它，别把整条 item 放弃 —— 够快的号下一轮照样能代传。
                print("fill: _keep 代传跳过 %s S%sE%s（%.2fGB > 本轮上限 %.2fGB，E619）"
                      % (str(item.get("series"))[:20], item.get("season"), _e,
                         _bs.actual_gb, _bs.cap_gb), file=sys.stderr, flush=True)
                continue
            if not _kj:
                continue
            _abs = os.path.join(A.MNT_ROOT, _kj["target_rel"].replace("/", os.sep))
            if os.path.exists(_abs):
                continue          # 已经在库里了，别再传一遍
            print("fill: _keep 代传 %s S%sE%s（%s，%.2fGB，跳过源站下载）"
                  % (str(item.get("series"))[:20], item.get("season"), _e, _fn,
                     _kj["size"] / 1e9), file=sys.stderr, flush=True)
            return _kj
    if not available_labels:
        return None
    # 2026-11-15（E128）：**跳过已经确认「在库」的集。**
    # 原来只记 duplicate 不落冷却，队列里的陈旧 missing 每轮都会重扫一遍源站。
    _hot = new_done_hot_set()
    _season = int(item["season"])
    _before = len(missing)
    if not item.get('_forced_fill'):
        missing = [e for e in missing if not ep_cooled(_hot, item, _season, e)]
    if missing and len(missing) < _before:
        print("fill: 跳过 %d 集已确认在库（按集冷却中）"
              % (_before - len(missing)), file=sys.stderr, flush=True)
    # 2026-12-12（E516）：**按集失败记忆在 fill 上也要生效。**
    # 旧判据只读 `.gha_new_done.json`（fill_ep_present / fill_no_source 那类「不用再试」
    # 的冷却），而预检「不是视频」写的是 `.gha_ep_fail.json` —— 两张表、两种键、
    # 互不相认。实测该表 725 条 preflight 记录累计 7383 次白探（单集最高 899 次，
    # 冷却写着 30 天却每轮都被重撞，代价是源站请求 + lane 墙钟）。
    # 现在按 (tmdb, season, ep) 归一判一次，两种历史键格式都算冷却。
    try:
        _tmdb_i = int(item.get("tmdb"))
    except (TypeError, ValueError):
        _tmdb_i = 0
    if _tmdb_i:
        _blk = GS.episode_blocked_index().get((_tmdb_i, _season), {})
        if _blk and not item.get('_forced_fill'):
            _bskip = sorted(int(e) for e in missing if int(e) in _blk)
            if _bskip:
                missing = [int(e) for e in missing if int(e) not in _blk]
                print("fill: 按集退避跳过 %d 集 %s S%d %s（失败记忆冷却中，0 次重探）"
                      % (len(_bskip), item.get("series"), _season, _bskip[:8]),
                      file=sys.stderr, flush=True)
    # 2026-12-03（E3xx）：**差集判断，逐集探测只留给真未知的集。**
    # 与 pick_new_episode 的口径一致：state_key 里登记过的集不可能是「缺」，
    # 逐集 episode_anywhere() 只会确认一遍、记一条 duplicate、再把每集 4 次查询
    # 白付一次（今日 18 条 duplicate 全出在这条路径）。一条 range 查询换掉这些。
    _pres = season_present_eps(item.get("tmdb"), _season)
    if _pres:
        _skip = [int(e) for e in missing if int(e) in _pres]
        if _skip:
            missing = [int(e) for e in missing if int(e) not in _pres]
            _cooled = mark_new_done_many(
                [ep_cool_key(item, _season, e) for e in _skip],
                days=7, reason="fill_ep_present:state_key")
            print("fill: 差集跳过 %d 集已登记 %s S%d %s（冷却 %d，0 次逐集探测）"
                  % (len(_skip), item.get("series"), _season, _skip[:8], _cooled),
                  file=sys.stderr, flush=True)
    if not missing:
        return None
    _seen = {}          # 本条目内已探测过的集 → 有无命中（避免收尾段重复四路查询）
    for raw_ep in missing[:max(1, int(max_eps_scan))]:
        ep = int(raw_ep)
        hits, existing_rel = episode_anywhere(item, int(item["season"]), ep)
        _seen[ep] = bool(hits) and not probe_failed(hits)
        if probe_failed(hits):
            # 判断没做成（Emby 重启 / tg.db 短暂不可用）：既不算在库、也不落
            # 冷却 —— 这一轮到此为止，后面每一集都会以同样方式失败。
            print("fill: 判重探测失败，本轮跳过 %s S%dE%d（%s）" % (
                item.get("series"), _season, ep, ",".join(hits)[:60]),
                file=sys.stderr, flush=True)
            return None
        if hits:
            duplicate_log(item, ep, None, existing_rel, ",".join(hits),
                          season=int(item["season"]))
            _k = ep_cool_key(item, _season, ep)
            if _k:
                mark_new_done(_k, days=7, reason="fill_ep_present")
            continue
        tgt = target_existing(item, ep)
        if not tgt:
            continue
        allowed = GS.eligible_sources(available_labels, leased, load=leased_load)
        if not allowed:
            continue
        g = SG.Guard(verbose=False)
        _st_stats = {}
        try:
            with contextlib.redirect_stdout(sys.stderr):
                # 2026-12-09（用户「资源多看几个，别第一个满足就不看其他源」）：2 → 6。
                # max_hosts 数的是「拿到候选的源数」，2 等于只比两家；同档位里码率更高的
                # 那份根本轮不到。洗版已关闭，补集这一次就是定稿。
                cands = SP.resolve_candidates(
                    g, item["series"], int(item["season"]), ep,
                    exclude=HARD_EXCLUDE, max_hosts=_pick_max_hosts(), year=item.get("year", 0),
                    order_labels=allowed, stats=_st_stats,
                    skip_pairs=parked_pairs_cached(), tmdb=item.get("tmdb") or 0)
        finally:
            GS.charge_guard(g)
        if int(_st_stats.get("parked_skip") or 0) > 0:
            print("fill: 负缓存跳过 %d 个源 %s S%dE%d"
                  % (int(_st_stats.get("parked_skip") or 0),
                     item.get("series"), _season, ep),
                  file=sys.stderr, flush=True)
        chosen, why2 = fill_target(item, ep, cands, min_bytes, max_bytes)
        _is_policy_skip = False
        if not chosen:
            # 2026-11-17（E160）：**「源站没有这一集」也必须落按集冷却。**
            #
            # 事故形状：自审 7 天窗口 109 次尝试、其中 72 次失败原因是
            # 「无源可提供（源有剧但缺这一集）」，而 `.gha_ep_fail` /
            # `.gha_new_done` 里一条对应的记录都没有 —— why2 算出来了却直接
            # `continue`。于是队列游标每轮转回来都重搜一遍：今日 335 次源请求
            # 里 238 次落在重复 target（`乘风破浪的姐姐 第七季` 单日 23 次、
            # `法警小队` 9 次），既烧源站配额又占 lane。
            # 与 E128（命中「已在库」不落冷却）是同一类漏写，只是方向相反。
            #
            # 判据可信度：E132 之后 `max_hosts` 只限制「拿到几个**有命中**的
            # 源」，所以 cands 为空 = 所有可用源都搜过、都没有这一集。
            #
            # 不冷却 `no_target`：那是本地算不出目标路径，与源站无关。
            # too_big 是「本时段策略跳过」，不是「源站没有这一集」：
            # 落按集冷却会让 4GB+ 的集整天不再尝试，而它夜里本该允许。
            _is_policy_skip = "too_big" in str(why2 or "")
            # 2026-11-22：**「所有源这一轮都失败」不是「所有源都没有这一集」。**
            # 前者给整集落 6h 冷却 = 把源站故障记成缺片（今日 2263 条队列停泊里
            # 大部分就是这种形状：mirror 回 HTML、401，被当成缺片）。
            # 只有在「有源确实答过、并且答的是没有」时才落集级冷却。
            _all_err = (int(_st_stats.get("errors") or 0)
                        >= max(1, int(_st_stats.get("sources") or 0)))
            # A parked source was not queried this round. Treat an all-parked
            # set like temporary source unavailability; counting parked sources
            # in sources while excluding them from errors used to turn this
            # case into a false six-hour no-source cooldown.
            _src_total = int(_st_stats.get("sources") or 0)
            _parked = int(_st_stats.get("parked_skip") or 0)
            _errors = int(_st_stats.get("errors") or 0)
            _listed = int(_st_stats.get("listed") or 0)
            _empty = int(_st_stats.get("empty") or 0)
            _all_unavailable = (_src_total > 0 and _listed == 0 and _empty == 0
                                and _errors + _parked >= _src_total)
            if (str(why2 or "").startswith("no_valid_source")
                    and (_all_err or _all_unavailable)
                    and not _is_policy_skip):
                # 2026-12-13（E557）：原来这里「不落集级冷却」= 零退避，
                # 于是源站一抖，同一集被下一条 lane 立刻重撞（今日 aaa 25s 超时
                # 5+5+8 三轮爆发、1154 秒纯等待）。改成分钟级短退避：
                # 源缓过来最多晚 8 分钟补到，源没缓过来也不会再被连撞。
                _k3s = ep_cool_key(item, _season, ep)
                if _k3s:
                    try:
                        mark_new_done(_k3s, days=SOFT_FAIL_COOL_MIN / 1440.0,
                                      reason="fill_soft_fail:%s" % str(why2)[:50])
                    except Exception:                  # noqa: BLE001
                        pass
                print("fill: 全部源本轮失败/坏应答（非缺片），短退避 %.0f 分钟 %s S%dE%d（%d/%d）"
                      % (SOFT_FAIL_COOL_MIN, item.get("series"), _season, ep,
                         _errors, _src_total),
                      file=sys.stderr, flush=True)
                continue
            # 2026-11-28（E234）：**「列集成功但候选被过滤」≠「源说没有这一集」。**
            # resolve_candidates 现在回报 listed/empty：
            #   listed == empty  → 每个答过话的源都说没这一集（真缺片，冷 6h）
            #   listed >  empty  → 有源列过这一集，只是候选 size=0 被 E132b 过滤
            #                      （下一轮可能就正常，冷 6h 等于白等半天）
            _listed_n = int(_st_stats.get("listed") or 0)
            _empty_n = int(_st_stats.get("empty") or 0)
            _partial = _listed_n > _empty_n
            if (str(why2 or "").startswith("no_valid_source") and _partial
                    and not _is_policy_skip):
                _k3p = ep_cool_key(item, _season, ep)
                if _k3p:
                    try:
                        mark_new_done(_k3p, days=(30.0 / 1440.0),
                                      reason="fill_partial_listing:%s" % str(why2)[:50])
                    except Exception:                   # noqa: BLE001
                        pass
                print("fill: 源列过集但候选被过滤，按 30 分钟重试 %s S%dE%d（listed=%d empty=%d）"
                      % (item.get("series"), _season, ep, _listed_n, _empty_n),
                      file=sys.stderr, flush=True)
                continue
            if why2 and str(why2) != "no_target" and not _is_policy_skip:
                _k3 = ep_cool_key(item, _season, ep)
                if _k3:
                    # 2026-12-13（E557）：`sources_unavailable` = 源站本轮不可用，
                    # 与 `no_valid_source`（源答了「没有」）不是一回事：前者 8 分钟
                    # 就够源缓过来，6h 等于把整部剧冻半天。
                    _soft_un = soft_unavailable(why2)
                    _wait_better = str(why2).startswith("wait_better_std")
                    _days = (SOFT_FAIL_COOL_MIN / 1440.0) if _soft_un \
                        else (float(os.environ.get("FILL_WAIT_HOURS", "6")) / 24.0
                              if _wait_better else (FILL_NO_SOURCE_COOL_HOURS / 24.0))
                    _why_tag = "fill_soft_fail" if _soft_un else "fill_no_source"
                    try:
                        # 2026-12-13（用户：「fill 就按你的时间检测或者不冷却检测也行」）：
                        # **fill 走短阶梯，封顶 24 小时。**
                        # 与 upgrade 的 7/14/28/56/60 天不同，因为两者性质不一样：
                        #   · fill   = 这一集**根本没有**，观众看到的是缺失 → 正确性问题，
                        #              宁快勿慢，但完全不冷却会让 3044 集缺口每轮把 16 个源
                        #              各敲一遍，源被限流后所有车道一起遭殃；
                        #   · upgrade= 已经有得看，只是画质可以更好 → 优化问题，用长阶梯。
                        # 所以 fill 用 6h → 12h → 24h（封顶）的几何退避 + ±10% 抖动：
                        # 新集上线后最迟 24 小时内一定会再问一次，而查过多次的老缺口
                        # 不会再每小时骚扰源站。
                        mark_new_done(
                            _k3, days=_days,
                            reason="%s:%s" % (_why_tag, str(why2)[:60]),
                            ladder=(None if (_soft_un or _wait_better) else
                                    (FILL_NO_SOURCE_COOL_HOURS / 24.0,
                                     float(os.environ.get("FILL_NO_SOURCE_CAP_H", "24")) / 24.0)))
                        print("fill: %s冷却 %s S%dE%d（%s，%s）" % (
                            "源不可用短" if _soft_un else "无源",
                            item.get("series"), _season, ep, str(why2)[:40],
                            ("%.0f 分钟" % SOFT_FAIL_COOL_MIN) if _soft_un
                            else ("%.0fh" % FILL_NO_SOURCE_COOL_HOURS)),
                            file=sys.stderr, flush=True)
                    except Exception:                  # noqa: BLE001
                        pass
            continue
        if _is_policy_skip:
            print("fill: 体积超时段上限，本轮跳过 %s S%dE%d（%s）" % (
                item.get("series"), _season, ep, str(why2)[:40]),
                file=sys.stderr, flush=True)
            continue
        target, c = chosen
        key, why = check_existing(item, int(item["season"]), ep, target, c["quality"]["label"])
        if why:
            if str(why).startswith("check_fail"):
                # check_existing 自己抛了异常（tg.db/teldrive 不可用）：
                # 这不是「已入库」，不能落 fill_ep_present（7 天）冷却。
                print("fill: check_existing 探测失败，本轮跳过 %s S%dE%d（%s）" % (
                    item.get("series"), _season, ep, str(why)[:60]),
                    file=sys.stderr, flush=True)
                return None
            # check_existing() 的 why（state_key / resource_state / teldrive）说明
            # **这一集已经入库**，只是当前目标画质/路径对不上（例如库里已有 1080p，
            # 而源站这一集给的是别的画质 → 目标路径不同 → 判成"缺"）。
            # 原来这里直接 `continue`：不记日志、不落冷却，下一轮游标转回来又重查
            # 一遍源站 + dedupe。现在与 episode_anywhere() 命中同等对待：记一条
            # duplicate（带 why，便于归因），并计入本剧已收完的集数。
            duplicate_log(item, ep, key, target, why, season=int(item["season"]))
            _k2 = ep_cool_key(item, _season, ep)
            if _k2:
                mark_new_done(_k2, days=7, reason="fill_ep_present:%s" % why[:40])
            continue
        # 2026-11-15（E132c）：**探源失败要换下一个候选，不能整条 lane 直接抛。**
        # 实测 goemby.entertang.work 对「火线家族 S1E7」返回的不是视频
        # （probe total=0 magic=BAD），而 make_job() 抛 BadSource 会一路冒到
        # run_one.sh，这一轮就白跑；下一轮又选中同一个候选（同序），形成死循环。
        # 2026-12-14（E607）：换候选必须把失败的那个摘掉 —— 见
        # `fill_make_job_first_ok`（唯一实现，含单源/总数上限）。
        _job = fill_make_job_first_ok(
            item, item["season"], ep, target, c, key, cands,
            make=lambda lane, it, se, e2, tg, cd, ky: make_job(
                lane, it, se, e2, tg, cd, ky, store_ch, store_channels, slot,
                run_id, cap_bytes=max_bytes),
            check=check_existing, min_bytes=min_bytes, max_bytes=max_bytes)
        if _job:
            return _job
        break
    # 2026-11-15 根因修复（狂怒追缉 17 条 / 王冠 3 条 duplicate，「同一剧每轮反复」）：
    # fill 车道**整条 item 都没有产出 job** 时，以前直接 return None —— 不落任何冷却。
    # 于是队列游标每轮转回来又重走一遍：episode_anywhere() 命中 → duplicate_log，
    # 一天 40 轮就是 40 条同剧日志，而且每次都重查 state_key/resource_state/Emby。
    #
    # 判据：本轮声明的 missing 里，**已经全部在库（任意画质）** = 这条 item 是
    # 队列构建时的陈旧缺口（build 在 05:35，而 E4..E8 是 04:xx-05:31 陆续入库的）。
    # 这种条目在库里不会自己变「有货」，只有源站补集才会 —— 与 new 车道的
    # series_partial_done 同理，给 12h 短冷却。
    # 不算冷却是「确实还有真缺但本轮没扫到」（max_eps_scan=2 轮转）：
    # 那种情况下一轮会轮到别的集，不能冷却，否则真缺永远补不上。
    if item.get('_partial_season'):
        return None
    _missing = [int(x) for x in (item.get("missing") or [])]
    if _missing:
        # 2026-12-03（E3xx）：这一段以前对**队列声明的每一集**再调一次
        # episode_anywhere()（四路），而上一段刚用差集证明其中多数已在库 ——
        # 等于把「已经确认过的事」整季再确认一遍，是 fill 车道 duplicate/请求量
        # 的第二大来源。判据同上一段：state_key 里有的直接算「已在」。
        _pres2 = season_present_eps(item.get("tmdb"), int(item["season"]))
        _todo = ([e for e in _missing if e not in _pres2]
                 if _pres2 is not None else _missing)
        _still = []
        _probe_broken = False
        for _e in _todo:
            if _e in _seen:            # 上面循环本轮已经查过，别再付一次四路查询
                if not _seen[_e]:
                    _still.append(_e)
                continue
            _h, _ = episode_anywhere(item, int(item["season"]), _e)
            if probe_failed(_h):
                _probe_broken = True
                break
            if not _h:
                _still.append(_e)
        if _probe_broken:
            # 探测没做成 ≠ 全在库：绝不能落 fill_all_present，下一轮重来。
            return None
        if not _still:
            try:
                # 2026-11-15：键必须与队列过滤用的 item_cool_key() 一致，
                # 否则写了冷却也过滤不掉（原来写 fill:<tmdb>:S<n>，过滤读 None）。
                mark_new_done(item_cool_key(item) or "fill:%s:S%s" % (
                    item.get("tmdb"), item.get("season")),
                    days=0.5, reason="fill_all_present")
            except Exception:                              # noqa: BLE001
                pass
            return None
    return None


def upgrade_cool_key(item):
    """upgrade 车道的**按集**冷却键（2026-12-13）。

    实测：upgrade 队列 2000 条，一整天 `no_higher_quality` 反复重试 —— 老剧的
    低画质集在 16 个源里**根本没有更高版本**，但没有任何一处记「查过了、没有」，
    于是每轮都重问一遍全部源（10 条/次尝试 × 2000 条）。这是纯浪费请求，
    也让 upgrade 车道看起来"在干活"而实际零产出。

    键用 upgrade-ep:tmdb:S:E —— **不能用 fill 的季级键**，否则一集没更好的版本
    会把整季（含真缺集）一起停 7 天。
    """
    try:
        return "upgrade-ep:%d:S%d:E%d" % (int(item.get("tmdb")), int(item.get("season")),
                                          int(item.get("ep")))
    except (TypeError, ValueError):
        return ""


def try_upgrade(item, available_labels, leased, min_bytes, max_bytes, run_id,
                store_ch, store_channels, slot, lane="upgrade", leased_load=None):
    old_rel = str(item.get("current_rel") or "")
    old_abs = os.path.join(A.MNT_ROOT, old_rel.replace("/", os.sep))
    if not old_rel or not os.path.exists(old_abs):
        return None
    # 已确认「全源都没有更高版本」的集，冷却期内 0 次源查询直接跳过。
    _ck = upgrade_cool_key(item)
    if _ck and _ck in new_done_hot_set():
        return None
    season, ep, why = effective_position(item, old_rel)
    if why:
        print("upgrade: effective-position check failed: %s" % why,
              file=sys.stderr)
        return None
    item = {**item, "season": season, "ep": ep}
    # 2026-11-23：**刚入库的集先别洗。** 今天 19/19 次升级都是 3 天内刚入库的，
    # 等于「先落 1080p、当晚再重下 4K」。等 UPGRADE_MIN_AGE_H（默认 48h）再洗，
    # 一是避免无效下载，二是那时 4K 批次通常已齐，一次能洗多集。
    _hold = float(os.environ.get("UPGRADE_MIN_AGE_H", "48") or 0)
    if _hold > 0 and item.get("current_rel"):
        _ts = GS.landed_at_of(item.get("current_rel"))
        if _ts and (time.time() - _ts) < _hold * 3600:
            print("upgrade hold: %s E%s 落地不足 %dh，先不洗"
                  % (str(item.get("series"))[:20], item.get("ep"), int(_hold)),
                  file=sys.stderr)
            return None
    allowed = GS.eligible_sources(available_labels, leased, load=leased_load)
    if not allowed:
        return None
    g = SG.Guard(verbose=False)
    # E234：upgrade 侧同样接 stats，才能分清「源说没有」与「这次没取到」。
    # 以前这里 0 产出的请求在报表里只有一句 no_target，无法归因。
    _st_stats = {}
    try:
        with contextlib.redirect_stdout(sys.stderr):
            cands = SP.resolve_candidates(
                g, item["series"], int(item["season"]), int(item["ep"]),
                exclude=HARD_EXCLUDE, max_hosts=_pick_max_hosts(), year=item.get("year", 0),
                order_labels=allowed, stats=_st_stats,
                skip_pairs=parked_pairs_cached(), tmdb=item.get("tmdb") or 0)
    finally:
        GS.charge_guard(g)
        chosen, why = upgrade_target(item, cands, min_bytes, max_bytes)
    if not chosen:
        # 2026-12-13：**没有更高版本 → 记下来，别每轮重问全源。**
        # 老剧低画质集在 16 个源里常常确实没有更高版本，旧逻辑每轮都重探一次，
        # 2000 条队列等于空转。记 7 天按集冷却（UPGRADE_NOJOB_DAYS），
        # 只挡 upgrade 这一条路径，fill 的季级冷却不受影响。
        if str(why).startswith("no_higher_quality"):
            _ck = upgrade_cool_key(item)
            if _ck:
                _base = float(os.environ.get("UPGRADE_NOJOB_DAYS", "7") or 7)
                _cap = float(os.environ.get("UPGRADE_NOJOB_CAP_DAYS", "60") or 60)
                mark_new_done(_ck, days=_base, reason="no_higher_quality",
                              ladder=(_base, _cap))
        elif str(why).startswith("capped_by_budget"):
            # E574：尺寸闸拒收是**本 lane 太慢**，不是源站的事实。不写冷却、不写死
            # 这一集 —— 换一台快号下一轮就能干（08:38–15:14 的 341 条就是这么被
            # 误钉死的）。这里只留一行日志，供产能官看出「这条 lane 不够快」。
            print("upgrade: 尺寸闸拒收 %s E%s（%s）—— 不记冷却，留给快号"
                  % (str(item.get("series"))[:20], item.get("ep"), str(why)[:60]),
                  file=sys.stderr, flush=True)
            return None
        print("upgrade: 无候选 %s E%s（%s）listed=%s empty=%s errors=%s/%s"
              % (str(item.get("series"))[:20], item.get("ep"), str(why)[:30],
                 _st_stats.get("listed"), _st_stats.get("empty"),
                 _st_stats.get("errors"), _st_stats.get("sources")),
              file=sys.stderr, flush=True)
        return None
    target, c = chosen
    pre_dup = os.path.abspath(target) == os.path.abspath(old_abs)
    if os.path.exists(target) and not pre_dup:
        return None
    if pre_dup:
        key = A.state_key_for(item["tmdb"], int(item["season"]), int(item["ep"]),
                              os.path.basename(target))
    else:
        key, why2 = upgrade_duplicate(
            item, target, c["quality"]["label"], old_rel)
        if why2:
            return None
    job = make_job(lane, item, item["season"], item["ep"], target, c, key,
                   store_ch, store_channels, slot, run_id, upgrade=True,
                   cap_bytes=max_bytes)
    if pre_dup:
        job["pre_dup"] = True
    return job


_NEW_LOCK = os.path.join(HERE, ".gha_new_series_lock.json")


def _set_series_lock(tmdb, job):
    """一部剧一部来（2026-12-13 用户口径）：记下正在补的那部剧。

    以前 new 车道是「哪个条目轮到就领哪集」，同一轮的六条 lane 常常各领一部剧的
    一集，等于同时开六部剧、每部都只补一集 —— 用户要的是**一部剧补完再换下一部**。
    这里只写一个锁文件，领片成功时更新。
    """
    try:
        with open(_NEW_LOCK, "w", encoding="utf-8") as fh:
            json.dump({"tmdb": int(tmdb), "series": str(job.get("series") or ""),
                       "ep": job.get("ep"), "ts": int(time.time())},
                      fh, ensure_ascii=False)
        os.chmod(_NEW_LOCK, 0o600)
    except (TypeError, ValueError, OSError):
        pass


def _apply_series_lock(items):
    """new 车道只从「正在补的那部剧」里领活；那部剧补完才换下一部。"""
    try:
        with open(_NEW_LOCK, encoding="utf-8") as fh:
            d = json.load(fh)
        t = int(d.get("tmdb") or 0)
    except (OSError, ValueError, TypeError):
        return items
    if not t:
        return items
    same = [x for x in items if int(x.get("tmdb") or 0) == t]
    if same:
        print("new: 按剧推进，锁定 %s（队内 %d 条）" % (d.get("series"), len(same)),
              file=sys.stderr, flush=True)
        return same
    try:
        os.remove(_NEW_LOCK)
    except OSError:
        pass
    return items


def _keep_dir():
    return os.environ.get("KEEP_DIR") or "/opt/embytg-runner/_keep"


# 2026-12-14（E612，E587 ①）：`_keep` 索引必须来自**要跑这一单的那台机器**。
#
# 旧实现只 listdir 控制面的 `/opt/embytg-runner/_keep`，于是 node2 各 lane 自己的
# `_keep` 里已下完的整集字节永远进不了队列：既不会被领，也就不会 KEEP_HIT。
# 实测 12-14 12:1x：node2 slot5 `午夜规则 S01E07 - 1080p.mkv`（1.06GB，12-13 21:48）、
# slot6 `只有神知道的世界 S01E08 - 2160p.mkv`（2.02GB，12-12 17:16），这两集在库里
# 都缺、队列里也都有对应的剧 —— 下一轮补集会从源站重下一遍，3.08GB 白下。
#
# 为什么按「提问方上报」而不是按槽位猜节点：slot 号是**锁槽**不是机器编号
# （NODES.md §2），PC 与 node2 都用 slot5；拿 slot→node 猜会把 A 机器的字节
# 发给 B 机器，正是 E587 记录的那种 rc=1 空转。
#
# 因此 `gha_next3 --keep-b64 <b64>` 由 run_one 用**本机** `_keep` 清单带入；
# 没带（老调用方/手工调试）才退回控制面本地目录的老行为。
_ASKER_KEEP = None          # None = 没有上报；{} = 上报了但本机没有字节
# 调用方是不是**本机**（false = 远端 lane / PC）。远端没上报时**不许**回落到
# 控制面目录：那正是 E587 的形状（把 A 机器的字节发给 B 机器 → KEEP_HIT 不命中）。
_ASKER_IS_LOCAL = True
_LOCAL_KEEP_IDX = {"ts": 0.0, "files": {}}
LOCAL_KEEP_TTL = float(os.environ.get("EMBYTG_KEEP_IDX_TTL") or 60)


def set_asker_local(flag):
    global _ASKER_IS_LOCAL
    _ASKER_IS_LOCAL = bool(flag)


def parse_keep_listing(txt):
    """Parse one staged-file row into ``{filename: bytes}``.

    New runners send ``filename<TAB>bytes``.  Older helpers documented the
    reverse order, so accept both forms during rollout; otherwise a perfectly
    valid PC/node2 inventory is silently treated as an empty keep set.
    """
    files = {}
    for line in str(txt or "").splitlines():
        if "\t" not in line:
            continue
        left, right = line.split("\t", 1)
        left, right = left.strip(), right.strip()
        try:
            n = int(right)
            name = left
        except (TypeError, ValueError):
            try:
                n = int(left)
                name = right
            except (TypeError, ValueError):
                continue
        if name and n > 0:
            files[name] = max(n, files.get(name, 0))
    return files


def set_asker_keep_b64(b64):
    """run_one 上报的本机 `_keep` 清单（base64 过 ssh 命令行，避免空格/汉字转义）。"""
    global _ASKER_KEEP
    import base64 as _b64
    try:
        raw = _b64.b64decode(str(b64 or ""), validate=False).decode("utf-8", "replace")
    except Exception:                                        # noqa: BLE001
        raw = ""
    _ASKER_KEEP = parse_keep_listing(raw)
    return _ASKER_KEEP


def keep_files_for_call(slot=None):
    """这一轮可以复用的 `_keep` 字节 {文件名: 字节}。

    ① 提问方上报过 → 只认上报（那才是**要跑这单的机器**上的字节）；
    ② 没上报且调用方是本机 → 退回控制面本地目录（老行为，slot1/2 与手工调用走这条）；
    ③ 没上报且调用方是远端 → **空**（不许拿控制面的字节冒充远端机器的字节）。
    """
    if _ASKER_KEEP is not None:
        return _ASKER_KEEP
    if not _ASKER_IS_LOCAL:
        return {}
    now = time.time()
    if _LOCAL_KEEP_IDX["files"] and now - _LOCAL_KEEP_IDX["ts"] < LOCAL_KEEP_TTL:
        return _LOCAL_KEEP_IDX["files"]
    files = {}
    try:
        for n in os.listdir(_keep_dir()):
            p = os.path.join(_keep_dir(), n)
            try:
                sz = os.path.getsize(p)
            except OSError:
                continue
            if sz > 0 and os.path.isfile(p):
                files[n] = sz
    except OSError:
        files = {}
    _LOCAL_KEEP_IDX["files"] = files
    _LOCAL_KEEP_IDX["ts"] = now
    return files


_KEEP_IDX = {"ts": 0.0, "eps": set(), "files": {}, "src": None}


def keep_resident_eps(ttl=60.0, slot=None):
    """本机 `_keep` 里已经下好、但还没上去的集（按 (剧名小写, 季, 集) 索引）。

    2026-12-13 用户口径：「下载了不能说白下吧，不是能重复利用吗，或者让其他号代传」。

    现状：慢号 slot2 每次整集下完 → 上传超时 → `KEEP_SAVE` 把文件挪进 `_keep`，
    一共攒了 4.0GB（魔法★探险家 E12 / 希尔达 E12、E06 / 紧急呼救 E07）。
    但这些集**再也没有被领过** —— 队列游标继续往后走，`KEEP_HIT` 只在
    「同一个集名再次被领」时才命中，所以攒下来的字节等于报废。

    修法：把 _keep 里的集做成索引，领片时优先领它们 → 换一个号（代传）或同一号
    下一轮直接 `KEEP_HIT`（跳来源站下载，只走上传）。

    2026-12-14（E612）：索引来源 = `keep_files_for_call()`（提问方上报的本机清单），
    不再固定读控制面目录 —— 否则 node2 的字节永远进不来（E587 ①）。
    """
    files_map = keep_files_for_call(slot)
    now = time.time()
    cache_ok = (_KEEP_IDX["eps"] and now - _KEEP_IDX["ts"] < ttl
                and _KEEP_IDX.get("src") is files_map)
    if cache_ok:
        return _KEEP_IDX["eps"]
    eps = set()
    files = {}
    for n in files_map:
        m = re.match(r"^(.+?)\s+S(\d{1,2})E(\d{1,4})\b", n)
        if m:
            _k = (m.group(1).strip().lower(), int(m.group(2)), int(m.group(3)))
            eps.add(_k)
            files[_k] = n
    _KEEP_IDX["eps"] = eps
    _KEEP_IDX["files"] = files
    _KEEP_IDX["src"] = files_map
    _KEEP_IDX["ts"] = now
    return eps


def keep_filename(item, ep, slot=None):
    """(剧, 季, 集) → 提问方 `_keep` 里的文件名（没有就返回空）。"""
    keep_resident_eps(slot=slot)
    try:
        k = (str(item.get("series") or "").strip().lower(),
             int(item.get("season")), int(ep))
    except (TypeError, ValueError):
        return ""
    return _KEEP_IDX.get("files", {}).get(k) or ""


def item_keep_eps(item, keep=None, slot=None):
    """这条队列项里，哪些集在本机 `_keep` 有现成字节。"""
    keep = keep_resident_eps(slot=slot) if keep is None else keep
    if not keep:
        return set()
    try:
        name = str(item.get("series") or "").strip().lower()
        s = int(item.get("season"))
    except (TypeError, ValueError):
        return set()
    out = set()
    for e in (item.get("missing") or []):
        try:
            if (name, s, int(e)) in keep:
                out.add(int(e))
        except (TypeError, ValueError):
            continue
    return out


def item_all_eps_cooled(item, hot):
    """fill 条目：**所有**缺失集都在按集冷却里 → 本轮直接跳过（0 次源查询）。

    2026-12-13 根因（用户：「不能一直空转」）：冷却写的是**按集**键
    `fill-ep:tmdb:S:E`，而主循环的过滤 `item_parked()` 只看**季级**键
    `fill:tmdb:S` —— 两者永远匹配不上，于是同一批「确认无源」的死条目
    每轮都被重新走一遍，`--max-attempts 8/12` 很快被吃光，
    六条 lane 同时 `no_job`（实测近 30 分钟只出 1 单，而队列里还有 2478 集
    从未探测过）。

    修法：条目级跳过，条件是「这条的每一集都在冷却」。只要还有一集没探测过
    就必须照常尝试 —— 这里宁可多问一次，也不能把没试过的集一起跳过。
    """
    eps = item.get("missing")
    if not isinstance(eps, list) or not eps:
        return False
    try:
        tmdb, s = int(item.get("tmdb")), int(item.get("season"))
    except (TypeError, ValueError):
        return False
    if not tmdb:
        return False
    for e in eps:
        try:
            k = "fill-ep:%d:S%d:E%d" % (tmdb, s, int(e))
        except (TypeError, ValueError):
            return False
        if k not in hot:
            return False
    return True


def authoritative_work_episode_exists(tmdb, season, ep):
    """Return True/False when the local complete work structure is known.

    None means no authoritative work_episode rows are available yet, so the
    normal source-discovery path must remain unchanged for preloaded works that
    have not been synchronized.
    """
    try:
        tid, se, number = int(tmdb or 0), int(season), int(ep)
    except (TypeError, ValueError):
        return None
    if not tid or se < 0 or number <= 0:
        return None
    try:
        con = _tgdb_ro()
        row = con.execute(
            "select count(*) n, sum(season_number=? and episode_number=?) hit "
            "from work_episode e join work_catalog w on w.work_id=e.work_id "
            "where w.tmdb_id=? and w.kind='tv'", (se, number, tid)).fetchone()
        total = int(row[0] or 0)
        hit = int(row[1] or 0)
        return (hit > 0) if total > 0 else None
    except Exception:
        return None


def _hint_source_has_persistent_failure(label, now=None):
    """Return true only for active source-level failure evidence.

    A queue hint normally stays authoritative because the source directory is
    where the series identity was discovered.  Fallback search is allowed when
    the named source is currently in a source-level circuit breaker or has an
    explicit repeated-download cooldown.  A single item failure never enables
    this path.
    """
    if not label:
        return False
    now = time.time() if now is None else float(now)
    try:
        rec = (SG._health_load() or {}).get(str(label)) or {}
        cool_until = float(rec.get("cool_until") or 0)
        last_status = int(rec.get("last_status") or 0)
        if cool_until > now and (last_status == 0 or last_status in (401, 403, 429) or last_status >= 500):
            return True
    except (AttributeError, TypeError, ValueError):
        pass
    try:
        budget_path = os.path.join(HERE, ".gha_src_budget.json")
        with open(budget_path, encoding="utf-8") as fh:
            rec = ((json.load(fh) or {}).get("sources") or {}).get(str(label)) or {}
        if rec.get("disabled"):
            return True
        if (float(rec.get("cooldown_until") or 0) > now
                or float(rec.get("download_cooldown_until") or 0) > now):
            return True
    except (OSError, TypeError, ValueError, json.JSONDecodeError):
        pass
    return False


def try_new(item, available_labels, leased, min_bytes, max_bytes, run_id,
            store_ch, store_channels, slot, lane="new", leased_load=None, active=None, allowed=None):
    _persistent_hint = (
        lane in ("new", "new2", "new3", "new4", "new5")
        and bool(str(item.get("source_label") or ""))
        and _hint_source_has_persistent_failure(str(item.get("source_label") or ""))
    )
    if item_parked(item) and not _persistent_hint:
        return None, "cooldown"
    # 该剧已有 claim 在跑（任意集）→ 整部跳过，别逐集重扫。
    # 见 series_has_active_claim() 的说明：亚托莉 E9 下载中时，E1..E8 每轮被
    # 重复确认 8 次，一天能烧掉一个源的配额。
    if series_has_active_claim(item.get("tmdb"), active):
        return None, "series_active"
    # A series-level new candidate that already has any authoritative episode
    # belongs to fill.  Stop it before source discovery so a stale new queue
    # cannot upload an old show again.  Episode priorities and fill-shaped
    # rows are exempt and continue through their existing paths.
    if lane in ("new", "new2", "new3", "new4", "new5"):
        _already, _existing_why = new_series_existing(item)
        if _already:
            print("new: existing series skipped (%s) %s" %
                  (_existing_why, str(item.get("series") or "")[:60]),
                  file=sys.stderr, flush=True)
            return None, "existing_series"
        # A stale source catalog can reuse a movie TMDB id for a Series row.
        # Do not guess a replacement title or ask sources with the wrong TV
        # anchor.  Wait for the next queue rebuild to provide a verified TV ID.
        if new_tmdb_movie_only(item):
            print("new: movie-only tmdb conflict %s tmdb=%s" %
                  (str(item.get("series") or "")[:60], item.get("tmdb")),
                  file=sys.stderr, flush=True)
            try:
                _cool_h = float(os.environ.get("TMDB_KIND_CONFLICT_COOLDOWN_H", "24"))
            except Exception:
                _cool_h = 24.0
            mark_new_done(item["video_id"], days=max(1.0, _cool_h / 24.0),
                          reason="tmdb_kind_conflict")
            return None, "tmdb_kind_conflict"
    # 队列里已经没有任何缺口（missing 为空）却在跑 new 车道：直接长冷却，
    # 不要为了「凑一条」去源站把整部剧已入库的集重扫一遍。
    # 必须排在源站预算闸门之前：源配额打满时也要能把这类残项关掉。
    missing_field = item.get("missing")
    if isinstance(missing_field, list) and not missing_field:
        mark_new_done(item["video_id"], days=7, reason="no_missing")
        return None, "no_missing"
    # 2026-11-14：允许外部传入 allowed，让主循环一轮只算一次（见循环前的排序）。
    # 否则每个条目都调一次 eligible_sources，既推进 rr 游标 30 次，也无法据此排序。
    if allowed is None:
        allowed = GS.eligible_sources(available_labels, leased, load=leased_load)
    if not allowed:
        return None, "source_budget"
    # 2026-11-14：队列条目点名了 source_label（目录只保证**那个源**有这部剧）。
    # 若那个源当前不在可用名单（配额/租约/轮转），原来会退化成
    # "去另外 2 个源按剧名搜" —— 搜不到就判 no_source_probe 冷藏 3 天，
    # 白烧 2-3 次搜索。实测 no_job 一次试 30 条，这类空转占了搜索量的大头。
    # 现在：点名源不可用 → 零成本跳过，不冷藏，下一轮它回来了自然就做。
    _hint_label = item.get("source_label")
    _pc_hint_fallback = (os.environ.get("EMBYTG_WORKER") == "pc-bot")
    if _hint_label and _hint_label not in set(allowed):
        # PC has an independent egress. A queue hint can be stale or tied to
        # a source cooling on another egress; let PC search the currently
        # allowed sources instead of discarding the whole series.
        # Oracle may use the same fallback only when the hint source has an
        # active source-level breaker or repeated-download cooldown. A single
        # item failure does not authorize a broad search.
        if _pc_hint_fallback or _hint_source_has_persistent_failure(_hint_label):
            _hint_label = None
        else:
            return None, "hint_source_busy"
    # 2026-11-30（E239）：这个源对这部剧已明确"没有集"（E233 停泊过）。
    # E233 的停泊键是 video_id（= crc32(源|series_id)），同一部剧换个源就是
    # 另一个 id，于是会绕开冷却再搜一次。这里按 (tmdb, 源) 再挡一层，零请求。
    if _hint_label and item.get("tmdb"):
        try:
            if (str(item.get("tmdb")), str(_hint_label)) in parked_pairs_cached():
                return None, "hint_parked_source"
        except Exception:                                   # noqa: BLE001
            pass
    g = SG.Guard(verbose=False)
    try:
        with contextlib.redirect_stdout(sys.stderr):
            # 2026-11-14：把队列带的「哪个源+哪个 series_id」传进去。
            # 队列是从源站目录建的，因此这两个字段是确定的；
            # 原来只用他们分片，解析时重新按剧名搜 —— 搜不到就
            # no_source_probe 冷藏 3 天（今日 255 部）。
            # 2026-11-23：3 → 5。新片只比 3 个源，就出现「落到 1080p，
            # 当晚又被 upgrade 成 2160p」（今天 19/19 次升级都是 3 天内新入库的）。
            # 多比两个源的代价是每集多几次搜索，省下的是一整集 3-5GB 的重下。
            _sstat = {}
            # 2026-12-09（用户「资源多看几个，别第一个满足就不看其他源」）：5 → 8。
            # 洗版车道已关闭（入库一次到位），选源就是最后一次机会；
            # 多问 3 个源的成本是几次 Episodes 请求，省下的是一整集 3-5GB 的重下。
            sources = SP.resolve_series_all(
                g, item["series"], exclude=HARD_EXCLUDE, max_hosts=_pick_max_hosts(),
                year=item.get("year", 0), order_labels=allowed,
                hint=((_hint_label, item.get("source_series_id"))
                      if _hint_label else (None, None)),
                stats=_sstat, tmdb=item.get("tmdb") or 0)
    finally:
        GS.charge_guard(g)
    if not sources:
        # 2026-11-14：**区分"源站没有"和"这次没取到"。**
        # 队列条目带着确定的 source_label + source_series_id，
        # 这种情况下取不到集，多半是**临时失败**（目录过期、404、超时、
        # /Shows/{id}/Episodes 报错）。而原来一律按 no_source_probe 冷藏 2-4 天。
        # 实测 new3 一轮 30 次尝试里 15 次 no_source，全是这类。
        # 现在：有点名 ID 的 → 30 分钟后重试；真的按剧名搜不到 → 才冷藏几天。
        hinted = bool(item.get("source_label") and item.get("source_series_id"))
        if hinted:
            _lab = str(item.get("source_label"))
            # 2026-12-07（E401）：点名源的目录不可信时，source_pull 已经把「只问它」
            # 降级成按剧名走多源。这里仍一无所获 = 别的源也不认识这部剧，按天级
            # 重试即可；绝不能退回 29 分钟（每条会把 5 个源各搜一遍，几千条就是
            # 新一轮配额灾难 —— E228 的 lite 1050 条空转就是这个形状）。
            if _sstat.get("hint_untrusted"):
                mark_new_done(item["video_id"], days=random.uniform(1.0, 2.0),
                              reason="hint_source_unreliable")
                return None, "hint_source_unreliable"
            # 2026-11-28（E228）：**「取不到」有三种，只有一种该 29 分钟后重试。**
            # ① 这个源已被判定列不出集（cap-dead）→ 29 分钟重试一万次也一样；
            # ② 源级熔断（429 冷却）→ 不是这条链路的错，别写成失败记忆；
            # ③ 真正的单次取数失败 → 29 分钟重试。
            # 事故：lite 被判 cap-dead 后，队列里 1050 条（35%）每 29 分钟空转一轮，
            # 一上午写了 3196 条 hint_fetch_failed（其中 0 次源请求），
            # 统计上把「源摘除」伪装成「源取不到」，掩盖了真正的根因。
            try:
                _dead = bool(SP._cap_dead(_lab, time.time()))
            except Exception:                                  # noqa: BLE001
                _dead = False
            if _dead:
                mark_new_done(item["video_id"], days=random.uniform(2.0, 4.0),
                              reason="hint_source_dead")
                return None, "hint_source_dead"
            # 2026-11-29（E233）：**「源说没有」和「这次没取到」必须分开。**
            # `resolve_series_all` 成功列集（200，解析出 0 集）说明这个 series_id
            # 在源站目录里就是个没有集的条目（电影被标成 Series / 未上映）。
            # 这种条目以前也写 hint_fetch_failed → 29 分钟一轮，永远拿不到片：
            # 实测队列 1017 条这样空转，占 new 队列 1/3，8 点那一小时写了 844 条。
            # 处理：第一次 6 小时后再确认，仍是 0 集就按周停泊（目录里新集是周级事件）。
            if int(_sstat.get("empty") or 0) > 0:
                mark_new_done(item["video_id"], days=0.25, reason="hint_no_episodes",
                              escalate_days=7, tmdb=item.get("tmdb"),
                              source=item.get("source_label"))
                return None, "hint_no_episodes"
            try:
                _h = (SG._health_load() or {}).get(_lab) or {}
                _cooling = float(_h.get("cool_until") or 0) > time.time()
            except Exception:                                  # noqa: BLE001
                _cooling = False
            if _cooling:
                mark_new_done(item["video_id"], days=0.02, reason="hint_source_busy")
                return None, "hint_source_busy"
            mark_new_done(item["video_id"], days=0.02, reason="hint_fetch_failed")
            return None, "hint_fetch_failed"
        # 2026-11-14：12 小时 → 3 天。
        # 队列里有 288 部剧在任何源上都搜不到（no_source_probe）。按 12 小时冷却，
        # 它们每天全部回来一次，每部都要把 9 个源搜一遍 —— 288 × 9 = 2592 次，
        # 几乎等于全天配额（2700）。而"源站新增一整部老剧"是极低频事件，
        # 每天重试只是在烧配额。3 天一次既能及时捡到新增，又把这项开销降到 1/6。
        # 打散到期时间：同一天失败的一批剧如果都写 +3 天，三天后会**同时**回来，
        # 一次 288 部 × 9 源 = 2592 次请求，把自己造的尖峰打满当天配额。
        # 展开成 2~4 天随机，长期看是均匀回扫，不会形成周期性尖峰。
        mark_new_done(item["video_id"], days=random.uniform(2.0, 4.0),
                      reason="no_source_probe")
        return None, "no_source"
    item2, chosen, why = pick_new_episode(item, sources, min_bytes, max_bytes)
    if chosen:
        # A normal new candidate must point at a real TMDB TV record before
        # make_job runs its source preflight.  The source listing and queue hint
        # can carry a movie id in the TV namespace.  Only an explicit 404 is a
        # hard conflict.  None means TMDB is unavailable and keeps the existing
        # fail-open behavior.  Episode priorities are handled by their explicit
        # season/episode path and keep the prior behavior.
        _new_series_shape = (
            lane in ("new", "new2", "new3", "new4", "new5")
            and not item.get("priority_target")
            and item.get("season") in (None, "", 0)
            and item.get("ep") in (None, "", 0)
        )
        if _new_series_shape:
            _tv_kind = tmdb_id_valid(item2.get("tmdb"), "tv")
            if _tv_kind is False:
                print("new: TMDB id is movie-only or missing TV record %s tmdb=%s" %
                      (str(item2.get("series") or "")[:60], item2.get("tmdb")),
                      file=sys.stderr, flush=True)
                return item2, None, "tmdb_kind_conflict"
        # Once the local work catalogue has an authoritative episode structure,
        # never create a task for a season/episode that TODB does not contain.
        # This prevents specials such as Inuyasha S00E02/S00E03 from being
        # invented by a source-side listing.  Unsynchronized works return None
        # and retain the existing discovery behavior.
        _known = authoritative_work_episode_exists(
            item2.get('tmdb'), chosen.get('season'), chosen.get('ep'))
        if _known is False:
            print('new: authoritative episode missing %s S%sE%s; reject source listing' %
                  (item2.get('series'), chosen.get('season'), chosen.get('ep')),
                  file=sys.stderr, flush=True)
            return item2, None, 'authoritative_episode_missing'
    if not chosen:
        if why == "authoritative_episode_missing":
            # Source-side episode listings can contain fabricated specials.
            # The local work_episode table is authoritative once synchronized;
            # keep the bad listing out for 24h without freezing the whole series.
            mark_new_done(item["video_id"], days=1, reason="authoritative_episode_missing")
        elif why == "series_complete":
            mark_new_done(item["video_id"], days=7, reason="series_complete")
        elif why == "series_partial_done":
            # 源站只列了部分集、其余全是已入库的重复：给短冷却等源站补集，
            # 否则它会每 5 分钟把同样 N 条 duplicate 重写一遍。
            mark_new_done(item["video_id"], days=0.5, reason="series_partial_done")
        elif why == "no_candidate":
            # 2026-11-23：**no_candidate 从来没落过冷却**，游标每轮转回来就重扫一次源站。
            # 实测 200 个 work 目录里，同一部剧 4 天出现 88-92 次（死期将至 / 蘑菇狗 /
            # 地面师 …，≈22 次/天/剧）。这些不是"暂时没扫到"，是"源站列了集但全被
            # dedupe/尺寸/画质挡掉"，下一轮不会有不同结果。
            # 冷却取 3 小时（可环境变量覆盖）：够长能省掉重复探测，够短不耽误日更剧。
            try:
                _h = float(os.environ.get("NO_CANDIDATE_COOLDOWN_H", "3"))
            except Exception:                              # noqa: BLE001
                _h = 3.0
            mark_new_done(item["video_id"], days=_h / 24.0, reason="no_candidate")
        elif why == "quality_floor":
            # 2026-11-30（E251）：源站只给了低于画质门槛的版本。
            # 这不是「暂时没扫到」，3 小时后再问一遍源站也是同一批文件；
            # 按 24h 冷却（QUALITY_FLOOR_COOLDOWN_H 可覆盖），
            # 并单独记 reason，方便统计「被标准挡掉多少」——不许静悄悄消失。
            try:
                _h = float(os.environ.get("QUALITY_FLOOR_COOLDOWN_H", "24"))
            except Exception:                              # noqa: BLE001
                _h = 24.0
            mark_new_done(item["video_id"], days=_h / 24.0, reason="quality_floor")
        elif why == "probe_unavailable":
            # 2026-12-10：探测没做成（Emby/tg.db 短暂不可用）原来**不落任何冷却**
            # → 该条目每轮（约 5 分钟）重新解析源站、重新探测，work/*/next.err 里
            # `new: 百家新说 probe_unavailable` / `new: 春闺梦里人 probe_unavailable`
            # 反复出现。给 30 分钟短冷却（PROBE_UNAVAILABLE_COOLDOWN_H 可覆盖），
            # 与 hint_fetch_failed 的 29 分钟同档：够跨过一次重启/锁竞争，
            # 又不会把真·新集耽误超过半小时。
            try:
                _h = float(os.environ.get("PROBE_UNAVAILABLE_COOLDOWN_H", "0.5"))
            except Exception:                              # noqa: BLE001
                _h = 0.5
            mark_new_done(item["video_id"], days=_h / 24.0,
                          reason="probe_unavailable")
        elif why in ("no_tmdb", "bad_tmdb"):
            # 2026-11-14：3 天 → 30 天。源站没给 tmdb 的条目**不会自己变好**，
            # 而实测一轮 30 次尝试里有 16 次花在这类条目上（排序后它们被顶到最前）。
            # 它们没有 tmdb 就写不出 NFO/建不了剧，扫了也是白扫。
            mark_new_done(item["video_id"], days=30, reason=why)
        elif why == "no_year":
            # 2026-12-11（E501）：有 tmdb 但解析不出年份 → 命名会写出 `(未知)` 目录。
            # 6 小时冷却（NO_YEAR_COOLDOWN_H 可覆盖）：控制面下一轮重建队列会把年份补上，
            # 补不上就是元数据/源侧的临时问题，别 5 分钟问一次。
            try:
                _h = float(os.environ.get("NO_YEAR_COOLDOWN_H", "6"))
            except Exception:                              # noqa: BLE001
                _h = 6.0
            mark_new_done(item["video_id"], days=_h / 24.0, reason="no_year")
        elif why == "tmdb_kind_conflict":
            # A source-side TV listing carried an id that is explicitly absent
            # from TMDB TV namespace. Keep it charge-free and revisit after
            # the cooldown without inventing a title or rebinding the id.
            try:
                _h = float(os.environ.get("TMDB_KIND_CONFLICT_COOLDOWN_H", "24"))
            except Exception:
                _h = 24.0
            mark_new_done(item["video_id"], days=_h / 24.0,
                          reason="tmdb_kind_conflict")
        return None, why
    # E519：同一个 (season, ep) 的首选源给出「不是视频」时，换 `alts` 里的下一个源，
    # 而不是把整条 item 放弃（fill 车道 E132c 早就是这个语义）。只有全试完才抛给
    # 调用方计费 —— 那时"这一集在所有候选上都拿不到"才是真的条目级缺陷。
    _tries = [chosen]
    for _alt in (chosen.get("alts") or []):
        _q = ((_alt.get("quality") or {}).get("label") or "")
        if not _q:
            continue
        _tgt = target_with_quality(item2["lib"], item2["dir"], item2["series"],
                                   chosen["season"], chosen["ep"], _q,
                                   ext_of(_alt["episode"]))
        _k, _w = check_existing(item2, chosen["season"], chosen["ep"], _tgt, _q)
        if _w:
            # 这个画质的路径已经在库里 → 换源拿到也是 duplicate，不试
            continue
        _tries.append({"target": _tgt, "candidate": _alt,
                       "season": chosen["season"], "ep": chosen["ep"], "key": _k})
    job = make_job_first_ok(
        _tries,
        lambda t: make_job(lane, item2, t["season"], t["ep"], t["target"],
                           t["candidate"], t["key"], store_ch, store_channels,
                           slot, run_id, cap_bytes=max_bytes))
    if job:
        _set_series_lock(item.get("tmdb"), job)
    return job, ""


def active_job_duplicate(job, active):
    """Reject a job already held by another shard during a shard transition."""
    try:
        key = (str(job.get("tmdb")), int(job.get("season")), int(job.get("ep")))
    except Exception:                                      # noqa: BLE001
        return False
    for other in active:
        try:
            other_key = (str(other.get("tmdb")),
                         int(other.get("season")), int(other.get("ep")))
        except Exception:                                  # noqa: BLE001
            other_key = None
        if other_key == key:
            return True
        if job.get("target_rel") and other.get("target_rel") == job.get("target_rel"):
            return True
    return False


def series_has_active_claim(tmdb, active):
    """该剧是否已有 claim 正在跑（不论哪一集）。

    2026-11-13：亚托莉在源站只列到 E8、而 E9 已由另一路 claim 领取下载中。
    差集判断只看 Emby 索引，E9 还没入库 → 判成 series_complete 的路径走不通，
    逐集流程把 E1..E8 又确认一遍，每轮 8 条 duplicate，一天下来占满配额。
    真正该问的是「这部剧现在有没有人正在处理」—— 有的话整部跳过，
    等那条 claim 落地，而不是每 5 分钟重扫一遍。
    """
    if not tmdb:
        return False
    # 2026-11-20：**从「整部串行」放宽到可配置的每剧并行度。**
    # 原来一部剧同时只能有一条 claim —— 队列集中在少数几部剧时，
    # 加机器也不会加吞吐（这是继 lane 锁、ingest 闸门之后的第三处串行点）。
    # 默认仍是 1（保护源站配额、避免整部重扫），但可以通过
    # EMBYTG_SERIES_PARALLEL 调高，配合 series_scan_cache 复用扫描结果。
    _limit = int(os.environ.get("EMBYTG_SERIES_PARALLEL") or 1)
    _seen = 0
    for other in active or []:
        try:
            if str(other.get("tmdb")) == str(tmdb):
                _seen += 1
                if _seen >= _limit:
                    return True
        except Exception:                                  # noqa: BLE001
            continue
    return False


def apply_budget_cap(max_gb, budget_cap_gb):
    """E472：本机出口余量也只做「上限的上限」。

    run_one.sh 领单前问 budget_gate，拿了 `claim_cap_gb`（= 日上限 − 已落地 −
    本机在飞 claim）传进来。语义与 apply_disk_cap 完全同形（只压小、非法/null
    原样返回），绝不塞进 --max-size-gb —— 那会把 _size_explicit 置真，跳过
    E174 的吞吐限流。
    """
    return apply_disk_cap(max_gb, budget_cap_gb)


def apply_disk_cap(max_gb, disk_cap_gb):
    """E457：磁盘可用只做「上限的上限」，绝不参与「是否显式指定」的判定。

    run_one.sh 领单前算出本机可用（free + 自己的暂存 - 8G 余量），传
    --disk-cap-gb。它只能把上限**压小**：
      · 与 effective_max_gb（白天 4G / 凌晨 8G）和 rate_limited_max_gb 取小；
      · 绝不能塞进 --max-size-gb —— 那会把 _size_explicit 置真，
        跳过 E174 的吞吐限流，0.2MB/s 的号会按「磁盘够」去领 15G 的片。
    参数非法/为 None 时原样返回（宁可照旧，也不因为一个坏参数停摆）。
    """
    if max_gb is None or disk_cap_gb is None:
        return max_gb
    try:
        d = float(disk_cap_gb)
        m = float(max_gb)
    except (TypeError, ValueError):
        return max_gb
    if d <= 0:
        return max_gb
    return min(m, d)


def effective_max_gb(lane, hour=None):
    """单集体积上限（GB）。

    产能实测（2026-11-17）：今日 107 集里 >4GB 的 16 集吃掉了 39% 的流量与
    绝大部分 lane 时间（4.6–7.3GB 的单集在慢号上要传 1 小时+），而中位数只有
    1.49GB。白天让大文件挤占 lane 就是用小文件的机会成本换大文件。

    规则：
      · upgrade 车道永远 8GB —— 它存在的意义就是追 4K/大文件；
      · 白天（08:00–02:00）new/new2/fill 上限 4GB，把流水线留给中位数大小的集；
      · 凌晨（02:00–08:00）全车道放开 8GB —— 那时候本来闲着。

    超限的条目不会被丢弃：当晚就会重新进入候选（too_big 只是本轮跳过）。
    """
    # PC bot uses an independent home egress and a dedicated bot pool. It
    # must not inherit Oracle daytime 4/8GB caps; rate, disk and source gates
    # still apply after this policy cap.
    if os.environ.get("EMBYTG_WORKER") == "pc-bot":
        return 12.0
    if lane == "upgrade":
        return 8.0
    h = time.localtime().tm_hour if hour is None else hour
    return 8.0 if (2 <= h < 8) else 4.0


TG_POOL_JSON = os.getenv("EMBYTG_TG_POOL", "/opt/embytg-runner/config/tg_pool.json")


def cap_to_policy(explicit_gb, lane, hour=None):
    """E591：任何「外部传进来的上限」都只能是上限的上限，不许抬高车道/时段政策。

    run_one.sh 把 slow_slot.py 的 `go <cap_gb>` 原样当 `--max-size-gb` 传进来。
    旧代码 `_size_explicit=True` 时只该跳过 E174 的二次限流，却把
    `effective_max_gb()` 也一起跳过了：号越快 cap 越大（2.7MB/s × 6000s × 0.8 ≈ 13GB），
    白天 4GB / 凌晨 8GB 的政策被整段绕过。

    实测（72h、354 个带 job.json 的 claim）：26 单（7.3%）超政策，152.5GB、
    14.18/108.3 上传墙钟小时（13.1%）；其中 05:05 的 11.3GB 单在 slot7
    `STALL_NO_PART`（27 分钟 + 11.3GB 源站下载）。与 E457（磁盘）/E472（出口余量）
    同族：上限只能是上限的上限。

    契约：显式值 ≤ 政策 → 原样（慢号吞吐 cap 仍生效，且仍跳过 E174 二次限流）；
          显式值 > 政策 → 压到政策；缺省/非法/≤0 → 政策值。
    """
    policy = effective_max_gb(lane, hour)
    if explicit_gb is None:
        return policy
    try:
        v = float(explicit_gb)
    except (TypeError, ValueError):
        return policy
    if v <= 0:
        return policy
    return round(min(v, policy), 3)


def lane_rate_mbps(slot, path=None, max_age_sec=3 * 3600, now=None):
    """读账号池里该槽位的实测吞吐（MB/s）。无数据 / 无该槽 / 样本过期 → 0（=未知）。

    「过期当作未知」是给慢号留的回血通道：lane 因为太慢被限了大文件后不再有上传样本，
    若把旧值当永久事实，它会永远领不到活（自我实现的预言）。超过 max_age_sec 就重新
    按未测量处理，放它跑一次、用真实结果覆盖旧结论。
    """
    p = path or TG_POOL_JSON
    t = time.time() if now is None else float(now)
    try:
        with open(p, encoding="utf-8") as fh:
            d = json.load(fh)
        e = (d.get("nodes") or {}).get(str(int(slot))) or {}
        mb = float(e.get("mbps") or 0)
        up = float(e.get("updated") or 0)
    except Exception:                                       # noqa: BLE001
        return 0.0
    if mb <= 0:
        return 0.0
    if max_age_sec and up and (t - up) > float(max_age_sec):
        return 0.0                                          # 过期 → 当未测量
    return mb


def rate_slot_of(slot, run_id=None):
    """E571：E174 吞吐闸该按**哪个槽**的实测速度算。

    事故（M79 的半边）：外部 lane（AWS 3-7 / PC）不租本机号，领片时 `slot=0`，
    而 E174 的量速入口是 `lane_rate_mbps(slot)` → 池表里没有 "0" 号 → 返回未知
    → **整段限流被跳过**，只剩 run_one 自己传的 `--max-size-gb`。于是「控制面
    算出来的尺寸闸」对四台外部机器一律失效：号被限到 0.2MB/s 时照样能领 5GB
    （12-12 04:54 的 5.78GB 单就是这么建的，白传 22 分钟）。

    外部 lane 的号就是 run_id 里的 `slotN`（run_one.sh 生成），租约是 0 但**账号
    不是 0**。所以量速要用它：slot>0 就是它；slot==0 时从 run_id 解析；解析不到
    → 0（= 未测量，行为与改动前完全一致，不猜）。
    """
    try:
        s = int(slot or 0)
    except (TypeError, ValueError):
        s = 0
    if s > 0:
        return s
    m = re.search(r"slot(\d+)", str(run_id or ""))
    return int(m.group(1)) if m else 0


def gate_verdict(lim_gb, base_gb, has_lease):
    """E571：尺寸闸的三种出口（纯函数，把「外部 lane 只压小不判死」钉在测试里）。

    - lim<=0 且**有本机租约**（本地 lane，账号身份确定）→ `refuse`：不领片、号冷却；
    - lim<=0 且无租约（外部 lane，池样本按槽号索引、同号未必同号）→ `keep`：照常领片，
      否则一份别人家的慢样本就能把活 lane 饿死；
    - 0 < lim < base → `cap`；其余 → `keep`。
    """
    if lim_gb is None:
        return "keep"
    try:
        lim = float(lim_gb)
        base = float(base_gb)
    except (TypeError, ValueError):
        return "keep"
    if lim <= 0:
        return "refuse" if has_lease else "keep"
    return "cap" if lim < base else "keep"


UPLOAD_BUDGET_MARGIN = float(os.getenv("EMBYTG_UPLOAD_BUDGET_MARGIN", "0.8"))
# Slot2 has a measured 49-job safe envelope up to ~170.5 MB. Its 0.8
# margin capped proven 165 MB jobs at 158 MB, producing repeated no_candidate
# scans. Keep the global margin unchanged and widen only this lane slightly.
def upload_budget_margin_for_slot(slot):
    try:
        value = int(slot or 0)
        # Oracle slot1's 113.6 MB upload took 3543s at ~0.032 MB/s;
        # a 164.6 MB ready file projects to about 5140s within the 6000s budget.
        if value == 1:
            return 0.92
        if value == 2:
            return 0.88
        return UPLOAD_BUDGET_MARGIN
    except (TypeError, ValueError):
        return UPLOAD_BUDGET_MARGIN

MIN_VIABLE_JOB_GB = float(os.getenv("EMBYTG_MIN_VIABLE_JOB_GB", "0.25"))
SLOW_COOL_SEC = float(os.getenv("EMBYTG_SLOW_COOL_SEC", "1800"))


def rate_limited_max_gb(base_gb, mbps, budget_sec=None, floor_gb=None):
    """E174 + E234：单集上限 = min(车道上限, 实测吞吐 × 预算 × 安全系数)。

    事故（2026-11-18，E171/E173 的源头）：本机 four lane 各自绑定一个账号（单会话），
    实测 0.06 / 2.62 / 0.96 / 0.21 MB/s，而 `effective_max_gb()` 只看车道与时段。
    于是 0.06 MB/s 的 lane 反复领 3.5–5.4GB 的集：上传数学上跑不完 `timeout 9000`，
    11-17 17:24 起每小时失败一次（11 次）= 11 小时墙钟 + 11 集源站配额白烧。

    2026-11-29（E234，08:05「整单失败×44」）：旧版 `max(floor_gb, cap)` 有两处判据错——
      · 0.033MB/s 的号 cap≈0.20GB，被 0.5GB 地板**抬高**回 0.5 → 每轮领一个
        「物理上传不完」的集，白跑 11 分钟 + 一次整片源站下载，再记一条整单失败；
      · cap 用 100% 预算，卡在边界的集一抖动就 ETA_TOO_SLOW。
    现在地板不许抬高物理上限：cap 低于最小可干量（MIN_VIABLE_JOB_GB）时返回 0.0，
    调用方据此**不领片**（session_too_slow）并冷却该号；否则按 80% 预算留抖动余量。
    mbps<=0（未测量）不设限 —— 这是慢号恢复后唯一的重测入口。
    """
    if mbps is None or float(mbps) <= 0:
        return base_gb
    b = float(budget_sec if budget_sec is not None
              else os.getenv("EMBYTG_LANE_UPLOAD_BUDGET_SEC", "6000"))
    cap = float(mbps) * max(60.0, b) * upload_budget_margin_for_slot(os.getenv("EMBYTG_RUN_SLOT", "")) / 1000.0
    if cap < MIN_VIABLE_JOB_GB:
        return 0.0
    return round(min(float(base_gb), cap), 3)


def order_by_source_affinity(items, allowed, load):
    """E508：**同源在飞的条目排到队尾**（软亲和，不互斥）。

    2026-12-12 02:16/02:26 两轮 slot3 下载直接 `源返回 HTTP 429`（lite.cn2gias.uk），
    同一时刻本机 slot1 正在下同一部剧的下一集、也走 lite —— 项目规则写着「单源并发 1」，
    但那时只有控制面元数据 GET 有闸，下载流是各 lane 各自的 requests，没有跨机信号量。
    E508 只把「撞到 429 就丢整轮」改成「等一会儿再试」，没有减少撞的次数。

    这里做的是**排序**而不是排除：`load` 来自 tg.db.job_claim（所有 lane、所有机器），
    同源已有在飞 claim 的条目降到队尾，让还有别的源可选的 lane 先去别处；
    队列里如果只剩这一个源，排序不变 —— 不会把 lane 饿死（硬互斥要另一档改动）。

    返回新列表：稳定排序，同档内保留调用方原本的次序（命中率/游标）。
    """
    load = {str(k): int(v or 0) for k, v in (load or {}).items()}
    allowed = {str(x) for x in (allowed or ())}

    def _rank(x):
        lab = str(x.get("source_label") or "")
        if allowed and lab not in allowed:
            return 2
        return 1 if load.get(lab) else 0

    return sorted(items, key=_rank)


def affinity_demoted(items, allowed, load):
    """有多少条被「同源在飞」降权（只用于日志与验收，不改行为）。"""
    load = {str(k): int(v or 0) for k, v in (load or {}).items()}
    n = 0
    for x in items:
        lab = str(x.get("source_label") or "")
        if (not allowed or lab in allowed) and load.get(lab):
            n += 1
    return n


def cool_pool_slot(slot, sec=None):
    """把一个「实测跑不动」的号放进池子冷却（跨进程安全，E234）。

    不刷新 `updated` 是故意的：3 小时后 lane_rate_mbps 会把陈旧样本当未知，
    放它试一次真实上传 —— Telegram 限速解除后自动回池，冷却不会变成永久废号。
    池子文件的写者（pc_upload 各进程）不用同一把锁，但这里是整读整写 + os.replace，
    最坏情况是丢掉一次速度样本，不会写坏文件。
    """
    sec = float(sec if sec is not None else SLOW_COOL_SEC)
    p = os.getenv("EMBYTG_TG_POOL", "/opt/embytg-runner/config/tg_pool.json")
    try:
        os.makedirs(os.path.dirname(p), exist_ok=True)
        with open(p + ".lock", "a+") as lk:
            fcntl.flock(lk, fcntl.LOCK_EX)
            try:
                with open(p, encoding="utf-8") as fh:
                    d = json.load(fh)
            except Exception:                              # noqa: BLE001
                d = {}
            if not isinstance(d, dict):
                d = {}
            nodes = d.get("nodes") if isinstance(d.get("nodes"), dict) else {}
            e = nodes.get(str(int(slot)))
            if not isinstance(e, dict):
                return False
            e["cooldown_until"] = time.time() + sec
            e["last_err"] = "session_too_slow"
            tmp = "%s.%d.tmp" % (p, os.getpid())
            with open(tmp, "w", encoding="utf-8") as fh:
                json.dump(d, fh, ensure_ascii=False, indent=1)
            os.replace(tmp, p)
            return True
    except Exception:                                      # noqa: BLE001
        return False


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--run-id", required=True)
    ap.add_argument("--lane", choices=LANES, default="fill")
    ap.add_argument("--max-active", type=int, default=2)
    ap.add_argument("--max-size-gb", type=float, default=None,
                    help="单集体积上限(GB)；不填=按车道与时段自动（见 effective_max_gb）。"
                         "显式值只能压小，不能越过政策上限（E591）")
    ap.add_argument("--disk-cap-gb", type=float, default=None,
                    help="本机磁盘可用上限(GB)：只做上限的上限（与吞吐/时段上限取小），"
                         "不改变 --max-size-gb 的「显式指定」语义")
    ap.add_argument("--budget-cap-gb", type=float, default=None,
                    help="本机出口今日余量（已扣在飞 claim，GB）：同样只做上限的上限，"
                         "不改变 --max-size-gb 的「显式指定」语义（E472）")
    ap.add_argument("--min-size-mb", type=float, default=20.0)
    ap.add_argument("--max-attempts", type=int, default=10)
    ap.add_argument("--max-eps-scan", type=int, default=2)
    ap.add_argument("--lock-wait", type=int, default=900)
    ap.add_argument("--source-allow", default=os.getenv("GHA_SOURCE_ALLOW", ""),
                    help="逗号分隔的源标签白名单；为空表示不限制")
    ap.add_argument("--keep-b64", default="",
                    help="提问方本机 `_keep` 清单（base64：每行「文件名<TAB>字节」）。"
                         "run_one 带入；控制面据此只给**字节确实在它机器上**的槽位发代传单（E612/E587）")
    ap.add_argument("--keep-list", default="",
                    help="同上，明文「文件名<TAB>字节」多行（手工调试用）")
    ap.add_argument("--claim-ttl", type=int, default=None,
                    help="E671：本单 claim 的 TTL（秒，写 job_claim 行）。慢号长单由 run_one"
                         "按 systemd 墙钟+1800s 传入；不传=ITEM_TTL（默认 4h）")
    ap.add_argument("--force", action="store_true")
    a = ap.parse_args()
    # 2026-12-17（E691）：源可用性按「源 × 出口」判。本进程的出口 = sshd 给的
    # 对端 IP（node2 经 ssh 调本脚本 → 47.84.122.196），本机跑 = local。
    # 之后所有 eligible_sources()/cooled_sources() 自动按这个出口过滤 →
    # node2 不再被派 emos（该出口对它 403），oracle 仍照常用 emos。
    GS.set_egress(GS.caller_egress())
    # 2026-12-14（E612）：领片任何一步用 `_keep` 之前先把清单落定 —— 台账优先级、
    # 停泊豁免、按集冷却豁免、make_keep_job 的 size 全部只认这一份。
    if a.keep_b64:
        set_asker_keep_b64(a.keep_b64)
    elif a.keep_list:
        set_asker_keep_b64(__import__("base64").b64encode(
            a.keep_list.encode("utf-8")).decode("ascii"))

    # E211：裸 socket 读没有超时会把整条 lane 挂死（实测 3h20m）。
    # 只在缺省值上兜底，不覆盖各请求自己声明的 timeout。
    try:
        import socket as _socket
        _socket.setdefaulttimeout(float(os.getenv("EMBYTG_SOCKET_TIMEOUT_SEC", "60")))
    except Exception:                                    # noqa: BLE001
        pass
    stage("argparse")
    import catalog_controls
    worker_name = os.environ.get('EMBYTG_WORKER')
    if worker_name:
        if os.environ.get('EMBYTG_HOST'):
            worker_name = os.environ['EMBYTG_HOST'] + ':' + worker_name
        if catalog_controls.worker_paused(worker_name):
            emit({'ok': False, 'reason': 'worker_paused', 'worker': worker_name})
            return 0

    # 2026-11-20：**锁按 lane 分，不再全进程独占。**
    # 原来是单文件 .gha_next.lock，谁抢到谁独占整个「选片+扫描」过程——
    # 5 台机器排队等一把锁，加机器等于没加。lane 之间没有共享可变状态
    # （候选来源不同、落 claim 靠条目 lease 互斥），没必要互相等。
    _lane_lock = LOCK.replace(".lock", ".%s.lock" % a.lane)
    fd = os.open(_lane_lock, os.O_CREAT | os.O_RDWR, 0o600)
    deadline = time.time() + max(0, a.lock_wait)
    while True:
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            break
        except BlockingIOError:
            if time.time() >= deadline:
                emit({"ok": False, "reason": "busy"})
                return 0
            time.sleep(2)

    stage("lock_acquired")
    _start_lock_watchdog(a.lane)

    if os.path.exists(PAUSE_FILE) and not a.force:
        try:
            detail = open(PAUSE_FILE, encoding="utf-8").read().strip()
        except Exception:                                  # noqa: BLE001
            detail = ""
        emit({"ok": False, "reason": "paused", "detail": detail[:200]})
        return 0

    # 2026-11-15（E075 二次复发，box2）：TG 授权被吊销后，该 lane 每次领片都会
    # 下载完整一集再在上传时炸 AuthKeyDuplicated —— 白烧一次下载 + 一条配额，且日志只留
    # "upload_failed"，根因要挖三层才看得到。实测 box2 从 11-14 01:28 起空转 23 小时、
    # 240 个工作目录全废。所以：授权失效必须变成**显式闸门文件**，不是靠人记得去看 upload.log。
    # 恢复方式：人工重登后 `rm pipeline/.gha_lane_auth_dead/<lane>`（或 gha_cancel 时自动清）。
    _dead = os.path.join(HERE, ".gha_lane_auth_dead", a.lane)
    if _lane_gated(_dead) and not a.force:
        try:
            _why = open(_dead, encoding="utf-8").read().strip()
        except Exception:                                  # noqa: BLE001
            _why = ""
        emit({"ok": False, "reason": "lane_auth_dead", "lane": a.lane,
              "detail": _why[:200]})
        return 0

    # 2026-11-15（E129）：resume_scan 连环失败 → 短熔断（1h），到期自动再试。
    # 目的不是惩罚那台机器，而是别再让它每分钟白占一个 claim 槽。
    if _lane_scan_gated(a.lane) and not a.force:
        _p = os.path.join(HERE, ".gha_lane_scan_broken", a.lane)
        try:
            _why2 = open(_p, encoding="utf-8").read().strip()
        except Exception:                                  # noqa: BLE001
            _why2 = ""
        emit({"ok": False, "reason": "lane_scan_broken", "lane": a.lane,
              "detail": _why2[:200]})
        return 0

    active = read_claims()
    # 2026-11-20：删掉「同 lane 已有 claim 就不许再领」的串行门闩。
    # 用户口径：worker/机器增加，吞吐应按可用 worker、session 和源供给扩展，
    # 领任务不该成为机器数量的串行瓶颈。互斥改由 tg.db.job_claim 的「按集」lease
    # 保证：两个 worker 可以同跑一个 lane，但同一集只会被一个抢到。
    _ = a.lane
    # 2026-11-15（E105）：**并发上限由池子决定，不由人工调参。**
    #
    # 用户原话：「不用总是调上限吧，不是有池子的概念吗，
    # 如果以后上传机子更多、账号更多呢」——一针见血。
    # 写死 --max-active 3 的害处：加第 4 个账号后必须手工改成 4，
    # 否则第 4 条 lane 永远空转；加第 5 个又得再改一次。这不是池化，
    # 这是把人工配置伪装成并发控制。
    #
    # 真正的上限 = **当前可用的 TG 账号槽位数**（_session_count 减去预留）。
    # 加账号 → 自动多一条并发；减账号 → 自动收敛。人工传的
    # --max-active 只作为**上限的天花板**（可以调低保护，不能突破池子容量）。
    _pool_cap = max(1, _session_count() - len(reserved_slots()))
    # 2026-11-20：外部 worker（PC）自带 session，不能因为本机 4 个号全忙就被挡住。
    # 用户口径：多一台 PC 就该多一份产量。这里把 scale.json 里声明的外部 session
    # 计入总容量；外部 worker 的活跃 claim 已经算进 active，不会重复放宽。
    # 2026-11-20 二次修订：**加机器不需要报备**。
    # 容量外部部分取三者最大：scale.json 声明数、当前活跃 claim 里出现的外部 worker 数、
    # 以及 1 格「新机器预留位」。新机器第一次来就能领到活（预留位），领到之后
    # 它出现在 active 里，容量自动增长；下线后 active 消失，容量自动回落。
    _ext_declared = 0
    _sc = {}
    try:
        _sc = json.load(open(os.path.join(os.path.dirname(HERE), "config", "scale.json"),
                             encoding="utf-8"))
        _ext_declared = sum(int(w.get("sessions") or 1) for w in (_sc.get("external_workers") or [])
                            if w.get("enabled", True))
    except Exception:                                          # noqa: BLE001
        _ext_declared = 0
    _local_names = {"local"} | {"slot%d" % n for n in range(1, 9)
                                if n not in remote_slots()}
    _ext_seen = set()
    for _c in active:
        _w = str(_c.get("worker") or "")
        _rid = str(_c.get("run_id") or "")
        for _tok in list(_local_names) + ["slot%d" % n for n in sorted(remote_slots())]:
            if _tok and _tok != "local" and (_tok in _rid or _w.startswith(_tok)):
                if _tok not in _local_names:
                    _ext_seen.add(_tok)
    # +1 是「下一台新机器」的位置：否则当外部 worker 已满员时，
    # 新机器第一次来就撞 cap，还是得报备。（第二轮自查发现）
    # 坏节点不该稀释产能：连续失败/成功率过低的 worker 从有效容量里剔除，
    # 但保留 1 格预留位，让新机器和「已经恢复的旧机器」都能重新进场。
    _sc_health = _sc if isinstance(_sc, dict) else {}   # _sc 在 try 里可能未绑定
    _health = GS.worker_health(
        min_rate=float(_sc_health.get("min_success_rate") or 0.5),
        consec_limit=int(_sc_health.get("consecutive_fail_limit") or 3))
    _unhealthy = {w for w, h in _health.items() if not h.get("healthy", True)}
    _ext_ok = {w for w in _ext_seen if w not in _unhealthy
               or os.environ.get("EMBYTG_IGNORE_HEALTH") == "1"}
    # 末尾 +1 是「当前这个外部 claimant 自己的位置」：否则外部 worker 自己
    # 计入 active 之后又被自己的位置挡住（实测 active=4/cap=4 空转）。
    # +1 = 当前 claimant 自己的位置；再 +1 = 下一台新机器的位置。
    # 原来只 +1，导致「本机 3 + PC 1 + 遗留 claim 2」把 cap 顶满后，
    # 外部 worker 连自己那一格都算进去，反而领不到（实测 active=6/cap=6）。
    _ext_cap = max(_ext_declared, len(_ext_ok) + 1, 1) + 2
    _total_cap = _pool_cap + _ext_cap
    # 2026-11-21：--max-active 只管本机 worker（默认 2）。外部 worker（GHA/PC）
    # 自带 session，不该被这个本机旋钮挡住——否则「来了就跑」永远跑不起来：
    # 实测 active=4、cap=2、pool_cap=3，外部单子被本机上限卡死。
    _is_ext_early = is_external_run(getattr(a, "run_id", ""))
    if _is_ext_early:
        _cap = _total_cap
    else:
        _cap = min(int(a.max_active or _total_cap), _total_cap)
    # Prefetch downloads prepare a local _keep file while the owning slot is
    # uploading.  They do not consume a Telegram upload session, so counting
    # their temporary claims against the upload pool made prefetch permanently
    # return max_active whenever the seven upload lanes were busy.  Keep a
    # separate, small source-download pool instead; the cap is deliberately
    # bounded so prefetch cannot saturate egress or starve real uploads.
    _rid = str(getattr(a, "run_id", "") or "")
    _is_prefetch = _rid.startswith("ready-")
    _prefetch_active = [x for x in active
                        if str(x.get("run_id") or "").startswith("ready-")]
    if _is_prefetch:
        try:
            _prefetch_cap = max(1, int(os.environ.get("READY_PREFETCH_CAP", "2")))
        except (TypeError, ValueError):
            _prefetch_cap = 2
        if len(_prefetch_active) >= _prefetch_cap and not a.force:
            emit({"ok": False, "reason": "prefetch_max_active",
                  "active": len(_prefetch_active), "cap": _prefetch_cap})
            return 0
    else:
        _upload_active = len(active) - len(_prefetch_active)
        if _upload_active >= _cap and not a.force:
            emit({"ok": False, "reason": "max_active", "active": _upload_active,
                  "cap": _cap, "pool_cap": _pool_cap,
                  "prefetch_active": len(_prefetch_active)})
            return 0
    # 2026-11-20：ingest_busy 原本是全局闸门 —— 只要 autoingest 在跑，
    # 所有 worker 一律领不到活，等于把并发压回 1。
    # 改成本机首次并发限制：允许 1 个继续，其余等（默认关闭，可用
    # EMBYTG_INGEST_GATE=1 恢复旧行为）。
    if ingest_busy() and not a.force:
        _gate = os.environ.get("EMBYTG_INGEST_GATE", "0") == "1"
        if _gate or len(active) >= 1:
            emit({"ok": False, "reason": "autoingest_busy",
                  "active": len(active)})
            return 0

    lane_done = not a.force and LQ.is_done(a.lane)
    if lane_done and a.lane != 'fill':
        save_sweep(priority_path(a.lane, a.run_id), set())
        emit({"ok": False, "reason": "lane_done", "lane": a.lane})
        return 0

    _qkind = "new" if a.lane in ("new", "new2", "new3", "new4", "new5") else a.lane

    qpath = QUEUE_FILES[a.lane]
    data = {}
    items = []
    if os.path.exists(qpath):
        with open(qpath, encoding="utf-8") as stream:
            data = json.load(stream)
        items = [GS.norm_job(x) for x in (data.get("items") or [])]

    if _qkind == "new" and not items:
        built = refresh_new_queue()
        if not built.get("ok") and built.get("reason") != "new_builder_cooldown":
            emit({"ok": False, "reason": built.get("reason"),
                  "lane": a.lane, "detail": built.get("detail")})
            return 0
        if os.path.exists(qpath):
            data = json.load(open(qpath, encoding="utf-8"))
            items = [GS.norm_job(x) for x in (data.get("items") or [])]
    # PC bot uses an independent home-network egress.  The control-plane
    # source budget describes Oracle's shared出口 and must not short-circuit
    # an explicitly identified pc-bot before it can try its own allowed source.
    _pc_independent = (
        str(getattr(a, "run_id", "")).startswith("pc-")
        or os.environ.get("EMBYTG_WORKER") == "pc-bot"
    )
    if (_qkind == "new"
            and not (str(getattr(a, "run_id", "")).startswith("pc-")
                     or os.environ.get("EMBYTG_WORKER") == "pc-bot")):
        # Single-episode priority rules are stored in the existing control DB.
        # Materialize them beside the normal queue so the regular claim/source
        # safeguards apply; they are removed by the normal reset/expiry path.
        try:
            _priority_items = catalog_controls.requested_priorities(catalog_controls.snapshot('new')[0])
            items = dedupe_new_items(items + [GS.norm_job(item) for item in _priority_items])
        except Exception as _priority_error:
            print('priority rules unavailable: %s' % _priority_error, file=sys.stderr, flush=True)
    if _qkind == 'upgrade':
        try:
            items = A.dedupe_items(items + [GS.norm_job(x) for x in catalog_controls.requested_upgrades(catalog_controls.snapshot('upgrade')[0])])
        except Exception as _upgrade_error:
            print('manual upgrades unavailable: %s' % _upgrade_error, file=sys.stderr, flush=True)
    controls, _control_history = catalog_controls.snapshot(LANE_MODE[a.lane])
    if _qkind == "fill":
        requested = catalog_controls.requested_fills(controls)
        requested_series = catalog_controls.requested_series_priorities(controls)
        items = A.dedupe_items(items + [GS.norm_job(item) for item in requested + requested_series])
        if not os.path.exists(qpath) and not requested:
            emit({"ok": False, "reason": "no_queue", "lane": a.lane})
            return 0
        if lane_done and not items:
            save_sweep(priority_path(a.lane, a.run_id), set())
            emit({'ok': False, 'reason': 'lane_done', 'lane': a.lane})
            return 0
    elif not os.path.exists(qpath) and a.lane != "new":
        emit({"ok": False, "reason": "no_queue", "lane": a.lane})
        return 0
    _series_priority_targets = {str(key) for key, state in controls.items()
                                if state.get('action') == 'priority' and ':' not in str(key)}
    items = catalog_controls.candidates(items, controls)
    if (_qkind == "new" and os.environ.get("EMBYTG_WORKER") != "pc-bot"
            and not str(getattr(a, "run_id", "")).startswith("pc-")):
        if os.path.exists(os.path.join(HERE, ".gha_new5_enabled")):
            shards = 5
            shard = {"new": 0, "new2": 1, "new3": 2,
                     "new4": 3, "new5": 4}[a.lane]
        elif os.path.exists(os.path.join(HERE, ".gha_new3_enabled")):
            shards = 3
            if a.lane in ("new4", "new5"):
                emit({"ok": False, "reason": "new_shard_disabled",
                      "lane": a.lane})
                return 0
            shard = {"new": 0, "new2": 1, "new3": 2}[a.lane]
        elif os.path.exists(os.path.join(HERE, ".gha_new2_enabled")):
            shards = 2
            if a.lane in ("new3", "new4", "new5"):
                emit({"ok": False, "reason": "new_shard_disabled",
                      "lane": a.lane})
                return 0
            shard = 1 if a.lane == "new2" else 0
        else:
            shards = 1
            if a.lane != "new":
                emit({"ok": False, "reason": "new_shard_disabled",
                      "lane": a.lane})
                return 0
            shard = 0
        _unsharded = list(items)          # 2026-11-14：全量副本
        # 2026-11-14（第九版）：**取消分片过滤**。
        # 原意是把队列分给五条 lane，但实测：每条 lane 只看 1/3，
        # 而那 1/3 里大半条目已停泊（今日 883/6000）→ lane 反复 no_job，
        # 实测 07:19/07:21 两轮放行各花 6 次请求、零产出。
        # 并行安全本来就不靠分片：靠 claim（同剧有活跃 claim 就跳过）
        # + state_key 去重（同一集任何画质已入库就不下）。
        # 分片只带来“饿死”，不带来安全。
        if shards > 1 and not os.path.exists(os.path.join(HERE, ".gha_no_shard")):
            full_items = len(items)
            _priority_series_items = [x for x in _unsharded
                                      if str(x.get('tmdb')) in _series_priority_targets]
            items = [x for x in items if new_shard(x, shards) == shard]
            _seen_ids = {id(x) for x in items}
            items.extend(x for x in _priority_series_items if id(x) not in _seen_ids)
            if not items:
                emit({"ok": False, "reason": "no_job", "lane": a.lane,
                      "detail": "new_shard_empty", "queue_remaining": full_items})
                return 0
    if not items:
        save_sweep(priority_path(a.lane, a.run_id), set())
        emit({"ok": False, "reason": "empty_queue", "lane": a.lane})
        return 0
    # 2026-11-14：分片块在 `if a.lane in (...)` 里，某些 lane 不会经过那里，
    # _unsharded 就未定义。用 locals() 取，避免 NameError。
    _unsharded = locals().get("_unsharded") or list(items)
    if a.lane in ("upgrade", "upgrade2"):
        # 2026-12-04：**只有一个 upgrade lane 时不能分片。**
        # 分片器把队列按 upgrade_shard() 一分为二（0/1），只有 upgrade2 存在时
        # 才有人消费 1 那一半。config/scale.json 里 upgrade2 未启用，
        # 于是 `upgrade` 只领 shard=0 —— 实测当前队列 11225 条里 5613 条
        # 永远不会被任何 lane 领到（含本任务要换的 2160p 假 4K 近一半）。
        # 并发安全本来就靠 claim + state_key，不靠分片，所以单 lane 时不分片。
        full_items = len(items)
        _up_lanes = {"upgrade", "upgrade2"} & set(LANES)
        if "upgrade2" in _up_lanes:
            shard = 1 if a.lane == "upgrade2" else 0
            items = [item for item in items if upgrade_shard(item) == shard]
            if not items:
                emit({"ok": False, "reason": "no_job", "lane": a.lane,
                      "detail": "upgrade_shard_empty",
                      "queue_remaining": full_items})
                return 0
    queue_length = len(items)
    start = load_cursor(a.lane) % len(items)
    items = items[start:] + items[:start]

    # 2026-11-13：源站日配额全满时，不要拿 1900 部的 `new` 队列逐条空转
    # （实测今日 1107 条 duplicate 扫描 vs 完成 233 条，runner_report 判"队列空转"）。
    # 本轮只做两件事：把能确定"没有缺口"的残项一次性关掉（missing==[] → 7 天冷却，
    # 这是既有语义，不新增预算/阈值），然后干净地返回 source_budget 让 timer 下一轮再来。
    # 注意 eligible_sources 会推进 rr 游标，这里只在「一轮都没有源可用」时才走到。
    if (_qkind == "new" and os.environ.get("EMBYTG_WORKER") != "pc-bot"
            and not str(getattr(a, "run_id", "")).startswith("pc-")):
        probe_labels = sorted(SG.Guard(verbose=False).states)
        if a.source_allow:
            probe_labels = [x for x in probe_labels
                            if x in {y.strip() for y in a.source_allow.split(",") if y.strip()}]
        if not GS.eligible_sources(probe_labels, set(), load={}):
            closed = 0
            for it in items[:200]:
                mf = it.get("missing")
                if isinstance(mf, list) and not mf and not new_done_hot(it.get("video_id")):
                    mark_new_done(it["video_id"], days=7, reason="no_missing")
                    closed += 1
            emit({"ok": False, "reason": "source_budget", "lane": a.lane,
                  "detail": "all_sources_saturated; no_missing_closed=%d" % closed})
            return 0

    # 2026-11-13 软租约：leased 不再作为「排除集合」传给源解析，否则
    # 一个源被占用就会让所有节点都拿不到（实测 3 个能产出的源被 3 个 claim
    # 由 eligible_sources(load=...) 处理。exclude 只保留真正的硬排除（空集合）。
    # 2026-11-22：**外部 worker 不该被本机的源租约挡住。**
    # 「单源并发 1」是为了不让同一出口/同一账号打同一个源；
    # GHA 在 GitHub 的网络里，出口 IP 完全不同，源站看到的是另一个客户端，
    # 所以本机占着某个源不代表 GHA 不能用它。
    # 实测：3 个本机 worker 占满快源后，GHA 永远 source_budget: queue_sources_throttled。
    _is_ext_now = is_external_run(getattr(a, "run_id", ""))
    leased = set() if _is_ext_now else GS.leased_sources(active)
    leased_load = GS.leased_source_load(active)
    probe = SG.Guard(verbose=False)
    available_labels = sorted(probe.states)
    if a.source_allow:
        allow = {x.strip() for x in a.source_allow.split(",") if x.strip()}
        available_labels = [x for x in available_labels if x in allow]
        if not available_labels:
            emit({"ok": False, "reason": "source_allow_empty", "lane": a.lane,
                  "detail": ",".join(sorted(allow))})
            return 0
    _size_explicit = a.max_size_gb is not None
    if _size_explicit and float(a.max_size_gb) > effective_max_gb(a.lane):
        # E591：显式值（run_one 的 slow_slot 吞吐 cap）只能压小，不能抬高政策。
        print("  单集上限 %.2fGB → %.2fGB（车道/时段政策：白天 4GB / 凌晨 8GB / upgrade 8GB；"
              "显式值只能压小）"
              % (a.max_size_gb, effective_max_gb(a.lane)), file=sys.stderr, flush=True)
    a.max_size_gb = cap_to_policy(a.max_size_gb, a.lane)
    max_bytes = int(a.max_size_gb * 1e9)
    min_bytes = int(a.min_size_mb * 1024 * 1024)
    store_ch, store_channels = choose_store_channel()
    # 2026-11-14（E075）：session 是跨机器的排他资源，拿不到租约就别领片。
    # 硬领只会让两台机器用同一个 TG 账号从不同 IP 上传 → AuthKeyDuplicatedError
    # → TG 作废授权（要人工重新登录才能恢复）。宁可空转等，也不能撞。
    _rid = getattr(a, "run_id", None) or ("next3-%d" % os.getpid())
    # 2026-11-20：**外部 worker 用自己的 session，不租本机的 1-N 号。**
    # 之前只加了容量计算，领任务仍要 session_slot —— 本机号全忙时 PC 照样 no_session，
    # "多一台机器多一份产量"就是句空话。
    # 2026-12-05（E364）：判据从写死 slot5+ 改成 TG_NODE_SLOTS 里的远程槽
    # （AWS=3 4 5 6），见 is_external_run()。写死会让 slot3/4 去本机 env 找 session。
    _is_ext = is_external_run(_rid)
    if _is_ext:
        slot = 0          # 0 = 用调用方自己的账号，不占本机租约
        print("  外部 worker（%s）：跳过本机 session 租约，使用自带 session"
              % _rid, file=sys.stderr)
    else:
        slot = session_slot(active, run_id=_rid)
        if not slot:
            emit({"ok": False, "reason": "no_session",
                  "detail": "所有 TG session 均被占用（租约未释放或 TTL 未到）"})
            return 0
    # 2026-12-14（E612）：`_keep` 判据要的是「这单会在**哪台机器的槽位**上跑」——
    # 远端 lane 的 session slot 是 0（用自带 session），可它的机器有自己的编号
    # （run_id 里的 slotN）；拿 0 去判会让远端自己的 `_keep` 字节永远发不出去。
    # 同时把「调用方是不是本机」告诉 keep 索引：远端没上报时不许回落控制面目录（E587）。
    _kslot = slot or rate_slot_of(0, _rid)
    set_asker_local(not _is_ext)
    # E174：慢号不许领「它算不完」的大文件。
    # 单会话模式下每条 lane 绑定一个账号，0.06MB/s 的号领到 3.5–5.4GB 的集
    # 就必然撞 timeout（E171：11 小时白烧 + 11 集源站配额）。
    # PC bot has its own bot session pool and home-network egress.  Its worker
    # must not inherit node2's slot5 slow-rate sample (0.10MB/s), which was
    # shrinking every PC fill job to ~0.48GB and starving the channel.
    # Measured throughput must still cap explicit disk/slow-slot limits.
    # --max-size-gb is an upper bound; it must not bypass the rate gate.
    # PC remains exempt because it has an independent bot session and egress.
    if not _pc_independent:
        # E571：外部 lane 的 slot 是 0（用自带 session），但账号有号 —— 量速按
        # run_id 里的 slotN 查池表，否则「0 号没有样本」会让整段限流被跳过。
        _gate_s = rate_slot_of(slot, _rid)
        _mb = lane_rate_mbps(_gate_s)
        _lim = rate_limited_max_gb(a.max_size_gb, _mb)
        _verdict = gate_verdict(_lim, a.max_size_gb, bool(slot))
        if _verdict == "refuse":
            # E234（2026-11-29 08:05「整单失败×44」）：这个号现在连最小一集都传不完——
            # 领片只会白跑 11 分钟 + 一次整片源站下载，然后记一条整单失败。
            # 所以不领片、不下载、不记失败：租约交回、号进冷却，lane 空转等好号。
            hold_lease(slot, _rid)
            _cooled = cool_pool_slot(slot)
            print("  slot%d 实测 %.3fMB/s：%ss 预算内跑不完任何条目（<%.2fGB）"
                  " → 不领片，冷却%s"
                  % (slot, _mb, os.getenv("EMBYTG_LANE_UPLOAD_BUDGET_SEC", "6000"),
                     MIN_VIABLE_JOB_GB, "已记" if _cooled else "写入失败"),
                  file=sys.stderr, flush=True)
            emit({"ok": False, "reason": "session_too_slow", "lane": a.lane,
                  "detail": "slot%d %.3fMB/s × %ss 预算 < 最小可领 %.2fGB"
                            % (slot, _mb,
                               os.getenv("EMBYTG_LANE_UPLOAD_BUDGET_SEC", "6000"),
                               MIN_VIABLE_JOB_GB)})
            return 0
        if _verdict == "cap":
            print("  单集上限 %.2fGB → %.2fGB（slot%s 实测 %.2fMB/s × %ss 上传预算）"
                  % (a.max_size_gb, _lim, _gate_s, _mb,
                     os.getenv("EMBYTG_LANE_UPLOAD_BUDGET_SEC", "6000")),
                  file=sys.stderr, flush=True)
            # E574（2026-12-13）：**upgrade 车道不许被压到「连一集 4K 都装不下」。**
            # 这条车道的任务就是大文件；上限低于 UPGRADE_MIN_CAP_GB 时，后面 100% 会
            # 把所有候选按 too_big 拒掉（实测 slot2 0.06MB/s → 0.35GB → 整晚 0 产出，
            # 10 条/轮 × 4 源的白探还烧源站配额）。与 refuse 同款处置：交回租约、
            # 号进冷却，本轮不领片；号变快（3h 后样本过期重测）自动回到池子。
            try:
                _up_floor = float(os.getenv("UPGRADE_MIN_CAP_GB", "1.0") or 0)
            except (TypeError, ValueError):
                _up_floor = 1.0
            if (a.lane.startswith("upgrade") and slot and _up_floor > 0
                    and float(_lim) < _up_floor):
                hold_lease(slot, _rid)
                # Upgrade is intentionally skipped because this lane cannot carry
                # a >=1GB replacement, but that is not a fresh upload failure.
                # Keep the measured slot available for fill's small-file cap;
                # cooling here starved slot2 even though fill could still work.
                print("  upgrade 需要单集 ≥%.2fGB，slot%d 上限只有 %.2fGB → 只让出 upgrade，不冷却账号"
                      % (_up_floor, slot, float(_lim)),
                      file=sys.stderr, flush=True)
                emit({"ok": False, "reason": "session_too_slow", "lane": a.lane,
                      "detail": "upgrade_floor slot%d cap=%.2fGB < %.2fGB"
                                % (slot, float(_lim), _up_floor)})
                return 0
            a.max_size_gb = _lim
            max_bytes = int(_lim * 1e9)
        elif _lim is not None and _lim <= 0 and not slot:
            # E571：外部 lane 的池样本按「槽号」索引，而同一槽号在不同机器上未必是
            # 同一个号（BACKLOG 里 kk 抢 slot5 就是现成的例子）。拿别人的慢样本把
            # 一个活 lane 判死＝新造一种饿死，所以外部 lane **只压小、不判死**：
            # 照常领片，靠它自己的 ETA/僵死闸收尾。
            print("  slot%s 实测 %.3fMB/s：外部 lane 只压小不判死"
                  "（样本可能与本机同号不同号），本轮不设上限"
                  % (_gate_s or "?", _mb), file=sys.stderr, flush=True)

    # 2026-12-10（E457）：**磁盘预算只是「上限的上限」。**
    # run_one.sh 领单前算过本机可用空间（剩余 + 自己的暂存 - 8G 余量），
    # 这里再与吞吐/时段上限取小。绝不能把磁盘值塞进 --max-size-gb：
    # 那会把 _size_explicit 置真，跳过上面 E174 的吞吐限流 ——
    # 0.2MB/s 的号会按「磁盘够」去领 15G 的片，白烧一整轮。
    _before_cap = a.max_size_gb
    _new_cap = apply_disk_cap(a.max_size_gb, getattr(a, "disk_cap_gb", None))
    if _new_cap is not None and _new_cap != _before_cap:
        print("  单集上限 %.2fGB → %.2fGB（本机磁盘可用，E457）"
              % (_before_cap, _new_cap), file=sys.stderr, flush=True)
        a.max_size_gb = _new_cap
        max_bytes = int(_new_cap * 1e9)

    # 2026-12-11（E472）：**今日出口余量也是上限的上限。**
    # run_one 把 budget_gate 的 claim_cap_gb（已扣本机在飞 claim）传进来；
    # 闸门只在两次任务之间问一次，不在这里压一下的话，这一单的出口字节
    # 会直接顶穿余量（12-10 20:24 之后越过日上限的就是这一类）。
    _before_b = a.max_size_gb
    _new_b = apply_budget_cap(a.max_size_gb, getattr(a, "budget_cap_gb", None))
    if _new_b is not None and _new_b != _before_b:
        print("  单集上限 %.2fGB → %.2fGB（本机出口今日余量扣在飞，E472）"
              % (_before_b, _new_b), file=sys.stderr, flush=True)
        a.max_size_gb = _new_b
        max_bytes = int(_new_b * 1e9)

    # 2026-11-14（E075 修正）：拿到租约后，**任何非成功领片的出口都必须归还**，
    # 否则一次 NOJOB 就把唯一的 session 锁死 3 小时，整条链路停摆。
    # 成功领片时租约随 claim 走，由 gha_cancel/gha_finish 在收尾时归还。
    hold_lease(slot, _rid)
    stage("lease_held")
    # 2026-11-14：先把「点名源当前可用」的条目排到最前。
    # 起因：加了 hint_source_busy 短路后，一轮 30 次尝试里 24 次是"源不可用"直接跳过——
    # 便宜但没产出。队列 6000 条散在 9 个源上，而节流时只有 1-2 个源可用，
    # 随机顺序撞中率约 1/9。按可用源排序后，30 次尝试全部落在可用源上。
    # 2026-11-14（第二版）：**反过来问** ——“队列里有活的源，哪些可用”。
    # 第一版先问“哪些源可用”再拿结果去排队列，实测撞上了这个坑：
    # 轮转只返回 goemby.entertang.work 一个源，而它在队列里条目数为 **0**
    # （目录只有 200 部、新增 11 部没进最终 6000），
    # 于是 30 次尝试全部 hint_source_busy，一次活也接不到。
    # 现在：先取队列里实际存在的点名源，在这个子集里让预算/轮转选；
    # 选不出来才回退到全量源（保底）。
    # ……而且必须是"还有**未冷却**条目"的源。
    # 上一版只筛"队列里有条目"的源，结果选中一个只有 18 条、
    # 而且全在冷却中的源（它“用量最少”所以总被选中）→
    # 每轮一进来就撞空，五条 lane 集体停摆（实测近 15 分钟 0 集，
    # 而配额只用了 43%）。这是个死锁：越没用的源越容易被选，
    # 而它没活就越不会被用。
    _hot = new_done_hot_set()
    # 2026-11-14（第十版）：**先把冷却中的条目踢出循环**。
    # 实测 07:41 那轮：attempts=30，skip={'cooldown':29,'hint_fetch_failed':1}。
    # 游标恰好停在一段连续停泊区，30 次尝试全撞在冷却条目上 ——
    # 而队列里实际还有 5283 条可用。
    # 冷却条目对 try_new 是免费的，但它们把尝试次数吃光了，
    # 等于用 30 次机会去证明"这一段都在冷却"。直接过滤掉。
    # 2026-11-14（E074）：按集失败退避 —— 下不动的集别反复喂给 lane。
    # A complete local _keep file is already downloaded; it must bypass this
    # source-failure cooldown or the ready buffer can never be uploaded.
    _keep_cooldown_eps = keep_resident_eps(slot=_kslot) if a.lane == 'fill' and keep_allowed(_kslot) else set()
    _epbad = GS.episode_blocked_set()
    _forced_fill_keys = {key for key, state in controls.items()
                         if state.get('action') == 'fill' and ':' in str(key)} if _qkind == 'fill' else set()
    if _epbad:
        _before = len(items)
        items = [x for x in items
                 if str(x.get("key") or x.get("video_id")) not in _epbad
                 or item_keep_eps(x, _keep_cooldown_eps)
                 or any(f"{x.get('tmdb')}:{x.get('season')}:{ep}" in _forced_fill_keys
                        for ep in x.get('missing') or [])]
        if len(items) != _before and os.environ.get("GHA_DEBUG"):
            print("[ep_backoff] 过滤 %d 条长冷却集" % (_before - len(items)))
    # 2026-11-23：**先打好源。** 队列里 emos 1050 条（今日 2/300）、
    # bangumi 268 条（今日 74/287）。按原顺序试 = 把重试次数全烧在死源上，
    # 然后报 no_job。命中率排序让有限的重试次数先落在能出片的源上。
    _rate = {}
    try:
        _rate = GS.source_success_rate()
    except Exception:                                      # noqa: BLE001
        _rate = {}
    if _rate and items:
        # 2026-11-28（E229）：**人工核验过的主力源要有产出下限。**
        # source_success_rate() 按当日 ok 算，lite 刚修好、ok=0 → rate=0
        # → 1400 条永远排在 4000 条的最后，一次都轮不到（日切后 day 仍是 0）。
        # 给 config/source_priority.json 的 _verified_top 一个按优先级缩放的
        # rate 下限（110 → 0.92、100 → 0.83），主力之间仍有明确先后。
        _vp, _vtop = {}, []
        try:
            _vp = json.load(open(os.path.join(os.path.dirname(os.path.abspath(__file__)),
                                              "config", "source_priority.json"), encoding="utf-8"))
            _vtop = [str(x) for x in (_vp.get("_verified_top") or [])]
        except Exception:                                   # noqa: BLE001
            _vp, _vtop = {}, []
        if _vtop:
            _rate = dict(_rate)
            for _l in _vtop:
                try:
                    _pr = float(_vp.get(_l) or 0)
                except (TypeError, ValueError):
                    _pr = 0.0
                _fl = float(os.environ.get("VERIFIED_RATE_FLOOR") or min(0.95, _pr / 120.0))
                _rate[_l] = max(float(_rate.get(_l) or 0.0), _fl)
        items = sorted(items, key=lambda x: -_rate.get(str(x.get("source_label")), 0.5))

    _kall = keep_resident_eps(slot=_kslot) if a.lane == "fill" and keep_allowed(_kslot) else set()
    if _hot:
        # E488：过滤之前先撤销「前提已失效」的停泊（no_tmdb 但条目已有 tmdb），
        # 让队列口径与日报口径一起回到真实值；仍然成立的停泊一条不动。
        _unparked = unpark_premise_dead(items, _hot)
        if _unparked:
            _hot = new_done_hot_set()
        # 2026-11-15：fill/upgrade 条目没有 video_id，以前这里读 None → 永远不进
        # 冷却过滤 → 陈旧的 fill item 每轮都被重新探测。改走 item_cool_key()。
        # 2026-12-13：`_keep` 里有整集字节的条目**不受停泊限制** —— 它不需要源站，
        # 只缺一次上传；而它之所以被停泊，往往正是那次失败（no_source/无源冷却）。
        # 不做这个豁免，刚下好的字节永远轮不到被传。
        # Keep a new-lane item whose source hint has an active source-level
        # failure record.  It must reach the persistent-hint fallback below.
        # Ordinary parked hints remain filtered exactly as before.
        def _keep_persistent_hint(item):
            if a.lane not in ("new", "new2", "new3", "new4", "new5"):
                return False
            label = str(item.get("source_label") or "")
            return bool(label) and _hint_source_has_persistent_failure(label)

        items = [x for x in items
                 if not item_parked(x, _hot)
                 or item_keep_eps(x, _kall)
                 or _keep_persistent_hint(x)]
        # 2026-12-13：fill 里「每一集都在按集冷却」的死条目直接跳过，
        # 否则同一批条目每轮重走，attempts 被吃光 → 全 lane 空转。
        if a.lane == "fill":
            _before = len(items)
            # 注意：`_keep` 里有整集字节的条目**不许**被这条跳过 —— 它们的集
            # 大多已经被失败冷却了（正是失败才留下字节），但它们不需要源站，
            # 只需要一次上传。否则刚下好的 4GB 永远送不上去。
            items = [x for x in items
                     if (not item_all_eps_cooled(x, _hot)
                         or item_keep_eps(x, _kall)
                         or any(f"{x.get('tmdb')}:{x.get('season')}:{ep}" in _forced_fill_keys
                                for ep in x.get('missing') or []))]
            if len(items) < _before:
                print("fill: 跳过 %d 条全集冷却的条目（剩 %d 条可尝试）"
                      % (_before - len(items), len(items)), file=sys.stderr, flush=True)
        # 2026-12-13：new 一部剧一部来 —— 只从「正在补的那部剧」里领。
        if a.lane in ("new", "new2"):
            items = _apply_series_lock(items)
        if not items:
            save_sweep(priority_path(a.lane, a.run_id), set())
            emit({"ok": False, "reason": "no_job", "lane": a.lane,
                  "detail": "all_cooldown:%d" % len(_hot)})
            return 0
    # A queue source_label is a discovery hint.  Keep ordinary hints bound to
    # their source, but allow a hint with active source-level failure evidence
    # to enter try_new so it can search healthy sources with hint=(None,None).
    # This is deliberately computed before _allowed_now is applied because a
    # queue containing only a dead hinted source otherwise becomes no_job before
    # the fallback path can run.
    _persistent_hint_labels = set()
    _persistent_hint_items = []
    if _qkind == "new":
        for _item in items:
            _label = str(_item.get("source_label") or "")
            if _label and _hint_source_has_persistent_failure(_label):
                _persistent_hint_labels.add(_label)
                _persistent_hint_items.append(_item)
    _qsrc = sorted({x.get("source_label") for x in items
                    if x.get("source_label")
                    and not item_parked(x, _hot)})
    if not _qsrc:
        _qsrc = sorted({x.get("source_label") for x in items if x.get("source_label")})
    try:
        # PC bot has an independent egress.  Do not let Oracle's source lease
        # rotation turn its entire queue into source_budget; source-level
        # failures and candidate validation still run below.
        _allowed_now = (list(_qsrc) if _pc_independent and _qsrc else
                        GS.eligible_sources(_qsrc, leased, load=leased_load)
                        if _qsrc else [])
    except Exception:                                            # noqa: BLE001
        _allowed_now = []
    if _qsrc and not _allowed_now and _persistent_hint_items:
        # The hint source is unavailable, so derive a healthy global source
        # order for only these persistent-hint items.  Ordinary hints remain
        # filtered out and cannot silently switch identity to another source.
        try:
            _global_labels = sorted(SG.Guard(verbose=False).states)
            if a.source_allow:
                _allow = {x.strip() for x in a.source_allow.split(",") if x.strip()}
                _global_labels = [x for x in _global_labels if x in _allow]
            _global_allowed = (list(_global_labels) if _pc_independent
                               else GS.eligible_sources(_global_labels, leased,
                                                        load=leased_load))
        except Exception:
            _global_allowed = []
        if _global_allowed:
            _allowed_now = _global_allowed
            items = list(_persistent_hint_items)
            _qsrc = sorted({str(x.get("source_label") or "")
                            for x in items if x.get("source_label")})
    # 2026-11-14：**不要回退到全量源**。
    # 旧行为：_qsrc 的槽位关着 → 回退到全量源 → 轮转选中
    # goemby（队列里 **0 条**）→ 排序后第一条就不匹配 → break
    # → `attempts=0` 的 no_job。看起来像"没活干"，实际是"选中了一个没有任何条目的源"。
    # 有活的源都被限制时，诚实的答案就是 source_budget。
    if _qsrc and not _allowed_now:
        # 2026-11-14：**跨分片兜底**。
        # 分片是为了把队列分给五条 lane，但它把每条 lane 限在 1/3 的条目上。
        # 实测：本分片里只有 chapanda（127/105 满）和 ct（burst 61/60 满）等 4 个源全被卡，
        # 而另两个分片里 ok=10 的 39.96 和 lite 反而闲着 ——
        # 于是 lane 一分钟一次的重试全是空的（实测 40 分钟 0 集）。
        # 分片只是分工，不该让 lane 饿死；并行安全由 claim + state_key 保证，不靠分片。
        _qsrc_all = sorted({x.get("source_label") for x in _unsharded
                            if x.get("source_label")
                            and not item_parked(x, _hot)})
        _allowed_now = GS.eligible_sources(_qsrc_all, leased, load=leased_load)
        if _allowed_now:
            items = _unsharded
            print("  本分片源全部不可用，跨分片兜底到 %s"
                  % ",".join(_allowed_now), file=sys.stderr, flush=True)
    sources_throttled = bool(_qsrc and not _allowed_now)
    if sources_throttled:
        resident_items = []
        for item in items:
            episodes = item_keep_eps(item, _kall)
            if episodes:
                resident_items.append(dict(item, missing=sorted(episodes)))
        items = resident_items
        if not items:
            emit({"ok": False, "reason": "source_budget", "lane": a.lane,
                  "detail": "queue_sources_throttled:%d" % len(_qsrc)})
            return 0
        available_labels = []
    _aset = set(_allowed_now)
    _skip_labels = set()          # 本轮升级为源级失败的源（预检连败），后续条目直接跳过
    # 本轮每源预检「不是视频」的连败计数；封顶逻辑与理由见 _note_preflight_run_skip。
    _run_pf_fail = {}
    if _aset:
        # E508：先按「点名源可用」排，再在可用集合内把**同源已有在飞 claim** 的条目降到队尾。
        # 理由与红线见 order_by_source_affinity 的 docstring（排序不是互斥，剩一个源时不变）。
        # 回滚开关：GHA_SOURCE_AFFINITY=0 退回旧的两档排序（不重启 lane，下一轮即生效）。
        if os.environ.get("GHA_SOURCE_AFFINITY", "1") == "0":
            items = sorted(items, key=lambda _x: 0 if _x.get("source_label") in _aset else 1)
        else:
            _dem = affinity_demoted(items, _aset, leased_load)
            items = order_by_source_affinity(items, _aset, leased_load)
            if _dem:
                _busy = {k: v for k, v in (leased_load or {}).items() if v}
                print("  同源在飞降权 %d 条（%s）" % (
                    _dem, ",".join("%s×%d" % (k, v) for k, v in sorted(_busy.items()))),
                    file=sys.stderr, flush=True)
    # 2026-12-13：**`_keep` 里的集必须先过源闸门。** 它们根本不需要源站 ——
    # 字节已经在本地，只缺一次上传。而下面的循环对「source_label 不在本轮可用源」的
    # 条目直接 break，这些集（源还限着流）就永远排不到。提到最前并放行。
    # 2026-12-14（E612）：字节在**提问方那台机器**上（否侧远端 lane 的 `_keep` 永远
    # 进不了优先队列，E587 ①）。清单由 run_one `--keep-b64` 上报，`keep_allowed`
    # 已经是「这台机器上报了字节」，不再按 is_external_run 一刀切。
    if _kall:
        _kfirst = [x for x in items if item_keep_eps(x, _kall)]
        if _kfirst:
            items = _kfirst + [x for x in items if x not in _kfirst]
            print("fill: _keep 代传优先 %d 条（本机已有整集字节）"
                  % len(_kfirst), file=sys.stderr, flush=True)
    sweep_path = None
    partial = False
    if a.lane in ('fill', 'upgrade', 'upgrade2'):
        if a.lane == 'fill':
            items = list(fill_batches(items, a.max_eps_scan, _hot, _kall, _forced_fill_keys))
        else:
            items = [item for item in items if upgrade_cool_key(item) not in _hot]
        sweep_path = priority_path(a.lane, _rid)
        forced_items = [item for item in items
                        if str(item.get('tmdb')) in _series_priority_targets
                        or any(f"{item.get('tmdb')}:{item.get('season')}:{ep}" in _forced_fill_keys
                               for ep in item.get('missing') or [])]
        # Save the already-batched resident candidates before the fairness
        # marker is applied.  Re-reading the queue file here would race its
        # atomic rebuild and could reintroduce stale, unfiltered entries.
        _keep_candidates = list(items) if _kall else []
        if a.lane == 'fill' and _kslot:
            # Slow Telegram accounts finish more tasks if they claim a fitting
            # episode first. Keep fast lanes on the normal queue order.
            _fill_rate = lane_rate_mbps(_kslot)
            if 0 < _fill_rate < 0.5:
                items = order_fill_for_size(items, max_bytes, _kall,
                                            _forced_fill_keys,
                                            _series_priority_targets)
        items, sweep_keys, seen = sweep_pending(items, sweep_path, max_bytes)
        # A complete local _keep file is already downloaded and only needs
        # Telegram upload.  It must bypass the per-worker fairness marker:
        # the marker may have been written before the file was staged, and
        # retaining it would make the ready buffer report stocked forever
        # while no runner can consume it.
        if _keep_candidates:
            _keep_items = [x for x in _keep_candidates if item_keep_eps(x, _kall)]
            _keep_keys = {sweep_key(x) for x in _keep_items}
            if _keep_keys:
                _keep_ids = {sweep_key(x) for x in _keep_items}
                # Put ready bytes at the front.  Appending them after the
                # unscanned queue defeats the bypass because max_attempts is
                # consumed by those ordinary candidates first.
                items = _keep_items + [x for x in items
                                       if sweep_key(x) not in _keep_ids]
                seen.difference_update(_keep_keys)
                print("fill: _keep 条目绕过旧公平标记 %d 条" % len(_keep_keys),
                      file=sys.stderr, flush=True)
        if forced_items:
            forced_ids = {id(item) for item in forced_items}
            items = forced_items + [item for item in items if id(item) not in forced_ids]
    attempts = 0
    # 2026-11-14：no_job 只告诉我们“试了 N 条都跳过”，不告诉为什么。
    # 排查时只能猜（cooldown？series_active？no_source？）。
    # 这里记一份直方图随 no_job 一起输出。
    skip_reasons = {}
    items = catalog_controls.prioritize(items, controls, lambda item:
        (str(item.get('tmdb')) in _series_priority_targets
         or not _aset or item.get('source_label') in _aset or item_keep_eps(item, _kall)))
    if sweep_path:
        # Sweep markers are per-worker fairness state. The old fixed cap of 12
        # made a slow remote slot stop after twelve stale/no-source entries,
        # although run_one requested 120 attempts. Keep the caller's limit,
        # with a safety ceiling for malformed calls.
        try:
            a.max_attempts = min(max(1, int(a.max_attempts)),
                                 int(os.environ.get("GHA_SWEEP_MAX_ATTEMPTS", "120")))
        except (TypeError, ValueError):
            a.max_attempts = 120
        save_cursor(a.lane, (start + a.max_attempts) % queue_length)
    for item in items:
        # 2026-11-14：已按"点名源是否可用"排序。撞到第一个不匹配的就停 ——
        # 继续往下试只会得到 hint_source_busy 或 no_source，前者白耗循环，
        # 后者更坏：会把**真实存在的剧**误判成 no_source_probe 冷藏 2-4 天。
        # （实测：拿 12 个条目直接走 hint+max_hosts=1，12/12 全部取得集，
        #   平均 50 集/部 —— 说明 hint 本身可靠，失败都是"拿了错的源去试"造成的。）
        if item.get("source_label") in _skip_labels:
            continue
        _persistent_hint_item = (
            _qkind == "new"
            and str(item.get("source_label") or "") in _persistent_hint_labels
        )
        if (_aset and item.get("source_label") not in _aset
                and not item_keep_eps(item, _kall)
                and not _persistent_hint_item):
            if not sweep_path:
                continue
            if item.get('source_label'):
                continue
        if attempts >= a.max_attempts:
            partial = bool(sweep_path)
            break
        # Keep the full fairness scan for slow slots as well.  A fixed
        # 20-attempt cutoff for caps below 0.6GB starved slot4 (and previously
        # slot3/5): the queue's first 20 entries were mostly no-source, so the
        # slot never reached a small executable episode.  The real byte cap
        # still protects the slow account; only the premature scan cutoff is
        # removed.
        if sweep_path:
            item['_retry_size'] = None
        # 2026-11-14（E088）：预算/租约类跳过不消耗尝试次数。
        # 原来 `attempts += 1` 打在 try_* 之前，实测一轮 10 次机会里 9 次被
        # hint_fetch_failed / hint_source_busy 吃掉（6h 内 81 条），
        # 队列里**真有货**的条目一次都没轮到就 return 0，白跑一轮。
        # 只统计「真发起源站请求」的条目：下面的 why 若属于未发请求的早退，
        # 记账时退票（见 finally）。
        skip_charge = False
        discovered_at = int(time.time())
        try:
            if a.lane == "fill":
                job = try_fill(item, available_labels, leased, min_bytes, max_bytes,
                               a.run_id, store_ch, store_channels, slot,
                               a.max_eps_scan, leased_load=leased_load,
                               keep_slot=_kslot)
            elif a.lane in ("upgrade", "upgrade2"):
                job = try_upgrade(item, available_labels, leased, min_bytes, max_bytes,
                                  a.run_id, store_ch, store_channels, slot,
                                  lane=a.lane, leased_load=leased_load)
            else:
                job, why = try_new(item, available_labels, leased, min_bytes, max_bytes,
                                   a.run_id, store_ch, store_channels, slot, a.lane,
                                   leased_load=leased_load, active=active,
                                   allowed=_allowed_now)
                if not job and why:
                    if why in CHARGE_FREE_WHY:
                        skip_charge = True
                    skip_reasons[why] = skip_reasons.get(why, 0) + 1
                    print("new: %s %s" % (item.get("series", "")[:30], why),
                          file=sys.stderr)
        except TooBig as e:
            if sweep_path and e.actual_gb > 0:
                size = round(e.actual_gb * 1e9)
                remember_retry_size(item, size)
            # M80：实测超上限不是源坏，也不是这一集坏 —— 只换号/等余量。
            # 不调 record_source_failure（会冻好源）、不调 record_preflight_failure
            # （会冻这一集 1~30 天）。skip_charge 保持 False：预检请求确实花掉了。
            skip_reasons["oversize_after_probe"] = \
                skip_reasons.get("oversize_after_probe", 0) + 1
            print("oversize after probe %s: %s S%02dE%02d（%.2fGB > %.2fGB）"
                  % (e.label[:60], item.get("series", "")[:24],
                     int(item.get("season") or 0), int(item.get("ep") or 0),
                     e.actual_gb, e.cap_gb), file=sys.stderr, flush=True)
            continue
        except BadSource as e:
            skip_reasons["preflight_failed"] = skip_reasons.get("preflight_failed", 0) + 1
            print("source preflight rejected %s: %s" % (
                e.label[:80], e.reason), file=sys.stderr)
            _escalated = True
            try:
                if str(e.reason).startswith("source_preflight_not_video"):
                    # 2026-12-10（自省）：预检「不是视频」是**条目级**缺陷 ——
                    # 退避这一集（state_key），源只在连续 N 次预检失败且期间
                    # 零成功下载时才升级冷却。一个坏文件不该让整源停摆。
                    _consec, _escalated = GS.record_preflight_failure(
                        e.label, e.key or item.get("video_id") or "", e.reason)
                    print("source preflight item-level source=%s consec=%d escalated=%s"
                          % (e.label[:60], _consec, _escalated), file=sys.stderr)
                else:
                    if str(e.reason).startswith("source_busy"):
                        # E522（2026-12-12）：429 concurrency_limit 是**我们自己的并发额度
                        # 占满**（lite 一个用户同时几路 stream），既不是这一集缺片，也不是
                        # 源坏了。落源级 10~30 分钟冷却会打死最好用的源；落集级更是 1~30 天
                        # 的错误账。只在本轮跳过它：同轮余下条目换别的源，下一轮自然回到候选。
                        print("source busy(429) 本轮跳过 source=%s key=%s"
                              % (e.label[:60], (e.key or "")[:60]), file=sys.stderr)
                    else:
                        GS.record_source_failure(e.label, e.reason)
                _skip_labels, _allowed_now, _run_skipped = _note_preflight_run_skip(
                    e.label, e.reason, _escalated, _run_pf_fail,
                    _skip_labels, _allowed_now)
                if _run_skipped:
                    print("source preflight run-local skip source=%s"
                          "（本轮第 %d 次不是视频，余下条目不再试它）"
                          % (e.label[:60], _run_pf_fail.get(e.label, 0)),
                          file=sys.stderr)
            except Exception as record_error:              # noqa: BLE001
                print("source failure record failed: %s" % (
                    str(record_error)[:160]), file=sys.stderr)
            if _escalated:
                available_labels = [
                    label for label in available_labels if label != e.label]
                _aset.discard(e.label)
                _skip_labels.add(e.label)
            continue
        except Exception as e:                             # noqa: BLE001
            skip_reasons["parse_error"] = skip_reasons.get("parse_error", 0) + 1
            print("lane=%s 解析失败 %s: %s" % (
                a.lane, item.get("series", "")[:30], str(e)[:160]), file=sys.stderr)
            continue
        finally:
            if sweep_path:
                threshold = item.pop('_retry_size', None)
                key = sweep_keys[id(item)]
                seen.add(f'{key}:{threshold}' if threshold and threshold > max_bytes else key)
            # 被 try_new 在**未发请求阶段**提前返回的（cooldown / series_active /
            # no_missing / hint_source_busy / hint_fetch_failed）不计入
            # --max-attempts（默认 10）：实测 6h 内 81 条这类空跳把整轮名额吃光，
            # 队列里真有货的条目一次都没轮到。
            if not skip_charge:
                attempts += 1
        if not job:
            if a.lane in ("fill", "upgrade", "upgrade2"):
                skip_reasons["no_candidate"] = skip_reasons.get("no_candidate", 0) + 1
            continue
        if active_job_duplicate(job, active):
            skip_reasons["active_duplicate"] = skip_reasons.get("active_duplicate", 0) + 1
            print("active duplicate skipped %s S%02dE%02d" % (
                job.get("series", "")[:30], int(job.get("season", 0)),
                int(job.get("ep", 0))), file=sys.stderr)
            continue
        # 2026-11-14（E074 修正）：队列路径的过滤拦不住**搜索补缺**——
        # new2/new3 这类是实时搜源站生成 job，不经过 items 列表。
        # 所以必须在落 claim 前最后拦一次，否则下不动的集会无限重领。
        _jk = str(job.get("key") or job.get("video_id"))
        # 2026-12-12（E516）：按集冷却的键有两种历史格式（state_key / fill-ep），
        # 原始字符串比对只认「写它的人用的那一种」——fill 写的 206 条在 new 车道上
        # 永远匹配不到，同一集照样被领走。先按原文精确判，再按 (tmdb,s,e) 归一判。
        _manual_fill = (a.lane == 'fill' and
                        f"{job.get('tmdb')}:{job.get('season')}:{job.get('ep')}" in _forced_fill_keys)
        # A local _keep job has already paid the source download cost and
        # needs only upload.  Source failure backoff must not discard it at
        # this final gate; otherwise it is filtered after make_keep_job has
        # explicitly selected it.
        if not job.get("from_keep") and not _manual_fill and (_jk in GS.episode_blocked_set() or GS.episode_blocked_canonical(_jk)):
            skip_reasons["ep_backoff"] = skip_reasons.get("ep_backoff", 0) + 1
            continue
        # 2026-11-15：**落 claim 前最后一道闸 —— TMDB 锚点必须真实存在。**
        # 坏锚点是「死循环级」故障：NFO 永远补不出来 → 收尾永远 FAIL →
        # claim 永远不释放（实测 slot1 烧了一整晚 144 轮）。
        # 这里拦下来，代价是一次 HTTP 请求；放过去，代价是 1.4GB 下载 + 一条 lane 卡死。
        _tv = tmdb_id_valid(job.get("tmdb"), job_tmdb_kind(job))
        if _tv is False:
            skip_reasons["bad_tmdb"] = skip_reasons.get("bad_tmdb", 0) + 1
            print("claim rejected: tmdb id 不存在 %s (%s) %s S%02dE%02d"
                  % (job.get("tmdb"), job_tmdb_kind(job), job.get("series", "")[:24],
                     int(job.get("season") or 0), int(job.get("ep") or 0)),
                  file=sys.stderr)
            try:
                mark_new_done(item_cool_key(item) or "bad_tmdb:%s" % job.get("tmdb"),
                              days=7, reason="tmdb_404")
            except Exception:                              # noqa: BLE001
                pass
            continue
        # 条目级 claim：同一集只能被一个节点领走，不同节点领不同集。
        # 没有这一层，多节点只是排队（claim 文件按 lane 分，同 lane 只能一个）。
        # 2026-11-20：**不健康 worker 只能低调重试，不能持续烧配额。**
        # 实测 PC(slot5) 成功率 37%、slot1 连续失败 5 次，都是 upload_failed：
        # 每次都先下完整个文件再传失败，白白消耗源站配额。
        # 规则：判为不健康的 worker，距上次尝试 ≥10 分钟才允许再试一次（探活），
        # 连续成功会自然恢复（consec_fail 归零）。
        import re as _re_w
        _slot_m = _re_w.search(r"slot(\d+)", str(job.get("run_id") or a.run_id or ""))
        _worker = os.environ.get("EMBYTG_WORKER") or (
            "slot%s" % _slot_m.group(1) if _slot_m else "local")
        if os.environ.get("EMBYTG_HOST"):
            _worker = "%s:%s" % (os.environ["EMBYTG_HOST"], _worker)
        try:
            if os.environ.get("EMBYTG_IGNORE_HEALTH") != "1":
                _h = _health.get(_worker) or {}
                _keep_probe = bool(job.get("from_keep") or
                                   str(job.get("source_label") or "") == "local_keep")
                if _h and not _h.get("healthy", True) and not _keep_probe:
                    if time.time() - int(_h.get("last_ts") or 0) < 600:
                        emit({"ok": False, "reason": "worker_probation",
                              "worker": _worker,
                              "detail": "成功率 %.0f%%，10 分钟后才允许再试"
                                        % (_h.get("rate", 0) * 100)})
                        return 0
        except Exception:                                     # noqa: BLE001
            pass
        _wkey = GS.item_key(job)      # 去画质后缀，同集不同画质也算同一个 item
        # worker 身份：优先环境变量，其次从 run_id 里的 slotN 推断。
        # PC 的远程调用不会传 EMBYTG_WORKER，但它的 run_id 一定含 slot5，
        # 这样不依赖对方改脚本也能正确归属（用户 2026-11-20 反馈）。
        if catalog_controls.worker_paused(_worker):
            emit({'ok': False, 'reason': 'worker_paused', 'worker': _worker})
            return 0
        if not GS.claim_item(_wkey, _worker, ttl=a.claim_ttl,
                             run_id=job.get("run_id") or a.run_id):
            skip_reasons["claim_taken"] = skip_reasons.get("claim_taken", 0) + 1
            continue
        # M80：把本轮生效的单集上限落进 claim。下次不必再靠车道日志反推
        # 「1.20GB 上限为什么会建出 5.78GB 的单」——claim 上就写着 cap_gb。
        job.setdefault("cap_gb", round(float(a.max_size_gb), 3))
        if sweep_path:
            save_sweep(sweep_path, set())
        write_claim(a.lane, job, discovered_at, worker=_worker)
        mode = "洗版" if job.get("upgrade") else ("补缺" if a.lane == "fill" else "新增")
        broadcast("三线领取[%s/%s]：%s S%02dE%02d，画质=%s，源=%s，频道=%s，会话=%s；"
                  "已查 Emby有效季集/state_key/resource/teldrive（任意画质）。" % (
                      a.lane, mode, job["series"][:20], job["season"], job["ep"],
                      job.get("quality"), job["source_label"],
                      job.get("store_channel_id"), job.get("tg_session_slot")))
        clear_held_lease()   # 租约随 claim 走，交给 cancel/finish 归还
        emit({"ok": True, "job": job})
        return 0

    if sweep_path:
        save_sweep(sweep_path, seen if partial else set())
    elif items:
        save_cursor(a.lane, (start + attempts) % len(items))
    reason = "scan_pending" if partial else "source_budget" if sources_throttled else "no_job"
    emit({"ok": False, "reason": reason, "lane": a.lane,
          "attempts": attempts, "skip_reasons": skip_reasons})
    return 0


def _main_guarded():
    """包一层 finally：领片失败/异常时立刻归还 session 租约。

    2026-11-14（E075）：main() 里有几十个 return 0 的出口（no_job、
    source_budget、no_session、paused…）。任何一个出口漏了归还，
    唯一的 TG session 就被锁 3 小时，整条链路停摆 —— 实测出现过。
    在这里统一兜住，比在每个出口手写一次可靠。
    """
    try:
        return main() or 0
    finally:
        release_held_lease()


if __name__ == "__main__":
    sys.exit(_main_guarded())
