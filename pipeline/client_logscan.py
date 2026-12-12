#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""client_logscan.py —— 服务端定时检查**客户端日志**，上传出问题当场发现。

用户原话（2026-12-03）：『最好是客户端的日志服务端定时检查 上传有问题及时发现。』

背景：上传跑在 AWS / PC 上，日志也在那边。甲骨文只看到「今天少了几集」，
看不到「哪个 lane 在上传这一步反复失败」。AWS 上 20:49–21:54 连挂 45 次
ZERO_PROGRESS，就是因为没人去翻客户端的日志。

做法：
  1. 在本机跑 client_probe.py（local）
  2. ssh 到每个远程节点跑同一个脚本，拿回一行 JSON
  3. 按阈值判定，命中就走 alert.py（P0/P1/P2，带去重）
  4. 全量写 logs/client_health.json（最新）+ logs/client_health.jsonl（历史）

判定规则
  node_unreachable   ssh 超时/非 JSON            → P1
  lane_dead          lane 不在跑且 25 分钟没动静  → P1
  upload_fail        窗口内失败 >= 5 次          → P1（带原因分布）
  worker_error       窗口内有新的 worker.err 行   → P1（带最后一句）
  disk_low           回收暂存后仍 < 10G（或 < 2G）→ P1
  disk_staging       当前 < 10G 但全是可回收暂存     → P2
  claim_no_done      领 >= 3 次却 0 次成功（在飞的一单不算）→ P1
  slow               有能力但窗口内 0 成功        → P2
  shipped_error      上报日志里命中错误签名        → P1（每 node 每轮一条）

用法：
  python3 client_logscan.py                # 扫一轮，有问题才告警
  python3 client_logscan.py --window 3600  # 看过去 1 小时
  python3 client_logscan.py --json         # 只打印汇总 JSON
"""
import argparse
import collections
import glob
import gzip
import hashlib
import json
import os
import re
import subprocess
import sys
import time

HERE = os.path.dirname(os.path.abspath(__file__))
PROBE = os.path.join(HERE, "client_probe.py")
# 2026-12-05 E367：远程 acc_perm_check.py 也必须与本机同一版本。
# acc_perm_all.sh 在 AWS 上跑的是 /opt/embytg-runner/acc_perm_check.py，
# 只是「某次手工 scp」的副本；判据一变（离线号降噪）不同步就会回退成
# 老逻辑，slot5/6 又变 failed 单元。这里按 md5 自动对齐，不再靠记得。
REMOTE_FILES = (PROBE, os.path.join(HERE, "acc_perm_check.py"))
OUT = os.path.join(HERE, "logs", "client_health.json")
OUT_H = os.path.join(HERE, "logs", "client_health.jsonl")
# worker_err 的已报水位：size 记到哪，只对**新增内容**报警（E354）
WERR_SEEN = os.path.join(HERE, "logs", ".worker_err_seen.json")
ALERT = os.path.join(HERE, "alert.py")

# 客户端上报的日志落点：<SHIP_DIR>/<host>/<YYYY-MM-DD>/*.gz（client_logship.py 写的）
SHIP_DIR = os.environ.get("EMBYTG_SHIP_DIR", "/opt/embytg/logs/clients")
# 2026-12-12 E524：日志回传停摆要**早于 6h** 被发现。
# 事故链（12-12 03:00）：node_logship 每 30 分钟推一次；那个客户端的
# client_logship.py 消失，ship 停了 3.5 小时。FACTS 的判据是
# 「心跳 - 最后上报 > 6h」，而 client_logscan 的 scan_shipped 只会对着
# 「今日无上报」空目录统计错误签名（扫不到任何东西，也就不产告警）——
# 结果是：客户端日志真空 3.5h，告警 0 条，只有人主动读 FACTS 才发现。
# 判据改成「2×上报周期 + 1×余量」= 90min，并且**变成告警项** ship_stale，
# 不再依赖人肉推断。周期与阈值都可 env 覆盖（不写死两份口径）。
SHIP_PERIOD_S = int(os.environ.get("EMBYTG_SHIP_PERIOD_S", "1800"))
SHIP_STALE_S = int(os.environ.get("EMBYTG_SHIP_STALE_S",
                                  str(SHIP_PERIOD_S * 3)))

# 上报日志里的错误签名：显示名 → 正则。按优先级排列，同一行只算**第一个**命中的
# 签名 —— `UPLOAD_FAILED ... reason=ZERO_PROGRESS` 这种把整条记录算成一个事件，
# 否则一个失败会被三四个签名重复计数，Top3 全是同一件事。
SIGS = (
    ("Traceback", re.compile(r"Traceback \(most recent call last\)")),
    ("UPLOAD_FAILED", re.compile(r"UPLOAD_FAILED")),
    ("ZERO_PROGRESS", re.compile(r"ZERO_PROGRESS")),
    ("FloodWait", re.compile(r"FloodWait|FLOOD_WAIT")),
    # E523（2026-12-12）：429 必须带 HTTP 语义，不能是「裸数字碰巧出现」。
    # 上一轮已修掉 id 里的 429（`DONE 41c-a883-429edc6418a7`），但同一个
    # 「左右不挨字母数字」的写法还有第二个假阳性来源，实测全量客户端日志
    # 8 次裸 429 命中里有 5 次是这种：
    #   `RUN_SUMMARY ... secs=429 mbps=3.91 result=ok` —— 一单跑满 429 秒、
    #   上传成功，被算成「429×1 → P1」，半夜把人的手机叫醒。
    # 429 是 HTTP 状态码：只有带 http/status/code/返回 上下文，或紧跟
    # Too Many / 限流 时才是一条错误；遥测字段（secs=/bytes=/attempts=）
    # 的数字永远不算。
    ("429", re.compile(r"(?:HTTP|status|code|返回|响应)[\s:=]*429(?![\w-])"
                       r"|(?<![\w-])429\s*(?:Too Many|Too many|TooMany|限流|rate.?limit)",
                       re.I)),
    ("send 失败", re.compile(r"send\s*失败")),
    ("read timeout", re.compile(r"read\s*timeout|ReadTimeout|读超时", re.I)),
)
# runner 日志是 "2026-12-03 09:18:55 [slot3] ..."；没有时间戳的行（traceback 续行）沿用上一行
TS_RE = re.compile(r"^(\d{4}-\d{2}-\d{2}[ T]\d{2}:\d{2}:\d{2})")

# 节点表：name → ssh 命令前缀（None = 本机）。
#
# E408（2026-12-07）：不再写死。AWS 退役后这里还在每 15 分钟 ssh 它一次，
# 一条 P1 node_unreachable 全是假的；真正在跑的 node2-qwen（slot4）反而不在
# 任何探针里。真源是 pipeline/config/nodes.json（node_registry 读取），
# 加节点只改那一个文件，本轮扫描就生效。
# PC 仍是「推送式」间歇节点（不在数据面，自己把探针结果 scp 回来）。
NODES = {}
NODE_META = {}
# 间歇节点（不进数据面、不走 ssh 探活）的**名单**只在 config/nodes.json 的
# `intermittent` 段写一次；这里只保留「名字 → ssh 别名」的地址映射（机器地址
# 不是节点名单，2026-12-11 统一口径）。
_EXTRA_SSH_ALIAS = {
    "pc": "pcnode",
}
_EXTRA_NODES = {}
# 间歇节点集合由 load_nodes() 按注册表重建；PC 连不上是常态，不当故障判。
OPTIONAL = set()


def _intermittents():
    """注册表的 intermittent 段；读不出来时退回地址表里的旧名单。

    「配置文件坏了」不能演成「没有间歇节点」（那会让 pc 那一段从此消失，
    看上去像节点被删），也不能演成「所有节点都失联」。
    """
    try:
        import node_registry as _NR
        got = _NR.intermittent()
    except Exception:                                          # noqa: BLE001
        got = []
    if got:
        return got
    return [{"name": n, "ssh_alias": a, "client_dir": n}
            for n, a in _EXTRA_SSH_ALIAS.items()]


def load_nodes():
    """每次扫描重读注册表：加/退役节点不需要改代码、不需要重启。"""
    import node_registry as NR
    NODES.clear()
    NODE_META.clear()
    for n in NR.nodes():
        NODES[n["name"]] = n["ssh"]
        NODE_META[n["name"]] = n
    # 2026-12-11：间歇节点名单来自注册表（加一个就自动生效），地址取别名表。
    _EXTRA_NODES.clear()
    OPTIONAL.clear()
    for _i in _intermittents():
        _alias = _EXTRA_SSH_ALIAS.get(_i["name"]) or _i.get("ssh_alias") or _i["name"]
        _EXTRA_NODES[_i["name"]] = ("ssh -o BatchMode=yes -o ConnectTimeout=6 %s"
                                   % _alias)
        OPTIONAL.add(_i["name"])
    for name, cmd in _EXTRA_NODES.items():
        NODES.setdefault(name, cmd)
        NODE_META.setdefault(name, {"name": name, "local": False, "lanes": [],
                                    "ssh": cmd, "scp": [], "tunnel_port": None})
    # 极端情况下注册表读不出来：至少保留本机，别把「配置文件坏了」伪装成
    # 「所有节点都失联」。
    if "oracle" not in NODES:
        NODES["oracle"] = None
        NODE_META.setdefault("oracle", {"name": "oracle", "local": True,
                                        "lanes": [], "ssh": None, "scp": [],
                                        "tunnel_port": None})


load_nodes()

ZERO_REASONS = ("ZERO", "ZERO_PROGRESS", "ETA", "ETA_TOO_SLOW")
# 2026-12-06（E381）：零进展告警的两处判据修正。
# ① 口径分开：ZERO_PROGRESS 是「一个分片都没落地」（真停摆）；ETA_TOO_SLOW
#    是 slow_slot 按历史吞吐估的领片上限偏大、上传中实测掉速后闸门主动放弃
#    （本轮已落地 2/34 段）。后者是闸门在干活，不是 lane 坏了 —— 混报成
#    「零进展」会把运维引去查限速，而真正要改的是领片上限。
# ② 只看当前连败：failed_since_done 在每次 DONE 时清零（client_probe 提供）。
#    窗口计数只能说「最近出过错」。oracle slot2 12:49 rc=6、12:57 rc=7 之后
#    13:08:20 已成功落片，13:08:40 的扫描仍按窗口 2 次报 P2 —— 那是假告警。
HARD_ZERO_REASONS = ("ZERO", "ZERO_PROGRESS")
ETA_ZERO_MIN = 3           # 纯 ETA 放弃：2 次是正常抖动，连撞 3 次才说明上限估错
# PC 是「想上传就上传」的间歇节点，连不上是常态，不算故障；
# 它要是领了活却没交，用 claims/landings 判定，不用探针。
# OPTIONAL 已改为 load_nodes() 从 config/nodes.json 的 intermittent 段重建
# （2026-12-11：写死 {"pc"} 意味着新增间歇节点要改代码，等于名单有两份）。


def alert(level, code, msg, extra=None):
    cmd = [sys.executable, ALERT, "--level", level, "--code", code, "--msg", msg]
    if extra:
        cmd += ["--json", json.dumps(extra, ensure_ascii=False)]
    try:
        r = subprocess.run(cmd, capture_output=True, text=True, timeout=60)
        return (r.stdout or "").strip().splitlines()[-1] if r.stdout else ""
    except Exception as e:                                  # noqa: BLE001
        return "alert 失败: %s" % e


def ensure_remote_files(cmd_prefix, scp_prefix=None):
    """把 REMOTE_FILES 里每个脚本按 md5 对齐到远程 runner 目录。

    E408：scp 必须沿用节点自己的端口/密钥。旧代码只拿 ssh 命令的最后一段
    （root@127.0.0.1）拼 scp，对 2202 的 node2 会走 22 端口 —— md5 比对用
    ssh（对），推送用 scp（错），结果是「每次都以为推了，其实没推」。
    """
    host = cmd_prefix.split()[-1]
    scp_base = list(scp_prefix or ["scp", "-q", "-o", "BatchMode=yes",
                                   "-o", "ConnectTimeout=10"])
    if scp_base and scp_base[-1].endswith(":"):
        hostpart = scp_base.pop()          # "user@host:"（带端口/密钥的那份）
    else:
        hostpart = "%s:" % host
    # E409：推送失败必须**说出来**。旧代码 `except: pass` + 不看 scp rc，
    # 推送失败后照常跑远端探针，报出来的却是「can't open file … No such file」
    # ——把「控制面推文件失败」伪装成「节点失联」（2026-12-07 15:27 node2-qwen）。
    fails = []
    for path in REMOTE_FILES:
        name = os.path.basename(path)
        remote_path = "/opt/embytg-runner/%s" % name

        def _up_to_date():
            r = subprocess.run(cmd_prefix.split() + ["md5sum %s" % remote_path],
                               capture_output=True, text=True, timeout=60)
            return r.returncode == 0 and local in (r.stdout or "")

        try:
            with open(path, "rb") as fh:
                local = hashlib.md5(fh.read()).hexdigest()
        except Exception as e:                              # noqa: BLE001
            fails.append("%s 本机读取失败: %s" % (name, str(e)[:80]))
            continue
        if _up_to_date():
            continue
        err = ""
        for _ in (0, 1):                                    # 一次重试：1702 隧道偶发抖动
            try:
                s = subprocess.run(scp_base + [path, hostpart + remote_path],
                                   capture_output=True, text=True, timeout=90)
                if s.returncode == 0 and _up_to_date():
                    err = ""
                    break
                err = ((s.stderr or "").strip().splitlines() or
                       ["scp rc=%s" % s.returncode])[-1][:120]
            except Exception as e:                          # noqa: BLE001
                err = str(e)[:120]
                if not str(e).strip():
                    err = "scp 异常（无 stderr）"
        if err:
            fails.append("%s: %s" % (name, err))
    return fails


def ensure_remote_probe(cmd_prefix, scp_prefix=None):
    """远程节点上的 client_probe.py 必须与本机同一版本，不一致就推过去。

    2026-12-04：AWS 那份是 12-03 22:07 手工 scp 的，之后判据改过两次
    （E343 在飞不算失败、计划内停机），远程还在跑老逻辑 —— 服务端拿旧字段
    做新判定。以 `pipeline/client_probe.py` 为唯一源，md5 不一致就覆盖，
    不再依赖「记得手动 push」。
    """
    return ensure_remote_files(cmd_prefix, scp_prefix)


def run_probe(node, cmd_prefix, window, slots=None, scp_prefix=None):
    py = sys.executable
    if cmd_prefix is None:
        cmd = [py, PROBE, "--window", str(window)]
        if slots:
            cmd += ["--slots", ",".join(str(x) for x in slots)]
        try:
            r = subprocess.run(cmd, capture_output=True, text=True, timeout=90)
            return json.loads(r.stdout)
        except Exception as e:                              # noqa: BLE001
            return {"error": "local probe 失败: %s" % e}
    # 远程节点上没有 pipeline 目录，探针放 runner 目录；先对齐版本再跑
    fails = ensure_remote_probe(cmd_prefix, scp_prefix)
    if fails:
        # 脚本没送到就别跑：跑出来的 "can't open file" 会被上层当成节点失联。
        return {"error": "远端脚本推送失败：%s" % "；".join(fails)[:150]}
    remote = "%s /opt/embytg-runner/client_probe.py --window %d" % (py, window)
    if slots:
        # E408：节点上可能有历史槽目录（node2 的 -3/-6 是迁走后留下的）。
        # 不按注册表过滤会把「本机不该跑的槽」报成 lane_dead。
        remote += " --slots " + ",".join(str(x) for x in slots)
    cmd = cmd_prefix.split() + [remote]
    try:
        r = subprocess.run(cmd, capture_output=True, text=True, timeout=120)
        # E409：远端文件被镜像重建/清理抹掉时，补推一次再跑，别把一次瞬态
        # 报成节点失联（15:27 node2-qwen 就是这么响的）。
        if r.returncode != 0 and ("can't open file" in (r.stderr or "") or
                                  "No such file" in (r.stderr or "")):
            if not ensure_remote_probe(cmd_prefix, scp_prefix):
                r = subprocess.run(cmd, capture_output=True, text=True, timeout=120)
        if not (r.stdout or "").strip():
            return {"error": "无输出 rc=%s %s" % (r.returncode, (r.stderr or "")[-120:])}
        return json.loads(r.stdout.strip().splitlines()[-1])
    except Exception as e:                                  # noqa: BLE001
        return {"error": "ssh 失败: %s" % str(e)[:120]}


def _werr_seen():
    try:
        with open(WERR_SEEN, encoding="utf-8") as fh:
            return json.load(fh)
    except Exception:                                       # noqa: BLE001
        return {}


def _werr_save(d):
    try:
        tmp = WERR_SEEN + ".tmp"
        with open(tmp, "w", encoding="utf-8") as fh:
            json.dump(d, fh, ensure_ascii=False)
        os.replace(tmp, WERR_SEEN)
    except Exception:                                       # noqa: BLE001
        pass


RST_SEEN = os.path.join(HERE, "logs", ".lane_restarts_seen.json")


def _rst_seen():
    try:
        with open(RST_SEEN, encoding="utf-8") as fh:
            return json.load(fh)
    except Exception:                                       # noqa: BLE001
        return {}


def _rst_save(d):
    try:
        tmp = RST_SEEN + ".tmp"
        with open(tmp, "w", encoding="utf-8") as fh:
            json.dump(d, fh, ensure_ascii=False)
        os.replace(tmp, RST_SEEN)
    except Exception:                                       # noqa: BLE001
        pass


def budget_paused(max_age=2700):
    """全局闸门是否在按设计暂停（日/月额度用尽、pacing、尾部慢跑）。

    2026-12-03 实测：22:43 日额度用尽后，23:04 仍报「aws slot5 领 3 次、0 次成功」——
    那 3 次是 22:34-22:43 领的，窗口跨过了额度耗尽点。闸门停着的时候，
    任何 lane 的成功数都必然是 0，这条告警只会把「按设计停」报成「lane 坏了」。
    """
    p = os.path.join(HERE, "logs", ".budget_gate_state.json")
    try:
        d = json.load(open(p, encoding="utf-8"))
    except Exception:                                        # noqa: BLE001
        return False
    try:
        if time.time() - float(d.get("ts") or 0) > max_age:
            return False
    except (TypeError, ValueError):
        return False
    reason = str(d.get("reason") or "")
    return d.get("ok") is False and reason.startswith(
        ("daily_", "month_", "pacing", "throttle", "reserve"))


def zero_streak(lane):
    """当前仍在持续的零进展失败：自最后一次 DONE 之后的分布。

    返回 (总次数, 硬零进展次数, 分布 dict)。

    旧版探针没有 failed_since_done 字段 → 退回窗口总数（宁可多报，也不
    把真故障藏起来；与 last_result 缺失时的兼容策略一致）。
    """
    fsd = lane.get("failed_since_done")
    if not isinstance(fsd, dict):
        fsd = lane.get("failed") or {}
    total = sum(v for k, v in fsd.items() if k in ZERO_REASONS)
    hard = sum(v for k, v in fsd.items() if k in HARD_ZERO_REASONS)
    return total, hard, fsd


def _fail_breakdown(lane, limit=3):
    """把一条 lane 的失败分布缩成文案尾巴：「（DL_RC2×3 / zero_progress×1）」。

    E505：领片 3 次 0 成功必须自己说清死在哪一阶段。优先用 failed_since_done
    （当前这一串失败），空则退回窗口总数；都没有就返回空串（旧探针兼容）。
    """
    fsd = lane.get("failed_since_done")
    if not isinstance(fsd, dict) or not fsd:
        fsd = lane.get("failed")
    if not isinstance(fsd, dict) or not fsd:
        return ""
    items = sorted(((k, v) for k, v in fsd.items() if v), key=lambda kv: -kv[1])[:limit]
    if not items:
        return ""
    return "（%s）" % " / ".join("%s×%d" % (k, v) for k, v in items)


def judge(node, d, window, findings):
    if d.get("error"):
        if node in OPTIONAL:
            return                                  # 间歇节点，离线不算故障
        # 本机探针失败算真问题；远程节点连不上也算（它就是失联了）
        findings.append(("P1", "node_unreachable",
                         "%s 探针失败：%s" % (node, d["error"][:90]),
                         {"node": node}))
        return

    # 2026-12-10：磁盘判据分「真占满」和「可回收暂存」两种。
    # node2 是 30G 盘跑 3 条 lane：三条同时下传时 df 只剩 9G，探针按裸 free
    # 报了两次 P1（10:38 / 10:53），可那 15G 全是 media.slotN 的在传暂存，
    # run_one.sh 下一单开头就 rm -rf。按裸 free 判，等于每轮下传都喊一次盘满。
    # 判据：free + staging（可回收）才是这台机器**真能用**的空间。
    #   回收后仍 < 10G  → P1（真占满，下一单装不下）
    #   回收后够、当前 < 10G → P2（暂存挤压，提示但不叫醒人）
    #   < 2G 硬地板 → P1（写入随时失败，连回收都等不及）
    # 旧探针没有 staging_gb 字段时 eff = free，行为与旧版一致（宁可多报）。
    free_gb = d.get("disk_free_gb", 999)
    try:
        staging_gb = float(d["staging_gb"]) if d.get("staging_gb") is not None else 0.0
    except (TypeError, ValueError, KeyError):
        staging_gb = 0.0
    eff_gb = free_gb + staging_gb
    if free_gb < 2:
        findings.append(("P1", "disk_low",
                         "%s 磁盘只剩 %dG（低于 2G 硬地板）" % (node, free_gb),
                         {"node": node, "staging_gb": staging_gb}))
    elif free_gb < 10 and eff_gb < 10:
        findings.append(("P1", "disk_low",
                         "%s 磁盘只剩 %dG，可回收 %.1fG，回收后仍不足 10G"
                         % (node, free_gb, staging_gb),
                         {"node": node, "staging_gb": staging_gb}))
    elif free_gb < 10:
        findings.append(("P2", "disk_staging",
                         "%s 磁盘剩 %dG，其中 %.1fG 是可回收暂存（回收后 %.1fG）"
                         % (node, free_gb, staging_gb, eff_gb),
                         {"node": node, "staging_gb": staging_gb}))

    now = int(time.time())
    for lane in d.get("lanes", []):
        if lane.get("offline"):
            # 计划内停机（账号待重登等）：lane 目录有 .lane_offline 标记。
            # slot3 2026-12-04 被 AuthKeyDuplicated 废号后 stop+disable，
            # 若照旧按「日志静默 40 分钟」报 lane_dead，只是每 6 小时喊一次已知事实。
            continue
        slot = lane["slot"]
        # E386：ActiveState=failed 是 systemd 自己放弃了这个 unit（Restart=always
        # 也拉不动了）。旧逻辑只靠 lane_dead 的「日志静默 40 分钟」兜底，实测
        # 2026-12-06 06:15-07:01 slot4 每 45s 一轮 "no session for slot 4" 刷了
        # 160 次重启才被 crashloop 判据（按 NRestarts 增量）看见；E384 加了
        # RestartPreventExitStatus=2 之后连重启都不再发生，unit 直接停在 failed，
        # NRestarts 不涨、日志不再长 —— 两条老判据同时失效，只能干等 40 分钟。
        # failed 状态本身就是探针已经采集到的硬证据，当场报，不等静默窗口。
        if str(lane.get("active") or "") == "failed":
            _ev = (lane.get("last_event") or "").strip()[:70]
            findings.append(("P1", "lane_failed",
                             "%s slot%s unit 已 failed（%s rc=%s）%s" % (
                                 node, slot, lane.get("last_result") or "?",
                                 lane.get("exec_status") or "?",
                                 ("：" + _ev) if _ev else ""),
                             {"node": node, "slot": slot,
                              "unit": lane.get("unit"),
                              "result": lane.get("last_result"),
                              "rc": str(lane.get("exec_status") or "")}))
        failed = lane.get("failed") or {}
        nfail = sum(failed.values())
        zero = sum(v for k, v in failed.items() if k in ZERO_REASONS)
        last_any = lane.get("last_any_ts") or 0

        if nfail >= 5:
            findings.append(("P1", "upload_fail",
                             "%s slot%s 窗口内失败 %d 次 %s" %
                             (node, slot, nfail, json.dumps(failed, ensure_ascii=False)),
                             {"node": node, "slot": slot}))
        elif zero >= 2:
            # esc（2026-12-05）：零进展次数进去重键 —— 旧键只有 code，一个
            # slot 占住窗口后别处的零进展、以及同一 slot 的 2→3→4 次升级
            # 全被吞。同一次数仍只报一次，升级才再报。
            _streak, _hard, _fsd = zero_streak(lane)
            # E381：只报**当前还在连败**的（DONE 后清零），且把 ETA 主动放弃
            # 与真·零进展分开：
            #   · 2 次硬零进展（一个分片都没落地）→ 号/频道大概率出事，报；
            #   · 1 硬 + 1 ETA 或 2 次纯 ETA → 是限速抖动 + 闸门自保，不报；
            #   · 当前连败累计 3 次（无论组合）→ 领片上限确实估错，报。
            if _streak >= 2 and (_hard >= 2 or _streak >= ETA_ZERO_MIN):
                _why = " / ".join("%s %d" % (k, v) for k, v in sorted(_fsd.items())
                                  if k in ZERO_REASONS)
                findings.append(("P2", "upload_zero",
                                 "%s slot%s 零进展 %d 次（%s）" %
                                 (node, slot, _streak, _why),
                                 {"node": node, "slot": slot, "esc": _streak,
                                  "hard": _hard}))

        # E343：在飞的那一单不算「0 次成功」。长任务 ~20 分钟，窗口里必然
        # 同时存在「2 次已结束的失败 + 1 单在跑」，旧判据把它当第三次失败。
        _ended = lane.get("ended")
        if _ended is None:
            _ended = lane.get("claimed", 0)
        if (int(_ended or 0) >= 3 and lane.get("done", 0) == 0
                and not lane.get("in_flight") and not budget_paused()):
            # E505（2026-12-12）：把失败原因带进文案。旧文案只有「领 3 次、0 次成功」，
            # runner-6 缺 gha_download.py 时告警看不出是下载阶段全挂（DL_RC2×3），
            # 还得登节点翻 runner.log 才知道；判据该自己说清楚。
            _why = _fail_breakdown(lane)
            findings.append(("P1", "claim_no_done",
                             "%s slot%s 领 %d 次、0 次成功%s" %
                             (node, slot, lane.get("claimed", 0), _why),
                             {"node": node, "slot": slot}))

        # crash-loop（2026-12-05）：systemd 反复拉起一个很快退出的进程时，
        # ActiveState 在 active↔activating 之间跳 —— 旧的 alive 判据把它算成
        # 「活着」，于是 lane3 两小时重启 268 次、日志全是重启行，告警一声没有。
        # 判据用 NRestarts 的真实增量并按扫描间隔归一（扫描周期会变），
        # 并用 Result 区分「崩溃重启」和「rc=0 正常退出后被 Restart=always 再拉起」：
        # 正常 lane 干活时一小时都不涨一次，空闲排队才会每分钟涨一轮。
        rst = lane.get("restarts")
        # 只有「非正常退出」的重启才是崩溃。run_one 干完一单/没活可干时 rc=0 退出，
        # unit 是 Restart=always —— systemd 会立刻再拉起，NRestarts 一样每分钟涨。
        # 2026-12-05 实测：AWS lane3 空闲等产能（CAPACITY_FULL，sleep 20 + RestartSec 45）
        # 被这条判据报成「重启风暴」，其实是排队，不是火灾。
        _res = lane.get("last_result")
        _ok_exit = (_res == "success")
        if isinstance(rst, int):
            key = "%s|%s" % (node, slot)
            seen = _rst_seen()
            prev = seen.get(key) or {}
            pn, pts = prev.get("n"), prev.get("ts")
            # 2026-12-06：**NRestarts 只在同一个 unit 内可比。** 同一槽的候选
            # unit 不止一个（AWS 有 embytg-lane@N，还残留 embytg-runner@N），
            # 探针在 RestartSec 间隙退到空壳上会拿回 0，下一次回到真 unit 时
            # 计数器从 0 跳到 7，被算成「0 分钟 35 次/分」的假空转。unit 变了
            # 就重新取基线，不跨 unit 比较（旧记录没有 u 字段，照常续用一次）。
            if prev.get("u") and prev.get("u") != lane.get("unit"):
                pn = pts = None
            if isinstance(pn, int) and isinstance(pts, int) and rst >= pn:
                mins = max(1.0 / 60.0, (now - pts) / 60.0)
                delta, rate = rst - pn, (rst - pn) / mins
                if delta >= 5 and rate >= 1.0:
                    if _ok_exit and rate < 6.0:
                        # 干净退出（Result=success）后按 RestartSec 正常再启：
                        # 空闲排队，不是崩溃。但轮转过快（>=6 次/分）仍要报 ——
                        # 那说明退出路径的 sleep 被绕过，在打控制面。
                        pass
                    elif _ok_exit:
                        findings.append(("P2", "lane_spin",
                                         "%s slot%s 空转太快：%d 分钟内 %d 次干净重启（%d→%d）" %
                                         (node, slot, int((now - pts) / 60), delta, pn, rst),
                                         {"node": node, "slot": slot, "rate_per_min": round(rate, 1)}))
                    else:
                        findings.append(("P2", "lane_crashloop",
                                         "%s slot%s 重启风暴：%d 分钟内 %d 次（%d→%d）" %
                                         (node, slot, int((now - pts) / 60), delta, pn, rst),
                                         {"node": node, "slot": slot, "rate_per_min": round(rate, 1)}))
            if rst != pn:
                seen[key] = {"n": rst, "ts": now, "u": lane.get("unit")}
                _rst_save(seen)

        alive = lane.get("active") in ("active", "activating", "reloading")
        # 长上传期间既不打日志也不换文件的话，就是在干活；必须两个证据都静默才判死。
        work_mtime = d.get("work_mtime") or 0
        stale = (now - max(last_any, work_mtime)) if last_any else 0
        if not alive and stale > 2400:
            findings.append(("P1", "lane_dead",
                             "%s slot%s 停了，日志和文件都静默 %d 分钟" %
                             (node, slot, stale // 60),
                             {"node": node, "slot": slot, "unit": lane.get("unit")}))

    # worker_error 只在**文件长出新内容**时报一次。
    # 旧写法只看「mtime 在窗口内」，于是同一条报错在 30 分钟里每 10 分钟喊一次
    # （2026-12-04 21:05 实测：ETA 闸门 kill 掉的 worker 写下的 rc=-9 被连报）。
    # 首次见到某节点时只记基线、不补报历史，避免上线这个判据时翻旧账。
    werr = d.get("worker_err") or {}
    wsize = int(werr.get("size") or 0)
    wmtime = int(werr.get("mtime") or 0)
    if wmtime >= now - window and wsize > 0:
        seen = _werr_seen()
        first = node not in seen
        prev = int((seen.get(node) or {}).get("size") or 0)
        if wsize > prev and (not first or wmtime >= now - 300):
            tail = (werr.get("tail") or "").strip().splitlines()
            findings.append(("P1", "worker_error",
                             "%s 有新的 worker 报错：%s" %
                             (node, (tail[-1] if tail else "")[:100]),
                             {"node": node, "size": wsize}))
        if wsize != prev:
            seen[node] = {"size": wsize, "mtime": wmtime}
            _werr_save(seen)


def _parse_ts(line):
    """行首时间戳 → epoch；没有就 None。"""
    m = TS_RE.match(line)
    if not m:
        return None
    try:
        return int(time.mktime(time.strptime(m.group(1).replace("T", " "),
                                             "%Y-%m-%d %H:%M:%S")))
    except ValueError:
        return None


def _file_ts(path):
    """整份文件没有行内时间戳时的时间基准：work_YYYYMMDD_HHMMSS_* 的 run 时间，退回 mtime。"""
    m = re.search(r"(\d{8})_(\d{6})", os.path.basename(path))
    if m:
        try:
            return int(time.mktime(time.strptime(m.group(1) + m.group(2),
                                                 "%Y%m%d%H%M%S")))
        except ValueError:
            pass
    try:
        return int(os.path.getmtime(path))
    except OSError:
        return None


def ship_last_seen(node):
    """该节点上报目录最后的**到达**时间（文件 mtime 与目录 mtime 取最大）。

    与 ops_facts.node_last_seen 同口径：客户端链路保留源端 mtime（文件）或
    落盘时间（目录），只看文件会把「还在推」误报成「早断了」（2026-12-04
    AWS 假失联就是这么来的）。目录不存在返回 None —— 「从没上报过」由
    FACTS 的「未取到」负责说，不在这里重复报。
    """
    base = os.path.join(SHIP_DIR, node)
    if not os.path.isdir(base):
        return None
    newest = 0.0
    for root, _dirs, files in os.walk(base):
        try:
            newest = max(newest, os.path.getmtime(root))
        except OSError:
            pass
        for f in files:
            try:
                newest = max(newest, os.path.getmtime(os.path.join(root, f)))
            except OSError:
                pass
    return newest or None


def scan_ship_staleness(node, now=None):
    """回传停摆判据（E524）：最后到达 > SHIP_STALE_S → P1 ship_stale。

    只对**常驻数据面节点**调用。间歇节点（OPTIONAL）想传才传，停了不是故障。
    返回 (stats, finding|None)；stats 进 report["ship_stale"]，让每轮 JSON 都
    带着「最后一分钟到哪」这个数字，翻历史就能看出断点，不用再猜。
    """
    now = time.time() if now is None else now
    last = ship_last_seen(node)
    st = {"last": last, "age_s": None, "stale_s": SHIP_STALE_S,
          "period_s": SHIP_PERIOD_S}
    if last is None:
        return st, None
    age = now - last
    st["age_s"] = int(age)
    if age <= SHIP_STALE_S:
        return st, None
    msg = ("%s 日志回传停了 %d 分钟（阈值 %d = 上报周期 %d 分钟 × 3）："
           "这段时间客户端的上传失败/异常日志看不到，错误扫描等于扫空气"
           % (node, int(age // 60), SHIP_STALE_S // 60, SHIP_PERIOD_S // 60))
    extra = {"node": node, "last": int(last), "age_s": int(age),
             "stale_s": SHIP_STALE_S, "period_s": SHIP_PERIOD_S,
             "ship_dir": os.path.join(SHIP_DIR, node)}
    return st, ("P1", "ship_stale", msg, extra)


def scan_shipped(node, window):
    """读 <SHIP_DIR>/<node>/<今天>/*.gz，统计窗口内命中的错误签名。

    返回 (stats, finding)。同一 node 同一轮最多产出一条 finding：
    code=shipped_error、P1，消息里带 node 和 top3 签名，extra 带全量明细。
    """
    daydir = os.path.join(SHIP_DIR, node, time.strftime("%Y-%m-%d"))
    st = {"dir": daydir, "files": 0, "lines": 0, "hits": 0,
          "counts": {}, "error": "", "broken": 0}
    if not os.path.isdir(daydir):
        st["error"] = "今日无上报"
        return st, None

    since = int(time.time()) - window
    counts = collections.Counter()
    by_file = {}
    samples = {}

    # 2026-12-04：新版上报是 tar.gz 直接解包成**原始日志文件**（不再逐个 .gz），
    # 这里两种都认：.gz 解压读，其余直接读 —— 否则新版上报会被整批跳过。
    _paths = sorted(glob.glob(os.path.join(daydir, "*")))
    for path in _paths:
        st["files"] += 1
        # 断链 = 上报链路把软链当文件传了（tar 默认不 dereference）。
        # 2026-12-05 前这里 open() 抛 FileNotFoundError 被静默 continue，
        # 于是 AWS 四条 lane 的 runner.log 全是 0 字节断链，巡检还报「无异常」。
        if os.path.islink(path) and not os.path.exists(path):
            st["broken"] += 1
            continue
        base_ts = _file_ts(path)
        last_ts = None                      # traceback 续行没有时间戳，跟随上一行
        try:
            # 2026-12-04：新版上报 tar 解出来的是**原始文件**（无 .gz），
            # 只有旧的逐个压缩文件才用 gzip 打开。原来无条件 gzip.open，
            # 于是原始文件全被记成「解压失败 logs_runner.log: Not a gzipped file」。
            import gzip as _gz
            if path.endswith(".gz"):
                fh = _gz.open(path, "rt", encoding="utf-8", errors="replace")
            else:
                fh = open(path, encoding="utf-8", errors="replace")
            with fh:
                for line in fh:
                    st["lines"] += 1
                    ts = _parse_ts(line)
                    if ts is not None:
                        last_ts = ts
                        if ts < since:
                            continue        # 有时间戳且在窗口外
                    else:
                        # 无行内时间戳：跟随上一行；整份文件都没有（upload.log /
                        # next.err）就按 run 时间或 mtime 判是否落在窗口内
                        eff = last_ts if last_ts is not None else base_ts
                        if eff is not None and eff < since:
                            continue
                    for name, rx in SIGS:
                        if rx.search(line):
                            counts[name] += 1
                            st["hits"] += 1
                            by_file.setdefault(os.path.basename(path),
                                               collections.Counter())[name] += 1
                            if len(samples.setdefault(name, [])) < 3:
                                samples[name].append(line.strip()[:200])
                            break                   # 一行只归一档
        except FileNotFoundError:
            # 2026-12-04：清理（log_prune 按 400 个/天裁剪）和巡检同时发生，
            # glob 之后文件被删是正常的；别把它记成「解压失败」误导排查。
            continue
        except (OSError, EOFError) as e:            # 半截 gz 不拖死整轮
            st["error"] = st["error"] or "解压失败 %s: %s" % (
                os.path.basename(path), str(e)[:60])

    st["counts"] = dict(counts)
    if not counts and not st["broken"]:
        return st, None

    top = counts.most_common(3)
    if st["broken"]:
        msg = "%s 上报目录有 %d 个断链（软链被当空文件传），这些日志实际没上报" % (
            node, st["broken"])
        if counts:
            msg += "；另命中 %d 次错误：%s" % (
                sum(counts.values()),
                "、".join("%s×%d" % (k, v) for k, v in top))
        level, code = ("P1", "shipped_error") if counts else ("P2", "shipped_broken")
    else:
        msg = "%s 上报日志命中 %d 次错误：%s" % (
            node, sum(counts.values()),
            "、".join("%s×%d" % (k, v) for k, v in top))
        level, code = "P1", "shipped_error"
    extra = {
        "node": node,
        "dir": daydir,
        "files": st["files"],
        "lines": st["lines"],
        "counts": dict(counts),
        "top": [list(t) for t in top],
        "by_file": {k: dict(v) for k, v in sorted(by_file.items())},
        "samples": samples,
        "broken": st["broken"],
    }
    return st, (level, code, msg, extra)


# ── runner 代码一致性：**检到漂移当场部署**，只有修不好才发告警 ──────────────
# 2026-12-11 18:00（复盘官 E498）：24h 内 4 条 P2 runner_code_drift 全是同一个文件
# （node2-qwen 的 budget_gate.py），而 logs/autofix.jsonl 显示 00:32 / 04:21 / 06:14 / 06:17
# 四次都已被 autofix 推好并「复核 parity PASS」——2–6 分钟的窗口而已。
# 结构问题：检查每 15 分钟一轮，处置最远隔 30 分钟（autofix 的 :05/:35），
# 检测器只会「喊」，真正会修的处置手在另一半时间里；于是**每一次正常的
# runner 代码改动都必然先变成一条 P2**（今日 4 条，占全部告警的 31%），
# 而其中没有一条指向「修不好」的真问题。
# 判据（本函数）：
#   ① 先就地调 autofix.fix_code_drift —— 唯一处置手，自带 120s 稳定闸/原子部署/复核；
#   ② 部署后重比，**仍然漂移**才发 P2，并把 fixer 的 blocked 原因写进正文；
#   ③ ops_lock 抢不到 = 另一个写者正在改/部署同一批文件 → 本轮不判漂移、不发告警
#      （同一件事两个写者各报一条，正是假告警的第二种来源）。
def _parity_heal(lock_owner):
    """就地部署。返回 {fixed, blocked, skipped}；skipped 非空 = 本轮不判漂移。"""
    lockp = os.path.join(HERE, "ops_lock.py")
    got = True
    if os.path.isfile(lockp):
        try:
            r = subprocess.run(
                [sys.executable, lockp, "acquire", "--owner", lock_owner,
                 "--why", "runner 代码漂移就地部署", "--ttl", "900"],
                capture_output=True, text=True, timeout=60)
            got = (r.returncode == 0)
        except Exception:                                      # noqa: BLE001
            got = False
    if not got:
        return {"fixed": [], "blocked": [],
                "skipped": "ops_lock 被占用（另一写者正在部署），本轮不判漂移"}
    try:
        import autofix as AF
        r = AF.fix_code_drift(True)
        return {"fixed": r.get("fixed") or [], "blocked": r.get("blocked") or []}
    except Exception as e:                                     # noqa: BLE001
        return {"fixed": [], "blocked": ["fix_code_drift 异常：%s" % str(e)[:120]]}
    finally:
        if os.path.isfile(lockp):
            try:
                subprocess.run([sys.executable, lockp, "release", "--owner", lock_owner],
                               capture_output=True, text=True, timeout=60)
            except Exception:                                  # noqa: BLE001
                pass


def _old_drift(bad, max_age=1800):
    """锁被占用时：哪些漂移文件**已经改了超过 max_age**（默认 30 分钟 = autofix 一轮）。

    锁忙 → 本轮不判漂移，但那是**有界**盲区：部署手最远隔 30 分钟（:05/:35）就会动一次。
    文件若是 30 分钟前就与节点不一致、至今没人对齐，就不能再拿「有人在部署」解释了。
    控制面缺这个文件（无从部署）同样算真问题。
    """
    base_dir = None
    try:
        import runner_parity as RP
        base_dir = getattr(RP, "LOCAL_DIR", None)
    except Exception:                                         # noqa: BLE001
        pass
    base_dir = base_dir or "/opt/embytg-runner"
    out = []
    for _n, r in (bad or {}).items():
        for f in (r.get("missing") or []) + (r.get("stale") or []):
            p = os.path.join(base_dir, f)
            try:
                if time.time() - os.path.getmtime(p) > max_age:
                    out.append(f)
            except OSError:
                out.append(f)
    return sorted(set(out))


def parity_scan(nodes=None, heal=True, lock_owner="client-logscan"):
    """比 runner 代码一致性，漂移就地部署。返回 (report, findings)。"""
    out = {"nodes": {}, "healed": [], "note": ""}
    findings = []
    try:
        import runner_parity as RP
    except Exception as e:                                     # noqa: BLE001
        out["note"] = "import runner_parity 失败：%s" % str(e)[:120]
        return out, findings
    _nodes = nodes if nodes is not None else [
        (n, p) for n, p in NODES.items() if n not in OPTIONAL]
    try:
        rep = RP.compare(nodes=_nodes, retry_secs=5)
    except Exception as e:                                     # noqa: BLE001
        out["note"] = "compare 失败：%s" % str(e)[:120]
        return out, findings
    bad = RP.drift(rep)
    healed = {}
    if bad and heal:
        healed = _parity_heal(lock_owner)
        if healed.get("skipped"):
            out["note"] = healed["skipped"]
            # 有界盲区：锁忙只在「文件改了 30 分钟以上仍没对齐」时照报（见 _old_drift）。
            if not _old_drift(bad):
                bad = {}
            else:
                out["note"] += "；%s 已超 30 分钟未对齐" % ",".join(_old_drift(bad))
        else:
            try:
                rep = RP.compare(nodes=_nodes, retry_secs=3)
                bad = RP.drift(rep)
            except Exception as e:                             # noqa: BLE001
                out["note"] = "部署后复核失败：%s" % str(e)[:120]
    out["nodes"] = {n: {"missing": r["missing"], "stale": r["stale"],
                        "error": r["error"]} for n, r in rep.items()}
    out["healed"] = healed.get("fixed") or []
    if healed.get("blocked"):
        out["heal_blocked"] = healed["blocked"]
    if bad:
        msg = "runner 代码漂移：" + "; ".join(
            "%s 缺%s 旧%s" % (n, ",".join(r["missing"]) or "-",
                              ",".join(r["stale"]) or "-")
            for n, r in bad.items())
        if healed.get("blocked"):
            msg += "｜处置未成功：%s" % "；".join(healed["blocked"])[:200]
        findings.append(("P2", "runner_code_drift", msg[:400], {"nodes": bad}))
    return out, findings


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--window", type=int, default=1800)
    ap.add_argument("--json", action="store_true")
    ap.add_argument("--only", default="", help="只扫这些节点（逗号分隔）")
    a = ap.parse_args()

    only = [x.strip() for x in a.only.split(",") if x.strip()]
    # E408：每次扫描重读注册表（加/退役节点即时生效，不需要重启进程）
    load_nodes()
    report = {"ts": int(time.time()), "window": a.window, "nodes": {}}
    findings = []

    for node, prefix in NODES.items():
        if only and node not in only:
            continue
        if node in OPTIONAL:
            # 间歇节点：优先读它自己推过来的探针结果（PC 上执行
            #   python3 client_probe.py > /tmp/p.json
            #   scp /tmp/p.json root@ORACLE:/opt/embytg/pipeline/logs/client_probe_pc.json
            # 半小时内新鲜才算数；没有就跳过，不告警。
            push = os.path.join(HERE, "logs", "client_probe_pc.json")
            if os.path.exists(push) and time.time() - os.path.getmtime(push) < 1800:
                try:
                    d = json.load(open(push, encoding="utf-8"))
                    report["nodes"][node] = d
                    judge(node, d, a.window, findings)
                    continue
                except Exception:                          # noqa: BLE001
                    pass
            report["nodes"][node] = {"error": "无最新推送（间歇节点，跳过）"}
            continue
        meta = NODE_META.get(node) or {}
        d = run_probe(node, prefix, a.window, slots=meta.get("lanes") or None,
                      scp_prefix=meta.get("scp") or None)
        report["nodes"][node] = d
        judge(node, d, a.window, findings)

    # 上报日志（client_logship.py 推上来的 .gz）：探针只能看现状，
    # 历史上「哪个 lane 反复 send 失败 / ZERO_PROGRESS」只有日志里有。
    shipped = {}
    # 已经 unreachable / lane 死掉的节点不再补一条「回传停了」——同一个根因
    # 不重复叫人起床（E524：一个节点一轮最多一条 P1）。
    _bad_nodes = set()
    for _lv, _code, _msg, _extra in findings:
        if isinstance(_extra, dict) and _extra.get("node"):
            _bad_nodes.add(_extra["node"])
    stale = {}
    for node in NODES:
        if only and node not in only:
            continue
        st, finding = scan_shipped(node, a.window)
        shipped[node] = st
        if finding:
            findings.append(finding)
        if node in OPTIONAL:
            continue                      # 间歇节点：想传才传，停了不是故障
        sst, sf = scan_ship_staleness(node)
        stale[node] = sst
        if sf and node not in _bad_nodes:
            findings.append(sf)
    report["shipped"] = shipped
    report["ship_stale"] = stale

    # runner 代码一致性（2026-12-05，slot3 零进展连环的直接成因）：
    # 控制面把判据修好、测试全绿，但 AWS 上的 tg_pool.py 还是旧版，
    # `report(..., cap=True)` 抛 TypeError 被吞 → 池子永远学不到真实速率 →
    # 拿 4.05MB/s 的旧值选 486MiB 分片，13 分钟一次 ZERO_PROGRESS，产出 0。
    # 每 15 分钟的这轮扫描顺手比一次 md5；**漂移就地部署**（E498），
    # 只有部署后仍不一致才告警 —— 详见 parity_scan() 的 docstring。
    try:
        _nodes = [(n, p) for n, p in NODES.items()
                  if (not only or n in only) and n not in OPTIONAL]
        _p, _f = parity_scan(nodes=_nodes)
        findings.extend(_f)
        report["parity"] = _p["nodes"]
        if _p.get("healed"):
            report["parity_healed"] = _p["healed"]
        if _p.get("heal_blocked"):
            report["parity_heal_blocked"] = _p["heal_blocked"]
        if _p.get("note"):
            report["parity_note"] = _p["note"]
    except Exception as e:                                      # noqa: BLE001
        report["parity"] = {"error": str(e)[:120]}

    summary = []
    for level, code, msg, extra in findings:
        line = alert(level, code, msg, extra)
        summary.append({"level": level, "code": code, "msg": msg, "alert": line})

    report["findings"] = summary
    os.makedirs(os.path.dirname(OUT), exist_ok=True)
    with open(OUT, "w", encoding="utf-8") as f:
        json.dump(report, f, ensure_ascii=False, indent=1)
    with open(OUT_H, "a", encoding="utf-8") as f:
        f.write(json.dumps({"ts": report["ts"],
                            "findings": [s["code"] for s in summary]},
                           ensure_ascii=False) + "\n")

    if a.json:
        print(json.dumps(report, ensure_ascii=False, indent=1))
        return 0
    for node, d in report["nodes"].items():
        if d.get("error"):
            print("  %-7s ✗ %s" % (node, d["error"][:80]))
            continue
        lanes = d.get("lanes", [])
        bad = sum(sum((l.get("failed") or {}).values()) for l in lanes)
        print("  %-7s 磁盘 %3dG  lane %d 条  窗口内失败 %d 次" %
              (node, d.get("disk_free_gb", 0), len(lanes), bad))
    for node, st in (report.get("ship_stale") or {}).items():
        if st.get("age_s") is None:
            continue
        print("  %-7s 回传最后到达 %d 分钟前（阈值 %d 分钟）"
              % (node, st["age_s"] // 60, SHIP_STALE_S // 60))
    for node, st in shipped.items():
        if st.get("error") and not st.get("files"):
            print("  %-7s 上报日志 %s" % (node, st["error"]))
        else:
            print("  %-7s 上报日志 %d 个 .gz / %d 行，错误命中 %d 次%s" %
                  (node, st["files"], st["lines"], st["hits"],
                   "（%s）" % st["error"] if st.get("error") else ""))
    if summary:
        print("  ── 告警 %d 条 ──" % len(summary))
        for s in summary:
            print("   [%s] %-16s %s" % (s["level"], s["code"], s["msg"][:88]))
    else:
        print("  ✓ 无异常")
    # E498：漂移被就地推平 / 因别的写者正在部署而不判——两种都不该出现在告警区，
    # 但要让值班的人看得见「节点已经对齐了」，否则会以为检查没跑。
    if report.get("parity_healed"):
        print("  ⚙ 漂移已就地部署：%s" % "、".join(report["parity_healed"])[:160])
    if report.get("parity_note"):
        print("  · %s" % report["parity_note"][:160])
    return 0


if __name__ == "__main__":
    sys.exit(main())
