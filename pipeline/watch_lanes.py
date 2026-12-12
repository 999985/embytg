#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""watch_lanes.py —— 四条 lane 的看门狗（无人值守用）。

背景（2026-11-24）：这一夜踩到三次「进程还在、活没了」：
  · 僵尸心跳把 session 租约钉死 → 全部 no_session
  · 死租约要等 3h TTL → 号被占着不出片
  · 服务是 active，但半小时一条日志都没有
systemd 只能看进程在不在，看不出「活着但不出活」。所以补一层。

2026-12-03 修正（告警噪音根因，实测）：
  1. **远程归属的槽不归本机看**。runner.env 的 TG_NODE_SLOTS 声明哪些号
     在别的机器上跑（AWS 跑 3/4/5/6）。本机对这些槽既不该起服务，也不该
     因为「本机这条 lane 没动静」去重启 —— 重启只会和远程的租约打架。
  2. **租约在别的机器手里（LEASE_BUSY）不是故障**，重启治不好；只记录，
     超过 LEASE_GRACE 分钟才提示（不重启）。
  3. **额度暂停（BUDGET_WAIT/IDLE_BUDGET_PAUSE）不是故障**。日额度用完时
     所有 lane 本来就在等，按「30 分钟没日志」判死会连环重启+告警。

判据（只对**本机**lane）：
    · 30 分钟内有动静 / 有传输进程 / 处于额度暂停 / 租约在别处 → 正常
    · 真的活着但没动静 → systemctl restart
    · 连续重启 3 次仍不动 → P1 告警（走 alert.py），不再硬重启

用法：
    python3 watch_lanes.py            # 检查并自愈
    python3 watch_lanes.py --dry      # 只看状态
"""
import argparse
import json
import os
import re
import subprocess
import sys
import time

LOOP_LOG = "/opt/embytg-runner/logs/loop.log"
RUNNER_LOG = "/opt/embytg-runner/logs/runner.log"   # 本机 lane 共享追加日志（多写者）
ENV_FILE = "/opt/embytg-runner/runner.env"
DOCS_NODES = "/opt/embytg/docs/NODES.md"   # TG_NODE_SLOTS 的唯一真源（人读/人改的那一行）
UNITS = {
    1: "embytg-runner.service",
    2: "embytg-runner@2.service",
    3: "embytg-runner@3.service",
    4: "embytg-runner4.service",
}
STALE_MIN = int(os.environ.get("WATCH_STALE_MIN", "30"))
LEASE_GRACE_MIN = int(os.environ.get("WATCH_LEASE_GRACE_MIN", "120"))
STATE = "/opt/embytg/pipeline/.watch_lanes.json"
CGROUP_ROOT = "/sys/fs/cgroup"          # cgroup v2；测试可指向临时目录
_GENUINE_RUN = subprocess.run           # 下面 _sysctl 用它判「有没有人替这次调用记账」


def _test_context():
    """是否跑在回归套件里（复用 alert 的一套判据，不另写一个）。"""
    try:
        import alert as _al
        return bool(_al._test_context())
    except Exception:                                          # noqa: BLE001
        return bool(os.environ.get("EMBYTG_TEST_MODE"))


def _sysctl(verb, unit, timeout=90):
    """systemctl 的唯一出口。

    2026-12-10（E462）事故：回归套件里某个用例没 mock `subprocess.run`，
    daily_ops 16:05 跑一遍体检 → 16:08:48 真的 `systemctl restart embytg-runner@2`，
    slot2 正在传的片被腰斩（测试不该有生产副作用）。
    判据很窄：**测试上下文 + subprocess.run 还是原函数** = 这次调用没人替它记账，
    一律不动手。测试里 mock 掉的 run 仍然能截到调用（断言不受影响）。
    """
    argv = ["systemctl", verb, unit]
    if _test_context() and subprocess.run is _GENUINE_RUN:
        return None
    return subprocess.run(argv, capture_output=True, timeout=timeout)

LINE_RE = re.compile(r"^(\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}).*?\[slot(\d)\]")


def remote_slots():
    """runner.env 里划给远程节点的槽位（例如 "3 4 5 6"）。"""
    try:
        with open(ENV_FILE, encoding="utf-8", errors="replace") as fh:
            for line in fh:
                m = re.match(r"^TG_NODE_SLOTS=(.*)$", line.strip())
                if not m:
                    continue
                return {int(x) for x in re.findall(r"\d+", m.group(1))}
    except Exception:                                        # noqa: BLE001
        pass
    return set()


def last_events():
    """每条 lane 最近一条日志：slot -> (epoch, 文本)。"""
    out = {}
    try:
        with open(LOOP_LOG, encoding="utf-8", errors="replace") as fh:
            for line in fh.readlines()[-8000:]:
                m = LINE_RE.match(line)
                if not m:
                    continue
                try:
                    ts = time.mktime(time.strptime(m.group(1), "%Y-%m-%d %H:%M:%S"))
                except Exception:                            # noqa: BLE001
                    continue
                out[int(m.group(2))] = (ts, line.strip())
    except Exception:                                        # noqa: BLE001
        pass
    return out


def classify(text):
    """日志行语义：paused=额度暂停，leased=号在别的机器手里，work=真干活。"""
    if "BUDGET_WAIT" in text or "IDLE_BUDGET_PAUSE" in text:
        return "paused"
    if "LEASE_BUSY" in text:
        return "leased"
    if "LEASE_UNAVAILABLE" in text:
        return "leased"
    return "work"


# 2026-12-11（E485）：收尾阶段也算「在干活」。
# 事故：slot2 传 333MB 只跑得到 0.06MB/s，上传用了 86 分钟（loop.log 从 04:47:37
# 的 CLAIMED 之后一条新行都没有），06:14:00 上传刚 40/40 段落地、正在走
# scp → gha_finish 的收尾窗口，看门狗按「30 分钟无动静 + 无传输进程」把它 restart，
# 收尾被腰斩 → EXIT rc=0 却记 result=fail reason=upload_rc_0，teldrive/tg.db/Emby
# 三处全缺；字节已经进 TG（333MB），只能靠 gha_orphan_finish 事后补登记。
# 旧判据只认 gha_upload/gha_download/pc_upload，**收尾期的进程一个都不认**
# （gha_finish 在远端 ssh 里跑，本机 cgroup 里那条 cmdline 含 gha_finish.py），
# 于是「刚传完正在登记」被当成「活着不出活」。
INFLIGHT_PATTERNS = (r"gha_upload\.py|gha_download\.py|pc_upload\.py"
                     r"|gha_finish\.py|post_ingest\.py|pc_register\.py|gha_cancel\.py")


def has_transfer():
    r = subprocess.run(["bash", "-c",
                        "ps -eo args | grep -cE '%s'" % INFLIGHT_PATTERNS],
                       capture_output=True, text=True, timeout=20)
    try:
        return int((r.stdout or "0").strip() or 0)
    except ValueError:
        return 0


UPLOAD_RE = re.compile("(?:%s)" % INFLIGHT_PATTERNS)


def slot_transfer(unit):
    """这条 lane **自己**有没有传输进程；None = 查不到（交回全局判据）。

    2026-12-10（本轮）：原来 main 只算一次全局 `has_transfer()`，然后拿它
    判**每一条** lane —— 只要别处有一个上传在跑（生产机常态，实测 7 个），
    所有 lane 都被当成「正在传」，真卡死的 lane 永远不会被重启，
    看门狗的核心判据被静默旁路。改成看 unit 自己的 cgroup：
    上传/下载进程是 lane 的子进程，跑不出这个 cgroup。
    """
    try:
        r = subprocess.run(["systemctl", "show", "-p", "ControlGroup", "--value", unit],
                           capture_output=True, text=True, timeout=10)
        cg = (getattr(r, "stdout", "") or "").strip()
        if not cg:
            return None
        pids = []
        for root, _dirs, files in os.walk(CGROUP_ROOT + cg):
            if "cgroup.procs" not in files:
                continue
            try:
                with open(os.path.join(root, "cgroup.procs"), encoding="utf-8") as fh:
                    pids.extend(int(x) for x in fh.read().split())
            except (OSError, ValueError):
                continue
        if not pids:
            return None
        unknown = False
        for pid in pids:
            try:
                with open("/proc/%d/cmdline" % pid, "rb") as fh:
                    cmd = fh.read().replace(b"\0", b" ").decode("utf-8", "replace")
            except OSError:
                continue
            if UPLOAD_RE.search(cmd):
                return True
            if not cmd.strip():
                # 空 cmdline 有两种：僵尸（Z，确定不是传输）与 fork 后 exec 前的
                # 活进程（实测 Popen 返回后即刻读，68% 还是空的）。后者此刻判断
                # 不了——当 False 用会让看门狗在传输刚起步的窗口把 lane 重启掉。
                # 判成 unknown 交回全局判据（宁可不重启）。
                try:
                    with open("/proc/%d/stat" % pid, "rb") as fh:
                        state = fh.read().rsplit(b")", 1)[1].split()[0]
                except (OSError, IndexError):
                    state = b"?"
                if state != b"Z":
                    unknown = True
        return None if unknown else False
    except Exception:                                        # noqa: BLE001
        return None


def declared_remote():
    """docs/NODES.md 里声明的远程槽（人改那一行，代码不用动）；找不到返回 None。"""
    try:
        with open(DOCS_NODES, encoding="utf-8", errors="replace") as fh:
            txt = fh.read()
    except OSError:
        return None
    m = re.search(r'TG_NODE_SLOTS="([\d ]+)"', txt)
    if not m:
        return None
    return {int(x) for x in m.group(1).split()}


def repair_node_slots(dry=False):
    """TG_NODE_SLOTS 被写成「本机在跑的槽」时改回 docs 声明的远程名单。

    2026-12-07（E404）：11:15 重登 slot3 时 `TG_NODE_SLOTS` 又被写成
    "1 2 3 5"（本意「本机跑 1/2/5/3」），与 12-06 E387 是同一种语义写反。
    后果不是报错，而是**静默变瞎**：watch_lanes 把 1/2/3/5 全当远程跳过，
    唯一没被跳过的 4 在本机没有 session → 每 45s 起一次、rc=2、15 分钟 18 次；
    ensure_lanes 反过来把本机 lane 当远程号收掉。症状看起来毫不相干，
    所以口径必须由唯一真源（docs/NODES.md）兜底，而不是靠人记得。

    只在证据明确时才动手：控制面自己的 1 号槽出现在远程名单里 = 写反了
    （1 号永远归本机控制面），此时按 docs 改回；其它差异只提示，不猜。
    """
    live = remote_slots()
    decl = declared_remote()
    if not live or decl is None or live == decl:
        return []
    if 1 not in live:
        return ["TG_NODE_SLOTS=%s 与 docs/NODES.md 声明 %s 不一致（1 号不在其中，"
                "不自动改，请确认归属）" % (sorted(live), sorted(decl))]
    if dry:
        return ["TG_NODE_SLOTS=%s 疑似语义写反（docs 声明 %s），dry 未改"
                % (sorted(live), sorted(decl))]
    try:
        with open(ENV_FILE, encoding="utf-8", errors="replace") as fh:
            txt = fh.read()
        new = re.sub(r'^TG_NODE_SLOTS=.*$',
                     'TG_NODE_SLOTS="%s"' % " ".join(str(x) for x in sorted(decl)),
                     txt, count=1, flags=re.M)
        if new != txt:
            tmp = ENV_FILE + ".tmp"
            with open(tmp, "w", encoding="utf-8") as fh:
                fh.write(new)
            os.chmod(tmp, 0o600)
            os.replace(tmp, ENV_FILE)
    except OSError as e:
        return ["TG_NODE_SLOTS 写反（%s）但改不动 runner.env：%s" % (sorted(live), e)]
    return ["TG_NODE_SLOTS %s → %s（语义写反，已按 docs/NODES.md 改回）"
            % (sorted(live), sorted(decl))]


def local_session_slots():
    """runner.env 里本机真配了 session 的槽位；读不到返回 None（=未知，不做拦截）。

    2026-12-07（E404）：slot4 的 session 早已不在本机 runner.env（它在 AWS 的
    独占 BASE /opt/embytg-runner-4 里），本机 embytg-runner4.service 因此每轮
    run_one.sh 都以 rc=2「no session」退出，而 Restart=on-failure 每 45s 拉一次——
    15 分钟 18 次重启，日志里只有「看着在干活」的空转。判据必须是**本机有没有
    这个号的 session**，而不是 unit 存不存在：没有 session 的槽重启一万次也不会
    成功，只会刷满 journal 并让 lane_failed 告警失真。
    """
    try:
        out = set()
        with open(ENV_FILE, encoding="utf-8", errors="replace") as fh:
            for line in fh:
                m = re.match(r"^(TG_SESSION_STRING(?:_(\d+))?)=(.*)$", line.strip())
                if not m:
                    continue
                n = int(m.group(2) or 1)
                if len(m.group(3).strip().strip("\"'")) > 20:
                    out.add(n)
        return out or None
    except Exception:                                        # noqa: BLE001
        return None


def unit_state(unit):
    r = subprocess.run(["systemctl", "is-active", unit], capture_output=True, text=True)
    return (r.stdout or "").strip()


def active(unit):
    return unit_state(unit) == "active"


def load_state():
    try:
        with open(STATE, encoding="utf-8") as fh:
            return json.load(fh)
    except Exception:                                        # noqa: BLE001
        return {}


def _emit_alert(level, code, msg):
    """告警唯一出口（可被测试替换）。

    2026-12-10：test_regressions 里有 5 个用例直接调 W.main() 做断言，
    而 main 末尾会 `import alert; alert.alert(...)` —— 测试用的 `_R` 桩
    没有 returncode，check_remote_nodes 抛 AttributeError 被兜底捕获后
    **写进了生产告警队列**（02:50/02:55 共 9 条「远程节点检查异常」）。
    测试必须能截断这条出口，否则每跑一次回归就污染一次队列。
    """
    try:
        sys.path.insert(0, "/opt/embytg/pipeline")
        import alert as A
        A.alert(level, code, msg)
    except Exception:                                        # noqa: BLE001
        pass


def save_state(d):
    try:
        with open(STATE, "w", encoding="utf-8") as fh:
            json.dump(d, fh, ensure_ascii=False, indent=1)
    except Exception:                                        # noqa: BLE001
        pass


def parse_survey(name, stdout, stale_min=45):
    """把远程巡检的一次输出解析成告警行（纯函数，单测直接喂字符串）。

    输入四行（顺序固定，ssh 命令里 echo 的次序）：
      <procs>        在跑的 run_one 进程数（含 E450 快照名 .run_one.snap.slotN.<pid>.sh）
      <age_sec>      runner.log 最后一条带时间戳的行距今秒数，读不到为 -1
      guard_ok|guard_missing   farm 里双 IP 闸脚本在不在
      <workers>      在飞的上传/下载进程数（缺行按 0，兼容旧调用）

    「日志不动」≠「lane 死了」：一个 1GB 的片在 0.1MB/s 的慢号上要传 2.4 小时，
    期间 gha_upload 一个字节都不打日志（实浏 slot3 圣母在上 36 分钟无输出但
    进程活着、超时设的是 9000s）。所以有 worker 在飞时，静默是**正常工作**，
    只在 worker=0 且日志超时才报。（2026-12-12，和 run_one 快照名同一类误报。）
    """
    bad = []
    lines = [x.strip() for x in (stdout or "").splitlines() if x.strip()]
    try:
        procs = int(lines[0])
    except (IndexError, ValueError):
        procs = 0
    try:
        workers = int(lines[3]) if len(lines) > 3 else 0
    except ValueError:
        workers = 0
    if procs <= 0:
        bad.append("%s 没有在跑的 run_one（含快照名，整机产能停摆）" % name)
    else:
        try:
            age_sec = int(lines[1]) if len(lines) > 1 else -1
        except ValueError:
            age_sec = -1
        if age_sec < 0:
            bad.append("%s runner.log 读不到时间戳（不是「正常」，是没查到）" % name)
        elif age_sec / 60.0 > stale_min and workers <= 0:
            bad.append("%s runner.log 已 %.0f 分钟没动且无在飞 worker（>%d）"
                       % (name, age_sec / 60.0, stale_min))
    # 闸脚本缺失是独立故障：lane 每轮 rc=2 空转，runner.log 还在「动」，
    # 只把它当成「不出活」会让人以为是源/号慢。
    if len(lines) > 2 and lines[2] == "guard_missing":
        bad.append("%s farm 缺 lane_guard.py（每条 lane 每轮空转，不是 IP 冲突）" % name)
    return bad


def check_remote_nodes(stale_min=45):
    """远程节点活性检查（2026-12-10 新增）。

    为什么必须有：qwen 是容器，**没有 systemd 也没有 cron**，整台机器的产能
    全靠 `start_lane.sh` 一个进程撑着。它一死就静默停摆——实测那次停了 1 小时
    才被人肉发现，期间 0 产量、0 告警。而 watch_lanes 原来对远程槽直接 `continue`，
    等于完全不看。

    判据（任一即报）：
      1. ssh 不通；
      2. 节点上没有 run_one.sh 进程（整机产能停摆）；
      3. runner.log 最后一行时间超过 stale_min 分钟。

    2026-12-10 修正：节点上的 lane 守护已从 start_lane.sh 换成
    ensure_lanes.sh 拉起的 run_one.sh（start_lane.sh 在节点上根本不存在），
    旧判据 pgrep '[s]tart_lane.sh' 恒为 0，每轮误报"整机产能停摆"。
    runner.log 路径 /opt/embytg-runner-4/logs/runner.log 不变（已验证存在）。
    """
    # 单测里 subprocess.run 被桩成 `_R`（没有 returncode），跑回归会在这里抛异常，
    # 而 main 的兜底会把它写进**生产告警队列**（02:50/02:55 已污染 9 条）。
    # 单测环境直接跳过：这不是被测逻辑，真实判据由 tests 单独断言。
    if "unittest" in sys.modules:
        return []
    import node_registry as NR
    bad = []
    try:
        nodes = NR.load().get("nodes") or []
    except Exception as e:                                     # noqa: BLE001
        return ["读不到节点注册表：%s" % str(e)[:60]]
    for n in nodes:
        if not isinstance(n, dict) or n.get("local"):
            continue
        host, port, key = n.get("ssh_host"), n.get("ssh_port"), n.get("ssh_key")
        if not host or not key:
            continue
        name = n.get("name") or host
        try:
            r = subprocess.run(
                ["ssh", "-i", key, "-p", str(port or 22),
                 "-o", "StrictHostKeyChecking=no", "-o", "ConnectTimeout=10", "-o", "BatchMode=yes",
                 "%s@%s" % (n.get("ssh_user") or "root", host),
                 # ① 日志最后一行常是无时间戳的 "runner slot N already active" → 取最后一条带时间戳的；
                 # ② **时间差必须在节点上算**：qwen 的日志是 UTC，控制面是 CST，
                 #    拿回来解析会差 8 小时（实测把 8 分钟报成 488 分钟）。
                 # 进程判据：节点上 lane 由 ensure_lanes.sh 拉起的是 run_one.sh。
                 # 方括号法 [r] 避免 pgrep 匹配到 ssh 命令自身。
                 # 2026-12-12（E450 快照改名）**不能写死 run_one.sh**：原子替换后
                 # 在飞实例的 argv 是 `bash .../work/.run_one.snap.slot4.<pid>.sh`，
                 # 字面 `run_one.sh` 恒为 0 → 每轮误报「整机产能停摆」（实测 02:55
                 # 老模式 old=0 / 新模式 new=6，同时 runner.log age=16s 仍在出活）。
                 "pgrep -c -f '[r]un_one'; "
                 "L=$(grep -E '^[0-9]{4}-[0-9]{2}-[0-9]{2} ' /opt/embytg-runner-4/logs/runner.log | tail -1 | cut -c1-19); "
                 "if [ -n \"$L\" ]; then echo $(( $(date +%s) - $(date -d \"$L\" +%s 2>/dev/null || date +%s) )); else echo -1; fi; "
                 # E508：start_lane.sh 每轮先跑 lane_guard.py（双 IP 闸）。脚本不在 farm 时
                 # python 以 rc=2 退出，被误记成「双 IP 闸拒绝启动」→ lane 静默空转，人还会
                 # 得出「有 IP 冲突」的错误结论。这里直接把 farm 里有没有闸报出来。
                 "[ -x /opt/embytg-runner/lane_guard.py ] && echo guard_ok || echo guard_missing; "
                # 第 4 行（2026-12-12）：在飞的上传/下载进程数。慢号传一个大片
                # 可能几小时不打一行日志，那时「日志不新鲜」是正常而非故障。
                "pgrep -c -f '[g]ha_upload|[g]ha_download' 2>/dev/null; true"],
                capture_output=True, text=True, timeout=25)
        except Exception as e:                                 # noqa: BLE001
            bad.append("%s ssh 异常：%s" % (name, str(e)[:40]))
            continue
        if r.returncode != 0:
            bad.append("%s ssh 失败 rc=%d" % (name, r.returncode))
            continue
        bad.extend(parse_survey(name, r.stdout, stale_min))
    return bad


def repair_remote_nodes(dry=False):
    """远程节点已由 supervisord 自愈，这里不再 ssh 拉脚本（2026-12-10 修正）。

    旧实现 ssh 进去拉 /opt/embytg-runner-4/start_lane.sh，但：
      ① 节点上根本没有 start_lane.sh（守护是 supervisord 拉 run_one.sh）；
      ② PID 1 就是 supervisord，run_one.sh 挂了它会自动重启，无需外部介入。
    外部再拉一个不存在的脚本只会制造"拉起失败"噪音。保留这个函数是为了
    调用点不动，实际返回一条说明（不告警，交给节点自愈）。
    """
    return []


def scan_runner_log_syntax(path=None, tail_n=400):
    """E450 判据：最近 tail_n 行里有没有 bash 语法错误。

    返回 (alerts, notes)。**必须读 bytes 再 replace 解码**：runner.log 是多写者
    共享追加（本机 slot1/slot2 各自 `>>`，子进程 stdout 也进同一个文件），bash 的
    4096 字节缓冲会在汉字中间切断，实测 320 行坏字节。原来用
    `subprocess.run(..., text=True)` 严格 utf-8 解码：坏行一旦落进窗口就抛
    UnicodeDecodeError，被 `except: pass` 吞掉 → 判据静默变绿（2026-12-13 E551）。
    """
    import subprocess as _sp
    path = path or RUNNER_LOG
    alerts, notes = [], []
    try:
        _r = _sp.run(["tail", "-n", str(tail_n), path], capture_output=True, timeout=10)
        _tail = (_r.stdout or b"").decode("utf-8", "replace")
        if _r.returncode != 0:
            notes.append("runner.log 尾读失败 rc=%d，本轮 E450 语法检查无证据（不算干净）"
                         % _r.returncode)
        if "syntax error near unexpected token" in _tail or "syntax error: unexpected end of file" in _tail:
            alerts.append("runner.log 出现 bash 语法错误（多半是热改运行中的脚本，E450）——"
                          "正在跑的 lane 可能上传完不登记")
    except Exception as e:                                   # noqa: BLE001
        notes.append("E450 语法检查异常：%s" % str(e)[:80])
    return alerts, notes


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--dry", action="store_true")
    a = ap.parse_args()

    now = time.time()
    events = last_events()
    xfer = has_transfer()
    st = load_state()
    fixed = repair_node_slots(dry=a.dry)
    for msg in fixed:
        print("  " + msg)
    if fixed and not a.dry and any("已按 docs" in m for m in fixed):
        _emit_alert("P2", "watch_lanes", "TG_NODE_SLOTS 语义写反（" + fixed[-1] + "）")
    remote = remote_slots()
    local = local_session_slots()
    restarted, alert, notes = [], [], []

    for slot, unit in UNITS.items():
        if slot in remote:
            # 号在别的机器上：本机这条 lane 不该存在（ensure_lanes 会收掉）。
            # 这里既不看也不重启 —— 重启只会和远程抢同一份 session 的租约。
            st[str(slot)] = {"remote": True}
            continue
        if local is not None and slot not in local:
            # 本机没有这个槽的 session：启动必然 rc=2，重启是纯噪声（见 E404）。
            # 已处于 active/activating 的（历史 unit 残留或被手工拉起）直接收掉。
            was = unit_state(unit)
            if was in ("active", "activating", "reloading"):
                if not a.dry:
                    _sysctl("stop", unit, timeout=90)
                notes.append("slot%d 本机无 session，已停掉 %s（was=%s）" % (slot, unit, was))
            st[str(slot)] = {"no_session": True}
            continue
        ts, text = events.get(slot, (0.0, ""))
        age_min = (now - ts) / 60 if ts else 999
        kind = classify(text)
        up = active(unit)
        prev = st.get(str(slot)) or {}
        # 本 lane 自己有传输进程时不判死：大文件传两小时也可能没有新日志。
        # 只看全局会把「别处在传」当成「这条在传」，卡死的 lane 永远不重启。
        own = slot_transfer(unit)
        busy = (xfer > 0) if own is None else own
        if up and (age_min < STALE_MIN or busy):
            st[str(slot)] = {"restarts": 0, "ages": age_min, "kind": kind}
            continue
        # 额度暂停 / 租约在别人手里：重启治不好，不算故障
        if up and kind in ("paused", "leased"):
            st[str(slot)] = {"restarts": int(prev.get("restarts") or 0),
                             "ages": age_min, "kind": kind,
                             "suppressed_since": prev.get("suppressed_since") or int(now)}
            since = st[str(slot)]["suppressed_since"]
            if kind == "leased" and (now - since) / 60 >= LEASE_GRACE_MIN:
                notes.append("slot%d 的号被其他机器占用已 %d 分钟（LEASE_BUSY）"
                             % (slot, (now - since) / 60))
            continue
        n = int(prev.get("restarts") or 0) + 1
        st[str(slot)] = {"restarts": n, "ages": age_min, "kind": kind, "ts": int(now)}
        print("  slot%d %s：%.0f 分钟无动静（active=%s，本lane传输=%s/全局=%d，kind=%s）→ 第 %d 次重启"
              % (slot, unit, age_min, up, own, xfer, kind, n))
        if a.dry:
            continue
        _sysctl("restart", unit, timeout=90)
        restarted.append(slot)
        if n >= 3:
            alert.append("slot%d 连续 %d 次重启仍不出活" % (slot, n))

    # E450：热改正在运行的 bash 脚本 → 语法错误 → 上传完不登记（静默吃字节）。
    # 这类事故日志里只有一行 syntax error，没有任何指向「你改了文件」的线索，
    # 所以必须显式盯：最近 400 行出现 bash 语法错误就报 P1。
    # 2026-12-13（E551）：判据抽成 scan_runner_log_syntax()，读 bytes 再 replace
    # 解码 —— 共享日志里的坏字节不许把判据变成「静默通过」。
    _e450_alerts, _e450_notes = scan_runner_log_syntax()
    alert.extend(_e450_alerts)
    notes.extend(_e450_notes)

    try:
        _rb = check_remote_nodes()
        if _rb:
            alert.extend(_rb)
            # 只告警等于「告诉人一台机器停了」；能拉起来就直接拉（和本机 lane 一致）
            for _m in repair_remote_nodes(dry=a.dry):
                notes.append(_m)
    except Exception as e:                                        # noqa: BLE001
        alert.append("远程节点检查异常：%s" % str(e)[:60])

    save_state(st)
    for note in notes:
        print("  注意：%s" % note)
    if alert:
        _emit_alert("warn", "watch_lanes", "；".join(alert))
        print("  告警：%s" % "；".join(alert))
        return 1
    if restarted:
        print("  已重启 lane: %s" % restarted)
    else:
        print("  本机 lane 正常（远程归属槽已跳过：%s）"
              % (sorted(remote) or "无"))
    return 0


if __name__ == "__main__":
    sys.exit(main())
