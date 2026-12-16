#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""timer_audit.py — 每天巡检「定时任务 + runner」日志，出事故必须留痕。

用户口径（2026-11-23）：
  「记得日志一定要记录出事情 其次就是每天的定时任务也要检查日志」

此前的问题：daily_ops 检查的是业务指标（五账、磁盘、队列），**从不看 journal**。
于是 `embytg-ghsync` 连续几天推送失败、`embytg-mount` 偶发掉挂载、
runner 每分钟刷 no_session —— 全都躺在日志里没人看。事故不是没发生，
是没被记录成事故。

本脚本做三件事：
  1. 扫 embytg-* 单元的失败（Failed with result / 非零退出）
  2. 统计 runner loop.log 的退出码与原因分布（rc=1 / no_session / no_job …）
  3. 有**新增**失败 → 写 alerts 日志 + 走 alert.py 出口；全绿 → 只留一行摘要

2026-11-23（E198）——「同一场事故别报第二遍」：
  旧判据把所有单元近 24h 的 failure 全量再报一次。于是 07:37 那批
  「run_one 以 rc=1 表示没活干」的架构问题（364 条）被每一次巡检重复告警，
  第二天又因为窗口还盖着它再报一遍；真正的性质是**已经修好的旧事故**，
  却永远占用告警位，把新事故挤掉。
  现在每个单元记 journal cursor，只报 cursor 之后的新失败；
  首次运行/换机没有 cursor 时退回「上次巡检时间之后」，再退回 24h 窗口。
  同时 runner 判据只数**真正领到活**的迭代（dur>=20s）——3 秒就退出的
  空转探测不是失败，之前 80% 的「失败率」全是这类空转。

用法：
  python3 timer_audit.py            # 人读
  python3 timer_audit.py --json     # 机读
  python3 timer_audit.py --quiet    # 只在有失败时输出（给 timer 用）
  python3 timer_audit.py --no-alert # 人工排查用：只打印+落状态，不往告警队列塞一条
                                    # （否则「跑一次看看」会把诊断动作本身变成一条告警）

退出码（2026-11-25 E210）：0 = 巡检跑完（有没有事故都是 0），2 = 巡检自身异常。
事故只走 alert()/本地队列；别再让「报了事故」把 unit 标成 failed，
那会让下一次巡检把 logaudit 自己报成新事故（自激）。
"""
import json
import os
import re
import shlex
import subprocess
import sys
import time

HERE = os.path.dirname(os.path.abspath(__file__))
RUNNER_LOG = "/opt/embytg-runner/logs/loop.log"
STATE = os.path.join(HERE, ".timer_audit.json")
FAIL_RE = re.compile(r"Failed with result '([^']+)'")
# 故意的 stop/restart：stop 走 SIGTERM，143 = 128+15。见 _failure_lines 的 E298 注释。
SIGTERM_MARKS = ("status=143/n/a", "status=15/TERM", "code=killed, status=15")
REASON_RE = re.compile(r"reason=([a-z_0-9]+)")
CURSOR_RE = re.compile(r"cursor:\s*(\S+)")


def _sh_rc(cmd, timeout=60):
    try:
        r = subprocess.run(cmd, shell=True, capture_output=True, text=True,
                           timeout=timeout)
        return (r.stdout or ""), r.returncode
    except Exception:                                       # noqa: BLE001
        return "", 127


def _sh(cmd, timeout=60):
    return _sh_rc(cmd, timeout)[0]


def journal_cursor(unit):
    """单元当前 journal 游标；拿不到返回空串。"""
    out = _sh("journalctl -u %s -n0 --show-cursor --no-pager -o cat 2>/dev/null"
              % shlex.quote(unit), timeout=15)
    m = CURSOR_RE.search(out)
    return m.group(1) if m else ""


def _unit_fail_re(unit):
    """只认 systemd 自己写的失败行：行首 `<unit>: Failed with result …`，
    或默认格式里的 `… systemd[1]: <unit>: Failed with result …`。

    2026-12-01（E264）：巡检把「别的单元的失败原因」打印进自己的 journal，
    下一轮扫 embytg-logaudit 时，那条**报告文本**里含有
    `embytg-tgpipe.service: Failed with result 'exit-code'.`，被旧判据
    当成 logaudit 自己的失败（window_fails=1）。判据要回答的是
    「这个单元有没有失败」，不是「这个单元的日志里有没有出现过这句话」。
    报告行前面是 `| `，既不匹配行首也不匹配 `systemd[pid]: ` → 不计。
    """
    return re.compile(r"(?:^|systemd\[\d+\]: )%s: Failed with result '([^']+)'"
                      % re.escape(unit))


def _failure_lines(txt, unit=None):
    """返回 (失败次数, 最后一条原因)。失败计数只看 systemd 的 result 行。

    unit 给了就只数该单元自己的失败行 —— 防止把引用/转述的失败算到自己头上
    （E264：巡检报告里的 `| embytg-x.service: Failed with result …` 是文本，
    不是该单元真的失败）。

    2026-12-02（E298）：**`systemctl restart` 也算失败**。stop 走 SIGTERM，进程
    以 143 退出，systemd 记 `Failed with result 'exit-code'` —— 于是每次正常重挂
    都被记一笔，加起来的「mount×12」一天报一次。判据：Failed 行前面 6 行内出现
    `status=143/n/a` / `status=15/TERM`（SIGTERM），就是故意的停/重启，不计；
    真崩（rc=1、OOM 的 status=9）前面没有这些痕迹，照报。
    """
    pat = _unit_fail_re(unit) if unit else FAIL_RE
    fails = []
    last = ""
    lines = txt.splitlines()
    for i, line in enumerate(lines):
        m = pat.search(line)
        if not m:
            continue
        # 2026-12-12（E506 残留）：`code=killed, status=15/TERM` 的系统日志里，
        # systemd 写的是 `Failed with result 'signal'`，不是 'exit-code'。旧判据只
        # 放行 'exit-code'，于是同一个良性 SIGTERM 在 wake_check 里（E506 已修）
        # 是良性的、在巡检里仍是「新失败」——08:05 的「sidecarcheck×1」就是这么来的。
        # E298 的语义是「SIGTERM = 故意的停/重启」，与 result 的用词无关。
        if m.group(1) in ("exit-code", "signal"):
            near = " ".join(lines[max(0, i - 6):i])
            if any(k in near for k in SIGTERM_MARKS):
                continue
        fails.append(m.group(1))
        last = line.strip()[:160]
    if not last:
        for line in reversed(lines):
            if "error" in line.lower():
                last = line.strip()[:160]
                break
    return len(fails), last


UNIT_SUFFIX_RE = re.compile(
    r"^[A-Za-z0-9@:_.\-\\]+\.(?:service|timer|socket|mount|target|path|slice|"
    r"scope|automount|device|swap)$")


def _unit_names(raw):
    """把 `systemctl list-units` 的输出解析成单元名。

    2026-12-11（E492）：`--no-legend` **不去掉**失败/未激活单元前面的 `●`
    标记，而标记与单元名之间是**空格**：
    `● embytg-mount.service loaded failed failed ...`。
    旧代码 `awk '{print $1}'` 于是拿到 `●`，单元名被丢掉 —— 正好在最该被
    巡检的时刻漏报（单元一进 failed 就从列表里消失），状态文件里还留下
    一条名为 `●` 的垃圾游标（现场证据）。
    两层兜底：调用处带 `--plain`（systemd 自己不写标记）；这里逐 token 找
    第一个匹配单元名语法的 token，标记/图例/`0 loaded units listed.` 都丢弃。
    """
    out = []
    for line in (raw or "").splitlines():
        for tok in line.split():
            name = tok.strip("●*×").strip()
            if UNIT_SUFFIX_RE.match(name):
                out.append(name)
                break
    return out


def service_failures(hours=24, cursors=None, since_ts=None):
    """每个 embytg 单元**自上次巡检以来**的失败次数与最后一条原因。

    取数优先级：
      1. 该单元上次记下的 journal cursor（精确，不受 24h 窗口限制）
      2. 上次巡检的时间戳（首次升级后没有 cursor 的迁移路径）
      3. 近 hours 小时（全新安装）
    窗口内的历史失败数另存 window_fails，只作背景，不触发告警。
    """
    cursors = cursors or {}
    units = _unit_names(_sh(
        "systemctl list-units 'embytg-*' --all --no-legend --plain --no-pager "
        "| awk '{print $1}'"))
    out = []
    new_cursors = {}
    for u in units:
        window = _sh("journalctl -u %s --since '-%dh' --no-pager -o cat"
                     % (shlex.quote(u), hours), timeout=30)
        window_fails, last = _failure_lines(window, u)

        new_txt, mode = "", "window"
        cur = cursors.get(u)
        if cur:
            new_txt, rc = _sh_rc("journalctl -u %s --after-cursor=%s "
                                 "--no-pager -o cat"
                                 % (shlex.quote(u), shlex.quote(cur)))
            # cursor 可能因 journal 轮转失效 → 退回时间判据，不要静默漏报
            mode = "cursor" if rc == 0 else ""
        if mode != "cursor" and since_ts:
            new_txt = _sh("journalctl -u %s --since '@%d' --no-pager -o cat"
                          % (shlex.quote(u), int(since_ts)), timeout=30)
            mode = "since"
        if mode not in ("cursor", "since"):
            mode = "window"

        if mode == "window":
            new_fails, last_new = window_fails, last
        else:
            new_fails, last_new = _failure_lines(new_txt, u)

        new_cursors[u] = journal_cursor(u) or cursors.get(u, "")

        if not new_fails and not window_fails:
            continue
        out.append({"unit": u, "fails": new_fails, "window_fails": window_fails,
                    "mode": mode, "last": last_new or last})
    out.sort(key=lambda x: (-x["fails"], -x["window_fails"]))
    return out, new_cursors


def runner_stats(since_ts=None):
    """loop.log 里最近 24h 的退出码与原因分布。

    判据用 **EXIT 行**（真领到活、真跑完的单）而不是 [loop] idle 行：
    空转探测的 rc=1 表示 no_job/no_session/source_budget，是调度状态不是失败；
    旧版把这些一起计数，得出「80% 失败率」的假信号。
    since_ts 之后的失败另记 job_fail_new —— 巡检只对新失败告警。

    2026-11-24（E202）：**没有领到活的 EXIT 也不是失败。**
    上一版仍把 `[slot3] NOJOB … IDLE_WITH_ERRORS` 后的 `EXIT rc=1` 当成整单失败，
    于是「三个号都被租约占住、一条 lane 领不到单」这种调度状态又变成告警
    （06:49 的「整单失败×5」里 4 条就是它）。现在按 slot 记账：
    只有该 slot 自上次 EXIT 以来出现过 CLAIMED（真领到活）且 rc≠0 才算失败。

    另加两条**静默判据**（这是 2026-11-24 停摆 8h 没人知道的直接原因）：
      · last_exit_ts：最后一次 EXIT 距今多久 —— 一条 lane 八小时没跑完过任何单，
        日志里不会出现任何错误行，只能靠「时间」判定。
      · lock_blocked：`runner slot N already active` 的刷屏次数 —— 心跳泄漏
        持有 slot 锁的指纹。
    """
    if not os.path.exists(RUNNER_LOG):
        return {"exists": False}
    cutoff = time.time() - 24 * 3600
    job_rc0 = job_rc1 = 0
    job_fail_new = job_done_new = 0
    job_reject_new = 0
    idle_rc1 = 0
    idle_exit_rc1 = 0
    lock_blocked = 0
    last_exit_ts = 0
    log_start_ts = 0
    claimed = {}                                 # slot -> 自上次 EXIT 以来是否领到活
    pending = {}         # slot -> 已 EXIT、等 RUN_SUMMARY 判原因的单（E400）
    reasons = {}

    def _settle(slot, reason=None, result=None):
        """EXIT + 紧随的 RUN_SUMMARY(reason=…,result=…) 一起判定。

        2026-12-11（E483）：**RUN_SUMMARY 的 result= 才是权威判据。**
        08:05 那轮把 11 条记为「整单失败」，其中 2 条是
        `result=idle reason=lease_busy`（同机/跨机另一个进程持有这份 session，
        run_one 按 E469 主动让路并显式写了 result=idle），旧代码只看 rc≠0+领到活
        就计数，把「让路」报成失败。run_one 已经用 result 表达了这次跑是
        ok/idle/fail，巡检没有理由再自推一遍。
        RUN_SUMMARY 缺席（进程被 kill / 日志截断）时退回旧语义：rc≠0 且领到活 = 失败。
        """
        nonlocal job_fail_new, job_done_new, job_reject_new
        p = pending.pop(slot, None)
        if not p:
            return
        if since_ts and p["ts"] >= since_ts:
            job_done_new += 1
            if p["rc"] != 0 and p["work"]:
                if result in ("ok", "idle"):
                    return                                # 跑完/让路，不是失败
                if reason and reason in POLICY_REASONS:
                    job_reject_new += 1
                else:
                    job_fail_new += 1

    try:
        with open(RUNNER_LOG, encoding="utf-8", errors="replace") as fh:
            for line in fh:
                if "already active" in line:
                    # 这些行是 run_one 抢锁失败时 echo 的，**不带时间戳**，
                    # 只能计总数、由巡检比对上一轮的总数得出增量。
                    lock_blocked += 1
                    continue
                if line[:2] != "20":
                    continue
                try:
                    ts = time.mktime(time.strptime(line[:19], "%Y-%m-%d %H:%M:%S"))
                except Exception:                            # noqa: BLE001
                    continue
                if not log_start_ts:
                    log_start_ts = int(ts)
                if ts < cutoff:
                    continue
                m = REASON_RE.search(line)
                if m:
                    reasons[m.group(1)] = reasons.get(m.group(1), 0) + 1
                sm = re.search(r"\[slot(\d+)\]", line)
                slot = sm.group(1) if sm else ""
                if slot and "CLAIMED" in line:
                    claimed[slot] = True
                if slot and "RUN_SUMMARY" in line:
                    rm = re.search(r"\brun=(\S+)\s+result=(\S+)", line)
                    p = pending.get(slot)
                    if p and rm and p["run"] == rm.group(1):
                        _settle(slot, m.group(1) if m else None, rm.group(2))
                    continue
                em = re.search(r"\bEXIT\s+(\S+)\s+rc=(\d+)", line)
                if em:
                    rc = int(em.group(2))
                    got_work = claimed.get(slot, False)
                    claimed[slot] = False
                    last_exit_ts = max(last_exit_ts, int(ts))
                    if rc == 0:
                        job_rc0 += 1
                    else:
                        job_rc1 += 1
                        if not got_work:
                            idle_exit_rc1 += 1
                    _settle(slot)                            # 上一单没等到 RUN_SUMMARY → 按失败记
                    pending[slot] = {"run": em.group(1), "ts": int(ts),
                                     "rc": rc, "work": got_work}
                    continue
                if "[loop] idle rc=" in line and " rc=1 " in line:
                    idle_rc1 += 1
        for _s in list(pending):                         # 日志末尾未等到 RUN_SUMMARY
            _settle(_s)
    except Exception:                                       # noqa: BLE001
        return {"exists": True, "error": "read_failed"}
    silent_from = last_exit_ts or log_start_ts
    return {"exists": True, "rc0": job_rc0, "rc1": job_rc1,
            "job_fail_new": job_fail_new, "job_done_new": job_done_new,
            "job_reject_new": job_reject_new,
            "idle_rc1": idle_rc1, "idle_exit_rc1": idle_exit_rc1,
            "lock_blocked": lock_blocked, "last_exit_ts": last_exit_ts,
            "log_start_ts": log_start_ts,
            "silent_sec": int(time.time() - silent_from) if silent_from else None,
            "reasons": dict(sorted(reasons.items(), key=lambda x: -x[1])[:8])}


def _load_state():
    try:
        with open(STATE, encoding="utf-8") as fh:
            return json.load(fh) or {}
    except Exception:                                       # noqa: BLE001
        return {}


def _paused():
    """人为暂停期间「没产出」是设计内的，不能当停摆报。"""
    for name in (".gha_paused", ".gha_paused_new", ".gha_paused_all"):
        if os.path.exists(os.path.join(HERE, name)):
            return True
    return False


SILENCE_SEC = int(os.environ.get("TIMER_AUDIT_SILENCE_SEC", 2 * 3600))
# E665：进程起点只有 jiffies 精度（10ms）；快照 `cp 完立刻 exec` 的 mtime 与起点
# 只差 1–2ms，零容差会把「按设计先写后跑」判成就地改写。见 script_edit_hazard()。
EDIT_GRACE_S = float(os.environ.get("TIMER_AUDIT_EDIT_GRACE_S", 0.05))
LOCK_STUCK_NEW = int(os.environ.get("TIMER_AUDIT_LOCK_SPAM", 40))
LANE_HOLD_WARN_SEC = int(os.environ.get("TIMER_AUDIT_LANE_HOLD_SEC", 1200))

# 2026-12-07（E400）：**按剧本主动放弃 ≠ 整单失败。**
# 08:58 slot2 领到「全职猎人 S01E13 2160p」，实测 480x320（34MB 的假 4K），
# 质量闸门按红线拒绝、cancel_claim(quality_rejected)、rc=1 —— 这是**policy 正确执行**，
# 旧判据却把它记成「整单失败×1」塞进告警队列。同类还有 resume_scan_needs_user_session
# （bot session 没有 GetHistory，按 E074 主动让路）。
# 这两类退出码只记 job_reject（不进失败数）；只有单次巡检里策略放弃堆到 POLICY_SPIKE，
# 才说明源池/会话能力出问题（假 4K 泛滥、bot 会话全被派到需要 resume scan 的活），报一条 warn。
#
# 2026-12-08（E418）：同一条道理漏了两个**设计内的闸门**，于是 08:05 天天报
# 「整单失败×9~12」（12-05/06/07/08 连续四天）：
#   source_too_slow —— E216 的整单 ETA 闸门：用本轮实测速率推剩余 ETA，超 6000s
#                      立刻早停 rc=7，manifest 保留区段，换号/换源重排。主动放弃。
#   source_budget   —— 源日额度闸门：额度用完就换源，条目回队列。不是崩溃。
# 这两类只记 job_reject；真正该看的「领到活却下载/上传失败」（download_rc_* /
# zero_progress / upload_rc_*）仍然照报 —— 别把真故障一起静音。
#
# 2026-12-13（E586）：**上传侧的同一个闸门漏了名字。** run_one.sh 把 pc_upload
# 的 rc=7 写成 reason="eta_too_slow"（pc_upload.py:E216 的整单 ETA 闸门：按实测
# 速率推剩余 ETA 超预算就早停，manifest 已完成区段全保留、claim 立刻释放、下一
# 轮换号续传 —— 和 source_too_slow 是同一类「这个号现在跑不完」，不是文件坏）。
# 但 POLICY_REASONS 里只有 source_too_slow，于是 21:30 的巡检把当天 5 次
# eta_too_slow 当成整单失败，报出「整单失败×7」（另 2 条是 E566/E568 已修的
# keep 路径错误）。判据按「谁写了这个 reason、是不是设计内让路」对齐，不按字符串
# 猜：真实吞吐下滑有 upload_zero/upload_fail 的按号 P2 兜底，成批放弃有
# POLICY_SPIKE 兜底，所以这里只记 job_reject 不会静音真故障。
POLICY_REASONS = {"quality_rejected", "resume_scan_needs_user_session",
                  "source_too_slow", "source_budget",
                  # 上传侧 E216 闸门（run_one.sh: upload rc=7 → eta_too_slow）
                  "eta_too_slow",
                  # 2026-12-11（E483）：pc_upload rc=9 = 凭据闸门拒绝（同一份 session
                  # 已被别的进程持有）。run_one 在 stage=upload 时映射成 lease_busy，
                  # 但其它 stage 仍会漏成 upload_rc_9 —— 语义相同，都是让路，不是失败。
                  "upload_rc_9"}
POLICY_SPIKE = int(os.environ.get("TIMER_AUDIT_POLICY_SPIKE", 8))


def lane_lock_health():
    """E211：lane 选择锁被单个进程长期持有 = 该 lane 整条线领不到活。

    事故（2026-11-25）：fill 的 selector 卡在没有超时的 TLS 读上 3h20m，
    一直持有 `.gha_next.fill.lock`。三条 fill lane 每轮等满 900s 后
    `reason=busy` 退出 —— 洗版 3 小时零领取，而旧巡检只看得见「runner 没产出」，
    看不出是「锁被谁占着」。判据：holder 文件里的 held_sec 超过阈值且进程还活着。
    """
    import glob
    out = []
    for p in sorted(glob.glob(os.path.join(HERE, ".gha_next.*.lock.holder"))):
        try:
            with open(p, encoding="utf-8") as fh:
                d = json.load(fh)
        except Exception:                                # noqa: BLE001
            continue
        pid = int(d.get("pid") or 0)
        alive = False
        if pid:
            try:
                os.kill(pid, 0)
                alive = True
            except OSError:
                alive = False
        held = int(d.get("held_sec") or 0)
        if not alive:
            continue                                     # 进程已死，flock 已释放
        if held >= LANE_HOLD_WARN_SEC:
            out.append({"lane": d.get("lane"), "pid": pid, "held_sec": held,
                        "stage": d.get("stage")})
    return out



def _proc_start_wall(pid):
    """进程启动的墙钟时间（秒）。/proc/pid/stat 第 22 字段是开机后的 jiffies。"""
    try:
        with open("/proc/%d/stat" % pid, "rb") as fh:
            raw = fh.read().decode("utf-8", "replace")
        rest = raw[raw.rindex(")") + 2:].split()      # comm 里可能有空格/括号
        start_ticks = int(rest[19])                    # 22 - 3
        with open("/proc/uptime") as fh:
            up = float(fh.read().split()[0])
        return time.time() - up + start_ticks / os.sysconf("SC_CLK_TCK")
    except Exception:                                  # noqa: BLE001
        return None


def script_edit_hazard(roots=("/opt/embytg", "/opt/embytg-runner")):
    """E455：常驻 shell 进程正在执行的脚本被**就地**改写。

    bash 边读边执行：cp/patch/scp 覆盖同一 inode 后，正在跑的进程会从旧字节偏移
    继续读新文件 → 执行半行命令，返回码随内容而定。实测 2026-12-10 01:55:52
    就地部署 run_one.sh，01:56:43 与 02:05:50 两条 lane 先后 rc=2 → systemd 判
    failed，日志里只剩「config error rc=2」，真因（脚本被改）一点痕迹都没有。

    判据（只有**同一 inode** 才算）：进程 fd 指向脚本 + 路径 inode 与 fd inode
    相同（没被 mv 换掉）+ 路径 mtime 晚于进程启动时间（写发生在它开始执行之后）。
    python 脚本不在此列：解释器启动时整份读入，改写不会让它执行半行代码。

    E665（2026-12-16）：起点时间只有 jiffies 精度（10ms），而 runner_loop 每轮
    `cp run_one.sh .run_one.snap.<pid>.sh && bash 快照` 的 cp→exec 间隔就是毫秒级
    —— 实测 mtime 比算出的起点只早 **1.6ms**，零容差会把「按设计先写好再执行」的
    快照判成「被就地改写」（每天 08:05 的 P2 全凭这一毫秒抖动，慢号长单跑 6h 时
    几乎必中）。真实改写（部署/patch）发生在进程跑起来之后至少秒级，故给 50ms
    容差：mtime <= 起点 + 50ms 一律不算。
    """
    out = []
    try:
        pids = [int(x) for x in os.listdir("/proc") if x.isdigit()]
    except OSError:
        return out
    for pid in pids:
        try:
            with open("/proc/%d/comm" % pid) as fh:
                if fh.read().strip() not in ("bash", "sh", "dash"):
                    continue
        except OSError:
            continue
        start = _proc_start_wall(pid)
        if start is None:
            continue
        try:
            fds = os.listdir("/proc/%d/fd" % pid)
        except OSError:
            continue
        for fd in fds:
            try:
                tgt = os.readlink("/proc/%d/fd/%s" % (pid, fd))
            except OSError:
                continue
            if not tgt.startswith(roots) or not tgt.endswith(".sh"):
                continue
            try:
                st_path = os.stat(tgt)
                st_fd = os.stat("/proc/%d/fd/%s" % (pid, fd))
            except OSError:
                continue
            if st_path.st_ino != st_fd.st_ino:
                continue                    # 已原子替换 → 进程读的是旧 inode，安全
            if st_path.st_mtime <= start + EDIT_GRACE_S:
                continue                    # 写发生在启动之前/同一毫秒内，没有半行风险
            out.append({"pid": pid, "script": tgt,
                        "age_s": int(time.time() - st_path.st_mtime)})
    return out



def boot_unsafe_timers():
    """处于 active 但 `is-enabled` 不是 enabled 的 embytg-*.timer。

    为什么必须盯（2026-12-10）：`embytg-repair-lowq-movie.timer` 在
    COMMANDER §7 里是「每日 01:10 换源推进」的常设机制，12-10 现场却是
    `Active: active (waiting)` + `Loaded: ... disabled` —— 它是 12-08 被人
    手工 `systemctl start` 起来的，能一直跑到下次重启；重启后**不再被拉起**，
    每日换源静默停摆，日志里不会有一行错误（和 E313 源暂停同形的「看起来正常」）。

    判据只看 timer：service 由 timer 拉起，disabled 是正常的。
    `is-enabled` 取不到（未知）也报 —— 未知不等于安全。
    """
    out = _sh("systemctl list-units 'embytg-*.timer' --state=active "
              "--no-legend --no-pager 2>/dev/null", timeout=20)
    bad = []
    for line in out.splitlines():
        parts = line.split()
        if not parts or not parts[0].endswith(".timer"):
            continue
        unit = parts[0]
        en = _sh("systemctl is-enabled %s 2>/dev/null" % shlex.quote(unit),
                 timeout=10).strip()
        if en != "enabled":
            bad.append({"unit": unit, "state": en or "unknown"})
    return bad


def main():
    as_json = "--json" in sys.argv
    quiet = "--quiet" in sys.argv
    no_alert = "--no-alert" in sys.argv
    prev = _load_state()
    cursors = prev.get("cursors") if isinstance(prev.get("cursors"), dict) else {}
    since_ts = prev.get("ts")
    svc, new_cursors = service_failures(cursors=cursors, since_ts=since_ts)
    run = runner_stats(since_ts=since_ts)
    prev_run_raw = prev.get("runner")
    prev_run = prev_run_raw if isinstance(prev_run_raw, dict) else {}

    # 判据：自上次巡检以来有**新增**的单元失败或真·整单失败（领到活却 rc≠0）。
    # 24h 的历史失败只作背景：修好的事故不该每天重报一次。
    new_fail = sum(x["fails"] for x in svc)
    job_fail_new = int(run.get("job_fail_new") or 0)
    # E400：策略放弃（质量闸门拒绝假 4K、bot 会话让路给 resume scan）是正确执行，
    # 不计失败；单次巡检堆到 POLICY_SPIKE 才说明源池/会话能力出问题。
    job_reject_new = int(run.get("job_reject_new") or 0)
    policy_spike = job_reject_new >= POLICY_SPIKE
    rc1 = int(run.get("rc1") or 0)
    rc0 = int(run.get("rc0") or 0)
    bad_ratio = (rc1 / max(1, rc0 + rc1)) if (rc0 + rc1) >= 5 else 0.0

    # 静默判据：一条 lane 连续 N 小时没跑完过任何单 —— 日志里一个错误行都没有。
    silent_sec = run.get("silent_sec")
    paused = _paused()
    silent = (isinstance(silent_sec, int) and silent_sec >= SILENCE_SEC and not paused)

    # 锁卡死指纹：run_one 抢不到 slot 锁而空转的次数在两次巡检之间暴涨。
    cur_lock = int(run.get("lock_blocked") or 0)
    prev_lock = int(prev_run.get("lock_blocked") or 0)
    if "lock_blocked" not in prev_run:
        # 首次带这条判据运行（旧状态没有基线）→ 只记基线，不拿历史累计数当增量报警
        lock_new = 0
    else:
        lock_new = cur_lock - prev_lock
        if lock_new < 0:                 # 日志轮转 → 增量不可比，按全部算
            lock_new = cur_lock
    lock_stuck = lock_new >= LOCK_STUCK_NEW and not paused

    # E211：lane 选择锁持有超时 —— 一条 lane 整线领不到活，日志只有 reason=busy。
    lane_hold = [] if paused else lane_lock_health()
    # E455：常驻 bash 正在执行的脚本被就地改写（下次读到的就是半行命令）。
    script_edit = script_edit_hazard()
    # 2026-12-10：active 但没 enable 的 timer —— 重启后静默停摆（repair-lowq-movie 现场）。
    boot_unsafe = [] if paused else boot_unsafe_timers()

    # 2026-12-14（用户「减少误报率，一直在误报」）：**零星整单失败不是异常。**
    # 领到活、rc≠0 在正常运维里天天有（源站断流 / 慢号 ETA 放弃 / 假 4K 被拒），
    # 旧判据 `bool(job_fail_new)` 让「失败 1 次」也发一条 warn —— 近 48h 30 条
    # timer_audit 里绝大多数是这种。按号的真问题已有 upload_fail / upload_zero 兜底，
    # 这里只报**成批**：新增失败 ≥3 且占当轮收尾的 ≥30%。
    _attempts = int(run.get("job_done_new") or 0) + int(job_fail_new or 0)
    job_fail_spike = (int(job_fail_new or 0) >= 3 and _attempts > 0
                      and int(job_fail_new) / _attempts >= 0.3)
    problems = (bool(new_fail) or job_fail_spike or silent or lock_stuck
                or bool(lane_hold) or policy_spike or bool(script_edit)
                or bool(boot_unsafe))

    report = {"ts": int(time.time()), "services": svc, "runner": run,
              "new_fail": new_fail, "problems": problems,
              "silent": silent, "lock_stuck": lock_stuck,
              "job_reject_new": job_reject_new, "policy_spike": policy_spike,
              "lane_hold": lane_hold, "script_edit": script_edit,
              "boot_unsafe_timers": boot_unsafe,
              "lock_new": lock_new, "lock_total": cur_lock,
              "cursors": new_cursors}


    if as_json:
        print(json.dumps(report, ensure_ascii=False, indent=1))
    elif not quiet or problems:
        print("== 自上次巡检以来的新失败 ==")
        if not new_fail:
            print("   无新增（24h 窗口内历史失败 %d 条，属已记录事故）"
                  % sum(x["window_fails"] for x in svc))
        for x in svc[:8]:
            if not x["fails"]:
                continue
            print("   %-32s %3d 次 (窗口 %d) | %s"
                  % (x["unit"], x["fails"], x["window_fails"],
                     # E264：报告文本会进自己的 journal，别再原样带出
                     # `Failed with result` —— 下一轮扫本单位时会被当失败行。
                     x["last"].replace("Failed with result", "Failed[result]")[:70]))
        print("== runner 退出与原因 ==")
        print("   24h 整单 rc=0 %d | rc=1 %d（其中空手 %d，不计失败）| 失败占比 %.0f%%"
              % (rc0, rc1, int(run.get("idle_exit_rc1") or 0), bad_ratio * 100))
        print("   上次巡检后整单 %d 个，其中失败 %d 个；空转探测 rc=1 %d 次（不计）"
              % (int(run.get("job_done_new") or 0), job_fail_new,
                 int(run.get("idle_rc1") or 0)))
        if job_reject_new:
            print("   其中策略放弃 %d 次（质量闸门/resume scan 让路，不计失败）%s"
                  % (job_reject_new,
                     " ← 源池质量或会话能力异常" if policy_spike else ""))
        if silent_sec is not None:
            print("   距最后一次整单收尾 %d 分钟（阈值 %d 分钟）%s"
                  % (silent_sec // 60, SILENCE_SEC // 60,
                     " ← 静默！" if silent else ""))
        print("   抢锁失败累计 %d 次（本轮 +%d，阈值 %d）%s"
              % (cur_lock, lock_new, LOCK_STUCK_NEW,
                 " ← slot 锁可能被泄漏进程占住" if lock_stuck else ""))
        _rs = run.get("reasons")
        if not isinstance(_rs, dict):
            _rs = {}
        for k, v in _rs.items():
            print("   %-24s %d" % (k, v))
        if lane_hold:
            for x in lane_hold:
                print("   ! lane=%s 选择锁已被 pid=%d 持有 %d 分钟（stage=%s）"
                      % (x["lane"], x["pid"], x["held_sec"] // 60, x.get("stage")))
        if boot_unsafe:
            print("== 定时器重启安全性 ==")
            for x in boot_unsafe:
                print("   ! %s 处于 active 但 is-enabled=%s —— 重启后不再触发"
                      "（systemctl enable %s）" % (x["unit"], x["state"], x["unit"]))
        if script_edit:
            for x in script_edit:
                print("   ! pid=%d 正在执行 %s，该文件在它启动后被就地改写（%ds 前）"
                      " —— bash 会读到半行命令，必须原子替换（tmp+mv）"
                      % (x["pid"], x["script"], x["age_s"]))

    try:
        with open(STATE, "w", encoding="utf-8") as fh:
            json.dump(report, fh, ensure_ascii=False, indent=1)
    except Exception:                                       # noqa: BLE001
        pass

    if problems and not no_alert:
        try:
            sys.path.insert(0, HERE)
            import alert as A
            top = ", ".join("%s×%d" % (x["unit"].replace(".service", ""), x["fails"])
                            for x in svc[:4] if x["fails"])
            if job_fail_spike:
                top = (top + "，" if top else "") + "整单失败×%d/%d（成批）" % (job_fail_new, _attempts)
            if policy_spike:
                top = (top + "，" if top else "") + \
                    "策略放弃×%d（质量闸门/会话让路，源池质量或会话能力异常）" % job_reject_new
            if silent:
                top = (top + "，" if top else "") + "runner 静默 %d 分钟零收尾" % (int(silent_sec or 0) // 60)
            if lock_stuck:
                top = (top + "，" if top else "") + "抢锁空转 +%d 次（slot 锁可能未释放）" % lock_new
            if lane_hold:
                top = (top + "，" if top else "") + "lane 选择锁持有超时：%s" % ", ".join(
                    "%s/%dmin(pid=%d,stage=%s)" % (x["lane"], x["held_sec"] // 60,
                                                   x["pid"], x.get("stage"))
                    for x in lane_hold[:3])
            if boot_unsafe:
                top = (top + "，" if top else "") + "timer 重启后停摆（active 但未 enable）：%s" % ", ".join(
                    "%s(%s)" % (x["unit"].replace(".timer", ""), x["state"])
                    for x in boot_unsafe[:3])
            if script_edit:
                top = (top + "，" if top else "") + "脚本被就地改写（bash 会读半行）：%s" % ", ".join(
                    "%s(pid=%d)" % (os.path.basename(x["script"]), x["pid"])
                    for x in script_edit[:3])
            code = "timer_silent" if (silent or lock_stuck) and not (new_fail or job_fail_new) else "timer_audit"
            if lane_hold and not (new_fail or job_fail_new or silent or lock_stuck):
                code = "lane_lock_stuck"
            if boot_unsafe and not (new_fail or job_fail_new or silent or lock_stuck
                                    or lane_hold or script_edit):
                code = "timer_boot"
            if script_edit and not (new_fail or job_fail_new or silent or lock_stuck or lane_hold):
                code = "script_edit"
            A.alert("P1" if (silent or lock_stuck or lane_hold)
                    else ("P2" if script_edit else "warn"), code,
                    "定时任务异常：%s" % top)
        except Exception:                                   # noqa: BLE001
            pass
        # 2026-11-25（E210）：**发现事故并已上报 = 本次巡检成功**。
        # 旧代码 return 1，systemd 于是给 embytg-logaudit.service 记一条
        # `Failed with result 'exit-code'`，下一次巡检就把它当成「单元新失败」
        # 再报一遍 —— 巡检报事故这个动作自己造出一条事故，日日自激。
        # 现在退出码只表达「巡检本身跑没跑成」：0=跑完（无论结论），
        # 2=巡检自身异常。事故的通道只有 alert.py + 本地队列。
        return 0
    return 0


if __name__ == "__main__":
    sys.exit(main())
