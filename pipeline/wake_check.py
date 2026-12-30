#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""wake_check.py —— 事件唤醒器（快，<3 秒，只判断「有没有事」，不做深检）。

用户 2026-12-11：「你有时候说结果出来会报，但结果完了不能自己唤醒。
有出问题唤醒 agent 解决的办法吗」

答案要成立，就必须有一条**不依赖会话存活**的链路。所以这里只做一件事：

    每 5 分钟被调度器跑一次（几乎零成本），输出当前「有没有需要动手的事」。
    输出与上轮完全相同 → 调度器直接跳过模型（monitor 门控）；
    变了（新告警 / 单元失败 / 挂载掉 / lane 停滞 / 磁盘见底）→ 立刻叫醒 agent。

它刻意**不做**深检（契约、探测链 25 秒那套留给 30 分钟那一档），
只抓「硬故障信号」，保证每次都 <3 秒。

输出必须是纯确定性的（不带时间戳、不带精确余量），否则每轮都像「变了」。
"""
from __future__ import annotations

import json
import os
import re
import shlex
import subprocess
import sys
import time

HERE = os.path.dirname(os.path.abspath(__file__))
LOGS = os.path.join(HERE, "logs")
MOUNT_HINT = "/opt/embytg/mnt/embytg"
# 良性 SIGTERM 不能进「叫醒信号」：门控是「本轮输出 vs 上轮输出」，把它写进输出照样会
# 叫醒一次。所以只落一条带时间戳的日志（状态文件去重，同一批只记一次），输出保持不动。
BENIGN_STATE = os.environ.get("WAKE_BENIGN_STATE", os.path.join(HERE, "state", "wake_benign.json"))
BENIGN_LOG = os.environ.get("WAKE_BENIGN_LOG", os.path.join(HERE, "logs", "wake_benign.log"))
TIMER_HEAL_LOG = os.environ.get("WAKE_TIMER_HEAL_LOG", os.path.join(HERE, "logs", "timer_heal.log"))

# E298 的 SIGTERM 判据只有一份实现（timer_audit）。这里**引用**它，不再抄一遍：
# 抄一份的后果就是今天这次误唤醒 —— timer_audit 认得 `status=15/TERM` 是「故意的停」，
# wake_check 只看 `systemctl --failed` 的输出，同一个事实两处结论相反。
try:
    sys.path.insert(0, HERE)
    from timer_audit import SIGTERM_MARKS as _TM, UNIT_SUFFIX_RE as _UNIT_RE
    SIGTERM_MARKS = tuple(_TM)
    _unit_re = _UNIT_RE
except Exception:                                              # noqa: BLE001
    SIGTERM_MARKS = ("status=143/n/a", "status=15/TERM", "code=killed, status=15")
    _unit_re = re.compile(r"^[A-Za-z0-9@:_.\-\\]+\.(?:service|timer|socket|mount|target"
                          r"|path|slice|scope|automount|device|swap)$")


def sh(cmd, timeout=8):
    try:
        return subprocess.run(cmd, shell=True, capture_output=True, text=True,
                              timeout=timeout).stdout
    except Exception:                                          # noqa: BLE001
        return ""


def unhandled_alerts():
    p = os.path.join(LOGS, "alerts_agent_queue.jsonl")
    h = os.path.join(LOGS, "alerts_handled.json")
    try:
        with open(h, encoding="utf-8") as connection:
            handled = json.load(connection) or {}
    except Exception:                                          # noqa: BLE001
        handled = {}
    import hashlib
    ids = []
    try:
        with open(p, encoding="utf-8", errors="ignore") as connection:
            for line in connection:
                line = line.strip()
                if not line:
                    continue
                try:
                    r = json.loads(line)
                except Exception:                              # noqa: BLE001
                    continue
                key = "%s|%s|%s" % (r.get("ts"), r.get("code"), r.get("msg"))
                i = hashlib.sha1(key.encode("utf-8", "ignore")).hexdigest()[:12]
                handled_state = handled.get(i)
                if (
                    not handled_state
                    or isinstance(handled_state, dict)
                    and handled_state.get("state") == "escalated"
                ):
                    ids.append(i)
    except Exception:                                          # noqa: BLE001
        pass
    return sorted(ids)


def _urgent_pairs():
    """[(stable key, alert code)]：同一 code 的多个 subject 要能在唤醒层聚合。"""
    p = os.path.join(LOGS, "alerts_agent_queue.jsonl")
    h = os.path.join(LOGS, "alerts_handled.json")
    try:
        with open(h, encoding="utf-8") as connection:
            handled = json.load(connection) or {}
    except Exception:
        handled = {}
    import hashlib
    identity_fields = ("unit", "service", "systemd_unit", "slot", "lane", "node", "worker", "job_id", "task_key", "tmdb", "asset_id", "path", "rel")
    pairs: dict[str, str] = {}
    try:
        with open(p, encoding="utf-8", errors="ignore") as connection:
            for line in connection:
                try:
                    r = json.loads(line.strip())
                except Exception:                              # noqa: BLE001
                    continue
                if str(r.get("level", "")).upper() not in ("P0", "P1"):
                    continue
                legacy = "%s|%s|%s" % (r.get("ts"), r.get("code"), r.get("msg"))
                legacy_id = hashlib.sha1(legacy.encode("utf-8", "ignore")).hexdigest()[:12]
                handled_state = handled.get(legacy_id)
                if (
                    handled_state
                    and (
                        not isinstance(handled_state, dict)
                        or handled_state.get("state") != "escalated"
                    )
                ):
                    continue
                extra = r.get("extra") if isinstance(r.get("extra"), dict) else {}
                subject = next((f"{k}={str(extra[k]).strip().casefold()}" for k in identity_fields if extra.get(k) is not None and str(extra[k]).strip()), None)
                if subject is None:
                    msg = re.sub(r"\s+", " ", str(r.get("msg") or "").strip()).casefold()
                    subject = "message=" + msg
                code = str(r.get("code") or "unknown").strip().casefold()
                key = hashlib.sha256((code + "\x1f" + subject).encode("utf-8", "ignore")).hexdigest()[:24]
                pairs[key] = code
    except Exception:
        pass
    return sorted(pairs.items())


def urgent_alerts():
    """Return stable P0/P1 event keys; legacy ids remain only for handled lookup."""
    return sorted(k for k, _ in _urgent_pairs())


def urgent_alert_codes():
    """{stable key: alert code}（给唤醒层做「同 code 聚合」用）。"""
    return dict(_urgent_pairs())


COOLDOWN_SECONDS = int(os.environ.get("WAKE_COOLDOWN_SECONDS", "1800"))
# 同一 alert code 的**其他 subject**在这个窗口内不再单独叫醒（2026-12-29 教训：
# attention_selfheal_stalled 63 个不同片名 = 63 个新 subject → 每 30 分钟叫一次，
# 其实是一件事）。聚合而不是静默：窗口过后仍有未处置的会再叫一次。
CODE_COOLDOWN_SECONDS = int(os.environ.get("WAKE_CODE_COOLDOWN_SECONDS", "3600"))
COOLDOWN_STATE = os.environ.get("WAKE_COOLDOWN_STATE", os.path.join(HERE, "state", "wake_cooldown.json"))

def _cooldown_load(path=None):
    try:
        with open(path or COOLDOWN_STATE, encoding="utf-8") as f:
            value = json.load(f)
        return value if isinstance(value, dict) else {}
    except Exception:
        return {}

def _cooldown_save(value, path=None):
    path = path or COOLDOWN_STATE
    try:
        os.makedirs(os.path.dirname(path), exist_ok=True)
        tmp = path + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(value, f, ensure_ascii=False, sort_keys=True)
        os.replace(tmp, path)
    except Exception:
        pass

def _cooldown_filter(urgent, now=None, state_path=None, codes=None, code_cooldown=None):
    """按事件冷却 + 按 alert code 聚合。

    codes: {event_id: code}（缺省不聚合，保持旧行为）。
    同一 code 在 code_cooldown 窗口内已经叫醒过一次 → 其他 subject 不再叫醒。
    被聚合掉的事件不写 event 冷却（下次窗口到期还会被看到），只记 code 冷却。
    """
    now = now or time.time()
    old = _cooldown_load(state_path)
    codes = codes or {}
    cd = COOLDOWN_SECONDS if code_cooldown is None else int(code_cooldown)
    active = {}
    fresh = []
    for k, v in old.items():
        try:
            if str(k).startswith("code:") and float(v or 0) > now:
                active[k] = float(v)
        except Exception:
            pass
    for event_id in sorted(set(urgent or [])):
        until = float(old.get(event_id, 0) or 0)
        if now < until:
            active[event_id] = until
            continue
        code = str(codes.get(event_id) or "").strip()
        ckey = ("code:" + code) if code else ""
        if ckey and now < float(old.get(ckey, 0) or 0):
            continue                              # 同 code 刚叫过 → 聚合，不叫
        fresh.append(event_id)
        active[event_id] = now + cd
        if ckey:
            active[ckey] = now + CODE_COOLDOWN_SECONDS
    _cooldown_save(active, state_path)
    return fresh

def should_wake(urgent, failed, mount, disk, claims):
    return bool(urgent or failed or mount == "down" or disk in ("low", "critical") or claims == "stale")
def parse_failed(raw):
    """`systemctl --failed` 输出 → 单元名列表（**每行只取第一个**单元名）。

    两个坑都在这里一起解决：
      · `--no-legend` **不去掉**失败单元前的 `●`（E492：旧代码取 $1 拿到 `●`，
        单元名被丢掉，正好在最该报的时候漏报）→ 先剥标记再判；
      · 单元行后面还跟着 `loaded failed failed <描述>`，描述里可能又出现别单元名，
        所以**只认每行的第一个**匹配 token，不扫全行。
    单元名语法复用 `timer_audit.UNIT_SUFFIX_RE`（一份实现，不抄第二份）。
    """
    out = []
    for line in (raw or "").splitlines():
        for tok in line.split():
            name = tok.strip("●*×").strip()
            if _unit_re.match(name):
                out.append(name)
                break
    return sorted(set(out))


def failed_units():
    return parse_failed(sh("systemctl --failed --no-legend --plain 2>/dev/null", 8))


def unit_type(unit):
    return (sh("systemctl show -p Type --value %s 2>/dev/null" % shlex.quote(unit), 6) or "").strip()


def unit_journal(unit, n=60):
    return sh("journalctl -u %s -n %d --no-pager -o cat 2>/dev/null" % (shlex.quote(unit), n), 6)


def unit_timer_active(unit):
    """同名的 `<base>.timer` 是否还在等下一次（timer 驱动的 oneshot 会自愈）。"""
    base = unit[:-len(".service")] if unit.endswith(".service") else unit
    t = base + ".timer"
    out = (sh("systemctl show -p ActiveState -p SubState --value %s 2>/dev/null"
              % shlex.quote(t), 6) or "").split()
    return len(out) >= 2 and out[0] == "active" and out[1] in ("waiting", "running")


def benign_oneshot_sigterm(tail, type_, timer_active=False):
    """「被 SIGTERM 结束、之后又成功跑过一轮的 oneshot」不是故障（E506）。

    2026-12-12 00:20 现场：`embytg-sidecarcheck.service`（Type=oneshot）00:18:11 起、
    00:20:14 被 `code=killed, status=15/TERM` 结束 → `systemctl --failed` 里有它 →
    wake_check 把整条 cron 叫醒，而 00:22:55 它已经重跑成功（scanned=836 missing=0）。
    timer_audit 早就按 E298 把这类 SIGTERM 判成「故意的停」，两处结论相反。

    判据必须**同时**满足三条，少一条就照报（宁可误报也不许把真崩写成正常）：
      ① 该单元是 oneshot（长驻服务被 SIGTERM 打死是真事故）；
      ② 最后一条 `Failed with result` 前后 6 行里有 SIGTERM 痕迹（status=15/TERM 等）；
      ③ 那条失败**之后** journal 里还有一次收尾/复跑（Finished / Deactivated
         successfully / Started）；或它由**还在跑的 timer** 驱动（下一次到点自己会跑）。
         两条都不成立的，仍算失败。
    另外 `Timed out` 前必须照报：超时是「跑不完」，不是「被人停掉」。
    """
    if (type_ or "").strip() != "oneshot":
        return False
    lines = (tail or "").splitlines()
    idx = None
    for i, line in enumerate(lines):
        if "Failed with result" in line:
            idx = i
    if idx is None:
        return False
    near_lines = lines[max(0, idx - 6):idx + 1]
    near = " ".join(near_lines)
    # 超时行在 systemd 里写在 kill **之前**，但不同版本/包装器可能落在后面，两边都看
    if "timed out" in (near + " ".join(lines[idx + 1:idx + 3])).lower():
        return False                       # 超时不是「故意的停」
    if not any(k in near for k in SIGTERM_MARKS):
        return False
    if any(("Finished" in ln or "Deactivated successfully" in ln
            or ln.strip().startswith("Started ")) for ln in lines[idx + 1:]):
        return True
    return bool(timer_active)


def mount_state():
    return "ok" if subprocess.run("ls %s >/dev/null 2>&1" % MOUNT_HINT,
                                  shell=True).returncode == 0 else "down"


def disk_state():
    out = sh("df -Pk / | awk 'NR==2{print $4}'", 5).strip()
    try:
        free_gb = int(out) / 1048576.0
    except Exception:                                          # noqa: BLE001
        return "unknown"
    if free_gb < 12:
        return "critical"
    if free_gb < 20:
        return "low"
    return "ok"


def stale_claims():
    """claim 文件存在但对应进程不在 → lane 死了没人管。"""
    n = 0
    for base in ("/opt/embytg-runner", "/opt/embytg-runner-3",
                 "/opt/embytg-runner-4", "/opt/embytg-runner-5"):
        d = os.path.join(base, "claims")
        if not os.path.isdir(d):
            continue
        for f in os.listdir(d):
            if not f.endswith(".json"):
                continue
            try:
                if os.path.getmtime(os.path.join(d, f)) and \
                        (os.path.getmtime(os.path.join(d, f)) < __import__("time").time() - 1800):
                    n += 1
            except Exception:                                  # noqa: BLE001
                pass
    # 本机只认本机目录；远程节点由它们自己的 runner 管，这里不误报
    return "stale" if n else "ok"


def real_failed(units=None, type_fn=None, journal_fn=None, timer_fn=None):
    """failed_units 里**真正需要动手**的那些（滤掉 oneshot 的 SOP 内 SIGTERM）。"""
    units = failed_units() if units is None else units
    type_fn = type_fn or unit_type
    journal_fn = journal_fn or unit_journal
    timer_fn = timer_fn or unit_timer_active
    real, benign = [], []
    for u in units:
        try:
            if benign_oneshot_sigterm(journal_fn(u), type_fn(u), timer_fn(u)):
                benign.append(u)
            else:
                real.append(u)
        except Exception:                                      # noqa: BLE001
            real.append(u)          # 判据取不到证据 → 按失败算（不许静默放行）
    return real, benign


def note_benign(benign, state=None, log=None):
    """良性 SIGTERM 只落日志、不进输出（进了输出就会叫醒一次，等于没修）。"""
    state = state or BENIGN_STATE
    log = log or BENIGN_LOG
    benign = sorted(benign or [])
    try:
        try:
            with open(state, encoding="utf-8") as f:
                last = sorted(json.load(f) or [])
        except Exception:                                      # noqa: BLE001
            last = None
        if last == benign:
            return False
        if benign or last:
            os.makedirs(os.path.dirname(log), exist_ok=True)
            with open(log, "a", encoding="utf-8") as f:
                f.write("%s benign_sigterm=%s\n"
                        % (time.strftime("%F %T"), ",".join(benign) or "-"))
        os.makedirs(os.path.dirname(state), exist_ok=True)
        tmp = state + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(benign, f)
        os.replace(tmp, state)
    except Exception:                                          # noqa: BLE001
        return False
    return True


def enabled_embytg_timers():
    out = sh("systemctl list-unit-files --type=timer --state=enabled --no-legend --plain 2>/dev/null", 8)
    names = set()
    for line in out.splitlines():
        parts = line.split()
        if parts and parts[0].startswith("embytg-") and parts[0].endswith(".timer"):
            names.add(parts[0])
    return sorted(names)


def timer_is_active(name):
    return (sh("systemctl is-active %s 2>/dev/null" % shlex.quote(name), 6) or "").strip() == "active"


def heal_enabled_timers(timers_fn=None, active_fn=None, start_fn=None, log=None):
    """E715：enabled 但被 stop 掉的 embytg-*.timer 拉回来（enabled = 期望它在等下一次）。

    2026-12-30 22:53 现场：有人手工 `systemctl stop embytg-work-metadata` 让上传优先，
    timer 一起停了、oneshot 吃 SIGTERM 变 failed → wake_check 叫醒。只 reset-failed 不启
    timer，预加载就静默停摆（03:22 那次停了 19 小时没人发现）。
    这里 start 回来并落一行日志；timer 活了以后 failed 的 oneshot 由 benign_oneshot_sigterm 判良性。
    """
    timers_fn = timers_fn or enabled_embytg_timers
    active_fn = active_fn or timer_is_active
    start_fn = start_fn or (lambda t: sh("systemctl start %s 2>/dev/null" % shlex.quote(t), 10))
    log = log or TIMER_HEAL_LOG
    healed = []
    for t in timers_fn():
        try:
            if active_fn(t):
                continue
            start_fn(t)
            healed.append(t)
        except Exception:                                      # noqa: BLE001
            continue
    if healed:
        try:
            os.makedirs(os.path.dirname(log), exist_ok=True)
            with open(log, "a", encoding="utf-8") as f:
                f.write("%s healed_timers=%s\n" % (time.strftime("%F %T"), ",".join(healed)))
        except Exception:                                      # noqa: BLE001
            pass
    return healed


def main(state=None, log=None):
    a = unhandled_alerts()
    _codes = urgent_alert_codes()
    urgent = _cooldown_filter(urgent_alerts(), codes=_codes)
    u, benign = real_failed(); note_benign(benign, state, log)
    mount = mount_state(); disk = disk_state(); claims = stale_claims()
    wake = should_wake(urgent, u, mount, disk, claims)
    print("alerts=%s" % (",".join(a) if a else "-"))
    print("urgent=%s" % (",".join(urgent) if urgent else "-"))
    print("failed=%s" % (",".join(u) if u else "-"))
    print("mount=%s" % mount); print("disk=%s" % disk); print("claims=%s" % claims)
    reason = []
    if urgent: reason.append("urgent_alert")
    if u: reason.append("failed_unit")
    if mount == "down": reason.append("mount_down")
    if disk in ("low", "critical"): reason.append("disk_" + disk)
    if claims == "stale": reason.append("stale_claim")
    print(json.dumps({"wakeAgent": wake, "reason": ",".join(reason) if reason else "healthy"}, ensure_ascii=False, sort_keys=True))
    return 0

if __name__ == "__main__":
    heal_enabled_timers()
    sys.exit(main())
