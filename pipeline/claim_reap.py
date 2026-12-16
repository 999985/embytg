#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""claim_reap.py —— 僵尸 claim 回收（无人值守必备）

## 为什么需要它

`run_one.sh` 由 systemd 以 `TimeoutStartSec=7200`（2 小时）运行。超时会被 kill，
但 **claim 文件不会被释放** —— 于是那一集永远挂在 `status=running`，
该 lane 每分钟都在等一个永远不会完成的 claim。

2026-11-13 实测一例：`new4` 的「加油吧威基基 S01E07」（5.1 GB）
· claim 文件 mtime 停在 20:32，跑的时候已经 00:10（3.6 小时）
· 目标文件不存在、tg.db 无记录、全盘没有对应的 `.part`
· 该 lane 因此空转 3.6 小时 = 五分之一产能丢失
· 而 `daily_ops` 报「卡单 0」——因为判据读的是 `started_ts` 字段，**那个字段根本不存在**，
  `d.get('started_ts')` 恒为 None，age 被算成 0 分钟。假判据比没有判据更糟。

## 判据（必须可证明，不能拍脑袋）

**主判据 = 服务超时上限 + 余量。**
`TimeoutStartSec=7200s`，所以任何 `running` 状态超过 **150 分钟** 的 claim
在数学上不可能是活的（进程早被 systemd 杀了）。默认阈值就取 150 分钟。

辅助判据（`--aggressive` 才用，45 分钟）：claim 文件 mtime 老、且看不到下载证据
（无 `.part`、无相关进程）。这条对本机 lane 可靠，对云盒 lane **不可靠**——
云盒的 `.part` 在本机看不见，所以默认不用它，避免误杀正在下载的 5GB 大文件。

## 用法

```
python3 claim_reap.py              # 只报（默认）
python3 claim_reap.py --apply      # 释放超时的
python3 claim_reap.py --aggressive --apply   # 也用 45 分钟 + 下载证据判据
```

释放走 `gha_cancel.py`，与人工操作同一条路径（不绕过防重，不改 claim 内容）。
"""
import argparse
import glob
import json
import os
import re
import subprocess
import sys
import time

HERE = os.path.dirname(os.path.abspath(__file__))
CLAIMS = os.path.join(HERE, ".gha_claims")
RUNNER_SERVICE_TIMEOUT_S = 7200      # 见 /etc/systemd/system/embytg-runner.service
SAFE_AGE_MIN = RUNNER_SERVICE_TIMEOUT_S / 60 + 30     # 150 分钟
AGGRESSIVE_AGE_MIN = 45
# 终态 claim 文件（status != running / 缺 status / 坏 JSON）的保留时长。
# 回收循环对它们 continue（不该也不能再 gha_cancel 一次），但它们**从来没人删** ——
# 见 sweep_terminal_claims() 的说明。72h 是「同一集的补救窗口」的 3 倍余量：
# E569 的 claim 回填（gha_orphan_finish._claim_backfill）只在当天用得上。
TERMINAL_CLAIM_TTL_H = float(os.environ.get("CLAIM_TERMINAL_TTL_H", "72"))
# 非 slot1 的本机槽位（slot2/3/4）早期回收年龄：实测一集 6.6 GB 的上传要 40 分钟，
# 但这三种判据同时成立时才用（无 work 目录 + 无进程引用 run_id），真在跑的上传必有 work 目录。
EARLY_REAP_AGE_MIN = {"1": 5, "2": 30, "3": 30, "4": 30}
EARLY_REAP_DEFAULT_MIN = 30



# ── E667（2026-12-16）：claim_reap.log 每 15 分钟一轮（2,840 轮 / 27,805 行 = 9.8 行/轮），
# 60.6% 逐字重复：静态 0 行 + 同一份 claim 每轮重印「→ 保留」（只改 age）。
# 本轮起 `--apply` 轮先缓冲，只打印：
#   ① 新增 / 状态变化的 claim 行（签名去掉 age，与 cache/claim_reap_seen.json 比）；
#   ② 非零 / 异常 / 动作行（回收、失败、隔离待修、僵尸租约释放…）；
#   ③ 每轮一行摘要（检查/回收/保留/条目/终态/孤儿/租约/隔离/槽位计数）。
# 稳态一轮 ~10 行 → 1 行。CLAIM_REAP_PRINT_ALL=1 回旧全量；只读模式始终全量。
# 状态写侧有 env 出口 + 测试进程守卫（E655/E657 同族）。
REAP_SEEN = os.path.join(HERE, "cache", "claim_reap_seen.json")
REAP_SEEN_ENV = "EMBYTG_CLAIM_REAP_SEEN"
_FALSE_VALS = ("", "0", "false", "False", "no", "off")


def reap_seen_path():
    return os.environ.get(REAP_SEEN_ENV) or REAP_SEEN


def print_all_reap():
    return os.environ.get("CLAIM_REAP_PRINT_ALL", "") not in _FALSE_VALS


def load_reap_seen():
    try:
        with open(reap_seen_path(), encoding="utf-8") as fh:
            d = json.load(fh)
    except Exception:                                          # noqa: BLE001
        return {}
    return d if isinstance(d, dict) else {}


def save_reap_seen(seen):
    p = reap_seen_path()
    if not os.environ.get(REAP_SEEN_ENV):
        try:
            import quality_gate as QG
            if QG.in_test_process():
                sys.stderr.write(
                    "claim_reap: 测试进程拒绝写生产状态 %s（请把 %s 指到临时文件）\n"
                    % (p, REAP_SEEN_ENV))
                return
        except Exception:                                      # noqa: BLE001
            pass
    os.makedirs(os.path.dirname(p), exist_ok=True)
    tmp = p + ".tmp.%d" % os.getpid()
    with open(tmp, "w", encoding="utf-8") as fh:
        json.dump(seen, fh, ensure_ascii=False, sort_keys=True)
    os.replace(tmp, p)


_CLAIM_LINE_RE = re.compile(r"^  (\S+\.json) .* age=\d+min .*→ (?:保留|回收)\s*$")
_SUMMARY_RE = re.compile(r"^  检查 \d+ 个 claim，(?:已回收|待回收) \d+ 个$")


def _claim_sig(line):
    return re.sub(r" age=\d+min ", " age=* ", line)


def _is_action_line(line):
    """非零 / 异常 / 动作行：永远原样打印（不进摘要折叠）。"""
    if line.startswith("    "):                # 缩进明细（回收结果/坏 claim/隔离仍不全）
        return True
    if _CLAIM_LINE_RE.match(line) or _SUMMARY_RE.match(line):
        return False
    if "→" in line:                            # 僵尸租约释放等单次事件
        return True
    if re.search(r"(?:跳过|失败|异常|✗|Traceback|错误)", line):
        return True
    if re.search(r"(?:已回收|可回收|已释放|可释放|已清|可清|已删|已隔离)\s*[1-9]\d*", line):
        return True
    if re.search(r"[1-9]\d*\s*(?:个|条|组)(?![a-zA-Z])", line):
        return True
    return False


def _digest_line(lines, apply):
    def _one(pat, default="0"):
        for l in lines:
            m = re.search(pat, l)
            if m:
                return m.group(1)
        return default
    return ("  检查 %s 个 claim，%s %s 个 | 条目过期 %s | 终态 %s | 孤儿行 %s | "
            "僵尸租约 %s | 隔离 %s（好 %s 待修 %s）| 本机槽位 %s"
            % (_one(r"检查 (\d+) 个 claim"),
               "已回收" if apply else "待回收",
               _one(r"检查 \d+ 个 claim，(?:已回收|待回收) (\d+) 个"),
               _one(r"条目级 claim 过期清理: (\d+) 条"),
               _one(r"终态 claim 清理（TTL [^）]+）: (?:已清|可清)?\s*(\d+) 个"),
               _one(r"孤儿 claim 行（无文件）: (?:已回收|可回收)?\s*(\d+) 条"),
               _one(r"僵尸租约: (\d+) 个"),
               _one(r"隔离清单：检查 (\d+) 个"),
               _one(r"隔离清单：检查 \d+ 个，(\d+) 个已好可结案"),
               _one(r"隔离清单：检查 \d+ 个，\d+ 个已好可结案，(\d+) 个仍待修"),
               _one(r"本机槽位=(.*?)（", "?")))


def _emit_digest(lines, apply=True):
    """一轮输出压成：动作/异常行 + 新增/变化 claim 行 + 一行摘要；状态按本轮剪枝。"""
    seen = load_reap_seen()
    prev_claims = seen.get("claims") if isinstance(seen.get("claims"), dict) else {}
    cur, actions, new_claims = {}, [], []
    for ln in lines:
        m = _CLAIM_LINE_RE.match(ln)
        if m:
            base = m.group(1)
            sig = _claim_sig(ln)
            cur[base] = sig
            if prev_claims.get(base) != sig:
                new_claims.append(ln)
            continue
        if _is_action_line(ln):
            actions.append(ln)
    suppressed = len(cur) - len(new_claims)
    out = list(actions) + list(new_claims)
    if suppressed > 0:
        out.append("  其余 %d 个 claim 与上轮相同，不重复打印（CLAIM_REAP_PRINT_ALL=1 可全列）"
                   % suppressed)
    out.append(_digest_line(lines, apply))
    for ln in out:
        print(ln)
    if apply:
        seen["claims"] = cur
        save_reap_seen(seen)


class _RoundBuffer(object):
    def __init__(self):
        self.lines = []
        self._tail = ""

    def write(self, s):
        self._tail += s
        while "\n" in self._tail:
            ln, self._tail = self._tail.split("\n", 1)
            self.lines.append(ln)

    def flush(self):
        pass

    def isatty(self):
        return False


def local_slots():
    """本机 systemd 上真实存在的 runner 槽位（字符串集合）。

    为什么不能硬编码：`NODES.md §2` 早已写明「slot 1/2/3/4 都是**本机锁槽**，
    不是机器编号」。2026-11-16 修根因时却看到判据里写的是「slot1 = 本机，
    slot2–5 = 云盒」——那是云盒还在服役时的假设。云盒 2026-11-15 全部下线后，
    slot2/slot3 由 `ensure_lanes.sh` 在本机拉起，于是 `slot3` 的 `lane=new`
    僵尸 claim 既不算「空壳」也不算「无进程」，一直挂到 150 分钟超时：
    实测 `20261115_205847-slot3-new-239e64`（半是蜜糖 S01E10）从 04:58 挂到
    07:12，132 分钟内该槽位不接新活。

    现在改成从 systemd 实际在管哪些槽位推导 —— 加一个槽位不需要改这段代码。
    """
    slots = set()
    try:
        out = subprocess.run(["systemctl", "list-units", "--all", "--no-legend",
                              "embytg-runner*"], capture_output=True, text=True,
                             timeout=10).stdout
    except Exception:                                        # noqa: BLE001
        return slots
    for ln in out.splitlines():
        m = re.search(r"embytg-runner@(\d+)\.service", ln)
        if m:
            slots.add(m.group(1))
            continue
        m = re.search(r"embytg-runner(\d*)\.service", ln)     # 专属 unit：runner=slot1 / runner4=slot4
        if m:
            slots.add(m.group(1) or "1")
    return slots


def _claim_slot(claim):
    m = re.search(r"-slot(\d+)-", str(claim.get("run_id") or ""))
    return m.group(1) if m else ""


def is_local_claim(claim):
    """这份 claim 是不是**本机**消费的（本机看不到进程/目录才说明它死了）。

    云盒 era 的兜底：run_id 里没有 slot 段、或 slot 不在本机在管的槽位集合里
    （例如个人 PC 间歇上片时的 claim），一律按「本机看不见 ≠ 它死了」处理。
    """
    rid = str(claim.get("run_id") or "")
    # 2026-12-07（19:40）：**来源优先于名字。** 个人 PC 借 slot5 上片，名字和本机
    # runner@5 撞车，只按 slot 判会把 PC 的活 claim 判成本机 → 30 分钟空壳回收
    # （实测 19:27 pc 领走尘封十三载 E15 3.0GB，19:57 就会被砍）。gha_next3 现在
    # 把 sshd 给的对端 IP 写进 claim；有 ext_ip = 消费方不在本机，本机看不见
    # 进程/目录不构成死亡证据。
    if claim.get("ext_ip"):
        return False
    slot = _claim_slot(claim)
    if slot:
        return slot in _LOCAL_SLOTS
    lane = claim.get("lane") or ""
    return "slot1" in rid or lane in ("new2", "fill", "upgrade")


_LOCAL_SLOTS = local_slots()


def claim_age_min(path):
    """用文件 mtime 算年龄。**不要用 claim 里的 timestamp 字段** ——
    那些字段（如 started_ts）不一定存在，缺字段会算成 0 分钟（假活）。"""
    try:
        return (time.time() - os.path.getmtime(path)) / 60.0
    except OSError:
        return -1


# ── 下载痕迹：一次有界扫描，不再每份 claim 全盘 recursive glob ──────────────
# 2026-12-11（自省轮）：`download_evidence` 原来对**每一份** claim 做
#   glob('/opt/embytg/**/<stem>*.part', recursive=True)
# `/opt/embytg` 底下有 rclone 的 FUSE 挂载（mnt/embytg）、7.9G 的 teldrive
# varc 缓存、上百个备份/日志目录 —— 实测单次 **6.05s**。五份 claim 一圈就是
# 25–30s，机器稍有负载（并发跑回归）就放大到 **173s**（autofix stale_lock
# 实测），而这一项每 30 分钟就要跑一次，白烧 CPU 和磁盘队列。
# 判据本身没错（正在下载必有 .part），坏在「为一份 claim 走一遍全盘」。
# 改成：**本进程内扫一次**所有可能落 .part 的根（有界 + 剪掉不可能放 .part
# 的重目录），得到 basename 集合后按前缀匹配 —— 与旧 `<stem>*.part` 等价。
PART_SCAN_ROOTS = ("/opt/embytg", "/opt/embytg-runner", "/tmp")
# 这些目录里不可能出现「正在下载的 .part」，走进去只是替别人数文件：
#   mnt      = rclone FUSE 挂载，走它等于把整个媒体库列一遍
#   cache    = teldrive varc / rclone vfs 缓存（哈希命名，不会有 <片名>.part）
#   backups/backup/pgdata/venv/tgvenv/.git/__pycache__/_archive/logs/www
#            = 归档、运行时与文本，均不会落 .part
PART_SCAN_PRUNE = {"mnt", "cache", "backups", "backup", "pgdata", "venv",
                   "tgvenv", ".git", "__pycache__", "_archive", "logs",
                   "node_modules", "www"}
_PART_INDEX = None


def part_index(refresh=False):
    """本进程内的 `.part` 文件名索引（懒建一次，之后复用）。

    返回 `set(basename)`，只收 basename —— 判据是「片名前缀匹配」，目录无关。
    语义与旧 glob 一致：只收**以 `.part` 结尾**的名字（`pc_upload` 的
    `<base>.part01` 旧代码也匹配不到，这里保持原样，不顺手改判据）。
    """
    global _PART_INDEX
    if _PART_INDEX is not None and not refresh:
        return _PART_INDEX
    idx = set()
    for root in PART_SCAN_ROOTS:
        # 根目录本身也叫 mnt/cache 时同样不扫（防以后把缓存目录加进根列表）
        if os.path.basename(os.path.normpath(root)) in PART_SCAN_PRUNE:
            continue
        for _dp, dns, fns in os.walk(root):
            dns[:] = [d for d in dns if d not in PART_SCAN_PRUNE]
            idx.update(f for f in fns if f.endswith(".part"))
    _PART_INDEX = idx
    return idx


def _has_part(stem):
    """片名 stem 是否对应一个本机 .part（等价于旧 `<stem>*.part` 的 glob）。

    `len(f) > len(stem)` 不是废话：glob `<stem>*.part` 在 stem 本身以 `.part`
    结尾时（文件名形如 `x.part.mp4`）匹配不到 `x.part` 本身，这里保持同一口径。
    """
    return any(len(f) > len(stem) and f.startswith(stem) for f in part_index())


def download_evidence(claim):
    """本机上是否有它的下载痕迹（.part 或相关进程）。云盒上的不可见 → 只作辅助判据。"""
    name = os.path.basename(claim.get("target_rel") or claim.get("name") or "")
    stem = os.path.splitext(name)[0]
    # 2026-12-11（E475）：每份 claim 全盘 recursive glob → 本进程一次有界索引。
    if stem and _has_part(stem):
        return "有 .part"
    run_id = claim.get("run_id") or ""
    # 2026-11-15 修：**上传阶段也必须算「活着」。**
    # 原来只 pgrep `run_one.sh|pc_upload|gha_download`，漏了 gha_upload.py ——
    # 一个已经下完、正在慢慢上传的 claim（TG 限速 0.3 MB/s 时单集要 1 小时+）
    # 在超时判据看来「无下载痕迹」，150 分钟一到就被回收，gha_cancel 直接
    # 杀掉正在跑的 gha_upload（实测 辐射 E2 190/214 段时差点被砍）。
    # 判据：只要有进程命令行里带这个 run_id，就算活着，时间阈值不适用。
    try:
        out = subprocess.run(["pgrep", "-af",
                              "run_one.sh|pc_upload|gha_download|gha_upload|gha_finish"],
                             capture_output=True, text=True, timeout=15).stdout
    except Exception:                                       # noqa: BLE001
        out = ""
    if run_id and run_id in out:
        return "有进程引用 run_id"
    return ""


WORK_ROOT = "/opt/embytg-runner/work"


# E652：run_one 的 argv 有两种形状（与 watchdog_quick.RUN_ONE_ARGV_MARKS 同源）：
# 老版 `bash .../run_one.sh`，E468 起每轮 `bash .../.run_one.snap.<pid>.sh`（远端带 slotN）。
# 判「这个 claim 还有人跑吗」不能只认字面 run_one.sh —— 快照在飞时 pgrep 只靠子进程
# （gha_upload 等）兜底，一旦落在纯 bash 阶段（下载/上传衔接、ffprobe、收尾 shell），
# 活 claim 就被判孤儿（slot1 年龄门槛只有 3 分钟）→ gha_cancel 砍在飞上传。
RUN_ONE_ARGV_MARKS = ("run_one.sh", ".run_one.snap.")
# 任务子进程（继承 RUNNER_SLOT）——用来认「正在跑这份活」的 python 子进程；
# 监督进程（.loop.snap.N / runner_loop.sh / tee）虽然有 RUNNER_SLOT，但它们不干活，
# 任何时候都在 → 不能算「这份 claim 有人跑」（否则孤儿永远回收不了）。
_JOB_CHILD_MARKS = ("gha_download.py", "gha_upload.py", "pc_upload.py",
                    "pc_worker.py", "gha_finish.py")


def _script_basename(cmd):
    """cmdline 里带路径的 .py/.sh 脚本 token 的 basename 列表（工具命令里的字面量不算）。"""
    out = []
    for tok in cmd.replace("\0", " ").split():
        if "/" not in tok:
            continue
        base = os.path.basename(tok)
        if base.endswith((".py", ".sh")):
            out.append(base)
    return out


def _is_run_one_argv(cmd):
    """argv 是 run_one.sh / .run_one.snap.*.sh 本体（带路径的脚本 token）。"""
    for base in _script_basename(cmd):
        if base == "run_one.sh" or (base.startswith(".run_one.snap.") and base.endswith(".sh")):
            return True
    return False


def _is_job_child(cmd):
    """argv 是真正的下载/上传子进程（gha_download/gha_upload/pc_upload/pc_worker/gha_finish）。"""
    return any(base in _JOB_CHILD_MARKS for base in _script_basename(cmd))


def live_runner_procs(proc="/proc"):
    """扫 /proc 返回 (活 runner 槽位集合, 活 runner cmdline 列表, 有无未标槽的 runner)。

    「runner 类」进程 = ① argv 是 run_one.sh / .run_one.snap.*.sh 本体，或
    ② argv 是 gha_download/gha_upload/pc_upload/pc_worker/gha_finish 子进程。
    监督进程（.loop.snap.N / runner_loop.sh / tee）不算 —— 它们永远在，不干活。
    槽位只认 environ 的 RUNNER_SLOT/SLOT=；读不到 environ 的记 unlabeled
    （保守：无法证明它是别的槽 → 不能判这份 claim 已死）。
    """
    slots, cmds = set(), []
    unlabeled = False
    for pid in os.listdir(proc):
        if not pid.isdigit():
            continue
        d = os.path.join(proc, pid)
        try:
            with open(os.path.join(d, "cmdline"), "rb") as fh:
                cmd = fh.read().replace(b"\0", b" ").decode("utf-8", "replace").strip()
        except OSError:
            continue
        if not (_is_run_one_argv(cmd) or _is_job_child(cmd)):
            continue
        try:
            with open(os.path.join(d, "environ"), "rb") as fh:
                env = fh.read().decode("utf-8", "replace")
        except OSError:
            env = ""
        m = re.search(r"(?:^|\x00)(?:RUNNER_SLOT|SLOT)=(\d+)", env)
        cmds.append(cmd)
        if m:
            slots.add(m.group(1))
        else:
            unlabeled = True
    return slots, cmds, unlabeled


def no_runner_process(claim, proc="/proc"):
    """本机上这份 claim 的 runner/上传进程确实没了 → 孤儿，可提前回收。

    2026-11-14（E082）：僵尸 claim 的真正来源是 `cancel_claim` 走 SSH 失败后
    被 `|| true` 吞掉。但**兜底判据必须有**：只要 claim 在、进程全没了，它就一定死了，
    不该等 150 分钟的超时上限。

    注意：云盒的 claim 由云盒上的进程消费，本机看不到 → 只对**本机 lane** 用
    （slot1 / slot2；非本机或 ext_ip 一律 False）。

    E652 修：判据从「命令行里搜 run_id」改成扫 /proc 的 run_one 槽位（认快照名）
    —— ① 同槽有活 run_one（哪怕还没 spawn python 子进程）就不判孤儿；
    ② 进程命令行带 run_id 一样算活；③ 未标槽的 runner 保守放过。
    """
    rid = str(claim.get("run_id") or "")
    if not is_local_claim(claim):
        return False                        # 非本机槽位（如个人 PC 间歇上片），本机看不见进程，跳过
    try:
        slots, cmds, unlabeled = live_runner_procs(proc)
    except Exception:                       # noqa: BLE001
        return False
    if not cmds:
        return True                         # 一个 runner/上传进程都没有 → 必然僵尸
    if rid and any(rid in c for c in cmds):
        return False                        # 有进程命令行带这个 run_id
    slot = _claim_slot(claim) or "slot1"
    if unlabeled or slot in slots:
        return False                        # 同槽（或无法归槽）的 run_one 在飞 → 不判孤儿
    return True                             # 活着的只是别的槽 → 这份 claim 的进程确实没了


def claim_run_live(run_id, proc="/proc"):
    """run_id 的活进程证据 —— 与 no_runner_process 同源、方向相反（E653）。

    2026-12-16：`runner_report.claim_live` 还在按进程命令行的脚本字面量匹配，
    E468 快照 `.run_one.snap.<pid>.sh` 在飞时命不中；纯 bash 阶段
    （下载/上传衔接、ffprobe、收尾）没有 python 子进程带 run_id → 活 claim 被判
    「卡单/待核对」（同批文件 claim_reap 与 runner_report 结论相反，E569 同型）。
    统一从 live_runner_procs 判：
      ① 任一活 runner/上传进程 argv 带 run_id            → 活
      ② 非本机槽（slot 不在 _LOCAL_SLOTS）               → 本机看不见，只有 ① 算
      ③ 读不到 environ 的 runner（unlabeled）            → 保守当活
      ④ run_id 的槽有活 run_one（快照本体/子进程）        → 活（每槽同时只跑一份）
    """
    rid = str(run_id or "")
    if not rid:
        return False
    try:
        slots, cmds, unlabeled = live_runner_procs(proc)
    except Exception:                                      # noqa: BLE001
        return False
    if any(rid in c for c in cmds):
        return True
    m = re.search(r"-slot(\d+)-", rid)
    slot = m.group(1) if m else ""
    if slot and _LOCAL_SLOTS and slot not in _LOCAL_SLOTS:
        return False
    if unlabeled:
        return True
    return (slot or "1") in slots


def no_work_dir(claim):
    """本机上它的 work 目录根本不存在 → 从未真正开跑，可安全回收。

    2026-11-14：判据原先只看时间（150 分钟），于是「空壳 claim」——
    文件在、但没有 work 目录、没有进程、没有 .part —— 会白占一个 session
    槽位 2.5 小时，其他节点全部排队。实测 new5 的 claim 挂了 36 分钟，
    work 目录压根不存在，claim_reap 却判它「保留」。

    为什么这条对云盒也可靠：work 目录建在**控制面**（Oracle）的
    /opt/embytg-runner/work/<run_id>/，云端只负责拉流上传，
    与「.part 文件在云盒上看不见」是两回事。
    """
    rid = claim.get("run_id") or ""
    lane = claim.get("lane") or ""
    if not rid:
        return False                       # 没有 run_id 就没法判断，别误杀
    # 2026-11-15 修（根因，实测）：云盒（new3/new4/new5）的 work 目录建在**云盒本地**
    # /opt/embytg-runner/work/<run_id>/，本机查不到 → 以前对云盒恒判「空壳」。
    # 实测 box3 上 20261114_164555-slot3-new5-837505 正在 gha_upload.py 上传（进程 35696），
    # 而控制面 no_work_dir 判它空壳 → 被 claim_reap 反复杀掉，白烧一轮下载+46 次中止。
    # 判据必须与 no_runner_process 同口径：只看本机能证明的东西。
    if not is_local_claim(claim):
        return False                       # 非本机槽位的 work 目录不在本机，不适用
    return not os.path.isdir(os.path.join(WORK_ROOT, rid))


def _claim_ts(claim):
    try:
        return float(claim.get("ts") or 0)
    except (TypeError, ValueError):
        return 0.0


def worker_moved_on(claim, slack=120):
    """同一个 worker 在这份 claim 之后又落过片 → 这份 claim 的运行早已结束。

    2026-12-05 修（slot5 弱气MAX E6 实测：16:41 领走、早期判据全 False、
    心跳 missing，而 slot5 在 17:32/17:54/17:59 又落了 3 条 → 那一集白锁到
    150 分钟硬超时才回收）。

    机制：外部执行方（AWS lane / PC）的进程和 work 目录控制面都看不见，
    `no_runner_process` / `no_work_dir` 对它返回 False，于是只能等
    RUNNER_SERVICE_TIMEOUT 的硬上限。但 `.landings` 是控制面自己收的，
    `worker` 字段就是消费这份 claim 的槽位；`run_one.sh` 是串行的，
    它既然在这份 claim 之后又落了别的片，这份 claim 必然已经结束
    （成功或失败），不可能还在上传。

    三条同时成立才判死，缺一不动：
      ① 心跳不新鲜（run_one 每 30–60s 写一次，missing/stale 都算）；
      ② claim 年龄 > _orphan_age（默认 30 分钟，覆盖慢号单集）；
      ③ 同 worker 存在 ts 比本 claim 晚 slack 秒以上的落地记录。
    """
    rid = str(claim.get("run_id") or "")
    slot = _claim_slot(claim)
    if not rid or not slot:
        return False
    worker = str(claim.get("worker") or ("slot%s" % slot))
    cts = _claim_ts(claim)
    if not cts:
        return False
    for day in (time.strftime("%Y-%m-%d", time.localtime(cts + 86400)),
                time.strftime("%Y-%m-%d", time.localtime(cts))):
        p = os.path.join(HERE, ".landings", "%s.jsonl" % day)
        if not os.path.exists(p):
            continue
        try:
            with open(p, encoding="utf-8", errors="ignore") as fh:
                for ln in fh:
                    try:
                        r = json.loads(ln)
                    except Exception:                      # noqa: BLE001
                        continue
                    if str(r.get("worker") or "") not in (worker, slot):
                        continue
                    if str(r.get("run_id") or "") == rid:
                        continue
                    if float(r.get("ts") or 0) > cts + slack:
                        return True
        except Exception:                                  # noqa: BLE001
            continue
    return False


def sweep_heartbeats(max_age=3600):
    """清掉过期心跳文件（2026-11-24）。

    事故后遗留：进程被 kill -9 / trap 未执行时，run/<key>.hb 会留下，
    实测攒了 14 个（89 分钟前）。判活只看 mtime ≤180s，陈旧文件本身不会
    造成误判，但会一直堆着，且排查时干扰判断。超过 1 小时的一律删。
    """
    d = "/opt/embytg-runner/run"
    n = 0
    try:
        now = __import__("time").time()
        for name in os.listdir(d):
            if not name.endswith(".hb"):
                continue
            p = os.path.join(d, name)
            try:
                if now - os.path.getmtime(p) > max_age:
                    os.remove(p)
                    n += 1
            except OSError:
                pass
    except Exception:                                       # noqa: BLE001
        pass
    return n


def _external_claim_run(run_id):
    """这份 run 是不是外部执行方正在跑（claim 里有 sshd 给的对端 IP）。

    2026-12-07：个人 PC 走 ssh 调 gha_next3 领活，claim 的 run_id 带 -slot5-，
    而本机也有 runner@5 —— 名字撞车。只有 ext_ip 能证明「消费方不在这台机器」。
    """
    if not run_id:
        return False
    try:
        for f in glob.glob(os.path.join(CLAIMS, "*.json")):
            try:
                d = json.load(open(f, encoding="utf-8"))
            except Exception:                                  # noqa: BLE001
                continue
            if str(d.get("run_id") or "") == str(run_id) and d.get("ext_ip"):
                return True
    except Exception:                                          # noqa: BLE001
        pass
    return False


def sweep_slot_leases(apply=False, grace=180, now=None):
    """回收「持有者已死」的 session 租约（2026-11-25 E206c）。

    事故形状：run_one 被 systemd 重启/SIGKILL 后，`.gha_slots/slotN.lock`
    还留着、TTL 写着 10800s —— 三个小时内所有 lane 领活都 `no_session`。
    实测 06:40 重启四个 runner，两分钟内 slot2/slot3 就开始刷 no_session。

    判活只看心跳（run_one.sh 每 30s 写 run/<run_id>.hb）：租约里的 run_id
    没有新鲜心跳 = 持有者已死，直接释放。心跳新鲜的一律不碰。
    """
    import gha_state as GS
    out = []
    base = now or time.time()
    try:
        names = sorted(os.listdir(GS.SLOT_DIR))
    except Exception:                                          # noqa: BLE001
        return out
    for name in names:
        if not (name.startswith("slot") and name.endswith(".lock")):
            continue
        pth = os.path.join(GS.SLOT_DIR, name)
        try:
            with open(pth, encoding="utf-8") as fh:
                d = json.load(fh) or {}
        except Exception:                                      # noqa: BLE001
            continue
        run_id = str(d.get("run_id") or "")
        if not run_id:
            continue
        if base - float(d.get("ts") or 0) < grace:             # 太新，可能是正在起的
            continue
        if GS._hb_fresh(run_id, max_age=grace):                # 持有者活着
            continue
        # 心跳文件可能被子进程遗落/被清掉，而上传还在跑（run_one 只绑父进程存活，
        # 心跳子进程自己先没了就没有新心跳）。再加一条硬证据：持有者进程是否还活着。
        # 2026-12-15（03:2x，E628）：原来这里调 autofix._run_in_cmdline()，只认 argv
        # 里带 runner 标记（gha_upload/run_one/gha_next3/pc_upload）的进程。夜间补版
        # emos-night-<pid> 的 run_id 是**内部 PID**，不在 argv 里，脚本名 emos_night.py
        # 也不在那四个标记里 → 三重判活全落空 → 活着的 slot1 租约被当僵尸释放
        # （autofix.jsonl 02:35/03:05 两轮 fixed slot1.lock，实况 PID 3902460 仍在跑
        # emos_import.py）。slot1 是 Shadrach 永久号，一旦被别的 lane 领到 → 双 IP
        # 并发 → AuthKeyDuplicated，不可逆。
        # 改用 gha_state._run_is_alive()——与 acquire_slot 判活同一个函数（单一真源），
        # 且已覆盖「<name>-<pid> 按 pid 判活 / 心跳优先 / argv 完整匹配」三种情形。
        try:
            if GS._run_is_alive(run_id):
                continue
        except Exception:                                      # noqa: BLE001
            pass
        # 2026-12-07（19:45）：外部执行方（个人 PC）不写控制面心跳，本机也看不到
        # 它的进程，但它明明在传（claim 里有 ext_ip 来历）。这种租约不是僵尸：
        # 放掉就等于把同一个 TG 账号再发给别的 lane → 双 IP → AuthKeyDuplicated。
        # claim 由 claim_reap 按 150 分钟上限收，收掉之后租约自然可以被回收。
        try:
            if _external_claim_run(run_id):
                continue
        except Exception:                                      # noqa: BLE001
            pass
        freed = False
        if apply:
            try:
                os.unlink(pth)
                freed = True
            except Exception:                                  # noqa: BLE001
                freed = False
        out.append((name, run_id, freed))
    return out


CORRUPT_DIR_NAME = ".gha_claims_corrupt"


def sweep_terminal_claims(apply=False, ttl_h=None, now=None, claims_dir=None):
    """清掉**终态** claim 文件（永不回收也永不删除的那一类）。

    ## 为什么需要（E570，E569 的遗留项）

    `main` 的回收循环第一件事就是 `if status != "running": continue` —— 这一行是对的
    （终态 claim 不该再走 `gha_cancel`，否则会对已经结束的会话重复释放、动别的 lane 的
    东西），但它同时也是**唯一**处理 claim 文件的地方，于是：

      ① 终态 claim 文件没人删 —— `.gha_claims` 只增不减。现场实测：
         `fill.20261213_060905-slot1-fill-967018` / `…_062926-slot1-fill-7f780c`
         （E568 白传那两轮，`status` 为 None）会一直留着。
      ② 每轮清扫要把全部文件 `json.load` 一遍、还要 `claim_age_min` 一次 ——
         O(N) 且 N 只增。按现在的产出（约 20–40 份/天）一年 ~1.4 万份，
         与 CRON_COMMON §四「N = 20 万时耗时多少」的口径直接冲突。
      ③ 坏 JSON 更糟：`json.load` 抛异常直接 `continue`，连 `checked` 都不计 ——
         它既不会被修、也不会被报，谁都不知道它在那儿。

    ## 判据（都不需要看进程，所以对外部 lane 也安全）

    - 只处理 `*.json`（不含子目录、不含 quarantine）
    - `status` 缺失 / `None` / 非 `running` → 终态；坏 JSON → 坏文件
    - `mtime` 超过 `ttl_h`（默认 72h，`CLAIM_TERMINAL_TTL_H` 可覆盖）才动
    - 终态文件里若还带 `run_id`，且心跳 fresh → **跳过**（保守：宁可留着）
    - 终态 → `os.unlink`；坏文件 → 挪进 `.gha_claims_corrupt/`（保留证据，不静默丢）

    ⚠ 这里释放的**不是**租约、**不是** media、也**不是** `gha_state` 的条目级 claim；
    只删一个已经死掉的文件。活 claim（status=running）一个字节都不碰。
    """
    ttl_h = TERMINAL_CLAIM_TTL_H if ttl_h is None else float(ttl_h)
    base = claims_dir or CLAIMS
    now = time.time() if now is None else float(now)
    out = []
    corrupt_dst = os.path.join(os.path.dirname(base.rstrip("/")), CORRUPT_DIR_NAME) \
        if claims_dir else os.path.join(HERE, CORRUPT_DIR_NAME)
    try:
        names = sorted(os.listdir(base))
    except OSError:
        return out
    for name in names:
        if not name.endswith(".json"):
            continue
        path = os.path.join(base, name)
        if not os.path.isfile(path):
            continue
        try:
            mtime = os.path.getmtime(path)
        except OSError:
            continue
        age_h = (now - mtime) / 3600.0
        if age_h <= ttl_h:
            continue                      # 还在补救窗口内，别动
        try:
            with open(path, encoding="utf-8") as fh:
                d = json.load(fh) or {}
        except Exception:                                      # noqa: BLE001
            out.append((name, age_h, "corrupt", apply and _mv_corrupt(path, corrupt_dst)))
            continue
        status = d.get("status")
        if status == "running":
            continue                      # 活 claim 归上面那个循环管
        rid = str(d.get("run_id") or d.get("job_id") or "")
        if rid:
            try:
                import gha_state as _GS
                if _GS.hb_state(rid) == "fresh":
                    continue              # 保守：心跳还新就不当终态
            except Exception:                                  # noqa: BLE001
                pass
        if not apply:
            out.append((name, age_h, str(status), False))
            continue
        try:
            os.unlink(path)
            out.append((name, age_h, str(status), True))
        except OSError:
            continue
    return out


def _mv_corrupt(path, dst):
    try:
        os.makedirs(dst, exist_ok=True)
        os.replace(path, os.path.join(dst, os.path.basename(path)))
        return True
    except OSError:
        return False


# ── E614：`job_claim` 里有行、claim 文件却没了 ─────────────────────────────
ORPHAN_ROW_MIN_AGE_MIN = float(os.environ.get("CLAIM_ORPHAN_ROW_MIN_AGE_MIN", "30"))


def sweep_orphan_claim_rows(apply=False, min_age_min=None, now=None, claims_dir=None):
    """`job_claim` 里有行、但对应 claim 文件没了 → **谁都收不了尾**的那一类。

    为什么这一定是孤儿（可证明）：`gha_finish` 与 `gha_cancel` 都先 `find_claim(run_id)`，
    文件不在就只剩 `no_claim`，于是这一集被行锁到 ttl（4h）：同 worker 能反复重领自己的行
    （E598 现场 8 次白传 11.09GB 的加速器），别的机器 4 小时领不到这一集。
    E598 只补了「文件里必须有 status/ts」；这条路是**文件不在**时的那一半（E587 ②）。

    判据（三条同时成立才动，M79 纪律：看不见 ≠ 死了）：
      ① 行仍在有效期，且 age ≥ min_age（默认 30 分钟；`claim_item` 与 `write_claim`
         之间的窗口是毫秒级，30 分钟是这一层的余量）；
      ② 没有任何 claim 文件带这个 run_id；老行 `run_id` 为 NULL 时按「worker 相同 +
         ts 相差 ≤180s」的旧判据找，找不到才算；
      ③ 心跳不是 fresh（fresh = 这一轮真的在跑）。
    只删 `job_claim` 行，不碰租约、不碰 media、不删文件。返回 [(key, worker, age_min)]。
    """
    min_age = ORPHAN_ROW_MIN_AGE_MIN if min_age_min is None else float(min_age_min)
    base = claims_dir or CLAIMS
    now = time.time() if now is None else float(now)
    try:
        import gha_state as _GS
    except Exception:                                          # noqa: BLE001
        return []
    docs = []
    try:
        names = sorted(os.listdir(base))
    except OSError:
        names = []
    for name in names:
        if not name.endswith(".json"):
            continue
        p = os.path.join(base, name)
        if not os.path.isfile(p):
            continue
        try:
            with open(p, encoding="utf-8") as fh:
                d = json.load(fh)
        except Exception:                                      # noqa: BLE001
            continue
        if isinstance(d, dict):
            docs.append(d)
    rids = {str(d.get("run_id") or d.get("job_id") or "") for d in docs}
    rids.discard("")

    try:
        con = _GS._claim_db()                                  # noqa: SLF001
        try:
            rows = list(con.execute(
                "select key, worker, ts, ttl, run_id from job_claim where ts+ttl>=?",
                (int(now),)).fetchall())
        finally:
            con.close()
    except Exception:                                          # noqa: BLE001
        return []

    out = []
    for key, worker, ts, ttl, rid in rows:
        age_min = (now - float(ts or 0)) / 60.0
        if age_min < min_age:
            continue
        rid = str(rid or "")
        if rid:
            if rid in rids:
                continue
            try:
                if _GS.hb_state(rid) == "fresh":
                    continue
            except Exception:                                  # noqa: BLE001
                pass
        else:
            # 迁移前的老行：用文件侧的旧启发式找得到就不动
            found = False
            for d in docs:
                dw = str(d.get("worker") or "")
                if dw and worker and dw.split(":")[-1] != str(worker).split(":")[-1]:
                    continue
                if abs(float(d.get("ts") or 0) - float(ts or 0)) <= 180:
                    found = True
                    break
            if found:
                continue
        if apply:
            try:
                _GS.release_item(key, worker or None)
            except Exception:                                  # noqa: BLE001
                continue
        out.append((key, worker, age_min))
    return out


def _parse_args():
    ap = argparse.ArgumentParser()
    ap.add_argument("--apply", action="store_true")
    ap.add_argument("--aggressive", action="store_true")
    ap.add_argument("--age-min", type=float, default=0)
    ap.add_argument("--terminal-ttl-h", type=float, default=0,
                    help="终态 claim 文件保留小时数（默认 CLAIM_TERMINAL_TTL_H=72）")
    ap.add_argument("--orphan-min-age-min", type=float, default=0,
                    help="job_claim 行没有 claim 文件时，至少多少分钟才回收（默认 30）")
    return ap.parse_args()


def main():
    a = _parse_args()
    # 只读模式与 CLAIM_REAP_PRINT_ALL=1 保持全量输出（人工诊断用）；只有 --apply 轮走摘要。
    if not a.apply or print_all_reap():
        return _run_round(a)
    buf = _RoundBuffer()
    saved = sys.stdout
    sys.stdout = buf
    try:
        rc = _run_round(a)
    finally:
        sys.stdout = saved
        _emit_digest(buf.lines, apply=a.apply)
    return rc


def _run_round(a):
    # 条目级 claim 的过期清理（2026-11-20）：TTL 到期的 key 必须放回去，
    # 否则某一集会被永久锁住、谁也领不了。
    try:
        import gha_state as _GS
        _n = _GS.reap_items()
        print("  条目级 claim 过期清理: %d 条" % _n)
    except Exception as _e:                                   # noqa: BLE001
        print("  claim 清理跳过: %s" % str(_e)[:50])
    try:
        _h = sweep_heartbeats()
        if _h:
            print("  陈旧心跳清理: %d 个" % _h)
    except Exception as _e:                                   # noqa: BLE001
        print("  心跳清理跳过: %s" % str(_e)[:50])

    # E570：终态 claim 清理（只删死掉的文件，活 claim 不碰）。放在租约清理之后、
    # 逐份 claim 循环之前 —— 这样循环里的 checked 计数只含「值得判活」的那些。
    try:
        _ttl = a.terminal_ttl_h or TERMINAL_CLAIM_TTL_H
        _term = sweep_terminal_claims(apply=a.apply, ttl_h=_ttl)
        if _term:
            print("  终态 claim 清理（TTL %gh）: %s %d 个"
                  % (_ttl, "已清" if a.apply else "可清", len(_term)))
            for _nm, _age, _st, _done in _term[:6]:
                print("    %s age=%.0fh status=%s %s"
                      % (_nm, _age, _st, "→ 已删" if _done else ("→ 已隔离" if _st == "corrupt" and _done else "")))
            if len(_term) > 6:
                print("    …另 %d 个" % (len(_term) - 6))
        else:
            print("  终态 claim 清理（TTL %gh）: 0 个" % _ttl)
    except Exception as _e:                                   # noqa: BLE001
        print("  终态 claim 清理跳过: %s" % str(_e)[:60])

    # E614：`job_claim` 行还在、claim 文件没了 —— 这一集谁都收不了尾（4h 锁）。
    # 放在逐份 claim 循环之前：循环只处理有文件的那些，这条补的是「没有文件」的。
    try:
        _orph = sweep_orphan_claim_rows(
            apply=a.apply,
            min_age_min=(a.orphan_min_age_min or ORPHAN_ROW_MIN_AGE_MIN))
        if _orph:
            print("  孤儿 claim 行（无文件）: %s %d 条"
                  % ("已回收" if a.apply else "可回收", len(_orph)))
            for _k, _w, _ag in _orph[:6]:
                print("    %s [%s] age=%.0fmin" % (_k, _w or "?", _ag))
            if len(_orph) > 6:
                print("    …另 %d 条" % (len(_orph) - 6))
        else:
            print("  孤儿 claim 行（无文件）: 0 条")
    except Exception as _e:                                   # noqa: BLE001
        print("  孤儿 claim 行回收跳过: %s" % str(_e)[:60])

    try:
        _leases = sweep_slot_leases(apply=a.apply)
        for _nm, _rid, _freed in _leases:
            print("  僵尸租约 %s run=%s → %s" % (_nm, _rid, "已释放" if _freed else "可释放"))
        if not _leases:
            print("  僵尸租约: 0 个")
    except Exception as _e:                                   # noqa: BLE001
        print("  租约回收跳过: %s" % str(_e)[:50])

    print("  本机槽位=%s（systemd 实际在管；slot 是锁槽不是机器编号）"
          % (",".join(sorted(_LOCAL_SLOTS)) or "?（systemctl 查询失败，只按时间判）"))

    limit = a.age_min or (AGGRESSIVE_AGE_MIN if a.aggressive else SAFE_AGE_MIN)
    try:
        import gha_state as GS
    except Exception:                                        # noqa: BLE001
        GS = None
    reaped = 0
    checked = 0
    for f in sorted(glob.glob(os.path.join(CLAIMS, "*.json"))):
        try:
            d = json.load(open(f, encoding="utf-8"))
        except Exception:                                   # noqa: BLE001
            continue
        checked += 1
        if (d.get("status") or "") != "running":
            continue
        age = claim_age_min(f)
        ev = download_evidence(d)
        series = (d.get("series") or "")[:20]
        ep = d.get("ep")
        tag = "%-8s %s E%s" % (os.path.basename(f), series, ep)

        too_old = age > limit
        empty = no_work_dir(d)
        orphan = no_runner_process(d)
        # 本机槽位的早期回收年龄（2026-11-16：slot2/3/4 也是本机槽，但一集 6.6 GB
        # 上传要 40 分钟，所以它们起步门槛放到 30 分钟；slot1 沿用 5/3 分钟）
        _slot = _claim_slot(d) or "1"
        _early = EARLY_REAP_AGE_MIN.get(_slot, EARLY_REAP_DEFAULT_MIN)
        _empty_age = 5 if _slot == "1" else _early
        _orphan_age = 3 if _slot == "1" else _early
        # 严格模式：只按时间（可证明）；激进模式：时间到了且看不到下载证据
        # 2026-11-15：**有活进程引用 run_id 时，时间阈值不适用。**
        # 「真失败」的特征是没人管、一直在；一个还在上传的 claim 只是慢。
        live = "有进程引用" in ev
        should = too_old and not live and (not a.aggressive or not ev)
        # 2026-11-30：**心跳是跨机器唯一可信的存活证据，权限高于年龄。**
        # 两种错法都来自「控制面看不见外部执行方的进程」：
        #   ① 活的被误杀：外部任务跑到第 150 分钟，本机查无进程/无 work 目录 →
        #      被判超时回收，gha_cancel 直接砍掉正在上传的几个 G。
        #   ② 死的白锁：持有者掉线后没有任何可查证据，那一集被锁满 150 分钟
        #      （实测 slot5 国色芳华 S02E14：21:47 领走，控制面零痕迹）。
        hb = "missing"
        rid = d.get("run_id") or d.get("job_id") or ""
        if GS is not None:
            try:
                hb = GS.hb_state(rid)
            except Exception:                                # noqa: BLE001
                hb = "missing"
        if hb == "fresh":
            should = False                 # 心跳新鲜 = 真的在跑，多慢都算活
        elif hb == "stale" and age > _empty_age:
            should = True                  # 心跳文件在但 30 分钟没更新 = 持有者已死

        # 2026-11-14：空壳 claim（无 work 目录）不受时间阈值保护 ——
        # 它从来没开跑过，占着 session 槽位只是阻塞别人。
        if hb != "fresh" and empty and age > _empty_age:
            should = True
        # 2026-11-14（E082）：claim 活着但进程全没了 → 立刻回收，不等 150 分钟
        if hb != "fresh" and orphan and age > _orphan_age:
            should = True
        # 2026-12-05：外部执行方看不见进程/目录，但同 worker 已在这份 claim 之后
        # 落了别的片 → 这份 claim 的运行必然结束，不必等 150 分钟硬上限
        moved = hb != "fresh" and age > _orphan_age and worker_moved_on(d)
        if moved:
            should = True
        print("  %s age=%.0fmin 阈值=%.0f %s%s%s%s hb=%s %s"
              % (tag, age, limit,
                 ("证据:" + ev) if ev else "无下载痕迹",
                 " [无 work 目录]" if empty else "",
                 " [无进程]" if orphan else "",
                 " [worker 已落新片]" if moved else "",
                 hb,
                 "→ 回收" if should else "→ 保留"))

        if should:
            reaped += 1
        if should and a.apply:
            rid = d.get("run_id") or d.get("job_id")
            # 2026-11-15 修：原来固定文案「超时 Xmin > Ymin，服务上限 120min，必为孤儿」，
            # 但空壳/无进程回收时 age 往往只有 5–13 分钟，日志变成
            # 「超时 13min > 150min」这种自相矛盾的记录，事后没法用它判根因。
            # 现在文案必须说清**是哪条判据触发的**。
            if hb == "stale":
                why = "心跳文件超过 %d 分钟未更新（持有者已死，age %.0fmin）" % (
                    GS.HB_DEAD_MIN if GS is not None else 30, age)
            elif too_old:
                why = "超时 %.0fmin > %.0fmin（服务上限 120min）" % (age, limit)
            elif orphan:
                why = "无 runner 进程存活（age %.0fmin）" % age
            elif empty:
                why = "空壳 claim（无 work 目录，age %.0fmin）" % age
            else:
                why = "无下载证据且超时（age %.0fmin）" % age
            r = subprocess.run([sys.executable, os.path.join(HERE, "gha_cancel.py"),
                                "--run-id", str(rid),
                                "--reason", "claim_reap: " + why],
                               capture_output=True, text=True, timeout=120)
            ok = '"ok": true' in (r.stdout or "")
            print("     %s %s" % ("✓ 已释放" if ok else "✗ 释放失败", (r.stdout or r.stderr)[:90]))
            if not ok:
                reaped -= 1

    print("  检查 %d 个 claim，%s %d 个"
          % (checked, "已回收" if a.apply else "待回收", reaped))
    if not a.apply:
        print("  （只读模式；加 --apply 执行）")

    # 2026-11-16：**隔离清单要有人回头复核。**
    # 收尾连续失败 5 轮的 claim 被挪进 .gha_claims_quarantine/ 后就没人管了：
    # 根因修好之后，那条 P1 既不会自动收口，也不会升级，事后只能人肉翻 resume.log。
    # 判据见 quarantine_audit.py 头注释（文件/台账/Emby/NFO 四项齐才算好）。
    try:
        import quarantine_audit
        print("== 隔离 claim 复核 ==")
        quarantine_audit.audit(apply=a.apply)
    except Exception as e:                                  # noqa: BLE001
        print("  ! 隔离复核失败 %s: %s" % (type(e).__name__, e))
    return 0


if __name__ == "__main__":
    sys.exit(main())
