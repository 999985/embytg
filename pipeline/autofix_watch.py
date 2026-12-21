#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""autofix_watch.py —— 30 分钟一次的「独立处置」薄壳（cron job f39de4e042ca）

为什么要有这一层（2026-12-05）：
  用户 2026-12-04 要求「报告不能只是给我看，任务要自己处置」。autofix.py 是处置手，
  但它挂在每个 LLM 任务的 prompt 里 —— LLM 任务可能没跑、可能跑偏、可能忘了调用。
  于是 Cron 里加了一个 no_agent 脚本任务，每 30 分钟无条件跑一次 autofix，
  不依赖任何 LLM 是否照做（CRON_COMMON §13.5）。

本脚本的契约：
  · 只在**真的动了手**（fixed > 0）或**有 blocker** 时输出；否则 stdout 为空 = 静默。
  · 任何写动作前抢 ops_lock（CRON_COMMON §十，单写者）。
  · A22（2026-12-09）：抢不到**不再立刻放弃**，而是登记成等待者（ops_lock.py wait）最多
    --wait 秒。实测 08:35–14:05 因为 relabel-drain 连跑 4 小时不让锁，本任务 12/12 轮
    全部 lock_busy 空转——白名单自愈等于停摆 5.5 小时。现在 drain 会在批次边界看
    waiters 并让锁，所以「等」是有意义的；等满仍拿不到才跳过。
  · 全部结果写 logs/autofix_watch.log（每次一行 JSON），autofix.py 自己写 logs/autofix.jsonl。
  · 退出码恒为 0：定时任务不该因为「没活可干」记失败。

用法：
  python3 autofix_watch.py            # 生产用法（= autofix.py --apply）
  python3 autofix_watch.py --dry      # 只看会动什么，不动手
"""
import argparse
import json
import os
import subprocess
import sys
import time

HERE = os.path.dirname(os.path.abspath(__file__))
AUTOFIX = os.path.join(HERE, "autofix.py")
LOCK = os.path.join(HERE, "ops_lock.py")
LOG = os.path.join(HERE, "logs", "autofix_watch.log")
PROD_LOG = LOG                      # 生产默认路径（E675/E692 测试进程守卫比较用）
LOG_ENV = "TG_AUTOFIX_WATCH_LOG"    # 用例/排查把日志指到临时文件
OWNER = "autofix-watch"

# 白名单**不再手抄**：直接取 autofix.CHECKS 的键。
# 2026-12-06：加了 code_drift（runner 代码漂移）后，这份手抄列表不同步 →
# autofix 里有的动作永远不会被定时任务调用。用户反复讲的「加一个就该自动生效」
# 在这里同样成立：新增处置只要进了 CHECKS，这条链自动带上。
try:
    sys.path.insert(0, HERE)
    import autofix as _AF
    ITEMS = list(_AF.CHECKS.keys())
except Exception:                                                  # noqa: BLE001
    ITEMS = ["stale_lock", "trashed_newer", "disk", "lanes", "cache_cap", "contract"]

# 每类处置在报告里怎么称呼（用项目里的说法，不写英文 key）
LABEL = {
    "stale_lock": "僵尸 slot 锁/心跳",
    "code_fresh": "常驻进程代码新鲜度（旧代码重载）",
    "trashed_newer": "被级联软删的新片",
    "trashed_parent": "整目录被软删的片（子文件还 active）",
    "disk": "磁盘冷缓存回收",
    "lanes": "lane 服务重起",
    "cache_cap": "缓存上限校准到 8GB",
    "contract": "契约红项补 NFO/补扫",
    "code_drift": "runner 代码漂移自动部署",
    "statekey": "state_key 画质档位迁移",
    "probe_gap": "Emby 空壳账清理/重扫",
    "ghost_series": "空壳 Series 容器（剧改名残留）",
    "keep_gc": "_keep 里已入库副本回收（三层判据同时成立才删）",
    "mount": "挂载野进程/掉线（只走 unit 重启）",
    # E606（2026-12-14）：984e966 给 autofix.CHECKS 加了 slot_freeze 却没加中文称呼，
    # 报告里会露出裸键名，且 test_watch_covers_every_check 直接红。
    "slot_freeze": "全槽冻结自愈（全冷却时解冻一个最高吞吐）",
    "runaway_reader": "野进程经 FUSE 读整库（超量读取器）",
}


def log(rec):
    p = os.environ.get(LOG_ENV) or LOG
    try:
        import quality_gate as _QG
        if _QG.refuse_prod_log("autofix_watch", LOG_ENV, PROD_LOG, p):
            return
    except Exception:                                  # noqa: BLE001
        pass                                           # 守卫故障不改记账行为
    os.makedirs(os.path.dirname(p), exist_ok=True)
    rec["ts"] = time.strftime("%F %T")
    with open(p, "a", encoding="utf-8") as f:
        f.write(json.dumps(rec, ensure_ascii=False) + "\n")


def lock(action, why=None, extra=()):
    cmd = [sys.executable, LOCK, action, "--owner", OWNER]
    if action in ("wait", "acquire"):
        # A17：本进程自己就是干活的进程（崩了活就停），声明 proc 让死持有者能被即时回收。
        # release 不认这个参数，只给取锁动作加。
        cmd += ["--hold", "proc"]
    if why:
        cmd += ["--why", why]
    cmd += list(extra)
    # timeout 要大于 --wait（排队上限），否则 subprocess 先被砍掉，等待者文件靠 wait
    # 自己的 deadline 兜底（也会删，但日志会缺一行 waited_s）。
    r = subprocess.run(cmd, capture_output=True, text=True, timeout=1800)
    return r.returncode, (r.stdout or r.stderr or "").strip()


def _preflight(items, timeout=600):
    """锁前只读预检（E670）：跑一次不加 --apply 的 autofix checks。

    返回 results 列表；调用失败/超时/JSON 坏 → None（调用方按旧路径进锁再跑）。
    为什么（2026-12-16 实测）：autofix_watch 每 30 分钟一轮，却先等 ops_lock 最多
    900s 才跑 checks —— 12-05..12-16 共 57 次 lock_busy（等满放弃，整轮白过），
    另有 69 次等待后才拿到锁（合计 20616s）。而 606 轮里 210 轮 checks 全空（无需
    任何写动作）。空轮也抢锁会登记 waiter，长任务（relabel-drain 等）因此还得让锁。
    只读检查不需要写者锁：先预检，真有问题再进锁 apply（apply 内重新判一遍）。
    """
    try:
        r = subprocess.run([sys.executable, AUTOFIX, "--only", ",".join(items), "--json"],
                           capture_output=True, text=True, timeout=timeout)
    except Exception:                                          # noqa: BLE001
        return None
    if r.returncode != 0:
        return None
    try:
        results = json.loads((r.stdout or "").strip() or "[]")
    except json.JSONDecodeError:
        return None
    return results if isinstance(results, list) else None


def _needs_work(results):
    """预检结果里是否需要进锁动手：任一 error / found / blocked 都算（保守）。"""
    if not isinstance(results, list):
        return True
    for r in results:
        if not isinstance(r, dict):
            return True
        if r.get("error") or r.get("found") or r.get("blocked"):
            return True
    return False


def _found_count(results):
    if not isinstance(results, list):
        return None
    return sum(len(r.get("found") or []) for r in results if isinstance(r, dict))


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--dry", action="store_true", help="只检查，不动手")
    ap.add_argument("--items", default=",".join(ITEMS), help="覆盖白名单（逗号分隔）")
    ap.add_argument("--wait", type=int, default=900,
                    help="锁被占用时最多排队等多少秒（A22；0=旧行为，立刻跳过）")
    ap.add_argument("--interval", type=float, default=5.0, help="排队重试间隔秒")
    a = ap.parse_args()

    items = [x.strip() for x in a.items.split(",") if x.strip()]
    pre = None
    if a.dry:
        cmd = [sys.executable, AUTOFIX, "--only", ",".join(items)]
    else:
        # E670：空轮不占锁（只读预检无 found/blocked/error → 本轮无写动作，直接记账退出）
        pre = _preflight(items)
        if pre is not None and not _needs_work(pre):
            log({"dry": False, "fixed": 0, "blocked": 0, "errors": [],
                 "results": pre, "preflight": "clean_no_lock"})
            return 0
        if a.wait > 0:
            rc, out = lock("wait", "autofix_watch 白名单自动处置",
                           ["--timeout", str(a.wait), "--interval", str(a.interval)])
        else:
            rc, out = lock("acquire", "autofix_watch 白名单自动处置")
        if rc != 0:
            # 等满仍被占：别人正在改生产，本轮不动手，说一句就退（不绕过，CRON_COMMON §十）
            rec = {"skipped": "lock_busy", "detail": out[:200], "wait_max_s": a.wait}
            if pre is not None:
                rec["preflight_found"] = _found_count(pre)
            log(rec)
            print("自动处置跳过：等锁 %ds 未取得（%s）" % (a.wait, out[:120] or "unknown"))
            return 0
        try:
            _waited = json.loads(out).get("waited_s") if out.startswith("{") else None
        except (ValueError, AttributeError):
            _waited = None
        if _waited and _waited >= 5:
            log({"lock": "waited", "waited_s": _waited})
        cmd = [sys.executable, AUTOFIX, "--apply", "--only", ",".join(items)]

    cmd += ["--json"]

    try:
        # 一次调用拿全部信息：--json 输出机器可读结果，--apply 时才动手（autofix.py 自己写 autofix.jsonl）
        r = subprocess.run(cmd, capture_output=True, text=True, timeout=1500)
    finally:
        if not a.dry:
            lock("release")

    if r.returncode != 0:
        log({"rc": r.returncode, "stderr": (r.stderr or "")[-400:]})
        print("自动处置异常：autofix.py rc=%d %s" % (r.returncode, (r.stderr or "").strip()[-160:]))
        return 0

    try:
        results = json.loads((r.stdout or "").strip() or "[]")
    except json.JSONDecodeError:
        results = []

    fixed_total, blocked_total, errs, lines = 0, 0, [], []
    for res in results:
        name = res.get("name")
        if res.get("error"):
            errs.append("%s: %s" % (name, str(res["error"])[:80]))
            continue
        fixed = res.get("fixed") or []
        blocked = res.get("blocked") or []
        fixed_total += len(fixed)
        blocked_total += len(blocked)
        if fixed:
            lines.append("%s 处置 %d 项（%s）" % (LABEL.get(name, name), len(fixed),
                                                ", ".join(str(x)[:40] for x in fixed[:3])))
        for b in blocked[:2]:
            lines.append("%s blocker：%s" % (LABEL.get(name, name), str(b)[:110]))

    log({"dry": a.dry, "fixed": fixed_total, "blocked": blocked_total,
         "errors": errs, "results": results})

    if a.dry:
        for line in lines or ["无"]:
            print("dry-run " + line)
        print("dry-run：将处置 %d 项" % fixed_total)
        return 0

    if not lines and not errs:
        return 0  # 静默：没有需要处置的项

    print("自动处置：%d 项已处置 / %d 项 blocker" % (fixed_total, blocked_total))
    for line in lines[:6]:
        print("  " + line)
    for e in errs[:2]:
        print("  检查异常 " + e)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
