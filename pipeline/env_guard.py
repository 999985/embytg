#!/usr/bin/env python3
"""env_guard.py —— Hermes 依赖环境自检（防「定时任务集体罢工」）。

2026-12-09 事故：cron 任务「告警自愈」连续两次失败，报
    pm.environments.NoCommittedEnvironment: no dependency environment is committed for this install
根因：`~/.hermes/installs/<id>/pm-runtime/selected.json` 指着
`environments/generations/1542…`，而那个目录**已经不存在**（现存的是 environments/d1599…/venv）。
于是每个 cron 外部 worker 启动时 bootstrap 直接抛异常、在确认所有权之前就退出，
表现成「所有定时任务一起失败」——而 gateway 本身跑得好好的，所以很难第一眼看出。

修复：`hermes pm repair`（重建并重新登记），已验证 cron 任务恢复 succeeded。

本脚本每小时自检一次：committed_venv 为空/不存在就自动 repair 并告警。
"""
import os
import subprocess
import sys
import time

HERMES = "/root/.hermes/hermes-agent"
LOG = "/opt/embytg/pipeline/logs/env_guard.log"
PROD_LOG = LOG                     # 生产默认路径（E675 测试进程守卫比较用）
LOG_ENV = "TG_ENV_GUARD_LOG"          # 用例/排查把日志指到临时文件


def log(m):
    line = "%s %s" % (time.strftime("%Y-%m-%d %H:%M:%S"), m)
    print(line)
    p = os.environ.get(LOG_ENV) or LOG
    # E675（2026-12-16）：测试进程不许写生产 env_guard。
    # 现场：unittest 进程 import 本模块直接 log() → 每跑一遍就往生产日志追加一行
    # （本轮探针实测 4 个模块各 +36B）。口径同 E658/E655：解析结果是**生产默认路径**
    # 且 quality_gate.in_test_process() → 拒写并在 stderr 说明；
    # env/属性 显式指到临时文件的用例照常写（E505 依赖这点）。
    if p == PROD_LOG:
        try:
            import quality_gate as _QG
            if _QG.in_test_process():
                sys.stderr.write(
                    "env_guard: 测试进程拒绝写生产日志 %s（%s 未设置；"
                    "用例请把 %s 指到临时文件）\n" % (p, LOG_ENV, LOG_ENV))
                return
        except Exception:                                  # noqa: BLE001
            pass                                           # 守卫故障不改记账行为
    # 2026-12-12：stdout 已经指向这份日志时不要再写一遍。
    # 这些单元都是 StandardOutput=append:<本文件>，而 log() 又 open(LOG,'a')
    # 写一次 —— 实测同一秒同一行出现 2 遍（env_guard 49.6%、series_nfo_heal
    # 49.9%、orphan_finish 52.4% 的行是同秒重复），排障时要先分辨噪声。
    # 判据同 stall_watch.py：stdout 与日志文件同 inode 就跳过文件写入。
    try:
        if os.stat(p).st_ino == os.fstat(sys.stdout.fileno()).st_ino:
            return
    except Exception:                                      # noqa: BLE001
        pass
    try:
        with open(p, "a", encoding="utf-8") as f:
            f.write(line + "\n")
    except Exception:                                          # noqa: BLE001
        pass


def check():
    sys.path.insert(0, HERMES)
    from pathlib import Path
    from pm.environments import committed_venv
    v = committed_venv(Path(HERMES))
    if v is None:
        return None, "committed_venv=None（没有已登记的依赖环境）"
    if not Path(v).exists():
        return None, "committed_venv 指向的路径不存在：%s" % v
    return v, ""


def main():
    v, why = check()
    if v:
        log("正常：%s" % v)
        return 0
    log("异常：%s —— 开始 hermes pm repair" % why)
    try:
        r = subprocess.run(["hermes", "pm", "repair"], capture_output=True,
                           text=True, timeout=900)
        tail = (r.stdout or r.stderr or "").strip().splitlines()[-3:]
        log("repair rc=%s | %s" % (r.returncode, " / ".join(tail)[:200]))
    except Exception as e:                                     # noqa: BLE001
        log("repair 调用失败：%s" % str(e)[:120])
    v2, why2 = check()
    if v2:
        log("修复成功：%s" % v2)
        try:
            sys.path.insert(0, "/opt/embytg/pipeline")
            import alert as A
            A.alert("P1", "env_guard_runtime", "Hermes 依赖环境失效已自动修复：%s" % why,
                    {"now": str(v2)})
        except Exception:                                      # noqa: BLE001
            pass
        return 0
    log("修复后仍异常：%s" % why2)
    try:
        sys.path.insert(0, "/opt/embytg/pipeline")
        import alert as A
        A.alert("P1", "env_guard_runtime", "Hermes 依赖环境失效且自动修复失败：%s" % why2, {})
    except Exception:                                          # noqa: BLE001
        pass
    return 1


if __name__ == "__main__":
    sys.exit(main())
