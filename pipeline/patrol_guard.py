#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""patrol_guard.py —— 「醒了但没干活」的判据（自证的闭环）。

用户 2026-12-11 的批评：
「出问题主动唤醒 agent 后，每次都说没事，报错也不解决，出来了也没干到真活。
 我希望的是主动巡查 + 被动唤醒干活，双重。」

问题不在脚本，在**没有任何东西能证明它真的干了活**：
模型回一句 [SILENT]，看起来和「修完了」一模一样，没人能分辨。

本脚本给每轮巡检做两件事：
    --start    记下本轮开始时的现场（待处置告警 id、探测链异常、git HEAD）
    --verify   轮末比对：
                 有新 mark？        → 干了活（处置）
                 有新 commit？       → 干了活（改代码）
                 两条都没有而开始时有待办 → **空转**，写 P1 告警
               （开始时就 0 待办 0 异常 → 合法静默，不算空转）

这样「说没事」只有在「本来就没活」时才成立；有活而说没事会自己报警回来。
"""
from __future__ import annotations

import json
import os
import subprocess
import sys
import time

HERE = os.path.dirname(os.path.abspath(__file__))
STATE = os.path.join(HERE, "logs", "patrol_state.json")
HANDLED = os.path.join(HERE, "logs", "alerts_handled.json")
REPO = "/opt/embytg"


def sh(cmd, timeout=60):
    try:
        return subprocess.run(cmd, shell=True, capture_output=True, text=True,
                              timeout=timeout).stdout.strip()
    except Exception:                                          # noqa: BLE001
        return ""


def _drain(*args):
    return sh("%s %s/alert_drain.py %s" % (sys.executable, HERE, " ".join(args)), 90)


def _probe():
    return sh("%s %s/probe_chain.py" % (sys.executable, HERE), 420)


def snapshot():
    pend = []
    raw = _drain("--list", "--json", "--limit", "50")
    try:
        if "[" in raw:
            pend = [r.get("id") for r in json.loads(raw[raw.index("["):raw.rindex("]") + 1])]
    except Exception:                                          # noqa: BLE001
        pass
    findings = [ln for ln in _probe().splitlines() if ln.startswith("PROBE ")]
    head = sh("cd %s && git rev-parse --short HEAD" % REPO, 30)
    done = 0
    try:
        done = len(json.load(open(HANDLED, encoding="utf-8")) or {})
    except Exception:                                          # noqa: BLE001
        pass
    return {"ts": time.time(), "at": time.strftime("%F %T"),
            "pending": pend, "findings": findings,
            "head": head, "handled_total": done}


def cmd_start():
    # 上一轮留下了「有活 + 没 verify」→ 说明模型跑完就撒手了，先报警再开新轮
    try:
        prev = json.load(open(STATE, encoding="utf-8"))
        had = bool(prev.get("pending")) or bool(prev.get("findings"))
        if had and not prev.get("verified"):
            try:
                import alert
                alert.alert("P1", "patrol_unverified",
                            "上一轮巡检（%s）开始时有 %d 条待办 / %d 项探测异常，"
                            "但没跑 patrol_guard.py --verify，处置结果无法证明。"
                            % (prev.get("at", "?"), len(prev.get("pending") or []),
                               len(prev.get("findings") or [])))
            except Exception:                                  # noqa: BLE001
                pass
            print("！上一轮未 verify，已投 P1 patrol_unverified")
    except Exception:                                          # noqa: BLE001
        pass
    st = snapshot()
    os.makedirs(os.path.dirname(STATE), exist_ok=True)
    json.dump(st, open(STATE, "w", encoding="utf-8"), ensure_ascii=False, indent=1)
    print("巡检开始：待处置告警 %d 条 / 探测异常 %d 项 / HEAD %s"
          % (len(st["pending"]), len(st["findings"]), st["head"]))
    for f in st["findings"]:
        print("  " + f)
    return 0


def cmd_verify():
    try:
        before = json.load(open(STATE, encoding="utf-8"))
    except Exception:                                          # noqa: BLE001
        print("巡检校验：没有 --start 记录，本轮跳过（下轮务必先 --start）")
        return 0
    after = snapshot()
    new_marks = after["handled_total"] - before.get("handled_total", 0)
    new_commits = 1 if before.get("head") and after["head"] != before["head"] else 0
    had_work = bool(before.get("pending")) or bool(before.get("findings"))
    still = len(after["pending"]) + len(after["findings"])

    before["verified"] = True
    try:
        json.dump(before, open(STATE, "w", encoding="utf-8"), ensure_ascii=False, indent=1)
    except Exception:                                          # noqa: BLE001
        pass
    print("巡检校验：开始时有活=%s（告警 %d / 探测 %d）；本轮新增处置 %d、提交 %d；现存 %d"
          % (had_work, len(before.get("pending") or []), len(before.get("findings") or []),
             new_marks, new_commits, still))

    if had_work and new_marks == 0 and new_commits == 0:
        # 有活却什么都没动 —— 这就是用户说的「醒了也不干活」
        try:
            import alert
            alert.alert("P1", "patrol_idle",
                        "告警自愈本轮唤醒但未处置任何项：开始 %d 条待办/%d 项探测异常，结束仍 %d。"
                        "上轮巡检可能只回了一句没事。请下轮逐条处置并 mark。"
                        % (len(before.get("pending") or []), len(before.get("findings") or []), still))
        except Exception as e:                                 # noqa: BLE001
            print("  （报警失败：%s）" % str(e)[:80])
        print("  → 判定空转，已投 P1 patrol_idle")
        return 1
    print("  → 正常")
    return 0


def main(argv):
    if "--start" in argv:
        return cmd_start()
    if "--verify" in argv:
        return cmd_verify()
    st = snapshot()
    print(json.dumps(st, ensure_ascii=False, indent=1))
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
