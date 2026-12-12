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


def _escalated_ids():
    """还没解决、要每轮重试的项（alert_drain --open）。

    E532（2026-12-12 15:0x）：**升级态对巡检是隐形的。** snapshot() 原来只读
    `--list`（未处置），而 `--mark <id> escalated` 之后那条告警就搬进了另一个桶：
    巡检每轮都打印「待处置告警 0 条」，一条 escalated P1 在库里躺了整整一天，
    只有外部 monitor 的 `esc=1@1d` 看得见。有活却报没事 —— 正是本脚本要拦的那种。
    """
    out, ids = _drain("--open"), []
    for ln in out.splitlines():
        ln = ln.strip()
        if not ln or ln.startswith("未解决"):
            continue
        tok = ln.split()[0]
        if tok and all(c in "0123456789abcdef" for c in tok) and len(tok) >= 8:
            ids.append(tok)
    return ids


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
            "escalated": _escalated_ids(),
            "head": head, "handled_total": done}


TURN_GRACE_MIN = int(os.environ.get("PATROL_TURN_GRACE_MIN", "50"))
BENIGN_LOG = os.path.join(HERE, "logs", "patrol_benign.log")


def _save(obj, path=None):
    """原子写状态（tmp + os.replace）。

    E509：旧代码 `json.dump(open(STATE,'w'))` 先截断再写，两个巡检重叠时
    第二个进程可能读到空/半截文件 → 解析失败 → 「上一轮未 verify」整条判据
    静默跳过（观测不到 ≠ 正常）。
    """
    path = path or STATE
    os.makedirs(os.path.dirname(path), exist_ok=True)
    tmp = "%s.tmp.%d" % (path, os.getpid())
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(obj, f, ensure_ascii=False, indent=1)
    os.replace(tmp, path)


def _benign(reason, prev, st):
    """重叠/已干活但漏 verify → 只留痕，不叫醒人（E509）。

    输出即信号：写进告警流就等于照样叫醒人。降级为日志一行；真正的空转
    由该轮自己的 --verify（patrol_idle）兜住，超过 TURN_GRACE_MIN 才叫醒。
    """
    try:
        os.makedirs(os.path.dirname(BENIGN_LOG), exist_ok=True)
        with open(BENIGN_LOG, "a", encoding="utf-8") as f:
            f.write("%s\t%s\tprev=%s\tnow_pending=%d\tnow_findings=%d\n"
                    % (time.strftime("%F %T"), reason, prev.get("at", "?"),
                       len(st.get("pending") or []), len(st.get("findings") or [])))
    except Exception:                                          # noqa: BLE001
        pass
    print("（判良性：%s；上一轮 %s 未 verify，不投 P1）"
          % (reason, prev.get("at", "?")))


def cmd_start():
    st = snapshot()            # 先取现场，再用它证明「上一轮到底干没干活」
    try:
        prev = json.load(open(STATE, encoding="utf-8"))
    except Exception:                                          # noqa: BLE001
        prev = {}
    had = bool(prev.get("pending")) or bool(prev.get("findings"))
    if had and not prev.get("verified"):
        did_work = ((st.get("handled_total") or 0) > (prev.get("handled_total") or 0)
                    or (bool(prev.get("head")) and st.get("head") != prev.get("head")))
        age_min = max(0.0, (time.time() - float(prev.get("ts") or 0)) / 60.0)
        if did_work:
            _benign("上一轮有 mark/commit，只是没跑 --verify", prev, st)
        elif age_min < TURN_GRACE_MIN:
            # 上一轮窗口还没走完：唤醒与定时撞车时这是常态；真没干活会被那一轮
            # 自己的 --verify 判 patrol_idle。
            _benign("上一轮才开始 %.0f 分钟，可能仍在跑" % age_min, prev, st)
        else:
            try:
                import alert
                alert.alert("P1", "patrol_unverified",
                            "上一轮巡检（%s，%.0f 分钟前）开始时有 %d 条待办 / %d 项探测异常，"
                            "既没 mark/commit 也没跑 patrol_guard.py --verify，处置结果无法证明。"
                            % (prev.get("at", "?"), age_min,
                               len(prev.get("pending") or []),
                               len(prev.get("findings") or [])))
            except Exception:                                  # noqa: BLE001
                pass
            print("！上一轮未 verify 且无任何动作（%.0f 分钟），已投 P1 patrol_unverified" % age_min)
    _save(st)
    print("巡检开始：待处置告警 %d 条 / 升级待重试 %d 条 / 探测异常 %d 项 / HEAD %s"
          % (len(st["pending"]), len(st.get("escalated") or []),
             len(st["findings"]), st["head"]))
    # E532：升级态要出现在开轮现场里，否则「0 条待办」是假象（见 _escalated_ids）。
    for i in (st.get("escalated") or []):
        print("  ! escalated 待重试：%s（每轮都要重试或说明卡点）" % i)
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
        _save(before)
    except Exception:                                          # noqa: BLE001
        pass
    print("巡检校验：开始时有活=%s（告警 %d / 探测 %d）；本轮新增处置 %d、提交 %d；现存 %d"
          % (had_work, len(before.get("pending") or []), len(before.get("findings") or []),
             new_marks, new_commits, still))

    # E532：escalated 跨轮不动 → 每天提醒一次（P2 自身 24h 去重），不进 patrol_idle
    # 判据 —— 卡在人手上的项每轮都判空转只会变成噪音。
    esc_still = [i for i in (after.get("escalated") or [])
                 if i in (before.get("escalated") or [])]
    if esc_still:
        print("  ! 仍有 %d 条 escalated 跨轮未解决：%s" % (len(esc_still), ", ".join(esc_still)))
        try:
            import alert
            alert.alert("P2", "patrol_escalated_awaiting",
                        "有 %d 条告警处于 escalated 状态跨轮未解决（%s）。"
                        "每轮都要重试一次；确实只能人做的，写清卡点。"
                        % (len(esc_still), ", ".join(esc_still)))
        except Exception as e:                                 # noqa: BLE001
            print("  （提醒失败：%s）" % str(e)[:80])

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
