#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""账号台账 —— 账号的**唯一真源**（身份 + 授权状态）。

为什么要有它（2026-12-14 用户：「要做长期打算，不要缝缝补补」）：
  现在「账号」这个概念散在四处：runner.env 的 session 串、nodes.json 的槽归属、
  池表(tg_pool)的吞吐/停泊、docs/NODES.md 的号 id。于是每次出问题都要在四处拼
  真相，而且**账号级**的故障（AuthKeyDuplicated 会直接作废授权）没有地方记 ——
  worker_health 只剔除「worker（机器/进程）」，同一个号换台机器还会被再试一次。

职责切分（避免和池表重复）：
  · 池表 tg_pool    = **性能与短期冷却**：吞吐样本、cooldown_until、park_until
  · 本台账 accounts = **身份与授权**：user_id / 归属机器 / 授权状态 / 重登历史
  冷却不进这里，账号状态不进池表。一个数字只有一个家。

状态机：
  active          正常可用
  needs_relogin   授权作废（AuthKeyDuplicated 等），**只能人重新登录**
  parked          人工停泊（带 until，到期自动回 active）
  disabled        退役/永久停用（不自动恢复）

CLI：
    python3 accounts.py show
    python3 accounts.py blocked                      # 输出被挡的槽号（空格分隔）
    python3 accounts.py event --slot 3 --kind auth_dup
    python3 accounts.py event --slot 3 --kind ok
    python3 accounts.py event --slot 3 --kind relogin_ok
    python3 accounts.py set --slot 3 --state parked --until 2026-12-15T08:00
    python3 accounts.py set --slot 3 --state active
    python3 accounts.py history [--slot 3]   # 谁在几点把谁改成什么（追责用）
"""
import argparse
import datetime
import fcntl
import json
import os
import socket
import sys
import time

HERE = os.path.dirname(os.path.abspath(__file__))
PATH = os.getenv("EMBYTG_ACCOUNTS",
                 os.path.join(HERE, "config", "accounts.json"))

# 账号身份（与 docs/NODES.md 一致；session 串本身仍在 runner.env，不落盘到这里）
DEFAULT = {
    "1": {"user_id": 7582337469, "username": "Shadrach", "machine": "oracle"},
    "2": {"user_id": 786508762, "username": "s", "machine": "oracle"},
    "3": {"user_id": 9001644822, "username": "", "machine": "node2-qwen"},
    "4": {"user_id": 6193191761, "username": "", "machine": "node2-qwen"},
    "5": {"user_id": 9147143199, "username": "", "machine": "node2-qwen"},
    "6": {"user_id": 9192499989, "username": "ccone", "machine": "node2-qwen"},
    "7": {"user_id": 9260210101, "username": "April", "machine": "node2-qwen"},
}

# 连续多少次 AuthKeyDuplicated 判为「需要人重登」
AUTH_DUP_LIMIT = int(os.getenv("EMBYTG_AUTH_DUP_LIMIT", "2"))
# 每条历史只留最近 N 条：台账要能回答「谁在几点把谁放出来的」，但不得无限长
HIST_MAX = int(os.getenv("EMBYTG_ACCOUNT_HIST", "5"))


def _who():
    """谁在动这本账：脚本名 / PID / 主机。

    B-2026-12-14-02 的教训：07:45 刚判 needs_relogin，07:52 隔离就没了，
    却查不到是谁清的 —— 因为 record_event 收了 detail 从不落盘、set_state
    什么都不记。任何状态变化现在都留痕，且带调用方身份。
    """
    src = os.getenv("EMBYTG_ACTOR") or ""
    if not src:
        # `python3 -m unittest` 这类 argv[0] 不带 .py，退到第一个 .py 参数，
        # 再不行就用解释器名 —— 宁可粗也不能空。
        cand = [os.path.basename(x) for x in sys.argv if x]
        src = next((c for c in cand if c.endswith(".py")), "") or cand[0] if cand else "python"
    return {"src": (src or "python")[:60], "pid": os.getpid(),
            "host": socket.gethostname()[:40]}


def _push(bucket, entry):
    """只留最近 HIST_MAX 条（默认 5），防止台账随事件无限膨胀。"""
    bucket.append(entry)
    if len(bucket) > HIST_MAX:
        del bucket[:-HIST_MAX]


def _blank(slot):
    base = dict(DEFAULT.get(str(slot), {}))
    base.update({"state": "active", "state_reason": "", "state_until": 0,
                 "auth_dup": {"count": 0, "last_ts": 0}, "last_ok_at": 0,
                 "updated": 0})
    return base


def _empty():
    return {"version": 1,
            "accounts": {k: _blank(k) for k in DEFAULT}}


class LedgerCorrupt(RuntimeError):
    """账本文件存在但读不出来。**绝不当成空账继续写** —— 那会把隔离状态清零。"""


def _parse_raw():
    """读原始账本。返回 (dict|None, err)：文件不存在 → (None, None)。"""
    if not os.path.exists(PATH):
        return None, None
    try:
        with open(PATH, encoding="utf-8") as fh:
            return json.load(fh), None
    except (OSError, ValueError) as e:            # noqa: BLE001
        return None, e


def load():
    """读账本（只读用途）。

    文件不存在 → 空账（首次运行）。
    文件存在但**读不出来** → 也不当成空账用：打一行 stderr，返回空账只为让读侧
    不炸；写路径 `_with_lock()` 会拒绝继续，见那里的注释。
    """
    d, err = _parse_raw()
    if err is not None:
        sys.stderr.write("accounts: 账本读不出来（%s）—— 本次按「无隔离信息」处理，"
                         "写入会被拒绝，先人工修 %s\n" % (err, PATH))
        return _empty()
    if d is None:
        return _empty()
    if not isinstance(d, dict) or "accounts" not in d:
        sys.stderr.write("accounts: 账本结构不对（缺 accounts）—— 写入会被拒绝\n")
        return _empty()
    for k in DEFAULT:
        d["accounts"].setdefault(k, _blank(k))
    return d


def _save(d):
    os.makedirs(os.path.dirname(PATH), exist_ok=True)
    tmp = PATH + ".tmp"
    with open(tmp, "w", encoding="utf-8") as fh:
        json.dump(d, fh, ensure_ascii=False, indent=1)
    os.chmod(tmp, 0o600)
    os.replace(tmp, PATH)


def _with_lock(fn):
    """读-改-写，全程持锁。

    2026-12-14（E624）：账本**存在但读不出来**时拒绝写入，而不是拿空账覆盖。
    实测 `load()` 读失败会安静返回空账，紧接着任一次 `record_event(ok)` 就把
    整本写回「全部 active」—— 07:45 判的 needs_relogin 就是这么在 07:52 消失的
    （B-2026-12-14-02）。隔离是安全语义，读不到就当没隔离等于自己把闸门拆了。
    """
    os.makedirs(os.path.dirname(PATH), exist_ok=True)
    with open(PATH + ".lock", "a+") as lk:
        fcntl.flock(lk.fileno(), fcntl.LOCK_EX)
        d, err = _parse_raw()
        if err is not None:
            raise LedgerCorrupt("账号台账读不出来（%s）：拒绝用空账覆盖 %s" % (err, PATH))
        if d is None:
            d = _empty()
        elif not isinstance(d, dict) or "accounts" not in d:
            raise LedgerCorrupt("账号台账结构不对（缺 accounts）：拒绝覆盖 %s" % PATH)
        else:
            for k in DEFAULT:
                d["accounts"].setdefault(k, _blank(k))
        out = fn(d)
        _save(d)
        return out


def state_of(acc, now=None):
    """当前**有效**状态（parked 到期自动回 active）。"""
    now = time.time() if now is None else now
    st = acc.get("state") or "active"
    if st == "parked" and float(acc.get("state_until") or 0) <= now:
        return "active"
    return st


def blocked_slots(now=None):
    """被挡的槽号集合（needs_relogin / parked 未到期 / disabled）。

    E624：账本读不出来时**抛错**而不是返回空集。空集 = 「没有任何号被隔离」，
    调度会把一个已被判 AuthKeyDuplicated 的号重新派活 → 号直接废掉（红线）。
    读侧调用方必须明确选择失败方向，不许静默当成「没隔离」。
    """
    now = time.time() if now is None else now
    d, err = _parse_raw()
    if err is not None:
        raise LedgerCorrupt("账号台账读不出来（%s）：无法判断哪些号被隔离" % (err,))
    if d is None:
        return set()                    # 首次运行，无账本 = 无隔离
    if not isinstance(d, dict) or "accounts" not in d:
        raise LedgerCorrupt("账号台账结构不对（缺 accounts）：无法判断哪些号被隔离")
    out = set()
    for slot, acc in d["accounts"].items():
        if state_of(acc, now) in ("needs_relogin", "parked", "disabled"):
            out.add(int(slot))
    return out


def record_event(slot, kind, detail=""):
    """记一次账号事件。返回 (旧状态, 新状态)。"""
    slot = str(slot)

    def _apply(d):
        acc = d["accounts"].setdefault(slot, _blank(slot))
        old = state_of(acc)
        now = int(time.time())
        if kind == "ok":
            acc["last_ok_at"] = now
            # 成功不解除 needs_relogin —— 授权作废必须人重登
        elif kind == "auth_dup":
            a = acc.setdefault("auth_dup", {"count": 0, "last_ts": 0})
            a["count"] = int(a.get("count") or 0) + 1
            a["last_ts"] = now
            _push(a.setdefault("history", []),
                  dict(ts=now, detail=detail, count=a["count"], **_who()))
            if a["count"] >= AUTH_DUP_LIMIT:
                acc["state"] = "needs_relogin"
                acc["state_reason"] = "AuthKeyDuplicated x%d" % a["count"]
                acc["state_until"] = 0
        elif kind == "relogin_ok":
            acc["state"] = "active"
            acc["state_reason"] = ""
            acc["state_until"] = 0
            acc["auth_dup"] = {"count": 0, "last_ts": 0}
            acc["last_ok_at"] = now
        elif kind == "fail":
            pass
        else:
            raise ValueError("未知事件: %s" % kind)
        acc["updated"] = now
        new = state_of(acc, now)
        if old != new:
            _push(acc.setdefault("state_history", []),
                  dict(ts=now, frm=old, to=new, reason=acc.get("state_reason") or kind,
                       detail=detail, kind=kind, **_who()))
        return old, new

    return _with_lock(_apply)


def set_state(slot, state, until=None, reason="", detail=""):
    """人工/脚本改状态 —— **每一次都留痕**，含 from→to、原因、调用方。"""
    slot = str(slot)

    def _apply(d):
        acc = d["accounts"].setdefault(slot, _blank(slot))
        old = state_of(acc)
        now = int(time.time())
        acc["state"] = state
        acc["state_reason"] = reason
        acc["state_until"] = int(until or 0)
        acc["updated"] = now
        _push(acc.setdefault("state_history", []),
              dict(ts=now, frm=old, to=state, reason=reason or "set",
                   detail=detail, kind="set", **_who()))
        return state_of(acc, now)

    return _with_lock(_apply)


def _parse_until(s):
    if not s:
        return 0
    for fmt in ("%Y-%m-%dT%H:%M", "%Y-%m-%d %H:%M", "%Y-%m-%d"):
        try:
            return int(datetime.datetime.strptime(s, fmt).timestamp())
        except ValueError:
            continue
    raise SystemExit("--until 格式要 2026-12-15T08:00 或 2026-12-15 08:00")


def main():
    ap = argparse.ArgumentParser()
    sub = ap.add_subparsers(dest="cmd", required=True)
    sub.add_parser("show")
    sub.add_parser("blocked")
    ev = sub.add_parser("event")
    ev.add_argument("--slot", required=True)
    ev.add_argument("--kind", required=True,
                    choices=("ok", "fail", "auth_dup", "relogin_ok"))
    ev.add_argument("--detail", default="")
    st = sub.add_parser("set")
    st.add_argument("--slot", required=True)
    st.add_argument("--state", required=True,
                    choices=("active", "needs_relogin", "parked", "disabled"))
    st.add_argument("--until", default="")
    st.add_argument("--reason", default="")
    st.add_argument("--detail", default="")
    hi = sub.add_parser("history")
    hi.add_argument("--slot", default="")
    hi.add_argument("--n", type=int, default=5)
    a = ap.parse_args()

    if a.cmd == "show":
        now = time.time()
        for slot, acc in sorted(load()["accounts"].items(), key=lambda x: int(x[0])):
            s = state_of(acc, now)
            extra = ""
            if s == "parked" and acc.get("state_until"):
                extra = "（剩 %.0f 分钟）" % ((float(acc["state_until"]) - now) / 60)
            print("slot%-3s %-11s %-12s auth_dup=%s last_ok=%s %s"
                  % (slot, str(acc.get("user_id") or "-")[:11], s,
                     (acc.get("auth_dup") or {}).get("count", 0),
                     time.strftime("%m-%d %H:%M", time.localtime(acc.get("last_ok_at") or 0))
                     if acc.get("last_ok_at") else "-", extra))
        return 0

    if a.cmd == "blocked":
        try:
            print(" ".join(str(x) for x in sorted(blocked_slots())))
        except LedgerCorrupt as e:
            sys.stderr.write("%s\n" % e)
            return 3
        return 0

    if a.cmd == "event":
        try:
            old, new = record_event(a.slot, a.kind, a.detail)
        except LedgerCorrupt as e:
            sys.stderr.write("%s\n" % e)
            return 3
        print("slot%s %s → %s" % (a.slot, old, new))
        if a.kind == "auth_dup" and new == "needs_relogin":
            try:
                sys.path.insert(0, HERE)
                import alert as A
                A.alert("P1", "account_needs_relogin",
                        "slot%s 连续 AuthKeyDuplicated，已隔离（需人重新登录）" % a.slot,
                        {"slot": a.slot, "src": "accounts",
                         # B-2026-12-14-02 ②：告警必须带 run/host，才能回到
                         # work/<run_id>/upload.log 里对出原文（07:45 那次全仓零命中）
                         "detail": (a.detail or "")[:180]})
            except Exception:                               # noqa: BLE001
                pass
        return 0

    if a.cmd == "set":
        try:
            s = set_state(a.slot, a.state, _parse_until(a.until), a.reason, a.detail)
        except LedgerCorrupt as e:
            sys.stderr.write("%s\n" % e)
            return 3
        print("slot%s → %s" % (a.slot, s))
        return 0

    if a.cmd == "history":
        # 追责视图：每一条都带 「时间 / from→to / 原因 / 谁（src pid@host）」
        want = ([a.slot] if a.slot else
                sorted(load()["accounts"], key=lambda k: int(k)))
        for slot in want:
            acc = load()["accounts"].get(slot) or {}
            print("== slot%s %s (%s)" % (slot, acc.get("state") or "-",
                                         acc.get("username") or acc.get("user_id") or "-"))
            rows = (acc.get("state_history") or [])[-a.n:]
            if not rows:
                print("   （无状态变更记录）")
            for r in rows:
                print("   %s  %s → %s  %s%s  by %s pid=%s@%s"
                      % (time.strftime("%m-%d %H:%M", time.localtime(r.get("ts") or 0)),
                         r.get("frm") or "?", r.get("to") or "?",
                         r.get("reason") or "", ("  "+str(r.get("detail"))[:80]) if r.get("detail") else "",
                         r.get("src") or "?", r.get("pid") or "-", r.get("host") or "-"))
            dup = ((acc.get("auth_dup") or {}).get("history") or [])[-a.n:]
            if dup:
                print("   auth_dup:")
                for r in dup:
                    print("     %s  #%s  %s  by %s pid=%s@%s"
                          % (time.strftime("%m-%d %H:%M", time.localtime(r.get("ts") or 0)),
                             r.get("count"), (r.get("detail") or "")[:80],
                             r.get("src") or "?", r.get("pid") or "-", r.get("host") or "-"))
        return 0
    raise SystemExit(2)


if __name__ == "__main__":
    sys.exit(main())
