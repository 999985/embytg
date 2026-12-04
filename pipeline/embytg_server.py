"""服务端 API（只有一个入口，客户端通过 SSH 调用，不开任何入站端口）。

架构（2026-12-03 用户定的口径）：**服务端/客户端彻底分离**
  服务端（甲骨文）：队列、台账、claim、租约、session、NFO、Emby、预算，全部在这
  客户端（AWS / PC / 以后任何机器）：只做「领活 → 下载 → 上传 → 回报」，不存 session

客户端只需要两样东西：到服务端的 SSH 私钥、这个 CLI 的调用方式。
所有状态都在服务端，客户端可以随时被删掉重装。

子命令（客户端会用到）：
  lease-acquire  --slot N --owner X [--ttl 1800]      拿/续账号租约
  lease-renew    --slot N --owner X
  lease-release  --slot N --owner X
  session        --slot N                             取该 slot 的 session string（只在持有租约时给）
  claim          --lane fill --slot N --run RUNKEY    领一集/一部（走 gha_next3）
  finish         --run RUNKEY --lane fill --slot N    收尾（走 gha_finish）
  hb             --run RUNKEY                         心跳
  budget         --lane fill                          预算闸门状态
  node-report    --owner X --free-gb 42               客户端自报可用出口额度

安全：session 只在「持有该 slot 租约」时下发；租约过期即拒绝。
"""
import argparse
import json
import os
import sqlite3
import sys
import time

HERE = "/opt/embytg/pipeline"
sys.path.insert(0, HERE)


def _lease():
    import slot_lease as L
    return L


def _slot_session(slot):
    key = "TG_SESSION_STRING" if slot == 1 else "TG_SESSION_STRING_%d" % slot
    for line in open("/opt/embytg-runner/runner.env", encoding="utf-8", errors="ignore"):
        if line.startswith(key + "="):
            return line.split("=", 1)[1].strip().strip('"').strip("'")
    return ""


def cmd_lease_acquire(a):
    """用户账号按**凭据指纹**加锁（不是按 slot 编号）——PC 的 slot5 是 bot 池，
    和这里 slot5 的用户号毫无关系，按编号会把 PC 误挡在外面。"""
    L = _lease()
    cred = a.cred or (L.cred_of(_slot_session(a.slot)) if _slot_session(a.slot) else "")
    ok, row = L.acquire(a.slot, a.owner, a.ttl, a.note, cred)
    print(json.dumps({"ok": ok, "slot": a.slot, "key": L.key_for(a.slot, cred),
                      "holder": row}, ensure_ascii=False))
    return 0 if ok else 1


def cmd_lease_renew(a):
    L = _lease()
    cred = a.cred or (L.cred_of(_slot_session(a.slot)) if _slot_session(a.slot) else "")
    ok = L.renew(a.slot, a.owner, a.ttl, cred)
    print(json.dumps({"ok": ok, "slot": a.slot, "key": L.key_for(a.slot, cred)}))
    return 0 if ok else 1


def cmd_lease_release(a):
    L = _lease()
    cred = a.cred or (L.cred_of(_slot_session(a.slot)) if _slot_session(a.slot) else "")
    ok = L.release(a.slot, a.owner, cred)
    print(json.dumps({"ok": ok, "slot": a.slot, "key": L.key_for(a.slot, cred)}))
    return 0 if ok else 1


def cmd_session(a):
    """只在持有租约时下发 session。这是「不抢 session」的最后一道保险。"""
    L = _lease()
    sess = _slot_session(a.slot)
    cred = L.cred_of(sess) if sess else ""
    rows = L.listing()
    # 2026-12-04 修：slot1 的租约行是 **slot:1**（reserved:teldrive，10 年），
    # 但这里只按 acct:<指纹> 查（因为会话存在 → cred 非空），永远查不到 →
    # 领活报 no_session（日志累计 12,423 次），slot1 只能空转。
    # 两个 key 都认：凭据 key 优先，退回到槽位 key。
    keys = {L.key_for(a.slot, cred), L.key_for(a.slot, "")}
    hold = [r for r in rows if r["key"] in keys]
    if not hold:
        print(json.dumps({"ok": False, "err": "no_lease", "key": L.key_for(a.slot, cred)}))
        return 1
    key = "TG_SESSION_STRING" if a.slot == 1 else "TG_SESSION_STRING_%d" % a.slot
    val = ""
    for line in open("/opt/embytg-runner/runner.env", encoding="utf-8", errors="ignore"):
        if line.startswith(key + "="):
            val = line.split("=", 1)[1].strip().strip('"').strip("'")
            break
    if not val:
        print(json.dumps({"ok": False, "err": "no_session_for_slot"}))
        return 1
    print(json.dumps({"ok": True, "slot": a.slot, "session": val,
                      "holder": hold[0]["owner"]}, ensure_ascii=False))
    return 0


def cmd_claim(a):
    import subprocess
    cmd = [sys.executable, os.path.join(HERE, "gha_next3.py"),
           "--lane", a.lane, "--slot", str(a.slot), "--claim", a.run]
    r = subprocess.run(cmd, capture_output=True, text=True)
    sys.stdout.write(r.stdout)
    sys.stderr.write(r.stderr)
    return r.returncode


def cmd_finish(a):
    import subprocess
    cmd = [sys.executable, os.path.join(HERE, "gha_finish.py"),
           "--run", a.run, "--lane", a.lane, "--slot", str(a.slot)]
    if a.err:
        cmd += ["--err", a.err]
    r = subprocess.run(cmd, capture_output=True, text=True)
    sys.stdout.write(r.stdout)
    sys.stderr.write(r.stderr)
    return r.returncode


def cmd_hb(a):
    import subprocess
    cmd = [sys.executable, os.path.join(HERE, "gha_state.py"), "--hb", a.run]
    r = subprocess.run(cmd, capture_output=True, text=True)
    sys.stdout.write(r.stdout)
    sys.stderr.write(r.stderr)
    return r.returncode


def cmd_budget(a):
    import subprocess
    r = subprocess.run([sys.executable, "/opt/embytg-runner/budget_gate.py", "--lane", a.lane],
                       capture_output=True, text=True)
    sys.stdout.write(r.stdout or r.stderr)
    return r.returncode


def cmd_node_report(a):
    """客户端自报出口额度 —— 服务端据此决定「号给谁用」。"""
    p = os.path.join(HERE, "config", "node_report.json")
    try:
        d = json.load(open(p, encoding="utf-8"))
    except Exception:                                              # noqa: BLE001
        d = {}
    d[a.owner] = {"free_gb": a.free_gb, "ts": int(time.time()), "note": a.note}
    json.dump(d, open(p, "w", encoding="utf-8"), ensure_ascii=False, indent=1)
    print(json.dumps({"ok": True, "nodes": d}, ensure_ascii=False))
    return 0


def main():
    ap = argparse.ArgumentParser()
    sub = ap.add_subparsers(dest="cmd", required=True)
    for name, fn in (("lease-acquire", cmd_lease_acquire),
                     ("lease-renew", cmd_lease_renew),
                     ("lease-release", cmd_lease_release)):
        p = sub.add_parser(name)
        p.add_argument("--slot", type=int, required=True)
        p.add_argument("--owner", required=True)
        p.add_argument("--ttl", type=int, default=1800)
        p.add_argument("--note", default="")
        p.add_argument("--cred", default="")
        p.set_defaults(fn=fn)
    p = sub.add_parser("session")
    p.add_argument("--slot", type=int, required=True)
    p.set_defaults(fn=cmd_session)
    p = sub.add_parser("claim")
    p.add_argument("--lane", required=True)
    p.add_argument("--slot", type=int, required=True)
    p.add_argument("--run", required=True)
    p.set_defaults(fn=cmd_claim)
    p = sub.add_parser("finish")
    p.add_argument("--run", required=True)
    p.add_argument("--lane", required=True)
    p.add_argument("--slot", type=int, required=True)
    p.add_argument("--err", default="")
    p.set_defaults(fn=cmd_finish)
    p = sub.add_parser("hb")
    p.add_argument("--run", required=True)
    p.set_defaults(fn=cmd_hb)
    p = sub.add_parser("budget")
    p.add_argument("--lane", default="fill")
    p.set_defaults(fn=cmd_budget)
    p = sub.add_parser("node-report")
    p.add_argument("--owner", required=True)
    p.add_argument("--free-gb", type=float, default=0)
    p.add_argument("--note", default="")
    p.set_defaults(fn=cmd_node_report)
    a = ap.parse_args()
    return a.fn(a)


if __name__ == "__main__":
    sys.exit(main())
