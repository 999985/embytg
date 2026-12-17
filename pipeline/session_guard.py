"""session 兜底：runner.env 里的 TG_SESSION_STRING 少了就补回来。

为什么需要（2026-12-03 两次事故）：
  控制面的 runner.env 被改写过两次，一次剩 1 条 session、一次剩 2 条。
  正在跑的进程不受影响（加载的是启动时的环境），但只要重启一次，
  少掉的那些号就直接消失。这是「必须有账可以对」的典型。

做法：
  * runner.env.sealed 是封存副本（第一次运行时自动生成，之后只读）
  * 每次比对：封存里有、live 里没有 → 补回并记录
  * 值不一致 → 只告警，不覆盖（可能是用户主动换了号）

用法：python3 session_guard.py [--seal] [--apply]
"""
import argparse
import os
import re
import shutil
import sys
import time

ENV = "/opt/embytg-runner/runner.env"
SEALED = "/opt/embytg-runner/runner.env.sealed"
LOG = "/opt/embytg/pipeline/logs/session_guard.log"
PROD_LOG = LOG                      # 生产默认路径（E675/E692 测试进程守卫比较用）
LOG_ENV = "TG_SESSION_GUARD_LOG"    # 用例/排查把日志指到临时文件
SKIP_HEARTBEAT_SEC = float(os.environ.get("SESSION_GUARD_SKIP_HEARTBEAT_SEC", "21600"))


def keys(path):
    d = {}
    if not os.path.exists(path):
        return d
    for line in open(path, encoding="utf-8", errors="ignore"):
        m = re.match(r"^(TG_SESSION_STRING(?:_\d+)?)=(.*)$", line.rstrip("\n"))
        if m:
            d[m.group(1)] = m.group(2)
    return d


def slot_of(key):
    """TG_SESSION_STRING → 1，TG_SESSION_STRING_N → N。"""
    return 1 if key == "TG_SESSION_STRING" else int(key.rsplit("_", 1)[1])


def allowed_slots(sealed_keys, remote):
    """本机允许持有的槽 = 封存副本里出现的槽 − 远程节点持有的槽。

    不能反过来把 TG_NODE_SLOTS 当白名单：ensure_lanes / replace / acc_perm /
    daily_ops 都按「远程名单」读它，docs/NODES.md 也是这么写的。
    """
    return {slot_of(k) for k in sealed_keys} - set(remote)


def log(msg):
    p = os.environ.get(LOG_ENV) or LOG
    try:
        import quality_gate as _QG
        if _QG.refuse_prod_log("session_guard", LOG_ENV, PROD_LOG, p):
            return
    except Exception:                                  # noqa: BLE001
        pass                                           # 守卫故障不改记账行为
    os.makedirs(os.path.dirname(p), exist_ok=True)
    with open(p, "a", encoding="utf-8") as f:
        f.write("%s %s\n" % (time.strftime("%F %T"), msg))


def last_skip_remote(path):
    """返回日志里最近一条 skip_remote 的 (签名, epoch秒)；没有则 None。

    E687：skip_remote 是稳态（远程号一直在封存里），15 分钟打一行没有信息量。
    直接从日志尾部回读，不另设状态文件（日志被截断/轮转 = 重新打一次，安全方向）。
    """
    try:
        with open(path, encoding="utf-8", errors="ignore") as fh:
            lines = fh.readlines()[-400:]
    except OSError:
        return None
    for line in reversed(lines):
        m = re.match(r"^(\d{4}-\d\d-\d\d \d\d:\d\d:\d\d) skip_remote (\S+)", line)
        if m:
            try:
                ts = time.mktime(time.strptime(m.group(1), "%Y-%m-%d %H:%M:%S"))
            except ValueError:
                return None
            return m.group(2), ts
    return None


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--seal", action="store_true", help="用当前 runner.env 生成封存副本")
    ap.add_argument("--apply", action="store_true")
    a = ap.parse_args()

    if a.seal:
        shutil.copy2(ENV, SEALED)
        os.chmod(SEALED, 0o600)
        print("  已封存 %d 条 session → %s" % (len(keys(SEALED)), SEALED))
        return 0

    live = keys(ENV)
    sealed = keys(SEALED)
    if not sealed:
        print("  没有封存副本，先跑 --seal")
        return 2

    # 2026-12-04 事故：本机 runner.env 里的 3-6 号是远程节点（AWS）的凭据，
    # 20:20 我把它们摘掉做隔离，20:23 / 20:38 这个守卫又照封存副本补了回来，
    # 隔离被自己抵消。任何扫全部 session 的脚本都会用远程号登录 →
    # AuthKeyDuplicated 废号。
    #
    # 语义以 docs/NODES.md 为准：TG_NODE_SLOTS 是**远程节点持有的槽**。
    # 21:01 曾把它反向解释成「本机白名单」并把值改成 "1 2"，结果 ensure_lanes
    # 反而认为 1/2 该跳过、replace 认为本机无号可用 —— 一个变量四种读法，
    # 只有一个对的。这里统一回「远程名单」，本机允许 = 封存里的号 − 远程名单。
    remote = set()
    try:
        for line in open(ENV, encoding="utf-8"):
            if line.startswith("TG_NODE_SLOTS="):
                remote = {int(x) for x in line.split("=", 1)[1].replace('"', "")
                          .replace(",", " ").split() if x.isdigit()}
                break
    except Exception:                                          # noqa: BLE001
        remote = set()

    # 2026-12-09（E433）：**归属的真源是注册表，不是 runner.env 里的投影。**
    # 02:07 有人把「本机跑 1/2/3/5」按字面写成 TG_NODE_SLOTS="3 4 5 6"，
    # 02:16 ensure_lanes 据此把 lane 3/5 停掉、02:20 这里把 3/5 的 session
    # 从 runner.env 里摘掉（本轮 strip_remote），到 03:40 才发现，少跑 1.5h。
    # 摘 session 是不可逆动作，不能建立在一个「可能写反的派生值」上：
    # 先按 nodes.json 校正 env（有人加节点只改注册表，此处自动生效），
    # 再用注册表的结果判哪些号属于远程。
    authoritative = False
    try:
        import node_registry as NR
        want = NR.remote_slots()
        if want:
            authoritative = True
            old_env, want2, changed = NR.sync_env_slots(ENV, apply=a.apply)
            if changed:
                line = "sync_node_slots env=%s registry=%s%s" % (
                    sorted(old_env), sorted(want2),
                    "" if a.apply else " (dry)")
                print("  %s TG_NODE_SLOTS %s → %s（以注册表为准）"
                      % ("已校正" if a.apply else "[dry] 将校正",
                         sorted(old_env) or "?", sorted(want2)))
                log(line)
            remote = want
    except Exception as e:                                     # noqa: BLE001
        log("registry_slots_failed %s" % str(e)[:80])

    def slot_of(key):
        return 1 if key == "TG_SESSION_STRING" else int(key.rsplit("_", 1)[1])

    allowed = allowed_slots(sealed, remote)
    denied = [k for k in sealed if slot_of(k) in remote]
    if denied:
        sig = ",".join(sorted(denied))
        prev = last_skip_remote(LOG)
        now = time.time()
        if prev and prev[0] == sig and (now - prev[1]) < SKIP_HEARTBEAT_SEC:
            pass
        else:
            print("  跳过远程号（属于别的机器）：%s" % ", ".join(sorted(denied)))
            tail = ""
            if prev and prev[0] == sig:
                tail = " (已连续跳过 %.0fh，每 %.0fh 心跳一次)" % (
                    (now - prev[1]) / 3600.0, SKIP_HEARTBEAT_SEC / 3600.0)
            log("skip_remote %s%s" % (sig, tail))

    # 结构闸：本机 env 里出现远程号的 session 时直接摘掉，而不是只告警。
    # 20:23 add_session.py 就把 3-6 号写了回来，靠人记得复查不可靠。
    leaked = [k for k in live if slot_of(k) in remote]
    # 2026-12-06（E387）：**TG_NODE_SLOTS 写反会把本机摘成空号机。**
    # 现场：20:48 重登 slot5 时把 TG_NODE_SLOTS 写成 "1 2 5"（本意「本机跑
    # 1/2/5」，而该变量的语义是「远程节点持有的槽」）。守卫照单全收，20:52
    # 一次摘掉 1/2/5 三条 session —— 正在跑的进程不受影响，但 21:01 slot5
    # 跑完一重启就 rc=2「no session」。下次重启第一个 1/2 号就再也起不来。
    # 不变量：**任何时候都不许把本机摘到零 session**。全部命中的唯一合理解释
    # 是配置语义写反（真迁移应当换机器/换 env，不会让本机空着留一台死机），
    # 所以拒绝摘除并留一条可查的日志，等人确认。
    if leaked and len(leaked) == len(live):
        print("  !! 拒绝摘除：TG_NODE_SLOTS=%s 覆盖了本机全部 %d 条 session，疑似语义写反"
              "（该变量=远程节点持有的槽）；本机将无可用的号，未改动 runner.env"
              % (sorted(remote), len(live)))
        log("refuse_strip_all remote=%s" % ",".join(str(x) for x in sorted(remote)))
        return 3
    if leaked and not authoritative:
        # 注册表读不到时 remote 只能来自 env 本身 —— 那等于「用可能写反的值证明自己」。
        # 摘 session 不可逆，宁可不动：留一条可查的日志，等注册表恢复。
        print("  !! 跳过摘除：槽位归属注册表不可用（config/nodes.json 缺失/损坏），"
              "不拿 env 自己证明自己")
        log("refuse_strip_no_registry %s" % ",".join(sorted(leaked)))
    elif leaked:
        lines = [l for l in open(ENV, encoding="utf-8").read().splitlines()
                 if not re.match(r"^(%s)=" % "|".join(re.escape(k) for k in leaked), l)]
        shutil.copy2(ENV, ENV + ".bak.strip_%s" % time.strftime("%Y%m%d_%H%M%S"))
        tmp = ENV + ".tmp"
        with open(tmp, "w", encoding="utf-8") as fh:
            fh.write("\n".join(lines) + "\n")
        os.chmod(tmp, 0o600)
        os.replace(tmp, ENV)
        live = keys(ENV)
        print("  已摘除远程号 session：%s" % ", ".join(sorted(leaked)))
        log("strip_remote %s" % ",".join(sorted(leaked)))

    missing = [k for k in sealed
               if k not in live and slot_of(k) in allowed]
    changed = [k for k in sealed if k in live and live[k] != sealed[k]]
    print("  live %d 条 / 封存 %d 条 / 缺失 %d / 值变了 %d"
          % (len(live), len(sealed), len(missing), len(changed)))
    if changed:
        for k in changed:
            print("   ~ %s 值与封存不同（不覆盖，仅告警）" % k)
        log("changed %s" % ",".join(changed))
    if not missing:
        return 0
    for k in missing:
        print("   ! 缺失 %s" % k)
    log("missing %s" % ",".join(missing))
    if not a.apply:
        print("  [dry] 未写回")
        return 0
    lines = open(ENV, encoding="utf-8").read().splitlines()
    idx = next((i for i, l in enumerate(lines) if l.startswith("TG_SESSION_STRING_2=")), 2)
    for k in missing:
        lines.insert(idx, "%s=%s" % (k, sealed[k]))
    tmp = ENV + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        f.write("\n".join(lines) + "\n")
    os.chmod(tmp, 0o600)
    os.replace(tmp, ENV)
    shutil.copy2(ENV, ENV + ".bak.guard_%s" % time.strftime("%H%M%S"))
    print("  已补回 %d 条" % len(missing))
    log("restored %s" % ",".join(missing))
    return 0


if __name__ == "__main__":
    sys.exit(main())
