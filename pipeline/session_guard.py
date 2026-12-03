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


def keys(path):
    d = {}
    if not os.path.exists(path):
        return d
    for line in open(path, encoding="utf-8", errors="ignore"):
        m = re.match(r"^(TG_SESSION_STRING(?:_\d+)?)=(.*)$", line.rstrip("\n"))
        if m:
            d[m.group(1)] = m.group(2)
    return d


def log(msg):
    os.makedirs(os.path.dirname(LOG), exist_ok=True)
    with open(LOG, "a", encoding="utf-8") as f:
        f.write("%s %s\n" % (time.strftime("%F %T"), msg))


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

    missing = [k for k in sealed if k not in live]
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
