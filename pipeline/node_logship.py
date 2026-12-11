#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""node_logship.py —— 让**没有 cron/systemd 的上片节点**也能把 lane 日志报回控制面。

为什么（2026-12-10 23:30 告警 run 的根因）
------------------------------------------
node2-qwen 是容器：没有 systemd（`systemctl list-units` 空）、没有 crontab。
它的日志上报只能被别人触发。上一次有人手动跑过 08:51，之后就没有了 ——
控制面 `/opt/embytg/logs/clients/node2/2026-12-10/` 停在 16:51，
而节点本身还在跑（心跳正常）。结果：探针只能看「现状」，看不到「为什么」。

更深一层：即使有人触发，`client_logship.py` 只认一个 EMBYTG_BASE
（默认 /opt/embytg-runner），而 node2 的 lane 日志在
/opt/embytg-runner-{3,4,5}/logs|work —— 默认 BASE 下只有控制目录那 45 个
work 日志，三条 lane 的 runner.log / upload.log 一个都传不上去。
这与 AWS 当年的 E330 同形：解法就是 remote/aws/logship_stage.sh 那份
「单 BASE 软链视图」，本脚本把它内联在节点上执行。

做法（控制面驱动，节点不需要任何调度器）
----------------------------------------
对 nodes.json 里每个 `local=false` 且带 ssh 的节点，一条 ssh 做两件事：
  1) stage：把 <base>-[0-9]* 的 logs/runner.log 与最近若干 work run 的
     upload.log / download.log / next.err 软链进 <runner_root>/_logship_stage
     （保持 `logs_runner-slotN.log` / `work_<run>_upload.log` 命名 → 不撞车）
  2) ship ：调节点上已有的 client_logship.py 把变化推回控制面
     （tar dereference=True，软链按真内容打包；增量 state 存在 stage 之外）

退役节点在 nodes.json 的 retired 里，node_registry 不会返回，天然不再探活。
加一台机器 = 注册表加一条（可选 logship_dest/port/key 覆盖默认）。
"""
import base64
import hashlib
import json
import os
import subprocess
import sys
import time

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
import node_registry  # noqa: E402

LOG = os.path.join(HERE, "logs", "node_logship.log")
DEFAULT_DEST = os.environ.get("LOG_SHIP_DEST", "root@132.145.125.171")
DEFAULT_PORT = os.environ.get("LOG_SHIP_PORT", "22323")
DEFAULT_KEY = os.environ.get("LOG_SHIP_KEY", "/root/.ssh/oracle_ed25519")
TIMEOUT = int(os.environ.get("NODE_LOGSHIP_TIMEOUT", "180"))

CLIENT = os.path.join(HERE, "client_logship.py")


def _client_bytes():
    with open(CLIENT, "rb") as fh:
        return fh.read()


def client_sha(src=None):
    return hashlib.sha256(src if src is not None else _client_bytes()).hexdigest()


# ── 客户端脚本自愈（E514，2026-12-12）────────────────────────────────────
# 事故：03:00 起 node2 的 /opt/embytg-runner/client_logship.py 消失，node_logship
# 每 30 分钟 ERR「can't open file … client_logship.py」，日志回传静默停了 3.5 小时，
# 没有任何告警（client_logscan 的「回传停了」判据要落后心跳 6h 才说话）。
# 根因：client_logship.py **不在任何部署清单里** —— 谁建节点就靠人手 scp 一份，
#   provision_lane.sh 只软链 farm 顶层文件、farm 里又没有它 → 丢了/换机就静默半死。
# 修法：把「装客户端」并进同一条 ssh，用 sha 判齐（原子写 .new + mv）：
#   缺失 → 装上；版本漂移 → 覆盖；已一致 → 一个字节都不写（幂等，可每 30 分钟跑）。
# 换新节点 = nodes.json 加一条，第一次 ship 就自动装好，不需要任何手工步骤。
_CLIENT_SYNC_SH = r"""
# ---- client_logship.py 自愈（E514）：缺失/漂移就原子写入，一致则零写入 ----
CSHA="%(sha)s"
CF="$ROOT/client_logship.py"
CHAVE=""
[ -f "$CF" ] && CHAVE=$(sha256sum "$CF" 2>/dev/null | awk '{print $1}')
if [ "$CHAVE" != "$CSHA" ]; then
  if printf '%%s' '%(b64)s' | base64 -d > "$CF.new.$$" 2>/dev/null \
     && mv -f "$CF.new.$$" "$CF"; then
    echo "CLIENT_SYNCED $CF sha=$CSHA$( [ -n "$CHAVE" ] && echo " (was $CHAVE)" )"
  else
    rm -f "$CF.new.$$" 2>/dev/null
    echo "CLIENT_SYNC_FAIL $CF"
    exit 9
  fi
fi
"""


def client_sync_sh(src=None):
    """返回节点侧「装客户端」的 sh 片段（纯函数，测试直接在本机 bash 里跑）。"""
    src = src if src is not None else _client_bytes()
    return _CLIENT_SYNC_SH % {
        "sha": hashlib.sha256(src).hexdigest(),
        "b64": base64.b64encode(src).decode("ascii"),
    }


# 节点侧执行的 sh 片段：单一 BASE 视图 + 增量上报。
# RECENT_RUNS=12 / MAX_AGE_MIN=720 与 remote/aws/logship_stage.sh 同口径。
REMOTE_SH = r"""
set -u
ROOT="%(root)s"
%(client_sync)s
STAGE="$ROOT/_logship_stage"
STATE="$ROOT/.logship_state.json"          # 必须在 stage 之外，否则每轮被删=全量重传
RECENT_RUNS=12
MAX_AGE_MIN=720
rm -rf "$STAGE" 2>/dev/null || true
mkdir -p "$STAGE/logs" "$STAGE/work" || exit 0
n_lane=0
for base in $ROOT-[0-9]*; do
  [ -d "$base" ] || continue
  [ -f "$base/logs/runner.log" ] || continue
  slot="${base##*-}"
  ln -sfn "$base/logs/runner.log" "$STAGE/logs/runner-slot$slot.log" 2>/dev/null || true
  [ -f "$base/logs/slow_slot.err" ] && ln -sfn "$base/logs/slow_slot.err" "$STAGE/logs/slow_slot-slot$slot.err" 2>/dev/null || true
  n_lane=$((n_lane+1))
  find "$base/work" -mindepth 1 -maxdepth 1 -type d -mmin "-$MAX_AGE_MIN" -printf '%%T@ %%p\n' 2>/dev/null \
    | sort -rn | awk -v n="$RECENT_RUNS" 'NR<=n {print $2}' \
    | while IFS= read -r w; do
        [ -d "$w" ] || continue
        d="$STAGE/work/$(basename "$w")"
        for f in upload.log download.log next.err; do
          [ -f "$w/$f" ] || continue
          mkdir -p "$d" 2>/dev/null || continue
          ln -sfn "$w/$f" "$d/$f" 2>/dev/null || true
        done
      done
done
PY=""
for c in /usr/bin/python3 "$ROOT"/venv/bin/python; do [ -x "$c" ] && PY="$c" && break; done
[ -n "$PY" ] || { echo "STAGE_OK lanes=$n_lane；但没有 python3"; exit 0; }
EMBYTG_BASE="$STAGE" LOG_SHIP_STATE="$STATE" \
  "$PY" "$ROOT/client_logship.py" --host %(host)s --dest %(dest)s --port %(port)s --key %(key)s 2>&1
""" % {
    "root": "/opt/embytg-runner",
    "host": "__HOST__", "dest": "__DEST__", "port": "__PORT__", "key": "__KEY__",
    "client_sync": client_sync_sh(),
}


def _log(msg):
    os.makedirs(os.path.dirname(LOG), exist_ok=True)
    with open(LOG, "a", encoding="utf-8") as fh:
        fh.write("%s %s\n" % (time.strftime("%F %T"), msg))


def ship_node(n, apply=True):
    """对单个远程节点跑 stage+ship。返回 (ok, 摘要)。"""
    if n.get("local"):
        return True, "local-skip"
    ssh = n.get("ssh")
    if not ssh:
        return False, "no-ssh"
    root = n.get("runner_root") or "/opt/embytg-runner"
    sh = (REMOTE_SH.replace("/opt/embytg-runner", root)
                 .replace("__HOST__", n["name"])
                 .replace("__DEST__", n.get("logship_dest") or DEFAULT_DEST)
                 .replace("__PORT__", str(n.get("logship_port") or DEFAULT_PORT))
                 .replace("__KEY__", n.get("logship_key") or DEFAULT_KEY))
    if not apply:
        return True, "dry（会跑：%s）" % n["name"]
    try:
        r = subprocess.run(ssh.split() + ["bash -s"], input=sh, text=True,
                           capture_output=True, timeout=TIMEOUT)
    except subprocess.TimeoutExpired:
        return False, "timeout %ss" % TIMEOUT
    except OSError as e:                                        # noqa: BLE001
        return False, "ssh 起不来：%s" % e
    out = ((r.stdout or "") + (r.stderr or "")).strip().splitlines()
    tail = " | ".join(out[-2:])[:200] if out else ""
    return r.returncode == 0, tail or ("rc=%s" % r.returncode)


def main():
    apply = "--dry" not in sys.argv
    rows = []
    for n in node_registry.nodes():
        if n.get("local"):
            continue
        ok, msg = ship_node(n, apply=apply)
        rows.append((n["name"], ok, msg))
    # 唯一落盘路径是 _log()（cron 的 stdout 也重定向到同一个文件）：
    # 旧写法 _log()+print() 会把每行写两遍，`sort|uniq -d` 里 15668 行全是重复，
    # 读日志先要自己去重。人在终端看的时候才打屏。
    lines = ["%s %s %s" % ("OK " if ok else "ERR", name, msg)
             for name, ok, msg in rows]
    if not rows:
        lines = ["注册表里没有远程节点，跳过"]
    for ln in lines:
        _log(ln)
    if sys.stdout.isatty():
        print("\n".join(lines))
    return 0 if all(ok for _n, ok, _m in rows) else 0   # 节点离线由探针报警，这里不失败


if __name__ == "__main__":
    sys.exit(main())
