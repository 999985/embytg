#!/bin/bash
# 容器无 systemd：自守 lane（多槽版，2026-12-10）。
# 用户口径：「本机放两个上传就行，上传压力给到 qwen」→ 本机留 slot1/2，
# slot3/5 迁到本机（session 从控制面 runner.env 备份搬来，**不是复制**：
# 控制面已停用并摘除，物理上不存在双 IP）。
# 起点先过「双 IP 闸」lane_guard：本机 env 有该槽 session + 控制面租约不归别的主机。
cd /opt/embytg-runner-4 || exit 1
set -a; . /opt/embytg-runner-4/runner.env; set +a
export EMBYTG_RUNNER_BASE=/opt/embytg-runner-4
export ENV=/opt/embytg-runner-4/runner.env
LOG=/opt/embytg-runner-4/logs/runner.log

run_slot() {
  local slot=$1
  local base="/opt/embytg-runner-$slot"
  [ -d "$base" ] || base=/opt/embytg-runner-4
  while true; do
    if [ -f /opt/embytg-runner-4/.lane_offline ]; then sleep 60; continue; fi
    if ! /opt/embytg-venv/bin/python /opt/embytg-runner/lane_guard.py --slot $slot >/dev/null 2>&1; then
      echo "$(date -u +%FT%TZ) [slot$slot] GUARD_BLOCK 双 IP 闸拒绝启动" >> $LOG
      sleep 300; continue
    fi
    # E468（2026-12-10）：**执行本轮快照，不执行活文件。** bash 边读边执行，控制面
    # 就地部署 run_one.sh 会让这里正在跑的轮次从旧偏移读新字节 → 执行半行命令、
    # 返回码随内容而定（18:25 slot2/slot1 先后 rc=2，slot1 已传完 4.4GB 停在 finish
    # 前成孤儿）。rename 不换 inode 的写法则读到的永远是完整旧内容 —— 快照 = 只读副本。
    SNAP="$base/work/.run_one.snap.slot$slot.$$.sh"
    if cp -f /opt/embytg-runner/run_one.sh "$SNAP" 2>>"$LOG" && bash -n "$SNAP" 2>>"$LOG"; then
      EMBYTG_RUNNER_BASE="$base" ENV="$base/runner.env" RUNNER_SLOT=$slot bash "$SNAP" >> $LOG 2>&1
    else
      echo "$(date -u +%FT%TZ) [slot$slot] SCRIPT_INVALID 快照/语法不过，本轮不跑" >> $LOG
    fi
    rm -f -- "$SNAP"
    sleep 20
  done
}

for s in 3 4 5; do run_slot $s & done
wait
