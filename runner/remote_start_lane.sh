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
    # E503（2026-12-12）：**农场自愈**。新 lane 目录只放 start_lane.sh + runner.env 时，
    # gha_download.py 等 35 个软链是缺的 → run_one.sh 每次死在
    #   can't open file '/opt/embytg-runner-N/gha_download.py'
    # （rc=2、14–30 秒、0 字节、0 DONE，还连发 P1 claim_no_done）。
    # 与其让「加一个号」依赖人手 ln -s，不如每轮上车前补齐（幂等，new=0 时几乎零成本）。
    bash /opt/embytg-runner/provision_lane.sh "$slot" >> "$LOG" 2>&1 || true
    if [ ! -e "$base/gha_download.py" ]; then
      echo "$(date -u +%FT%TZ) [slot$slot] PROVISION_MISSING gha_download.py 不可解析，本轮不领片" >> $LOG
      sleep 300; continue
    fi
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

# E503：槽位表不再写死（旧版 `for s in 3 4 5` → 加 slot6 时这行没改，新号永远不上车）。
# 真源是 runner.env 的 TG_NODE_SLOTS（节点注册表 nodes.json 同步维护），没写才回落历史值。
SLOTS=${TG_NODE_SLOTS:-3 4 5}
for s in $SLOTS; do run_slot $s & done
wait
