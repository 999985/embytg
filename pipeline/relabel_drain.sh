#!/bin/bash
# relabel_drain.sh —— 连续清空「文件名画质高报」存量（标 2160p 实为 1080p/SD）。
#
# 为什么要有：embytg-relabel.service 每晚只修 200 条，存量 2132 条按这个速度要 11 晚，
# 属于 CRON_COMMON 明令禁止的「慢车道」。本脚本一次连续跑到清零。
#
# 为什么先等 per-title 迁移退出：per-title 改**目录名**，本脚本改**文件名**，
# 两者同时动同一部片会出现「目录已搬走 / 文件还在旧目录」的窗口，
# per-title 每块结束的电影侧 C1 闸门会把它判成不平衡并停批（P1 假警报）。
# 所以顺序执行：per-title 收工 → 再清relabel。
#
# 用法：systemctl start embytg-relabel-drain.service
set -u
cd /opt/embytg/pipeline || exit 1
OWNER="relabel-drain"
LOG=logs/relabel_drain.log
LIMIT="${RELABEL_DRAIN_LIMIT:-50}"
YIELD_IDLE="${RELABEL_DRAIN_YIELD_IDLE:-2}"   # A22：批次边界无条件让锁的秒数
YIELD_BUSY="${RELABEL_DRAIN_YIELD_BUSY:-90}"  # A22：有人在 wait 排队时让锁的秒数
say() { echo "$(date '+%F %T') $*" | tee -a "$LOG"; }

# 1) 作业锁：TTL 3600，每轮续约（同 owner 重复 acquire 只刷新 since）。
#    **等 per-title 的时候不持锁**（A10，2026-12-09）：等待上限 6h，持锁会让这期间
#    所有 agent 的写操作全被堵死，而且 TTL 一过别人取锁、我们醒来续约失败就半途而废。
# 0) 快查：没有待修就不抢锁、不写日志（timer 每 10 分钟触发一次，空转必须零成本）。
#    2026-12-09 12:36 这个 drain 在被外部信号整组杀掉后永久停摆（856 条没清完、无 timer
#    无人重启）；embytg-relabel-drain.timer 现在负责第 10 分钟把它拉起来，本快查防止
#    「已清零」后每分钟级空转占锁。
_pre=$(/usr/bin/python3 relabel_quality.py --limit 1 --dry-run 2>&1 | sed -n 's/.*高报待修 \([0-9]*\) 条.*/\1/p')
[ "${_pre:-x}" = "0" ] && exit 0

trap '/usr/bin/python3 /opt/embytg/pipeline/ops_lock.py release --owner "$OWNER" >/dev/null 2>&1' EXIT INT TERM HUP

# 2) 等 per-title 迁移退出（最多 6 小时）
waited=0
while systemctl is-active -q embytg-pertitle; do
  sleep 60; waited=$((waited + 60))
  if [ "$waited" -ge 21600 ]; then say "放弃：等 per-title 超 6h 仍在跑"; exit 2; fi
done
say "per-title 已退出（等待 ${waited}s），开始连续清零"

if ! /usr/bin/python3 ops_lock.py acquire --owner "$OWNER" --ttl 3600 --hold proc \
      --why "连续清空画质高报存量(relabel)" >/dev/null; then
  # E455（2026-12-10）：锁被别人持有 = **按设计让路**，不是崩溃。
  # 实测 12-09 11:23–12:52 五轮 rc=3 全被 systemd 记 failed → timer_audit
  # 08:05 报「relabel-drain×6 整单失败」，真正的坏件被噪声盖住（同 E210）。
  # 退出码只表达「脚本自己坏没坏」：让路 → 0（timer 10 分钟后再来）。
  say "YIELD_LOCK_BUSY 作业锁被别的任务持有（$(/usr/bin/python3 ops_lock.py status)）"
  exit 0
fi

# 3) 连续跑到清零；连续 3 轮零进展就停（同一坏条目反复失败不能无限转）
no_progress=0
while :; do
  /usr/bin/python3 ops_lock.py acquire --owner "$OWNER" --ttl 3600 --hold proc --why "连续清空画质高报存量" >/dev/null || {
      say "YIELD_LOCK_BUSY 续约失败，锁已被别人取得"; exit 0; }
  out=$(/usr/bin/python3 relabel_quality.py --limit "$LIMIT" --apply 2>&1 | tail -1)
  echo "$out" | tee -a "$LOG"
  left=$(echo "$out" | sed -n 's/.*待修总量 \([0-9]*\).*/\1/p')
  ok=$(echo "$out" | sed -n 's/.*成功 \([0-9]*\).*/\1/p')
  case "${left:-}" in ''|*[!0-9]*) say "放弃：解析不到待修总量（$out）"; exit 4;; esac
  [ "$left" -eq 0 ] && { say "=== 清零完成 ==="; exit 0; }
  if [ "${ok:-0}" -eq 0 ]; then
    no_progress=$((no_progress + 1))
    if [ "$no_progress" -ge 3 ]; then
      say "=== 停止：连续 3 轮零进展，待修仍 $left（头部条目可能永久失败，需人工看）==="
      /usr/bin/python3 - <<PY
import sys; sys.path.insert(0, "/opt/embytg/pipeline")
import alert
alert.alert("P2", "relabel_drain_stall", "画质高报清零卡住：连续 3 轮 0 进展，待修 $left")
PY
      exit 5
    fi
  else
    no_progress=0
  fi
  sleep 2

  # A22（2026-12-09）：批次边界**显式让出作业锁**。
  # 实测 08:35–14:05 autofix_watch 12/12 轮 lock_busy：一个跑 4 小时的 drain 如果一直
  # 攥着锁，30 分钟一轮的白名单自愈/其它 agent 全被饿死。有人在 ops_lock wait 排队就
  # 让 90s（够走完一轮处置）；没人排队让 2s（保持节奏、给定时任务一个真实窗口）。
  # 让出期间锁被别人拿走时本脚本退场，embytg-relabel-drain.timer 10 分钟后再拉起
  # ——drain 是最低优先级，永远不该压住自愈。
  /usr/bin/python3 ops_lock.py release --owner "$OWNER" >/dev/null 2>&1
  w="$(/usr/bin/python3 ops_lock.py waiters --count 2>/dev/null || echo 0)"
  case "${w:-0}" in ''|*[!0-9]*) w=0;; esac
  if [ "$w" -gt 0 ]; then
    say "让锁 ${YIELD_BUSY}s 给排队者：$(/usr/bin/python3 ops_lock.py waiters 2>/dev/null)"
    sleep "$YIELD_BUSY"
  else
    sleep "$YIELD_IDLE"
  fi
done
