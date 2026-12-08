#!/bin/bash
# pertitle_parallel.sh —— 按题材分片的 per-title 并行迁移（4 worker，单题材不并发）
#
# 设计（2026-12-09 实测通过后接管生产）：
#   · 题材从 Movies/ 下实际有剩余扁平电影的目录取，按剩余量降序取前 WORKERS 个；
#   · 每个 worker 循环 `pertitle_migrate.py --apply --limit BATCH --genre X`，
#     直到该题材没有扁平电影；单部事务/回滚逻辑完全复用串行脚本，没有第二份；
#   · 同题材用 /run/embytg-pertitle-<题材>.lock 保证不并发；不同题材互不影响；
#   · 每个 worker 自己写 logs/pertitle_<题材>.log，一个 worker 退出不拖累其它；
#   · 每轮结束跑一次 naming_audit 的题材级计数（失败只记日志，不阻塞）；
#   · 全部结束后统一跑一次 C1 闸门（pertitle_c1_gate.py）：电影侧三方集合必须
#     完全相等，否则 P1 告警 + 写 docs/TASKS.md，并按 AUTO_ROLLBACK 回退串行服务。
#
# 用法：
#   BATCH=10 WORKERS=4 ./pertitle_parallel.sh          # 生产
#   BATCH=5 ROUNDS=1 AUTO_ROLLBACK=0 ./pertitle_parallel.sh   # 20 部实测
set -u
cd /opt/embytg/pipeline || exit 1

LOCK=/run/embytg-pertitle-parallel.lock
exec 9>"$LOCK"
flock -n 9 || { echo "已有并行实例在跑（$LOCK）"; exit 0; }

BATCH="${BATCH:-10}"
WORKERS="${WORKERS:-4}"
ROUNDS="${ROUNDS:-0}"                 # 0 = 跑到该题材没有剩余
AUTO_ROLLBACK="${AUTO_ROLLBACK:-1}"   # C1 闸门失败时是否回退串行服务
LOG=logs/pertitle_parallel.log
BASELINE=logs/pertitle_c1_baseline.json
say() { echo "$(date '+%F %T') $*" | tee -a "$LOG"; }

remaining() {  # $1=题材
  /usr/bin/python3 - "$1" <<'PY'
import sqlite3, sys
g = sys.argv[1]
c = sqlite3.connect('file:/opt/embytg/pipeline/tg.db?mode=ro', uri=True)
n = c.execute("""select count(*) from resource_state where kind='movie'
 and rel like ? and (length(rel)-length(replace(rel,'/','')))=2""",
              ("Movies/%s/%%" % g,)).fetchone()[0]
print(n)
PY
}

# ---- 选题材：Movies/ 下真实存在、且还有扁平电影的题材，按剩余量降序 ----
mapfile -t GENRES < <(/usr/bin/python3 - "$WORKERS" <<'PY'
import os, sqlite3, sys
top = int(sys.argv[1])
root = "/opt/embytg/mnt/embytg/Movies"
dirs = {d for d in os.listdir(root) if os.path.isdir(os.path.join(root, d))}
c = sqlite3.connect('file:/opt/embytg/pipeline/tg.db?mode=ro', uri=True)
rows = c.execute("""select rel from resource_state where kind='movie'
 and rel like 'Movies/%' and (length(rel)-length(replace(rel,'/','')))=2""").fetchall()
from collections import Counter
cnt = Counter(r[0].split('/')[1] for r in rows)
for g, n in sorted(cnt.items(), key=lambda kv: (-kv[1], kv[0])):
    if g in dirs and n > 0:
        print(g)
        top -= 1
        if top <= 0:
            break
PY
)
if [ "${#GENRES[@]}" -eq 0 ]; then say "=== 没有可迁题材，退出 ==="; exit 0; fi
say "=== 并行启动：worker ${#GENRES[@]} 个（BATCH=$BATCH ROUNDS=$ROUNDS）题材：${GENRES[*]} ==="

# ---- 迁移前 C1 基线（只记录，不判负）----
/usr/bin/python3 pertitle_c1_gate.py --json > "$BASELINE" 2>>"$LOG" \
  && say "基线 C1 已记录：$BASELINE" || say "⚠ 基线 C1 取数失败（不阻塞，收尾闸门会再取）"

worker() {
  local g="$1" log="logs/pertitle_${g}.log" round=0 last=-1 stall=0 left rc
  echo "=== $(date '+%F %T') [$g] worker 启动 ===" >>"$log"
  while :; do
    left=$(remaining "$g")
    if [ "$left" -le 0 ]; then
      echo "=== $(date '+%F %T') [$g] 完成：无剩余 ===" >>"$log"
      return 0
    fi
    if [ "$ROUNDS" -gt 0 ] && [ "$round" -ge "$ROUNDS" ]; then
      echo "=== $(date '+%F %T') [$g] 达到 ROUNDS=$ROUNDS，退出（剩 $left）===" >>"$log"
      return 0
    fi
    round=$((round + 1))
    echo "--- $(date '+%F %T') [$g] 第 $round 轮：剩 $left，本轮到 $BATCH 部 ---" >>"$log"
    /usr/bin/python3 pertitle_migrate.py --apply --limit "$BATCH" --genre "$g" >>"$log" 2>&1
    rc=$?
    case "$rc" in
      0) : ;;
      1) echo "--- $(date '+%F %T') [$g] 本轮有失败部（已各自回滚），继续 ---" >>"$log" ;;
      3) echo "!!! $(date '+%F %T') [$g] 锁冲突（串行服务在跑？），worker 退出" >>"$log"; return 3 ;;
      4) echo "!!! $(date '+%F %T') [$g] 挂载/teldrive 不可用，worker 退出" >>"$log"; return 4 ;;
      *) echo "!!! $(date '+%F %T') [$g] rc=$rc，继续下一轮" >>"$log" ;;
    esac
    # 题材级命名体检：只记日志，失败不阻塞
    /usr/bin/python3 naming_audit.py --json --genre "$g" >>"$log" 2>&1 \
      || echo "（naming_audit 失败，不阻塞）" >>"$log"
    # 无进展保护：连续 3 轮剩余量不降，说明剩下的都不满足迁移前提
    left=$(remaining "$g")
    if [ "$left" -eq "$last" ]; then
      stall=$((stall + 1))
      if [ "$stall" -ge 3 ]; then
        echo "!!! $(date '+%F %T') [$g] 连续 3 轮无进展（剩 $left），worker 退出" >>"$log"
        return 1
      fi
    else
      stall=0
    fi
    last=$left
  done
}

pids=()
for g in "${GENRES[@]}"; do
  worker "$g" &
  pids+=($!)
done
rc_all=0
for p in "${pids[@]}"; do wait "$p" || rc_all=1; done
say "=== 全部 worker 结束（有 worker 非零退出=$rc_all）==="

# ---- 收尾：C1 闸门（迁移影响范围内必须完全相等）----
say "C1 闸门："
/usr/bin/python3 pertitle_c1_gate.py --baseline "$BASELINE" 2>&1 | tee -a "$LOG"
gate=${PIPESTATUS[0]}
/usr/bin/python3 pertitle_c1_gate.py --json --baseline "$BASELINE" > logs/pertitle_c1_gate.json 2>>"$LOG"

if [ "$gate" -ne 0 ]; then
  say "!!! C1 闸门失败（exit=$gate），立即停止并告警"
  /usr/bin/python3 - <<'PY' 2>&1 | tee -a logs/pertitle_parallel.log
import sys, json
sys.path.insert(0, '/opt/embytg/pipeline')
import alert
try:
    d = json.load(open('/opt/embytg/pipeline/logs/pertitle_c1_gate.json', encoding='utf-8'))
    msg = "per-title 并行迁移后 C1 闸门失败：电影侧 only_td=%s only_led=%s only_emby=%s missing=%s（全局 only_td=%s only_led=%s）" % (
        d['movie']['only_td'], d['movie']['only_led'], d['movie']['only_emby'],
        d['movie']['missing_emby'], d['global']['only_td'], d['global']['only_led'])
except Exception as e:
    msg = "per-title 并行迁移后 C1 闸门失败（取数文件读不出: %s）" % str(e)[:120]
alert.alert("P1", "pertitle_parallel_c1_break", msg)
PY
  {
    echo ""
    echo "## per-title 并行迁移 C1 闸门失败（$(date '+%F %T')）"
    echo ""
    echo '```'
    /usr/bin/python3 pertitle_c1_gate.py --baseline "$BASELINE" 2>&1 | sed -n '1,20p'
    echo '```'
    echo ""
    echo "- 已停止并行 worker；AUTO_ROLLBACK=$AUTO_ROLLBACK"
    echo "- 处置：核对 logs/pertitle_c1_gate.json 的 movie.samples，逐部确认路径/台账/Emby"
  } >> /opt/embytg/docs/TASKS.md
  if [ "$AUTO_ROLLBACK" = "1" ]; then
    say "回退串行服务 embytg-pertitle"
    systemctl start embytg-pertitle && say "串行服务已启动" || say "!!! 串行服务启动失败，需人工介入"
  fi
  exit 1
fi

say "=== C1 闸门通过，并行迁移收尾正常 ==="
exit 0
