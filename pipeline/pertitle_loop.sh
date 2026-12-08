#!/bin/bash
# pertitle_loop.sh —— 持续把扁平电影迁进 per-title 目录，直到做完。
#
# 2026-12-09 用户要求：「每天十部太慢了，能做就持续做完，直到做完」。
# 本脚本以 40 部为一块连续推进，每块之间核对契约：
#   C1 三方必须相等（差异 0），否则立刻停 —— 宁停不错。
# 每部本身由 pertitle_migrate.py 保证单部事务：失败自动回滚该部，不影响其它片。
set -u
cd /opt/embytg/pipeline || exit 1
LOCK=/run/embytg-pertitle.lock
exec 9>"$LOCK"
flock -n 9 || { echo "已有实例在跑"; exit 0; }

CHUNK="${CHUNK:-40}"
BATCH="${BATCH:-20}"          # 每批 N 部：一次 refresh、一次送扫（2026-12-09 批量化）
LOG=logs/pertitle_loop.log
say() { echo "$(date '+%F %T') $*" | tee -a "$LOG"; }

remaining() {
  /usr/bin/python3 - <<'PY'
import sqlite3
c = sqlite3.connect('file:/opt/embytg/pipeline/tg.db?mode=ro', uri=True)
rows = {r[0] for r in c.execute("""select rel from resource_state where kind='movie'
 and rel like 'Movies/%' and (length(rel)-length(replace(rel,'/','')))=2""")}
skip = set()
try:
    for line in open('/opt/embytg/pipeline/pertitle_skip.txt', encoding='utf-8'):
        line = line.strip()
        if line and not line.startswith('#'):
            skip.add(line)
except FileNotFoundError:
    pass
print(len(rows - skip))
PY
}

say "=== 启动，剩余 $(remaining) 部 ==="
round=0
while :; do
  left=$(remaining)
  if [ "$left" -le 0 ]; then say "=== 完成：全部迁完 ==="; break; fi
  round=$((round+1))
  say "--- 第 $round 块：剩 $left 部，本块 $CHUNK 部 ---"
  /usr/bin/python3 pertitle_migrate.py --apply --limit "$CHUNK" --batch "$BATCH" >>"$LOG" 2>&1
  rc=$?
  # 每块后核对契约：只判电影侧（迁移的作用域）。
  # 2026-12-09 修：旧代码用 re.findall(r'(\d+)') 抓整行，把 "C1" 里的 1 当成
  # teldrive 计数 → 差值恒为 25055，每块必停必报 P1（当天两次假警报）。
  c1=$(/usr/bin/python3 integrity_contract.py 2>/dev/null | grep -a '^  C1' | head -1)
  say "契约: ${c1:-取不到}"
  if ! /usr/bin/python3 pertitle_c1_gate.py > logs/pertitle_gate_last.txt 2>&1; then
    say "!!! 电影侧 C1 闸门失败（差额在 Movies/），停止批量，等人工看"
    sed -n '1,12p' logs/pertitle_gate_last.txt | tee -a "$LOG"
    /usr/bin/python3 - <<PY
import sys; sys.path.insert(0,'/opt/embytg/pipeline')
import alert
alert.alert("P1","pertitle_c1_break","per-title 迁移中电影侧 C1 不平衡，已停止批量（详见 logs/pertitle_gate_last.txt）")
PY
    break
  fi
  if [ "$rc" -ne 0 ]; then say "本块返回码 $rc（部分部失败已各自回滚），继续"; sleep 30; fi
  sleep 5
done
say "=== 退出，剩余 $(remaining) 部 ==="
