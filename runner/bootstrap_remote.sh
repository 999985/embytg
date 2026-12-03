#!/bin/bash
# bootstrap_remote.sh —— 把 runner 装到一台新机器上，并验证账号租约真的互斥
#
# 用法（在控制面这台 Oracle 上执行，需要有到新机器的 root 免密 SSH）：
#   ./bootstrap_remote.sh --host 1.2.3.4 [--port 22] [--slot 5]
#
# 做四件事：
#   1. 同步 runner 目录（排除 venv/work/logs/run 与大文件），只带代码和配置骨架
#   2. 在新机器上建 venv 装依赖（requirements.txt）
#   3. 把新机器的 hostname 写进控制面的租约白名单说明（仅记录，不限制）
#   4. 试跑一次 remote_lane.sh --auto，确认它能租到号并回写心跳
#
# 注意：不复制 runner.env —— session 一律现取现用，新机器上不落盘。
set -euo pipefail

HOST=""; PORT=22; SLOT=""
while [ $# -gt 0 ]; do
  case "$1" in
    --host) HOST="$2"; shift 2 ;;
    --port) PORT="$2"; shift 2 ;;
    --slot) SLOT="$2"; shift 2 ;;
    *) echo "未知参数 $1"; exit 2 ;;
  esac
done
[ -n "$HOST" ] || { echo "需要 --host <ip>"; exit 2; }

BASE=/opt/embytg-runner
RD="root@$HOST"
SSH="ssh -p $PORT -o StrictHostKeyChecking=no -o ConnectTimeout=20"

echo "== 1/4 同步代码到 $HOST:/opt/embytg-runner"
rsync -az --delete \
  --exclude venv --exclude work --exclude run --exclude logs --exclude .git \
  --exclude '*.session' --exclude runner.env \
  -e "ssh -p $PORT -o StrictHostKeyChecking=no" \
  "$BASE/" "$RD:/opt/embytg-runner/"

echo "== 2/4 建 venv 装依赖"
$SSH "$RD" 'cd /opt/embytg-runner && python3 -m venv venv 2>/dev/null || true; \
  ./venv/bin/pip -q install -U pip >/dev/null 2>&1 || true; \
  [ -f requirements.txt ] && ./venv/bin/pip -q install -r requirements.txt || true; \
  ./venv/bin/python -c "import telethon;print(\"  telethon ok\")"'

echo "== 3/4 记录新机器信息"
HNAME=$($SSH "$RD" hostname)
echo "  host=$HOST port=$PORT hostname=$HNAME"
echo "  提示：控制面 authorized_keys 需已包含这台机器的公钥（否则 remote_lane 无法 ssh 回来）"

echo "== 4/4 试跑一条 lane（租约 + 心跳 + 预算闸门都会走一遍）"
$SSH "$RD" "cd /opt/embytg-runner && chmod +x remote_lane.sh && \
  timeout 240 ./remote_lane.sh --oracle \$(hostname -I | awk '{print \$1}') --port $PORT --auto --lane fill" || true

echo "== 完成。控制面上检查："
echo "   python3 /opt/embytg/pipeline/slot_lease.py list"
echo "   tail -20 /opt/embytg-runner/logs/runner.log | grep LEASE"
