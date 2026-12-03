#!/bin/bash
# remote_lane.sh —— 外部机器上跑一条 lane（账号从控制面租，边跑边续约）
#
# 背景（2026-12-03）：控制面这台甲骨文有 320GB/天 的出口额度，用完后 lane 只能空等。
# 用户加了第二台机器，希望「本机额度用完就把号让出去」。红线只有一条：
# **同一个 session 不能同时被两台机器使用**（Telegram 会判 AuthKeyDuplicated 废号）。
# 所以账号以「租约」形式在控制面（Oracle）上互斥，谁拿到谁用，TTL 到期自动可抢。
#
# 用法（在新机器上，先按 docs/NODES.md 把 runner 目录同步过来）：
#   ./remote_lane.sh --oracle 132.145.125.171 --slot 5 --lane fill
#   ./remote_lane.sh --oracle ... --auto --lane new      # 自动挑一个空闲 slot
#
# 约定：
#   * 控制面上的 /opt/embytg/pipeline 必须可被本机 SSH 到（用 root + 已授权私钥）。
#   * 只租「未被本地占用」的 slot；本地 lane 在等额度时会主动释放租约，
#     所以本机等额度的时间窗，正好是外部机器干活的时间窗。
set -u

ORACLE_HOST="${ORACLE_HOST:-}"
ORACLE_PORT="${ORACLE_PORT:-22323}"
SLOT=""
LANE="${LANE:-fill}"
AUTO=0
OWNER="${LEASE_OWNER:-$(hostname)}"
PIPE_REMOTE="/opt/embytg/pipeline"

while [ $# -gt 0 ]; do
  case "$1" in
    --oracle) ORACLE_HOST="$2"; shift 2 ;;
    --port) ORACLE_PORT="$2"; shift 2 ;;
    --slot) SLOT="$2"; shift 2 ;;
    --lane) LANE="$2"; shift 2 ;;
    --auto) AUTO=1; shift ;;
    *) echo "未知参数 $1"; exit 2 ;;
  esac
done

[ -n "$ORACLE_HOST" ] || { echo "需要 --oracle <ip>"; exit 2; }

ssh_o() { ssh -p "$ORACLE_PORT" -o StrictHostKeyChecking=no -o ConnectTimeout=15 "root@$ORACLE_HOST" "$@"; }
lease() { ssh_o "cd $PIPE_REMOTE && /usr/bin/python3 slot_lease.py $*"; }

if [ "$AUTO" = "1" ]; then
  OUT="$(lease claim --owner "$OWNER" --slots 1,2,3,4,5,6 --ttl 1800 --note "remote:$LANE")" || true
  SLOT="$(printf '%s' "$OUT" | sed -n 's/.*"slot": *\([0-9][0-9]*\).*/\1/p')"
  [ -n "$SLOT" ] || { echo "没有空闲 slot（全被占用），等下一轮"; exit 0; }
  echo "  自动租到 slot $SLOT"
else
  [ -n "$SLOT" ] || { echo "需要 --slot 或 --auto"; exit 2; }
  OUT="$(lease acquire --slot "$SLOT" --owner "$OWNER" --ttl 1800 --note "remote:$LANE")" || true
  case "$OUT" in
    *'"ok": true'*) echo "  已租到 slot $SLOT" ;;
    *) echo "  slot $SLOT 被占用：$OUT"; exit 0 ;;
  esac
fi

# 跑的时候每 5 分钟续约；退出时释放，绝不把号永久钉死。
( while kill -0 $$ 2>/dev/null; do sleep 300; lease renew --slot "$SLOT" --owner "$OWNER" --ttl 1800 >/dev/null 2>&1 || true; done ) &
RENEW_PID=$!
trap 'kill $RENEW_PID 2>/dev/null; lease release --slot "$SLOT" --owner "$OWNER" >/dev/null 2>&1 || true' EXIT

# 本机跑 lane：会话字符串从控制面取（只取自己租到的那个 slot）
SESS="$(ssh_o "cd /opt/embytg-runner && set -a && . ./runner.env && set +a && eval echo \\\$TG_SESSION_STRING${SLOT:+_$SLOT}")"
[ -n "$SESS" ] || { echo "取不到 slot $SLOT 的 session"; exit 3; }

echo "  启动 lane（slot=$SLOT lane=$LANE owner=$OWNER）"
TG_SESSION_STRING="$SESS" ORACLE_HOST="$ORACLE_HOST" ORACLE_PORT="$ORACLE_PORT" \
  RUNNER_SLOT="$SLOT" RUNNER_LANE="$LANE" LEASE_OWNER="$OWNER" \
  bash "$(dirname "$0")/run_one.sh"
