#!/bin/bash
# embytg_client.sh —— 纯客户端：不存 session，只负责「租号 → 领活 → 下载上传 → 回报」
#
# 服务端（甲骨文）持有：队列、台账、claim、租约、session、NFO、Emby、预算
# 客户端（AWS / PC / 以后任何机器）：只需要到服务端的 SSH 私钥 + 这个脚本
#
# 用法：
#   ./embytg_client.sh --oracle 132.145.125.171 --port 22323 --lane fill
#   ./embytg_client.sh --oracle ... --slot 3 --lane new      # 指定号
#
# 行为：
#   1. 自动挑一个空闲 slot（或用户指定），拿租约
#   2. 从服务端取这个 slot 的 session（**只在持有租约时才会给**）
#   3. 用该 session 跑 run_one.sh（领活/下载/上传/收尾都在这一条里）
#   4. 退出时释放租约 —— 号立刻回到池子，别的机器可以接
#
# 红线：同一时刻一个 slot 只能有一个持有者。租约不给你，脚本就不会开始。
set -u

ORACLE_HOST="${ORACLE_HOST:-}"
ORACLE_PORT="${ORACLE_PORT:-22323}"
ORACLE_KEY="${ORACLE_KEY:-$HOME/.ssh/oracle_key}"
SLOT=""; LANE="${LANE:-auto}"; TTL=1800
OWNER="${LEASE_OWNER:-$(hostname)}"
BASE="$(cd "$(dirname "$0")" && pwd)"

while [ $# -gt 0 ]; do
  case "$1" in
    --oracle) ORACLE_HOST="$2"; shift 2 ;;
    --port) ORACLE_PORT="$2"; shift 2 ;;
    --key) ORACLE_KEY="$2"; shift 2 ;;
    --slot) SLOT="$2"; shift 2 ;;
    --lane) LANE="$2"; shift 2 ;;
    --owner) OWNER="$2"; shift 2 ;;
    *) echo "未知参数 $1"; exit 2 ;;
  esac
done
[ -n "$ORACLE_HOST" ] || { echo "需要 --oracle <ip>"; exit 2; }

# 2026-12-05（E362）：与 run_one.sh 同一套 SSH 连接复用，避免每次 RPC 重新握手。
SSH_MUX_DIR="${EMBYTG_SSH_MUX_DIR:-/run/embytg-ssh}"
mkdir -p "$SSH_MUX_DIR" 2>/dev/null && chmod 700 "$SSH_MUX_DIR" 2>/dev/null || true
SSH_MUX_OPTS="-o ControlMaster=auto -o ControlPath=$SSH_MUX_DIR/cm-%h-%p-%r -o ControlPersist=300"

api() {
  ssh -i "$ORACLE_KEY" $SSH_MUX_OPTS -o BatchMode=yes -o StrictHostKeyChecking=accept-new \
      -o ConnectTimeout=15 -p "$ORACLE_PORT" "root@$ORACLE_HOST" \
      "cd /opt/embytg/pipeline && /usr/bin/python3 embytg_server.py $*"
}

# ── 1. 租号 ────────────────────────────────────────────────────────────
if [ -z "$SLOT" ]; then
  for s in 1 2 3 4 5 6; do
    OUT="$(api lease-acquire --slot "$s" --owner "$OWNER" --ttl $TTL --note "client:$LANE" 2>/dev/null)" || true
    case "$OUT" in *'"ok": true'*) SLOT="$s"; break ;; esac
  done
  [ -n "$SLOT" ] || { echo "  没有空闲号（全被占用），30 秒后重试"; sleep 30; exit 0; }
  echo "  自动租到 slot $SLOT"
else
  OUT="$(api lease-acquire --slot "$SLOT" --owner "$OWNER" --ttl $TTL --note "client:$LANE" 2>/dev/null)" || true
  case "$OUT" in
    *'"ok": true'*) echo "  租到 slot $SLOT" ;;
    *) echo "  slot $SLOT 被占用：$OUT"; exit 0 ;;
  esac
fi

# ── 2. 取 session（租约是前提，拿不到租约服务端不会给）────────────────
SESS_JSON="$(api session --slot "$SLOT" 2>/dev/null)" || true
SESS="$(printf '%s' "$SESS_JSON" | /usr/bin/python3 -c 'import json,sys;print((json.load(sys.stdin) or {}).get("session") or "")' 2>/dev/null)"
[ -n "$SESS" ] || { echo "  取不到 slot $SLOT 的 session：$SESS_JSON"; api lease-release --slot "$SLOT" --owner "$OWNER" >/dev/null 2>&1; exit 3; }

# ── 3. 续约 + 退出释放 ────────────────────────────────────────────────
( while kill -0 $$ 2>/dev/null; do sleep 300; api lease-renew --slot "$SLOT" --owner "$OWNER" --ttl $TTL >/dev/null 2>&1 || true; done ) &
RENEW_PID=$!
trap 'kill $RENEW_PID 2>/dev/null; api lease-release --slot "$SLOT" --owner "$OWNER" >/dev/null 2>&1 || true' EXIT

# ── 4. 跑 ─────────────────────────────────────────────────────────────
export TG_SESSION_STRING="$SESS"
export ORACLE_HOST ORACLE_PORT
export RUNNER_SLOT="$SLOT" RUNNER_LANE="$LANE" LEASE_OWNER="$OWNER"
echo "  启动 lane（slot=$SLOT lane=$LANE owner=$OWNER host=$(hostname)）"
exec bash "$BASE/run_one.sh"
