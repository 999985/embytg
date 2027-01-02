#!/bin/bash
set -u
BASE="${EMBYTG_RUNNER_BASE:-/opt/embytg-runner}"
PIPELINE_DIR="${EMBYTG_PIPELINE_DIR:-/opt/embytg/pipeline}"
SYSPY="${EMBYTG_SYSPY:-/usr/bin/python3}"
ENV="$BASE/runner.env"
LOG="$BASE/logs/runner.log"
VENV="$BASE/venv/bin/python"
POLICY="$BASE/lane_policy.py"
SLOT="${RUNNER_SLOT:-1}"
SYSTEM_LANE="${RUNNER_LANE:-}"
WORKER_ID="${EMBYTG_WORKER:-slot$SLOT}"
FAIR_WINDOW="$BASE/fair_window.sh"
[ -f "$FAIR_WINDOW" ] && . "$FAIR_WINDOW"
# 2026-12-27 E707：部分 BASE（新节点/最小测试 BASE）没有 fair_window.sh，缺函数会让
# set -u 在领活前直接 rc=1 → unit Restart=always 45s 崩溃循环（E383 同款）。缺文件按无标记降级。
if ! command -v fair_window_state_path >/dev/null 2>&1; then
  fair_window_state_path() { printf '%s/run/fair-fill-slot%s.pending' "$1" "$2"; }
fi
command -v fair_window_consume_new >/dev/null 2>&1 || fair_window_consume_new() { return 0; }
command -v fair_window_mark_fill >/dev/null 2>&1 || fair_window_mark_fill() { return 0; }
FAIR_WINDOW_STATE="$(fair_window_state_path "$BASE" "$SLOT")"
# Finish reconciliation runs in a background worker by default.  Set
# TG_FINISH_ASYNC=0 only for a deliberate legacy synchronous recovery run.
TG_FINISH_ASYNC="${TG_FINISH_ASYNC:-1}"

case "$SLOT" in
  # 2026-11-14：原来写死 1|2|3。加了第 4 个 TG 账号（Carlis）后，
  # 本机想再起一个 runner 实例会被这里挡回去 —— 账号空着用不上。
  # 槽位上限必须跟 TG_SESSION_STRING_N 的数量对齐，不能再写死。
  1|2|3|4|5|6|7) ;;
  *) echo "bad RUNNER_SLOT=$SLOT"; exit 2 ;;
esac

mkdir -p "$BASE/logs" "$BASE/work"
set -a
. "$ENV"
set +a

# Slot2 is a measured 0.033 MB/s lane: allow sub-250MB jobs only, using the
# same physical throughput cap in the launcher and control-plane selector.
if [ "$SLOT" = "2" ]; then export EMBYTG_MIN_VIABLE_JOB_GB=0.05; fi

MODE="${SYSTEM_LANE:-${LANE:-auto}}"
# A runner with an explicit idle backoff must retry queue selection quickly;
# this never interrupts an active upload because the branch is reached only
# after all lanes returned without a claim.
IDLE_NOJOB_SEC="${EMBYTG_IDLE_NOJOB_SEC:-0}"
case "$IDLE_NOJOB_SEC" in
  ''|*[!0-9]*) IDLE_NOJOB_SEC=0 ;;
esac
# 2026-11-15（E105）：默认交给池子决定，不再写死 3。
# gha_next3 会用 min(传入值, 可用账号槽位数) 作为真正的并发上限 ——
# 加账号自动扩容、减账号自动收敛。这里给一个大数当"天花板"，
# 即等于告诉它「按池子容量来」；要人工保护时再在 runner.env 设 TG_MAX_ACTIVE。
MAX_ACTIVE="${TG_MAX_ACTIVE:-99}"
SOURCE_ALLOW="${GHA_SOURCE_ALLOW:-}"
export PYTHONUNBUFFERED=1
EMBYTG_LOCAL_CONTROL="${EMBYTG_LOCAL_CONTROL:-0}"
export EMBYTG_LOCAL_CONTROL
export TG_CHUNK_MIB=128
# Use per-slot measured rate to target ~120s Telegram parts on new uploads.
export TG_CHUNK_AUTO="${TG_CHUNK_AUTO:-1}"
# Slot1-7 use their own measured Telegram throughput to size parts (~120s each).
# The independent PC bot has a separate account/egress and must not inherit slot5.
if [ "$WORKER_ID" != "pc-bot" ]; then export TG_CHUNK_AUTO="${TG_CHUNK_AUTO:-1}"; fi
if [ "$SLOT" = "3" ]; then
  export TG_UPLOAD_JOBS="${TG_UPLOAD_JOBS_SLOT3:-1}"
else
  export TG_UPLOAD_JOBS="${TG_UPLOAD_JOBS:-2}"
fi
# 2026-11-14（E075）：只有一个 TG 账号时必须单会话——
# 多会话模式下 gha_upload 不会传 --session-slot，pc_upload 就用「全部 session」，
# 而 runner.env 里 TG_SESSION_STRING_2 是空值，等于把同一个账号发两次。
# 用实际账号数决定，不要写死。
_n_sess=0
while IFS= read -r _l; do
  case "$_l" in
    TG_SESSION_STRING=*)
      _v="${_l#TG_SESSION_STRING=}"
      [ -n "$_v" ] && _n_sess=$((_n_sess+1)) ;;
  esac
done < "$ENV"
if [ "$_n_sess" -ge 2 ]; then
  export TG_UPLOAD_MULTI_SESSION=1
else
  export TG_UPLOAD_MULTI_SESSION=0
fi
unset _l _v _n_sess
export TG_SESSION_WEIGHTS="${TG_SESSION_WEIGHTS:-1,7}"
export TG_WORKER_TIMEOUT="${TG_WORKER_TIMEOUT:-3600}"
export TG_UPLOAD_TIMEOUT="${TG_UPLOAD_TIMEOUT:-7200}"
export TG_DOWNLOAD_TIMEOUT="${TG_DOWNLOAD_TIMEOUT:-7200}"
UPLOAD_OUTER_TIMEOUT=$((TG_UPLOAD_TIMEOUT + 1800))
export TG_DOWNLOAD_RETRIES="${TG_DOWNLOAD_RETRIES:-3}"
export TG_MIN_DOWNLOAD_MBPS="${TG_MIN_DOWNLOAD_MBPS:-1.5}"
export TG_SPEED_SAMPLE_MB="${TG_SPEED_SAMPLE_MB:-32}"
export TG_MAX_DOWNLOAD_ETA_SEC="${TG_MAX_DOWNLOAD_ETA_SEC:-7200}"
export TG_PARTIAL_DIR="${TG_PARTIAL_DIR_SLOT:-$BASE/_partials.slot$SLOT}"
export TG_MANIFEST_DIR="${TG_MANIFEST_DIR_SLOT:-$BASE/_manifests.slot$SLOT}"
MEDIA_DIR="$BASE/media.slot$SLOT"
# 2026-11-16（E157）：上传失败后的源文件缓存（硬链接复用，见下方 KEEP_HIT/KEEP_SAVE）
KEEP_DIR="$BASE/_keep"
RUN_KEY=""
WORK=""
JOB=""
ACTIVE_LANE=""
CLAIM_ACTIVE=0
KEEP_CLAIM=0
PAUSED=0
CAPACITY=0
ERRORS=0
# Periodically refresh the execution phase while a Telegram upload is active.
# This only appends task_observation rows; it does not change lifecycle state,
# claims, worker count, or upload behavior.
UPLOAD_OBS_PID=""
# 2026-12-12（E146 收口）：心跳状态。外部执行方（PC）必须把心跳写到控制面，
# 否则 claim_reap 只能按 150 分钟硬上限判死，超过阈值的活单会被误杀。
RUN_HB_PID=""
RUN_HB_REMOTE_PID=""
RUN_HB_KEY=""
RUN_KEYS=()
RUN_HB_PIDS=()

mkdir -p "$BASE/work" "$TG_MANIFEST_DIR" "$TG_PARTIAL_DIR" "$MEDIA_DIR"

exec 9>"/run/lock/embytg-runner-slot${SLOT}.lock"
if ! flock -n 9; then
  # 2026-12-29：FINISH_QUEUED_BACKGROUND 之后 finish_async 继承 fd9 继续持锁
  # （这是设计：收尾期间不许新单踩同一 slot）。旧代码只会每 20s 打一行
  # 「already active」，timer_audit 把它当「slot 锁泄漏」→ 12-29 08:05 报
  # P1「抢锁空转 +243 次」的假警。带新鲜心跳的后台收尾打 busy 行，只有
  # 真·无心跳的持锁才打 already active（那才是需要告警的指纹）。
  _hb=$(ls -t "$BASE"/run/*slot${SLOT}*.hb 2>/dev/null | head -1)
  if [ -n "$_hb" ] && [ -f "$_hb" ] && [ $(( $(date +%s) - $(stat -c %Y "$_hb" 2>/dev/null || echo 0) )) -le 120 ]; then
    echo "runner slot $SLOT busy: background finish $(basename "$_hb" .hb)"
  else
    echo "runner slot $SLOT already active"
  fi
  exit 0
fi

# 2026-11-14（E082）：自动判定「是否在控制面本机运行」。
# 是 → ssh_o 直接本地执行，消除 SSH 失败吞错的僵尸 claim。
ORACLE_HOST="${ORACLE_HOST:-}"
_my_ips="$(hostname -I 2>/dev/null) $(hostname -f 2>/dev/null) $(hostname 2>/dev/null)"
case " $_my_ips " in
  *" $ORACLE_HOST "*) export EMBYTG_LOCAL_CONTROL=1 ;;
esac
[ "$ORACLE_HOST" = "127.0.0.1" ] && export EMBYTG_LOCAL_CONTROL=1
[ "$ORACLE_HOST" = "localhost" ] && export EMBYTG_LOCAL_CONTROL=1
# Keep the node boundary explicit: Oracle slots 1/2 use local rate limits;
# node2 and the independent PC bot are external claim workers.
EXTERNAL_CLAIM=0
[ "$WORKER_ID" = "pc-bot" ] && EXTERNAL_CLAIM=1
[ "${EMBYTG_LOCAL_CONTROL:-0}" != "1" ] && EXTERNAL_CLAIM=1

# 2026-11-15：**job.json 可能有多行 JSON。**
# gha_next3 在「扫描闸门重试」时先 emit 一条 {"ok": true, "scan_gate_retry": ...}
# 再继续领活，于是同一份 stdout 里会有两条对象 —— 而下面用 json.load() 读整个文件，
# 直接抛 "Extra data"，被 || 兜成 bad_json，看起来像「队列坏了」。
# 实测新起的 slot2/slot3 就在这个分支里空转。判据取**最后一条**能解析的对象。
json_last() {
  "$VENV" - "$1" <<'PYJ'
import json, sys
last = {}
for line in open(sys.argv[1], encoding="utf-8", errors="ignore"):
    line = line.strip()
    if not line:
        continue
    try:
        o = json.loads(line)
    except Exception:
        continue
    if isinstance(o, dict):
        last = o
print(json.dumps(last, ensure_ascii=False))
PYJ
}

log() { printf '%s [slot%s] %s\n' "$(date '+%F %T')" "$SLOT" "$*" | tee -a "$LOG"; }
ssh_o() {
  # 2026-11-14（E082）：**根因修复** —— 在 Oracle 本机运行时直接执行，不绕 SSH。
  #
  # 原来无条件 ssh 回自己（ORACLE_HOST=132.145.125.171），于是：
  #   · 每次领片/收尾/释放 claim 都要过一次 SSH 握手
  #   · ssh 失败时调用方是 `... || true`，错误被吞掉
  #   · 结果 claim 没人释放 → 变成僵尸占着 slot → run_one 领不到新活空转
  #     （实测两个 claim 挂了 9~12 分钟、进程早已不在，run_one 在 sleep 180 里循环）
  #
  # 判据：本机 hostname / IP 与 ORACLE_HOST 一致就直接 bash -c 执行。
  # 非本机（云盒）仍走 SSH，行为不变。
  if [ "$EMBYTG_LOCAL_CONTROL" = "1" ]; then
    bash -c "$*"
    return $?
  fi
  ssh -i "$ORACLE_KEY" -o BatchMode=yes -o StrictHostKeyChecking=accept-new \
      -o ConnectTimeout=15 -o ServerAliveInterval=15 -o ServerAliveCountMax=4 \
      -p "$ORACLE_PORT" "$ORACLE_USER@$ORACLE_HOST" "$@"
}
cancel_claim() {
  local reason="$1"; shift || true
  # Keep the lifecycle ledger in sync before returning the legacy claim.  A
  # download/source failure used to release the claim first and leave a task
  # at ``downloading`` with no owner until janitor ran.  Reporting failed is
  # idempotent for already-terminal rows and is safe for the claimed phase;
  # successful finish paths set CLAIM_ACTIVE=0 before cleanup reaches here.
  ssh_o "cd /opt/embytg/pipeline && python3 platform_ops.py report '$RUN_KEY' failed '$reason'" \
    >>"$BASE/logs/platform_failed.log" 2>&1 || true
  # 2026-11-14（E082）：**不能再 `|| true` 静默吞错** ——
  # 释放失败 = claim 变僵尸 = 占着 session 槽 = 整条 lane 空转。
  # 重试 3 次（间隔递增），仍失败就留下显式证据到日志和磁盘，
  # 让 claim_reap / 巡检能查到。
  local _try
  for _try in 1 2 3; do
    if ssh_o "cd /opt/embytg/pipeline && python3 gha_cancel.py --run-id '$RUN_KEY' --reason '$reason' $*" >>"$BASE/logs/cancel.log" 2>&1; then
      return 0
    fi
    log "CANCEL_RETRY $_try/3 failed (reason=$reason)"
    sleep $((_try * 2))
  done
  log "CANCEL_FAILED run=$RUN_KEY reason=$reason —— claim 可能变僵尸"
  printf '%s %s %s\n' "$(date '+%F %T')" "$RUN_KEY" "$reason" >>"$BASE/logs/cancel_failed.log" 2>/dev/null || true
  return 1
}
task_gate() {
  local phase="$1" answer="" errors=0
  while :; do
    if answer=$(ssh_o "cd /opt/embytg/pipeline && python3 catalog_tasks.py '$RUN_KEY' '$phase'" 2>>"$BASE/logs/task_gate.err"); then
      case "$answer" in
        go)
          return 0
          ;;
        wait)
          log "TASK_GATE_PAUSED phase=$phase run=$RUN_KEY"
          sleep 5
          ;;
        cancel)
          log "TASK_GATE_CANCELLED phase=$phase run=$RUN_KEY"
          CLAIM_ACTIVE=0
          cancel_claim task_control_cancelled || KEEP_CLAIM=1
          exit 0
          ;;
        stale)
          log "TASK_GATE_STALE phase=$phase run=$RUN_KEY"
          CLAIM_ACTIVE=0
          exit 1
          ;;
        *)
          log "TASK_GATE_UNEXPECTED phase=$phase answer=$answer"
          return 0
          ;;
      esac
    else
      errors=$((errors + 1))
      log "TASK_GATE_RETRY phase=$phase attempt=$errors/5"
      if [ "$errors" -ge 5 ]; then
        log "TASK_GATE_UNAVAILABLE phase=$phase; continuing with observable mode"
        return 0
      fi
      sleep 3
    fi
  done
}
policy() {
  "$VENV" "$POLICY" "$@" >/dev/null 2>&1 || true
}
policy_lane() {
  case "$1" in
    upgrade2) echo upgrade ;;
    new2|new3|new4|new5) echo new ;;
    *) echo "$1" ;;
  esac
}
cleanup() {
  local rc=$? k
  if [ -n "$UPLOAD_OBS_PID" ]; then
    kill "$UPLOAD_OBS_PID" 2>/dev/null || true
    wait "$UPLOAD_OBS_PID" 2>/dev/null || true
    UPLOAD_OBS_PID=""
  fi
  # 2026-12-12（E146 收口）：心跳子进程必须跟着本轮退出；否则控制面会把
  # 已结束的 run 判成「活着」，过期 .hb 也会干扰 claim_reap 的判据。
  for k in "${RUN_HB_PIDS[@]:-}"; do
    [ -n "$k" ] || continue
    kill "$k" 2>/dev/null || true
  done
  if [ -n "${RUN_HB_REMOTE_PID:-}" ]; then
    kill "$RUN_HB_REMOTE_PID" 2>/dev/null || true
    RUN_HB_REMOTE_PID=""
  fi
  for k in "${RUN_KEYS[@]:-}"; do
    [ -n "$k" ] || continue
    ssh_o "rm -f /opt/embytg-runner/run/$k.hb" >/dev/null 2>&1 || true
  done
  if [ "$CLAIM_ACTIVE" = "1" ] && [ "$KEEP_CLAIM" != "1" ]; then
    cancel_claim "runner_exit_rc_${rc}"
  fi
  log "EXIT ${RUN_KEY:-none} rc=$rc"
}
trap cleanup EXIT

case "$MODE" in
  auto|new|new2|new3|new4|new5|fill|upgrade|upgrade2) ;;
  *) log "BAD_LANE $MODE"; exit 2 ;;
esac

# Only slot 1 owns failed-claim recovery. A failed finish must never be
# attempted by two runners at the same time.
if [ "$SLOT" = "1" ]; then
  if ! RECOVERY=$(ssh_o "cd /opt/embytg/pipeline && python3 platform_ops.py recoverable '$MODE'" 2>"$BASE/logs/claims.err"); then
    log "CLAIM_SCAN_FAILED"
    exit 1
  fi
  read -r CLAIM_KIND CLAIM_LANE CLAIM_RUN <<<"$RECOVERY"
  if [ "$CLAIM_KIND" = "failed" ] && [ -n "$CLAIM_RUN" ]; then
    exec 8>/run/lock/embytg-runner-recovery.lock
    if ! flock -n 8; then
      log "RECOVERY_BUSY run=$CLAIM_RUN"
      exit 0
    fi
    RUN_KEY="$CLAIM_RUN"
    if ssh_o "test -f /opt/embytg/pipeline/.gha_paused"; then
      log "PAUSED; failed claim kept: $CLAIM_RUN"
      exit 0
    fi
    MANIFEST="/opt/embytg/pipeline/_gha_manifests/$CLAIM_RUN.json"
    if ! ssh_o "test -f '$MANIFEST'"; then
      log "RESUME manifest missing for failed claim $CLAIM_RUN; left for manual recovery"
      exit 1
    fi
    log "RESUME_FINISH $CLAIM_RUN lane=$CLAIM_LANE"
    FINISH_OK=0
    FINISH_RC=0
    mkdir -p "$BASE/work/$CLAIM_RUN"
    # 2026-11-15：**收尾重试必须有上限。**
    # 原来失败就 exit 1 + 保留 claim，靠 systemd/timer 再拉起来重跑 —— 于是
    # 一个「永远收不掉」的 claim 能无限重跑。实测 slot1 的
    # 20261115_133536-slot1-new2-625c44 因 TMDB 锚点写错（295123 不存在）
    # 连跑 144 次（21:35→22:27，近一小时零产出），每次都在同一行 FAIL。
    # 安全恢复的本意是「别丢已上传的字节」，不是「把 lane 赔进去」；
    # 到了一个明确的次数就应当**隔离该 claim 并让 lane 去干别的活**。
    CYCLES_FILE="$BASE/work/$CLAIM_RUN/.resume_cycles"
    RESUME_CYCLES=$(cat "$CYCLES_FILE" 2>/dev/null || echo 0)
    RESUME_CYCLES=$((RESUME_CYCLES + 1))
    echo "$RESUME_CYCLES" >"$CYCLES_FILE"
    MAX_RESUME_CYCLES="${TG_MAX_RESUME_CYCLES:-4}"
    if [ "$RESUME_CYCLES" -gt "$MAX_RESUME_CYCLES" ]; then
      log "RESUME_GIVE_UP $CLAIM_RUN cycles=$RESUME_CYCLES > $MAX_RESUME_CYCLES; quarantining claim"
      ssh_o "cd /opt/embytg/pipeline && python3 platform_ops.py quarantine '$CLAIM_RUN'" || exit 1
      ssh_o "cd /opt/embytg/pipeline && python3 alert.py --level P1 --code resume_give_up --msg \"claim $CLAIM_RUN 连续 $RESUME_CYCLES 轮收尾失败，已隔离（工作目录 $BASE/work/$CLAIM_RUN/resume.log）；lane $CLAIM_LANE 已释放\"" >/dev/null 2>&1 || true
      policy note --lane "$(policy_lane "$CLAIM_LANE")" --result failed
      CLAIM_ACTIVE=0
      exit 0
    fi
    log "RESUME_FINISH cycle $RESUME_CYCLES/$MAX_RESUME_CYCLES"
    task_gate finish
    : >"$BASE/work/$CLAIM_RUN/resume.log"
    for attempt in 1 2; do
      printf '\n=== resume finish attempt %s ===\n' "$attempt" >>"$BASE/work/$CLAIM_RUN/resume.log"
      ssh_o "cd /opt/embytg/pipeline && timeout 3600 python3 gha_finish.py --run-id '$CLAIM_RUN' --manifest '$MANIFEST'" >>"$BASE/work/$CLAIM_RUN/resume.log" 2>&1
      FINISH_RC=$?
      if [ "$FINISH_RC" -eq 0 ]; then
        FINISH_OK=1
        break
      fi
      [ "$FINISH_RC" -eq 43 ] && break
      [ "$FINISH_RC" -eq 44 ] && break
      log "RESUME_FINISH attempt $attempt failed (rc=$FINISH_RC); see $BASE/work/$CLAIM_RUN/resume.log"
      [ "$attempt" -eq 1 ] && sleep 30
    done
    if [ "$FINISH_OK" != "1" ] && [ "$FINISH_RC" -eq 43 ]; then
      log "RESUME_REJECT_PERMANENT $CLAIM_RUN (deterministic finish rejection; no retry)"
      policy note --lane "$(policy_lane "$CLAIM_LANE")" --result failed
      cancel_claim quality_reject || true
      CLAIM_ACTIVE=0
      rm -rf -- "$MEDIA_DIR"
      exit 0
    fi
    if [ "$FINISH_OK" != "1" ] && [ "$FINISH_RC" -eq 44 ]; then
      log "RESUME_REGISTRATION_CONFLICT $CLAIM_RUN (deterministic owner mismatch; bytes preserved)"
      policy note --lane "$(policy_lane "$CLAIM_LANE")" --result failed
      cancel_claim registration_conflict || true
      ROUND_RESULT=ok
      ROUND_REASON=registration_conflict
      CLAIM_ACTIVE=0
      rm -rf -- "$MEDIA_DIR"
      exit 0
    fi
    if [ "$FINISH_OK" = "1" ]; then
      policy note --lane "$(policy_lane "$CLAIM_LANE")" --result done
      log "RESUME_FINISH DONE $CLAIM_RUN"
      rm -rf -- "$MEDIA_DIR"
      exit 0
    fi
    log "RESUME_FINISH failed; claim kept for safe recovery"
    exit 1
  fi
fi

if [ "$MODE" = "auto" ]; then
  FAIR_WINDOW_STATE="$(fair_window_state_path "$BASE" "$SLOT")"
  if [ -f "$FAIR_WINDOW_STATE" ]; then
    # A successfully completed fill gets one new-first attempt in the next
    # unclaimed round. If new cannot claim, the normal fallback remains fill.
    LANES_ORDER="new fill upgrade"
    FAIR_NEW_FIRST=1
  else
    LANES_ORDER="$("$VENV" "$POLICY" next 2>/dev/null || echo new)"
    FAIR_NEW_FIRST=0
  fi
  # 2026-11-19（E183）：policy.next 返回的是**全局**推荐窗口（当前固定两格 new/fill），
  # 四条 lane 拿到同一份候选 → 前两条被别人 claim 走后，剩下的一律 LANE_BUSY → IDLE_NO_JOB。
  # 实测 slot2 连续 1389 次重启全是 `LANE_BUSY lane=new/fill` 后 exit 0。
  #
  # 但 upgrade **暂时不能**放进兜底：实测启用后第一条 upgrade claim 就卡死在收尾——
  # `verify_upgrade_emby()` 要求 `len(matching)==1 且 old 消失`，而本项目按
  # 「多版本共存、不删旧文件」执行，新旧两个文件同时在 Emby 里就是 2 条，永远不可能收敛。
  # 等收尾判据支持多版本（或多版本命名被 Emby 合并成单条）后再打开。
  for _L in new fill; do
    case " $LANES_ORDER " in *" $_L "*) ;; *) LANES_ORDER="$LANES_ORDER $_L" ;; esac
  done
else
  # 2026-11-17（E163）：**固定车道的 runner 在 NOJOB 之后必须能换道，不能空转。**
  #
  # 事故形状：slot4 用 LANE=fill 固定，而 fill 队列只有 12 条、大部分集已冷却 →
  # 实测今日 24 次 `NOJOB lane=fill`，每 15.5 分钟一次（03:44→06:04 连续），
  # 这一条 lane 整天基本在 IDLE_NO_JOB；同时 upgrade 队列压着 2000 条、
  # new 队列实际待扫 2706 条。五条 lane 里白扔一条 ≈ 20% 产能。
  #
  # 原因不是「fill 没事干」这件事本身，而是 `LANES_ORDER="$MODE"` 把这个事实
  # 变成了「这条 lane 不许干别的」。固定车道的**优先级**要保留（fill 永远先试
  # fill），但**独占性**没有理由 —— claim 是全局加锁的，多条 lane 抢同一队列
  # 不会重复领片（同一 state_key 只能被一个 claim 拿走）。
  LANES_ORDER="$MODE"
  for L in upgrade new fill; do
    [ "$L" = "$MODE" ] && continue
    LANES_ORDER="$LANES_ORDER $L"
  done
fi
# 2026-11-22: PC lane 只做升级画质/补集，不上新（用户口径）
if [ "$EMBYTG_NO_NEW" = "1" ] && [ "$SLOT" != "1" ] && [ "$SLOT" != "2" ]; then
  _keep=""
  for _l in $LANES_ORDER; do [ "$_l" = "new" ] || _keep="$_keep $_l"; done
  LANES_ORDER="${_keep# }"
fi
log "START mode=$MODE candidates=$LANES_ORDER"

# 2026-11-19（E182）：**上传断流闸门**，必须在领 claim 之前问。
# 03:42–05:41 那两小时：每条 claim 都先把整集从源站下完（配额硬顶），
# 上传 100% 零进展失败 → 释放 → 下一条 lane 再领一集。产出 0，白烧 ~12GB 配额。
# 判据只看「零进展失败的连续次数 + 涉及几条 lane」，不预测速度（速度是噪声：
# 同一账号 03:44 是 0.12MB/s、05:41 是 6MB/s）。
# 关掉：TG_UPLOAD_BREAKER=0（记账照旧）。
if [ "${TG_UPLOAD_BREAKER:-1}" != "0" ] && [ -f "$PIPELINE_DIR/upload_health.py" ]; then
  UB_JSON="$("$SYSPY" "$PIPELINE_DIR/upload_health.py" --gate --slot "$SLOT" 2>>"$BASE/logs/upload_health.err")"
  UB_RC=$?
  if [ "$UB_RC" = "75" ]; then
    UB_WAIT=$(printf '%s' "$UB_JSON" | sed -n 's/.*"wait_sec": *\([0-9]*\).*/\1/p' | head -1)
    case "$UB_WAIT" in ''|*[!0-9]*) UB_WAIT=600 ;; esac
    [ "$UB_WAIT" -lt 30 ] && UB_WAIT=30
    [ "$UB_WAIT" -gt 600 ] && UB_WAIT=600
    log "UPLOAD_HOLD slot=$SLOT wait=${UB_WAIT}s $UB_JSON"
    sleep "$UB_WAIT"
    exit 0
  fi
fi

# Playback priority gate: do not claim a new upload while a fresh, unpaused
# Emby session is actively playing. Existing pc_upload workers are never killed.
# The helper fails open on API errors, and rc=75 reuses the normal hold/retry path.
if [ "${TG_PLAYBACK_GATE:-1}" != "0" ] && [ -f "$PIPELINE_DIR/playback_upload_gate.py" ]; then
  PB_JSON="$("$SYSPY" "$PIPELINE_DIR/playback_upload_gate.py" --json 2>>"$BASE/logs/playback_gate.err")"
  PB_RC=$?
  if [ "$PB_RC" = "75" ]; then
    PB_WAIT=$(printf '%s' "$PB_JSON" | sed -n 's/.*"wait_sec": *\([0-9]*\).*/\1/p' | head -1)
    case "$PB_WAIT" in ''|*[!0-9]*) PB_WAIT=45 ;; esac
    [ "$PB_WAIT" -lt 30 ] && PB_WAIT=30
    [ "$PB_WAIT" -gt 120 ] && PB_WAIT=120
    log "PLAYBACK_HOLD slot=$SLOT wait=${PB_WAIT}s $PB_JSON"
    sleep "$PB_WAIT"
    exit 0
  fi
fi

SELECTED=0
BUDGET_PAUSE=0
BUDGET_WAIT=600
# 2027-01-02（E7xx）：凭据租约 / 预约旗被别的活进程占着（换片 pc_upload、夜窗预约）
# → 不领活。否则照领 → 下完 1~2GB → 上传口才被 SESSION_LEASED_ELSEWHERE 打回 rc=9
# （slot2 实测 11 次白下载 + claim_no_done P1 每 ~4 分钟一次）。等释放再领。
if [ "${EMBYTG_CRED_LEASE_GATE:-1}" != "0" ] && [ -f "$PIPELINE_DIR/slot_lease.py" ]; then
  LEASE_BUSY="$(ssh_o "cd /opt/embytg/pipeline && python3 slot_lease.py busy --slot $SLOT" 2>>"$BASE/logs/lease_gate.err")"
  if [ -n "$LEASE_BUSY" ]; then
    log "CRED_LEASE_BUSY slot=$SLOT holder=$LEASE_BUSY; 不领活，等释放"
    sleep "${EMBYTG_CRED_LEASE_WAIT:-60}"
    exit 0
  fi
fi
for L in $LANES_ORDER; do
  # Recheck immediately before each claim to close the race where playback
  # starts after the runner-level gate but before a later lane is selected.
  # This only stops new claims and never interrupts an existing upload.
  if [ "${TG_PLAYBACK_GATE:-1}" != "0" ] && [ -f "$PIPELINE_DIR/playback_upload_gate.py" ]; then
    PB_JSON="$("$SYSPY" "$PIPELINE_DIR/playback_upload_gate.py" --json 2>>"$BASE/logs/playback_gate.err")"
    PB_RC=$?
    if [ "$PB_RC" = "75" ]; then
      PB_WAIT=$(printf '%s' "$PB_JSON" | sed -n 's/.*"wait_sec": *\([0-9]*\).*/\1/p' | head -1)
      case "$PB_WAIT" in ''|*[!0-9]*) PB_WAIT=45 ;; esac
      [ "$PB_WAIT" -lt 30 ] && PB_WAIT=30
      [ "$PB_WAIT" -gt 120 ] && PB_WAIT=120
      log "PLAYBACK_HOLD_BEFORE_CLAIM lane=$L slot=$SLOT wait=${PB_WAIT}s $PB_JSON"
      sleep "$PB_WAIT"
      exit 0
    fi
  fi
  RUN_KEY="$(date -u +%Y%m%d_%H%M%S)-slot${SLOT}-${L}-$(openssl rand -hex 3)"
  RUN_KEYS+=("$RUN_KEY")
  # 2026-12-12（E146 收口）：**外部执行方（PC）必须把心跳写到控制面。**
  # 控制面只认 /opt/embytg-runner/run/<run_id>.hb；本机心跳控制面看不见。
  # 没有它时，claim 只能在 150 分钟硬超时后被回收 —— 超长活单会被误杀。
  # 口径与云端 run_one.sh 一致：本地心跳（flock 绑父进程）+ 控制面心跳（ssh_o）。
  if [ -n "${RUN_HB_PID:-}" ]; then
    kill "$RUN_HB_PID" 2>/dev/null || true
    rm -f "$BASE/run/${RUN_HB_KEY:-}.hb" 2>/dev/null || true
  fi
  if [ -n "${RUN_HB_REMOTE_PID:-}" ]; then
    kill "$RUN_HB_REMOTE_PID" 2>/dev/null || true
    RUN_HB_REMOTE_PID=""
  fi
  RUN_HB_KEY="$RUN_KEY"
  mkdir -p "$BASE/run"
  ALIVE="$BASE/run/$RUN_KEY.alive"
  : >"$ALIVE" 2>/dev/null || true
  exec 7>&- 2>/dev/null || true
  exec 7>"$ALIVE" 2>/dev/null || true
  flock -n 7 2>/dev/null || true
  ( exec 9>&- 8>&- 7>&-
    exec 6>"$ALIVE" 2>/dev/null || exit 0
    while :; do
      if flock -n 6 2>/dev/null; then          # 拿到锁 = 父进程已不在
        rm -f "$BASE/run/$RUN_KEY.hb" "$ALIVE" 2>/dev/null
        exit 0
      fi
      date +%s >"$BASE/run/$RUN_KEY.hb" 2>/dev/null || break
      sleep 30
    done
    rm -f "$BASE/run/$RUN_KEY.hb" 2>/dev/null ) &
  RUN_HB_PID=$!
  ( exec 9>&- 8>&- 7>&-
    exec 6>"$ALIVE" 2>/dev/null || exit 0
    while :; do
      if flock -n 6 2>/dev/null; then          # 父进程没了就停
        ssh_o "rm -f /opt/embytg-runner/run/$RUN_KEY.hb" >/dev/null 2>&1
        exit 0
      fi
      ssh_o "mkdir -p /opt/embytg-runner/run && date +%s > /opt/embytg-runner/run/$RUN_KEY.hb" >/dev/null 2>&1
      sleep 60
    done ) &
  RUN_HB_REMOTE_PID=$!
  RUN_HB_PIDS+=("$RUN_HB_PID")
  WORK="$BASE/work/$RUN_KEY"
  JOB="$WORK/job.json"
  mkdir -p "$WORK"
  MAX_ATTEMPTS=8
  # New-series discovery is a slow source search. Keep its per-round budget
  # small so a discovery scan cannot hold a TG session while fill waits for it;
  # fill remains at 120 bounded attempts and gets the next round quickly.
  [ "$L" = "new" ] && MAX_ATTEMPTS="${EMBYTG_NEW_MAX_ATTEMPTS:-8}"
  [ "$L" = "new2" ] && MAX_ATTEMPTS="${EMBYTG_NEW_MAX_ATTEMPTS:-8}"
  [ "$L" = "new3" ] && MAX_ATTEMPTS="${EMBYTG_NEW_MAX_ATTEMPTS:-8}"
  [ "$L" = "new4" ] && MAX_ATTEMPTS="${EMBYTG_NEW_MAX_ATTEMPTS:-8}"
  [ "$L" = "new5" ] && MAX_ATTEMPTS="${EMBYTG_NEW_MAX_ATTEMPTS:-8}"
  [ "$L" = "fill" ] && MAX_ATTEMPTS="${EMBYTG_FILL_MAX_ATTEMPTS:-120}"
  if [ "$L" = "fill" ] && [ "$SLOT" = "1" ]; then
    # Slot1 repeatedly exhausted 120 candidates while the queue still had
    # unscanned non-cooled work; use a larger bounded sweep for this lane.
    MAX_ATTEMPTS="${EMBYTG_IDLE_FILL_SCAN_ATTEMPTS:-240}"
  fi
  if [ "$SLOT" = "2" ] && [ "$L" = "fill" ]; then
    # Slot2 is rate-limited to 0.15GB uploads; scanning the regular 0.25GB
    # floor can never produce work and holds the shared fill lock for minutes.
    export EMBYTG_MIN_VIABLE_JOB_GB=0.05
    MAX_ATTEMPTS="${EMBYTG_SLOT2_FILL_MAX_ATTEMPTS:-240}"
  fi
  [ "$L" = "upgrade2" ] && MAX_ATTEMPTS=300
  SOURCE_ARG=""
  [ -n "$SOURCE_ALLOW" ] && SOURCE_ARG="--source-allow '$SOURCE_ALLOW'"
  # Tell the control-plane selector which complete files are already staged
  # on this runner.  Without this listing, ready_fill downloads are invisible
  # to gha_next3 and a slot can claim an unrelated episode, then sit in
  # "waiting for source" while a usable local file is idle in _keep.
  KEEP_ARG=""
  if [ -d "$KEEP_DIR" ]; then
    KEEP_B64=$($VENV - "$KEEP_DIR" <<'PYKEEP'
import base64, os, sys
root = sys.argv[1]
rows = []
for name in sorted(os.listdir(root)):
    path = os.path.join(root, name)
    try:
        if os.path.isfile(path):
            rows.append(f"{name}\t{os.path.getsize(path)}")
    except OSError:
        pass
if rows:
    print(base64.b64encode(("\n".join(rows) + "\n").encode()).decode())
PYKEEP
    )
    if [ -n "$KEEP_B64" ]; then
      # Keep the encoded listing inside one shell argument even when the
      # buffer grows to several files.  Base64 itself has no single quotes,
      # but escape defensively before embedding it in the remote command.
      KEEP_SAFE=$(printf '%s' "$KEEP_B64" | sed "s/'/'\\\''/g")
      KEEP_ARG="--keep-b64 '$KEEP_SAFE'"
    fi
  fi
  # 2026-11-16（E148/E151）：**日字节预算 + 匀速闸门**。
  # 必须在领 claim 之前问：超速就等、预算见底就停 —— 不要「先领再挂着」，
  # 那会让 claim_reap 把正常节流误判成僵尸 claim（判据是「有 claim 无进程」）。
  # 闸门是全局的（四个 lane 共用同一个 pace），所以这里只按 lane 的优先级放行。
  if [ "${TG_BUDGET_GATE:-1}" != "0" ]; then
    GATE_OUT="$("$VENV" "$BASE/budget_gate.py" --lane "$L" 2>>"$BASE/logs/budget_gate.err")"
    GATE_RC=$?
    if [ "$GATE_RC" != "0" ]; then
      BUDGET_PAUSE=1
      BUDGET_WAIT=$(printf '%s' "$GATE_OUT" | sed -n 's/.*"wait_sec": *\([0-9]*\).*/\1/p' | head -1)
      BUDGET_REASON=$(printf '%s' "$GATE_OUT" | sed -n 's/.*"reason": *"\([^"]*\)".*/\1/p' | head -1)
      case "$BUDGET_WAIT" in ''|*[!0-9]*) BUDGET_WAIT=600 ;; esac
      [ "$BUDGET_WAIT" -lt 60 ] && BUDGET_WAIT=60
      log "BUDGET_WAIT lane=$L rc=$GATE_RC reason=${BUDGET_REASON:-unknown} wait=${BUDGET_WAIT}s $GATE_OUT"
      break
    fi
  fi
  if ! ssh_o "cd /opt/embytg/pipeline && EMBYTG_MIN_VIABLE_JOB_GB=${EMBYTG_MIN_VIABLE_JOB_GB:-0.25} EMBYTG_EXTERNAL=$EXTERNAL_CLAIM EMBYTG_WORKER='$WORKER_ID' EMBYTG_RUN_SLOT=$SLOT GHA_SWEEP_MAX_ATTEMPTS=$MAX_ATTEMPTS python3 gha_next3.py --lane '$L' --run-id '$RUN_KEY' --max-attempts $MAX_ATTEMPTS --max-active $MAX_ACTIVE --lock-wait ${EMBYTG_SELECTOR_LOCK_WAIT:-45} $SOURCE_ARG $KEEP_ARG" >"$JOB" 2>"$WORK/next.err"; then
    if [ "$L" = "new" ] && [ "${FAIR_NEW_FIRST:-0}" = "1" ]; then
      fair_window_consume_new "$BASE" "$SLOT" || true
      FAIR_NEW_FIRST=0
    fi
    log "CLAIM_TRANSPORT_FAILED lane=$L"
    sleep 2
    if ! ssh_o "pgrep -af 'gha_next3.py.*$RUN_KEY' >/dev/null 2>&1"; then
      cancel_claim claim_transport_failed
    else
      log "CLAIM_TRANSPORT_STILL_RUNNING run=$RUN_KEY"
    fi
    ERRORS=1
    continue
  fi
  JOB_JSON="$(json_last "$JOB" 2>/dev/null || echo '{}')"
  OK=$($VENV -c 'import json,sys; print(1 if json.loads(sys.argv[1]).get("ok") else 0)' "$JOB_JSON" 2>/dev/null || echo 0)
  if [ "$OK" = "1" ]; then
    if [ "$L" = "new" ] && [ "${FAIR_NEW_FIRST:-0}" = "1" ]; then
      fair_window_consume_new "$BASE" "$SLOT" || true
      FAIR_NEW_FIRST=0
    fi
    # 2026-11-15：**job.json 必须只留一条对象。**
    # gha_next3 在扫描闸门重试时先 emit 一条 {"scan_gate_retry": ...} 再 emit 真正的 job，
    # 直接重定向到 job.json 就是两行 JSON —— 下游 gha_download.py 用 json.load()
    # 读它会抛 `Extra data: line 2 column 1`，表现为「刚 CLAIMED 就 DOWNLOAD failed rc=1」，
    # 而 claim 随即被取消，白跑一轮（实测 slot2 龙珠超 E3）。
    printf '%s\n' "$JOB_JSON" >"$JOB"
    CLAIM_ACTIVE=1
    SELECTED=1
    ACTIVE_LANE="$L"
    SUMMARY=$($VENV -c 'import json,sys; d=json.loads(sys.argv[1])["job"]; print("%s S%02dE%02d %s %s" % (d.get("series"), int(d.get("season",0)), int(d.get("ep",0)), d.get("quality"), d.get("lane")))' "$JOB_JSON" 2>/dev/null || echo claimed)
    log "CLAIMED $SUMMARY"
    break
  fi
  REASON=$($VENV -c 'import json,sys; d=json.loads(sys.argv[1]); print(d.get("reason") or d.get("error") or "no_job")' "$JOB_JSON" 2>/dev/null || echo bad_json)
  if [ "$L" = "new" ] && [ "${FAIR_NEW_FIRST:-0}" = "1" ]; then
    fair_window_consume_new "$BASE" "$SLOT" || true
    FAIR_NEW_FIRST=0
  fi
  if [ "$L" != "upgrade2" ]; then
    policy note --lane "$(policy_lane "$L")" --result "$REASON"
  fi
  case "$REASON" in
    lane_done)
      log "LANE_DONE lane=$L reason=$REASON"
      ;;
    empty_queue)
      log "QUEUE_EMPTY lane=$L"
      ;;
    no_queue)
      log "LANE_NO_QUEUE lane=$L"
      ERRORS=1
      ;;
    paused)
      log "GLOBAL_STOP lane=$L reason=$REASON"
      PAUSED=1
      break
      ;;
    claimed)
      log "LANE_BUSY lane=$L"
      ;;
    busy|autoingest_busy)
      if [ "$REASON" = "busy" ]; then
        log "BACKPRESSURE lane=$L reason=busy; short retry"
      else
        log "GLOBAL_STOP lane=$L reason=$REASON"
        ERRORS=1
        break
      fi
      ;;
    max_active)
      log "CAPACITY_FULL lane=$L active=$($VENV -c 'import json,sys; print(json.load(open(sys.argv[1],encoding="utf-8")).get("active","?"))' "$JOB" 2>/dev/null || echo ?)"
      CAPACITY=1
      break
      ;;
    no_job)
      log "NOJOB lane=$L reason=$REASON"
      ;;
    scan_pending)
      # A sweep can legitimately stop after its bounded scan while the queue
      # still has candidates.  Treat it as a short retry condition instead of
      # IDLE_WITH_ERRORS: exiting makes the outer supervisor restart the whole
      # runner and repeatedly pay startup/SSH/scan costs without increasing
      # throughput.
      log "SCAN_PENDING lane=$L reason=$REASON; short retry"
      # Fill is the primary lane.  Once its bounded sweep is still pending,
      # continuing into upgrade/new in this same round lets long source scans
      # occupy the shared source selectors while fill has not had a chance to
      # retry.  End this round and let runner_loop retry fill shortly.
      if [ "$L" = "fill" ]; then
        # Keep this runner productive: fill can be pending while upgrade/new
        # still has claimable work. Retry fill on the next round without
        # abandoning the other lanes in this round.
        log "SCAN_PENDING_FILL_CONTINUE remaining_lanes_skipped=0"
        continue
      fi
      ;;
    session_too_slow|source_budget|worker_probation)
      # Expected back-pressure states.  They mean this slot should retry
      # later, not that the runner process failed.  Treating them as errors
      # made slow slot2 exit on every scan and restart from scratch, wasting
      # the next scan window and keeping the lane visibly idle.
      log "BACKPRESSURE lane=$L reason=$REASON; retry without error"
      ;;
    *)
      log "NOJOB lane=$L reason=$REASON"
      ERRORS=1
      ;;
  esac
done

if [ "$MODE" = "auto" ]; then
  policy advance
fi

if [ "$SELECTED" != "1" ]; then
  # 预算闸门要求等待：直接按闸门给的秒数睡，别落进「no_job 睡 180/900」那套
  # —— 那会把节流周期和预算节奏错开，等回来时窗口已经又被打满。
  if [ "$BUDGET_PAUSE" = "1" ]; then
    log "IDLE_BUDGET_PAUSE wait=${BUDGET_WAIT}s"
    sleep "$BUDGET_WAIT"
    exit 0
  fi
  if [ "$PAUSED" = "1" ]; then
    log "IDLE_PAUSED"
    exit 0
  fi
  if [ "$MODE" = "new" ] || [ "$MODE" = "new2" ] || [ "$MODE" = "new3" ] || [ "$MODE" = "new4" ] || [ "$MODE" = "new5" ] || [ "$MODE" = "fill" ]; then
    log "IDLE_NO_JOB"
    # 2026-11-14：按**原因**决定睡多久，不要一律 600 秒。
    # 实测：配额节流（source_budget）时 lane 拿 NOJOB，然后睡 600 秒 ——
    # 10 分钟后才重试，直接错过两个节流槽位（槽宽 5 分钟），
    # 节流器「按槽放行」的设计被这个 sleep 完全架空。
    # source_budget 是可恢复的短暂状态，60 秒后重试即可；
    # 真正的"没活可干"（no_job / 队列空）才值得睡久一点。
    if [ "$CAPACITY" = "1" ]; then
      sleep 20
    elif [ "$REASON" = "scan_pending" ]; then
      # A bounded candidate sweep found no claim yet; keep retry cadence short.
      log "IDLE_SCAN_PENDING wait=30s"
      sleep 30
    elif [ "$REASON" = "no_session" ]; then
      # Session leases/cooling are transient. Recheck without waiting a full no-job interval.
      log "IDLE_NO_SESSION wait=120s"
      sleep 120
    elif [ "$REASON" = "session_too_slow" ] && [ "$SLOT" = "2" ]; then
      # Telegram rate-limits slot2. Avoid restarting it every minute while
      # the session is cooling down and paying the full scan/SSH startup cost.
      sleep $((120 + RANDOM % 120))
    elif [ "$REASON" = "source_budget" ]; then
      # 2026-11-14：**必须加抖动**。
      # 原来固定 sleep 60，而节流器的槽位周期也是整数分钟 ——
      # 固定重试周期会与槽位**阶段锁定**：要么每次都撞开放，
      # 要么每次都撞关闭（实测连续 40 分钟 0 集就是这么来的）。
      # 60~119 秒随机，几轮内就会错开。
      sleep $((60 + RANDOM % 60))
    else
      if [ "$IDLE_NOJOB_SEC" -gt 0 ]; then
        log "IDLE_BACKOFF wait=${IDLE_NOJOB_SEC}s reason=${REASON:-no_job}"
        sleep "$IDLE_NOJOB_SEC"
        exit 0
      fi
      # 2026-11-14：原来这里写的是
      #   elif [ "$MODE" = "new" ] || [ "new3" ] || [ "new4" ] || [ "new5" ]; then sleep 600
      #   else sleep 900
      # **漏了 new2** —— 而 new2 正是 Oracle 本机这条 lane，于是它每次都掉进
      # else 空等 900 秒（15 分钟）。这是"列表式匹配漏一项"的经典写法，
      # 每加一条 lane 就得记得改这里。
      # 改成 case 前缀匹配，new/new2/new3/new4/new5 一次覆盖；
      # 且 no_job 多半是临时状态（series_active / cooldown），180 秒就够。
      case "$MODE" in
        new|new2|new3|new4|new5|fill) sleep "${EMBYTG_IDLE_NOJOB_SEC:-180}" ;;
        *) sleep "${EMBYTG_IDLE_NOJOB_SEC:-180}" ;;
      esac
    fi
    exit 0
  fi
  if [ "$MODE" = "upgrade2" ]; then
    log "IDLE_NO_JOB"
    [ "$CAPACITY" = "1" ] && sleep 20 || sleep 60
    exit 0
  fi
  if [ "$ERRORS" = "1" ]; then
    log "IDLE_WITH_ERRORS"
    exit 1
  fi
  log "IDLE_NO_JOB"
  exit 0
fi

JOB_BYTES=$($VENV -c 'import json,sys; d=json.load(open(sys.argv[1],encoding="utf-8")); print(int((d.get("job") or d).get("size") or 0))' "$JOB" 2>/dev/null || echo 0)
FREE_KB=$(df -Pk "$BASE" | awk 'NR==2 {print $4}')
FREE_KB="${FREE_KB:-0}"
NEED_KB=$(( JOB_BYTES / 1024 + 8 * 1024 * 1024 ))
if [ "$FREE_KB" -lt "$NEED_KB" ]; then
  log "DISK_GUARD free=$((FREE_KB / 1024 / 1024))GiB need=$((NEED_KB / 1024 / 1024))GiB"
  cancel_claim disk_guard
  CLAIM_ACTIVE=0
  exit 1
fi

rm -rf -- "$MEDIA_DIR"
mkdir -p "$MEDIA_DIR"
RESUME_ARGS="--resume"
UPLOAD_LEDGER="$BASE/logs/uploaded_names.txt"
MEDIA_NAME=$($VENV -c 'import json,sys; d=json.load(open(sys.argv[1],encoding="utf-8")); print((d.get("job") if d.get("ok") else d).get("name") or "")' "$JOB" 2>/dev/null || echo "")
if [ -n "$MEDIA_NAME" ] && [ -f "$KEEP_DIR/$MEDIA_NAME" ]; then
  # E157：上传失败留下的源文件按 name+size 命中就硬链接回来，
  # gha_download.py 的「本地完整文件已存在」分支会直接跳过下载（省源站配额）。
  EXPECT_SIZE=$($VENV -c 'import json,sys; d=json.load(open(sys.argv[1],encoding="utf-8")); j=d.get("job") if d.get("ok") else d; print(int(j.get("size") or 0))' "$JOB" 2>/dev/null || echo 0)
  HAVE_SIZE=$(stat -c %s "$KEEP_DIR/$MEDIA_NAME" 2>/dev/null || echo 0)
  if [ "${EXPECT_SIZE:-0}" != "0" ] && [ "$HAVE_SIZE" = "$EXPECT_SIZE" ]; then
    ln -f "$KEEP_DIR/$MEDIA_NAME" "$MEDIA_DIR/$MEDIA_NAME" 2>/dev/null || cp -f "$KEEP_DIR/$MEDIA_NAME" "$MEDIA_DIR/$MEDIA_NAME"
    log "KEEP_HIT name=$MEDIA_NAME bytes=$HAVE_SIZE (skip source download)"
  else
    log "KEEP_SIZE_MISMATCH name=$MEDIA_NAME keep=$HAVE_SIZE expect=${EXPECT_SIZE:-0}"
  fi
fi
if [ "${TG_RESUME_SCAN_MODE:-strict}" = "skip" ]; then
  # Bot 会话没有 GetHistory 权限，无法做断点扫描。只允许“本机从未上传过
  # 这个名字”的新任务跳过扫描；台账命中说明可能有半成品分片，必须交给
  # 有用户会话的数据面（PC/韩国）处理，避免重复占 TG 配额。
  if [ -n "$MEDIA_NAME" ] && grep -Fxq -- "$MEDIA_NAME" "$UPLOAD_LEDGER" 2>/dev/null; then
    log "RESUME_SCAN_REQUIRED name=$MEDIA_NAME (ledger hit; needs user session)"
    cancel_claim resume_scan_needs_user_session
    CLAIM_ACTIVE=0
    exit 1
  fi
  RESUME_ARGS="--resume --skip-resume-scan"
  log "RESUME_SCAN_SKIP name=$MEDIA_NAME (bot session, fresh name)"
fi
# Lifecycle can race with claim cleanup (especially external ready_fill/old selectors).
# A clear Inactive run must stop before download; otherwise the same _keep file is
# reclaimed in a tight loop and wastes a whole slot.
task_gate download
REPORT_DOWNLOADING_OUT=""
if ! REPORT_DOWNLOADING_OUT=$(ssh_o "cd /opt/embytg/pipeline && python3 platform_ops.py report '$RUN_KEY' downloading" 2>&1); then
  printf '%s\\n' "$REPORT_DOWNLOADING_OUT" >>"$WORK/next.err"
  if printf '%s' "$REPORT_DOWNLOADING_OUT" | grep -Eqi 'Inactive run|BadTransition'; then
    log "INACTIVE_RUN run=$RUN_KEY name=$MEDIA_NAME"
    # Keep one retry for a transient lifecycle race. If the same bytes hit
    # the same inactive-run condition twice, use existing KEEP_DROP policy.
    _inactive_key=$(printf '%s\\t%s\\n' "$MEDIA_NAME" "$HAVE_SIZE" | sha256sum | awk '{print $1}')
    _inactive_mark="$BASE/run/.inactive_keep.$_inactive_key"
    mkdir -p "$BASE/run"
    if [ -n "$MEDIA_NAME" ] && [ -f "$KEEP_DIR/$MEDIA_NAME" ] && [ -f "$_inactive_mark" ]; then
      rm -f -- "$KEEP_DIR/$MEDIA_NAME" "$_inactive_mark"
      log "KEEP_DROP name=$MEDIA_NAME (same bytes inactive-run twice)"
    elif [ -n "$MEDIA_NAME" ] && [ -f "$KEEP_DIR/$MEDIA_NAME" ]; then
      : >"$_inactive_mark"
      log "KEEP_INACTIVE_BACKOFF name=$MEDIA_NAME (first inactive-run)"
    fi
    cancel_claim inactive_run
    CLAIM_ACTIVE=0
    exit 0
  fi
  log "PLATFORM_FAILED_REPORT downloading; proceeding"
fi

timeout "$TG_DOWNLOAD_TIMEOUT" "$VENV" "$BASE/gha_download.py" --job "$JOB" --out-dir "$MEDIA_DIR" $RESUME_ARGS --chunk-mib 128 >"$WORK/download.log" 2>&1
DOWNLOAD_RC=$?
if [ "$DOWNLOAD_RC" -ne 0 ]; then
  if [ "$DOWNLOAD_RC" -eq 3 ] || [ "$DOWNLOAD_RC" -eq 124 ]; then
    log "DOWNLOAD too slow; see $WORK/download.log"
    cancel_claim source_too_slow --source-failed
  elif [ "$DOWNLOAD_RC" -eq 4 ]; then
    log "DOWNLOAD resume scan failed; see $WORK/download.log"
    cancel_claim resume_scan_failed
  elif [ "$DOWNLOAD_RC" -eq 5 ]; then
    log "DOWNLOAD rejected by real-quality probe; see $WORK/download.log"
    cancel_claim quality_rejected
  elif [ "$DOWNLOAD_RC" -eq 7 ]; then
    # E581：源站限流/拒绝/5xx（403/429/522…）—— 源**暂时**没供上，文件在。
    # 罚源退避（它确实没给），但**不许**把这一集当「缺片」冻 1~30 天。
    # E691：reason 必须以 download_throttled 开头，才会按「出口」记冷却
    # （node2 出口被 403 不连累本机；否则每次重写 run_one 都可能丢掉本分支）。
    log "DOWNLOAD throttled/refused by source (transient); see $WORK/download.log"
    cancel_claim download_throttled --source-failed
  elif [ "$DOWNLOAD_RC" -eq 8 ] || [ "$DOWNLOAD_RC" -ge 125 ]; then
    # E581：连接/本地异常（超时/断连/磁盘）—— 我方问题，连源都不罚
    log "DOWNLOAD transport/local failure (ours); see $WORK/download.log"
    cancel_claim download_failed_ours
  else
    log "DOWNLOAD failed rc=$DOWNLOAD_RC; see $WORK/download.log"
    cancel_claim source_download_failed --source-failed
  fi
  CLAIM_ACTIVE=0
  exit 1
fi

# Download has completed and the local media file is ready. Publish the
# upload phase before starting Telegram workers so remote node cards do not
# remain stuck at “获取来源（下载中）” for the whole upload.
task_gate upload
ssh_o "cd /opt/embytg/pipeline && python3 platform_ops.py report '$RUN_KEY' uploading" >>"$WORK/next.err" 2>&1 || log "PLATFORM_UPLOAD_REPORT_FAILED run=$RUN_KEY"
# Keep the latest execution phase fresh for the task center during long uploads.
# The first report above is immediate; this loop repeats it every two minutes
# and is stopped by cleanup() as soon as the run exits.
start_upload_observation() {
  local _obs_run="$RUN_KEY" _obs_sec="${EMBYTG_UPLOAD_OBSERVATION_SEC:-120}"
  upload_progress_json() {
    "$VENV" - "$JOB" "$WORK/upload.log" <<'PYPROG'
import json,re,sys
try:
    payload=json.load(open(sys.argv[1],encoding="utf-8")); job=payload.get("job") if isinstance(payload,dict) else {}
    total=int((job or {}).get("size") or 0)
except Exception: total=0
parts={}; speed=0.0
try:
    text=open(sys.argv[2],encoding="utf-8",errors="replace").read()[-262144:]
    for m in re.finditer(r"OK\s+区段\s+(\d+)\s*/\s*(\d+).*?\s([\d.]+)\s*MB",text): parts[int(m.group(1))]=float(m.group(3))
    rates=re.findall(r"累计\s+([\d.]+)\s+MB/s",text)
    if rates: speed=float(rates[-1])
except Exception: pass
done=int(sum(parts.values())*1000000)
if total<=0: total=done
eta=int((total-done)/1000000/speed) if speed>0 and done<total else None
print(json.dumps({"phase":"uploading","label":"上传中","done":done,"total":total,"speed":speed,"eta":eta},ensure_ascii=False))
PYPROG
  }
  case "$_obs_sec" in ''|*[!0-9]*) _obs_sec=120 ;; esac
  (
    while :; do
      sleep "$_obs_sec" || exit 0
      [ -n "$_obs_run" ] || exit 0
      _prog=$(upload_progress_json 2>/dev/null || true)
      if [ -n "$_prog" ]; then
        ssh_o "cd /opt/embytg/pipeline && python3 platform_ops.py report '$_obs_run' uploading '$_prog'" >>"$WORK/next.err" 2>&1 || true
      else
        ssh_o "cd /opt/embytg/pipeline && python3 platform_ops.py report '$_obs_run' uploading" >>"$WORK/next.err" 2>&1 || true
      fi
    done
  ) &
  UPLOAD_OBS_PID=$!
}
start_upload_observation
UPLOAD_OK=0
: >"$WORK/upload.log"
UP_BYTES=0
if [ -n "${MEDIA_NAME:-}" ] && [ -f "$MEDIA_DIR/$MEDIA_NAME" ]; then
  UP_BYTES=$(stat -c %s "$MEDIA_DIR/$MEDIA_NAME" 2>/dev/null || echo 0)
fi
for attempt in 1 2; do
  printf '\n=== upload attempt %s ===\n' "$attempt" >>"$WORK/upload.log"
  [ "$attempt" -gt 1 ] && task_gate retry
  timeout "$UPLOAD_OUTER_TIMEOUT" "$VENV" "$BASE/gha_upload.py" --job "$JOB" --media-dir "$MEDIA_DIR" --manifest-out "$WORK/manifest.path" >>"$WORK/upload.log" 2>&1
  UPLOAD_RC=$?
  if [ "$UPLOAD_RC" -eq 0 ]; then
    UPLOAD_OK=1
    break
  fi
  log "UPLOAD attempt $attempt failed rc=$UPLOAD_RC; resuming from manifest"
  # E164：两种情况重试第二次没有意义，直接走失败收尾（claim 释放、文件留 _keep）：
  #   rc=6 零进展：一个分片都没落地（实测两次 attempt 结果完全相同，白占 30 分钟）
  #   rc=3 QuotaRest：TG 要求按秒休息，立刻重试只会再撞一次额度
  # 关掉本策略：TG_UPLOAD_SKIP_RETRY_ZERO_PARTS=0
  if [ "${TG_UPLOAD_SKIP_RETRY_ZERO_PARTS:-1}" = "1" ] && { [ "$UPLOAD_RC" -eq 6 ] || [ "$UPLOAD_RC" -eq 3 ]; }; then
    log "UPLOAD_SKIP_RETRY rc=$UPLOAD_RC（零进展/额度休息）；不再重试，文件留给下一次 claim 复用"
    break
  fi
  [ "$attempt" -eq 1 ] && sleep 15
done
# E182：把上传结果记进台账（断流闸门的唯一输入）。成功/失败都要记，
# 否则闸门只看得到失败、看不到恢复，会一直按着不放。
if [ "$UPLOAD_OK" = "1" ]; then
  "$SYSPY" "$PIPELINE_DIR/upload_health.py" --record ok --rc 0 --bytes "$UP_BYTES" \
    --claim "$RUN_KEY" --lane "${ACTIVE_LANE:-$MODE}" --err="" \
    >>"$BASE/logs/upload_health.err" 2>&1 || true
fi
if [ "$UPLOAD_OK" != "1" ]; then
  log "UPLOAD failed after retry; see $WORK/upload.log"
  UP_ERR=$(grep -a -E "SESSION_LEASED_ELSEWHERE|SESSION_LEASE_DENIED|ZERO_PROGRESS|worker 超时|FloodWait|RPC 超时|QuotaRest|no manifest" "$WORK/upload.log" \
            | tail -1 | tr -d '\r' | cut -c1-180)
  case "$UP_ERR" in
    *SESSION_LEASED_ELSEWHERE*) UP_ERR=upload_preflight_session_conflict ;;
    *SESSION_LEASE_DENIED*) UP_ERR=upload_session_denied ;;
    *ZERO_PROGRESS*) UP_ERR=upload_zero_progress ;;
  esac
  "$SYSPY" "$PIPELINE_DIR/upload_health.py" --record fail --rc "$UPLOAD_RC" --bytes "$UP_BYTES" \
    --claim "$RUN_KEY" --lane "${ACTIVE_LANE:-$MODE}" --err="$UP_ERR" \
    >>"$BASE/logs/upload_health.err" 2>&1 || true
  # E157：源文件不要跟着 media.slotN 一起被 rm 掉。留到 _keep，下一单硬链接复用；
  # 同一份字节第二次仍失败 → 判为坏件，删掉不再复用（否则会无限重传同一坏文件）。
  if [ -n "$MEDIA_NAME" ] && [ -f "$MEDIA_DIR/$MEDIA_NAME" ]; then
    mkdir -p "$KEEP_DIR"
    if [ -f "$KEEP_DIR/$MEDIA_NAME" ]; then
      rm -f "$KEEP_DIR/$MEDIA_NAME"
      log "KEEP_DROP name=$MEDIA_NAME (same bytes failed twice)"
    else
      mv -f "$MEDIA_DIR/$MEDIA_NAME" "$KEEP_DIR/$MEDIA_NAME" 2>/dev/null \
        && log "KEEP_SAVE name=$MEDIA_NAME bytes=$(stat -c %s "$KEEP_DIR/$MEDIA_NAME" 2>/dev/null || echo 0)"
    fi
  fi
  # Keep the platform task state in step with the runner lifecycle. The
  # legacy cancel endpoint releases the claim and writes ingest history, but
  # without this report the shared task remains stuck at `downloading` after
  # both upload attempts fail. Report before releasing the claim; the call is
  # idempotent and does not touch media or manifests.
  ssh_o "cd /opt/embytg/pipeline && python3 platform_ops.py report '$RUN_KEY' failed '$UP_ERR'" \
    >>"$WORK/finish.log" 2>&1 || log "PLATFORM_FAILED_REPORT failed; reap will retry"
  cancel_claim upload_failed
  CLAIM_ACTIVE=0
  exit 1
fi
MANIFEST=$(cat "$WORK/manifest.path" 2>/dev/null || true)
if [ -z "$MANIFEST" ] || [ ! -f "$MANIFEST" ]; then
  log "UPLOAD produced no manifest"
  cancel_claim upload_manifest_missing
  CLAIM_ACTIVE=0
  exit 1
fi
if [ -n "$MEDIA_NAME" ]; then
  mkdir -p "$BASE/logs"
  printf '%s\t%s\n' "$(date -Is)" "$MEDIA_NAME" >>"$UPLOAD_LEDGER"
fi
ssh_o 'mkdir -p /opt/embytg/pipeline/_gha_manifests && chmod 700 /opt/embytg/pipeline/_gha_manifests' >/dev/null 2>&1 || true
MANIFEST_SENT=0
: >"$WORK/scp.log"
for _scp_try in 1 2 3; do
  if scp -i "$ORACLE_KEY" -o BatchMode=yes -o StrictHostKeyChecking=accept-new -o ConnectTimeout=15 -P "$ORACLE_PORT" "$MANIFEST" "$ORACLE_USER@$ORACLE_HOST:/opt/embytg/pipeline/_gha_manifests/$RUN_KEY.json" >>"$WORK/scp.log" 2>&1; then
    MANIFEST_SENT=1
    break
  fi
  log "SCP manifest attempt $_scp_try/3 failed; see $WORK/scp.log"
  [ "$_scp_try" -lt 3 ] && sleep $(( _scp_try * 5 ))
done
if [ "$MANIFEST_SENT" != "1" ]; then
  log "SCP failed after 3 attempts; keeping manifest for recovery"
  cancel_claim manifest_transfer_failed
  CLAIM_ACTIVE=0
  exit 1
fi

task_gate finish
if [ "${TG_FINISH_ASYNC:-0}" = "1" ]; then
  TARGET_REL=$($VENV -c 'import json,sys; d=json.load(open(sys.argv[1],encoding="utf-8")); j=d.get("job") if d.get("ok") else d; print(j.get("target_rel") or "")' "$JOB" 2>/dev/null || echo "")
  TARGET_B64=$(printf '%s' "$TARGET_REL" | base64 -w0 2>/dev/null || printf '%s' "$TARGET_REL" | base64 | tr -d '\n')
  # The upload lock belongs to the claim/upload phase. Do not let the
  # background finish inherit fd9: a slow gha_finish must never block the next
  # upload on this lane after all Telegram parts are already complete.
  exec 9>&-
  nohup /opt/embytg-runner/finish_async.sh "$RUN_KEY" "$WORK" "$TARGET_B64" >/dev/null 2>&1 < /dev/null &
  log "FINISH_QUEUED_BACKGROUND run=$RUN_KEY pid=$!"
  CLAIM_ACTIVE=0
  rm -rf -- "$MEDIA_DIR"
  exit 0
fi

: >"$WORK/finish.log"
FINISH_OK=0
FINISH_RC=0
for attempt in 1 2; do
  printf '\n=== finish attempt %s ===\n' "$attempt" >>"$WORK/finish.log"
  ssh_o "cd /opt/embytg/pipeline && timeout 3600 python3 gha_finish.py --run-id '$RUN_KEY' --manifest /opt/embytg/pipeline/_gha_manifests/$RUN_KEY.json" >>"$WORK/finish.log" 2>&1
  FINISH_RC=$?
  if [ "$FINISH_RC" -eq 0 ]; then
    FINISH_OK=1
    break
  fi
  [ "$FINISH_RC" -eq 43 ] && break
  [ "$FINISH_RC" -eq 44 ] && break
  log "FINISH attempt $attempt failed (rc=$FINISH_RC); see $WORK/finish.log"
  [ "$attempt" -eq 1 ] && sleep 30
done
if [ "$FINISH_OK" != "1" ] && [ "$FINISH_RC" -eq 43 ]; then
  log "FINISH_REJECT_PERMANENT $RUN_KEY (deterministic finish rejection; no retry)"
  cancel_claim quality_reject || true
  CLAIM_ACTIVE=0
  rm -rf -- "$MEDIA_DIR"
  exit 0
fi
if [ "$FINISH_OK" != "1" ] && [ "$FINISH_RC" -eq 44 ]; then
  log "FINISH_REGISTRATION_CONFLICT $RUN_KEY (deterministic owner mismatch; bytes preserved)"
  cancel_claim registration_conflict || true
  ROUND_RESULT=ok
  ROUND_REASON=registration_conflict
  CLAIM_ACTIVE=0
  rm -rf -- "$MEDIA_DIR"
  exit 0
fi
if [ "$FINISH_OK" != "1" ]; then
  log "FINISH failed; claim kept for safe recovery"
  KEEP_CLAIM=1
  exit 1
fi

# The legacy finish script owns media ingestion and predates the platform
# lifecycle ledger.  Publish the completed transition after finish has
# returned success so task-center consumers see the same terminal state as the
# media/resource database.  The platform command is idempotent and also
# backfills the legacy claim file when this is the first lifecycle report.
TARGET_REL=$($VENV -c 'import json,sys; d=json.load(open(sys.argv[1],encoding="utf-8")); j=d.get("job") if d.get("ok") else d; print(j.get("target_rel") or "")' "$JOB" 2>/dev/null || echo "")
if [ -n "$TARGET_REL" ]; then
  ssh_o "cd /opt/embytg/pipeline && python3 platform_ops.py report '$RUN_KEY' uploaded '$TARGET_REL'" \
    >>"$WORK/finish.log" 2>&1 || log "PLATFORM_REPORT_FAILED run=$RUN_KEY; media finish already passed"
fi

CLAIM_ACTIVE=0
if [ "$ACTIVE_LANE" != "upgrade2" ]; then
  policy note --lane "$(policy_lane "$ACTIVE_LANE")" --result done
fi
if [ "$ACTIVE_LANE" = "fill" ] && [ -f "$FAIR_WINDOW" ]; then
  fair_window_mark_fill "$BASE" "$SLOT" "$ACTIVE_LANE" || true
fi
log "DONE $(tail -c 400 "$WORK/finish.log" | tr '\n' ' ')"
rm -rf -- "$MEDIA_DIR"
exit 0

