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

case "$SLOT" in
  # 2026-11-14：原来写死 1|2|3。加了第 4 个 TG 账号（Carlis）后，
  # 本机想再起一个 runner 实例会被这里挡回去 —— 账号空着用不上。
  # 槽位上限必须跟 TG_SESSION_STRING_N 的数量对齐，不能再写死。
  # 2026-12-06 E382：上面这句注释之后仍然是写死的 1|2|3|4|5|6 ——
  # 12:22 手工起 @7（槽位 7 是合法扩展点，用户要求「加账号自动生效」）
  # 被这里判 bad 直接 rc=2，systemd Restart=always 又拉起，3 次刷出
  # 13:37「整单失败×4」告警。改成：槽号必须是正整数，且该槽确实配了
  # session（1 号用 TG_SESSION_STRING，其余 TG_SESSION_STRING_<n>）。
  # 配了 session 的第 7 个账号从此自动可用；配错的槽一次 rc=2 停住
  # （unit 里 RestartPreventExitStatus=2），不进入重启风暴。
  ''|*[!0-9]*) echo "bad RUNNER_SLOT=$SLOT"; exit 2 ;;
esac
if [ "$SLOT" -lt 1 ]; then echo "bad RUNNER_SLOT=$SLOT"; exit 2; fi
if [ "$SLOT" = 1 ]; then _SESS_KEY=TG_SESSION_STRING; else _SESS_KEY=TG_SESSION_STRING_$SLOT; fi
# 2026-12-06 E383：独占 BASE（/opt/embytg-runner-N）的 runner.env 是建槽时
# 单独生成的，号在**不带号**的 TG_SESSION_STRING 里（acc_perm_check.py 一直是
# `env.get(key) or env.get("TG_SESSION_STRING")` 这样取的）。E382 的严格检查只认
# 带号 key，把 slot4 判成「无 session」→ rc=2，AWS 的 lane 模板又没有
# RestartPreventExitStatus（见 E384），于是每 45s 拉一次、15 分钟 20 次。
# 共享 BASE 下不许放宽：那里的 TG_SESSION_STRING 是 1 号号的，别的槽用它会撞号。
SHARED_BASE="${EMBYTG_SHARED_BASE:-/opt/embytg-runner}"
if ! grep -q "^$_SESS_KEY=..*" "$ENV" 2>/dev/null; then
  if [ "$SLOT" = 1 ] || [ "$BASE" = "$SHARED_BASE" ] || \
     ! grep -q "^TG_SESSION_STRING=..*" "$ENV" 2>/dev/null; then
    echo "no session for slot $SLOT（runner.env 无 $_SESS_KEY，拒绝空转）"
    exit 2
  fi
fi

mkdir -p "$BASE/logs" "$BASE/work"
# 2026-12-03：多条 lane 起来后，claim 的全局锁会被同时抢，落后的那条
# 一直拿不到锁 → 日志全是 CLAIM_TRANSPORT_FAILED，看着像账号坏了。
# 启动时随机错开 0-20 秒，把抢锁的峰值摊平。
# E393：抖动只为摊平「多槽同时启动」的抢锁峰值；loop 里第二单起再抖就是每单白等 10s。
[ "${RUNNER_SKIP_JITTER:-0}" = "1" ] || sleep $((RANDOM % 20))
set -a
. "$ENV"
set +a

# 2026-12-13（E559）：落地终检策略（QG_FLOOR_ENDCHECK）随 lane 走。
# gha_finish 在**控制面**执行（ssh_o），外部节点的 runner.env 不会自动传过去；
# 不显式带上的话，node2 的落地永远按代码默认（shadow）—— 同一个策略两台机器两种行为。
# 取值 off|shadow|block|block_fake4k；空 = 不覆盖（默认 shadow）。
QF_ENV="QG_FLOOR_ENDCHECK='${QG_FLOOR_ENDCHECK:-}'"
RUN_TIMES=''
save_run_times() {
  local temporary="$WORK/.run_times.$$"
  printf '%s\n' "$RUN_TIMES" > "$temporary" && mv -f "$temporary" "$WORK/.run_times" || return 0
}

restore_run_times() {
  local timing_file="$1/.run_times" saved=''
  RUN_TIMES=''
  if [[ -f "$timing_file" ]] && IFS= read -r -n 151 saved < "$timing_file" &&
      [[ ${#saved} -le 150 && $saved =~ ^[01](,[0-9]+,[0-9]+,[0-9]+){1,3}$ ]]; then
    RUN_TIMES="$saved"
  fi
}

# 2026-12-10（E465）：runner.env 里残留的 RUNNER_SLOT 会覆盖上面算好的槽号。
# node2 的 -3/-4/-5 三份 runner.env 都写着 RUNNER_SLOT=4，于是 slot3/slot5 的
# pc_upload 全部拿 `--session-slot 4`：
#   · 吞吐样本记到 slot4 名下 —— 池表 slot3 停在 6 天前的 1.41MB/s，
#     slow_slot 据此算 cap=6.77GB → 领 5–6GB 的片、整集下载完、只落地 3 段、
#     ETA 闸门放弃，每 15–20 分钟白烧一轮（09:00/09:15/09:31 连续三轮）；
#   · 分片大小按 slot4 的速率选，慢号注定传不完。
# 槽号只能由启动方（start_lane.sh / systemd Environment）决定，env 文件不许决定它。
if [ "${RUNNER_SLOT:-}" != "$SLOT" ]; then
  echo "$(date '+%F %T') [slot$SLOT] ENV_SLOT_OVERRIDE runner.env 声明 RUNNER_SLOT=${RUNNER_SLOT:-空}，按启动方 $SLOT 执行" >> "$LOG" 2>/dev/null || true
fi
export RUNNER_SLOT="$SLOT"

# 2026-12-05（E362）：远端 RPC 复用同一条 SSH 连接（ControlMaster）。
# 现状：远端每条 lane 的心跳每 60s、lease renew 每 300s、claim/cancel/finish 各 ssh 一次，
# 控制面 12 小时里建立 4,821 次 sshd session（journal 多出 4.8 万行），每次都是完整的
# TCP + 密钥交换 + PAM —— 重复握手，不传递任何新信息。
# 只改传输层：命令、参数、返回码都不变；master 掉了 auto 会自己重连。
# 被控端必须支持 -O mux（OpenSSH >= 4.0，实测 9.6）。
SSH_MUX_DIR="${EMBYTG_SSH_MUX_DIR:-/run/embytg-ssh}"
mkdir -p "$SSH_MUX_DIR" 2>/dev/null && chmod 700 "$SSH_MUX_DIR" 2>/dev/null || true
SSH_MUX_OPTS="-o ControlMaster=auto -o ControlPath=$SSH_MUX_DIR/cm-%h-%p-%r -o ControlPersist=300"

# E467（2026-12-10）：**远端节点的上传闸门与结果台账一直是死的。**
# 三处调用都写成 `[ -f "$PIPELINE_DIR/upload_health.py" ]`，而 node2-qwen（3/4/5 三条
# lane）根本没有 /opt/embytg/pipeline：slot4 的 logs/upload_health.err 里就是
# `can't open file '/opt/embytg/pipeline/upload_health.py'`；控制面台账里 slot3/4/5
# 的最后一条停在 01:23，同一时刻 client_logscan 仍在报 slot3/5 的 upload_zero /
# upload_fail（ETA_TOO_SLOW 6 次）——闸门看不见结果，慢号每轮领一集、传 20 分钟、
# 放弃、再领。远端没有控制面目录不是异常（本来就不该有）。
# 修法与租约同一条路：文件在本地就跑本地；不在就用 ssh 回控制面执行（ControlMaster
# 复用，和 lease/heartbeat 一样）。upload_health.py 只有一份，台账与闸门状态也只有
# 一份 → 以后加节点不用再部署、也不会各节点各一套账。
# ssh 失败（rc=255）不落在 75 上 → 一律放行：记账失败不能把 lane 停掉。
ub_available() {
    [ -f "$PIPELINE_DIR/upload_health.py" ] && return 0
    [ "${EMBYTG_LOCAL_CONTROL:-0}" = "1" ] && return 1   # 控制面本机：没文件=真缺失
    [ -n "${ORACLE_HOST:-}" ] && return 0
    return 1
}
ub_cli() {
    if [ -f "$PIPELINE_DIR/upload_health.py" ]; then
        "$SYSPY" "$PIPELINE_DIR/upload_health.py" "$@"
        return $?
    fi
    local q="" a
    for a in "$@"; do q="$q $(printf '%q' "$a")"; done
    ssh -i "$ORACLE_KEY" $SSH_MUX_OPTS -o BatchMode=yes -o StrictHostKeyChecking=accept-new \
        -o ConnectTimeout=10 -o ConnectionAttempts=2 \
        -p "${ORACLE_PORT:-22323}" "${ORACLE_USER:-root}@$ORACLE_HOST" \
        "cd \"$PIPELINE_DIR\" && $SYSPY upload_health.py$q"
}

# 2026-12-13（E586）：**按槽钉车道，不写死**。runner.env 里加一行
# `LANE_PIN_<槽号>=<lane>` 只改那一条 lane 的默认车道；没有该键时逐字节沿用 LANE。
# 为什么需要：node2 的 slot3/4/5 共享同一份 runner.env（改 LANE 会三条一起变），
# 而「给 upgrade 一条真实份额」只该动一条。槽号由启动器给（RUNNER_SLOT），
# env 独占/共享都成立；加槽只需加一行，不改代码。非法值 → 忽略并留一行 stderr（不许 rc=2 风暴）。
_LANE_PIN_VAR="LANE_PIN_$SLOT"
_LANE_PIN_VAL="${!_LANE_PIN_VAR:-}"
if [ -n "$_LANE_PIN_VAL" ]; then
    case "$_LANE_PIN_VAL" in
        auto|new|new2|new3|new4|new5|fill|upgrade|upgrade2) RUNNER_LANE="$_LANE_PIN_VAL"; SYSTEM_LANE="$_LANE_PIN_VAL" ;;
        *) echo "bad $_LANE_PIN_VAR=$_LANE_PIN_VAL（忽略，沿用 LANE=${LANE:-auto}）" >&2 ;;
    esac
fi
MODE="${SYSTEM_LANE:-${LANE:-auto}}"
# 2026-11-15（E105）：默认交给池子决定，不再写死 3。
# gha_next3 会用 min(传入值, 可用账号槽位数) 作为真正的并发上限 ——
# 加账号自动扩容、减账号自动收敛。这里给一个大数当"天花板"，
# 即等于告诉它「按池子容量来」；要人工保护时再在 runner.env 设 TG_MAX_ACTIVE。
MAX_ACTIVE="${TG_MAX_ACTIVE:-99}"
SOURCE_ALLOW="${GHA_SOURCE_ALLOW:-}"
export PYTHONUNBUFFERED=1
export TG_CHUNK_MIB="${TG_CHUNK_MIB:-32}"
# E219：分片大小按实测吞吐自动选（pc_upload 里算），32MiB 只当下限。
# 快号 5MB/s 时 1.4GB 从 43 条消息降到 4 条，明显减少 part 失败面。
export TG_CHUNK_AUTO="${TG_CHUNK_AUTO:-1}"   # 2026-11-24 E205：128MiB 在 0.4MB/s 慢号上要 320s，必超时
if [ "$SLOT" = "3" ]; then
  export TG_UPLOAD_JOBS="${TG_UPLOAD_JOBS_SLOT3:-1}"
else
  export TG_UPLOAD_JOBS="${TG_UPLOAD_JOBS:-2}"
fi
# 2026-12-04（AuthKeyDuplicated 根因）：**不要按账号数开多会话。**
# 多会话模式 = 这条 lane 从本机 env 的全部 session 里挑号上传；而甲骨文的 env
# 里有 AWS 的 3-6 号 → slot2 的 job 挑到 account3，与 AWS lane3 双 IP 并发，
# 12-04 01:45 实测把 account3 永久废掉。号与机器是绑死的（docs/NODES.md），
# 每条 lane 只用自己的号：gha_upload 按 RUNNER_SLOT 传 --session-slot。
export TG_UPLOAD_MULTI_SESSION=0
# 2026-12-03：不再注入固定权重（旧的 1,7 是两账号时代的遗留）。
# 留空 → pc_upload 用 tg_pool 实测权重；人工调试时才显式 export。
export TG_SESSION_WEIGHTS="${TG_SESSION_WEIGHTS:-}"
export TG_WORKER_TIMEOUT="${TG_WORKER_TIMEOUT:-3600}"
export TG_UPLOAD_TIMEOUT="${TG_UPLOAD_TIMEOUT:-7200}"
# 2026-11-24（E205）：单分片 RPC 超时 90s → 240s。
# 32MiB 分片在 0.4MB/s 的慢号上要 84 秒，90s 只有 6 秒余量，
# 实测日志反复出现「part 13 RPC 超时 90s，重试 1/6」——
# 那是把"慢"误判成"僵死"。240s 给足 3 倍余量，真正僵死仍由 6 次重试兜底。
# 2026-11-24（E205）：上传分片 512MiB → 128MiB。
# 实测慢号只有 0.4-1.1MB/s，512MiB 一片要 500-1300 秒，一抖动就整片超时，
# 表现为 ZERO_PROGRESS（一个分片都没落地）、白占 30 分钟 + 一次下载配额。
# 128MiB 在 0.4MB/s 下 320 秒可完成，进度能持续累积，慢号也能出片。
export TG_PART_RPC_TIMEOUT="${TG_PART_RPC_TIMEOUT:-240}"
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
KEEP_HIT_NAME=""
KEEP_HIT_SIZE=0
KEEP_HIT_ID=""
RUN_KEY=""
# 2026-11-23：**只租不放会让号被锁死。** gha_state 的 slot 租约原本只有
# TTL（3h）或孤儿判定才回收 —— 3 次上传之后三个号全占满，之后每次领单都报
# no_session（近 2 小时 37 次，是最大的错误源）。退出时统一释放。
RUN_KEYS=()
# 2026-11-24（E202）：心跳子进程必须逐个记账。
# 原来只存最后一个 PID（RUN_HB_PID），一个 run_one 跑过 3 条 lane 就漏 2 个心跳；
# 更致命的是心跳子进程继承了 fd 9（slot 锁），子进程不死 → 锁永不释放。
RUN_HB_PIDS=()
# ── 账号级租约（跨机器互斥）─────────────────────────────────────────────
# 2026-12-03：用户加了第二台机器，要求「本机额度用完就把号让给别的机器」。
# 唯一红线是同一个 session 不能在两台机器同时用（AuthKeyDuplicated 会废号）。
# 所以每台机器开工前必须先向控制面租 slot，退出/等额度时释放。
# 2026-12-11（E502）：owner 必须能定位到进程。
# 旧值 $(hostname)="localhost" 没 pid 没机器段，pc_upload 的闸门把「别的本机进程」
# 认成自己人（换片脚本因此能和生产 lane 同时用同一个号），崩掉的 runner 租约也
# 只能等满 30 分钟 TTL 才回收。runner-<host>-<pid> 让两边都能判「这是谁」。
LEASE_OWNER="${LEASE_OWNER:-runner-$(hostname)-$$}"
LEASE_SLOT_HELD=0
lease_cli() {
    # 控制面本机：直接跑；外部节点（AWS）没有 pipeline 目录，租约通过 ssh 打到控制面执行。
    # 两种方式写的是同一张表，互斥语义不变。
    # 注意：这里**不用 ssh_o** —— lease 调用发生在 ssh_o 定义之前（脚本执行顺序），
    # 直接内联同样的 ssh 参数，避免「command not found」静默降级。
    if [ "${EMBYTG_LOCAL_CONTROL:-0}" = "1" ]; then
        "$SYSPY" "$PIPELINE_DIR/slot_lease.py" "$@" 2>>"$BASE/logs/slot_lease.err"
    else
        ssh -i "$ORACLE_KEY" $SSH_MUX_OPTS -o BatchMode=yes -o StrictHostKeyChecking=accept-new \
            -o ConnectTimeout=15 -o ConnectionAttempts=2 \
            -p "$ORACLE_PORT" "$ORACLE_USER@$ORACLE_HOST" \
            "cd $PIPELINE_DIR && $SYSPY slot_lease.py $*" 2>>"$BASE/logs/slot_lease.err"
    fi
}
lease_acquire() {
    [ "${TG_SLOT_LEASE:-1}" = "1" ] || return 0
    local requested_note="${1:-fill-first}" out
    out="$(lease_cli acquire --slot "$SLOT" --owner "$LEASE_OWNER" --ttl 1800 --note "$requested_note")" || true
    case "$out" in
      *'"ok": true'*) LEASE_SLOT_HELD=1; log "LEASE_ACQUIRED slot=$SLOT owner=$LEASE_OWNER"; return 0 ;;
      *'"ok": false'*) log "LEASE_BUSY slot=$SLOT holder=$out"; return 1 ;;
      *) log "LEASE_UNAVAILABLE slot=$SLOT（slot_lease.py 不可用，按老逻辑继续）"; return 0 ;;
    esac
}
lease_release() {
    [ "$LEASE_SLOT_HELD" = "1" ] || return 0
    lease_cli release --slot "$SLOT" --owner "$LEASE_OWNER" >/dev/null 2>&1 || true
    LEASE_SLOT_HELD=0
    log "LEASE_RELEASED slot=$SLOT"
}
lease_renew_loop() {
    [ "$LEASE_SLOT_HELD" = "1" ] || return 0
    ( exec 9>&- 8>&-; while kill -0 $$ 2>/dev/null; do
        sleep 300
        kill -0 $$ 2>/dev/null || break
        lease_cli renew --slot "$SLOT" --owner "$LEASE_OWNER" --ttl 1800 >/dev/null 2>&1 || true
      done ) >/dev/null 2>&1 &
    LEASE_RENEW_PID=$!
}

release_leases() {
    local k
    lease_release
  # 无论有没有 claim，心跳都必须收掉：它是 slot 锁的持有者
  for k in "${RUN_HB_PIDS[@]:-}"; do
    [ -n "$k" ] || continue
    kill "$k" 2>/dev/null || true
  done
  # 2026-12-08（E424）：**外部节点的控制面心跳循环也必须收。**
  # 本机心跳父死自删（上面那个循环），但远程心跳是另一个 ssh 子进程，
  # 退出时没人 kill 它 → 控制面 /opt/embytg-runner/run/<run_id>.hb 留成孤儿，
  # autofix 每 30 分钟把 slot4 的这类文件当「僵尸心跳」清 1-2 个（实测全天 ~50 个），
  # 这 10 分钟里 claim_reap 看到的「活心跳」属于一条已经结束的 run。
  if [ -n "${RUN_HB_REMOTE_PID:-}" ]; then
    kill "$RUN_HB_REMOTE_PID" 2>/dev/null || true
    RUN_HB_REMOTE_PID=""
  fi
  for k in "${RUN_KEYS[@]:-}"; do
    [ -n "$k" ] || continue
    # 已经落地 manifest = 上传成功，只是登记/收尾失败 → **保留 claim** 交给下一轮
    # FINISH 重试（PC 今天 7 次 ssh 超时都靠这条恢复）。此时只还 session 租约，
    # 不释放条目 claim，否则同一集会被重新领走、重复上传一份。
    if [ -n "${WORK:-}" ] && [ -f "$WORK/manifest.path" ]; then
      ssh_o "cd /opt/embytg/pipeline && $SYSPY -c \"import gha_state as G; G.release_slot_by_run('$k')\"" >/dev/null 2>&1 || true
    else
      ssh_o "cd /opt/embytg/pipeline && $SYSPY -c \"import gha_state as G; G.abandon_run('$k')\"" >/dev/null 2>&1 || true
    fi
    rm -f "$BASE/run/$k.hb" 2>/dev/null || true
    # E424：外部节点的心跳写在**控制面**，本机 rm 删不到它；ssh_o 在本机时
    # 直接本地执行（等价于上一行），外部节点走 mux 一次 rm。删不掉的（ssh 断）
    # 由 autofix 的 10 分钟兜底，不影响判活（心跳 180s 就过期了）。
    ssh_o "rm -f /opt/embytg-runner/run/$k.hb" >/dev/null 2>&1 || true
  done
}
trap release_leases EXIT
WORK=""
JOB=""
ACTIVE_LANE=""
CLAIM_ACTIVE=0
KEEP_CLAIM=0
PAUSED=0
PRIORITY_BLOCKED=0
CAPACITY=0
ERRORS=0

mkdir -p "$BASE/work" "$TG_MANIFEST_DIR" "$TG_PARTIAL_DIR" "$MEDIA_DIR"

# 2026-12-10（E448）：锁泄漏会让整条 lane 静默停摆。
# 容器里 kill 掉 run_one 后，**容器 runtime（envd）会继承那个 flock fd**，
# 锁永远不放；之后每个 run_one 都秒退 "already active"，start_lane 却看到
# "已有实例在跑"，于是一小时一小时地空转（qwen 实测停了 1 小时）。
# 判据：锁文件在 + 一个 run_one 进程都没有 → 一定是泄漏，删锁重来。
LOCKF="/run/lock/embytg-runner-slot${SLOT}.lock"
# 2026-12-12（E512）：**「本槽有没有活实例」必须认得快照名。**
#
# 现场：多槽启动器（runner-4/start_lane.sh）把 run_one.sh 复制成
# `$base/work/.run_one.snap.slotN.<pid>.sh` 再执行，cmdline 里没有 "run_one.sh"；
# 而 E448 的漏锁清理只 `pgrep -f "run_one\.sh"` → 看不见快照实例 → 认为本槽没人跑
# → 删掉锁文件 → 第二个实例锁到新 inode 并继续 → 它的「清孤儿」把在飞实例的
# gha_upload/gha_download TERM 掉。slot4 实测 **22 次清孤儿 / 22 次 rc=143** 一一对应；
# slot3 的 15:37/15:38 两次 rc=143 前也是同一形状。
#
# 判据三件事，缺一条就会重演：
#   ① 认得快照名（`-- .run_one.snap.slotN.`）；
#   ② 只数「实例根」（父进程不在候选集合里）—— 子 shell / 心跳子进程不算第二个实例；
#   ③ 槽号认 `RUNNER_SLOT` 环境变量（启动器导出，快照实例也带着），cwd 只做兜底
#      —— 多槽启动器的 cwd 是 runner-4，按 cwd 判会把 slot3 的实例认成别人的。
slot_instance_pids() {
  local _all _p _pp _rs _c _cmd
  _all=$(pgrep -f 'run_one\.sh|\.run_one\.snap\.' 2>/dev/null || true)
  for _p in $_all; do
    [ "$_p" = "$$" ] && continue
    _pp=$(sed 's/.*) //' "/proc/$_p/stat" 2>/dev/null | awk '{print $2}')
    [ -z "$_pp" ] && continue
    case " $_all " in *" $_pp "*) continue ;; esac      # 子进程，不是实例根
    _cmd=$(tr '\0' ' ' <"/proc/$_p/cmdline" 2>/dev/null || true)
    case "$_cmd" in *" -c "*) continue ;; esac          # 内联脚本（探针/巡检）不是实例
    case "$_cmd" in *run_one.sh*|*run_one.snap.*) ;; *) continue ;; esac
    _rs=$(tr '\0' '\n' <"/proc/$_p/environ" 2>/dev/null | sed -n 's/^RUNNER_SLOT=//p' | head -1)
    _c=$(readlink "/proc/$_p/cwd" 2>/dev/null || true)
    if [ "$_rs" = "$SLOT" ] || { [ -z "$_rs" ] && [ "$_c" = "$BASE" ]; }; then
      echo "$_p"
    fi
  done
}

# 判据要精确到「锁真的被持有」：先试探一次 flock。
# 只在「被持有 + 本槽一个活实例都没有」时才删 —— 单纯看文件存在会误删
# 并发启动时的合法锁（两个 run_one 同时起，会各自锁到不同 inode 上）。
if [ -e "$LOCKF" ] && ! flock -n "$LOCKF" true 2>/dev/null; then
  # 2026-12-11：原来数的是「全机所有 run_one」，而 qwen 一台跑 4 条 lane，
  # 只要别的槽在跑，_others 就永远 >0 —— 本槽的泄漏锁永远清不掉，
  # 于是 slot6 每轮秒退 "already active" 空转（加新槽时实测）。
  # 2026-12-12（E512）：判据从「有没有实例进程」升级成「占有者是不是活实例」。
  # 只看实例进程会被两种情况骗：① 实例的残留子 shell（ppid=1）被当成实例；
  # ② 实例活着但锁早就被别人换过 inode（锁不是它占的）。这里直接问 fd：
  # 活实例的 /proc/<pid>/fd 里有这个锁文件才拦删除；envd/残留子 shell 占着的
  # 一律按泄漏删掉（它们不会自己放）。
  _held_by_live=0
  for _p in $(slot_instance_pids 2>/dev/null); do
    if ls -l "/proc/$_p/fd" 2>/dev/null | grep -qF -- "$LOCKF"; then
      _held_by_live=1
      break
    fi
  done
  if [ "${_held_by_live:-0}" -eq 0 ]; then
    rm -f "$LOCKF" 2>/dev/null || true
  fi
fi
exec 9>"$LOCKF"
flock -n 9 || { echo "runner slot $SLOT already active"; exit 0; }

# 2026-12-10（E448 同案）：kill run_one.sh **不会**带走它的 python 子进程
# （bash 不转发信号），孤儿 gha_upload/gha_download 会继续占账号带宽和上传台账，
# 新任务于是永远传不完（qwen 实测卡了 1 小时）。
# 2026-12-12（E512）：**只清真孤儿（PPid==1）**。旧判据只看 cmdline 带 `-slotN-`，
# 于是第二个实例（锁被换 inode 才进来的）会把在飞实例的 python 子进程一起 TERM 掉
# —— slot4 实测 22 次「清掉孤儿」/ 22 次 rc=143 一一对应，slot3 15:37 的两次也是。
# 有活父进程的子进程由它自己的 run_one 收尾，这里一个都不许动。
_slot_skipped=0
for _p in $(pgrep -f "gha_upload\.py|gha_download\.py" 2>/dev/null); do
  _cmd=$(tr '\0' ' ' <"/proc/$_p/cmdline" 2>/dev/null || true)
  case "$_cmd" in
    *"-slot${SLOT}-"*)
      _pp=$(sed 's/.*) //' "/proc/$_p/stat" 2>/dev/null | awk '{print $2}')
      if [ "${_pp:-0}" = "1" ]; then
        kill -TERM "$_p" 2>/dev/null || true
        echo "runner slot $SLOT 清掉孤儿 ${_p}（上一轮遗留的 python 子进程）"
      else
        _slot_skipped=$((_slot_skipped + 1))
      fi
      ;;
  esac
done
[ "${_slot_skipped:-0}" -gt 0 ] && echo "runner slot $SLOT 跳过 ${_slot_skipped} 个非孤儿 python（父进程还在）"

# 账号级租约在 log() 定义之后才拿（函数体里要用 log，提前调用会 command not found）

# 2026-11-14（E082）：自动判定「是否在控制面本机运行」。
# 是 → ssh_o 直接本地执行，消除 SSH 失败吞错的僵尸 claim。
_my_ips="$(hostname -I 2>/dev/null) $(hostname -f 2>/dev/null) $(hostname 2>/dev/null)"
case " $_my_ips " in
  *" $ORACLE_HOST "*) export EMBYTG_LOCAL_CONTROL=1 ;;
esac
[ "$ORACLE_HOST" = "127.0.0.1" ] && export EMBYTG_LOCAL_CONTROL=1
[ "$ORACLE_HOST" = "localhost" ] && export EMBYTG_LOCAL_CONTROL=1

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

log() {
  local _m
  _m=$(printf '%s [slot%s] %s' "$(date '+%F %T')" "$SLOT" "$*")
  printf '%s\n' "$_m" >> "$LOG"
  # stdout 已经指向同一个日志文件时不要再回显：start_lane.sh 是
  # `bash run_one.sh >> $LOG 2>&1`，而这里再 tee -a 一次 → **每行写两遍**
  # （qwen 的 runner.log 重复率 100%，计数类判据全被放大一倍）。
  # 用 $$ 而不是 /proc/self：命令替换里 fd1 是管道，stat 看到的是管道不是日志。
  if [ "$(readlink /proc/$$/fd/1 2>/dev/null)" != "$(readlink -f "$LOG" 2>/dev/null)" ]; then
    printf '%s\n' "$_m"
  fi
}

# ── E567（2026-12-13）：lane 目录自愈不能只挂在启动器（start_lane.sh）上 ──────
# 事实（BACKLOG 12-13 12:4x）：node2 的 start_lane 进程 PID 368916 起于 12-11 16:30，
# 早于 E507；改文件不改内存 → runner-4/run_one.sh 被写成真文件（mtime 12-12 06:51）后，
# 一整天 PROVISION 行 0 条，只能靠人手 relink。本次漂的是 run_one.sh（启动器每轮从农场
# cp 快照，故未受损）；若漂的是 gha_download.py/gha_upload.py/lane_policy.py（被 $BASE/
# 直接调用）就是 E511/M57 复现（陈旧副本遮住农场修复 → 静默 rc=2 白领单）。
# 机制修法：**每轮进 run_one 先自 provision**。run_one.sh 每次都是启动器现从农场取的
# 快照，所以这条与启动器进程的年龄无关；启动器重启与否都不再决定自愈是否存在。
# 只对自己独占的 lane 目录做：本机共享 BASE（/opt/embytg-runner）→ $BASE-$SLOT 不存在，自动跳过。
# 关掉：EMBYTG_SELF_PROVISION=0。返回码永不影响本轮（provision 失败只记一行）。
self_provision() {
  [ "${EMBYTG_SELF_PROVISION:-1}" = "1" ] || return 0
  local root="${EMBYTG_RUNNER_BASE_ROOT:-/opt/embytg-runner}"
  local lane="$root-$SLOT" out line
  # 注意：独占 lane 上 BASE 就是 lane 自己（node2 的 BASE=/opt/embytg-runner-N），
  # 所以这里**不能**用「lane != BASE」过滤；本地共享 BASE 上 $BASE-$SLOT 根本不存在，
  # 一条 -d 就够（slot1/2 因此天然跳过，不会去动别人的目录）。
  [ -d "$lane" ] || return 0
  [ -f "$root/provision_lane.sh" ] || return 0
  out="$(bash "$root/provision_lane.sh" "$SLOT" 2>&1 | tail -2)"
  while IFS= read -r line; do
    [ -n "$line" ] && log "PROVISION_SELF $line"
  done <<< "$out"
  return 0
}
self_provision   # E567: PROVISION_SELF 行出现在每轮 START 之前即生效

# 2026-12-04（E357）：_keep 只做「下一单硬链接复用」，不是仓库。
# 事故：AWS 四条 lane 的 _keep 一天攒到 41G（最老 12-03），磁盘 91%，
# DISK_GUARD 让每条 lane 都「领到单、0 字节成功」（client_logscan 误报成掉号）。
# 规则：①超过 KEEP_TTL_MIN（默认 48h）必删；②本 slot 合计超过 KEEP_MAX_GB
# 按 mtime 从旧到新删。protect = 本单要复用的那份，绝不删。
#
# 2026-12-10（E457）：默认 8G 是「大磁盘」时代的数。node2-qwen 是 30G 盘跑 3 槽，
# 3×8G=24G 已接近整盘；_keep 实际攒到 15G，free 掉到 8.4G 后 DISK_GUARD
# （need = 本单 + 8GiB）把三条 lane 全判死 —— 领到单也 0 字节，看着像掉号。
# 规则：默认值必须按磁盘算，不能写死。每槽 ≤ 整盘的 1/12，上限 8G、下限 1G；
# KEEP_MAX_GB 显式设置时仍以显式值为准（小盘节点可再压到 2G）。
if [ -z "${KEEP_MAX_GB:-}" ]; then
  _keep_disk_gb=$(df -Pk "$BASE" 2>/dev/null | awk 'NR==2{print int($2/1048576)}')
  KEEP_MAX_GB=$(( ${_keep_disk_gb:-96} / 12 ))
  [ "$KEEP_MAX_GB" -gt 8 ] && KEEP_MAX_GB=8
  [ "$KEEP_MAX_GB" -lt 1 ] && KEEP_MAX_GB=1
  unset _keep_disk_gb
fi
KEEP_TTL_MIN="${KEEP_TTL_MIN:-2880}"
consume_keep_after_finish() {
  local keep_path size identity marker
  marker="${WORK:-$BASE/work/$RUN_KEY}/.keep_hit"
  if [ -z "$KEEP_HIT_NAME" ] && [ -f "$marker" ]; then
    KEEP_HIT_NAME=$(sed -n '1p' "$marker")
    KEEP_HIT_SIZE=$(sed -n '2p' "$marker")
    KEEP_HIT_ID=$(sed -n '3p' "$marker")
  fi
  [ -n "$KEEP_HIT_NAME" ] && [ -n "$KEEP_HIT_ID" ] || return 0
  keep_path="$KEEP_DIR/$KEEP_HIT_NAME"
  [ -f "$keep_path" ] || return 0
  size=$(stat -c %s "$keep_path" 2>/dev/null || echo 0)
  identity=$(stat -c '%d:%i' "$keep_path" 2>/dev/null || echo "")
  if [ "$size" = "$KEEP_HIT_SIZE" ] && [ "$identity" = "$KEEP_HIT_ID" ] && [ "$KEEP_HIT_SIZE" != "0" ]; then
    rm -f -- "$keep_path" && log "KEEP_CONSUMED name=$KEEP_HIT_NAME bytes=$size"
    rm -f -- "$marker"
  else
    log "KEEP_CONSUME_SKIP name=$KEEP_HIT_NAME keep=$size expected=$KEEP_HIT_SIZE identity=$identity"
  fi
}
prune_keep() {
  local protect="${1:-}" f sz total max_bytes oldest
  [ -d "$KEEP_DIR" ] || return 0
  find "$KEEP_DIR" -maxdepth 1 -type f -mmin +"$KEEP_TTL_MIN" -print0 2>/dev/null \
    | while IFS= read -r -d '' f; do
        [ "$(basename "$f")" = "$protect" ] && continue
        sz=$(stat -c %s "$f" 2>/dev/null || echo 0)
        rm -f -- "$f" && log "KEEP_PRUNE name=$(basename "$f") bytes=$sz reason=ttl"
      done
  max_bytes=$(( KEEP_MAX_GB * 1024 * 1024 * 1024 ))
  total=$(du -sb "$KEEP_DIR" 2>/dev/null | cut -f1); total=${total:-0}
  while [ "$total" -gt "$max_bytes" ]; do
    oldest=$(ls -1t "$KEEP_DIR" 2>/dev/null | tail -1)
    [ -n "$oldest" ] || break
    if [ "$oldest" = "$protect" ]; then
      oldest=$(ls -1t "$KEEP_DIR" 2>/dev/null | sed -n '2p')
    fi
    [ -n "$oldest" ] || break
    sz=$(stat -c %s "$KEEP_DIR/$oldest" 2>/dev/null || echo 0)
    rm -f -- "$KEEP_DIR/$oldest" && log "KEEP_PRUNE name=$oldest bytes=$sz reason=cap"
    total=$(( total - sz ))
  done
}

# E330（2026-12-03）：每轮结构化汇总。run_one 里没有现成的 RUN_ID/BYTES/SECS/MBPS/ATTEMPTS，
# 口径取最接近的实测量（日检按 reason 聚合就能看出「这轮干了什么、为什么停」）：
#   run      = RUN_KEY（本轮 claim 的 run_id；没领到活时是最后一个候选 key）
#   bytes    = UP_BYTES（本轮媒体文件大小：成功≈入 TG 的字节，失败是"尝试量"）
#   secs     = 本进程墙钟耗时（含 idle 退避 sleep；领到活的轮次不含退避）
#   mbps     = bytes/1048576/secs（有效吞吐；失败轮被超时摊薄属预期）
#   attempts = UPLOAD_ATTEMPTS（gha_upload 实际尝试次数，0=没走到上传）
#   reason   = 结束阶段 + 退出码 / 闸门名（lease_busy、upload_hold、zero_progress…）
ROUND_T0=$(date +%s)
ROUND_RESULT=fail
ROUND_REASON=""
ROUND_STAGE=init
UPLOAD_ATTEMPTS=0
RUN_SUMMARY_DONE=0
run_summary() {
  [ "${RUN_SUMMARY_DONE:-0}" = "1" ] && return 0
  RUN_SUMMARY_DONE=1
  local res="${ROUND_RESULT:-fail}" bytes="${UP_BYTES:-0}" secs mbps reason
  case "$bytes" in ''|*[!0-9]*) bytes=0 ;; esac
  secs=$(( $(date +%s) - ${ROUND_T0:-0} ))
  [ "$secs" -lt 0 ] && secs=0
  mbps=$(awk -v b="$bytes" -v s="$secs" 'BEGIN{ if (s<=0) s=1; printf "%.2f", b/1048576/s }')
  reason="${ROUND_REASON:-}"
  if [ -z "$reason" ]; then
    case "${ROUND_STAGE:-init}" in
      init)     reason="${REASON:-idle}" ;;
      claimed)  reason="claim_setup_failed" ;;
      download) case "${DOWNLOAD_RC:-?}" in
                  3|124) reason="source_too_slow" ;;
                  4)     reason="resume_scan_failed" ;;
                  5)     reason="quality_rejected" ;;
                  *)     reason="download_rc_${DOWNLOAD_RC:-?}" ;;
                esac ;;
      upload)   case "${UPLOAD_RC:-?}" in
                  3)   reason="quota_rest" ;;
                  6)   reason="zero_progress" ;;
                  7)   case "${UP_ERR:-}" in
                         *STALL_NO_PART*) reason="stall_no_part" ;;
                         *ETA_TOO_SLOW*) reason="eta_too_slow" ;;
                         *) reason="upload_rc_7" ;;
                       esac ;;
                  8)   reason="no_admin_channel" ;;
                  9)   reason="lease_busy" ;;
                  124) reason="upload_timeout" ;;
                  *)   reason="upload_rc_${UPLOAD_RC:-?}" ;;
                esac ;;
      finish)   reason="finish_failed" ;;
      *)        reason="unknown" ;;
      esac
      fi
      # 2026-12-03：**idle 不等于 fail。** 之前一轮没领到活也记 result=fail，
      # 日检把 no_job 当失败统计，误报「AWS 窗口内失败 5 次」，掩盖真正的上传失败。
      case "$reason" in
      no_job|idle|lease_busy|capacity_full|quota_rest|source_budget|scan_pending) res="idle" ;;
      # E500：**主动让路/按闸门等待也是 idle。** E483 的口径是「result 表达这轮
      # 干了什么」，可 slow_slot_skip（慢号让路）、disk_wait（装不下不领）、
      # budget_pause/paused（额度/暂停）仍被写成 result=fail：slot2 实测每 180s
      # 一条 `result=fail reason=slow_slot_skip`，6 小时 30 条，把「按设计不干活」
      # 混进失败率里。它们都是 exit 0 的正常状态，与 no_job 同类。
      slow_slot_skip|disk_wait|budget_pause|paused) res="idle" ;;
      esac
      log "RUN_SUMMARY mode=$MODE run=${RUN_KEY:-none} result=$res bytes=$bytes secs=$secs mbps=$mbps attempts=${UPLOAD_ATTEMPTS:-0} reason=$reason lane=${ACTIVE_LANE:-none}"
      }

# 账号级租约：拿到才能用这个 slot 的 session；被别的机器占着就退出，等下一轮。
# lease_cli 自包含（不依赖 ssh_o），所以这里调用是安全的。
if ! lease_acquire fill-first; then
  # 号被别的机器占着：退避后再试，别让 systemd 立刻重启把日志刷爆
  ROUND_REASON=lease_busy
  run_summary
  sleep 90
  exit 0
fi
lease_renew_loop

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
  if [ "${EMBYTG_LOCAL_CONTROL:-}" = "1" ]; then
    bash -c "$*"
    return $?
  fi
  ssh -i "$ORACLE_KEY" $SSH_MUX_OPTS -o BatchMode=yes -o StrictHostKeyChecking=accept-new \
      -o ConnectTimeout=15 -o ServerAliveInterval=10 -o ServerAliveCountMax=12 \
      -o ConnectionAttempts=3 -o TCPKeepAlive=yes \
      -p "$ORACLE_PORT" "$ORACLE_USER@$ORACLE_HOST" "$@"
}
cancel_claim() {
  local reason="$1"; shift || true
  # 2026-11-14（E082）：**不能再 `|| true` 静默吞错** ——
  # 释放失败 = claim 变僵尸 = 占着 session 槽 = 整条 lane 空转。
  # 重试 3 次（间隔递增），仍失败就留下显式证据到日志和磁盘，
  # 让 claim_reap / 巡检能查到。
  local _try
  for _try in 1 2 3; do
    if ssh_o "cd /opt/embytg/pipeline && EMBYTG_RUN_TIMES='$RUN_TIMES' python3 gha_cancel.py --run-id '$RUN_KEY' --reason '$reason' $*" >>"$BASE/logs/cancel.log" 2>&1; then
      return 0
    fi
    log "CANCEL_RETRY $_try/3 failed (reason=$reason)"
    sleep $((_try * 2))
  done
  log "CANCEL_FAILED run=$RUN_KEY reason=$reason —— claim 可能变僵尸"
  printf '%s %s %s\n' "$(date '+%F %T')" "$RUN_KEY" "$reason" >>"$BASE/logs/cancel_failed.log" 2>/dev/null || true
  return 1
}
task_checkpoint() {
  local phase="$1" decision load_value failures=0
  while :; do
    read -r load_value _ < /proc/loadavg
    decision=$(ssh_o "cd /opt/embytg/pipeline && python3 catalog_tasks.py '$RUN_KEY' '$phase' '${BUDGET_CAP:-}' '${AVAIL_GB:-}' '$load_value'") || decision=unavailable
    case "$decision" in
      go) return 0 ;;
      wait) failures=0; sleep 5 ;;
      cancel)
        ROUND_REASON=manual_cancel
        if cancel_claim manual_cancel; then CLAIM_ACTIVE=0; exit 0; fi
        KEEP_CLAIM=1
        exit 1 ;;
      stale) ROUND_REASON=expired_claim; KEEP_CLAIM=1; exit 1 ;;
      *)
        failures=$((failures+1))
        if [ "$failures" -eq 3 ]; then log "CHECKPOINT_UNAVAILABLE $phase"; fi
        if [ "$failures" -ge 30 ]; then
          ROUND_REASON=checkpoint_unavailable
          KEEP_CLAIM=1
          exit 1
        fi
        sleep 5 ;;
    esac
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
mark_lane_done() {
  local lane="$1" reason="$2"
  lane="$(policy_lane "$lane")"
  ssh_o "touch /opt/embytg/pipeline/.gha_lane_done_$lane" >/dev/null 2>&1 || true
  policy mark-done --lane "$lane" --reason "$reason"
}
cleanup() {
  local rc=$?
  if [ "$CLAIM_ACTIVE" = "1" ] && [ "$KEEP_CLAIM" != "1" ]; then
    cancel_claim "runner_exit_rc_${rc}"
  fi
  # 2026-12-11：非 0 退出要能定位到底哪一行。12-10 18:25 slot2 那次
  # `KEEP_SIZE_MISMATCH` 之后同一秒 rc=2 退出，日志里没有任何 disallow 线索，
  # 四个 exit 2 站点（bad slot / no session / bad_lane / …）都没打日志，
  # 于是只能靠猜。trap 里 $BASH_COMMAND 是「触发 trap 的那条命令」，够定位。
  if [ "$rc" != "0" ]; then
    log "EXIT_CMD rc=$rc stage=${ROUND_STAGE:-?} cmd=$(printf '%s' "${BASH_COMMAND:-?}" | tr '\n' ' ' | cut -c1-120)"
  fi
  log "EXIT ${RUN_KEY:-none} rc=$rc"
  run_summary
  # 2026-11-24（E202）：这里原本是 `trap cleanup EXIT`，把上面第 93 行的
  # `trap release_leases EXIT` **整个覆盖掉** —— 于是 release_leases 从来没执行过：
  #   · session 租约从不释放 → 领单报 no_session（37 次的真因）
  #   · 心跳子进程从不回收 → 它继承的 fd 9 让 slot 锁永不释放
  #     → 每个 slot 之后所有 run_one 都秒退 "already active"（2026-11-24 静默停摆 8h）
  # 两个收尾必须串在同一个 EXIT 里，缺一个就是上面两种事故之一。
  release_leases
}
trap cleanup EXIT

case "$MODE" in
  auto|new|new2|new3|new4|new5|fill|upgrade|upgrade2) ;;
  *) ROUND_REASON=bad_lane; log "BAD_LANE $MODE"; exit 2 ;;
esac

# Only slot 1 owns failed-claim recovery. A failed finish must never be
# attempted by two runners at the same time.
if [ "$SLOT" = "1" ]; then
  CLAIMS_FILE="$BASE/logs/claims.$$.json"
  if ssh_o "cd /opt/embytg/pipeline && python3 -c \"import glob,json; print(json.dumps([json.load(open(p)) for p in sorted(glob.glob('.gha_claims/*.json'))]))\"" >"$CLAIMS_FILE" 2>"$BASE/logs/claims.err"; then
    chmod 600 "$CLAIMS_FILE" 2>/dev/null || true
    read -r CLAIM_KIND CLAIM_LANE CLAIM_RUN <<<"$("$VENV" "$POLICY" select-claim --file "$CLAIMS_FILE" 2>/dev/null || echo none)"
  else
    CLAIM_KIND="error"; CLAIM_LANE="-"; CLAIM_RUN=""
  fi
  rm -f "$CLAIMS_FILE"

  if [ "$CLAIM_KIND" = "error" ]; then
    log "CLAIM_SCAN_FAILED"
    exit 1
  fi
  if [ "$CLAIM_KIND" = "running" ]; then
    log "REMOTE_RUNNING lane=$CLAIM_LANE run=$CLAIM_RUN"
  fi
  # With the five-way split, slot 1 must only recover claims owned by its
  # own lane.  A failed claim from box2/box3 has its manifest on that box,
  # not on the Oracle control plane; trying to resume it here would fail
  # every timer run and leave new2 permanently idle.
  if [ "$CLAIM_KIND" = "failed" ] && [ -n "$CLAIM_RUN" ]; then
    OWN_LANE="$MODE"
    [ "$MODE" = "upgrade2" ] && OWN_LANE="upgrade"
    if [ "$CLAIM_LANE" != "$MODE" ] && [ "$CLAIM_LANE" != "$OWN_LANE" ]; then
      log "REMOTE_FAILED_SKIP lane=$CLAIM_LANE run=$CLAIM_RUN (owned by another runner)"
      CLAIM_KIND="none"
      CLAIM_RUN=""
    fi
  fi
  if [ "$CLAIM_KIND" = "failed" ] && [ -n "$CLAIM_RUN" ]; then
    exec 8>/run/lock/embytg-runner-recovery.lock
    if ! flock -n 8; then
      log "RECOVERY_BUSY run=$CLAIM_RUN"
      exit 0
    fi
    RUN_KEY="$CLAIM_RUN"
    RUN_KEYS+=("$RUN_KEY")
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
    ROUND_STAGE=finish
    FINISH_OK=0
    mkdir -p "$BASE/work/$CLAIM_RUN"
    restore_run_times "$BASE/work/$CLAIM_RUN"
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
      QDIR=/opt/embytg/pipeline/.gha_claims_quarantine
      log "RESUME_GIVE_UP $CLAIM_RUN cycles=$RESUME_CYCLES > $MAX_RESUME_CYCLES; quarantining claim"
      ROUND_REASON=resume_give_up
      # 2026-11-21：claim 自 11-20 起按 run 分文件（<lane>.<run_id>.json）。
      # 旧的按 lane 拼文件名的 mv 永远找不到源、失败又被 || true 吞掉，
      # 于是「隔离」是空操作：claim 留在活跃集，slot1 每 15 秒重选一次，
      # .resume_cycles 从 5 涨到 260+，每轮一条 P1。必须按 run_id 搬。
      ssh_o "cd /opt/embytg/pipeline && python3 claim_quarantine.py --run-id '$CLAIM_RUN'" >/dev/null 2>&1 || true
      ssh_o "cd /opt/embytg/pipeline && python3 alert.py --level P1 --code resume_give_up --msg \"claim $CLAIM_RUN 连续 $RESUME_CYCLES 轮收尾失败，已隔离（工作目录 $BASE/work/$CLAIM_RUN/resume.log）；lane $CLAIM_LANE 已释放\"" >/dev/null 2>&1 || true
      policy note --lane "$(policy_lane "$CLAIM_LANE")" --result failed
      CLAIM_ACTIVE=0
      exit 0
    fi
    log "RESUME_FINISH cycle $RESUME_CYCLES/$MAX_RESUME_CYCLES"
    : >"$BASE/work/$CLAIM_RUN/resume.log"
    FINISH_RC=0
    for attempt in 1 2; do
      printf '\n=== resume finish attempt %s ===\n' "$attempt" >>"$BASE/work/$CLAIM_RUN/resume.log"
      ssh_o "cd /opt/embytg/pipeline && EMBYTG_RUN_TIMES='$RUN_TIMES' $QF_ENV timeout 3600 python3 gha_finish.py --run-id '$CLAIM_RUN' --manifest '$MANIFEST'" >>"$BASE/work/$CLAIM_RUN/resume.log" 2>&1
      FINISH_RC=$?
      if [ "$FINISH_RC" -eq 0 ]; then
        FINISH_OK=1
        # 2026-12-13 用户口径：「等 fill 和 upgrade 都完成后就进行 new；每 new 一部
        # 又重新激活 fill」。
        # new 的严格优先级本来最低（lane_policy PRIORITY=fill,upgrade,new），
        # 这里补的是「重新激活」：每新入一部剧，立刻重建 fill 队列，把那部剧的缺口
        # 交给 fill —— 否则要等下一个 2 小时 tick，期间 fill 看不到新剧的缺口。
        # 后台跑、失败不影响收尾（重建坏了有队列空写保护兜着）。
        case "$CLAIM_LANE" in
          new|new2|new3|new4|new5)
            ( ssh_o "cd /opt/embytg/pipeline && timeout 600 python3 build_three_queues.py --lane fill" \
                >/dev/null 2>&1 || true ) &
            log "REACTIVATE_FILL after $CLAIM_LANE（重建 fill 队列，把新剧缺口交给 fill）"
            ;;
        esac
        break
      fi
      # 2026-12-12（E529）：43 = 画质门槛的**确定性**拒绝。字节已经 ffprobe 量过，
      # 重跑拿到同一份文件、同一个结论 —— 再循环 4 轮只会白等，最后隔离 claim
      # 发一条要人处置的 P1（实测源站只给 720p 的新增剧）。就地收尾。
      [ "$FINISH_RC" -eq 43 ] && break
      log "RESUME_FINISH attempt $attempt failed (rc=$FINISH_RC); see $BASE/work/$CLAIM_RUN/resume.log"
      [ "$attempt" -eq 1 ] && sleep 30
    done
    if [ "$FINISH_OK" != "1" ] && [ "$FINISH_RC" -eq 43 ]; then
      log "RESUME_REJECT_PERMANENT $CLAIM_RUN（画质门槛不达标，不重试；gha_finish 已记退避/清上传件）"
      policy note --lane "$(policy_lane "$CLAIM_LANE")" --result failed
      cancel_claim quality_reject || true
      ROUND_RESULT=ok
      ROUND_REASON=quality_reject
      CLAIM_ACTIVE=0
      rm -rf -- "$MEDIA_DIR"
      exit 0
    fi
    if [ "$FINISH_OK" = "1" ]; then
      consume_keep_after_finish
      policy note --lane "$(policy_lane "$CLAIM_LANE")" --result done
      log "RESUME_FINISH DONE $CLAIM_RUN"
      ROUND_RESULT=ok
      ROUND_REASON=finished
      rm -rf -- "$MEDIA_DIR"
      exit 0
    fi
    KEEP_CLAIM=1
    log "RESUME_FINISH failed; claim kept for safe recovery"
    exit 1
  fi
fi

case "$MODE" in
  new[2-5]) LANES_ORDER="fill upgrade $MODE new" ;;
  upgrade2) LANES_ORDER="fill upgrade2 upgrade new" ;;
  *) LANES_ORDER="fill upgrade new" ;;
esac
log "START mode=$MODE candidates=$LANES_ORDER"

# 2026-11-19（E182）：**上传断流闸门**，必须在领 claim 之前问。
# 03:42–05:41 那两小时：每条 claim 都先把整集从源站下完（配额硬顶），
# 上传 100% 零进展失败 → 释放 → 下一条 lane 再领一集。产出 0，白烧 ~12GB 配额。
# 判据只看「零进展失败的连续次数 + 涉及几条 lane」，不预测速度（速度是噪声：
# 同一账号 03:44 是 0.12MB/s、05:41 是 6MB/s）。
# 关掉：TG_UPLOAD_BREAKER=0（记账照旧）。
#
# 2026-12-04（E341）：**闸门必须放在慢号让路之后。**
# 旧顺序先问闸门再判慢号：slot1（0.06MB/s）每 180 秒取走一次 probe 令牌，
# 然后 SLOW_SLOT_SKIP 直接退出，从不 claim —— slot2（2.7MB/s）每次晚 10 秒
# 检查，永远拿到 probe_gap，甲骨文唯一能跑的 lane 被饿了 30 分钟。
# 让路是「这条 lane 本轮不干活」，就不该消耗闸门的探针令牌。
SELECTED=0
BUDGET_PAUSE=0
BUDGET_WAIT=600
# 2026-11-29（E235）：**慢号别领活。**
# 实测 upload 失败 15/16 是 ETA_TOO_SLOW，全落 slot1（0.03MB/s）：领一集、
# 传 20 分钟、按实测剩余 280MB 要 8453s > 预算 6000s → 放弃。
# 放弃没错，但这一集本该落到能跑的号上。判据见 slow_slot.py：
# 本号 < 0.08MB/s 且别的号 ≥ 0.30MB/s 才让路（都慢时照常领，避免全停）。
# 2026-12-04（E348）：**慢号只能领它传得完的片。**
# 原来只有「够不够快」一条判据（0.08 地板）。slot3 实测 0.27MB/s 比地板高 →
# 判 go → 领 2.2–2.8GB 的集 → 整集从源站下完（配额硬顶）→ ETA 闸门发现
# 剩余 1887MB ÷ 0.27 = 6998s > 6000s 预算 → 放弃，落 0 字节。
# 一小时 6 次，白烧 >12GB 源站下载 + 6 条 P1。判据改成「预算内能传多大」：
# slow_slot.py 现在输出 `go <cap_gb>`，这里原样交给 claim 的 --max-size-gb。
SIZE_ARG=""
if [ "${TG_SLOW_SLOT_GATE:-1}" != "0" ]; then
  SLOW_VERDICT="$("$VENV" "$BASE/slow_slot.py" "$SLOT" 2>>"$BASE/logs/slow_slot.err" | head -1)"
  # 2026-12-13 用户口径：「不要摘掉，并且给他并发数就行，他慢就给他慢慢传就行」。
  # SLOW_SLOT_FORCE_GO="2,5" 里的槽位：**不让路**，按「本号实测吞吐 × 预算」领片，
  # 只是传得慢。
  # 并发不是越多越快 —— pc_upload.jobs_for_rate 的现场 A/B（同号同文件）：
  # 1 并发 0.663MB/s，2 并发 0.202，4/8 并发约 0.19。限速号按**连接**分额度，
  # 多开只是把额度切碎。所以「给并发」落成「给活 + 放宽预算」，不动段并发。
  case ",${SLOW_SLOT_FORCE_GO:-}," in
    *",$SLOT,"*)
      SLOW_VERDICT="go"
      # E563（2026-12-13 12:5x）：**「慢慢传」的预算不能超过墙钟能给的量。**
      # 12:04–12:43 slot2 连领 5 个 1.09–1.12GB、5 次 ETA_TOO_SLOW、0 字节入库：
      #   领片侧按 EMBYTG_LANE_UPLOAD_BUDGET_SEC=21600 算 cap，0.066MB/s →
      #   0.066×21600×0.8 = 1.14GB，于是 1.09GB 的集被当成「预算内能传完」；
      #   上传侧 E466 的早停判据取 TG_UPLOAD_TIMEOUT(7200)−300 = 6900s，
      #   同一集 ETA 16026s > 6900 → 每轮 8 分钟判死。**两个数各写各的。**
      # 墙钟一动就是四个闸门一起动（TG_UPLOAD_TIMEOUT／外层 timeout／
      # gha_state.SLOT_TTL 3h／claim_reap 150min 硬上限），所以这里不擅自拉长，
      # 而是把预算**夹到墙钟能给的上限**：cap 随之落到 0.36GB，只领传得完的集。
      # 要真给 6h，走 BACKLOG「长单四闸门同源」整批改，别只改这一行。
      _want="${TG_SLOW_FORCE_BUDGET_SEC:-21600}"
      case "$_want" in ''|*[!0-9]*) _want=21600 ;; esac
      _wall="${TG_UPLOAD_TIMEOUT:-7200}"
      case "$_wall" in ''|*[!0-9]*) _wall=7200 ;; esac
      _wall_bud=$(( _wall > 600 ? _wall - 300 : 6000 ))
      if [ "$_want" -gt "$_wall_bud" ]; then
        log "SLOW_SLOT_FORCE_GO slot=$SLOT 预算 ${_want}s > 墙钟 ${_wall}s 能给的上限 → 取 ${_wall_bud}s（要真给长单见 BACKLOG：四闸门同源）"
        _want="$_wall_bud"
      fi
      export EMBYTG_LANE_UPLOAD_BUDGET_SEC="$_want"
      _SLOW_FORCE_HIT=1
      log "SLOW_SLOT_FORCE_GO slot=$SLOT 不让路，按实测吞吐领片（预算 ${EMBYTG_LANE_UPLOAD_BUDGET_SEC}s＝墙钟 ${_wall}s−300s）"
      ;;
  esac
  # ── E565 长单模式（per-slot）：把「6 小时慢慢传」变成物理上可能 ─────────────
  # 2026-12-13（BACKLOG「慢号长单四闸门同源」落地）。先纠正那条里的两个误判：
  #   ③ gha_state.SLOT_TTL 3h **不是**闸 —— run_one 取租约用 `--ttl 1800`，且
  #      lease_renew_loop 每 300s 续一次；活着的 lane 永远不会到期。
  #   ④ claim_reap.SAFE_AGE_MIN 150min **也不是**闸 —— claim_reap 里 `hb=fresh`
  #      权限高于年龄（实测代码：hb fresh → should=False）。真正会丢活的是心跳断，
  #      而心跳与 run_one 同命（flock 判活），进程被杀就自己删文件。
  # 真正的硬墙是 ⑤ systemd 的 TimeoutStartSec（embytg-runner@*.service = 2h）：
  #   内层把 TG_UPLOAD_TIMEOUT 调到 6h 也没用，第 120 分钟 systemd 直接 SIGTERM
  #   → 又一种「内层以为有 6h、外层 2h 杀掉」的白传。
  # 所以「四闸门」实际是三条 + 一道外部门，必须一次改齐：
  #   ① TG_UPLOAD_TIMEOUT（E466 早停预算 = 它 − 300）
  #   ② UPLOAD_OUTER_TIMEOUT（**必须在改完 ① 之后重算**，否则 9000s 的外层先杀掉）
  #   ⑤ unit 的 TimeoutStartSec ≥ ②（本块**先验⑤**，不够就不放行，退回 E563 夹预算）
  # 放行时才写 SLOW_LONG_SEC；冷路径（槽不在名单里）一个变量都不碰。
  SLOW_LONG_SEC=""
  case ",${SLOW_SLOT_LONG_JOB:-}," in
    *",$SLOT,"*)
      case ",${SLOW_SLOT_FORCE_GO:-}," in
        *",$SLOT,"*)
          _long="${SLOW_LONG_JOB_WALL_SEC:-21600}"
          case "$_long" in ''|*[!0-9]*) _long=21600 ;; esac
          [ "$_long" -lt 7200 ] && _long=7200
          _unit="embytg-runner.service"
          [ "$SLOT" != "1" ] && _unit="embytg-runner@${SLOT}.service"
          _uw="$(systemctl show -p TimeoutStartUSec --value "$_unit" 2>/dev/null || true)"
          # systemd 的时长是组合式（"2h" / "6h 45min" / "infinity"），逐 token 累加。
          # 顺序不能换：先 *ms 再 *min 再 *h 再 *s（"100ms" 会被 *s 误判成 100 秒）。
          # 查不到/看不懂一律留空 = 不放行（"看不见" 不能当成 "无上限"）。
          _uw_sec=""
          _uw_unlim=0
          if [ -n "$_uw" ]; then
            _uw_sec=0
            for _tok in $_uw; do
              case "$_tok" in
                infinity) _uw_unlim=1; _uw_sec=0; break ;;
                *ms) _uw_sec=$(( _uw_sec + ${_tok%ms} / 1000 )) ;;
                *min) _uw_sec=$(( _uw_sec + ${_tok%min} * 60 )) ;;
                *h) _uw_sec=$(( _uw_sec + ${_tok%h} * 3600 )) ;;
                *s) _uw_sec=$(( _uw_sec + ${_tok%s} )) ;;
                *) _uw_sec=""; break ;;
              esac
            done
          fi
          case "$_uw_sec" in ''|*[!0-9]*) _uw_sec="" ;; esac
          _need=$(( _long + 1800 ))
          if [ -z "$_uw_sec" ] || { [ "$_uw_unlim" != "1" ] && [ "$_uw_sec" -lt "$_need" ]; }; then
            log "SLOW_SLOT_LONG_REFUSED slot=$SLOT unit=$_unit TimeoutStartSec=${_uw:-未知} < 需要 ${_need}s（$((_long))s 预算+1800s 余量）—— 内层拉长会被 systemd 先杀，退回夹预算模式"
          else
            _prev_bud="${EMBYTG_LANE_UPLOAD_BUDGET_SEC:-未设}"
            export TG_UPLOAD_TIMEOUT="$_long"
            UPLOAD_OUTER_TIMEOUT=$(( _long + 1800 ))
            EMBYTG_LANE_UPLOAD_BUDGET_SEC=$(( _long - 300 ))
            export EMBYTG_LANE_UPLOAD_BUDGET_SEC
            SLOW_LONG_SEC="$_long"
            log "SLOW_SLOT_LONG slot=$SLOT 墙钟 ${_long}s（unit TimeoutStartSec=${_uw}）→ 上传预算 $((_long-300))s、外层 ${UPLOAD_OUTER_TIMEOUT}s、领片预算 $((_long-300))s（覆盖 E563 夹值 ${_prev_bud}s）"
          fi
          ;;
        *)
          log "SLOW_SLOT_LONG_IGNORED slot=$SLOT 在 SLOW_SLOT_LONG_JOB 里但不在 SLOW_SLOT_FORCE_GO 里（会先被 slow_slot 让路）"
          ;;
      esac
      ;;
  esac
  # ── E618（2026-12-14）：**FORCE_GO 只决定「让不让路」，不决定「领多大的片」。**
  # 现场（甲骨文本机 slot2，池表 0.03–0.04MB/s，17:00–17:35）：
  #   · slow_slot 用默认 6000s 算 cap=0.19GB < 0.25 最小可干量 → skip；
  #   · FORCE_GO 分支把它改写成裸 `go`（没有 cap），E563 注释里「cap 随之落到
  #     0.36GB，只领传得完的集」在代码路径上从未发生；
  #   · 结果连领 1.12GB / 759MB 的集，每轮传 2 段（~16MB）就 ETA_TOO_SLOW
  #     （剩余 1093MB÷0.03=33156s / 742MB÷0.03=22235s > 预算 21300s），0 字节入库。
  # 修法：预算定稿之后（含 E565 长单夹值）用**同一把尺子**重算 cap —— slow_slot
  # 带 SLOW_SLOT_FORCE_CAP=1 时永不让路，只把真实 cap 交出来；领不到 <=cap 的片
  # 就是 no_job（一次索引查询），比领一集必然传不完的（整集下载 + P1）便宜得多。
  if [ "${_SLOW_FORCE_HIT:-0}" = "1" ]; then
    _capv="$(SLOW_SLOT_FORCE_CAP=1 "$VENV" "$BASE/slow_slot.py" "$SLOT" 2>>"$BASE/logs/slow_slot.err" | head -1)"
    case "$_capv" in
      "go "*)
        SLOW_VERDICT="go ${_capv#go }"
        log "SLOW_SLOT_FORCE_CAP slot=$SLOT 按预算 ${EMBYTG_LANE_UPLOAD_BUDGET_SEC:-未设}s 重算 cap=${_capv#go }GB（只领传得完的片）" ;;
      *)
        SLOW_VERDICT="go"
        log "SLOW_SLOT_FORCE_CAP_UNAVAILABLE slot=$SLOT slow_slot 未给出 cap（${_capv:-无输出}）→ 本轮不设大小上限" ;;
    esac
  fi
  case "$SLOW_VERDICT" in
    skip|skip\ *)
      # 2026-12-12（E510）：**skip 的等待时间由判据自己给。**
      # 旧代码固定 `sleep 180`：slot6 的号 0.05MB/s、cap 恒 < 0.25GB 最小可干量，
      # 于是每 3'45" 醒一次、必然再 skip —— 3.5 小时 54 轮、0 字节，每轮还各花
      # 一次 LEASE_ACQUIRED + PROVISION(36 文件)。答案不会在 180 秒里变，
      # 再问的时机应当是「样本过期 / 重测间隔满」那一刻（slow_slot 算好给我们）。
      SLOW_WAIT=180
      case "$SLOW_VERDICT" in
        skip\ *) SLOW_WAIT="${SLOW_VERDICT#skip }" ;;
      esac
      case "$SLOW_WAIT" in ''|*[!0-9]*) SLOW_WAIT=180 ;; esac
      [ "$SLOW_WAIT" -lt 120 ] && SLOW_WAIT=120
      [ "$SLOW_WAIT" -gt 1800 ] && SLOW_WAIT=1800
      log "SLOW_SLOT_SKIP slot=$SLOT（本号实测过慢，让给快号；${SLOW_WAIT}s 后再判）"
      ROUND_REASON=slow_slot_skip
      # 空等期间把号还回去：别的机器要借这个号就能借（旧代码睡 180s 时也持有租约）
      lease_release
      sleep "$SLOW_WAIT"
      exit 0
      ;;
    "go "*)
      SLOW_CAP="${SLOW_VERDICT#go }"
      case "$SLOW_CAP" in
        ''|*[!0-9.]*) SLOW_CAP="" ;;
        *) SIZE_ARG="--max-size-gb $SLOW_CAP"
           log "SLOW_SLOT_CAP slot=$SLOT 本轮只领 <=${SLOW_CAP}GB（按实测吞吐推预算）" ;;
      esac
      ;;
  esac
fi
# E671：长单的 claim TTL 必须覆盖同一条已放行的外层墙钟，再留 30 分钟收尾余量。
# 冷路径为空，gha_next3 继续使用控制面默认 4h；不把慢号策略扩散到普通任务。
CLAIM_TTL_ARG=""
if [ -n "${SLOW_LONG_SEC:-}" ]; then
  case "$SLOW_LONG_SEC" in
    ''|*[!0-9]*) log "CLAIM_TTL_INVALID slow_long=$SLOW_LONG_SEC" ;;
    *) CLAIM_TTL_ARG="--claim-ttl $((SLOW_LONG_SEC + 1800))"
       log "CLAIM_TTL long=${SLOW_LONG_SEC}s+1800s → $((SLOW_LONG_SEC + 1800))s" ;;
  esac
fi
# 2026-12-10：**领单前先算这台机器装不装得下。**
# node2 是 30G 盘跑 3 条 lane。三条同时下传时 df 只剩 8G，slot4 领到一单
# 9GiB 的片，到 DISK_GUARD（下传前才检查）才被 cancel —— claim 白丢一轮。
# 三条 lane 各自只按自己的吞吐定 cap（可到 6.7G），谁也不知道另外两条占了多少。
# 这里在**领单前**就按本机真实可用空间定上限：
#   可用 = 剩余 + 本 lane 自己的暂存（下一单开头 rm -rf $MEDIA_DIR）
#          - DISK_GUARD 同款 8GiB 余量（同一个数，不另调参）
# 装不下就等，不领 —— 空转一轮远好过领了再 cancel（后者还会被 claim_reap 记一笔）。
# 2026-12-13 用户「①可以」：预留从 8GB 抬到 15GB。
# 为什么不是 35GB：现在整盘只剩 31GB，预留 35 会让 avail<1 → 直接 DISK_WAIT，那才是真停工。
# 15GB 下当前 avail≈16GB，单集 3-7GB 仍能跑，且两条 lane 同时领也留得住余量。
DISK_HEADROOM_GB="${DISK_HEADROOM_GB:-15}"
disk_avail_gb() {
  local own=0 free=0
  [ -d "$MEDIA_DIR" ] && own=$(du -sk "$MEDIA_DIR" 2>/dev/null | cut -f1)
  free=$(df -Pk "$BASE" 2>/dev/null | awk 'NR==2 {print $4}')
  echo $(( (${free:-0} + ${own:-0}) / 1024 / 1024 - DISK_HEADROOM_GB ))
}
# df 读不到就**不要**按磁盘限流：读不到 ≠ 没空间。把一条 lane 因为一次
# df 失败钉死在 DISK_WAIT 上，比偶尔白领一单坏得多。
_FREE_KB=$(df -Pk "$BASE" 2>/dev/null | awk 'NR==2 {print $4}')
case "${_FREE_KB:-}" in
  ''|*[!0-9]*|0) AVAIL_GB=""
                 log "DISK_BUDGET_UNKNOWN df 读不到 $BASE 的剩余空间，本轮不按磁盘限流" ;;
  *) AVAIL_GB=$(disk_avail_gb) ;;
esac
if [ -n "$AVAIL_GB" ] && [ "$AVAIL_GB" -lt 1 ]; then
  # 只有真被卡住时才动 _keep：平时要保留下单要复用的那份（E157，省源站配额）。
  prune_keep ""
  AVAIL_GB=$(disk_avail_gb)
fi
if [ -n "$AVAIL_GB" ] && [ "$AVAIL_GB" -lt 1 ]; then
  _own_kb=$( [ -d "$MEDIA_DIR" ] && du -sk "$MEDIA_DIR" 2>/dev/null | cut -f1 || echo 0 )
  log "DISK_WAIT free=$(( ${_FREE_KB:-0} / 1048576 ))GiB own_media=$(( ${_own_kb:-0} / 1048576 ))GiB avail=${AVAIL_GB}GiB（装不下就不领）"
  ROUND_REASON=disk_wait
  sleep 120
  exit 0
fi
# 吞吐预算与磁盘预算各走各的参数：
#   --max-size-gb  = 慢号吞吐预算（显式指定，gha_next3 不再叠 E174 限流）
#   --disk-cap-gb  = 本机磁盘可用（只做上限的上限，与吞吐/时段上限取小）
DISK_ARG=""
if [ -n "$AVAIL_GB" ] && [ "$AVAIL_GB" -ge 1 ]; then
  DISK_ARG="--disk-cap-gb $AVAIL_GB"
  log "DISK_BUDGET slot=$SLOT avail=${AVAIL_GB}GB（作为 --disk-cap-gb，不改 max-size）"
fi
# 2026-12-04（E341）：断流闸门放在慢号让路之后 —— 让路的 lane 不消耗 probe 令牌。
if [ "${TG_UPLOAD_BREAKER:-1}" != "0" ] && ub_available; then
  UB_JSON="$(ub_cli --gate --slot "$SLOT" 2>>"$BASE/logs/upload_health.err")"
  UB_RC=$?
  if [ "$UB_RC" = "75" ]; then
    UB_WAIT=$(printf '%s' "$UB_JSON" | sed -n 's/.*"wait_sec": *\([0-9]*\).*/\1/p' | head -1)
    case "$UB_WAIT" in ''|*[!0-9]*) UB_WAIT=600 ;; esac
    [ "$UB_WAIT" -lt 30 ] && UB_WAIT=30
    [ "$UB_WAIT" -gt 600 ] && UB_WAIT=600
    log "UPLOAD_HOLD slot=$SLOT wait=${UB_WAIT}s $UB_JSON"
    ROUND_REASON=upload_hold
    sleep "$UB_WAIT"
    exit 0
  fi
fi
SKIP_HIGHER=""
for L in $LANES_ORDER; do
  RUN_KEY="$(date -u +%Y%m%d_%H%M%S)-slot${SLOT}-${L}-$(openssl rand -hex 3)"
  RUN_KEYS+=("$RUN_KEY")
  # 2026-11-24（E204）：**换 lane 重试前必须先收掉上一次的心跳。**
  # 否则一个 run_one 跑 3 条 lane 就留 3 个心跳，各自刷自己的 .hb →
  # 那几个 run 的 session 租约永远"活着" → 四个号被钉死 → 全线 no_session。
  # （实测 09:35 那批 152 秒还在刷的心跳，就是前几次尝试遗留的。）
  if [ -n "${RUN_HB_PID:-}" ]; then
    kill "$RUN_HB_PID" 2>/dev/null || true
    rm -f "$BASE/run/${RUN_HB_KEY:-}.hb" 2>/dev/null || true
  fi
  # 外部心跳循环同理：不收掉它，之前那条 run 的心跳会被一直续命成「活着」。
  if [ -n "${RUN_HB_REMOTE_PID:-}" ]; then
    kill "$RUN_HB_REMOTE_PID" 2>/dev/null || true
    RUN_HB_REMOTE_PID=""
  fi
  RUN_HB_KEY="$RUN_KEY"
  # 心跳：上传进程 argv 里没有 run_id，判活只能靠它（gha_state._hb_fresh）
  mkdir -p "$BASE/run"
  # 2026-11-24：心跳子进程**必须关掉 fd 9/8**（slot 锁与恢复锁）。
  # 这是结构闸：即使哪天又漏了 kill，泄漏的子进程也拿不住 slot 锁，
  # 最坏只是留下一个 .hb 文件，不会把整条 lane 锁死 8 小时。
  # 2026-11-24（E203）：**心跳必须跟着 run_one 的命走。**
  # 原来写的是 `while :` —— run_one 退出、被 kill、甚至整条 lane 崩掉，
  # 心跳子进程照样每 30 秒刷一次时间戳。结果：gha_state._hb_fresh 永远判"活着"，
  # 那个 session 租约永远不会被回收 → 四个号全被"僵尸心跳"钉死 →
  # 所有 lane 刷 no_session（实测 09:00-09:33 有 13 次/半小时）。
  # 现在用 `kill -0 $$` 跟父进程绑定：父进程一没，心跳自己退出并删掉自己的文件。
  # 2026-12-08：**判活改用 flock，不用 kill -0 $$。**
  # kill -0 只看 PID 是否存在，父进程死后 PID 被别的进程复用 → 心跳永远判「活着」，
  # 租约永不回收（slot1 曾因此空转一整天）。flock 是内核持有的，进程一死必释放。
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
    rm -f "$BASE/run/$RUN_KEY.hb" 2>/dev/null ) >/dev/null 2>&1 &
  RUN_HB_PID=$!
  # 2026-11-30：**外部执行方（个人 PC / 将来的云盒）必须把心跳写到控制面。**
  # 控制面只认 /opt/embytg-runner/run/<run_id>.hb；外部机器的本地心跳控制面看不见，
  # 于是「这台机器还活着吗」永远无解：claim 只能等 150 分钟硬超时才回收（一集被锁 2.5h），
  # 而真在跑的外部任务在第 150 分钟又会被误杀（白烧一次下载+上传）。
  # 实测 2026-11-30 slot5（个人 PC）领走国色芳华 S02E14 后掉线，控制面无任何存活证据。
  # 口径统一成「谁跑谁往控制面写」：本机控制面直写（上面那个循环），外部走 ssh_o。
  if [ "${EMBYTG_LOCAL_CONTROL:-0}" != "1" ]; then
    ( exec 9>&- 8>&- 7>&-
      exec 6>"$ALIVE" 2>/dev/null || exit 0
      while :; do
        if flock -n 6 2>/dev/null; then        # 父进程没了就停
          ssh_o "rm -f /opt/embytg-runner/run/$RUN_KEY.hb" >/dev/null 2>&1
          exit 0
        fi
        ssh_o "mkdir -p /opt/embytg-runner/run && date +%s > /opt/embytg-runner/run/$RUN_KEY.hb" >/dev/null 2>&1
        sleep 60
      done ) >/dev/null 2>&1 &
    RUN_HB_REMOTE_PID=$!
  fi
  RUN_HB_PIDS+=("$RUN_HB_PID")
  WORK="$BASE/work/$RUN_KEY"
  JOB="$WORK/job.json"
  mkdir -p "$WORK"
  MAX_ATTEMPTS=8
  [ "$L" = "new" ] && MAX_ATTEMPTS=30
  [ "$L" = "new2" ] && MAX_ATTEMPTS=30
  [ "$L" = "new3" ] && MAX_ATTEMPTS=30
  [ "$L" = "new4" ] && MAX_ATTEMPTS=30
  [ "$L" = "new5" ] && MAX_ATTEMPTS=30
  # 2026-12-13：12 → 120。实测 fill 队列 399 部里大量「确认无源」的死条目，
  # 12 次尝试在游标附近就被死条目吃光 → 六条 lane 同时 no_job 空转、
  # 近 30 分钟只出 1 单。配合 gha_next3 的「全集冷却条目直接跳过」
  # （一次跳掉 76 条），120 次才够走到真正有源的条目（实测 170 次探到一单）。
  [ "$L" = "fill" ] && MAX_ATTEMPTS=120
  [ "$L" = "upgrade2" ] && MAX_ATTEMPTS=300
  SOURCE_ARG=""
  BUDGET_ARG=""
  [ -n "$SOURCE_ALLOW" ] && SOURCE_ARG="--source-allow '$SOURCE_ALLOW'"
  # 2026-12-14（E612）：把**本机** `_keep` 清单带给控制面（base64：空格/汉字不用转义）。
  # 控制面据此只给「字节确实在这台机器上」的槽位发代传单 —— 远端 lane 自己下完却
  # 没传上去的整集，从此能被重新领走（KEEP_HIT），不用再从源站下一遍。
  # 实测依据：node2 slot5/6 各有一份 1.06GB / 2.02GB 的整集躺在 `_keep` 里，
  # 那两集库里缺、队列里也有，旧代码永远发不到它们（E587 ①）。
  # `EMBYTG_KEEP_REPORT=0` 可关（回滚开关）。
  KEEP_ARG=""
  if [ "${EMBYTG_KEEP_REPORT:-1}" != "0" ] && [ -d "$KEEP_DIR" ]; then
    KEEP_B64=$(find "$KEEP_DIR" -maxdepth 1 -type f -printf '%s\t%f\n' 2>/dev/null | base64 -w0 2>/dev/null)
    [ -n "$KEEP_B64" ] && KEEP_ARG="--keep-b64 $KEEP_B64"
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
    # 2026-12-11（E472）：**余量扣在飞之后还剩多少，就只准领多大。**
    # 闸门只在两次任务之间被问一次，领到一单不做上限校验的话，这一单的
    # 出口字节早就超出余量（12-10 20:24 就是这样越过 320GB 的）。
    # claim_cap_gb = 日上限 − 已落地 − 本机在飞 claim；交给 gha_next3 的
    # --budget-cap-gb 只做「上限的上限」（min），不置 _size_explicit，
    # 慢号的吞吐限流仍然生效（同 --disk-cap-gb 的形状，E457）。
    BUDGET_CAP=$(printf '%s' "$GATE_OUT" | sed -n 's/.*"claim_cap_gb": *\([0-9.]*\).*/\1/p' | head -1)
    case "$BUDGET_CAP" in
      ''|*[!0-9.]*) ;;
      *) BUDGET_ARG="--budget-cap-gb $BUDGET_CAP"
         log "BUDGET_CLAIM_CAP lane=$L cap=${BUDGET_CAP}GB $GATE_OUT" ;;
    esac
  fi
  # 2026-11-23：**必须带 worker 身份。** 原来这里不传 EMBYTG_WORKER，
  # gha_next3 落到默认值 "local" —— job_claim 里所有本机记录都是同一个
  # worker，worker_stat 的成功率/连续失败就分不清是哪条 lane，
  # 不健康剔除也就无从谈起（PC 之所以能看到 slot5，是因为它另外传了）。
  sweep_owner=$(printf '%s' "${EMBYTG_SWEEP_OWNER:-$HOSTNAME}" | sha256sum | cut -c1-16)
  if ! ssh_o "cd /opt/embytg/pipeline && EMBYTG_SWEEP_OWNER=$sweep_owner EMBYTG_SKIP_HIGHER=$SKIP_HIGHER EMBYTG_WORKER=slot$SLOT EMBYTG_RUN_SLOT=$SLOT python3 gha_next3.py --lane '$L' --run-id '$RUN_KEY' --max-attempts $MAX_ATTEMPTS --max-active $MAX_ACTIVE --lock-wait 1800 $CLAIM_TTL_ARG $SOURCE_ARG $SIZE_ARG $DISK_ARG $BUDGET_ARG $KEEP_ARG" >"$JOB" 2>"$WORK/next.err"; then
    log "CLAIM_TRANSPORT_FAILED lane=$L"
    sleep 2
    if ! ssh_o "pgrep -af 'gha_next3.py.*$RUN_KEY' >/dev/null 2>&1"; then
      cancel_claim claim_transport_failed
    else
      log "CLAIM_TRANSPORT_STILL_RUNNING run=$RUN_KEY"
    fi
    ERRORS=1
    case "$L" in fill|upgrade|upgrade2) ROUND_REASON=claim_transport_failed; exit 1 ;; esac
    continue
  fi
  JOB_JSON="$(json_last "$JOB" 2>/dev/null || echo '{}')"
  OK=$($VENV -c 'import json,sys; print(1 if json.loads(sys.argv[1]).get("ok") else 0)' "$JOB_JSON" 2>/dev/null || echo 0)
  if [ "$OK" = "1" ]; then
    # 2026-11-15：**job.json 必须只留一条对象。**
    # gha_next3 在扫描闸门重试时先 emit 一条 {"scan_gate_retry": ...} 再 emit 真正的 job，
    # 直接重定向到 job.json 就是两行 JSON —— 下游 gha_download.py 用 json.load()
    # 读它会抛 `Extra data: line 2 column 1`，表现为「刚 CLAIMED 就 DOWNLOAD failed rc=1」，
    # 而 claim 随即被取消，白跑一轮（实测 slot2 龙珠超 E3）。
    printf '%s\n' "$JOB_JSON" >"$JOB"
    CLAIM_ACTIVE=1
    SELECTED=1
    ACTIVE_LANE="$L"
    ROUND_STAGE=claimed
    SUMMARY=$($VENV -c 'import json,sys; d=json.loads(sys.argv[1])["job"]; print("%s S%02dE%02d %s %s" % (d.get("series"), int(d.get("season",0)), int(d.get("ep",0)), d.get("quality"), d.get("lane")))' "$JOB_JSON" 2>/dev/null || echo claimed)
    log "CLAIMED $SUMMARY"
    break
  fi
  REASON=$($VENV -c 'import json,sys; d=json.loads(sys.argv[1]); print(d.get("reason") or d.get("error") or "bad_json")' "$JOB_JSON" 2>/dev/null || echo bad_json)
  if [ "$L" != "upgrade2" ]; then
    policy note --lane "$(policy_lane "$L")" --result "$REASON"
  fi
  case "$REASON" in
    lane_done)
      log "LANE_DONE lane=$L reason=$REASON"
      if [ "$L" != "upgrade2" ]; then
        policy mark-done --lane "$(policy_lane "$L")" --reason "$REASON"
      fi
      ;;
    empty_queue)
      case "$L" in
        new|new2|new3|new4|new5)
          log "NEW_QUEUE_EMPTY"
          ;;
        *)
          mark_lane_done "$L" "$REASON"
          log "LANE_DONE lane=$L reason=$REASON"
          ;;
      esac
      ;;
    no_queue)
      log "LANE_NO_QUEUE lane=$L"
      ERRORS=1
      case "$L" in fill|upgrade|upgrade2) ROUND_REASON=$REASON; break ;; esac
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
      log "GLOBAL_STOP lane=$L reason=$REASON"
      ERRORS=1
      break
      ;;
    max_active)
      log "CAPACITY_FULL lane=$L active=$($VENV -c 'import json,sys; print(json.load(open(sys.argv[1],encoding="utf-8")).get("active","?"))' "$JOB" 2>/dev/null || echo ?)"
      CAPACITY=1
      break
      ;;
    scan_pending)
      log "SCAN_PENDING lane=$L $JOB_JSON"
      ROUND_REASON=scan_pending
      # E696：scan_pending 有两种，必须分开对待：
      #  ① 带 "requested" 字段 = 更高优先级车道还有没扫完的条目，本车道让路 → 退出本轮；
      #  ② 不带 requested = 本车道这轮扫了 attempts 条都没找到可领的（sweep 未完成，partial）。
      #     旧代码这里一律 exit 0：慢号（cap≤0.6GB）在 fill 上每 20~40s 空转一轮 0 字节，
      #     而 upgrade(2000 条)/new(1473 条) 永远轮不到 —— 实测 12-18 14:45 slot2 近 1h
      #     113 轮全 idle、slot3/4 各 82 轮，四槽合计 0 字节。
      #     现在按 no_job 处理：落到 case 后面（fill 交还 fill-first lease 后试 upgrade/new）。
      if printf '%s' "$JOB_JSON" | grep -q '"requested"'; then
        exit 0
      fi
      case "$L" in
        fill|upgrade|upgrade2) SKIP_HIGHER="${SKIP_HIGHER:+$SKIP_HIGHER,}$L" ;;
        *) exit 0 ;;
      esac
      ;;
    no_job)
      SKIPS=$($VENV -c 'import json,sys; print(json.dumps(json.loads(sys.argv[1]).get("skip_reasons") or {},separators=(",",":"),sort_keys=True))' "$JOB_JSON" 2>/dev/null || echo unknown)
      log "NOJOB lane=$L reason=$REASON skip_reasons=$SKIPS"
      if [ "$L" = "fill" ] && printf '%s' "$JOB_JSON" | grep -q "priority_series_blocked"; then
        # fill 的优先级规则只表示「本轮 fill 候选被挡住」，不代表整个
        # runner 无事可做。继续尝试后面的 upgrade/new，避免 slot1/2
        # 每次都在这里睡 300 秒而闲置账号。
        PRIORITY_BLOCKED=1
        ROUND_REASON=priority_series_blocked
        log "PRIORITY_SERIES_BLOCKED lane=fill; continue upgrade/new"
        continue
      fi
      ;;
    source_budget)
      log "NOJOB lane=$L reason=$REASON"
      ;;
    no_session)
      # 2026-12-05：号池只有 slot1/2 两个号，远端 lane（3-6）必须租到其中一个；
      # 本机两条 lane 都在跑时远端必然 no_session。这是「等地」不是故障 ——
      # 按失败退出会让 systemd 每 45 秒重启一轮（实测 lane3 一小时内 268 次，
      # 真错误全被重启噪音埋掉）。空等一轮后正常退出，systemd 下轮再来。
      log "NOJOB lane=$L reason=$REASON"
      lease_release
      sleep 120
      exit 0
      ;;
    session_too_slow)
      # E234（2026-11-29 08:05「整单失败×44」）：号被限速到连最小一集都传不完。
      # 不领片是**正确行为**，不是错误（旧版让它领片 → 白跑 11 分钟 + 整片下载）。
      log "NOJOB lane=$L reason=$REASON"
      ;;
    *)
      log "NOJOB lane=$L reason=$REASON"
      ERRORS=1
      case "$L" in fill|upgrade|upgrade2) ROUND_REASON=$REASON; break ;; esac
      ;;
  esac
  # fill 是严格第一优先级。若本轮 fill 没有可执行任务，释放临时的
  # fill-first 资格，再按普通预约规则尝试 upgrade/new；不能让空 fill
  # 持续挡住夜窗或其他机器。
  if [ "$L" = "fill" ] && [ "$SELECTED" != "1" ]; then
    lease_release
    if ! lease_acquire post-fill; then
      ROUND_REASON=lease_busy
      run_summary
      sleep 90
      exit 0
    fi
    lease_renew_loop
  fi
done

if [ "$SELECTED" != "1" ]; then
  if [ "$PRIORITY_BLOCKED" = "1" ]; then
    log "IDLE_PRIORITY_BLOCKED wait=${PRIORITY_BLOCKED_WAIT_SEC:-300}s"
    sleep "${PRIORITY_BLOCKED_WAIT_SEC:-300}"
    exit 0
  fi
  # 2026-12-18：scan_pending 是源侧扫描未完成/本轮没有候选，不是故障。
  # auto loop 原先把这种短轮次按 20s 重试，慢号会持续拿租约、扫 20 条、0 字节退出，
  # 形成 slot 空转和日志噪声。让路后按确定性冷却等待，下一轮仍会重新检查队列。
  if [ "${ROUND_REASON:-}" = "scan_pending" ]; then
    _scan_wait="${SCAN_PENDING_BACKOFF_SEC:-180}"
    case "$_scan_wait" in ''|*[!0-9]*) _scan_wait=180 ;; esac
    [ "$_scan_wait" -lt 60 ] && _scan_wait=60
    [ "$_scan_wait" -gt 900 ] && _scan_wait=900
    log "SCAN_PENDING_BACKOFF wait=${_scan_wait}s"
    sleep "$_scan_wait"
    exit 0
  fi
  # 预算闸门要求等待：直接按闸门给的秒数睡，别落进「no_job 睡 180/900」那套
  # —— 那会把节流周期和预算节奏错开，等回来时窗口已经又被打满。
  if [ "$BUDGET_PAUSE" = "1" ]; then
    log "IDLE_BUDGET_PAUSE wait=${BUDGET_WAIT}s"
    ROUND_REASON=budget_pause
    # 本机额度用尽时**先把号让出去**：别的机器有自己的出口额度，
    # 这段等待期它可以用同一个 session 干活（租约互斥保证不会撞车）。
    lease_release
    sleep "$BUDGET_WAIT"
    exit 0
  fi
  if [ "$PAUSED" = "1" ]; then
    log "IDLE_PAUSED"
    ROUND_REASON=paused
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
    elif [ "$REASON" = "session_too_slow" ]; then
      # E234：号进池冷却（默认 30 分钟）期间不烧任何配额；5 分钟后来看有没有
      # 别的号空出来。别用 180/900 —— 好号随时可能释放租约。
      sleep 300
    elif [ "$REASON" = "source_budget" ]; then
      # 2026-11-14：**必须加抖动**。
      # 原来固定 sleep 60，而节流器的槽位周期也是整数分钟 ——
      # 固定重试周期会与槽位**阶段锁定**：要么每次都撞开放，
      # 要么每次都撞关闭（实测连续 40 分钟 0 集就是这么来的）。
      # 60~119 秒随机，几轮内就会错开。
      sleep $((60 + RANDOM % 60))
    else
      # 2026-11-14：原来这里写的是
      #   elif [ "$MODE" = "new" ] || [ "new3" ] || [ "new4" ] || [ "new5" ]; then sleep 600
      #   else sleep 900
      # **漏了 new2** —— 而 new2 正是 Oracle 本机这条 lane，于是它每次都掉进
      # else 空等 900 秒（15 分钟）。这是"列表式匹配漏一项"的经典写法，
      # 每加一条 lane 就得记得改这里。
      # 改成 case 前缀匹配，new/new2/new3/new4/new5 一次覆盖；
      # 且 no_job 多半是临时状态（series_active / cooldown），180 秒就够。
      case "$MODE" in
        new|new2|new3|new4|new5) sleep 180 ;;
        *) sleep 900 ;;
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
MEDIA_NAME=$($VENV -c 'import json,sys; d=json.load(open(sys.argv[1],encoding="utf-8")); print((d.get("job") if d.get("ok") else d).get("name") or "")' "$JOB" 2>/dev/null || echo "")
# 下传前先给 _keep 减重（E357）：磁盘被历史缓存吃满时，DISK_GUARD 会让
# 「领到单」变成 0 字节失败。protect 传本单要复用的文件名，别把复用件删了。
prune_keep "$MEDIA_NAME"
FREE_KB=$(df -Pk "$BASE" | awk 'NR==2 {print $4}')
FREE_KB="${FREE_KB:-0}"
NEED_KB=$(( JOB_BYTES / 1024 + 8 * 1024 * 1024 ))
if [ "$FREE_KB" -lt "$NEED_KB" ]; then
  log "DISK_GUARD free=$((FREE_KB / 1024 / 1024))GiB need=$((NEED_KB / 1024 / 1024))GiB"
  ROUND_REASON=disk_guard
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
    KEEP_HIT_NAME="$MEDIA_NAME"
    KEEP_HIT_SIZE="$HAVE_SIZE"
    KEEP_HIT_ID=$(stat -c '%d:%i' "$KEEP_DIR/$MEDIA_NAME" 2>/dev/null || echo "")
    if [ -n "$KEEP_HIT_ID" ]; then
      printf '%s\n%s\n%s\n' "$KEEP_HIT_NAME" "$KEEP_HIT_SIZE" "$KEEP_HIT_ID" >"$WORK/.keep_hit"
      chmod 600 "$WORK/.keep_hit" 2>/dev/null || true
    else
      log "KEEP_HIT_ID_UNAVAILABLE name=$MEDIA_NAME"
    fi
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
ROUND_STAGE=preflight
# E614（2026-12-14，复盘官）：**凭据闸门前置到下载之前。**
# 实测 24h：13 次上传失败里 2 条 rc=9（SESSION_LEASE_DENIED /
# SESSION_LEASED_ELSEWHERE），台账 bytes 675.0MB + 1385.9MB —— 2.06GB 源站
# 流量在「拒绝上传」之前就下完了，还各白占一轮 lane 租约（attempt 1/2 都撞）。
# 预检 rc=9 时这一轮**一个字节都不下**，并且用结构化 reason 释放 claim。
if [ -n "${SLOT:-}" ] && [ "${SLOT:-0}" != "0" ]; then
  if "$VENV" "$BASE/pc_upload.py" --preflight --session-slot "$SLOT" >"$WORK/preflight.log" 2>&1; then
    :
  else
    PRE_RC=$?
    if [ "$PRE_RC" -eq 9 ]; then
      PRE_ERR=$(grep -aoE "SESSION_LEASE[A-Z_]*" "$WORK/preflight.log" 2>/dev/null | head -1)
      log "PREFLIGHT_LEASE_DENIED rc=9 ${PRE_ERR:-SESSION_LEASE_DENIED} skip_bytes=$JOB_BYTES (下载前拒绝)"
      cancel_claim "${PRE_ERR:-SESSION_LEASE_DENIED}" --cred-busy
      CLAIM_ACTIVE=0
      exit 9
    fi
    # 预检自身坏了不许停摆：只记一行，照常下载（fail open）。
    log "PREFLIGHT_SKIPPED rc=$PRE_RC（非租约冲突，照常下载）"
  fi
fi
ROUND_STAGE=download
task_checkpoint download
LOCAL_MEDIA=0
if [ -n "${MEDIA_NAME:-}" ] && [ -s "$MEDIA_DIR/$MEDIA_NAME" ]; then LOCAL_MEDIA=1; fi
RUN_TIMES="$LOCAL_MEDIA,$(date +%s)"
timeout "$TG_DOWNLOAD_TIMEOUT" "$VENV" "$BASE/gha_download.py" --job "$JOB" --out-dir "$MEDIA_DIR" $RESUME_ARGS --chunk-mib 128 >"$WORK/download.log" 2>&1
DOWNLOAD_RC=$?
RUN_TIMES+=",$(date +%s),$DOWNLOAD_RC"
save_run_times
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

ROUND_STAGE=upload
UPLOAD_OK=0
: >"$WORK/upload.log"
UP_BYTES=0
if [ -n "${MEDIA_NAME:-}" ] && [ -f "$MEDIA_DIR/$MEDIA_NAME" ]; then
  UP_BYTES=$(stat -c %s "$MEDIA_DIR/$MEDIA_NAME" 2>/dev/null || echo 0)
fi
for attempt in 1 2; do
  if [ "$attempt" = 1 ]; then task_checkpoint upload; else task_checkpoint retry; fi
  printf '\n=== upload attempt %s ===\n' "$attempt" >>"$WORK/upload.log"
  RUN_TIMES+=",$(date +%s)"
  timeout "$UPLOAD_OUTER_TIMEOUT" "$VENV" "$BASE/gha_upload.py" --job "$JOB" --media-dir "$MEDIA_DIR" --manifest-out "$WORK/manifest.path" >>"$WORK/upload.log" 2>&1
  UPLOAD_RC=$?
  RUN_TIMES+=",$(date +%s),$UPLOAD_RC"
  save_run_times
  UPLOAD_ATTEMPTS=$attempt
  if [ "$UPLOAD_RC" -eq 0 ]; then
    UPLOAD_OK=1
    break
  fi
  log "UPLOAD attempt $attempt failed rc=$UPLOAD_RC; resuming from manifest"
  # E164：两种情况重试第二次没有意义，直接走失败收尾（claim 释放、文件留 _keep）：
  #   rc=6 零进展：一个分片都没落地（实测两次 attempt 结果完全相同，白占 30 分钟）
  #   rc=3 QuotaRest：TG 要求按秒休息，立刻重试只会再撞一次额度
  # E216：rc=7 = 整单 ETA 超预算（这个号当前速率跑不完这个文件）。
  #   同号重试只会再烧一个完整预算周期；已完成区段在 manifest 里，换个号复领续传。
  # 关掉本策略：TG_UPLOAD_SKIP_RETRY_ZERO_PARTS=0
  if [ "${TG_UPLOAD_SKIP_RETRY_ZERO_PARTS:-1}" = "1" ] && { [ "$UPLOAD_RC" -eq 6 ] || [ "$UPLOAD_RC" -eq 3 ] || [ "$UPLOAD_RC" -eq 7 ] || [ "$UPLOAD_RC" -eq 8 ]; }; then
    log "UPLOAD_SKIP_RETRY rc=$UPLOAD_RC（零进展/额度休息/ETA超预算/无频道权限）；不再重试，文件留给下一次 claim 复用"
    break
  fi
  [ "$attempt" -eq 1 ] && sleep 15
done
# E182：把上传结果记进台账（断流闸门的唯一输入）。成功/失败都要记，
# 否则闸门只看得到失败、看不到恢复，会一直按着不放。
if [ "$UPLOAD_OK" != "1" ]; then
  # 2026-11-23：失败必须留一条**带原因**的日志行。原来只有 "attempt N failed rc=X"，
  # 事后查日志得翻 upload.log 才知道是超时、额度还是分片全丢。日检只看这一行。
  # 2026-11-27（E224）：ZERO_PROGRESS / STALL_NO_PART 是 E221 僵死闸门的**结论行**，
  # 原正则只认 error/failed/timeout… → 零进展的整单在 loop.log 里永远记
  # `reason=unknown`，08:05 那 39 条失败事后根本分不清是僵死还是别的原因。
  # 2026-12-04（E348）：`--session-slot 超出可用会话数` / `在本机不存在` 是
  # SystemExit 的中文文案，不在旧正则里 → slot3 六次失败全部记成 reason=unknown
  # （12:00 的两条 P1 就是靠这个盲区才显得「无因可查」）。SystemExit 一律要留因。
  _last_err="$(grep -iE "ZERO_PROGRESS|STALL_NO_PART|NO_ADMIN_CHANNEL|SystemExit|超出可用会话数|在本机不存在|error|failed|timeout|FloodWait|limit|ETA_TOO_SLOW" "$WORK/upload.log" 2>/dev/null | tail -1 | cut -c1-140)"
  log "UPLOAD_FAILED run=$RUN_KEY rc=${UPLOAD_RC:-?} reason=${_last_err:-unknown}"
fi
if [ "$UPLOAD_OK" = "1" ] && ub_available; then
  # E407：客户端节点（node2-qwen）没有 control-plane 的 pipeline 目录，
  # 过去无条件调用会每单往 upload_health.err 里堆一条
  # "can't open file '/opt/embytg/pipeline/upload_health.py'"；台账也没记上。
  # 有文件才记，没文件就跳过（client_probe 那边同理）。
  ub_cli --record ok --rc 0 --bytes "$UP_BYTES" \
    --claim "$RUN_KEY" --lane "${ACTIVE_LANE:-$MODE}" --slot "$SLOT" --err="" \
    >>"$BASE/logs/upload_health.err" 2>&1 || true
fi
if [ "$UPLOAD_OK" != "1" ]; then
  log "UPLOAD failed after retry; see $WORK/upload.log"
  # 2026-12-14：AuthKeyDuplicated / AUTH_KEY_UNREGISTERED 是**账号级**故障
  # （授权直接作废），必须能被分类出来并上报账号台账，否则只会在 worker 维度
  # 被剔除一次、换个机器又去试同一个号。
  UP_ERR=$(grep -a -E "ZERO_PROGRESS|ETA_TOO_SLOW|STALL_NO_PART|worker 超时|FloodWait|RPC 超时|QuotaRest|no manifest|AuthKeyDuplicated|AUTH_KEY_DUPLICATED|AUTH_KEY_UNREGISTERED|SESSION_LEASE_DENIED|SESSION_LEASED_ELSEWHERE|SESSION_LEASE_RACE|缺少真实画质/登记字段" "$WORK/upload.log" \
            | tail -1 | tr -d '\r' | cut -c1-180)
  # E614（2026-12-14，复盘官）：词表没命中 ≠ 没有原因。实测 24h 13 次失败里
  # 3 条（23%）err 为空，retro 报成不可行动的 `no_err`：
  #   ① 熔城 S01E09 —— 13/13 段全传完（1.70GB/630s）后收尾报「job 缺少真实
  #      画质/登记字段」，整份上传被丢掉，台账却什么都没记；
  #   ②③ 两条凭据租约拒绝（见上面预检那段的 2.06GB）。
  # 兜底取 upload.log 最后一行非空内容：宁可记一条原文，也不要留空账。
  if [ -z "$UP_ERR" ]; then
    UP_ERR=$(grep -av '^[[:space:]]*$' "$WORK/upload.log" 2>/dev/null \
              | tail -1 | tr -d '\r' | cut -c1-180)
    [ -n "$UP_ERR" ] && UP_ERR="TAIL: $UP_ERR"
  fi
  case "$UP_ERR" in
    *AuthKeyDuplicated*|*AUTH_KEY_DUPLICATED*|*AUTH_KEY_UNREGISTERED*)
      # B-2026-12-14-02：上报必须带 run/host，否则台账里只有槽号，
      # 事后在 work/<run_id>/upload.log 里对不上原文（07:45 那次就是这样丢的）。
      ssh_o "cd /opt/embytg/pipeline && EMBYTG_ACTOR=run_one python3 accounts.py event --slot $SLOT --kind auth_dup --detail 'run=${RUN_KEY:-?} host=$(hostname) rc=${UPLOAD_RC:-?}'" \
        >>"$BASE/logs/account_event.log" 2>&1 || true
      log "ACCOUNT_AUTH_DUP slot=$SLOT 已上报账号台账（连续 2 次将隔离并 P1）"
      ;;
  esac
  if ub_available; then
    ub_cli --record fail --rc "$UPLOAD_RC" --bytes "$UP_BYTES" \
      --claim "$RUN_KEY" --lane "${ACTIVE_LANE:-$MODE}" --slot "$SLOT" --err="$UP_ERR" \
      >>"$BASE/logs/upload_health.err" 2>&1 || true
  fi
  # E157：源文件不要跟着 media.slotN 一起被 rm 掉。留到 _keep，下一单硬链接复用；
  # 同一份字节第二次仍失败 → 判为坏件，删掉不再复用（否则会无限重传同一坏文件）。
  if [ -n "$MEDIA_NAME" ] && [ -f "$MEDIA_DIR/$MEDIA_NAME" ]; then
    mkdir -p "$KEEP_DIR"
    if [ -f "$KEEP_DIR/$MEDIA_NAME" ]; then
      # 2026-12-11（每日深挖·产能）：rc=9 = 凭据闸门拒绝，字节本身没被判坏；
      # 这条路径删掉 keep 副本会让下一轮重下一整集（实测 191MB 白下）。
      if [ "${UPLOAD_RC:-0}" = "9" ]; then
        log "KEEP_LEASE_BUSY name=$MEDIA_NAME (rc=9，保留字节待重试)"
      else
        rm -f "$KEEP_DIR/$MEDIA_NAME"
        log "KEEP_DROP name=$MEDIA_NAME (same bytes failed twice)"
      fi
    else
      mv -f "$MEDIA_DIR/$MEDIA_NAME" "$KEEP_DIR/$MEDIA_NAME" 2>/dev/null \
        && log "KEEP_SAVE name=$MEDIA_NAME bytes=$(stat -c %s "$KEEP_DIR/$MEDIA_NAME" 2>/dev/null || echo 0)"
    fi
  fi
  if [ "${UPLOAD_RC:-0}" = "9" ]; then
    # 2026-12-10：rc=9 = pc_upload 的凭据闸门拒绝（同机/跨机另一个进程持有这份
    # session）。这是「让路」，不是这集的失败 —— 记 lease_busy，不进按集冷却。
    cancel_claim lease_busy
  else
    cancel_claim upload_failed
  fi
  # 2026-12-09（产能官）：**放弃 claim 必须回查，不能"调过就算"。**
  # 实测 slot5 06:08 ZERO_PROGRESS 退出后，06:10–06:38 连续 15 轮
  # `NOJOB reason=no_session`（约 30 分钟零产量），06:39 才自愈。no_session
  # 的唯一来源是 session_slot() 抢不到 slot:N 锁，而该锁只由 cancel_claim →
  # gha_cancel 里的 GS.slot_release 归还；这一环没做成就是「自己的死锁把自己
  # 钉死」，且日志里只有 no_session，看不出是谁的锁。
  # 所以这里回查两件事：claim 行还在不在、slotN 锁还是不是我这个 run_id。
  # 归还调用只删 run_id 匹配的锁（GS.slot_release 自带判据），不会碰别人。
  if ssh_o "ls /opt/embytg/pipeline/.gha_claims/ 2>/dev/null | grep -q '$RUN_KEY'"; then
    log "CANCEL_VERIFY_FAILED claim_still_present run=$RUN_KEY，重试取消"
    cancel_claim upload_failed_retry
  fi
  if [ -n "${SLOT:-}" ] && ssh_o "test -f /opt/embytg/pipeline/.gha_slots/slot'$SLOT'.lock"; then
    log "SLOT_LOCK_ORPHAN slot=$SLOT run=$RUN_KEY 仍挂着，显式归还（只删 run_id 匹配）"
    ssh_o "cd /opt/embytg/pipeline && python3 -c \"import gha_state as GS; print('slot_release', GS.slot_release($SLOT, '$RUN_KEY'))\"" \
      >>"$BASE/logs/cancel.log" 2>&1 || true
  fi
  CLAIM_ACTIVE=0
  exit 1
fi
MANIFEST=$(cat "$WORK/manifest.path" 2>/dev/null || true)
if [ -z "$MANIFEST" ] || [ ! -f "$MANIFEST" ]; then
  log "UPLOAD produced no manifest"
  ROUND_REASON=manifest_missing
  cancel_claim upload_manifest_missing
  CLAIM_ACTIVE=0
  exit 1
fi
if [ -n "$MEDIA_NAME" ]; then
  mkdir -p "$BASE/logs"
  printf '%s\t%s\n' "$(date -Is)" "$MEDIA_NAME" >>"$UPLOAD_LEDGER"
fi
task_checkpoint finish
ssh_o 'mkdir -p /opt/embytg/pipeline/_gha_manifests && chmod 700 /opt/embytg/pipeline/_gha_manifests' >/dev/null 2>&1 || true
if ! scp -i "$ORACLE_KEY" $SSH_MUX_OPTS -o BatchMode=yes -o StrictHostKeyChecking=accept-new -P "$ORACLE_PORT" "$MANIFEST" "$ORACLE_USER@$ORACLE_HOST:/opt/embytg/pipeline/_gha_manifests/$RUN_KEY.json" >"$WORK/scp.log" 2>&1; then
  log "SCP failed; see $WORK/scp.log"
  ROUND_REASON=manifest_transfer_failed
  cancel_claim manifest_transfer_failed
  CLAIM_ACTIVE=0
  exit 1
fi

ROUND_STAGE=finish
: >"$WORK/finish.log"
FINISH_OK=0
FINISH_RC=0
for attempt in 1 2; do
  printf '\n=== finish attempt %s ===\n' "$attempt" >>"$WORK/finish.log"
  ssh_o "cd /opt/embytg/pipeline && EMBYTG_RUN_TIMES='$RUN_TIMES' $QF_ENV timeout 3600 python3 gha_finish.py --run-id '$RUN_KEY' --manifest /opt/embytg/pipeline/_gha_manifests/$RUN_KEY.json" >>"$WORK/finish.log" 2>&1
  FINISH_RC=$?
  if [ "$FINISH_RC" -eq 0 ]; then
    FINISH_OK=1
    break
  fi
  # 43 = 画质门槛确定性拒绝（见 resume 分支同名注释，E529）
  [ "$FINISH_RC" -eq 43 ] && break
  log "FINISH attempt $attempt failed (rc=$FINISH_RC); see $WORK/finish.log"
  [ "$attempt" -eq 1 ] && sleep 30
done
if [ "$FINISH_OK" != "1" ] && [ "$FINISH_RC" -eq 43 ]; then
  log "FINISH_REJECT_PERMANENT $RUN_KEY（画质门槛不达标，不重试；gha_finish 已记退避/清上传件）"
  cancel_claim quality_reject || true
  ROUND_RESULT=ok
  ROUND_REASON=quality_reject
  CLAIM_ACTIVE=0
  rm -rf -- "$MEDIA_DIR"
  exit 0
fi
if [ "$FINISH_OK" != "1" ]; then
  log "FINISH failed; claim kept for safe recovery"
  KEEP_CLAIM=1
  exit 1
fi

CLAIM_ACTIVE=0
consume_keep_after_finish
if [ "$ACTIVE_LANE" != "upgrade2" ]; then
  policy note --lane "$(policy_lane "$ACTIVE_LANE")" --result done
  case "$ACTIVE_LANE" in
    new|new2|new3|new4|new5) ;;
    *)
      if ssh_o "test -f /opt/embytg/pipeline/.gha_lane_done_$(policy_lane "$ACTIVE_LANE")" >/dev/null 2>&1; then
        policy mark-done --lane "$ACTIVE_LANE" --reason queue_empty_after_finish
        log "LANE_DONE lane=$ACTIVE_LANE reason=queue_empty_after_finish"
      fi
      ;;
  esac
fi
ROUND_RESULT=ok
ROUND_REASON=finished
log "DONE $(tail -c 400 "$WORK/finish.log" | tr '\n' ' ')"
rm -rf -- "$MEDIA_DIR"
exit 0
