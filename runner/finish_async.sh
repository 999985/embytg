#!/bin/bash
set -u
BASE="${EMBYTG_RUNNER_BASE:-/opt/embytg-runner}"
PIPELINE_DIR="${EMBYTG_PIPELINE_DIR:-/opt/embytg/pipeline}"
RUN_KEY="${1:?run id required}"
WORK="${2:?work directory required}"
TARGET_B64="${3:-}"
FAIR_WINDOW="$BASE/fair_window.sh"
[ -f "$FAIR_WINDOW" ] && . "$FAIR_WINDOW"
FAIR_SLOT="$(printf '%s' "$RUN_KEY" | sed -n 's/.*slot\([0-9][0-9]*\).*/\1/p')"
TARGET_REL="$(printf '%s' "$TARGET_B64" | base64 -d 2>/dev/null || true)"
LOG="$WORK/finish.log"
mkdir -p "$BASE/run" "$WORK"
set -a
[ -f "$BASE/runner.env" ] && . "$BASE/runner.env"
set +a
if [ "${EMBYTG_LOCAL_CONTROL:-0}" = "1" ] || [ "${ORACLE_HOST:-}" = "127.0.0.1" ] || [ "${ORACLE_HOST:-}" = "localhost" ]; then EMBYTG_LOCAL_CONTROL=1; fi
remote() {
  if [ "${EMBYTG_LOCAL_CONTROL:-0}" = "1" ]; then bash -c "$*"; else ssh -i "$ORACLE_KEY" -o BatchMode=yes -o StrictHostKeyChecking=accept-new -o ConnectTimeout=15 -p "$ORACLE_PORT" "$ORACLE_USER@$ORACLE_HOST" "$@"; fi
}
alive="$BASE/run/$RUN_KEY.hb"
heartbeat() {
  while [ ! -f "$WORK/finish.done" ] && [ ! -f "$WORK/finish.failed" ]; do
    date +%s >"$alive" 2>/dev/null || true
    remote "mkdir -p /opt/embytg-runner/run && date +%s > /opt/embytg-runner/run/$RUN_KEY.hb" >/dev/null 2>&1 || true
    sleep 30
  done
  rm -f "$alive" 2>/dev/null || true
  remote "rm -f /opt/embytg-runner/run/$RUN_KEY.hb" >/dev/null 2>&1 || true
}
heartbeat & hb_pid=$!
trap 'kill "$hb_pid" 2>/dev/null || true; rm -f "$alive"' EXIT TERM INT
ok=0
for attempt in 1 2; do
  printf '\n=== background finish attempt %s ===\n' "$attempt" >>"$LOG"
  before_lines=$(wc -l < "$LOG")
  if remote "cd '$PIPELINE_DIR' && timeout 3600 python3 gha_finish.py --run-id '$RUN_KEY' --manifest '$PIPELINE_DIR/_gha_manifests/$RUN_KEY.json'" >>"$LOG" 2>&1; then ok=1; break; fi
  if tail -n +$((before_lines + 1)) "$LOG" | grep -q '"reject_kind": "registration_conflict"'; then
    remote "cd '$PIPELINE_DIR' && python3 platform_ops.py report '$RUN_KEY' failed registration_conflict >/dev/null 2>&1 || true; python3 gha_cancel.py --run-id '$RUN_KEY' --reason registration_conflict" >>"$LOG" 2>&1 || true
    echo "BACKGROUND_FINISH_REGISTRATION_CONFLICT run=$RUN_KEY" >>"$LOG"
    touch "$WORK/finish.done"
    exit 0
  fi
  if tail -n +$((before_lines + 1)) "$LOG" | grep -q 'PLAYBACK_SCAN_PENDING'; then
    while :; do
      sleep 45
      before_lines=$(wc -l < "$LOG")
      if remote "cd '$PIPELINE_DIR' && timeout 3600 python3 gha_finish.py --run-id '$RUN_KEY' --manifest '$PIPELINE_DIR/_gha_manifests/$RUN_KEY.json'" >>"$LOG" 2>&1; then ok=1; break 2; fi
      if tail -n +$((before_lines + 1)) "$LOG" | grep -q '"reject_kind": "registration_conflict"'; then
        remote "cd '$PIPELINE_DIR' && python3 platform_ops.py report '$RUN_KEY' failed registration_conflict >/dev/null 2>&1 || true; python3 gha_cancel.py --run-id '$RUN_KEY' --reason registration_conflict" >>"$LOG" 2>&1 || true
        echo "BACKGROUND_FINISH_REGISTRATION_CONFLICT run=$RUN_KEY" >>"$LOG"
        touch "$WORK/finish.done"
        exit 0
      fi
      tail -n +$((before_lines + 1)) "$LOG" | grep -q 'PLAYBACK_SCAN_PENDING' || break
    done
  fi
  [ "$attempt" -eq 1 ] && sleep 30
done
if [ "$ok" != "1" ]; then
  # Upload bytes and Telegram registration are complete before Emby indexing.
  # INDEX_PENDING belongs to background reconcile and must not occupy an upload slot.
  # Playback deferrals and all other finish errors still keep the claim for recovery.
  _pending_log=$(tail -n +$((before_lines + 1)) "$LOG" 2>/dev/null || true)
  if [ -n "$TARGET_REL" ] \
     && [ -f "$WORK/job.json" ] \
     && [ -s "$WORK/manifest.path" ] \
     && [ -f "$PIPELINE_DIR/_gha_manifests/$RUN_KEY.json" ] \
     && printf '%s\n' "$_pending_log" | grep -q 'INDEX_PENDING' \
     && ! printf '%s\n' "$_pending_log" | grep -q 'PLAYBACK_SCAN_PENDING' \
     && printf '%s\n' "$_pending_log" | grep -Eq '"action"[[:space:]]*:[[:space:]]*"(create|update)"'; then
    _local_manifest=$(cat "$WORK/manifest.path" 2>/dev/null || true)
    if [ -n "$_local_manifest" ] && [ -s "$_local_manifest" ] \
       && remote "test -s '$PIPELINE_DIR/_gha_manifests/$RUN_KEY.json'"; then
      if remote "cd '$PIPELINE_DIR' && python3 platform_ops.py report '$RUN_KEY' uploaded '$TARGET_REL'" >>"$LOG" 2>&1; then
        echo "UPLOAD_RELEASED_INDEX_PENDING run=$RUN_KEY" >>"$LOG"
        if [ -n "$FAIR_SLOT" ] && [ -n "$FAIR_WINDOW" ] && [ -f "$FAIR_WINDOW" ]; then
          fair_window_mark_fill "$BASE" "$FAIR_SLOT" "$(printf '%s' "$RUN_KEY" | sed -n 's/.*slot[0-9][0-9]*-\\([^ -]*\\).*/\\1/p')" || true
        fi
        rm -f "$WORK/finish.failed"
        touch "$WORK/finish.done"
        printf '%s [slot%s] DONE_INDEX_PENDING run=%s\\n' "$(date '+%F %T')" "$FAIR_SLOT" "$RUN_KEY" >>"$BASE/logs/runner.log"
        exit 0
      fi
      echo "UPLOAD_RELEASE_INDEX_PENDING_REPORT_FAILED run=$RUN_KEY" >>"$LOG"
    fi
  fi
  echo "BACKGROUND_FINISH_FAILED run=$RUN_KEY" >>"$LOG"
  # E###：后台收尾的终态必须写回 runner.log —— client_probe 只认那里的
  # `DONE` / `FINISH failed`，否则 done 恒 0、failed_since_done 永不清零
  # （2026-12-25 起 TG_FINISH_ASYNC=1 后 slot 明明在落片仍反复 claim_no_done）。
  printf '%s [slot%s] FINISH failed background run=%s\n' "$(date '+%F %T')" "${FAIR_SLOT:-?}" "$RUN_KEY" >>"$BASE/logs/runner.log"
  touch "$WORK/finish.failed"; exit 1
fi
if [ -n "$TARGET_REL" ]; then remote "cd '$PIPELINE_DIR' && python3 platform_ops.py report '$RUN_KEY' uploaded '$TARGET_REL'" >>"$LOG" 2>&1 || true; fi
if [ -n "$FAIR_SLOT" ] && [ -n "$FAIR_WINDOW" ] && [ -f "$FAIR_WINDOW" ]; then
  fair_window_mark_fill "$BASE" "$FAIR_SLOT" "$(printf '%s' "$RUN_KEY" | sed -n 's/.*slot[0-9][0-9]*-\([^ -]*\).*/\1/p')" || true
fi
touch "$WORK/finish.done"
echo "BACKGROUND_FINISH_DONE run=$RUN_KEY" >>"$LOG"
printf '%s [slot%s] DONE background run=%s %s\n' "$(date '+%F %T')" "${FAIR_SLOT:-?}" "$RUN_KEY" "$(tail -c 400 "$LOG" | tr '\n' ' ')" >>"$BASE/logs/runner.log"
