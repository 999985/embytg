#!/usr/bin/env bash
set -u

cd /opt/embytg/pipeline
LOG=/opt/embytg/pipeline/logs/r2_backup.cron.log
mkdir -p "$(dirname "$LOG")"

printf '\n[%s] recovery v2 cycle start\n' "$(date '+%F %T')" >>"$LOG"
if /usr/bin/python3 recovery_pack.py --once >>"$LOG" 2>&1; then
  if ! /usr/bin/python3 recovery_r2_upload.py --once >>"$LOG" 2>&1; then
    printf '[%s] recovery v2 upload failed\n' "$(date '+%F %T')" >>"$LOG"
  fi
else
  printf '[%s] recovery v2 build failed; preserving old R2 backup path\n' "$(date '+%F %T')" >>"$LOG"
fi

if ! /usr/bin/python3 env_pack.py >>"$LOG" 2>&1; then
  printf '[%s] legacy env pack failed\n' "$(date '+%F %T')" >>"$LOG"
fi
if ! /usr/bin/python3 r2_backup.py --once >>"$LOG" 2>&1; then
  printf '[%s] legacy R2 backup failed\n' "$(date '+%F %T')" >>"$LOG"
fi
printf '[%s] recovery v2 cycle end\n' "$(date '+%F %T')" >>"$LOG"
