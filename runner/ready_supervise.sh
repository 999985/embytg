#!/usr/bin/env bash
# Keep one metadata/download prefetcher per remote upload slot.
# Called by the long-running lane loop; it is deliberately idempotent so a
# runner restart cannot leave the upload lane without a warm _keep file.
set -u
slot="${1:?slot required}"
base="${2:-/opt/embytg-runner-$slot}"
pidfile="$base/.ready-fill.pid"
log="$base/logs/ready_fill.log"
mkdir -p "$base/logs"

if [ -s "$pidfile" ]; then
    pid=$(cat "$pidfile" 2>/dev/null || true)
    if [ -n "$pid" ] && kill -0 "$pid" 2>/dev/null; then
        exit 0
    fi
fi

(
    set -a
    # shellcheck disable=SC1090
    . "$base/runner.env"
    set +a
    export EMBYTG_RUNNER_BASE="$base"
    exec python3 /opt/embytg-runner/ready_fill.py --slot "$slot"
) >>"$log" 2>&1 < /dev/null &
echo "$!" >"$pidfile"
