#!/bin/bash
# prewarm_ffprobe.sh —— 预热 E011 ffprobe shim 缓存，让 Emby 后续扫描变成缓存命中（~75ms/文件）
# 用法: ./prewarm_ffprobe.sh <目录> [并发]
# 关键：argv 必须与 Emby MediaProbeManager 完全一致，否则 key 对不上（缓存不命中）
set -u
DIR="${1:?需要目录}"
MAX_WORKERS=4
BYTES_PER_WORKER=$((64 << 20))
W="${2:-$MAX_WORKERS}"
CACHE=/var/lib/docker/volumes/embytg_embydata/_data/mediainfo/cache
LOCK=/run/lock/embytg-prewarm.lock

if ! [[ "$W" =~ ^[1-9][0-9]*$ ]]; then
  echo "[prewarm] 无效并发数=$W" >&2
  exit 2
fi
if (( W > MAX_WORKERS )); then
  W=$MAX_WORKERS
fi
DISK_BUDGET=$((W * BYTES_PER_WORKER))
export PREWARM_DISK_BUDGET="$DISK_BUDGET"

exec 9>"$LOCK"
if ! flock -n 9; then
  echo "[prewarm] 另一个预热任务正在运行，跳过"
  exit 75
fi

if ! python3 -c 'import sys; sys.path.insert(0, "/opt/embytg/pipeline"); import prewarm_daemon as p; sys.exit(1 if p.prewarm_busy() else 0)'; then
  echo "[prewarm] 上传或媒体库扫描正在运行/状态未知，跳过"
  exit 75
fi

if ! python3 -c 'import sys; sys.path.insert(0, "/opt/embytg/pipeline"); from prewarm import disk_ready; sys.exit(0 if disk_ready(int(sys.argv[1])) else 1)' "$DISK_BUDGET"; then
  echo "[prewarm] 磁盘余量不足（并发预算=${DISK_BUDGET}字节），跳过"
  exit 75
fi

before=$(ls "$CACHE" 2>/dev/null | wc -l)
echo "[prewarm] 目标=$DIR 并发=$W 起始缓存=$before"
find "$DIR" -type f \( -name '*.mp4' -o -name '*.mkv' -o -name '*.ts' \) -print0 \
| xargs -0 -P "$W" -I{} sh -c '
  f="$1"
  if ! python3 -c '\''import sys, os; sys.path.insert(0, "/opt/embytg/pipeline"); import prewarm_daemon as p; from prewarm import disk_ready; sys.exit(0 if not p.prewarm_busy() and disk_ready(int(os.environ["PREWARM_DISK_BUDGET"])) else 1)'\''; then
    echo "[prewarm] 忙碌或磁盘闸门关闭，停止后续文件" >&2
    exit 75
  fi
  c="${f/\/opt\/embytg\/mnt\/embytg/\/mnt\/embytg}"
  timeout 120 docker exec emby /bin/ffprobe -i "file:$c" -threads 0 -v info -print_format json -show_streams -show_chapters -show_format -show_data >/dev/null 2>&1 || exit $?
  echo "."
' _ {} > /tmp/prewarm_ffprobe.$$.out
rc=$?
cat /tmp/prewarm_ffprobe.$$.out | tr -d '\n'
rm -f /tmp/prewarm_ffprobe.$$.out
echo
after=$(ls "$CACHE" 2>/dev/null | wc -l)
echo "[prewarm] 完成：缓存 $before -> $after (+$((after-before)))"
exit "$rc"
