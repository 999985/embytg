#!/bin/bash
# 每夜小批量纠正「虚高画质标签」（标 2160p 实 1080p 这类），改完刷新挂载并送扫。
# 只改虚高，不碰保守标签（720p 实名 1080p 那种改了是白干活）。
set -uo pipefail
cd /opt/embytg/pipeline || exit 1

LIMIT=${1:-100}
echo "=== $(date -Is) 改名批次 limit=$LIMIT ==="

/usr/bin/python3 rename_by_measure.py --apply --limit "$LIMIT" 2>&1 | tail -6

# 改名=删行+重登记，rclone 的目录缓存会留旧名字 → 必须重挂载
systemctl restart embytg-mount.service
sleep 20

# 台账重建 + 送扫（只扫本次改到的目录由调用方决定；这里做全库重建，成本低）
/usr/bin/python3 resource_state.py --scan >/dev/null 2>&1
echo "=== 完成 $(date -Is) ==="
