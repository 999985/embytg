#!/bin/bash
# 每夜小批量纠正「虚高画质标签」（标 2160p 实 1080p 这类），改完刷新挂载并送扫。
# 只改虚高，不碰保守标签（720p 实名 1080p 那种改了是白干活）。
set -uo pipefail
cd /opt/embytg/pipeline || exit 1

# 与自救重传互斥：改名结束要重挂载，重挂载会把正在下载/上传的句柄打断。
# 同一把锁，谁先拿到谁跑；拿不到就跳过（下一夜再来，不急）。
exec 9>/run/embytg-heavy.lock
if ! flock -n 9; then
  echo "$(date -Is) 跳过：有重活在跑（自救重传/上传）"
  exit 0
fi

LIMIT=${1:-100}
echo "=== $(date -Is) 改名批次 limit=$LIMIT ==="

/usr/bin/python3 rename_by_measure.py --apply --limit "$LIMIT" 2>&1 | tail -6

# 改名=删行+重登记，rclone 的目录缓存会留旧名字 → 必须重挂载
systemctl restart embytg-mount.service
sleep 20

# 台账重建 + Emby 对账（幽灵删掉、缺的补扫）。
# 顺序不能反：改名后挂载还是旧名字，必须重挂载 + 重建台账，对账才有意义
# （2026-12-01 实测：先对账会 PathNotFound，条目一个都建不出来）。
/usr/bin/python3 resource_state.py --scan >/dev/null 2>&1

# 复验本轮改过的路径：改名时立刻读回必然失败（挂载未刷新），
# 不在重挂载后补验，C5 会一直挂着这批假失败。
if [ -s logs/renamed_this_run.txt ]; then
  /usr/bin/python3 - <<'PY'
import sys
sys.path.insert(0, "/opt/embytg/pipeline")
import read_verify as RV
paths = [l.strip() for l in open("/opt/embytg/pipeline/logs/renamed_this_run.txt",
                                 encoding="utf-8") if l.strip()]
bad = 0
for p in paths:
    ok, err, ms = RV.verify(p)
    if not ok:
        bad += 1
        print("   复验失败：%s | %s" % (p[-46:], err))
print("  复验 %d 条，失败 %d" % (len(paths), bad))
PY
fi

/usr/bin/python3 emby_reconcile.py --apply 2>&1 | tail -4
echo "=== 完成 $(date -Is) ==="
