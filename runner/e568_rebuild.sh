#!/bin/bash
# 一次性：熔城 S01E09 的 TG 分段回拉 + 清单补全 + 孤儿收尾（E568 现场恢复）
# E569：锁搬进 python（只覆盖回填+收尾），下载不再长时间持 ops_lock；分片并行 + 续传。
set -u
cd /opt/embytg-runner || exit 1
M="/opt/embytg-runner/_manifests.slot1/熔城 S01E09 - 2160p.json"
D="/opt/embytg-runner/work/rebuild-manifest/熔城 S01E09 - 2160p.mp4"
/opt/embytg-runner/venv/bin/python /opt/embytg/pipeline/rebuild_manifest_from_tg.py \
  --manifest "$M" --apply --owner e568-rebuild --parallel "${REBUILD_PARTS_PARALLEL:-4}"
rc=$?
if [ "$rc" = "0" ]; then
  rm -f "$D"
  rm -rf "$D.parts"
fi
exit $rc
