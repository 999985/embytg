#!/usr/bin/env bash
# prune_noise.sh —— 每天清一次「运行产生的噪音」，防止目录/日志无限增长。
#
# 为什么要它（2026-12-01）：
#   runner 每跑一个任务建一个 work/<时间戳>-<lane>-<id>/ 目录，
#   实测 3 周攒了 31,223 个（22,559 个超过 3 天），
#   任何 ls/grep/备份遍历都被拖慢；_manifests、旧日志、.bak 同理。
#
# 规则（只删「自己产生的临时物」，绝不碰媒体、台账、备份包）：
#   · runner/work/*        超过 3 天的执行目录
#   · runner/_manifests/*  超过 7 天的上传清单
#   · pipeline/logs/*      超过 14 天的日志
#   · pipeline/*.bak*      超过 7 天的配置备份
#   · 媒体与 teldrive 挂载、backup/ 下的备份包一律不动
set -u

RUNNER=/opt/embytg-runner
PIPE=/opt/embytg/pipeline
BEFORE=$(df --output=avail / | tail -1)

n_work=0; n_mani=0; n_log=0; n_bak=0

if [ -d "$RUNNER/work" ]; then
  n_work=$(find "$RUNNER/work" -maxdepth 1 -mindepth 1 -type d -mtime +3 2>/dev/null | wc -l)
  find "$RUNNER/work" -maxdepth 1 -mindepth 1 -type d -mtime +3 -exec rm -rf {} + 2>/dev/null
fi

if [ -d "$RUNNER/_manifests" ]; then
  n_mani=$(find "$RUNNER/_manifests" -type f -mtime +7 2>/dev/null | wc -l)
  find "$RUNNER/_manifests" -type f -mtime +7 -delete 2>/dev/null
fi

if [ -d "$PIPE/logs" ]; then
  # 2026-12-20：只删「日志类」文件（*.log*/*.jsonl*/*.out/*.bak*/*.old），
  # 保留状态类 .json/.db/.sqlite/.md（source_index.json 等被误删过，见 E? deadrepair）。
  n_log=$(find "$PIPE/logs" -type f -mtime +14 \( -name '*.log' -o -name '*.log.*' \
      -o -name '*.jsonl' -o -name '*.jsonl.*' -o -name '*.out' -o -name '*.bak*' -o -name '*.old' \) 2>/dev/null | wc -l)
  find "$PIPE/logs" -type f -mtime +14 \( -name '*.log' -o -name '*.log.*' \
      -o -name '*.jsonl' -o -name '*.jsonl.*' -o -name '*.out' -o -name '*.bak*' -o -name '*.old' \) -delete 2>/dev/null
fi

n_bak=$(find "$PIPE" -maxdepth 1 -name "*.bak*" -mtime +7 2>/dev/null | wc -l)
find "$PIPE" -maxdepth 1 -name "*.bak*" -mtime +7 -delete 2>/dev/null

AFTER=$(df --output=avail / | tail -1)
echo "$(date '+%F %T') work=$n_work manifests=$n_mani logs=$n_log bak=$n_bak freed=$(( (AFTER-BEFORE)/1024 ))MB avail=$(df -h / | tail -1 | awk '{print $4}')"
