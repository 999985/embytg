#!/bin/bash
# 幽灵批量清理：改名会留下「旧路径条目」（DELETE /Items 对已消失的路径恒 404，见 E441），
# 单个改名里不敢停容器去删（一次 ~40s，relabel 一轮 50 次就是 50 次停启），
# 所以攒起来批量清：每 2 小时看一次，幽灵 ≥20 才动手（一次停启清完）。
set -u
cd /opt/embytg/pipeline || exit 1
N=$(/usr/bin/python3 clean_ghost_movies.py --json 2>/dev/null | /usr/bin/python3 -c 'import json,sys;print(len(json.load(sys.stdin)["ghosts"]))' 2>/dev/null || echo 0)
if [ "${N:-0}" -lt 20 ]; then
  echo "幽灵 ${N} 条（<20，本轮不动）"
  exit 0
fi
echo "幽灵 ${N} 条 → 批量清理"
/usr/bin/python3 clean_ghost_movies.py --apply 2>&1 | tail -3
