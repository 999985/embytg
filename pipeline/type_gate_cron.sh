#!/bin/bash
# 入库类型闸日检：电影库里混进「剧」就报警（type_gate.py 退出码非 0）。
# 2026-12-09 起：源站把剧标成电影时，控制面没有第二道判定 —— 这道闸补上。
set -u
cd /opt/embytg/pipeline || exit 1
OUT=$(/usr/bin/python3 type_gate.py --soft-limit 60 --json logs/type_gate.json 2>&1)
rc=$?
echo "$OUT"
if [ "$rc" != "0" ]; then
  HARD=$(echo "$OUT" | grep "硬证据" | head -1)
  SOFT=$(echo "$OUT" | grep "软证据" | head -1)
  /usr/bin/python3 alert.py --level P2 --code type_gate \
    --msg "电影库混进剧：${HARD} / ${SOFT}（明细 logs/type_gate.json）"
fi
exit 0
