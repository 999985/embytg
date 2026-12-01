#!/bin/bash
# 完整性契约每日巡检：不通过就发邮件（唯一告警出口 alert.py）。
# 2026-12-01 起：这是「不能有可以隐藏的问题」的总闸——
# 结构问题（C1/C2/C3/C4/C6）当轮就抓，字节问题（C5）靠 read_verify 轮转补齐。
set -uo pipefail
cd /opt/embytg/pipeline || exit 1

OUT=$(/usr/bin/python3 integrity_contract.py --json 2>&1 | tail -1)
RC=$?
if [ $RC -ne 0 ]; then
  /usr/bin/python3 alert.py --level P1 --code integrity_contract \
    --msg "EmbyTG 完整性契约不通过: $OUT" >/dev/null 2>&1 || true
fi
echo "$(date -Is) rc=$RC $OUT" >> logs/integrity_daily.log
exit 0
