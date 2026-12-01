#!/bin/bash
# 完整性契约每日巡检：不通过就发邮件（唯一告警出口 alert.py）。
# 2026-12-01 起：这是「不能有可以隐藏的问题」的总闸——
# 结构问题（C1/C2/C3/C4/C6）当轮就抓，字节问题（C5）靠 read_verify 轮转补齐。
set -uo pipefail
cd /opt/embytg/pipeline || exit 1

# 有自救/上传/改名在跑时跳过：那时候库里是中间态（视频已登记、NFO 还没写），
# 拍下来必然假红。实测一次 C4「缺 1 条」就是牢笼鬼魂修到一半被拍到的。
exec 9>/run/embytg-heavy.lock
# 只读巡检不能无限等，但也不能被长时间修复完全饿死：
# 等最多 30 分钟；还拿不到锁就跳过并留痕（repair 正常一轮 1-2h，
# 若天天跳过，日志能看出「巡检被修复活埋了」）。
if ! flock -w 1800 9; then
  echo "$(date -Is) 跳过：重活超过 30 分钟未结束" >> logs/integrity_daily.log
  exit 0
fi

OUT=$(/usr/bin/python3 integrity_contract.py --json 2>&1 | tail -1)
RC=$?
if [ $RC -ne 0 ]; then
  /usr/bin/python3 alert.py --level P1 --code integrity_contract \
    --msg "EmbyTG 完整性契约不通过: $OUT" >/dev/null 2>&1 || true
fi
echo "$(date -Is) rc=$RC $OUT" >> logs/integrity_daily.log
exit 0
