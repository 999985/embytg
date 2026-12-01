#!/bin/bash
# 每晚抽 200 个分片，拿 TG 那边的真实大小核对「行里记的数字」。
# 不一致就发邮件——这是唯一能证明「账目里的字节数不是我们自己在自说自话」的检查。
set -uo pipefail
cd /opt/embytg-runner || exit 1
set -a
. ./runner.env
set +a

OUT=$(./venv/bin/python -u /opt/embytg/pipeline/part_size_audit.py --limit 200 2>&1 | tee -a /opt/embytg/pipeline/logs/part_size_daily.log | tail -3)
RC=$?

if [ $RC -ne 0 ]; then
  /opt/embytg/pipeline/../pipeline/alert.py --level P1 --code part_size \
    --msg "分片大小核对不一致：$(echo "$OUT" | tr '\n' ' ' | cut -c1-200)" >/dev/null 2>&1 || \
  /usr/bin/python3 /opt/embytg/pipeline/alert.py --level P1 --code part_size \
    --msg "分片大小核对不一致：$(echo "$OUT" | tr '\n' ' ' | cut -c1-200)" >/dev/null 2>&1 || true
fi
exit 0
