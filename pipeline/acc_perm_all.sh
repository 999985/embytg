#!/bin/bash
# acc_perm_all.sh —— 六号体检：本机 1/2 + 远程 3-6，任一处异常就告警。
#
# 为什么拆两台跑：同一个 session 从两个 IP 登录会被 Telegram 吊销（AuthKeyDuplicated）。
# 本机只查自己的号，远程节点的号在远程节点查。
set -u
PY=/opt/embytg-runner/venv/bin/python
SCAN=/opt/embytg/pipeline/acc_perm_check.py
ALERT=/opt/embytg/pipeline/alert.py
LOCAL_SLOTS="1,2"
REMOTE_SLOTS="3,4,5,6"

fail=0
echo "=== 本机 ==="
$PY "$SCAN" --slots "$LOCAL_SLOTS" 2>&1 | tee /tmp/accperm_local.log || fail=1

echo "=== AWS ==="
out=$(timeout 400 ssh -o BatchMode=yes -o ConnectTimeout=10 awsnode \
      "$PY /opt/embytg-runner/acc_perm_check.py --no-guard --slots $REMOTE_SLOTS" 2>&1)
rc=$?
echo "$out"
[ $rc -ne 0 ] && fail=1

if [ $fail -ne 0 ]; then
  detail=$(printf '%s\n%s\n' "$(cat /tmp/accperm_local.log 2>/dev/null)" "$out" | grep -a "✗\|异常" | head -5)
  $PY "$ALERT" --level P1 --code acc_perm \
      --msg "六号体检异常：$(echo "$detail" | tr '\n' ';' | cut -c1-180)" >/dev/null 2>&1 || true
fi
rm -f /tmp/accperm_local.log
exit $fail
