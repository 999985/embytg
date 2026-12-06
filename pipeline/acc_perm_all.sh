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
$PY "$SCAN" --slots "$LOCAL_SLOTS" 2>&1 | tee /tmp/accperm_local.log
lrc=${PIPESTATUS[0]}
[ "$lrc" -ne 0 ] && fail=1

echo "=== AWS ==="
out=$(timeout 400 ssh -o BatchMode=yes -o ConnectTimeout=10 awsnode \
      "$PY /opt/embytg-runner/acc_perm_check.py --no-guard --slots $REMOTE_SLOTS" 2>&1)
rc=$?
echo "$out"
# 2026-12-07 E394：ssh 层失败（rc=255 / Connection refused / 超时）时远程脚本根本
# 没跑，过去也会 fail=1 发 P1「账号异常」——本机 slot1/2 明明全 OK，node_unreachable
# 也已报过同一故障。分档：有体检结论才算账号问题，传输层失败只记 P2「未体检」。
remote_state=$($PY "$(dirname "$0")/acc_perm_remote.py" --rc "$rc" --out "$out" 2>/dev/null)
[ -z "$remote_state" ] && remote_state="bad"
echo "=== 远程分档：$remote_state ==="
case "$remote_state" in
  ok) ;;
  unverified)
    tail_msg=$(printf '%s' "$out" | tr '\n' ' ' | cut -c1-150)
    $PY "$ALERT" --level P2 --code acc_perm_unverified \
        --msg "AWS 节点不可达，slot3-6 本次未体检（非账号异常，连通性见 node_unreachable）：$tail_msg" \
        >/dev/null 2>&1 || true
    ;;
  *) fail=1 ;;
esac

if [ $fail -ne 0 ]; then
  detail=$(printf '%s\n%s\n' "$(cat /tmp/accperm_local.log 2>/dev/null)" "$out" | grep -a "✗\|异常" | head -5)
  if [ -z "$detail" ]; then
    # 2026-12-04：18:50 那条告警只有「六号体检异常：;」——detail 为空，因为
    # 失败的是 ssh/脚本本身（输出里没有 ✗/异常 字样），而脚本只 grep 这两类。
    # 告警的价值全在「能不能一眼看出谁坏了」，所以 detail 为空时必须把
    # 真因（rc + 输出尾巴）写进去，而不是发一句空话。
    detail="local_rc=$lrc aws_rc=$rc | $(printf '%s\n%s\n' \
      "$(tail -3 /tmp/accperm_local.log 2>/dev/null)" \
      "$(printf '%s' "$out" | tail -3)" | tr '\n' ' ' | cut -c1-170)"
  fi
  $PY "$ALERT" --level P1 --code acc_perm \
      --msg "六号体检异常：$(echo "$detail" | tr '\n' ';' | cut -c1-180)" >/dev/null 2>&1 || true
fi
rm -f /tmp/accperm_local.log
exit $fail
