#!/bin/bash
# acc_perm_all.sh —— 账号体检：本机所有 session 槽 + nodes.json 里的远程节点。
#
# 为什么拆两台跑：同一个 session 从两个 IP 登录会被 Telegram 吊销（AuthKeyDuplicated）。
# 本机只查自己的号，远程节点的号在远程节点查。
#
# 2026-12-07（E407）两处修正：
#   ① 本机槽不再写死 "1,2"：slot3/5 已在甲骨文重登并跑 lane，旧清单让它们
#      6 小时体检永远查不到（session 被吊销也不会告警）。改为从 runner.env 的
#      TG_SESSION_STRING[_N] 减去 TG_NODE_SLOTS（远程持有）动态推导。
#   ② 远程节点不再写死 awsnode：AWS 已退役，继续 ssh 它只会在每 6 小时发一条
#      「slot3-6 未体检」的假 P2；而真正在跑的 node2-qwen(slot4) 反而没人查。
#      改为读 pipeline/config/nodes.json（唯一真源），逐节点在它自己的 IP 上体检。
set -u
PY=/opt/embytg-runner/venv/bin/python
SCAN=/opt/embytg/pipeline/acc_perm_check.py
ALERT=/opt/embytg/pipeline/alert.py
ENVFILE=/opt/embytg-runner/runner.env
NODES=/opt/embytg/pipeline/config/nodes.json

fail=0
lrc=0
out=""

# 本机槽 = env 里有 session 的槽 − TG_NODE_SLOTS（远程持有）。
LOCAL_SLOTS=$("$PY" - "$ENVFILE" <<'PYEOF'
import re
import sys

env = {}
try:
    for line in open(sys.argv[1], encoding="utf-8-sig"):
        line = line.strip()
        if line and not line.startswith("#") and "=" in line:
            k, v = line.split("=", 1)
            env[k] = v.strip().strip('"').strip("'")
except OSError:
    pass
remote = {int(x) for x in re.findall(r"\d+", env.get("TG_NODE_SLOTS", ""))}
slots = set()
for k, v in env.items():
    if not v:
        continue
    if k == "TG_SESSION_STRING":
        n = 1
    else:
        m = re.fullmatch(r"TG_SESSION_STRING_(\d+)", k)
        if not m:
            continue
        n = int(m.group(1))
    if n not in remote:
        slots.add(n)
print(",".join(str(n) for n in sorted(slots)))
PYEOF
)

echo "=== 本机（slots ${LOCAL_SLOTS:-none}） ==="
if [ -z "$LOCAL_SLOTS" ]; then
    echo "  ✗ 本机没有可用 session（runner.env 缺失或为空）"
    fail=1
    lrc=1
else
    "$PY" "$SCAN" --slots "$LOCAL_SLOTS" 2>&1 | tee /tmp/accperm_local.log
    lrc=${PIPESTATUS[0]}
    [ "$lrc" -ne 0 ] && fail=1
fi

# 远程节点：nodes.json 是唯一真源。
echo "=== 远程 ==="
NODE_LINES=$("$PY" - "$NODES" <<'PYEOF'
import json
import sys

try:
    d = json.load(open(sys.argv[1], encoding="utf-8"))
except Exception:
    raise SystemExit(0)
for n in d.get("nodes") or []:
    if n.get("local"):
        continue
    lanes = n.get("lanes") or []
    if not lanes:
        continue
    print("%s|%s|%s|%s|%s|%s" % (
        n.get("name", "?"), n.get("ssh_host", ""), n.get("ssh_port", 22),
        n.get("ssh_user", "root"), n.get("ssh_key", ""),
        ",".join(str(int(x)) for x in lanes)))
PYEOF
)

while IFS='|' read -r name host port user key lanes; do
    [ -n "${name:-}" ] || continue
    if [ -z "${host:-}" ]; then
        echo "  ✗ $name：nodes.json 缺 ssh_host，无法体检 slot$lanes"
        fail=1
        continue
    fi
    first=${lanes%%,*}
    ssh_opts=(-o BatchMode=yes -o ConnectTimeout=10 -o StrictHostKeyChecking=no)
    [ -n "$key" ] && ssh_opts+=(-i "$key")
    # 远程体检脚本放在共享 runner 目录（bootstrap 会同步）；venv 按 lane 目录找。
    cmd="EX=/opt/embytg-runner/acc_perm_check.py; [ -f \$EX ] || { echo NO_ACC_PERM_SCRIPT; exit 0; }; if [ -x /opt/embytg-runner-${first}/venv/bin/python ]; then P=/opt/embytg-runner-${first}/venv/bin/python; else P=python3; fi; \$P \$EX --no-guard --slots $lanes"
    out=$(timeout 400 ssh -p "$port" "${ssh_opts[@]}" "$user@$host" "$cmd" 2>&1)
    rc=$?
    echo "$out"
    if printf '%s' "$out" | grep -q "NO_ACC_PERM_SCRIPT"; then
        echo "  ✗ $name 未部署 acc_perm_check.py（slot$lanes 无法验证）"
        fail=1
        continue
    fi
    # E602：远程槽的结果回写账号台账（不然 slot3-7 的 last_ok_at 永远是 0，
    # 「这个号上次什么时候验过」在账上答不出来）。只认三频道全有发言权的成功；失败不影响判定。
    json_line=$(printf '%s\n' "$out" | grep -a '^ACCPERM_JSON ' | tail -1 | cut -c13-)
    if [ -n "${json_line:-}" ]; then
        printf '%s' "$json_line" > /tmp/accperm_remote_${name}.json
        ( cd "$(dirname "$0")" && "$PY" -c '
import json, os, sys
sys.path.insert(0, ".")
import accounts
rows = json.load(open(sys.argv[1], encoding="utf-8"))
for r in rows:
    ch = r.get("channels") or {}
    if r.get("ok") and ch and all(ch.values()):
        accounts.record_event(r["slot"], "ok")
# 同一本账：远端结果并进 logs/acc_perm.json 的 slots_by_machine[<节点>]，
# 不再多开一个文件让人两头看（E602）
p = os.path.join("logs", "acc_perm.json")
try:
    d = json.load(open(p, encoding="utf-8"))
except Exception:
    d = {"ts": 0, "slots": [], "slots_by_machine": {}}
d.setdefault("slots_by_machine", {})[sys.argv[2]] = rows
json.dump(d, open(p, "w", encoding="utf-8"), ensure_ascii=False, indent=1)
' /tmp/accperm_remote_${name}.json "$name" ) >/dev/null 2>&1 || true
        rm -f /tmp/accperm_remote_${name}.json
    fi
    remote_state=$("$PY" "$(dirname "$0")/acc_perm_remote.py" --rc "$rc" --out "$out" 2>/dev/null)
    [ -z "$remote_state" ] && remote_state="bad"
    echo "=== 远程分档：$name=$remote_state ==="
    case "$remote_state" in
        ok) ;;
        unverified)
            tail_msg=$(printf '%s' "$out" | tr '\n' ' ' | cut -c1-150)
            "$PY" "$ALERT" --level P2 --code acc_perm_unverified \
                --msg "节点 $name 不可达，slot$lanes 本次未体检（非账号异常，连通性见 node_unreachable）：$tail_msg" \
                >/dev/null 2>&1 || true
            ;;
        *) fail=1 ;;
    esac
done <<< "$NODE_LINES"

if [ $fail -ne 0 ]; then
    detail=$(printf '%s\n%s\n' "$(cat /tmp/accperm_local.log 2>/dev/null)" "$out" \
             | grep -a "✗\|异常" | head -5)
    if [ -z "$detail" ]; then
        # 失败的是 ssh/脚本本身时，输出里没有 ✗/异常；必须把真因写进告警。
        detail="local_rc=$lrc | $(printf '%s' "$out" | tail -3 | tr '\n' ' ' | cut -c1-170)"
    fi
    "$PY" "$ALERT" --level P1 --code acc_perm \
        --msg "账号体检异常：$(echo "$detail" | tr '\n' ';' | cut -c1-180)" \
        >/dev/null 2>&1 || true
fi
rm -f /tmp/accperm_local.log
exit $fail
