#!/bin/bash
# bootstrap_slot.sh SLOT —— **从零建一个 lane 目录**（幂等），2026-12-12 E507
#
# 背景（M52 / BACKLOG「新增 slot 目录的 provisioning 没有脚本」）：
#   12-11 手工建的 runner-6 只有 start_lane.sh + runner.env + venv，脚本农场（35 个软链）
#   一个没有 → 每次 run_one 都 `can't open file '.../gha_download.py'`（rc=2、0 字节），
#   3 次领取 0 DONE 连发 P1 claim_no_done。E503 的 provision_lane.sh 已能补齐农场，
#   但「建目录 + 写 start_lane.sh + 建 venv + 判 session」仍然是手抄，抄漏一个就静默半死。
#
# 这个脚本把「加一个号」压成一条命令：
#   ./bootstrap_slot.sh 7
# 做的事（每步都幂等，重复跑不覆盖人写过的 start_lane.sh / runner.env）：
#   1  建 $BASE-<SLOT>/{logs,work,_manifests.slotN,_partials.slotN}
#   2  runner.env 缺失 → 从 $BASE/runner.env 复制骨架，**剔掉所有 TG_SESSION_STRING***
#      （session 绝不跨机复制：同号两地 = AuthKeyDuplicated 废号，红线）
#   3  start_lane.sh 缺失 → 按模板生成（单槽、E468 执行快照、入口过 lane_guard 双 IP 闸）
#   4  调 provision_lane.sh <SLOT> 补齐脚本农场（软链到 $BASE）
#   5  预检：六个运行时脚本必须可解析；venv 缺失/坏掉则现建并装 requirements
#   6  判 session：有值 READY / 无值 NEED_LOGIN（人只做登录这一件事）
# 用法：
#   bootstrap_slot.sh 7                 # 全自动
#   bootstrap_slot.sh 7 --no-venv       # 机器上 venv 由别处提供/离线
#   bootstrap_slot.sh 7 --check         # 只体检，不写任何文件
# 判据（与 BACKLOG 验收一致）：临时建「只有 env/start_lane」的目录 → 跑本脚本 →
#   六文件齐全且 gha_download.py --help 通过。
set -u
BASE=${EMBYTG_RUNNER_BASE_ROOT:-/opt/embytg-runner}
slot=${1:-}
mode="apply"; no_venv=0
for a in "${@:2}"; do
  case "$a" in
    --check) mode="check" ;;
    --no-venv) no_venv=1 ;;
    *) echo "BOOTSTRAP_BAD_ARG '$a'（用法: bootstrap_slot.sh SLOT [--check|--no-venv]）"; exit 2 ;;
  esac
done
case "$slot" in
  ''|*[!0-9]*) echo "BOOTSTRAP_BAD_SLOT '${slot}'（用法: bootstrap_slot.sh SLOT [--check|--no-venv]）"; exit 2 ;;
esac
[ -d "$BASE" ] || { echo "BOOTSTRAP_BAD_BASE $BASE 不存在"; exit 2; }
LANE="$BASE-$slot"
RUNTIME="lane_policy.py slow_slot.py budget_gate.py gha_download.py gha_upload.py quality_tier.py"
say() { echo "BOOTSTRAP slot=$slot $*"; }

if [ "$mode" = "check" ]; then
  miss=""
  for f in $RUNTIME; do [ -e "$LANE/$f" ] || miss="$miss $f"; done
  [ -f "$LANE/runner.env" ] || miss="$miss runner.env"
  # 启动器可以是「自己的 start_lane.sh」，也可以是同机多槽启动器里的一个槽
  # （node2 的 slot3/4/5 共用 runner-4/start_lane.sh 的 for s in 3 4 5）——
  # 只判「有没有人在启动它」，不硬要求目录里有自己的启动器。
  if [ -f "$LANE/start_lane.sh" ]; then launcher="own"
  elif grep -lqE "(^|[^0-9])${slot}([^0-9]|$)" "$BASE"-*/start_lane.sh 2>/dev/null; then launcher="peered"
  else launcher="none"; miss="$miss start_lane.sh"; fi
  [ "$no_venv" = "1" ] || [ -e "$LANE/venv/bin/python" ] || miss="$miss venv"
  if grep -qE "^TG_SESSION_STRING_?${slot}=" "$LANE/runner.env" 2>/dev/null; then sess=yes; else sess=no; fi
  if [ -z "$miss" ]; then say "CHECK ok dir=$LANE launcher=${launcher:-own} session=$sess"; exit 0; fi
  say "CHECK missing:$miss"; exit 3
fi

mkdir -p "$LANE"/{logs,work,_manifests.slot$slot,_partials.slot$slot} || exit 1

# ---- 2 runner.env（骨架；绝不带 session）
env_state="kept"
if [ ! -f "$LANE/runner.env" ]; then
  if [ -f "$BASE/runner.env" ]; then
    grep -vE '^TG_SESSION_STRING' "$BASE/runner.env" > "$LANE/runner.env.tmp" 2>/dev/null \
      && mv "$LANE/runner.env.tmp" "$LANE/runner.env" || { say "ENV_COPY_FAIL"; exit 1; }
  else
    : > "$LANE/runner.env"
  fi
  env_state="made"
fi

# ---- 3 start_lane.sh（模板；参数化的只有槽号与目录）
lane_state="kept"
peered=0
if [ ! -f "$LANE/start_lane.sh" ] && grep -lqE "(^|[^0-9])${slot}([^0-9]|$)" "$BASE"-*/start_lane.sh 2>/dev/null; then
  # 同机多槽启动器已经覆盖这个槽（node2 slot3/4/5）→ 绝不另生成一份，
  # 否则同一槽两个 master，抢锁白烧（E506 现场）。
  peered=1; lane_state="peered"
fi
if [ ! -f "$LANE/start_lane.sh" ] && [ "$peered" = "0" ]; then
  cat > "$LANE/start_lane.sh.tmp" <<'TPL'
#!/bin/bash
# 容器无 systemd：自守 lane（bootstrap_slot.sh 生成，2026-12-12 E507）
# 入口三闸：计划内离线标记 → lane_guard（双 IP）→ run_one 快照（E468）
cd __LANE__ || exit 1
set -a; . __LANE__/runner.env; set +a
export RUNNER_SLOT=__SLOT__
export EMBYTG_RUNNER_BASE=__LANE__
export ENV=__LANE__/runner.env
LOG=__LANE__/logs/runner.log
mkdir -p __LANE__/logs
while true; do
  if [ -f __LANE__/.lane_offline ]; then sleep 60; continue; fi
  bash __BASE__/provision_lane.sh __SLOT__ >> "$LOG" 2>&1
  if [ ! -e __LANE__/gha_download.py ]; then
    echo "$(date -u +%FT%TZ) [slot__SLOT__] PROVISION_MISSING gha_download.py 不可解析，本轮不领片" >> "$LOG"
    sleep 300; continue
  fi
  if ! __VENV__ __BASE__/lane_guard.py --slot __SLOT__ >/dev/null 2>&1; then
    echo "$(date -u +%FT%TZ) [slot__SLOT__] GUARD_BLOCK 双 IP 闸拒绝启动" >> "$LOG"
    sleep 300; continue
  fi
  SNAP="__LANE__/work/.run_one.snap.slot__SLOT__.$$.sh"
  if cp -f __BASE__/run_one.sh "$SNAP" 2>>"$LOG" && bash -n "$SNAP" 2>>"$LOG"; then
    EMBYTG_RUNNER_BASE="__LANE__" ENV="__LANE__/runner.env" RUNNER_SLOT=__SLOT__ bash "$SNAP" >> "$LOG" 2>&1
  else
    echo "$(date -u +%FT%TZ) [slot__SLOT__] SCRIPT_INVALID 快照/语法不过，本轮不跑" >> "$LOG"
  fi
  rm -f -- "$SNAP"
  sleep 20
done
TPL
  sed -i -e "s|__LANE__|$LANE|g" -e "s|__BASE__|$BASE|g" \
         -e "s|__SLOT__|$slot|g" -e "s|__VENV__|$LANE/venv/bin/python|g" \
         "$LANE/start_lane.sh.tmp"
  if bash -n "$LANE/start_lane.sh.tmp"; then
    chmod +x "$LANE/start_lane.sh.tmp" && mv "$LANE/start_lane.sh.tmp" "$LANE/start_lane.sh"
    lane_state="made"
  else
    rm -f "$LANE/start_lane.sh.tmp"; say "START_LANE_SYNTAX_FAIL"; exit 1
  fi
fi

# ---- 4 脚本农场
prov=$(bash "$BASE/provision_lane.sh" "$slot" 2>&1 | tail -1)

# ---- 5 预检（判据是「可解析」，不是「provision 返回 0」）
miss=""
for f in $RUNTIME; do [ -e "$LANE/$f" ] || miss="$miss $f"; done
[ -n "$miss" ] && { say "PROVISION_INCOMPLETE:$miss | $prov"; exit 3; }

venv_state="kept"
if [ ! -x "$LANE/venv/bin/python" ]; then
  if [ "$no_venv" = "1" ]; then venv_state="skipped"
  else
    if python3 -m venv "$LANE/venv" >/dev/null 2>&1 \
       && "$LANE/venv/bin/pip" -q install -U pip >/dev/null 2>&1; then
      if [ -f "$BASE/requirements.txt" ]; then
        "$LANE/venv/bin/pip" -q install -r "$BASE/requirements.txt" >/dev/null 2>&1 || venv_state="pip_fail"
      fi
      venv_state=${venv_state/#kept/made}
    else
      venv_state="fail"
    fi
  fi
fi
# 可执行性硬判：下载器 --help 必须过（这是 run_one 的第一步）
dl="skip"
if [ -x "$LANE/venv/bin/python" ]; then
  if "$LANE/venv/bin/python" "$LANE/gha_download.py" --help >/dev/null 2>&1; then dl="ok"; else dl="fail"; fi
fi

# ---- 6 session
if grep -qE "^TG_SESSION_STRING_?${slot}=" "$LANE/runner.env" 2>/dev/null; then
  sess="yes"; verdict="READY"
else
  sess="no"; verdict="NEED_LOGIN"
fi
say "env=$env_state start_lane=$lane_state venv=$venv_state dl_help=$dl session=$sess => $verdict"
[ -n "$(echo "$prov" | grep -o 'FAIL:.*')" ] && say "PROVISION_WARN $prov"
case "$verdict" in
  READY) say "起法: setsid bash $LANE/start_lane.sh >> $LANE/logs/runner.log 2>&1 &" ;;
  NEED_LOGIN) say "人工只差一步: 在本机跑 add_session.py 登录 slot$slot（session 不许跨机复制）" ;;
esac
[ "$venv_state" = "fail" ] && exit 3
[ "$dl" = "fail" ] && exit 3
exit 0
