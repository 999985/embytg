#!/bin/bash
# provision_lane.sh SLOT —— 给 /opt/embytg-runner-<SLOT> 补齐「脚本农场」（幂等）
#
# 2026-12-12 00:1x 复盘根因：lane 目录（runner-N）里的 gha_download.py / gha_upload.py /
# 预算与限速模块都是指向 /opt/embytg-runner/ 的软链。12-11 15:23 新建的 runner-6 只有
# start_lane.sh + runner.env + venv，**没有任何脚本软链** → run_one.sh 每次执行
#   /opt/embytg-runner-6/venv/bin/python /opt/embytg-runner-6/gha_download.py
# 都得到 "can't open file ... No such file or directory"（rc=2），
# 于是 slot6 三次领取全部 14–30 秒内死掉、零字节、零 DONE，并连发 P1 claim_no_done。
#
# 修法：把「farm 从 BASE 自动派生」做成启动自愈，而不是靠人手 ln -s 一遍。
# 加一个号 = 建目录 + 放 start_lane.sh/runner.env → 第一次循环就自动补齐。
# 判据：脚本退出后 $LANE/<每个 BASE 顶层 *.py/*.sh> 要么是文件要么是软链。
set -u
BASE=${EMBYTG_RUNNER_BASE_ROOT:-/opt/embytg-runner}
slot=${1:?用法: provision_lane.sh SLOT}
LANE="$BASE-$slot"
if [ ! -d "$LANE" ]; then
    echo "PROVISION_SKIP slot=$slot 目录不存在 $LANE"
    exit 2
fi
# 这些是 lane 自己拥有的（真正的文件），永不覆盖：
#   start_lane.sh（每条 lane 的启动器、参数不同）
#   ensure_lanes.sh / remote_start_lane.sh / provision_lane.sh（本机级工具，不该进 lane）
SKIP=" start_lane.sh ensure_lanes.sh remote_start_lane.sh provision_lane.sh runner.env "
n=0; made=0; relinked=0; drift=""; bad=""
for f in "$BASE"/*.py "$BASE"/*.sh; do
    [ -e "$f" ] || continue
    b=$(basename "$f")
    case "$SKIP" in *" $b "*) continue ;; esac
    n=$((n+1))
    if [ -L "$LANE/$b" ]; then
        continue                       # 已是农场派生（含断链：farm 删了文件，不该复活）
    fi
    if [ -e "$LANE/$b" ]; then
        # 2026-12-12（E511）：**真实文件 = 漂移，必须改回软链。**
        # 旧判据是「有文件就行」，于是 lane 里一份陈旧副本会永久遮住 farm 的修复，
        # 还回报 new=0 看着正常。实测（node2）：
        #   runner-6/gha_download.py 停在 12-08 → 还是 `raise SystemExit("源返回 HTTP")`，
        #     于是 E508 的 429 重试对 slot6 从未生效；
        #   runner-6/slow_slot.py 停在 12-11 → E510 的 skip 退避也到不了它；
        #   runner-3/4/5 各有一份 run_one.sh 副本（start_lane 用的是农场快照，留着是地雷）。
        # 农场是唯一真源（用户口径「加一个就该自动生效」）：副本备份后改回软链。
        bak="$LANE/$b.drift_$(date -u +%Y%m%d_%H%M%S)"
        tmp="$LANE/.$b.relink.$$"
        if cp -p "$LANE/$b" "$bak" 2>/dev/null \
           && ln -s "$f" "$tmp" 2>/dev/null \
           && mv -Tf "$tmp" "$LANE/$b" 2>/dev/null; then
            relinked=$((relinked+1))
            drift="$drift $b"
        else
            rm -f -- "$tmp"
            bad="$bad $b"
        fi
        continue
    fi
    if ln -s "$f" "$LANE/$b" 2>/dev/null; then
        made=$((made+1))
    else
        bad="$bad $b"
    fi
done
for d in config; do
    [ -d "$BASE/$d" ] || continue
    if [ ! -e "$LANE/$d" ] && [ ! -L "$LANE/$d" ]; then
        ln -s "$BASE/$d" "$LANE/$d" 2>/dev/null && made=$((made+1)) || bad="$bad $d/"
    fi
done
extra=""
[ "$relinked" != "0" ] && extra=" relink=$relinked:$drift"
echo "PROVISION slot=$slot total=$n new=$made$extra${bad:+ FAIL:$bad}"
[ -z "$bad" ]
