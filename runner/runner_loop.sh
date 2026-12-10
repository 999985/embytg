#!/bin/bash
# runner_loop.sh —— 常驻 worker 循环（架构修正 2026-11-23）
#
# 原来的形状：systemd 里 Restart=always + run_one.sh 一次性退出
#   → 每跑完一单就「进程退出 → 重启」，没活时每 15 秒空转一次重启，
#     四条 lane 一天两万多次无效启动，还在每次重启时丢掉进程内缓存
#     （tmdb 缓存、源站会话）。
# 把「重启」当成工作循环，是拿系统的故障恢复机制当调度器用 —— 架构问题。
#
# 现在的形状：一个长驻进程内部循环取活
#   · 领到活 → 干完 → 立刻取下一单
#   · 没活   → 指数退避 20s → 40s → 80s → … 上限 300s
#   · 只有进程真的崩溃（非 0 且非「无活」）才交给 systemd 重启
set -uo pipefail
BASE="${EMBYTG_RUNNER_BASE:-/opt/embytg-runner}"
LOG="$BASE/logs/loop.log"
IDLE_MIN="${LOOP_IDLE_MIN:-20}"
IDLE_MAX="${LOOP_IDLE_MAX:-300}"
sleep_s="$IDLE_MIN"
first=0   # E393：0-20s 抖动只在进程启动第一轮做
last_inode=""   # E468：run_one.sh 的 inode，变了就记一行（部署可见性）
bad=0     # E455：run_one.sh 语法闸门的连续失败计数

mkdir -p "$BASE/logs"
echo "$(date '+%F %T') [loop] start pid=$$ slot=${RUNNER_SLOT:-?} lane=${RUNNER_LANE:-auto}" >>"$LOG"

while true; do
    t0=$(date +%s)
    # E455（2026-12-10）：**坏脚本不执行。** bash 是边读边执行的，run_one.sh 一旦被
    # 就地重写（cp/patch/scp 覆盖同一 inode），正在跑的进程会从旧字节偏移继续读
    # 新文件 → 执行半行命令，返回码随内容而定。实测 01:55:52 就地部署 run_one.sh，
    # 01:56:43 与 02:05:50 两条 lane 先后 rc=2 → systemd 判 failed，日志里只剩
    # 「config error rc=2」，真因（脚本被改）一点痕迹都没有。
    # 部署侧的正解是原子替换（tmp + mv，见 runner_deploy.sh E385）；这里是兜底：
    # 语法都过不了的 run_one.sh 一律不跑，连续 3 次才交 systemd 判 failed。
    # E468（2026-12-10）：**执行快照，不执行活文件。**
    # E455 的 bash -n 闸门只挡得住「新起一轮时文件已经坏了」，挡不住「跑到一半被改写」：
    # bash 边读边执行，就地覆盖同一 inode（write_file / patch / heredoc 这类写法）会让
    # 正在跑的进程从旧字节偏移继续读新内容 → 执行半行命令，返回码随内容而定。
    # 18:25:17 一次就地部署 run_one.sh，同一秒起 slot2 与 slot1 先后 rc=2 被判 failed；
    # slot1 那单已把 4.4GB 全部传上 TG，却停在 finish 之前（孤儿上传），日志只剩一行
    # 「config error rc=2」，真因毫无痕迹 —— 语法闸门当时是通过的，因为文件本身没坏，
    # 坏的是「正在读它的人」。正解不是加判断，而是让执行对象不可变：每轮把 run_one.sh
    # 复制成本轮独占的快照（新 inode）再执行，此后任何时刻改写活文件都影响不到在跑的进程。
    SNAP="$BASE/work/.run_one.snap.$$.sh"
    cur_inode=$(stat -c '%d:%i' "$BASE/run_one.sh" 2>/dev/null || echo '?')
    if [ "$cur_inode" != "${last_inode:-}" ]; then
        echo "$(date '+%F %T') [loop] SCRIPT_CHANGED inode=${last_inode:-?}→$cur_inode（此后各轮按快照执行，在跑的进程不受影响）" >>"$LOG"
        last_inode="$cur_inode"
    fi
    if ! cp -f "$BASE/run_one.sh" "$SNAP" 2>>"$LOG" || ! bash -n "$SNAP" 2>>"$LOG"; then
        bad=$((bad + 1))
        echo "$(date '+%F %T') [loop] SCRIPT_INVALID 快照复制/语法不过（连续 $bad 次），本轮不执行" >>"$LOG"
        rm -f -- "$SNAP"
        if [ "$bad" -ge 3 ]; then
            echo "$(date '+%F %T') [loop] SCRIPT_INVALID 连续 3 次 → exit 2（交 systemd 判 failed）" >>"$LOG"
            exit 2
        fi
        sleep 30
        continue
    fi
    bad=0
    RUNNER_SKIP_JITTER="$first" bash "$SNAP" >>"$LOG" 2>&1
    rc=$?
    rm -f -- "$SNAP"
    dur=$(( $(date +%s) - t0 ))
    first=1

    # E393：rc=2 = 槽位/配置错误（无 session、非法槽号、坏 lane 名）。进程内重试
    # 永远不会好，只会在日志里每 300s 刷一条「看起来在干活」。交还 systemd：
    # unit 的 RestartPreventExitStatus=2 会让它直接 failed 留证据，不重启。
    if [ "$rc" -eq 2 ]; then
        echo "$(date '+%F %T') [loop] config error rc=2 slot=${RUNNER_SLOT:-?} → exit（交 systemd 判 failed）" >>"$LOG"
        exit 2
    fi
    # E393：0=干完/没活，1=本单失败（下一轮再来）是仅有的「可继续」返回码。
    # 其它（127 脚本缺失、126 无执行权、137 被 OOM/杀、未来新增的错误码）
    # 说明这一轮**根本没跑起来**，在循环里重试只会每 300s 刷一条 idle 日志，
    # 永不上报。交回 systemd（Restart=on-failure + StartLimitBurst=6）→ 6 次内
    # 要么自愈，要么 failed，被 client_logscan 的 lane_failed 抓到。
    case "$rc" in
        0|1) : ;;
        *)
            echo "$(date '+%F %T') [loop] fatal rc=$rc slot=${RUNNER_SLOT:-?} → exit（非 0/1 不吞，交 systemd）" >>"$LOG"
            exit "$rc"
            ;;
    esac

    # 判断这一轮是「干到活了」还是「没活」
    if [ "$dur" -ge 20 ] && [ "$rc" -eq 0 ]; then
        sleep_s="$IDLE_MIN"          # 干到了活，下一轮立刻可跑
        continue
    fi
    # 2026-11-23：**rc=0 且很快退出 = 没活，不是故障**，不该指数退避到 300 秒。
    # 实测 23:44 整条 lane 睡 300s，而队列里明明有 900 条 new —— 四条 lane 里
    # 两条在睡觉，看起来就像「四个号没同时工作」。没活就 20 秒后再看。
    # 2026-11-27（E220）：**rc=1 且几秒就退出 = 没活（NOJOB/IDLE_WITH_ERRORS），
    # 不是故障。** 之前只把 rc=0 当「没活」，于是 slot4 每轮 rc=1 都走指数退避
    # 到 300s —— 日志里 22:40 → 22:45 隔 5 分钟才试一次，下午产量就是这么腰斩的。
    if [ "$rc" -eq 0 ] || { [ "$rc" -eq 1 ] && [ "$dur" -lt 20 ]; }; then
        sleep_s="$IDLE_MIN"
        sleep "$IDLE_MIN"
        continue
    fi
    # 没活 / 失败退避：指数增长，上限 IDLE_MAX
    echo "$(date '+%F %T') [loop] idle rc=$rc dur=${dur}s → sleep ${sleep_s}s" >>"$LOG"
    sleep "$sleep_s"
    sleep_s=$(( sleep_s * 2 ))
    [ "$sleep_s" -gt "$IDLE_MAX" ] && sleep_s="$IDLE_MAX"
done
