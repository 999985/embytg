#!/bin/bash
# 2026-11-15：**实例数必须由账号数推导，不能由人写 unit。**
# 现状：4 个 TG 账号全部 is_user_authorized=True，本机却只跑 slot1/slot4
# （另两个是给已下线的云盒写的一次性 unit），于是 2 个账号长期空转，
# 产能只有基线 23%。用户的原话是「加一个账号就该自动生效」——
# 那这里的判据就是：runner.env 里非空 TG_SESSION_STRING_N 有几个，
# 就跑几个实例；slot1/slot4 已由专属 unit 覆盖，其余用模板实例补齐。
set -u
ENV=/opt/embytg-runner/runner.env
LOG=/opt/embytg-runner/logs/ensure_lanes.log
BASE=$(dirname "$ENV")          # ENV 被测试替换时 BASE 跟着走，标记路径才不会指到生产目录
mkdir -p "$(dirname "$LOG")"

# E433（2026-12-09）：TG_NODE_SLOTS 只是 pipeline/config/nodes.json 的投影。
# 02:07 有人按字面「本机跑 1/2/3/5」写成 "3 4 5 6"，这里据此 stop 掉 lane 3/5，
# session_guard 随后把 3/5 的 session 摘了 —— 1.5h 产能减半。先按注册表校正，
# 校正失败（注册表缺失）就不动文件，绝不把「观测不到」当成「远程持有」。
python3 - "$ENV" <<'PYEOF' 2>/dev/null || true
import sys
sys.path.insert(0, "/opt/embytg/pipeline")
import node_registry as NR
old, want, changed = NR.sync_env_slots(sys.argv[1])
if changed:
    print("%s TG_NODE_SLOTS 校正 %s → %s（注册表为准）"
          % (__import__("time").strftime("%F %T"), sorted(old), sorted(want)))
PYEOF
TG_NODE_SLOTS=$(grep -m1 '^TG_NODE_SLOTS=' "$ENV" | cut -d= -f2- | sed 's/"//g')
N=0
for k in $(sed -n 's/^\(TG_SESSION_STRING[_0-9]*\)=.*/\1/p' "$ENV" 2>/dev/null); do
  v=$(grep -m1 "^$k=" "$ENV" | cut -d= -f2- | sed "s/[\"']//g")
  [ -n "$v" ] || continue
  case "$k" in
    TG_SESSION_STRING) n=1 ;;
    *) n=${k##*_} ;;
  esac
  case "$n" in ''|*[!0-9]*) continue ;; esac
  # 2026-12-03：**先判归属，再判专属 unit** —— 原来 1|4 的 continue 在归属判断之前，
  # 导致 slot4 明明划给远程节点，本机 embytg-runner4 却一直跑着（今天真实撞过）。
  case " ${TG_NODE_SLOTS:-} " in
    *" $n "*)
      # 2026-12-03 22:05：无条件 stop —— 失败重试期间状态是 "activating"，
      # is-active --quiet 为假会被跳过，45s 后又被拉起来（实测 slot5/6 卡这里）。
      for u in "embytg-runner@$n.service" "embytg-runner$n.service"; do
        was=$(systemctl is-active "$u" 2>/dev/null || true)
        systemctl stop "$u" >/dev/null 2>&1
        case "$was" in active|activating|reloading|deactivating)
          echo "$(date '+%F %T') stopped $u（slot$n 已划给远程节点，was=$was）" >> "$LOG" ;;
        esac
      done
      continue ;;
  esac
  # E393：原来这里写死 `case "$n" in 1|4) continue`「有专属 unit」，可 slot1 的
  # embytg-runner1.service 早就删了 —— 于是 ensure_lanes 两天没管过 slot1，
  # 它靠一个手工起的 runner_loop.sh（PPID=1）活着：重启即丢、日志不进 journald、
  # E386 的 lane_failed 也看不到它。判据改成「专属 unit 真的存在才跳过」。
  # E395（2026-12-07 03:27）：slot1 的专属 unit 叫 `embytg-runner.service`（不带号，
  # Environment=RUNNER_SLOT=1），上面只查 `embytg-runner$n.service` 查不到它，
  # 于是模板 `embytg-runner@1` 又被拉起 —— 同一 session 两条 lane 并行登录，
  # 差一步就是 AuthKeyDuplicated（slot1 永久预留，废了很难救）。
  has_dedicated=0
  if systemctl list-unit-files "embytg-runner$n.service" --no-legend 2>/dev/null | grep -q .; then
    has_dedicated=1
  fi
  if [ "$n" = "1" ] && systemctl list-unit-files "embytg-runner.service" \
       --no-legend 2>/dev/null | grep -q .; then
    has_dedicated=1
  fi
  # E471（2026-12-10 22:1x）：有专属 unit 的槽原来只「跳过」，不收口。
  # 于是任何人手工 `systemctl start embytg-runner@1` 都能与专属 unit 同时跑：
  # 租约会把上传串行化（不是数据事故），但白烧 CPU，且两条 lane 共用
  # work/.loop.snap.$n 快照路径（2026-12-10 21:25–21:29 实测 base 与 @1 并行）。
  # 判据与「已划给远程节点」那段同形：模板实例只要不是 inactive/failed 就 stop，
  # 幂等；稳态（inactive）下不写 systemctl，E380 的零写动作前提不变。
  if [ "$has_dedicated" = "1" ]; then
    U="embytg-runner@$n.service"
    was=$(systemctl is-active "$U" 2>/dev/null || true)
    case "$was" in
      active|activating|reloading|deactivating)
        systemctl stop "$U" >/dev/null 2>&1
        echo "$(date '+%F %T') stopped $U（slot$n 已有专属 unit，模板实例不许并行，was=$was）" >> "$LOG" ;;
    esac
    echo "$(date '+%F %T') slot$n 有专属 unit，模板实例已收口（was=$was）" >> "$LOG"
    continue
  fi
  # 2026-12-03：号如果已经划给远程节点（AWS），本机不许再起 lane，
  # 否则两边同时用一份 session → AuthKeyDuplicated，两个都废。
  # 归属写在 runner.env 的 TG_NODE_SLOTS，例如 TG_NODE_SLOTS="3 5 6"
  case " ${TG_NODE_SLOTS:-} " in
    *" $n "*)
      # 光「不启动」不够：别的路径（手工 systemctl start、旧 unit 残留、
      # 之前的 ensure 循环）可能已经把它拉起来了。这里主动收掉，做成闭环。
      # 2026-12-03 22:05：判据从 is-active --quiet 改成无条件 stop ——
      # Restart=always 的实例在失败重试期间状态是 "activating"，--quiet 为假，
      # 于是被跳过、45 秒后又被拉起来（slot5/6 实测卡在这个缝里反复重启）。
      # systemctl stop 对已停止的 unit 是幂等的，直接停。
      for u in "embytg-runner@$n.service" "embytg-runner$n.service"; do
        was=$(systemctl is-active "$u" 2>/dev/null || true)
        systemctl stop "$u" >/dev/null 2>&1
        case "$was" in active|activating|reloading|deactivating)
          echo "$(date '+%F %T') stopped $u（slot$n 已划给远程节点，was=$was）" >> "$LOG" ;;
        esac
      done
      continue ;;
  esac
  # 2026-12-06 E382：lane_ctl stop 写的 `.lane_offline` 是「等人工处理」的唯一凭据，
  # 但本脚本每 10 分钟只看 is-active —— 会把计划内停掉的槽重新 `enable --now` 拉起来
  # （连 disable 一起撤销），冻结/吊销的号因此能无声复活、45s 一轮刷重启告警。
  # 有标记 = 人明确要求它停着，自动巡检不许推翻人的决定。
  if [ -d "$BASE-$n" ]; then _mark="$BASE-$n/.lane_offline"; else _mark="$BASE/.lane_offline.$n"; fi
  if [ -f "$_mark" ]; then
    echo "$(date '+%F %T') slot$n 计划内离线（$_mark 存在），跳过" >> "$LOG"
    continue
  fi
  # 2026-12-06 E380：静态模板实例每 10 分钟被 `enable --now` 一次，哪怕已在跑，
  # 每次都会请求 systemd daemon-reload（实测 6h 35 次、每次 5 个 SysV generator
  # 警告+ssh generator 报错，约 12 行 journal、220ms）。稳态下改成只读判活，
  # 已在跑就不再动 systemctl；真正需要拉起时才 enable --now 一次。
  U="embytg-runner@$n.service"
  act=$(systemctl is-active "$U" 2>/dev/null || true)
  if [ "$act" = active ]; then
    echo "$(date '+%F %T') ensured slot$n active（已在跑，跳过 enable --now，避免 daemon-reload）" >> "$LOG"
  else
    systemctl enable --now "$U" >/dev/null 2>&1
    echo "$(date '+%F %T') ensured slot$n $(systemctl is-active "$U")（was=$act，已拉起）" >> "$LOG"
  fi
  N=$((N+1))
done
echo "$(date '+%F %T') templated instances=$N" >> "$LOG"

# E157：上传失败留下的 _keep 源文件缓存必须有界（TTL 24h / 上限 16GiB 且不超过「余量−20GB」）
TG_KEEP_CAP_GB="${TG_KEEP_CAP_GB:-16}" TG_KEEP_TTL_H="${TG_KEEP_TTL_H:-72}" /usr/bin/python3 /opt/embytg-runner/keep_cleanup.py >> "$LOG" 2>&1 || true

