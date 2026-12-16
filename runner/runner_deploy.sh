#!/bin/bash
# runner_deploy.sh —— 把 run_one.sh 这类**正在被 bash 执行**的脚本推到节点 / 本机。
#
# 为什么不能用 scp/cp 直接覆盖（2026-12-06 E385、2026-12-10 E450）：
# bash 是边读边执行的，它记住文件里的字节偏移；原地截断重写 = 文件长度一变，
# 正在跑的实例下一次读就落到错误的行上，报
#   run_one.sh: line 962: break: only meaningful in a `for', `while', or `until' loop
#   run_one.sh: line 965: syntax error near unexpected token `done'
# 然后 rc=2 退出（**bash 语法错误的退出码就是 2**），而上传已经 100% 完成、
# manifest 也写了 —— 字节在 TG，登记没发生。脚本本身 `bash -n` 是好的，看着像玄学。
#
# 2026-12-10 00:0x 复盘（E450 复发）：12-10 18:25:26 / 18:29:57 两条 lane 又是
# `EXIT rc=2` + `reason=upload_rc_0`（字节 4.4GB / 0GB，manifest 已写、无 scp.log
# 无 finish.log）。查 `stat -c %y /opt/embytg-runner/run_one.sh` = 18:25 —— 与两次
# 死亡同刻。根因不是「有人热改」，而是**这个工具只覆盖远端**：`runner_deploy.sh`
# 的 NODE 循环只管节点，本机 `/opt/embytg-runner/run_one.sh`（slot1/2 真正执行的
# 那份）没有任何原子部署路径，改它只能靠编辑器 / patch / write_file 原地写 →
# 每改一次本机副本就复现一次 E450。工具缺一半，规则就守不住。
#
# 正确做法：先落**同目录**临时名，再 mv。rename(2) 只换目录项，老进程手里的 fd
# 仍指向旧 inode，能安安静静把这一轮跑完；下一次 systemd 拉起才读新文件。
# 注意临时名必须与目标同目录：跨文件系统时 mv 退化成「复制 + 删」，那还是原地截断。
#
# 用法：
#   ./runner_deploy.sh run_one.sh                # 本机原子部署（默认 /opt/embytg-runner/）
#   ./runner_deploy.sh run_one.sh --local        # 同上，显式写法
#   ./runner_deploy.sh run_one.sh --check        # 只做语法校验，不动文件
#   ./runner_deploy.sh run_one.sh awsnode        # 推到远端节点（/tmp → 远端 mv）
#   DEST=/opt/embytg-runner-4/run_one.sh ./runner_deploy.sh run_one.sh --local
set -euo pipefail

CHECK_ONLY=0
LOCAL_ONLY=0
ALLOW_HEAD_DROP=0
ARGS=()
for a in "$@"; do
    case "$a" in
        --check|-c) CHECK_ONLY=1 ;;
        --local|-l) LOCAL_ONLY=1 ;;
        --allow-head-drop) ALLOW_HEAD_DROP=1 ;;
        --) shift; break ;;
        -*) echo "未知选项：$a（用法: runner_deploy.sh FILE [--local|--check|--allow-head-drop] [NODE...]）" >&2; exit 2 ;;
        *) ARGS+=("$a") ;;
    esac
done
if [ "${#ARGS[@]}" -lt 1 ]; then
    echo "用法: runner_deploy.sh FILE [--local|--check] [NODE...]" >&2
    exit 2
fi
SRC="${ARGS[0]}"
NODES=()
if [ "${#ARGS[@]}" -gt 1 ]; then
    NODES=("${ARGS[@]:1}")
fi
DEST="${DEST:-/opt/embytg-runner/$(basename "$SRC")}"

# 校验器按扩展名选：.sh 用 bash -n，.py 用 ast.parse（不落 __pycache__）。
# 只写死 bash -n 的后果（2026-12-06 18:02 实测）：部署 add_session.py 时
# 本机就报 `syntax error near unexpected token '('`，运维会以为 Python 文件坏了。
case "$SRC" in
    *.py) CHECK='python3 -c "import ast,sys;ast.parse(open(sys.argv[1],encoding=\"utf-8\").read());print(\"py syntax OK\")"' ;;
    *.sh) CHECK='bash -n' ;;
    *)    CHECK='true' ;;
esac
validate() {                                  # validate <path>
    eval "$CHECK '$1'"
}
validate "$SRC"
SUM=$(sha256sum "$SRC" | awk '{print $1}')
echo "本地语法 OK  sha256=$SUM"

if [ "$CHECK_ONLY" = "1" ]; then
    echo "check-only：未部署"
    exit 0
fi

# ── 本机部署（2026-12-10 E450 复发补齐）：同目录临时名 → mv 换 inode ──────────
# E677（E676 后续）：目标在 git 工作树且被 HEAD 跟踪时，先过基线守卫 ——
# 待部署内容少了 HEAD 的任何一行 = 旧快照整包覆盖，默认拒绝（rc=3），
# 显式 --allow-head-drop / DEPLOY_ALLOW_HEAD_DROP=1 才放行。
GUARD="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/deploy_head_guard.py"
deploy_local() {
    local src="$1" dest="$2" d old_inode tmp new_inode guard_args
    d="$(dirname "$dest")"
    if [ ! -d "$d" ]; then
        echo "本地部署失败：目标目录不存在 $d" >&2
        return 1
    fi
    if [ "$(readlink -f "$src")" = "$(readlink -f "$dest" 2>/dev/null || echo "")" ]; then
        echo "本地部署跳过：源即目标（$dest）"
        return 0
    fi
    guard_args=("$src" "$dest")
    if [ "$ALLOW_HEAD_DROP" = "1" ]; then
        guard_args+=(--allow-head-drop)
    fi
    if [ -f "$GUARD" ]; then
        if ! python3 "$GUARD" "${guard_args[@]}"; then
            echo "本地部署失败：基线守卫拒绝（目标未动）$dest" >&2
            return 1
        fi
    else
        echo "警告：基线守卫缺失 $GUARD（继续，但旧快照覆盖无门禁）" >&2
    fi
    old_inode=$(stat -c %i "$dest" 2>/dev/null || echo none)
    tmp="$d/.$(basename "$dest").new.$$"
    trap 'rm -f "$tmp"' RETURN
    cp -f -- "$src" "$tmp" || { echo "本地部署失败：cp → $tmp" >&2; return 1; }
    chmod --reference="$dest" "$tmp" 2>/dev/null || chmod 755 "$tmp"
    validate "$tmp" || { echo "本地部署失败：临时副本语法校验未过（目标未动）" >&2; return 1; }
    mv -f -- "$tmp" "$dest" || { echo "本地部署失败：mv → $dest" >&2; return 1; }
    new_inode=$(stat -c %i "$dest")
    echo "本地  $dest  inode $old_inode → $new_inode  sha256=$(sha256sum "$dest" | awk '{print $1}')"
    if [ "$old_inode" != "none" ] && [ "$old_inode" = "$new_inode" ]; then
        echo "警告：inode 未变，rename 没生效（临时名必须在目标同目录）" >&2
        return 1
    fi
    return 0
}

if [ "${#NODES[@]}" -eq 0 ] || [ "$LOCAL_ONLY" = "1" ]; then
    if ! deploy_local "$SRC" "$DEST"; then
        exit 1
    fi
    if [ "${#NODES[@]}" -eq 0 ]; then
        exit 0
    fi
fi

# ── 远端部署：先 scp 到远端 /tmp，再在远端 mv（换 inode）─────────────────────
# E408：节点可能不在 22 端口（node2-qwen 走 2201 反向隧道 + 2202 ssh）。
# 由调用方（autofix/运维）从 config/nodes.json 生成：
#   DEPLOY_SCP_OPTS="-P 2202 -i /root/.ssh/nodes_ed25519"
#   DEPLOY_SSH_OPTS="-p 2202 -i /root/.ssh/nodes_ed25519"
# 只含本脚本生成的参数（无用户输入），按空格拆分是预期的。
SSH_OPTS="${DEPLOY_SSH_OPTS:-}"
SCP_OPTS="${DEPLOY_SCP_OPTS:-}"

for node in "${NODES[@]}"; do
    tmp="/tmp/$(basename "$SRC").new.$$"
    scp -q $SCP_OPTS "$SRC" "$node:$tmp"
    # 远端同样按扩展名校验；-- 之后是文件名，避免以 - 开头的名字被当参数
    ssh $SSH_OPTS "$node" "cd /tmp && $CHECK '$tmp' && mv '$tmp' '$DEST' && sha256sum '$DEST'" \
        | sed "s|^|$node  |"
done
