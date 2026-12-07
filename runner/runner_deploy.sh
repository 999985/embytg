#!/bin/bash
# runner_deploy.sh —— 把 run_one.sh 这类**正在被 bash 执行**的脚本推到节点。
#
# 为什么不能用 scp 直接覆盖（2026-12-06 E385）：bash 是边读边执行的，
# 它记住文件里的字节偏移；scp/cp 覆盖 = 原地截断重写，文件长度一变，
# 正在跑的实例下一次读就落到错误的行上，报
#   run_one.sh: line 962: break: only meaningful in a `for', `while', or `until' loop
#   run_one.sh: line 965: syntax error near unexpected token `done'
# 然后 rc=2 退出。脚本本身 `bash -n` 是好的，看着像玄学。
# 实测代价：lane3 一次 1.0GB 的上传当场断掉。
#
# 正确做法：先落 /tmp，再 mv。rename 只换目录项，老进程手里的 fd 仍指向
# 旧 inode，能安安静静把这一轮跑完；下一次 systemd 拉起才读新文件。
#
# 用法：
#   ./runner_deploy.sh run_one.sh awsnode
#   ./runner_deploy.sh run_one.sh            # 只做本地语法校验
set -euo pipefail

SRC="${1:?用法: runner_deploy.sh FILE [NODE...]}"
shift || true
DEST="${DEST:-/opt/embytg-runner/$(basename "$SRC")}"

# 校验器按扩展名选：.sh 用 bash -n，.py 用 ast.parse（不落 __pycache__）。
# 只写死 bash -n 的后果（2026-12-06 18:02 实测）：部署 add_session.py 时
# 本机就报 `syntax error near unexpected token '('`，运维会以为 Python 文件坏了。
case "$SRC" in
    *.py) CHECK='python3 -c "import ast,sys;ast.parse(open(sys.argv[1],encoding=\"utf-8\").read());print(\"py syntax OK\")"';;
    *.sh) CHECK='bash -n';;
    *)    CHECK='true';;
esac
eval "$CHECK '$SRC'"
SUM=$(sha256sum "$SRC" | awk '{print $1}')
echo "本地语法 OK  sha256=$SUM"

# E408：节点可能不在 22 端口（node2-qwen 走 2201 反向隧道 + 2202 ssh）。
# 由调用方（autofix/运维）从 config/nodes.json 生成：
#   DEPLOY_SCP_OPTS="-P 2202 -i /root/.ssh/nodes_ed25519"
#   DEPLOY_SSH_OPTS="-p 2202 -i /root/.ssh/nodes_ed25519"
# 只含本脚本生成的参数（无用户输入），按空格拆分是预期的。
SSH_OPTS="${DEPLOY_SSH_OPTS:-}"
SCP_OPTS="${DEPLOY_SCP_OPTS:-}"

for node in "$@"; do
    tmp="/tmp/$(basename "$SRC").new.$$"
    scp -q $SCP_OPTS "$SRC" "$node:$tmp"
    # 远端同样按扩展名校验；-- 之后是文件名，避免以 - 开头的名字被当参数
    ssh $SSH_OPTS "$node" "cd /tmp && $CHECK '$tmp' && mv '$tmp' '$DEST' && sha256sum '$DEST'" \
        | sed "s|^|$node  |"
done
