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

bash -n "$SRC"
SUM=$(sha256sum "$SRC" | awk '{print $1}')
echo "本地语法 OK  sha256=$SUM"

for node in "$@"; do
    tmp="/tmp/$(basename "$SRC").new.$$"
    scp -q "$SRC" "$node:$tmp"
    ssh "$node" "bash -n '$tmp' && mv '$tmp' '$DEST' && sha256sum '$DEST'" \
        | sed "s|^|$node  |"
done
