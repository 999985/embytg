#!/bin/bash
# deploy_local.sh —— 本机文件「原子部署」唯一入口。
#
# 为什么必须原子：bash 是边读边执行的。就地覆盖同一 inode（write_file / patch /
# `cat > file` / heredoc 重定向）会让**正在跑**的进程从旧的字节偏移继续读新内容，
# 于是执行半行命令、返回码随内容而定。2026-12-10 18:25:17 一次就地改写 run_one.sh，
# 同一秒起 slot2、slot1 两条 lane 先后 rc=2 被 systemd 判 failed；slot1 那单已把
# 4.4GB 全部传上 TG，却停在 finish 之前 → 孤儿上传（E455/E468）。
# rename(2) 只换目录项，持有旧 fd 的进程读到的仍是完整的旧 inode，永远安全。
#
# 用法：  ./deploy_local.sh <src> <dest> [--mode 755] [--no-syntax] [--allow-head-drop]
# 行为：  复制到同目录临时名 → 修正权限（默认 755）→ .sh 走 bash -n → mv 覆盖
set -euo pipefail
if [ $# -lt 2 ]; then
    echo "用法: $0 <src> <dest> [--mode 755] [--no-syntax] [--allow-head-drop]" >&2
    exit 2
fi
src=$1; dest=$2; mode=755; check=1; allow_head_drop=0
shift 2
while [ $# -gt 0 ]; do
    case "$1" in
        --mode)              mode=${2:?}; shift 2 ;;
        --no-syntax)         check=0; shift ;;
        --allow-head-drop)   allow_head_drop=1; shift ;;
        *) echo "未知参数: $1" >&2; exit 2 ;;
    esac
done
[ -f "$src" ] || { echo "src 不存在: $src" >&2; exit 2; }

guard="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/deploy_head_guard.py"
guard_args=("$src" "$dest")
if [ "$allow_head_drop" = "1" ]; then
    guard_args+=(--allow-head-drop)
fi
if [ ! -f "$guard" ]; then
    echo "部署失败：基线守卫缺失 $guard" >&2
    exit 1
fi
if ! python3 "$guard" "${guard_args[@]}"; then
    echo "部署失败：基线守卫拒绝（目标未动）$dest" >&2
    exit 1
fi

tmp="$(dirname "$dest")/.$(basename "$dest").new.$$"
cp -f "$src" "$tmp"
chmod "$mode" "$tmp"
case "$dest" in
    *.sh)
        if [ "$check" = "1" ]; then
            if ! bash -n "$tmp"; then
                echo "语法不过，放弃部署: $src" >&2
                rm -f -- "$tmp"
                exit 1
            fi
        fi
        ;;
esac
mv -f "$tmp" "$dest"
echo "deployed $dest inode=$(stat -c %i "$dest") sha=$(sha256sum "$dest" | cut -c1-12) mode=$(stat -c %a "$dest")"
