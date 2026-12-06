#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""log_prune.py —— 服务端客户端日志的两道闸：**天数** + **体积**。

用户要求（2026-12-03/04）：日志留最近 14 天，且「注意大小和管理，不要无限放大」。

只按天数删是不够的：某天一个节点刷出几百 MB，14 天内堆起来照样吃满磁盘。
所以再加总量/单节点上限，超了从最旧的开始删。

用法：
  python3 log_prune.py                 # 默认 14 天 / 总量 1.5GB / 单节点 0.8GB
  python3 log_prune.py --dry
"""
import argparse
import os
import shutil
import time

BASE = "/opt/embytg/logs/clients"


def files_under(root):
    for dirpath, _dirs, names in os.walk(root):
        for n in names:
            p = os.path.join(dirpath, n)
            try:
                st = os.stat(p)
            except OSError:
                continue
            yield p, st.st_size, st.st_mtime


def glob_dirs(root):
    return [os.path.join(root, d) for d in os.listdir(root)
            if os.path.isdir(os.path.join(root, d))]


def snapshot_dir_mtimes(root):
    out = {}
    for dirpath, _dirs, _names in os.walk(root):
        try:
            out[dirpath] = os.stat(dirpath).st_mtime
        except OSError:
            pass
    return out


def restore_dir_mtimes(snap):
    """删除文件会把目录 mtime 顶到「现在」，而 ops_facts 用目录 mtime 判节点是否还在上报。

    E396（2026-12-07）：log_prune 在 04:41 删了 AWS 的老日志，`aws/2026-12-05`
    目录 mtime 被顶到 04:41 → FACTS 报「aws 最后上报 04:41」，掩盖了 AWS 从 01:36
    起就没再连上来。删完把目录 mtime 还原，目录 mtime 才继续只代表「有新文件落到这里」。
    期间若真有新文件到达（内容比快照更新），不还原，免得把真实到达也抹掉。
    """
    restored = 0
    for d, mt in sorted(snap.items(), key=lambda kv: -len(kv[0])):
        try:
            st = os.stat(d)
        except OSError:
            continue                      # 空目录已被清掉
        if abs(st.st_mtime - mt) < 0.001:
            continue
        try:
            newest = max((os.stat(os.path.join(d, n)).st_mtime
                          for n in os.listdir(d)), default=0)
        except OSError:
            newest = 0
        if newest > mt + 2:               # 有真到达，保留新 mtime
            continue
        try:
            os.utime(d, (st.st_atime, mt))
            restored += 1
        except OSError:
            pass
    return restored


def repair_dir_mtimes(root):
    """一次性修：把「目录 mtime 明显晚于内部最新文件」的目录按最新文件 mtime 归位。"""
    fixed = 0
    for dirpath, _dirs, names in os.walk(root, topdown=False):
        if dirpath == root:
            continue
        try:
            st = os.stat(dirpath)
            newest = max((os.stat(os.path.join(dirpath, n)).st_mtime
                          for n in names), default=0)
        except OSError:
            continue
        if newest and st.st_mtime > newest + 300:
            try:
                os.utime(dirpath, (st.st_atime, newest))
                fixed += 1
            except OSError:
                pass
    return fixed


def prune(root, keep_days, max_gb, label):
    if not os.path.isdir(root):
        return 0, 0
    snap = snapshot_dir_mtimes(root)
    now = time.time()
    cutoff = now - keep_days * 86400
    killed = 0
    freed = 0
    items = list(files_under(root))

    # ① 天数
    for p, size, mtime in items:
        if mtime < cutoff:
            try:
                os.remove(p)
                killed += 1
                freed += size
            except OSError:
                pass

    # ② 体积（按 mtime 从旧到新删）
    items = list(files_under(root))
    total = sum(s for _p, s, _m in items)
    if max_gb and total > max_gb * 1e9:
        for p, size, _m in sorted(items, key=lambda x: x[2]):
            if total <= max_gb * 1e9:
                break
            try:
                os.remove(p)
                total -= size
                killed += 1
                freed += size
            except OSError:
                pass

    # ②b 每个「节点/日期」目录最多留 max_files 个文件（按 mtime 保新）
    max_files = int(os.environ.get("LOG_PRUNE_MAX_FILES", "400"))
    for day_dir in sorted(glob_dirs(root)):
        items2 = sorted(files_under(day_dir), key=lambda x: x[2], reverse=True)
        for p2, size2, _m2 in items2[max_files:]:
            try:
                os.remove(p2)
                killed += 1
                freed += size2
            except OSError:
                pass

    # ③ 空目录
    for dirpath, dirs, names in os.walk(root, topdown=False):
        if dirpath == root:
            continue
        try:
            if not os.listdir(dirpath):
                os.rmdir(dirpath)
        except OSError:
            pass

    restore_dir_mtimes(snap)
    print("  %-6s 删 %d 个 / %.1f MB，剩 %.1f MB"
          % (label, killed, freed / 1e6, total / 1e6))
    return killed, freed


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--keep-days", type=int, default=14)
    ap.add_argument("--max-total-gb", type=float, default=1.5)
    ap.add_argument("--max-node-gb", type=float, default=0.8)
    ap.add_argument("--dry", action="store_true")
    ap.add_argument("--repair", action="store_true",
                    help="一次性修被删除顶高的目录 mtime（不影响已死节点的判活语义）")
    a = ap.parse_args()

    if not os.path.isdir(BASE):
        print("  %s 不存在，跳过" % BASE)
        return 0
    if a.repair:
        fixed = 0
        for node in sorted(os.listdir(BASE)):
            p = os.path.join(BASE, node)
            if os.path.isdir(p):
                fixed += repair_dir_mtimes(p)
        print("  归位 %d 个目录 mtime" % fixed)
        if a.dry:
            return 0
    if a.dry:
        total = sum(s for _p, s, _m in files_under(BASE))
        print("  [dry] 目前 %.1f MB（上限 %.1f GB）" % (total / 1e6, a.max_total_gb))
        return 0

    for node in sorted(os.listdir(BASE)):
        p = os.path.join(BASE, node)
        if os.path.isdir(p):
            prune(p, a.keep_days, a.max_node_gb, node)

    total = sum(s for _p, s, _m in files_under(BASE))
    if total > a.max_total_gb * 1e9:
        print("  总量 %.1f MB 超限，从最旧开始删" % (total / 1e6))
        snap = snapshot_dir_mtimes(BASE)
        for p, size, _m in sorted(files_under(BASE), key=lambda x: x[2]):
            if total <= a.max_total_gb * 1e9:
                break
            try:
                os.remove(p)
                total -= size
            except OSError:
                pass
        restore_dir_mtimes(snap)
    print("  完成，剩 %.1f MB" % (total / 1e6))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
