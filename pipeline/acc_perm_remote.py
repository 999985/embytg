#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""acc_perm_remote.py —— 远程六号体检的**传输层分档**。

为什么单独成文件（E394，2026-12-07 03:25 事故）：
  acc_perm_all.sh 在甲骨文上跑 `ssh awsnode ... acc_perm_check.py --slots 3,4,5,6`，
  过去只看 rc≠0 就 `fail=1` 并发 P1 `acc_perm`「六号体检异常」。
  AWS 机器/网络层故障（ssh rc=255 Connection refused）时，本机 slot1/2 明明全部 OK，
  却会发出「账号异常」的 P1 —— 同一故障 `client_logscan` 已经用 `node_unreachable`
  报过了，人对着「账号异常」会去查权限，实际要修的是机器。

  判据：远程 rc≠0 且输出里没有任何体检结论（✗/异常）→ 传输层失败（unverified），
  只记一条 P2「未体检」，不冒充账号故障；有体检结论才是真账号问题（bad）。

用法（bash 里）：
  python3 acc_perm_remote.py --rc 255 --out "$out"     # 打印 ok / unverified / bad
"""
import argparse
import sys

# ssh 自己在传输层失败时的典型输出（此时远程脚本根本没跑起来）
SSH_FAIL_MARKS = (
    "ssh: connect to host", "Connection refused", "Connection timed out",
    "No route to host", "Network is unreachable", "Permission denied (publickey",
    "Host key verification failed", "kex_exchange_identification",
    "Connection closed by", "Connection reset by", "Broken pipe",
    "Timeout, server", "Operation timed out",
)
# 体检脚本真的给出过结论的痕迹
VERDICT_MARKS = ("✗", "异常", "待人工")


def classify_remote(rc, out):
    """把远程调用的 (rc, 输出) 分三档。

    ok          远程正常跑完
    bad         远程跑完（或有明确体检结论），发现账号/权限问题 → 该报 P1
    unverified  传输层失败 / 脚本没跑起来 → 只记 P2「未体检」，不算账号异常
    """
    out = out or ""
    if rc == 0:
        return "ok"
    if any(m in out for m in VERDICT_MARKS):
        return "bad"
    # ssh 自身的错误码：255=ssh 层失败，124=timeout(1) 杀掉
    if rc in (255, 124):
        return "unverified"
    if any(m in out for m in SSH_FAIL_MARKS):
        return "unverified"
    # 什么都没吐出来，说明命令没跑到体检逻辑
    if "slot" not in out:
        return "unverified"
    return "bad"


def main(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument("--rc", type=int, required=True)
    ap.add_argument("--out", default="")
    a = ap.parse_args(argv)
    print(classify_remote(a.rc, a.out))
    return 0


if __name__ == "__main__":
    sys.exit(main())
