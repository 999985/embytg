#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""runner 代码一致性：控制面与每个远端节点必须是**同一份** runner 代码。

事故（2026-12-05 19:16–20:03，AWS slot3）：
    E349/E350 的「零落地即速率上界」给 `tg_pool.report()` 加了 `cap` 参数。
    控制面 12-04 20:25 就改好了，回归测试也是绿的；但 AWS 节点上的
    `tg_pool.py` 还是 12-04 04:17 的旧版 —— `pc_upload` 传 `cap=True` 抛
    `TypeError: report() got an unexpected keyword argument 'cap'`，而那个调用点
    包在 `except Exception: pass` 里，异常被吞掉，于是：

      · 池子永远收不到「这个号一段都没传上去」的证据，mbps 停在 4.049；
      · 下一轮仍按 4.049 选 486MiB 分片、4 并发，僵死闸门 754s；
      · 实测只有 0.19MB/s（probe_speed 现场），486MiB 物理上传不完；
      · 每 13 分钟 ZERO_PROGRESS 一次，反复领同一批大文件，产出 0。

    测试全绿而线上照旧，因为**没有任何东西检查「部署的到底是哪份代码」**。
    本脚本就是那件东西：逐文件比 md5，漂移就报出来。

用法：
    python3 runner_parity.py            # 人读
    python3 runner_parity.py --json     # daily_ops 用
    --alert                             # 有漂移时写一条 P2 告警
"""
import argparse
import hashlib
import json
import os
import subprocess
import sys
import time

LOCAL_DIR = os.environ.get("EMBYTG_RUNNER_DIR", "/opt/embytg-runner")


def _nodes_from_registry():
    """节点名单来自 config/nodes.json（E408）。

    旧列表写死 oracle/aws：AWS 退役后每次比对都在 ssh 一台死机器；
    真正跑 slot4 的 node2-qwen 从未参与比对，它的 pc_upload.py 停在
    12-06 旧版（缺 E406 跨机租约闸门）也没人知道。
    PC 是间歇节点且代码由它自己拉，不参与一致性判定。
    """
    try:
        import node_registry as NR
        got = [(n["name"], n["ssh"]) for n in NR.nodes() if n.get("ssh") or n.get("local")]
        return got or [("oracle", None)]
    except Exception:                                          # noqa: BLE001
        return [("oracle", None)]


NODES = _nodes_from_registry()
# 只比真代码：备份/临时/日志文件不参与（*.bak.* / *pre_* / *.pyc）。
SKIP_RE = ("bak", ".pyc", "__pycache__", ".tmp", ".orig", "pre_", "_old")


def _skip(name):
    n = name.lower()
    return any(s in n for s in SKIP_RE)


def _md5_bytes(b):
    return hashlib.md5(b).hexdigest()


def local_codes(d=LOCAL_DIR):
    out = {}
    try:
        names = os.listdir(d)
    except OSError:
        return out
    for n in names:
        if not n.endswith(".py") or _skip(n):
            continue
        p = os.path.join(d, n)
        if not os.path.isfile(p):
            continue
        try:
            with open(p, "rb") as fh:
                out[n] = _md5_bytes(fh.read())
        except OSError:
            continue
    return out


def remote_codes(cmd, d=LOCAL_DIR, timeout=25):
    """一次 ssh 拿全量 md5。拿不到返回 (None, 错误说明)。"""
    shell = ("cd %s && md5sum $(ls -1 *.py 2>/dev/null | grep -v -E "
             "'bak|pyc|pre_|_old') 2>/dev/null" % d)
    try:
        # 整条远程命令必须整体引用：否则 `ssh host cd X && md5sum ...` 里的
        # && 会被**本机** shell 抢先解释，拿到的是控制面的文件清单
        # （实测把 19 个本机 pipeline 脚本当成 AWS「缺文件」全报出来）。
        import shlex
        r = subprocess.run(cmd + " " + shlex.quote(shell), shell=True,
                           capture_output=True, text=True, timeout=timeout)
    except subprocess.TimeoutExpired:
        return None, "ssh 超时"
    if r.returncode != 0:
        return None, (r.stderr or "rc=%d" % r.returncode).strip()[:120]
    out = {}
    for ln in (r.stdout or "").splitlines():
        parts = ln.split()
        if len(parts) >= 2 and parts[-1].endswith(".py"):
            out[os.path.basename(parts[-1])] = parts[0]
    return (out or None), ("" if out else "远端没有 .py")


def compare(base=None, nodes=None, retry_secs=0):
    """返回 {node: {"missing": [...], "stale": [...], "extra": [...], "error": str}}

    retry_secs>0：发现漂移时等几秒**再比一次**，只报第二次仍然不一致的。
    为什么需要（2026-12-09）：`autofix.fix_code_drift` 会用 runner_deploy.sh
    逐节点推送，推完 oracle 还没推 node2 的那几秒里，本检查会报「node2 旧
    pc_upload.py」——实际两边 md5 完全一致（事后人工核过）。假 FAIL 比不检查更坏，
    所以这里宁可多花 5 秒。
    """
    base = base if base is not None else local_codes()
    nodes = nodes or NODES
    rep = _compare_once(base, nodes)
    if retry_secs and drift(rep):
        time.sleep(retry_secs)
        rep = _compare_once(base, nodes)
    return rep


def _compare_once(base, nodes):
    rep = {}
    for name, cmd in nodes:
        if cmd is None:
            mine = local_codes()
            rep[name] = {
                "missing": [], "stale": [],
                "extra": sorted(set(mine) - set(base)),
                "error": "",
            }
            continue
        got, err = remote_codes(cmd)
        if got is None:
            rep[name] = {"missing": [], "stale": [], "extra": [], "error": err}
            continue
        missing = sorted(set(base) - set(got))
        stale = sorted(k for k in base if k in got and got[k] != base[k])
        extra = sorted(set(got) - set(base))
        rep[name] = {"missing": missing, "stale": stale, "extra": extra,
                     "error": ""}
    return rep


def drift(rep):
    """只算真漂移：缺文件 / 内容不同。多出来的文件只提示（节点本地工具）。"""
    bad = {}
    for name, r in rep.items():
        if r["error"]:
            continue
        if r["missing"] or r["stale"]:
            bad[name] = r
    return bad


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--json", action="store_true")
    ap.add_argument("--alert", action="store_true",
                    help="有漂移时写一条 P2 告警（同一文件集 24h 去重由 alert.py 负责）")
    a = ap.parse_args()

    rep = compare(retry_secs=0 if os.environ.get("PARITY_NO_RETRY") else 5)
    bad = drift(rep)

    if a.json:
        print(json.dumps({"ok": not bad, "nodes": rep}, ensure_ascii=False))
    else:
        for name, r in rep.items():
            if r["error"]:
                print("[%s] 跳过：%s" % (name, r["error"]))
                continue
            if r["missing"] or r["stale"]:
                print("[%s] 漂移：缺 %s 旧 %s"
                      % (name, ",".join(r["missing"]) or "-",
                         ",".join(r["stale"]) or "-"))
            else:
                print("[%s] 一致（%d 个 .py）" % (name, len(local_codes())))
        if bad:
            print("结论：FAIL —— 节点上的 runner 代码与控制面不同，"
                  "控制面已修的判据在节点上等于没修")
        else:
            print("结论：PASS")

    if bad and a.alert:
        import json as _j
        try:
            sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
            import alert as A
            msg = "runner 代码漂移：" + "; ".join(
                "%s 缺%s 旧%s" % (n, ",".join(r["missing"]) or "-",
                                 ",".join(r["stale"]) or "-")
                for n, r in bad.items())
            A.alert("P2", "runner_code_drift", msg[:400],
                    extra={"nodes": _j.loads(_j.dumps(bad))})
        except Exception as e:                                  # noqa: BLE001
            print("（alert 未发出：%s）" % e, file=sys.stderr)
    return 0 if not bad else 1


if __name__ == "__main__":
    sys.exit(main())
