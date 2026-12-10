#!/usr/bin/env python3
"""playback_probe.py —— 起播速度基线（首字节时间 TTFB）。

用户目标里一直有「起播最快」，但此前**没有任何数字**——不知道现在是多少，
任何优化都是猜。这个脚本给基线：

对 N 个真实条目，用 Emby 直连串流端点请求一个 1MiB 片段，测：
    首字节时间          从发起请求到第一个字节（起播延迟的主要成分）
    首段吞吐            第一个 1MiB 的下载速率（字节/秒 → Mbps）

2026-12-10 指挥官修（口径缺陷）：
  ① 旧实现 `-r 0-1023` 只取 1KB，speed_download 恒为 ~0（1KB/秒级）→ 每次输出
     「首段吞吐 0.0 Mbps」，指标等于瞎的（和「契约文件过期」同族）。
  ② 旧实现把 HTTP 200 也当成功：服务端若忽略 Range 返回 200，curl 会一直下到
     --max-time 30 才停 —— 一次探测就可能整片读（1.7GB 级）把 VFS 缓存冲光。
     改为 Python 显式 Range + 硬上限 1MiB 读取，200/206 都最多读 1MiB 即关闭。

产出：中位数 / P90，按画质分档对比。之后再谈 moov 前置、vfs 预热、分片调优。

用法：
    python3 playback_probe.py --n 25
    python3 playback_probe.py --n 25 --kind movie --json
"""
import argparse
import json
import os
import random
import statistics
import subprocess
import sys
import re
import time
import urllib.parse
import urllib.request

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)

# 首段读取上限：1MiB。足够量出真实吞吐（KB 级量不出），又不会把 VFS 缓存冲掉。
RANGE_BYTES = 1 << 20


def emby():
    import emby_scan as ES
    return ES.E.rstrip("/"), ES.T


def pick(n, kind=""):
    """直接从 Emby 取条目池（比用台账 rel 反查名字稳）。"""
    import random as _r
    import urllib.parse as _up
    import urllib.request as _ur
    base, tok = emby()
    types = "Episode" if kind == "episode" else ("Movie" if kind == "movie" else "Movie,Episode")
    q = _up.urlencode({"Recursive": "true", "IncludeItemTypes": types,
                       "Fields": "Path", "Limit": "400"})
    with _ur.urlopen("%s/Items?%s&api_key=%s" % (base, q, tok), timeout=40) as f:
        d = json.loads(f.read().decode("utf-8", "ignore"))
    its = d.get("Items") or []
    _r.shuffle(its)
    return its[:n]


def probe_item(base, tok, it):
    ms = (it.get("MediaSources") or [{}])[0]
    url = "%s/Videos/%s/stream?static=true&api_key=%s&MediaSourceId=%s" % (
        base, it["Id"], tok, ms.get("Id") or "")
    req = urllib.request.Request(url, headers={
        "Range": "bytes=0-%d" % (RANGE_BYTES - 1)})
    t0 = time.monotonic()
    try:
        with urllib.request.urlopen(req, timeout=20) as f:
            code = f.getcode()
            first = f.read(1)              # 等第一个字节 = 起播延迟
            t1 = time.monotonic()
            if not first:
                return None
            got = 1
            # 硬上限：服务端忽略 Range 返回 200 时也只读到 RANGE_BYTES 就断开，
            # 绝不让一次探测变成整片读（旧 curl 实现在 200 下会下到 max-time）。
            while got < RANGE_BYTES:
                chunk = f.read(min(65536, RANGE_BYTES - got))
                if not chunk:
                    break
                got += len(chunk)
            t2 = time.monotonic()
    except Exception:                                          # noqa: BLE001
        return None
    dur = max(t2 - t1, 1e-6)
    return {"rel": (it.get("Path") or it.get("Name") or "")[-60:], "code": int(code),
            "ttfb": round(t1 - t0, 3), "speed": (got - 1) / dur, "bytes": got}


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--n", type=int, default=20)
    ap.add_argument("--kind", default="")
    ap.add_argument("--json", action="store_true")
    a = ap.parse_args()

    base, tok = emby()
    res = []
    for it in pick(a.n, a.kind):
        rel = it.get("Path") or it.get("Name") or ""
        x = probe_item(base, tok, it)
        if x and x["code"] in (200, 206):
            res.append(x)
    if not res:
        print("  没有取到样本（检查 Emby token / 路径）")
        return 1
    tt = [x["ttfb"] for x in res]
    sp = [x["speed"] for x in res]
    out = {"n": len(res),
           "ttfb_median": round(statistics.median(tt), 3),
           "ttfb_p90": round(sorted(tt)[int(len(tt) * 0.9) - 1], 3),
           "speed_median_mbps": round(statistics.median(sp) * 8 / 1e6, 1)}
    if a.json:
        out["samples"] = res[:10]
        print(json.dumps(out, ensure_ascii=False))
    else:
        print("=== 起播基线（%d 个真实条目）===" % out["n"])
        print("  首字节时间  中位 %.3fs   P90 %.3fs" % (out["ttfb_median"], out["ttfb_p90"]))
        print("  首段吞吐    中位 %.1f Mbps" % out["speed_median_mbps"])
        for x in sorted(res, key=lambda y: -y["ttfb"])[:5]:
            print("    %.3fs %6.1fMbps  %s" % (x["ttfb"], x["speed"] * 8 / 1e6, x["rel"][-60:]))
    return 0


if __name__ == "__main__":
    sys.exit(main())
