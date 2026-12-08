#!/usr/bin/env python3
"""playback_probe.py —— 起播速度基线（首字节时间 TTFB）。

用户目标里一直有「起播最快」，但此前**没有任何数字**——不知道现在是多少，
任何优化都是猜。这个脚本给基线：

对 N 个真实条目，用 Emby 直连串流端点请求一个 1KB 片段，测：
    time_starttransfer  首字节到手的时间（起播延迟的主要成分）
    speed_download      首段吞吐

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
import urllib.parse
import urllib.request

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)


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
    r = subprocess.run(["curl", "-s", "-o", "/dev/null", "--max-time", "30",
                        "-r", "0-1023", "-w", "%{http_code} %{time_starttransfer} %{speed_download}",
                        url], capture_output=True, text=True)
    try:
        code, ttfb, spd = (r.stdout or "").split()
        return {"rel": (it.get("Path") or it.get("Name") or "")[-60:], "code": int(code),
                "ttfb": float(ttfb), "speed": float(spd)}
    except Exception:                                          # noqa: BLE001
        return None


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
