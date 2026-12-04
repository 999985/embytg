#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""source_caps_probe.py —— 探测每个源「能不能下载」，写成能力表。

为什么（2026-12-04）：
  换片反复白跑，因为有些源账号只有「搜索/元数据/播放」权限，没有下载权限：
    emby.bangumi.ca     403 User does not have download access
    emby.chapanda.site  403 User s does not have access to DownloadContent feature
  而选候选时不看这个能力，于是每次都挑到不能下的源。

做法：对每个启用源
  1) 登录（movie_source_probe._login）
  2) 搜一个肯定存在的片名（默认「空枪」）拿第一条
  3) 对 Download 发 Range: bytes=0-1023
     · 200/206 且拿到字节 → can_download=True
     · 403 且 body 含 download/DownloadContent → False（记录原文）
     · 其它 → unknown（记录状态码）
输出：config/source_caps.json（planner 读它过滤）

用法：python3 source_caps_probe.py [--probe 空枪] [--apply]
"""
import argparse
import json
import os
import subprocess
import sys
import time

HERE = os.path.dirname(os.path.abspath(__file__))
OUT = os.path.join(HERE, "config", "source_caps.json")
sys.path.insert(0, HERE)


def probe_one(src, title):
    import movie_source_probe as P
    rec = {"label": src["label"], "can_download": None, "note": "", "ts": int(time.time())}
    ses = P._login(src)
    if not ses:
        # 「登录失败」不等于「不能下载」：lite / yuntv / cf 这些是入库主力，
        # 它们的登录方式与 Emby AuthenticateByName 不同（或按 IP 白名单）。
        # 这里必须记 unknown，否则会把能用的源标成不可用，直接饿死队列。
        rec["can_download"] = None
        rec["note"] = "登录失败（未判定，不等于不可下载）"
        return rec
    base, token = ses
    try:
        hits = P.search_movie(src, title, None) or []
    except Exception as e:                                     # noqa: BLE001
        rec["note"] = "搜索异常 %s" % str(e)[:40]
        return rec
    if not hits:
        rec["note"] = "搜索无结果（不影响下载能力判断，记 unknown）"
        return rec
    iid = hits[0].get("id")
    url = "%s/Items/%s/Download?api_key=%s" % (base, iid, token)
    r = subprocess.run(["curl", "-sS", "-m", "40", "-r", "0-1023",
                        "-o", "/dev/null", "-w", "%{http_code} %{size_download}", url],
                       capture_output=True, text=True)
    code, _, size = (r.stdout or "").partition(" ")
    rec["http"] = code
    rec["bytes"] = int(size or 0)
    if code in ("200", "206") and rec["bytes"] > 0:
        rec["can_download"] = True
        rec["note"] = "可下载"
    elif code == "403":
        body = subprocess.run(["curl", "-sS", "-m", "20", "-r", "0-511", url],
                              capture_output=True, text=True).stdout
        rec["can_download"] = False
        rec["note"] = (body or "").strip()[:110] or "403"
    else:
        rec["note"] = "HTTP %s" % code
    return rec


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--probe", default="空枪")
    ap.add_argument("--apply", action="store_true")
    a = ap.parse_args()

    import movie_source_probe as P
    srcs = [s for s in P.sources() if not s.get("disabled")]
    old = {}
    if os.path.exists(OUT):
        try:
            old = {x["label"]: x for x in json.load(open(OUT, encoding="utf-8"))}
        except Exception:                                      # noqa: BLE001
            old = {}

    out = []
    for s in srcs:
        r = probe_one(s, a.probe)
        if r["can_download"] is None and s["label"] in old:
            r = old[s["label"]]          # 搜不到就别覆盖已有结论
        mark = {True: "✓", False: "✗", None: "?"}[r["can_download"]]
        print("  %s %-26s %s" % (mark, s["label"][:26], r.get("note", "")[:70]))
        out.append(r)
        time.sleep(0.5)

    if a.apply:
        os.makedirs(os.path.dirname(OUT), exist_ok=True)
        json.dump(out, open(OUT, "w", encoding="utf-8"), ensure_ascii=False, indent=1)
        ok = [x["label"] for x in out if x["can_download"]]
        no = [x["label"] for x in out if x["can_download"] is False]
        print("\n  可下载 %d：%s" % (len(ok), ", ".join(ok)))
        print("  不可下载 %d：%s" % (len(no), ", ".join(no)))
        print("  已写入 %s" % OUT)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
