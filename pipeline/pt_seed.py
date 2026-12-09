#!/usr/bin/env python3
"""pt_seed.py —— 挑「有人在下」的免费种做种，攒真实上传量。

为什么需要
--------
账号的 100GB 上传是**初始赠送**，真实上传增量≈0。分享率的分子不动、分母会涨，
所以必须攒一点真实上传（用户 2026-12-10：「可以适当上传」）。

选种判据（按重要性排）
--------------------
1. **下载中人数（leech）** —— 有人在拉才有上传，做种数再多没人要也没用；
2. **免费** —— 不吃下载量，分享率零风险；
3. **体积小** —— 1-2GB 的种几十个做种者也能跑满，不占盘；
4. 不重复加种（transmission 返回 torrent-duplicate 视为已在）。

纪律
----
· 只加不删（删种交给 autoops 的盘水位规则）；
· 每轮最多 --limit 个（默认 3），不做种农场；
· 加完等一会儿看 `Up` 有没有涨 —— 全是 0 说明没人来拉，不是失败，只是没需求。

用法
----
    python3 pt_seed.py                       # dry：看会加哪些
    python3 pt_seed.py --limit 3 --apply     # 真加
    python3 pt_seed.py --min-leech 1 --max-gb 3 --apply
"""
import argparse
import json
import os
import subprocess
import sys
import time

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)

import pt_providers as PP                                        # noqa: E402

TORRENT_DIR = "/opt/pt/torrents"


def _rpc(payload, timeout=25):
    import urllib.error
    import urllib.request
    url = "http://127.0.0.1:9091/transmission/rpc"
    req = urllib.request.Request(url, data=json.dumps(payload).encode())
    try:
        return json.load(urllib.request.urlopen(req, timeout=timeout))
    except urllib.error.HTTPError as e:
        req.add_header("X-Transmission-Session-Id",
                       e.headers.get("X-Transmission-Session-Id") or "")
        return json.load(urllib.request.urlopen(req, timeout=timeout))


def existing_hashes():
    r = _rpc({"method": "torrent-get", "arguments": {"fields": ["hashString", "name"]}})
    ts = (r.get("arguments") or {}).get("torrents") or []
    return {t.get("name") for t in ts}


def browse():
    s = PP.get()
    return [r for r in s.search_parse(s.get(s.base + "/torrents.php")) if r.get("name")]


def pick(rows, min_leech=2, max_gb=2.0, limit=3, have=None):
    have = have or set()
    cand = [r for r in rows
            if r["leech"] >= min_leech and r["free"] and 0 < r["gb"] <= max_gb
            and r["name"] not in have]
    cand.sort(key=lambda r: (-r["leech"], -r["seeds"], r["gb"]))
    return cand[:limit]


def add(tid):
    s = PP.get()
    data, err = s.torrent_bytes(tid)
    if not data:
        return False, err
    os.makedirs(TORRENT_DIR, exist_ok=True)
    p = os.path.join(TORRENT_DIR, "%s.torrent" % tid)
    with open(p, "wb") as f:
        f.write(data)
    try:
        r = _rpc({"method": "torrent-add",
                  "arguments": {"filename": p.replace("/opt/pt", "/data", 1),
                                "download-dir": "/data"}})
    except Exception as e:                                     # noqa: BLE001
        return False, str(e)[:120]
    if r.get("result") != "success":
        return False, str(r.get("result"))[:120]
    a = r.get("arguments") or {}
    if "torrent-duplicate" in a:
        return True, "已存在"
    return True, "已加种 id=%s" % ((a.get("torrent-added") or {}).get("id"))


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--min-leech", type=int, default=2)
    ap.add_argument("--max-gb", type=float, default=2.0)
    ap.add_argument("--limit", type=int, default=3)
    ap.add_argument("--apply", action="store_true")
    ap.add_argument("--json", action="store_true")
    a = ap.parse_args()

    rows = browse()
    have = existing_hashes()
    picks = pick(rows, a.min_leech, a.max_gb, a.limit, have)
    if a.json:
        print(json.dumps([{k: r[k] for k in ("id", "name", "gb", "seeds", "leech", "promo")}
                          for r in picks], ensure_ascii=False, indent=1))
    else:
        print("== 候选 %d 个（浏览页 %d 条，已在种 %d 个）" % (len(picks), len(rows), len(have)))
        for r in picks:
            print("  %-7s 下%2d 种%3d %5.2fGB  %s" % (r["id"], r["leech"], r["seeds"],
                                                      r["gb"], r["name"][:56]))
    if not a.apply or not picks:
        return 0
    for r in picks:
        ok, msg = add(r["id"])
        print("  %s %s → %s" % (r["id"], r["name"][:40], msg), flush=True)
        time.sleep(2)
    return 0


if __name__ == "__main__":
    sys.exit(main())
