#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""库级 Recursive Refresh —— **默认禁用**（E413，2026-12-08）。

为什么默认拒绝：库级 Recursive Refresh 会整库枚举 + ffprobe（24k 集 ≈ 数分钟到
数十分钟），而且 FUSE 一抖，Emby 会把「这轮没读到的目录」当成已删除，直接从库里
移除剧集。12-07 22:05 一次无参数调用刷新了 184/186 两个库，当场删掉
「法证先锋」「食贫道充电纪录片」，并把「同志亦凡人」的 Season 02 删成孤儿集，
之后每次刷新都给它重建一条同 Path 重复条目（177376→…→184975），清一次回来一次。

日常入库只允许精确路径：`emby_scan.scan_paths([...])`（TargetedScan，建新条目 <1s）。
本脚本只保留给「批量改名后确实需要整库重扫」的人工场景，且必须：
  1) 显式写出库名（无参数 = 全库，直接拒绝）；
  2) 显式设 EMBYTG_ALLOW_LIB_REFRESH=1。

用法: EMBYTG_ALLOW_LIB_REFRESH=1 python3 _refresh_lib.py 国产剧 [日韩剧 ...]
"""
import json
import os
import sys
import time
import urllib.request

import embytg_conf as C

E = C.cfg("emby_url", "http://127.0.0.1:8096").rstrip("/")
T = C.cfg("emby_api_key") or C.cfg("emby_token")
AUDIT = os.path.join(os.path.dirname(os.path.abspath(__file__)),
                     "logs", "lib_refresh_audit.jsonl")


def get(u):
    return json.load(urllib.request.urlopen(
        urllib.request.Request(u, headers={"X-Emby-Token": T}), timeout=60))


def post(u):
    r = urllib.request.Request(u, data=b"", method="POST",
                               headers={"X-Emby-Token": T})
    with urllib.request.urlopen(r, timeout=120) as x:
        return x.status


def _audit(rec):
    try:
        os.makedirs(os.path.dirname(AUDIT), exist_ok=True)
        with open(AUDIT, "a", encoding="utf-8") as fh:
            fh.write(json.dumps(rec, ensure_ascii=False) + "\n")
    except OSError:
        pass


def main():
    want = [x for x in sys.argv[1:] if not x.startswith("-")]
    if not want:
        print("拒绝：无参数 = 刷新所有含「剧」的库（全库刷新已禁用）。\n"
              "  日常入库用 emby_scan.scan_paths([精确路径])；\n"
              "  确需整库重扫：EMBYTG_ALLOW_LIB_REFRESH=1 python3 _refresh_lib.py <库名> ...")
        _audit({"ts": time.strftime("%F %T"), "pid": os.getpid(),
                "argv": sys.argv, "action": "refused_no_names"})
        return 2
    if os.getenv("EMBYTG_ALLOW_LIB_REFRESH") != "1":
        print("拒绝：库级 Recursive Refresh 需 EMBYTG_ALLOW_LIB_REFRESH=1 显式放行。\n"
              "  它会整库 ffprobe，且 FUSE 抖动时 Emby 会删剧（E413 事故）。")
        _audit({"ts": time.strftime("%F %T"), "pid": os.getpid(),
                "argv": sys.argv, "action": "refused_no_env"})
        return 2

    libs = get(E + "/Library/MediaFolders")["Items"]
    hit = 0
    for l in libs:
        if l["Name"] not in want:
            continue
        code = post(E + "/Items/%s/Refresh?Recursive=true&MetadataRefreshMode=Default"
                    "&ImageRefreshMode=Default&ReplaceAllMetadata=false&ReplaceAllImages=false"
                    % l["Id"])
        print("%-14s id=%-6s -> %s" % (l["Name"], l["Id"], code))
        hit += 1
    _audit({"ts": time.strftime("%F %T"), "pid": os.getpid(), "argv": sys.argv,
            "action": "refreshed", "libs": sorted(want), "hit": hit})
    return 0 if hit else 2


if __name__ == "__main__":
    raise SystemExit(main())
