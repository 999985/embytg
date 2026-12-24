#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""chapanda_ingest.py —— 从 live.chapanda.sbs 取片入库（一次一部）。

用户 2026-12-10 口径：「当源站就行，还是按之前的进行，选出 30GB 以下最好的影片，
如果都是大片就选 30gb 以上最低的」。

流程（和 PT 同一条链，不另造轮子）：
    选片(chapanda_pick 的清单) → 下载 → ffprobe 过地板 → pt_ingest 上传/登记/NFO/送扫

安全闸：
  ① 磁盘：剩余 < 体积×1.15+5GB 就拒绝（本机只有 30 来 G 空余）
  ② 画质：低于 best_pick.FLOOR 直接丢弃，不入库
  ③ 预算：pt_ingest 内部按 ingest_quota 判定，超了会自己拒
  ④ 幂等：logs/chapanda_done.json 记已入库的 tmdb，不会重复下

用法：
    python3 chapanda_ingest.py --next              # 按清单顺序取下一部（试跑）
    python3 chapanda_ingest.py --next --apply
    python3 chapanda_ingest.py --tmdb 12345 --apply
    python3 chapanda_ingest.py --smallest --apply  # 先拿清单里最小的一部（验证链路用）
"""
from __future__ import annotations

import argparse
import json
import os
import shutil
import subprocess
import sys
import time
import urllib.request

sys.path.insert(0, "/opt/embytg/pipeline")
import chapanda as C
import best_pick as BP
import quality_gate as QG
from movie_layout import movie_dir as canonical_movie_dir

QUEUE = "/opt/embytg/pipeline/logs/chapanda_queue.json"
DONE = "/opt/embytg/pipeline/logs/chapanda_done.json"
DL = "/opt/chapanda/dl"
HOST = "https://live.chapanda.sbs"
GENRE_MAP = [
    ("动作", "动作片"), ("冒险", "动作片"), ("喜剧", "喜剧片"), ("惊悚", "惊悚片"),
    ("恐怖", "惊悚片"), ("悬疑", "惊悚片"), ("科幻", "科幻片"), ("犯罪", "犯罪片"),
    ("战争", "战争片"), ("动画", "动画片"), ("纪录", "纪录片"), ("剧情", "剧情片"),
]


def load_done():
    try:
        return set(json.load(open(DONE, encoding="utf-8")))
    except Exception:                                          # noqa: BLE001
        return set()


def save_done(s):
    os.makedirs(os.path.dirname(DONE), exist_ok=True)
    json.dump(sorted(s), open(DONE, "w", encoding="utf-8"), ensure_ascii=False)


def load_queue():
    d = json.load(open(QUEUE, encoding="utf-8"))
    return d["under"] + d["over"]


def free_gb():
    st = os.statvfs("/")
    return st.f_bavail * st.f_frsize / 1e9


def genre_dir(item):
    g = item.get("Genres") or []
    for kw, d in GENRE_MAP:
        if any(kw in str(x) for x in g):
            return d
    return "其他片"


def download(item):
    """返回本地路径。

    坑（2026-12-10 实测）：流地址里的 id 是 **ep-XXXX**，不是 MediaSource.Id
    （后者是 `root.xxx` 这种，用它去取只会回一个 6 秒的占位片）。正确做法是从
    `DirectStreamUrl` 里取路径，再自己拼 `api_key` —— 带 `exp`/`sig` 的那个只回残片。
    """
    os.makedirs(DL, exist_ok=True)
    d = C.api("/Items/%s/PlaybackInfo" % item["id"], UserId=C.UID)
    m = (d.get("MediaSources") or [None])[0]
    if not m:
        raise RuntimeError("没有 MediaSource")
    durl = str(m.get("DirectStreamUrl") or "")
    if not durl:
        raise RuntimeError("没有 DirectStreamUrl")
    path = durl.split("?")[0]                     # /emby/videos/ep-4615/stream.mkv
    url = "%s%s?api_key=%s" % (HOST, path, C.TOKEN)
    ext = os.path.splitext(path)[1].lstrip(".") or (m.get("Container") or "mkv")
    out = os.path.join(DL, "%s.%s" % (item["tmdb"], ext))
    req = urllib.request.Request(url, headers={"User-Agent": C.UA, "X-Emby-Token": C.TOKEN})
    tmp = out + ".part"
    with urllib.request.urlopen(req, timeout=120) as r, open(tmp, "wb") as fh:
        total = int(r.headers.get("content-length") or 0)
        got = 0
        t0 = time.time()
        while True:
            buf = r.read(4 << 20)
            if not buf:
                break
            fh.write(buf)
            got += len(buf)
            if total and got % (256 << 20) < (4 << 20):
                print("   %.1f/%.1f GB  %.1f MB/s"
                      % (got / 1e9, total / 1e9, got / 1e6 / max(1, time.time() - t0)), flush=True)
    os.replace(tmp, out)
    return out, total


def probe(path):
    r = subprocess.run(["ffprobe", "-v", "error", "-select_streams", "v:0",
                        "-show_entries", "stream=width,height,bit_rate",
                        "-show_entries", "format=duration,size,bit_rate",
                        "-of", "json", path], capture_output=True, text=True, timeout=180)
    d = json.loads(r.stdout or "{}")
    st = (d.get("streams") or [{}])[0]
    fmt = d.get("format") or {}
    w = int(st.get("width") or 0)
    h = int(st.get("height") or 0)
    dur = float(fmt.get("duration") or 0)
    size = float(fmt.get("size") or 0)
    mbps = size * 8 / 1e6 / dur if dur else 0
    return {"width": w, "height": h, "dur": dur, "mbps": mbps, "size_gb": size / 1e9}


def gate(info):
    """画质闸：档位 = `quality_gate.tier_canon`，地板 = `best_pick.FLOOR`（E562）。

    旧实现按 `info["height"]` 判档，两个真错（库内实测同一形状的量）：
      3840x1608 宽银幕 4K（5088 行）→ h<1800 被判 1080p，地板 1.5 而不是 3.0，
      2.0Mbps 的糊 4K 会被当「达标 1080p」收进来（1.5–3.0 这一档库里就有 2081 行）；
      1080x1920 竖屏（16 行）→ h>=1800 被判 2160p，地板 3.0，2.5Mbps 的正常竖屏片被误杀。
    返回 (ok, tier, floor)。
    """
    tier = QG.tier_canon(info.get("width") or 0, info.get("height") or 0)
    floor = float(BP.FLOOR.get(tier, 0) or 0)
    return float(info.get("mbps") or 0) >= floor, tier, floor


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--next", action="store_true")
    ap.add_argument("--smallest", action="store_true")
    ap.add_argument("--tmdb")
    ap.add_argument("--apply", action="store_true")
    ap.add_argument("--keep", action="store_true", help="入库后保留本地文件")
    a = ap.parse_args()

    q = load_queue()
    done = load_done()
    q = [x for x in q if x["tmdb"] not in done]
    if not q:
        print("清单已跑完")
        return 0
    if a.tmdb:
        q = [x for x in q if x["tmdb"] == a.tmdb]
    elif a.smallest:
        q = sorted(q, key=lambda x: x["size_gb"])
    if not q:
        print("没有匹配的条目")
        return 0

    it = q[0]
    print("选中：%s (%s)  %dp  %.2f Mbps  %.1f GB  tmdb=%s"
          % (it["name"], it["year"], it["height"], it["mbps"], it["size_gb"], it["tmdb"]))
    need = it["size_gb"] * 1.15 + 5
    if free_gb() < need:
        print("✘ 磁盘不够：剩 %.1f GB，需要 %.1f GB" % (free_gb(), need))
        return 2
    if not a.apply:
        print("（试跑；加 --apply 才下载入库）")
        return 0

    # 取详情拿 Genres
    detail = C.api("/Users/%s/Items/%s" % (C.UID, it["id"])) or {}
    gdir = genre_dir(detail)
    title = str(it["name"]).strip()
    year = it.get("year") or ""
    anchor = "%s (%s) {tmdb=%s}" % (title, year, it["tmdb"])

    print("下载中…", flush=True)
    path, total = download(it)
    info = probe(path)
    print("下载完成 %.2f GB → ffprobe %dx%d %.2f Mbps 时长 %.0fs"
          % (info["size_gb"], info["width"], info["height"], info["mbps"], info["dur"]), flush=True)
    okq, tier, floor = gate(info)                  # E562：档位/地板都走唯一真源
    print("画质闸：%s %.2f Mbps（地板 %.1f）→ %s"
          % (tier, info["mbps"], floor, "过" if okq else "低于地板"), flush=True)
    if not okq:
        print("✘ 低于地板（%.2f < %.1f），丢弃" % (info["mbps"], floor))
        os.remove(path)
        return 3

    ext = os.path.splitext(path)[1]
    folder = canonical_movie_dir(anchor, metadata={"genre_lib": gdir})
    name = "%s - %s%s" % (anchor, tier, ext)
    cmd = [sys.executable, "/opt/embytg/pipeline/pt_ingest.py",
           "--file", path, "--folder", folder, "--name", name, "--apply"]
    r = subprocess.run(cmd, capture_output=True, text=True, timeout=3600)
    print((r.stdout or "")[-600:])
    if r.returncode != 0:
        print("✘ 入库失败 rc=%d\n%s" % (r.returncode, (r.stderr or "")[-300:]))
        return 4

    done.add(it["tmdb"])
    save_done(done)
    if not a.keep:
        os.remove(path)
        shutil.rmtree(os.path.dirname(path), ignore_errors=True)
    print("OK 入库完成：%s" % anchor)
    return 0


if __name__ == "__main__":
    sys.exit(main())
