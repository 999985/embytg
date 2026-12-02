"""判断「坏片」是不是真的坏：看它结尾有没有片尾字幕。

背景（2026-12-02 实测）：`incomplete:merged` 的判定是「本地时长 ÷ TMDB 时长 ≈ 2」，
但 TMDB 的 runtime 并不可靠 ——
  暗流低语 94 分钟，93:20 处是完整片尾字幕（加拿大资助机构+演职员）；
  瘴气营地 112 分钟，111:56 处是完整片尾字幕（元气娱乐/伯乐营销）。
两部都是**完整影片**，只是 TMDB 记了它一半的时长。

方法：取结尾前 45 秒一帧，算平均亮度。
  很暗（<45）+ 高对比 → 像片尾字幕卡
  正常画面 → 可能真的被截断（需要看画面确认）

用法：python3 check_endings.py [--rel "..."] 默认跑全部 incomplete:*
"""
import argparse
import os
import sqlite3
import subprocess
import sys

SRC = "/opt/embytg/mnt/embytg/"


def frame_stats(rel, t):
    r = subprocess.run(["ffmpeg", "-v", "error", "-ss", str(t), "-i", SRC + rel,
                        "-frames:v", "1", "-vf", "scale=32:18,format=gray",
                        "-f", "rawvideo", "-"], capture_output=True, timeout=180)
    b = r.stdout
    if len(b) < 100:
        return None
    px = list(b[:32 * 18])
    mean = sum(px) / len(px)
    var = sum((p - mean) ** 2 for p in px) / len(px)
    return mean, var ** 0.5


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--rel", default="")
    a = ap.parse_args()
    con = sqlite3.connect("/opt/embytg/pipeline/tg.db", timeout=30)
    if a.rel:
        rows = [(a.rel, 0)]
    else:
        rows = [(r[0], r[1]) for r in con.execute(
            "select rel, size from resource_state where note like 'incomplete:%' order by size desc")]
    con.close()
    for rel, _size in rows:
        p = SRC + rel
        if not os.path.exists(p):
            print("  ? 路径不存在：%s" % rel[-40:])
            continue
        dur = subprocess.run(["ffprobe", "-v", "error", "-show_entries", "format=duration",
                              "-of", "csv=p=0", p], capture_output=True, text=True, timeout=180)
        try:
            d = float((dur.stdout or "0").strip())
        except ValueError:
            d = 0
        if d <= 0:
            print("  ? 读不出时长：%s" % rel[-40:])
            continue
        st = frame_stats(rel, d - 45)
        if not st:
            print("  ? 取帧失败：%s" % rel[-40:])
            continue
        mean, sd = st
        verdict = "像片尾字幕（大概率完整）" if mean < 45 else "还是正片画面（可能截断）"
        print("  %-46s 时长 %6.1f 分  末帧亮度 %5.1f 对比 %5.1f → %s"
              % (rel.rsplit("/", 1)[-1][:46], d / 60, mean, sd, verdict), flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
