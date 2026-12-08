#!/usr/bin/env python3
"""hardsub_probe.py —— 探测「硬字幕」（烧录进画面的字幕）。

2026-12-09 事故与纠正：台账/Emby 只能看到**字幕轨**。可用户打开白夜追凶 E01，
容器里 0 条字幕轨（ffprobe 确认 video+audio 两条流），但画面底部实际有中文字：
「没关系啊 凡事都有第一次」—— 那是**硬字幕**，已经烤进像素里了。

所以「83.1% 没字幕」这个结论只对「可读取的字幕轨」成立，对「观众能不能看懂」不成立。
硬字幕对外挂补齐毫无意义，也不能被抽取；要判断它只能看画面。

做法：抽 3 帧（15% / 50% / 85% 进度），裁底部 22% 条带，tesseract chi_sim OCR，
任何一帧认到 ≥4 个汉字即判为硬字幕。

用法：
    python3 hardsub_probe.py --n 40          # 抽样估算
    python3 hardsub_probe.py --rel "<rel>"   # 单条验证
"""
import argparse
import os
import random
import re
import sqlite3
import subprocess
import sys
import tempfile

HERE = os.path.dirname(os.path.abspath(__file__))
DB = os.path.join(HERE, "tg.db")
ROOT = "/opt/embytg"
CJK = re.compile(r"[\u4e00-\u9fff]")


def probe(path, secs):
    """返回 (是否有硬字幕, 认到的样例文本)。"""
    hits = []
    for frac in (0.15, 0.5, 0.85):
        t = max(1, int(secs * frac))
        with tempfile.NamedTemporaryFile(suffix=".png", delete=False) as f:
            png = f.name
        try:
            subprocess.run(["ffmpeg", "-v", "error", "-ss", str(t), "-i", path,
                            "-frames:v", "1", "-vf", "crop=iw:ih*0.22:0:ih*0.72,scale=1280:-1",
                            "-y", png], capture_output=True, timeout=180)
            if not os.path.getsize(png):
                continue
            r = subprocess.run(["tesseract", png, "stdout", "-l", "chi_sim", "--psm", "6"],
                               capture_output=True, text=True, timeout=120)
            txt = re.sub(r"\s+", "", r.stdout or "")
            n = len(CJK.findall(txt))
            if n >= 4:
                hits.append(txt[:30])
        except Exception:                                      # noqa: BLE001
            continue
        finally:
            try:
                os.unlink(png)
            except OSError:
                pass
    return (bool(hits), hits[0] if hits else "")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--n", type=int, default=30)
    ap.add_argument("--rel", default="")
    a = ap.parse_args()

    con = sqlite3.connect("file:%s?mode=ro" % DB, uri=True, timeout=30)
    if a.rel:
        rows = [(a.rel, 0)]
    else:
        # 只测「字幕轨为 0」的条目 —— 硬字幕恰恰藏在这一类里
        rows = con.execute("select rel, emb from subs_emb where emb=0 order by random() limit ?",
                           (a.n,)).fetchall()
    con.close()

    hard = soft = 0
    samples = []
    for rel, _ in rows:
        path = ROOT + rel if rel.startswith("/mnt/") else rel
        if not os.path.exists(path):
            continue
        try:
            d = subprocess.run(["ffprobe", "-v", "error", "-show_entries", "format=duration",
                                "-of", "csv=p=0", path], capture_output=True, text=True, timeout=90)
            secs = float((d.stdout or "0").strip() or 0)
        except Exception:                                      # noqa: BLE001
            continue
        if secs <= 0:
            continue
        has, txt = probe(path, secs)
        if has:
            hard += 1
            samples.append((rel, txt))
            print("  硬字幕 %s  「%s」" % (rel.split("/")[-1][:46], txt))
        else:
            soft += 1
    tot = hard + soft
    if tot:
        print("=== 字幕轨为 0 的抽样 %d 条 ===" % tot)
        print("  有硬字幕 %d (%.0f%%)  /  确实无字幕 %d (%.0f%%)"
              % (hard, 100.0 * hard / tot, soft, 100.0 * soft / tot))
    return 0


if __name__ == "__main__":
    sys.exit(main())
