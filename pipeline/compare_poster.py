"""认片比对图：把本地 4 帧和候选 TMDB 海报拼成一张，交给视觉模型判断「是不是同一部」。

为什么（2026-12-03）：子智能体按片尾字幕认片，出现过硬伤 —— 把《Possessor》
认成《超级girl》。片长一致也可能是巧合。**画面与海报比对**是目前最可靠的廉价判据。

用法：
  python3 compare_poster.py --rel "<rel>" --tmdb <id> [--out /tmp/cmp/xxx.jpg]
输出：拼图路径
"""
import argparse
import glob
import os
import subprocess
import sys
import urllib.request

MOUNT = "/opt/embytg/mnt/embytg"
HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--rel", required=True)
    ap.add_argument("--tmdb", type=int, required=True)
    ap.add_argument("--out", default="")
    a = ap.parse_args()
    import tgpipe as TP

    path = os.path.join(MOUNT, a.rel) if not os.path.isabs(a.rel) else a.rel
    if not os.path.exists(path):
        print("not found: %s" % path)
        return 1
    dur = float(subprocess.run(["ffprobe", "-v", "error", "-show_entries", "format=duration",
                                "-of", "csv=p=0", path], capture_output=True, text=True).stdout.strip() or 0)
    os.makedirs("/tmp/cmp", exist_ok=True)
    slug = os.path.basename(a.out) if a.out else "cmp_%d.jpg" % a.tmdb
    dest = a.out or os.path.join("/tmp/cmp", slug)

    frames = []
    for i, f in enumerate((0.2, 0.45, 0.7, 0.9)):
        o = "/tmp/cmp/_f%d.jpg" % i
        subprocess.run(["ffmpeg", "-v", "error", "-ss", str(int(dur * f)), "-i", path,
                        "-frames:v", "1", "-vf", "scale=380:-1", "-y", o], capture_output=True)
        if os.path.exists(o):
            frames.append(o)

    det = TP.http_json("%s/movie/%s?language=zh-CN" % (TP.TMDB_API, a.tmdb), TP.TMDB_TK) or {}
    poster_url = "https://image.tmdb.org/t/p/w342" + (det.get("poster_path") or "")
    poster = "/tmp/cmp/_poster.jpg"
    try:
        urllib.request.urlretrieve(poster_url, poster)
    except Exception:                                             # noqa: BLE001
        poster = None

    inputs = frames + ([poster] if poster and os.path.exists(poster) else [])
    if len(inputs) < 4:
        print("frames missing")
        return 1
    args = []
    for f in inputs:
        args += ["-i", f]
    n = len(inputs)
    cols = 3
    layout = "|".join(
        ("%s_%s" % ("+".join(["w0"] * (i % cols)) if i % cols else "0",
                    "+".join(["h0"] * (i // cols)) if i // cols else "0"))
        for i in range(n))
    subprocess.run(["ffmpeg", "-v", "error"] + args +
                   ["-filter_complex", "xstack=inputs=%d:layout=%s" % (n, layout), "-y", dest],
                   capture_output=True)
    print(dest)
    return 0


if __name__ == "__main__":
    sys.exit(main())
