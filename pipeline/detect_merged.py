"""判断「merged」坏片是「同一部片放两遍」还是「两部不同的片拼一起」。

不依赖 PIL/numpy：直接用 ffmpeg 把帧缩成 9x8 灰度裸数据，自己算 dhash。
  - 最佳偏移 ≈ 总时长一半且距离很小 → 同一部片重复 → 本地裁剪即可修（不用片源）
  - 距离都很大 → 两部不同的片 → 需要完整版

用法：python3 detect_merged.py "<rel>" <时长秒> [间隔秒]
"""
import subprocess
import sys

SRC = "/opt/embytg/mnt/embytg/"


def dhash(rel, t):
    r = subprocess.run(["ffmpeg", "-v", "error", "-ss", str(t), "-i", SRC + rel,
                        "-frames:v", "1", "-vf", "scale=9:8,format=gray",
                        "-f", "rawvideo", "-"], capture_output=True)
    b = r.stdout
    if len(b) < 72:
        return None
    bits = 0
    for row in range(8):
        for c in range(8):
            left = b[row * 9 + c]
            right = b[row * 9 + c + 1]
            bits = (bits << 1) | (1 if left > right else 0)
    return bits


def main():
    rel = sys.argv[1]
    dur = float(sys.argv[2])
    step = float(sys.argv[3]) if len(sys.argv) > 3 else 200.0
    ts, hs = [], []
    t = 60.0
    while t < dur - 30:
        h = dhash(rel, t)
        if h is not None:
            ts.append(t)
            hs.append(h)
        t += step
        if len(hs) % 5 == 0 and len(hs):
            print("    抽到 %d 帧…" % len(hs), flush=True)
    print("  共 %d 帧（间隔 %.0fs）" % (len(hs), step), flush=True)
    best = None
    for k in range(3, len(hs) - 2):
        ds = [bin(hs[i] ^ hs[i + k]).count("1") for i in range(len(hs) - k)]
        m = sum(ds) / len(ds)
        if best is None or m < best[1]:
            best = (k, m, len(ds))
    k, m, n = best
    print("  最佳偏移 %d 帧 = %.0f 秒（全长 %.0f%%，每帧 %.0fs），平均汉明距离 %.1f/64（%d 对）"
          % (k, k * step, 100.0 * k * step / dur, step, m, n))
    print("  判读：%s" % ("同一部片重复 → 可本地裁剪修好" if m < 6
                        else "内容不同 → 需要完整版片源"))
    return 0


if __name__ == "__main__":
    sys.exit(main())
