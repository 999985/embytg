"""生成认片用的接触印（片头 9 格 + 片尾 8 格），供视觉模型读片名/厂标。

用法：
  python3 audit_contact.py --rel "Movies/剧情片/xxx.mp4"
输出：
  /tmp/audit/<slug>_head.jpg  /tmp/audit/<slug>_end.jpg
并把绝对路径和片长打到 stdout（JSON 一行），方便脚本/子智能体解析。
"""
import glob
import hashlib
import json
import os
import subprocess
import sys

MOUNT = "/opt/embytg/mnt/embytg"
OUT = "/tmp/audit"


def probe(path):
    r = subprocess.run(["ffprobe", "-v", "error", "-show_entries", "format=duration",
                        "-of", "csv=p=0", path], capture_output=True, text=True)
    try:
        return float((r.stdout or "0").strip() or 0)
    except ValueError:
        return 0.0


def grid(path, times, dest, cols):
    os.makedirs(OUT, exist_ok=True)
    frames = []
    for i, t in enumerate(times):
        o = os.path.join(OUT, "_f%d_%s.jpg" % (i, hashlib.md5(dest.encode()).hexdigest()[:6]))
        subprocess.run(["ffmpeg", "-v", "error", "-ss", str(int(t)), "-i", path,
                        "-frames:v", "1", "-vf", "scale=460:-1", "-y", o], capture_output=True)
        if os.path.exists(o):
            frames.append(o)
    if not frames:
        return None
    args = []
    for f in frames:
        args += ["-i", f]
    n = len(frames)
    rows = (n + cols - 1) // cols
    layout = "|".join("%s_%s" % ("w0" * (i % cols) if i % cols else "0",
                                 ("h0" * (i // cols)) if i // cols else "0") for i in range(n))
    layout = "|".join(
        ("%s_%s" % ("+".join(["w0"] * (i % cols)) if i % cols else "0",
                    "+".join(["h0"] * (i // cols)) if i // cols else "0"))
        for i in range(n))
    subprocess.run(["ffmpeg", "-v", "error"] + args +
                   ["-filter_complex", "%sxstack=inputs=%d:layout=%s" % ("", n, layout),
                    "-y", dest], capture_output=True)
    for f in frames:
        try:
            os.unlink(f)
        except OSError:
            pass
    return dest if os.path.exists(dest) else None


def main():
    if "--rel" not in sys.argv:
        print(json.dumps({"err": "need --rel"}))
        return 2
    rel = sys.argv[sys.argv.index("--rel") + 1]
    path = rel if os.path.isabs(rel) else os.path.join(MOUNT, rel)
    if not os.path.exists(path):
        print(json.dumps({"err": "not found", "path": path}))
        return 1
    dur = probe(path)
    slug = hashlib.md5(path.encode()).hexdigest()[:10]
    head = grid(path, [25, 45, 65, 85, 105, 125, 145, 165, 185], os.path.join(OUT, slug + "_head.jpg"), 3)
    end = grid(path, [max(0, dur - x) for x in (150, 120, 90, 60, 40, 25, 12, 5)],
               os.path.join(OUT, slug + "_end.jpg"), 4)
    print(json.dumps({"rel": rel, "minutes": round(dur / 60.0, 1),
                      "head": head, "end": end}, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    sys.exit(main())
