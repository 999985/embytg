"""清理孤儿侧车：有 .nfo / -poster.jpg，但同名正片已不存在。

改名/移库后会留下旧名字的 NFO 和海报，Emby 会把它们当成另一部片，
或者在扫描时把海报当电影（E276 踩过）。这里按「同目录、同 stem」判断。

用法：python3 sweep_orphan_sidecars.py [--apply]
"""
import argparse
import glob
import os
import sys

ROOTS = ["/opt/embytg/mnt/embytg/Movies", "/opt/embytg/mnt/embytg/TV"]
MEDIA = (".mp4", ".mkv", ".avi", ".ts", ".m2ts", ".mov")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--apply", action="store_true")
    a = ap.parse_args()
    orphans, kept = [], 0
    for root in ROOTS:
        for dirpath, _dirs, files in os.walk(root):
            stems = {os.path.splitext(f)[0] for f in files if f.lower().endswith(MEDIA)}
            for f in files:
                low = f.lower()
                # tvshow.nfo / poster.jpg / fanart.jpg 是**剧集目录级**文件，本来就没有
                # 同名正片。第一版没排除它们，2026-12-03 误删了全库 1,584 个 tvshow.nfo。
                if low in ("tvshow.nfo", "poster.jpg", "fanart.jpg", "banner.jpg",
                           "thumb.jpg", "logo.png", "clearlogo.png", "season.nfo"):
                    kept += 1
                    continue
                if low.endswith((".nfo", "-poster.jpg", "-fanart.jpg", "-thumb.jpg")):
                    stem = f.rsplit(".", 1)[0]
                    for suf in ("-poster", "-fanart", "-thumb"):
                        if stem.endswith(suf):
                            stem = stem[: -len(suf)]
                    if stem and stem not in stems:
                        orphans.append(os.path.join(dirpath, f))
                    else:
                        kept += 1
    print("  有主侧车 %d / 孤儿 %d" % (kept, len(orphans)))
    for p in orphans[:20]:
        print("   ✗ %s" % p.replace("/opt/embytg/mnt/embytg/", ""))
    if len(orphans) > 20:
        print("   … 另有 %d 个" % (len(orphans) - 20))
    if a.apply:
        for p in orphans:
            try:
                os.unlink(p)
            except Exception as e:                                # noqa: BLE001
                print("   删除失败 %s: %s" % (p, e))
        print("  已删除 %d 个孤儿侧车" % len(orphans))
    else:
        print("  [dry] 未改动")
    return 0


if __name__ == "__main__":
    sys.exit(main())
