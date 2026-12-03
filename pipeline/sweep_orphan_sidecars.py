"""清理孤儿侧车：有 .nfo / -poster.jpg，但同名正片已不存在。

改名/移库后会留下旧名字的 NFO 和海报，Emby 会把它们当成另一部片，
或者在扫描时把海报当电影（E276 踩过）。这里按「同目录、同 stem」判断。

用法：python3 sweep_orphan_sidecars.py [--apply] [--max-delete N] [--force]

安全闸（2026-12-03 补）
------------------------
第一版没有目录级白名单，一次把全库 1,584 个 tvshow.nfo 当孤儿删了。
白名单只是「这一个坑」的补丁；真正的教训是**批量删除工具必须有爆炸半径闸**：
  · 孤儿数 > --max-delete（默认 50）→ 直接拒绝执行，先让人看一眼清单；
  · 真要删这么多，得显式 --force，并且删除前把清单落盘到 logs/（可追溯）。
判据写在这里而不是散在调用方，是因为下次改逻辑的人不一定会读文档。
"""
import argparse
import glob
import json
import os
import sys
import time

ROOTS = ["/opt/embytg/mnt/embytg/Movies", "/opt/embytg/mnt/embytg/TV"]
MEDIA = (".mp4", ".mkv", ".avi", ".ts", ".m2ts", ".mov")
# 目录级侧车：本来就没有同名正片，永远不是孤儿。
DIR_LEVEL = ("tvshow.nfo", "poster.jpg", "fanart.jpg", "banner.jpg",
             "thumb.jpg", "logo.png", "clearlogo.png", "season.nfo")
SIDECAR_SUF = (".nfo", "-poster.jpg", "-fanart.jpg", "-thumb.jpg")
MANIFEST_DIR = os.path.join(os.path.dirname(os.path.abspath(__file__)), "logs")
# 目录 mtime 在这么多分钟内 → 视为正在入库，整目录不动（rclone dir-cache-time=10m）
GRACE_MIN = float(os.getenv("SIDECAR_SWEEP_GRACE_MIN", "15"))


def collect_orphans(roots=None, walk=os.walk, exists=os.path.exists,
                    now=None, grace_min=GRACE_MIN):
    """返回 (孤儿列表, 有主侧车数)。纯函数，方便回归测试。

    注意 roots 不能写成默认参数 ROOTS：默认参数在 def 时求值，测试里
    `S.ROOTS = [tmp]` 就换不掉了 —— 回归测试会打到生产库（2026-12-03 实测
    真删了两条真孤儿）。

    两道在途闸（2026-12-03 事故二）：
      · 目录 mtime 在 grace 分钟内 → 正在入库，整个目录跳过。实测 rclone
        dir-cache-time=10m：新集刚落的 .nfo/.jpg 能看见，正片还不在缓存列表里，
        于是「看起来是孤儿」—— 删掉的其实是刚写好的侧车。
      · 候选再 stat 一次「stem+后缀」的正片路径，列表里没有但实际存在也留。
    """
    if roots is None:
        roots = ROOTS
    now = time.time() if now is None else now
    orphans, kept = [], 0
    for root in roots:
        for dirpath, _dirs, files in walk(root):
            try:
                fresh_dir = (now - os.path.getmtime(dirpath)) < grace_min * 60
            except OSError:
                fresh_dir = False
            stems = {os.path.splitext(f)[0] for f in files if f.lower().endswith(MEDIA)}
            for f in files:
                low = f.lower()
                if low in DIR_LEVEL:
                    kept += 1
                    continue
                if low.endswith(SIDECAR_SUF):
                    stem = f.rsplit(".", 1)[0]
                    for suf in ("-poster", "-fanart", "-thumb"):
                        if stem.endswith(suf):
                            stem = stem[: -len(suf)]
                    if not stem:
                        continue
                    if stem in stems or fresh_dir:
                        kept += 1
                        continue
                    if any(exists(os.path.join(dirpath, stem + ext)) for ext in MEDIA):
                        kept += 1
                        continue
                    orphans.append(os.path.join(dirpath, f))
    return orphans, kept


def write_manifest(orphans, when=None):
    """删之前先落盘清单：事后能知道删了什么、还能不能从源重建。"""
    os.makedirs(MANIFEST_DIR, exist_ok=True)
    p = os.path.join(MANIFEST_DIR, "sidecar_sweep_%s.json"
                     % time.strftime("%Y%m%d-%H%M%S", time.localtime(when)))
    rows = []
    for f in orphans:
        try:
            rows.append({"path": f, "size": os.path.getsize(f)})
        except OSError:
            rows.append({"path": f, "size": None})
    with open(p, "w", encoding="utf-8") as fh:
        json.dump(rows, fh, ensure_ascii=False, indent=1)
    return p


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--apply", action="store_true")
    ap.add_argument("--max-delete", type=int, default=50,
                    help="单次允许删除的上限，超过必须 --force（默认 50）")
    ap.add_argument("--force", action="store_true", help="超过上限也删（会先落盘清单）")
    a = ap.parse_args()

    orphans, kept = collect_orphans()
    print("  有主侧车 %d / 孤儿 %d" % (kept, len(orphans)))
    for p in orphans[:20]:
        print("   ✗ %s" % p.replace("/opt/embytg/mnt/embytg/", ""))
    if len(orphans) > 20:
        print("   … 另有 %d 个" % (len(orphans) - 20))

    if not a.apply:
        print("  [dry] 未改动")
        return 0
    if len(orphans) > a.max_delete and not a.force:
        print("  拒绝执行：孤儿 %d 个 > 上限 %d。先看清单确认，再 --force。"
              % (len(orphans), a.max_delete))
        return 2
    if orphans:
        print("  清单 → %s" % write_manifest(orphans))
    for p in orphans:
        try:
            os.unlink(p)
        except Exception as e:                                    # noqa: BLE001
            print("   删除失败 %s: %s" % (p, e))
    print("  已删除 %d 个孤儿侧车" % len(orphans))
    return 0


if __name__ == "__main__":
    sys.exit(main())
