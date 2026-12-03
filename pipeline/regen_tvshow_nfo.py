"""重建剧集 tvshow.nfo（事故恢复用，2026-12-03）。

事故：sweep_orphan_sidecars.py 第一版把「同 stem 没有正片」当孤儿，结果把
全库 1,584 个 tvshow.nfo 全删了 —— tvshow.nfo 本来就是剧集目录级文件，没有同名正片。
这里按目录名里的 {tmdb=} 重新拉 TMDB 数据并写回。

用法：python3 regen_tvshow_nfo.py [--limit N] [--apply]
"""
import argparse
import glob
import os
import re
import sys
import time

HERE = "/opt/embytg/pipeline"
sys.path.insert(0, HERE)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--limit", type=int, default=0)
    ap.add_argument("--apply", action="store_true")
    a = ap.parse_args()
    import tgpipe as TP
    import nfo_gen as NG

    dirs = []
    for d in glob.glob("/opt/embytg/mnt/embytg/TV/*/*"):
        if not os.path.isdir(d):
            continue
        if not re.search(r"\{tmdb=\d+\}", os.path.basename(d)):
            continue
        if os.path.exists(os.path.join(d, "tvshow.nfo")):
            continue
        dirs.append(d)
    print("  缺 tvshow.nfo 的剧集目录 %d 个" % len(dirs))
    if a.limit:
        dirs = dirs[: a.limit]

    # 海报一般还在（事故只删 .nfo），别重复下载
    orig_dl = NG.dl_poster

    def dl_poster(path, dest):
        if os.path.exists(dest) and os.path.getsize(dest) > 1000:
            return dest
        return orig_dl(path, dest)

    NG.dl_poster = dl_poster
    ok = fail = 0
    for i, d in enumerate(dirs, 1):
        m = re.search(r"\{tmdb=(\d+)\}", os.path.basename(d))
        tid = int(m.group(1))
        try:
            md = TP.tmdb_tv_detail(tid) if hasattr(TP, "tmdb_tv_detail") else None
            if not md:
                md = TP.http_json("%s/tv/%s?language=zh-CN&append_to_response=credits,external_ids"
                                  % (TP.TMDB_API, tid), TP.TMDB_TK) or {}
            if not md.get("id"):
                raise RuntimeError("TMDB 无数据")
            if not md.get("credits"):
                md["credits"] = TP.http_json(
                    "%s/tv/%s/credits?language=zh-CN" % (TP.TMDB_API, tid), TP.TMDB_TK) or {}
            if a.apply:
                NG.write_tv_nfo(d, md)
            ok += 1
        except Exception as e:                                    # noqa: BLE001
            fail += 1
            if fail <= 8:
                print("   ✗ %s: %s" % (os.path.basename(d)[:36], str(e)[:50]))
        if i % 100 == 0:
            print("    进度 %d/%d（成功 %d 失败 %d）" % (i, len(dirs), ok, fail), flush=True)
        time.sleep(0.05)
    print("  %s：成功 %d / 失败 %d" % ("已写入" if a.apply else "[dry] 未写入", ok, fail))
    return 0


if __name__ == "__main__":
    sys.exit(main())
