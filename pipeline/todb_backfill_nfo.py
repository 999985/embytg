"""TODB 补元数据：TMDB 查不到、TODB 才有的剧，等 TODB 恢复后补 NFO。

背景（2026-12-03）：用户指出《一旦被发现就完了》可能在 TODB 而不是 TMDB。
实测 https://theotherdb.org/api/* 全部返回 530 + "error code: 1033"（Cloudflare
Argo 隧道断，站点首页 200 但 API 源站不在线），所以当时查不了。
TODB 恢复后跑这个脚本即可补上，不用重新认片。

用法：
  python3 todb_backfill_nfo.py --dir "TV/日韩剧/一旦被发现就完了 (2026) {tmdb=327129}" [--apply]
  python3 todb_backfill_nfo.py --probe          # 只探 TODB 是否恢复
"""
import argparse
import os
import sys

HERE = "/opt/embytg/pipeline"
sys.path.insert(0, HERE)
MOUNT = "/opt/embytg/mnt/embytg"


def probe():
    import tgpipe as TP
    d = TP.http_json(TP.TODB_API + "/api/playback/video?title=test&page=1&page_size=1")
    if isinstance(d, dict) and d.get("__err__"):
        print("  TODB 不可用：%s" % d["__err__"])
        return False
    print("  TODB 可用")
    return True


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--dir", default="")
    ap.add_argument("--title", default="")
    ap.add_argument("--year", type=int, default=0)
    ap.add_argument("--apply", action="store_true")
    ap.add_argument("--probe", action="store_true")
    a = ap.parse_args()
    if a.probe:
        return 0 if probe() else 1
    if not a.dir:
        print("  需要 --dir")
        return 2
    import tgpipe as TP
    rel = a.dir
    dpath = os.path.join(MOUNT, rel)
    name = os.path.basename(rel)
    title = a.title or name.split(" (")[0]
    year = a.year or (int(name.split("(")[1][:4]) if "(" in name and name.split("(")[1][:4].isdigit() else 0)
    hit = TP.todb_search("tv", title, year)
    if not hit:
        print("  TODB 也没有《%s》，或接口仍不可用" % title)
        return 1
    print("  TODB 命中：%s  id=%s  year=%s" % (hit.get("name"), hit.get("id"), hit.get("year")))
    if not a.apply:
        print("  [dry] 未写入")
        return 0
    import nfo_gen as NG
    md = {"id": hit.get("id"), "name": hit.get("name"),
          "original_name": hit.get("name"), "first_air_date": str(hit.get("year") or ""),
          "overview": hit.get("overview") or "", "genres": [], "networks": [],
          "origin_country": hit.get("country") or [], "credits": {}}
    NG.dl_poster = lambda p, dest: dest
    NG.write_tv_nfo(dpath, md)
    print("  已写 tvshow.nfo（tmdb=%s）" % hit.get("id"))
    return 0


if __name__ == "__main__":
    sys.exit(main())
