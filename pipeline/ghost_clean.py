#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""ghost_clean.py —— 幽灵条目清理（按 E020 三类走，**能不停容器就不停**）。

2026-12-09 复核：我先前把「DELETE /Items 恒 404」当成了通则，翻了 docs/ERRORS.md 的 E020
才发现分三类，而且实测证明 **Episode 的 API 删除既不删文件、也不用停容器**（刚验过：
改名后旧集条目 200197 被 retitle 自带的 DELETE 直接删掉，Emby 容器 StartedAt 没变）。

处理顺序（代价从低到高）：
  1. `DELETE /Items/{id}` —— 对 Episode 只删条目（refresh_series.py 实测 2026-11-15）；
     200/204 即成功，文件一个字节不碰。**绝大多数幽灵到这一步就完了**。
  2. 404 的（旧 Season 目录已不存在，Emby 删条目前要删目录）→ 按 Series 分组：
     a. Series 目录**还在** → `POST /Items/{sid}/Refresh?Recursive=true`（E020 的 B 类），
        重读目录，指向旧文件名的条目自动消失；
     b. Series 目录**也不在** → 最后一档才用库行删除（停一次容器批量清，clean_dup_items）。
  3. 全程复核：清理后重新枚举，残留必须 0。

用法：python3 ghost_clean.py [--apply] [--min 20]
"""
import argparse
import json
import os
import sys
import time
import urllib.parse as up
import urllib.request as ur

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
import clean_ghost_movies as CG          # noqa: E402
import clean_dup_items as CD             # noqa: E402

MNT = "/opt/embytg/mnt/embytg"
PREFIX = "/mnt/embytg"


def api(path, method="GET", timeout=60):
    url = "%s%s%sapi_key=%s" % (CG.E.rstrip("/"), path,
                                "&" if "?" in path else "?", CG.T)
    req = ur.Request(url, method=method)
    try:
        with ur.urlopen(req, timeout=timeout) as r:
            return r.status, (r.read() or b"")
    except ur.HTTPError as e:
        return e.code, b""
    except Exception:                                        # noqa: BLE001
        return 0, b""


def series_dir_of(path):
    """Episode 路径 → 剧目录的宿主路径（…/Season 01/x.mkv → …）。"""
    if not path:
        return ""
    d = os.path.dirname(path)
    if os.path.basename(d).lower().startswith("season"):
        d = os.path.dirname(d)
    return MNT + d[len(PREFIX):] if d.startswith(PREFIX) else ""


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--apply", action="store_true")
    ap.add_argument("--min", type=int, default=0, help="少于 N 条不动手")
    a = ap.parse_args()

    if not os.path.ismount(MNT):
        print("mount 不可用，放弃")
        return 1
    em = CG.emby_media()
    td = CG.teldrive_media()
    trash = CG.teldrive_trashed()
    ghosts, unsafe, recycled = CG.classify(em, td, trash)
    ghosts = CG.filter_episode_ghosts(ghosts, em, td_paths=td)
    print("待清幽灵 %d 条（存疑 %d / 回收站 %d）" % (len(ghosts), len(unsafe), len(recycled)))
    if not a.apply or len(ghosts) < max(a.min, 1):
        return 0 if not ghosts else 1

    by_id = {r[0]: r for r in em}
    deletable = CG.filter_episode_ghosts(ghosts, em, td_paths=td)
    wait = [g for g in ghosts if g not in deletable]        # 新条目还没可见（第五道闸）
    api_ok, need_refresh, need_db = 0, {}, []
    for gid, path in deletable:
        code, _ = api("/Items/%s" % gid, method="DELETE")
        if code in (200, 204):
            api_ok += 1
            continue
        row = by_id.get(gid) or ()
        sid = row[2] if len(row) > 2 else ""
        if sid and os.path.isdir(series_dir_of(path)):
            need_refresh.setdefault(sid, []).append((gid, path))
        else:
            need_db.append(gid)
    # 「等新条目可见」的那批：不删，改为剧级 refresh 让 Emby 自己重读目录（E020 的 B 类）
    for gid, path in wait:
        row = by_id.get(gid) or ()
        sid = row[2] if len(row) > 2 else ""
        if sid and os.path.isdir(series_dir_of(path)):
            need_refresh.setdefault(sid, []).append((gid, path))
    print("  API 直接删: %d ｜ 待剧级 refresh: %d 组 ｜ 待库行: %d ｜ 等可见: %d"
          % (api_ok, len(need_refresh), len(need_db), len(wait)))

    for sid, items in need_refresh.items():
        code, _ = api("/Items/%s/Refresh?Recursive=true&MetadataRefreshMode=None"
                      "&ImageRefreshMode=None&ReplaceAllImages=false" % sid, method="POST", timeout=180)
        print("  refresh %s → %s（%d 条）" % (sid, code, len(items)))
    if need_refresh:
        time.sleep(30)

    if need_db:
        res = CD.delete_items_by_id(need_db)
        print("  库行删除（停一次容器）: %s" % json.dumps(res, ensure_ascii=False))

    # 复核
    em2 = CG.emby_media()
    td2 = CG.teldrive_media()
    g2, _, _ = CG.classify(em2, td2, trash)
    left = CG.filter_episode_ghosts(g2, em2, td_paths=td2)
    print("复核：残留幽灵 %d 条" % len(left))
    for _, p in left[:5]:
        print("   ✗", p[-90:])
    return 0 if not left else 1


if __name__ == "__main__":
    sys.exit(main())
