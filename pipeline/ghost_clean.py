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

为什么不再「整轮攒够 20 条才动手」（2026-12-12）：
  那个阈值来自「删条目前要停一次容器」的年代（每次 ~40s，改名批量清才划算）。
  375af34 之后 1、2 两档都不停容器，于是阈值退化成「一条幽灵挂用户 UI 要等
  另外 19 条来陪」——单张点不开的卡可以挂几周。现在拆分：
    · API 删除 / 剧级 refresh：**任何条数当轮就清**（不停容器，代价 O(1) 次请求）；
    · 库行删除（父目录都没了，必须停容器）：仍攒批，`--min-db-stop` 控制（默认 20）。

用法：python3 ghost_clean.py [--apply] [--min 0] [--min-db-stop 20]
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


def plan_db_batch(need_db, min_stop):
    """库行删除要停一次容器 → 攒到 min_stop 条再停；不满就本轮先跳过。

    2026-12-12：这个阈值以前被误用在**所有**幽灵上（ghost_clean_cron.sh 的 N<20
    直接整轮退出），导致一条 API 就能删掉的单集幽灵要等 19 条陪跑。真正需要
    攒批的只有这一档（父目录都没了，Emby 要先删目录才能删条目）。
    """
    try:
        min_stop = int(min_stop)
    except (TypeError, ValueError):
        min_stop = 20
    if min_stop <= 0 or len(need_db) >= min_stop:
        return list(need_db), []
    return [], list(need_db)


def route_ghosts(deletable, by_id, api_fn=None, dir_exists=None):
    """把「判定可删」的幽灵分流：只有 Episode 走 API 删除。

    为什么区别对待（2026-12-12）：`DELETE /Items/{id}` 对 Episode 只删条目，
    对 **Movie 会级联软删文件**（E020 事故记录，也是「绝不用 API DELETE」这条
    铁律的来由）。幽灵的判据是「teldrive 无此文件 + 挂载点无此路径」，正常
    情况文件已经不在了、级联无物可删；但判据一旦被挂载抖动骗一次，电影就是
    真丢。电影/其它类型一律走「剧级 refresh」或「库行删除」（只删库行）这两档
    可逆路径。
    """
    api_fn = api_fn or api
    dir_exists = dir_exists or os.path.isdir
    api_ok, need_refresh, need_db = 0, {}, []
    for gid, path in deletable:
        row = by_id.get(gid) or ()
        is_ep = len(row) >= 6 and row[5] == "Episode"
        if is_ep:
            code, _ = api_fn("/Items/%s" % gid, method="DELETE")
            if code in (200, 204):
                api_ok += 1
                continue
        sid = row[2] if len(row) > 2 else ""
        if sid and dir_exists(series_dir_of(path)):
            need_refresh.setdefault(sid, []).append((gid, path))
        else:
            need_db.append(gid)
    return api_ok, need_refresh, need_db


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--apply", action="store_true")
    ap.add_argument("--min", type=int, default=0, help="少于 N 条不动手")
    ap.add_argument("--min-db-stop", type=int, default=20,
                    help="库行删除（停容器）攒够 N 条才做；API 删除/refresh 不受此限")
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
    api_ok, need_refresh, need_db = route_ghosts(deletable, by_id)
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
        db_now, db_defer = plan_db_batch(need_db, a.min_db_stop)
        if db_now:
            res = CD.delete_items_by_id(db_now)
            print("  库行删除（停一次容器）: %s" % json.dumps(res, ensure_ascii=False))
        if db_defer:
            print("  库行 %d 条 < %d，本轮不停容器（攒批；父目录已不在）: %s"
                  % (len(db_defer), a.min_db_stop,
                     ", ".join(str(i) for i in db_defer[:8])))
        deferred_ids = set(db_defer)
    else:
        deferred_ids = set()

    # 复核
    em2 = CG.emby_media()
    td2 = CG.teldrive_media()
    g2, _, _ = CG.classify(em2, td2, trash)
    left = CG.filter_episode_ghosts(g2, em2, td_paths=td2)
    deferred_paths = {(by_id.get(i) or ("", ""))[1] for i in deferred_ids}
    hard_left = [g for g in left if g[1] not in deferred_paths]
    print("复核：残留幽灵 %d 条（其中 %d 条是攒批待库行）"
          % (len(left), len(left) - len(hard_left)))
    for _, p in hard_left[:5]:
        print("   ✗", p[-90:])
    return 0 if not hard_left else 1


if __name__ == "__main__":
    sys.exit(main())
