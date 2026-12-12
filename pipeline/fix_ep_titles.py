#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""fix_ep_titles.py —— 修「整季分集全叫剧名」的 NFO 标题

2026-12-12 用户反馈：「章节是不是现在都不解析呀，以前章节都有的」。

现场：`遮天 S01E189 - 2160p.nfo` 里 `<title>遮天</title>`，整季每一集都叫「遮天」，
客户端看起来就像分集标题丢了。根因是 tgpipe 写 NFO 时 TMDB 只回「第 189 集」这种
占位名，旧代码把占位名判空后 fallback 到**剧名**。

本工具只处理「显示名 == 剧名」这一类坏数据（实测 23053 集里 314 集，1.4%），
判据从 Emby 拿（快），改写只动 .nfo 的 <title>，不碰视频、不碰库行。

用法::
    python3 fix_ep_titles.py --dry        # 只看要改哪些
    python3 fix_ep_titles.py --apply      # 真改 + 通知 Emby 刷新
"""
import argparse
import json
import os
import re
import sys
import urllib.parse
import urllib.request
import xml.etree.ElementTree as ET

HERE = os.path.dirname(os.path.abspath(__file__))
if HERE not in sys.path:
    sys.path.insert(0, HERE)

import tgpipe as T  # noqa: E402  唯一出口：emby() / http_json / TMDB_API / TMDB_TK / HOST_MNT

CACHE = {}


def tmdb_ep_name(mid, season, ep):
    key = (mid, season)
    if key not in CACHE:
        d = T.http_json("%s/tv/%s/season/%d?language=zh-CN" % (T.TMDB_API, mid, season), T.TMDB_TK)
        if not isinstance(d, dict):
            d = {}
        CACHE[key] = {int(e.get("episode_number") or 0): (e.get("name") or "")
                      for e in (d.get("episodes") or []) if isinstance(e, dict)}
    return CACHE[key].get(int(ep), "")


def pick_title(series, mid, season, ep):
    """真名优先；TMDB 只给占位名时用「第 N 集」，绝不再写剧名。"""
    name = (tmdb_ep_name(mid, season, ep) or "").strip() if mid else ""
    if name and not re.fullmatch(r"(第\s*\d+\s*集|Episode\s*\d+|短片\s*\d+)", name):
        return name, "tmdb"
    return "第 %d 集" % int(ep), "placeholder"


def bad_episodes():
    """从 Emby 拉「显示名 == 剧名」的集（比遍历 VFS 读 NFO 快两个数量级）。"""
    out, start = [], 0
    while True:
        d = T.emby("/Items?Recursive=true&IncludeItemTypes=Episode"
                   "&Fields=SeriesName,IndexNumber,ParentIndexNumber,Path"
                   "&StartIndex=%d&Limit=500" % start) or {}
        items = d.get("Items") or []
        if not items:
            break
        for it in items:
            nm, sn = (it.get("Name") or "").strip(), (it.get("SeriesName") or "").strip()
            if sn and nm == sn:
                out.append(it)
        start += len(items)
        if len(items) < 500:
            break
    return out


def host_path(p):
    """Emby 给的容器口径 → 宿主机口径。"""
    return p.replace("/mnt/embytg", T.HOST_MNT, 1) if p.startswith("/mnt/embytg") else p


def rewrite_nfo(video_path, title):
    nfo = os.path.splitext(video_path)[0] + ".nfo"
    if not os.path.exists(nfo):
        return False, "没有 NFO"
    try:
        tree = ET.parse(nfo)
    except ET.ParseError as e:
        return False, "NFO 解析失败: %s" % str(e)[:40]
    root = tree.getroot()
    node = root.find("title")
    cur = (node.text or "").strip() if node is not None else ""
    # 2026-12-12：幂等。TMDB 本来就把某些集命名成剧名（剑来 / 民王 / 百年孤独 S02E08），
    # 这类条目会被 bad_episodes() 反复选中，之前每轮都重写+重刷一遍（实测连跑 3 轮
    # 每轮都报「改写 51 条」）。目标值已经是现值就直接跳过，不再制造假的改动量。
    if cur == title:
        return None, "已是目标值"
    if node is None:
        node = ET.SubElement(root, "title")
    node.text = title
    tree.write(nfo, encoding="utf-8", xml_declaration=True)
    return True, nfo


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--apply", action="store_true")
    ap.add_argument("--dry", action="store_true")
    ap.add_argument("--limit", type=int, default=0)
    a = ap.parse_args()
    dry = not a.apply

    eps = bad_episodes()
    if a.limit:
        eps = eps[:a.limit]
    print("# 显示名 = 剧名 的集：%d 条%s" % (len(eps), "（dry）" if dry else ""), flush=True)

    done = skipped = noop = 0
    todo_refresh = []
    for it in eps:
        p = it.get("Path") or ""
        m_dir = re.search(r"\{tmdb=(\d+)\}", p)
        m_ep = re.search(r"S(\d{1,2})E(\d{1,3})", os.path.basename(p), re.I)
        if not (m_dir and m_ep):
            skipped += 1
            print("  ? 缺锚点 %s" % p[-60:])
            continue
        mid, season, ep = m_dir.group(1), int(m_ep.group(1)), int(m_ep.group(2))
        title, src = pick_title(it.get("SeriesName"), mid, season, ep)
        if dry:
            done += 1
            if done <= 12 or src == "tmdb":
                print("  %s S%02dE%03d → %s [%s]（dry 未写）" % (
                    (it.get("SeriesName") or "")[:14], season, ep, title, src))
            continue
        ok, info = rewrite_nfo(host_path(p), title)
        if ok is None:                     # 已是目标值：不是坏数据，也不需要再刷 Emby
            noop += 1
            continue
        if not ok:
            skipped += 1
            print("  ! %s：%s" % (p[-50:], info))
            continue
        done += 1
        todo_refresh.append(it.get("Id"))
        if done <= 12 or src == "tmdb":
            print("  %s S%02dE%03d → %s [%s]" % ((it.get("SeriesName") or "")[:14], season, ep, title, src))

    print("# 改写 %d 条，跳过 %d 条，已是目标值 %d 条" % (done, skipped, noop), flush=True)

    if not dry and todo_refresh:
        okn = 0
        for iid in todo_refresh:
            if not iid:
                continue
            try:
                T.emby("/Items/%s/Refresh" % iid, method="POST",
                       body={"Recursive": False, "MetadataRefreshMode": "FullRefresh",
                             "ImageRefreshMode": "None",
                             # 2026-12-12 实测：不带 ReplaceAllMetadata 时 Emby **不重读 NFO**，
                             # 314 条只翻新了 161 条，剩下的显示名还是剧名（宝珠 S01E13）。
                             # 单独补带这个字段后立刻变成「宝珠求取盐号经营权」。
                             "ReplaceAllMetadata": True})
                okn += 1
            except Exception:                                   # noqa: BLE001
                pass
        print("# 已通知 Emby 刷新 %d/%d 条" % (okn, len(todo_refresh)))
    return 0


if __name__ == "__main__":
    sys.exit(main())
