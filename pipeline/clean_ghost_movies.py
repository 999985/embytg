#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""clean_ghost_movies.py —— 清掉 Emby 里「文件已不存在」的条目（幽灵电影 + 幽灵剧集）。

## 为什么需要（2026-11-24 日终实测）

`drop_old.py` 洗版删旧低画质时，④ 只查 `IncludeItemTypes=Episode`，**电影洗版后
Emby 的 Movie 条目不会被删**，累积成 227 条幽灵（点开播放失败）。而五账
（reconcile.py）只比 Episode，所以这个洞在全部体检里都是绿的。

`drop_old.py` 的 ④ 已在同日修好（Episode,Movie + 精确 Path），这个脚本负责
**清理存量**，并把「幽灵数」变成一个可每日复核的数字。

2026-12-08 补剧集：假 4K 改名（`fix_quality_labels.py` 把 2160p→SD）后，旧路径
的 Episode 条目变幽灵，而本脚本当时只枚举 Movie —— `fix_quality_labels` 打印的
「下一步：clean_ghost_movies --apply」对剧集是空转，C1 三方集合一直红 3 条。
现在 Movie + Episode 一起枚举，剧集多一道闸门（见判据 5）。

## 判据（四重确认 + 剧集第五重，删的是**库行**，绝不碰文件）

1. 该 Path 在 teldrive `files` 里没有 active 行
2. 该 Path **也不在回收站**（`status='trashed'` / `deleted_at` 非空）—— E412：
   目录被软删时子文件仍 active，只查 active 会把「可恢复」当成「已丢」
3. 该 Path 在挂载上 `os.path.exists()` 为 False
4. 只有 1+2+3 同时成立才算幽灵；删除走 `clean_dup_items.delete_items_by_id`
   （停容器 → 含 WAL 备份 → 只删 library.db 行 → 起容器 → 复核）
5. 剧集另加：同 (SeriesId, 季, 集) 必须已有一条**非幽灵**条目。改名场景里新条目
   先由 TargetedScan 建、要等 refresh 才可见；新条目没可见前删旧的 = 该集在 UI
   里彻底消失。没可见就留着，下一轮再清（可重复执行、幂等）。

**绝不用 `DELETE /Items/{id}`**：Emby 4.10 带 admin token 会级联删磁盘文件
（经 rclone 挂载 → teldrive 软删整个目录）。2026-12-07 22:07 就是这么一次
带走 21 个电影目录 + 29 个旧侧车的。

## 用法

```
python3 clean_ghost_movies.py --plan     # 只报告（默认）
python3 clean_ghost_movies.py --apply    # 执行删除，逐条复核
python3 clean_ghost_movies.py --plan --json
```
退出码：0 = 无幽灵或全部清干净；1 = 仍有幽灵（--plan 时正常，--apply 后为异常）。
"""
import argparse
import json
import os
import re
import subprocess
import sys
import time
import urllib.parse
import urllib.request

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
import embytg_conf as C                                          # noqa: E402

E = (C.cfg("emby_url", "http://127.0.0.1:8096") or "").rstrip("/")
T = C.cfg("emby_api_key") or C.cfg("emby_token") or ""
HOST = "/opt/embytg/mnt/embytg"
CONT = "/mnt/embytg"
MEDIA_RE = r"\.(mp4|mkv|mov|avi|ts|m2ts|iso|wmv|flv|rmvb|webm)$"
EP_RE = re.compile(r"[Ss](\d{1,2})[Ee](\d{1,4})")

Q_TD = r"""
with recursive root as (
  select id, name::text as name, parent_id from teldrive.files
   where status='active' and name in ('Movies','TV') and parent_id is null
),
tree as (
  select f.id, f.name::text as name, '/mnt/embytg/'||r.name||'/'||f.name::text as path
    from teldrive.files f join root r on f.parent_id=r.id where f.status='active'
  union all
  select f.id, f.name::text, t.path||'/'||f.name::text
    from teldrive.files f join tree t on f.parent_id=t.id where f.status='active'
)
select path from tree where lower(name) ~ '<RE>';
""".replace("<RE>", MEDIA_RE)


Q_TD_ALL = r"""
with recursive down as (
  select id, name::text as name, '/mnt/embytg/'||name::text as path
    from teldrive.files where parent_id is null and name in ('Movies','TV') and kind='folder'
  union all
  select f.id, f.name::text, d.path||'/'||f.name::text
    from teldrive.files f join down d on f.parent_id=d.id
)
select path from down where lower(name) ~ '<RE>';
""".replace("<RE>", MEDIA_RE)


def teldrive_trashed():
    """回收站里的路径（status=trashed / deleted_at 非空，含被软删的父目录）。

    E412：这些**不是幽灵**。文件还在 TG 里，只是目录被软删；把它们当幽灵删掉
    等于把「可恢复」变成「真丢」。判据必须把回收站算进「文件还在」。
    """
    p = subprocess.run(["docker", "exec", "-i", "teldrive-postgres", "psql",
                        "-U", "teldrive", "-d", "teldrive", "-At"],
                       input=Q_TD_ALL, capture_output=True, text=True, timeout=300)
    return set(x.strip() for x in p.stdout.splitlines() if x.strip())


def emby_media():
    """枚举 Movie + Episode。返回 (Id, Path, SeriesId, 季, 集, Type) 六元组。

    2026-12-08：原来只枚举 Movie —— 假 4K 改名后旧路径的 Episode 条目变幽灵，
    这个脚本看不见，`fix_quality_labels` 打印的「下一步」对剧集空转。
    """
    out, start = [], 0
    while True:
        u = ("%s/Items?Recursive=true&IncludeItemTypes=Movie,Episode"
             "&Fields=Path,SeriesId,ParentIndexNumber,IndexNumber,Type"
             "&Limit=500&StartIndex=%d&api_key=%s" % (E, start, T))
        with urllib.request.urlopen(u, timeout=180) as r:
            items = (json.load(r) or {}).get("Items") or []
        out += [(i["Id"], i.get("Path") or "", i.get("SeriesId") or "",
                 i.get("ParentIndexNumber"), i.get("IndexNumber"),
                 i.get("Type") or "") for i in items]
        start += len(items)
        if len(items) < 500:
            return out


def emby_movies():
    """旧名保留（回归测试/外部脚本还在用）。"""
    return emby_media()


def teldrive_media():
    p = subprocess.run(["docker", "exec", "-i", "teldrive-postgres", "psql",
                        "-U", "teldrive", "-d", "teldrive", "-At"],
                       input=Q_TD, capture_output=True, text=True, timeout=300)
    return set(x.strip() for x in p.stdout.splitlines() if x.strip())


def teldrive_movies():
    """旧名保留。"""
    return teldrive_media()


def host_of(path):
    return HOST + path[len(CONT):] if path.startswith(CONT) else path


def classify(em, td, trash, exists=os.path.exists, host_of=host_of):
    """把 Emby 条目分成 幽灵 / 回收站 / 存疑（纯函数，回归测试直接喂集合）。

    E412 的教训：只查 active 会把「目录被软删」的片子判成幽灵并删掉条目，
    而 Emby 的删除会级联删磁盘 —— 可恢复变成真丢。回收站必须先于 exists() 判断。

    行可以是 (Id, Path) 二元组（旧调用/测试）或 emby_media() 的六元组；
    返回的行统一裁成 (Id, Path)，第六个判据由 filter_episode_ghosts 单独做。
    """
    ghosts, unsafe, recycled = [], [], []
    for row in em:
        i, p = row[0], row[1]
        if not p or p in td:
            continue
        if p in trash:
            recycled.append((i, p))
        elif exists(host_of(p)):
            unsafe.append((i, p))
        else:
            ghosts.append((i, p))
    return ghosts, unsafe, recycled


def _series_visible_eps(series_id):
    """按 UI 同款查询（ParentId=剧）拿该剧「可见」的集路径：{(季, 集): [Path,...]}。

    关键：Emby 里 TargetedScan 刚建、还没 refresh 的条目**全局枚举能查到、剧集
    列表查不到**（SeriesPresentationUniqueKey 为空）。UI 看到的是后者，所以
    判「替身可见」必须用这条查询。
    """
    q = urllib.parse.urlencode({
        "ParentId": str(series_id), "Recursive": "true",
        "IncludeItemTypes": "Episode", "Fields": "Path,ParentIndexNumber,IndexNumber",
        "Limit": "20000", "api_key": T})
    with urllib.request.urlopen("%s/Items?%s" % (E, q), timeout=120) as r:
        items = (json.load(r) or {}).get("Items") or []
    out = {}
    for it in items:
        k = (it.get("ParentIndexNumber"), it.get("IndexNumber"))
        out.setdefault(k, []).append(it.get("Path") or "")
    return out


def filter_episode_ghosts(ghosts, em, td_paths=(), visible_eps=None):
    """剧集第五重确认（纯逻辑，网络查询可注入）。

    改名/洗版场景（2026-12-08 假 4K 2160p→SD）：新条目先由 TargetedScan 建、
    要等 refresh 才在**剧集列表**里可见。新条目可见前删旧的 = 该集在 UI 里消失。
    规则：
      a) 同目录同 SxxEyy 在 teldrive 里**没有**替代文件 → 真删了，条目可删；
      b) 有替代文件且已可见（列表里出现非幽灵 Path）→ 旧条目可删；
      c) 有替代文件但还不可见 → 留着，下一轮再清（幂等）。
    """
    visible_eps = visible_eps or _series_visible_eps
    ghost_paths = {p for _, p in ghosts}
    by_id = {row[0]: row for row in em if len(row) >= 6}
    td_by_ep = {}
    for p in td_paths:
        m = EP_RE.search(os.path.basename(p))
        if m:
            td_by_ep.setdefault((os.path.dirname(p), int(m.group(1)), int(m.group(2))), []).append(p)
    cache, deletable = {}, []
    for row in ghosts:
        meta = by_id.get(row[0])
        if not (meta and len(meta) >= 6 and meta[5] == "Episode" and meta[2]):
            deletable.append(row)
            continue
        m = EP_RE.search(os.path.basename(row[1]))
        if not m:
            deletable.append(row)
            continue
        key = (os.path.dirname(row[1]), int(m.group(1)), int(m.group(2)))
        if not td_by_ep.get(key):
            deletable.append(row)             # a) 没有替代文件：真没了
            continue
        sid = str(meta[2])
        if sid not in cache:
            cache[sid] = visible_eps(sid)
        paths = cache[sid].get((meta[3], meta[4])) or []
        if any(p and p not in ghost_paths for p in paths):
            deletable.append(row)             # b) 替身已可见
        # c) 否则留着，下一轮
    return deletable


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--apply", action="store_true")
    ap.add_argument("--json", dest="as_json", action="store_true")
    ap.add_argument("--path", action="append", default=[],
                    help="只处理这些路径（宿主或容器路径均可，可重复）—— 换字节车道用")
    a = ap.parse_args()

    if not os.path.ismount(HOST):
        print("mount 不可用，放弃（不猜）", file=sys.stderr)
        return 1

    em = emby_media()
    td = teldrive_media()
    trash = teldrive_trashed()
    ghosts, unsafe, recycled = classify(em, td, trash)
    raw_ghosts = list(ghosts)
    ghosts = filter_episode_ghosts(ghosts, em, td_paths=td)
    if a.path:
        # 换字节车道只清「刚被改掉的那个 HQ 路径」，不顺手清别人（并发车道也可能在飞）
        def _key(p):
            p = (p or "").rstrip("/")
            if p.startswith(CONT):
                return p[len(CONT):].lstrip("/")
            if p.startswith(HOST):
                return p[len(HOST):].lstrip("/")
            return p
        want = {_key(x) for x in a.path}
        ghosts = [g for g in ghosts if _key(g[1]) in want]
    wait_new = [g for g in raw_ghosts if g not in ghosts]

    if a.as_json:
        print(json.dumps({"emby": len(em), "teldrive": len(td),
                          "ghosts": [p for _, p in ghosts],
                          "wait_replacement": [p for _, p in wait_new],
                          "recycled": [p for _, p in recycled],
                          "unsafe": [p for _, p in unsafe]}, ensure_ascii=False))
    else:
        print("[%s] Emby=%d teldrive=%d 待清幽灵=%d 等新条目可见=%d 回收站(不删)=%d 存疑(盘上还在)=%d"
              % (time.strftime("%F %T"), len(em), len(td), len(ghosts),
                 len(wait_new), len(recycled), len(unsafe)))
        for _, p in ghosts[:10]:
            print("  GHOST", p)
        for _, p in wait_new[:5]:
            print("  WAIT ", p)
        for _, p in recycled[:5]:
            print("  TRASH", p)
        for _, p in unsafe[:5]:
            print("  SKIP ", p)

    if not a.apply or not ghosts:
        return 1 if ghosts else 0

    # 铁律：绝不用 DELETE /Items/{id} —— Emby 4.10 会级联把磁盘文件删掉
    # （经 rclone 挂载 → teldrive 软删整个目录）。E412：2026-12-07 22:07 一次
    # 带走 21 个电影目录 + 29 个旧侧车。只删 library.db 行，文件一个字节不碰。
    import clean_dup_items as CD
    res = CD.delete_items_by_id([i for i, _ in ghosts])
    print("库行删除：%s" % json.dumps(res, ensure_ascii=False))

    # 复核：重新枚举，仍未消失的算残留（等新条目可见的那批不算残留）
    em2 = emby_media()
    td2 = teldrive_media()
    g2, _, _ = classify(em2, td2, trash)
    left = filter_episode_ghosts(g2, em2, td_paths=td2)
    print("复核：残留幽灵 %d 条（另有 %d 条等新条目可见）" % (len(left), len(g2) - len(left)))
    return 0 if not left else 1


if __name__ == "__main__":
    sys.exit(main())
