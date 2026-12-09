#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""reconcile.py —— 五套账本的对账器（架构级，替代「出事再修」）

## 为什么需要它（这是今晚那串 bug 的共同根因）

这条链路上有 **5 套互相独立的账本**，靠「尽力而为的通知」串起来：

```
① Telegram 频道        字节真正存放的地方
② teldrive PG files    每个文件在哪几个 TG 分片（权威的"存在性"）
③ 挂载视图 (rclone)     文件看得见 / 读不读得出（可能假活）
④ tg.db resource_state 我们这一侧的处理状态（landed/scraped/emby + emby_item）
⑤ Emby library.db      用户实际能看到的条目
```

任何两本账之间出现裂缝，就是一类 bug：

| 裂缝 | 表现 | 今晚的实例 |
|---|---|---|
| ②有 ④无 | 挂在盘上、台账里没有 | 国家宝藏/我是歌手 2 部（用户在搜不到） |
| ②有 ⑤无 | 文件在、用户看不到 | 同上（Media/Updated 喂目录 204 但不建条目） |
| ②有 但读不出 | ffprobe 挂死 → 容器僵尸 | E028（rclone 无超时） |
| ④有 ⑤无 | 台账说入库了，Emby 里没有 | lib_reconcile 的 gaps 被当成「新片尾部」搪塞过去 |
| ④有 但 ③无 | 幽灵台账 | 改名/删除后没清 |

之前修的都是**单个裂缝**，所以修完一个还会长下一个。真正的修法只有两种：
**（a）让裂缝不可能出现（物理约束，如符号链接）；（b）每轮把 5 本账摊开做逐条对账。**
本脚本做（b）——它不猜、不解释、不"属正常尾部"，所有差异都出条目级清单。

## 与 lib_reconcile.py 的区别（重要）

`lib_reconcile.py` 只比**每库总条数**（td 文件数 vs Emby Episode 数）。总数相等也可能
错位（少 1 集多 1 集），而总数不等时它只会说「缺口 ≈ N 集」——正是这种"计数级"口径
让 2 个孤儿存在了很久却一直被解释成"新片/改名尾部"。本脚本是**条目级**：
每个 (库, 剧目录, 季, 集, 画质) 具体缺在哪一本账里，逐一列出。

## 用法

```
python3 reconcile.py                 # 只报（人类可读）
python3 reconcile.py --json          # 机器可读
python3 reconcile.py --repair        # 有界自动修（默认关）
python3 reconcile.py --repair --only series_missing_emby
python3 reconcile.py --lib 综艺      # 只看一个库
```

`--repair` 只做三件**可逆且有界**的事，绝不删数据：
1. `series_missing_emby` → 对该库发**一次** `POST /Items/{libItemId}/Refresh`
   （库级刷新是整库 ffprobe，很贵，所以每库每轮最多一次，且写 state 记住）
2. `episode_missing_emby` → 对该 Series 发 `POST /Items/{sid}/Refresh?Recursive=true`
3. 其余类别只报，不修（需要人判断或走专门的脚本）

结果同时写进 tg.db 的 `reconcile_gaps` 表（每轮重建），方便 SQL 直接查：
```
sqlite3 pipeline/tg.db "select kind,lib,count(*) from reconcile_gaps group by 1,2"
```
"""
import argparse
import fcntl
import json
import os
import re
import sqlite3
import subprocess
import sys
import time
import urllib.parse
import urllib.request
from collections import Counter, defaultdict

import embytg_conf as C
from integrity_contract import EmbyUnavailable, urlopen_retry

HERE = os.path.dirname(os.path.abspath(__file__))
TGDB = os.path.join(HERE, "tg.db")
STATE = os.path.join(HERE, "logs", "reconcile_state.json")
E = C.cfg("emby_url", "http://127.0.0.1:8096").rstrip("/")
T = C.cfg("emby_api_key") or C.cfg("emby_token") or ""
HDR = {"X-Emby-Token": T, "Content-Type": "application/json"}
PREFIX = "/mnt/embytg"          # Emby 容器内看到的挂载根
HOST_MNT = "/opt/embytg/mnt/embytg"   # 同一挂载在宿主机的路径
RC_ADDR = "127.0.0.1:5572"      # rclone mount 的 rc 端点（--rc --rc-addr）
SE = re.compile(r"[Ss](\d{1,2})[Ee](\d{1,4})")
VIDEO = (".mp4", ".mkv", ".m4v", ".avi", ".ts", ".mov")
# 2026-12-09：ghost_emby（Emby 有条目、teldrive 无文件）允许自动清索引行的最小年龄。
# 改名（relabel）在 Emby/台账上会先删旧行再重建，中间有秒级~分钟级的旧路径条目；
# 30 分钟窗口保证只清「真的清不掉的历史孤儿」，不抢在途改名。
GHOST_MIN=os.environ.get("RECONCILE_GHOST_MIN")
GHOST_MIN=float(GHOST_MIN) if GHOST_MIN else 10.0

DB = "teldrive-postgres"
DBU = "teldrive"
DBNAME = "teldrive"


# ---------------------------------------------------------------- 基础
def emby(path, method="GET", body=None, timeout=120):
    data = json.dumps(body).encode() if body is not None else None
    r = urllib.request.Request(E + path, method=method, headers=HDR, data=data)
    with urlopen_retry(r, timeout=timeout) as f:
        raw = f.read()
    return json.loads(raw) if raw.strip() else None


def psql(sql, timeout=600):
    r = subprocess.run(["docker", "exec", DB, "psql", "-U", DBU, "-d", DBNAME,
                        "-tAc", sql], capture_output=True, text=True, timeout=timeout)
    if r.returncode != 0:
        raise RuntimeError((r.stderr or "")[:200])
    return (r.stdout or "").strip()


def key_of(rel):
    """相对路径 → (lib, series_dir, season, ep, quality)。quality 取文件名末尾标记。"""
    if not rel:
        return None
    if rel.startswith("TV/"):
        rel = rel[3:]
    parts = rel.split("/")
    if len(parts) < 3:
        return None
    lib, sdir = parts[0], parts[1]
    name = parts[-1]
    if not name.lower().endswith(VIDEO):
        return None
    m = SE.search(name)
    if not m:
        return None
    q = ""
    qm = re.search(r"-\s*(\d{3,4}p)", name)
    if qm:
        q = qm.group(1)
    return (lib, sdir, int(m.group(1)), int(m.group(2)), q)


# ---------------------------------------------------------------- 三本账
def ledger_teldrive():
    """② teldrive PG：从根往下建路径，得到所有视频文件。

    2026-11-13 踩坑：第一版是「从文件往上拼」（join f.id = u.parent_id）。
    看着对，实测只拼出**裸文件名**——因为递归 CTE 里每行的起点是文件自己，
    "最深一层"并不等于"到根的那条链"，distinct on (id) ... lvl desc 选出来的
    仍是 lvl 0。改成**从根往下**（parent_id is null 的顶层文件夹 → 逐层拼子项），
    路径唯一且不会歧义。改完实测 17,427 个视频文件。
    """
    sql = ("with recursive down as ("
           " select id, name::text as path from files"
           " where parent_id is null and kind='folder' and deleted_at is null"
           " union all"
           " select f.id, d.path || '/' || f.name::text from files f"
           " join down d on f.parent_id = d.id where f.deleted_at is null)"
           " select path from down where path ~* '\\.(mp4|mkv|m4v|avi|ts|mov)$'")
    out = {}
    for rel in psql(sql).splitlines():
        rel = rel.strip()
        if not rel:
            continue
        k = key_of(rel)
        if k:
            out.setdefault(k, []).append(rel)
    return out


def nfo_tree():
    """teldrive 文件树里所有 `*.nfo` 侧车的相对路径集合。

    2026-11-24：`no_nfo` 判据原来是 `bool(scraped_at)`，而 scraped_at 只是
    「刮削步骤跑过」的记账，不等于侧车真的落了盘。实测 国产剧/新网球王子 U-17世界杯篇
    S01E13 09:33 入库、scraped_at 有值、盘上没有 .nfo，reconcile 一路报「差异 0」，
    直到 16:45 巡检的 post_ingest 抽样才发现（滞后 7h）。

    这里直接查 teldrive 自己的文件表：一次 PG 递归查询（5.1 万行 ≈2s），
    不碰 FUSE（rclone 挂起时不会把对账拖进 D 状态），查完是集合查表 O(1)。
    """
    sql = ("with recursive down as ("
           " select id, name::text as path from files"
           " where parent_id is null and kind='folder' and deleted_at is null"
           " union all"
           " select f.id, d.path || '/' || f.name::text from files f"
           " join down d on f.parent_id = d.id where f.deleted_at is null)"
           " select path from down where lower(path) like '%.nfo'")
    return {p.strip() for p in psql(sql).splitlines() if p.strip()}


def ledger_tgdb():
    """④ tg.db resource_state：我们这一侧的处理状态。"""
    out = {}
    con = sqlite3.connect("file:%s?mode=ro" % TGDB, uri=True, timeout=60)
    for rel, stage, emby_at, emby_item, scraped_at, landed_at in con.execute(
            "select rel,stage,emby_at,emby_item,scraped_at,landed_at "
            "from resource_state where rel is not null"):
        k = key_of(rel)
        if not k:
            continue
        out[k] = {"rel": rel, "stage": stage or "", "emby_at": emby_at or 0,
                  "emby_item": emby_item or "",
                  "has_nfo": bool(scraped_at), "landed_at": landed_at or 0}
    con.close()
    return out


def ledger_emby():
    """⑤ Emby：Series（按 tmdb）+ Episode（按 Path）。

    返回 (series, eps, eps_all)：
      eps     —— 按 key 去重（五账计数用，同 Path 多条只算 1）
      eps_all —— 每条 Emby 行都留一件（dup_path / dup_file 护栏用）
    2026-11-22：原先只返回去重后的 eps，导致下面按 Path 归组的判据永远只看到 1 条，
    dup_path 形同死代码（11 组同 Path 重复时对账仍报「差异 0」）。
    """
    series, eps, eps_all = {}, {}, []
    d = emby("/Items?Recursive=true&IncludeItemTypes=Series&Limit=100000"
             "&Fields=ProviderIds,Path,Name") or {}
    for i in d.get("Items") or []:
        tm = (i.get("ProviderIds") or {}).get("Tmdb")
        series[i["Id"]] = {"tmdb": str(tm) if tm else "", "name": i.get("Name"),
                           "path": i.get("Path") or ""}
    # 2026-12-09（A21）：扫描期分页两种病，都会把「五账差异」判错：
    #   ① 重复页 —— 同一个 Id 出现在两页里（reconcile.log 实测 166801,166801、
    #      195561,195561 等 15 组），dup_path 报「同 Path 有 2 个条目」其实是 1 条；
    #   ② 漏页 —— 扫描增删条目把 offset 顶掉，某集整轮消失 → 假 episode_missing_emby
    #      → 有界修补再送扫 → Emby 新建瞬时重复条目 → 下一轮又 dup_path（自激）。
    # 修法：固定排序（新条目 DateCreated 更大，只往尾部追加，offset 不再被顶动）
    #      + 按 Id 去重；一遍不齐再补一遍并集（全库 ≈5 次 HTTP，代价可忽略）。
    seen = set()
    total = 0
    extra = 0
    for _p in range(2):
        start = 0
        while True:
            d = emby("/Items?Recursive=true&IncludeItemTypes=Episode&StartIndex=%d"
                     "&Limit=5000&SortBy=DateCreated&SortOrder=Ascending"
                     "&Fields=Path,SeriesId,ParentIndexNumber,IndexNumber,Size"
                     % start) or {}
            its = d.get("Items") or []
            if not its:
                break
            total = max(total, int(d.get("TotalRecordCount") or 0))
            for i in its:
                if i["Id"] in seen:
                    continue                 # 重复页：同一 Id 只算一次
                seen.add(i["Id"])
                raw = i.get("Path") or ""
                k = key_of(raw.replace("/mnt/embytg/TV/", "TV/", 1))
                if k:
                    eps[k] = {"id": i["Id"], "series_id": i.get("SeriesId")}
                    eps_all.append({"Id": i["Id"], "Path": raw, "key": k,
                                    "Size": i.get("Size")})
                    if _p:
                        extra += 1               # 第二遍才补到的（第一遍漏页）
            start += len(its)
            if start >= (d.get("TotalRecordCount") or 0):
                break
        if len(seen) >= total:               # 一遍就齐 → 不做第二遍
            break
    if extra:
        print("  · 集枚举补漏 %d 条（扫描期分页漏页，第二遍补齐）" % extra)
    return series, eps, eps_all


def series_tmdb_index(series):
    idx = {}
    for sid, s in series.items():
        if s["tmdb"]:
            idx.setdefault(s["tmdb"], sid)
    return idx


def series_path_index(series):
    """Emby Series 的目录名 → id 索引。

    目录名（`<剧名> (<年>) {tmdb=<id>}`）才是「这部剧在库里有没有条目」的真实判据；
    tmdb 只是 ProviderIds，可能被 Emby 按真实 TMDB 纠正成另一个 id（E236）。
    """
    idx = {}
    for sid, s in series.items():
        p = (s.get("path") or "").rstrip("/")
        if p:
            idx[os.path.basename(p)] = sid
    return idx


# ---------------------------------------------------------------- 对账
LIBDB = os.environ.get("EMBYTG_LIBDB",
                       "/var/lib/docker/volumes/embytg_embydata/_data/data/library.db")


def orphan_episodes():
    """A23：SeriesPresentationUniqueKey 为空的 Episode 行（Show 视图看不见）。

    2026-12-09：Series 重建（改名 / 年份修正 / 幽灵 Series 清理）后，旧 Episode 行的
    SPUK 没回填 → Emby 的 `/Shows/{id}/Episodes` 不返回它们；实测 97 集 / 17 部
    （偶像活动Stars 50 集只返回 3，用户侧就是「这剧缺集」）。五账按 Path 对账
    完全看不见这种「行在、Path 对、但没挂到任何剧下」的状态，必须单独读
    library.db 才抓得到。判据只读，不动任何数据。

    返回 [{"id", "path", "key"}]；path 是相对挂载根的 rel（与 gap.path 同口径）。
    """
    if not os.path.exists(LIBDB):
        return []
    con = sqlite3.connect("file:%s?mode=ro" % LIBDB, uri=True, timeout=15)
    try:
        rows = con.execute(
            "select Id, Path from MediaItems where type=8 "
            "and (SeriesPresentationUniqueKey is null or SeriesPresentationUniqueKey='') "
            "and Path is not null and (Path like '%.mp4' or Path like '%.mkv')").fetchall()
    finally:
        con.close()
    out = []
    for iid, path in rows:
        rel = (path or "").replace(PREFIX + "/", "", 1)
        out.append({"id": str(iid), "path": rel, "key": key_of(rel)})
    return out


def reconcile(lib_filter=None):
    td = ledger_teldrive()
    tg = ledger_tgdb()
    series, eps, eps_all = ledger_emby()
    by_tmdb = series_tmdb_index(series)

    gaps = []

    def add(kind, key, detail, path="", extra=None):
        if lib_filter and key and key[0] != lib_filter:
            return
        g = {"kind": kind,
             "lib": key[0] if key else "",
             "series": key[1] if key else "",
             "season": key[2] if key else None,
             "ep": key[3] if key else None,
             "quality": key[4] if key else "",
             "detail": detail, "path": path}
        if extra:
            g.update(extra)          # 只在本进程内用（如 ghost 的 td_rel），不落库
        gaps.append(g)

    # 0) 重复体检：同 Path 多条目 / 同集多文件（E115、E128 的护栏）
    #    只记 gaps，不影响五账计数；出现即说明扫描并发或重传又发生了。
    #    必须用 eps_all（每条 Emby 行一件）：eps 按 key 去重，用它归组永远只有 1 条。
    _by_path = {}
    for it in eps_all:
        _by_path.setdefault(it.get("Path") or "", []).append(it)
    for _p, _its in _by_path.items():
        if _p and len(_its) > 1:
            k0 = _its[0].get("key") or ("", "", None, None, "")
            gaps.append({"kind": "dup_path",
                         "lib": k0[0], "series": k0[1],
                         "season": k0[2], "ep": k0[3],
                         "quality": k0[4],
                         "detail": "同 Path 有 %d 个条目：%s" %
                                   (len(_its), ",".join(str(x.get("Id")) for x in _its)),
                         "path": _p})
    _by_ep = {}
    for it in eps_all:
        _by_ep.setdefault(it.get("key"), []).append(it)
    for k, _its in _by_ep.items():
        _sz = {it.get("Size") for it in _its}
        if (len({it.get("Path") for it in _its}) > 1
                and _sz and None not in _sz and len(_sz) == 1):
            gaps.append({"kind": "dup_file", "lib": k[0], "series": k[1],
                         "season": k[2], "ep": k[3], "quality": k[4],
                         "detail": "同一集落了 %d 个不同文件，字节相同" % len(_its),
                         "path": ""})

    # 0.5) A23 孤儿 Episode：SPUK 为空 → Show 视图看不见（type=8，读 library.db）
    #      这一类差异在任何一本「按 Path」的账里都不存在，只能单独查。
    for _o in orphan_episodes():
        _k = _o["key"] or ("", "", None, None, "")
        if lib_filter and _k[0] != lib_filter:
            continue
        gaps.append({"kind": "orphan_episode", "lib": _k[0], "series": _k[1],
                     "season": _k[2], "ep": _k[3], "quality": _k[4],
                     "detail": "SeriesPresentationUniqueKey 为空，Show 视图不可见（Id=%s）"
                               % _o["id"],
                     "path": _o["path"]})

    # 1) teldrive 有、tg.db 无 → 台账缺口
    for k in td:
        if k not in tg:
            add("unregistered", k, "teldrive 有文件但 tg.db 无记录")
    # 2) tg.db 有、teldrive 无 → 幽灵台账
    for k in tg:
        if k not in td:
            add("ghost_ledger", k, "tg.db 有记录但 teldrive 无文件")
    # 3) 文件在、Emby 无 Episode → 用户看不到
    for k in td:
        if k not in eps:
            add("episode_missing_emby", k,
                "文件在但 Emby 无 Episode（Series %s）"
                % ("存在" if _series_of(k) else "缺失"),
                PREFIX + "/" + (td[k][0] if td[k] else ""))
    # 4) Emby 有 Episode、teldrive 无 → 幽灵条目
    #    2026-12-09：必须带 path —— 幽灵条目唯一的修法是「按路径删索引行」，
    #    没有 path 就永远只能报不能修（C1 三方集合因此恒红）。用 eps_all 逐行取 Path，
    #    按路径去重（同 Path 多条目本来就是另一个 gap：dup_path）。
    _ghost_seen = set()
    # 同一集（忽略画质）现在真实在 teldrive 的 rel：删掉旧画质条目后要立刻送扫它，
    # 否则用户会从「点开播不了」变成「这一集没了」，得等下一轮 episode_missing_emby
    # 才补回来（2026-12-09 实测：清 20 条幽灵后 n_missing_emby 0 → 17）。
    _td_by_ep = {}
    for _k, _v in td.items():
        _td_by_ep.setdefault((_k[0], _k[1], _k[2], _k[3]), _v[0] if _v else "")
    for _it in eps_all:
        k = _it.get("key")
        if not k or k in td:
            continue
        _pth = _it.get("Path") or ""
        if _pth in _ghost_seen:
            continue                  # 同 Path 多条目由 dup_path 单独报，这里只报一次
        _ghost_seen.add(_pth)
        _real = _td_by_ep.get((k[0], k[1], k[2], k[3])) or ""
        add("ghost_emby", k, "Emby 有条目但 teldrive 无文件", _pth,
            {"td_rel": PREFIX + "/" + _real if _real else ""})
    # 5) 缺 NFO
    for k, v in tg.items():
        if not v["has_nfo"]:
            add("no_nfo", k, "tg.db scraped_at 为空")

    # 5b) 侧车真实性（2026-11-24）：scraped_at 有值 ≠ `.nfo` 真的在文件树上
    #     5) 只信记账时间戳，而时间戳可能先写、侧车没落盘（S01E13 就是这样藏了 7 小时）。
    #     窗口内（默认 168h，RECONCILE_NFO_WINDOW_H）最近入库的集逐个查 teldrive 树，
    #     成本 = 一次 PG 查询 + O(窗口内条数) 的集合查表，与库大小无关。
    _win = float(os.environ.get("RECONCILE_NFO_WINDOW_H", "168"))
    _cut = time.time() - _win * 3600
    _recent = [(k, v) for k, v in tg.items()
               if v["has_nfo"] and float(v.get("landed_at") or 0) >= _cut]
    if _recent:
        try:
            _nfos = nfo_tree()
        except Exception as e:                              # noqa: BLE001
            _nfos = None
            print("  ! NFO 侧车核对跳过（teldrive 查询失败：%s）" % str(e)[:60],
                  file=sys.stderr)
        if _nfos is not None:
            for k, v in _recent:
                # rel 与 teldrive 树同为 "TV/<lib>/..."（ledger_teldrive 只在 key_of 里剥 TV/）
                if os.path.splitext(v["rel"])[0] + ".nfo" not in _nfos:
                    add("no_nfo", k, "侧车 .nfo 不在 teldrive 文件树"
                                     "（scraped_at 有值但盘上没有）")

    # 6) 整剧级：挂载目录存在、Emby 无 Series
    # 2026-11-30（E236）：判据从「tmdb 在 Emby 索引里」改成「有没有 Series 指向这个目录」。
    #   TODB 对同一部剧可能有多个条目、各带不同 tmdb（法证先锋：254090 与 4114），
    #   Emby 按真实 TMDB 落 ProviderIds，于是「目录 tmdb」与「Emby tmdb」合法地不一致。
    #   旧判据把它当成缺剧，永久误报，--repair 每 6 小时对该库发一次库级 refresh ——
    #   整库 ffprobe，纯烧时间。真实判据只有一条：这个目录有没有对应的 Emby Series。
    by_path = series_path_index(series)
    sdirs = {}
    for k in td:
        m = re.search(r"\{tmdb=(\d+)\}", k[1])
        sdirs.setdefault(k[1], (k[0], m.group(1) if m else ""))
    for sdir, (lib, tmdb) in sorted(sdirs.items()):
        if lib_filter and lib != lib_filter:
            continue
        if not tmdb:
            continue
        if sdir in by_path:
            continue
        if tmdb not in by_tmdb:
            smp = ""
            for _k, _v in td.items():
                if _k[1] == sdir and _v:
                    smp = PREFIX + "/" + _v[0]
                    break
            gaps.append({"kind": "series_missing_emby", "lib": lib, "series": sdir,
                         "season": None, "ep": None, "quality": "",
                         "detail": "tmdb=%s 在 Emby 无 Series（用户搜不到）" % tmdb,
                         "path": smp})
    return gaps, {"teldrive": len(td), "tgdb": len(tg), "emby_eps": len(eps),
                  "emby_series": len(series)}


def _series_of(key):
    return key[1] if key else ""


# ---------------------------------------------------------------- 修补
def load_state():
    try:
        return json.load(open(STATE, encoding="utf-8"))
    except Exception:                                       # noqa: BLE001
        return {}


def save_state(st):
    """合并写：并发实例各自只更新自己的键，不互相覆盖。

    2026-11-16：本文件的状态从「只有 repair 冷却」变成「repair 冷却 + gaps_seen」。
    两个进程（systemd timer 的 --repair 与手工 --json）会同时读改写同一个 JSON，
    整体覆盖会让对方的键凭空消失（repair 冷却丢了 = 同一剧每 15min 被刷一次；
    gaps_seen 丢了 = 差异年龄永远从 0 开始，孤儿永远长不大）。
    """
    cur = load_state()
    cur.update(st or {})
    os.makedirs(os.path.dirname(STATE), exist_ok=True)
    tmp = STATE + ".tmp.%d" % os.getpid()
    json.dump(cur, open(tmp, "w", encoding="utf-8"), ensure_ascii=False)
    os.replace(tmp, STATE)


def annotate_ages(gaps):
    """给每条差异算「已经存在多久」（age_min），首次发现时间持久化。

    为什么需要（2026-11-16 自醒）：五账对账每 15min 跑一次，但「差异存在」与
    「差异卡住」是两件事 —— 上传刚完成、tg.db 还没写台账的那 1~2 分钟里，
    unregistered 也是 True（实测 09:03 报 1 条，09:04 自动消失）。没有年龄，
    下游只能二选一：全部忽略（真孤儿被漏掉，E035 就是这么漏了几天）或全部当
    阻塞（每 15min 一次假报警 → 告警疲劳）。**年龄是唯一能分开两者的判据。**

    首次发现时间记在 logs/reconcile_state.json 的 gaps_seen；差异消失即删除，
    重现时重新计时（不继承旧年龄，避免「修好了又坏」被算成一次长期故障）。
    20 万集时这个字典也只保留最老的 2000 条，防止无界增长。
    """
    st = load_state()
    seen_all = st.get("gaps_seen") or {}
    now = time.time()
    seen_now = {}
    for g in gaps:
        key = "%s|%s|%s|%s|%s|%s" % (g["kind"], g["lib"], g["series"],
                                     g["season"], g["ep"], g["quality"])
        first = min(float(seen_all.get(key) or now), now)
        seen_now[key] = first
        g["age_min"] = round((now - first) / 60.0, 1)
    if len(seen_now) > 2000:
        keep = sorted(seen_now.items(), key=lambda kv: kv[1])[:2000]
        seen_now = dict(keep)
    st["gaps_seen"] = seen_now
    save_state(st)
    return gaps


def _vfs_forget(dir_rel, timeout=15):
    """让 rclone mount 丢掉某个目录的缓存条目。失败只留痕，不影响对账。

    2026-11-18（E178）：S01E02 的字节和 teldrive 记录都在（files.active、16:06 建），
    挂载却一直不列它 → ScanPath 报 PathNotFound、Emby 永远建不出条目，
    reconcile 只能报「文件在但 Emby 无 Episode」。实测 `vfs/refresh` 返回 OK 仍不列，
    `vfs/forget` + 重新 readdir 才立刻出现（rclone 的 DirCache 对已缓存的目录
    不会因 refresh 失效）。所以「看不见 ≠ 没有」，先清缓存再判。
    """
    try:
        r = subprocess.run(["rclone", "rc", "vfs/forget", "dir=" + dir_rel,
                            "--rc-addr", RC_ADDR],
                           capture_output=True, text=True, timeout=timeout)
        return r.returncode == 0
    except Exception:                                          # noqa: BLE001
        return False


def heal_mount_cache(paths, limit=20, _exists=None, _forget=None, _sleep=None):
    """挂载看不见的文件 → 清父目录 VFS 缓存再确认。返回 (可见路径, 缓存自愈条数)。

    paths 是 Emby 容器内路径（/mnt/embytg/...）。注入 _exists/_forget/_sleep 便于测试。
    """
    exists = _exists or os.path.exists
    forget = _forget or _vfs_forget
    sleep = _sleep or time.sleep
    visible, healed, checked = [], 0, 0

    def host(p):
        return HOST_MNT + p[len(PREFIX):] if p.startswith(PREFIX) else p

    for p in paths:
        if checked >= limit:
            break
        if exists(host(p)):
            visible.append(p)                    # 本来就可见，交给 ScanPath 即可
            continue
        checked += 1
        d = os.path.dirname(p)
        if not forget(d[len(PREFIX):].lstrip("/") if d.startswith(PREFIX) else d):
            continue
        sleep(1.0)
        if exists(host(p)):
            visible.append(p)
            healed += 1
    return visible, healed


def dup_clean_candidates(gaps, st, now, cool, min_age_min=30):
    """本轮可清的 dup_path 组：冷却按 **路径** 记，不是全局一个键。

    2026-11-30（E241）：原来用全局 `dup_path_clean` + 12h 冷却，后果是「清过一次之后，
    新冒出来的同 Path 重复最多要挂 12 小时」。实测 08:53 手工清过一组，
    09:31 新建的重复组（同志亦凡人 S02E03：177467/168645）到 10:00 仍 age 36min 未愈，
    status_now 一直报条目级差异 —— 自愈代码在，但被一个与路径无关的冷却键挡住。
    现在每路径一个键：同一路径不会每 15 分钟反复停 Emby，但不同路径的重复立刻能清。
    """
    out = []
    for g in gaps:
        if g.get("kind") != "dup_path" or not g.get("path"):
            continue
        if float(g.get("age_min") or 0) < min_age_min:
            continue
        if now - float(st.get("dup_path:" + g["path"]) or 0) < cool:
            continue
        out.append(g)
    return out


def repair(gaps, only=None, cooldown_h=12):
    """只做有界、可逆的修补。每库/每剧每 cooldown_h 小时最多一次。"""
    st = load_state()
    now = time.time()
    cool = cooldown_h * 3600
    done = Counter()

    def allow(k):
        last = float(st.get(k) or 0)
        if now - last < cool:
            return False
        st[k] = now
        return True

    # 2026-11-13（E036）：优先 TargetedScan 的 /Library/ScanPath —— 它是 O(1) 的，
    # 能自建 Series/Season/Episode。只有在插件不可用或 ScanPath 失败时才退回库级刷新
    # （库级刷新 = 整库递归 ffprobe，综艺库 865 集要十几分钟，20 万集时代不可接受）。
    import emby_scan
    _scanpath_ok = emby_scan.have_scanpath()

    if _scanpath_ok and (not only or "series_missing_emby" in only):
        # 冷却：同一条路径 6 小时内只试一次。挂进短周期（15 分钟）后，没有冷却
        # 就会对"扫不出来的路径"每 15 分钟重试一次，白白制造 Emby 元数据刷新风暴。
        todo = [g for g in gaps if g["kind"] == "series_missing_emby" and g.get("path")
                and allow("scanpath:" + g["path"])]
        if todo:
            r = emby_scan.scan_paths([g["path"] for g in todo])
            print("  ✓ ScanPath 建剧 %d 条：Created=%d Failed=%d"
                  % (len(todo), r.get("Created", 0), r.get("Failed", 0)))
            for k in ("Created", "Refreshed"):
                done["series_missing_emby"] += r.get(k, 0)
            if r.get("Created") or r.get("Refreshed"):
                pass
            # 只要有建成的，就不再触发库级刷新
            if r.get("Created") or r.get("Refreshed"):
                only = (only or []) + ["__skip_library_refresh__"]

    libs = set() if "__skip_library_refresh__" in (only or []) else \
        {g["lib"] for g in gaps if g["kind"] == "series_missing_emby"}
    if libs and (not only or "series_missing_emby" in only):
        vfs = emby("/Library/VirtualFolders") or []
        lib_id = {v.get("Name"): (v.get("ItemId") or v.get("Id")) for v in vfs}
        for lib in sorted(libs):
            iid = lib_id.get(lib)
            if not iid:
                print("  ! 找不到库 %s 的 ItemId" % lib)
                continue
            if not allow("series_missing_emby:%s" % lib):
                print("  · 库 %s 在冷却期内，跳过（避免反复整库 ffprobe）" % lib)
                continue
            try:
                # E115-fallback：只有 ScanPath 对该剧路径回 PathNotFound（插件不认识它，
                # 库里连 Series 都没有）时才会走到这里 —— 此时不存在「同一条目被
                # TargetedScan 并发创建」的可能，库级刷新是唯一建剧退路，且有 6h 冷却。
                emby("/Items/%s/Refresh?Recursive=true&MetadataRefreshMode=Default" % iid,
                     "POST")
                print("  ✓ 已对库 %s 发一次库级 Refresh（建新 Series 用）" % lib)
                done["series_missing_emby"] += 1
            except Exception as e:                          # noqa: BLE001
                print("  ✗ 库 %s 刷新失败：%s" % (lib, str(e)[:60]))

    if _scanpath_ok and (not only or "episode_missing_emby" in only):
        todo = [g for g in gaps if g["kind"] == "episode_missing_emby" and g.get("path")
                and allow("scanpath:" + g["path"])]
        if todo:
            # 先确认「挂载真的看不见」——rclone DirCache 会把刚上传的文件藏起来（E178），
            # 不先清缓存就 ScanPath，插件只会回 PathNotFound，条目永远建不出来。
            _vis, _healed = heal_mount_cache([g["path"] for g in todo])
            if _healed:
                print("  ✓ 挂载目录缓存自愈 %d 条（vfs/forget 后可见）" % _healed)
                done["mount_cache_heal"] += _healed
                todo = [g for g in todo if g["path"] in _vis]
            r = emby_scan.scan_paths([g["path"] for g in todo][:200])
            print("  ✓ ScanPath 补集 %d 条：Created=%d Refreshed=%d Failed=%d"
                  % (len(todo), r.get("Created", 0), r.get("Refreshed", 0),
                     r.get("Failed", 0)))
            done["episode_missing_emby"] += r.get("Created", 0) + r.get("Refreshed", 0)
            only = (only or []) + ["__skip_series_refresh__"]

    if _scanpath_ok and (not only or "orphan_episode" in only):
        # A23：SPUK 为空的孤儿集 —— TargetedScan 按 Path 命中已有行，会回填
        # ParentId / SeriesPresentationUniqueKey（实测 97 集全部归零）。
        # 绝不用 Series 级 Refresh：它重新枚举季目录，会造重复条目（M18）。
        todo = [g for g in gaps if g["kind"] == "orphan_episode" and g.get("path")
                and allow("scanpath:" + g["path"])]
        if todo:
            r = emby_scan.scan_paths([PREFIX + "/" + g["path"] for g in todo][:200])
            print("  ✓ ScanPath 回填孤儿集 %d 条：Refreshed=%d Failed=%d"
                  % (len(todo), r.get("Refreshed", 0), r.get("Failed", 0)))
            done["orphan_episode"] += r.get("Refreshed", 0) + r.get("Created", 0)

    # E115（2026-11-22 夜，第四处漏口）：插件可用时**绝不**再用 Series 级 Recursive=true。
    # 这条兜底原来写成 `if not only or (...)`：--repair 全量模式（systemd 每 15 分钟跑）
    # 的 only 恒为 None，于是即便 ScanPath 这条路刚跑过（todo 为空 = 该路径在 6h 冷却里），
    # 也会对 episode_missing_emby 的剧发 Refresh?Recursive=true —— 它重新枚举季目录插条目，
    # 与并发的 TargetedScan 在同秒各建一条（实测 171822/171823 等 8 组同 Path 双条目，
    # 创建时刻 guard 文件无记录，11 秒后才被 ScanPath 判 Refreshed）。
    # 只有插件不可用时才允许它当建条目退路。
    if not _scanpath_ok and (not only or ("episode_missing_emby" in only
                                         and "__skip_series_refresh__" not in only)):
        sids = defaultdict(set)
        for g in gaps:
            if g["kind"] != "episode_missing_emby":
                continue
            m = re.search(r"\{tmdb=(\d+)\}", g["series"])
            if not m:
                continue
            sid = series_id_by_tmdb(m.group(1))
            if sid:
                sids[sid].add(g["series"])
        for sid, names in list(sids.items())[:50]:
            if not allow("series_refresh:%s" % sid):
                continue
            try:
                emby("/Items/%s/Refresh?Recursive=true&MetadataRefreshMode=Default" % sid,
                     "POST")
                done["episode_missing_emby"] += 1
            except Exception:                               # noqa: BLE001
                pass

    # dup_path（同 Path 多条目）自愈（2026-11-24）：原先 --repair 只覆盖
    # series_missing_emby / episode_missing_emby，dup_path 没有任何自动修的路，
    # 于是库里只要留着一组历史重复（例：11-18 的同志亦凡人 S02E03，两条同秒创建、
    # 同 Size），status_now 就永远挂「条目级 1 条超 30min 未愈」——它不是真裂缝，
    # 是没人擦的索引瑕疵，红线却一直是红的。
    # 有界：只动「已存在 ≥30 分钟」的组（正在写入的扫描不抢），每次最多 50 组，
    # 与其它类共用 cooldown；清理走 library.db 行删除（不碰文件、不走 API DELETE）。
    if not only or "dup_path" in only:
        todo = dup_clean_candidates(gaps, st, now, cool)
        if todo:
            for _g in todo:
                st["dup_path:" + _g["path"]] = now
            try:
                import clean_dup_items as _cdi
                r = _cdi.apply_for_paths([g["path"] for g in todo][:50])
                done["dup_path"] += int(r.get("items_deleted") or 0)
                print("  ✓ 同 Path 重复清理：%d 组 / 删 %s 行 / 剩余 %s 组%s"
                      % (len(todo), r.get("items_deleted"), r.get("left"),
                         "（备份 %s）" % r["backup"] if r.get("backup") else
                         "（%s）" % r.get("skipped", "")))
            except Exception as e:                          # noqa: BLE001
                print("  ✗ 同 Path 重复清理失败：%s" % str(e)[:120])

    # ghost_emby 自愈（2026-12-09）：Emby 有条目、teldrive 无文件 —— 这种条目在库里
    # 点开播不了、搜索结果里还占位，而且以前**只报不修**：C1「三方集合」因此可以
    # 永久是红的（实测 2026-12-09 三更雪 S01E02 的 2160p 旧路径，就是 relabel 改名
    # 那次 subprocess 半途崩掉留下的残渣，autofix 连报两轮「复核仍红」）。
    #
    # 判据（三证齐全才动手，宁可不修也不误删）：
    #   ① 该路径首次被看见为幽灵 ≥ GHOST_MIN（默认 10 分钟）—— 改名+送扫是秒级，
    #      10 分钟足够；relabel 一轮持续几小时，窗口太长会让库里一直挂着重复条目；
    #   ② teldrive 文件树里没有这个 key（gap 的定义）；
    #   ③ 挂载上也看不见这个文件（先给一次 VFS 缓存自愈的机会，
    #      看见就说明只是缓存滞后 → 改走 episode_missing_emby 的建条目路径）。
    # 动作只删 Emby 索引行（emby_scan.delete_items_by_path 按路径删条目），
    # 不碰任何媒体文件；文件早就不在了，不存在「API DELETE 级联删文件」的面。
    # 有界：每轮最多 60 条（relabel 存量期实测流入 ~100/h，20 条/轮追不上）、
    # 每路径 12h 冷却。
    if not only or "ghost_emby" in only:
        # 年龄判据用**本函数自己的持久账**（ghost_first_seen），不用 gap.age_min：
        # annotate_ages 每轮把 gaps_seen 整体替换成「本轮还在的差异」，而 Emby 的
        # /Items 分页在扫描中会漏页 → 幽灵条目会消失一轮又出现，age 永远归 0，
        # 30 分钟窗口就永远等不到（实测 09:32 的 63 条幽灵全是 age 0.1min）。
        # 这张账只按「见过的最早时间」累加，不随消失清空，7 天剪枝；
        # save_state 是合并写，与 gaps_seen/repair 冷却互不覆盖。
        _now = time.time()
        _fbox = dict(st.get("ghost_first_seen") or {})
        _cut7 = _now - 7 * 86400
        _cand = []
        for g in gaps:
            if g.get("kind") != "ghost_emby" or not g.get("path"):
                continue
            _pth = g["path"]
            _first = min(float(_fbox.get(_pth) or _now), _now)
            _fbox[_pth] = _first
            if _now - _first < GHOST_MIN * 60:
                continue
            _cand.append(g)
        st["ghost_first_seen"] = {k: v for k, v in _fbox.items() if v >= _cut7}
        if _cand:
            _vis, _healed = heal_mount_cache([g["path"] for g in _cand], limit=60)
            if _healed:
                print("  ✓ 挂载目录缓存自愈 %d 条（幽灵候选其实还在）" % _healed)
                done["mount_cache_heal"] += _healed
            _vis = set(_vis)
            _todo, _rescan = [], []
            for g in _cand[:60]:
                if g["path"] in _vis:
                    continue                     # 文件还在 → 不是幽灵，交给建条目路径
                if not allow("ghost_emby:" + g["path"]):
                    continue
                _todo.append(g["path"])
                # 这一集现在真实在 teldrive 的路径：删旧条目后同一轮就送扫，
                # 让「播不了的旧条目」直接换成「能播的新条目」，不留缺集窗口。
                if g.get("td_rel"):
                    _rescan.append(g["td_rel"])
            if _todo:
                try:
                    _hits = emby_scan.delete_items_by_path(_todo, dry=True)
                    _n = emby_scan.delete_items_by_path(_todo) if _hits else 0
                    _c = 0
                    if _rescan:
                        _r = emby_scan.scan_paths(_rescan)
                        _c = int(_r.get("Created", 0)) + int(_r.get("Refreshed", 0))
                        done["ghost_emby_created"] += _c
                    print("  ✓ 清幽灵 Emby 条目 %d 条（Emby 有、teldrive+挂载都无）"
                          "；同轮补扫真实文件建条目 %d 条" % (_n, _c))
                    done["ghost_emby"] += _n
                except Exception as e:                      # noqa: BLE001
                    print("  ✗ 清幽灵条目失败：%s" % str(e)[:120])

    # no_nfo 自愈（2026-11-24）：侧车 .nfo 不在 teldrive 树上时按剧补一次，
    # 再把 NFO 标题同步成 Emby Name（否则 post_ingest 抽样会报 name_mismatch）。
    # 有界：每轮最多 3 部剧、每部 12h 冷却（与其它类共用 st），超时 240s。
    if not only or "no_nfo" in only:
        _todo = [g for g in gaps if g.get("kind") == "no_nfo" and g.get("series")]
        if _todo:
            _by_tmdb = {}
            for g in _todo:
                m = re.search(r"\{tmdb=(\d+)\}", g["series"])
                if m:
                    _by_tmdb.setdefault(m.group(1), (g.get("lib") or "", g["series"]))
            _ran = 0
            for _tmdb, (_lib, _sdir) in sorted(_by_tmdb.items()):
                if _ran >= 3:
                    break
                if not allow("nfo_fix:%s" % _tmdb):
                    continue
                try:
                    r = subprocess.run(
                        [sys.executable, os.path.join(HERE, "nfo_episodes.py"),
                         "--series", _tmdb, "--workers", "4"],
                        capture_output=True, text=True, timeout=240)
                    _tail = (r.stdout or "").strip().splitlines()
                    subprocess.run(
                        [sys.executable, os.path.join(HERE, "nfo_name_to_emby.py"),
                         "--apply", "--series-dir",
                         "%s/TV/%s/%s" % (PREFIX, _lib, _sdir), "--workers", "4"],
                        capture_output=True, text=True, timeout=240)
                    done["no_nfo"] += 1
                    _ran += 1
                    print("  ✓ 补侧车 NFO tmdb=%s：%s"
                          % (_tmdb, _tail[-1] if _tail else ""))
                except Exception as e:                      # noqa: BLE001
                    print("  ✗ 补侧车 NFO tmdb=%s 失败：%s" % (_tmdb, str(e)[:120]))

    save_state(st)
    return done


_sid_cache = {}


def series_id_by_tmdb(tmdb):
    if tmdb in _sid_cache:
        return _sid_cache[tmdb]
    d = emby("/Items?Recursive=true&IncludeItemTypes=Series&Limit=5000"
             "&Fields=ProviderIds&StartIndex=0") or {}
    for i in d.get("Items") or []:
        t = (i.get("ProviderIds") or {}).get("Tmdb")
        if t:
            _sid_cache[str(t)] = i["Id"]
    return _sid_cache.get(str(tmdb))


# ---------------------------------------------------------------- 落账
def write_gaps(gaps):
    """把本轮差异写进 tg.db，并建立单集健康视图（对 tg.db 的增强）。

    以前 tg.db 只记「我们做了什么」（landed/scraped/emby_at），不记「和外面差什么」。
    现在多了两张东西：
      reconcile_gaps   每轮重建的差异清单（kind/lib/series/season/ep/detail）
      v_episode_health 把 resource_state 与 reconcile_gaps 合成一张单集健康视图

    这样任何一集的状态都能用一句 SQL 问出来，而不是靠翻脚本日志：
      sqlite3 pipeline/tg.db "select lib,count(*) from v_episode_health
                              where health<>'ok' group by 1"
    """
    # 2026-11-13 血泪：两个 reconcile 进程并发写 tg.db 时，前台读到过 resource_state=0
    # （瞬时幻读，数据其实没丢）。tg.db 的写必须**单一写者**：加 flock，并且整段在一个
    # IMMEDIATE 事务里，任何异常整体回滚，绝不留半截状态。
    lk = open(os.path.join(HERE, ".tgdb_write.lock"), "a+")
    try:
        fcntl.flock(lk, fcntl.LOCK_EX)
        con = sqlite3.connect(TGDB, timeout=120, isolation_level=None)
        con.execute("BEGIN IMMEDIATE")
        con.execute("""CREATE TABLE IF NOT EXISTS reconcile_gaps(
            ts INTEGER, kind TEXT, lib TEXT, series TEXT,
            season INTEGER, ep INTEGER, quality TEXT, detail TEXT,
            age_min REAL)""")
        # 2026-11-16：老库的 reconcile_gaps 只有 8 列（没有 age_min）。
        # 差异「存在多久」是分辨「在途」与「孤儿」的唯一判据，必须落库让下游
        # （status_now / selfcheck / 闸门）能读到，不能只留在这轮进程的内存里。
        _cols = [r[1] for r in con.execute("PRAGMA table_info(reconcile_gaps)")]
        if "age_min" not in _cols:
            con.execute("ALTER TABLE reconcile_gaps ADD COLUMN age_min REAL")
        con.execute("CREATE INDEX IF NOT EXISTS idx_rg_kind ON reconcile_gaps(kind, lib)")
        con.execute("DELETE FROM reconcile_gaps")
        now = int(time.time())
        con.executemany(
            "insert into reconcile_gaps values(?,?,?,?,?,?,?,?,?)",
            [(now, g["kind"], g["lib"], g["series"], g["season"], g["ep"],
              g["quality"], g["detail"][:200], g.get("age_min")) for g in gaps])
        # 单集健康视图：一集在「文件 / NFO / Emby」三个环节的落点
        con.execute("DROP VIEW IF EXISTS v_episode_health")
        con.execute("""
        CREATE VIEW v_episode_health AS
        SELECT r.lib, r.title, r.tmdb, r.rel, r.stage,
               (COALESCE(r.landed_at, 0) > 0)  AS has_file,
               (COALESCE(r.scraped_at, 0) > 0) AS has_nfo,
               (COALESCE(r.emby_at, 0) > 0)    AS has_emby,
               CASE
                 WHEN COALESCE(r.landed_at, 0) = 0  THEN 'no_file'
                 WHEN COALESCE(r.scraped_at, 0) = 0 THEN 'no_nfo'
                 WHEN COALESCE(r.emby_at, 0) = 0    THEN 'not_in_emby'
                 ELSE 'ok'
               END AS health
        FROM resource_state r
        """)
        con.execute("COMMIT")
        con.close()
        return True
    except Exception as e:                                  # noqa: BLE001
        try:
            con.execute("ROLLBACK")
        except Exception:                                   # noqa: BLE001
            pass
        print("  ! 写 reconcile_gaps 失败（已回滚）：%s" % str(e)[:80])
        return False
    finally:
        try:
            fcntl.flock(lk, fcntl.LOCK_UN)
        finally:
            lk.close()


EMBY_SKIP_STATE = os.path.join(HERE, "logs", ".reconcile_emby_skip.json")


def _emby_skip_note(err):
    """记「本轮因 Emby 不可达跳过」，只在第 2 轮及之后每 8 轮告警。

    15 分钟一轮 → 第 2 轮 = 30 分钟、第 8 轮 = 2 小时、第 16 轮 = 4 小时。
    重启窗口（1~2 分钟）根本不触发；真挂了才有人知道。恢复后清零并留一行。
    """
    now = int(time.time())
    st = {}
    try:
        with open(EMBY_SKIP_STATE, encoding="utf-8") as f:
            st = json.load(f)
    except Exception:                                        # noqa: BLE001
        st = {}
    n = int(st.get("n") or 0) + 1
    first = int(st.get("first") or now)
    st.update({"n": n, "first": first, "last": now, "err": str(err)[:200]})
    try:
        with open(EMBY_SKIP_STATE, "w", encoding="utf-8") as f:
            json.dump(st, f)
    except Exception:                                        # noqa: BLE001
        pass
    if n == 2 or n % 8 == 0:
        mins = max(1, (now - first) // 60)
        try:
            import alert as A
            A.alert("warn", "reconcile_emby_down",
                    "Emby 连续 %d 轮不可达（约 %d 分钟），五账对账暂停：%s"
                    % (n, mins, str(err)[:120]),
                    {"consecutive": n, "minutes": mins})
        except Exception:                                    # noqa: BLE001
            pass
    return n


def _emby_skip_clear():
    try:
        with open(EMBY_SKIP_STATE, encoding="utf-8") as f:
            st = json.load(f)
        if int(st.get("n") or 0) > 0:
            print("  Emby 已恢复（上一段连续跳过 %d 轮）" % int(st["n"]))
        os.remove(EMBY_SKIP_STATE)
    except Exception:                                        # noqa: BLE001
        pass


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--json", action="store_true")
    ap.add_argument("--repair", action="store_true")
    ap.add_argument("--only", action="append")
    ap.add_argument("--lib")
    ap.add_argument("--cooldown-h", type=float, default=12)
    a = ap.parse_args()

    t0 = time.time()
    try:
        gaps, stats = reconcile(a.lib)
    except EmbyUnavailable as e:
        # 2026-12-09（E437）：Emby 自重启窗口（插件自动更新，API 停 ~19 分钟）
        # 不该把 oneshot 单元打成 failed —— 与 E432 的 teldrive 重启窗口同类。
        n = _emby_skip_note(str(e))
        print("  ! Emby 不可达（%s）—— 重启窗口按设计让路，本轮跳过（连续第 %d 轮）"
              % (str(e)[:120], n))
        return 0
    _emby_skip_clear()
    # 差异要带年龄：先标注首次发现时间，再落库。顺序不能反 —— write_gaps 会把
    # age_min 写进 reconcile_gaps，下游（status_now）就靠它区分「在途」与「孤儿」。
    annotate_ages(gaps)
    write_gaps(gaps)

    cnt = Counter(g["kind"] for g in gaps)
    if a.json:
        print(json.dumps({"stats": stats, "counts": dict(cnt),
                          "gaps": gaps[:2000]}, ensure_ascii=False, indent=1))
    else:
        print("== 五账对账（%.1fs）==" % (time.time() - t0))
        print("  teldrive 文件键 %d | tg.db 台账 %d | Emby 集 %d | Emby 剧 %d"
              % (stats["teldrive"], stats["tgdb"], stats["emby_eps"], stats["emby_series"]))
        print("  差异 %d 条：" % len(gaps))
        for k, n in cnt.most_common():
            print("    %-22s %d" % (k, n))
        for k in cnt:
            ex = [g for g in gaps if g["kind"] == k][:3]
            for g in ex:
                print("      · %-22s %s/%s S%sE%s %s  (age %.0fmin)"
                      % (k, g["lib"], g["series"][:22], g["season"], g["ep"],
                         g["detail"][:44], g.get("age_min") or 0))

    if a.repair:
        print("\n== 有界修补 ==")
        done = repair(gaps, a.only, a.cooldown_h)
        print("  ", dict(done) or "无事可做")

    # 退出码语义（2026-11-13 修）：作为 systemd oneshot 的 ExecStart 时，
    # 非 0 会让 unit 天天显示 failed —— 只要有差异就红，红久了就没人看了（狼来了）。
    # 正确语义：
    #   0 = 对账完成（有差异但 --repair 已处理完，或本来就没差异）
    #   1 = 没加 --repair 却存在差异（人工排查用，提示"需要修"）
    #   2 = 发生了异常（真正的错误，必须红）
    if a.repair:
        return 0
    return 0 if not gaps else 1


if __name__ == "__main__":
    try:
        sys.exit(main())
    except SystemExit:
        raise
    except Exception:                                       # noqa: BLE001
        import traceback
        traceback.print_exc()
        sys.exit(2)          # 2 = 真异常（与"有差异"的 1 区分开）
