#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""emby_scan.py —— Emby 入库通知的唯一出口（targeted scan，三档降级）

## 背景（2026-11-13，E035/E036）

Emby 有三条"让它知道有新文件"的路，能力完全不同：

| 方式 | 能刷新已存在条目 | 能创建新 Series | 代价 |
|---|---|---|---|
| `POST /Library/Media/Updated` | ✅ | ❌ 实测喂**目录**返回 204 但不建条目 | O(1) |
| `POST /Items/{libId}/Refresh` | ✅ | ✅ | **整库递归 ffprobe**（综艺库 865 集 ≈ 十几分钟） |
| `POST /Library/ScanPath`（TargetedScan 插件） | ✅ | ✅ 连 Series/Season/Episode 一起建 | **<1 秒** |

之前的代码只有前两条，所以"新剧缺失"只能整库刷新——这是 2026-11-13 那次
综艺库刷新的原因，也是 20 万集时代不可持续的根因。

`targeted-scans`（github.com/d3v1l1989/targeted-scans）的 Emby 插件补上了第三条：
把文件路径给它，它向上找最近的已知祖先，**自上而下**建出缺失的 Series/Season/Episode，
再排队元数据刷新。实测本机 Emby 4.10.2.0 + 插件 1.8.0.0：
  · 不存在的路径 → `PathNotFound`（说明端点活着）
  · 已存在的集   → `Refreshed` + 真实 ItemId（娘道 S01E01 → 165235「瑛子失足坠入大河」）

## 用法

```
python3 emby_scan.py PATH [PATH ...]     # 单个/多个路径
python3 emby_scan.py --from-tgdb --since 2h   # 从 tg.db 取最近落地的集
python3 emby_scan.py --probe             # 只看端点是否可用
```

作为库使用：
```
import emby_scan
r = emby_scan.scan_paths(["/mnt/embytg/TV/..."])   # -> {"Created":1,"Refreshed":2,...}
```

## 降级策略（--fallback）

`ScanPath` 不可用（插件没装/被升级冲掉/404）时：
- `--fallback media`（默认）：退回 `Media/Updated`。**只能刷新已有条目**，新剧建不出来，
  但绝不会整库 ffprobe（保护 Emby 与磁盘）。
- `--fallback library`：退回库级 Refresh。能建新剧，但会整库 ffprobe —— 只有确认
  确实有新剧、且愿意付这个代价时才用。`reconcile.py --repair` 就是这么做的。

默认永不自动升级到 `library`：宁可漏建一个新剧等 reconcile 每天兜，也不要在
20 万集时被一次意外的整库扫描拖死。
"""
import argparse
import json
import hashlib
import os
import sqlite3
import sys
import time
import urllib.error
import urllib.parse
import urllib.request

import embytg_conf as C

HERE = os.path.dirname(os.path.abspath(__file__))
E = (C.cfg("emby_url", "http://127.0.0.1:8096") or "").rstrip("/")
T = C.cfg("emby_api_key") or C.cfg("emby_token") or ""
TGDB = os.path.join(HERE, "tg.db")
PREFIX = "/mnt/embytg"
# 宿主机上的同一棵树（容器 /mnt/embytg == 宿主 /opt/embytg/mnt/embytg）
HOST_MNT = (C.cfg("mount", "/opt/embytg/mnt/embytg") or "/opt/embytg/mnt/embytg").rstrip("/")


def to_container_path(p):
    """把 宿主路径 / 相对路径 统一成容器内路径（唯一入口，E230）。

    2026-11-28 日终实测：TargetedScan 插件只认容器命名空间。传宿主路径
    `/opt/embytg/mnt/embytg/...` 一律回
    `{"Status":"PathNotFound","Message":"Path does not exist on filesystem"}` ——
    连早就入库的《黑色圣诞节》都被判「文件不存在」；换成 `/mnt/embytg/...` 同一秒
    `{"Status":"Created","ItemId":"176387"}`。调用方一半传宿主、一半传相对，
    于是传宿主的那几个脚本（reconcile / post_ingest / notify_replay / emos_import）
    每部片都静默丢进 PathNotFound，五账只数 Episode，**电影漏建完全不可见**。
    修法：只在这一个入口转换，不再让每个脚本自己记住前缀。
    """
    p = (p or "").strip()
    if not p:
        return ""
    if p.startswith("./"):
        p = p[2:]
    if p == HOST_MNT:
        return PREFIX
    if p.startswith(HOST_MNT + "/"):
        return PREFIX + p[len(HOST_MNT):]
    if p == PREFIX or p.startswith(PREFIX + "/"):
        return p
    if p.startswith("/"):
        return p
    return PREFIX + "/" + p.lstrip("/")


def to_host_path(p):
    """容器路径 → 宿主机路径（`to_container_path` 的逆向，唯一入口）。

    2026-12-04：Emby API 返回的 Path 一律是容器命名空间 `/mnt/embytg/...`。
    要在宿主机上读写同一个文件（NFO 修正、旁挂文件），必须先换回
    `/opt/embytg/mnt/embytg/...` —— 直接 open 容器路径报 ENOENT，
    而报错只有一行 `No such file or directory`，很容易被当成「NFO 不存在」。
    """
    p = (p or "").strip()
    if not p:
        return ""
    if p == PREFIX:
        return HOST_MNT
    if p.startswith(PREFIX + "/"):
        return HOST_MNT + p[len(PREFIX):]
    if p == HOST_MNT or p.startswith(HOST_MNT + "/"):
        return p
    if p.startswith("/"):
        return p
    return HOST_MNT + "/" + p.lstrip("/")


# 插件端点可用性缓存（一次运行内只探一次）
_PROBE = {}


def _req(path, method="GET", body=None, timeout=60):
    data = json.dumps(body).encode() if body is not None else None
    r = urllib.request.Request(E + path, method=method,
                               headers={"X-Emby-Token": T,
                                        "Content-Type": "application/json"},
                               data=data)
    with urllib.request.urlopen(r, timeout=timeout) as f:
        raw = f.read()
    return json.loads(raw) if raw.strip() else None


RC_URL = (C.cfg("rclone_rc", "http://127.0.0.1:5572") or "http://127.0.0.1:5572").rstrip("/")
_RC_PROBE = {}
_DIR_REFRESHED = set()          # 本进程已刷过的目录，避免重复打 rc


def _rc(path, body):
    data = json.dumps(body).encode() if body is not None else None
    r = urllib.request.Request(RC_URL + path, method="POST",
                               headers={"Content-Type": "application/json"}, data=data)
    with urllib.request.urlopen(r, timeout=20) as f:
        raw = f.read()
    return json.loads(raw) if raw.strip() else None


def _rc_alive():
    if "ok" in _RC_PROBE:
        return _RC_PROBE["ok"]
    try:
        _rc("/rc/noop", {})
        _RC_PROBE["ok"] = True
    except Exception:                                       # noqa: BLE001
        _RC_PROBE["ok"] = False
    return _RC_PROBE["ok"]


def ensure_visible(paths, waits=(0, 1.5, 4.0)):
    """把「刚登记但挂载还看不见」的文件刷出来，返回仍然不可见的容器路径。

    2026-11-28 日终的机制性坑（E230 第二段）：teldrive 行已在（`landed_at` 有值）、
    但 rclone `--dir-cache-time 10m` 的目录列表还是旧的 → `os.path.exists` 为假。
    下游据此判定「磁盘已无文件」：notify_replay 直接把队列条目**永久出队**
    （19:30 一次出队 4 条，正是 19:29 落地的《追逐繁星的孩子》《天才谋杀法》《人吓鬼》），
    于是文件在、Emby 永远没有它，且没人报错。

    这里主动调 `rclone rc vfs/refresh dir=<父目录>` 后重试 stat，最多等 `waits` 秒。
    rc 不可用就直接返回原始结果（不额外报错，保持原有降级路径）。
    """
    miss = []
    for p in paths:
        host = HOST_MNT + p[len(PREFIX):] if p.startswith(PREFIX + "/") else p
        if os.path.exists(host):
            continue
        miss.append(p)
    if not miss:
        return []

    if _rc_alive():
        todo = []
        for p in miss:
            if not p.startswith(PREFIX + "/"):
                continue
            d = os.path.dirname(p[len(PREFIX) + 1:])
            if not d or d in _DIR_REFRESHED:
                continue
            _DIR_REFRESHED.add(d)
            todo.append(d)
        for d in todo:
            try:
                # rclone rc 的 recursive 必须传字符串 "true"/"false"；
                # 传 bool 会 500 `value must be string "recursive"=true`（2026-11-28 实测）
                _rc("/vfs/refresh", {"dir": d, "recursive": "false"})
            except Exception:                               # noqa: BLE001
                pass

    still = list(miss)
    for w in waits:
        if w:
            time.sleep(w)
        still = [p for p in still
                 if not os.path.exists(HOST_MNT + p[len(PREFIX):]
                                       if p.startswith(PREFIX + "/") else p)]
        if not still:
            break
    return still


def have_scanpath():
    """探测 /Library/ScanPath 是否存在（插件装没装）。

    用一条一定不存在的路径探：能返回 JSON（哪怕是 PathNotFound）就说明端点活着。
    404/405 → 插件不在。
    """
    if "ok" in _PROBE:
        return _PROBE["ok"]
    try:
        r = _req("/Library/ScanPath", "POST",
                 {"Path": PREFIX + "/__probe_targeted_scan__/x.mp4"}, timeout=20)
        _PROBE["ok"] = isinstance(r, dict) and "Status" in r
    except urllib.error.HTTPError as e:
        _PROBE["ok"] = e.code not in (404, 405)
    except Exception:                                       # noqa: BLE001
        _PROBE["ok"] = False
    return _PROBE["ok"]


# ---- 重复建条目防护（E115 根因）------------------------------------------
# TargetedScan 是异步的：POST 立刻返回，真正的建条目在插件线程里做。
# 两条 lane 同秒对同一路径各发一次 → 插件起两个建条目任务 → 同 Path 双条目。
# 这里做「同路径去重窗」：窗口内第二次直接跳过，不再发给插件。
_SCAN_GUARD_DIR = os.path.join(os.path.dirname(os.path.abspath(__file__)), ".scan_guard")
_SCAN_DEDUP_SEC = float(os.environ.get("EMBY_SCAN_DEDUP_SEC", "150"))


def _scan_guard(paths):
    """返回 (allowed, skipped)。同路径在去重窗内已扫过就跳过。

    E115 根治（2026-11-20 日终）：原来是「读 ts → 判断 → 写 ts」的 read-modify-write，
    两条 lane 并发时都读到旧值 → 都放行 → 插件同秒建两条同 Path 条目（实测 18 组
    全在同秒创建、ItemId 连号）。改成 flock 串行化同一路径的判定，判据放在锁内。
    """
    try:
        os.makedirs(_SCAN_GUARD_DIR, exist_ok=True)
    except Exception:                                       # noqa: BLE001
        return list(paths), []
    now = time.time()
    allowed, skipped = [], []
    for p in paths:
        key = hashlib.sha1(p.encode("utf-8")).hexdigest()[:16]
        f = os.path.join(_SCAN_GUARD_DIR, key + ".t")
        lk = None
        try:
            import fcntl
            lk = open(f + ".lock", "a+")
            fcntl.flock(lk.fileno(), fcntl.LOCK_EX)         # 同路径判定互斥
        except Exception:                                   # noqa: BLE001
            lk = None
        try:
            try:
                ts = float(open(f).read().strip() or 0)
            except Exception:                               # noqa: BLE001
                ts = 0.0
            if now - ts < _SCAN_DEDUP_SEC:
                skipped.append(p)
                continue
            try:
                open(f, "w").write("%.3f" % now)
            except Exception:                               # noqa: BLE001
                pass
            allowed.append(p)
        finally:
            if lk is not None:
                try:
                    import fcntl
                    fcntl.flock(lk.fileno(), fcntl.LOCK_UN)
                    lk.close()
                except Exception:                           # noqa: BLE001
                    pass
    # 顺手清过期文件，避免目录无限增长
    try:
        for fn in os.listdir(_SCAN_GUARD_DIR):
            fp = os.path.join(_SCAN_GUARD_DIR, fn)
            if now - os.path.getmtime(fp) > 86400:
                os.remove(fp)
    except Exception:                                       # noqa: BLE001
        pass
    return allowed, skipped


def _scan_unmark(paths):
    """把路径的「去重窗」时间戳清零（这一轮没建成条目时用）。

    2026-11-26（E217）：原实现只要请求发出去就写 ts，哪怕插件回的是 PathNotFound。
    刚上传的文件，上传 lane 第一次送扫时常常还看不见（E178 类），这次失败却把之后
    150s 的重试全挡在门外 —— 实测 19:20:01 的 E18 因此被 autoops 19:21:51 的重试
    跳过，一直拖到 19:29 才由 reconcile 建出来。只有「建成了」才该占用去重窗；
    没建成要把窗还回去，让下一次调用（含其它 lane）能真正发出去。
    """
    for p in paths:
        key = hashlib.sha1(p.encode("utf-8")).hexdigest()[:16]
        f = os.path.join(_SCAN_GUARD_DIR, key + ".t")
        lk = None
        try:
            import fcntl
            lk = open(f + ".lock", "a+")
            fcntl.flock(lk.fileno(), fcntl.LOCK_EX)
            open(f, "w").write("0")
        except Exception:                                   # noqa: BLE001
            pass
        finally:
            if lk is not None:
                try:
                    import fcntl
                    fcntl.flock(lk.fileno(), fcntl.LOCK_UN)
                    lk.close()
                except Exception:                           # noqa: BLE001
                    pass


def delete_items_by_path(paths, dry=False):
    """按路径删 Emby 条目（只删索引行，不碰磁盘文件）。

    2026-12-01：改名（删行重登记）之后，Emby 里旧路径的条目会变成幽灵
    —— 点开播不了、搜索结果里还占位。drop_old 里原本内联着这段逻辑，
    改名也需要，抽出来共用，避免第二份复制品。
    """
    import urllib.request as _ur
    import urllib.parse as _up
    tok = C.cfg("emby_api_key") or C.cfg("emby_token") or ""
    base = (C.cfg("emby_url") or "http://127.0.0.1:8096").rstrip("/")
    hits = []
    for pth in paths:
        try:
            q = _up.urlencode({"Recursive": "true", "IncludeItemTypes": "Episode,Movie",
                               "Fields": "Path", "Limit": "50",
                               "Path": to_container_path(pth)})
            with _ur.urlopen("%s/Items?%s&api_key=%s" % (base, q, tok), timeout=60) as f:
                hits += [i["Id"] for i in (json.loads(f.read()) or {}).get("Items") or []]
        except Exception:                                      # noqa: BLE001
            continue
    if dry:
        return hits
    n = 0
    for i in hits:
        try:
            req = _ur.Request("%s/Items/%s?api_key=%s" % (base, i, tok), method="DELETE")
            _ur.urlopen(req, timeout=60).read()
            n += 1
        except Exception:                                      # noqa: BLE001
            # 2026-12-09（E441 / A13）：旧路径已不存在时 DELETE /Items 恒 404（它要先删
            # 磁盘文件），这里的失败是**预期**的 —— 旧条目会留成幽灵。
            # 绝不在改名路径里做库行删除：那要停/起 Emby 容器（~40s），relabel 一轮
            # 50 次改名就是 50 次停启。旧条目统一交给 `clean_ghost_movies.py --apply`
            # 批量清（embytg-ghostclean.timer，2h 一次、幽灵 ≥20 才动手）。
            pass
    return n


PROBE_GAP = os.path.join(os.path.dirname(os.path.abspath(__file__)), "logs", "emby_probe_gap.jsonl")


PLAYABLE_TYPES = ("Movie", "Episode", "Video")


def _media_ready(items):
    """把条目分成「有媒体信息」和「空壳」两组。

    空壳 = 选中 MediaSource 的 Size==0 或 MediaStreams 为空。Emby 会给它一个 ItemId、
    库里也看得见，但播不了、没有宽高/时长 —— 下游 A1/A2/片长校验全部跳过它。

    只判可播放条目（Movie/Episode/Video）。Series/Season/BoxSet 这类容器条目
    本来就没有 MediaSources —— 2026-12-09 实测 4 个 Series 被误判成空壳写进
    gap 账，Refresh 也不可能让它们长出 Size/streams，不排除就会天天报假缺口。
    """
    ready, empty = [], []
    for it in items or []:
        itype = (it.get("Type") or "").strip()
        if itype and itype not in PLAYABLE_TYPES:
            continue
        import quality_gate as QG
        ms = QG.select_media_source(it)
        if int(ms.get("Size") or 0) > 0 and (ms.get("MediaStreams") or []):
            ready.append(it.get("Id"))
        else:
            empty.append(it.get("Id"))
    return ready, empty


def _verify_media(ids, wait_s=4.0):
    """建完条目必须核实「带媒体信息」，空壳 Refresh 一次，仍空就落账。

    2026-12-09（实测）：12 条电影/集 TargetedScan 返回 Created 且给了 ItemId，
    但条目是 Size=0/无 stream 的空壳 —— 在 Emby 里看得到、点开没信息也没法播，
    resource_state 拿不到宽高，A3「未探测」把它们剔出 A1/A2 判据，片长校验也跳过；
    直到人工发现时已盲了 2 天（毒液3 装着毒液2 的字节就是这么漏过去的）。
    根因是「Created 只证明条目建出来了，不证明 Emby 探到了文件」。
    """
    ids = [str(i) for i in (ids or []) if i]
    out = {"ok": 0, "refreshed": 0, "gap": []}
    if not ids:
        return out
    try:
        wait_s = float(os.getenv("EMBYTG_SCAN_VERIFY_WAIT", wait_s))
        q = urllib.parse.urlencode({"Ids": ",".join(ids), "Fields": "MediaSources,Type"})
        items = (_req("/Items?" + q) or {}).get("Items") or []
    except Exception:                                       # noqa: BLE001
        return out
    ready, empty = _media_ready(items)
    out["ok"] = len(ready)
    for iid in empty:
        try:
            _req("/Items/%s/Refresh?MetadataRefreshMode=FullRefresh" % iid, "POST")
            out["refreshed"] += 1
        except Exception:                                   # noqa: BLE001
            pass
    if empty:
        if wait_s:
            time.sleep(wait_s)
        try:
            q = urllib.parse.urlencode({"Ids": ",".join(str(i) for i in empty),
                                        "Fields": "MediaSources,Type"})
            ready2, still = _media_ready((_req("/Items?" + q) or {}).get("Items") or [])
            out["ok"] += len(ready2)
            empty = still
        except Exception:                                   # noqa: BLE001
            pass
    out["gap"] = [i for i in empty if i]
    for iid in out["gap"]:
        try:
            with open(PROBE_GAP, "a", encoding="utf-8") as f:
                f.write(json.dumps({"ts": int(time.time()), "item": iid},
                                   ensure_ascii=False) + "\n")
        except Exception:                                   # noqa: BLE001
            pass
    return out


def _fill_media(out):
    """扫描之后核实新条目真的带媒体信息（只对本次建/刷的条目，1-2 次 HTTP）。"""
    if out.get("ids") and (out.get("Created") or out.get("Refreshed")):
        try:
            out["media"] = _verify_media(out["ids"])
        except Exception:                                   # noqa: BLE001
            pass
    return out


def scan_paths(paths, timeout=180):
    """把路径交给 TargetedScan，返回状态计数。

    返回 {"Created":n, "Refreshed":n, "PathNotFound":n, "ParentNotFound":n,
          "Failed":n, "ids":[...], "mode":"scanpath"|"media"|"library"}
    """
    paths = [p for p in paths if p]
    out = {"Created": 0, "Refreshed": 0, "PathNotFound": 0,
           "ParentNotFound": 0, "Failed": 0, "ids": [], "mode": "scanpath"}
    # 前缀统一（E230）：插件只认容器路径，宿主/相对路径在这里一次转完
    _seen, _norm = set(), []
    for p in paths:
        q = to_container_path(p)
        if q and q not in _seen:
            _seen.add(q)
            _norm.append(q)
    paths = _norm
    if not paths:
        return out
    # 刚落地/刚改名的文件常被 rclone 目录缓存挡住（dir-cache-time 10m）：
    # 不先刷出来就会一路被判 PathNotFound，调用方再按「磁盘已无文件」丢掉（E230）
    try:
        ensure_visible(paths)
    except Exception:                                       # noqa: BLE001
        pass
    paths, _skipped = _scan_guard(paths)
    if _skipped:
        out["skipped"] = len(_skipped)
    if not paths:
        return out

    if have_scanpath():
        # 优先批量端点，失败再逐条
        try:
            r = _req("/Library/ScanPaths", "POST", {"Paths": paths}, timeout=timeout)
            _bad = []
            for it in (r or {}).get("Results") or []:
                st = it.get("Status") or "Failed"
                out[st] = out.get(st, 0) + 1
                if it.get("ItemId"):
                    out["ids"].append(it["ItemId"])
                if st not in ("Created", "Refreshed") and it.get("Path"):
                    _bad.append(it["Path"])
            if _bad:
                _scan_unmark(_bad)          # 没建成的路径不占用去重窗（E217）
            return _fill_media(out) if os.getenv("EMBYTG_SCAN_VERIFY_MEDIA", "1") != "0" else out
        except Exception:                                   # noqa: BLE001
            pass
        for p in paths:
            try:
                r = _req("/Library/ScanPath", "POST", {"Path": p}, timeout=60)
                st = (r or {}).get("Status") or "Failed"
                out[st] = out.get(st, 0) + 1
                if r and r.get("ItemId"):
                    out["ids"].append(r["ItemId"])
                if st not in ("Created", "Refreshed"):
                    _scan_unmark([p])
            except Exception:                               # noqa: BLE001
                out["Failed"] += 1
                _scan_unmark([p])
        return _fill_media(out) if os.getenv("EMBYTG_SCAN_VERIFY_MEDIA", "1") != "0" else out

    # 插件不在：退回 Media/Updated（只刷新，不建新）
    out["mode"] = "media"
    try:
        _req("/Library/Media/Updated", "POST",
             {"Updates": [{"Path": p, "UpdateType": "Created"} for p in paths]},
             timeout=timeout)
        out["Refreshed"] = len(paths)
    except Exception:                                       # noqa: BLE001
        out["Failed"] += len(paths)
        _scan_unmark(paths)
    return out


def paths_from_tgdb(since_h=2.0, limit=2000):
    """从 tg.db 取最近落地的集，换成容器内路径。"""
    cut = int(time.time() - since_h * 3600)
    con = sqlite3.connect("file:%s?mode=ro" % TGDB, uri=True, timeout=60)
    rows = [r[0] for r in con.execute(
        "select rel from resource_state where landed_at >= ? and rel like '%.mp4'"
        " order by landed_at desc limit ?", (cut, limit))]
    con.close()
    return [PREFIX + "/" + r.lstrip("/") for r in rows]


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("paths", nargs="*")
    ap.add_argument("--from-tgdb", action="store_true")
    ap.add_argument("--since", default="2h")
    ap.add_argument("--probe", action="store_true")
    a = ap.parse_args()

    if a.probe:
        ok = have_scanpath()
        print("TargetedScan 端点:", "可用" if ok else "不可用（将降级到 Media/Updated）")
        return 0 if ok else 1

    paths = list(a.paths)
    if a.from_tgdb:
        h = float(str(a.since).rstrip("hH")) if str(a.since)[:-1].replace(".", "").isdigit() \
            else 2.0
        paths += paths_from_tgdb(h)
    if not paths:
        print("没有路径。用 PATH 或 --from-tgdb。")
        return 2

    t0 = time.time()
    r = scan_paths(paths)
    print("模式 %s | %d 路径 | %.2fs" % (r["mode"], len(paths), time.time() - t0))
    for k in ("Created", "Refreshed", "PathNotFound", "ParentNotFound", "Failed"):
        if r.get(k):
            print("  %-14s %d" % (k, r[k]))
    if r["ids"][:5]:
        print("  ItemIds:", ",".join(r["ids"][:5]))
    return 0 if not r["Failed"] else 1


if __name__ == "__main__":
    sys.exit(main())
