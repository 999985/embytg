#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""Build the new-series queue from real source-library catalogs.

This is metadata-only: one recursive Series listing per source, no media
download.  It fixes the main scaling problem of the old TODB-only queue:
candidates are selected from titles that a source actually exposes.
"""
import argparse
import datetime
import json
import os
import re
import sqlite3
import sys
import time
import urllib.parse
import zlib

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
import gha_state as GS  # noqa: E402
import src_guard as SG  # noqa: E402
import catalog_enrich as CE  # noqa: E402 —— 「tmdb → 年份」唯一入口（E501）

DB = os.path.join(HERE, "tg.db")
OUT = os.path.join(HERE, ".gha_queue_new.json")
YEAR = re.compile(r"\((\d{4})\)")
ANCHOR = re.compile(r"(\{tmdb=\d+\}|\[tmdbid-\d+\]|\{tmdbid=\d+\})", re.I)
SEASON = re.compile(
    r"(?:\s*第[一二三四五六七八九十0-9]+季|\s*Season\s*\d+|\s+S\d{1,2})$",
    re.I,
)
LIB_DIRS = ("国漫", "日漫", "日韩剧", "欧美剧", "港台剧", "国产剧", "综艺")
LIB_ALIAS = {
    "国产剧": "国产剧",
    "大陆剧": "国产剧",
    "日韩剧": "日韩剧",
    "韩剧": "日韩剧",
    "日剧": "日韩剧",
    "欧美剧": "欧美剧",
    "美剧": "欧美剧",
    "英剧": "欧美剧",
    "港台剧": "港台剧",
    "港剧": "港台剧",
    "台剧": "港台剧",
    "国漫": "国漫",
    "日漫": "日漫",
    "动漫": "国漫",
    "综艺": "综艺",
}


def norm_title(value):
    s = str(value or "").replace("\u200b", "").replace("\ufeff", "")
    s = ANCHOR.sub("", s)
    s = YEAR.sub("", s)
    s = SEASON.sub("", s)
    return re.sub(
        r"[\s\-_·:：!！?？.,，'\"“”‘’（）()\[\]【】]+", "", s
    ).lower()


def item_tmdb(item):
    try:
        return int((item.get("ProviderIds") or {}).get("Tmdb") or 0)
    except (TypeError, ValueError):
        return 0


def item_year(item):
    try:
        year = int(item.get("ProductionYear") or 0)
    except (TypeError, ValueError):
        year = 0
    if year < 1900:
        m = YEAR.search(str(item.get("Path") or ""))
        year = int(m.group(1)) if m else 0
    return year


def item_year_resolved(item):
    """源站目录只给 tmdb、不给年份时，按 tmdb 解析真实年份。

    2026-12-11（E501）：`item_year()` 只看源站目录的 ProductionYear / 路径里的 `(年)`。
    emby.bangumi.ca 这类源两者都不给 → 队列条目 `year: 0`，而命名侧 fallback 成
    `(未知)`，进库就造出 `TV/国产剧/家有女友 (未知) {tmdb=83103}`（S01E01/E02 现场）。
    有 tmdb 时年份是确定的，走 `catalog_enrich.year_of_tmdb`（本地 catalog → 缓存 → TMDB）。
    """
    y = item_year(item)
    if y > 0:
        return y
    tmdb = item_tmdb(item)
    if not tmdb:
        return 0
    try:
        return int(CE.year_of_tmdb(tmdb, "tv") or 0)
    except Exception:                                          # noqa: BLE001
        return 0


def lib_from_path(path):
    parts = [p for p in str(path or "").replace("\\", "/").split("/") if p]
    for part in reversed(parts):
        name = LIB_ALIAS.get(part.strip())
        if name:
            return name
    return ""


def lib_from_item(item):
    genres = {str(x).lower() for x in (item.get("Genres") or [])}
    locs = {str(x).upper() for x in (item.get("ProductionLocations") or [])}
    lang = str(item.get("OriginalLanguage") or "").lower()
    animation = any("动画" in x or "anime" in x for x in genres)
    reality = any("真人秀" in x or "reality" in x for x in genres)
    if reality:
        return "综艺"
    if animation:
        if locs & {"JP"} or lang in ("jpn", "ja"):
            return "日漫"
        if locs & {"CN", "HK", "TW"} or lang in ("zho", "zh"):
            return "国漫"
    lib = lib_from_path(item.get("Path"))
    if lib:
        return lib
    if locs & {"HK", "TW"} or lang in ("zho", "zh"):
        return "港台剧" if locs & {"HK", "TW"} else "国产剧"
    if locs & {"JP", "KR"} or lang in ("jpn", "ja", "kor", "ko"):
        return "日韩剧"
    if locs & {"US", "GB", "FR", "DE", "CA", "AU", "ES", "IT"}:
        return "欧美剧"
    return "国产剧"


def existing_library():
    con = sqlite3.connect("file:%s?mode=ro" % DB, uri=True, timeout=30)
    rows = con.execute(
        "select distinct tmdb, title from resource_state "
        "where kind='episode' and title is not null"
    ).fetchall()
    con.close()
    tmdb = set()
    titles = set()
    for tmdb_id, title in rows:
        if tmdb_id:
            tmdb.add(int(tmdb_id))
        nt = norm_title(title)
        if nt:
            titles.add(nt)
    return tmdb, titles


def list_source(guard, label, start=0):
    """列一个源的 Series 目录（从 StartIndex=start 起，单次最多 QUEUE_PAGE_MAX 条）。

    2026-11-14：`Limit` 不能硬编码 10000。实测 `lite.cn2gias.uk` 对
    `Limit=10000/1000` 返回 HTTP 400，对 **500 及以下**完全正常 ——
    它目录里有 28684 部剧（最大的一个源），却因为一个分页参数被整源跳过，
    在报表里显示成 "HTTP Error 400"。这类"整源静默缺席"最伤：
    监控不报错，只是那个源的所有内容都不会进队列。

    降级阶梯 10000 -> 1000 -> 500 -> 200，任一档成功即用。

    2026-11-30（E238）：加 `start`。目录池靠它**轮转窗口**才能覆盖全目录。
    """
    st = guard.states[label]
    base = SG.ITEMS_PREFIX.get(label, "")
    last = None
    for lim in ("10000", "1000", "500", "200"):
        qs = {
            "Recursive": "true",
            "IncludeItemTypes": "Series",
            "Limit": lim,
            "Fields": (
                "ProviderIds,ProductionYear,Path,OriginalLanguage,"
                "ProductionLocations,Genres,ChildCount,RecursiveItemCount"
            ),
        }
        if start:
            qs["StartIndex"] = str(int(start))
        q = urllib.parse.urlencode(qs)
        try:
            data = guard.get(st, base + "/Items?" + q, search=False, timeout=60)
        except Exception as e:                              # noqa: BLE001
            last = e
            # 2026-11-14：**超时/504 也要降级**，不能只有 400 才降。
            # 实测 39.96.113.82-mirror（出片占 69% 的主力源）对
            # `Limit=500` 用 252s 后返回 504 —— 旧逻辑在这里直接 raise，
            # 整个源被跳过，队列重建跑 540s 还没完（被 timeout 杀掉）。
            # 大 Limit 对慢源是致命的，降档重试才是对的做法。
            msg = str(e)
            if "400" in msg or "504" in msg or "timed out" in msg.lower() or "timeout" in msg.lower():
                continue
            raise
        # 2026-11-27（E223）：**必须翻页。** lite.cn2gias.uk 的 Limit 上限是
        # 500（更大直接 400），而它有 28740 部 —— 单次请求只拿到 500，
        # 等于 98% 的目录永远进不了候选池。报表上 listed=500 / total=28740
        # 看着「正常列完了」，实际只列了 1.7%，又一个整源静默缺席。
        # 用 StartIndex 续翻，每源上限 QUEUE_PAGE_MAX 条、QUEUE_PAGE_BUDGET_S 秒，
        # 慢源（39.96 一次 500 要 250s）不会把整次重建拖死。
        items = list(data.get("Items") or [])
        total = int(data.get("TotalRecordCount") or 0)
        try:
            page_lim = int(lim)
        except (TypeError, ValueError):
            page_lim = 500
        page_max = int(os.environ.get("QUEUE_PAGE_MAX", "3000"))
        deadline = time.time() + float(os.environ.get("QUEUE_PAGE_BUDGET_S", "240"))
        seen = {str(x.get("Id")) for x in items}
        nxt = int(start) + len(items)
        while total and nxt < total and len(items) < page_max and time.time() < deadline:
            q2 = urllib.parse.urlencode({
                "Recursive": "true",
                "IncludeItemTypes": "Series",
                "StartIndex": str(nxt),
                "Limit": str(page_lim),
                "Fields": (
                    "ProviderIds,ProductionYear,Path,OriginalLanguage,"
                    "ProductionLocations,Genres,ChildCount,RecursiveItemCount"
                ),
            })
            try:
                d2 = guard.get(st, base + "/Items?" + q2, search=False, timeout=60)
            except Exception:                          # noqa: BLE001
                break
            batch = d2.get("Items") or []
            if not batch:
                break
            added = 0
            for it in batch:
                k = str(it.get("Id"))
                if k in seen:
                    continue
                seen.add(k)
                items.append(it)
                added += 1
            if not added:
                break
            start += len(batch)
        return items, total
    raise last if last else RuntimeError("list_source failed: " + label)


# ------------------------------------------------------------------ 目录池（E238）

CATALOG_DIR = os.path.join(HERE, "cache", "source_catalog")
# 池子已覆盖全目录时，隔多久重新全列一次。目录是慢变量（新剧按天出现），12h 够用；
# 原来每 2 小时把 11 个小源（27~2898 部）整份重列一遍，一天白烧 ~400 次请求。
CATALOG_TTL = float(os.environ.get("QUEUE_CATALOG_TTL_H") or 12) * 3600
# 单源池上限。20 万集按每源 3 万目录算 ≈ 45 万条、压缩后几十 MB，可控。
CATALOG_MAX = int(os.environ.get("QUEUE_CATALOG_MAX") or 60000)


def _catalog_path(label):
    return os.path.join(CATALOG_DIR, re.sub(r"[^\w.\-]+", "_", label) + ".json.z")


def _catalog_load(label):
    """读目录池。坏文件/缺文件一律当空池 —— 缓存不能成为故障源。"""
    try:
        with open(_catalog_path(label), "rb") as fh:
            d = json.loads(zlib.decompress(fh.read()).decode("utf-8"))
        items = d.get("items")
        if not isinstance(items, dict):
            items = {}
        return {"items": {str(k): v for k, v in items.items() if isinstance(v, dict)},
                "ts": float(d.get("ts") or 0),
                "cursor": int(d.get("cursor") or 0),
                "total": int(d.get("total") or 0)}
    except Exception:                                      # noqa: BLE001
        return {"items": {}, "ts": 0.0, "cursor": 0, "total": 0}


def _catalog_save(label, pool):
    try:
        os.makedirs(CATALOG_DIR, exist_ok=True)
        tmp = _catalog_path(label) + ".%d.tmp" % os.getpid()
        with open(tmp, "wb") as fh:
            fh.write(zlib.compress(
                json.dumps(pool, ensure_ascii=False).encode("utf-8"), 6))
        os.replace(tmp, _catalog_path(label))
    except Exception as exc:                               # noqa: BLE001
        print("  ! 目录池写入失败 %s: %s" % (label, str(exc)[:80]))


def _catalog_merge(pool, items):
    """把一轮窗口并进池子。只留决策要用的字段，超上限时丢最早进池的条目。"""
    bag = pool["items"]
    for it in items:
        sid = str(it.get("Id") or "")
        if not sid:
            continue
        bag[sid] = {
            "Id": sid,
            "Name": str(it.get("Name") or ""),
            "ProductionYear": it.get("ProductionYear") or 0,
            "RecursiveItemCount": it.get("RecursiveItemCount") or 0,
            "ChildCount": it.get("ChildCount") or 0,
            "OriginalLanguage": it.get("OriginalLanguage") or "",
            "ProductionLocations": it.get("ProductionLocations") or [],
            "Genres": it.get("Genres") or [],
            "ProviderIds": it.get("ProviderIds") or {},
            "Path": it.get("Path") or "",
        }
    if len(bag) > CATALOG_MAX:
        for sid in list(bag)[: len(bag) - CATALOG_MAX]:
            bag.pop(sid, None)


def load_queue_ineligible():
    """config/source_policy.json 里 queue_eligible=false 的源。

    2026-12-11：emos.enic65.eu.org 的目录是 6 万条 vl-* 虚拟条目，**一条都不带集**
    （RecursiveItemCount/ChildCount 全 0，Episodes 200+0，PlaybackInfo 空）。
    旧逻辑给它 UNKNOWN_EPISODES=12 的兜底集数，于是它按优先级拿到 35% 名额
    （3000 条队列里 1050 条），而每一轮点它 = 8 次源搜索 + 0 产出，
    new lane 的 10 次尝试名额被吃光后报 NOJOB（实测 16:32–16:35 三轮全空）。
    判据落在**源**上、写进配置：进队列前就挡住，不是事后调阈值。
    """
    try:
        import json as _json
        with open(os.path.join(HERE, "config", "source_policy.json"),
                  encoding="utf-8") as fh:
            d = _json.load(fh) or {}
    except Exception:                                      # noqa: BLE001
        return set()
    return {str(k) for k, v in d.items()
            if isinstance(v, dict) and v.get("queue_eligible") is False}


def source_catalog(guard, label):
    """取一个源的目录：池子 + 本轮窗口，返回 (items, stats)。

    E238 的两个病一起治：
    ① **只读前 3000 条**：lite 28753 部、每次重建都从第 0 页开始，85% 的目录
       **永远进不了队列**（E223 修了翻页，翻页上限又把它变成固定切片）。
       现在每轮推进一个窗口、cursor 轮转，几轮覆盖全目录，请求量不增加。
    ② **小源每 2 小时重列一遍**：11 个源 27~2898 部，12 次/天全是同一份数据。
       池子覆盖全目录后按 QUEUE_CATALOG_TTL_H（默认 12h）刷新。
    顺带：抓取失败退回旧池 —— 以前一次 504 就让整个源从队列里消失。
    """
    pool = _catalog_load(label)
    have = len(pool["items"])
    covers = have > 0 and bool(pool["total"]) and have >= int(pool["total"])
    st = {"pool": have, "total": pool["total"], "cached": True}
    if covers and (time.time() - pool["ts"]) < CATALOG_TTL:
        return list(pool["items"].values()), st
    start = 0 if covers else int(pool["cursor"])
    st["cached"] = False
    try:
        items, total = list_source(guard, label, start=start)
    except Exception as exc:                               # noqa: BLE001
        if pool["items"]:
            st.update({"cached": True, "stale": True, "error": str(exc)[:120]})
            return list(pool["items"].values()), st
        raise
    _catalog_merge(pool, items)
    nxt = int(start) + len(items)
    if not items or (total and nxt >= total):
        nxt = 0                    # 窗口走到末尾 → 下轮从第 0 条重新开始
    pool.update({"ts": time.time(), "cursor": nxt, "total": total or pool["total"]})
    _catalog_save(label, pool)
    st.update({"pool": len(pool["items"]), "window": len(items), "next": nxt,
               "total": pool["total"]})
    return list(pool["items"].values()), st


# 2026-11-14（E077）：单源最多占队列的这个比例，防止大源垄断。
PER_SOURCE_SHARE = 0.35

# 2026-12-11（E499）：名额按源的**实际产能**分配，而不是所有源一律 0.35。
# 事故（产能官 17:0x 实测）：队列 3000 条里 mirror 1050 + ct 768 = 61% 是
# 「领了只回 hint_source_busy」的废条目，而 24h 真实出片 203 集的
# live.chapanda.sbs 只有 14 条名额。均摊名额与产能无关 → 61% 的领活机会
# 排在最不会出片的源上。改成「24h 真实出片数」归一化，自调、不写死。
QUEUE_SRC_FLOOR = int(os.environ.get("EMBYTG_QUEUE_SRC_FLOOR") or 24)
QUEUE_YIELD_WINDOW = float(os.environ.get("EMBYTG_QUEUE_YIELD_WINDOW") or 86400)
QUEUE_MIN_DEPTH = int(os.environ.get("EMBYTG_QUEUE_MIN_DEPTH") or 800)

# 2026-11-14（E079）：源的实测优先级。数值越大越优先。
# 由人工实测下载速度后写入 config/source_priority.json；
# 文件不存在时全部为 0（退回旧行为，只按集数排）。
PRIORITY_FILE = os.path.join(HERE, "config", "source_priority.json")


def load_source_priority():
    """读源优先级。**逐个字段容错** —— 一个非数值字段不能整份作废。

    2026-11-14：首版用 `{k: int(v) for ...}`，而配置里带 `_note` / `_measured`
    这类说明字段（字符串/字典），于是 `int()` 抛异常、整份返回 {}，
    优先级静默失效 —— 表现是「配置文件明明写对了，排序却没变」。
    """
    try:
        d = json.load(open(PRIORITY_FILE, encoding="utf-8"))
    except Exception:                                      # noqa: BLE001
        return {}
    out = {}
    for k, v in (d or {}).items():
        if str(k).startswith("_"):
            continue                       # 说明字段
        try:
            out[str(k)] = int(v)
        except (TypeError, ValueError):
            continue                       # 单个坏值跳过，不影响其他源
    # 2026-11-20：静态文件会腐烂 —— 源站状态天天变，而数字是人写的。
    # 有产出的源必须永远排在没产出的源前面，所以消费方每轮按**真实 ok 产出**
    # 重排一次（reprioritize_sources.rank），不再依赖有人记得跑那个脚本。
    # 回归用例 test_producing_source_outranks_dead 就是这条不变式。
    try:
        import reprioritize_sources as _RP
        _budget = {}
        try:
            with open(os.path.join(HERE, ".gha_src_budget.json"), encoding="utf-8") as f:
                _budget = (json.load(f) or {}).get("sources") or {}
        except Exception:                                  # noqa: BLE001
            pass
        live = _RP.rank(d, _budget)
        if live:
            out = live
    except Exception:                                      # noqa: BLE001
        pass                               # 重排失败退回静态值，不阻断建队列
    return out


# 2026-11-14（E078）：源站没填集数时的默认值。取 12（一季典型长度），
# 只为让条目能进队列；真实集数以源站实际枚举为准，不影响入库判断。
UNKNOWN_EPISODES = 12


def source_yield_24h(db_path=None):
    """{source_label: 最近 24h 真实入库集数}，唯一来源是 tg.db 的 source_stat。

    为什么不用 `config/source_priority.json`：那是人手写的速度表，会腐烂
    （E225 已记录）；`source_stat` 是每次下载成功/失败的运行记录，
    改完源就自动变，不需要有人回来调参 —— 用户要的「加一个源就自动生效」。
    """
    import sqlite3
    try:
        db = sqlite3.connect(db_path or os.path.join(HERE, "tg.db"), timeout=10)
        try:
            rows = db.execute(
                "select src, count(*) from source_stat "
                "where ts > ? and result = 'ok' group by src",
                (time.time() - QUEUE_YIELD_WINDOW,),
            ).fetchall()
        finally:
            db.close()
        return {str(k): int(v) for k, v in rows if k and v}
    except Exception:                                      # noqa: BLE001
        return {}


def allocate_source_caps(labels, weights, total_cap, floor, max_share):
    """按产能权重分配队列名额 → {source_label: 名额}。

    · 每个源至少 floor 条（探针位：今天零产出也还能被试到，产出后名额自动涨）；
    · 其余按 24h 出片数归一化；单源硬上限 total_cap*max_share（防垄断不变式）；
    · 产能数据全空时返回 {} —— 调用方退回旧的均摊口径，绝不在无数据时乱分。
    """
    floor = max(1, int(floor))
    total_cap = max(1, int(total_cap))
    max_cap = max(1, int(total_cap * max_share))
    labels = list(dict.fromkeys(labels))
    w = {l: max(0, int((weights or {}).get(l) or 0)) for l in labels}
    if not any(w.values()):
        return {}
    # 小队列时 floor 不能把总和撑爆（floor×n 不得超过总名额）
    floor = max(1, min(floor, total_cap // max(1, len(labels))))
    caps = {l: min(floor, max_cap) for l in labels}
    remaining = max(0, total_cap - sum(caps.values()))
    W = sum(w.values())
    # 单次按比例分配，**不做水填回流**：被硬上限截掉的额度就空着。
    # 回流会把「高产源用不完的名额」送给低产源，等于把 E499 想删的空转名额
    # 原样加回来（测试 test_surplus_not_refilled 钉住这一点）。
    for l in sorted(labels):
        if not w[l] or remaining <= 0:
            continue
        caps[l] += min(int(remaining * w[l] / W), max_cap - caps[l])
    return caps


def load_cap_dead_sources(now=None):
    """今日「有效额度已用尽」的源集合 —— 建队时直接跳过。

    判据只有一个入口 `gha_state._eff_cap_of()`（与领活时同一口径，含失败惩罚），
    不自己写第二套阈值。理由：队列每 2 小时重建，给一个今天已经发不出请求的源
    发 1050 条名额，等于把 1050 次领活机会丢进 `hint_source_busy`。
    """
    try:
        import gha_state as _GS
        now = float(now or time.time())
        with _GS._budget_lock():
            d = _GS._load_budget_unlocked()
        limits = d.get("limits") or {}
        out = set()
        for label in list((d.get("sources") or {}).keys()):
            rec = _GS._source_record(d, label, now)
            try:
                cap = _GS._eff_cap_of(rec, limits, now)
            except Exception:                              # noqa: BLE001
                continue
            if cap is None:
                continue
            if float(rec.get("day") or 0) >= float(cap):
                out.add(str(label))
        return out
    except Exception:                                      # noqa: BLE001
        return set()


def build(limit=2000, apply=False):
    # 2026-12-12 用户政策：「不再新增，库内问题优先（升级画质、补集），并追新；
    # 库内解决再解决新增；以后新增按剧新增而不是一集。」
    #
    # 停的是「发现新片子」，不是追更：已知剧集的新集由 fill 车道继续补。
    # 这里把 new 队列**写成空**（而不是留着旧的一大坨）：留旧数据等于没停——
    # runner 每轮都会从队列头部领活，文件还在就照跑。
    if os.environ.get("NEW_LANE_ON", "1") == "0":
        result = {
            "generated_at": datetime.datetime.now().astimezone().isoformat(timespec="seconds"),
            "source": DB, "lane": "new", "items": [],
            "note": "政策关闭（2026-12-12）：不再新增，库内升级/补集优先；"
                    "NEW_LANE_ON=1 可恢复。恢复后须按剧整季入队，不是一集一条。",
        }
        if apply:
            tmp = OUT + ".tmp"
            with open(tmp, "w", encoding="utf-8") as fh:
                json.dump(result, fh, ensure_ascii=False, indent=1)
            os.chmod(tmp, 0o600)
            os.replace(tmp, OUT)
        print(json.dumps(result, ensure_ascii=False, indent=1))
        return result
    existing_tmdb, existing_titles = existing_library()
    guard = SG.Guard(verbose=False)
    candidates = {}
    stats = {}
    try:
        # 2026-11-15（E110）：跳过永久禁用的源。
        # 否则每 2 小时的队列重建会把它 1050 条废条目重新灌回来，
        # 而它在 gha_state 里已被 disabled —— 队列有货但一条都领不动。
        # 2026-11-16（E144）：disabled 的正源是 config/sources_static.json；
        # 运行时预算文件只是副本（日切会清空），两边都看才不会漏。
        _disabled = set()
        try:
            import gha_state as _GS
            _conf = {k: dict(v) for k, v in _GS.static_source_conf().items()
                     if isinstance(v, dict)}
            _bd = _GS._read_json(_GS.BUDGET_FILE, {})
            for _l, _r in (_bd.get("sources") or {}).items():
                if not isinstance(_r, dict):
                    continue
                _cur = _conf.setdefault(_l, {})
                for _k in ("disabled", "daily_cap"):
                    if _k in _r and _k not in _cur:
                        _cur[_k] = _r[_k]
            _disabled = {l for l, r in _conf.items() if r.get("disabled")}
        except Exception:                                  # noqa: BLE001
            _disabled = set()
        _noqueue = load_queue_ineligible()
        # 2026-12-11（E499）：今天有效额度已用尽的源不进队列（含失败惩罚后的额度）。
        _capdead = load_cap_dead_sources()
        for label in sorted(guard.states):
            if label in _disabled:
                stats[label] = {"disabled": True}
                continue
            if label in _noqueue:
                stats[label] = {"queue_ineligible": True,
                                "why": "目录只有条目没有集（元数据源），进队列只会空转"}
                continue
            if label in _capdead:
                stats[label] = {"cap_dead": True,
                                "why": "今日有效额度已用尽（_eff_cap_of），建队不发名额"}
                continue
            try:
                items, _cat = source_catalog(guard, label)
            except Exception as exc:  # noqa: BLE001
                stats[label] = {"error": str(exc)[:160]}
                continue
            stats[label] = dict(_cat, listed=len(items), new=0)
            for item in items:
                name = str(item.get("Name") or "").strip()
                if not name:
                    continue
                tmdb = item_tmdb(item)
                nt = norm_title(name)
                if tmdb and tmdb in existing_tmdb:
                    continue
                if nt and nt in existing_titles:
                    continue
                episodes = int(
                    item.get("RecursiveItemCount")
                    or item.get("ChildCount")
                    or 0
                )
                # 2026-11-14（E078）：集数 0 **不等于**「没有集」，不能直接丢。
                # 实测 xqd.enic65.eu.org 有 7364 部，但 RecursiveItemCount /
                # ChildCount 全部返回 0 —— 它不填这两个字段。旧逻辑 `if <1: continue`
                # 把整整一个源的 7364 部全丢了，而且不报错，报表上只显示 new=0。
                # 这是「整源静默缺席」的又一例：源可用、配额无限、一条都进不来。
                # 集数未知时给一个保守默认值，让它至少能进队列参与试片。
                if episodes < 1:
                    episodes = UNKNOWN_EPISODES
                year = item_year_resolved(item)
                # 2026-12-11（E501）：**有 tmdb 却解析不出年份 → 不入队。**
                # 旧行为是照收，命名侧 fallback 成 `(未知)`，进库就造违例目录，
                # 而且 `(未知)` 不会自己变好（只有 rename 车道能修）。有 tmdb 时
                # 年份是确定信息，解析不出只可能是临时失败 → 下一轮重建会再试。
                if tmdb and year <= 0:
                    stats[label]["no_year"] = int(stats[label].get("no_year") or 0) + 1
                    continue
                key = ("tmdb", tmdb) if tmdb else ("title", nt, year)
                row = {
                    "lane": "new",
                    "video_id": int(zlib.crc32(
                        ("%s|%s" % (label, item.get("Id") or name)).encode("utf-8")
                    ) & 0x7FFFFFFF),
                    "series": name,
                    "origin_title": name,
                    "year": year,
                    "lib": lib_from_item(item),
                    "tmdb": tmdb or None,
                    "target_quality": "auto",
                    "episode_count": episodes,
                    "source_label": label,
                    "source_series_id": str(item.get("Id") or ""),
                }
                old = candidates.get(key)
                if not old or row["episode_count"] > old["episode_count"]:
                    candidates[key] = row
            stats[label]["new"] = sum(
                1 for row in candidates.values() if row["source_label"] == label
            )
    finally:
        GS.charge_guard(guard)

    rows = sorted(
        candidates.values(),
        key=lambda x: (-int(x.get("episode_count") or 0),
                       -int(x.get("year") or 0),
                       x.get("series") or ""),
    )
    deduped = {}
    _prio = load_source_priority()          # E222：去重阶段就要用优先级，提前取出
    for row in rows:
        # 2026-11-27（E222）：**主力源不该在去重里被吞掉。**
        # 去重按「集数多者胜」，而 lite.cn2gias.uk 不填 RecursiveItemCount
        # （episodes 一律走 UNKNOWN_EPISODES），于是它 28740 部的目录
        # 在同名剧上全输给 emos/aaa 的真实集数 —— 队列里 lite 条目 0 条，
        # 一个 2.8 万部的大库整天只被查 36 次。
        # 规则：优先级 >= 100 的源（人工实测确认的主力）单独占一组键，
        # 同名剧允许它在队列里另有一条，主源下不动时还有备份。
        _lab = row.get("source_label") or "?"
        _key0 = (norm_title(row.get("series")), int(row.get("year") or 0))
        key = ("src", _lab, _key0) if _prio.get(_lab, 0) >= 100 else _key0
        old = deduped.get(key)
        if not old:
            deduped[key] = row
            continue
        # Same title/year is the same show even when one source omitted TMDB.
        if (row.get("tmdb") and not old.get("tmdb")) or (
            bool(row.get("tmdb")) == bool(old.get("tmdb"))
            and int(row.get("episode_count") or 0) > int(old.get("episode_count") or 0)
        ):
            deduped[key] = row
    # 2026-11-14（E077）：不能只按「集数」排序后截断 —— 单源会垄断整个队列。
    # 实测 emby.chapanda.site 的中位集数是 151，其他源 27~37（它的计数口径
    # 按「部/含特别篇」，与别源不同源不可比），于是它永远排最前，
    # 吃掉 45% 的队列名额（2680/6000），而它是 1MB/s 的 STRM 站，
    # 根本下不动 —— 半条队排在一个传不动的源上。
    #
    # 改成「按源分摊名额」：每源最多占 PER_SOURCE_SHARE 的比例，
    # 剩下的名额再按集数优先级回填。这样大源仍能多进，但不会独占。
    # 2026-11-14（E079）：排序第一关键字改为「源能不能下」。
    # 实测同日不同源的可下载速率差三个数量级：
    #   yuntv 28.7 MB/s、emby.bangumi.ca 24.6 MB/s
    #   ct.cdn.bgp.yt 0.06、39.96.113.82-mirror 0.00、xqd 0.00
    # 而旧排序只看集数 —— 集数多的恰好是传不动的源，于是整条队列
    # 排在「下不动」的内容上，产能归零。集数多不等于能下。
    # 权重来自 config/source_priority.json（人工实测后落盘，可随时改）。
    _prio = load_source_priority()

    def _sort_key(x):
        lab = x.get("source_label") or "?"
        return (-_prio.get(lab, 0),
                -int(x.get("episode_count") or 0),
                -int(x.get("year") or 0),
                x.get("series") or "")

    rows = sorted(deduped.values(), key=_sort_key)
    total_cap = max(1, int(limit))
    per_src_cap = max(1, int(total_cap * PER_SOURCE_SHARE))   # 单源硬上限（防垄断）
    # 2026-12-11（E499）：名额 = 按 24h 真实出片归一化，而不是所有源一律 0.35。
    # `per_src_cap` 仍作为硬上限；产能数据为空时退回旧的均摊口径（_caps={}）。
    _caps = allocate_source_caps(
        [r.get("source_label") or "?" for r in rows],
        source_yield_24h(), total_cap, QUEUE_SRC_FLOOR, PER_SOURCE_SHARE)
    picked, overflow, per_count = [], [], {}
    for row in rows:
        lab = row.get("source_label") or "?"
        cap = _caps.get(lab, per_src_cap) if _caps else per_src_cap
        if per_count.get(lab, 0) < cap:
            picked.append(row)
            per_count[lab] = per_count.get(lab, 0) + 1
        else:
            overflow.append(row)
        if len(picked) >= total_cap:
            break
    # 有产能数据时不按 limit 硬填：高产能源供给不足就留一个浅一点的队列，
    # 拿低产源凑数等于把领活机会丢进 hint_source_busy（E499 的整条理由）。
    # 回填时仍守**加权名额**（不是 0.35 硬上限），只有跌破深度保险丝时才放宽到硬上限。
    _cap_lookup = _caps or {}
    _target = total_cap if not _caps else min(total_cap, max(QUEUE_MIN_DEPTH,
                                                            sum(_caps.values())))
    for row in overflow:
        if len(picked) >= _target:
            break
        lab = row.get("source_label") or "?"
        if per_count.get(lab, 0) >= _cap_lookup.get(lab, per_src_cap):
            continue
        picked.append(row)
        per_count[lab] = per_count.get(lab, 0) + 1
    if _caps and len(picked) < QUEUE_MIN_DEPTH:
        # 深度保险丝：加权名额用完还不够深 → 放宽到单源硬上限，只在必要时用
        _target = min(total_cap, QUEUE_MIN_DEPTH)
        for row in overflow:
            if len(picked) >= _target:
                break
            lab = row.get("source_label") or "?"
            if per_count.get(lab, 0) >= per_src_cap:
                continue
            picked.append(row)
            per_count[lab] = per_count.get(lab, 0) + 1
    rows = picked
    # 2026-11-21: interleave by source so the queue head is not monopolized by one source
    _buckets = {}
    for _r in rows:
        _buckets.setdefault(_r.get("source_label") or "?", []).append(_r)
    _order = [k for k, _ in sorted(_buckets.items(), key=lambda kv: -_prio.get(kv[0], 0))]
    _inter = []
    while any(_buckets.values()):
        for _l in _order:
            if _buckets[_l]:
                _inter.append(_buckets[_l].pop(0))
    rows = _inter
    _no_year = sum(int(v.get("no_year") or 0) for v in stats.values() if isinstance(v, dict))
    result = {
        "ok": True,
        "generated_at": time.strftime("%Y-%m-%dT%H:%M:%S%z"),
        "source": "source-library-catalog",
        "candidate_total": len(candidates),
        "selected": len(rows),
        "no_year_dropped": _no_year,
        "selected_by_source": per_count,
        "source_caps": _caps,
        "queue_floor": QUEUE_SRC_FLOOR,
        "episode_total": sum(int(x.get("episode_count") or 0) for x in rows),
        "sources": stats,
        "session": guard.summary(),
        "applied": bool(apply),
    }
    if apply:
        tmp = OUT + ".tmp"
        with open(tmp, "w", encoding="utf-8") as fh:
            json.dump({
                "generated_at": result["generated_at"],
                "source": result["source"],
                "lane": "new",
                "no_year_dropped": _no_year,
                "items": rows,
            }, fh, ensure_ascii=False, indent=1)
        os.chmod(tmp, 0o600)
        os.replace(tmp, OUT)
    print(json.dumps(result, ensure_ascii=False, indent=1))


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--limit", type=int, default=2000)
    ap.add_argument("--apply", action="store_true")
    args = ap.parse_args()
    build(limit=args.limit, apply=args.apply)


if __name__ == "__main__":
    main()
