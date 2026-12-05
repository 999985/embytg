"""source_index.py — 「tmdb → (源, Series Id)」索引，把新剧发现从搜索变成直取。

## 为什么要有它（2026-12-05 自省，配额黑洞第二层）

`search_series()` 已经按 (源, 剧名) 缓存 3 天，但**第一次遇到一部剧**仍然要在
每个可用源上搜一遍（今日 616 次搜索 / 100 个剧名，平均 6.2 次），
而且搜索是「剧名变体撞运气」：源站用别名/日文名的剧，搜 5 个变体也未必命中。

`cache/source_catalog/*.json.z` 里已经有每个源**整库目录**（2026-12-05 实测
12.3 万条、10.4 万条带 `ProviderIds.Tmdb`、6.8 万个唯一 tmdb）。这份数据是
`build_new_queue_from_sources.py` 为了建队列整库列出来的，已经付过配额代价，
却只用来「发现新剧」，没有回馈给取片路径。

于是：建一次 tmdb→sid 索引，取片时**先查索引点名源直取**
`/Shows/<sid>/Episodes`，命中就不发搜索请求。

量级（§四 可扩展性）：建索引 O(目录条数) ≈ 12 万条 / 1.5 秒，进程内驻留
（~30 MB），签名不变不重建；查表 O(1)。20 万集时目录涨到百万级仍是 O(N) 建、
O(1) 查，且索引落盘 `cache/source_index.json.z`，冷启动只解压不重扫。

## 只做「正向」判定

索引说「这个源有这部剧」→ 直接用 sid（省一次搜索）。
索引**不说**「这个源没有」→ 因为目录可能只覆盖了窗口（`covers=False`），
负向判定会漏片。负向跳过留给下一轮（需要先验证 covers 语义）。

`sid` 可能过期（源站重建条目会换 Id）→ 用 sid 列集失败/空列表时，
本进程内记黑名单并回落搜索，一次失败不会反复撞。
"""
import glob
import json
import os
import re
import threading
import time
import zlib

HERE = os.path.dirname(os.path.abspath(__file__))
CATALOG_DIR = os.environ.get("EMBYTG_SOURCE_CATALOG_DIR") or os.path.join(HERE, "cache", "source_catalog")
INDEX_PATH = os.environ.get("EMBYTG_SOURCE_INDEX_PATH") or os.path.join(HERE, "cache", "source_index.json.z")
# 目录是慢变量（新剧按天出现），15 分钟重建一次足够；签名（文件 mtime/size）变了立刻重建。
TTL = float(os.environ.get("EMBYTG_SOURCE_INDEX_TTL") or 900)


def enabled():
    return str(os.environ.get("EMBYTG_SOURCE_INDEX", "1")).strip() not in ("0", "false", "no", "off")


_lock = threading.Lock()
_cache = {"sig": None, "ts": 0.0, "tmdb": {}, "cov": {}}
_bad = set()                     # (tmdb, label) —— 索引 sid 实测列不出集


def _sig():
    out = []
    try:
        for p in sorted(glob.glob(os.path.join(CATALOG_DIR, "*.json.z"))):
            try:
                st = os.stat(p)
                out.append("%s:%d:%d" % (os.path.basename(p), int(st.st_mtime), st.st_size))
            except OSError:
                continue
    except Exception:                                          # noqa: BLE001
        return ""
    return "|".join(out)


def _tmdb_of(item):
    pid = item.get("ProviderIds") or {}
    if not isinstance(pid, dict):
        return ""
    v = pid.get("Tmdb") or pid.get("tmdb") or pid.get("TmdbId") or pid.get("tmdbid")
    v = str(v or "").strip()
    return v if v.isdigit() else ""


def _build():
    tmdb_map = {}
    cov = {}
    for path in sorted(glob.glob(os.path.join(CATALOG_DIR, "*.json.z"))):
        label = os.path.basename(path)[:-len(".json.z")]
        try:
            with open(path, "rb") as fh:
                d = json.loads(zlib.decompress(fh.read()).decode("utf-8"))
        except Exception:                                      # noqa: BLE001
            continue
        items = d.get("items") or {}
        if not isinstance(items, dict):
            continue
        total = int(d.get("total") or 0)
        cov[label] = {"have": len(items), "total": total, "ts": float(d.get("ts") or 0),
                      "covers": bool(total) and len(items) >= total}
        for sid, it in items.items():
            if not isinstance(it, dict):
                continue
            tm = _tmdb_of(it)
            if not tm:
                continue
            # 存 [sid, year]：year 用来做身份兜底（源站元数据可能挂错 tmdb，
            # 与 E299「大长今 2003/2005」同类），差 >1 年就不信这条。
            tmdb_map.setdefault(tm, {})[label] = [str(it.get("Id") or sid),
                                                  int(it.get("ProductionYear") or 0)]
    return tmdb_map, cov


def _load_disk(sig):
    try:
        with open(INDEX_PATH, "rb") as fh:
            d = json.loads(zlib.decompress(fh.read()).decode("utf-8"))
        if d.get("sig") == sig:
            return d.get("tmdb") or {}, d.get("cov") or {}
    except Exception:                                          # noqa: BLE001
        pass
    return None


def _save_disk(sig, tmdb_map, cov):
    try:
        os.makedirs(os.path.dirname(INDEX_PATH), exist_ok=True)
        tmp = INDEX_PATH + ".%d.tmp" % os.getpid()
        payload = {"sig": sig, "ts": time.time(), "tmdb": tmdb_map, "cov": cov}
        with open(tmp, "wb") as fh:
            fh.write(zlib.compress(json.dumps(payload, ensure_ascii=False).encode("utf-8"), 6))
        os.replace(tmp, INDEX_PATH)
    except Exception:                                          # noqa: BLE001
        pass


def index():
    """返回 (tmdb_map, cov)。缓存不能成为故障源：任何异常都退回空索引。"""
    if not enabled():
        return {}, {}
    now = time.time()
    # 签名每次都重算：11 个文件的 stat ≈ 30µs，换来「目录一变立刻重建」的确定性
    # （15 分钟 TTL 只用于「签名没变时不要重新解压落盘文件」）。
    sig = _sig()
    with _lock:
        if _cache["sig"] == sig and (now - _cache["ts"]) < TTL:
            return _cache["tmdb"], _cache["cov"]
        got = _load_disk(sig)
        if got is None:
            try:
                got = _build()
            except Exception:                                  # noqa: BLE001
                got = ({}, {})
            _save_disk(sig, got[0], got[1])
        _cache.update({"sig": sig, "ts": now, "tmdb": got[0], "cov": got[1]})
        return got[0], got[1]


def sid_for(tmdb, label, year=0):
    """这个源（按目录）给这部剧的 Series Id；不知道返回 ""。

    ``year`` 已知时做身份兜底：目录里那条的年份差 >1 年就**不信**这个 sid
    （宁可按剧名去搜，也不要下错一部剧 —— E299「大长今」）。
    """
    tm = str(tmdb or "").strip()
    if not tm.isdigit() or not label:
        return ""
    if (tm, label) in _bad:
        return ""
    m, _ = index()
    ent = (m.get(tm) or {}).get(label)
    if not ent:
        return ""
    if isinstance(ent, list):
        sid, ent_year = ent[0], int(ent[1] or 0)
    else:                                              # 兼容旧索引（纯 sid）
        sid, ent_year = str(ent), 0
    try:
        y = int(year or 0)
    except (TypeError, ValueError):
        y = 0
    if y and ent_year and abs(ent_year - y) > 1:
        return ""
    return sid


def mark_bad(tmdb, label):
    """sid 实测列不出集（源站换过 Id / 条目被删）→ 本进程内不再信它。"""
    tm = str(tmdb or "").strip()
    if tm and label:
        _bad.add((tm, label))


def prefer(order, tmdb):
    """把索引已知有这部剧的源稳定前移，其余保持原顺序。

    这是「点名源直取」的一半收益：省掉搜索请求；另一半是**不用把每个源都试一遍**
    —— fill 的 max_hosts=2 在前两个真命中源上就到顶了，后面的源连列集都不用发。
    """
    tm = str(tmdb or "").strip()
    if not tm.isdigit() or not order:
        return order
    m, _ = index()
    have = m.get(tm) or {}
    if not have:
        return order
    hot, cold = [], []
    for st in order:
        label = getattr(st, "label", "")
        if have.get(label) and (tm, label) not in _bad:
            hot.append(st)
        else:
            cold.append(st)
    return hot + cold


def stats():
    m, cov = index()
    return {"tmdb_keys": len(m), "labels": len(cov),
            "covers": sum(1 for v in cov.values() if v.get("covers")),
            "bad": len(_bad)}


if __name__ == "__main__":
    t0 = time.time()
    print(json.dumps({**stats(), "ms": int((time.time() - t0) * 1000)}, ensure_ascii=False))
