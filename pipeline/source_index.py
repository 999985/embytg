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

# 索引里多了「每源名字集合 / 名字→tmdb 反查」两样东西，旧落盘文件没有 → 用版本号
# 强制作废一次，避免「签名一样就去读旧文件」把新结构读成空（那会让负向判定静默失效）。
VERSION = 2
# 目录多久内算「可信」：目录按天刷新，超过 3 天说明 catalog_sync 没在跑，此时的
# 「目录里没有」不能当否定证据（源可能这几天刚上架）。
MAX_AGE = float(os.environ.get("EMBYTG_SOURCE_INDEX_MAX_AGE") or 3 * 86400)
# 一个源目录里带 tmdb 的条目占比低于这个数，就不能用「tmdb 不在目录」推否定
# （lite.cn2gias.uk 实测 63.6% 条目没 tmdb，对它是没意义的判据）。
MIN_TMDB_SHARE = float(os.environ.get("EMBYTG_SOURCE_INDEX_MIN_TMDB_SHARE") or 0.90)


def enabled():
    return str(os.environ.get("EMBYTG_SOURCE_INDEX", "1")).strip() not in ("0", "false", "no", "off")


def neg_enabled():
    """负向判定（「目录证明这个源没有这部剧」→ 零请求跳过搜索）开关。"""
    return str(os.environ.get("EMBYTG_SOURCE_INDEX_NEG", "1")).strip() not in ("0", "false", "no", "off")


def _norm_name(s):
    """与 source_pull._norm_title 同口径：去掉空白/标点/全角符号，小写。"""
    return re.sub(r"[\s\-—–－_·:：!！?？.,，'\"“”‘’（）()\[\]【】]+",
                  "", (s or "").strip()).lower()


_lock = threading.Lock()
_cache = {"sig": None, "ts": 0.0, "tmdb": {}, "cov": {}, "names": {}, "by_name": {}}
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
    names = {}                 # label -> set(归一化名字)
    by_name = {}               # 归一化名字 -> {tmdb: year}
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
        withtmdb = 0
        names[label] = set()
        for sid, it in items.items():
            if not isinstance(it, dict):
                continue
            nm = _norm_name(it.get("Name") or it.get("OriginalTitle"))
            if nm:
                names[label].add(nm)
            tm = _tmdb_of(it)
            if not tm:
                continue
            withtmdb += 1
            year = int(it.get("ProductionYear") or 0)
            # 存 [sid, year]：year 用来做身份兜底（源站元数据可能挂错 tmdb，
            # 与 E299「大长今 2003/2005」同类），差 >1 年就不信这条。
            tmdb_map.setdefault(tm, {})[label] = [str(it.get("Id") or sid), year]
            if nm:
                _t = by_name.setdefault(nm, {})
                if tm not in _t or not _t[tm]:
                    _t[tm] = year
        cov[label] = {"have": len(items), "total": total, "ts": float(d.get("ts") or 0),
                      "covers": bool(total) and len(items) >= total,
                      "tmdb_share": (withtmdb / float(len(items))) if items else 0.0}
    return tmdb_map, cov, names, by_name


def _load_disk(sig):
    try:
        with open(INDEX_PATH, "rb") as fh:
            d = json.loads(zlib.decompress(fh.read()).decode("utf-8"))
        if d.get("sig") == sig and int(d.get("v") or 0) == VERSION:
            return (d.get("tmdb") or {}, d.get("cov") or {},
                    {k: set(v) for k, v in (d.get("names") or {}).items()},
                    d.get("by_name") or {})
    except Exception:                                          # noqa: BLE001
        pass
    return None


def _save_disk(sig, got):
    try:
        os.makedirs(os.path.dirname(INDEX_PATH), exist_ok=True)
        tmp = INDEX_PATH + ".%d.tmp" % os.getpid()
        tmdb_map, cov, names, by_name = got
        payload = {"sig": sig, "ts": time.time(), "v": VERSION, "tmdb": tmdb_map, "cov": cov,
                   "names": {k: sorted(v) for k, v in (names or {}).items()},
                   "by_name": by_name or {}}
        with open(tmp, "wb") as fh:
            fh.write(zlib.compress(json.dumps(payload, ensure_ascii=False).encode("utf-8"), 6))
        os.replace(tmp, INDEX_PATH)
    except Exception:                                          # noqa: BLE001
        pass


def _index_full():
    """(tmdb_map, cov, names, by_name)。缓存不能成为故障源：任何异常都退回空索引。"""
    empty = ({}, {}, {}, {})
    if not enabled():
        return empty
    now = time.time()
    # 签名每次都重算：11 个文件的 stat ≈ 30µs，换来「目录一变立刻重建」的确定性
    # （15 分钟 TTL 只用于「签名没变时不要重新解压落盘文件」）。
    sig = _sig()
    with _lock:
        if _cache["sig"] == sig and (now - _cache["ts"]) < TTL:
            return (_cache["tmdb"], _cache["cov"], _cache["names"], _cache["by_name"])
        got = _load_disk(sig)
        if got is None:
            try:
                got = _build()
            except Exception:                                  # noqa: BLE001
                got = empty
            _save_disk(sig, got)
        _cache.update({"sig": sig, "ts": now, "tmdb": got[0], "cov": got[1],
                       "names": got[2], "by_name": got[3]})
        return got


def index():
    """返回 (tmdb_map, cov)（兼容旧调用）。"""
    m, cov, _n, _b = _index_full()
    return m, cov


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


def _catalog_trust(cov_entry):
    """这个源的目录能不能当「没有」的否定证据：整库列全 + 目录新鲜 + tmdb 覆盖够高。"""
    if not isinstance(cov_entry, dict):
        return False
    if not cov_entry.get("covers"):
        return False                        # 没列全 → 「目录里没有」不代表源站没有
    ts = float(cov_entry.get("ts") or 0)
    if not ts or (time.time() - ts) > MAX_AGE:
        return False                        # 目录太旧（catalog_sync 没在跑）→ 不能当证据
    if float(cov_entry.get("tmdb_share") or 0) < MIN_TMDB_SHARE:
        return False                        # 条目大多没 tmdb → 「tmdb 不在」说明不了什么
    return True


def lacks(tmdb, label, names=()):
    """目录证明这个源没有这部剧 → True（调用方可零请求跳过搜索）。

    只在**最保守**的组合成立时才返回 True（任何一条不满足都回落搜索）：

      1. 该源目录可信：整库列全 + `ts` 在 MAX_AGE 内 + 带 tmdb 条目 ≥ MIN_TMDB_SHARE
      2. 目录里没有这个 tmdb
      3. 目录里也没有任何一个候选名（``names``，调用方传 title_variants）

    为什么要有第 3 条：源站条目可能挂错/漏挂 tmdb，那就只剩名字可比；
    只要同名条目在，就一律去搜（宁可多一次请求，也不误判「源没有」）。

    不做「名字 → 否定」的推断：名字是调用方给的，可能是别名，
    所以 tmdb 由 ``tmdb_for_name`` 从目录反查（只在唯一时才给）。
    """
    if not neg_enabled():
        return False
    tm = str(tmdb or "").strip()
    if not tm.isdigit() or not label:
        return False
    m, cov, nm, _b = _index_full()
    if not _catalog_trust(cov.get(label)):
        return False
    if label in (m.get(tm) or {}):
        return False
    have = nm.get(label) or set()
    if have:
        for n in names or ():
            if _norm_name(n) in have:
                return False
    return True


def tmdb_for_name(name, year=0):
    """按剧名反查 tmdb（**只在目录里唯一时**才返回，重名/重拍一律返回 ""）。

    用途：调用方只有剧名、没有 tmdb 时，先反查出 tmdb，才能用 ``lacks()``
    做「这个源没有这部剧」的判定。重名（如「大长今」2003/2005）无法区分时
    必须放弃判定 —— 宁可多搜一轮，也不能拿错剧的 tmdb 去否定源。
    """
    if not neg_enabled():
        return ""
    k = _norm_name(name)
    if not k:
        return ""
    _m, _cov, _nm, by_name = _index_full()
    cands = by_name.get(k) or {}
    if not isinstance(cands, dict) or not cands:
        return ""
    if len(cands) == 1:
        return str(next(iter(cands)))
    try:
        y = int(year or 0)
    except (TypeError, ValueError):
        y = 0
    if y:
        keep = [t for t, cy in cands.items() if not cy or abs(int(cy) - y) <= 1]
        if len(keep) == 1:
            return str(keep[0])
    return ""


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
    m, cov, _nm, by_name = _index_full()
    return {"tmdb_keys": len(m), "labels": len(cov),
            "covers": sum(1 for v in cov.values() if v.get("covers")),
            "neg": neg_enabled(),
            # 真正能用来做否定判定的源：covers + 新鲜 + tmdb 覆盖够
            "neg_labels": sorted([k for k, v in cov.items() if _catalog_trust(v)]),
            "names": len(by_name),
            "bad": len(_bad)}


if __name__ == "__main__":
    t0 = time.time()
    print(json.dumps({**stats(), "ms": int((time.time() - t0) * 1000)}, ensure_ascii=False))
