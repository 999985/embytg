#!/usr/bin/env python3
"""veto.py —— 「假 4K 一票否决」的持久拒绝名单。

2026-12-08（用户红线）：**假 4K 不入库。**
原来的实现是「兜底」：整部剧只有假 4K 时，为了不空集仍然收进来，只记一条
`quality_fallback.jsonl`，等事后洗版。实测这条兜底把 760 条假 4K 放进了库
（例：温暖的弦 S01E01 3840×2160 实测 1.50 Mbps，12-07 入库）。

直接改成「丢候选」会踩另一个坑：整部剧只有假 4K 时，每轮都重新搜一遍源站
（当年实测 2322 次拦截、56 部剧 × 90 轮，把源站配额和产线时间全烧掉）。

所以这里落一份「持久拒绝」：命中过假 4K 否决的 (tmdb, season, ep) 记下来，
队列侧按 TTL（默认 30 天）跳过，既不收脏片、也不反复搜。TTL 到期后允许再试一次
——源站后来补了真 4K 就能自动恢复。

2026-12-10（A26，根因修复）：**名单不能住在 logs/ 里。**
实测 08:20 全机 `find` 找不到 `fake4k_veto.json`，`denied()` 恒 False ——
12-09 21:35 还在的 46 键整份消失，于是 06:42/06:43/06:47/07:09 同一批
（百家新说 S1E1–E6、春闺梦里人 S1E1–E18）被反复探测、反复记 new_veto，
06:5x 刚加的「探测前预过滤」在名单为空时等于没生效。
机制上三条都致命：
  ① 位置错：`pipeline/logs/` 是「日志目录」——`prune_noise.sh` 按 14 天删、
     logrotate/清理脚本也盯着它，而这份状态要活 30 天（TTL）；
  ② 单副本：文件一没，历史拒绝全忘；
  ③ 全静默：`_load()` 读不到就返回 `{}`、`_save()` 异常 `pass`，
     丢了也没有任何一行日志或告警。
现在的做法：状态搬到 `pipeline/state/`（不归任何日志清理管），主文件 + `.bak`
双副本（主文件丢了下一次读写就用备份补回），写失败/双副本同时丢 → 落
`logs/veto_errors.log` 并 P2 告警（alert 自带去重）。读路径加 mtime 缓存：
预过滤会对一部剧的每一集调 `denied()`，不能每集都解析一遍 JSON。
"""
import hashlib
import json
import os
import time

HERE = os.path.dirname(os.path.abspath(__file__))
STATE_DIR = os.path.join(HERE, "state")
PATH = os.path.join(STATE_DIR, "fake4k_veto.json")
LEGACY = os.path.join(HERE, "logs", "fake4k_veto.json")   # 旧位置（只用于一次性迁移）
ERRLOG = os.path.join(HERE, "logs", "veto_errors.log")
PROD_PATH = PATH            # 导入时的生产路径：测试把 PATH 换掉后不再往生产通道写
TTL_DAYS = 30

# 文件系统时间戳是粗粒度的（本机 overlay/ext 实测 4ms 一格，同一格内等长重写
# mtime_ns 与 size 全都不变）。只靠 (mtime_ns, size) 做缓存键会读到旧名单，
# 所以「读完的 RACY_WINDOW 内」必须再用内容摘要自证（见 _load）。
RACY_WINDOW = 0.25

_CACHE = {"sig": None, "data": {}, "at": 0.0, "digest": None}


def _bak_path(path=None):
    return (path or PATH) + ".bak"


def _seen_path(path=None):
    """「这份名单曾经有过内容」的印记；与主文件同名派生，测试改 PATH 时自动隔离。"""
    return (path or PATH) + ".seen"


def _sig(path=None):
    """(路径, mtime_ns, size) —— 进程内缓存键，别的进程写过就自动失效。"""
    p = path or PATH
    try:
        st = os.stat(p)
    except OSError:
        return None
    return (p, st.st_mtime_ns, st.st_size)


def _digest(path=None):
    """内容摘要 —— 时间戳同格时用它判断「到底变没变」。NUL 表示文件不在。"""
    try:
        with open(path or PATH, "rb") as fh:
            return hashlib.blake2b(fh.read(), digest_size=16).hexdigest()
    except OSError:
        return None


def _remember(d):
    """把当前磁盘状态记进进程内缓存（sig/at/digest 必须与 d 同源）。"""
    _CACHE.update(sig=_sig(), data=d, at=time.monotonic(), digest=_digest())


def _read(path):
    """读一份名单；文件不在/坏掉都返回 None（调用方决定回退到哪一层）。"""
    try:
        with open(path, encoding="utf-8") as fh:
            d = json.load(fh)
        return d if isinstance(d, dict) else None
    except Exception:                                          # noqa: BLE001
        return None


def _note(kind, extra=None):
    """状态异常必须出声：先落一行账，再 P2 告警（alert 自带去重）。

    只在生产路径上出声：测试会把 PATH 指到临时文件，那些异常不该写进生产
    errors 日志、更不该给用户发告警。
    """
    if PATH != PROD_PATH:
        return
    rec = {"ts": int(time.time()), "kind": kind, "extra": extra or {}}
    try:
        os.makedirs(os.path.dirname(ERRLOG), exist_ok=True)
        with open(ERRLOG, "a", encoding="utf-8") as fh:
            fh.write(json.dumps(rec, ensure_ascii=False) + "\n")
    except Exception:                                          # noqa: BLE001
        pass
    try:
        import alert as A
        A.alert("P2", "veto_state",
                "假 4K 否决名单异常：%s %s" % (kind,
                                              json.dumps(extra or {}, ensure_ascii=False)[:160]))
    except Exception:                                          # noqa: BLE001
        pass


def _write_atomic(path, d):
    tmp = "%s.%d.tmp" % (path, os.getpid())
    with open(tmp, "w", encoding="utf-8") as fh:
        json.dump(d, fh, ensure_ascii=False)
        fh.flush()
        os.fsync(fh.fileno())
    os.replace(tmp, path)


def _save(d):
    """主文件 + .bak 双写；失败不抛（lane 不能因为记账挂掉），但一定留痕。"""
    ok = False
    try:
        os.makedirs(os.path.dirname(PATH), exist_ok=True)
        _write_atomic(PATH, d)
        ok = True
    except Exception as e:                                     # noqa: BLE001
        _note("save_failed", {"path": PATH, "err": str(e)[:200]})
    try:
        _write_atomic(_bak_path(), d)
    except Exception:                                          # noqa: BLE001
        pass
    if ok:
        try:
            with open(_seen_path(), "w", encoding="utf-8") as fh:
                fh.write(str(int(time.time())))
        except Exception:                                      # noqa: BLE001
            pass
        _CACHE.update(sig=_sig(), data=d, at=time.monotonic(), digest=_digest())
    return ok


def _load():
    """主文件 → .bak（并补回主文件）→ 空。

    只有「两处都没有、但 SEEN 印记在」才判定为**丢了**：那是真异常，要出声。
    读路径**绝不**回退旧位置 logs/（否则「合法清空」会被旧文件复活，见 migrate_legacy）。
    """
    sig = _sig()
    if _CACHE["at"] and _CACHE["sig"] == sig:
        # 时间戳只有 4ms 粒度：刚读完的窗口内，等长重写会让 sig 完全不变，
        # 必须用内容摘要自证；过了窗口期 mtime 才可信，直接命中缓存。
        if time.monotonic() - _CACHE["at"] > RACY_WINDOW or _digest() == _CACHE["digest"]:
            return _CACHE["data"]

    d = _read(PATH)
    if d is None:
        bak = _read(_bak_path())
        if bak is not None:
            d = bak
            try:
                os.makedirs(STATE_DIR, exist_ok=True)
                _write_atomic(PATH, d)          # 主文件被删/坏 → 用备份补回
            except Exception:                                   # noqa: BLE001
                pass
            _note("main_missing_restored_from_bak", {"keys": len(d)})
    if d is None:
        if os.path.exists(_seen_path()):
            _note("both_files_missing", {"path": PATH})
        d = {}
    _remember(d)
    return d


def migrate_legacy():
    """一次性迁移：把旧位置（logs/）的名单并进新位置。只由 `--migrate` 显式调用。

    读路径**绝不**回退旧位置 —— 否则新名单一旦被合法清空，旧文件会把它"复活"，
    而且测试改 PATH 时会误读生产文件（实测已踩）。
    """
    legacy = _read(LEGACY)
    if not legacy:
        return {"migrated": 0, "why": "no_legacy"}
    d = _load()
    n = 0
    for k, v in legacy.items():
        if k not in d:
            d[k] = v
            n += 1
    if n:
        _save(d)
    return {"migrated": n, "keys": len(d)}


def key_of(tmdb, season, ep):
    return "%s|%s|%s" % (int(tmdb or 0), int(season or 0), int(ep or 0))


def mark(tmdb, season, ep, info=None):
    """记一次否决。**过期键要重新上膛**：TTL 到期后 denied() 会放行去重探，
    重探如果还是假 4K 就会再 mark 一次 —— 旧实现 `if k not in d` 不刷新 ts，
    于是那个键永远停在过期状态，等于每轮都重新探测（与 A26 同一类「名单不生效」）。"""
    d = _load()
    k = key_of(tmdb, season, ep)
    v = d.get(k)
    expired = True
    if v:
        ts = int((v or {}).get("ts") or 0) if isinstance(v, dict) else int(v or 0)
        expired = (time.time() - ts) >= TTL_DAYS * 86400
    if k not in d or expired:
        d[k] = {"ts": int(time.time()), "info": info or {}}
        _save(d)
    return k


def denied(tmdb, season, ep, ttl_days=TTL_DAYS):
    d = _load()
    v = d.get(key_of(tmdb, season, ep))
    if not v:
        return False
    ts = int((v or {}).get("ts") or 0) if isinstance(v, dict) else int(v or 0)
    return (time.time() - ts) < ttl_days * 86400


def record(tmdb, season, ep):
    """只读返回一个 veto 记录，供 planner 审计使用。"""
    v = _load().get(key_of(tmdb, season, ep))
    return dict(v) if isinstance(v, dict) else ({"ts": int(v)} if v else None)


def stats(ttl_days=TTL_DAYS):
    d = _load()
    now = time.time()
    live = 0
    for v in d.values():
        ts = int((v or {}).get("ts") or 0) if isinstance(v, dict) else int(v or 0)
        if (now - ts) < ttl_days * 86400:
            live += 1
    return {"total": len(d), "active": live, "ttl_days": ttl_days}


def health():
    """巡检/验收用：状态文件到底在哪、在不在、备份在不在、多少键。"""
    st = stats()
    out = {"path": PATH, "exists": os.path.exists(PATH),
           "bak": _bak_path(), "bak_exists": os.path.exists(_bak_path()),
           "legacy_exists": os.path.exists(LEGACY),
           "seen": os.path.exists(_seen_path())}
    out.update(st)
    try:
        out["age_s"] = int(time.time() - os.path.getmtime(PATH)) if out["exists"] else None
    except OSError:
        out["age_s"] = None
    return out


if __name__ == "__main__":
    import sys
    if "--health" in sys.argv:
        print(json.dumps(health(), ensure_ascii=False, indent=1))
    elif "--migrate" in sys.argv:
        print(json.dumps(migrate_legacy(), ensure_ascii=False))
    else:
        print(json.dumps(stats(), ensure_ascii=False))
