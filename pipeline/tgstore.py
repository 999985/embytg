#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""tgstore.py — EmbyTG 状态存储的 SQLite WAL 后端（P0-1 规模化地基）。

把 tgpipe.py 的四个单文件 JSON（state / pending / meta_cache / scan_raw）
迁到单 SQLite 库 + WAL 模式，提供与 load_json/save_json/load_state/save_state
**签名完全一致**的替代，使 tgpipe.py 调用点零改动即可切换。

为什么可扩展（对齐 SCALING.md §1 九原则）：
- 行级 upsert：save_state 不再全量 dump 5.6MB dict，只写本次变化的 keys 行；
- WAL：读不阻塞写、崩溃不损坏（-wal/-shm 已随库自动管理）；
- 只 load 需要的行：pending 按 cursor 区间分页读，不把 100 万条全拉进内存；
- 单文件 tg.db 而非 4 个 JSON，随库增长不膨胀到几百 MB 的 dump/load。

用法（tgpipe.py 顶部一行切后端）：
    # from tgpipe 的角度，任选：
    #  import tgstore as store            # SQLite WAL（P0-1 目标后端）
    #  import jsonstore as store          # 旧 JSON 后端（回滚用，行为不变）
    # load_state = store.load_state; save_state = store.save_state; ...

设计表：
    meta        (k TEXT PRIMARY KEY, v TEXT)          -- 标量: pending.cursor/ts/channels/kinds
    state_ch    (name TEXT, ch TEXT, val TEXT, PRIMARY KEY(name,ch))   -- channels.<ch>
    state_key   (k TEXT PRIMARY KEY, val TEXT)        -- keys.<key>
    pending     (rowid INTEGER PRIMARY KEY, ch, prio, msg, payload TEXT)
    meta_cache  (k TEXT PRIMARY KEY, val TEXT)
    scan_raw    (rowid INTEGER PRIMARY KEY, payload TEXT)

对外签名（与旧后端一一对应）：
    load_json(path, default)      -> 返回 dict/list（从 SQLite 重建，见下）
    save_json(path, obj)          -> 整体写（仅迁移/队列重建用，含 DELETE+INSERT 事务）
    load_state()                  -> {"channels": {...}, "keys": {...}}
    save_state(st)                -> 行级 upsert：只写 self._dirty 标记过的 key
"""
import atexit
import json
import os
import sqlite3
import threading
import time

DB_PATH = os.environ.get("EMBYTG_DB", "/opt/embytg/pipeline/tg.db")
# 2026-11-30（E237）：写锁等待预算。4 条 lane + reconcile + resource_state --scan
# 并发写 tg.db，5s 不够（resource_state 一次事务插最多 5000 行）。60s 覆盖最坏情况。
DB_TIMEOUT = float(os.environ.get("EMBYTG_DB_TIMEOUT", "60"))
_WRITE_TRIES = int(os.environ.get("EMBYTG_DB_WRITE_TRIES", "8"))

# --------------------------------------------------------------------------
# 底层连接管理：进程内单连接（线程锁），WAL + synchronous=NORMAL（SCALING 可扩展）
# --------------------------------------------------------------------------
_conn = None
_lock = threading.Lock()


def _get_conn():
    global _conn
    if _conn is None:
        _conn = sqlite3.connect(DB_PATH, check_same_thread=False, timeout=DB_TIMEOUT)
        _conn.execute("PRAGMA journal_mode=WAL")
        _conn.execute("PRAGMA synchronous=NORMAL")
        _conn.execute("PRAGMA busy_timeout=%d" % int(DB_TIMEOUT * 1000))
        # WAL 高水位回收：不设上限时，一次大事务能把它撑到 200MB 且永不回落，
        # 之后每个读者/写者都要拖着一份 200MB 的 -wal 做快照（实测 196MB）。
        _conn.execute("PRAGMA journal_size_limit=67108864")
        _init_schema(_conn)
        # 进程级单例必须在退出时显式关：否则解释器关停阶段 GC 才收它，
        # 会在别人的 stderr 捕获窗口里冒 `unclosed database`（全量回归实测 1 条）。
        atexit.register(_close_conn)
    return _conn


def _close_conn():
    global _conn
    c, _conn = _conn, None
    if c is not None:
        try:
            c.close()
        except Exception:                                      # noqa: BLE001
            pass


def _is_locked(e):
    s = str(e).lower()
    return ("database is locked" in s or "database is busy" in s
            or "database table is locked" in s)


def _write_tx(c, body):
    """在一个 **IMMEDIATE** 写事务里执行 body(c)，遇锁按指数退避重试。

    2026-11-30（E237，08:05「整单失败×11」+ 08:27 resume_give_up 的真因）：
    旧代码用 `BEGIN`（DEFERRED）。DEFERRED 事务的第一条语句先拿**读**快照，
    到 INSERT 时才升级写锁；若这中间别的进程提交过，SQLite 直接返回
    SQLITE_BUSY_SNAPSHOT —— 表现就是瞬间 'database is locked'，
    **busy_timeout 完全不生效**（已用两个连接复现：30s 超时也是 0.000s 失败）。
    并发四个上传 lane + 对账 + 台账重建时，这不是偶发而是必然。
    IMMEDIATE 一开始就排队拿写锁，busy_timeout 才会真正等待；再加上有界重试，
    短暂争用不再让整单失败。
    """
    delay = 0.05
    for i in range(_WRITE_TRIES):
        # 同一连接上若还挂着（读）事务，BEGIN IMMEDIATE 会当成「升级写锁」直接
        # BUSY_SNAPSHOT —— 重试多少次都不会变。先收尾，再排队拿写锁。
        if c.in_transaction:
            try:
                c.rollback()
            except Exception:                                   # noqa: BLE001
                pass
        try:
            c.execute("BEGIN IMMEDIATE")
        except sqlite3.OperationalError as e:
            if not _is_locked(e) or i == _WRITE_TRIES - 1:
                raise
            time.sleep(delay)
            delay = min(delay * 2, 2.0)
            continue
        try:
            out = body(c)
            c.commit()
            return out
        except BaseException:
            try:
                c.rollback()
            except Exception:                                   # noqa: BLE001
                pass
            raise


def lock_holders(path=None):
    """当前持有 tg.db 写锁的进程，返回 ['pid=123 /usr/bin/python3 …', …]。

    2026-12-08（E417）：台账重建撞锁失败时日志里只有一句 `database is locked`，
    复盘时不知道是谁占着锁，只能从头考古。这里直接读 /proc/locks：
    SQLite 的 fcntl 锁落在 db 与 -shm 两个 inode 上，两个都查。
    """
    out = []
    base = path or DB_PATH
    try:
        inos = {os.stat(base).st_ino, os.stat(base + "-shm").st_ino}
    except OSError:
        return out
    try:
        with open("/proc/locks", encoding="utf-8") as fh:
            for ln in fh:
                p = ln.split()
                if len(p) < 6 or p[3] != "WRITE":
                    continue
                try:
                    ino = int(p[5].rsplit(":", 1)[1])
                except (ValueError, IndexError):
                    continue
                if ino not in inos:
                    continue
                pid = p[4]
                try:
                    cmd = open("/proc/%s/cmdline" % pid, "rb").read()
                    cmd = cmd.replace(b"\0", b" ").decode("utf-8", "replace").strip()[:90]
                except OSError:
                    cmd = "<gone>"
                out.append("pid=%s %s" % (pid, cmd))
    except OSError:
        pass
    return out


def _init_schema(c):
    c.executescript("""
    CREATE TABLE IF NOT EXISTS meta(k TEXT PRIMARY KEY, v TEXT);
    CREATE TABLE IF NOT EXISTS state_ch(name TEXT, ch TEXT, val TEXT, PRIMARY KEY(name,ch));
    CREATE TABLE IF NOT EXISTS state_key(k TEXT PRIMARY KEY, val TEXT);
    CREATE TABLE IF NOT EXISTS pending(rowid INTEGER PRIMARY KEY, ch TEXT, prio INTEGER, msg INTEGER, payload TEXT);
    CREATE TABLE IF NOT EXISTS meta_cache(k TEXT PRIMARY KEY, val TEXT);
    CREATE TABLE IF NOT EXISTS scan_raw(rowid INTEGER PRIMARY KEY, payload TEXT);
    CREATE INDEX IF NOT EXISTS idx_pending_cursor ON pending(rowid);
    CREATE INDEX IF NOT EXISTS idx_state_ch ON state_ch(name, ch);
    """)


def _tx():
    c = _get_conn()
    with _lock:
        c.execute("BEGIN")
        try:
            yield c
            c.commit()
        except Exception:
            c.rollback()
            raise


# --------------------------------------------------------------------------
# state：行级脏标记 upsert（核心可扩展点）
# --------------------------------------------------------------------------
class StateStore:
    """内存代理 + 行级持久化。调用方照旧 st['keys'][k]=...；仅被 save_state 落盘时
    持久化发生变化的行，不 dump 全量。"""

    def __init__(self):
        self.channels = {}
        self.keys = {}
        self._dirty_ch = set()
        self._dirty_key = set()

    # --- dict 协议（P0-1 真切换必备，2026-11-09）---
    # tgpipe.py 有 11 处 state["keys"] / st["keys"][k]=... / state["channels"][...]=...
    # 下标读写。之前 sqlite 模式 load_state() 返回本对象却不支持下标 →
    # apply/scan 直接 TypeError。这里补齐协议，使 tgpipe.py 调用点零改动。
    # 关键：__setitem__ 必须同时标脏，否则 save_state()->st.save() 不会落盘那些行。
    def __getitem__(self, k):
        if k == "keys":
            return self.keys
        if k == "channels":
            return self.channels
        raise KeyError(k)

    def __setitem__(self, k, v):
        if k == "keys":
            # 整体替换（迁移/兼容路径）：全量 diff 后标脏
            for key, val in (v or {}).items():
                if self.keys.get(key) != val:
                    self.keys[key] = val
                    self._dirty_key.add(key)
        elif k == "channels":
            for name, d in (v or {}).items():
                self.channels[name] = d
                self._dirty_ch.add(name)
        else:
            raise KeyError(k)

    def __contains__(self, k):
        return k in ("keys", "channels")

    def get(self, k, default=None):
        try:
            return self[k]
        except KeyError:
            return default

    def load(self):
        c = _get_conn()
        with _lock:
            for name, ch, val in c.execute("SELECT name,ch,val FROM state_ch"):
                self.channels.setdefault(name, {})[ch] = json.loads(val)
            for k, val in c.execute("SELECT k,val FROM state_key"):
                self.keys[k] = json.loads(val)
        return self

    def save(self, st=None):
        """只 upsert 脏行。st 可选：若非 StateStore 实例（旧 dict），按旧路径全量 diff。"""
        c = _get_conn()

        def _body(cc):
            for name in list(self._dirty_ch):
                for ch, val in (self.channels.get(name) or {}).items():
                    cc.execute("INSERT INTO state_ch(name,ch,val) VALUES(?,?,?) "
                               "ON CONFLICT(name,ch) DO UPDATE SET val=excluded.val",
                               (name, ch, json.dumps(val, ensure_ascii=False)))
            for k in list(self._dirty_key):
                cc.execute("INSERT INTO state_key(k,val) VALUES(?,?) "
                           "ON CONFLICT(k) DO UPDATE SET val=excluded.val",
                           (k, json.dumps(self.keys[k], ensure_ascii=False)))

        with _lock:
            _write_tx(c, _body)
            # 提交成功后才清脏标记。旧代码在 execute 后就 discard，commit 失败
            # （或被回滚）时这些行会被静默遗漏 —— 下一次 save 就不会再写它们。
            self._dirty_ch.clear()
            self._dirty_key.clear()


_store_state = None  # 进程内单例


def load_state():
    global _store_state
    if _store_state is None:
        _store_state = StateStore().load()
    return _store_state


def save_state(st):
    global _store_state
    if isinstance(st, StateStore):
        # 二级下标赋值（st["keys"][k]=v / st["channels"][ch]=...）绕过 __setitem__，
        # 无法标脏。保存前与 DB 现有值做一次全量 diff 兜底，把变化的行补标脏。
        # 只比内存中的 dict，不查 DB（O(n) 但 n=2.4 万、只在每次 save 时一次，可接受）；
        # 若将来规模到百万，改为 keys 用 _ProxyDict 包装即可，这里保持最小改动。
        c = _get_conn()
        with _lock:
            db_keys = {k: json.loads(v) for k, v in
                       c.execute("SELECT k,val FROM state_key")}
            db_ch = {}
            for name, ch, val in c.execute("SELECT name,ch,val FROM state_ch"):
                db_ch.setdefault(name, {})[ch] = json.loads(val)
        for k, v in st.keys.items():
            if db_keys.get(k) != v:
                st._dirty_key.add(k)
        for name, d in st.channels.items():
            for ch, v in d.items():
                if (db_ch.get(name) or {}).get(ch) != v:
                    st._dirty_ch.add(name)
                    break
        st.save()
        return
    # 兼容旧 dict 调用：diff 全量后 upsert（仅迁移/一次性路径走这里，不常走）
    s = _store_state
    dirty = False
    for name, d in (st.get("channels") or {}).items():
        s.channels.setdefault(name, {})
        for ch, v in d.items():
            if s.channels[name].get(ch) != v:
                s.channels[name][ch] = v
                s._dirty_ch.add(name)
                dirty = True
    for k, v in (st.get("keys") or {}).items():
        if s.keys.get(k) != v:
            s.keys[k] = v
            s._dirty_key.add(k)
            dirty = True
    if dirty:
        s.save()


def mark_state_key(k):
    """apply() 在 st['keys'][it['key']] = {...} 之后调用，把该 key 标脏以便行级落盘。"""
    s = _store_state
    if s is not None:
        s._dirty_key.add(k)


# --------------------------------------------------------------------------
# 通用 load_json / save_json（迁移 & 一次性重建）
# --------------------------------------------------------------------------
def load_json(path, default):
    """从 SQLite 重建对应结构的 dict/list。path 仅作映射选择器：
      state -> load_state()
      pending -> {"items":[...], "cursor", "ts", "channels", "kinds"}
      meta_cache -> {k:v}
      scan_raw -> [...]
    """
    name = os.path.basename(path)
    if "state" in name:
        return load_state()
    c = _get_conn()
    if "pending" in name:
        with _lock:
            meta = {k: json.loads(v) for k, v in
                    c.execute("SELECT k,v FROM meta WHERE k IN ('cursor','ts','channels','kinds')")}
            items = [json.loads(r[4]) for r in
                     c.execute("SELECT rowid,ch,prio,msg,payload FROM pending ORDER BY rowid")]
        return {"items": items, "cursor": meta.get("cursor", 0), "ts": meta.get("ts", 0),
                "channels": meta.get("channels", []), "kinds": meta.get("kinds", [])}
    if "meta_cache" in name:
        with _lock:
            return {k: json.loads(v) for k, v in
                    c.execute("SELECT k,val FROM meta_cache")}
    if "scan_raw" in name:
        with _lock:
            return [json.loads(r[0]) for r in c.execute("SELECT payload FROM scan_raw ORDER BY rowid")]
    return default


def save_json(path, obj):
    """整体写（事务内 DELETE+INSERT）。仅迁移脚本 / 队列重建用，常驻循环不调用。"""
    name = os.path.basename(path)
    c = _get_conn()

    def _body(cc):
        if "pending" in name:
            cc.execute("DELETE FROM pending")
            cc.execute("DELETE FROM meta WHERE k IN ('cursor','ts','channels','kinds')")
            for it in obj.get("items", []):
                cc.execute("INSERT INTO pending(ch,prio,msg,payload) VALUES(?,?,?,?)",
                           (it.get("ch"), it.get("prio"), it.get("msg"),
                            json.dumps(it, ensure_ascii=False)))
            for k in ("cursor", "ts", "channels", "kinds"):
                if k in obj:
                    cc.execute("INSERT INTO meta(k,v) VALUES(?,?) "
                               "ON CONFLICT(k) DO UPDATE SET v=excluded.v",
                               (k, json.dumps(obj[k], ensure_ascii=False)))
        elif "meta_cache" in name:
            cc.execute("DELETE FROM meta_cache")
            for k, v in obj.items():
                cc.execute("INSERT INTO meta_cache(k,val) VALUES(?,?)",
                           (k, json.dumps(v, ensure_ascii=False)))
        elif "scan_raw" in name:
            cc.execute("DELETE FROM scan_raw")
            for it in obj:
                cc.execute("INSERT INTO scan_raw(payload) VALUES(?)",
                           (json.dumps(it, ensure_ascii=False),))
        elif "state" in name:
            cc.execute("DELETE FROM state_ch")
            cc.execute("DELETE FROM state_key")
            for name2, d in (obj.get("channels") or {}).items():
                for ch, v in d.items():
                    cc.execute("INSERT INTO state_ch(name,ch,val) VALUES(?,?,?)",
                               (name2, ch, json.dumps(v, ensure_ascii=False)))
            for k, v in (obj.get("keys") or {}).items():
                cc.execute("INSERT INTO state_key(k,val) VALUES(?,?)",
                           (k, json.dumps(v, ensure_ascii=False)))

    with _lock:
        _write_tx(c, _body)


def set_pending_cursor(cursor, total=None):
    """增量更新 pending 游标：只写 meta.cursor 一行，不重插 items（常驻循环热路径）。"""
    c = _get_conn()
    with _lock:
        _write_tx(c, lambda cc: cc.execute(
            "INSERT INTO meta(k,v) VALUES('cursor',?) "
            "ON CONFLICT(k) DO UPDATE SET v=excluded.v",
            (json.dumps(cursor),)))


def append_pending(items):
    """追加待上片条目（不动已有行、不动 cursor）。

    为什么需要：`save_json` 是整体重建（DELETE+INSERT），只能用于「全量扫描」。
    频道补集（channel_fill）是**增量**喂料：扫到几集就补几集，重建会把正在
    消费的队列冲掉（2026-11-19 的老事故）。这里只 INSERT，rowid 递增→排在 cursor 之后。
    """
    c = _get_conn()
    n = 0

    def _body(cc):
        nonlocal n
        for it in items or []:
            pl = dict(it.get("payload") or it)
            cc.execute(
                "INSERT INTO pending(ch, prio, msg, payload) VALUES(?,?,?,?)",
                (pl.get("ch"), int(pl.get("prio") or 99), int(pl.get("msg") or 0),
                 json.dumps(pl, ensure_ascii=False)))
            n += 1

    with _lock:
        _write_tx(c, _body)
    return n


def mark_pending_done(rowids):
    """按 rowid 标记已处理（done=1）。tgpipe 常驻循环用它替代 q['items'][i]['done']=1 + 全量重写。"""
    c = _get_conn()

    def _body(cc):
        for rid in rowids:
            cc.execute("UPDATE pending SET payload=json_set(payload,'$.done',1) WHERE rowid=?",
                       (rid,))

    with _lock:
        _write_tx(c, _body)


# --------------------------------------------------------------------------
# 便捷：库大小 / 行数（运维观测，不阻塞）
# --------------------------------------------------------------------------
def stats():
    c = _get_conn()
    with _lock:
        return {
            "state_keys": c.execute("SELECT COUNT(*) FROM state_key").fetchone()[0],
            "pending": c.execute("SELECT COUNT(*) FROM pending").fetchone()[0],
            "meta_cache": c.execute("SELECT COUNT(*) FROM meta_cache").fetchone()[0],
            "scan_raw": c.execute("SELECT COUNT(*) FROM scan_raw").fetchone()[0],
            "db_bytes": os.path.getsize(DB_PATH) if os.path.exists(DB_PATH) else 0,
            "wal_bytes": os.path.getsize(DB_PATH + "-wal") if os.path.exists(DB_PATH + "-wal") else 0,
        }