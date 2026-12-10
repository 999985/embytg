#!/usr/bin/env python3
"""pt_reject.py —— 「确定性拒绝」记忆（按 key，带 TTL），两种用途共用一套存储。

为什么需要
----------
`pt_ingest` 会按地板线/片长把不合格的种拒掉，但**不记**这件事。
实测 2026-12-10：玫瑰丛生 S01E17（About Love 2026 S01E17 2160p，0.92GB）
ffprobe 实测 3840x1606 / 2658.9s / 2.97 Mbps < 2160p 地板 3.0 → 拒收；
`pt_b9_watch.log` 里同一条已经下过 **4 次**，每次都是「下完 → 探测 → 拒收」，
`pt_fill.py` 的 dry 列表里它还在（下次 --apply 就是第 5 次）。

同一个种子不会因为再下一次就变得合格（码率/片长是文件属性），
所以按种子 id 落一份持久拒绝，pick 阶段直接跳过。
换一个更好的种（不同 id）不受影响 —— 这正是我们要的：等更高码率的版本。

2026-12-10（指挥官，第二轮）：同一套语义被 `lowq_replace_batch` 复用了 ——
那 27 部「低于兜底线」的电影里绝大多数是**死胡同**（无更好候选 / 候选都超 12GB /
候选全是死链），而它每晚 01:10 仍然逐部重探一遍（01:13–03:22 烧掉 2 小时、
约 30 次源站解析，收益 3 部）。所以把存储层抽成 `Store`：
  · 默认实例仍是 `state/pt_reject.json`（TTL 30 天，行为与字段不变）；
  · 洗版侧用 `state/lowq_reject.json`（key = 片子 rel，条目级 TTL：7 天 / 1 天）。
不另写第二套平行实现（M7）。

与 veto.py 的区别
----------------
veto 记的是 (tmdb, season, ep)（整部剧只有假 4K），会连带影响 HTTP 车道；
这里记的是**某个具体候选/某条片子**，只影响取种或换片，不动其它源。

持久化（M30 的教训）
------------------
状态放 `pipeline/state/`，不放 `logs/`（`prune_noise.sh` 按 14 天删，TTL 是 30 天）。
主文件 + `.bak` 双写、原子 replace；`.seen` 印记区分「首次运行」与「曾经有过但丢了」，
后者要出声（写 `state/<stem>_events.jsonl` + stderr），不能静默当空名单。
"""
import json
import os
import sys
import time

HERE = os.path.dirname(os.path.abspath(__file__))
STATE_DIR = os.path.join(HERE, "state")
PATH = os.path.join(STATE_DIR, "pt_reject.json")
TTL_DAYS = 30


class Store:
    """一份拒绝名单：`state/<stem>.json` + `.bak` + `.seen` + `<stem>_events.jsonl`。

    条目可以带自己的 `ttl_days`（例：死链 1 天、无更好候选 7 天），
    没带就用本 store 的默认值 —— 这样同一份名单里能混用不同寿命，
    而判据仍然落在「产物（文件里那条记录）」上。
    """

    def __init__(self, path=None, ttl_days=TTL_DAYS, stem=None):
        self.path = path or PATH
        self.ttl_days = ttl_days
        self.stem = stem or os.path.splitext(os.path.basename(self.path))[0]

    # ---- 路径 ----
    def bak(self):
        return self.path + ".bak"

    def seen(self):
        return self.path + ".seen"

    def events(self):
        return os.path.join(os.path.dirname(self.path), self.stem + "_events.jsonl")

    # ---- 留痕 ----
    def note(self, event, extra=None):
        """状态异常留痕（只写文件 + stderr，不阻断调用方）。"""
        try:
            rec = {"ts": time.strftime("%Y-%m-%d %H:%M:%S"), "event": event,
                   **(extra or {})}
            os.makedirs(os.path.dirname(self.events()), exist_ok=True)
            with open(self.events(), "a", encoding="utf-8") as f:
                f.write(json.dumps(rec, ensure_ascii=False) + "\n")
        except Exception:                                      # noqa: BLE001
            pass
        print("⚠ %s: %s %s" % (self.stem, event, extra or ""), file=sys.stderr)

    # ---- 读写 ----
    @staticmethod
    def _read(path):
        try:
            with open(path, encoding="utf-8") as f:
                d = json.load(f)
            return d if isinstance(d, dict) else None
        except Exception:                                  # noqa: BLE001
            return None

    @staticmethod
    def _write_atomic(path, d):
        os.makedirs(os.path.dirname(path), exist_ok=True)
        tmp = path + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(d, f, ensure_ascii=False, sort_keys=True)
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp, path)

    def save(self, d):
        try:
            self._write_atomic(self.path, d)
            self._write_atomic(self.bak(), d)
            try:
                open(self.seen(), "w").close()
            except Exception:                              # noqa: BLE001
                pass
            return True
        except Exception as e:                             # noqa: BLE001
            self.note("save_failed", {"path": self.path, "err": str(e)[:200]})
            return False

    def load(self):
        """读名单；主文件坏/丢了用 .bak 补回；两份都没有但有 .seen = 丢了，要出声。"""
        d = self._read(self.path)
        if d is None:
            b = self._read(self.bak())
            if b is not None:
                d = b
                self.note("restored_from_bak", {"path": self.path, "n": len(b)})
                try:
                    self._write_atomic(self.path, d)
                except Exception:                          # noqa: BLE001
                    pass
            elif os.path.exists(self.seen()):
                d = {}
                self.note("both_files_missing", {"path": self.path})
            else:
                d = {}
                try:
                    os.makedirs(os.path.dirname(self.path), exist_ok=True)
                    open(self.seen(), "w").close()
                except Exception:                          # noqa: BLE001
                    pass
        return d

    @staticmethod
    def _key(k):
        return str(k or "").strip()

    def mark(self, key, reason, ttl_days=None, **info):
        """记一条确定性拒绝（同 key 已存在则保留首次时间，只刷新原因/TTL）。"""
        k = self._key(key)
        if not k:
            return ""
        d = self.load()
        old = d.get(k) or {}
        ent = {"ts": int(old.get("ts") or time.time()),
               "reason": str(reason or "")[:200],
               "info": {**(old.get("info") or {}), **info}}
        ttl = ttl_days if ttl_days is not None else old.get("ttl_days")
        if ttl is not None:
            ent["ttl_days"] = float(ttl)
        d[k] = ent
        self.save(d)
        return k

    def _alive(self, v, ttl_days=None):
        if not isinstance(v, dict):
            return False
        ttl = v.get("ttl_days", self.ttl_days if ttl_days is None else ttl_days)
        try:
            ttl = float(ttl)
        except (TypeError, ValueError):
            ttl = float(self.ttl_days)
        return (time.time() - int(v.get("ts") or 0)) < ttl * 86400

    def get(self, key, ttl_days=None):
        v = self.load().get(self._key(key))
        return v if self._alive(v, ttl_days) else None

    def denied(self, key, ttl_days=None):
        return self._alive(self.load().get(self._key(key)), ttl_days)

    def reason_of(self, key):
        v = self.get(key) or {}
        return (v.get("reason") or "")[:80]

    def forget(self, key):
        """删掉一条（换片成功 / 人工销账时用）。不存在则 no-op。"""
        k = self._key(key)
        d = self.load()
        if k in d:
            d.pop(k, None)
            self.save(d)
            return True
        return False

    def ttl_of(self, key):
        v = self.load().get(self._key(key)) or {}
        return float(v.get("ttl_days", self.ttl_days) or self.ttl_days)

    def stats(self, ttl_days=None):
        d = self.load()
        live = sum(1 for v in d.values() if self._alive(v, ttl_days))
        return {"total": len(d), "active": live,
                "ttl_days": ttl_days if ttl_days is not None else self.ttl_days}


# ---- 模块级默认实例（保持旧 API 逐字不变，PATH 可在运行时被替换/测试） ----
def _store():
    return Store(PATH, TTL_DAYS, stem="pt_reject")


def _bak(path=None):
    return (path or PATH) + ".bak"


def _seen(path=None):
    return (path or PATH) + ".seen"


def _events(path=None):
    return os.path.join(os.path.dirname(path or PATH), "pt_reject_events.jsonl")


def _note(event, extra=None):
    _store().note(event, extra)


def _load():
    return _store().load()


def mark(tid, reason, **info):
    return _store().mark(tid, reason, **info)


def get(tid):
    return _store().get(tid)


def denied(tid, ttl_days=TTL_DAYS):
    return _store().denied(tid, ttl_days)


def reason_of(tid):
    return _store().reason_of(tid)


def stats(ttl_days=TTL_DAYS):
    return _store().stats(ttl_days)


if __name__ == "__main__":
    print(json.dumps(stats(), ensure_ascii=False))
