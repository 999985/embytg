#!/usr/bin/python3
"""读回验证：证明「这一条真的读得出来」，并且把结论记在独立台账里。

为什么单独一张表
----------------
`resource_state` 每次 --scan 都是「建影子表 → 换表」，写进那一列会被重建抹掉
（E264 的 note 就是这么丢的）。读回结论必须跨重建活着，所以放 `read_verify`：
  path TEXT PRIMARY KEY, ok_at INTEGER, fail_at INTEGER, err TEXT, tries INTEGER

判据（三窗口，任一处读不出来就算失败）
  头 64KB / 50% 处 64KB / 尾部 64KB
尾部单独测是因为 teldrive 的尾读最容易超时（历史问题），而尾部读不出来
等于「不能拖进度条」。

用法
  python3 read_verify.py --rel "<rel>"        # 验一条（入库后调用）
  python3 read_verify.py --backfill 200       # 轮转验最久没验过的 200 条
  python3 read_verify.py --stats              # 覆盖率 + 失败清单
  python3 read_verify.py --retry              # 只重验失败过的
"""
import argparse
import json
import os
import sqlite3
import sys
import time

HERE = os.path.dirname(os.path.abspath(__file__))
DB = os.path.join(HERE, "tg.db")
ROOT = os.path.join(os.path.dirname(HERE), "mnt", "embytg")
CHUNK = 64 * 1024

DDL = """
CREATE TABLE IF NOT EXISTS read_verify(
  path    TEXT PRIMARY KEY,
  ok_at   INTEGER DEFAULT 0,
  fail_at INTEGER DEFAULT 0,
  err     TEXT DEFAULT '',
  tries   INTEGER DEFAULT 0
);
CREATE INDEX IF NOT EXISTS idx_rv_ok ON read_verify(ok_at);
"""


def conn(write=False):
    c = sqlite3.connect(DB, timeout=30)
    if write:
        c.executescript(DDL)
        c.commit()
    return c


def verify(rel, c=None):
    """验一条。返回 (ok, err, ms)。写 read_verify。"""
    own = c is None
    if own:
        c = conn(True)
    p = os.path.join(ROOT, rel)
    t0 = time.time()
    ok, err = True, ""
    try:
        size = os.path.getsize(p)
        if size <= 0:
            ok, err = False, "size=0"
        elif not os.path.exists(p):
            ok, err = False, "幽灵（路径不存在）"
        else:
            with open(p, "rb") as f:
                if not f.read(min(CHUNK, size)):
                    ok, err = False, "头读为空"
                elif size > CHUNK * 3:
                    f.seek(int(size * 0.5))
                    if not f.read(CHUNK):
                        ok, err = False, "中段读为空"
                    f.seek(max(0, size - CHUNK))
                    if not f.read(CHUNK):
                        ok, err = False, "尾读为空"
    except FileNotFoundError:
        ok, err = False, "幽灵（路径不存在）"
    except OSError as e:
        ok, err = False, "IOError: %s" % (str(e)[:60],)
    except Exception as e:                                   # noqa: BLE001
        ok, err = False, type(e).__name__ + ": " + str(e)[:50]
    ms = int((time.time() - t0) * 1000)
    now = int(time.time())
    if ok:
        c.execute("INSERT INTO read_verify(path,ok_at,fail_at,err,tries) VALUES(?,?,0,'',1) "
                  "ON CONFLICT(path) DO UPDATE SET ok_at=excluded.ok_at, err='', tries=tries+1",
                  (rel, now))
    else:
        c.execute("INSERT INTO read_verify(path,ok_at,fail_at,err,tries) VALUES(?,0,?,?,1) "
                  "ON CONFLICT(path) DO UPDATE SET fail_at=excluded.fail_at, err=excluded.err, "
                  "tries=tries+1", (rel, now, err))
    c.commit()
    if own:
        c.close()
    return ok, err, ms


def targets(c, mode, n):
    if mode == "retry":
        rows = c.execute("SELECT path FROM read_verify WHERE fail_at>ok_at "
                         "ORDER BY fail_at DESC LIMIT ?", (n,)).fetchall()
        return [r[0] for r in rows]
    rows = c.execute(
        "SELECT r.rel FROM resource_state r LEFT JOIN read_verify v ON v.path=r.rel "
        "WHERE v.path IS NULL OR v.ok_at=0 ORDER BY coalesce(v.ok_at,0) ASC LIMIT ?", (n,)).fetchall()
    if rows:
        return [r[0] for r in rows]
    # 全部验过一轮 → 挑最久没验的
    rows = c.execute("SELECT path FROM read_verify ORDER BY ok_at ASC LIMIT ?", (n,)).fetchall()
    return [r[0] for r in rows]


def stats(c):
    total = c.execute("SELECT count(*) FROM read_verify").fetchone()[0]
    ok = c.execute("SELECT count(*) FROM read_verify WHERE ok_at>fail_at").fetchone()[0]
    bad = c.execute("SELECT count(*) FROM read_verify WHERE fail_at>ok_at").fetchone()[0]
    led = c.execute("SELECT count(*) FROM resource_state").fetchone()[0]
    return {"台账": led, "验过": total, "可读": ok, "失败": bad,
            "覆盖": round(100.0 * ok / led, 1) if led else 0.0}


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--rel")
    ap.add_argument("--backfill", type=int, default=0)
    ap.add_argument("--retry", action="store_true")
    ap.add_argument("--stats", action="store_true")
    ap.add_argument("--workers", type=int, default=1)
    a = ap.parse_args()

    c = conn(True)
    if a.rel:
        ok, err, ms = verify(a.rel, c)
        print(("OK  " if ok else "FAIL") + " %s (%d ms) %s" % (a.rel[-50:], ms, err))
        return 0 if ok else 1

    if a.stats:
        s = stats(c)
        print("  台账 %d / 验过 %d / 可读 %d / 失败 %d / 覆盖 %.1f%%"
              % (s["台账"], s["验过"], s["可读"], s["失败"], s["覆盖"]))
        for r in c.execute("SELECT path, err FROM read_verify WHERE fail_at>ok_at "
                           "ORDER BY fail_at DESC LIMIT 20"):
            print("   ✗ %s | %s" % (r[0][-56:], r[1]))
        c.close()
        return 0

    n = a.backfill or (200 if a.retry else 0)
    if not n:
        ap.print_help()
        return 0
    todo = targets(c, "retry" if a.retry else "backfill", n)
    print("待验 %d 条" % len(todo), flush=True)
    bad = 0
    for i, rel in enumerate(todo, 1):
        ok, err, ms = verify(rel, c)
        if not ok:
            bad += 1
            print("  ✗ %s | %s" % (rel[-56:], err), flush=True)
        if i % 100 == 0:
            print("  … %d/%d 失败 %d" % (i, len(todo), bad), flush=True)
    s = stats(c)
    print("== 本轮 %d 条，失败 %d ==  覆盖 %d/%d (%.1f%%)"
          % (len(todo), bad, s["可读"], s["台账"], s["覆盖"]))
    c.close()
    return 0


if __name__ == "__main__":
    sys.exit(main())
