#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""state_key_drift.py —— 让 dedupe 的 state_key 画质档位与磁盘真身一致。

为什么（2026-12-09 E437）：
  `relabel_quality.py` 批量把「标 2160p 实 1080p」的文件改名，但 `retitle_tmdb.py`
  当时只改 teldrive + 台账，**没动 state_key**。于是 dedupe 仍认为
  `tv|id:T|(S,E)|2160p` 存在（而磁盘上早已是 1080p），同时 `…|1080p` 不存在。
  后果：上传前的「本集已有」判据用错档位 —— 该升的 2160p 被一条幽灵 key 挡住，
  或同集被重复上片。判重键就是 (tmdb, 季, 集, 画质)，必须与磁盘一致。

做法：
  ① 磁盘真身 = resource_state 的 rel（台账就是挂载树的投影，已是唯一真源）；
  ② 同一集磁盘上**只有一个画质**时才迁移（多个画质并存说明两条 key 都合理）；
  ③ 迁移 = 新键写入 + 旧键删除，走 tgstore 行级写（复用 retitle 的同一函数）。

用法：
    python3 state_key_drift.py            # 只报告（默认）
    python3 state_key_drift.py --apply    # 迁移
"""
import argparse
import os
import re
import sqlite3
import sys
import time

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
DB = os.path.join(HERE, "tg.db")
QUAL_RE = re.compile(r"-\s*(2160p|1440p|1080p|720p|SD)(?=[.\s]|$)")
KEY_RE = re.compile(r"^tv\|id:(\d+)\|\((\d+), (\d+)\)\|(\S+)$")


def disk_map():
    """(tmdb, season, ep) -> 磁盘上出现的画质集合（来自台账 rel）。"""
    con = sqlite3.connect("file:%s?mode=ro" % DB, uri=True, timeout=30)
    rows = con.execute("select rel, coalesce(tmdb,0) from resource_state").fetchall()
    con.close()
    out = {}
    for rel, tmdb in rows:
        name = rel.rsplit("/", 1)[-1]
        m = QUAL_RE.search(name)
        if not m:
            continue
        if not tmdb:
            mm = re.search(r"\{tmdb=(\d+)\}", rel)
            tmdb = int(mm.group(1)) if mm else 0
        me = re.search(r"[Ss](\d{1,2})[Ee](\d{1,4})", name)
        if not tmdb or not me:
            continue
        out.setdefault((int(tmdb), int(me.group(1)), int(me.group(2))), set()).add(m.group(1))
    return out


def plan(dmap):
    import tgstore
    st = tgstore.load_state()
    todo = []
    for k, v in st["keys"].items():
        m = KEY_RE.match(k)
        if not m or not isinstance(v, dict):
            continue
        t, se, ep, q = int(m.group(1)), int(m.group(2)), int(m.group(3)), m.group(4)
        quals = dmap.get((t, se, ep))
        if not quals or len(quals) != 1:
            continue
        real = next(iter(quals))
        if real == q:
            continue
        nk = k[:-len(q)] + real
        if nk in st["keys"]:
            continue
        todo.append((k, nk, real, (v.get("name") or "")[:52]))
    return todo


def apply(todo):
    import tgstore
    import retitle_tmdb as RT
    st = tgstore.load_state()
    n = 0
    for k, nk, real, name in todo:
        m = KEY_RE.match(k)
        v = st["keys"].get(k) or {}
        moved = RT._migrate_state_key(v.get("name") or name, v.get("name") or name,
                                      int(m.group(1)), int(m.group(2)), int(m.group(3)),
                                      to_quality=real, from_quality=m.group(4))
        if moved:
            n += 1
        else:
            print("  ! 未迁移 %s（新键已存在或画质相同）" % k)
    return n


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--apply", action="store_true")
    ap.add_argument("--limit", type=int, default=0)
    a = ap.parse_args()
    t0 = time.time()
    dmap = disk_map()
    todo = plan(dmap)
    print("== state_key 画质漂移（%.1fs）==" % (time.time() - t0))
    print("  待迁移 %d 条（磁盘单档位、key 档位不符）" % len(todo))
    for k, nk, real, name in todo[:10]:
        print("    · %s → %s   %s" % (k, nk, name))
    if not a.apply:
        return 0
    if a.limit:
        todo = todo[:a.limit]
    n = apply(todo)
    print("  已迁移 %d / %d" % (n, len(todo)))
    return 0 if n == len(todo) else 1


if __name__ == "__main__":
    sys.exit(main())
