#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""E538 · 预热门不许每 10 分钟把整个挂载点在 FUSE 上重列一遍找 0 个冷文件。

背景（2026-12-12 18:2x 自省）：`/etc/cron.d/embytg_prewarm` 每 10 分钟跑
`prewarm_daemon.py --once`；G3 的 `cold_files()` 无条件 `os.walk` 整个挂载点
（9045 目录 / 27214 文件，每文件一次 stat + 一次缓存 isfile）。实测当日 104 轮里
64 轮 >60s、中位 98s、单轮最高 204s，全天累计 **8874s ≈ 2.5 小时**，几乎每轮
结论都是「无冷文件」——纯空转，还跟上传车道抢 FUSE 带宽。

冷文件只有两个来源，各自都有廉价信号：
  ① 新视频落地 → 台账 `resource_state` 条数 / `max(landed_at)` 水位上升
     → 只查这几行新片（增量，O(新片)），不 walk 全库；
  ② 缓存条目被清（cache_cap 压回 6G）→ `cache/*.json` 个数减少
     → 不知道哪些变冷，只能全量重扫。
两者都没变就复用上一轮「全暖」结论；FULL_EVERY（默认 6h）兜底台账之外落盘的
文件（手工拖入 / 秒转未登记 / 换字节）。DB 读不到、缓存目录读不到、时钟倒流、
`landed_at` 缺失的脏行，一律退回全量扫描——「观测不到」不许当成「没变化」。

本文件钉住：三态判据矩阵、增量只查新行、young 缺失行不许被水位跳过、
冷/热/视频计数不串位、以及跳过路径不写盘不探测。
"""
import json
import os
import sqlite3
import sys
import tempfile
import unittest

HERE = os.path.dirname(os.path.abspath(__file__))
PIPE = os.path.dirname(HERE)
sys.path.insert(0, PIPE)

import prewarm_daemon as pd  # noqa: E402

WARM = {"all_warm": True, "full_at": 1000.0, "cache_json": 500,
        "led_n": 27214, "led_wm": 1797071248, "led_null": 0}
SIG = {"n": 27214, "wm": 1797071248, "null": 0}


def plan(sig=SIG, cache_json=500, now=1060.0, full_every=21600, state=WARM):
    st = {"scan": state} if state else {}
    return pd.scan_plan(st, sig, cache_json, now, full_every)


class TestScanPlan(unittest.TestCase):
    def test_unchanged_is_skipped(self):
        self.assertEqual(plan()[0], "skip")

    def test_cache_grew_still_skipped(self):
        # Emby 自己扫描也会添缓存条目：变多只会更暖，不必重扫
        self.assertEqual(plan(cache_json=612)[0], "skip")

    def test_new_landing_is_incremental(self):
        kind, wm = plan(sig=dict(SIG, wm=SIG["wm"] + 1, n=SIG["n"] + 3))
        self.assertEqual(kind, "incr")
        self.assertEqual(wm, WARM["led_wm"])

    def test_count_up_but_watermark_flat_is_full(self):
        # 新行 landed_at 缺失/为 0：水位枚举不到，只能全量
        self.assertEqual(plan(sig=dict(SIG, n=SIG["n"] + 1))[0], "full")

    def test_null_landed_at_changed_is_full(self):
        self.assertEqual(plan(sig=dict(SIG, null=1))[0], "full")

    def test_cache_pruned_is_full(self):
        self.assertEqual(plan(cache_json=499)[0], "full")

    def test_backstop_elapsed_is_full(self):
        self.assertEqual(plan(now=1000.0 + 21600)[0], "full")

    def test_clock_skew_not_trusted(self):
        self.assertEqual(plan(now=500.0)[0], "full")

    def test_db_unreadable_is_full(self):
        self.assertEqual(plan(sig=None)[0], "full")

    def test_cache_dir_unreadable_is_full(self):
        self.assertEqual(plan(cache_json=-1)[0], "full")

    def test_no_state_or_not_all_warm_is_full(self):
        self.assertEqual(plan(state=None)[0], "full")
        self.assertEqual(plan(state=dict(WARM, all_warm=False))[0], "full")
        self.assertEqual(pd.scan_plan({}, SIG, 500, 1060.0, 21600)[0], "full")


class TestTree(unittest.TestCase):
    """真树：临时 MNT + 临时 CACHE + 临时台账。"""

    def setUp(self):
        self.tmp = tempfile.mkdtemp(prefix="e538_")
        self.mnt = os.path.join(self.tmp, "mnt")
        self.cache = os.path.join(self.tmp, "cache")
        self.db = os.path.join(self.tmp, "tg.db")
        os.makedirs(os.path.join(self.mnt, "Show", "Season 01"))
        os.makedirs(self.cache)
        self._old = (pd.MNT, pd.CACHE, pd.STATE, pd.DB)
        pd.MNT, pd.CACHE, pd.DB = self.mnt, self.cache, self.db
        pd.STATE = os.path.join(self.tmp, "state.json")
        con = sqlite3.connect(self.db)
        con.execute("create table resource_state (rel text, size int, landed_at int)")
        self.rows = []
        con.commit()
        con.close()

    def tearDown(self):
        pd.MNT, pd.CACHE, pd.STATE, pd.DB = self._old
        import shutil
        shutil.rmtree(self.tmp, ignore_errors=True)

    def _land(self, name, size=8, landed_at=2000):
        rel = "Show/Season 01/" + name
        with open(os.path.join(self.mnt, rel), "wb") as f:
            f.write(b"x" * size)
        con = sqlite3.connect(self.db)
        con.execute("insert into resource_state values (?,?,?)", (rel, size, landed_at))
        con.commit()
        con.close()

    def _seed_warm(self, name, size=8):
        cpath = "/mnt/embytg/Show/Season 01/" + name
        with open(os.path.join(self.cache, pd.cache_key(cpath, size) + ".json"), "w") as f:
            f.write("{}")

    def test_incr_only_looks_at_new_rows(self):
        self._land("a.mp4", landed_at=1000)
        self._land("b.mp4", landed_at=2000)
        self._seed_warm("a.mp4")
        files, wm = pd.ledger_cold(1500, 40)
        self.assertEqual([os.path.basename(h) for h, _ in files], ["b.mp4"])
        self.assertEqual(wm, 2000)

    def test_incr_skips_already_warm_new_rows(self):
        self._land("b.mp4", landed_at=2000)
        self._seed_warm("b.mp4")
        files, wm = pd.ledger_cold(1500, 40)
        self.assertEqual(files, [])
        self.assertEqual(wm, 2000)

    def test_young_missing_row_does_not_get_skipped(self):
        # 台账有、挂载点还没刷出来：水位不许越过它
        self._land("b.mp4", landed_at=2000)
        os.remove(os.path.join(self.mnt, "Show/Season 01/b.mp4"))
        self._land("c.mp4", landed_at=2100)
        files, wm = pd.ledger_cold(1500, 40, now=2000 + 60)
        self.assertEqual(wm, 1500)          # 卡在缺失行前，下一轮重看
        self.assertNotIn("c.mp4", [os.path.basename(h) for h, _ in files])

    def test_same_second_young_missing_keeps_group_pending(self):
        self._land('a.mp4')
        self._seed_warm('a.mp4')
        self._land('b.mp4')
        path = os.path.join(self.mnt, 'Show/Season 01/b.mp4')
        os.remove(path)
        files, watermark = pd.ledger_cold(1500, 40, now=2060)
        self.assertEqual((files, watermark), ([], 1500))
        with open(path, 'wb') as media:
            media.write(b'x' * 8)
        files, watermark = pd.ledger_cold(watermark, 40, now=2061)
        self.assertEqual([host for host, container in files], [path])
        self.assertEqual(watermark, 2000)

    def test_limit_cannot_split_timestamp(self):
        self._land('a.mp4')
        self._land('b.mp4')
        self._land('c.mp4', landed_at=2001)
        self.assertEqual(len(pd.ledger_new(1500, 1)), 2)
        files, watermark = pd.ledger_cold(1500, 1, now=2060)
        self.assertEqual(len(files), 1)
        self.assertEqual(watermark, 1500)

    def test_old_missing_row_is_passed(self):
        self._land("b.mp4", landed_at=2000)
        os.remove(os.path.join(self.mnt, "Show/Season 01/b.mp4"))
        files, wm = pd.ledger_cold(1500, 40, now=2000 + 7200 + 1)
        self.assertEqual(wm, 2000)

    def test_limit_stops_early(self):
        for i in range(5):
            self._land("e%d.mp4" % i, landed_at=2000 + i)
        files, wm = pd.ledger_cold(1500, 2)
        self.assertEqual(len(files), 2)
        self.assertEqual(wm, 2001)          # 只推进到处理过的那两条

    def test_full_walk_counts(self):
        self._land("a.mp4")
        self._land("b.mp4")
        self._seed_warm("a.mp4")
        stats = {}
        got = pd.cold_files(10, stats)
        self.assertEqual(stats["videos"], 2)
        self.assertEqual(stats["warm"], 1)
        self.assertEqual([os.path.basename(h) for h, _ in got], ["b.mp4"])


if __name__ == "__main__":
    unittest.main()
