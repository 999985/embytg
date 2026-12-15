#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""E614（2026-12-14）：`job_claim` 行没有 run_id —— 「claim 文件不在」这条路上没人收尾。

E587 ② 记的现象（E598 只修掉了一半）：失败退出时 `gha_cancel` 先 `find_claim(run_id)`，
**文件不在就直接 `no_claim` 返回**，`release_item` 一次都不调 → 那一集被行锁满 ttl=4h，
同 worker 可以反复重领自己的行（E598 现场 8 次白传 11.09GB 的加速器）。

根因在结构：`job_claim` 只有 (key, worker, ts, ttl)，**行本身不知道自己是哪个 run**；
`read_claims` 只能用「worker 相同 + ts ±180s」猜文件。本套钉住三件事：
  1. 行自带 run_id（`claim_item(..., run_id=)`），`read_claims` 精确配对；
  2. 老行（run_id 为 NULL）仍按旧启发式配对 —— 迁移不许改变读侧行为
     （references/state-file-migrations.md「默认值就是行为」）；
  3. 文件不在时：`gha_cancel` 按 run_id 归还、`claim_reap` 回收孤儿行；
     心跳 fresh / 年龄不足 / 文件还在 → 一律不动（M79：看不见 ≠ 死了）。
"""
import json
import os
import shutil
import sqlite3
import sys
import tempfile
import time
import unittest
from unittest import mock

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.dirname(HERE))

import claim_reap as CR          # noqa: E402
import gha_cancel as GC          # noqa: E402
import gha_state as GS           # noqa: E402

M = 60.0


class ClaimRowIdentity(unittest.TestCase):
    def setUp(self):
        self.dir = tempfile.mkdtemp(prefix="e614_claim_")
        self.claims = os.path.join(self.dir, ".gha_claims")
        os.makedirs(self.claims)
        self.db = os.path.join(self.dir, "tg.db")
        self.now = 1_797_400_000.0
        self.addCleanup(shutil.rmtree, self.dir, True)
        patches = [
            mock.patch.object(GC, "HERE", self.dir),
            mock.patch.object(GS, "HERE", self.dir),
            mock.patch.object(GS, "CLAIM_DB", self.db),
            mock.patch.object(GS, "CLAIM_DIR", self.claims),
        ]
        for p in patches:
            p.start()
            self.addCleanup(p.stop)

    # ── 工具 ─────────────────────────────────────────────────────────────
    def _claim(self, key, worker, run_id=None, age_min=0.0):
        with mock.patch("time.time", return_value=self.now - age_min * M):
            ok = GS.claim_item(key, worker, run_id=run_id)
        self.assertTrue(ok, "claim_item 必须抢到（%s/%s）" % (key, worker))
        return ok

    def _file(self, name, payload):
        p = os.path.join(self.claims, name)
        with open(p, "w", encoding="utf-8") as fh:
            json.dump(payload, fh)
        return p

    def _rows(self):
        con = sqlite3.connect(self.db)
        try:
            return con.execute("select key, worker, ts, run_id from job_claim").fetchall()
        finally:
            con.close()

    def _sweep(self, apply=False, hb="missing", min_age=None):
        with mock.patch("time.time", return_value=self.now), \
                mock.patch.object(GS, "hb_state", return_value=hb):
            return CR.sweep_orphan_claim_rows(
                apply=apply, min_age_min=min_age if min_age is not None else 30,
                now=self.now, claims_dir=self.claims)

    # ── ① 行自带身份 ─────────────────────────────────────────────────────
    def test_claim_item_persists_run_id(self):
        self._claim("tv|id:1|(1, 1)|S1E1", "slot3", run_id="20261214_043535-slot3-fill-aa")
        self.assertEqual(
            self._rows()[0][3], "20261214_043535-slot3-fill-aa")

    def test_claim_rows_by_run_returns_live_rows_only(self):
        self._claim("tv|id:1|(1, 1)|S1E1", "slot3", run_id="r-live", age_min=0)
        self._claim("tv|id:2|(1, 1)|S1E1", "slot3", run_id="r-old", age_min=300)
        with mock.patch("time.time", return_value=self.now):
            rows = GS.claim_rows_by_run("r-live")
        self.assertEqual([r[0] for r in rows], ["tv|id:1|(1, 1)|S1E1"])

    def test_reclaim_by_same_worker_backfills_missing_run_id(self):
        """迁移前的空行：同一 worker 重领时要补上 run_id，不能永远空着。"""
        con = sqlite3.connect(self.db)
        con.execute("create table job_claim(key text primary key, worker text, "
                    "ts integer, ttl integer, run_id text)")
        con.execute("insert into job_claim values(?,?,?,?,?)",
                    ("tv|id:7|(1, 2)|S1E2", "slot5", int(self.now) - 60, 14400, None))
        con.commit()
        con.close()
        self.assertTrue(GS.claim_item("tv|id:7|(1, 2)|S1E2", "slot5", run_id="r-back"))
        self.assertEqual(self._rows()[0][3], "r-back")

    # ── ② read_claims 精确配对 / 老行兜底 ────────────────────────────────
    def test_read_claims_pairs_by_run_id_not_by_timestamp(self):
        # 同一 worker 连跑两轮、行与文件时间戳全部落在 ±180s 内 —— 旧判据会串台
        self._claim("k1", "slot1", run_id="r-one", age_min=1)
        self._claim("k2", "slot1", run_id="r-two", age_min=0)
        self._file("fill.r-one.json", {"run_id": "r-one", "lane": "fill", "worker": "slot1",
                                       "ts": int(self.now - 60), "status": "running"})
        self._file("fill.r-two.json", {"run_id": "r-two", "lane": "fill", "worker": "slot1",
                                       "ts": int(self.now), "status": "running"})
        with mock.patch("time.time", return_value=self.now):
            got = {c["key"]: c.get("run_id") for c in GS.read_claims()}
        self.assertEqual(got, {"k1": "r-one", "k2": "r-two"})

    def test_legacy_null_row_still_pairs_by_timestamp(self):
        con = sqlite3.connect(self.db)
        con.execute("create table job_claim(key text primary key, worker text, "
                    "ts integer, ttl integer, run_id text)")
        con.execute("insert into job_claim values(?,?,?,?,?)",
                    ("k-legacy", "slot4", int(self.now), 14400, None))
        con.commit()
        con.close()
        self._file("upgrade.r-legacy.json",
                   {"run_id": "r-legacy", "lane": "upgrade", "worker": "slot4",
                    "ts": int(self.now), "status": "running"})
        with mock.patch("time.time", return_value=self.now):
            got = GS.read_claims()
        self.assertEqual([(c["key"], c.get("run_id")) for c in got],
                         [("k-legacy", "r-legacy")])

    # ── ③ 文件不在：回收 ────────────────────────────────────────────────
    def test_orphan_row_reported_then_reaped(self):
        self._claim("tv|id:9|(1, 3)|S1E3", "slot2", run_id="r-gone", age_min=40)
        self.assertEqual(self._sweep(apply=False), [("tv|id:9|(1, 3)|S1E3", "slot2", 40.0)])
        self.assertTrue(self._sweep(apply=True))
        self.assertEqual(self._rows(), [])

    def test_row_with_claim_file_is_kept(self):
        self._claim("k1", "slot6", run_id="r-file", age_min=90)
        self._file("upgrade.r-file.json", {"run_id": "r-file", "status": "running",
                                           "worker": "slot6", "ts": int(self.now)})
        self.assertEqual(self._sweep(), [])

    def test_young_row_without_file_is_kept(self):
        """claim_item 与 write_claim 之间有毫秒窗口：30 分钟内不动。"""
        self._claim("k1", "slot6", run_id="r-young", age_min=5)
        self.assertEqual(self._sweep(), [])

    def test_fresh_heartbeat_keeps_row(self):
        self._claim("k1", "slot6", run_id="r-live", age_min=120)
        self.assertEqual(self._sweep(hb="fresh"), [])

    def test_legacy_null_row_without_file_is_reaped(self):
        """迁移前的老行（run_id 为空）—— 这是 BACKLOG 里「run_id 为空的行数常态为 0」那一类。"""
        con = sqlite3.connect(self.db)
        con.execute("create table job_claim(key text primary key, worker text, "
                    "ts integer, ttl integer, run_id text)")
        con.execute("insert into job_claim values(?,?,?,?,?)",
                    ("k-old", "slot7", int(self.now - 50 * M), 14400, None))
        con.commit()
        con.close()
        self.assertEqual([r[0] for r in self._sweep(apply=True)], ["k-old"])
        self.assertEqual(self._rows(), [])

    # ── ④ gha_cancel：文件不在也要归还行 ────────────────────────────────
    def _cancel(self, run_id, argv=()):
        out = {}
        with mock.patch("time.time", return_value=self.now), \
                mock.patch.object(GS, "hb_state", return_value=self.hb), \
                mock.patch.object(GC, "caller_ip", return_value=self.caller), \
                mock.patch("sys.argv", ["gha_cancel.py", "--run-id", run_id] + list(argv)), \
                mock.patch("sys.stdout") as so:
            rc = GC.main()
            out["rc"] = rc
            out["stdout"] = "".join(c[0][0] for c in so.write.call_args_list)
        return out

    def test_cancel_without_claim_file_releases_row(self):
        self.hb, self.caller = "missing", ""
        self._claim("tv|id:11|(1, 4)|S1E4", "slot2", run_id="r-orphan")
        r = self._cancel("r-orphan")
        self.assertEqual(r["rc"], 0)
        path = os.path.join(self.dir, '.landings', 'events.sqlite3')
        self.assertTrue(os.path.isfile(path))
        events = sqlite3.connect(f'file:{path}?mode=ro', uri=True)
        try:
            self.assertEqual(events.execute('SELECT run_id,stage FROM events').fetchall(), [('r-orphan', 'cancelled')])
        finally:
            events.close()
        self.assertIn("released_by_run_id", r["stdout"])
        self.assertEqual(self._rows(), [])

    def test_cancel_without_claim_file_keeps_live_row(self):
        """心跳 fresh + 本机调用方：会有一轮在跑，先不动（M79）。"""
        self.hb, self.caller = "fresh", ""
        self._claim("tv|id:12|(1, 4)|S1E4", "slot2", run_id="r-live")
        r = self._cancel("r-live")
        self.assertEqual(r["rc"], 0)
        self.assertIn("no_claim_live", r["stdout"])
        self.assertEqual(len(self._rows()), 1)

    def test_cancel_consumer_self_finish_releases_even_if_heartbeat_fresh(self):
        """外部 lane 自己 ssh 回来收尾（调用方 IP 非空）必须永远放行，否则卡到超时。"""
        self.hb, self.caller = "fresh", "120.229.68.64"
        self._claim("tv|id:13|(1, 4)|S1E4", "slot5", run_id="r-ext")
        r = self._cancel("r-ext")
        self.assertIn("released_by_run_id", r["stdout"])
        self.assertEqual(self._rows(), [])

    def test_cancel_unknown_run_is_still_no_claim(self):
        self.hb, self.caller = "missing", ""
        r = self._cancel("r-never-existed")
        self.assertIn('"no_claim"', r["stdout"])
        self.assertEqual(r["rc"], 0)


if __name__ == "__main__":
    unittest.main()
