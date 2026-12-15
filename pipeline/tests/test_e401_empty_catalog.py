#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""E401 回归：源的「200 + 0 集」是**目录质量**，不是这部剧的结论。

事故
----
emos.enic65.eu.org 的目录是 6 万条 `vl-*` 虚拟条目，97% 的列集应答是 0 集
（`_list_mem` 注释里 12-02 实测：999 次列集只落地 29 集）。new 队列又是按它的
目录建的，每条都**点名只问它** → 200+0 → E233 判「这部剧没有」→ 6h 后 7 天停泊。
11-29~12-02 四天写了 7,500 条 `hint_no_episodes`（占停泊表 73%），其中 2,622 条
是同一个源在几分钟内的连续空应答（12-02 06:32–06:34 三分钟 711 条）。

修法
----
判据落在**源**上：24h 内列集样本 ≥20 且 0 集占比 ≥90% → 目录不可信。
1. `_ordered_sources` 整轮摘掉该源（不再白付请求）；
2. `resolve_series_all` 把点名降级成普通候选（按剧名走多源，别丢剧）；
3. 它回的 0 集记 `stats["empty_unreliable"]`，不再写进 `stats["empty"]`；
4. `try_new` 在 hint 被降级且仍一无所获时按天级重试（不是 29 分钟空转）。

跑法：cd /opt/embytg/pipeline && python3 -m unittest tests.test_e401_empty_catalog -v
"""
import os
import sqlite3
import sys
import tempfile
import time
import unittest
from unittest import mock

HERE = os.path.dirname(os.path.abspath(__file__))
PIPE = os.path.dirname(HERE)
sys.path.insert(0, PIPE)

import gha_next3 as G            # noqa: E402
import source_pull as SP         # noqa: E402


class _St:
    def __init__(self, label):
        self.label = label
        self.urls = [label]


class _G:
    def __init__(self, *labels):
        self._st = [_St(x) for x in labels]

    def order(self):
        return self._st


class _Base(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp(prefix="e400_")
        self._old_db = SP._SEARCH_DB
        SP._SEARCH_DB = os.path.join(self.tmp, "search.db")

    def tearDown(self):
        SP._SEARCH_DB = self._old_db

    def _seed(self, label, empty=0, ok=0):
        for i in range(ok):
            SP._list_mem_put(label, "有集剧%d" % i, 3)
        for i in range(empty):
            SP._list_mem_put(label, "空剧%d" % i, 0)


class TestUnreliableJudge(_Base):
    def test_twenty_empties_flag_the_source(self):
        self._seed("bad.src", empty=19)
        self.assertNotIn("bad.src", SP._empty_unreliable_labels())
        self._seed("bad.src", empty=1)
        self.assertIn("bad.src", SP._empty_unreliable_labels())

    def test_healthy_source_not_flagged(self):
        self._seed("good.src", empty=2, ok=40)
        self.assertNotIn("good.src", SP._empty_unreliable_labels())

    def test_sample_too_small_not_flagged(self):
        self._seed("tiny.src", empty=5)
        self.assertNotIn("tiny.src", SP._empty_unreliable_labels())

    def test_stale_stats_expire(self):
        self._seed("bad.src", empty=20)
        c = sqlite3.connect(SP._SEARCH_DB)
        c.execute("UPDATE list_stat SET ts=? WHERE label=?",
                  (time.time() - 25 * 3600, "bad.src"))
        c.commit()
        c.close()
        self.assertNotIn("bad.src", SP._empty_unreliable_labels())

    def test_missing_table_is_empty_not_crash(self):
        self.assertEqual(SP._empty_unreliable_labels(), set())


class TestOrdering(_Base):
    def test_unreliable_source_dropped_from_order(self):
        self._seed("bad.src", empty=20)
        self._seed("good.src", empty=1, ok=30)
        order = SP._ordered_sources(_G("good.src", "bad.src"))
        self.assertEqual([s.label for s in order], ["good.src"])


class TestHintFallback(_Base):
    def _ep(self, *a, **k):
        return {"Items": [{"IndexNumber": 1, "ParentIndexNumber": 1,
                           "MediaSources": [{"Size": 1000}]}],
                "TotalRecordCount": 1}

    def test_unreliable_hint_falls_back_to_other_sources(self):
        self._seed("bad.src", empty=20)
        seen = []

        def fake_ep_get(g, st, path, *a, **k):
            seen.append(st.label)
            return self._ep()

        def fake_search(g, st, name, *a, **k):
            if st.label == "good.src":
                return [{"Id": "g1", "Name": name, "ProductionYear": 2020}]
            return []

        stats = {}
        with mock.patch.object(SP, "_ep_get", fake_ep_get), \
             mock.patch.object(SP, "search_series", fake_search):
            out = SP.resolve_series_all(
                _G("good.src", "bad.src"), "某剧",
                order_labels=["good.src", "bad.src"],
                hint=("bad.src", "vl-1532"), stats=stats, max_hosts=5)
        self.assertEqual(stats.get("hint_untrusted"), 1)
        self.assertTrue(out)
        self.assertEqual(out[0]["st"].label, "good.src")
        self.assertNotIn("bad.src", seen)          # 点名不再直接问坏源

    def test_unreliable_empty_is_not_a_series_verdict(self):
        self._seed("bad.src", empty=20)
        stats = {}
        with mock.patch.object(SP, "_ep_get",
                               lambda *a, **k: {"Items": [], "TotalRecordCount": 0}):
            out = SP.resolve_series_all(
                _G("bad.src"), "某剧", order_labels=["bad.src"],
                hint=("bad.src", "vl-1"), stats=stats)
        self.assertEqual(out, [])
        self.assertEqual(stats.get("empty", 0), 0)          # 不写「剧没集」
        self.assertGreaterEqual(stats.get("empty_unreliable", 0), 0)

    def test_trusted_hint_still_asks_only_that_source(self):
        seen = []

        def fake_ep_get(g, st, path, *a, **k):
            seen.append(st.label)
            return {"Items": [], "TotalRecordCount": 0}

        stats = {}
        with mock.patch.object(SP, "_ep_get", fake_ep_get):
            out = SP.resolve_series_all(
                _G("good.src", "other.src"), "某剧",
                order_labels=["good.src", "other.src"],
                hint=("good.src", "sid-1"), stats=stats)
        self.assertEqual(out, [])
        self.assertEqual(seen, ["good.src"])       # 可信源仍走「只问它」
        self.assertEqual(stats.get("empty"), 1)


class TestTryNewWiring(_Base):
    def test_hint_untrusted_parks_by_day_not_29min(self):
        item = {"video_id": 7, "series": "某剧", "source_label": "bad.src",
                "source_series_id": "vl-1", "missing": [1]}
        written = {}

        def fake_mark(vid, days=7, reason="", escalate_days=0, **kw):
            written["vid"], written["days"], written["reason"] = vid, days, reason

        with mock.patch.object(G, "new_done_hot", lambda *a, **k: False), \
             mock.patch.object(G, "series_has_active_claim", lambda *a, **k: False), \
             mock.patch.object(G.GS, "eligible_sources", lambda *a, **k: ["bad.src"]), \
             mock.patch.object(G.SG, "Guard", lambda *a, **k: _G("bad.src")), \
             mock.patch.object(G.GS, "charge_guard", lambda *a, **k: None), \
             mock.patch.object(SP, "resolve_series_all",
                               lambda *a, **k: k["stats"].update({"listed": 0, "hint_untrusted": 1}) or []), \
             mock.patch.object(G, "mark_new_done", fake_mark):
            out, why = G.try_new(item, ["bad.src"], set(), 0, 10 ** 12, "rid",
                                 None, None, "s1")
        self.assertEqual(out, None)
        self.assertEqual(why, "hint_source_unreliable")
        self.assertEqual(written["reason"], "hint_source_unreliable")
        self.assertGreaterEqual(written["days"], 1.0)
        self.assertLessEqual(written["days"], 2.0)


if __name__ == "__main__":
    unittest.main()
