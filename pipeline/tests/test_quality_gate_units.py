#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""回归：画质闸的「时长单位」与「预约旗自领」两条线上事故。

2026-11-20 早班（06:40 巡检）
--------------------------------
现象：源日配额 06:40 就烧光（562 次请求 / 28 集），四条 lane 全部
`NOJOB reason=source_budget`，24h 均值 18 集/h 掉到 4.3 集/h。

根因（一行判据错）：
`source_pull.quality_of()` 把 Emby 的 `RunTimeTicks`（100ns/秒，1e7）
原样写进 `quality["runtime"]`，而 `quality_gate.candidate_verdict()`
把这个字段当**秒**去算码率：

    3.4GB × 8 ÷ 1.44e10 ≈ 0.0019 Mbps → round → 0.00
    → tier=2160p 且 mbps < 2.0 → reason=fake_4k → 一票否决

于是所有「带 MediaSources 的真 4K 候选」都被当成假 4K。
`logs/quality_gate.jsonl` 里当日 1792 条 fake_4k 全部 `mbps=0.0`，
单集请求数从 3.14 涨到 20.07 —— 每集要多撞十几个源才可能拿到一份
没有 RunTimeTicks 的候选，源配额因此提前烧光。

第二条：`ysdq_auto` 只轮询 slot 不立预约旗，永远抢不到（lane 交接间隙
亚秒级），每轮等满 900s 后被 TimeoutStartSec=20min 杀掉，日志 11h 零输出。
立旗后 `slot_lease()` 必须**允许立旗者自己领取**，否则旗把主人也挡住。

这两条都必须能在提交前变红，所以放在这里。
"""
import os
import shutil
import sys
import tempfile
import unittest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import gha_state as GS      # noqa: E402
import quality_gate as QG   # noqa: E402
import source_pull as SP    # noqa: E402


def emby_episode(size, ticks, w=3840, h=2160):
    """源站 Episodes 接口的真实形状（Fields=MediaSources,RunTimeTicks）。"""
    return {
        "Name": "某剧 S01E01 - 2160p",
        "RunTimeTicks": ticks,
        "MediaSources": [{
            "Size": size,
            "RunTimeTicks": ticks,
            "MediaStreams": [{"Type": "Video", "Width": w, "Height": h,
                              "Codec": "hevc"}],
        }],
    }


class TestRuntimeUnitIsSeconds(unittest.TestCase):
    def test_multi_source_selection_is_shared_and_quality_first(self):
        low = {"Id": "low", "Bitrate": 8_000_000, "Size": 800,
               "MediaStreams": [{"Type": "Video", "Width": 1920, "Height": 1080,
                                  "BitRate": 8_000_000}]}
        high = {"Id": "high", "Bitrate": 3_000_000, "Size": 300,
                "MediaStreams": [{"Type": "Video", "Width": 3840, "Height": 1600,
                                   "BitRate": 3_000_000}]}
        item = {"MediaSources": [low, high], "RunTimeTicks": 9000000000}
        self.assertEqual(QG.select_media_source(item)["Id"], "high")
        self.assertEqual(SP.best_ms(item)["Id"], "high")
        self.assertEqual(QG.judge_emby_item(item)["tier"], "2160p")

    def test_multi_source_selection_is_stable_on_equal_scores(self):
        first = {"Id": "first", "Bitrate": 3_000_000,
                 "MediaStreams": [{"Type": "Video", "Width": 1920, "Height": 1080,
                                    "BitRate": 3_000_000}]}
        second = dict(first, Id="second")
        item = {"MediaSources": [first, second]}
        self.assertEqual(QG.select_media_source(item)["Id"], "first")

    def test_quality_of_converts_ticks_to_seconds(self):
        """RunTimeTicks=1.44e10（40 分钟）→ runtime 必须是 1440 秒。"""
        q = SP.quality_of(emby_episode(3455800482, 14400000000))
        self.assertEqual(q["runtime"], 1440)
        self.assertEqual(q["runtime_ticks"], 14400000000)

    def test_real_4k_candidate_is_not_vetoed(self):
        """3.4GB / 40min ≈ 19.2Mbps 的真 4K 绝不能被判 fake_4k。"""
        ep = emby_episode(3455800482, 14400000000)
        c = {"episode": ep, "size": 3455800482, "quality": SP.quality_of(ep)}
        v = QG.candidate_verdict(c, {"lib": "国漫"}, line="admit")
        self.assertNotEqual(v["reason"], "fake_4k")
        self.assertTrue(v["ok"])
        self.assertAlmostEqual(v["mbps"], 19.2, places=1)

    def test_legacy_ticks_in_runtime_are_rescued(self):
        """护栏：即使上游又把 ticks 塞进 runtime，也不能算成 0 码率。"""
        ep = emby_episode(3455800482, 14400000000)
        q = dict(SP.quality_of(ep), runtime=14400000000)
        v = QG.candidate_verdict({"episode": ep, "size": 3455800482, "quality": q},
                                 {"lib": "国漫"}, line="admit")
        self.assertNotEqual(v["reason"], "fake_4k")
        self.assertAlmostEqual(v["mbps"], 19.2, places=1)

    def test_true_fake_4k_still_rejected(self):
        """假 4K 一票否决不能被放松：码率跌破 FLOOR_MBPS 的 2160p 一律不进候选。

        2026-11-23 准入线 4.0 → 2.0 之后，原来 600MB/40min（3.33Mbps）这个样本
        已经**合法达标**，不再是假 4K。样本改为 600MB/60min = 1.33Mbps，
        真正低于 FLOOR_MBPS=2.0，考的是那条否决线本身，而不是准入线的旧数值。
        """
        ep = emby_episode(600 * 10 ** 6, 36000000000)     # 60 分钟 → 1.33Mbps
        v = QG.candidate_verdict({"episode": ep, "size": 600 * 10 ** 6,
                                  "quality": SP.quality_of(ep)},
                                 {"lib": "国漫"}, line="admit")
        self.assertFalse(v["ok"])
        self.assertEqual(v["reason"], "fake_4k")
        self.assertAlmostEqual(v["mbps"], 1.33, places=2)

    def test_fake_4k_veto_also_applies_to_stock_line(self):
        """否决线对 stock 线同样生效（stock 的 ok=True 表示「该洗」）。"""
        ep = emby_episode(600 * 10 ** 6, 36000000000)
        v = QG.candidate_verdict({"episode": ep, "size": 600 * 10 ** 6,
                                  "quality": SP.quality_of(ep)},
                                 {"lib": "国漫"}, line="stock")
        self.assertFalse(v["ok"])
        self.assertEqual(v["reason"], "fake_4k")


class TestSlotReservationOwnership(unittest.TestCase):
    """预约旗不是「谁都不能领」，而是「只有立旗的人能领」。"""

    def setUp(self):
        self._old = GS.SLOT_DIR
        GS.SLOT_DIR = tempfile.mkdtemp(prefix="slots-")
        self.addCleanup(shutil.rmtree, GS.SLOT_DIR, True)
        self.addCleanup(setattr, GS, "SLOT_DIR", self._old)

    def test_holder_can_lease_its_own_reserved_slot(self):
        self.assertTrue(GS.slot_reserve(1, "ysdq-auto", ttl=600))
        self.assertTrue(GS.slot_lease(1, "ysdq-auto", ttl=60),
                        "立旗者必须能领到自己的号，否则等于自己把自己锁死")
        self.assertFalse(GS.slot_lease(1, "hermes-ops", ttl=60),
                         "别人在旗有效期内必须让位")

    def test_unreserve_frees_the_slot(self):
        GS.slot_reserve(2, "ysdq-auto", ttl=600)
        self.assertFalse(GS.slot_lease(2, "hermes-ops", ttl=60))
        GS.slot_unreserve(2, "ysdq-auto")
        self.assertTrue(GS.slot_lease(2, "hermes-ops", ttl=60))

    def test_fill_can_preempt_waiting_emos_reservation(self):
        GS.slot_reserve(3, "emos-night-1234", ttl=600)
        self.assertTrue(GS.slot_lease(3, "runner-localhost-1235-fill", ttl=60),
                        "可执行 fill 不能被尚未使用的夜窗预约挡住")
        self.assertFalse(os.path.exists(GS._slot_reserve_path(3)),
                         "fill 接管槽位后必须消费夜窗预约，避免后续车道继续被旧旗挡住")

    def test_non_fill_still_yields_to_emos_reservation(self):
        GS.slot_reserve(4, "emos-night-1234", ttl=600)
        self.assertFalse(GS.slot_lease(4, "runner-localhost-1235-upgrade", ttl=60),
                         "upgrade 仍必须给夜窗预约让行")

    def test_run_one_releases_fill_priority_before_fallback(self):
        from pathlib import Path
        # 2026-12-16 10:37Z 起 GitHub check 每轮失败：本用例硬编码生产机路径
        # /opt/embytg-runner/run_one.sh，CI checkout 里它在 <repo>/runner/run_one.sh。
        # 先认仓内 runner/（生产不收这份镜像目录，自然退回本机路径）。
        cands = [Path(__file__).resolve().parents[2] / "runner" / "run_one.sh",
                 Path("/opt/embytg-runner/run_one.sh")]
        run_one = next((c for c in cands if c.exists()), None)
        if run_one is None:
            self.skipTest("run_one.sh 既不在仓内 runner/ 也不在 /opt/embytg-runner/")
        source = run_one.read_text(encoding="utf-8")
        fill_acquire = source.index("if ! lease_acquire fill-first; then")
        lanes_loop = source.index("for L in $LANES_ORDER; do")
        fallback = source.index('if [ "$L" = "fill" ] && [ "$SELECTED" != "1" ]; then')
        release = source.index("lease_release", fallback)
        ordinary_acquire = source.index("lease_acquire post-fill", fallback)
        loop_end = source.index("done", fallback)
        self.assertLess(fill_acquire, lanes_loop)
        self.assertLess(fallback, loop_end)
        self.assertLess(release, ordinary_acquire)


class TestStateKeyLandingAnchor(unittest.TestCase):
    """「在频道里见过」≠「已入库」——state_key 必须有落地锚点才作数。

    2026-11-20：tgpipe 清点频道时写同名键（只有 ch/msg/name），
    被 fill/new 当成已入库，6362 集（267 部剧）永远补不进来。
    """

    def setUp(self):
        import sqlite3
        import autoingest as A
        self.A = A
        self._old = A.TGDB
        self.db = tempfile.mktemp(suffix=".db")
        con = sqlite3.connect(self.db)
        con.execute("CREATE TABLE state_key(k TEXT PRIMARY KEY, val TEXT)")
        con.executemany("INSERT INTO state_key(k,val) VALUES(?,?)", [
            ("tv|id:1|(1, 2)|2160p", '{"ch": "AE9527x", "msg": 777, "name": "剧名"}'),
            ("tv|id:1|(1, 3)|2160p",
             '{"ch": "tmdb", "msg": 778, "name": "剧名 S01E03 - 2160p.mp4",'
             ' "file_id": "abc", "src": "tmdb"}'),
            ("tv|id:1|(1, 4)|1080p", "not-json"),
        ])
        con.commit()
        con.close()
        A.TGDB = self.db
        self.addCleanup(setattr, A, "TGDB", self._old)
        self.addCleanup(os.unlink, self.db)

    def test_inventory_only_key_is_not_landed(self):
        self.assertFalse(self.A.state_key_exists("tv|id:1|(1, 2)|2160p"))

    def test_landed_key_is_landed(self):
        self.assertTrue(self.A.state_key_exists("tv|id:1|(1, 3)|2160p"))

    def test_corrupt_value_is_not_landed(self):
        self.assertFalse(self.A.state_key_exists("tv|id:1|(1, 4)|1080p"))


# 2026-11-20：@YSDQBOT 从项目移除后，这条测试检查的对象（ysdq_auto.py）已不存在。
# 但**规则本身仍然有效**，且对所有用 slot 的脚本都适用：租约 TAG 必须等于脚本
# 文件名，否则 gha_state._run_is_alive 用 ps 匹配不到，会把活进程判死、把号白锁。
# 改成对现有生产脚本逐个断言，规则不随某个脚本下线而消失。
class TestSlotRunIdIsPsVisible(unittest.TestCase):
    def test_tag_matches_script_filename(self):
        import re
        import pathlib
        root = pathlib.Path(__file__).resolve().parent.parent
        checked = 0
        for p in sorted(root.glob("*.py")):
            src = p.read_text(encoding="utf-8", errors="replace")
            m = re.search(r'^TAG = "([^"]+)"', src, re.M)
            if not m:
                continue
            checked += 1
            self.assertEqual(m.group(1), p.name,
                             "%s 的 TAG 必须等于脚本文件名，否则 _run_is_alive 看不见它" % p.name)
        self.assertGreater(checked, 0, "没有任何脚本定义 TAG，检查逻辑可能失效了")


if __name__ == "__main__":
    unittest.main()
