#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""E592（2026-12-14，进阶官）：一块尺子 + 一条线 —— 判档与「达标线」各只留一份。

两个真错（真库 27,840 行「有 size + 宽高 + 时长」的行，全量回放，不是抽样）：

① **闸门比它自己写的名字更松（E505 同一句话，换了档位）**

   `quality_gate.tier()`（`judge()` 判地板用它）的 1080p 边界是 `w>=1920 or h>=1080`，
   而命名/审计（`tier_canon`）是 `w>=1800 or h>=1000`。于是 1800–1919 宽、1000–1079 行的
   宽银幕 1080p（真库 **132 行 / 43 种形状**：1918x802 ×37、1918x816 ×13、1280x1056 ×8、
   1428x1072 ×8、1916x1076 ×7 …）被闸门判成 **720p** —— 地板 0.8 掉到 0.4，名字照写 1080p。
   720p 同理：960x718 / 1080x716（2 行）闸门判 sd、命名 720p。合计 132 行闸门**低一档**，
   0 行更严；今天真在漏的 1 行是 `神圣之路 (2025) 1918x798 / 0.79Mbps`（以「720p ok」过线，
   而 1080p 地板是 0.8）。

   守护它的回归 `TestGateNeverLooser` 断言**写反了**：`assertLessEqual(RANK[gate],
   RANK[canon])` —— 闸门更松才通过，而它的报错文案写的正是「闸门=… > canon=…（底线被绕过）」。
   判据方向反了＝检测器替故障免罪（M57/M72 同型）。本轮把方向改正，并让它跑真库形状。

② **「达标线」被手抄了 10 份**

   coverage_page / library_census / lowq_replace_batch / invariant_audit.FLOOR4K /
   webapp / stage_report / gap_report / daily_ops.bitrate_floor / build_three_queues /
   quality_watch（另有 quality_watch.STD 抄 best_pick.STD，注释还写着「改那边这里同步」）。
   今天值都等于 2.0/0.8/0.4，所以不痛；改一处就三处静默漂移（E248 把 2.0 抬到 3.0 时
   只能靠人记得）。真库回放：sd 29 行同时被 `too_low` 判「该洗」、被 coverage/census/lowq
   判「达标」—— 同一个文件两个结论。

现在的契约：
  · 判档只许 `quality_gate.tier_canon`，**闸门 `tier()` 与它同值**（不再保留「更松」的第二套边界；
    全库回放里「门比名字严」的形状是 0 行，没有需要保留的例外）；
  · 达标线只许 `quality_gate.STOCK_MIN_MBPS`（2160p 2.0 / 1080p 0.8 / 720p 0.4）；
  · 标准档只许 `best_pick.STD`。
"""
import inspect
import os
import re
import sys
import unittest

HERE = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if HERE not in sys.path:
    sys.path.insert(0, HERE)

import best_pick as BP            # noqa: E402
import quality_gate as QG         # noqa: E402
import coverage_page as CV        # noqa: E402
import library_census as LC       # noqa: E402
import lowq_replace_batch as LB   # noqa: E402
import invariant_audit as IA      # noqa: E402
import quality_watch as QW        # noqa: E402
import stage_report as SR         # noqa: E402
import daily_ops as DO            # noqa: E402
import build_three_queues as B3Q  # noqa: E402
import gap_report as GR           # noqa: E402
import webapp as WEB              # noqa: E402
import gha_finish as GF           # noqa: E402

PIPE = HERE

# 真库 132 行里的形状（每种都在 `resource_state` 里出现过，括号内是行数）
REAL_SHAPES = [
    (1918, 802),   # 37
    (1918, 816),   # 13
    (1280, 1056),  # 8
    (1428, 1072),  # 8
    (1916, 1076),  # 7
    (1918, 1036),  # 5
    (1916, 816),   # 3
    (1918, 872),   # 3
    (1918, 958),   # 2
    (1918, 1078),  # 2
    (1908, 1072),  # 2
    (960, 718),    # 2   ← sd → 720p
    (1844, 1036),  # 1
    (1912, 798),   # 1
    (1782, 1076),  # 1
    (1462, 1066),  # 1
    (1080, 716),   # 1   ← sd → 720p
]

# 边界网格（含两侧各 1 px，防止「对齐成另一种错」）
BOUNDARY = [
    (1799, 1000), (1800, 1000), (1919, 1079), (1920, 1080),
    (999, 999), (1000, 1000), (1050, 1050), (1699, 1010), (1700, 1010),
    (699, 699), (700, 700), (1199, 700), (1200, 700),
    (1280, 1024), (1728, 720), (1024, 576), (0, 0),
]


class TestGateTierIsCanon(unittest.TestCase):
    """闸门判档与命名判档必须是同一个值（E505：闸门不许比名字松）。"""

    def test_real_shapes_gate_equals_canon(self):
        bad = []
        for w, h in REAL_SHAPES:
            g, c = QG.tier(w, h), QG.tier_canon(w, h)
            if g != c:
                bad.append((w, h, g, c))
        self.assertEqual(bad, [], "闸门与命名判档不一致（真库 132 行的形状）：%s" % (bad,))

    def test_gate_never_looser_boundary(self):
        """方向守卫：RANK[gate] >= RANK[canon]（旧断言写成 <=，所以一直绿）。"""
        bad = []
        for w, h in BOUNDARY:
            g, c = QG.tier(w, h), QG.tier_canon(w, h)
            if QG.RANK[g] < QG.RANK[c]:
                bad.append((w, h, g, c))
        self.assertEqual(bad, [], "闸门比名字松（地板被绕过）：%s" % (bad,))

    def test_endcheck_uses_canon_tier(self):
        """真片回放：1918x798 / 0.79Mbps 必须判 needs_upgrade（旧闸门放过）。"""
        size, dur = 479_859_758, 4856.0
        rec = GF.floor_endcheck_verdict(size, int(dur * 1e7), 1918, 798)
        self.assertEqual(rec["tier"], "1080p")
        self.assertTrue(rec["below_floor"], rec)
        self.assertEqual(rec["reason"], "needs_upgrade")

    def test_true_4k_veto_untouched(self):
        """2160p 的边界没动：3086x1080 / 3832x1600 仍是 2160p，假 4K 一票否决照旧。"""
        for w, h in ((3086, 1080), (3832, 1600), (2880, 2160)):
            self.assertEqual(QG.tier(w, h), "2160p", "%dx%d" % (w, h))
        rec = GF.floor_endcheck_verdict(403_301_373, int(1777.3 * 1e7), 3840, 2160)
        self.assertEqual(rec["reason"], "fake_4k")


class TestFloorNumbersSingleSource(unittest.TestCase):
    """达标线 / 标准档：数字只许从 quality_gate.STOCK_MIN_MBPS / best_pick.STD 取。"""

    def test_tables_are_the_same_object(self):
        self.assertIs(CV.FLOOR, QG.STOCK_MIN_MBPS, "coverage_page 又抄了一份里程碑表")
        self.assertIs(LB.FLOOR, QG.STOCK_MIN_MBPS, "lowq_replace_batch 又抄了一份")
        self.assertEqual(IA.FLOOR4K, QG.STOCK_MIN_MBPS["2160p"], "A2 的假 4K 线自成一套")
        self.assertIs(QW.STD, BP.STD, "quality_watch 的标准档又抄了一份")

    def test_functions_follow_the_table(self):
        for w, h, want in ((3840, 2160, 2.0), (1920, 1080, 0.8), (1280, 720, 0.4),
                           (1280, 1024, 0.4), (848, 464, 0.4)):
            self.assertEqual(DO.bitrate_floor(w, h), want, "%dx%d" % (w, h))
        for name, want in (("x - 2160p.mkv", 2.0), ("x - 1080p.mkv", 0.8),
                           ("x - 720p.mkv", 0.4), ("x - SD.mkv", 0.4)):
            self.assertEqual(SR.floor_of(name), want, name)

    def test_one_edit_propagates_everywhere(self):
        """改一处：所有消费者同一轮跟随（旧实现里至少 4 处会留在旧值）。"""
        old = QG.STOCK_MIN_MBPS["1080p"]
        try:
            QG.STOCK_MIN_MBPS["1080p"] = 0.95
            self.assertEqual(CV.FLOOR.get("1080p"), 0.95)
            self.assertEqual(LB.FLOOR.get("1080p"), 0.95)
            self.assertEqual(DO.bitrate_floor(1920, 1080), 0.95)
            self.assertEqual(SR.floor_of("x - 1080p"), 0.95)
            self.assertEqual(QG.STOCK_MIN_MBPS["1080p"], 0.95)
            self.assertEqual(IA.FLOOR4K, 2.0, "改 1080p 线不该动假 4K 线")
        finally:
            QG.STOCK_MIN_MBPS["1080p"] = old

    def test_no_literal_table_left(self):
        """源码守卫：这几个文件里不许再出现手抄的 2.0/0.8/0.4 三元组。"""
        pat = re.compile(r"""["']2160p["']\s*:\s*2\.0\s*,\s*["']1080p["']\s*:\s*0\.8""")
        bad = []
        for name in ("coverage_page.py", "library_census.py", "lowq_replace_batch.py",
                     "invariant_audit.py", "quality_watch.py", "webapp.py",
                     "stage_report.py", "gap_report.py", "daily_ops.py",
                     "build_three_queues.py"):
            with open(os.path.join(PIPE, name), encoding="utf-8") as fh:
                src = fh.read()
            if pat.search(src):
                bad.append(name)
        self.assertEqual(bad, [], "又出现手抄的达标线表：%s" % (bad,))

    def test_consumers_reference_the_canonical_name(self):
        """消费者必须按名字引用（不是把值复制过来，也不是另写一个三元表达式）。"""
        need = {
            "coverage_page.py": "STOCK_MIN_MBPS",
            "library_census.py": "STOCK_MIN_MBPS",
            "lowq_replace_batch.py": "STOCK_MIN_MBPS",
            "invariant_audit.py": "STOCK_MIN_MBPS",
            "webapp.py": "STOCK_MIN_MBPS",
            "gap_report.py": "STOCK_MIN_MBPS",
            "daily_ops.py": "STOCK_MIN_MBPS",
            "quality_watch.py": "BP.STD",
            "build_three_queues.py": "bp.STD",
            "movie_quality_debt.py": "STOCK_MIN_MBPS",   # E638：存量欠账兜底线漂移补入
        }
        miss = []
        for name, token in need.items():
            with open(os.path.join(PIPE, name), encoding="utf-8") as fh:
                src = fh.read()
            if token not in src:
                miss.append((name, token))
        self.assertEqual(miss, [], "这些消费者没引用唯一真源：%s" % (miss,))


if __name__ == "__main__":
    unittest.main()
