#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""E562 入口地板单一化：PT / chapanda 入口的「判档」与「地板数字」各只有一处真源。

两个真错（2026-12-13 实测：`resource_state` 27,579 行有宽高的行）：

① 判档手抄（M57 的第二把尺子）：
   · `chapanda_ingest` 按 `info["height"]` 判档 —— 3840x1608 宽银幕 4K（库内 5,088 行）
     被判 1080p，地板 1.5 而不是 3.0。库里 canon-2160p 且码率落在 [1.5,3.0) 的有
     **2,081 行**：全是这条口子能当「达标 1080p」放进来的形状。
     同一把尺子把 1080x1920 竖屏（16 行）判成 2160p（地板 3.0），2.5Mbps 的正常竖屏片
     会被误杀（库内 [1.5,3.0) 竖屏 1080p 3 行）。
   · `pt_ingest` 自抄 `w>=3000 or h>=2000`：没有 1440p 档（库内 12 行，2560x1440 被折成
     1080p → 地板从 2.0 掉到 1.5），也不换边（720x1280 竖屏被判 1080p，1.0Mbps 的正常
     720p 被误杀，库内 3 行）。

② 地板数字手抄：`FLOOR = {2160: 3.0, 1080: 1.5, 720: 0.6}` 在两处各抄一份；
   `best_pick.FLOOR` 改值时它们静默漂移（E248 就改过一次 2.0→3.0）。

现在的契约：**档位只许来自 `quality_gate.tier_canon`，地板只许来自 `best_pick.FLOOR`**。
本测试对每个真实形状逐点断言两条入口判决与「canon + FLOOR」完全一致，并用源码守卫
钉住「不许再出现手抄阈值表」。
"""
import inspect
import os
import re
import sys
import unittest

HERE = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, HERE)

import best_pick as BP          # noqa: E402
import quality_gate as QG       # noqa: E402
import pt_ingest as PI          # noqa: E402
import chapanda_ingest as CI    # noqa: E402
import chapanda_pick as CP      # noqa: E402

# 真实出现过的形状（宽, 高, canon 期望档）
GRID = [
    (3840, 2160, "2160p"), (3840, 1608, "2160p"), (3840, 1600, "2160p"),
    (2624, 1920, "2160p"),
    (1920, 1080, "1080p"), (1920, 816, "1080p"), (1916, 798, "1080p"),
    (2560, 1440, "1440p"), (1920, 1440, "1440p"),
    (1280, 720, "720p"), (1728, 720, "720p"), (1280, 1024, "720p"),
    (1080, 1920, "1080p"), (720, 1280, "720p"),
    (1024, 576, "sd"),
]
MBPS = [0.1, 0.2, 0.5, 1.0, 1.4, 1.5, 1.6, 1.9, 2.0, 2.5, 3.0, 3.1, 12.0]


class TestEntryGatesDelegate(unittest.TestCase):
    def test_pt_ingest_gate_equals_canon_and_floor(self):
        bad = []
        for w, h, tier in GRID:
            self.assertEqual(QG.tier_canon(w, h), tier, "%dx%d" % (w, h))
            floor = float(BP.FLOOR[tier])
            for m in MBPS:
                got, why = PI.quality_gate({"width": w, "height": h, "mbps": m})
                want = m >= floor
                if got != want or tier not in why:
                    bad.append((w, h, m, got, want, why))
        self.assertEqual(bad, [], "pt_ingest 判决偏离 canon+FLOOR：%s" % (bad[:6],))

    def test_chapanda_ingest_gate_equals_canon_and_floor(self):
        bad = []
        for w, h, tier in GRID:
            floor = float(BP.FLOOR[tier])
            for m in MBPS:
                got, t, f = CI.gate({"width": w, "height": h, "mbps": m})
                want = m >= floor
                if got != want or t != tier or f != floor:
                    bad.append((w, h, m, got, want, t, tier, f, floor))
        self.assertEqual(bad, [], "chapanda_ingest 判决偏离 canon+FLOOR：%s" % (bad[:6],))

    def test_historical_misjudgments(self):
        """三种真实形状：修前修后必须换个答案。"""
        # 宽银幕 4K 2.0Mbps：旧 chapanda 判 1080p/1.5 → 放行；现在 2160p/3.0 → 拒
        self.assertFalse(CI.gate({"width": 3840, "height": 1608, "mbps": 2.0})[0])
        # 竖屏 1080p 2.5Mbps：旧 chapanda 判 2160p/3.0 → 误杀；现在 1080p/1.5 → 放行
        self.assertTrue(CI.gate({"width": 1080, "height": 1920, "mbps": 2.5})[0])
        # 竖屏 720p 1.0Mbps：旧 pt_ingest 判 1080p/1.5 → 误杀；现在 720p/0.6 → 放行
        self.assertTrue(PI.quality_gate({"width": 720, "height": 1280, "mbps": 1.0})[0])
        # 1440p 1.6Mbps：旧 pt_ingest 折 1080p/1.5 → 放行；现在 1440p/2.0 → 拒
        self.assertFalse(PI.quality_gate({"width": 2560, "height": 1440, "mbps": 1.6})[0])
        # sd 0.2Mbps：地板 0.15，仍放行（不误杀 4:3 老片）
        self.assertTrue(PI.quality_gate({"width": 1024, "height": 576, "mbps": 0.2})[0])

    def test_chapanda_pick_annotate_delegates(self):
        p = CP.annotate({"width": 3840, "height": 1608, "mbps": 2.0})
        self.assertEqual((p["tier"], p["pass_floor"]), (2160, False))
        p = CP.annotate({"width": 3840, "height": 1608, "mbps": 3.1})
        self.assertEqual((p["tier"], p["pass_floor"]), (2160, True))
        # 1440p 有意折叠成 1080（往低报可接受），地板按 1080 的 1.5
        p = CP.annotate({"width": 2560, "height": 1440, "mbps": 1.6})
        self.assertEqual((p["tier"], p["pass_floor"]), (1080, True))
        # 未知档（tier=0）必须判死，不许掉进 FLOOR.get(t, 99) 之外的兜底
        p = CP.annotate({"width": 1024, "height": 576, "mbps": 1.0})
        self.assertEqual((p["tier"], p["pass_floor"]), (0, False))

    def test_floor_table_has_1440p(self):
        """1440p 档必须进表（E562）：否则入口只能 99 兜底或折成 1080p。"""
        self.assertEqual(BP.FLOOR.get("1440p"), 2.0)
        self.assertEqual(BP.FLOOR.get("2160p"), 3.0)
        self.assertEqual(BP.FLOOR.get("1080p"), 1.5)


class TestNoHandwrittenFloor(unittest.TestCase):
    HANDWRITTEN = re.compile(r"FLOOR\s*=\s*\{\s*(?:2160|1080|720|\"2160p\"|'2160p')")

    def test_no_copied_floor_tables(self):
        for mod, name in ((PI, "pt_ingest"), (CI, "chapanda_ingest"),
                          (CP, "chapanda_pick")):
            src = inspect.getsource(mod)
            self.assertIsNone(self.HANDWRITTEN.search(src),
                              "%s 又手抄了一份地板表（E562 已定唯一真源）" % name)

    def test_gates_delegate_to_tier_canon(self):
        for fn, label in ((PI.quality_gate, "pt_ingest.quality_gate"),
                          (CI.gate, "chapanda_ingest.gate"),
                          (CP.tier_of, "chapanda_pick.tier_of")):
            self.assertIn("tier_canon", inspect.getsource(fn),
                          "%s 没有委托唯一判档口径" % label)

    def test_chapanda_pick_floor_derived_from_best_pick(self):
        src = inspect.getsource(CP)
        self.assertIn("BP.FLOOR", src, "chapanda_pick 的地板表没有派生自 best_pick.FLOOR")
        self.assertEqual(sorted(CP.FLOOR), [720, 1080, 2160])
        self.assertEqual(CP.FLOOR, {2160: 3.0, 1080: 1.5, 720: 0.6})


if __name__ == "__main__":
    unittest.main(verbosity=2)
