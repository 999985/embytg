#!/usr/bin/env python3
"""4K 裁切形态的假 4K 底线（E505，2026-12-12 质量官）。

现象（12-12 00:28，真账）：
  `quality_fallback.jsonl` 里 念念有词 S01E01 记了
  `{"label": "2160p", "mbps": 1.41, "reason": "below_admit_line"}`
  —— 名字要写成 `- 2160p`，码率 1.41 < 2.0，假 4K 一票否决却没响。

根因：
  `quality_gate.tier()` 用 `w>=3840 or h>=2160` 判 2160p，而真 4K 几乎都是裁切编码：
  MobLand S02E06 = 3832x1600、达顿牧场 S01E06 = 3832x1920、塔尔萨之王 S04E04 = 3832x1632、
  私人订制 = 3086x1080（宽差 8 px / 几百 px）。这些被 tier 判成 1440p，
  而命名走 `tgpipe.parse_quality`（w>=3000 → 2160p）→ 「名字 2160p、底线管不着」。
  竖屏 4K（2160x3840）同病：不换边就判成 1080p。

守的规则：**闸门的 2160p 判定不许比它自己写的名字更松**。
"""
import os
import sys
import unittest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import quality_gate as QG  # noqa: E402
import tgpipe  # noqa: E402


class TestCropShapesAre4K(unittest.TestCase):
    def test_cropped_4k_is_2160p(self):
        for w, h in [(3832, 1600), (3832, 1920), (3832, 1632), (3840, 1608),
                     (3086, 1080), (3000, 1600), (3840, 2160)]:
            self.assertEqual(QG.tier(w, h), "2160p", "%dx%d 应判 2160p" % (w, h))

    def test_portrait_4k(self):
        self.assertEqual(QG.tier(2160, 3840), "2160p")
        self.assertEqual(QG.tier(1080, 1920), "1080p")
        self.assertEqual(QG.tier(720, 1280), "720p")

    def test_landscape_1080_untouched(self):
        # 本轮只动 2160p 边界，1080p 以下一条都不许变（避免重分类存量）
        for w, h, want in [(1920, 1080, "1080p"), (1920, 800, "1080p"),
                           (1440, 1080, "1080p"), (1280, 720, "720p"),
                           (2560, 1440, "1440p")]:
            self.assertEqual(QG.tier(w, h), want, "%dx%d" % (w, h))


class TestFake4kFloorCoversCrops(unittest.TestCase):
    def test_cropped_4k_below_floor_is_vetoed(self):
        for w, h in [(3832, 1600), (3086, 1080), (3840, 1608), (2160, 3840)]:
            for line in ("admit", "stock"):
                r = QG.judge(w, h, 1.99, line)
                self.assertEqual(r["reason"], "fake_4k",
                                 "%dx%d@1.99 在 %s 线必须否决" % (w, h, line))
            self.assertTrue(QG.judge(w, h, 2.5, "admit")["ok"], "%dx%d@2.5 应准入" % (w, h))

    def test_recorded_regression_envelope(self):
        """00:28 那条真账的形状：label 2160p、1.41Mbps。"""
        r = QG.judge(3832, 1600, 1.41, "admit")
        self.assertFalse(r["ok"])
        self.assertEqual(r["reason"], "fake_4k")


class TestTierMatchesNamingRule(unittest.TestCase):
    """闸门不许比收尾链路（gha_finish.quality_from_dims）更松。

    只测单方向：canon 判 2160p 的形状，闸门必须也判 2160p。
    反方向（闸门判 2160p 而 canon 判别的档，如 2922x2134 —— parse_quality 的宽度
    分支先返回 1080p）是「闸门更严」，不会漏假 4K，允许。
    """

    def test_gate_is_never_looser_than_canonical(self):
        from gha_finish import quality_from_dims
        grid = [(3840, 2160), (3840, 1608), (3832, 1600), (3832, 1920),
                (3086, 1080), (3000, 1600), (2922, 2134), (2624, 1920),
                (2560, 1440), (1920, 1080), (1920, 816), (1280, 720),
                (1080, 1920), (720, 1280), (2160, 3840), (0, 0)]
        for w, h in grid:
            canon = quality_from_dims(w, h)
            gated = QG.tier(w, h)
            if canon == "2160p":
                self.assertEqual(gated, "2160p",
                                 "%dx%d: canon=2160p 而闸门=%s（漏假 4K）"
                                 % (w, h, gated))


if __name__ == "__main__":
    unittest.main(verbosity=2)
