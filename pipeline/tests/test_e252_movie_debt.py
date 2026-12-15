# -*- coding: utf-8 -*-
"""E252：电影画质欠账要按码率档位判，不能按「<700MB」这种尺寸经验值。

实测：4188 部电影里 308 部 <700MB，其中 29 部是正片不足 55 分钟的短片
（体积小正常），另外 279 部是真正的低码率正片（0.3–1.4 Mbps）。
尺寸判据会把两者混成一个数字，既误导换片优先级，也冤枉短片。
"""
import os
import sys
import unittest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import movie_quality_debt as M      # noqa: E402

GB = 1024 ** 3


class TestMovieDebt(unittest.TestCase):
    def test_1440p_uses_stock_floor_folded_to_1080p(self):
        # E638：1440p 无独立存量线，按 daily_ops.bitrate_floor 折 1080p（0.8）。
        # 旧版拿 best_pick.FLOOR['1440p']=2.0（新入库准入线）当存量兜底线。
        threshold = int(M.QG.STOCK_MIN_MBPS['1080p'] * 1e6 * 6000 / 8)
        self.assertEqual(M.classify(threshold, 6000, 2560, 1440)[:2], ('ok', '1440p'))
        self.assertEqual(M.classify(threshold - 1, 6000, 2560, 1440)[0], 'floor_bad')

    def test_floor_is_stock_line_not_intake_line(self):
        # E638 现场：1.2Mbps / 1920x808（文件名写 720p）过存量线 0.8、低于标准档 4.5
        # → substandard；旧版按准入线 1.5 判 floor_bad（daily_ops 4.74 因此报 440 部）
        st, tier, mbps = M.classify(int(1.2 * 1e6 * 6000 / 8), 6000, 1920, 808)
        self.assertEqual((st, tier), ('substandard', '1080p'))
        # 2.5Mbps 1080p 同理（旧版 1.5 准入线下是 floor_bad）
        self.assertEqual(M.classify(int(2.5 * 1e6 * 6000 / 8), 6000, 1920, 1080)[0],
                         'substandard')
        # 0.79Mbps 1080p 真低于存量线
        self.assertEqual(M.classify(int(0.79 * 1e6 * 6000 / 8), 6000, 1920, 1080)[0],
                         'floor_bad')

    def test_floor_matches_daily_ops_bitrate_floor(self):
        import daily_ops as D
        for w, h in ((3840, 2160), (3832, 1600), (2560, 1440), (1920, 1080),
                     (1920, 808), (1280, 720), (848, 464)):
            tier = M.tgpipe.parse_quality(w, h, '')
            self.assertEqual(M._floor_of(tier), D.bitrate_floor(w, h),
                             '%dx%d' % (w, h))

    def test_floor_bad(self):
        # 真实样本：本杰明·巴顿奇事 523MB / 9995s / 1920x800 ≈ 0.42Mbps
        st, tier, mbps = M.classify(int(523e6), 9995, 1920, 800)
        self.assertEqual(st, "floor_bad")
        self.assertEqual(tier, "1080p")
        self.assertLess(mbps, 0.6)

    def test_short_film_is_not_debt(self):
        st, _, _ = M.classify(int(300e6), 20 * 60, 1920, 1080)
        self.assertEqual(st, "short")

    def test_substandard_and_ok(self):
        st, _, _ = M.classify(int(2.0 * GB), 6000, 1920, 1080)   # ≈2.9Mbps
        self.assertEqual(st, "substandard")
        st, _, _ = M.classify(int(8.0 * GB), 6000, 1920, 1080)   # ≈11.5Mbps
        self.assertEqual(st, "ok")

    def test_missing_duration(self):
        st, _, _ = M.classify(int(1 * GB), 0, 1920, 1080)
        self.assertEqual(st, "unknown")

    def test_width_wins_over_filename_label(self):
        # 文件名写 720p、实测 1920x804 → 按 1080p 判（宽度优先，同 tgpipe.parse_quality）
        st, tier, _ = M.classify(int(500e6), 6000, 1920, 804)
        self.assertEqual(tier, "1080p")
        self.assertEqual(st, "floor_bad")


if __name__ == "__main__":
    unittest.main()
