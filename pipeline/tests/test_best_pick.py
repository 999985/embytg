import os
import sys
import unittest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import best_pick as B  # noqa: E402


def c(label, gb, sec=2400, codec="h264", size=None):
    return {"label": label, "size": int((gb * 1e9) if size is None else size),
            "duration": sec, "vcodec": codec}


class TestBestPick(unittest.TestCase):
    def test_fake_4k_is_vetoed(self):
        """标 2160p 但 0.46GB/40min ≈ 1.5Mbps —— 红线 3 一票否决。"""
        cand = c("2160p", 0.46)
        self.assertLess(B.estimate_mbps(cand["size"], 2400), 3.0)
        ok, why = B.admit(cand)
        self.assertFalse(ok)
        self.assertIn("fake_4k", why)
        self.assertEqual(B.rank_candidates([cand]), [])

    def test_standard_1080p_beats_substandard_4k(self):
        """E248：标准档 1080p(11.7Mbps) 胜过不达标的 4K(5Mbps)。

        依据 Apple HLS：HEVC 1080p 4.5–5.8、2160p 11.6–16.8 Mbps。
        用户 2026-11-30 口径「按标准来处理」——5Mbps 的 4K 连 1080p 的标准都够不上。
        """
        four_k = c("2160p", 1.5)       # 5 Mbps，低于 2160p 标准 11.6
        hd = c("1080p", 3.5)           # 11.7 Mbps，远超 1080p 标准 4.5
        ranked = B.rank_candidates([four_k, hd])
        self.assertEqual(ranked[0]["label"], "1080p")

    def test_standard_4k_beats_standard_1080p(self):
        """两边都达标时，仍按画质档位：标准 4K 赢标准 1080p。"""
        four_k = c("2160p", 4.0)       # 13.3 Mbps ≥ 11.6
        hd = c("1080p", 3.5)           # 11.7 Mbps ≥ 4.5
        ranked = B.rank_candidates([hd, four_k])
        self.assertEqual(ranked[0]["label"], "2160p")

    def test_codec_breaks_tie_in_same_tier(self):
        h264 = c("2160p", 4.0, codec="h264")
        hevc = c("2160p", 4.0, codec="hevc")
        self.assertEqual(B.rank_candidates([h264, hevc])[0]["vcodec"], "hevc")

    def test_higher_bitrate_breaks_tie_after_codec(self):
        a = c("2160p", 4.0, codec="h264")
        b = c("2160p", 4.4, codec="h264")
        self.assertEqual(B.rank_candidates([a, b])[0]["size"], b["size"])

    def test_short_clip_rejected_as_trailer(self):
        ok, why = B.admit(c("2160p", 3.0, sec=120))
        self.assertFalse(ok)
        self.assertIn("too_short", why)

    def test_low_1080p_still_admitted_as_fallback(self):
        """不达标的 1080p 仍可兜底入库（低画质不删、也不能因此停产）。"""
        cand = c("1080p", 0.5)          # 0.5GB/40min ≈ 1.7Mbps，高于兜底 1.5
        ok, cls = B.admit(cand)
        self.assertTrue(ok)
        self.assertEqual(cls, "ok1080")

    def test_missing_duration_uses_reference(self):
        cand = {"label": "2160p", "size": int(4.0e9), "duration": 0}
        ok, _ = B.admit(cand)
        self.assertTrue(ok)

    def test_is_better_only_for_upside(self):
        old = c("1080p", 0.35)                  # 1.2Mbps，低于新兜底 1.5
        new = c("2160p", 1.6)                   # 5.3Mbps
        self.assertTrue(B.is_better(new, old))
        self.assertFalse(B.is_better(old, new))

    def test_std_thresholds_are_documented(self):
        """标准档必须有据可依：Apple HLS 低端。"""
        self.assertAlmostEqual(B.STD["2160p"], 11.6)
        self.assertAlmostEqual(B.STD["1080p"], 4.5)
        self.assertLess(B.FLOOR["2160p"], B.STD["2160p"])


if __name__ == "__main__":
    unittest.main()
