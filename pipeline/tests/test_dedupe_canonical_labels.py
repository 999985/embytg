#!/usr/bin/env python3
# -*- coding: utf-8 -*-
import os
import sys
import unittest

PIPE = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, PIPE)

import best_pick as BP
import dedupe_episodes as DE
import quality_gate as QG


class TestCanonicalDedupeLabels(unittest.TestCase):
    def test_dedupe_uses_measured_canonical_dimensions(self):
        cases = [
            ("Episode - 2160p.mp4", 1920, 1080, "1080p"),
            ("Episode - 1080p.mp4", 2560, 1440, "1440p"),
            ("Episode - 1080p.mp4", 1728, 720, "720p"),
            ("Episode - 720p.mp4", 1080, 1920, "1080p"),
        ]
        for name, width, height, expected in cases:
            with self.subTest(name=name, width=width, height=height):
                actual = DE.label_of({"rel": name, "width": width, "height": height})
                self.assertEqual(actual, expected)
                self.assertEqual(actual, QG.tier_canon(width, height))

    def test_best_pick_enforces_1440p_floor(self):
        self.assertEqual(BP.tier_of("1440p"), "1440p")
        self.assertEqual(BP.quality_class("1440p", 1.99), "low")
        self.assertEqual(BP.quality_class("1440p", 2.0), "ok1440")

    def test_best_pick_orders_1440_between_2160_and_1080(self):
        candidates = [
            {"label": "1080p", "size": 1_000_000_000, "duration": 1800,
             "mbps": 1.5, "vcodec": "hevc"},
            {"label": "1440p", "size": 1_000_000_000, "duration": 1800,
             "mbps": 2.0, "vcodec": "hevc"},
            {"label": "2160p", "size": 1_000_000_000, "duration": 1800,
             "mbps": 1.5, "vcodec": "hevc"},
        ]
        ranked = BP.rank_candidates(candidates)
        self.assertEqual([item["label"] for item in ranked], ["1440p", "1080p"])

    def test_single_source_1440p_threshold_matches_quality_class(self):
        self.assertEqual(BP.quality_class("1440p", 1.99), "low")
        self.assertEqual(BP.quality_class("1440p", 2.0), "ok1440")


if __name__ == "__main__":
    unittest.main(verbosity=2)
