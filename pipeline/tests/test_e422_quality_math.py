# -*- coding: utf-8 -*-
"""E422：画质体检的码率公式与自检。

背景（2026-12-08）：
  1) output_quality.py 的码率写成 `(size*8/1e6)/(dur/60)` —— 单位是 Mbit/分钟，
     比真实 Mbps 大 60 倍。12-02 上线后 7 天里 47 条低于兜底线（含 19 条假 4K）
     全部显示「0 条」，daily_ops 4.797 据此报「入库闸挡住了假 4K」是假绿。
  2) quality_gate._selfcheck 里「4K@3.0 不够准入线 4.0」是 11-23 下调前的旧断言，
     自检从 11-23 起一直 FAIL。

这里钉住：码率单位、假4K/低于兜底分档、兜底账≠漏网、时长异常、标签虚高，
以及 quality_gate 自检必须 PASS（边界 2.0/1.99）。
"""
import json
import os
import sys
import tempfile
import unittest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import output_quality as OQ  # noqa: E402
import quality_gate as QG    # noqa: E402

REL4K = "TV/国产剧/某剧 (2024) {tmdb=1}/Season 01/某剧 S01E01 - 2160p.mp4"
REL1080 = "TV/国产剧/某剧 (2024) {tmdb=1}/Season 01/某剧 S01E02 - 1080p.mp4"


def _row(rel, w, h, mbps, dur=2700, note=""):
    size = int(mbps * 1e6 * dur / 8)
    return (rel, w, h, size, dur, note, "h264", 0)


class E422QualityMath(unittest.TestCase):
    def test_selfcheck_passes(self):
        self.assertTrue(QG._selfcheck())

    def test_admit_boundaries(self):
        self.assertTrue(QG.judge(3840, 2160, 2.0, "admit")["ok"])
        self.assertEqual(QG.judge(3840, 2160, 1.99, "admit")["reason"], "fake_4k")
        self.assertTrue(QG.judge(3840, 2160, 3.0, "admit")["ok"])

    def test_mbps_is_per_second_not_per_minute(self):
        # 45 分钟 1.0Mbps：旧式算 60.0（永不越线），正确值 1.0 → 假 4K
        st = OQ.audit([_row(REL4K, 3840, 2160, 1.0)])
        self.assertEqual(st["fake4k"]["total"], 1)
        self.assertEqual(st["fake4k"]["leak"], 1)
        self.assertEqual(st["low"]["total"], 0)

    def test_1080p_below_floor_is_low_not_fake4k(self):
        st = OQ.audit([_row(REL1080, 1920, 1080, 0.7)])
        self.assertEqual(st["fake4k"]["total"], 0)
        self.assertEqual(st["low"]["total"], 1)

    def test_fallback_ledger_is_not_leak(self):
        fd, path = tempfile.mkstemp(suffix=".jsonl")
        try:
            with os.fdopen(fd, "w", encoding="utf-8") as fh:
                fh.write(json.dumps({"series": "某剧", "season": 1, "ep": 1,
                                     "mbps": 1.0}, ensure_ascii=False) + "\n")
            st = OQ.audit([_row(REL4K, 3840, 2160, 1.0)], fb_path=path)
            self.assertEqual(st["fake4k"]["fallback"], 1)
            self.assertEqual(st["fake4k"]["leak"], 0)
        finally:
            os.unlink(path)

    def test_unlogged_is_leak(self):
        st = OQ.audit([_row(REL4K, 3840, 2160, 1.0)],
                      fb_path="/nonexistent/quality_fallback.jsonl")
        self.assertEqual(st["fake4k"]["fallback"], 0)
        self.assertEqual(st["fake4k"]["leak"], 1)

    def test_dur_suspect_not_leak(self):
        st = OQ.audit([_row(REL1080, 1920, 1080, 0.11)],
                      fb_path="/nonexistent/quality_fallback.jsonl")
        self.assertEqual(st["low"]["suspect"], 1)
        self.assertEqual(st["low"]["leak"], 0)

    def test_label_above_real(self):
        st = OQ.audit([_row(REL4K.replace("2160p", "1080p"), 1920, 1080, 3.0)])
        self.assertEqual(st["label_mismatch"], 0)
        bad = OQ.audit([_row(REL4K, 1920, 1080, 3.0)])   # 标 2160p 实 1080p
        self.assertEqual(bad["label_mismatch"], 1)


if __name__ == "__main__":
    unittest.main()
