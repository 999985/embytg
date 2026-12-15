#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""E579：dedupe 不许把「探测欠账」当重复删掉（2026-12-13 进阶官）。

本轮实证（E578 收尾时撞到）：
  武动乾坤 S01E05 的 2160p HQ 归位到正确剧目录后，台账行 stage=landed、
  width/height/dur_sec 全 0（Emby 刚建条目、MediaStreams 还没填）。
  `classify_identity_group` 对宽高未知一律判 dup（判据侧正确：不可知不放行），
  于是 `dedupe_episodes --dry-run --min-age 0` 立刻列出
  「留 - 岩玄大师 - 2160p.mp4，删 1 个（- 2160p HQ.mp4/1150MB）」
  —— 只有 30 分钟的 min-age 挡着，探测填好之前随时会被删。

锁死：删除侧把「组内有成员宽高/时长未知」当**跳过**（M57：不知道不判死），
判据侧一个字不改（C6/A7 仍按原口径报 dup，这是观测不是删除）。
"""
import os
import sys
import unittest

HERE = os.path.dirname(os.path.abspath(__file__))
PIPE = os.path.dirname(HERE)
sys.path.insert(0, PIPE)

import dedupe_episodes as D  # noqa: E402


def _it(rel, w=3840, h=1608, dur=1548, size=1149593166, la=0):
    return {"rel": rel, "width": w, "height": h, "duration": dur,
            "size": size, "vcodec": "h264", "landed_at": la}


class TestUnprobed(unittest.TestCase):

    def test_fresh_landed_is_unprobed(self):
        items = [_it("a/2160p.mp4", w=3840, h=1608, dur=1449),
                 _it("a/2160p HQ.mp4", w=0, h=0, dur=0)]
        self.assertEqual(D.unprobed(items), ["a/2160p HQ.mp4"])

    def test_missing_duration_only(self):
        items = [_it("a.mp4"), _it("b.mp4", dur=0)]
        self.assertEqual(D.unprobed(items), ["b.mp4"])

    def test_all_probed_is_empty(self):
        self.assertEqual(D.unprobed([_it("a.mp4"), _it("b.mp4")]), [])

    def test_guard_sits_before_rank_and_kill(self):
        src = open(os.path.join(PIPE, "dedupe_episodes.py"), encoding="utf-8").read()
        i = src.index("items = dups[key]")
        body = src[i:i + 2500]
        self.assertIn("unprobed(items)", body)
        self.assertLess(body.index("unprobed(items)"), body.index("BP.rank_candidates"),
                        "探测欠账闸必须在选留（rank）之前")
        self.assertLess(body.index("unprobed(items)"), body.index("kill ="),
                        "探测欠账闸必须在算删除清单之前")


if __name__ == "__main__":
    unittest.main(verbosity=2)
