#!/usr/bin/env python3
"""dedupe 与 C6 必须是同一份判据：合法多版本不删（E513，2026-12-12 指挥官）。

现象（2026-12-11 22:29，真账，B1 收口时实拍）：
  糖衣 S01E16 的 `…2160p HQ.mp4` 刚验完 coexist + PlaybackInfo 14.19Mbps，
  31 分钟后 `dedupe_episodes --apply` 把旧 `…2160p.mp4` 收掉。
  更早一小时的扫描还把 `古乐风华录 S01E24` 的 1080p 850MB、
  `此刻的生活 S01E20` 的 1080p 1160MB 当「多余版本」删了 —— 而
  `invariant_audit.classify_identity_group` 对同样两组算的是 `version`（合法）。

根因（E506 同型）：
  同一个事实两份判据。C6/A7 走 `classify_identity_group`（画质档不同 = 多版本、
  ` HQ` + 码率 1.3× = 合法并存）；`dedupe_episodes.main()` 不看档位，
  「同集多文件」一律留 best_pick 第一名删其余 → 生产结局由 dedupe 决定，
  用户口径「高画质并存入库、客户端默认高画质」从未成立。

守的规则：**删不删由 C6 那一个函数说话**，dedupe 不许自己另判一遍。
"""
import contextlib
import io
import os
import sys
import unittest
from unittest import mock

PIPE = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, PIPE)

import dedupe_episodes as DE  # noqa: E402
import invariant_audit as IA  # noqa: E402
import dedupe_movies as DM  # noqa: E402

import sqlite3            # noqa: E402
import tempfile           # noqa: E402

D = "TV/国产剧/糖衣 (2026) {tmdb=999001}/Season 01"


def it(name, size, dur, w, h, vc="hevc", landed=1):
    return {"rel": "%s/%s" % (D, name), "size": size, "duration": dur,
            "width": w, "height": h, "vcodec": vc, "landed_at": landed}


def run(groups, argv=("--dry-run",)):
    """跑真 main()，只把台账读入/活跃 claim 换成夹具（不碰生产库、不删文件）。"""
    out = io.StringIO()
    old = sys.argv
    sys.argv = ["dedupe_episodes.py"] + list(argv)
    try:
        with mock.patch.object(DE, "load", return_value=groups), \
                mock.patch.object(DE, "active_keys", return_value=set()), \
                mock.patch.object(DE.subprocess, "run") as sp, \
                contextlib.redirect_stdout(out):
            rc = DE.main()
    finally:
        sys.argv = old
    return rc, out.getvalue(), sp


KEY = (D, 1, 16)


class TestLegalVersionsSurvive(unittest.TestCase):
    def test_hq_coexist_is_not_deleted(self):
        """22:29 那组的真形状：旧 2160p 1.5Mbps + ` HQ` 2160p 14Mbps。"""
        groups = {KEY: [it("糖衣 S01E16 - 2160p.mp4", 221_000_000, 1100, 3832, 1600),
                        it("糖衣 S01E16 - 2160p HQ.mp4", 1_950_000_000, 1100, 3832, 1600)]}
        rc, out, sp = run(groups)
        self.assertEqual(rc, 0)
        self.assertIn("合法多版本 1 组保留", out)
        self.assertIn("可删 0 个真重复", out)
        self.assertNotIn("，删 ", out)
        sp.assert_not_called()
        self.assertIn("处理 0 组", out)

    def test_tier_upgrade_keeps_both(self):
        """洗版后的旧 1080p + 新 2160p：C6 认 version，dedupe 不许收低画质。"""
        groups = {KEY: [it("糖衣 S01E16 - 1080p.mkv", 850_000_000, 1100, 1920, 1080),
                        it("糖衣 S01E16 - 2160p.mkv", 2_400_000_000, 1100, 3832, 1600)]}
        rc, out, sp = run(groups)
        self.assertEqual(rc, 0)
        self.assertIn("合法多版本 1 组保留", out)
        self.assertNotIn("，删 ", out)
        sp.assert_not_called()

    def test_classification_is_the_shared_predicate(self):
        """单测锁死「同一个函数」：C6 说 version，dedupe 就必须保留。"""
        rows = [(i["rel"], i["width"], i["height"], i["size"], i["duration"])
                for i in [it("A S01E16 - 1080p.mkv", 850_000_000, 1100, 1920, 1080),
                          it("A S01E16 - 2160p.mkv", 2_400_000_000, 1100, 3832, 1600)]]
        self.assertEqual(IA.classify_identity_group(rows), "version")


class TestRealDuplicatesStillCollected(unittest.TestCase):
    def test_same_tier_same_bitrate_is_dup(self):
        groups = {KEY: [it("糖衣 S01E16 - 2160p.mp4", 2_000_000_000, 1100, 3832, 1600),
                        it("糖衣 S01E16 - 2160p (1).mp4", 2_010_000_000, 1100, 3832, 1600)]}
        rc, out, sp = run(groups)
        self.assertEqual(rc, 0)
        self.assertIn("，待复核 1 个", out)
        self.assertIn("合法多版本 0 组保留", out)

    def test_hq_suffix_without_bitrate_edge_is_dup(self):
        """` HQ` 只是名字：码率不显著更高就不算合法并存（宁可误报）。"""
        groups = {KEY: [it("糖衣 S01E16 - 2160p.mp4", 2_000_000_000, 1100, 3832, 1600),
                        it("糖衣 S01E16 - 2160p HQ.mp4", 2_100_000_000, 1100, 3832, 1600)]}
        rc, out, sp = run(groups)
        self.assertEqual(rc, 0)
        self.assertIn("，待复核 1 个", out)

    def test_missing_dims_is_dup(self):
        """档位不可知（w/h=0）绝不因「可能是多版本」放行 —— 判据侧不变。

        E579（2026-12-13）只改**动作**侧：判据仍报 dup，但删除不再拿「不可知」
        当「重复」的证据（M57）。刚登记的 HQ 在 Emby 填 MediaStreams 之前
        一定是 w/h=0，那时删就是把刚并存的合法高画质收掉（本轮实测发生过）。
        """
        items = [it("糖衣 S01E16 - 2160p.mp4", 2_000_000_000, 1100, 0, 0),
                 it("糖衣 S01E16 - 1080p.mp4", 800_000_000, 1100, 0, 0)]
        self.assertEqual(IA.classify_identity_group(
            [(i["rel"], i["width"], i["height"], i["size"], i["duration"]) for i in items]), "dup")
        rc, out, sp = run({KEY: items})
        self.assertEqual(rc, 0)
        self.assertIn("探测欠账", out)
        self.assertIn("处理 0 组", out)

    def test_single_file_group_not_touched(self):
        rc, out, sp = run({KEY: [it("糖衣 S01E16 - 2160p.mp4", 2_000_000_000, 1100, 3832, 1600)]})
        self.assertIn("同集多文件 0 组", out)
        self.assertIn("处理 0 组", out)


class TestSourceGuard(unittest.TestCase):
    def test_dedupe_calls_shared_predicate_before_ranking(self):
        """有人把这条判据删掉，测试必须红（防「修好又被静默回滚」，M57/M58）。"""
        with open(os.path.join(PIPE, "dedupe_episodes.py"), encoding="utf-8") as f:
            src = f.read()
        self.assertIn("import invariant_audit as IA", src)
        i_cls = src.index("IA.classify_identity_group")
        i_rank = src.index("BP.rank_candidates(view)")
        self.assertLess(i_cls, i_rank, "判据必须在选 best_pick 之前生效")
        self.assertIn('_cls(v) == "version"', src)


MD = "Movies/剧情片/门徒 (2007) {tmdb=111222}/门徒 (2007)"
MD2 = "Movies/剧情片/门徒 (2007) {tmdb=111222} - 错挂/门徒 (2007)"


def _movie_db(rows):
    fd, path = tempfile.mkstemp(suffix=".db")
    os.close(fd)
    con = sqlite3.connect(path)
    con.execute("create table resource_state(rel text, size int, dur_sec int, "
                "width int, height int, vcodec text, kind text)")
    con.executemany("insert into resource_state values(?,?,?,?,?,?,'movie')", rows)
    con.commit()
    con.close()
    return path


def run_movies(rows, argv=("--dry-run",)):
    path = _movie_db(rows)
    out = io.StringIO()
    old_db, old = DM.DB, sys.argv
    DM.DB = path
    sys.argv = ["dedupe_movies.py"] + list(argv)
    try:
        with mock.patch.object(DM.subprocess, "run") as sp, contextlib.redirect_stdout(out):
            rc = DM.main()
    finally:
        DM.DB, sys.argv = old_db, old
        os.unlink(path)
    return rc, out.getvalue(), sp


class TestMovieCaliberSameAsC6(unittest.TestCase):
    def test_movie_tier_coexist_kept(self):
        rows = [("%s - 1080p.mp4" % MD, 3_000_000_000, 7000, 1920, 1080, "h264"),
                ("%s - 2160p.mp4" % MD, 9_000_000_000, 7000, 3832, 1600, "hevc")]
        rc, out, sp = run_movies(rows)
        self.assertEqual(rc, 0)
        self.assertIn("合法多版本 1 组保留", out)
        self.assertIn("可删 0 个真重复", out)
        sp.assert_not_called()

    def test_cross_dir_same_tmdb_still_deduped(self):
        rows = [("%s - 1080p.mp4" % MD, 3_000_000_000, 7000, 1920, 1080, "h264"),
                ("%s - 1080p.mp4" % MD2, 3_100_000_000, 7000, 1920, 1080, "h264")]
        rc, out, sp = run_movies(rows)
        self.assertIn("，待复核 1 个", out)
        self.assertIn("合法多版本 0 组保留", out)

    def test_movie_same_tier_duplicate_still_deduped(self):
        rows = [("%s - 2160p.mp4" % MD, 9_000_000_000, 7000, 3832, 1600, "hevc"),
                ("%s - 2160p (1).mp4" % MD, 9_050_000_000, 7000, 3832, 1600, "hevc")]
        rc, out, sp = run_movies(rows)
        self.assertIn("，待复核 1 个", out)

    def test_movie_source_guard(self):
        with open(os.path.join(PIPE, "dedupe_movies.py"), encoding="utf-8") as f:
            src = f.read()
        self.assertIn("import invariant_audit as IA", src)
        self.assertLess(src.index("IA.classify_identity_group"),
                        src.index("_better_key, reverse=True") if "_better_key, reverse=True" in src
                        else src.index("sorted(items"))
        self.assertIn('_cls(v) == "version"', src)


if __name__ == "__main__":
    unittest.main(verbosity=2)
