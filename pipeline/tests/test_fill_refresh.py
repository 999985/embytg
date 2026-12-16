import unittest
import unittest
from unittest.mock import patch
import build_fill_targets as fill


class FillRefresh(unittest.TestCase):
    def setUp(self):
        self.cache = {'12|1': {'counts': {'1': 2}, 'ts': 1}}
        state = patch.multiple(fill, _CACHE=self.cache, _RETRY_STATE={}, _RETRY_DIRTY=[False],
                               _API_LEFT=[2], _DEADLINE=[1e12])
        state.start()
        self.addCleanup(state.stop)

    @patch('build_fill_targets.cfg', return_value='')
    @patch('urllib.request.urlopen')
    def test_air_dates_and_refresh(self, request, config):
        request.return_value.__enter__.return_value.read.return_value = b'{"episodes":[{"episode_number":2,"air_date":"2000-01-01"},{"episode_number":5,"air_date":"2999-01-01"}]}'
        for attempt in range(2):
            self.assertEqual(fill.tmdb_season_counts(12, 1), {1: 2})
        self.assertEqual(request.call_count, 1)
        self.assertEqual(fill.missing_numbers(12, 1, 2, set(), []), [2])

    @patch('build_fill_targets.cfg', return_value='')
    @patch('urllib.request.urlopen', side_effect=TimeoutError)
    def test_stale_cache_is_unknown_when_refresh_fails(self, request, config):
        self.assertIsNone(fill.tmdb_season_counts(12, 1))
        self.assertEqual(self.cache['12|1']['ts'], 1)
        request.assert_called_once()

    @patch('build_fill_targets.cfg', return_value='')
    @patch('urllib.request.urlopen', side_effect=TimeoutError)
    def test_unknown_without_cache_is_not_zero_count(self, request, config):
        self.cache.clear()
        self.assertIsNone(fill.tmdb_season_counts(99, 1))
        self.assertEqual(fill._RETRY_STATE["99|1"]["attempts"], 1)
        request.assert_called_once()

    def test_expired_cache_with_exhausted_budget_is_unknown(self):
        fill._API_LEFT[0] = 0
        self.assertIsNone(fill.tmdb_season_counts(12, 1))
        self.assertNotIn("12|1", fill._RETRY_STATE)

    @patch('build_fill_targets.cfg', return_value='')
    @patch('urllib.request.urlopen')
    def test_successful_empty_season_is_known_zero(self, request, config):
        self.cache.clear()
        request.return_value.__enter__.return_value.read.return_value = b'{"episodes":[]}'
        self.assertEqual(fill.tmdb_season_counts(99, 1), {1: 0})

    def test_unknown_season_preserves_previous_fill_target(self):
        old = [{"tmdb": 12, "season": 1, "missing": [3, 4], "series": "Example"}]
        got = fill.preserve_unknown_targets([], {(12, 1)}, old)
        self.assertEqual(got[0]["missing"], [3, 4])
        self.assertTrue(got[0]["fill_unknown"])
        self.assertEqual(fill.preserve_unknown_targets(got, {(12, 1)}, [], []), got)
        self.assertGreaterEqual(len(got), 1)
        merged = fill.merge_fill_rebuild(got, old, old, 10, old)
        self.assertEqual(merged[0]["missing"], [3, 4])

    @patch('build_fill_targets.cfg', return_value='')
    @patch('urllib.request.urlopen')
    def test_empty_series_response_is_known_empty_mapping(self, request, config):
        self.cache.clear()
        request.return_value.__enter__.return_value.read.return_value = b'{"seasons":[]}'
        self.assertEqual(fill.tmdb_season_counts(99), {})

    def test_retry_backoff_grows_and_caps(self):
        now = 1_800_000_000
        delays = []
        for attempt in range(8):
            row = fill._mark_retry_failure("12|1", now + sum(delays))
            delays.append(row["next_retry"] - row["last_attempt"])
        self.assertEqual(delays[:4], [21600, 43200, 86400, 172800])
        self.assertEqual(delays[-1], fill.RETRY_MAX_SEC)
        self.assertFalse(fill._retry_due("12|1", now + sum(delays) - 1))
        self.assertTrue(fill._retry_due("12|1", now + sum(delays)))

    def test_retry_scan_prefers_untried_then_due_then_cooling(self):
        now = 1_800_000_000
        fill._RETRY_STATE.update({
            "12|1": {"attempts": 1, "last_attempt": int(now - 100), "next_retry": int(now + 500)},
            "13|1": {"attempts": 2, "last_attempt": int(now - 200), "next_retry": int(now - 1)},
        })
        self.assertLess(fill._retry_scan_key(14, 1, now), fill._retry_scan_key(13, 1, now))
        self.assertLess(fill._retry_scan_key(13, 1, now), fill._retry_scan_key(12, 1, now))

    def test_retry_success_clears_entry(self):
        fill._mark_retry_failure("12|1", 1000)
        fill._clear_retry_success("12|1")
        self.assertNotIn("12|1", fill._RETRY_STATE)
        self.assertTrue(fill._RETRY_DIRTY[0])

    def test_retry_state_prunes_removed_seasons(self):
        fill._RETRY_STATE.update({"12|1": {"attempts": 1}, "99|2": {"attempts": 3}})
        self.assertEqual(fill._prune_retry_state({"12|1"}), 1)
        self.assertEqual(set(fill._RETRY_STATE), {"12|1"})

    def test_unknown_season_has_priority_over_rotating_known_items(self):
        unknown = [{"tmdb": 12, "season": 1, "missing": [3], "fill_unknown": True}]
        known = [{"tmdb": n, "season": 1, "missing": [1]} for n in range(1, 10)]
        selected = unknown + fill._rotate(known, 4, span=21600)
        self.assertEqual(selected[0], unknown[0])
        self.assertEqual(len(selected), 5)

    def test_long_review(self):
        review = []
        self.assertEqual(fill.missing_numbers(12, 1, 820, set(), review), [])
        self.assertEqual(review, [dict(tmdb=12, season=1, total=820)])
