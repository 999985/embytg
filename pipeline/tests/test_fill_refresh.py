import unittest
import unittest
from unittest.mock import patch
import build_fill_targets as fill


class FillRefresh(unittest.TestCase):
    def setUp(self):
        self.cache = {'12|1': {'counts': {'1': 2}, 'ts': 1}}
        state = patch.multiple(fill, _CACHE=self.cache, _API_LEFT=[2], _DEADLINE=[1e12])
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
    def test_stale_fallback(self, request, config):
        self.assertEqual(fill.tmdb_season_counts(12, 1), {1: 2})
        self.assertEqual(self.cache['12|1']['ts'], 1)
        request.assert_called_once()

    @patch('build_fill_targets.cfg', return_value='')
    @patch('urllib.request.urlopen', side_effect=TimeoutError)
    def test_unknown_without_cache_is_not_zero_count(self, request, config):
        self.cache.clear()
        self.assertIsNone(fill.tmdb_season_counts(99, 1))
        request.assert_called_once()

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

    @patch('build_fill_targets.cfg', return_value='')
    @patch('urllib.request.urlopen')
    def test_empty_series_response_is_known_empty_mapping(self, request, config):
        self.cache.clear()
        request.return_value.__enter__.return_value.read.return_value = b'{"seasons":[]}'
        self.assertEqual(fill.tmdb_season_counts(99), {})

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
