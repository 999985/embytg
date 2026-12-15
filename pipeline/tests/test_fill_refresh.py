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

    def test_long_review(self):
        review = []
        self.assertEqual(fill.missing_numbers(12, 1, 820, set(), review), [])
        self.assertEqual(review, [dict(tmdb=12, season=1, total=820)])
