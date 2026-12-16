import unittest
import contextlib
import json
import os
import sqlite3
import tempfile
from unittest.mock import patch
import build_fill_targets as fill
import build_three_queues as queues


class FillRefresh(unittest.TestCase):
    def setUp(self):
        self.cache = {'12|1': {'counts': {'1': 2}, 'ts': 1}}
        state = patch.multiple(fill, _CACHE=self.cache, _LOCAL_EP_INDEX={},
                               _LOCAL_SEASON_DATES={}, _LOCAL_EP_CONN=None,
                               _RETRY_STATE={}, _RETRY_DIRTY=[False],
                               _API_LEFT=[2], _DEADLINE=[1e12])
        state.start()
        self.addCleanup(state.stop)
        self.addCleanup(self._close_local_episode_connection)

    def _close_local_episode_connection(self):
        connection = fill._LOCAL_EP_CONN
        if connection is not None:
            connection.close()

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
    @patch('build_fill_targets._local_episode_index', return_value=None)
    def test_stale_cache_is_unknown_when_refresh_fails(self, local_index, request, config):
        self.assertIsNone(fill.tmdb_season_counts(12, 1))
        self.assertEqual(self.cache['12|1']['ts'], 1)
        request.assert_called_once()

    @patch('build_fill_targets.cfg', return_value='')
    @patch('urllib.request.urlopen', side_effect=TimeoutError)
    @patch('build_fill_targets._local_episode_index', return_value=None)
    def test_unknown_without_cache_is_not_zero_count(self, local_index, request, config):
        self.cache.clear()
        self.assertIsNone(fill.tmdb_season_counts(99, 1))
        self.assertEqual(fill._RETRY_STATE["99|1"]["attempts"], 1)
        request.assert_called_once()

    def test_expired_cache_with_exhausted_budget_is_unknown(self):
        fill._API_LEFT[0] = 0
        self.assertIsNone(fill.tmdb_season_counts(12, 1))
        self.assertNotIn("12|1", fill._RETRY_STATE)

    def test_expired_cache_uses_complete_local_episode_index(self):
        self.cache['12|1'] = {'counts': {'1': 2}, 'ts': 1}
        fill._LOCAL_EP_INDEX = {(12, 1): {
            'expected': 2,
            'dates': {1: '2000-01-01', 2: '2000-01-02'},
        }}
        fill._API_LEFT[0] = 0
        self.assertEqual(fill.tmdb_season_counts(12, 1), {1: 2})
        self.assertEqual(fill.missing_numbers(12, 1, 2, {1}, []), [2])

    def test_incomplete_local_episode_index_stays_unknown(self):
        fill._LOCAL_EP_INDEX = {(12, 1): {
            'expected': 2,
            'dates': {1: '2000-01-01'},
        }}
        fill._API_LEFT[0] = 0
        self.assertIsNone(fill.tmdb_season_counts(12, 1))

    def test_gapped_local_episode_index_stays_unknown(self):
        fill._LOCAL_EP_INDEX = {(12, 1): {
            'expected': 2,
            'dates': {1: '2000-01-01', 3: '2000-01-03'},
        }}
        fill._API_LEFT[0] = 0
        self.assertIsNone(fill.tmdb_season_counts(12, 1))

    def test_local_index_cache_recovers_if_reset_to_none(self):
        with tempfile.NamedTemporaryFile(suffix='.db') as database:
            with sqlite3.connect(database.name) as connection:
                connection.executescript('''
                    create table catalog_ep_state(tmdb_id, season, eps);
                    create table catalog_ep(tmdb_id, season, ep, air_date);
                    insert into catalog_ep_state values(12, 1, 1);
                    insert into catalog_ep values(12, 1, 1, '2000-01-01');
                ''')
            with patch.object(fill, 'DB', database.name):
                fill._LOCAL_EP_INDEX = None
                result = fill._local_episode_index(12, 1)
            self.assertEqual(result['expected'], 1)

    def test_local_episode_database_requires_complete_dated_index(self):
        with tempfile.NamedTemporaryFile(suffix='.db') as database:
            with sqlite3.connect(database.name) as connection:
                connection.executescript('''
                    create table catalog_ep_state(tmdb_id, season, eps);
                    create table catalog_ep(tmdb_id, season, ep, air_date);
                    insert into catalog_ep_state values(12, 1, 2);
                    insert into catalog_ep values
                        (12, 1, 1, '2000-01-01'), (12, 1, 2, '2000-01-02');
                ''')
            with patch.object(fill, 'DB', database.name):
                result = fill._local_episode_index(12, 1)
            self.assertEqual(result['expected'], 2)
            self.assertEqual(fill._local_cached_season_counts(12, 1), {1: 2})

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
        self.assertLess(fill._retry_scan_key(13, 1, now), fill._retry_scan_key(14, 1, now))
        self.assertLess(fill._retry_scan_key(14, 1, now), fill._retry_scan_key(12, 1, now))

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

    def test_zero_limit_publishes_all_fill_series(self):
        items = [{"tmdb": number, "season": 1, "missing": [1]}
                 for number in range(1, 405)]
        published = fill.merge_fill_rebuild(items, [], [], 0)
        self.assertEqual(len(published), len(items))

    def test_positive_limit_remains_explicit_operator_cap(self):
        items = [{"tmdb": number, "season": 1, "missing": [1]}
                 for number in range(1, 405)]
        published = fill.merge_fill_rebuild(items, [], [], 400)
        self.assertEqual(len(published), 400)

    def test_unbounded_selection_keeps_focus_unknown_and_known_targets(self):
        focus = [{"tmdb": 1, "season": 1, "missing": list(range(1, 31))}]
        unknown = [{"tmdb": 2, "season": 1, "missing": [1], "fill_unknown": True}]
        known = [{"tmdb": number, "season": 1, "missing": [1]}
                 for number in range(3, 410)]
        selected, publish_limit = fill.select_fill_items(focus, unknown, known, 0)
        self.assertEqual(len(selected), 409)
        self.assertEqual(selected[0], focus[0])
        self.assertEqual(selected[1], unknown[0])
        self.assertEqual(len(selected[0]["missing"]), 30)
        self.assertEqual(publish_limit, 0)
        self.assertEqual(len(fill._rotate(list(range(75)), 0)), 75)

    def test_positive_series_limit_remains_explicit(self):
        focus = [{"tmdb": 1, "season": 1, "missing": [1]}]
        unknown = [{"tmdb": 2, "season": 1, "missing": [1], "fill_unknown": True}]
        known = [{"tmdb": number, "season": 1, "missing": [1]}
                 for number in range(3, 410)]
        selected, publish_limit = fill.select_fill_items(focus, unknown, known, 400)
        self.assertEqual(len(selected), 400)
        self.assertEqual(publish_limit, 400)

    def test_queue_builder_preserves_fill_targets_above_400(self):
        with tempfile.TemporaryDirectory(prefix="fill_queue_cap_") as folder:
            fill_path = os.path.join(folder, "fill-input.json")
            output_path = os.path.join(folder, "fill-output.json")
            fresh = [{"tmdb": number, "season": 1, "missing": [1]}
                     for number in range(1, 451)]
            concurrent = [{"tmdb": 900 + number, "season": 1, "missing": [2]}
                          for number in range(5)]
            with open(fill_path, "w", encoding="utf-8") as stream:
                json.dump({"items": fresh}, stream)
            with open(output_path, "w", encoding="utf-8") as stream:
                json.dump({"items": concurrent}, stream)

            def write_queue(path, data):
                with open(path, "w", encoding="utf-8") as stream:
                    json.dump(data, stream)

            with patch.object(queues, "OUT_FILL", output_path), \
                    patch.object(queues, "FILL_IN", fill_path), \
                    patch.object(queues.lane_queue, "queue_lock", contextlib.nullcontext), \
                    patch.object(queues.lane_queue, "write_queue", write_queue):
                queues.write_json(output_path, {"items": []})

            with open(output_path, encoding="utf-8") as stream:
                result = json.load(stream)
            self.assertEqual(len(result["items"]), 455)

    def test_long_review_without_complete_episode_index(self):
        review = []
        self.cache['12|1']['dates'] = {'1': '2000-01-01'}
        self.assertEqual(fill.missing_numbers(12, 1, 820, set(), review), [])
        self.assertEqual(review, [dict(tmdb=12, season=1, total=820,
                                       reason='incomplete_episode_index', indexed=1)])

    def test_long_season_fills_only_confirmed_aired_episode_numbers(self):
        self.cache['12|1'] = {'counts': {'1': 801},
                              'dates': {str(number): '2000-01-01' for number in range(1, 802)}}
        review = []
        missing = fill.missing_numbers(12, 1, 801, {1, 4, 800}, review)
        self.assertEqual(missing[:3], [2, 3, 5])
        self.assertNotIn(801, {1, 4, 800})
        self.assertEqual(len(missing), 798)
        self.assertEqual(review, [])

    def test_long_season_keeps_missing_undated_episodes_in_review(self):
        dates = {str(number): '2000-01-01' for number in range(1, 802)}
        dates['801'] = None
        self.cache['12|1'] = {'counts': {'1': 801}, 'dates': dates}
        review = []
        missing = fill.missing_numbers(12, 1, 801, set(), review)
        self.assertEqual(len(missing), 800)
        self.assertNotIn(801, missing)
        self.assertEqual(review, [dict(tmdb=12, season=1, total=801,
                                       reason='missing_air_dates', unresolved=1, sample=[801])])

    def test_load_have_excludes_season_zero_specials(self):
        from unittest.mock import patch
        class Connection:
            def execute(self, query):
                class Cursor:
                    def fetchall(self):
                        return [(12, 'TV', 'Example', 'TV/Example/Season 00/Example S00E01.mp4'),
                                (12, 'TV', 'Example', 'TV/Example/Season 01/Example S01E01.mp4')]
                return Cursor()
            def close(self):
                pass
        with patch.object(fill.sqlite3, 'connect', return_value=Connection()):
            got = fill.load_have()
        self.assertEqual(got[12]['eps'], {1: {1}})
        self.assertNotIn(0, got[12]['eps'])

    def test_long_season_does_not_guess_when_index_has_duplicate_episode_numbers(self):
        self.cache['12|1'] = {'counts': {'1': 801},
                              'dates': {str(number): '2000-01-01' for number in range(1, 801)}}
        review = []
        self.assertEqual(fill.missing_numbers(12, 1, 801, set(), review), [])
        self.assertEqual(review[0]['reason'], 'incomplete_episode_index')
        self.assertEqual(review[0]['indexed'], 800)
