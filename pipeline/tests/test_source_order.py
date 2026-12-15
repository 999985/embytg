import unittest
from types import SimpleNamespace
from unittest.mock import patch

import source_pull


class SourceOrderTest(unittest.TestCase):
    def test_acquisition_by_owner(self):
        import ingest_events
        import source_stats
        import tempfile
        import time
        now = int(time.time())
        with tempfile.TemporaryDirectory() as folder:
            for run, owner, stages in [('old', '5', ['source_download_failed', 'cancelled']),
                                       ('new', '5-node', ['downloading', 'media_ready', 'upload_failed']),
                                       ('local', '5-node', ['media_ready']), ('open', '5', []),
                                       ('future', '5', ['source_download_failed']),
                                       ('bad', '5-node', ['downloading', 'source_download_failed'])]:
                for stage in ['claimed'] + stages:
                    ingest_events.record_event(stage, dict(run_id=run, ts=now + (3600 if run == 'future' else 0),
                                               source_label='src', sweep_owner=owner, seconds=14,
                                               local_media=run == 'local'), folder)
            legacy, node = source_stats.acquisition_report(folder=folder)
            self.assertEqual((legacy['reported_failures'], legacy['failures_without_timing']), (1, 1))
            self.assertEqual((node['reported_failures'], node['failures_without_timing']), (1, 0))
            self.assertEqual((node['media_ready'], node['median_acquisition_seconds']), (1, 14))

    def test_refresh_failure_has_bounded_fallback_and_retry(self):
        import source_stats
        initial = {'sources': {'sample': {'weight': .8}}}
        updated = {'sources': {'sample': {'weight': .6}}}
        with patch.object(source_stats, '_W', dict(days=None)), \
                patch.object(source_stats.time, 'monotonic') as clock, \
                patch.object(source_stats, 'report', side_effect=[initial, OSError(), updated, OSError(), OSError()]) as report:
            for stamp, expected in [(1, .8), (602, .8), (620, .8), (632, .6), (1833, None)]:
                clock.return_value = stamp
                self.assertEqual(source_stats.weights().get('sample'), expected)
            self.assertEqual(source_stats.weights(days=1), {})
            self.assertEqual(report.call_count, 5)

    def test_cold_failure_recovers_after_thirty_seconds(self):
        import source_stats
        with patch.object(source_stats, '_W', dict(days=None)), \
                patch.object(source_stats.time, 'monotonic') as clock, \
                patch.object(source_stats, 'report', side_effect=[OSError(), {'sources': {'one': {'weight': .7}}}]):
            clock.return_value = 1
            self.assertEqual(source_stats.weights(), {})
            clock.return_value = 30
            self.assertEqual(source_stats.weights(), {})
            clock.return_value = 31
            self.assertEqual(source_stats.weights(), {'one': .7})

    def ordered(self, allowed):
        sources = [SimpleNamespace(label=label) for label in ('one', 'two', 'extra')]
        group = SimpleNamespace(order=lambda: sources)
        with patch.object(source_pull, '_empty_unreliable_labels', return_value=set()), \
                patch.object(source_pull, '_cap_dead', return_value=False), \
                patch('source_policy.tier_rank', side_effect=lambda label: int(label == 'extra')):
            return [source.label for source in source_pull._ordered_sources(group, order_labels=allowed)]

    def test_exploration_stays_within_tier(self):
        with patch('source_stats.weights', return_value={'one': .55, 'two': .5, 'extra': .99}) as weights, \
                patch('random.uniform', side_effect=[0, .15, 0]):
            self.assertEqual(self.ordered(None), ['two', 'one', 'extra'])
            weights.assert_called_once_with()

    def test_tier_survives_stats_failure_and_empty_allowlist(self):
        with patch('source_stats.weights', side_effect=OSError()):
            self.assertEqual(self.ordered(['extra', 'two']), ['two', 'extra'])
            self.assertEqual(self.ordered([]), [])
