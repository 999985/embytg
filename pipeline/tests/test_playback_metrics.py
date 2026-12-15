import sqlite3
import tempfile
import unittest
from contextlib import nullcontext
from unittest.mock import patch
import playback_probe as probe


class PlaybackMetrics(unittest.TestCase):
    def test_clients_only_never_reads_media(self):
        for checks in ([True, True], [True, False], [False]):
            with patch('sys.argv', ['probe', '--clients-only']), \
                    patch('prewarm.background_io') as lock, patch('prewarm.disk_ready', side_effect=checks), \
                    patch.object(probe, 'run') as media, patch.object(probe, 'emby', return_value=('base', 'tok')), \
                    patch.object(probe, 'active_clients', return_value={}) as poll, patch.object(probe, 'record') as write:
                self.assertEqual(probe.main(), 0)
                lock.assert_not_called()
                media.assert_not_called()
                self.assertEqual(poll.call_count, int(checks[0]))
                self.assertEqual(write.call_count, int(all(checks)))

    def test_busy_io_only_records_sessions_with_disk_headroom(self):
        for checks, clients, expected in [([True, True], {}, 1), ([True, True], None, 1),
                                          ([True, False], {}, 0), ([False], {}, 0)]:
            with patch('sys.argv', ['probe', '--record', '--json']), \
                    patch('prewarm.background_io', return_value=nullcontext(False)), \
                    patch('prewarm.disk_ready', side_effect=checks), patch.object(probe, 'run') as media, \
                    patch.object(probe, 'emby', return_value=('base', 'tok')), \
                    patch.object(probe, 'active_clients', return_value=clients) as poll, \
                    patch.object(probe, 'record') as write:
                self.assertEqual(probe.main(), 0)
                media.assert_not_called()
                self.assertEqual(poll.call_count, int(checks[0]))
                self.assertEqual(write.call_count, expected)
                if expected:
                    self.assertEqual(write.call_args.args[0], [])
                    self.assertEqual(write.call_args.kwargs['poll_failed'], clients is None)

    def test_failed_poll_is_separate_from_idle_and_media(self):
        with tempfile.NamedTemporaryFile() as target:
            probe.record([], target.name, poll_failed=True)
            probe.record([], target.name, {})
            result = probe.history(target.name, 24)
            self.assertEqual(result['client_polls'], 1)
            self.assertEqual(result['client_idle_polls'], 1)
            self.assertEqual(result['client_poll_failures'], 1)
            self.assertEqual(result['server']['attempts'], 0)
            self.assertEqual(result['client_observations'], [])

    def test_disk_pressure_after_media_read(self):
        with patch('prewarm.disk_ready', return_value=False), patch.object(probe, 'active_clients', return_value={}), \
                patch.object(probe, 'record') as write:
            result = {}
            probe.record_poll('base', 'tok', [('Movie', '1080p', 'h264', None)], result)
            write.assert_not_called()
            self.assertEqual(result['record_deferred'], 'disk')

    def test_clients_are_anonymous_and_separate_from_server_probes(self):
        session = dict(Client='Emby Android TV', UserName='private', NowPlayingItem={'Id': 'private'},
                       PlayState={'PlayMethod': 'DirectPlay'})
        groups = probe.client_groups([session, session, dict(session, PlayState={'IsPaused': True}), {}])
        self.assertEqual(groups, {('android tv', 'DirectPlay'): 2})
        with tempfile.NamedTemporaryFile() as target:
            probe.record([('Movie', '1080p', 'h264', None)], target.name, groups)
            result = probe.history(target.name, 24)
            self.assertEqual(result['server']['failures'], 1)
            self.assertEqual(result['client_observations'][0]['observations'], 2)
            self.assertEqual(result['client_polls'], 1)
            self.assertNotIn('private', str(result))

    def test_small_sample_and_failures(self):
        rows = [dict(code=206, ttfb=1, speed=100), None, dict(code=200, ttfb=4, speed=200)]
        result = probe.summarize(rows)
        self.assertEqual(result['ttfb_p95'], 4)
        self.assertEqual(result['ttfb_median'], 2.5)
        self.assertEqual(result['range_ok'], 1)
        self.assertEqual(result['success_rate'], 0.6667)
        self.assertIsNone(probe.summarize([None])['ttfb_p95'])
        with tempfile.NamedTemporaryFile() as target:
            probe.record([('Episode', '1080p', 'hevc', row) for row in rows], target.name)
            db = sqlite3.connect(target.name)
            try:
                self.assertEqual(db.execute('SELECT count(*), count(ttfb) FROM probe').fetchone(), (3, 2))
            finally:
                db.close()
