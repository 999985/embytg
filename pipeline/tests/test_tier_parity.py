import sqlite3
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import drop_old
import fix_quality_labels
import quality_gate
import quality_watch
import source_pull
import tgpipe


class TierParity(unittest.TestCase):
    def test_recent_media_uses_measured_tier_and_stock_table(self):
        import daily_ops
        source = {'MediaStreams': [dict(Type='Video', IsAttachedPic=True, Width=3840, Height=2160),
                                   dict(Type='Video', Width=1080, Height=1920)]}
        with patch.dict(quality_gate.STOCK_MIN_MBPS, {'1080p': .93}):
            self.assertEqual(daily_ops.recent_media_floor(source, 'wrong-2160p.mp4'), .93)
            self.assertEqual(daily_ops.recent_media_floor({}, 'Sample-1440P.mp4'), .93)
            self.assertEqual(daily_ops.recent_media_floor({}, 'untagged.mp4'), quality_gate.STOCK_MIN_MBPS['720p'])

    def test_daily_window_uses_emby_utc(self):
        import daily_ops
        for stamp in ('2026-01-01T00:00:00.0000000Z', '2026-01-01T08:00:00+08:00', '2026-01-01T00:00:00'):
            self.assertTrue(daily_ops.created_within_six_hours(stamp, 1767225600 + 21600))
            self.assertFalse(daily_ops.created_within_six_hours(stamp, 1767225600 + 21601))
            self.assertFalse(daily_ops.created_within_six_hours(stamp, 1767225599))
        self.assertFalse(daily_ops.created_within_six_hours(None, 1767225600))

    def test_keep_and_relabel_1440(self):
        import gha_next3
        import gha_finish
        name = 'Sample - S01E01 - 1440p.mp4'
        item = dict(lib='TV', series='Sample', tmdb=42, dir='Sample')
        job = gha_next3.make_keep_job('fill', item, 1, 1, name, 1, [1], 1, 'test', {name: 500})
        self.assertEqual(job['quality'], '1440p')
        self.assertTrue(job['key'].endswith('|1440p'))
        manifest = dict(job, actual_width=1920, actual_height=1080)
        with tempfile.TemporaryDirectory() as folder, patch('lib_policy.resolve_tv_path', return_value=('same', None, None, '')):
            path = Path(folder) / 'sample.json'
            result = gha_finish.align_claim_with_manifest(job, manifest, str(path))
            self.assertIn('1080p', path.read_text())
        self.assertEqual(result['name'], name.replace('1440p', '1080p'))
        self.assertTrue(result['key'].endswith('|1080p'))

    def test_dimensions(self):
        for width, height, expected in [(1080, 1920, '1080p'), (1728, 720, '720p'),
                                        (2560, 1440, '1440p'), (2580, 1080, '1080p'),
                                        (1280, 1024, '720p'), (3832, 1600, '2160p')]:
            stream = dict(Type='Video', Width=width, Height=height)
            self.assertEqual(quality_gate.tier_canon(width, height), expected)
            self.assertEqual(tgpipe._stream_qual(dict(MediaStreams=[stream])), expected)
            self.assertEqual(fix_quality_labels.real_quality(width, height), expected)
            self.assertEqual(quality_watch._tier(dict(w=width, h=height, tier='2160p')), expected)

    def test_multi_source_gate(self):
        def version(width, height, bitrate):
            return dict(MediaStreams=[dict(Type='Video', Width=width, Height=height, BitRate=bitrate)])
        normal = version(1920, 1080, 8000000)
        high = version(2560, 1440, 4000000)
        fake = version(3840, 2160, 1000000)
        self.assertIs(source_pull.best_ms(dict(MediaSources=[normal, high, fake])), high)
        self.assertIs(source_pull.best_ms(dict(MediaSources=[normal, fake])), normal)

    def test_cleanup_requires_exact_episode_and_probes(self):
        rel = 'Show/Season 01/Show S01E01 - 1080p.mp4'
        with tempfile.TemporaryDirectory() as folder, patch.object(drop_old, '_rows', return_value=(90,)), \
                patch.object(drop_old, 'DB', str(Path(folder) / 'library.db')):
            database = sqlite3.connect(drop_old.DB)
            self.addCleanup(database.close)
            database.execute('create table resource_state(rel, size, width, height, landed_at)')
            database.execute('insert into resource_state values (?,90000000,1920,1080,1)', (rel,))
            for suffix, width, expected in [('0 - 2160p', 3840, False), (' - 2160p', 0, False),
                                             (' - 1440p', 2560, True)]:
                candidate = rel.replace(' - 1080p', suffix)
                database.execute('insert into resource_state values (?,100000000,?,1440,1)', (candidate, width))
                database.commit()
                self.assertEqual(drop_old._bigger_exists(rel)[0], expected)
