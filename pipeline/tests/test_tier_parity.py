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
    def test_upgrade_queue_filename_fallback(self):
        from build_three_queues import quality_of
        for label in ('2160p', '1440p', '1080p', '720p', 'sd'):
            with self.subTest(label=label):
                self.assertEqual(quality_of(0, 0, f'Sample - {label.upper()}.mp4'),
                                 (label, quality_gate.RANK[label]))
        self.assertEqual(quality_of(None, None, 'Sample - 4K.mkv'), ('2160p', 4))
        self.assertEqual(quality_of(0, 0, 'Sample - 480p.mp4'), ('sd', 0))
        self.assertEqual(quality_of(1920, 1080, 'Sample - 1440p.mp4'), ('1080p', 2))

    def test_cover_cannot_hide_fake_4k(self):
        import gha_finish
        picture = dict(Type='Video', IsAttachedPic=True, Width=1920, Height=1080)
        feature = dict(Type='video', Width=3840, Height=2160, BitRate=1000000)
        episode = dict(MediaStreams=[picture, feature], Size=125000000, RunTimeTicks=10000000000)
        self.assertEqual(gha_finish.episode_rank(episode), 4)
        with tempfile.TemporaryDirectory() as folder, patch.object(
                gha_finish, 'FLOOR_ENDCHECK_LOG', str(Path(folder) / 'floor.jsonl')), \
                patch.dict('os.environ', QG_FLOOR_ENDCHECK='block_fake4k'):
            with self.assertRaises(gha_finish.QualityReject):
                gha_finish.floor_endcheck({}, episode, 0, 0)

    def test_cover_only_uses_filename_and_not_cover_bitrate(self):
        picture = dict(Type='Video', IsAttachedPic=True, Width=3840, Height=2160, BitRate=99000000)
        source = dict(MediaStreams=[picture], Path='sample-1080p.mp4')
        quality = source_pull.quality_of(dict(MediaSources=[source]))
        self.assertEqual((quality['label'], quality['bitrate']), ('1080p', 0))
        feature = dict(Type='Video', Width=1920, Height=1080, BitRate=3000000)
        source['MediaStreams'].append(feature)
        better = dict(MediaStreams=[dict(feature, BitRate=4000000)])
        self.assertIs(source_pull.best_ms(dict(MediaSources=[source, better])), better)

    def test_first_video_stream_skips_attached_pictures(self):
        attached = dict(Type="Video", IsAttachedPic=True, Width=3840, Height=2160)
        feature = dict(Type="Video", Width=1920, Height=1080)
        self.assertIs(quality_gate.first_video_stream([attached, feature]), feature)
        self.assertIs(quality_gate.first_video_stream([feature, attached]), feature)
        missing_flag = dict(Type="video", Width=1920)
        self.assertIs(quality_gate.first_video_stream([missing_flag]), missing_flag)
        self.assertEqual(quality_gate.first_video_stream([]), {})

    def test_tier_consumers_ignore_attached_picture(self):
        streams = [dict(Type="Video", IsAttachedPic=True, Width=3840, Height=2160),
                   dict(Type="Video", Width=1920, Height=1080)]
        self.assertEqual(tgpipe._stream_qual(dict(MediaStreams=streams)), "1080p")
        episode = dict(MediaSources=[dict(MediaStreams=streams)])
        self.assertEqual(source_pull.quality_of(episode)["label"], "1080p")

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


class VideoStreamSelectionGuard(unittest.TestCase):
    """源码守卫：任何地方挑「视频流」都必须走 quality_gate.first_video_stream。

    2026-12-16 事故族：内嵌封面（Type=Video + IsAttachedPic）排在前面时，
    各消费者各自手写 `Type == 'Video'` 取首个 → 档位/码率被判成封面那张图。
    判据只有一份（quality_gate.first_video_stream），新消费者不许再手抄。
    """
    PATTERNS = (
        r"""get\(\s*['"]Type['"]\s*\)\s*==\s*['"]Video['"]""",
        r"""get\(\s*['"]Type['"]\s*\)\s*==\s*['"]video['"]""",
        r"""get\(\s*['"]Type['"]\s*\)\s*\.lower\(\)\s*==\s*['"]video['"]""",
        r"""\[\s*['"]Type['"]\s*\]\s*==\s*['"]Video['"]""",
    )

    def test_no_handwritten_video_stream_pick(self):
        import re
        here = Path(__file__).resolve().parent
        root = here.parent
        offenders = []
        for path in sorted(root.glob('*.py')):
            if path.name == 'quality_gate.py':
                continue
            text = path.read_text(encoding='utf-8', errors='ignore')
            for pattern in self.PATTERNS:
                for m in re.finditer(pattern, text):
                    line = text[:m.start()].count('\n') + 1
                    offenders.append('%s:%d' % (path.name, line))
        self.assertEqual(offenders, [], '改走 quality_gate.first_video_stream：%s' % offenders)

    def test_consumers_route_through_single_ruler(self):
        here = Path(__file__).resolve().parent
        root = here.parent
        users = [p.name for p in root.glob('*.py')
                 if 'first_video_stream' in p.read_text(encoding='utf-8', errors='ignore')]
        for name in ('quality_gate.py', 'tgpipe.py', 'source_pull.py', 'gha_finish.py',
                     'gha_next3.py', 'daily_ops.py', 'emos_import.py', 'chapanda_pick.py'):
            self.assertIn(name, users)
