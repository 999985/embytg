import unittest
import sqlite3
import tempfile
from pathlib import Path
from unittest.mock import patch
import dedupe_episodes as dedupe


class SafePair(unittest.TestCase):
    first = dict(rel='a.mp4', size=1000000000, duration=1800, width=1920, height=1080, vcodec='h264', landed_at=1)
    second = dict(first, rel='b.mkv', vcodec='hevc')

    def test_equal_size_keeps_ranked_path(self):
        with tempfile.TemporaryDirectory() as directory, patch.object(dedupe, 'HERE', directory), \
                patch('sys.argv', ['dedupe_episodes', '--apply']), patch('subprocess.run') as command:
            for pair in ([self.first, self.second], [self.second, self.first]):
                with patch.object(dedupe, 'load', return_value={('series', 1, 1): pair}):
                    self.assertEqual(dedupe.main(), 0)
            command.assert_not_called()
            db = sqlite3.connect(Path(directory) / 'logs' / 'dedupe_review.sqlite')
            try:
                self.assertEqual(db.execute('SELECT preferred FROM pending').fetchall(), [('b.mkv',)])
            finally:
                db.close()

    def test_uncertain_group(self):
        for pair in ([self.first, self.second, dict(self.first, rel='c.mp4', height=720)],
                     [self.first, self.first], [self.first, dict(self.second, size=0)],
                     [self.first, dict(self.second, rel='other/b.mkv')]):
            self.assertFalse(dedupe.safe_pair(pair))
