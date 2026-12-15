import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import lane_queue as queues


class RefreshTest(unittest.TestCase):
    def test_refreshed_queue_beats_done_marker(self):
        for lane in ('fill', 'upgrade', 'upgrade2'):
            canonical = queues._queue_lane(lane)
            with self.subTest(lane=lane), tempfile.TemporaryDirectory() as temp:
                queue = Path(temp) / 'queue.json'
                done = Path(temp) / 'done'
                with patch.dict(queues.QUEUE_FILES, {canonical: queue}), \
                        patch.dict(queues.DONE_FILES, {canonical: done}):
                    done.touch()
                    self.assertFalse(queues.is_done(lane))
                    queue.write_text('{"items":[]}')
                    self.assertTrue(queues.is_done(lane))
                    queue.write_text('{"items":[{"ep":1}]}')
                    done.touch()
                    self.assertFalse(queues.is_done(lane))
                    queue.write_text('{')
                    self.assertFalse(queues.is_done(lane))
                    self.assertTrue(done.exists())
