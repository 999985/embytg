import unittest
import tempfile
from unittest.mock import patch
from types import SimpleNamespace
import prewarm


class WarmGuard(unittest.TestCase):
    @patch('prewarm.api_token', return_value='test')
    @patch('prewarm.disk_ready', side_effect=[True, False])
    @patch('prewarm.ur.urlopen')
    def test_disk_recheck_after_unaligned_read(self, request, disk, token):
        response = request.return_value.__enter__.return_value
        response.status = 206
        response.headers = {'Content-Range': 'bytes 0-8388607/9000000'}
        response.read.side_effect = [b'x'] + [bytes(1 << 20)] * 4
        self.assertEqual(prewarm.warm('test', 8), (False, 'disk guard'))
        disk.assert_called_with((4 << 20) - 1)

    def test_lock(self):
        with tempfile.NamedTemporaryFile() as path:
            with prewarm.background_io(path.name) as first, prewarm.background_io(path.name) as second:
                self.assertTrue(first)
                self.assertFalse(second)
            with prewarm.background_io(path.name) as again:
                self.assertTrue(again)

    @patch('prewarm.shutil.disk_usage')
    def test_headroom(self, usage):
        usage.return_value.free = prewarm.RESERVE + 100
        self.assertTrue(prewarm.disk_ready(100))
        self.assertFalse(prewarm.disk_ready(101))
        usage.side_effect = OSError()
        self.assertFalse(prewarm.disk_ready(1))

    @patch('prewarm.file_id_of')
    @patch('prewarm.recent_items', return_value=[('episode', 123, 0)])
    @patch('prewarm.subprocess.run')
    @patch('prewarm.disk_ready')
    def test_skip_before_io(self, disk, service, rows, lookup):
        args = SimpleNamespace(hours=1, limit=1, mb=1, dry=False)
        disk.return_value = False
        prewarm.run(args)
        service.assert_not_called()
        disk.return_value = True
        service.return_value.returncode = 0
        prewarm.run(args)
        lookup.assert_not_called()

    @patch('prewarm.api_token', return_value='test')
    @patch('prewarm.disk_ready', return_value=True)
    @patch('prewarm.ur.urlopen')
    def test_bounded_read(self, request, disk, token):
        response = request.return_value.__enter__.return_value
        response.status = 200
        self.assertFalse(prewarm.warm('test', 1)[0])
        response.read.assert_not_called()
        response.status = 206
        response.headers = {'Content-Range': 'bytes 0-1048575/2000000'}
        response.read.return_value = bytes(1048576)
        self.assertTrue(prewarm.warm('test', 1)[0])
        response.read.assert_called_once_with(1048576)
        response.read.side_effect = [b'x', b'']
        self.assertFalse(prewarm.warm('test', 1)[0])

    def test_range_response_contract(self):
        for value, expected in [('bytes 0-3/4', 4), ('bytes 0-2/4', 0), ('bytes 1-4/5', 0),
                                ('bytes 0-7/20', 8), ('bytes 0-9/20', 0), ('bytes 0-7/*', 8)]:
            self.assertEqual(prewarm.range_length({'Content-Range': value}, 8), expected)
        self.assertEqual(prewarm.range_length({'Content-Range': 'bytes 0-7/20', 'Content-Length': '4'}, 8), 0)
