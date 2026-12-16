import unittest
import tempfile
import importlib.util
from pathlib import Path
import os
import subprocess
from unittest.mock import patch
from types import SimpleNamespace
import prewarm


class WarmGuard(unittest.TestCase):
    def test_manual_ffprobe_prewarm_fails_closed_before_find(self):
        script = Path(__file__).resolve().parents[1] / 'prewarm_ffprobe.sh'
        with tempfile.TemporaryDirectory() as root:
            marker = Path(root) / 'find-called'
            bin_dir = Path(root) / 'bin'
            bin_dir.mkdir()
            python = bin_dir / 'python3'
            python.write_text('#!/bin/sh\nexit "${FAKE_PYTHON_RC:-1}"\n')
            python.chmod(0o755)
            find = bin_dir / 'find'
            find.write_text(f'#!/bin/sh\ntouch "{marker}"\nexit 0\n')
            find.chmod(0o755)
            env = dict(os.environ, PATH=str(bin_dir) + os.pathsep + os.environ['PATH'])
            env['FAKE_PYTHON_RC'] = '1'
            result = subprocess.run(['bash', str(script), '/media', '2'], env=env,
                                    capture_output=True, text=True, timeout=10)
            self.assertEqual(result.returncode, 75)
            self.assertFalse(marker.exists())
            self.assertIn('跳过', result.stdout)

    def test_manual_ffprobe_clamps_parallelism_and_uses_budget(self):
        script = Path(__file__).resolve().parents[1] / 'prewarm_ffprobe.sh'
        with tempfile.TemporaryDirectory() as root:
            xargs_workers = Path(root) / 'xargs-workers'
            disk_budgets = Path(root) / 'disk-budgets'
            bin_dir = Path(root) / 'bin'
            bin_dir.mkdir()
            python = bin_dir / 'python3'
            python.write_text(
                '#!/bin/sh\n'
                'case "$2" in\n'
                '  *prewarm_busy*) exit 0 ;;\n'
                '  *disk_ready*) printf "%s\\n" "$3" >> "$FAKE_DISK_BUDGETS"; exit 0 ;;\n'
                'esac\n'
                'exit 0\n'
            )
            python.chmod(0o755)
            find = bin_dir / 'find'
            find.write_text('#!/bin/sh\nprintf "/media/movie.mp4\\0"\n')
            find.chmod(0o755)
            xargs = bin_dir / 'xargs'
            xargs.write_text(
                '#!/bin/sh\n'
                'while [ "$#" -gt 0 ]; do\n'
                '  if [ "$1" = "-P" ]; then printf "%s" "$2" > "$FAKE_XARGS_WORKERS"; exit 0; fi\n'
                '  shift\n'
                'done\n'
            )
            xargs.chmod(0o755)
            env = dict(os.environ, PATH=str(bin_dir) + os.pathsep + os.environ['PATH'])
            env['FAKE_XARGS_WORKERS'] = str(xargs_workers)
            env['FAKE_DISK_BUDGETS'] = str(disk_budgets)
            result = subprocess.run(['bash', str(script), '/media', '8'], env=env,
                                    capture_output=True, text=True, timeout=10)
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertEqual(xargs_workers.read_text(), '4')
            self.assertEqual(disk_budgets.read_text().splitlines(),
                             [str(4 * 64 * 1024 * 1024)])
            result = subprocess.run(['bash', str(script), '/media', '2'], env=env,
                                    capture_output=True, text=True, timeout=10)
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertEqual(xargs_workers.read_text(), '2')
            self.assertEqual(disk_budgets.read_text().splitlines(), [
                str(4 * 64 * 1024 * 1024), str(2 * 64 * 1024 * 1024)])

    def test_manual_ffprobe_fails_closed_before_find_and_xargs_on_low_disk(self):
        script = Path(__file__).resolve().parents[1] / 'prewarm_ffprobe.sh'
        with tempfile.TemporaryDirectory() as root:
            find_marker = Path(root) / 'find-called'
            xargs_marker = Path(root) / 'xargs-called'
            bin_dir = Path(root) / 'bin'
            bin_dir.mkdir()
            python = bin_dir / 'python3'
            python.write_text(
                '#!/bin/sh\n'
                'case "$2" in\n'
                '  *prewarm_busy*) exit 0 ;;\n'
                '  *disk_ready*) exit 1 ;;\n'
                'esac\n'
                'exit 0\n'
            )
            python.chmod(0o755)
            find = bin_dir / 'find'
            find.write_text(f'#!/bin/sh\ntouch "{find_marker}"\nexit 0\n')
            find.chmod(0o755)
            xargs = bin_dir / 'xargs'
            xargs.write_text(f'#!/bin/sh\ntouch "{xargs_marker}"\nexit 0\n')
            xargs.chmod(0o755)
            env = dict(os.environ, PATH=str(bin_dir) + os.pathsep + os.environ['PATH'])
            result = subprocess.run(['bash', str(script), '/media', '8'], env=env,
                                    capture_output=True, text=True, timeout=10)
            self.assertEqual(result.returncode, 75)
            self.assertFalse(find_marker.exists())
            self.assertFalse(xargs_marker.exists())

    def test_manual_batch_stops_when_prewarm_fails(self):
        script = Path(__file__).resolve().parents[1] / 'fix_series_all.sh'
        text = script.read_text()
        self.assertIn('if ! ./prewarm_ffprobe.sh "$D" 8', text)
        self.assertIn('停止批量 refresh', text)
        self.assertNotIn('prewarm_ffprobe.sh "$D" 8 2>&1 | tail', text)

    def test_scan_obeys_media_and_agent_gates(self):
        import prewarm_daemon as daemon
        args = SimpleNamespace(scan=True, full=False, concurrency=1, timeout=45, max=40)
        with patch.object(daemon, 'cfg', return_value={'emby_token': 'token'}), \
                patch.object(daemon, 'emby_scan_state', return_value='Running'), \
                patch.object(daemon, 'cold_files') as walk:
            daemon.run(args)
            walk.assert_not_called()
        with patch.object(daemon, 'cfg', return_value={'emby_token': 'token'}), \
                patch.object(daemon, 'emby_scan_state', return_value='Idle'), \
                patch.object(daemon, 'busy_agents', return_value=1), \
                patch.object(daemon, 'cold_files') as walk:
            daemon.run(args)
            walk.assert_not_called()

    @patch('builtins.open')
    @patch('glob.glob', return_value=['/proc/1/cmdline'])
    @patch('os.getpid', return_value=99)
    def test_runner_upload_workers_count_as_busy(self, getpid, paths, open_file):
        import prewarm_daemon as daemon
        open_file.return_value.read.return_value = \
            b'/opt/embytg-runner/venv/bin/python\0/opt/embytg-runner/pc_worker.py\0'
        self.assertEqual(daemon.busy_agents(), 1)

    def test_prewarm_busy_requires_idle_scan_and_no_upload(self):
        path = Path(prewarm.__file__).with_name('prewarm_daemon.py')
        spec = importlib.util.spec_from_file_location('prewarm_daemon_candidate', path)
        daemon = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(daemon)
        with patch.object(daemon, 'cfg', return_value={'emby_token': 'token'}), \
                patch.object(daemon, 'emby_scan_state', return_value='Idle'), \
                patch.object(daemon, 'busy_agents', return_value=0):
            self.assertFalse(daemon.prewarm_busy())
        with patch.object(daemon, 'cfg', return_value={'emby_token': 'token'}), \
                patch.object(daemon, 'emby_scan_state', return_value='Running'), \
                patch.object(daemon, 'busy_agents', return_value=0):
            self.assertTrue(daemon.prewarm_busy())
        with patch.object(daemon, 'cfg', return_value={'emby_token': 'token'}), \
                patch.object(daemon, 'emby_scan_state', return_value='Idle'), \
                patch.object(daemon, 'busy_agents', return_value=1):
            self.assertTrue(daemon.prewarm_busy())

    @patch('prewarm.prewarm_busy', return_value=True)
    @patch('prewarm.warm')
    @patch('prewarm.file_id_of')
    @patch('prewarm.disk_ready', return_value=True)
    @patch('prewarm.recent_items', return_value=[('/a/movie.mkv', 1, 0)])
    def test_skip_before_lookup_while_upload_or_scan_busy(self, rows, disk, lookup, warm, busy):
        args = SimpleNamespace(hours=1, limit=1, mb=1, dry=False)
        self.assertEqual(prewarm.run(args), 0)
        lookup.assert_not_called()
        warm.assert_not_called()

    def test_detached_landing(self):
        import gha_finish
        with patch.object(gha_finish.subprocess, 'run') as launch:
            gha_finish.warm_landing('id', 'dir/$movie name')
            command = launch.call_args.args[0]
            self.assertEqual(command[-3:], ['--landing', 'id', 'dir/$movie name'])
            for option in ('--no-block', '--expand-environment=no', 'Nice=15', 'IOSchedulingClass=idle', 'RuntimeMaxSec=180'):
                self.assertIn(option, command)
            launch.side_effect = OSError()
            gha_finish.warm_landing('id', 'movie')

    @patch('prewarm.warm', return_value=(True, 'ok'))
    @patch('prewarm.file_id_of', return_value=('id', '4'))
    @patch('prewarm.subprocess.run', return_value=SimpleNamespace(returncode=3))
    @patch('prewarm.disk_ready', return_value=True)
    @patch('prewarm.prewarm_busy', return_value=False)
    def test_landing_freshness(self, busy, disk, service, lookup, warm):
        import sqlite3
        from contextlib import closing
        with tempfile.TemporaryDirectory() as root, patch.object(prewarm, 'PIPE', root), \
                patch.object(prewarm, 'WARM_STATE', root + '/state.json'):
            with closing(sqlite3.connect(root + '/tg.db')) as database:
                database.execute("CREATE TABLE resource_state AS SELECT 'dir/name' rel, 123 size, 1 landed_at")
            args = SimpleNamespace(hours=1, limit=1, mb=1, dry=False, landing=['old', 'dir/name'])
            prewarm.run(args)
            warm.assert_not_called()
            args.landing[0] = 'id'
            disk.return_value = False
            prewarm.run(args)
            warm.assert_not_called()
            disk.return_value = True
            prewarm.run(args)
            prewarm.run(args)
            warm.assert_called_once_with('id', 1)

    def test_standalone_read_guard(self):
        import read_verify
        from contextlib import nullcontext
        with patch.object(read_verify, 'background_io') as lock, patch.object(read_verify, 'disk_ready') as disk, \
                patch.object(read_verify, '_read_windows', return_value=(True, '')) as read:
            for acquired, ready in [(False, True), (True, False)]:
                lock.return_value = nullcontext(acquired)
                disk.return_value = ready
                with self.assertRaises(BlockingIOError):
                    read_verify._probe_once('media')
            read.assert_not_called()
            lock.return_value = nullcontext(False)
            with patch.object(read_verify, '_verify_resource', side_effect=lambda *args: read_verify._probe_once('media')):
                self.assertEqual(read_verify.verify('ingest'), (True, ''))
            self.assertFalse(read_verify._batch_locked.get())
            lock.return_value = nullcontext(True)
            disk.return_value = True
            self.assertEqual(read_verify._probe_once('media'), (True, ''))
            lock.reset_mock()
            with patch('sys.argv', ['verify', '--retry']), \
                    patch.object(read_verify, 'run', side_effect=lambda args: read_verify._probe_once('media')):
                self.assertEqual(read_verify.main(), (True, ''))
            lock.assert_called_once()
            self.assertFalse(read_verify._batch_locked.get())

    def test_file_id_cooldown_skips_repeat_reads(self):
        args = SimpleNamespace(hours=1, limit=2, mb=1, dry=False)
        with tempfile.TemporaryDirectory() as folder, patch.object(prewarm, 'WARM_STATE', folder + '/state.json'), \
                patch.object(prewarm, 'recent_items', return_value=[('/a/movie.mkv', 1, 0)]), \
                patch.object(prewarm, 'file_id_of', return_value=('fid-1', '1')) as identity, \
                patch.object(prewarm, 'warm', return_value=(True, 'ok')) as read, \
                patch.object(prewarm, 'prewarm_busy', return_value=False), \
                patch.object(prewarm, 'disk_ready', return_value=True), \
                patch.object(prewarm.subprocess, 'run') as service:
            service.return_value.returncode = 1
            prewarm.run(args)
            prewarm.run(args)
            self.assertEqual(read.call_count, 1)
            self.assertEqual(service.call_count, 2)
            args.mb = 2
            prewarm.run(args)
            identity.return_value = ('fid-1', '2')
            read.return_value = (False, 'short')
            prewarm.run(args)
            read.return_value = (True, 'ok')
            prewarm.run(args)
            self.assertEqual(read.call_count, 4)
            self.assertFalse(prewarm.load_warm_state(int(prewarm.time.time()) + prewarm.WARM_COOLDOWN))

    @patch('prewarm.subprocess.run')
    def test_ambiguous_identity_is_skipped(self, query):
        query.return_value.returncode = 0
        query.return_value.stdout = 'first|2\nsecond|1\n'
        self.assertIsNone(prewarm.file_id_of('movie', 2))
        query.return_value.stdout = 'first|2\n'
        self.assertEqual(prewarm.file_id_of('movie', 2), ['first', '2'])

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
    @patch('prewarm.prewarm_busy', return_value=False)
    def test_skip_before_io(self, busy, disk, service, rows, lookup):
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

    @patch('prewarm.warm', return_value=(True, 'ok'))
    @patch('prewarm.file_id_of', return_value=('id', '4'))
    @patch('prewarm.subprocess.run', return_value=SimpleNamespace(returncode=3))
    @patch('prewarm.disk_ready', return_value=True)
    @patch('prewarm.prewarm_busy', side_effect=[False, False, True])
    @patch('prewarm.recent_items', return_value=[('/a/movie.mkv', 1, 0), ('/a/b.mkv', 1, 0),
                                                  ('/a/c.mkv', 1, 0)])
    def test_multifile_prewarm_stops_when_busy_starts(self, rows, busy, disk, service, lookup, warm):
        args = SimpleNamespace(hours=1, limit=3, mb=1, dry=False)
        with tempfile.TemporaryDirectory() as folder, \
                patch.object(prewarm, 'WARM_STATE', folder + '/state.json'), \
                patch('builtins.print') as printed:
            prewarm.run(args)
        self.assertEqual(warm.call_count, 1)
        self.assertTrue(any('稍后重试' in str(call.args) for call in printed.call_args_list))

    def test_daemon_batch_stops_cold_reads_when_busy_starts(self):
        import prewarm_daemon as daemon
        args = SimpleNamespace(scan=False, full=False, concurrency=1, timeout=45, max=2)
        files = [('/mnt/embytg/a.mkv', '/mnt/embytg/a.mkv'),
                 ('/mnt/embytg/b.mkv', '/mnt/embytg/b.mkv')]
        with patch.object(daemon, 'cfg', return_value={'emby_token': 'token'}), \
                patch.object(daemon, 'emby_scan_state', return_value='Idle'), \
                patch.object(daemon, 'busy_agents', return_value=0), \
                patch.object(daemon, 'prewarm_busy', side_effect=[False, True]), \
                patch.object(daemon, 'scan_plan', return_value=('incr', 0)), \
                patch.object(daemon, 'ledger_cold', return_value=(files, 5)), \
                patch.object(daemon, 'ledger_sig', return_value={'n': 1, 'wm': 1, 'null': 0}), \
                patch.object(daemon, 'cache_json_count', return_value=1), \
                patch.object(daemon, 'load_state', return_value={}), \
                patch.object(daemon, 'probe', return_value=True) as probe, \
                patch.object(daemon, 'save_state') as save, \
                patch.object(daemon, 'log') as logged:
            daemon.run(args)
        self.assertEqual(probe.call_count, 1)
        save.assert_not_called()
        self.assertTrue(any('保留原水位' in str(c.args[0]) for c in logged.call_args_list))
