import os
import json
import sys
from pathlib import Path
from unittest.mock import Mock, patch
import tempfile
import unittest

import gha_next3 as scheduler
import gha_queue
import catalog_controls


class PrioritySweep(unittest.TestCase):
    def test_debt_requires_matching_verified_creation(self):
        import build_three_queues as queues
        import ingest_events
        with tempfile.TemporaryDirectory() as folder, patch.object(queues, 'DB', str(Path(folder) / 'tg.db')):
            ledger = Path(folder) / '.landings'
            event = dict(ts=100, rel='file', size=50, tmdb=123, season=1, ep=2, registration='created')
            item = dict(current_rel='file', current_size=50, tmdb=123, season=1, ep=2, reason='low_bitrate', mbps=1)
            self.assertFalse(queues.verified_creations())
            ingest_events.record_event('claimed', dict(event, run_id='pending'), ledger)
            ingest_events.record_event('verified', dict(event, run_id='existing', registration='existing'), ledger)
            ingest_events.record_event('verified', dict(event, run_id='legacy', tmdb=None), ledger)
            self.assertFalse(queues.verified_creations())
            ingest_events.record_event('verified', dict(event, run_id='created'), ledger)
            created = queues.verified_creations()
            self.assertEqual(queues.debt_priority(item, created), -1)
            for change in [dict(current_size=51), dict(tmdb=124), dict(season=2), dict(ep=3),
                           dict(current_rel='other'), dict(reason='resolution'), dict(mbps=0), dict(_pinned=True)]:
                self.assertEqual(queues.debt_priority(dict(item, **change), created), 0)

    def test_claim_tracks_owner_without_changing_worker(self):
        from contextlib import closing
        import ingest_events
        job = dict(run_id='test-slot3', worker='slot3')
        with tempfile.TemporaryDirectory() as folder, patch.object(scheduler, 'HERE', folder), \
                patch.object(scheduler.GS, 'write_claim'), patch.dict(os.environ, EMBYTG_SWEEP_OWNER='private-node'):
            scheduler.write_claim('fill', job)
            with closing(ingest_events.open_ledger(Path(folder) / '.landings')) as database:
                payload = json.loads(database.execute('SELECT payload FROM events').fetchone()[0])
            self.assertEqual(payload['worker'], 'slot3')
            self.assertRegex(payload['sweep_owner'], r'^3-[a-f0-9]{16}$')
            self.assertIn(payload['sweep_owner'], scheduler.priority_path('fill', job['run_id']))
            self.assertNotIn('sweep_owner', job)

    def test_same_slot_on_independent_nodes(self):
        rows = [dict(tmdb=123, series='Example', season=1, missing=[1, 2, 3])]
        observed = []
        def probe(item, *args, **kwargs):
            observed.extend(item['missing'])
        with tempfile.TemporaryDirectory() as folder, patch.object(scheduler, 'HERE', folder):
            for node in ('', 'server', '../other'):
                with patch.dict(os.environ, EMBYTG_SWEEP_OWNER=node):
                    self.assertEqual(self.scan(folder, rows, probe)['reason'], 'scan_pending')
                    self.assertEqual(self.scan(folder, rows, probe, 'upgrade')['lane'], 'fill')
                    self.assertEqual(Path(scheduler.priority_path('fill', 'gha-auto-slot3-1')).name,
                                     '.priority-fill-gha.json')
            for node in ('server', '../other', ''):
                with patch.dict(os.environ, EMBYTG_SWEEP_OWNER=node):
                    self.assertIsNone(scheduler.pending_higher_lane('new', 'test-slot3'))
                    self.scan(folder, rows, probe)
                    self.assertIsNone(scheduler.pending_higher_lane('new', 'test-slot3'))
            self.assertEqual(observed, [3, 2] * 3 + [1] * 3)

    def test_local_keep_retry_when_capacity_recovers(self):
        row = dict(tmdb=123, series='Example', lib='TV', dir='Example', season=1, missing=[1, 2, 3, 4, 5])
        filename = 'Example - S01E05 - 1080p.mp4'
        observed = []
        real_fill = scheduler.try_fill

        def probe(item, *args, **kwargs):
            observed.append(item['missing'][0])
            if observed[-1] != 5:
                return None
            with patch.object(scheduler, 'keep_allowed', return_value=True), \
                    patch.object(scheduler, 'item_keep_eps', return_value={5}), \
                    patch.object(scheduler, 'keep_filename', return_value=filename), \
                    patch.object(scheduler, 'keep_files_for_call', return_value={filename: 900000000}), \
                    patch.object(scheduler.GS, 'ep_rel_prefix', return_value='TV/Example/'), \
                    patch.object(scheduler, 'ep_cooled', return_value=True), \
                    patch.object(scheduler, 'season_present_eps', return_value=set()):
                return real_fill(item, *args, **kwargs)

        with tempfile.TemporaryDirectory() as folder:
            for cap in (.5, .7):
                self.assertEqual(self.scan(folder, [row], probe, cap=cap)['reason'], 'scan_pending')
            result = self.scan(folder, [row], probe, cap=.9)
            self.assertEqual(observed, [5, 3, 5])
            self.assertTrue(result['job']['from_keep'])

    def test_revisit_only_when_rejected_size_fits(self):
        for measured in (True, False):
            rows = [dict(tmdb=123, series='Example', season=1, missing=[1, 2, 3, 4, 5])]
            observed = []
            def probe(item, labels, leased, minimum, maximum, *args, **kwargs):
                observed.append(item['missing'][0])
                if item['missing'][0] != 5:
                    return None
                if maximum >= 900000000:
                    return dict(item, ep=5, source_label='local')
                if measured:
                    raise scheduler.TooBig('local', 'large', actual_gb=.9)
                with patch.object(scheduler, 'invalid_candidate', return_value='too_big=0.90GB'):
                    scheduler.valid_candidates([dict(st=Mock(label='local'), episode={}, size=900000000)],
                                               minimum, maximum, item=item)
            with tempfile.TemporaryDirectory() as folder:
                for cap in (.5, .7):
                    self.assertEqual(self.scan(folder, rows, probe, cap=cap)['reason'], 'scan_pending')
                self.assertTrue(self.scan(folder, rows, probe, cap=.9)['ok'])
                self.assertEqual(observed, [5, 3, 5])

    def test_legacy_runner_cannot_skip_an_incomplete_lane(self):
        rows = [dict(tmdb=123, series='Example', season=1, missing=[1, 2, 3])]
        probe = Mock(return_value=None)
        with tempfile.TemporaryDirectory() as folder, patch.object(scheduler, 'HERE', folder):
            self.assertEqual(self.scan(folder, rows, probe)['reason'], 'scan_pending')
            for lane in ('upgrade', 'new', 'new2'):
                result = self.scan(folder, rows, probe, lane)
                self.assertEqual((result['reason'], result['lane']), ('scan_pending', 'fill'))
            self.assertIsNone(scheduler.pending_higher_lane('new', 'test-slot4'))
            self.assertIsNone(scheduler.pending_higher_lane('new', 'gha-auto-slot3-123'))
            self.assertEqual(probe.call_count, 1)
            self.assertEqual(self.scan(folder, [], probe)['reason'], 'empty_queue')
            self.assertIsNone(scheduler.pending_higher_lane('upgrade', 'test-slot3'))

    def test_publisher_fallback(self):
        for reason, count in [('scan_pending', 1), ('worker_probation', 1), ('no_queue', 1),
                              ('no_job', 3), ('empty_queue', 3), ('bad_json', 1)]:
            response = Mock(returncode=0, stdout=json.dumps({'ok': False, 'reason': reason}))
            with patch.object(gha_queue.subprocess, 'run', return_value=response) as run:
                self.assertEqual(gha_queue.publish_auto(), 1)
                self.assertEqual(run.call_count, count)
        with patch.object(gha_queue.subprocess, 'run', side_effect=TimeoutError) as run:
            self.assertEqual(gha_queue.publish_auto(), 1)
            self.assertEqual(run.call_count, 1)

    def test_publisher_retries_filtered_candidate_in_same_lane(self):
        rejected = dict(run_id='first', source_url='https://example.test/first',
                        source_label='emby.bangumi.ca', size=1, series='First',
                        target_rel='First.mp4')
        accepted = dict(run_id='second', source_url='https://example.test/second',
                        source_label='xqd', size=1, series='Second',
                        target_rel='Second.mp4')
        responses = [
            Mock(returncode=0, stdout=json.dumps({'ok': True, 'job': rejected})),
            Mock(returncode=0, stdout=json.dumps({'ok': True, 'job': accepted})),
        ]
        import gha_state
        with tempfile.TemporaryDirectory() as folder, \
                patch.object(gha_queue, 'QUEUE', folder), \
                patch.dict(os.environ, {'GHA_SOURCE_ALLOW': 'emby.bangumi.ca,xqd'}, clear=False), \
                patch.object(gha_state, 'release_item') as release_item, \
                patch.object(gha_state, 'find_claim', return_value=(None, None)), \
                patch.object(gha_queue.subprocess, 'run', side_effect=responses) as run:
            self.assertEqual(gha_queue.publish_auto(), 0)

            lanes = [call.args[0][call.args[0].index('--lane') + 1]
                     for call in run.call_args_list]
            self.assertEqual(lanes, ['fill', 'fill'])
            source_allow = [call.args[0][call.args[0].index('--source-allow') + 1]
                            for call in run.call_args_list]
            self.assertEqual(source_allow, ['emby.bangumi.ca,xqd', 'xqd'])
            release_item.assert_called_once()
            assignment = json.loads((Path(folder) / 'assign.json').read_text())
            self.assertEqual(assignment['items'][0]['filename'], 'Second.mp4')
            self.assertEqual(assignment['items'][0]['url'], accepted['source_url'])

    def test_requested_fill_survives_empty_done_queue(self):
        request = dict(tmdb=123, series='Example', season=1, missing=[3])
        probe = Mock(return_value=dict(request, ep=3, source_label='local'))
        with tempfile.TemporaryDirectory() as folder, \
                patch('catalog_controls.snapshot', return_value=({}, [])), \
                patch('catalog_controls.requested_fills', return_value=[request]) as requested:
            result = self.scan(folder, [], probe, done=True)
            self.assertTrue(result['ok'], result)
            probe.assert_called_once()
            requested.return_value = []
            self.assertEqual(self.scan(folder, [], probe, done=True)['reason'], 'lane_done')

    def test_requested_fill_survives_missing_queue_file(self):
        request = dict(tmdb=123, series='Example', season=1, missing=[3])
        probe = Mock(return_value=dict(request, ep=3, source_label='local'))
        with tempfile.TemporaryDirectory() as folder, \
                patch('catalog_controls.snapshot', return_value=({}, [])), \
                patch('catalog_controls.requested_fills', return_value=[request]):
            result = self.scan(folder, [], probe, done=True, queue_exists=False)
            self.assertTrue(result['ok'], result)
            probe.assert_called_once()

    def test_source_budget_does_not_skip_resident_fill(self):
        row = dict(tmdb=123, series='Example', dir='Example', season=1, missing=[2, 3], source_label='local')
        other = dict(row, tmdb=456, series='Other', dir='Other')
        filename = 'Example - S01E03 - 1080p.mp4'
        kept_job = dict(row, ep=3, from_keep=True, size=500000000, target_rel=filename)
        with tempfile.TemporaryDirectory() as folder, \
                patch.object(scheduler, 'keep_resident_eps', return_value={('example', 1, 3)}), \
                patch.object(scheduler, 'keep_filename', return_value=filename), \
                patch.object(scheduler, 'keep_files_for_call', return_value={filename: kept_job['size']}), \
                patch.object(scheduler, 'make_keep_job', return_value=kept_job) as make_job, \
                patch.object(scheduler, 'episode_anywhere') as duplicate_probe:
            probe = Mock(wraps=scheduler.try_fill)
            self.assertEqual(self.scan(folder, [other, row], probe)['reason'], 'source_budget')
            probe.assert_not_called()
            result = self.scan(folder, [other, row], probe, keep=True)
            self.assertTrue(result.get('ok'), result)
            self.assertTrue(result['job']['from_keep'])
            self.assertEqual(probe.call_args.args[0]['tmdb'], 123)
            self.assertEqual(probe.call_args.args[0]['missing'], [3])
            self.assertEqual(probe.call_args.args[1], [])
            make_job.return_value = None
            probe.reset_mock()
            self.assertEqual(self.scan(folder, [other, row], probe, keep=True)['reason'], 'source_budget')
            probe.assert_called_once()
            duplicate_probe.assert_not_called()

    def scan(self, folder, items, probe, lane='fill', attempts=1, cap=1, done=False, keep=False,
             queue_exists=True):
        path = Path(folder) / 'queue.json'
        if queue_exists:
            path.write_text(json.dumps({'items': items}))
        emitted = []
        state = Mock()
        state.norm_job.side_effect = dict
        state.worker_health.return_value = {}
        state.episode_blocked_set.return_value = set()
        state.episode_blocked_canonical.return_value = False
        state.source_success_rate.return_value = {}
        state.cooled_sources.return_value = set()
        state.eligible_sources.return_value = []
        guard = Mock()
        guard.Guard.return_value.states = ['local']
        args = ['next', '--run-id', 'test-slot3', '--lane', lane, '--max-attempts', str(attempts),
                '--max-size-gb', str(cap)]
        with patch.object(sys, 'argv', args), patch('socket.setdefaulttimeout'), patch('fcntl.flock'), \
                patch.object(scheduler.LQ, 'is_done', return_value=done), \
                patch.object(catalog_controls, 'STORE',
                             Path(folder) / '.catalog_controls.no_live.sqlite3'), patch.multiple(
                    scheduler, HERE=folder, LOCK=folder + '/test.lock', PAUSE_FILE=folder + '/pause',
                    LANES=('new', 'new2', 'fill', 'upgrade'),
                    QUEUE_FILES={name: str(path) for name in ('new', 'new2', 'new3', 'new4',
                                                               'new5', 'fill', 'upgrade', 'upgrade2')},
                    GS=state, SG=guard, emit=emitted.append,
                    stage=Mock(), _start_lock_watchdog=Mock(), _lane_gated=Mock(return_value=False),
                    _lane_scan_gated=Mock(return_value=False), read_claims=list, _session_count=lambda: 2,
                    reserved_slots=set, remote_slots=set, ingest_busy=lambda: False,
                    is_external_run=lambda run: True, choose_store_channel=lambda: (1, [1]),
                    load_cursor=lambda name: 1, new_done_hot_set=set, keep_allowed=lambda slot: keep,
                    set_asker_local=Mock(), hold_lease=Mock(), clear_held_lease=Mock(),
                    try_fill=probe, try_upgrade=probe, tmdb_id_valid=Mock(return_value=True),
                    broadcast=Mock(), write_claim=Mock()):
            scheduler.main()
        return emitted[-1]

    def test_legacy_cursor_cannot_rotate_first_upgrade(self):
        rows = [dict(tmdb=123, series='Example', season=1, ep=number) for number in (5, 1, 2)]
        probe = Mock(return_value=None)
        with tempfile.TemporaryDirectory() as folder:
            self.scan(folder, rows, probe, 'upgrade')
            self.assertEqual(probe.call_args_list[0].args[0]['ep'], 5)

    def test_stale_priority_marker_does_not_block_lower_lane(self):
        current = dict(tmdb=123, series='Current', season=1, missing=[1])
        stale = dict(tmdb=999, series='Old', season=1, missing=[1])
        with tempfile.TemporaryDirectory() as folder, patch.object(scheduler, 'HERE', folder), \
                patch.object(scheduler, 'LANES', ('fill', 'upgrade', 'new')), \
                patch.object(scheduler, 'QUEUE_FILES', {
                    'fill': str(Path(folder) / 'fill.json'),
                    'upgrade': str(Path(folder) / 'upgrade.json'),
                    'new': str(Path(folder) / 'new.json')}):
            queue = Path(folder) / 'fill.json'
            queue.write_text(json.dumps({'items': [current]}))
            marker = Path(scheduler.priority_path('fill', 'test-slot3'))
            marker.parent.mkdir(parents=True, exist_ok=True)
            marker.write_text(json.dumps([scheduler.sweep_key(stale)]))
            self.assertIsNone(scheduler.pending_higher_lane('upgrade', 'test-slot3'))

    def test_completed_priority_marker_does_not_block_lower_lane(self):
        current = dict(tmdb=123, series='Current', season=1, missing=[1])
        with tempfile.TemporaryDirectory() as folder, patch.object(scheduler, 'HERE', folder), \
                patch.object(scheduler, 'LANES', ('fill', 'upgrade', 'new')), \
                patch.object(scheduler, 'QUEUE_FILES', {
                    'fill': str(Path(folder) / 'fill.json'),
                    'upgrade': str(Path(folder) / 'upgrade.json'),
                    'new': str(Path(folder) / 'new.json')}):
            queue = Path(folder) / 'fill.json'
            queue.write_text(json.dumps({'items': [current]}))
            marker = Path(scheduler.priority_path('fill', 'test-slot3'))
            marker.parent.mkdir(parents=True, exist_ok=True)
            marker.write_text(json.dumps([scheduler.sweep_key(current)]))
            self.assertIsNone(scheduler.pending_higher_lane('upgrade', 'test-slot3'))

    def test_unscanned_current_priority_item_blocks_lower_lane(self):
        current = dict(tmdb=123, series='Current', season=1, missing=[1])
        with tempfile.TemporaryDirectory() as folder, patch.object(scheduler, 'HERE', folder), \
                patch.object(scheduler, 'LANES', ('fill', 'upgrade', 'new')), \
                patch.object(scheduler, 'QUEUE_FILES', {
                    'fill': str(Path(folder) / 'fill.json'),
                    'upgrade': str(Path(folder) / 'upgrade.json'),
                    'new': str(Path(folder) / 'new.json')}):
            queue = Path(folder) / 'fill.json'
            queue.write_text(json.dumps({'items': [current]}))
            marker = Path(scheduler.priority_path('fill', 'test-slot3'))
            marker.parent.mkdir(parents=True, exist_ok=True)
            marker.write_text(json.dumps([]))
            self.assertEqual(scheduler.pending_higher_lane('upgrade', 'test-slot3'), 'fill')

    def test_long_fill_batches_still_block_lower_lane(self):
        current = dict(tmdb=123, series='Current', season=1, missing=[1, 2, 3, 4, 5])
        with tempfile.TemporaryDirectory() as folder, patch.object(scheduler, 'HERE', folder), \
                patch.object(scheduler, 'LANES', ('fill', 'upgrade', 'new')), \
                patch.object(scheduler, 'QUEUE_FILES', {
                    'fill': str(Path(folder) / 'fill.json'),
                    'upgrade': str(Path(folder) / 'upgrade.json'),
                    'new': str(Path(folder) / 'new.json')}):
            queue = Path(folder) / 'fill.json'
            queue.write_text(json.dumps({'items': [current]}))
            batches = list(scheduler.fill_batches([current], 2, set(), set()))
            marker = Path(scheduler.priority_path('fill', 'test-slot3'))
            marker.parent.mkdir(parents=True, exist_ok=True)
            marker.write_text(json.dumps([scheduler.sweep_key(batches[0])]))
            self.assertEqual(scheduler.pending_higher_lane('upgrade', 'test-slot3'), 'fill')

    def test_last_episode_is_reached_before_fallback(self):
        observed = []
        def probe(item, *args, **kwargs):
            observed.extend(item['missing'])
            if 1 in item['missing']:
                return dict(item, ep=1, source_label='local')
        rows = [dict(tmdb=123, series='Example', season=1, missing=[1, 2, 3, 4, 5])]
        with tempfile.TemporaryDirectory() as folder:
            for turn in range(2):
                self.assertEqual(self.scan(folder, rows, probe)['reason'], 'scan_pending')
            self.assertTrue(self.scan(folder, rows, probe)['ok'])
            self.assertEqual(observed, [5, 4, 3, 2, 1])
            self.assertFalse(list(Path(folder, 'logs').glob('.priority-*')))

    def test_slow_slot_and_upgrade_exhaustion(self):
        for lane, limit, count in [('fill', 120, 21), ('upgrade', 8, 9)]:
            probe = Mock(return_value=None)
            rows = [dict(tmdb=index + 1, series=str(index), dir=str(index), season=1, ep=2, missing=[2]) for index in range(count)]
            with tempfile.TemporaryDirectory() as folder:
                self.assertEqual(self.scan(folder, rows, probe, lane, limit, 0.53)['reason'], 'scan_pending')
                self.assertEqual(probe.call_count, count - 1)
                self.assertEqual(self.scan(folder, rows[::-1], probe, lane, limit, 0.53)['reason'], 'no_job')
                self.assertEqual(probe.call_count, count)

    def test_reorder_refresh_slot_and_reset(self):
        with tempfile.TemporaryDirectory() as folder:
            path = os.path.join(folder, 'slot1')
            items = [dict(tmdb=index, season=1, missing=[4]) for index in range(41)]
            remaining, keys, seen = scheduler.sweep_pending(items, path)
            seen.update(keys[id(item)] for item in remaining[:20])
            scheduler.save_sweep(path, seen)
            items[0]['missing'].append(5)
            refreshed = list(reversed(items))
            remaining, keys, seen = scheduler.sweep_pending(refreshed, path)
            self.assertEqual(remaining, refreshed[:21] + [items[0]])
            self.assertEqual(len(seen), 19)
            self.assertEqual(scheduler.sweep_pending(items, path + 'other')[0], items)
            scheduler.save_sweep(path, set())
            self.assertEqual(scheduler.sweep_pending(items, path)[0], items)

    def test_different_versions(self):
        base = dict(tmdb=123, season=1, ep=2, current_rel='first')
        self.assertNotEqual(scheduler.sweep_key(base), scheduler.sweep_key(dict(base, current_rel='second')))
