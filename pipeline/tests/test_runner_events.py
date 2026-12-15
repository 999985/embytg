import datetime
import json
import sqlite3
from contextlib import closing
import ingest_events
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

import runner_report


class RunnerEvents(unittest.TestCase):
    def test_claim_worker_matches_item_lease_across_stages(self):
        import gha_next3
        with tempfile.TemporaryDirectory() as folder, patch.object(gha_next3, 'HERE', folder), \
                patch.object(gha_next3.GS, 'CLAIM_DIR', str(Path(folder) / 'claims')):
            ledger = Path(folder) / '.landings'
            for worker in ('slot1', 'node:slot5'):
                job = dict(run_id='test-' + worker, lane='fill', worker='slot5' if ':' in worker else '')
                gha_next3.write_claim('fill', job, 1, worker=worker)
                saved = json.loads(Path(gha_next3.GS.claim_path_for('fill', job)).read_text())
                self.assertEqual(saved['worker'], worker)
                ingest_events.lifecycle('closed', saved, ledger)
                with closing(ingest_events.open_ledger(ledger)) as database:
                    rows = database.execute('SELECT payload FROM events WHERE run_id=?', (job['run_id'],))
                    self.assertEqual([json.loads(row[0])['worker'] for row in rows], [worker] * 3)

    def test_rollback_records_actual_outcome_even_if_journal_fails(self):
        import gha_finish
        job = dict(run_id='upgrade')
        for outcome, stage in [('no_dup', 'rollback_skipped'), ('target_exists', 'rollback_skipped'),
                               ('restored:0', 'rolled_back'), (OSError('busy'), 'rollback_failed')]:
            with patch.object(gha_finish, 'restore_dup', side_effect=[outcome]), \
                    patch.object(gha_finish, 'write_journal', side_effect=OSError('full')) as journal, \
                    patch.object(gha_finish, 'record_stage') as event:
                result = gha_finish.rollback_pre_dup(job, RuntimeError('finish'))
                event.assert_called_once_with(stage, job)
                self.assertEqual(journal.call_args.args[1], stage)
                self.assertEqual(result, outcome if isinstance(outcome, str) else 'rollback_failed:busy')

    def test_rename_events_follow_journal(self):
        import gha_finish
        job = dict(run_id='upgrade', old_rel='old', target_rel='new')
        with tempfile.TemporaryDirectory() as folder, patch.object(gha_finish, 'LANDING_LOG_DIR', folder), \
                patch.object(gha_finish, 'journal_path', return_value=folder + '/journal.json'):
            gha_finish.write_journal(job, 'before_old_rename')
            gha_finish.write_journal(job, 'old_renamed', {'rename_action': 'already'})
            with closing(ingest_events.open_ledger(folder)) as database:
                self.assertEqual(database.execute('SELECT stage FROM events ORDER BY rowid').fetchall(),
                                 [('before_old_rename',), ('old_already_renamed',)])

    def test_candidate_and_claim_are_ordered_and_idempotent(self):
        with tempfile.TemporaryDirectory() as folder, patch('time.time', return_value=200):
            job = dict(run_id='new', discovered_at=180)
            ingest_events.lifecycle('claimed', job, folder)
            ingest_events.lifecycle('claimed', job, folder)
            ingest_events.lifecycle('claimed', dict(run_id='legacy'), folder)
            ingest_events.lifecycle('claimed', dict(run_id='invalid', discovered_at=201), folder)
            with closing(ingest_events.open_ledger(folder)) as database:
                self.assertEqual(database.execute('SELECT stage,ts FROM events ORDER BY rowid').fetchall(),
                                 [('discovered', 180), ('claimed', 200), ('claimed', 200), ('claimed', 200)])

    def test_same_second_finish_and_cancel(self):
        import gha_finish
        import gha_cancel
        with tempfile.TemporaryDirectory() as folder, patch.object(gha_finish, 'LANDING_LOG_DIR', folder), \
                patch.object(gha_cancel, 'HERE', folder), patch('time.time', return_value=200), \
                patch.dict('os.environ', EMBYTG_RUN_TIMES='0,100,140,0,141,200,0'):
            gha_finish.record_stage('manifest_verified', dict(run_id='success'))
            with patch.dict('os.environ', EMBYTG_RUN_TIMES='0,100,200,1'):
                gha_cancel.record_cancel(dict(run_id='failure'), 'source_download_failed')
            with patch.object(ingest_events, 'runner_timeline', side_effect=RuntimeError):
                gha_finish.record_stage('finish_failed', dict(run_id='broken'))
                gha_cancel.record_cancel(dict(run_id='broken'), 'other')
            for path, expected in [(folder, ['uploaded', 'manifest_verified', 'finish_failed']),
                                   (Path(folder) / '.landings', ['download_stage_failed', 'source_download_failed', 'cancelled', 'cancelled'])]:
                with closing(ingest_events.open_ledger(path)) as database:
                    stages = database.execute('SELECT stage FROM events WHERE ts=200 ORDER BY rowid')
                    self.assertEqual([row[0] for row in stages], expected)

    def test_local_finish_errors_do_not_reduce_source_weight(self):
        import source_stats
        with tempfile.TemporaryDirectory() as folder, patch.object(source_stats, 'DB', str(Path(folder) / 'test.db')):
            source_stats.record('sample', 'fill', mbps=3)
            source_stats.record('sample', 'fill', result='fail', reason='等待收尾锁超时（1800s）')
            source_stats.record('offline', 'fill', result='fail', reason='pc_register 登记失败')
            rows = source_stats.report()['sources']
            self.assertEqual(rows['sample']['success_rate'], .5)
            self.assertEqual(rows['sample']['scored_success_rate'], 1)
            self.assertEqual(rows['sample']['weight'], 1)
            self.assertEqual(rows['offline']['weight'], .5)
            self.assertIsNone(rows['offline']['scored_success_rate'])

    def test_runner_timeline(self):
        job = dict(run_id='one', ts=100)
        with tempfile.TemporaryDirectory() as folder, patch.dict('os.environ', EMBYTG_RUN_TIMES='0,100,140,0,141,181,5,185,200,0'):
            self.assertEqual(ingest_events.runner_timeline(job, folder), 6)
            self.assertEqual(ingest_events.runner_timeline(job, folder), 0)
            with closing(ingest_events.open_ledger(folder)) as database:
                stages = {stage: json.loads(payload) for stage, payload in database.execute('SELECT stage,payload FROM events')}
            self.assertEqual(stages['upload_attempt_1_failed']['rc'], 5)
            self.assertEqual(stages['uploaded']['seconds'], 15)
            self.assertEqual(stages['media_ready']['seconds'], 40)
            self.assertEqual(stages['downloading']['ts'], 100)

    def test_runner_rejects_inconsistent_sequence(self):
        with tempfile.TemporaryDirectory() as folder:
            for raw in ('', 'bad', '0,200,100,0', '0,100,110,8,111,150,0', '0,100,101,0,102,103,0,104,105,0'):
                with patch.dict('os.environ', EMBYTG_RUN_TIMES=raw):
                    self.assertEqual(ingest_events.runner_timeline(dict(run_id='bad'), folder), 0)
            self.assertEqual(list(Path(folder).iterdir()), [])
            with patch.dict('os.environ', EMBYTG_RUN_TIMES='1,100,101,5'):
                self.assertEqual(ingest_events.runner_timeline(dict(run_id='keep'), folder), 2)
            with closing(ingest_events.open_ledger(folder)) as database:
                self.assertEqual({row[0] for row in database.execute('SELECT stage FROM events')},
                                 {'local_check', 'download_stage_failed'})

    def test_pending_index_matches_exact_version_once(self):
        with tempfile.TemporaryDirectory() as folder, closing(sqlite3.connect(':memory:')) as resources:
            job = dict(run_id='one', ts=10, rel='show.mp4', file_id='file', tmdb=42, size=100, quality='1440p')
            for stage in ('index_pending', 'verified', 'closed'):
                ingest_events.record_event(stage, job, folder)
            resources.execute('CREATE TABLE resource_state(rel,size,tmdb,emby_item,width,height,stage,probed_at)')
            resources.execute("INSERT INTO resource_state VALUES ('show.mp4',100,42,'item',1920,1080,'emby',5)")
            paths = {'file': 'show.mp4'}
            self.assertEqual(ingest_events.reconcile_index(resources, paths, folder), 0)
            resources.execute('UPDATE resource_state SET width=2560,height=1440')
            self.assertEqual(ingest_events.reconcile_index(resources, {'other': 'show.mp4'}, folder), 0)
            self.assertEqual(ingest_events.reconcile_index(resources, paths, folder), 1)
            self.assertEqual(ingest_events.reconcile_index(resources, paths, folder), 0)

    def test_claim_latency_and_cache_window(self):
        import source_stats
        with patch.object(source_stats.time, 'time', return_value=1000):
            self.assertEqual(source_stats.claim_elapsed(dict(ts=900)), 100)
            self.assertEqual(source_stats.claim_elapsed(dict(ts=900, claimed_at=800)), 200)
            self.assertIsNone(source_stats.claim_elapsed(dict(ts=1001, claimed_at='invalid')))
        with tempfile.TemporaryDirectory() as folder, patch.object(source_stats, 'DB', str(Path(folder) / 'test.db')), \
             patch.object(source_stats, '_W', dict(t=0, m={}, days=None)):
            source_stats.record('sample', 'fill', secs=-0.001)
            source_stats.record('sample', 'fill', secs=250, result='fail')
            source_stats.record('sample', 'fill', secs=120)
            row = source_stats.report()['sources']['sample']
            self.assertEqual((row['median_secs'], row['claim_to_finish_samples']), (120, 1))
            self.assertIn('sample', source_stats.weights(days=14))
            self.assertEqual(source_stats.weights(days=0), {})

    def test_optional_metrics_do_not_break_finish(self):
        import gha_finish
        with patch.object(gha_finish, 'td_parts', side_effect=OSError('offline')), \
             patch.object(gha_finish.LQ, 'is_done', side_effect=OSError('offline')):
            self.assertEqual(gha_finish.finish_metrics({'lane': 'fill'}, 'id', 501), (501, None))
        with patch.object(gha_finish, 'td_parts', return_value=[{'plain_size': 500}]), \
             patch.object(gha_finish.LQ, 'is_done', return_value=False):
            self.assertEqual(gha_finish.finish_metrics({'lane': 'fill'}, 'id', 501), (500, False))

    def test_missing_ledger_preserves_claim(self):
        import gha_finish
        import gha_next3
        job = dict(run_id='test')
        with patch.dict('sys.modules', ingest_events=None), patch.object(gha_next3.GS, 'write_claim') as write:
            gha_next3.write_claim('fill', job)
            write.assert_called_once_with('fill', job)
            gha_finish.record_stage('closed', job)
        with patch.object(gha_next3.GS, 'write_claim', side_effect=OSError('disk full')):
            with self.assertRaises(OSError):
                gha_next3.write_claim('fill', job)

    def test_ledger_is_idempotent_and_append_only(self):
        with tempfile.TemporaryDirectory() as folder, patch.object(runner_report, 'HERE', folder):
            directory = Path(folder) / '.landings'
            directory.mkdir()
            stamp = int(datetime.datetime(2026, 12, 15, 12).timestamp())
            row = dict(run_id='one', ts=stamp, lane='fill')
            path = directory / '2026-12-15.jsonl'
            path.write_text(json.dumps(row) + '\n' + json.dumps(dict(row, ts=stamp+1)))
            self.assertEqual(ingest_events.reconcile(directory)['inserted'], 1)
            self.assertEqual(ingest_events.reconcile(directory)['inserted'], 0)
            self.assertEqual(runner_report.completion_events(stamp, stamp+1), ([row], 'event_store'))
            with closing(ingest_events.open_ledger(directory)) as database:
                for command in ['DELETE FROM events', 'UPDATE events SET ts=1']:
                    with self.assertRaises(sqlite3.IntegrityError):
                        database.execute(command)
                database.execute("INSERT OR REPLACE INTO events VALUES ('one','verified',1,'{}')")
                database.commit()
                self.assertEqual(ingest_events.verified(directory, stamp, stamp+1), [row])
            second = dict(row, run_id='second')
            self.assertEqual(ingest_events.lifecycle('claimed', dict(second, source_url='private'), directory), 1)
            self.assertEqual(ingest_events.record_event('verified', second, directory), 1)
            self.assertEqual(runner_report.completion_events(stamp, stamp+1), ([row, second], 'event_store_mismatch'))
            path.unlink()
            self.assertEqual(runner_report.completion_events(stamp, stamp+1), ([row, second], 'event_store_unconfirmed'))
            logs = Path(folder) / 'logs'
            logs.mkdir()
            (logs / 'source_requests.log').write_text((json.dumps({'ts': stamp}) + '\n') * 7)
            self.assertEqual(runner_report._req_per_ep_recent(stamp+1), 3.5)
            with patch.object(runner_report, 'completion_events') as fetch:
                self.assertEqual(runner_report._req_per_ep_recent(stamp+1, completed=2), 3.5)
                self.assertEqual(runner_report._req_per_ep_recent(stamp+1, completed=0), runner_report.REQ_PER_EP)
                fetch.assert_not_called()

    def test_midnight_and_retries(self):
        with tempfile.TemporaryDirectory() as folder, patch.object(runner_report, 'HERE', folder):
            directory = Path(folder) / '.landings'
            directory.mkdir()
            midnight = int(datetime.datetime(2026, 12, 15).timestamp())
            before = directory / '2026-12-14.jsonl'
            after = directory / '2026-12-15.jsonl'
            before.write_text(json.dumps(dict(run_id='legacy', ts=midnight-1, size=300)))
            self.assertIsNone(runner_report.runner_events(midnight-60, midnight+60))
            recent = dict(run_id='fresh', ts=midnight, size=500, uploaded_bytes=120, lane='fill')
            rows = [recent, recent, dict(recent, run_id='registered', uploaded_bytes=0),
                    dict(recent, run_id='future', ts=midnight+61)]
            after.write_text('\n'.join(map(json.dumps, rows)))
            events = runner_report.runner_events(midnight-60, midnight+60)
            self.assertEqual([row['run_id'] for row in events], ['legacy', 'fresh', 'registered'])
            self.assertEqual(runner_report.upload_totals(events), dict(
                measured=2, zero_bytes=1, unknown=1, uploaded_bytes=120, lanes={'unknown': 1, 'fill': 2}))
            after.write_text('{')
            self.assertIsNone(runner_report.runner_events(midnight-60, midnight+60))
