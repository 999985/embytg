import contextlib
import sqlite3
import sys
import types
import unittest
from unittest import mock

for dependency in ('fcntl', 'nfo_std', 'catalog_maintenance', 'identity_notes', 'quality_gate'):
    sys.modules.setdefault(dependency, types.ModuleType(dependency))

import catalog_control_tower
import catalog_v2


class ControlTowerTaskIdentityTest(unittest.TestCase):
    def test_active_jobs_prefers_matching_pc_progress_title(self):
        with contextlib.closing(sqlite3.connect(':memory:')) as connection:
            connection.row_factory = sqlite3.Row
            connection.execute('create table job_claim(worker text,run_id text,ts integer,ttl integer,key text)')
            connection.execute('create table catalog(tmdb_id integer,kind text,title text)')
            connection.execute('create table worker_stat(worker text,run_id text,progress_title text)')
            connection.execute(
                'insert into job_claim values(?,?,?,?,?)',
                ('pc-bot', 'pc-run', 100, 1000, 'tv|id:46234|(0, 1)|S0E1'),
            )
            connection.execute(
                'insert into worker_stat values(?,?,?)',
                ('pc-bot', 'pc-run', '胜者即是正义'),
            )
            with mock.patch.object(catalog_v2, 'job_stages', return_value={'pc-run': []}), \
                    mock.patch.object(catalog_v2, 'transfer', return_value={}):
                jobs = catalog_v2.active_jobs(connection, 200)
        self.assertEqual('胜者即是正义', jobs[0]['title'])
        self.assertEqual('S0E1', jobs[0]['episode'])

    def test_active_jobs_ignores_progress_title_from_another_pc_run(self):
        with contextlib.closing(sqlite3.connect(':memory:')) as connection:
            connection.row_factory = sqlite3.Row
            connection.execute('create table job_claim(worker text,run_id text,ts integer,ttl integer,key text)')
            connection.execute('create table catalog(tmdb_id integer,kind text,title text)')
            connection.execute('create table worker_stat(worker text,run_id text,progress_title text)')
            connection.execute(
                'insert into job_claim values(?,?,?,?,?)',
                ('pc-bot', 'new-run', 100, 1000, 'tv|id:46234|(0, 1)|S0E1'),
            )
            connection.execute(
                'insert into worker_stat values(?,?,?)',
                ('pc-bot', 'old-run', '旧任务'),
            )
            with mock.patch.object(catalog_v2, 'job_stages', return_value={'new-run': []}), \
                    mock.patch.object(catalog_v2, 'transfer', return_value={}):
                jobs = catalog_v2.active_jobs(connection, 200)
        self.assertEqual('TMDB 46234', jobs[0]['title'])

    def test_active_jobs_excludes_manifest_verified_cleanup_runs(self):
        with contextlib.closing(sqlite3.connect(':memory:')) as connection:
            connection.row_factory = sqlite3.Row
            connection.execute('create table job_claim(worker text,run_id text,ts integer,ttl integer,key text)')
            connection.execute('create table catalog(tmdb_id integer,kind text,title text)')
            connection.execute('create table worker_stat(worker text,run_id text,progress_title text)')
            connection.execute(
                'insert into job_claim values(?,?,?,?,?)',
                ('slot5', 'done-run', 100, 1000, 'tv|id:46234|(0, 1)|S0E1'),
            )
            connection.execute(
                'insert into job_claim values(?,?,?,?,?)',
                ('slot6', 'active-run', 100, 1000, 'tv|id:46235|(0, 1)|S0E1'),
            )
            with mock.patch.object(catalog_v2, 'job_stages', return_value={
                    'done-run': [{'label': '分片已核验', 'ts': 150}],
                    'active-run': [{'label': '已领取', 'ts': 150}],
                }), mock.patch.object(catalog_v2, 'transfer', return_value={}):
                jobs = catalog_v2.active_jobs(connection, 200)
        self.assertEqual([job['taskId'] for job in jobs], ['active-run'])

    def test_task_center_identity_overrides_raw_telemetry_title(self):
        payload = {
            'jobs': [{
                'taskId': 'pc-run',
                'title': 'TMDB 46234',
                'episode': 'S0E1',
                'heartbeat': 'missing',
                'heartbeat_updated': None,
            }],
        }
        report = {
            'slots': [{
                'run': 'pc-run',
                'title': '胜者即是正义',
                'episode': 'S0E1',
                'heartbeat': 'fresh',
                'heartbeat_updated': 100,
            }],
        }

        result = catalog_control_tower._merge_task_slot_identity(payload, report)

        self.assertEqual('胜者即是正义', result['jobs'][0]['title'])
        self.assertEqual('S0E1', result['jobs'][0]['episode'])
        self.assertEqual('fresh', result['jobs'][0]['heartbeat'])
        self.assertEqual(100, result['jobs'][0]['heartbeat_updated'])

    def test_fresh_phase_observation_suppresses_stale_shared_progress(self):
        job = {
            'taskId': 'slot6-run',
            'title': '测试任务',
            'worker': 'slot6',
            'updated': 400,
            'heartbeat': 'fresh',
            'heartbeat_updated': 990,
            'observed_ts': 990,
        }

        result = catalog_control_tower._job_projection(job, now=1000)

        self.assertEqual(600, result['age_seconds'])
        self.assertEqual(10, result['phase_age_seconds'])
        self.assertTrue(result['phase_fresh'])
        self.assertFalse(result['progress_stale'])

    def test_task_center_supplies_phase_observation_to_telemetry_job(self):
        payload = {
            'jobs': [{
                'taskId': 'slot6-run',
                'title': 'TMDB 46234',
                'episode': 'S1E1',
                'heartbeat': 'fresh',
                'heartbeat_updated': 990,
                'updated': 400,
            }],
        }
        report = {
            'slots': [{
                'run': 'slot6-run',
                'observed_ts': 990,
            }],
        }

        result = catalog_control_tower._merge_task_slot_identity(payload, report)

        self.assertEqual(990, result['jobs'][0]['latest_phase_ts'])

    def test_stale_task_without_fresh_phase_remains_attention(self):
        job = {
            'taskId': 'slot6-run',
            'title': '测试任务',
            'worker': 'slot6',
            'updated': 400,
            'heartbeat': 'fresh',
            'heartbeat_updated': 400,
        }

        result = catalog_control_tower._job_projection(job, now=1000)

        self.assertFalse(result['phase_fresh'])
        self.assertTrue(result['progress_stale'])

    def test_fresh_heartbeat_suppresses_stale_without_shared_manifest(self):
        # PC bot claims have no shared shard manifest, so the shared
        # progress age is unknown. A fresh heartbeat is the only liveness
        # evidence for them and must not be reported as a stalled task.
        job = {
            'taskId': 'pc-run',
            'title': 'PC bot 任务',
            'worker': 'pc-bot',
            'updated': None,
            'heartbeat': 'fresh',
            'heartbeat_updated': 990,
        }

        result = catalog_control_tower._job_projection(job, now=1000)

        self.assertIsNone(result['age_seconds'])
        self.assertFalse(result['phase_fresh'])
        self.assertFalse(result['progress_stale'])

    def test_unknown_progress_without_heartbeat_is_stale(self):
        job = {
            'taskId': 'pc-run',
            'title': 'PC bot 任务',
            'worker': 'pc-bot',
            'updated': None,
            'heartbeat': 'missing',
            'heartbeat_updated': None,
        }

        result = catalog_control_tower._job_projection(job, now=1000)

        self.assertTrue(result['progress_stale'])

    def test_verified_manifest_without_heartbeat_is_not_stale(self):
        # A run that already passed manifest verification has finished its
        # transfer. The runner removes the heartbeat file during cleanup and
        # the shared manifest is already gone, so neither signal exists.
        job = {
            'taskId': 'pc-run',
            'title': 'PC bot 任务',
            'worker': 'pc-bot',
            'updated': None,
            'heartbeat': 'missing',
            'heartbeat_updated': None,
            'stages': [{'ts': 900, 'label': '分片已核验', 'stage': 'manifest_verified'}],
        }

        result = catalog_control_tower._job_projection(job, now=1000)

        self.assertTrue(result['terminal'])
        self.assertFalse(result['progress_stale'])

    def test_missing_slot_does_not_erase_telemetry_identity(self):
        payload = {'jobs': [{'taskId': 'other', 'title': '原任务', 'episode': 'S1E1'}]}

        result = catalog_control_tower._merge_task_slot_identity(payload, {'slots': []})

        self.assertEqual('原任务', result['jobs'][0]['title'])
        self.assertEqual('S1E1', result['jobs'][0]['episode'])

    def test_clean_snapshot_does_not_emit_navigation_noise(self):
        snapshots = {
            'overview': {'timestamp': 990},
            'tasks': {'timestamp': 990, 'jobs': [], 'channels': []},
            'infra': {'ts': 990, 'mounted': True, 'services': []},
            'review': {'timestamp': 990, 'movies': 0, 'episodes': 0},
            'health': {'generated_at': 990, 'busy': False},
            'queue': {'generated': 990},
        }
        result = catalog_control_tower.aggregate(snapshots, now=1000, stale_after=3600)
        self.assertEqual([], result['blockers'])
        self.assertEqual([], result['actions'])


if __name__ == '__main__':
    unittest.main()
