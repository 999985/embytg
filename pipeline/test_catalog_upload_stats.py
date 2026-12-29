import contextlib
import datetime
import json
import sqlite3
import tempfile
import unittest
from pathlib import Path

import catalog_upload_stats


class CatalogUploadStatsTest(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.path = Path(self.temp.name) / "events.sqlite3"
        with contextlib.closing(sqlite3.connect(self.path)) as connection, connection:
            connection.execute(
                "create table events(run_id text, stage text, ts integer, payload text)"
            )

    def tearDown(self):
        self.temp.cleanup()

    def add(self, run_id, stage, stamp, **payload):
        with contextlib.closing(sqlite3.connect(self.path)) as connection, connection:
            connection.execute(
                "insert into events values(?,?,?,?)",
                (run_id, stage, stamp, json.dumps(payload)),
            )

    def test_worker_distribution_and_terminal_day(self):
        zone = datetime.timezone(datetime.timedelta(hours=8))
        day = datetime.datetime(2026, 12, 28, 12, tzinfo=zone).timestamp()
        self.add("20261228_1-slot1-fill-a", "manifest_verified", int(day), worker="slot1", size=100)
        self.add("20261228_1-slot1-fill-a", "upload_failed", int(day) + 1, worker="slot1", size=100)
        self.add("20261228_3-slot2-fill-c", "upload_failed", int(day) + 2, worker="slot2", size=50)
        self.add("20261228_2-pc-bot-fill-b", "manifest_verified", int(day) + 10, worker="pc-bot", size=200)
        self.add("20261228_2-pc-bot-fill-b", "closed", int(day) + 11, worker="pc-bot", size=200)
        result = catalog_upload_stats.report(self.path, now=int(day), count=1)
        self.assertEqual(result["version"], 2)
        row = result["days"][0]
        self.assertEqual(row["success"], 2)
        self.assertEqual(row["success_bytes"], 300)
        self.assertEqual(row["upload_failed"], 1)
        self.assertEqual(row["workers"]["slot1"]["success"], 1)
        self.assertEqual(row["workers"]["pc-bot"]["success_bytes"], 200)
        self.assertEqual(result["totals"]["success"], 2)

    def test_success_after_midnight_is_counted_on_terminal_day_only(self):
        zone = datetime.timezone(datetime.timedelta(hours=8))
        first = datetime.datetime(2026, 12, 28, 23, 59, tzinfo=zone).timestamp()
        second = first + 120
        self.add("20261228_1-slot7-fill-a", "manifest_verified", int(second), worker="slot7", size=500)
        result = catalog_upload_stats.report(self.path, now=int(second), count=2)
        before, after = result["days"]
        self.assertEqual(before["success"], 0)
        self.assertEqual(after["success"], 1)
        self.assertEqual(after["success_bytes"], 500)

    def test_all_eight_channels_are_reported_separately(self):
        zone = datetime.timezone(datetime.timedelta(hours=8))
        day = int(datetime.datetime(2026, 12, 28, 12, tzinfo=zone).timestamp())
        for worker in catalog_upload_stats.WORKERS:
            self.add(f"20261228_1-{worker}-fill-a", "manifest_verified", day, worker=worker, size=10)
        result = catalog_upload_stats.report(self.path, now=day, count=1)
        row = result["days"][0]
        self.assertEqual(row["success"], 8)
        self.assertEqual(set(row["workers"]), set(catalog_upload_stats.WORKERS))
        for worker in catalog_upload_stats.WORKERS:
            self.assertEqual(row["workers"][worker]["success"], 1, worker)

    def test_pc_bot_run_id_slot5_prefix_does_not_hide_the_real_channel(self):
        # PC bot reuses the historical slot5 lock name inside its run id.
        # The payload worker must win so the upload is not attributed to the
        # node2 slot5 lane.
        zone = datetime.timezone(datetime.timedelta(hours=8))
        day = int(datetime.datetime(2026, 12, 28, 12, tzinfo=zone).timestamp())
        self.add("20261228_1-slot5-fill-a", "manifest_verified", day, worker="pc-bot", size=99)
        result = catalog_upload_stats.report(self.path, now=day, count=1)
        row = result["days"][0]
        self.assertEqual(row["workers"]["pc-bot"]["success"], 1)
        self.assertEqual(row["workers"]["slot5"]["success"], 0)

    def test_non_upload_probe_runs_are_not_attributed_to_a_channel(self):
        zone = datetime.timezone(datetime.timedelta(hours=8))
        day = int(datetime.datetime(2026, 12, 28, 12, tzinfo=zone).timestamp())
        self.add("ready-4-abc", "cancelled", day, worker="ready-4-abc", size=10)
        result = catalog_upload_stats.report(self.path, now=day, count=1)
        row = result["days"][0]
        self.assertEqual(row["success"], 0)
        self.assertEqual(sum(day_workers["success"] for day_workers in row["workers"].values()), 0)

    def test_failure_buckets_are_kept_separate_from_success(self):
        zone = datetime.timezone(datetime.timedelta(hours=8))
        stamp = int(datetime.datetime(2026, 12, 29, 12, tzinfo=zone).timestamp())
        self.add("run-slot3-fill-a", "source_download_failed", stamp, worker="slot3", size=100)
        self.add("run-slot4-fill-b", "upload_failed", stamp, worker="slot4", size=200)
        self.add("run-slot5-fill-c", "finish_failed", stamp, worker="slot5", size=300)
        result = catalog_upload_stats.report(self.path, now=stamp, count=1)["days"][0]
        self.assertEqual(result["source_failed"], 1)
        self.assertEqual(result["upload_failed"], 1)
        self.assertEqual(result["finish_failed"], 1)
        self.assertEqual(result["failed_bytes"], 600)
        self.assertTrue(result["recorded"])

    def test_days_before_ledger_start_are_marked_unrecorded(self):
        zone = datetime.timezone(datetime.timedelta(hours=8))
        stamp = int(datetime.datetime(2026, 12, 29, 12, tzinfo=zone).timestamp())
        self.add("run-slot1-fill-a", "manifest_verified", stamp, worker="slot1", size=100)
        rows = catalog_upload_stats.report(self.path, now=stamp, count=2)["days"]
        self.assertFalse(rows[0]["recorded"])
        self.assertTrue(rows[1]["recorded"])

    def test_unrelated_events_do_not_extend_upload_ledger_coverage(self):
        zone = datetime.timezone(datetime.timedelta(hours=8))
        previous = int(datetime.datetime(2026, 12, 28, 12, tzinfo=zone).timestamp())
        stamp = previous + 86400
        self.add("run-slot1-fill-a", "claimed", previous, worker="slot1")
        self.add("run-slot1-fill-a", "manifest_verified", stamp, worker="slot1", size=100)
        rows = catalog_upload_stats.report(self.path, now=stamp, count=2)["days"]
        self.assertFalse(rows[0]["recorded"])
        self.assertTrue(rows[1]["recorded"])

    def test_cleanup_cancel_does_not_hide_explicit_failure(self):
        zone = datetime.timezone(datetime.timedelta(hours=8))
        stamp = int(datetime.datetime(2026, 12, 29, 12, tzinfo=zone).timestamp())
        self.add("run-slot1-fill-a", "upload_failed", stamp, worker="slot1", size=100)
        self.add("run-slot1-fill-a", "cancelled", stamp + 1, worker="slot1", size=100)
        result = catalog_upload_stats.report(self.path, now=stamp, count=1)["days"][0]
        self.assertEqual(result["upload_failed"], 1)
        self.assertEqual(result["cancelled"], 0)
        self.assertEqual(result["failed_bytes"], 100)

    def test_preupload_cancel_is_not_counted_as_an_upload_outcome(self):
        zone = datetime.timezone(datetime.timedelta(hours=8))
        stamp = int(datetime.datetime(2026, 12, 29, 12, tzinfo=zone).timestamp())
        self.add("run-slot5-fill-a", "claimed", stamp, worker="slot5", size=900)
        self.add("run-slot5-fill-a", "cancelled", stamp + 2, worker="slot5", size=900)
        result = catalog_upload_stats.report(self.path, now=stamp, count=1)
        row = result["days"][0]
        self.assertEqual(row["claim_cancelled"], 1)
        self.assertEqual(row["workers"]["slot5"]["claim_cancelled"], 1)
        self.assertEqual(row["cancelled"], 0)
        self.assertEqual(row["failed_bytes"], 0)
        self.assertEqual(result["totals"]["claim_cancelled"], 1)

    def test_cancel_after_upload_start_remains_an_upload_cancellation(self):
        zone = datetime.timezone(datetime.timedelta(hours=8))
        stamp = int(datetime.datetime(2026, 12, 29, 12, tzinfo=zone).timestamp())
        self.add("run-slot3-fill-a", "uploading_1", stamp, worker="slot3", size=500)
        self.add("run-slot3-fill-a", "cancelled", stamp + 2, worker="slot3", size=500)
        result = catalog_upload_stats.report(self.path, now=stamp, count=1)["days"][0]
        self.assertEqual(result["cancelled"], 1)
        self.assertEqual(result["workers"]["slot3"]["cancelled"], 1)
        self.assertEqual(result["claim_cancelled"], 0)


if __name__ == "__main__":
    unittest.main()
