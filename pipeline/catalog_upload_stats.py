"""Daily upload distribution from the durable landing-event ledger.

The resource overview answers "what landed in the catalog on this day".
This module answers the separate question "which upload worker finished or
failed which run on this day". A run is counted by its terminal event in
Asia/Shanghai time, so a long transfer that crosses midnight is not counted
twice.
"""
from __future__ import annotations

import datetime
import contextlib
import json
import sqlite3
from pathlib import Path
from typing import Any, Iterable


WORKERS = ("slot1", "slot2", "slot3", "slot4", "slot5", "slot6", "slot7", "pc-bot")
_ZONE = datetime.timezone(datetime.timedelta(hours=8))
SUCCESS_STAGE = "manifest_verified"
FAILURE_STAGES = {
    "upload_failed": "upload_failed",
    "source_download_failed": "source_failed",
    "download_stage_failed": "source_failed",
    "finish_failed": "finish_failed",
}
UPLOAD_START_STAGES = (
    "uploading_1", "uploading_2", "upload_attempt_1_failed",
    "upload_attempt_2_failed", "uploaded", "manifest_verified",
    "upload_failed", "finish_failed",
)
OUTCOME_PRIORITY = {
    SUCCESS_STAGE: 5,
    "finish_failed": 4,
    "upload_failed": 3,
    "source_failed": 2,
    "cancelled": 1,
}
IGNORED_STAGES = {
    "claimed", "discovered", "registered", "indexed", "verified", "closed",
    "cancelled", "coexist_keep_old", "resumed", "download_throttled",
    "source_too_slow", "index_pending", "local_check", "media_ready",
    "uploading_1", "uploading_2", "upload_attempt_1_failed",
    "upload_attempt_2_failed", "quality_rejected", "downloading",
    "uploaded",
}


def _payload(raw: Any) -> dict[str, Any]:
    if isinstance(raw, dict):
        return raw
    try:
        value = json.loads(raw or "{}")
    except (TypeError, ValueError, json.JSONDecodeError):
        return {}
    return value if isinstance(value, dict) else {}


def _size(payload: dict[str, Any]) -> int:
    try:
        value = payload.get("size") or payload.get("uploaded_bytes") or 0
        return max(0, int(value))
    except (TypeError, ValueError):
        return 0


def _worker(run_id: str, payload: dict[str, Any]) -> str:
    worker = str(payload.get("worker") or "")
    if worker in WORKERS:
        return worker
    for part in run_id.split("-"):
        if part in WORKERS:
            return part
    return ""


def _empty_day(day: str) -> dict[str, Any]:
    return {
        "day": day,
        "success": 0,
        "success_bytes": 0,
        "upload_failed": 0,
        "source_failed": 0,
        "finish_failed": 0,
        "cancelled": 0,
        "claim_cancelled": 0,
        "open": 0,
        "failed_bytes": 0,
        "workers": {worker: {
            "success": 0, "success_bytes": 0, "upload_failed": 0,
            "source_failed": 0, "finish_failed": 0, "cancelled": 0,
            "claim_cancelled": 0, "open": 0, "failed_bytes": 0,
        } for worker in WORKERS},
    }


def _dedupe(rows: Iterable[tuple[Any, ...]]) -> dict[str, dict[str, Any]]:
    """Collapse duplicate terminal events for the same run on the same day."""
    result: dict[str, dict[str, Any]] = {}
    for run_id, stage, ts, raw in rows:
        key = str(run_id or "")
        if not key:
            continue
        payload = _payload(raw)
        worker = _worker(key, payload)
        if worker not in WORKERS:
            continue
        stamp = int(ts or 0)
        outcome = (
            "source_failed" if stage == "download_stage_failed" else
            FAILURE_STAGES.get(str(stage), str(stage))
        )
        entry = result.get(key)
        if entry is None:
            entry = result[key] = {
                "run_id": key,
                "worker": worker,
                "stage": "",
                "ts": stamp,
                "size": _size(payload),
            }
        old_priority = OUTCOME_PRIORITY.get(entry["stage"], 0)
        new_priority = OUTCOME_PRIORITY.get(outcome, 0)
        # upload_failed and its cleanup cancelled event can share one second.
        # Preserve the explicit failure reason over the cleanup marker while
        # still letting a later successful retry win.
        if (not entry["stage"] or new_priority > old_priority or
                (new_priority == old_priority and stamp >= entry["ts"])):
            entry.update(stage=outcome, ts=stamp, worker=worker)
            entry["size"] = _size(payload)
    return result


def _successful_runs(rows: Iterable[tuple[Any, ...]]) -> dict[str, dict[str, Any]]:
    """Use manifest verification as the success event for each run."""
    result: dict[str, dict[str, Any]] = {}
    for run_id, stage, ts, raw in rows:
        if stage != SUCCESS_STAGE:
            continue
        key = str(run_id or "")
        payload = _payload(raw)
        worker = _worker(key, payload)
        if not key or worker not in WORKERS:
            continue
        size = _size(payload)
        if size <= 0:
            continue
        previous = result.get(key)
        if previous is None or int(ts or 0) >= previous["ts"]:
            result[key] = {
                "run_id": key, "worker": worker, "stage": SUCCESS_STAGE,
                "ts": int(ts or 0), "size": size,
            }
    return result


def _day(stamp: int) -> str:
    return datetime.datetime.fromtimestamp(stamp, _ZONE).date().isoformat()


def days(
    ledger: Path,
    now: int | datetime.datetime | float | None = None,
    count: int = 30,
) -> list[dict[str, Any]]:
    if isinstance(now, datetime.datetime):
        current = int(now.astimezone(_ZONE).timestamp())
    elif isinstance(now, (int, float)):
        current = int(now)
    else:
        current = int(datetime.datetime.now(tz=_ZONE).timestamp())
    count = max(1, min(366, int(count)))
    today = datetime.datetime.fromtimestamp(current, _ZONE).date()
    first = today - datetime.timedelta(days=count - 1)
    result = [_empty_day((first + datetime.timedelta(days=index)).isoformat())
              for index in range(count)]
    if not Path(ledger).exists():
        return result
    start = int(datetime.datetime.combine(first, datetime.time(), _ZONE).timestamp())
    end = int(datetime.datetime.combine(today + datetime.timedelta(days=1),
                                        datetime.time(), _ZONE).timestamp())
    try:
        with contextlib.closing(sqlite3.connect(
            f"file:{ledger}?mode=ro", uri=True, timeout=0.5
        )) as connection:
            rows = connection.execute(
                """select run_id, stage, ts, payload
                   from events
                   where ts>=? and ts<? and stage in
                   ('manifest_verified','upload_failed','source_download_failed',
                    'download_stage_failed','finish_failed','cancelled')
                   order by ts, rowid""",
                (start, end),
            ).fetchall()
            upload_started_runs = {
                str(row[0])
                for row in connection.execute(
                    f"""
                    with cancelled as (
                        select run_id from events
                        where ts>=? and ts<? and stage='cancelled'
                    )
                    select distinct event.run_id
                    from events event
                    join cancelled on cancelled.run_id=event.run_id
                    where event.stage in
                    ({','.join('?' for _ in UPLOAD_START_STAGES)})
                    """,
                    (start, end, *UPLOAD_START_STAGES),
                )
            }
            ledger_since = connection.execute(
                """select min(ts) from events
                   where stage in
                   ('manifest_verified','upload_failed','source_download_failed',
                    'download_stage_failed','finish_failed','cancelled')"""
            ).fetchone()[0]
    except sqlite3.Error:
        return result
    indexed = {row["day"]: row for row in result}
    successful = _successful_runs(rows)
    terminal = _dedupe(rows)
    succeeded_ids = set(successful)
    for entry in successful.values():
        row = indexed.get(_day(entry["ts"]))
        if row is None:
            continue
        worker = row["workers"][entry["worker"]]
        row["success"] += 1
        worker["success"] += 1
        row["success_bytes"] += entry["size"]
        worker["success_bytes"] += entry["size"]
    for entry in terminal.values():
        if entry["run_id"] in succeeded_ids:
            continue
        row = indexed.get(_day(entry["ts"]))
        if row is None:
            continue
        worker = row["workers"][entry["worker"]]
        outcome = entry["stage"]
        if outcome == "cancelled":
            counter = (
                "cancelled"
                if entry["run_id"] in upload_started_runs
                else "claim_cancelled"
            )
            size_field = None
        elif outcome == SUCCESS_STAGE:
            continue
        else:
            counter = outcome if outcome in FAILURE_STAGES.values() else "upload_failed"
            size_field = "failed_bytes"
        row[counter] += 1
        worker[counter] += 1
        if size_field and entry["size"] > 0:
            row[size_field] += entry["size"]
            worker[size_field] += entry["size"]
    for row in result:
        row["recorded"] = bool(ledger_since and
                               _day(int(ledger_since)) <= row["day"])
    return result


def totals(rows: Iterable[dict[str, Any]], workers: Iterable[str] = WORKERS) -> dict[str, Any]:
    workers = tuple(workers)
    result = dict(success=0, success_bytes=0, upload_failed=0, source_failed=0,
                  finish_failed=0, cancelled=0, claim_cancelled=0,
                  open=0, failed_bytes=0)
    per_worker = {worker: _empty_day("")["workers"][worker] for worker in workers}
    for row in rows:
        for key in result:
            result[key] += int(row.get(key) or 0)
        for worker in workers:
            values = (row.get("workers") or {}).get(worker) or {}
            for key in per_worker[worker]:
                per_worker[worker][key] += int(values.get(key) or 0)
    return dict(result, workers=per_worker)


def report(
    ledger: Path,
    now: int | datetime.datetime | float | None = None,
    count: int = 30,
) -> dict[str, Any]:
    rows = days(ledger, now, count)
    return {
        "schema": "embytg.upload-stats",
        "version": 2,
        "timezone": "Asia/Shanghai",
        "workers": list(WORKERS),
        "days": rows,
        "totals": totals(rows),
        "generated_at": int(now.timestamp() if isinstance(now, datetime.datetime) else
                            now if isinstance(now, (int, float)) else datetime.datetime.now().timestamp()),
    }
