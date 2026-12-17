#!/usr/bin/env python3
"""Append a read-only EmbyTG stability sample for long observation windows."""
from __future__ import annotations

import fcntl
import datetime as dt
import json
import os
import sqlite3
import subprocess
import time
from pathlib import Path


PIPELINE = Path(os.environ.get("EMBYTG_PIPELINE", "/opt/embytg/pipeline"))
HERMES_DB = Path(os.environ.get("HERMES_EXECUTIONS_DB", "/root/.hermes/cron/executions.db"))
HERMES_JOBS = Path(os.environ.get("HERMES_JOBS_JSON", "/root/.hermes/cron/jobs.json"))
OUTPUT = Path(os.environ.get("STABILITY_OBSERVE_LOG", str(PIPELINE / "logs/stability_observe.jsonl")))
START_FILE = Path(os.environ.get("STABILITY_OBSERVE_START", str(PIPELINE / "state/stability_observe_started_at")))
UNITS = (
    "embytg-autoops.service", "embytg-finalize.service", "embytg-runner.service",
    "embytg-runner@2.service", "embytg-web.service", "embytg-rsscan.timer",
    "embytg-lanewatch.timer",
)


def command(args: list[str], timeout: int = 20) -> tuple[int, str]:
    try:
        result = subprocess.run(args, capture_output=True, text=True, timeout=timeout, check=False)
        return result.returncode, (result.stdout or "").strip()
    except Exception as error:  # noqa: BLE001
        return 127, str(error)


def service_state(unit: str) -> dict[str, str | int]:
    rc, raw = command(["systemctl", "show", unit, "-p", "ActiveState", "-p", "SubState", "-p", "NRestarts"])
    values: dict[str, str | int] = {}
    for line in raw.splitlines():
        if "=" not in line:
            continue
        key, value = line.split("=", 1)
        values[key] = int(value) if key == "NRestarts" and value.isdigit() else value
    return {"rc": rc, **values}


def sqlite_one(path: Path, sql: str, params: tuple = ()):
    if not path.is_file():
        return None
    uri = path.resolve().as_uri() + "?mode=ro"
    with sqlite3.connect(uri, uri=True, timeout=5) as connection:
        return connection.execute(sql, params).fetchone()


def claim_counts() -> dict[str, int]:
    counts = {"files": 0, "stale_30m": 0}
    now = time.time()
    for root in (Path("/opt/embytg-runner"), Path("/opt/embytg-runner-3"),
                 Path("/opt/embytg-runner-4"), Path("/opt/embytg-runner-5")):
        directory = root / "claims"
        if not directory.is_dir():
            continue
        for path in directory.glob("*.json"):
            counts["files"] += 1
            try:
                if now - path.stat().st_mtime > 1800:
                    counts["stale_30m"] += 1
            except OSError:
                counts["stale_30m"] += 1
    return counts


def hermes_state() -> dict:
    result: dict = {"jobs_active": None, "jobs_paused": None, "runs_24h": {}, "failures_24h": None}
    try:
        jobs = json.loads(HERMES_JOBS.read_text(encoding="utf-8"))
        rows = jobs if isinstance(jobs, list) else jobs.get("jobs", [])
        result["jobs_active"] = sum(bool(row.get("enabled")) for row in rows)
        result["jobs_paused"] = sum(not bool(row.get("enabled")) for row in rows)
    except Exception as error:  # noqa: BLE001
        result["jobs_error"] = type(error).__name__
    try:
        START_FILE.parent.mkdir(parents=True, exist_ok=True)
        if not START_FILE.exists():
            first_sample = None
            if OUTPUT.is_file():
                try:
                    for line in OUTPUT.open(encoding="utf-8"):
                        if line.strip():
                            first_sample = int(json.loads(line).get("ts") or 0)
                            break
                except Exception:  # noqa: BLE001
                    first_sample = None
            START_FILE.write_text(str(first_sample or int(time.time())), encoding="ascii")
        observer_start = int(START_FILE.read_text(encoding="ascii").strip())
        result["observer_started_at"] = observer_start
    except Exception as error:  # noqa: BLE001
        result["observer_start_error"] = type(error).__name__
        observer_start = int(time.time())
    if HERMES_DB.is_file():
        try:
            uri = HERMES_DB.resolve().as_uri() + "?mode=ro"
            with sqlite3.connect(uri, uri=True, timeout=5) as connection:
                rows = connection.execute(
                    "select status,coalesce(delivery_outcome,'none'),count(*) "
                    "from executions where started_at>=datetime('now','-1 day') group by 1,2"
                ).fetchall()
                result["runs_24h"] = {"|".join((str(a), str(b))): count for a, b, count in rows}
                result["failures_24h"] = connection.execute(
                    "select count(*) from executions where status='failed' "
                    "and julianday(started_at)>=julianday('now')-1"
                ).fetchone()[0]
                result["failures_since_observer"] = connection.execute(
                    "select count(*) from executions where status='failed' "
                    "and julianday(started_at)>=julianday(?)",
                    (dt.datetime.fromtimestamp(observer_start).astimezone().isoformat(timespec="seconds"),)
                ).fetchone()[0]
        except Exception as error:  # noqa: BLE001
            result["db_error"] = type(error).__name__
    return result


def sample() -> dict:
    _, failed = command(["systemctl", "--failed", "--no-legend", "--plain"])
    _, disk = command(["df", "-Pk", "/"])
    _, mount = command(["mountpoint", "-q", "/opt/embytg/mnt/embytg"])
    readback = sqlite_one(
        PIPELINE / "tg.db",
        "select count(*),sum(case when rv.ok_at>coalesce(rv.fail_at,0) and rv.ok_at>0 then 1 else 0 end), "
        "sum(case when rv.fail_at>coalesce(rv.ok_at,0) and rv.fail_at>0 then 1 else 0 end) "
        "from resource_state rs left join read_verify rv on rv.path=rs.rel "
        "where rs.kind in ('episode','movie') and rs.rel is not null",
    )
    hermes = hermes_state()
    return {
        "ts": int(time.time()),
        "units": {unit: service_state(unit) for unit in UNITS},
        "failed_units": [line.split()[0].lstrip("●") for line in failed.splitlines() if line.split()],
        "disk_root": disk.splitlines()[-1] if disk else "unknown",
        "mount_ok": mount == "",
        "claims": claim_counts(),
        "readback": {"rows": readback[0], "ok": readback[1], "failed": readback[2]} if readback else None,
        "hermes": hermes,
    }


def append(path: Path = OUTPUT) -> dict:
    row = sample()
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("a", encoding="utf-8") as stream:
        fcntl.flock(stream.fileno(), fcntl.LOCK_EX)
        stream.write(json.dumps(row, ensure_ascii=False, sort_keys=True, separators=(",", ":")) + "\n")
        stream.flush()
        os.fsync(stream.fileno())
        fcntl.flock(stream.fileno(), fcntl.LOCK_UN)
    return row


if __name__ == "__main__":
    print(json.dumps(append(), ensure_ascii=False, sort_keys=True))
