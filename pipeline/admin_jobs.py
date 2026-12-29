"""Durable, side-effect-free state for health and maintenance jobs.

This module records job intent and lifecycle in the admin sidecar. It never
starts a process, calls systemctl, or resumes a health probe by itself. A
worker may consume a queued/resumed_candidate record later and must perform
its own idempotency checks.
"""
from __future__ import annotations

import json
import secrets
import time
from typing import Any, Mapping

import catalog_admin


STATES = {"queued", "running", "succeeded", "failed", "retryable",
          "cancelled", "resumed_candidate"}
TERMINAL = {"succeeded", "cancelled"}


class JobConflict(LookupError):
    """The requested transition is stale or incompatible with the job."""


def _now(value: int | float | None = None) -> int:
    return int(time.time() if value is None else value)


def _json(value: Any) -> str:
    try:
        return json.dumps(value if value is not None else {}, ensure_ascii=False,
                          sort_keys=True, separators=(",", ":"))
    except (TypeError, ValueError) as error:
        raise ValueError("job metadata must be JSON serializable") from error


def _row(row: Any) -> dict[str, Any] | None:
    if row is None:
        return None
    result = dict(row)
    for key in ("metadata", "result"):
        raw = result.get(key)
        if raw in (None, ""):
            result[key] = {}
        else:
            try:
                result[key] = json.loads(raw)
            except (TypeError, ValueError):
                result[key] = {"raw": str(raw)}
    return result


def _fetch(connection: Any, job_id: str) -> dict[str, Any] | None:
    return _row(connection.execute("select * from jobs where id=?", (job_id,)).fetchone())


def _event(connection: Any, job_id: str, old: str | None, new: str, revision: int,
           detail: str = "") -> None:
    connection.execute("insert into job_events(job_id,ts,from_state,to_state,revision,detail)"
                       " values(?,?,?,?,?,?)",
                       (job_id, _now(), old, new, revision, detail[:1000]))


def enqueue(database: str, kind: str, scope: str, metadata: Mapping[str, Any] | None = None,
            *, job_id: str | None = None, now: int | float | None = None) -> dict[str, Any]:
    if not isinstance(kind, str) or not kind.strip() or len(kind) > 64:
        raise ValueError("invalid job kind")
    if not isinstance(scope, str) or not scope.strip() or len(scope) > 512:
        raise ValueError("invalid job scope")
    ident = job_id or f"job-{secrets.token_hex(12)}"
    if not isinstance(ident, str) or not ident or len(ident) > 160:
        raise ValueError("invalid job id")
    stamp = _now(now)
    encoded = _json(dict(metadata or {}))
    with catalog_admin.journal(database) as connection:
        existing = _fetch(connection, ident)
        if existing:
            if (existing["kind"], existing["scope"], _json(existing["metadata"])) != (kind, scope, encoded):
                raise JobConflict("job id already exists with different payload")
            return existing
        connection.execute("insert into jobs(id,kind,scope,metadata,state,revision,created_at,updated_at)"
                           " values(?,?,?,?,?,?,?,?)",
                           (ident, kind, scope, encoded, "queued", 0, stamp, stamp))
        _event(connection, ident, None, "queued", 0, "enqueued")
        return _fetch(connection, ident)


def transition(database: str, job_id: str, state: str, *, expected_revision: int | None = None,
               result: Any = None, error: str | None = None, next_retry_at: int | float | None = None,
               detail: str = "", now: int | float | None = None) -> dict[str, Any]:
    if state not in STATES:
        raise ValueError("invalid job state")
    stamp = _now(now)
    with catalog_admin.journal(database) as connection:
        current = _fetch(connection, job_id)
        if current is None:
            raise LookupError("unknown job")
        if expected_revision is not None and int(expected_revision) != int(current["revision"]):
            raise JobConflict("job revision changed")
        old_state = current["state"]
        if old_state == state:
            # Replaying the same transition is safe and idempotent. Do not
            # create another event or bump revision.
            return current
        allowed = {
            "queued": {"running", "failed", "cancelled", "retryable", "resumed_candidate"},
            "running": {"succeeded", "failed", "retryable", "cancelled", "resumed_candidate"},
            "retryable": {"queued", "running", "cancelled", "resumed_candidate"},
            "resumed_candidate": {"queued", "running", "succeeded", "failed", "cancelled"},
            "failed": {"retryable", "queued", "cancelled"},
            "succeeded": set(), "cancelled": set(),
        }
        if state not in allowed.get(old_state, set()):
            raise JobConflict(f"invalid transition {old_state}->{state}")
        revision = int(current["revision"]) + 1
        finished = stamp if state in TERMINAL else None
        connection.execute("update jobs set state=?,revision=?,updated_at=?,started_at=coalesce(started_at,?),"
                           "finished_at=?,next_retry_at=?,error=?,result=? where id=? and revision=?",
                           (state, revision, stamp, stamp if state == "running" else None, finished,
                            int(next_retry_at) if next_retry_at is not None else None,
                            str(error)[:1000] if error else None, _json(result) if result is not None else None,
                            job_id, int(current["revision"])))
        if connection.execute("select changes()").fetchone()[0] != 1:
            raise JobConflict("job changed while transitioning")
        _event(connection, job_id, old_state, state, revision, detail or (str(error) if error else ""))
        return _fetch(connection, job_id)


def get(database: str, job_id: str) -> dict[str, Any] | None:
    with catalog_admin.journal(database) as connection:
        return _fetch(connection, job_id)


def list_jobs(database: str, *, kind: str | None = None, states: list[str] | None = None,
              limit: int = 100) -> list[dict[str, Any]]:
    limit = max(1, min(1000, int(limit)))
    clauses: list[str] = []
    args: list[Any] = []
    if kind:
        clauses.append("kind=?"); args.append(kind)
    if states:
        valid = [state for state in states if state in STATES]
        if not valid:
            return []
        clauses.append("state in (%s)" % ",".join("?" for _ in valid)); args.extend(valid)
    where = " where " + " and ".join(clauses) if clauses else ""
    with catalog_admin.journal(database) as connection:
        rows = connection.execute("select * from jobs" + where +
                                  " order by updated_at desc,id desc limit ?", (*args, limit)).fetchall()
        return [_row(row) for row in rows]


def events(database: str, job_id: str) -> list[dict[str, Any]]:
    with catalog_admin.journal(database) as connection:
        return [dict(row) for row in connection.execute("select * from job_events where job_id=? order by id", (job_id,))]


def resume_pending(database: str, *, now: int | float | None = None) -> list[dict[str, Any]]:
    """Mark in-flight jobs as candidates after a web process restart.

    This function never claims that work resumed and never starts a worker.
    It records an explicit handoff state for a supervisor to inspect.
    """
    stamp = _now(now)
    changed: list[dict[str, Any]] = []
    for job in list_jobs(database, states=["queued", "running"]):
        try:
            changed.append(transition(database, job["id"], "resumed_candidate",
                                      expected_revision=job["revision"], now=stamp,
                                      error="web service restarted; worker must reconcile before retry",
                                      detail="restart recovery marker"))
        except JobConflict:
            # Another supervisor may have reconciled it between list and write.
            continue
    return changed
