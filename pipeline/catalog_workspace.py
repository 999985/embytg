"""One read-only workspace snapshot for the operator console.

The snapshot is additive: existing control-tower and section endpoints remain
the compatibility contract, while this module gives the home page one coherent
timestamp and freshness envelope. It never writes to the database or starts a
job.
"""
from __future__ import annotations

import hashlib
import json
import time
from typing import Any, Callable

import catalog_attention
import catalog_control_tower


def _capture(sections: dict[str, Any], key: str, fn: Callable[[], Any]) -> None:
    try:
        value = fn()
        sections[key] = value if isinstance(value, dict) else {"value": value}
    except (OSError, ValueError, KeyError, TypeError, RuntimeError) as error:
        sections[key] = {"_error": f"{type(error).__name__}: {str(error)[:160]}"}


def _stamp(value: Any, *keys: str) -> int | None:
    if not isinstance(value, dict):
        return None
    for key in keys:
        item = value.get(key)
        if isinstance(item, (int, float)) and not isinstance(item, bool) and item > 0:
            return int(item)
    return None


def _freshness(value: Any, now: int, stale_after: int = 300) -> dict[str, Any]:
    if not isinstance(value, dict):
        return dict(available=False, freshness="unknown", generated_at=None, age_seconds=None, error="数据不可用")
    error = value.get("_error")
    stamp = _stamp(value, "timestamp", "ts", "generated_at", "generated")
    age = max(0, now - stamp) if stamp is not None else None
    state = "error" if error else "fresh" if age is not None and age <= stale_after else "stale" if age is not None else "unknown"
    return dict(available=not bool(error), freshness=state, generated_at=stamp,
                age_seconds=age, stale_after=stale_after, error=str(error)[:180] if error else None)


def _snapshot_id(now: int, sections: dict[str, Any], tower: dict[str, Any]) -> str:
    stamps = {key: _stamp(value, "timestamp", "ts", "generated_at", "generated")
              for key, value in sections.items()}
    seed = json.dumps(dict(generated_at=now, stamps=stamps, tower=tower.get("generated_at")),
                      sort_keys=True, separators=(",", ":"), ensure_ascii=True)
    return "snapshot-" + hashlib.sha256(seed.encode()).hexdigest()[:20]


def collect(database: str, now: int | float | None = None) -> dict[str, Any]:
    current = int(time.time() if now is None else now)
    # One tower call is the authoritative aggregate. The section payloads are
    # retained for legacy home consumers and may be absent without blanking the
    # whole snapshot.
    try:
        tower = catalog_control_tower.collect(database, now=current)
    except (OSError, ValueError, KeyError, TypeError, RuntimeError) as error:
        tower = {"_error": f"{type(error).__name__}: {str(error)[:160]}",
                 "generated_at": current, "attention": [], "cases": []}

    sections: dict[str, Any] = {}
    raw_sections = tower.get("snapshot_data") if isinstance(tower, dict) else {}
    if isinstance(raw_sections, dict) and raw_sections:
        sections = {str(key): value if isinstance(value, dict) else {"value": value}
                    for key, value in raw_sections.items()}
    tower_sections = tower.get("sections") if isinstance(tower, dict) else {}
    if not sections and isinstance(tower_sections, dict) and tower_sections:
        for key, value in tower_sections.items():
            sections[str(key)] = value if isinstance(value, dict) else {"value": value}
    else:
        sources = tower.get("sources", []) if isinstance(tower, dict) else []
        if not sections and isinstance(sources, list):
            sections = {str(row.get("key")): dict(row) for row in sources
                        if isinstance(row, dict) and row.get("key")}

    # The control tower already carries the canonical task/attention projection.
    # Use it as the section payload where possible; callers can still identify
    # missing sections from the freshness map.
    if isinstance(tower, dict):
        for key, field in (("tasks", "task_data"), ("health", "health"), ("review", "review"),
                           ("infra", "infra"), ("queue", "queue"), ("overview", "overview")):
            if field in tower and isinstance(tower[field], dict) and key not in sections:
                sections[key] = tower[field]

    freshness = {key: _freshness(value, current) for key, value in sections.items()}
    attention = tower.get("attention", []) if isinstance(tower, dict) else []
    cases = tower.get("cases", attention) if isinstance(tower, dict) else attention
    result: dict[str, Any] = dict(
        snapshot_id=_snapshot_id(current, sections, tower if isinstance(tower, dict) else {}),
        generated_at=current, sections=sections, freshness=freshness,
        attention=attention if isinstance(attention, list) else [],
        cases=cases if isinstance(cases, list) else [],
        tower=tower,
    )
    # Preserve the fields consumed by the current home page. Values are sourced
    # from the tower when available and remain absent rather than guessed.
    for key in ("overview", "tasks", "infra", "review", "maintenance", "queue"):
        if key in sections:
            result[key] = sections[key]
    if isinstance(tower, dict):
        for key in ("overview", "tasks", "infra", "review", "maintenance", "queue"):
            if key not in result and isinstance(tower.get(key), dict):
                result[key] = tower[key]
    return result
