"""Canonical read projections for works, episodes, and immutable resources.

This module is deliberately read-only.  It gives list/detail/control-tower
consumers the same field names and confidence semantics while preserving the
existing API payloads.  Authority is explicit: ``work_episode`` wins over
``todb_episode``; filename parsing is a low-confidence fallback only.
"""
from __future__ import annotations

import hashlib
import re
from collections.abc import Mapping, Sequence
from typing import Any

SOURCE_AUTHORITY = {
    "work_episode": 30,
    "catalog_ep": 20,
    "todb_episode": 20,
    "regex": 10,
    "unknown": 0,
}
CONFIDENCE_RANK = {"high": 3, "medium": 2, "low": 1, "conflict": 0}
_EPISODE_RE = re.compile(r"[Ss](\d+)[Ee](\d+)")


def _value(row: Mapping[str, Any] | Any, *names: str, default: Any = None) -> Any:
    if isinstance(row, Mapping):
        for name in names:
            if name in row and row[name] is not None:
                return row[name]
        return default
    for name in names:
        try:
            value = row[name]
        except (KeyError, IndexError, TypeError):
            continue
        if value is not None:
            return value
    return default


def _integer(value: Any) -> int | None:
    try:
        if value is None or value == "":
            return None
        return int(value)
    except (TypeError, ValueError, OverflowError):
        return None


def _text(value: Any) -> str:
    return str(value).strip() if value is not None else ""


def _confidence(value: str | None, fallback: str = "medium") -> str:
    value = str(value or fallback).lower()
    return value if value in CONFIDENCE_RANK else fallback


def _normal_number(value: Any) -> str:
    try:
        number = float(value)
        return str(int(number)) if number.is_integer() else str(number)
    except (TypeError, ValueError, OverflowError):
        return str(value or 0)


def resource_token(rel: Any, size: Any, landed_at: Any) -> str:
    """Return the immutable resource token shared with catalog_v2."""
    payload = f"{_text(rel)}\0{_normal_number(size)}\0{_normal_number(landed_at)}"
    return hashlib.sha256(payload.encode()).hexdigest()


def work_projection(row: Mapping[str, Any] | Any) -> dict[str, Any]:
    work_id = _integer(_value(row, "work_id", "id"))
    tmdb_id = _integer(_value(row, "tmdb_id", "tmdb", "tmdb_id"))
    kind = _text(_value(row, "kind")) or None
    title = _text(_value(row, "title", "name"))
    date = _text(_value(row, "date", "air_date"))
    diagnostics: list[str] = []
    if work_id is None:
        diagnostics.append("missing_work_id")
    if tmdb_id is None:
        diagnostics.append("missing_tmdb_id")
    if kind not in {"tv", "movie"}:
        diagnostics.append("unknown_kind")
    confidence = "high" if work_id is not None and kind in {"tv", "movie"} else "medium" if tmdb_id is not None else "low"
    return {
        "work_id": work_id, "tmdb_id": tmdb_id, "kind": kind,
        "title": title, "date": date, "source": "work_catalog",
        "confidence": confidence, "diagnostics": diagnostics,
    }


def episode_projection(row: Mapping[str, Any] | Any, source: str = "unknown",
                       confidence: str | None = None) -> dict[str, Any]:
    source = _text(source).lower() or "unknown"
    if source not in SOURCE_AUTHORITY:
        source = "unknown"
    season = _integer(_value(row, "season_number", "season"))
    episode = _integer(_value(row, "episode_number", "ep", "episode"))
    name = _text(_value(row, "title", "name"))
    air_date = _text(_value(row, "date_air", "air_date", "date"))
    rel = _text(_value(row, "rel", "path", "name"))
    diagnostics: list[str] = []
    is_special = season == 0
    if is_special:
        diagnostics.append("special_season")
    if season is None or episode is None or season < 0 or episode <= 0:
        diagnostics.append("missing_or_invalid_episode_coordinates")
    if source == "regex":
        diagnostics.append("regex_fallback")
        confidence = "low"
    elif confidence is None:
        confidence = "high" if source in {"work_episode", "catalog_ep"} else "medium" if source == "todb_episode" else "low"
    if source == "regex" and (season is None or episode is None) and rel:
        match = _EPISODE_RE.search(rel)
        if match:
            season, episode = int(match.group(1)), int(match.group(2))
        else:
            diagnostics.append("nonstandard_episode_name")
    if season == 0:
        is_special = True
        if "special_season" not in diagnostics:
            diagnostics.append("special_season")
        if source == "regex":
            diagnostics.append("special_episode_regex")
    return {
        "season": season, "episode": episode, "name": name,
        "air_date": air_date, "source": source,
        "authority_rank": SOURCE_AUTHORITY[source],
        "confidence": _confidence(confidence, "low" if source == "regex" else "medium"),
        "is_special": is_special, "diagnostics": list(dict.fromkeys(diagnostics)),
    }


def resource_version_projection(row: Mapping[str, Any] | Any,
                                evidence: Mapping[str, Any] | Sequence[Any] | None = None) -> dict[str, Any]:
    rel = _text(_value(row, "rel", "path"))
    size = _value(row, "size", default=0)
    landed_at = _value(row, "landed_at", "landed", default=0)
    diagnostics: list[str] = []
    if not rel:
        diagnostics.append("missing_resource_path")
    if _integer(size) is None:
        diagnostics.append("invalid_resource_size")
    if _integer(landed_at) is None:
        diagnostics.append("invalid_landed_at")
    token = resource_token(rel, size, landed_at)
    confidence = "high" if rel and not diagnostics else "low"
    return {
        "resource_token": token, "rel": rel, "size": size,
        "landed_at": landed_at, "immutable": {
            "rel": rel, "size": size, "landed_at": landed_at,
            "resource_token": token,
        },
        "evidence": evidence if evidence is not None else {},
        "confidence": confidence, "diagnostics": diagnostics,
    }


def _episode_signature(value: Any) -> tuple[Any, ...]:
    if isinstance(value, Mapping):
        return (_integer(_value(value, "season", "season_number")),
                _integer(_value(value, "episode", "episode_number", "ep")),
                _text(_value(value, "name", "title")),
                _text(_value(value, "air_date", "date_air", "date")))
    return (value,)


def conflict_projection(values: Sequence[Any] | None) -> dict[str, Any]:
    """Choose the highest-authority value and expose conflicts explicitly."""
    rows = list(values or [])
    if not rows:
        return {"value": None, "source": None, "sources": [],
                "conflict": False, "confidence": "low",
                "diagnostics": ["no_values"]}
    ranked = []
    for index, value in enumerate(rows):
        source = _text(value.get("source")) if isinstance(value, Mapping) else "unknown"
        rank = SOURCE_AUTHORITY.get(source, 0)
        confidence = _confidence(value.get("confidence")) if isinstance(value, Mapping) else "low"
        ranked.append((rank, CONFIDENCE_RANK[confidence], -index, value, source, confidence))
    winner = max(ranked, key=lambda row: row[:3])
    signatures = {_episode_signature(value) for value in rows}
    conflict = len(signatures) > 1
    diagnostics = ["conflicting_sources"] if conflict else []
    if conflict:
        final_confidence = "conflict"
    else:
        final_confidence = winner[5]
    return {
        "value": winner[3], "source": winner[4],
        "sources": [row[4] for row in ranked], "conflict": conflict,
        "confidence": final_confidence, "diagnostics": diagnostics,
        "values": rows,
    }

