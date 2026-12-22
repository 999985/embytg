#!/usr/bin/env python3
"""Hold new upload claims while a fresh Emby playback session is active.

This gate never stops an existing upload. It only returns rc=75 before claim
selection, allowing the runner's existing UPLOAD_HOLD path to retry later.
Errors fail open so an Emby API outage cannot stop continuous ingestion.
"""
import argparse
import datetime as dt
import json
import os
import time
import urllib.request

DEFAULT_URL = "http://127.0.0.1:8096"
DEFAULT_WAIT = 45
DEFAULT_FRESH = 180


def _cfg(name, fallback):
    value = os.environ.get(name, "").strip()
    return value or fallback


def _parse_time(value):
    if not value:
        return 0.0
    try:
        text = value.replace("Z", "+00:00")
        parsed = dt.datetime.fromisoformat(text)
        if parsed.tzinfo is None:
            parsed = parsed.replace(tzinfo=dt.timezone.utc)
        return parsed.timestamp()
    except (TypeError, ValueError, OverflowError):
        return 0.0


def active_playback(base, token, fresh_seconds):
    request = urllib.request.Request(
        base.rstrip("/") + "/Sessions",
        headers={"X-Emby-Token": token},
    )
    with urllib.request.urlopen(request, timeout=5) as response:
        sessions = json.load(response)
    now = time.time()
    active = []
    for session in sessions if isinstance(sessions, list) else []:
        item = session.get("NowPlayingItem")
        state = session.get("PlayState") or {}
        if not item or state.get("IsPaused") is True:
            continue
        last = _parse_time(session.get("LastActivityDate"))
        if not last or now - last > fresh_seconds:
            continue
        active.append({
            "client": session.get("Client") or "unknown",
            "device": session.get("DeviceName") or "unknown",
            "item": item.get("Name") or item.get("Id") or "unknown",
            "method": state.get("PlayMethod") or "unknown",
            "last_activity_age": round(max(0.0, now - last), 1),
        })
    return active


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--json", action="store_true")
    parser.add_argument("--wait", type=int, default=int(_cfg("EMBYTG_PLAYBACK_HOLD_SEC", str(DEFAULT_WAIT))))
    parser.add_argument("--fresh", type=int, default=int(_cfg("EMBYTG_PLAYBACK_FRESH_SEC", str(DEFAULT_FRESH))))
    args = parser.parse_args()
    try:
        base = _cfg("EMBYTG_EMBY_URL", DEFAULT_URL)
        token = _cfg("EMBYTG_EMBY_TOKEN", "")
        if not token:
            try:
                import sys
                sys.path.insert(0, "/opt/embytg/pipeline")
                import emby_scan as scan
                base, token = scan.E, scan.T
            except Exception:
                token = ""
        if not token:
            result = {"allow": True, "reason": "missing_token", "wait_sec": 0, "sessions": []}
            print(json.dumps(result, ensure_ascii=False))
            return 0
        sessions = active_playback(base, token, max(30, args.fresh))
    except Exception as error:
        result = {"allow": True, "reason": "emby_check_failed", "wait_sec": 0,
                  "error": type(error).__name__, "sessions": []}
        print(json.dumps(result, ensure_ascii=False))
        return 0
    if sessions:
        result = {"allow": False, "reason": "playback_active", "wait_sec": max(30, min(120, args.wait)),
                  "sessions": sessions}
        print(json.dumps(result, ensure_ascii=False))
        return 75
    print(json.dumps({"allow": True, "reason": "no_active_playback", "wait_sec": 0, "sessions": []}, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
