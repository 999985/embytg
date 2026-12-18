#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""Queue every catalog item missing a TODB link for external TODB sync.

Uses the existing protected /opt/embytg/config.json key. Never logs the key.
The worker is idempotent: the local queue prevents repeats and TODB's 429
"recently synced" response is treated as already submitted.
"""
import json, os, sqlite3, time, urllib.error, urllib.request

DB = "/opt/embytg/pipeline/tg.db"
CFG = "/opt/embytg/config.json"
STATE = "/opt/embytg/pipeline/todb_external_sync_queue.json"
ENDPOINT = "https://theotherdb.org/api/video/sync/tmdb"


def load_json(path, default):
    try:
        with open(path, encoding="utf-8") as f:
            return json.load(f)
    except Exception:
        return default


def save_json(path, value):
    tmp = path + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(value, f, ensure_ascii=False, indent=2)
    os.replace(tmp, path)


def submit(kind, tmdb, key):
    body = json.dumps({"type": "tv" if kind == "tv" else "movie", "value": str(tmdb)}).encode()
    req = urllib.request.Request(ENDPOINT, data=body, method="POST", headers={
        "Authorization": "Bearer " + key,
        "Content-Type": "application/json",
        "Accept": "application/json",
        "User-Agent": "EmbyTG-TODB-Sync/1.0",
    })
    try:
        with urllib.request.urlopen(req, timeout=30) as r:
            return r.status, "submitted"
    except urllib.error.HTTPError as e:
        if e.code == 429:
            return e.code, "already_submitted"
        return e.code, "error"
    except Exception as e:
        return 0, "error"


def main():
    cfg = load_json(CFG, {})
    key = str(cfg.get("todb_api_key") or "").strip()
    if not key:
        raise SystemExit("todb_api_key is not configured")
    state = load_json(STATE, {"items": {}, "last_run": 0})
    items = state.setdefault("items", {})
    con = sqlite3.connect(DB, timeout=30)
    rows = con.execute("""select tmdb_id,kind,title from catalog
                         where tmdb_id>0 and (todb_id is null or todb_id=0)
                         order by tmdb_id""").fetchall()
    con.close()
    now = int(time.time())
    submitted = already = errors = 0
    for tmdb, kind, title in rows:
        k = f"{kind}:{int(tmdb)}"
        old = items.get(k, {})
        if old.get("status") in ("submitted", "already_submitted"):
            continue
        status_code, status = submit(kind, tmdb, key)
        items[k] = {"tmdb": int(tmdb), "kind": kind, "title": title,
                    "status": status, "http": status_code, "updated_at": now}
        if status == "submitted": submitted += 1
        elif status == "already_submitted": already += 1
        else: errors += 1
        time.sleep(0.35)
    state["last_run"] = now
    state["last_counts"] = {"catalog_unlinked": len(rows), "submitted": submitted,
                             "already_submitted": already, "errors": errors}
    save_json(STATE, state)
    print(json.dumps(state["last_counts"], ensure_ascii=False))


if __name__ == "__main__":
    main()
