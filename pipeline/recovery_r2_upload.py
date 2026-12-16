"""Upload the portable recovery package to Cloudflare R2.

This runs after the legacy uploader.  The legacy cleanup deliberately knows
nothing about these objects, so this command owns its fixed two-generation
rotation and a separate manifest object.
"""
import argparse
import hashlib
import json
import os
import time
import urllib.error
import urllib.request
from pathlib import Path


ROOT = Path(os.environ.get("EMBYTG_ROOT", "/opt/embytg"))
BACKUP = ROOT / "backup"
FALLBACK_CRED = ROOT / ".r2_backup.json"
CONFIG_CRED = Path(os.environ.get("EMBYTG_R2_CREDENTIALS", str(ROOT / "config" / "r2_credentials.json")))
LATEST = BACKUP / "recovery_LATEST.json"
PREVIOUS = BACKUP / ".r2_prev_recovery.tar.gz"
LATEST_KEY = "recovery-latest.tar.gz"
PREVIOUS_KEY = "recovery-prev.tar.gz"
MANIFEST_KEY = "recovery-manifest.json"
HARD_LIMIT_GB = float(os.environ.get("R2_HARD_LIMIT_GB", "5.0"))


def checksum(path):
    digest = hashlib.sha256()
    with Path(path).open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def credentials():
    path = CONFIG_CRED if CONFIG_CRED.is_file() else FALLBACK_CRED
    return json.loads(path.read_text(encoding="utf-8"))


def api(method, path, data=None, content_type="application/octet-stream"):
    config = credentials()
    base = "https://api.cloudflare.com/client/v4/accounts/%s/r2/buckets/%s/objects" % (
        config["account_id"], config["bucket"])
    headers = {"Authorization": "Bearer " + config["api_key"]}
    if data is not None:
        headers["Content-Type"] = content_type
    request = urllib.request.Request(base + path, data=data, headers=headers, method=method)
    try:
        with urllib.request.urlopen(request, timeout=180) as response:
            raw = response.read()
            return response.status, json.loads(raw) if raw else {}
    except urllib.error.HTTPError as error:
        return error.code, {"error": error.read().decode("utf-8", "replace")[:500]}


def objects():
    status, result = api("GET", "?limit=1000")
    if status != 200 or not result.get("success"):
        raise RuntimeError("R2 list failed: %s %s" % (status, result))
    return result.get("result") or []


def put(key, payload, content_type="application/gzip"):
    status, result = api("PUT", "/" + key, payload, content_type)
    if status not in (200, 201) or result.get("success") is False:
        raise RuntimeError("R2 put failed: %s %s" % (status, result))


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--dry", action="store_true")
    parser.add_argument("--once", action="store_true")
    args = parser.parse_args()
    if not args.once and not args.dry:
        parser.error("use --once or --dry")
    latest = json.loads(LATEST.read_text(encoding="utf-8"))
    archive = Path(latest["archive"])
    if not archive.is_file() or checksum(archive) != latest.get("sha256"):
        raise RuntimeError("recovery archive is absent or checksum-mismatched")
    current = archive.read_bytes()
    previous = PREVIOUS.read_bytes() if PREVIOUS.is_file() else current
    existing = objects()
    sizes = {item.get("key"): int(item.get("size") or 0) for item in existing}
    replacement = {
        LATEST_KEY: len(current),
        PREVIOUS_KEY: len(previous),
        MANIFEST_KEY: 4096,
    }
    total = sum(sizes.values())
    for key, size in replacement.items():
        total += size - sizes.get(key, 0)
    plan = {"current": len(current), "previous": len(previous), "planned_total_gb": total / 2**30,
            "hard_limit_gb": HARD_LIMIT_GB, "archive_sha256": latest["sha256"]}
    if total / 2**30 > HARD_LIMIT_GB:
        raise RuntimeError("R2 hard limit would be exceeded: %s" % json.dumps(plan))
    if args.dry:
        print(json.dumps(plan, ensure_ascii=False, indent=2))
        return 0
    put(PREVIOUS_KEY, previous)
    put(LATEST_KEY, current)
    manifest = {"updated": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
                "objects": {LATEST_KEY: len(current), PREVIOUS_KEY: len(previous)},
                "archive": latest, "restore": "restore/restore_to_new_host_v2.sh"}
    put(MANIFEST_KEY, json.dumps(manifest, ensure_ascii=False, indent=2).encode(), "application/json")
    PREVIOUS.write_bytes(current)
    verified = {item.get("key"): int(item.get("size") or 0) for item in objects()}
    for key, size in ((LATEST_KEY, len(current)), (PREVIOUS_KEY, len(previous)),
                      (MANIFEST_KEY, len(json.dumps(manifest, ensure_ascii=False, indent=2).encode()))):
        if verified.get(key) != size:
            raise RuntimeError("R2 verification mismatch: %s" % key)
    print(json.dumps({"status": "uploaded", **plan}, ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
