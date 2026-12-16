"""Upload the portable recovery package to Cloudflare R2.

This runs after the legacy uploader.  The legacy cleanup deliberately knows
nothing about these objects, so this command owns its fixed two-generation
rotation and a separate manifest object.
"""
import argparse
import hashlib
import json
import os
import sys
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
PREVIOUS_META = BACKUP / ".r2_prev_recovery.json"
LATEST_KEY = "recovery-latest.tar.gz"
PREVIOUS_KEY = "recovery-prev.tar.gz"
MANIFEST_KEY = "recovery-manifest.json"
HARD_LIMIT_GB = float(os.environ.get("R2_HARD_LIMIT_GB", "5.0"))
CHUNK_SIZE = int(os.environ.get("R2_RECOVERY_CHUNK_MB", "64")) * 1024 * 1024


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


def delete(key):
    status, result = api("DELETE", "/" + key)
    if status not in (200, 204) and result.get("success") is not True:
        raise RuntimeError("R2 delete failed: %s %s" % (status, result))


def chunks(key, payload):
    total = (len(payload) + CHUNK_SIZE - 1) // CHUNK_SIZE
    result = []
    for index in range(total):
        start = index * CHUNK_SIZE
        part = payload[start:start + CHUNK_SIZE]
        object_key = "%s/part-%04d" % (key, index)
        result.append({"key": object_key, "index": index, "size": len(part),
                       "sha256": hashlib.sha256(part).hexdigest(), "data": part})
    return result


def plan_totals(sizes, replacement, old_recovery_keys):
    """返回 (peak_total, final_total) 字节数（E680 修正口径）。

    peak  = 上传过程中桶的占用上限（旧 recovery 块还没删）= 现有全部 + 新块增量。
    final = 轮转完成、删掉多余旧块之后的精确总量 = 非 recovery 对象 + 新集合。
    旧口径把 old_recovery_keys 从基数里剔除后又按 replacement 加回来，同键
    旧块被「既不减也不加」→ 少算 ~0.89GB（1.177GB 报成 0.344GB）：硬闸门
    5GB 因此虚留 0.9GB，基准也会记错。
    """
    peak = sum(sizes.values())
    for key, size in replacement.items():
        if key in sizes:
            peak += size - sizes[key]
        else:
            peak += size
    final = sum(size for key, size in sizes.items() if key not in old_recovery_keys)
    final += sum(replacement.values())
    return peak, final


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
    try:
        from .recovery_audit import audit_archive
    except ImportError:
        from recovery_audit import audit_archive
    audit = audit_archive(archive, "full")
    if audit["problems"]:
        raise RuntimeError("recovery audit blocked: %s" % json.dumps(audit["problems"], ensure_ascii=False))
    current = archive.read_bytes()
    previous = PREVIOUS.read_bytes() if PREVIOUS.is_file() else current
    if PREVIOUS_META.is_file():
        previous_archive = json.loads(PREVIOUS_META.read_text(encoding="utf-8"))
    else:
        previous_archive = dict(latest)
        previous_archive["sha256"] = hashlib.sha256(previous).hexdigest()
        previous_archive["size_bytes"] = len(previous)
    existing = objects()
    sizes = {item.get("key"): int(item.get("size") or 0) for item in existing}
    current_parts = chunks(LATEST_KEY, current)
    previous_parts = chunks(PREVIOUS_KEY, previous)
    replacement = {item["key"]: item["size"] for item in current_parts + previous_parts}
    replacement[MANIFEST_KEY] = 65536
    old_recovery_keys = {key for key in sizes if key == MANIFEST_KEY or
                         key.startswith(LATEST_KEY + "/") or key.startswith(PREVIOUS_KEY + "/")}
    peak_total, final_total = plan_totals(sizes, replacement, old_recovery_keys)
    plan = {"current": len(current), "previous": len(previous), "chunk_size": CHUNK_SIZE,
            "current_chunks": len(current_parts), "previous_chunks": len(previous_parts),
            "planned_total_gb": final_total / 2**30,
            "peak_total_gb": peak_total / 2**30, "hard_limit_gb": HARD_LIMIT_GB,
            "archive_sha256": latest["sha256"]}
    if peak_total / 2**30 > HARD_LIMIT_GB:
        raise RuntimeError("R2 hard limit would be exceeded: %s" % json.dumps(plan))
    if args.dry:
        print(json.dumps(plan, ensure_ascii=False, indent=2))
        return 0
    for item in previous_parts + current_parts:
        put(item["key"], item["data"])
    manifest = {"updated": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
                "chunk_size": CHUNK_SIZE,
                "objects": {
                    LATEST_KEY: [{key: item[key] for key in ("key", "index", "size", "sha256")}
                                 for item in current_parts],
                    PREVIOUS_KEY: [{key: item[key] for key in ("key", "index", "size", "sha256")}
                                   for item in previous_parts],
                },
                "archives": {LATEST_KEY: latest, PREVIOUS_KEY: previous_archive},
                "restore": "restore/restore_to_new_host_v2.sh"}
    put(MANIFEST_KEY, json.dumps(manifest, ensure_ascii=False, indent=2).encode(), "application/json")
    PREVIOUS.write_bytes(current)
    PREVIOUS_META.write_text(json.dumps(latest, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    verified = {item.get("key"): int(item.get("size") or 0) for item in objects()}
    expected = {item["key"]: item["size"] for item in current_parts + previous_parts}
    expected[MANIFEST_KEY] = len(json.dumps(manifest, ensure_ascii=False, indent=2).encode())
    for key, size in expected.items():
        if verified.get(key) != size:
            raise RuntimeError("R2 verification mismatch: %s" % key)
    stale = old_recovery_keys.difference(expected)
    for key in sorted(stale):
        delete(key)
    # 有意新增数据集 = 基准跳变（E680）：成功且校验通过后把新总量写入配额账本，
    # 之后 7 天涨幅从新基准起算，不再把这次扩容当成「爬升」天天报 P1。
    baseline_gb = None
    baseline_error = None
    try:
        try:
            from . import r2_backup as _r2
        except ImportError:
            import r2_backup as _r2
        baseline_gb = _r2.note_baseline(final_total / 2**30, why="recovery_r2_upload")
        if baseline_gb is None:
            baseline_error = "note_baseline returned None"
    except Exception as exc:                                   # noqa: BLE001
        baseline_error = str(exc)[:200]
    log_path = ROOT / "pipeline" / "logs" / "recovery_r2_upload.jsonl"
    log_path.parent.mkdir(parents=True, exist_ok=True)
    record = {"ts": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
              "status": "uploaded", **plan}
    if baseline_gb is not None:
        record["baseline_gb"] = baseline_gb
    else:
        record["baseline_error"] = baseline_error or "unknown"
        print("WARNING: R2 quota baseline not recorded: %s" % baseline_error,
              file=sys.stderr)
    with log_path.open("a", encoding="utf-8") as log:
        log.write(json.dumps(record, ensure_ascii=False) + "\n")
    print(json.dumps(record, ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
