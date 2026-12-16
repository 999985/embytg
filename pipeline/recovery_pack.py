"""Build a portable, self-describing EmbyTG recovery archive.

The production copy is deployed to ``/opt/embytg/pipeline``.  It deliberately
does not copy live SQLite files: every SQLite database is snapshotted through
the online backup API before it enters the archive.
"""
import argparse
import gzip
import hashlib
import io
import json
import os
import re
import shutil
import sqlite3
import subprocess
import tarfile
import tempfile
import time
from pathlib import Path


ROOT = Path(os.environ.get("EMBYTG_ROOT", "/opt/embytg"))
PIPE = ROOT / "pipeline"
BACKUP = ROOT / "backup"
EMBY_VOLUME = Path(os.environ.get(
    "EMBYTG_EMBY_VOLUME",
    "/var/lib/docker/volumes/embytg_embydata/_data",
))
RUNNER = Path(os.environ.get("EMBYTG_RUNNER", "/opt/embytg-runner"))

SERVICE_IMAGES = (
    "postgres:16-alpine",
    "ghcr.io/tgdrive/teldrive:2.0.19",
    "emby/embyserver:latest",
)
RECOVERY_SCHEMA = 2
MAX_STATIC_FILE = 200 * 1024 * 1024


def sha256(path):
    digest = hashlib.sha256()
    with Path(path).open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def run(command, *, input_bytes=None, check=True):
    result = subprocess.run(command, input=input_bytes, capture_output=True, check=False)
    if check and result.returncode:
        detail = (result.stderr or result.stdout or b"").decode("utf-8", "replace")[:500]
        raise RuntimeError("command failed (%s): %s" % (" ".join(command), detail))
    return result


def snapshot_sqlite(source, destination):
    source = Path(source).resolve(strict=True)
    destination = Path(destination)
    destination.parent.mkdir(parents=True, exist_ok=True)
    reader = sqlite3.connect(str(source), timeout=120)
    writer = sqlite3.connect(str(destination), timeout=120)
    try:
        reader.backup(writer, pages=1000, sleep=0.05)
        integrity = writer.execute("pragma integrity_check").fetchone()[0]
        if integrity != "ok":
            raise RuntimeError("SQLite integrity check failed for %s: %s" % (source, integrity))
    finally:
        writer.close()
        reader.close()
    return destination


def pg_dump(destination):
    result = run(["docker", "exec", "teldrive-postgres", "pg_dump", "-U", "teldrive", "-d", "teldrive"])
    destination = Path(destination)
    destination.parent.mkdir(parents=True, exist_ok=True)
    with destination.open("wb") as raw:
        with gzip.GzipFile(fileobj=raw, mode="wb", mtime=0) as compressed:
            compressed.write(result.stdout)
    return destination


def image_lock():
    locked = []
    for image in SERVICE_IMAGES:
        result = run(["docker", "image", "inspect", image])
        records = json.loads(result.stdout.decode("utf-8"))
        if not records:
            raise RuntimeError("image is not present locally: %s" % image)
        record = records[0]
        digests = record.get("RepoDigests") or []
        digest = next((item for item in digests if "@sha256:" in item), None)
        if not digest:
            raise RuntimeError("image has no immutable repository digest: %s" % image)
        locked.append({
            "requested": image,
            "digest": digest,
            "id": record.get("Id"),
            "architecture": record.get("Architecture"),
            "os": record.get("Os"),
            "created": record.get("Created"),
        })
    return locked


def host_lock():
    commands = {
        "docker": ["docker", "version", "--format", "{{.Server.Version}}"],
        "compose": ["docker", "compose", "version"],
        "rclone": ["rclone", "version"],
        "kernel": ["uname", "-a"],
    }
    result = {"architecture": os.uname().machine if hasattr(os, "uname") else None}
    for name, command in commands.items():
        try:
            value = run(command, check=False)
            result[name] = (value.stdout or value.stderr).decode("utf-8", "replace").strip()
        except OSError as exc:
            result[name] = "unavailable: %s" % exc
    os_release = Path("/etc/os-release")
    if os_release.is_file():
        result["os_release"] = os_release.read_text(encoding="utf-8", errors="replace")
    return result


def pinned_compose(source, locks, destination):
    source = Path(source).resolve(strict=True)
    text = source.read_text(encoding="utf-8")
    replacements = {}
    for item in locks:
        requested = item["requested"]
        digest = item["digest"]
        repository = digest.split("@", 1)[0]
        replacements[requested] = repository + "@" + digest.split("@", 1)[1]
        if requested.endswith(":latest"):
            replacements[requested.rsplit(":", 1)[0] + ":latest"] = replacements[requested]
    for old, new in sorted(replacements.items(), key=lambda pair: -len(pair[0])):
        text = re.sub(r"(?m)^(\s*image:\s*)" + re.escape(old) + r"\s*(#.*)?$",
                      lambda match: match.group(1) + new,
                      text)
    remaining = [item["requested"] for item in locks
                 if re.search(r"(?m)^\s*image:\s*" + re.escape(item["requested"]) + r"\s*$", text)]
    if remaining:
        raise RuntimeError("compose still has floating image references: %s" % remaining)
    destination.write_text(text, encoding="utf-8")


def add_file(entries, source, archive_name, kind="static"):
    source = Path(source)
    if not source.is_file() or source.is_symlink():
        return False
    size = source.stat().st_size
    if size > MAX_STATIC_FILE and kind == "static":
        raise RuntimeError("unexpected large static file: %s (%d bytes)" % (source, size))
    entries.append({"source": source, "name": archive_name.replace("\\", "/"),
                    "kind": kind, "size": size, "sha256": sha256(source)})
    return True


def add_tree(entries, source_root, archive_root, *, excluded_dirs=(), excluded_suffixes=()):
    source_root = Path(source_root)
    if not source_root.is_dir():
        return
    excluded_dirs = set(excluded_dirs)
    for directory, dirnames, filenames in os.walk(source_root):
        dirnames[:] = sorted(name for name in dirnames if name not in excluded_dirs)
        for filename in sorted(filenames):
            source = Path(directory) / filename
            if source.is_symlink() or any(filename.endswith(suffix) for suffix in excluded_suffixes):
                continue
            relative = source.relative_to(source_root).as_posix()
            add_file(entries, source, "%s/%s" % (archive_root.rstrip("/"), relative))


def add_pipeline_sources(entries):
    excluded = {
        "__pycache__", "logs", "backup", "backups", "cache", "tmp", "_archive",
        "remote", "quarantine", "_trash_20261212_190851", "tests",
    }
    for source in sorted(PIPE.iterdir()):
        if source.is_file() and source.suffix in {".py", ".sh"}:
            add_file(entries, source, "scripts/%s" % source.name)
    for directory_name in ("config", "cron_specs", "docs", "state"):
        add_tree(entries, PIPE / directory_name, "scripts/%s" % directory_name,
                 excluded_dirs=excluded, excluded_suffixes=(".pyc",))
    for filename in (".landings/events.sqlite3", ".gha_src_budget.json", ".gha_ep_fail.json",
                     ".gha_new_done.json", ".r2_backup_state.json", ".r2_quota_ledger.json"):
        add_file(entries, PIPE / filename, "runtime/pipeline/%s" % filename,
                 kind="runtime")


def add_application_sources(entries):
    for filename in ("compose.yaml", "config.json", ".env", ".token.json", ".apikey.json",
                     ".bot_tokens.json", ".tg_string", ".tg_string2", ".tg_user.session",
                     "api.sh", "rebind-emby.sh", "mount_preflight.sh"):
        add_file(entries, ROOT / filename, "config/%s" % filename, kind="credential" if filename.startswith(".") else "config")
    add_tree(entries, ROOT / "config", "config", excluded_dirs={"__pycache__"})
    add_pipeline_sources(entries)
    for filename in ("*.py", "*.sh", "*.env"):
        for source in sorted(RUNNER.glob(filename)):
            add_file(entries, source, "runner/%s" % source.name,
                     kind="credential" if source.suffix == ".env" else "runner")


def add_os_sources(entries):
    systemd = Path("/etc/systemd/system")
    if systemd.is_dir():
        sources = list(systemd.glob("embytg-*")) + list(systemd.glob("hermes-gateway.service"))
        for source in sorted(set(sources)):
            if source.is_file():
                add_file(entries, source, "host/systemd/%s" % source.name, kind="host-config")
            elif source.is_dir():
                add_tree(entries, source, "host/systemd/%s" % source.name,
                         excluded_dirs={"__pycache__"})
    cron = Path("/etc/cron.d")
    if cron.is_dir():
        for source in sorted(list(cron.glob("embytg_*")) + list(cron.glob("p03_*"))):
            add_file(entries, source, "host/cron/%s" % source.name, kind="host-config")
    add_file(entries, Path("/usr/bin/rclone"), "host/bin/rclone", kind="host-binary")
    nginx = Path("/www/server/panel/vhost/nginx/emby.xy4.de5.net.conf")
    add_file(entries, nginx, "host/nginx/vhost.conf", kind="host-config")
    certificate = Path("/www/server/panel/vhost/cert/emby.xy4.de5.net")
    add_tree(entries, certificate, "host/nginx/cert/emby.xy4.de5.net",
             excluded_dirs={"__pycache__"})


def add_emby_sources(entries, staging):
    if not EMBY_VOLUME.is_dir():
        raise RuntimeError("Emby volume is missing: %s" % EMBY_VOLUME)
    # Cache, logs, mediainfo cache and transcoding scratch are reproducible and
    # can be hundreds of megabytes.  Library/user/auth databases and metadata
    # are retained because they carry identity, progress and admin state.
    excluded = {"cache", "logs", "mediainfo", "transcoding-temp"}
    for directory, dirnames, filenames in os.walk(EMBY_VOLUME):
        relative_directory = Path(directory).relative_to(EMBY_VOLUME)
        if relative_directory.parts and relative_directory.parts[0] in excluded:
            dirnames[:] = []
            continue
        dirnames[:] = sorted(name for name in dirnames if name not in excluded)
        for filename in sorted(filenames):
            source = Path(directory) / filename
            if source.is_symlink() or filename.endswith(("-wal", "-shm")):
                continue
            relative = source.relative_to(EMBY_VOLUME).as_posix()
            if source.suffix == ".db":
                snapshot = staging / "sqlite" / relative
                snapshot_sqlite(source, snapshot)
                add_file(entries, snapshot, "emby/%s" % relative, kind="sqlite-snapshot")
            else:
                add_file(entries, source, "emby/%s" % relative, kind="emby-runtime")


def create_package():
    BACKUP.mkdir(parents=True, exist_ok=True)
    timestamp = time.strftime("%Y%m%d_%H%M%S")
    package_name = "recovery_backup_%s" % timestamp
    package_path = BACKUP / (package_name + ".tar.gz")
    sidecar_path = BACKUP / (package_name + "_manifest.json")
    lock_path = BACKUP / ".recovery_pack.lock"
    lock_path.touch(exist_ok=True)
    with lock_path.open("r+") as lock_stream:
        import fcntl
        fcntl.flock(lock_stream, fcntl.LOCK_EX)
        with tempfile.TemporaryDirectory(prefix="recovery_", dir=str(BACKUP)) as temporary:
            staging = Path(temporary)
            entries = []
            add_application_sources(entries)
            add_os_sources(entries)
            add_emby_sources(entries, staging)

            tg_snapshot = staging / "sqlite" / "pipeline" / "tg.db"
            snapshot_sqlite(PIPE / "tg.db", tg_snapshot)
            add_file(entries, tg_snapshot, "state/tg.db", kind="sqlite-snapshot")

            events_source = PIPE / ".landings" / "events.sqlite3"
            if events_source.is_file():
                events_snapshot = staging / "sqlite" / "pipeline" / "events.sqlite3"
                snapshot_sqlite(events_source, events_snapshot)
                add_file(entries, events_snapshot, "state/events.sqlite3", kind="sqlite-snapshot")

            dump = pg_dump(staging / "teldrive" / "teldrive_dump.sql.gz")
            add_file(entries, dump, "teldrive/teldrive_dump.sql.gz", kind="postgres-dump")

            locks = image_lock()
            image_lock_path = staging / "image-lock.json"
            image_lock_path.write_text(json.dumps(locks, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
            add_file(entries, image_lock_path, "runtime/image-lock.json", kind="runtime")

            host_lock_path = staging / "host-lock.json"
            host_lock_path.write_text(json.dumps(host_lock(), ensure_ascii=False, indent=2) + "\n",
                                      encoding="utf-8")
            add_file(entries, host_lock_path, "runtime/host-lock.json", kind="runtime")

            compose_source = ROOT / "compose.yaml"
            pinned_compose_path = staging / "compose.restore.yaml"
            pinned_compose(compose_source, locks, pinned_compose_path)
            add_file(entries, pinned_compose_path, "runtime/compose.restore.yaml", kind="runtime")

            for filename in ("restore_to_new_host_v2.sh", "recovery_verify.py", "recovery_r2_fetch.py"):
                source = PIPE / filename
                if source.is_file():
                    add_file(entries, source, "restore/%s" % filename, kind="restore-tool")

            unique_entries = {}
            for entry in entries:
                unique_entries[entry["name"]] = entry
            entries = list(unique_entries.values())

            manifest = {
                "schema": RECOVERY_SCHEMA,
                "kind": "full-recovery",
                "package": package_name,
                "created": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
                "root": str(ROOT),
                "emby_volume": str(EMBY_VOLUME),
                "files": [],
                "images": locks,
                "excluded": ["Emby cache/logs/mediainfo/transcoding scratch", "media bytes in Telegram"],
                "restore_order": ["postgres", "teldrive", "rclone-mount", "emby", "web-entry"],
            }
            with tarfile.open(package_path, "w:gz", compresslevel=6) as archive:
                for entry in sorted(entries, key=lambda item: item["name"]):
                    archive.add(entry["source"], arcname=package_name + "/" + entry["name"], recursive=False)
                    manifest["files"].append({key: value for key, value in entry.items() if key != "source"})
                manifest_bytes = json.dumps(manifest, ensure_ascii=False, indent=2).encode("utf-8")
                manifest_info = tarfile.TarInfo(package_name + "/recovery_manifest.json")
                manifest_info.size = len(manifest_bytes)
                manifest_info.mode = 0o600
                archive.addfile(manifest_info, fileobj=io.BytesIO(manifest_bytes))
            sidecar_path.write_bytes(manifest_bytes)
            latest = {
                "state": "DONE",
                "schema": RECOVERY_SCHEMA,
                "archive": str(package_path),
                "archive_name": package_path.name,
                "manifest": str(sidecar_path),
                "sha256": sha256(package_path),
                "size_bytes": package_path.stat().st_size,
                "files": len(entries),
            }
            (BACKUP / "recovery_LATEST.json").write_text(
                json.dumps(latest, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
            for old in sorted(BACKUP.glob("recovery_backup_*.tar.gz"), key=lambda path: path.stat().st_mtime, reverse=True)[2:]:
                old.unlink(missing_ok=True)
                old.with_name(old.name[:-7] + "_manifest.json").unlink(missing_ok=True)
            return latest


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--once", action="store_true")
    parser.add_argument("--dry", action="store_true")
    args = parser.parse_args()
    if args.dry:
        print(json.dumps({"root": str(ROOT), "emby_volume": str(EMBY_VOLUME),
                          "images": SERVICE_IMAGES}, ensure_ascii=False))
        return 0
    if not args.once:
        parser.error("use --once to create one package")
    print(json.dumps(create_package(), ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
