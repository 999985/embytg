"""Audit whether an EmbyTG backup is sufficient for a new-host restore."""
import argparse
import json
import re
import tarfile
from pathlib import Path


REQUIRED_FULL = {
    "state/tg.db": "platform state database",
    "state/events.sqlite3": "platform event journal snapshot",
    "teldrive/teldrive_dump.sql.gz": "Teldrive PostgreSQL mapping",
    "config/.env": "Teldrive encryption and runtime environment",
    "config/compose.yaml": "container topology",
    "config/config.toml": "Teldrive configuration",
    "config/rclone.conf": "storage mount configuration",
    "emby/library.db": "Emby library snapshot",
    "emby/config/system.xml": "Emby server configuration",
}

REQUIRED_EMBY_STATE = {
    "emby/data/users.db": "Emby users and policies database",
    "emby/data/authentication.db": "Emby authentication database",
    "emby/data/activitylog.db": "Emby activity database",
}

REQUIRED_ENV = {
    "nginx/vhost.conf": "public web entry",
    "bin/rclone": "storage mount binary",
    "systemd/embytg-mount.service": "Teldrive mount service",
}

REQUIRED_RECOVERY = {
    "state/tg.db": "platform state database",
    "teldrive/teldrive_dump.sql.gz": "Teldrive PostgreSQL mapping",
    "config/.env": "Teldrive encryption and runtime environment",
    "runtime/compose.restore.yaml": "digest-pinned container topology",
    "runtime/image-lock.json": "immutable image references",
    "runtime/host-lock.json": "host reproducibility record",
    "emby/data/library.db": "Emby library snapshot",
    "emby/data/users.db": "Emby users database",
    "emby/data/authentication.db": "Emby authentication database",
    "emby/data/activitylog.db": "Emby activity database",
    "restore/restore_to_new_host_v2.sh": "automated restore entrypoint",
    "restore/recovery_verify.py": "post-restore verification",
    "restore/recovery_r2_fetch.py": "R2 chunk reassembly client",
    "host/systemd/embytg-mount.service": "Teldrive mount service",
    "host/nginx/vhost.conf": "public web entry",
    "host/bin/rclone": "storage mount binary",
}


def _names(archive):
    with tarfile.open(archive, "r:gz") as stream:
        names = []
        unsafe = []
        for member in stream.getmembers():
            name = member.name.replace("\\", "/")
            path = Path(name)
            if path.is_absolute() or ".." in path.parts:
                unsafe.append(name)
            names.append(name)
        return names, unsafe


def _has(names, relative):
    return any(name == relative or name.endswith("/" + relative) for name in names)


def _check_required(names, required, problems, checks):
    for relative, purpose in required.items():
        present = _has(names, relative)
        checks.append({"name": relative, "purpose": purpose, "ok": present})
        if not present:
            problems.append({"check": relative, "reason": "missing", "purpose": purpose})


def audit_archive(archive, kind):
    names, unsafe = _names(archive)
    problems = []
    checks = [{"name": "tar_paths", "ok": not unsafe, "count": len(unsafe)}]
    if unsafe:
        problems.append({"check": "tar_paths", "reason": "unsafe archive paths", "items": unsafe[:10]})
    if kind == "full":
        if _has(names, "recovery_manifest.json"):
            return audit_recovery_archive(archive, names, unsafe)
        _check_required(names, REQUIRED_FULL, problems, checks)
        if not all(_has(names, relative) for relative in REQUIRED_EMBY_STATE):
            problems.append({
                "check": "emby_runtime_state",
                "reason": "full archive does not preserve all user and authentication databases",
            })
        checks.append({
            "name": "emby_runtime_state",
            "ok": all(_has(names, relative) for relative in REQUIRED_EMBY_STATE),
        })
        plugin_count = sum(1 for name in names if re.search(r"(?:^|/)emby/plugins/[^/]+\.dll$", name))
        checks.append({"name": "emby_plugins", "ok": plugin_count > 0, "count": plugin_count})
        if plugin_count == 0:
            problems.append({"check": "emby_plugins", "reason": "no Emby plugin binaries in full archive"})
    elif kind == "env":
        _check_required(names, REQUIRED_ENV, problems, checks)
    else:
        raise ValueError("kind must be full or env")
    return {"archive": str(archive), "kind": kind, "files": len(names), "checks": checks,
            "problems": problems}


def audit_recovery_archive(archive, names=None, unsafe=None):
    if names is None or unsafe is None:
        names, unsafe = _names(archive)
    problems = []
    checks = [{"name": "tar_paths", "ok": not unsafe, "count": len(unsafe)}]
    if unsafe:
        problems.append({"check": "tar_paths", "reason": "unsafe archive paths", "items": unsafe[:10]})
    _check_required(names, REQUIRED_RECOVERY, problems, checks)
    plugin_count = sum(1 for name in names if re.search(r"(?:^|/)emby/plugins/[^/]+\.dll$", name))
    checks.append({"name": "emby_plugins", "ok": plugin_count > 0, "count": plugin_count})
    if plugin_count == 0:
        problems.append({"check": "emby_plugins", "reason": "no Emby plugin binaries in recovery archive"})
    return {"archive": str(archive), "kind": "recovery", "files": len(names),
            "checks": checks, "problems": problems}


def audit_restore_script(script):
    text = Path(script).read_text(encoding="utf-8", errors="replace")
    problems = []
    checks = []
    starts_emby = bool(re.search(r"(?m)^\s*(?:sudo\s+)?docker\s+compose[^\n]*\bup\s+-d\s+emby\b", text))
    checks.append({"name": "starts_emby", "ok": starts_emby})
    if not starts_emby:
        problems.append({"check": "starts_emby", "reason": "restore leaves Emby startup to a manual step"})
    leaves_manual = "接下来手动确认" in text or "请手动" in text
    checks.append({"name": "manual_tail", "ok": not leaves_manual})
    if leaves_manual:
        problems.append({"check": "manual_tail", "reason": "restore script ends with manual recovery steps"})
    uses_floating_helper = bool(re.search(r"docker\s+run[^\n]+\balpine\b", text))
    checks.append({"name": "floating_helper_image", "ok": not uses_floating_helper})
    if uses_floating_helper:
        problems.append({"check": "floating_helper_image", "reason": "restore depends on an unpinned helper image"})
    return {"script": str(script), "checks": checks, "problems": problems}


def audit_compose(compose):
    text = Path(compose).read_text(encoding="utf-8", errors="replace")
    images = re.findall(r"^\s*image:\s*([^\s#]+)", text, re.MULTILINE)
    floating = [image for image in images if ":latest" in image or ("@sha256:" not in image and ":" not in image)]
    result = {"compose": str(compose), "images": images, "checks": [], "problems": []}
    result["checks"].append({"name": "pinned_images", "ok": not floating, "floating": floating})
    if floating:
        result["problems"].append({"check": "pinned_images", "reason": "image tags can drift", "images": floating})
    return result


def audit(full=None, env=None, restore_script=None, compose=None):
    parts = []
    for archive, kind in ((full, "full"), (env, "env")):
        if archive:
            parts.append(audit_archive(archive, kind))
    if restore_script:
        parts.append(audit_restore_script(restore_script))
    if compose:
        parts.append(audit_compose(compose))
    problems = [problem for part in parts for problem in part["problems"]]
    return {"verdict": "PASS" if not problems else "BLOCKED", "parts": parts,
            "problems": problems}


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--full", type=Path)
    parser.add_argument("--recovery", type=Path)
    parser.add_argument("--env", type=Path)
    parser.add_argument("--restore-script", type=Path)
    parser.add_argument("--compose", type=Path)
    parser.add_argument("--json", action="store_true")
    args = parser.parse_args()
    if not any((args.full, args.recovery, args.env, args.restore_script, args.compose)):
        parser.error("provide at least one artifact")
    report = audit(args.recovery or args.full, args.env, args.restore_script, args.compose)
    if args.json:
        print(json.dumps(report, ensure_ascii=False, indent=2))
    else:
        print("灾备契约: %s" % report["verdict"])
        for problem in report["problems"]:
            print("- %s: %s" % (problem["check"], problem["reason"]))
    return 0 if report["verdict"] == "PASS" else 2


if __name__ == "__main__":
    raise SystemExit(main())
