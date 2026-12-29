"""Read-only health snapshot for the Oracle EmbyTG host.

The module intentionally depends only on the Python standard library.  It can
run on the host without importing the application pipeline and never prints
environment values or command arguments containing credentials.
"""
from __future__ import annotations

import argparse
import json
import os
import re
import shutil
import subprocess
import time
try:
    import fcntl
except ImportError:  # Windows local development
    fcntl = None
from pathlib import Path
from typing import Any, Callable


WATERLINES = {"healthy_free_gib": 20, "degraded_free_gib": 12,
              "healthy_inode_ratio": 0.70, "blocked_inode_ratio": 0.85}
DOMAINS = {
    "control": ("embytg-web.service", "embytg-autoops.service", "embytg-finalize.service"),
    "storage": ("teldrive", "teldrive-postgres", "embytg-mount.service"),
    "playback": ("emby",),
    "ingest": ("embytg-runner.service", "embytg-runner@2.service"),
    "edge": ("nginx", "cloudflared.service", "sshd"),
    "optional": ("new-api", "new-api-postgres", "new-api-redis", "embykeeper"),
}
SECRET_KEY = re.compile(r"(?:token|secret|password|passwd|session|api[_-]?key|private[_-]?key|cookie|authorization)", re.I)


def redact(value: Any) -> Any:
    if isinstance(value, dict):
        return {key: "<redacted>" if SECRET_KEY.search(str(key)) else redact(item)
                for key, item in value.items()}
    if isinstance(value, list):
        return [redact(item) for item in value]
    return value


def disk_status(stat: dict[str, Any]) -> str:
    free = stat.get("bytes_free")
    inode = stat.get("inode_ratio")
    if not isinstance(free, (int, float)) or not isinstance(inode, (int, float)):
        return "unknown"
    if free < WATERLINES["degraded_free_gib"] * 1024**3 or inode >= WATERLINES["blocked_inode_ratio"]:
        return "blocked"
    if free < WATERLINES["healthy_free_gib"] * 1024**3 or inode >= WATERLINES["healthy_inode_ratio"]:
        return "degraded"
    return "healthy"


def aggregate(checks: dict[str, dict[str, Any]]) -> str:
    statuses = {str(item.get("status", "unknown")) for item in checks.values()}
    if "blocked" in statuses:
        return "blocked"
    if "degraded" in statuses or "unknown" in statuses or "error" in statuses:
        return "degraded"
    return "healthy"


def classify_git_status(status_text: str) -> dict[str, Any]:
    """Group git changes so expected work is visible without hiding dirty state."""
    groups = {"source_code": [], "docs_or_web": [], "runtime_or_reports": [],
              "untracked_generated": [], "other": []}
    for raw in (status_text or "").splitlines():
        if not raw.strip():
            continue
        untracked = raw[:2] == "??"
        path = raw[3:].strip() if len(raw) > 3 else raw.strip()
        path = path.split(" -> ", 1)[-1]
        if untracked:
            groups["untracked_generated"].append(path)
        elif (path.startswith(("docs/", "web-v2/", "www/")) or
              path.endswith((".md", ".html", ".css", ".ts", ".vue"))):
            groups["docs_or_web"].append(path)
        elif (path.startswith(("logs/", "health/", "backup/", "cache/")) or
              "/logs/" in path or "/backup/" in path):
            groups["runtime_or_reports"].append(path)
        elif path.endswith((".py", ".sh", ".service", ".timer", ".yaml", ".yml", ".json")):
            groups["source_code"].append(path)
        else:
            groups["other"].append(path)
    return {"dirty": any(groups.values()), "counts": {key: len(value) for key, value in groups.items()},
            "samples": {key: value[:8] for key, value in groups.items() if value}}


def command(args: list[str], timeout: int = 20) -> tuple[int, str]:
    try:
        result = subprocess.run(args, capture_output=True, text=True, timeout=timeout, check=False)
        return result.returncode, (result.stdout or "").strip()
    except Exception as error:  # noqa: BLE001
        return 127, type(error).__name__


def parse_df(raw: str) -> dict[str, Any]:
    line = next((row for row in reversed(raw.splitlines()) if row.strip()), "")
    fields = line.split()
    if len(fields) < 5 or not fields[1].isdigit():
        raise ValueError("invalid df output")
    total, used, free = (int(fields[index]) * 1024 for index in (1, 2, 3))
    return {"bytes_total": total, "bytes_used": used, "bytes_free": free,
            "used_ratio": used / total if total else None, "mount": fields[-1]}


def parse_inode(raw: str) -> float | None:
    line = next((row for row in reversed(raw.splitlines()) if row.strip()), "")
    fields = line.split()
    if len(fields) < 5 or not fields[1].isdigit() or not fields[2].isdigit():
        return None
    total, used = int(fields[1]), int(fields[2])
    return used / total if total else None


def parse_disk_sample(df_raw: str, inode_raw: str) -> dict[str, Any]:
    result = parse_df(df_raw)
    result["inode_ratio"] = parse_inode(inode_raw)
    result["status"] = disk_status(result)
    return result


def _check_domain(name: str, run: Callable[..., tuple[int, str]]) -> dict[str, Any]:
    required = DOMAINS[name]
    present, missing = [], []
    for service in required:
        if name in {"storage", "playback", "optional"} and ".service" not in service:
            rc, output = run(["docker", "inspect", "--format", "{{.State.Status}}", service])
            ok = rc == 0 and output == "running"
        else:
            rc, output = run(["systemctl", "is-active", service])
            ok = rc == 0 and output == "active"
        (present if ok else missing).append(service)
    status = "healthy" if not missing else "degraded"
    return {"status": status, "present": present, "missing": missing}


def _parse_pending(text: str) -> int | None:
    match = re.search(r"待办\s*=\s*(\d+)", text or "")
    return int(match.group(1)) if match else None


def _backup_check(path: Path) -> dict[str, Any]:
    latest = path / "LATEST.json"
    if not latest.is_file():
        return {"status": "unknown", "manifest_present": False}
    try:
        data = json.loads(latest.read_text(encoding="utf-8"))
        ok = data.get("state") == "DONE" and bool(data.get("sha256")) and bool(data.get("archive"))
        return {"status": "healthy" if ok else "degraded", "manifest_present": True,
                "state": data.get("state"), "sha256_present": bool(data.get("sha256"))}
    except Exception as error:  # noqa: BLE001
        return {"status": "degraded", "manifest_present": True, "error": type(error).__name__}


def public_listener_summary(raw: str) -> dict[str, Any]:
    required = {80, 443, 22323, 44771}
    review = {888, 2096, 3306, 30549, 51413, 59583, 9635}
    public = []
    for line in raw.splitlines():
        if not re.search(r"\bLISTEN\b", line) or "127.0.0.1:" in line or "[::1]:" in line:
            continue
        match = re.search(r"(?:0\.0\.0\.0|\*|\[::\]):(\d+)", line)
        if match:
            public.append(int(match.group(1)))
    unique = sorted(set(public))
    return {"public_count": len(unique), "public_ports": unique,
            "required_ports": [port for port in unique if port in required],
            "review_ports": [port for port in unique if port in review],
            "unknown_ports": [port for port in unique if port not in required and port not in review]}


def classify_public_ports(summary: dict[str, Any], reachable: set[int] | None) -> dict[str, Any]:
    """Separate listening review ports from ports reachable through the firewall."""
    review = set(summary.get("review_ports") or [])
    if reachable is None:
        return dict(summary, reachable_review_ports=sorted(review), firewall_reachability="unknown")
    return dict(summary, reachable_review_ports=sorted(review & set(reachable)),
                firewall_reachability="known")


def group_disk_usage(root: Path, *, run: Callable[..., tuple[int, str]] = command) -> dict[str, dict[str, Any]]:
    paths = {"backup": root / "backup", "cache": root / "cache", "pipeline": root / "pipeline",
             "logs": root / "logs", "runner_keep": root / "../embytg-runner" / "_keep",
             "test_data": root / "test_embydata"}
    result = {}
    for name, path in paths.items():
        if not path.exists():
            result[name] = {"status": "missing", "path": str(path), "bytes": 0}
            continue
        rc, output = run(["du", "-sk", str(path)])
        try:
            kib = int(output.split()[0])
            result[name] = {"status": "observed" if rc == 0 else "degraded", "path": str(path),
                            "bytes": kib * 1024}
        except (ValueError, IndexError):
            result[name] = {"status": "degraded", "path": str(path), "bytes": None}
    return result


def collect(root: Path | None, now: float | None = None, *, run: Callable[..., tuple[int, str]] = command,
            stat: dict[str, Any] | None = None) -> dict[str, Any]:
    observed = int(time.time() if now is None else now)
    errors: list[dict[str, Any]] = []
    checks: dict[str, dict[str, Any]] = {}
    raw_stat = stat
    if raw_stat is None:
        rc, df = run(["df", "-Pk", "/"])
        rc_i, inode = run(["df", "-Pik", "/"])
        try:
            raw_stat = parse_disk_sample(df, inode)
        except Exception as error:  # noqa: BLE001
            errors.append({"check": "disk", "error": type(error).__name__})
            raw_stat = {"bytes_total": None, "bytes_used": None, "bytes_free": None, "inode_ratio": None}
        if rc != 0 or rc_i != 0:
            errors.append({"check": "disk_command", "rc": rc if rc != 0 else rc_i})
    raw_stat["status"] = disk_status(raw_stat)
    checks["disk"] = raw_stat
    for name in DOMAINS:
        try:
            checks[name] = _check_domain(name, run)
        except Exception as error:  # noqa: BLE001
            checks[name] = {"status": "unknown", "error": type(error).__name__}
            errors.append({"check": name, "error": type(error).__name__})
    status_path = (root / "pipeline" / "status_now.py") if root is not None else Path("/opt/embytg/pipeline/status_now.py")
    rc, status_output = run(["python3", str(status_path)])
    checks["control"]["status_now"] = {"status": "healthy" if rc == 0 and bool(status_output) else "degraded",
                                         "available": rc == 0}
    if rc != 0:
        errors.append({"check": "status_now", "rc": rc})
    rc, pg_output = run(["docker", "exec", "teldrive-postgres", "pg_isready", "-U", "teldrive", "-d", "teldrive"])
    checks["storage"]["postgres"] = {"status": "healthy" if rc == 0 else "degraded", "ready": rc == 0}
    if rc != 0:
        errors.append({"check": "postgres", "rc": rc})
    rc, emby_output = run(["curl", "-fsS", "--max-time", "10", "-o", "/dev/null", "-w", "%{http_code}",
                           "http://127.0.0.1:8096/emby/System/Info/Public"])
    checks["playback"]["emby_http"] = {"status": "healthy" if rc == 0 and emby_output in {"200", "204"} else "degraded",
                                         "http_ok": rc == 0 and emby_output in {"200", "204"}}
    if rc != 0:
        errors.append({"check": "emby_http", "rc": rc})
    rc, mount = run(["mountpoint", "-q", "/opt/embytg/mnt/embytg"])
    checks["mount"] = {"status": "healthy" if rc == 0 else "blocked", "mounted": rc == 0}
    if rc != 0:
        errors.append({"check": "mount", "rc": rc})
    rc, listeners = run(["ss", "-lntup"])
    checks["edge"]["listeners"] = len(listeners.splitlines()) if rc == 0 else None
    checks["edge"]["public"] = public_listener_summary(listeners) if rc == 0 else {"status": "unknown"}
    if rc == 0:
        rc_fw, fw = run(["ufw", "status"])
        if rc_fw == 0:
            reachable = set()
            for line in fw.splitlines():
                if "ALLOW IN" not in line:
                    continue
                match = re.search(r"\b(\d+)/(?:tcp|udp)\b", line)
                if match:
                    reachable.add(int(match.group(1)))
            checks["edge"]["public"] = classify_public_ports(checks["edge"]["public"], reachable)
        else:
            checks["edge"]["public"] = classify_public_ports(checks["edge"]["public"], None)
    if rc == 0 and checks["edge"]["public"].get("reachable_review_ports"):
        checks["edge"]["status"] = "degraded"
    if rc != 0:
        errors.append({"check": "listeners", "rc": rc})
    if root is not None:
        git_present = (root / ".git").exists()
        rc, git_status = run(["git", "-C", str(root), "status", "--short"])
        dirty = bool(git_status.strip()) if rc == 0 else None
        baseline = classify_git_status(git_status) if rc == 0 else {"dirty": None}
        checks["baseline"] = {"status": "healthy" if git_present else "unknown",
                               "git_present": git_present, "dirty": dirty,
                               "classification": baseline}
    else:
        checks["baseline"] = {"status": "unknown", "error": "root_not_provided"}
    checks["control"]["queue"] = {"status": "healthy" if rc == 0 else "degraded", "pending": _parse_pending(status_output)}
    backup = (root / "backup") if root is not None else Path("/opt/embytg/backup")
    checks["backup"] = _backup_check(backup)
    checks["disk"]["groups"] = group_disk_usage(root) if root is not None else {}
    checks["r2"] = {"status": "healthy" if (backup / "recovery_LATEST.json").is_file() else "unknown",
                     "manifest_present": (backup / "recovery_LATEST.json").is_file()}
    return redact({"schema": 1, "observed_at": observed, "status": aggregate(checks),
                   "checks": checks, "errors": errors})


def append_snapshot(report: dict[str, Any], *, root: Path) -> dict[str, Any]:
    root.mkdir(parents=True, exist_ok=True)
    safe = redact(report)
    history = root / "history.jsonl"
    latest = root / "latest.json"
    line = json.dumps(safe, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
    with history.open("a", encoding="utf-8") as stream:
        if fcntl:
            fcntl.flock(stream.fileno(), fcntl.LOCK_EX)
        stream.write(line + "\n")
        stream.flush()
        os.fsync(stream.fileno())
        if fcntl:
            fcntl.flock(stream.fileno(), fcntl.LOCK_UN)
    latest.write_text(json.dumps(safe, ensure_ascii=False, sort_keys=True) + "\n", encoding="utf-8")
    return safe


def persisted_exit_code(status: str) -> bool:
    """Return whether a persisted snapshot should keep a oneshot unit successful."""
    return status in {"degraded", "blocked", "unknown"}


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser()
    parser.add_argument("--json", action="store_true")
    parser.add_argument("--summary", action="store_true")
    parser.add_argument("--root", type=Path, default=Path(os.environ.get("EMBYTG_ROOT", "/opt/embytg")))
    parser.add_argument("--persist-dir", type=Path)
    return parser


def main() -> int:
    parser = build_parser()
    args = parser.parse_args()
    report = collect(args.root)
    if args.persist_dir:
        append_snapshot(report, root=args.persist_dir)
    if args.summary and not args.json:
        print(f"{report['status']} observed_at={report['observed_at']} errors={len(report['errors'])}")
    else:
        print(json.dumps(report, ensure_ascii=False, sort_keys=True))
    if args.persist_dir:
        return 0
    return 0 if report["status"] == "healthy" else 2


if __name__ == "__main__":
    raise SystemExit(main())
