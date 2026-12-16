"""Post-restore checks for the local EmbyTG stack."""
import argparse
import json
import sqlite3
import subprocess
import urllib.error
import urllib.request
from pathlib import Path


def command(args):
    result = subprocess.run(args, capture_output=True, text=True, check=False)
    return result.returncode, (result.stdout or result.stderr).strip()


def http(url, timeout=20):
    try:
        with urllib.request.urlopen(url, timeout=timeout) as response:
            return response.status, response.read(256)
    except urllib.error.HTTPError as error:
        return error.code, error.read(256)
    except Exception as error:
        return 0, str(error).encode()


def sqlite_check(path):
    result = {"path": str(path), "exists": Path(path).is_file(), "integrity": None}
    if not result["exists"]:
        return result
    try:
        with sqlite3.connect(str(path)) as database:
            result["integrity"] = database.execute("pragma integrity_check").fetchone()[0]
            result["tables"] = database.execute(
                "select count(*) from sqlite_master where type='table'"
            ).fetchone()[0]
    except Exception as error:
        result["error"] = str(error)[:300]
    return result


def verify(root, volume, teldrive_url, emby_url, compose_file):
    checks = []

    def add(name, ok, detail=None):
        item = {"name": name, "ok": bool(ok)}
        if detail is not None:
            item["detail"] = detail
        checks.append(item)

    for relative in ("tg.db", ".landings/events.sqlite3"):
        path = Path(root) / "pipeline" / relative
        result = sqlite_check(path)
        add("sqlite:%s" % relative, result.get("integrity") == "ok", result)

    emby_root = Path(volume)
    for relative in ("data/library.db", "data/users.db", "data/authentication.db", "data/activitylog.db"):
        result = sqlite_check(emby_root / relative)
        add("emby:%s" % relative, result.get("integrity") == "ok", result)

    code, detail = command(["docker", "compose", "-f", str(compose_file), "ps", "--format", "json"])
    add("docker_compose_ps", code == 0, detail[:2000])
    code, detail = command(["docker", "exec", "teldrive-postgres", "pg_isready", "-U", "teldrive"])
    add("postgres_ready", code == 0, detail[:300])

    code, detail = http(teldrive_url.rstrip("/") + "/health/ready")
    add("teldrive_ready", code in (200, 204), {"status": code, "body": detail.decode("utf-8", "replace")[:200]})
    code, detail = http(emby_url.rstrip("/") + "/System/Info/Public")
    add("emby_public_api", code == 200, {"status": code, "body": detail.decode("utf-8", "replace")[:200]})
    code, detail = http(emby_url.rstrip("/") + "/web/index.html")
    add("emby_local_web", code == 200, {"status": code, "body": detail.decode("utf-8", "replace")[:100]})

    return {"verdict": "PASS" if all(item["ok"] for item in checks) else "BLOCKED",
            "checks": checks}


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--root", default="/opt/embytg")
    parser.add_argument("--emby-volume", default="/var/lib/docker/volumes/embytg_embydata/_data")
    parser.add_argument("--compose", default="/opt/embytg/compose.restore.yaml")
    parser.add_argument("--teldrive-url", default="http://127.0.0.1:8080")
    parser.add_argument("--emby-url", default="http://127.0.0.1:8096")
    parser.add_argument("--json", action="store_true")
    args = parser.parse_args()
    report = verify(args.root, args.emby_volume, args.teldrive_url, args.emby_url, args.compose)
    if args.json:
        print(json.dumps(report, ensure_ascii=False, indent=2))
    else:
        print("恢复验收: %s" % report["verdict"])
        for item in report["checks"]:
            print("%s %s" % ("PASS" if item["ok"] else "FAIL", item["name"]))
    return 0 if report["verdict"] == "PASS" else 2


if __name__ == "__main__":
    raise SystemExit(main())
