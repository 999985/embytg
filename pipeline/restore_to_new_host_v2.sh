#!/usr/bin/env bash
set -Eeuo pipefail

ROOT=/opt/embytg
WORK=/opt/embytg-recovery
ARCHIVE=
R2_CREDENTIALS=
R2_GENERATION=recovery-latest.tar.gz
FRESH=0
die() { printf 'restore failed: %s\n' "$*" >&2; exit 1; }

while [ "$#" -gt 0 ]; do
  case "$1" in
    --archive) ARCHIVE="$2"; shift 2 ;;
    --r2-credentials) R2_CREDENTIALS="$2"; shift 2 ;;
    --r2-generation) R2_GENERATION="$2"; shift 2 ;;
    --root) ROOT="$2"; shift 2 ;;
    --work) WORK="$2"; shift 2 ;;
    --fresh) FRESH=1; shift ;;
    *) die "unknown argument: $1" ;;
  esac
done

[ "$(id -u)" = 0 ] || die "run as root"
command -v docker >/dev/null || die "docker is not installed"
docker compose version >/dev/null 2>&1 || die "docker compose is not installed"
command -v python3 >/dev/null || die "python3 is not installed"
if [ -z "$ARCHIVE" ] && [ -n "$R2_CREDENTIALS" ]; then
  ARCHIVE="$WORK/recovery.tar.gz"
  python3 - "$R2_CREDENTIALS" "$ARCHIVE" "$R2_GENERATION" <<'PY'
import hashlib, json, sys, urllib.error, urllib.request
credentials, output, generation = sys.argv[1:]
config = json.load(open(credentials, encoding="utf-8"))
base = "https://api.cloudflare.com/client/v4/accounts/%s/r2/buckets/%s/objects" % (config["account_id"], config["bucket"])
headers = {"Authorization": "Bearer " + config["api_key"]}
def get(key):
    request = urllib.request.Request(base + "/" + key, headers=headers)
    with urllib.request.urlopen(request, timeout=180) as response:
        return response.read()
manifest = json.loads(get("recovery-manifest.json"))
parts = (manifest.get("objects") or {}).get(generation)
if not parts:
    raise SystemExit("recovery generation missing: " + generation)
digest = hashlib.sha256()
temporary = output + ".part"
with open(temporary, "wb") as stream:
    for item in sorted(parts, key=lambda value: value["index"]):
        data = get(item["key"])
        if len(data) != item["size"] or hashlib.sha256(data).hexdigest() != item["sha256"]:
            raise SystemExit("chunk checksum mismatch: " + item["key"])
        digest.update(data)
        stream.write(data)
archive_meta = (manifest.get("archives") or {}).get(generation) or manifest.get("archive") or {}
if digest.hexdigest() != archive_meta["sha256"]:
    raise SystemExit("reassembled archive checksum mismatch")
import os
os.replace(temporary, output)
print("downloaded and verified %d chunks" % len(parts))
PY
fi
[ -n "$ARCHIVE" ] && [ -f "$ARCHIVE" ] || die "provide --archive or --r2-credentials"
mkdir -p "$WORK" "$ROOT"
rm -rf "$WORK/extract"
mkdir -p "$WORK/extract"
tar -tzf "$ARCHIVE" >/dev/null || die "archive is unreadable"
tar -xzf "$ARCHIVE" -C "$WORK/extract"
PACKAGE_DIR=$(find "$WORK/extract" -mindepth 1 -maxdepth 1 -type d -print -quit)
[ -n "$PACKAGE_DIR" ] || die "missing archive root"

python3 - "$PACKAGE_DIR" "$ARCHIVE" <<'PY'
import hashlib, json, sys, tarfile
from pathlib import Path
root, archive = Path(sys.argv[1]), Path(sys.argv[2])
manifest_path = root / "recovery_manifest.json"
if not manifest_path.is_file():
    raise SystemExit("missing recovery manifest")
manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
if manifest.get("schema") != 2:
    raise SystemExit("unsupported recovery schema")
with tarfile.open(archive, "r:gz") as stream:
    for member in stream.getmembers():
        path = Path(member.name)
        if path.is_absolute() or ".." in path.parts:
            raise SystemExit("unsafe archive path: %s" % member.name)
for item in manifest.get("files", []):
    path = root / item["name"]
    if not path.is_file():
        raise SystemExit("missing file: %s" % item["name"])
    if hashlib.sha256(path.read_bytes()).hexdigest() != item["sha256"]:
        raise SystemExit("checksum mismatch: %s" % item["name"])
print("verified %d files" % len(manifest.get("files", [])))
PY

if [ "$FRESH" = 1 ]; then
  case "$(realpath -m "$ROOT")" in /opt/embytg|/opt/embytg/*) ;; *) die "--fresh root must be under /opt/embytg" ;; esac
  if [ -d "$ROOT/pgdata" ] && [ -n "$(find "$ROOT/pgdata" -mindepth 1 -print -quit)" ]; then
    rm -rf -- "$ROOT/pgdata"
  fi
fi

RUNNER_DIR=${EMBYTG_RUNNER:-/opt/embytg-runner}
mkdir -p "$ROOT/config" "$ROOT/pipeline" "$ROOT/pgdata" "$ROOT/cache/varc" "$ROOT/cache/transcode" "$ROOT/cache/vfs" "$ROOT/mnt/embytg" "$RUNNER_DIR"
cp -a "$PACKAGE_DIR/config/." "$ROOT/config/" 2>/dev/null || true
for name in .env .token.json .apikey.json .bot_tokens.json compose.yaml config.json .tg_string .tg_string2 .tg_user.session api.sh rebind-emby.sh mount_preflight.sh; do
  [ ! -f "$PACKAGE_DIR/config/$name" ] || cp -a "$PACKAGE_DIR/config/$name" "$ROOT/$name"
done
cp -a "$PACKAGE_DIR/scripts/." "$ROOT/pipeline/" 2>/dev/null || true
cp -a "$PACKAGE_DIR/runner/." "$RUNNER_DIR/" 2>/dev/null || true

if [ -f "$PACKAGE_DIR/state/tg.db" ]; then
  cp -a "$PACKAGE_DIR/state/tg.db" "$ROOT/pipeline/tg.db"
fi
if [ -f "$PACKAGE_DIR/state/events.sqlite3" ]; then
  mkdir -p "$ROOT/pipeline/.landings"
  cp -a "$PACKAGE_DIR/state/events.sqlite3" "$ROOT/pipeline/.landings/events.sqlite3"
fi
if [ -d "$PACKAGE_DIR/runtime/pipeline" ]; then
  mkdir -p "$ROOT/pipeline"
  cp -a "$PACKAGE_DIR/runtime/pipeline/." "$ROOT/pipeline/"
fi
[ -f "$ROOT/.env" ] || die "missing runtime .env"
[ -f "$PACKAGE_DIR/runtime/compose.restore.yaml" ] || die "missing digest-pinned compose"
cp -a "$PACKAGE_DIR/runtime/compose.restore.yaml" "$ROOT/compose.restore.yaml"

docker compose -f "$ROOT/compose.restore.yaml" --env-file "$ROOT/.env" down >/dev/null 2>&1 || true
docker compose -f "$ROOT/compose.restore.yaml" --env-file "$ROOT/.env" up -d postgres
for attempt in $(seq 1 90); do
  docker exec teldrive-postgres pg_isready -U teldrive >/dev/null 2>&1 && break
  sleep 2
done
docker exec teldrive-postgres pg_isready -U teldrive >/dev/null 2>&1 || die "postgres did not become ready"
[ -f "$PACKAGE_DIR/teldrive/teldrive_dump.sql.gz" ] || die "missing teldrive dump"
gzip -dc "$PACKAGE_DIR/teldrive/teldrive_dump.sql.gz" | docker exec -i teldrive-postgres psql -U teldrive -d teldrive -v ON_ERROR_STOP=1 -q
docker compose -f "$ROOT/compose.restore.yaml" --env-file "$ROOT/.env" up -d teldrive

docker volume create embytg_embydata >/dev/null
if [ -d "$PACKAGE_DIR/emby" ]; then
  EMBY_VOLUME_MOUNT=$(docker volume inspect --format '{{.Mountpoint}}' embytg_embydata)
  [ -n "$EMBY_VOLUME_MOUNT" ] || die "cannot resolve Emby volume mountpoint"
  mkdir -p "$EMBY_VOLUME_MOUNT"
  cp -a "$PACKAGE_DIR/emby/." "$EMBY_VOLUME_MOUNT/"
fi
if [ -d "$PACKAGE_DIR/host/systemd" ]; then cp -a "$PACKAGE_DIR/host/systemd/." /etc/systemd/system/; systemctl daemon-reload; fi
if [ -f "$PACKAGE_DIR/host/bin/rclone" ]; then install -m 0755 "$PACKAGE_DIR/host/bin/rclone" /usr/bin/rclone; fi
if [ -d "$PACKAGE_DIR/host/cron" ]; then cp -a "$PACKAGE_DIR/host/cron/." /etc/cron.d/; chmod 0644 /etc/cron.d/embytg_* /etc/cron.d/p03_* 2>/dev/null || true; fi
if [ -f "$PACKAGE_DIR/host/nginx/vhost.conf" ]; then mkdir -p /www/server/panel/vhost/nginx; cp -a "$PACKAGE_DIR/host/nginx/vhost.conf" /www/server/panel/vhost/nginx/emby.xy4.de5.net.conf; fi
if [ -d "$PACKAGE_DIR/host/nginx/cert" ]; then mkdir -p /www/server/panel/vhost/cert; cp -a "$PACKAGE_DIR/host/nginx/cert/." /www/server/panel/vhost/cert/; fi

systemctl start embytg-mount.service 2>/dev/null || true
docker compose -f "$ROOT/compose.restore.yaml" --env-file "$ROOT/.env" up -d emby
if command -v nginx >/dev/null && nginx -t >/dev/null 2>&1; then systemctl reload nginx 2>/dev/null || true; fi
cp -a "$PACKAGE_DIR/restore/recovery_verify.py" "$ROOT/pipeline/recovery_verify.py" 2>/dev/null || true
python3 "$ROOT/pipeline/recovery_verify.py" --root "$ROOT" --compose "$ROOT/compose.restore.yaml" --json
