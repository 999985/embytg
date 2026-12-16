"""Fetch and reassemble a chunked recovery archive from R2."""
import argparse
import hashlib
import json
import urllib.error
import urllib.request
from pathlib import Path


def api(config, key):
    base = "https://api.cloudflare.com/client/v4/accounts/%s/r2/buckets/%s/objects/%s" % (
        config["account_id"], config["bucket"], key)
    request = urllib.request.Request(base, headers={"Authorization": "Bearer " + config["api_key"]})
    try:
        with urllib.request.urlopen(request, timeout=180) as response:
            return response.read()
    except urllib.error.HTTPError as error:
        raise RuntimeError("R2 download failed for %s: %s" % (key, error.code)) from error


def fetch(config_path, output, generation="recovery-latest.tar.gz"):
    config = json.loads(Path(config_path).read_text(encoding="utf-8"))
    manifest = json.loads(api(config, "recovery-manifest.json"))
    parts = (manifest.get("objects") or {}).get(generation)
    if not parts:
        raise RuntimeError("generation is absent: %s" % generation)
    digest = hashlib.sha256()
    output = Path(output)
    temporary = output.with_suffix(output.suffix + ".part")
    with temporary.open("wb") as stream:
        for item in sorted(parts, key=lambda value: value["index"]):
            payload = api(config, item["key"])
            if len(payload) != item["size"] or hashlib.sha256(payload).hexdigest() != item["sha256"]:
                raise RuntimeError("chunk checksum mismatch: %s" % item["key"])
            digest.update(payload)
            stream.write(payload)
    archive = (manifest.get("archives") or {}).get(generation) or {}
    if digest.hexdigest() != archive.get("sha256"):
        temporary.unlink(missing_ok=True)
        raise RuntimeError("reassembled archive checksum mismatch")
    temporary.replace(output)
    return {"output": str(output), "size": output.stat().st_size, "sha256": digest.hexdigest(),
            "generation": generation, "chunks": len(parts)}


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--credentials", required=True)
    parser.add_argument("--output", required=True)
    parser.add_argument("--generation", default="recovery-latest.tar.gz")
    args = parser.parse_args()
    print(json.dumps(fetch(args.credentials, args.output, args.generation), ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
