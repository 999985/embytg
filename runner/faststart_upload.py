#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""Safe MP4 faststart preparation shared by direct pc_upload callers.

Only MP4/MOV/M4V files with a tail moov atom are repacked. The original source
is returned for MKV, unknown layouts, insufficient disk space, a busy lock, or
any conversion/hash failure. Optimized files live in a temporary directory and
are removed when the context exits.
"""
from contextlib import contextmanager
import fcntl
import hashlib
import os
import shutil
import subprocess
import sys
import tempfile

VIDEO_EXTS = (".mp4", ".mov", ".m4v")
LOCK_PATH = "/run/lock/embytg-faststart.lock"


def mp4_layout(path):
    if os.path.splitext(str(path))[1].lower() not in VIDEO_EXTS:
        return "other"
    try:
        with open(path, "rb", buffering=0) as stream:
            end = os.fstat(stream.fileno()).st_size
            offset = 0
            first = None
            for _ in range(128):
                stream.seek(offset)
                header = stream.read(16)
                if len(header) < 8:
                    break
                size = int.from_bytes(header[:4], "big")
                kind = header[4:8]
                minimum = 8
                if size == 1:
                    minimum = 16
                    size = int.from_bytes(header[8:16], "big")
                elif size == 0:
                    size = end - offset
                if size < minimum or size > end - offset:
                    break
                if kind in (b"mdat", b"moov") and size > minimum:
                    if first and first != kind:
                        return "faststart" if first == b"moov" else "tail_moov"
                    first = kind
                offset += size
    except OSError:
        return "unknown"
    return "unknown"


def _manifest_has_parts(src):
    manifest_dir = os.getenv("TG_MANIFEST_DIR")
    if not manifest_dir:
        return False
    base = os.path.splitext(os.path.basename(src))[0]
    path = os.path.join(manifest_dir, base + ".json")
    try:
        with open(path, encoding="utf-8") as stream:
            previous = json_load(stream)
    except (OSError, ValueError):
        return False
    return bool(previous.get("parts") or previous.get("resume_sparse")) if isinstance(previous, dict) else False


def json_load(stream):
    import json
    return json.load(stream)


def _streamhash(path):
    proc = subprocess.run(
        ["ffmpeg", "-nostdin", "-v", "error", "-xerror", "-i", str(path),
         "-map", "0", "-c", "copy", "-f", "streamhash", "-hash", "sha256", "-"],
        check=True, capture_output=True, timeout=120,
    )
    return proc.stdout


def _convert(src, temp_dir):
    size = os.stat(src).st_size
    reserve = max(8, int(os.getenv("DISK_HEADROOM_GB", "15"))) << 30
    if shutil.disk_usage(os.path.dirname(src) or ".").free < size + reserve:
        return None
    try:
        lock = open(LOCK_PATH, "a+")
    except OSError:
        return None
    try:
        try:
            fcntl.flock(lock.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            return None
        output = os.path.join(temp_dir, "candidate" + os.path.splitext(src)[1].lower())
        try:
            subprocess.run(
                ["ionice", "-c3", "nice", "-n", "15", "qt-faststart", src, output],
                check=True, capture_output=True, timeout=120,
            )
            if os.stat(output).st_size != size or mp4_layout(output) != "faststart":
                return None
            original_hash = _streamhash(src)
            optimized_hash = _streamhash(output)
            if not original_hash or original_hash != optimized_hash:
                return None
            if shutil.disk_usage(os.path.dirname(src) or ".").free < reserve:
                return None
            # Keep the original basename because pc_upload derives its manifest
            # path from the source basename. The unique TemporaryDirectory keeps
            # concurrent conversions isolated without changing manifest semantics.
            optimized = os.path.join(temp_dir, os.path.basename(src))
            os.replace(output, optimized)
            return optimized
        except (OSError, subprocess.SubprocessError):
            return None
    finally:
        try:
            fcntl.flock(lock.fileno(), fcntl.LOCK_UN)
        except OSError:
            pass
        lock.close()


@contextmanager
def optimized_source(src):
    src = os.fspath(src)
    if mp4_layout(src) != "tail_moov" or _manifest_has_parts(src):
        yield src
        return
    temp_parent = os.path.dirname(src) or "."
    try:
        with tempfile.TemporaryDirectory(prefix=".faststart-", dir=temp_parent) as temp_dir:
            optimized = _convert(src, temp_dir)
            yield optimized or src
    except (OSError, ValueError, subprocess.SubprocessError) as error:
        print("faststart skipped: %s" % str(error)[:200], file=sys.stderr, flush=True)
        yield src


def run_pc_upload(command, src, **kwargs):
    """Run pc_upload with a temporary faststart source when safe."""
    src = os.fspath(src)
    with optimized_source(src) as optimized:
        cmd = [optimized if item == src else item for item in command]
        return subprocess.run(cmd, **kwargs)
