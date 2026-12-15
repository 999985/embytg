#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""Prune a successfully finished job from the one-shot fill/upgrade queue.

Only a real, fully verified finish calls this module.  A queue becomes empty
only after every fill episode / upgrade episode has actually succeeded, so a
temporary source failure can never be mistaken for "lane complete".
"""
import contextlib
import fcntl
import json
import os
import time

HERE = os.path.dirname(os.path.abspath(__file__))
QUEUE_FILES = {
    "fill": os.path.join(HERE, ".gha_queue_fill.json"),
    "upgrade": os.path.join(HERE, ".gha_queue_upgrade.json"),
}
DONE_FILES = {
    lane: os.path.join(HERE, ".gha_lane_done_%s" % lane)
    for lane in QUEUE_FILES
}
LOCK = os.path.join(HERE, ".gha_lane_queue.lock")
FILL_INPUT = os.path.join(HERE, ".autoingest_queue.json")


def _queue_lane(lane):
    lane = str(lane)
    if lane == "upgrade2":
        return "upgrade"
    if lane in ("new2", "new3", "new4", "new5"):
        return "new"
    return lane


@contextlib.contextmanager
def queue_lock():
    fd = os.open(LOCK, os.O_CREAT | os.O_RDWR, 0o600)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX)
        yield
    finally:
        try:
            fcntl.flock(fd, fcntl.LOCK_UN)
        finally:
            os.close(fd)


def is_done(lane):
    lane = _queue_lane(lane)
    if lane not in DONE_FILES or not os.path.exists(DONE_FILES[lane]):
        return False
    try:
        with open(QUEUE_FILES[lane], encoding="utf-8") as stream:
            data = json.load(stream)
        return isinstance(data, dict) and data.get("items") == []
    except (OSError, ValueError):
        return False


def mark_done(lane, reason, run_id=""):
    lane = _queue_lane(lane)
    if lane not in DONE_FILES:
        return False
    path = DONE_FILES[lane]
    if os.path.exists(path):
        return True
    tmp = path + ".tmp.%d" % os.getpid()
    with open(tmp, "w", encoding="utf-8") as fh:
        json.dump({"lane": lane, "reason": reason, "run_id": run_id,
                   "ts": int(time.time())}, fh, ensure_ascii=False)
    os.chmod(tmp, 0o600)
    os.replace(tmp, path)
    return True


def write_queue(path, data, mode=0o600):
    tmp = path + ".tmp.%d" % os.getpid()
    with open(tmp, "w", encoding="utf-8") as fh:
        json.dump(data, fh, ensure_ascii=False, indent=1)
    os.chmod(tmp, mode)
    os.replace(tmp, path)


def prune_job(job):
    lane = _queue_lane(job.get("queue_lane") or job.get("lane") or "")
    path = QUEUE_FILES.get(lane)
    if not path or not os.path.exists(path):
        return None
    tmdb = str(job.get("tmdb") or "")
    # 2026-11-27：Season 00（番外/特辑）合法，不能因 season==0 就跳过清理，
    # 否则这类条目收尾后仍留在队列里被反复领取、反复上传。
    if not tmdb or job.get("season") is None or job.get("ep") is None:
        return None
    season = int(job.get("season") or 0)
    ep = int(job.get("ep") or 0)
    if not ep:
        return None

    with queue_lock():
        with open(path, encoding="utf-8") as fh:
            data = json.load(fh)
        items = data.get("items") or []
        before = len(items)
        kept = []
        changed = False
        for item in items:
            if str(item.get("tmdb") or "") != tmdb:
                kept.append(item)
                continue
            if int(item.get("season") or 0) != season:
                kept.append(item)
                continue
            if lane == "upgrade":
                if int(item.get("ep") or 0) == ep:
                    changed = True
                    continue
                kept.append(item)
                continue
            missing = [int(x) for x in (item.get("missing") or [])]
            pruned = [x for x in missing if x != ep]
            if pruned != missing:
                changed = True
            missing = pruned
            if missing:
                kept.append({**item, "missing": missing})
        remaining = len(kept)
        if changed or remaining != before:
            data["items"] = kept
            data["pruned_at"] = time.strftime("%F %T")
            write_queue(path, data)
            if lane == "fill":
                _prune_input(ep, season, tmdb)
        if remaining == 0:
            mark_done(lane, "queue_empty_after_finish",
                      str(job.get("run_id") or ""))
        return {"lane": lane, "before": before, "remaining": remaining}


def _prune_input(ep, season, tmdb):
    try:
        with open(FILL_INPUT, encoding="utf-8") as stream:
            data = json.load(stream)
        mode = os.stat(FILL_INPUT).st_mode & 0o777
    except (OSError, ValueError):
        return
    kept = []
    for item in data.get("items") or []:
        if str(item.get("tmdb") or "") != tmdb or int(item.get("season") or 0) != season:
            kept.append(item)
            continue
        missing = [int(number) for number in item.get("missing") or [] if int(number) != ep]
        if missing:
            kept.append({**item, "missing": missing,
                         "total_missing": min(int(item.get("total_missing") or len(missing)), len(missing))})
    data["items"] = kept
    write_queue(FILL_INPUT, data, mode)
