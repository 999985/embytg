#!/usr/bin/env python3
"""Remove Emby records whose media file is confirmed absent.

The storage remains the source of truth.  This tool only deletes metadata for
video items that are absent from ``resource_state`` and also fail two direct
filesystem checks.  Large divergence aborts so a transient rclone failure
cannot turn into a library-wide prune.
"""

import argparse
import json
import os
import sqlite3
import time
import urllib.parse
from pathlib import Path


VIDEO_EXTENSIONS = {'.mp4', '.mkv', '.avi', '.m4v', '.ts', '.mov'}
DEFAULT_DATABASE = '/opt/embytg/pipeline/tg.db'
DEFAULT_MOUNT = '/opt/embytg/mnt/embytg'


def plan(ledger, inventory):
    """Return stale video rows while preserving an unfinished path migration."""
    ledger_names = {}
    for rel in ledger:
        ledger_names.setdefault(Path(rel).name.casefold(), []).append(rel)
    candidates = []
    for rel, item in inventory.items():
        if rel in ledger or Path(rel).suffix.lower() not in VIDEO_EXTENSIONS:
            continue
        replacements = ledger_names.get(Path(rel).name.casefold()) or []
        if replacements and not any(replacement in inventory for replacement in replacements):
            continue
        candidates.append((rel, item))
    return sorted(candidates)


def guard_count(count, inventory_size, limit=100, max_ratio=0.2):
    """Reject divergence that is too large to be routine stale metadata."""
    if count > limit:
        raise ValueError(f'candidate count {count} exceeds automatic limit {limit}')
    if inventory_size and count / inventory_size > max_ratio:
        raise ValueError(
            f'candidate ratio {count}/{inventory_size} exceeds {max_ratio:.0%}'
        )


def _stable_missing(host_path):
    for attempt in range(2):
        try:
            os.stat(host_path)
            return False
        except FileNotFoundError:
            if attempt == 0:
                time.sleep(.25)
        except OSError:
            return False
    return True


def _health_snapshot(database):
    """Materialize a completed compare run after metadata cleanup."""
    import catalog_admin
    import catalog_health

    with catalog_health.LOCK:
        if database in catalog_health.ACTIVE:
            return None
        with catalog_admin.journal(database) as journal:
            catalog_health.prepare(journal)
            if journal.execute(
                """select 1 from health_runs
                   where action='compare' and finished is null
                   and started>unixepoch()-600 limit 1"""
            ).fetchone():
                return None
            number = journal.execute(
                """insert into health_runs(action,started,finished,total,done,failed,status)
                   values('compare',unixepoch(),null,0,0,0,'执行中')"""
            ).lastrowid
        catalog_health.ACTIVE.add(database)
    try:
        catalog_health.run(database, number, [])
    finally:
        catalog_health.ACTIVE.discard(database)
    return number


def run(database=DEFAULT_DATABASE, mount=DEFAULT_MOUNT, apply=False,
        limit=100, max_ratio=.2):
    if not os.path.ismount(mount):
        raise RuntimeError(f'storage mount is unavailable: {mount}')

    import emby_reconcile
    import emby_scan

    with sqlite3.connect(f'file:{database}?mode=ro', uri=True, timeout=10) as connection:
        ledger = {
            row[0]: str(row[1] or '')
            for row in connection.execute('select rel,emby_item from resource_state')
        }

    inventory = {
        emby_reconcile.rel_of(path): str(item)
        for path, item in emby_reconcile.emby_items().items()
        if path.startswith(('/mnt/embytg/', '/opt/embytg/mnt/embytg/')) and item
    }
    candidates = plan(ledger, inventory)
    guard_count(len(candidates), len(inventory), limit=limit, max_ratio=max_ratio)

    confirmed = []
    for rel, item in candidates:
        host_path = emby_scan.to_host_path(rel)
        if _stable_missing(host_path):
            confirmed.append((rel, item))

    result = {
        'mode': 'apply' if apply else 'dry-run',
        'inventory': len(inventory),
        'ledger': len(ledger),
        'candidates': len(candidates),
        'confirmed_missing': len(confirmed),
        'deleted': 0,
        'failed': [],
    }
    if not apply:
        result['items'] = [rel for rel, _item in confirmed]
        return result

    for rel, item in confirmed:
        try:
            emby_scan._req(
                '/Items/' + urllib.parse.quote(item, safe=''),
                'DELETE',
                timeout=60,
            )
            query = urllib.parse.urlencode({'Ids': item, 'Fields': 'Path'})
            remaining = (emby_scan._req('/Items?' + query, timeout=30) or {}).get('Items') or []
            if remaining:
                raise RuntimeError('Emby item still exists after delete')
            result['deleted'] += 1
        except Exception as error:  # noqa: BLE001 - continue auditing other rows
            result['failed'].append({'rel': rel, 'error': type(error).__name__})

    result['health_run'] = _health_snapshot(database)
    return result


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--database', default=DEFAULT_DATABASE)
    parser.add_argument('--mount', default=DEFAULT_MOUNT)
    parser.add_argument('--limit', type=int, default=100)
    parser.add_argument('--max-ratio', type=float, default=.2)
    parser.add_argument('--apply', action='store_true')
    arguments = parser.parse_args()
    result = run(
        database=arguments.database,
        mount=arguments.mount,
        apply=arguments.apply,
        limit=max(1, arguments.limit),
        max_ratio=max(0, min(1, arguments.max_ratio)),
    )
    print(json.dumps(result, ensure_ascii=False, sort_keys=True))
    return 1 if result['failed'] else 0


if __name__ == '__main__':
    raise SystemExit(main())
