"""Read checks and measured track metadata for a specific mounted version."""
import hashlib
import json
import os
import time
from pathlib import Path

if __package__:
    from . import catalog, event_core as core, planning
else:
    import catalog
    import event_core as core
    import planning


def under(root, rel):
    base = Path(root).resolve(strict=True)
    path = (base / catalog.relative(rel)).resolve()
    if not path.is_relative_to(base):
        raise ValueError('Outside library')
    return path


def checksum(path):
    with path.open('rb') as stream:
        return hashlib.file_digest(stream, 'sha256').hexdigest()


def probe(path):
    import av
    with av.open(str(path), options={'protocol_whitelist': 'file'}) as container:
        video = next(stream for stream in container.streams.video if stream.width and stream.height)
        tracks = [dict(kind=stream.type, codec=stream.codec_context.name,
                       language=stream.metadata.get('language')) for stream in container.streams
                  if stream.type in ('video', 'subtitle', 'audio') and stream.codec_context]
        if not next(container.decode(video), None):
            raise ValueError('Missing decodable frame')
        transfer = int(video.codec_context.color_trc)
        return dict(width=video.width, height=video.height, codec=video.codec_context.name,
                    hdr={16: 'PQ', 18: 'HLG', 1: 'SDR'}.get(transfer), bitrate=container.bit_rate,
                    duration=(container.duration or 0) / av.time_base, tracks=tracks)


def samples(path, expected_size, block=65536):
    measured = {}
    length = min(expected_size, block)
    if length < 1:
        raise ValueError('Empty asset')
    with path.open('rb') as stream:
        stat = os.fstat(stream.fileno())
        if stat.st_size != expected_size:
            raise ValueError('Size mismatch')
        for label, offset in [('head', 0), ('middle', (expected_size - length) // 2), ('tail', expected_size - length)]:
            stream.seek(offset)
            chunk = stream.read(length)
            if len(chunk) != length:
                raise ValueError('Short read: ' + label)
            measured[label] = dict(offset=offset, length=length, sha256=hashlib.sha256(chunk).hexdigest())
        if stat != path.stat():
            if (stat.st_ino, stat.st_size, stat.st_mtime_ns) != signature(path):
                raise ValueError('Object changed during verification')
    return measured


def signature(path):
    stat = path.stat()
    return stat.st_ino, stat.st_size, stat.st_mtime_ns


def index_asset(con, episode_id, asset_id, rel, binding, now):
    episode = con.execute('select * from episode where id=?', (episode_id,)).fetchone()
    if not episode or any(episode[field] != binding.get(field) for field in ('tmdb', 'season', 'ep')):
        raise ValueError('Episode mismatch')
    if binding.get('rel') != rel or not binding.get('item') or not binding.get('media_source'):
        raise ValueError('Incomplete Emby mapping')
    occupied = con.execute('select asset_id from emby_binding where item=? and media_source=?',
                           (binding['item'], binding['media_source'])).fetchone()
    if occupied and occupied[0] != asset_id:
        raise ValueError('Media source already assigned')
    con.execute('insert into emby_binding values(?,?,?,?,?) on conflict(item,media_source) do update set '
                'rel=excluded.rel,seen_at=excluded.seen_at',
                (asset_id, binding['item'], binding['media_source'], rel, now))
    for check in ('identity', 'emby'):
        catalog.evidence(con, asset_id, rel, check, True, binding, now)


def inspect_file(con, root, episode_id, asset_id, rel, binding, now=None, storage_parts=None):
    row = con.execute("select asset.*,manifest from asset join asset_location on asset.id=asset_id "
                      "join episode_asset using(asset_id) where store='primary' and asset_id=? and rel=? "
                      "and episode_id=?", (asset_id, rel, episode_id)).fetchone()
    if not row:
        raise ValueError('Unknown version')
    check = 'manifest'
    try:
        path = under(root, rel)
        before = signature(path)
        if row['fingerprint'].startswith('sha256:'):
            if checksum(path) != row['fingerprint'][7:]:
                raise ValueError('File checksum mismatch')
        elif not storage_parts or storage_parts != json.loads(row['manifest'] or 'null'):
            raise ValueError('Storage manifest mismatch')
        check = 'head'
        measured = samples(path, row['size'])
        check = 'probe'
        metadata = probe(path)
        if metadata['duration'] <= 0 or signature(path) != before:
            raise ValueError('Invalid duration or changing file')
        if any(binding.get(field) != metadata[field] for field in ('width', 'height')):
            raise ValueError('Emby dimensions mismatch')
        check = 'emby'
        stamp = time.time() if now is None else now
        with core.atomic(con):
            index_asset(con, episode_id, asset_id, rel, binding, stamp)
            con.execute('update asset set width=?,height=?,codec=?,duration=?,hdr=?,bitrate=?,probed_at=? where id=?',
                        (metadata['width'], metadata['height'], metadata['codec'], metadata['duration'],
                         metadata['hdr'], metadata['bitrate'], stamp, asset_id))
            con.execute("delete from media_track where asset_id=? and external_rel is null", (asset_id,))
            for index, track in enumerate(metadata['tracks']):
                con.execute('insert into media_track values(?,?,?,?,?,null)',
                            (asset_id, index, track['kind'], track['codec'], track['language']))
            measured.update(manifest=dict(size=row['size'], signature=before), probe=metadata)
            for name, detail in measured.items():
                catalog.evidence(con, asset_id, rel, name, True, detail, stamp)
        return metadata
    except (OSError, ValueError, StopIteration, RuntimeError) as error:
        catalog.evidence(con, asset_id, rel, check, False, {'error': type(error).__name__},
                         time.time() if now is None else now)
        return None


def policy_failures(con, task, now):
    if task['op'] == 'rename':
        return []
    info = planning.info(con, task['episode_id'])
    policy = json.loads(info['policy'])
    version = next((row for row in catalog.versions(con, task['episode_id']) if row['store'] == 'primary'
                    and row['id'] == task['asset_id'] and row['rel'] == task['target_rel']), None)
    if not version:
        return ['location']
    candidate = con.execute('select metadata,matched from source_candidate where id=?', (task['candidate_id'],)).fetchone()
    if not candidate or candidate['matched'] <= 0:
        return ['candidate']
    expected = json.loads(candidate['metadata'])
    failures = []
    if catalog.rank(version) < catalog.rank(expected):
        failures.append('resolution')
    if expected.get('duration') and abs((version['duration'] or 0) - expected['duration']) > max(5, expected['duration'] * 0.05):
        failures.append('duration')
    score = planning.score(planning.track_info(con, version), policy)
    if score < 0:
        failures.append('policy')
    if task['op'] == 'upgrade':
        original = json.loads(core.events_of(con, task['task_key'])[0]['detail'])['context']['old_rel']
        previous = [row for row in catalog.available(con, task['episode_id'], now) if row['id'] != task['asset_id']]
        if not any(row['rel'] == original for row in previous):
            failures.append('previous_version')
        if any(catalog.rank(row) > catalog.rank(version) for row in previous):
            failures.append('resolution_regression')
        if any(planning.score(planning.track_info(con, row), policy) >= score for row in previous):
            failures.append('no_gain')
    return failures


def advance(con, now, grace=None):
    grace = core.CLOSE_GRACE_SEC if grace is None else grace
    result = dict(indexed=0, verified=0, closed=0)
    with core.atomic(con):
        tasks = con.execute("select task.*,operation.asset_id,operation.episode_id,operation.candidate_id from task join operation using(task_key) "
                            "where state in ('uploaded','indexed','verified') and asset_id is not null and not exists "
                            "(select 1 from task_run where task_run.task_key=task.task_key and released_at is null)").fetchall()
        for task in tasks:
            key = task['task_key']
            since = con.execute("select max(ts) from task_event where task_key=? and to_state='uploaded'", (key,)).fetchone()[0]
            state = task['state']
            if state == 'verified':
                if now - task['updated_at'] < grace:
                    continue
                since = max(since, task['updated_at'] + grace)
            missing = catalog.missing_checks(con, task['asset_id'], task['target_rel'], now, since)
            if 'identity' in missing or 'emby' in missing:
                continue
            detail = dict(asset_id=task['asset_id'], rel=task['target_rel'])
            if state == 'uploaded':
                result['indexed'] += core.emit(con, key, 'indexed', actor='verification', detail=detail, now=now)
                state = 'indexed'
            if set(missing) - {'issue'}:
                continue
            failures = policy_failures(con, task, now)
            if failures:
                con.execute("insert into issue(asset_id,kind,opened_at,last_seen,detail) values(?,'quality',?,?,?) "
                            "on conflict(asset_id,kind) where resolved_at is null do update set "
                            "last_seen=excluded.last_seen,detail=excluded.detail",
                            (task['asset_id'], now, now, catalog.encode(dict(task=key, failures=failures))))
                continue
            con.execute("update issue set resolved_at=? where asset_id=? and kind='quality' and resolved_at is null "
                        "and json_extract(detail,'$.task')=?", (now, task['asset_id'], key))
            if missing and catalog.missing_checks(con, task['asset_id'], task['target_rel'], now, since):
                continue
            target = 'verified' if state == 'indexed' else 'closed'
            result[target] += core.emit(con, key, target, actor='verification', detail=detail, now=now)
    return result
