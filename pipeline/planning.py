"""Candidate inventory, demand and deterministic version planning."""
import difflib
import json
import re
import unicodedata

if __package__:
    from . import catalog, event_core as core, workflow
else:
    import catalog
    import event_core as core
    import workflow


def normalized(title):
    return re.sub(r'[\W_]+', '', unicodedata.normalize('NFKC', title or '').casefold())


def info(con, episode_id):
    row = con.execute('select episode.*,series.title series,series.lib,goal.quality,goal.locked,goal.priority,'
                      'goal.policy,goal.retry_at from episode join series using(tmdb) '
                      'join episode_goal goal on goal.episode_id=episode.id where episode.id=?', (episode_id,)).fetchone()
    if not row:
        raise ValueError('Unknown episode')
    return dict(row)


def observe(con, episode_id, source, entry, data, now):
    episode = info(con, episode_id)
    fields = ('series title tmdb season ep ordering episode_tmdb width height duration size codec hdr bitrate '
              'audio subtitles sha256 target_rel unavailable').split()
    metadata = {field: data[field] for field in fields if field in data}
    if not source or not entry or int(data['size']) <= 0:
        raise ValueError('Invalid source entry')
    if data.get('sha256') and not re.fullmatch('[a-f0-9]{64}', data['sha256']):
        raise ValueError('Invalid candidate SHA-256')
    if data.get('duration') is not None:
        metadata['duration'] = float(data['duration'])
    metadata['target_rel'] = catalog.relative(data['target_rel'])
    for field in ('audio', 'subtitles'):
        metadata[field] = sorted(set(data.get(field, [])))
    conflicts = [field for field in ('tmdb', 'season', 'ep', 'ordering') if
                 episode[field] != data.get(field, 'aired' if field == 'ordering' else None)]
    if episode['episode_tmdb'] and data.get('episode_tmdb') != episode['episode_tmdb']:
        conflicts.append('episode_tmdb')
    for field in ('series', 'title'):
        if episode[field] and normalized(episode[field]) != normalized(data.get(field)):
            conflicts.append(field)
    durations = [version['duration'] for version in catalog.versions(con, episode_id) if version['duration']]
    if durations and not any(abs(duration - float(data.get('duration') or 0)) <= max(5, duration * 0.05)
                             for duration in durations):
        conflicts.append('duration')
    if episode['special']:
        conflicts.append('special')
    evidence = dict(conflicts=conflicts, similarity=round(difflib.SequenceMatcher(
        None, normalized(episode['series']), normalized(data.get('series'))).ratio(), 3))
    fingerprint = catalog.digest({field: value for field, value in metadata.items() if field != 'unavailable'})
    identifier = catalog.digest(episode_id, source, entry, fingerprint)
    with core.atomic(con):
        previous = con.execute('select unavailable from source_candidate where id=?', (identifier,)).fetchone()
        con.execute("update source_candidate set unavailable='replaced' where source=? and entry=? and id<>? "
                    "and episode_id=?", (source, entry, identifier, episode_id))
        con.execute('insert into source_candidate values(?,?,?,?,?,?,?,?,?,?,?,0) on conflict(id) do update set '
                    'last_seen=excluded.last_seen,unavailable=excluded.unavailable,metadata=excluded.metadata,'
                    'matched=case when evidence=excluded.evidence then matched else excluded.matched end,'
                    'evidence=excluded.evidence',
                    (identifier, episode_id, source, entry, fingerprint, catalog.encode(metadata),
                     catalog.encode(evidence), not conflicts, now, now, data.get('unavailable')))
        if not previous or previous[0] != data.get('unavailable'):
            con.execute('update episode_goal set retry_at=0,reason=null where episode_id=?', (episode_id,))
    return identifier


def review(con, candidate_id, approve, reason, now):
    row = con.execute('select * from source_candidate where id=?', (candidate_id,)).fetchone()
    if not row or not reason.strip():
        raise ValueError('Review requires a candidate and reason')
    with core.atomic(con):
        con.execute('update source_candidate set matched=? where id=?', (2 if approve else -1, candidate_id))
        detail = catalog.encode(dict(candidate=candidate_id, approved=approve, reason=reason))
        con.execute('insert into catalog_event(episode_id,action,ts,detail) values(?,?,?,?)',
                    (row['episode_id'], 'review', now, detail))
        con.execute('update episode_goal set retry_at=0,reason=null where episode_id=?', (row['episode_id'],))


def score(data, policy):
    quality = catalog.rank(data)
    if quality < 0 or any(policy.get(field) and str(data.get(field) or '').casefold() not in
                          {value.casefold() for value in policy[field]} for field in ('codec', 'hdr')):
        return -1
    for field in ('audio', 'subtitles'):
        if not set(policy.get(field, [])).issubset(data.get(field, [])):
            return -1
    bitrate = int(data.get('bitrate') or 0)
    if bitrate < policy.get('min_bitrate', 0):
        return -1
    return quality * 100 + min(80, bitrate // 500000) + int(bool(data.get('codec')))


def track_info(con, version):
    tracks = list(con.execute('select * from media_track where asset_id=?', (version['id'],)))
    return dict(version, audio=[track['language'] for track in tracks if track['kind'] == 'audio'],
                subtitles=[track['language'] for track in tracks if track['kind'] == 'subtitle'])


def plan(con, episode_id, now, publish=False):
    episode = info(con, episode_id)
    policy = json.loads(episode['policy'])
    result = dict(episode_id=episode_id, goal=episode['quality'])
    if episode['locked'] or episode['retry_at'] > now:
        return dict(result, status='locked' if episode['locked'] else 'cooldown')
    current = [track_info(con, version) for version in catalog.available(con, episode_id, now)]
    known = catalog.versions(con, episode_id)
    if not current and known:
        return dict(result, status='review', reason='unverified_inventory')
    if not current and (episode['aired_at'] is None or episode['aired_at'] > now):
        return dict(result, status='await_airdate')
    best = max(current, key=lambda version: (score(version, policy), version['id']), default=None)
    threshold = score(best, policy) if best else -1
    if threshold >= catalog.TIERS.index(episode['quality']) * 100:
        return dict(result, status='satisfied')
    candidates = []
    conflict = False
    for row in con.execute('select * from source_candidate where episode_id=? and unavailable is null '
                           'and retry_at<=? and last_seen>=?', (episode_id, now, now - 7 * 86400)):
        if row['matched'] <= 0:
            conflict |= row['matched'] == 0
            continue
        data = json.loads(row['metadata'])
        rating = score(data, policy)
        if best and catalog.rank(data) < max(map(catalog.rank, current)):
            continue
        if rating <= threshold or any(version['rel'] == data['target_rel'] for version in known):
            continue
        if con.execute('select 1 from asset_location where rel=?', (data['target_rel'],)).fetchone():
            conflict = True
            continue
        candidates.append((rating, -int(data['size']), row['id'], row, data))
    if not candidates:
        status = 'review' if conflict else 'no_better' if current else 'waiting_source'
        if publish and not conflict:
            con.execute('update episode_goal set retry_at=?,reason=? where episode_id=?',
                        (now + 86400, status, episode_id))
        return dict(result, status=status)
    rating, _, candidate_id, candidate, data = max(candidates)
    lane = 'upgrade' if best else 'fill'
    if not best and not con.execute('select 1 from episode join episode_asset on episode.id=episode_id '
                                     'where tmdb=?', (episode['tmdb'],)).fetchone():
        lane = 'new'
    item = {field: episode[field] for field in ('series', 'lib', 'tmdb', 'season', 'ep')}
    item.update(lane=lane, target_rel=data['target_rel'], target_quality=catalog.TIERS[catalog.rank(data)],
                candidate_id=candidate_id, size=int(data['size']), source_label=candidate['source'],
                policy_version=catalog.digest(policy, episode['quality']), current_rel=best['rel'] if best else None)
    key = workflow.identity(lane, item)
    item['operation_id'] = catalog.digest(key)
    result.update(status='ready', item=item, task_key=key, score=rating)
    if publish:
        with core.atomic(con):
            workflow.rollout.require(con, item['tmdb'], 'platform', now)
            existing = con.execute("select state,task_key from task where tmdb=? and season=? and ep=? "
                                   "and (state not in ('closed','failed','cancelled','discovered') or task_key=? "
                                   "or (state='discovered' and exists(select 1 from operation "
                                   "where operation.task_key=task.task_key)))",
                                   (item['tmdb'], item['season'], item['ep'], key)).fetchone()
            if existing:
                return dict(result, status=existing['state'], task_key=existing['task_key'])
            workflow.discover(con, lane, item, now, 'planner')
            con.execute('insert into operation(task_key,operation_id,episode_id,candidate_id,policy_version) '
                        'values(?,?,?,?,?)', (key, item['operation_id'], episode_id, candidate_id, item['policy_version']))
    return result


def calendar(con, profile, now, window=0):
    rows = con.execute("select episode.*,series.title series,progress.position,progress.finished,progress.updated_at "
                       "from subscription join series using(tmdb) join episode using(tmdb) left join watch_progress progress "
                       "on progress.profile=subscription.profile and progress.episode_id=episode.id "
                       "where subscription.profile=? and ordering='aired' order by tmdb,season,ep", (profile,))
    output = []
    selected = set()
    for row in rows:
        aired = row['aired_at'] is not None and row['aired_at'] + window <= now
        ready = bool(catalog.available(con, row['id'], now))
        upcoming = not row['special'] and not row['finished'] and row['tmdb'] not in selected
        if upcoming:
            selected.add(row['tmdb'])
        output.append(dict(row, aired=aired, ready=ready, next_episode=upcoming,
                           missing=aired and not ready and not row['special']))
    return output


def demand(con, now):
    priorities = {}
    for profile, in con.execute('select distinct profile from subscription'):
        for row in calendar(con, profile, now):
            priority = 300 if row['next_episode'] and row['missing'] else 150 if row['missing'] else 40
            priorities[row['id']] = max(priorities.get(row['id'], 0), priority)
    for identifier, in con.execute('select distinct episode_id from media_request'):
        priorities[identifier] = 400
    return priorities
