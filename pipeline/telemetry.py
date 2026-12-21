"""Anonymous playback measurements grouped by calendar day and playback path."""
import collections
import datetime
import math
import statistics

if __package__:
    from . import catalog
else:
    import catalog

LOCAL = datetime.timezone(datetime.timedelta(hours=8))
METRICS = ('first_frame', 'ttfb', 'seek', 'stalls')


def local_date(timestamp):
    return datetime.datetime.fromtimestamp(timestamp, LOCAL).date().isoformat()


def distribution(measures):
    values = sorted(measures)
    result = dict(samples=len(values), p50=statistics.median(values) if values else None)
    for percentile in (90, 95):
        index = math.ceil(len(values) * percentile / 100) - 1
        result['p' + str(percentile)] = values[index] if values else None
    return result


def probes(con, samples, clients):
    groups = collections.defaultdict(list)
    for stamp, tier, code, ttfb, speed in samples:
        groups[local_date(stamp), tier].append((code, ttfb, speed))
    daily = []
    for (day, tier), rows in sorted(groups.items()):
        good = [row for row in rows if row[0] in (200, 206)]
        times = distribution(row[1] for row in good if row[1] is not None)
        speeds = distribution(row[2] * 8 / 1000000 for row in good if row[2] is not None)
        detail = dict(failed=len(rows)-len(good), source='playback.sqlite', ttfb_p95=times['p95'],
                      range_ok=sum(row[0] == 206 for row in good))
        con.execute('insert or replace into probe_daily values(?,?,?,?,?,?,?,?)',
                    (day, tier, len(rows), times['p50'], times['p90'], speeds['p50'], speeds['p90'], catalog.encode(detail)))
        daily.append(dict(day=day, tier=tier, attempts=len(rows), ttfb=times, mbps=speeds, **detail))
    counts = collections.Counter()
    successful = set()
    failures = set()
    for stamp, family, mode, active in clients:
        if family == 'error':
            failures.add(stamp)
            continue
        successful.add(stamp)
        if active:
            counts[family,mode] += active
    return dict(probe_days=len({day for day,tier in groups}), probe_daily=daily,
                client_polls=len(successful), poll_failures=len(failures), active_samples=sum(counts.values()),
                observations=[dict(device=family,mode=mode,samples=count) for (family,mode), count in counts.items()])


def record(con, data, origin='client'):
    timestamp = float(data['ts'])
    day = local_date(timestamp)
    if not data['id']:
        raise ValueError('Missing playback event identity')
    event_id = origin + ':' + catalog.digest(data['id'])
    if origin == 'emby' and data.get('item'):
        con.execute('create table if not exists playback_item_map('
                    'digest text primary key, emby_item text not null, last_seen real not null)')
        con.execute('insert into playback_item_map(digest,emby_item,last_seen) values(?,?,?) '
                    'on conflict(digest) do update set emby_item=excluded.emby_item,last_seen=excluded.last_seen',
                    (catalog.digest(data['item']), str(data['item']), timestamp))
    metrics = [data.get(field) for field in METRICS]
    for value in [*metrics, data.get('seconds')]:
        if value is not None and (not math.isfinite(value) or value < 0):
            raise ValueError('Invalid playback metric')
    fields = {'device': ('tv', 'mobile', 'desktop'), 'mode': ('direct', 'transcode', 'remux'),
              'network': ('lan', 'wan', 'cellular'), 'cache': ('cold', 'warm')}
    dimensions = [data[field] if data.get(field) in allowed else 'unknown' for field, allowed in fields.items()]
    return con.execute('insert or ignore into playback_event values(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)',
                       (event_id, day, timestamp, catalog.digest(data['item']) if data.get('item') else None,
                        *dimensions, *metrics, data.get('failed'), data.get('seconds'), data.get('subtitle_transcode'))).rowcount


def aggregate(con, day, now):
    counts = con.execute('select count(*),count(distinct item),sum(seconds)/60.0,count(seconds),count(item) '
                         'from playback_event where day=?', (day,)).fetchone()
    detail = catalog.encode(dict(updated_at=now, duration_samples=counts[3], item_samples=counts[4]))
    con.execute('insert into playback_daily values(?,?,?,?,?) on conflict(day) do update set plays=excluded.plays,'
                'uniques=excluded.uniques,minutes=excluded.minutes,detail=excluded.detail',
                (day, counts[0], counts[1] if counts[4] else None, counts[2], detail))
    return counts[0]


def summary(con, start, end):
    groups = collections.defaultdict(list)
    for row in con.execute('select * from playback_event where day between ? and ? order by day,id', (start, end)):
        groups[row['id'].split(':')[0], row['device'], row['mode'], row['network'], row['cache']].append(row)
    results = []
    for (source, device, mode, network, cache), rows in groups.items():
        known = [row['failed'] for row in rows if row['failed'] is not None]
        result = dict(source=source, device=device, mode=mode, network=network, cache=cache, plays=len(rows),
                      failure_rate=sum(known) / len(known) if known else None,
                      subtitle_transcodes=sum(row['subtitle_transcode'] or 0 for row in rows))
        for metric in METRICS:
            result[metric] = distribution(row[metric] for row in rows if row[metric] is not None)
        results.append(result)
    return results


def activity(con, now, fetch):
    midnight = datetime.datetime.fromtimestamp(now, LOCAL).replace(hour=0, minute=0, second=0, microsecond=0)
    start = midnight - datetime.timedelta(days=1)
    offset = 0
    events = []
    while True:
        page = fetch(dict(startIndex=offset, limit=200, minDate=start.isoformat(),
                          maxDate=datetime.datetime.fromtimestamp(now, LOCAL).isoformat(),
                          hasUserId='true', types='VideoPlayback'))
        items = page['Items']
        for item in items:
            # Emby may ignore the `types` query and return authentication or
            # other activity entries. Count only actual video playback rows.
            if item.get('Type') != 'playback.start':
                continue
            stamp = datetime.datetime.fromisoformat(item['Date'].replace('Z', '+00:00'))
            if stamp.tzinfo is None:
                raise ValueError('Missing playback timezone')
            if start <= stamp and stamp.timestamp() <= now:
                events.append(dict(id=item['Id'], ts=stamp.timestamp(), item=item.get('ItemId')))
        offset += len(items)
        if offset >= page['TotalRecordCount']:
            break
        if not items or offset > 100000:
            raise ValueError('Incomplete activity log')
    for event in events:
        record(con, event, 'emby')
    aggregate(con, start.date().isoformat(), now)
    return aggregate(con, midnight.date().isoformat(), now)
