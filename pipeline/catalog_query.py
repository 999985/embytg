import argparse
import json
from pathlib import Path

import catalog_v2


def lookup(database, topic, search=''):
    def read(section, **params):
        return catalog_v2.query(database, section, {key: [value] for key, value in params.items()})

    if topic == 'today':
        report = read('overview')
        return dict(today=report['days'][-1], totals=report['totals'], timestamp=report['timestamp'])
    if topic == 'upload':
        report = read('tasks')
        return dict(jobs=report['jobs'], recent=report['history'][:5], timestamp=report['timestamp'])
    if topic == 'week':
        report = read('calendar')
        watched = set(read('watchlist')['ids'])
        events = [item for item in report['events'] if item['tmdb'] in watched]
        return dict(today=report['today'], followed=len(watched), total=len(events), events=events[:30])
    if topic == 'queue':
        return {lane: read('queue', lane=lane, q=search)['total'] for lane in ('new', 'fill', 'upgrade')}
    if topic != 'find' or not search.strip():
        raise ValueError('A title or TMDB ID is required')
    report = read('library', tab='all', q=search.strip())
    fields = ('title', 'kind', 'date', 'tmdb', 'have', 'qualities', 'landed')
    return dict(total=report['total'], items=[{key: item[key] for key in fields} for item in report['items'][:10]])


if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('topic', choices=('today', 'upload', 'week', 'find', 'queue'))
    parser.add_argument('search', nargs='?', default='')
    args = parser.parse_args()
    if args.topic == 'find' and not args.search.strip():
        parser.error('find requires a title or TMDB ID')
    print(json.dumps(lookup(Path(__file__).parent / 'tg.db', args.topic, args.search), ensure_ascii=False))
