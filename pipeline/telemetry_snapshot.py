import shutil
import sqlite3
import tarfile
import tempfile
from contextlib import closing
from datetime import date
from pathlib import Path


DATABASES = {'.landings/events.sqlite3': 'events', 'logs/playback.sqlite': 'probe'}


def snapshot(root, destination):
    destination.mkdir(mode=0o700, parents=True, exist_ok=True)
    target = destination / f'telemetry-{date.today().isoformat()}.tar.gz'
    reserve = 8 << 30
    with tempfile.TemporaryDirectory(dir=destination) as folder:
        archive = Path(folder) / 'snapshot.tar.gz'
        with tarfile.open(archive, 'w:gz', compresslevel=1) as output:
            for relative, table in DATABASES.items():
                source = (root / relative).resolve(strict=True)
                copy = Path(folder) / source.name
                with closing(sqlite3.connect(source.as_uri() + '?mode=ro', uri=True)) as reader:
                    pages = reader.execute('pragma page_count').fetchone()[0]
                    size = reader.execute('pragma page_size').fetchone()[0] * pages
                    if shutil.disk_usage(destination).free < reserve + 2 * size:
                        raise OSError('snapshot would consume disk reserve')
                    with closing(sqlite3.connect(copy)) as writer:
                        reader.backup(writer, pages=256)
                        if writer.execute('pragma quick_check').fetchall() != [('ok',)]:
                            raise ValueError(f'bad snapshot: {relative}')
                        print(table, writer.execute(f'select count(*) from {table}').fetchone()[0])
                output.add(copy, arcname=relative)
                copy.unlink()
        archive.replace(target)
    previous = sorted(destination.glob('telemetry-????-??-??.tar.gz'))
    for expired in [path for path in previous if path != target][:-2]:
        expired.unlink()
    return target


if __name__ == '__main__':
    print(snapshot(Path(__file__).resolve().parent, Path('/var/backups/embytg-telemetry')))
