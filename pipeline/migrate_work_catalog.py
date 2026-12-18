import sqlite3,sys,time
DB=sys.argv[1] if len(sys.argv)>1 else '/opt/embytg/pipeline/tg.db'
c=sqlite3.connect(DB,timeout=60)
c.execute('PRAGMA journal_mode=WAL')
c.executescript('''
CREATE TABLE IF NOT EXISTS work_catalog(
 work_id INTEGER PRIMARY KEY, kind TEXT NOT NULL, title TEXT, orig_title TEXT, date TEXT, year INTEGER,
 tmdb_id INTEGER, poster TEXT, poster_key TEXT, overview TEXT, genres TEXT, vote REAL, runtime INTEGER,
 seasons INTEGER DEFAULT 0, eps_total INTEGER DEFAULT 0, status TEXT, source TEXT DEFAULT 'preloaded', updated REAL);
CREATE INDEX IF NOT EXISTS idx_work_catalog_kind ON work_catalog(kind);
CREATE INDEX IF NOT EXISTS idx_work_catalog_tmdb ON work_catalog(tmdb_id);
CREATE INDEX IF NOT EXISTS idx_work_catalog_title ON work_catalog(title);
CREATE TABLE IF NOT EXISTS work_season(season_id INTEGER PRIMARY KEY,work_id INTEGER,season_number INTEGER,episode_count INTEGER,date_air TEXT,synced_at INTEGER);
CREATE TABLE IF NOT EXISTS work_episode(episode_id INTEGER PRIMARY KEY,work_id INTEGER,season_number INTEGER,episode_number INTEGER,date_air TEXT,title TEXT,parts_count INTEGER);
CREATE INDEX IF NOT EXISTS idx_work_season_work ON work_season(work_id);
CREATE INDEX IF NOT EXISTS idx_work_episode_work ON work_episode(work_id);
''')
c.execute("alter table work_catalog add column poster_key text") if 'poster_key' not in {r[1] for r in c.execute('pragma table_info(work_catalog)')} else None
now=time.time()
# preserve already migrated rows; upsert the preloaded source.
rows=c.execute('''select t.video_id,case when lower(t.video_type)='movie' then 'movie' else 'tv' end,
 t.title,t.origin_title,t.date_air,t.year,cast(coalesce(t.tmdb_id,c.tmdb_id,0) as integer),
 coalesce(c.poster,''),coalesce(c.overview,''),coalesce(c.genres,''),coalesce(c.vote,0),coalesce(c.runtime,0),
 coalesce(c.seasons,0),coalesce(c.eps_total,0),coalesce(t.status,''),coalesce(c.source,'preloaded')
 from todb_video t left join catalog c on c.todb_id=t.video_id''').fetchall()
c.executemany('''insert into work_catalog(work_id,kind,title,orig_title,date,year,tmdb_id,poster,overview,genres,vote,runtime,seasons,eps_total,status,source,updated)
 values(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?) on conflict(work_id) do update set kind=excluded.kind,title=excluded.title,orig_title=excluded.orig_title,date=excluded.date,year=excluded.year,tmdb_id=excluded.tmdb_id,poster=case when excluded.poster!='' then excluded.poster else work_catalog.poster end,overview=case when excluded.overview!='' then excluded.overview else work_catalog.overview end,genres=excluded.genres,vote=excluded.vote,runtime=excluded.runtime,seasons=excluded.seasons,eps_total=excluded.eps_total,status=excluded.status,updated=excluded.updated''',[(r+(now,)) for r in rows])
c.execute('''insert or replace into work_season(season_id,work_id,season_number,episode_count,date_air,synced_at) select season_id,video_id,season_number,episode_count,date_air,synced_at from todb_season''')
c.execute('''insert or replace into work_episode(episode_id,work_id,season_number,episode_number,date_air,title,parts_count) select episode_id,video_id,season_number,episode_number,date_air,title,parts_count from todb_episode''')
c.commit(); print('work_catalog',c.execute('select count(*) from work_catalog').fetchone()[0],'seasons',c.execute('select count(*) from work_season').fetchone()[0],'episodes',c.execute('select count(*) from work_episode').fetchone()[0]); c.close()
