"""Additive migrations for the single-writer control database."""

SCHEMA = """
CREATE TABLE IF NOT EXISTS platform_migration(version INTEGER PRIMARY KEY, applied_at INTEGER NOT NULL);
CREATE TABLE IF NOT EXISTS series(tmdb INTEGER PRIMARY KEY, title TEXT NOT NULL, lib TEXT);
CREATE TABLE IF NOT EXISTS season(tmdb INTEGER REFERENCES series, season INTEGER, ordering TEXT,
 PRIMARY KEY(tmdb,season,ordering));
CREATE TABLE IF NOT EXISTS episode(
 id INTEGER PRIMARY KEY, tmdb INTEGER, season INTEGER, ep INTEGER, ordering TEXT DEFAULT 'aired',
 episode_tmdb INTEGER, title TEXT, aired_at REAL, special INTEGER DEFAULT 0,
 UNIQUE(tmdb,season,ep,ordering), FOREIGN KEY(tmdb,season,ordering) REFERENCES season);
CREATE TABLE IF NOT EXISTS asset(
 id TEXT PRIMARY KEY, fingerprint TEXT NOT NULL UNIQUE, size INTEGER, duration REAL, width INTEGER,
 height INTEGER, codec TEXT, hdr TEXT, bitrate INTEGER, probed_at REAL, created_at REAL NOT NULL);
CREATE TABLE IF NOT EXISTS episode_asset(
 episode_id INTEGER REFERENCES episode, asset_id TEXT REFERENCES asset, role TEXT NOT NULL DEFAULT 'standard'
 CHECK(role IN ('standard','hq','compatible','archive')), is_default INTEGER DEFAULT 0,
 PRIMARY KEY(episode_id,asset_id));
CREATE UNIQUE INDEX IF NOT EXISTS one_default ON episode_asset(episode_id) WHERE is_default=1;
CREATE TABLE IF NOT EXISTS asset_location(
 store TEXT, rel TEXT, asset_id TEXT NOT NULL REFERENCES asset, object_id TEXT, manifest TEXT,
 seen_at REAL NOT NULL, PRIMARY KEY(store,rel));
CREATE INDEX IF NOT EXISTS location_asset ON asset_location(asset_id);
CREATE TABLE IF NOT EXISTS media_track(asset_id TEXT REFERENCES asset, track INTEGER,
 kind TEXT, codec TEXT, language TEXT, external_rel TEXT, PRIMARY KEY(asset_id,track));
CREATE TABLE IF NOT EXISTS emby_binding(asset_id TEXT REFERENCES asset, item TEXT, media_source TEXT,
 rel TEXT, seen_at REAL, PRIMARY KEY(item,media_source));
CREATE TABLE IF NOT EXISTS episode_goal(episode_id INTEGER PRIMARY KEY REFERENCES episode,
 quality TEXT DEFAULT '2160p', policy TEXT DEFAULT '{}', priority INTEGER DEFAULT 0,
 locked INTEGER DEFAULT 0, retry_at REAL DEFAULT 0, reason TEXT);
CREATE TABLE IF NOT EXISTS source_candidate(
 id TEXT PRIMARY KEY, episode_id INTEGER REFERENCES episode, source TEXT NOT NULL, entry TEXT NOT NULL,
 fingerprint TEXT, metadata TEXT, evidence TEXT, matched INTEGER, first_seen REAL, last_seen REAL,
 unavailable TEXT, retry_at REAL DEFAULT 0);
CREATE INDEX IF NOT EXISTS source_by_episode ON source_candidate(episode_id,source);
CREATE TABLE IF NOT EXISTS asset_verification(
 id INTEGER PRIMARY KEY, asset_id TEXT NOT NULL REFERENCES asset, fingerprint TEXT NOT NULL, rel TEXT NOT NULL,
 check_type TEXT NOT NULL, result INTEGER NOT NULL, checked_at REAL NOT NULL, expires_at REAL NOT NULL,
 detail TEXT NOT NULL);
CREATE INDEX IF NOT EXISTS verification_asset ON asset_verification(asset_id,rel,check_type,checked_at);
CREATE TABLE IF NOT EXISTS catalog_event(id INTEGER PRIMARY KEY, episode_id INTEGER REFERENCES episode,
 action TEXT NOT NULL, ts REAL NOT NULL, detail TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS operation(task_key TEXT PRIMARY KEY REFERENCES task,
 operation_id TEXT NOT NULL UNIQUE, episode_id INTEGER REFERENCES episode, candidate_id TEXT,
 asset_id TEXT REFERENCES asset, policy_version TEXT, parent_key TEXT REFERENCES task);
CREATE TABLE IF NOT EXISTS worker(worker_id TEXT PRIMARY KEY, lanes TEXT, slots INTEGER, free_bytes INTEGER,
 load REAL, heartbeat REAL);
CREATE TABLE IF NOT EXISTS lease(run_id TEXT REFERENCES task_run, generation INTEGER, worker_id TEXT REFERENCES worker,
 expires_at REAL, progress INTEGER DEFAULT 0, PRIMARY KEY(run_id,generation));
CREATE TABLE IF NOT EXISTS outbox(operation_id TEXT, action TEXT, payload TEXT NOT NULL, created_at REAL,
 completed_at REAL, result TEXT, PRIMARY KEY(operation_id,action));
CREATE TABLE IF NOT EXISTS subscription(profile TEXT,tmdb INTEGER REFERENCES series,updated_at REAL,
 PRIMARY KEY(profile,tmdb));
CREATE TABLE IF NOT EXISTS watch_progress(profile TEXT,episode_id INTEGER REFERENCES episode,asset_id TEXT REFERENCES asset,
 position REAL,duration REAL,finished INTEGER,updated_at REAL,PRIMARY KEY(profile,episode_id));
CREATE TABLE IF NOT EXISTS media_request(profile TEXT,episode_id INTEGER REFERENCES episode,created_at REAL,
 PRIMARY KEY(profile,episode_id));
CREATE TABLE IF NOT EXISTS issue(id INTEGER PRIMARY KEY,asset_id TEXT REFERENCES asset,kind TEXT,
 opened_at REAL,last_seen REAL,resolved_at REAL,attempts INTEGER DEFAULT 0, detail TEXT);
CREATE UNIQUE INDEX IF NOT EXISTS unresolved ON issue(asset_id,kind) WHERE resolved_at IS NULL;
CREATE TABLE IF NOT EXISTS playback_event(id TEXT PRIMARY KEY, day TEXT, ts REAL, item TEXT, device TEXT,
 mode TEXT, network TEXT, cache TEXT, first_frame REAL, ttfb REAL, seek REAL, stalls REAL,
 failed INTEGER, seconds REAL, subtitle_transcode INTEGER);
CREATE INDEX IF NOT EXISTS playback_day ON playback_event(day,device,mode);
CREATE TABLE IF NOT EXISTS access_event(id INTEGER PRIMARY KEY,ts REAL,actor TEXT,method TEXT,route TEXT,status INTEGER);
CREATE TABLE IF NOT EXISTS task_observation(
 task_key TEXT NOT NULL REFERENCES task, run_id TEXT NOT NULL, stage TEXT NOT NULL,
 ts REAL NOT NULL, payload TEXT NOT NULL,
 PRIMARY KEY(task_key,run_id,stage,ts));
CREATE INDEX IF NOT EXISTS observation_run ON task_observation(run_id,ts);
CREATE TRIGGER IF NOT EXISTS observation_immutable BEFORE UPDATE ON task_observation
 BEGIN SELECT RAISE(ABORT,'append only'); END;
CREATE TRIGGER IF NOT EXISTS observation_no_delete BEFORE DELETE ON task_observation
 BEGIN SELECT RAISE(ABORT,'append only'); END;
CREATE TABLE IF NOT EXISTS platform_ingest_error(
 id INTEGER PRIMARY KEY, ts REAL NOT NULL, run_id TEXT, stage TEXT NOT NULL,
 payload TEXT NOT NULL, error TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS platform_ingest_retry(
 error_id INTEGER PRIMARY KEY REFERENCES platform_ingest_error, journal TEXT NOT NULL,
 event_id INTEGER NOT NULL, resolved_at REAL);
CREATE INDEX IF NOT EXISTS ingest_retry_event ON platform_ingest_retry(journal,event_id);
CREATE TABLE IF NOT EXISTS rename_file(task_key TEXT REFERENCES task, ordinal INTEGER, source TEXT,
 target TEXT, sha256 TEXT, size INTEGER, PRIMARY KEY(task_key,ordinal));
CREATE TABLE IF NOT EXISTS release_event(id INTEGER PRIMARY KEY, tmdb INTEGER REFERENCES series,
 owner TEXT NOT NULL CHECK(owner IN ('legacy','paused','platform')), ts REAL, actor TEXT, reason TEXT);
CREATE INDEX IF NOT EXISTS release_series ON release_event(tmdb,id);
INSERT OR IGNORE INTO platform_migration VALUES(1,cast(strftime('%s','now') as integer));
INSERT OR IGNORE INTO platform_migration VALUES(2,cast(strftime('%s','now') as integer));
INSERT OR IGNORE INTO platform_migration VALUES(3,cast(strftime('%s','now') as integer));
INSERT OR IGNORE INTO platform_migration VALUES(4,cast(strftime('%s','now') as integer));
"""
