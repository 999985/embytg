#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""event_core.py —— 平台三层之「数据层」：事件表 + 状态机内核（唯一真源）。

三层架构（2026-12-15，用户定稿「采用3层的设计」）
------------------------------------------------
  第1层 数据层    event_core.py（本文件）
                  schema / 状态迁移规则 / 事件追加 / 任务投影，纯函数无外部依赖。
  第2层 引擎层    workflow.py / pc_state.py
                  upload/fill/upgrade/rename 四个状态机驱动、队列同步、
                  claim 回填、心跳推断、indexed/verified/close 推进、
                  janitor、源站评分、播放指标同步。
  第3层 接口层    platform_ops.py 和各执行脚本

为什么要有这张事件表
--------------------
升级前任务状态散在 `.gha_queue_*.json` / `.gha_claims/*.json` /
`.autoingest_queue.json` / `.gha_ep_fail.json` / `.autoops_state.json` …
每个文件是某一刻的快照，**没有一条任务能从「发现」追到「关闭」**。
本模块把生命周期统一成：

    discovered → claimed → downloading → uploaded → indexed → verified → closed

事实只追加进 `task_event`；`task` 是它的物化投影（重建事实时以事件为准）。
任何迁移必须过 `emit()` 校验，非法迁移抛 `BadTransition` ——
状态机规则只此一份，散脚本不得各自发明。

库：默认 `pipeline/tg.db`（WAL）。测试用 `EMBYTG_LIFECYCLE_DB` 指向临时库。
"""
import contextlib
import hashlib
import json
import math
import os
import re
import sqlite3
import time

if __package__:
    from . import catalog_schema
else:
    import catalog_schema

HERE = os.path.dirname(os.path.abspath(__file__))

# ---------------------------------------------------------------- 路径与常量

def default_db():
    return os.environ.get("EMBYTG_LIFECYCLE_DB") or os.path.join(PIPE, "tg.db")


PIPE = os.environ.get("EMBYTG_PIPELINE_DIR") or HERE
CLAIM_DIR = os.environ.get("EMBYTG_CLAIM_DIR") or os.path.join(PIPE, ".gha_claims")
RUN_DIR = os.environ.get("EMBYTG_RUN_DIR") or "/opt/embytg-runner/run"

STATES = ("discovered", "claimed", "downloading", "uploaded",
          "indexed", "verified", "closed")
TERMINAL_BAD = ("failed", "cancelled")
STATE_IDX = {s: i for i, s in enumerate(STATES)}

# 操作类型（op）：upload=新片入库 / fill=补集 / upgrade=洗版升级 / rename=改名
OPS = ("upload", "fill", "upgrade", "rename")

TRANSITIONS = {state: {following, *TERMINAL_BAD}
               for state, following in zip(STATES, STATES[1:])}
TRANSITIONS.update(closed=set(), failed={"discovered"}, cancelled={"discovered"})

# verified 之后观察期：活着熬过对账循环才算 closed（秒）
CLOSE_GRACE_SEC = int(os.environ.get("EMBYTG_CLOSE_GRACE_SEC") or str(6 * 3600))
# 心跳文件新鲜度：mtime 在此窗口内视为「正在下载/上传」
HB_FRESH_SEC = int(os.environ.get("EMBYTG_HB_FRESH_SEC") or "600")
# janitor：hb 缺失/过期且任务卡住的兜底判死时间
STALL_SEC = int(os.environ.get("EMBYTG_STALL_SEC") or str(45 * 60))
# SQLite 写锁的有界退避。多个 runner/reconcile/metadata 写 tg.db 时，
# busy_timeout 只能覆盖单次等待；BEGIN IMMEDIATE 仍需在短暂竞争后重试。
EVENT_WRITE_TRIES = int(os.environ.get("EMBYTG_EVENT_WRITE_TRIES") or "8")
EVENT_WRITE_DELAY = float(os.environ.get("EMBYTG_EVENT_WRITE_DELAY") or "0.05")
EVENT_WRITE_MAX_DELAY = float(os.environ.get("EMBYTG_EVENT_WRITE_MAX_DELAY") or "2.0")


def _event_is_locked(error):
    text = str(error).lower()
    return ("database is locked" in text or "database is busy" in text
            or "database table is locked" in text)


class BadTransition(Exception):
    pass


# ---------------------------------------------------------------- 连接与 schema

SCHEMA = """
CREATE TABLE IF NOT EXISTS task (
  task_key    TEXT PRIMARY KEY,   -- op|kind|tmdb|s|e|quality（见 make_key）
  op          TEXT NOT NULL,      -- upload / fill / upgrade / rename
  kind        TEXT NOT NULL,      -- episode / movie / series / file
  tmdb        INTEGER,
  title       TEXT,
  season      INTEGER,
  ep          INTEGER,
  quality     TEXT,
  lib         TEXT,
  target_rel  TEXT,
  state       TEXT NOT NULL,
  run_id      TEXT,
  worker      TEXT,
  source_label TEXT,
  lane        TEXT,               -- 领取它的 lane（new/new2/fill/upgrade…）
  size        INTEGER,
  mbps        REAL,
  attempts    INTEGER DEFAULT 0,
  detail      TEXT,               -- 最近一次迁移的说明/失败原因
  created_at  REAL NOT NULL,
  updated_at  REAL NOT NULL,
  closed_at   REAL
);
CREATE INDEX IF NOT EXISTS idx_task_state  ON task(state, updated_at);
CREATE INDEX IF NOT EXISTS idx_task_run    ON task(run_id);
CREATE INDEX IF NOT EXISTS idx_task_rel    ON task(target_rel);
CREATE INDEX IF NOT EXISTS idx_task_ident  ON task(tmdb, season, ep);

CREATE TABLE IF NOT EXISTS task_event (
  id         INTEGER PRIMARY KEY AUTOINCREMENT,
  task_key   TEXT NOT NULL,
  ts         REAL NOT NULL,
  from_state TEXT,
  to_state   TEXT NOT NULL,
  actor      TEXT,                -- 谁推进的：write_claim/gha_finish/janitor/…
  run_id     TEXT,
  worker     TEXT,
  source     TEXT,                -- 源站 label
  lane       TEXT,
  reason     TEXT,                -- 失败/取消原因分类或原文
  detail     TEXT,                -- JSON 负载（码率/大小/emby_item 等）
  UNIQUE(task_key, ts, to_state)  -- 幂等：同一秒同一迁移不重复
);
CREATE INDEX IF NOT EXISTS idx_event_key ON task_event(task_key, id);
CREATE INDEX IF NOT EXISTS idx_event_ts  ON task_event(ts);
CREATE INDEX IF NOT EXISTS idx_event_to  ON task_event(to_state, ts);
CREATE TRIGGER IF NOT EXISTS task_event_no_update BEFORE UPDATE ON task_event
BEGIN SELECT RAISE(ABORT, 'task_event is append-only'); END;
CREATE TRIGGER IF NOT EXISTS task_event_no_delete BEFORE DELETE ON task_event
BEGIN SELECT RAISE(ABORT, 'task_event is append-only'); END;

CREATE TABLE IF NOT EXISTS task_run (
  run_id TEXT PRIMARY KEY,
  task_key TEXT NOT NULL,
  lane TEXT NOT NULL,
  payload TEXT NOT NULL,
  started_at REAL NOT NULL,
  released_at REAL
);
CREATE INDEX IF NOT EXISTS idx_active_run ON task_run(released_at,lane);
CREATE INDEX IF NOT EXISTS idx_run_key ON task_run(task_key,released_at);
CREATE TABLE IF NOT EXISTS planner_event (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  name TEXT NOT NULL,
  ts REAL NOT NULL,
  value INTEGER NOT NULL,
  reason TEXT
);
CREATE INDEX IF NOT EXISTS idx_planner_name ON planner_event(name,id);

CREATE TABLE IF NOT EXISTS policy_event (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  scope TEXT NOT NULL,
  subject TEXT NOT NULL,
  ts REAL NOT NULL,
  action TEXT NOT NULL,
  value TEXT
);
CREATE INDEX IF NOT EXISTS idx_policy_subject ON policy_event(scope,subject,id);

CREATE TABLE IF NOT EXISTS pc_checkpoint (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  task_key TEXT NOT NULL,
  ts REAL NOT NULL,
  payload TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_checkpoint_task ON pc_checkpoint(task_key,id);

CREATE TABLE IF NOT EXISTS queue_item (
  qkey        TEXT PRIMARY KEY,   -- lane|op|tmdb|s|e|quality
  lane        TEXT NOT NULL,      -- new / fill / upgrade
  op          TEXT NOT NULL,
  kind        TEXT NOT NULL,
  tmdb        INTEGER,
  title       TEXT,
  season      INTEGER,
  ep          INTEGER,
  quality     TEXT,
  lib         TEXT,
  source_label TEXT,
  state       TEXT NOT NULL DEFAULT 'queued',  -- queued/claimed/done/dropped
  payload     TEXT,               -- 原始队列条目 JSON
  discovered_at REAL NOT NULL,
  updated_at   REAL NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_queue_lane ON queue_item(lane, state);
CREATE INDEX IF NOT EXISTS idx_queue_media ON queue_item(lane,kind,tmdb,season,ep);

CREATE TABLE IF NOT EXISTS probe_daily (
  day       TEXT NOT NULL,        -- YYYY-MM-DD（Asia/Shanghai）
  tier      TEXT NOT NULL,        -- sd/720p/1080p/1440p/2160p/all
  n         INTEGER,
  ttfb_med  REAL,
  ttfb_p90  REAL,
  mbps_med  REAL,
  mbps_p90  REAL,
  detail    TEXT,
  PRIMARY KEY(day, tier)
);

CREATE TABLE IF NOT EXISTS playback_daily (
  day         TEXT NOT NULL,
  plays       INTEGER DEFAULT 0,
  uniques     INTEGER DEFAULT 0,  -- 不同 item 数
  minutes     REAL DEFAULT 0,
  detail      TEXT,
  PRIMARY KEY(day)
);
"""


def connect(db=None):
    path = db or default_db()
    con = sqlite3.connect(path, timeout=60)
    con.row_factory = sqlite3.Row
    con.execute('PRAGMA foreign_keys=ON')
    # Match sqlite3 timeout and tgstore's write policy so event writes wait
    # through the same bounded lock window as other lifecycle writers.
    con.execute("PRAGMA busy_timeout=60000")
    try:
        con.execute("PRAGMA journal_mode=WAL")
    except sqlite3.Error:
        pass
    ensure_schema(con)
    return con


def ensure_schema(con):
    if con.execute("select 1 from sqlite_master where type='table' and name='platform_migration'").fetchone():
        if con.execute('select 1 from platform_migration where version=4').fetchone():
            return
    con.executescript('BEGIN IMMEDIATE;\n' + SCHEMA + catalog_schema.SCHEMA + '\nCOMMIT;')


@contextlib.contextmanager
def database(db=None):
    with contextlib.closing(connect(db)) as connection, connection:
        yield connection


@contextlib.contextmanager
def atomic(con):
    """Serialize read/validate/append with bounded lock retry.

    Nested calls keep the outer transaction and only create a savepoint.
    A top-level BEGIN IMMEDIATE waits/retries on short SQLite write contention;
    it never changes the state-machine or commit ownership of the caller.
    """
    if not con.in_transaction:
        delay = EVENT_WRITE_DELAY
        for attempt in range(max(1, EVENT_WRITE_TRIES)):
            try:
                con.execute("begin immediate")
                break
            except sqlite3.OperationalError as error:
                if not _event_is_locked(error) or attempt + 1 >= max(1, EVENT_WRITE_TRIES):
                    raise
                time.sleep(delay)
                delay = min(delay * 2, EVENT_WRITE_MAX_DELAY)
    con.execute("savepoint lifecycle")
    try:
        yield
    except BaseException:
        con.execute("rollback to lifecycle")
        raise
    finally:
        con.execute("release lifecycle")


# ---------------------------------------------------------------- key 与解析

def make_key(op, kind, tmdb=None, season=None, ep=None, quality=None, title=None):
    """任务自然键。rename/无 tmdb 的场景允许用 title 兜底，保证唯一且可读。"""
    tmdb = int(tmdb) if tmdb else 0
    season = int(season) if season not in (None, "") else -1
    ep = int(ep) if ep not in (None, "") else -1
    q = str(quality or "").lower() or "na"
    if not tmdb and title:
        canonical = re.sub(r"\s+", "", str(title))
        if len(canonical) > 48 or '|' in canonical:
            canonical = hashlib.sha256(canonical.encode()).hexdigest()[:48]
        ident = 't:' + canonical
    else:
        ident = "id:%d" % tmdb
    return "%s|%s|%s|%d|%d|%s" % (op, kind, ident, season, ep, q)


_KEY_RE = re.compile(
    r"^(?P<op>\w+)\|(?P<kind>\w+)\|(?:id:(?P<tmdb>\d+)|t:(?P<title>[^|]+))"
    r"\|(?P<season>-?\d+)\|(?P<ep>-?\d+)\|(?P<q>[^|]+)$")


def parse_key(task_key):
    m = _KEY_RE.match(str(task_key or ""))
    if not m:
        return {}
    d = m.groupdict()
    return {"op": d["op"], "kind": d["kind"],
            "tmdb": int(d["tmdb"]) if d.get("tmdb") else None,
            "season": int(d["season"]), "ep": int(d["ep"]),
            "quality": d["q"]}


# ---------------------------------------------------------------- 核心写入 API

def open_task(con, key, op=None, kind=None, tmdb=None, title=None, season=None,
              ep=None, quality=None, lib=None, target_rel=None,
              source_label=None, size=None, mbps=None, lane=None, now=None,
              actor="open_task", detail=None):
    """Create the discovery event and projection together, once per key."""
    now = float(now if now is not None else time.time())
    parsed = parse_key(key)
    op = op or parsed.get('op')
    kind = kind or parsed.get('kind')
    if op not in OPS or not kind or (parsed and (parsed['op'], parsed['kind']) != (op, kind)):
        raise ValueError('Invalid task identity: %s' % key)
    metadata = dict(op=op, kind=kind, tmdb=tmdb, title=title, season=season, ep=ep,
                    quality=quality, lib=lib, target_rel=target_rel, size=size, mbps=mbps)
    with atomic(con):
        created = con.execute(
            "insert into task(task_key,op,kind,tmdb,title,season,ep,quality,"
            "lib,target_rel,state,source_label,size,mbps,lane,created_at,updated_at)"
            " values(?,?,?,?,?,?,?,?,?,?,'discovered',?,?,?,?,?,?) on conflict(task_key) do nothing",
            (key, op, kind, tmdb, title, season, ep, quality,
             lib, target_rel, source_label, size, mbps, lane, now, now))
        if not created.rowcount:
            return False
        stored = get_task(con, key)
        metadata = {field: stored[field] for field in metadata}
        con.execute(
            "insert into task_event(task_key,ts,to_state,actor,source,lane,detail)"
            " values(?,?,'discovered',?,?,?,?)",
            (key, now, actor, source_label, lane,
             json.dumps(dict(task=metadata, context=detail), ensure_ascii=False)))
        return True


def queue_state(state):
    return {'discovered': 'queued', 'closed': 'done', 'failed': 'failed',
            'cancelled': 'cancelled'}.get(state, 'claimed')


def emit(con, key, to_state, actor="", run_id=None, worker=None, source=None,
         lane=None, reason=None, detail=None, now=None, allow_requeue=False):
    """Append exactly one legal edge and update all affected projections."""
    now = float(now if now is not None else time.time())
    with atomic(con):
        row = get_task(con, key)
        if not row:
            raise BadTransition('Unknown task: %s' % key)
        current = row['state']
        if run_id and row['run_id'] and str(run_id) != row['run_id']:
            raise BadTransition('Run no longer owns %s' % key)
        if current == 'discovered' and run_id and to_state != 'claimed':
            raise BadTransition('Task has no active run')
        if current == to_state:
            return False
        retry = to_state == 'discovered'
        if to_state not in TRANSITIONS[current] or (retry and not allow_requeue):
            raise BadTransition('%s: %s → %s' % (key, current, to_state))
        if retry:
            run_id = worker = None
        else:
            run_id = run_id or row['run_id']
            worker = worker or row['worker']
            source = source or row['source_label']
        lane = lane or row['lane']
        payload = detail if isinstance(detail, dict) else {}
        encoded = json.dumps(detail, ensure_ascii=False) if detail is not None else None
        while con.execute('select 1 from task_event where task_key=? and ts=? and to_state=?',
                          (key, now, to_state)).fetchone():
            now = math.nextafter(now, math.inf)
        con.execute(
            'insert into task_event(task_key,ts,from_state,to_state,actor,run_id,'
            'worker,source,lane,reason,detail) values(?,?,?,?,?,?,?,?,?,?,?)',
            (key, now, current, to_state, actor, run_id, worker, source, lane, reason, encoded))
        con.execute(
            'update task set state=?, detail=?, run_id=?, worker=?, source_label=?, lane=?,'
            ' attempts=attempts+?, updated_at=?, closed_at=?, target_rel=coalesce(?,target_rel),'
            ' size=coalesce(?,size), mbps=coalesce(?,mbps), quality=coalesce(?,quality) where task_key=?',
            (to_state, reason or encoded, run_id, worker, source, lane, int(to_state == 'claimed'),
             now, now if to_state == 'closed' else None, payload.get('target_rel'),
             payload.get('size'), payload.get('mbps'), payload.get('quality'), key))
        queue_lane = 'new' if row['op'] == 'upload' else row['op']
        con.execute('update queue_item set state=?, updated_at=? where qkey=?',
                    (queue_state(to_state), now, queue_lane + '|' + key))
        if to_state in TERMINAL_BAD or to_state == 'closed':
            con.execute('update task_run set released_at=? where task_key=? and released_at is null',
                        (now, key))
        return True


def get_task(con, key):
    row = con.execute("select * from task where task_key=?", (key,)).fetchone()
    return dict(row) if row else None


def events_of(con, key):
    return [dict(r) for r in con.execute(
        "select * from task_event where task_key=? order by id", (key,))]


def replay(events):
    """Reconstruct the task projection in append order, including retry boundaries."""
    task = None
    for event in events:
        state = event['to_state']
        detail = json.loads(event['detail']) if event['detail'] else None
        if task is None:
            if state != 'discovered' or event['from_state'] or not isinstance(detail, dict) or 'task' not in detail:
                raise BadTransition('Missing discovery metadata')
            task = dict(detail['task'], task_key=event['task_key'], state=state, run_id=None,
                        worker=None, source_label=event['source'], lane=event['lane'], attempts=0,
                        detail=None, created_at=event['ts'], updated_at=event['ts'], closed_at=None)
            continue
        if (event['task_key'] != task['task_key'] or event['from_state'] != task['state']
                or (state != task['state'] and state not in TRANSITIONS[task['state']])):
            raise BadTransition('Broken event chain at %s' % event['id'])
        # Earlier platform_ops versions appended a same-state downloading
        # event to mark the upload phase. Accept such historical rows while
        # future progress is stored in task_observation. Progress rows do not
        # change the materialized task projection.
        if state == task['state']:
            task.update(updated_at=event['ts'], detail=event['reason'] or event['detail'])
            if event['run_id'] is not None:
                task['run_id'] = event['run_id']
            if event['worker'] is not None:
                task['worker'] = event['worker']
            if event['source'] is not None:
                task['source_label'] = event['source']
            if event['lane'] is not None:
                task['lane'] = event['lane']
        else:
            task.update(state=state, run_id=event['run_id'], worker=event['worker'],
                        source_label=event['source'], lane=event['lane'], updated_at=event['ts'],
                        detail=event['reason'] or event['detail'], closed_at=event['ts'] if state == 'closed' else None)
            task['attempts'] += int(state == 'claimed')
        for field in ('size', 'mbps', 'quality', 'target_rel'):
            if isinstance(detail, dict) and detail.get(field) is not None:
                task[field] = detail[field]
    return task


def audit(con):
    problems = []
    with atomic(con):
        keys = con.execute('select task_key from task union select task_key from task_event').fetchall()
        for row in keys:
            key = row['task_key']
            try:
                expected = replay(events_of(con, key))
                actual = get_task(con, key)
                if not expected or not actual:
                    raise BadTransition('Missing task or events')
                different = [field for field, value in actual.items() if expected.get(field) != value]
                # Legacy same-state progress callbacks updated the task row and
                # appended their event with separate time.time() calls. Their
                # projection timestamps can differ by a few microseconds.
                if 'updated_at' in different:
                    try:
                        if abs(float(actual['updated_at']) - float(expected['updated_at'])) <= 0.01:
                            different.remove('updated_at')
                    except (TypeError, ValueError):
                        pass
                queue_lane = 'new' if expected['op'] == 'upload' else expected['op']
                queue = con.execute('select state from queue_item where qkey=?',
                                    (queue_lane + '|' + key,)).fetchone()
                if queue and queue['state'] != queue_state(expected['state']):
                    different.append('queue_item.state')
                if different:
                    problems.append(dict(task_key=key, fields=different))
            except (BadTransition, ValueError, TypeError) as error:
                problems.append(dict(task_key=key, error=str(error)))
        stale_runs = con.execute(
            "select run.task_key,run.run_id from task_run run left join task using(task_key,run_id) "
            "where run.released_at is null and (task.state is null or task.state not in "
            "('claimed','downloading','uploaded','indexed'))")
        for run in stale_runs:
            problems.append(dict(run, error='Stale active run'))
    return dict(checked=len(keys), problems=problems)


# ---------------------------------------------------------------- 失败原因分类

_REASON_RULES = [
    (r"too_slow|timed? ?out|timeout|超时", "timeout"),
    (r"connection (reset|refused)|errno 10[44]|errno 111", "network"),
    (r"403|forbidden|封", "blocked"),
    (r"404|not found", "missing"),
    (r"not_video|preflight_not_video|不是视频", "not_video"),
    (r"画质|低于|分辨率未收敛|low_bitrate", "quality"),
    (r"register|登记失败", "register"),
    (r"post_ingest|刮削|nfo", "index"),
    (r"teldrive|tail_read", "storage"),
    (r"manifest|越过已领取", "manifest"),
    (r"floodwait|flood", "ratelimit"),
    (r"stall|卡死|心跳", "stalled"),
    (r"cancel", "cancelled"),
]


def categorize(reason):
    """失败/取消原文 → 稳定分类标签（供调度按失败原因决策）。"""
    s = str(reason or "").lower()
    for pat, cat in _REASON_RULES:
        if re.search(pat, s):
            return cat
    return "other" if s else ""


# ---------------------------------------------------------------- 便捷组合

def emit_full(con, key, op, kind, to_state, tmdb=None, title=None, season=None,
              ep=None, quality=None, lib=None, target_rel=None, source_label=None,
              lane=None, size=None, mbps=None, actor="", **kw):
    """open_task + emit 一步走：不存在则建，存在则直接推进。"""
    with atomic(con):
        created = open_task(con, key, op=op, kind=kind, tmdb=tmdb, title=title, season=season,
                            ep=ep, quality=quality, lib=lib, target_rel=target_rel,
                            source_label=source_label, size=size, mbps=mbps, lane=lane,
                            actor=actor, detail=kw.get('detail'), now=kw.get('now'))
        if created and to_state == 'discovered':
            return True
        return emit(con, key, to_state, actor=actor, source=source_label, lane=lane, **kw)


def requeue(con, key, actor="requeue", reason=None, now=None):
    """失败/取消的任务重新排队：failed/cancelled → discovered。"""
    return emit(con, key, "discovered", actor=actor, reason=reason, now=now, allow_requeue=True)
