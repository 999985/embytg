#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""platform_ops.py —— 平台三层之「引擎层」：状态机驱动与动态调度。

职责（定时运行 reap_once，旧任务队列仅在显式 sync 时读取）

  同步/回填
    sync_queues()        迁移旧队列到 queue_item 和 task_event
    backfill_claims()    .gha_claims/*.json → 任务 + claimed 事件 + run 归属
    infer_downloading()  /opt/embytg-runner/run/<run_id>.hb 新鲜 → downloading

  生命周期推进（按事实，不靠当事人自报）
    advance_indexed()    按台账、探测及观察期推进 indexed、verified、closed
    janitor()            hb 缺失或过期的超时任务 → failed(stalled)

  动态调度事实
    source_scoreboard()  近 N 天 source_stat 成功率/耗时替代指标(吞吐)/码率/失败原因
                         × 当日额度/冷却 → 评分与排序
    sync_playback()      播放指标：playback_probe 基线入 probe_daily + Emby 播放计数

CLI：
    python3 platform_ops.py reap          # 全部幂等单遍（cron 主入口）
    python3 platform_ops.py sync          # 显式迁移旧队列和领取文件
    python3 platform_ops.py history TASK_KEY
    python3 platform_ops.py requeue TASK_KEY
    python3 platform_ops.py tasks
    python3 platform_ops.py audit
    python3 platform_ops.py enqueue LANE < items.json
    python3 platform_ops.py claim < job.json
    python3 platform_ops.py report RUN_ID downloading
    python3 platform_ops.py report RUN_ID uploaded [TARGET_REL]
    python3 platform_ops.py recoverable LANE
    python3 platform_ops.py quarantine RUN_ID
    python3 platform_ops.py advance       # 只推进 indexed/verified/closed
    python3 platform_ops.py sources       # 打印源站评分表（人读）
    python3 platform_ops.py playback      # 只跑播放指标同步
    python3 platform_ops.py sources --json
"""
import glob
import json
import os
import re
import subprocess
import sys
import time

HERE = os.path.dirname(os.path.abspath(__file__))
if HERE not in sys.path:
    sys.path.insert(0, HERE)

if __package__:
    from . import event_core as EC, workflow, scheduler_store, verification, dispatch, telemetry, pipeline_store
else:
    import event_core as EC
    import workflow
    import scheduler_store
    import verification
    import dispatch
    import telemetry
    import pipeline_store

PIPE = os.environ.get("EMBYTG_PIPELINE_DIR") or HERE
QUEUE_FILES = {
    "new": os.path.join(PIPE, ".gha_queue_new.json"),
    "fill": os.path.join(PIPE, ".gha_queue_fill.json"),
    "upgrade": os.path.join(PIPE, ".gha_queue_upgrade.json"),
    "rename": os.path.join(PIPE, ".gha_queue_rename.json"),
}
BUDGET_FILE = os.path.join(PIPE, ".gha_src_budget.json")
STATIC_SOURCES = "/opt/embytg/config/sources_static.json"

# 新源探索保护：评分排序时样本不足不压底（与 gha_state 同一精神：先证明再判）
MIN_SCORE_SAMPLES = int(os.environ.get("EMBYTG_MIN_SCORE_SAMPLES") or "10")
SCORE_DAYS = float(os.environ.get("EMBYTG_SCORE_DAYS") or "7")


def log(msg):
    print("[%s] %s" % (time.strftime("%H:%M:%S"), msg), flush=True)


def _read_json(path, default=None):
    try:
        with open(path, encoding="utf-8") as f:
            return json.load(f)
    except FileNotFoundError:
        return default


def sync_queue_file(con, lane, path, now=None):
    """单个队列文件 → queue_item 表 + discovered 事件。返回统计 dict。"""
    now = float(now if now is not None else time.time())
    stat = {"lane": lane, "seen": 0, "new": 0, "events": 0, "missing_file": False}
    if workflow.planner_value(con, 'published_' + lane):
        return dict(stat, skipped='already_published')
    data = _read_json(path)
    if data is None and not os.path.exists(path):
        stat["missing_file"] = True
        return stat
    if not isinstance(data, dict) or not isinstance(data.get('items'), list):
        raise ValueError('Invalid legacy queue: %s' % path)
    return workflow.publish(con, lane, data['items'], now, allow_empty=True)


def sync_queues(con=None, now=None):
    own = con is None
    if own:
        con = EC.connect()
    stats = []
    try:
        legacy = os.path.join(PIPE, '.autoingest_queue.json')
        if os.path.isfile(legacy):
            if not con.execute("select 1 from policy_event where scope='snapshot/auto'").fetchone():
                snapshot = _read_json(legacy)
                items = snapshot.get('items', []) if isinstance(snapshot, dict) else []
                scheduler_store.append(con, 'snapshot/auto', {str(index): item for index, item in enumerate(items)}
                                       or {'': None}, 'migration')
            if not os.path.isfile(QUEUE_FILES['fill']):
                stats.append(sync_queue_file(con, 'fill', legacy, now=now))
            cursor = _read_json(legacy, {}).get('cursor')
            if cursor is not None and not con.execute(
                    "select 1 from planner_event where name='autoingest_cursor'").fetchone():
                workflow.record_plan(con, 'autoingest_cursor', cursor, 'migration')
        for lane, path in QUEUE_FILES.items():
            stats.append(sync_queue_file(con, lane, path, now=now))
        values = {'new_refresh': _read_json(os.path.join(PIPE, '.gha_new_refresh.json'), {}).get('ts')}
        for video_id, record in _read_json(os.path.join(PIPE, '.gha_new_done.json'), {}).items():
            values['new_done_' + video_id] = record.get('next_check')
        for path in glob.glob(os.path.join(PIPE, '.gha_cursor_*')):
            match = re.fullmatch(r'\.gha_cursor_((?:new|fill|upgrade)\d*)', os.path.basename(path))
            if match:
                values['cursor_' + match[1]] = _read_json(path)
        for name, value in values.items():
            if value is not None and not con.execute(
                    'select 1 from planner_event where name=?', (name,)).fetchone():
                workflow.record_plan(con, name, value, 'migration')
        if own:
            con.commit()
    finally:
        if own:
            con.close()
    return stats


# ---------------------------------------------------------------- claim 回填

def backfill_claims(con=None, now=None):
    """.gha_claims/*.json → 任务行 + claimed 事件 + run/worker 归属。

    这是「事件表替代 JSON 状态文件」的桥：旧文件仍然是 runner 的兼容格式，
    但每条 claim 落地即进事件表，之后全生命周期由表追踪。
    """
    own = con is None
    if own:
        con = EC.connect()
    now = float(now if now is not None else time.time())
    n_new, n_ev, skipped = 0, 0, 0
    try:
        paths = sorted(glob.glob(os.path.join(EC.CLAIM_DIR, '*.json')))
        legacy = os.path.join(PIPE, '.gha_claim.json')
        if os.path.isfile(legacy):
            paths.append(legacy)
        for path in paths:
            base = os.path.basename(path)
            if base.endswith(".bak") or ".bak." in base:
                continue
            job = _read_json(path)
            if not isinstance(job, dict):
                skipped += 1
                continue
            job.setdefault('lane', 'fill' if path == legacy else base.split('.', 1)[0])
            job['run_id'] = job.get('run_id') or job.get('job_id')
            try:
                if job.get('status') not in ('running', 'failed') or now - float(job.get('ts') or now) >= 86400:
                    skipped += 1
                    continue
                with EC.atomic(con):
                    key, claimed = workflow.claim(con, job, now, 'backfill_claims')
                    if job.get('status') == 'failed':
                        workflow.transition(con, job['run_id'], 'failed', 'backfill_claims',
                                            reason=job.get('error'), now=now)
                    n_new += int(EC.get_task(con, key)['created_at'] == now and claimed)
                    n_ev += int(claimed)
            except (EC.BadTransition, ValueError, KeyError, TypeError):
                skipped += 1
        if own:
            con.commit()
    finally:
        if own:
            con.close()
    return {"tasks_new": n_new, "claim_events": n_ev, "skipped": skipped}


def active_pc_legacy_claim(con, run_id):
    """Return whether a live PC-bot claim exists only in the legacy registry."""
    row = con.execute(
        "select worker from job_claim"
        " where run_id=? and ts+ttl>unixepoch() limit 1",
        (run_id,),
    ).fetchone()
    return bool(row and row['worker'] == 'pc-bot')


# ---------------------------------------------------------------- 心跳推断

def infer_downloading(con=None, now=None):
    """hb 文件新鲜的 claimed 任务 → downloading。

    只前进、不臆造：hb 新鲜证明 runner 进程活着且在干活（下载或上传），
    粗粒度合并为 downloading；uploaded 由 finish 事件精确落。
    """
    own = con is None
    if own:
        con = EC.connect()
    now = float(now if now is not None else time.time())
    n = 0
    try:
        rows = con.execute(
            "select task_key, run_id, worker, source_label, lane from task "
            "where state='claimed' and run_id is not null and op<>'rename' "
            "and not exists(select 1 from lease where lease.run_id=task.run_id)").fetchall()
        for r in rows:
            hb = os.path.join(EC.RUN_DIR, "%s.hb" % r["run_id"])
            try:
                fresh = (now - os.path.getmtime(hb)) <= EC.HB_FRESH_SEC
            except OSError:
                fresh = False
            if not fresh:
                continue
            try:
                if EC.emit(con, r["task_key"], "downloading", actor="infer_downloading",
                           run_id=r["run_id"], worker=r["worker"],
                           source=r["source_label"], lane=r["lane"], now=now):
                    n += 1
            except EC.BadTransition:
                pass
        if own:
            con.commit()
    finally:
        if own:
            con.close()
    return {"downloading_events": n}


# ---------------------------------------------------------------- indexed/verified/closed 推进

def advance_indexed(con=None, now=None, limit=2000):
    """resource_state 落账事实驱动 uploaded→indexed→verified→closed。

    - indexed  ：emby_at 非空（Emby 已收录）
    - verified ：当前版本有成功读取记录，目录任务还需通过逐项验收
    - closed   ：verified 稳定 CLOSE_GRACE_SEC（对账循环已扫过）
    """
    own = con is None
    if own:
        con = EC.connect()
    now = float(now if now is not None else time.time())
    out = {"indexed": 0, "verified": 0, "closed": 0, "missing": 0}
    try:
        out.update(verification.advance(con, now))
        tables = {row[0] for row in con.execute("select name from sqlite_master where type='table'")}
        if 'resource_state' not in tables:
            out['missing'] = con.execute("select count(*) from task where state in "
                                         "('uploaded','indexed','verified') and not exists "
                                         "(select 1 from operation where operation.task_key=task.task_key)").fetchone()[0]
            if own:
                con.commit()
            return out
        with EC.atomic(con):
            resource_columns = {row[1] for row in con.execute('pragma table_info(resource_state)')}
            registration_match = ''
            if {'tmdb', 'size'} <= resource_columns:
                registration_match = (
                    "and (not exists(select 1 from task_observation observed where observed.task_key=task.task_key "
                    "and observed.run_id=task.run_id and observed.stage='registered') or "
                    "(rs.tmdb=task.tmdb and rs.size=task.size and rs.emby_item<>'')) ")
            out['missing'] = con.execute(
                "select count(*) from task where state in ('uploaded','indexed','verified') "
                "and not exists(select 1 from resource_state where rel=task.target_rel) "
                "and not exists(select 1 from operation where operation.task_key=task.task_key)").fetchone()[0]
            rows = con.execute(
                "select task.task_key,task.state,task.updated_at,rs.path,rs.rel,rs.emby_item,rs.probed_at,"
                "(select max(ts) from task_event where task_key=task.task_key and to_state='uploaded') uploaded_at "
                "from task join resource_state rs on rs.rel=task.target_rel "
                "where task.state in ('uploaded','indexed','verified') and rs.emby_at>0 "
                "and not exists(select 1 from operation where operation.task_key=task.task_key) "
                + registration_match + "and (task.state='uploaded' or rs.probed_at>0) "
                "and (task.state<>'verified' or task.updated_at<=?) "
                "and not exists (select 1 from task_run run where run.task_key=task.task_key "
                "and run.released_at is null) order by task.updated_at", (now - EC.CLOSE_GRACE_SEC,))
            processed = 0
            seen = set()
            for row in rows:
                if processed >= limit:
                    break
                key = row['task_key']
                if key in seen:
                    continue
                seen.add(key)
                state = row['state']
                if state == 'uploaded':
                    out['indexed'] += EC.emit(con, key, 'indexed', actor='advance', now=now,
                                              detail={'emby_item': row['emby_item']})
                    state = 'indexed'
                    processed += 1
                if not row['probed_at'] or 'read_verify' not in tables:
                    continue
                since = max(row['uploaded_at'], row['probed_at'], now - 86400)
                if state == 'verified':
                    since = max(since, row['updated_at'] + EC.CLOSE_GRACE_SEC)
                success, failure = con.execute('select max(ok_at),max(fail_at) from read_verify where path in (?,?)',
                                               (row['rel'], row['path'])).fetchone()
                if not success or not since <= success <= now or success <= (failure or 0):
                    continue
                if state == 'indexed':
                    out['verified'] += EC.emit(con, key, 'verified', actor='advance', now=now, detail={'ok_at':success})
                else:
                    out['closed'] += EC.emit(con, key, 'closed', actor='advance', now=now, detail={'ok_at':success})
                if row['state'] != 'uploaded':
                    processed += 1
        if own:
            con.commit()
    finally:
        if own:
            con.close()
    return out


# ---------------------------------------------------------------- janitor

def janitor(con=None, now=None):
    """Expire abandoned runs with no fresh heartbeat.

    A runner failure can release the legacy claim before its lifecycle report
    arrives.  Waiting the normal 45-minute stall window leaves a dead
    ``downloading`` row occupying the operator's view and delays a clean retry.
    Reap only the especially safe shape early: no active lease row, no fresh
    heartbeat, and no active claim row at all.  A live claim or fresh heartbeat
    always keeps the original conservative timeout.
    """
    own = con is None
    if own:
        con = EC.connect()
    now = float(now if now is not None else time.time())
    n = 0
    try:
        rows = con.execute(
            "select task_key, state, run_id, worker, lane, updated_at from task "
            "where run_id is not null and not exists(select 1 from lease where lease.run_id=task.run_id) "
            "and not exists(select 1 from rename_file where rename_file.task_key=task.task_key) "
            "and (state in ('claimed','downloading') or "
            "(state='uploaded' and exists(select 1 from task_run where task_run.run_id=task.run_id "
            "and released_at is null)))"
        ).fetchall()
        for r in rows:
            claim_live = bool(con.execute(
                'select 1 from job_claim where run_id=? and ts+ttl>? limit 1',
                (r['run_id'], now)).fetchone())
            timeout = max(EC.STALL_SEC, 3700) if r['worker'] == 'autoingest' else EC.STALL_SEC
            if not claim_live and r['state'] == 'downloading':
                timeout = min(timeout, float(os.environ.get('EMBYTG_ORPHAN_DOWNLOAD_SEC', '600')))
            if now - float(r["updated_at"]) < timeout:
                continue
            hb = os.path.join(EC.RUN_DIR, "%s.hb" % (r["run_id"] or ""))
            hb_fresh = False
            try:
                hb_fresh = (now - os.path.getmtime(hb)) <= EC.HB_FRESH_SEC
            except OSError:
                pass
            if hb_fresh or claim_live:
                continue
            try:
                with EC.atomic(con):
                    current = EC.get_task(con, r['task_key'])
                    if current['state'] != r['state'] or current['updated_at'] != r['updated_at']:
                        continue
                    if r['state'] == 'uploaded' and not con.execute(
                            'select 1 from task_run where run_id=? and released_at is null',
                            (r['run_id'],)).fetchone():
                        continue
                    n += EC.emit(con, r['task_key'], 'failed', actor='janitor', run_id=r['run_id'],
                                 reason='stalled: hb missing/expired', now=now)
            except EC.BadTransition:
                pass
        if own:
            con.commit()
    finally:
        if own:
            con.close()
    return {"janitor_failed": n}


# ---------------------------------------------------------------- 源站评分（动态调度事实层）

def source_scoreboard(con=None, days=SCORE_DAYS, now=None):
    """近 N 天 source_stat × 当日预算文件 → 每源评分表。

    四维（用户定口径）：
      成功率  ok/(ok+fail)           权重 .45 —— 能不能出活
      耗时    吞吐=size*8/1e6/secs?   权重 .25 —— secs 字段 2026-12 已损坏（负零），
                                      改用「内容码率 mbps」之外的下载吞吐不可得，
                                      因此用预算 JSON 的 burst 使用强度做代理，
                                      并保留字段位等 gha_finish 修复 secs
      码率    ok 样本 mbps 中位       权重 .20 —— 出来的是什么质量
      失败原因 最近失败类别分布        不直接计分，作为降权与展示事实

    输出按 score 降序；样本 < MIN_SCORE_SAMPLES 进 explore 档不参与压底。
    """
    own = con is None
    if own:
        con = EC.connect()
    now = float(now if now is not None else time.time())
    since = now - days * 86400
    rows = con.execute(
        "select src, result, reason, mbps, size, ts from source_stat where ts>?",
        (since,)).fetchall()
    with EC.atomic(con):
        scheduler_store.import_budget(con, BUDGET_FILE, now)
        bsrc = scheduler_store.latest(con, scheduler_store.budget_scope(now))
    if own:
        con.commit()
    board = {}
    for r in rows:
        b = board.setdefault(r["src"], {"src": r["src"], "attempts": 0, "ok": 0,
                                        "fail": 0, "mbps": [], "sizes": [],
                                        "reasons": {}, "last_ts": 0.0})
        b["attempts"] += 1
        b["last_ts"] = max(b["last_ts"], float(r["ts"] or 0))
        if r["result"] == "ok":
            b["ok"] += 1
            if r["mbps"]:
                b["mbps"].append(float(r["mbps"]))
            if r["size"]:
                b["sizes"].append(float(r["size"]))
        else:
            b["fail"] += 1
            cat = EC.categorize(r["reason"]) or "other"
            b["reasons"][cat] = b["reasons"].get(cat, 0) + 1
    out = []
    for src, b in board.items():
        att = b["attempts"]
        succ = b["ok"] / float(att) if att else 0.0
        mbps_list = sorted(b["mbps"])
        med_mbps = mbps_list[len(mbps_list) // 2] if mbps_list else 0.0
        rec = bsrc.get(src) or {}
        day_used = int(rec.get("day") or 0)
        cooled = float(rec.get("cooldown_until") or 0) > now or \
            float(rec.get("download_cooldown_until") or 0) > now
        disabled = bool(rec.get("disabled"))
        # 码率分：以 1080p 标准档 4.5 Mbps 为 1.0（quality_gate 同一口径），封顶 1
        quality = min(1.0, med_mbps / 4.5) if med_mbps else 0.0
        # 使用强度代理「耗时」：当日已用/默认日额 —— 越闲越优先（负载均衡语义），
        # 等 secs 修复后切换为真实下载耗时。
        util = min(1.0, day_used / 300.0)
        speed = 1.0 - util
        hard_fail = b["reasons"].get("blocked", 0) + b["reasons"].get("not_video", 0)
        hard_ratio = hard_fail / float(att) if att else 0.0
        score = (0.45 * succ + 0.20 * quality + 0.25 * speed + 0.10 * (1.0 - hard_ratio))
        if cooled or disabled:
            score = 0.0
        enough = att >= MIN_SCORE_SAMPLES
        top_reasons = sorted(b["reasons"].items(), key=lambda kv: -kv[1])[:3]
        out.append({
            "src": src, "score": round(score, 4), "attempts": att, "ok": b["ok"],
            "fail": b["fail"], "success_rate": round(succ, 4),
            "median_mbps": round(med_mbps, 2), "day_used": day_used,
            "cooldown": cooled, "disabled": disabled, "explore": not enough,
            "top_reasons": [{"cat": c, "n": n} for c, n in top_reasons],
            "last_ts": b["last_ts"],
        })
    # explore 档不参与压底：评分相同也得排在新源后面？—— 不，新源给探索位。
    out.sort(key=lambda x: (x["explore"], -x["score"], x["src"]))
    if own:
        con.close()
    return out


def pick_order(labels, con=None, now=None):
    """给上层调度用的源顺序：按 scoreboard 排序后过滤传入 labels。

    评分=0（冷却/禁用）的排最后而不是剔除 —— 与 gha_state 的软租约同型：
    剔除权在 eligible_sources 的硬规则，排序权在这里。
    """
    board = source_scoreboard(con=con, now=now)
    rank = {b["src"]: (i, b["score"]) for i, b in enumerate(board)}
    labels = [str(x) for x in labels if x]
    return sorted(labels, key=lambda x: (rank.get(x, (999, 0.0))[1] <= 0.0,
                                         rank.get(x, (999, 0.0))[0]))


# ---------------------------------------------------------------- 播放指标同步

def sync_playback(con=None, now=None, probe_n=0):
    """播放指标：Emby 播放计数入 playback_daily；（可选）起播基线入 probe_daily。

    probe_n>0 时调用 playback_probe.py --json（耗时操作，cron 低频跑）。
    """
    own = con is None
    if own:
        con = EC.connect()
    now = float(now if now is not None else time.time())
    day = telemetry.local_date(now)
    out = {"plays": None, "probe": False, "day": day}
    try:
        # ① Emby 真实播放计数（ActivityLog：PlaybackStart 事件）
        try:
            import urllib.parse
            import urllib.request
            import emby_scan as ES  # noqa
            base, tok = ES.E.rstrip("/"), ES.T

            def fetch(params):
                url = base + '/System/ActivityLog/Entries?' + urllib.parse.urlencode(params)
                request = urllib.request.Request(url, headers={'X-Emby-Token': tok})
                with urllib.request.urlopen(request, timeout=30) as response:
                    return json.load(response)

            out['plays'] = telemetry.activity(con, now, fetch)
        except Exception as error:
            out['error'] = type(error).__name__
        workflow.record_plan(con, 'activity_sync', int('error' not in out), out.get('error'))
        # ② 起播基线（低频：默认不跑，cron 传 --probe-n 才跑）
        if probe_n:
            try:
                r = subprocess.run(
                    [sys.executable, os.path.join(PIPE, "playback_probe.py"),
                     "--n", str(probe_n), "--json"],
                    capture_output=True, text=True, timeout=600)
                data = json.loads(r.stdout.strip().splitlines()[-1])
                for row in data.get("tiers") or []:
                    con.execute(
                        "insert or replace into probe_daily"
                        "(day,tier,n,ttfb_med,ttfb_p90,mbps_med,mbps_p90,detail)"
                        " values(?,?,?,?,?,?,?,?)",
                        (day, str(row.get("tier") or "all"), row.get("n"),
                         row.get("ttfb_med"), row.get("ttfb_p90"),
                         row.get("mbps_med"), row.get("mbps_p90"),
                         json.dumps(row, ensure_ascii=False)[:1500]))
                out["probe"] = True
            except Exception as error:
                out['probe_error'] = type(error).__name__
        if own:
            con.commit()
    finally:
        if own:
            con.close()
    return out


# ---------------------------------------------------------------- 总入口

def reap_once(verbose=True):
    """Advance database tasks without reading legacy snapshots."""
    landing_replay = pipeline_store.replay_legacy_events(os.path.join(PIPE, '.landings'))
    con = EC.connect()
    t0 = time.time()
    res = {}
    try:
        res['expired'] = dispatch.expire(con, t0)
        res['registered'] = len(dispatch.register_pending(con, t0))
        con.commit()
        res["download"] = infer_downloading(con=con)
        con.commit()
        res["advance"] = advance_indexed(con=con)
        con.commit()
        res["janitor"] = janitor(con=con)
        con.commit()
    finally:
        con.close()
    res["elapsed"] = round(time.time() - t0, 2)
    res['legacy_events'] = landing_replay
    if verbose:
        log("reap_once %s" % json.dumps(res, ensure_ascii=False, default=str)[:600])
    return res


def main(argv):
    cmd = argv[1] if len(argv) > 1 else "reap"
    as_json = "--json" in argv
    if cmd == "reap":
        res = reap_once(verbose=False)
        print(json.dumps(res, ensure_ascii=False, default=str))
    elif cmd == "sync":
        with EC.database() as con, EC.atomic(con):
            result = dict(queues=sync_queues(con), claims=backfill_claims(con),
                          policies=scheduler_store.import_policies(con, PIPE))
        print(json.dumps(result, ensure_ascii=False))
    elif cmd in ('history', 'requeue') and len(argv) == 3:
        with EC.database() as con:
            if cmd == 'requeue':
                EC.requeue(con, argv[2], actor='operator')
            result = dict(task=EC.get_task(con, argv[2]), events=EC.events_of(con, argv[2]))
            result['observations'] = [dict(row) for row in con.execute(
                'select * from task_observation where task_key=? order by ts,rowid', (argv[2],))]
        print(json.dumps(result, ensure_ascii=False, indent=2))
        return 0 if result['task'] else 1
    elif cmd == 'enqueue' and len(argv) == 3:
        data = json.load(sys.stdin)
        with EC.database() as con:
            result = workflow.enqueue(con, argv[2], data['items'] if isinstance(data, dict) else data)
        print(json.dumps(result, ensure_ascii=False))
    elif cmd == 'claim' and len(argv) == 2:
        job = json.load(sys.stdin)
        with EC.database() as con:
            key, _ = workflow.claim(con, job, actor='worker')
        print(json.dumps({'task_key': key}, ensure_ascii=False))
    elif cmd == 'report' and len(argv) in (4, 5):
        run_id, state = argv[2:4]
        if state not in ('downloading', 'uploading', 'uploaded', 'cancelled', 'failed'):
            return 2
        with EC.database() as con:
            # The legacy gha_next3 runner writes .gha_claims/*.json directly,
            # while the lifecycle database is populated by the platform
            # backfill bridge.  A report is the first point at which the
            # worker proves that the claim is still alive, so make that bridge
            # automatic here instead of requiring a periodic `sync` to run
            # between claim and download.  This keeps old runners compatible
            # without changing their claim or upload behavior.
            backfill_claims(con)
            task_run = con.execute(
                'select 1 from task_run where run_id=? and released_at is null',
                (run_id,),
            ).fetchone()
            if task_run is None and active_pc_legacy_claim(con, run_id):
                # PC-bot claims intentionally live only in the legacy claim
                # registry. The task centre reads that registry and worker
                # telemetry directly, so lifecycle reports are not applicable.
                # Returning success avoids cancelling a valid download merely
                # because no platform task_run row exists for this worker.
                print(json.dumps(
                    dict(changed=False, skipped='pc_legacy_claim'),
                    ensure_ascii=False,
                ))
                return 0
            argument = argv[4] if len(argv) == 5 else None
            if state == 'uploading':
                # Uploading is an execution phase, not a lifecycle state. Keep
                # it in the append-only observation stream so replay remains a
                # legal state chain and UI consumers can still show progress.
                row = con.execute('select task_run.task_key,task.state from task_run join task using(task_key) where task_run.run_id=? and task_run.released_at is null', (run_id,)).fetchone()
                if not row or row['state'] != 'downloading':
                    raise ValueError('Inactive downloading run: %s' % run_id)
                progress = {'phase': 'uploading', 'label': '上传中'}
                if argument:
                    try:
                        candidate = json.loads(argument)
                        if isinstance(candidate, dict):
                            for field in ('done', 'total', 'speed', 'eta', 'title', 'episode'):
                                if field in candidate:
                                    progress[field] = candidate[field]
                    except (TypeError, ValueError, json.JSONDecodeError):
                        pass
                con.execute('insert into task_observation(task_key,run_id,stage,ts,payload) values(?,?,?,?,?)',
                            (row['task_key'], run_id, 'uploading', time.time(),
                             json.dumps(progress, ensure_ascii=False)))
                changed = True
            else:
                detail = {'target_rel': argument} if state == 'uploaded' and argument else None
                changed = workflow.transition(con, run_id, state, 'worker', detail=detail,
                                              reason=argument if state != 'uploaded' else None)
            if state == 'uploaded' and changed:
                workflow.release(con, run_id)
        print(json.dumps(dict(changed=changed)))
    elif cmd == 'recoverable' and len(argv) == 3:
        with EC.database() as con:
            run = workflow.recoverable(con, argv[2])
        print('failed\t%s\t%s' % run if run else 'none\t-\t-')
    elif cmd == 'quarantine' and len(argv) == 3:
        with EC.database() as con:
            workflow.quarantine(con, argv[2])
    elif cmd == 'tasks':
        with EC.database() as con:
            tasks = [dict(row) for row in con.execute(
                'select task_key,state,attempts,run_id,updated_at from task order by updated_at desc')]
        print(json.dumps(tasks, ensure_ascii=False, indent=2))
    elif cmd == 'audit':
        with EC.database() as con:
            result = EC.audit(con)
            rejected = con.execute('select count(*) from platform_ingest_error error '
                                   'left join platform_ingest_retry retry on retry.error_id=error.id '
                                   'where retry.resolved_at is null').fetchone()[0]
            if rejected:
                result['runner_events_rejected'] = rejected
        print(json.dumps(result, ensure_ascii=False, indent=2))
        return int(bool(result['problems'] or rejected))
    elif cmd == 'runner-errors':
        with EC.database() as con:
            errors = [dict(row) for row in con.execute('select error.id,ts,run_id,stage,error,event_id,resolved_at '
                                                      'from platform_ingest_error error left join platform_ingest_retry retry '
                                                      'on retry.error_id=error.id order by error.id desc limit 100')]
        print(json.dumps(errors, ensure_ascii=False, indent=2))
    elif cmd == "advance":
        print(json.dumps(advance_indexed(), ensure_ascii=False))
    elif cmd == "sources":
        board = source_scoreboard()
        if as_json:
            print(json.dumps(board, ensure_ascii=False, indent=1))
        else:
            print("%-28s %6s %5s %6s %7s %5s %s" %
                  ("source", "score", "att", "ok%", "mbps", "day", "top fail"))
            for b in board:
                print("%-28s %6.3f %5d %5.1f%% %7.2f %5d %s" % (
                    b["src"], b["score"], b["attempts"],
                    b["success_rate"] * 100, b["median_mbps"], b["day_used"],
                    ",".join("%s:%d" % (x["cat"], x["n"]) for x in b["top_reasons"])))
    elif cmd == "playback":
        n = 25 if "--probe" in argv else 0
        print(json.dumps(sync_playback(probe_n=n), ensure_ascii=False))
    else:
        print(__doc__)
        return 2
    return 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv))
