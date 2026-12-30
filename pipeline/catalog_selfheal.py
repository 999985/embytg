"""Safe, audited self-healing for operator attention items.

The first response is deterministic: known stale sources are refreshed through
their existing control-plane entry points and active upload progress is only
observed. Repeating or unsafe cases are queued for the existing Hermes alert
consumer. This module never edits media files or invents task recovery.
"""
from __future__ import annotations

import contextlib
import json
import os
import re
import sqlite3
import subprocess
import sys
import time
from pathlib import Path
from typing import Any, Callable, Mapping

INTERVAL_SECONDS = 300
TASK_ESCALATE_AFTER = 600
TASK_FORCE_RELEASE_AFTER = 1200
TASK_FORCE_RELEASE_COOLDOWN = 600
GENERAL_ESCALATE_AFTER = 900
HEALTH_STUCK_AFTER = 600
ACTION_COOLDOWN = 300
MAX_DIRECT_ATTEMPTS = 3

STATUS_LABELS = {
    "auto_ready": "等待自动修复",
    "observing": "自动观察中",
    "repairing": "自愈执行中",
    "escalated": "已进入代理队列",
    "failed": "自愈未成功",
    "manual": "自动处理队列",
    "healed": "已恢复",
}

ACTIVE_JOB_STATES = {"queued", "running", "resumed_candidate", "retryable"}
PERSISTENT_REPAIR_BLOCKS = (
    "调度规则已生效",
    "本集仍在冷却",
    "整剧已暂停",
    "执行器已领取",
    "正在处理",
    "刚执行过，5 分钟内不重复提交",
)


def _journal(database: str):
    @contextlib.contextmanager
    def open_connection():
        path = Path(str(database) + ".admin.sqlite3")
        if not path.exists():
            path.touch(mode=0o600, exist_ok=True)
        with contextlib.closing(sqlite3.connect(path, timeout=3)) as connection:
            connection.row_factory = sqlite3.Row
            with connection:
                prepare(connection)
                yield connection

    return open_connection()


def prepare(connection: sqlite3.Connection) -> None:
    connection.executescript(
        """
        create table if not exists selfheal_cases(
            case_id text primary key,
            object_kind text not null,
            object_key text not null,
            policy text not null,
            status text not null,
            attempts integer not null default 0,
            first_seen_at integer not null,
            last_seen_at integer not null,
            last_attempt_at integer,
            next_attempt_at integer,
            job_id text,
            agent_escalated_at integer,
            last_result text,
            updated_at integer not null
        );
        create table if not exists selfheal_events(
            id integer primary key,
            case_id text not null,
            ts integer not null,
            action text not null,
            status text not null,
            detail text,
            job_id text
        );
        create index if not exists selfheal_events_case on selfheal_events(case_id,id);
        """
    )


def policy_for(item: Mapping[str, Any]) -> str:
    kind = str(item.get("object_kind") or "")
    key = str(item.get("object_key") or "")
    source = str(item.get("source_key") or "")
    blocker = str(item.get("blocker") or "")
    if kind == "section" and (key == "health" or source == "health"):
        return "health_compare"
    if kind == "section" and (key == "queue" or source == "queue"):
        return "queue_rebuild"
    if kind == "task" or blocker == "stale_task":
        return "observe_task"
    if kind == "repair" and blocker in {"请核对资源健康记录", "索引或媒体信息异常"}:
        return "health_compare"
    if kind == "repair" and blocker == "读回失败":
        # 单次读回失败常是传输层瞬时超时；自动修复循环每 5 分钟会重验，
        # 先观察一个窗口（GENERAL_ESCALATE_AFTER），别立刻 P1 叫人。
        return "observe"
    if kind == "health" and blocker == "health_failed":
        return "health_compare"
    if kind == "health" and blocker == "waiting":
        return "observe_health"
    if blocker in {"paused", "waiting", "cooldown", "budget", "source"}:
        return "observe"
    if kind == "repair" and blocker.startswith(PERSISTENT_REPAIR_BLOCKS):
        return "observe"
    return "agent"


def _default_state(item: Mapping[str, Any], now: int) -> dict[str, Any]:
    policy = policy_for(item)
    status = "auto_ready" if policy in {"health_compare", "queue_rebuild"} else "observing"
    return {
        "policy": policy,
        "status": status,
        "label": STATUS_LABELS[status],
        "attempts": 0,
        "first_seen_at": now,
        "last_seen_at": now,
        "last_attempt_at": None,
        "next_attempt_at": now,
        "job_id": None,
        "agent_escalated_at": None,
        "last_result": "",
    }


def _read_states(database: str) -> dict[str, dict[str, Any]]:
    path = Path(str(database) + ".admin.sqlite3")
    if not path.exists():
        return {}
    try:
        with contextlib.closing(
            sqlite3.connect(f"file:{path}?mode=ro", uri=True, timeout=0.5)
        ) as connection:
            connection.row_factory = sqlite3.Row
            tables = {
                row[0]
                for row in connection.execute(
                    "select name from sqlite_master where type='table'"
                )
            }
            if "selfheal_cases" not in tables:
                return {}
            return {
                row["case_id"]: dict(row)
                for row in connection.execute("select * from selfheal_cases")
            }
    except sqlite3.Error:
        return {}


def annotate(
    database: str, items: list[dict[str, Any]], now: int | float | None = None
) -> list[dict[str, Any]]:
    current = int(time.time() if now is None else now)
    states = _read_states(database)
    result = []
    for item in items:
        if not isinstance(item, dict):
            continue
        state = states.get(str(item.get("case_id")))
        if state and state.get("status") != "healed":
            status = str(state.get("status") or "")
            if (
                status == "repairing"
                and not _active_job(database, state.get("job_id"))
            ):
                status = "observing"
            projected = {
                key: state.get(key)
                for key in (
                    "policy",
                    "attempts",
                    "first_seen_at",
                    "last_seen_at",
                    "last_attempt_at",
                    "job_id",
                    "agent_escalated_at",
                    "last_result",
                )
            }
            projected["status"] = status
            projected["next_attempt_at"] = (
                None
                if status in {"escalated", "failed"}
                else state.get("next_attempt_at")
            )
            projected["label"] = STATUS_LABELS.get(status, status)
            if (
                status == "escalated"
                and str(state.get("last_result") or "").startswith("{")
            ):
                projected.update(policy="agent", label=STATUS_LABELS["escalated"])
        else:
            projected = _default_state(item, current)
        result.append(dict(item, self_heal=projected))
    return result


def annotate_repairs(
    database: str, items: list[dict[str, Any]], now: int | float | None = None
) -> list[dict[str, Any]]:
    from catalog_attention import case_id

    current = int(time.time() if now is None else now)
    states = _read_states(database)
    result = []
    for item in items:
        if not isinstance(item, dict):
            continue
        projected = dict(item)
        state = states.get(case_id("repair", item.get("target")))
        if state:
            stored_status = str(state.get("status") or "")
            status = (
                "observing"
                if stored_status == "repairing"
                and not _active_job(database, state.get("job_id"))
                else stored_status
            )
            stored_result = str(state.get("last_result") or "")
            try:
                result_data = json.loads(stored_result) if stored_status == "escalated" and stored_result.startswith("{") else None
            except (TypeError, ValueError):
                result_data = None
            if isinstance(result_data, dict) and result_data.get("reason"):
                status = "agent"
            projected["self_heal"] = {
                "status": status,
                "label": STATUS_LABELS.get(status, status),
                "attempts": state.get("attempts"),
                "last_result": state.get("last_result"),
                "agent_escalated_at": state.get("agent_escalated_at"),
            }
        result.append(projected)
    return result


def _event(
    connection: sqlite3.Connection,
    case_id: str,
    now: int,
    action: str,
    status: str,
    detail: str,
    job_id: str | None = None,
) -> None:
    connection.execute(
        "insert into selfheal_events(case_id,ts,action,status,detail,job_id)"
        " values(?,?,?,?,?,?)",
        (case_id, now, action[:80], status[:40], detail[:1000], job_id),
    )


def _put_state(
    database: str,
    item: Mapping[str, Any],
    *,
    now: int,
    status: str,
    detail: str,
    action: str,
    job_id: str | None = None,
    attempts: int | None = None,
    next_attempt_at: int | None = None,
    agent_escalated_at: int | None = None,
    state_detail: str | None = None,
) -> dict[str, Any]:
    case_id = str(item.get("case_id") or "")
    policy = policy_for(item)
    with _journal(database) as connection:
        prepare(connection)
        row = connection.execute(
            "select * from selfheal_cases where case_id=?", (case_id,)
        ).fetchone()
        if row:
            old = dict(row)
            first_seen = int(old["first_seen_at"])
            count = int(old["attempts"]) if attempts is None else attempts
            escalated = (
                int(old["agent_escalated_at"])
                if old.get("agent_escalated_at")
                else agent_escalated_at
            )
        else:
            first_seen = now
            count = 0 if attempts is None else attempts
            escalated = agent_escalated_at
        stored_detail = str(detail if state_detail is None else state_detail)[:2000]
        connection.execute(
            """
            insert into selfheal_cases(
                case_id,object_kind,object_key,policy,status,attempts,
                first_seen_at,last_seen_at,last_attempt_at,next_attempt_at,
                job_id,agent_escalated_at,last_result,updated_at
            ) values(?,?,?,?,?,?,?,?,?,?,?,?,?,?)
            on conflict(case_id) do update set
                policy=excluded.policy,status=excluded.status,
                attempts=excluded.attempts,last_seen_at=excluded.last_seen_at,
                last_attempt_at=excluded.last_attempt_at,
                next_attempt_at=excluded.next_attempt_at,
                job_id=excluded.job_id,agent_escalated_at=excluded.agent_escalated_at,
                last_result=excluded.last_result,updated_at=excluded.updated_at
            """,
            (
                case_id,
                str(item.get("object_kind") or ""),
                str(item.get("object_key") or ""),
                policy,
                status,
                count,
                first_seen,
                now,
                now
                if action in {
                    "health_compare",
                    "queue_rebuild",
                    "agent_escalate",
                    "force_release",
                }
                else None,
                next_attempt_at,
                job_id,
                escalated,
                stored_detail,
                now,
            ),
        )
        state = dict(
            connection.execute(
                "select * from selfheal_cases where case_id=?", (case_id,)
            ).fetchone()
        )
        changed = (
            not row
            or row["status"] != status
            or row["last_result"] != stored_detail
            or row["job_id"] != job_id
        )
        if changed:
            _event(connection, case_id, now, action, status, detail, job_id)
    return state


def _active_job(database: str, job_id: str | None) -> dict[str, Any] | None:
    if not job_id:
        return None
    path = Path(str(database) + ".admin.sqlite3")
    if not path.exists():
        return None
    try:
        with contextlib.closing(
            sqlite3.connect(f"file:{path}?mode=ro", uri=True, timeout=0.5)
        ) as connection:
            connection.row_factory = sqlite3.Row
            if not connection.execute(
                "select 1 from sqlite_master where type='table' and name='jobs'"
            ).fetchone():
                return None
            row = connection.execute(
                "select * from jobs where id=?", (job_id,)
            ).fetchone()
        job = dict(row) if row else None
    except sqlite3.Error:
        return None
    return job if job and job.get("state") in ACTIVE_JOB_STATES else None


def _launch_health(database: str) -> dict[str, Any]:
    import catalog_health

    return catalog_health.launch(database, {"action": "compare", "ids": []})


def _launch_queue(database: str) -> dict[str, Any]:
    import catalog_maintenance

    dashboard = catalog_maintenance.dashboard(database)
    task = next(
        (row for row in dashboard.get("tasks", []) if row.get("name") == "queue"),
        None,
    )
    if not task or not task.get("ready") or task.get("running") or task.get("retryAfter"):
        raise LookupError("queue maintenance is not ready")
    return catalog_maintenance.launch(
        database, {"name": "queue", "revision": int(task.get("revision") or 0)}
    )


def _escalate(
    item: Mapping[str, Any], attempts: int, now: int
) -> dict[str, Any]:
    alert_script = Path("/opt/embytg/pipeline/alert.py")
    payload = {
        "case_id": item.get("case_id"),
        "object_kind": item.get("object_kind"),
        "object_key": item.get("object_key"),
        "job": item.get("case_id"),
        "blocker": item.get("blocker"),
        "href": (item.get("next_action") or {}).get("href"),
        "attempts": attempts,
        "observed_at": now,
    }
    if not alert_script.exists():
        return {"queued": False, "detail": "Hermes alert queue unavailable"}
    command = [
        sys.executable,
        str(alert_script),
        "--level",
        "P1",
        "--code",
        "attention_selfheal_stalled",
        "--msg",
        f"{item.get('title') or '需要注意事项'}无法安全自动闭合，需要代理检查。",
        "--json",
        json.dumps(payload, ensure_ascii=False, separators=(",", ":")),
    ]
    try:
        completed = subprocess.run(
            command, capture_output=True, text=True, timeout=20, check=False
        )
    except (OSError, subprocess.SubprocessError) as error:
        return {"queued": False, "detail": f"{type(error).__name__}: {str(error)[:120]}"}
    return {
        "queued": completed.returncode == 0,
        "detail": (completed.stderr or completed.stdout or "agent queued").strip()[:500],
    }


def _direct_action(database: str, policy: str) -> tuple[str, str | None, str]:
    try:
        if policy == "health_compare":
            result = _launch_health(database)
        elif policy == "queue_rebuild":
            result = _launch_queue(database)
        else:
            raise ValueError(policy)
    except LookupError as error:
        return "observing", None, f"已有一个修复任务在运行或刚刚执行：{error}"
    except (OSError, sqlite3.Error, ValueError) as error:
        return "failed", None, f"{type(error).__name__}: {str(error)[:160]}"
    job_id = str(result.get("job_id") or "")
    return "repairing", job_id or None, json.dumps(result, ensure_ascii=False)


def _existing_state(database: str, case_id: str) -> dict[str, Any] | None:
    return _read_states(database).get(case_id)


def _evidence_age(item: Mapping[str, Any]) -> int | None:
    ages = []
    for row in item.get("evidence", []) or []:
        if not isinstance(row, Mapping):
            continue
        value = row.get("age_seconds")
        if isinstance(value, (int, float)) and not isinstance(value, bool):
            ages.append(int(value))
    return max(ages) if ages else None


def _release_stale_task(item: Mapping[str, Any]) -> tuple[bool, str]:
    """Force-release a task whose stage never reaches the next gate."""
    run = str(item.get("object_key") or "").strip()
    if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.:-]{0,149}", run):
        return False, "任务编号格式无效，未执行自动释放"
    script = Path(__file__).with_name("gha_cancel.py")
    if not script.exists():
        return False, "受控释放脚本不可用"
    command = [
        sys.executable,
        str(script),
        "--run-id",
        run,
        "--reason",
        "selfheal_stale_progress",
        "--force",
    ]
    try:
        completed = subprocess.run(
            command, capture_output=True, text=True, timeout=20, check=False
        )
    except (OSError, subprocess.SubprocessError) as error:
        return False, f"{type(error).__name__}: {str(error)[:120]}"
    try:
        payload = json.loads(completed.stdout)
    except (TypeError, ValueError):
        payload = {}
    if completed.returncode == 0 and payload.get("ok") is True:
        released = str(payload.get("released") or "")[:80]
        detail = f"已释放停滞领取 {run}"
        if released and released != run:
            detail += f"（执行记录 {released}）"
        return True, detail
    detail = completed.stderr or completed.stdout or "受控释放被拒绝"
    return False, str(detail).strip()[:300]


def _record_force_release(
    database: str,
    item: Mapping[str, Any],
    released: bool,
    detail: str,
) -> None:
    """Mirror a self-heal release into the administrator-facing audit."""
    try:
        import catalog_admin

        with catalog_admin.journal(database) as connection:
            connection.execute(
                "insert into actions(ts,actor,area,action,target,status,result)"
                " values(?,?,?,?,?,?,?)",
                (
                    int(time.time()),
                    "selfheal",
                    "repairs",
                    "force_release",
                    str(item.get("object_key") or "")[:1500],
                    200 if released else 503,
                    json.dumps(
                        {
                            "changed": int(released),
                            "ok": released,
                            "detail": detail[:500],
                        },
                        ensure_ascii=False,
                        separators=(",", ":"),
                    ),
                ),
            )
        catalog_admin.invalidate()
    except (ImportError, OSError, sqlite3.Error, TypeError, ValueError):
        # The release result is also retained in selfheal_events; a failed
        # audit projection must not cause a second destructive cancellation.
        return


def run_once(
    database: str,
    now: int | None = None,
    *,
    dry_run: bool = False,
    escalator: Callable[[Mapping[str, Any], int, int], dict[str, Any]] | None = None,
) -> dict[str, Any]:
    import catalog_control_tower
    from catalog_attention import case_id

    current = int(time.time() if now is None else now)
    tower = catalog_control_tower.collect(database, now=current)
    items = [
        item for item in tower.get("attention", []) if isinstance(item, dict)
    ]
    try:
        import catalog_repairs

        repair_report = catalog_repairs._legacy_report(database, {})
        for repair in repair_report.get("items", []):
            if (repair.get("operation") == "verify"
                    and repair.get("cause") == "尚未读回"):
                continue
            target = str(repair.get("target") or "")
            if not target:
                continue
            items.append({
                "case_id": case_id("repair", target),
                "object_kind": "repair",
                "object_key": target,
                "title": repair.get("title") or "资源异常",
                "severity": "warning",
                "state": repair.get("status") or "detected",
                "blocker": repair.get("block") or repair.get("cause") or "repair",
                "detail": repair.get("recommendation") or repair.get("block")
                          or repair.get("cause") or "需要检查资源异常。",
                "evidence": [{"age_seconds": 0, "generated_at": current}],
                "next_action": {
                    "label": "查看详情",
                    "href": repair.get("link") or (
                        "#review" if repair.get("operation") == "manual"
                        else "#review"),
                },
            })
    except (ImportError, OSError, sqlite3.Error, TypeError, ValueError):
        pass
    decisions: list[dict[str, Any]] = []
    seen: set[str] = set()
    for item in items:
        case_id = str(item.get("case_id") or "")
        if not case_id:
            continue
        seen.add(case_id)
        existing = _existing_state(database, case_id)
        force_agent = False
        if (
            existing
            and existing.get("status") == "repairing"
            and not _active_job(database, existing.get("job_id"))
        ):
            # A starting job may wait briefly between queued and running.  Only
            # treat a recorded job as abandoned after one observation interval;
            # otherwise a successful run leaves a permanent "repairing" chip.
            terminal_time = int(existing.get("last_seen_at") or 0)
            if current - terminal_time >= INTERVAL_SECONDS:
                force_agent = True
        policy = "agent" if force_agent else policy_for(item)
        if policy == "observe_health" and (
            _evidence_age(item) or 0
        ) >= HEALTH_STUCK_AFTER:
            policy = "agent"
        first_seen = int(existing.get("first_seen_at") or current) if existing else current
        attempts = int(existing.get("attempts") or 0) if existing else 0
        if (
            existing
            and _active_job(database, existing.get("job_id"))
            and policy != "agent"
        ):
            decisions.append(
                {
                    "case_id": case_id,
                    "policy": policy,
                    "action": "observe_job",
                    "status": "repairing",
                }
            )
            if not dry_run:
                _put_state(
                    database,
                    item,
                    now=current,
                    status="repairing",
                    detail="修复任务仍在执行，等待结果。",
                    action="observe_job",
                    job_id=existing.get("job_id"),
                    attempts=attempts,
                    next_attempt_at=current + 60,
                )
            continue

        if policy in {"health_compare", "queue_rebuild"}:
            if existing and attempts >= MAX_DIRECT_ATTEMPTS:
                policy = "agent"
            elif (
                existing
                and int(existing.get("next_attempt_at") or 0) > current
                and existing.get("status") not in {"escalated", "failed"}
            ):
                decisions.append(
                    {
                        "case_id": case_id,
                        "policy": policy,
                        "action": "cooldown",
                        "status": existing.get("status") or "observing",
                    }
                )
                continue
            elif dry_run:
                decisions.append(
                    {
                        "case_id": case_id,
                        "policy": policy,
                        "action": policy,
                        "status": "auto_ready",
                    }
                )
                continue
            else:
                status, job_id, detail = _direct_action(database, policy)
                decisions.append(
                    {
                        "case_id": case_id,
                        "policy": policy,
                        "action": policy,
                        "status": status,
                        "detail": detail,
                        "job_id": job_id,
                    }
                )
                _put_state(
                    database,
                    item,
                    now=current,
                    status=status,
                    detail=detail,
                    action=policy,
                    job_id=job_id,
                    attempts=attempts + 1,
                    next_attempt_at=current + ACTION_COOLDOWN,
                )
                continue

        evidence_age = _evidence_age(item)
        if (
            policy == "observe_task"
            and evidence_age is not None
            and evidence_age >= TASK_FORCE_RELEASE_AFTER
        ):
            if (
                existing
                and existing.get("last_attempt_at")
                and current - int(existing["last_attempt_at"])
                < TASK_FORCE_RELEASE_COOLDOWN
            ):
                decisions.append(
                    {
                        "case_id": case_id,
                        "policy": policy,
                        "action": "force_release_cooldown",
                        "status": "observing",
                    }
                )
                continue
            if dry_run:
                decisions.append(
                    {
                        "case_id": case_id,
                        "policy": policy,
                        "action": "force_release",
                        "status": "auto_ready",
                    }
                )
                continue
            released, detail = _release_stale_task(item)
            _record_force_release(database, item, released, detail)
            if released:
                decisions.append(
                    {
                        "case_id": case_id,
                        "policy": policy,
                        "action": "force_release",
                        "status": "observing",
                        "detail": detail,
                    }
                )
                _put_state(
                    database,
                    item,
                    now=current,
                    status="observing",
                    detail=detail,
                    action="force_release",
                    attempts=attempts + 1,
                    next_attempt_at=current + INTERVAL_SECONDS,
                )
                continue
            item = dict(item, _release_failure=detail)

        if policy in {"observe_task", "observe", "observe_health"}:
            if (
                item.get("object_kind") == "repair"
                and str(item.get("blocker") or "").startswith(PERSISTENT_REPAIR_BLOCKS)
            ):
                decisions.append(
                    {
                        "case_id": case_id,
                        "policy": policy,
                        "action": "observe",
                        "status": "observing",
                        "next_attempt_at": current + INTERVAL_SECONDS,
                    }
                )
                if not dry_run:
                    _put_state(
                        database,
                        item,
                        now=current,
                        status="observing",
                        detail="现有调度仍在安全等待窗口，不交给代理。",
                        action="observe",
                        attempts=attempts,
                        next_attempt_at=current + INTERVAL_SECONDS,
                    )
                continue
            if policy == "observe_health":
                # "Health compare is running" is fresh positive evidence, not
                # a stuck item. The case id can survive an earlier healed
                # window, so first_seen is unsafe for this transient state.
                if evidence_age is None or evidence_age >= HEALTH_STUCK_AFTER:
                    policy = "agent"
                else:
                    decisions.append(
                        {
                            "case_id": case_id,
                            "policy": policy,
                            "action": "observe",
                            "status": "observing",
                            "next_attempt_at": current + INTERVAL_SECONDS,
                        }
                    )
                    if not dry_run:
                        _put_state(
                            database,
                            item,
                            now=current,
                            status="observing",
                            detail=(
                                "资源健康任务仍在正常执行，"
                                f"证据已持续 {evidence_age} 秒，继续自动观察。"
                            ),
                            action="observe",
                            attempts=attempts,
                            next_attempt_at=current + INTERVAL_SECONDS,
                        )
                    continue
            wait_for = TASK_ESCALATE_AFTER if policy == "observe_task" else GENERAL_ESCALATE_AFTER
            if policy == "observe_task" and (
                evidence_age is None or evidence_age >= wait_for
            ):
                policy = "agent"
            elif current - first_seen >= wait_for:
                policy = "agent"
            else:
                decisions.append(
                    {
                        "case_id": case_id,
                        "policy": policy,
                        "action": "observe",
                        "status": "observing",
                        "next_attempt_at": first_seen + wait_for,
                    }
                )
                if not dry_run:
                    _put_state(
                        database,
                        item,
                        now=current,
                        status="observing",
                        detail=f"由现有自动运维观察，{wait_for // 60} 分钟后仍存在则交给代理。",
                        action="observe",
                        attempts=attempts,
                        next_attempt_at=first_seen + wait_for,
                    )
                continue

        if policy == "agent":
            if existing and existing.get("agent_escalated_at") and existing.get("status") == "escalated":
                decisions.append(
                    {
                        "case_id": case_id,
                        "policy": policy,
                        "action": "agent_wait",
                        "status": "escalated",
                    }
                )
                continue
            if dry_run:
                decisions.append(
                    {
                        "case_id": case_id,
                        "policy": policy,
                        "action": "agent_escalate",
                        "status": "escalated",
                    }
                )
                continue
            result = (escalator or _escalate)(item, attempts, current)
            status = "escalated" if result.get("queued") else "failed"
            detail = str(result.get("detail") or item.get("_release_failure") or "")
            decisions.append(
                {
                    "case_id": case_id,
                    "policy": policy,
                    "action": "agent_escalate",
                    "status": status,
                    "detail": detail,
                }
            )
            state_payload = detail
            if status == "escalated":
                state_payload = json.dumps(
                    {
                        "reason": item.get("blocker") or item.get("state") or "unsafe",
                        "detail": detail,
                        "job_id": None,
                    },
                    ensure_ascii=False,
                    separators=(",", ":"),
                )
            _put_state(
                database,
                item,
                now=current,
                status=status,
                detail=detail,
                action="agent_escalate",
                attempts=attempts + 1,
                next_attempt_at=None if status in {"escalated", "failed"} else current + 3600,
                agent_escalated_at=current if status == "escalated" else None,
                state_detail=state_payload,
            )

    if not dry_run:
        with _journal(database) as connection:
            prepare(connection)
            rows = connection.execute(
                "select case_id from selfheal_cases where status!=?"
                " and case_id not in (%s)"
                % ",".join("?" for _ in seen),
                ("healed", *sorted(seen)),
            ).fetchall() if seen else connection.execute(
                "select case_id from selfheal_cases where status!=?", ("healed",)
            ).fetchall()
            for row in rows:
                case_id = row[0]
                connection.execute(
                    "update selfheal_cases set status='healed',last_result=?,"
                    "next_attempt_at=null,updated_at=? where case_id=?",
                    ("attention cleared", current, case_id),
                )
                _event(
                    connection,
                    case_id,
                    current,
                    "reconcile",
                    "healed",
                    "attention cleared",
                )
    return {
        "ok": True,
        "dry_run": dry_run,
        "generated_at": current,
        "attention_count": len(items),
        "decisions": decisions,
    }


def report(database: str, limit: int = 20) -> dict[str, Any]:
    limit = max(1, min(100, int(limit)))
    with _journal(database) as connection:
        prepare(connection)
        cases = [
            dict(row)
            for row in connection.execute(
                "select * from selfheal_cases order by updated_at desc,case_id limit ?",
                (limit,),
            )
        ]
        events = [
            dict(row)
            for row in connection.execute(
                "select * from selfheal_events order by id desc limit ?", (limit,)
            )
        ]
        counts = {
            row[0]: row[1]
            for row in connection.execute(
                "select status,count(*) from selfheal_cases group by status"
            )
        }
    for row in cases:
        row["label"] = STATUS_LABELS.get(str(row.get("status")), str(row.get("status") or ""))
    return {
        "ok": True,
        "interval_seconds": INTERVAL_SECONDS,
        "counts": counts,
        "cases": cases,
        "events": events,
    }


def loop(database: str, interval: int = INTERVAL_SECONDS) -> None:
    while True:
        try:
            run_once(database)
        except Exception as error:
            print(
                json.dumps(
                    {
                        "ts": int(time.time()),
                        "error": type(error).__name__,
                        "detail": str(error)[:300],
                    },
                    ensure_ascii=False,
                ),
                flush=True,
            )
        time.sleep(max(30, int(interval)))


def main(argv: list[str] | None = None) -> int:
    import argparse

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--database",
        default=os.environ.get("EMBYTG_DB", "/opt/embytg/pipeline/tg.db"),
    )
    parser.add_argument("--once", action="store_true")
    parser.add_argument("--dry", action="store_true")
    args = parser.parse_args(argv)
    result = run_once(args.database, dry_run=args.dry)
    print(json.dumps(result, ensure_ascii=False, indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
