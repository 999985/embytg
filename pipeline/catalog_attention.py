"""Read-only attention/case projections for the EmbyTG operator workbench.

This module deliberately has no write path.  It turns the existing
control-tower snapshot into stable, object-oriented attention items so the
frontend can show one queue of things that need a decision.  Existing tower
fields remain the compatibility contract; ``attention`` and ``cases`` are an
additive projection.
"""

from __future__ import annotations

import hashlib
import time
from typing import Any, Mapping

SEVERITY_RANK = {"critical": 0, "warning": 1, "info": 2, "normal": 3}
DEFAULT_MAX_AGE = 300


def case_id(object_kind: str, object_key: Any) -> str:
    """Return a stable, opaque identifier for one operator object.

    The readable key is kept separately as ``object_key``.  Hashing the ID
    avoids putting paths, titles, or other potentially sensitive values into
    URLs while remaining deterministic across snapshots.
    """

    kind = str(object_kind or "object").strip().lower() or "object"
    key = str(object_key or "unknown").strip() or "unknown"
    digest = hashlib.sha256(f"{kind}:{key}".encode("utf-8")).hexdigest()[:24]
    return f"case-{kind}-{digest}"


def _age(generated_at: Any, now: int) -> int | None:
    if not isinstance(generated_at, (int, float)) or isinstance(generated_at, bool):
        return None
    return max(0, int(now - generated_at))


def _evidence(kind: str, generated_at: Any, now: int, **extra: Any) -> dict[str, Any]:
    item = dict(kind=kind, generated_at=generated_at if isinstance(generated_at, (int, float)) else None,
                age_seconds=_age(generated_at, now))
    item.update(extra)
    return item


def action_eligibility(item: Mapping[str, Any], now: int | float | None = None) -> dict[str, Any]:
    """Evaluate whether an action may rely on the item's current evidence.

    Stale/unknown evidence is safe to display but cannot silently authorize a
    write.  Callers can refresh the referenced source and re-evaluate.
    """

    current = int(time.time() if now is None else now)
    blocker = str(item.get("blocker") or "")
    evidence = item.get("evidence")
    ages = [row.get("age_seconds") for row in evidence if isinstance(row, Mapping)
            and isinstance(row.get("age_seconds"), (int, float))] if isinstance(evidence, list) else []
    max_age = item.get("max_age_seconds", DEFAULT_MAX_AGE)
    try:
        max_age = max(1, int(max_age))
    except (TypeError, ValueError):
        max_age = DEFAULT_MAX_AGE
    oldest = max(ages) if ages else None
    stale = blocker in {"stale_evidence", "unknown_evidence", "stale"}
    stale = stale or bool(oldest is None and evidence) or bool(oldest is not None and oldest > max_age)
    if stale:
        return dict(eligible=False, reason="evidence_stale", required_refresh=True,
                    evidence_age_seconds=oldest, max_age_seconds=max_age, checked_at=current)
    if blocker in {"cooldown", "paused", "budget", "source", "waiting"}:
        return dict(eligible=False, reason=blocker, required_refresh=False,
                    evidence_age_seconds=oldest, max_age_seconds=max_age, checked_at=current)
    return dict(eligible=True, reason="ready", required_refresh=False,
                evidence_age_seconds=oldest, max_age_seconds=max_age, checked_at=current)


def _item(*, object_kind: str, object_key: Any, title: str, severity: str, state: str,
          blocker: str, detail: str, evidence: list[dict[str, Any]], now: int,
          next_action: Mapping[str, Any] | None = None, next_retry_at: Any = None,
          priority: int = 0, max_age_seconds: int = DEFAULT_MAX_AGE, audit_ids: list[Any] | None = None,
          **extra: Any) -> dict[str, Any]:
    item: dict[str, Any] = dict(
        case_id=case_id(object_kind, object_key),
        object_key=str(object_key), object_kind=object_kind, title=title,
        severity=severity, state=state, blocker=blocker, detail=detail,
        evidence=evidence, next_action=dict(next_action or {}),
        next_retry_at=next_retry_at, audit_ids=list(audit_ids or []),
        priority=priority, max_age_seconds=max_age_seconds, generated_at=now,
    )
    item.update(extra)
    eligibility = action_eligibility(item, now)
    item.update(eligibility)
    item['action_eligible'] = bool(eligibility.get('eligible'))
    return item


def _source_map(tower: Mapping[str, Any]) -> dict[str, Mapping[str, Any]]:
    sections = tower.get("sections")
    if isinstance(sections, Mapping) and sections:
        return {str(key): value for key, value in sections.items() if isinstance(value, Mapping)}
    sources = tower.get("sources")
    if isinstance(sources, list):
        return {str(row.get("key")): row for row in sources if isinstance(row, Mapping) and row.get("key")}
    return {}


def from_tower(tower: Mapping[str, Any], now: int | float | None = None) -> dict[str, list[dict[str, Any]]]:
    """Build additive attention/cases fields from a tower result."""

    current = int(time.time() if now is None else now)
    items: list[dict[str, Any]] = []
    sources = _source_map(tower)
    source_labels = {
        "overview": "总览数据", "tasks": "任务状态", "infra": "基础设施",
        "review": "异常摘要", "health": "资源健康", "queue": "候选队列",
    }
    source_routes = {
        "overview": "#home", "tasks": "#upload", "infra": "#ops",
        "review": "#review", "health": "#health", "queue": "#queue",
    }
    for key, source in sources.items():
        if not source.get("stale") and source.get("available", True):
            continue
        age = source.get("age_seconds")
        detail = source.get("error") or (
            f"{source_labels.get(key, key)}数据已超过 {age} 秒未更新。" if age is not None
            else f"{source_labels.get(key, key)}没有可确认的更新时间。")
        severity = "critical" if key == "infra" and source.get("error") else "warning"
        items.append(_item(
            object_kind="section", object_key=key, title=f"{source_labels.get(key, key)}数据过期",
            severity=severity, state="stale" if source.get("stale") else "unknown",
            blocker="stale_evidence" if source.get("stale") else "unknown_evidence",
            detail=detail, evidence=[_evidence(key, source.get("generated_at"), current,
                                               available=source.get("available", True))],
            now=current, next_action={"label": "刷新数据", "href": source_routes.get(key, "#home")},
            priority=30 if key in {"health", "queue"} else 20, max_age_seconds=int(source.get("stale_after") or DEFAULT_MAX_AGE),
            source_key=key,
        ))

    for job in tower.get("jobs", tower.get("active_jobs", [])) or []:
        if not isinstance(job, Mapping) or not job.get("progress_stale"):
            continue
        key = job.get("taskId") or job.get("run") or job.get("title") or "unknown"
        title = f"{job.get('title') or '未命名任务'} {job.get('episode') or ''}".strip()
        items.append(_item(
            object_kind="task", object_key=key, title=title, severity="warning",
            state="blocked", blocker="stale_task",
            detail="任务缺少进度时间或超过 5 分钟没有新进度。",
            evidence=[_evidence("task", job.get("updated"), current, worker=job.get("worker"), stage=job.get("stage"))],
            now=current, next_action={"label": "查看任务", "href": f"#upload?run={key}"},
            priority=50, task_id=key,
        ))

    blocker_kinds = {
        "paused-": "worker", "media-mount-unavailable": "infra",
        "service-": "service", "health-": "health",
        "identity-review": "review",
    }
    blocker_ids: set[str] = set()
    for blocker in tower.get("blockers", []) or []:
        if not isinstance(blocker, Mapping):
            continue
        ident = str(blocker.get("id") or "blocker")
        blocker_ids.add(ident)
        if ident == "stale-task-progress":
            continue
        kind = next((value for prefix, value in blocker_kinds.items() if ident.startswith(prefix)), "blocker")
        object_key = ident
        section = str(blocker.get("section") or kind)
        source = sources.get(section, {})
        evidence_stamp = blocker.get("generated_at") or source.get("generated_at")
        state = "waiting" if ident.startswith("paused-") or ident == "health-running" else "detected"
        blocker_state = "paused" if ident.startswith("paused-") else ("waiting" if state == "waiting" else ident)
        items.append(_item(
            object_kind=kind, object_key=object_key, title=str(blocker.get("title") or ident),
            severity=str(blocker.get("severity") or "warning"), state=state,
            blocker=blocker_state, detail=str(blocker.get("detail") or "需要查看当前阻塞项。"),
            evidence=[_evidence(section, evidence_stamp, current, count=blocker.get("count"))], now=current,
            next_action={"label": "查看详情", "href": blocker.get("href") or {
                "tasks": "#upload", "infra": "#ops", "health": "#health",
                "review": "#review"}.get(section, "#home")},
            priority=40, blocker_id=ident,
        ))

    task_data = tower.get("task_data") or {}
    channels = task_data.get("channels") if isinstance(task_data, Mapping) else tower.get("channels")
    for channel in channels or []:
        if not isinstance(channel, Mapping) or not channel.get("paused"):
            continue
        name = str(channel.get("name") or "执行节点")
        if f"paused-{name}" in blocker_ids:
            continue
        items.append(_item(
            object_kind="worker", object_key=name, title=f"{name} 已暂停", severity="warning",
            state="waiting", blocker="paused", detail=f"{name} 当前暂停接收新任务。",
            evidence=[_evidence("tasks", sources.get("tasks", {}).get("generated_at"), current, worker=name)],
            now=current, next_action={"label": "查看任务中心", "href": "#upload?panel=nodes"}, priority=40,
        ))

    health = tower.get("health") or {}
    if isinstance(health, Mapping) and health.get("busy") and "health-running" not in blocker_ids:
        items.append(_item(
            object_kind="health", object_key="compare", title="资源健康任务正在执行", severity="info",
            state="running", blocker="waiting", detail="已有资源健康任务正在执行，等待结果。",
            evidence=[_evidence("health", health.get("generated_at"), current)], now=current,
            next_action={"label": "查看资源健康", "href": "#health"}, priority=10,
        ))
    failed = health.get("failed") if isinstance(health, Mapping) else None
    if isinstance(failed, int) and failed > 0 and "health-failed" not in blocker_ids:
        items.append(_item(
            object_kind="health", object_key="failed", title="资源健康存在失败项", severity="warning",
            state="detected", blocker="health_failed", detail=f"最近一次健康任务有 {failed} 项失败。",
            evidence=[_evidence("health", health.get("generated_at"), current, failed=failed)], now=current,
            next_action={"label": "查看失败项", "href": "#health?tab=failed"}, priority=35,
        ))

    review = tower.get("review") or {}
    review_total = sum(value for value in (review.get("movies"), review.get("episodes"))
                       if isinstance(value, int) and value > 0) if isinstance(review, Mapping) else 0
    if review_total and "identity-review" not in blocker_ids:
        items.append(_item(
            object_kind="review", object_key="identity", title="资源存在未匹配编号", severity="info",
            state="waiting", blocker="identity_review", detail=f"有 {review_total} 项资源缺少 TMDB 编号；系统持续跟踪匹配状态，无法安全匹配时会交给自动代理。",
            evidence=[_evidence("review", review.get("timestamp"), current, count=review_total)], now=current,
            next_action={"label": "查看异常总览", "href": "#review"}, priority=25,
        ))

    def sort_key(row: Mapping[str, Any]) -> tuple[Any, ...]:
        ages = [e.get("age_seconds") or 0 for e in row.get("evidence", [])
                if isinstance(e, Mapping)]
        return (SEVERITY_RANK.get(str(row.get("severity")), 9),
                -max(ages or [0]), -int(row.get("priority") or 0),
                str(row.get("case_id")))
    items.sort(key=sort_key)
    return {"attention": items, "cases": items}


def collect(database: str, now: int | float | None = None) -> dict[str, Any]:
    """Collect the current tower and return its additive case projection."""

    import catalog_control_tower

    tower = catalog_control_tower.collect(database, now=now)
    tower.update(from_tower(tower, now=now))
    return tower
