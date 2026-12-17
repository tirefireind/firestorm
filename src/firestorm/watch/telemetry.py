"""Time spent in known pipeline phases for a prime's tasks.

The first applicable phase wins when evidence overlaps. Unobserved intervals retain
their own total, so older tasks do not invent wait time from missing observations.
"""

from __future__ import annotations

import math
import re
import sqlite3
from collections import Counter, defaultdict
from contextlib import closing
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

from firestorm.watch import commands
from firestorm.watch.cases import WatchStore, read_only
from firestorm.watch.config import REVIEW, SUPERVISE

_ACTIVE = ("mend_test", "rebase_churn", "mend_code", "review_active")
_WAIT = ("merge_wait", "ci_tail_wait", "settle_wait", "review_wait", "queue_wait")
_PHASES = (*_ACTIVE, *_WAIT, "unattributed")
_TEST_COMMAND = re.compile(
    r"\b(?:bazel(?:isk)?\b[^\n;&|]*\btest\b|cargo\s+test\b|"
    r"pytest\b|(?:npm|pnpm|yarn)\s+(?:run\s+)?test\b|go\s+test\b)"
)
Interval = tuple[str, datetime, datetime]


def _time(value: str | None) -> datetime | None:
    if not value:
        return None
    stamp = datetime.fromisoformat(value)
    return stamp if stamp.tzinfo else stamp.replace(tzinfo=timezone.utc)


def _span(intervals: list[Interval], phase: str, start: str | None, end: str | None, now: datetime) -> None:
    if began := _time(start):
        until = _time(end) or now
        if until > began:
            intervals.append((phase, began, until))


def _account(intervals: list[Interval], start: datetime, end: datetime) -> dict[str, float]:
    events: dict[datetime, Counter[str]] = defaultdict(Counter)
    events[start], events[end] = Counter(), Counter()
    for phase, began, until in intervals:
        began, until = max(began, start), min(until, end)
        if began < until:
            events[began][phase] += 1
            events[until][phase] -= 1
    totals = dict.fromkeys(_PHASES, 0.0)
    present: Counter[str] = Counter()
    previous = start
    for at, changes in sorted(events.items()):
        phase = next((name for name in _PHASES if present[name] > 0), "unattributed")
        totals[phase] += (at - previous).total_seconds()
        present.update(changes)
        previous = at
    return {f"{phase}_s": round(seconds, 3) for phase, seconds in totals.items()}


def _tests(store: Any, session: str, intervals: list[Interval], start: datetime, end: datetime) -> None:
    running: dict[str, datetime] = {}
    for row in store.q.telemetry_tool_events(session_id=session).fetchall():
        if not row.tool_call_id:
            continue
        stamp = _time(row.at)
        if row.kind == "tool_execution_start":
            if stamp and row.tool_name == "bash" and _TEST_COMMAND.search(row.command or ""):
                running[row.tool_call_id] = max(start, stamp)
        elif began := running.pop(row.tool_call_id, None):
            until = min(stamp or end, end)
            if began < until:
                intervals.append(("mend_test", began, until))
    intervals.extend(("mend_test", began, end) for began in running.values() if began < end)


def _task(watch: WatchStore, store: Any, task: Any, reviewers: list[str], now: datetime) -> dict[str, Any]:
    start = _time(task.created_at) or now
    end = max(start, min(_time(task.closed_at) or now, now))
    intervals: list[Interval] = []
    own, pr = task.watch_id, task.pr
    cases = watch.mends.for_span(own, task.task)
    for case in cases:
        pr = pr or case.pr
        phase = "rebase_churn" if case.kind == "rebase" else "mend_code"
        _span(intervals, phase, case.started_at, case.finished_at, end)
        if case.kind != "rebase":
            _tests(
                store,
                case.activation_id,
                intervals,
                max(_time(case.started_at) or start, start),
                min(_time(case.finished_at) or end, end),
            )
    item = f"span:{task.task}"
    pull_item = f"pr:{pr}" if pr is not None else ""
    for key in (item, pull_item):
        for row in watch.q.pipeline_phases(watch_id=own, item=key).fetchall():
            _span(intervals, row.phase, row.started_at, row.finished_at, end)
    if pending := watch.q.pipeline_current_queue(job_id=own, item=item):
        _span(intervals, "queue_wait", pending.waiting_since, None, end)

    review_runs = 0
    if pr is not None:
        for reviewer in reviewers:
            observed = watch.q.pipeline_phases(watch_id=reviewer, item=pull_item).fetchall()
            for row in observed:
                _span(intervals, row.phase, row.started_at, row.finished_at, end)
            for review in watch.q.cases_for_pull(watch_id=reviewer, pr=pr).fetchall():
                began = _time(review.started_at)
                if began is None or not start <= began <= end:
                    continue
                review_runs += 1
                _span(intervals, "review_active", review.started_at, review.finished_at, end)
                if not observed:
                    # Older running installations have head observations and cases, even without phase history.
                    seen = watch.q.head_first_seen(watch_id=reviewer, pr=pr, head_sha=review.head_sha)
                    if seen:
                        _span(intervals, "review_wait", seen.first_seen_at, review.started_at, end)
    rebases = watch.q.pipeline_rebases(watch_id=own, span=task.task).fetchall()
    by_resolver = sum(row.activation_id is not None or row.state == "escalated" for row in rebases)
    fast = sum(row.state == "published" and row.activation_id is None for row in rebases)
    metrics = _account(intervals, start, end)
    return {
        "task": task.task,
        "title": task.title,
        "state": task.state,
        "pr": pr,
        "created_at": task.created_at,
        "closed_at": task.closed_at,
        "lead_time_s": round((end - start).total_seconds(), 3),
        **metrics,
        "mend_active_s": round(metrics["mend_code_s"] + metrics["mend_test_s"], 3),
        "review_runs": review_runs,
        "rebase_count": by_resolver + fast,
        "fast_rebases": fast,
        "escalated_rebases": by_resolver,
    }


def _summary(tasks: list[dict[str, Any]], merges: int) -> dict[str, Any]:
    merged = sorted(task["lead_time_s"] for task in tasks if task["state"] == "merged")
    total = sum(task["lead_time_s"] for task in tasks)
    active = sum(task[phase + "_s"] for task in tasks for phase in _ACTIVE)
    waiting = sum(task[phase + "_s"] for task in tasks for phase in _WAIT)
    mend = sum(task["mend_active_s"] for task in tasks)
    prs = {task["pr"] for task in tasks if task["pr"] is not None}

    def percentile(fraction: float) -> float | None:
        if not merged:
            return None
        rank = fraction * (len(merged) - 1)
        lower, upper = math.floor(rank), math.ceil(rank)
        return round(merged[lower] + (merged[upper] - merged[lower]) * (rank - lower), 3)

    def per_pr(field: str) -> float | None:
        return (
            round(sum(max(task[field] for task in tasks if task["pr"] == pr) for pr in prs) / len(prs), 2)
            if prs
            else None
        )

    def pct(value: float, maximum: float) -> float | None:
        return round(100 * value / maximum, 1) if maximum else None

    return {
        "open_tasks": len(tasks) - len(merged),
        "merged_tasks": len(merged),
        "merges_24h": merges,
        "lead_time_p50_s": percentile(0.5),
        "lead_time_p90_s": percentile(0.9),
        "active_pct": pct(active, total),
        "wait_pct": pct(waiting, total),
        "unattributed_pct": pct(max(0, total - active - waiting), total),
        "reviews_per_pr": per_pr("review_runs"),
        "rebases_per_pr": per_pr("rebase_count"),
        "mend_test_pct": pct(sum(task["mend_test_s"] for task in tasks), mend),
    }


def read_telemetry(path: Path | None, store: Any, job_id: str, *, now: datetime | None = None) -> dict[str, Any] | None:
    """Read open tasks and up to 20 recent merges, scoped to the storm's repository."""
    if path is None or not path.is_file() or not store.job(job_id):
        return None
    try:
        config = commands.job_settings(store, job_id, instance_root=path.parent)
    except ValueError:
        return None
    if config.kind != SUPERVISE or config.interactive:
        return None
    reviewers = []
    for job in store.jobs():
        if job["tracker"] != f"forgejo:{config.repo}":
            continue
        try:
            review = commands.job_settings(store, job["id"], instance_root=path.parent)
        except ValueError:
            continue
        if review.kind == REVIEW and review.repo_key == config.repo_key:
            reviewers.append(job["id"])
    now = now or datetime.now(timezone.utc)
    with closing(read_only(path, database="dispatch")) as db:
        try:
            watch = WatchStore(db, migrate=False)
            tasks = [
                _task(watch, store, task, reviewers, now) for task in watch.q.pipeline_tasks(watch_id=job_id).fetchall()
            ]
            recent = watch.q.pipeline_merged_since(watch_id=job_id, since=(now - timedelta(days=1)).isoformat())
        except sqlite3.OperationalError:
            return None
    return {
        "job_id": job_id,
        "as_of": now.isoformat(),
        "tasks": tasks,
        "summary": _summary(tasks, recent.total if recent else 0),
    }
