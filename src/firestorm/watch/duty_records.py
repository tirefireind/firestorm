"""Incremental projection of coordination journals and scoped disposition observations."""

from __future__ import annotations

import json
import logging
import sqlite3
from contextlib import closing
from dataclasses import asdict
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

from firestorm._watch_queries import Queries

from firestorm.connections import read_only
from firestorm.watch.prime_duty import Projection, Span, summarize

log = logging.getLogger(__name__)
PAGE_SIZE = 8192
HISTORY = timedelta(hours=26)


def _timestamp(at: str) -> float:
    dt = datetime.fromisoformat(at)
    return (dt if dt.tzinfo is not None else dt.replace(tzinfo=timezone.utc)).timestamp()


def project(
    records: Any,
    web: Any,
    watch_id: str,
    now: datetime,
    settled: dict[str, tuple[int, float]],
) -> None:
    """Process one page per recent activation, in an atomic cursor/span transaction."""
    cutoff = now - HISTORY
    since = cutoff.isoformat()
    cutoff_s = cutoff.timestamp()
    for head in records.q.coordination_duty_heads(watch_id=watch_id, since=since).fetchall():
        activation = head.activation_id
        prior = records.q.coordination_duty_cursor(activation_id=activation)
        after = prior.event_seq if prior else 0
        events = web.q.prime_duty_events(session_id=activation, after=after, limit=PAGE_SIZE).fetchall()
        observed = settled.get(activation)
        if not (events or observed):
            continue
        state = Projection(**json.loads(prior.projection)) if prior else Projection(activation)
        spans = []
        for event in events:
            after = event.seq
            if event.sequence is None or event.at is None:
                continue
            spans.extend(
                state.observe(
                    {
                        "sequence": event.sequence,
                        "at": _timestamp(event.at),
                        "kind": event.kind,
                        "role": event.role,
                        "delta": (event.delta_type or "").endswith("_delta"),
                        "duration_ms": event.duration_ms,
                        "first_output": _timestamp(event.first_output_at) if event.first_output_at else None,
                        "aborted": event.aborted,
                        "tool": event.tool,
                        "action": event.tool_action,
                    },
                    # Ingestion checks the full journal sequence before omitting updates.
                    sparse=True,
                )
            )
        idle = prior.idle_through if prior and state.phase == "settled_idle" else None
        if observed and state.phase == "settled_idle" and state.sequence == observed[0]:
            idle = observed[1]
        if not events and prior and idle == prior.idle_through:
            continue
        with records.db:
            for span in spans:
                if span.end < cutoff_s:
                    continue
                records.q.insert_coordination_duty_span(
                    watch_id=watch_id,
                    activation_id=activation,
                    kind=span.kind,
                    started=span.start,
                    ended=span.end,
                    label=span.label,
                    reported_s=span.reported_s,
                )
            records.q.save_coordination_duty_cursor(
                activation_id=activation,
                watch_id=watch_id,
                event_seq=after,
                projection=json.dumps(asdict(state)),
                idle_through=idle,
            )


def observe_decision(
    store: Any,
    watch_id: str,
    *,
    source: str,
    scope: str,
    kind: str,
    label: str,
    now: datetime,
    max_gap_s: int,
) -> None:
    """Observe a scoped state. Gaps split coverage without resetting its evidenced age."""
    at = now.timestamp()
    try:
        with store.db:
            prior = store.q.latest_coordination_decision(watch_id=watch_id, source=source)
            if prior and at <= prior.observed:
                return
            if kind == "unknown" and (prior is None or prior.kind == "unknown"):
                return
            same_scope = prior is not None and prior.scope == scope
            same_state = same_scope and prior.kind == kind
            since = prior.since if same_scope and prior.kind in {"outstanding", "unknown"} else at
            contiguous = prior is not None and at - prior.observed <= max_gap_s
            if contiguous and (same_scope or source == "storm_pause"):
                store.q.extend_coordination_decision(
                    watch_id=watch_id, source=source, started=prior.started, observed=at
                )
                if same_state:
                    return
            store.q.insert_coordination_decision(
                watch_id=watch_id,
                source=source,
                scope=scope,
                kind=kind,
                label=label,
                since=since if kind in {"outstanding", "unknown"} else at,
                started=at,
                observed=at,
            )
    except sqlite3.Error:
        log.exception("could not record coordination decision for %s", watch_id)


def read(path: Path | None, web: Any, watch_id: str, start: datetime, end: datetime) -> dict[str, Any]:
    """Read projected intervals and grade receipts without opening runner transcripts."""
    a, b = start.timestamp(), end.timestamp()
    spans: list[Span] = []
    decisions: list[Span] = []
    latest = None
    if path is not None and path.is_file():
        try:
            with closing(read_only(path, database="dispatch")) as db:
                q = Queries(db)
                if q.coordination_telemetry_ready():
                    duty_spans, cursors = q.coordination_duty_spans, q.coordination_duty_cursors
                    decision_spans, decision_at = q.coordination_decision_spans, q.coordination_decision_at
                else:
                    duty_spans, cursors = q.previous_coordination_duty_spans, q.previous_coordination_duty_cursors
                    decision_spans = q.previous_coordination_decision_spans
                    decision_at = q.previous_coordination_decision_at
                spans = [
                    Span(r.kind, r.started, r.ended, r.activation_id, r.label, r.reported_s)
                    for r in duty_spans(watch_id=watch_id, since=a, until=b).fetchall()
                ]
                for row in cursors(watch_id=watch_id).fetchall():
                    state = Projection(**json.loads(row.projection))
                    through = None
                    if state.phase == "settled_idle" and row.idle_through is not None:
                        through = max(state.seen or 0, row.idle_through)
                    spans.extend(state.open_spans(through))
                decisions = [
                    Span(r.kind, r.started, r.observed, label=r.label, decision_since=r.since)
                    for r in decision_spans(watch_id=watch_id, since=a, until=b).fetchall()
                ]
                latest = decision_at(watch_id=watch_id, source="leading_handoff", at=b)
        except sqlite3.OperationalError:
            # A dispatch database may predate telemetry altogether.
            pass
    command_start = min((span.start for span in spans if span.kind == "wake"), default=a)
    since = _sql_time(min(a, command_start))
    command_end = max((span.end for span in spans if span.kind == "wake"), default=b)
    until = _sql_time(max(b, command_end) + 1)
    commands = [
        (_timestamp(r.created_at), r.action, r.grade or "", r.activation_id)
        for r in web.wq.job_commands_in_window(job_id=watch_id, since=since, until=until).fetchall()
    ]
    report = summarize(a, b, spans, commands=commands, decisions=decisions)
    report["last_evidenced_decision"] = (
        {
            "label": latest.label,
            "scope": latest.scope,
            "age_s": round(min(b, latest.observed) - latest.since, 3),
            "observed_at": datetime.fromtimestamp(min(b, latest.observed), timezone.utc).isoformat(),
        }
        if latest and latest.kind == "outstanding" and latest.observed >= a
        else None
    )
    return report


def _sql_time(at: float) -> str:
    return datetime.fromtimestamp(at, timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
