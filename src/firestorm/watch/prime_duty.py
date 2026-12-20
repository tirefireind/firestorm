"""Observe prime runner lifecycles and account for elapsed wall time."""

from __future__ import annotations

from bisect import bisect_left
from collections import defaultdict
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any

WINDOW_SECONDS = 600
PHASES = ("streaming", "before_output", "occupied", "settled_idle")
_READ_TOOLS = frozenset({"firestorm_look", "ledger_read", "read", "grep", "ls", "find"})


@dataclass(frozen=True)
class Span:
    kind: str
    start: float
    end: float
    activation: str = ""
    label: str = ""
    reported_s: float | None = None
    decision_since: float | None = None

    @property
    def since(self) -> float:
        return self.start if self.decision_since is None else self.decision_since


@dataclass
class Projection:
    """Checkpoint one activation. Only account for time through observed events."""

    activation: str = ""
    sequence: int = 0
    seen: float | None = None
    phase: str | None = None
    phase_at: float | None = None
    ready: bool = False
    wake: float | None = None
    call: float | None = None
    retry: bool = False
    other_tools: bool = False

    def _phase(self, phase: str | None, at: float) -> list[Span]:
        spans = self.open_spans(at)
        self.phase, self.phase_at = phase, at
        return spans

    def open_spans(self, through: float | None = None) -> list[Span]:
        end = self.seen if through is None else through
        if self.phase is None or self.phase_at is None or end is None or end <= self.phase_at:
            return []
        return [Span(self.phase, self.phase_at, end, self.activation)]

    def observe(self, event: dict[str, Any], *, sparse: bool = False) -> list[Span]:
        sequence, at, kind = event["sequence"], event["at"], event["kind"]
        if sequence <= self.sequence:
            return []
        spans = []
        if (not sparse and sequence != self.sequence + 1) or (self.seen is not None and at < self.seen):
            spans.extend(self.open_spans())
            self.phase = self.phase_at = self.wake = self.call = None
            self.ready = self.retry = self.other_tools = False
        previous = self.seen
        self.sequence, self.seen = sequence, at
        if kind == "tool_execution_start" and self.wake is not None:
            name = event.get("tool")
            self.other_tools |= name not in _READ_TOOLS and (
                name != "firestorm_supervise" or event.get("action") != "grade_turn"
            )
        elif kind == "runner_ready":
            if self.ready and previous is not None:
                spans.extend(self._phase(None, previous))
                self.wake = self.call = None
                self.retry = False
            self.ready = True
            spans.extend(self._phase("settled_idle", at))
        elif kind == "agent_start":
            self.ready = True
            self.wake, self.call, self.other_tools = at, None, False
            spans.append(Span("wake_started", at, at, self.activation))
            spans.extend(self._phase("occupied", at))
        elif kind == "turn_start" and self.wake is not None:
            self.call = at
            spans.extend(self._phase("before_output", at))
        elif kind == "message_update" and event.get("delta") and self.phase == "before_output":
            spans.extend(self._phase("streaming", at))
        elif kind == "message_end" and event.get("role") == "assistant" and self.call is not None:
            first_output = event.get("first_output")
            if self.phase == "before_output" and first_output is not None and self.call <= first_output <= at:
                spans.extend(self._phase("streaming", first_output))
            duration = event.get("duration_ms")
            reported = duration / 1000 if type(duration) in (float, int) and duration >= 0 else None
            spans.append(Span("call", self.call, at, self.activation, reported_s=reported))
            self.call = None
            spans.extend(self._phase("occupied", at))
        elif kind == "auto_retry_start":
            self.call, self.retry = None, True
            spans.extend(self._phase("occupied", at))
        elif kind == "auto_retry_end":
            self.retry = False
            spans.extend(self._phase("occupied" if self.wake is not None else self._settled(), at))
        elif kind in {"agent_end", "agent_settled"}:
            if kind == "agent_settled" and event.get("aborted") and previous is not None:
                spans.extend(self._phase(None, previous))
            if kind == "agent_end" and self.wake is not None:
                label = "other_tools" if self.other_tools else "read_tools"
                spans.append(Span("wake", self.wake, at, self.activation, label))
            self.wake = self.call = None
            spans.extend(self._phase("occupied" if self.retry else self._settled(), at))
        elif kind in {"runner_stop_requested", "runner_suspended", "runner_exit"}:
            if kind == "runner_exit" and self.phase in {"streaming", "before_output"} and previous is not None:
                spans.extend(self._phase(None, previous))
            self.ready = self.retry = False
            self.wake = self.call = None
            spans.extend(self._phase(None, at))
        elif kind == "runner_resumed":
            # Delivery of the resume signal does not establish Pi's current phase.
            spans.extend(self._phase(None, at))
        return spans

    def _settled(self) -> str | None:
        return "settled_idle" if self.ready else None


def _segments(spans: list[Span], start: float, end: float, kinds: tuple[str, ...]):
    """Union nested intervals, with the first phase winning concurrent evidence."""
    changes = defaultdict(list)
    changes[start]
    changes[end]
    for span in spans:
        if span.kind in kinds and span.end > start and span.start < end:
            changes[max(start, span.start)].append((span.kind, 1))
            changes[min(end, span.end)].append((span.kind, -1))
    active = defaultdict(int)
    previous = start
    for at in sorted(changes):
        if at > previous:
            phase = next((kind for kind in kinds if active[kind]), None)
            yield previous, at, phase
        for kind, change in changes[at]:
            active[kind] += change
        previous = at


def summarize(
    start: float,
    end: float,
    spans: list[Span],
    *,
    commands: list[tuple[float, str, str, str]] | None = None,
    decisions: list[Span] | None = None,
) -> dict[str, Any]:
    """Return UTC-aligned ten-minute samples plus one wall-clock rollup."""
    if not start < end:
        raise ValueError("prime duty window must have a positive duration")
    decision_spans = decisions or []
    outcomes = _wake_outcomes(spans, commands or [])
    wait_kinds = ("verified_wait", "verified_suspension")
    suspensions = [span for span in decision_spans if span.kind == "verified_suspension"]
    phases = [
        (a, b, phase if phase in PHASES else None)
        for a, b, phase in _segments(spans + suspensions, start, end, ("verified_suspension", *PHASES))
    ]
    decision_phases = list(_segments(decision_spans, start, end, ("outstanding", *wait_kinds, "clear")))
    waits = [(a, b) for a, b, state in _segments(decision_spans, start, end, wait_kinds) if state]
    windows = []
    boundary = start
    while boundary < end:
        stop = min(end, (int(boundary // WINDOW_SECONDS) + 1) * WINDOW_SECONDS)
        windows.append(
            _window(boundary, stop, phases, decision_phases, decision_spans, waits, outcomes, commands or [])
        )
        boundary = stop
    return {
        "window_seconds": WINDOW_SECONDS,
        "windows": windows,
        "rollup": _window(start, end, phases, decision_phases, decision_spans, waits, outcomes, commands or []),
    }


def _wake_outcomes(spans: list[Span], commands: list[tuple[float, str, str, str]]) -> list[Span]:
    by_activation = defaultdict(list)
    for at, action, grade, activation in sorted(commands):
        by_activation[activation].append((at, action, grade))
    times = {activation: [row[0] for row in rows] for activation, rows in by_activation.items()}
    found = [span for span in spans if span.kind in ("call", "wake_started", "wake")]
    for wake in (span for span in found.copy() if span.kind == "wake"):
        marks = times.get(wake.activation, ())
        first, last = bisect_left(marks, int(wake.start)), bisect_left(marks, int(wake.end) + 1)
        actions = by_activation[wake.activation][first:last]
        if actions and all(action == "grade_turn" and grade == "verified_wait" for _, action, grade in actions):
            label = "read_grade_wait" if wake.label == "read_tools" else "wait_grade_only"
            found.append(Span(label, wake.start, wake.end, wake.activation))
    return found


def _intersection(start: float, end: float, a: float, b: float) -> float:
    return max(0.0, min(end, b) - max(start, a))


def _window(start, end, phases, decision_phases, decisions, waits, outcomes, commands) -> dict[str, Any]:
    stats: dict[str, Any] = {
        "start": start,
        "end": end,
        "start_utc": datetime.fromtimestamp(start, timezone.utc).isoformat(timespec="seconds"),
        "end_utc": datetime.fromtimestamp(end, timezone.utc).isoformat(timespec="seconds"),
        "elapsed_s": end - start,
    }
    stats.update({f"{phase}_s": 0.0 for phase in (*PHASES, "unavailable_or_unknown")})
    idle = []
    for a, b, phase in phases:
        elapsed = _intersection(start, end, a, b)
        stats[f"{phase or 'unavailable_or_unknown'}_s"] += elapsed
        if elapsed and phase == "settled_idle":
            idle.append((max(a, start), min(b, end)))
    stats.update(decision_idle_s=0.0, decision_unknown_s=0.0, verified_wait_s=0.0, verified_wait_idle_s=0.0)
    for a, b, phase in decision_phases:
        elapsed = _intersection(start, end, a, b)
        if phase == "outstanding":
            stats["decision_idle_s"] += sum(_intersection(a, b, x, y) for x, y in idle)
        elif phase is None:
            stats["decision_unknown_s"] += elapsed
    for a, b in waits:
        stats["verified_wait_s"] += _intersection(start, end, a, b)
        stats["verified_wait_idle_s"] += sum(_intersection(a, b, x, y) for x, y in idle)
    oldest = min(
        (span for span in decisions if span.kind == "outstanding" and span.start < end <= span.end),
        key=lambda span: span.since,
        default=None,
    )
    stats["oldest_decision_s"] = end - oldest.since if oldest else None
    stats["oldest_decision"] = oldest.label if oldest else None
    stats.update(
        wakes_started=0,
        wakes_completed=0,
        wake_s=0.0,
        wait_grade_only_wakes=0,
        wait_grade_only_s=0.0,
        read_grade_wait_wakes=0,
        read_grade_wait_s=0.0,
        calls_completed=0,
        measured_call_s=0.0,
        reported_call_s=0.0,
        measured_reported_call_s=0.0,
    )
    for span in outcomes:
        completed = start <= span.end < end
        elapsed = _intersection(start, end, span.start, span.end)
        if span.kind == "call":
            stats["calls_completed"] += completed
            stats["measured_call_s"] += elapsed
            if completed and span.reported_s is not None:
                stats["reported_call_s"] += span.reported_s
                stats["measured_reported_call_s"] += span.end - span.start
        elif span.kind == "wake_started":
            stats["wakes_started"] += completed
        elif span.kind == "wake":
            stats["wakes_completed"] += completed
            stats["wake_s"] += elapsed
        else:
            stats["wait_grade_only_wakes"] += completed
            stats["wait_grade_only_s"] += elapsed
            if span.kind == "read_grade_wait":
                stats["read_grade_wait_wakes"] += completed
                stats["read_grade_wait_s"] += elapsed
    grades = defaultdict(int)
    for at, action, grade, _ in commands:
        if start <= at < end and action == "grade_turn":
            grades[grade] += 1
    stats["self_reported_grades"] = dict(grades)
    return {
        key: round(value, 3) if isinstance(value, float) and key not in {"start", "end", "elapsed_s"} else value
        for key, value in stats.items()
    }
