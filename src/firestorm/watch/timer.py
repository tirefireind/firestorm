"""Deterministic, UTC-aligned event production for a named timer source."""

from __future__ import annotations

import json
import re
from collections.abc import Mapping
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING, Any, ClassVar

from firestorm.watch.sources import EventRecord

if TYPE_CHECKING:
    from firestorm.bundles.rule_graph import RuleGraph

_EPOCH = datetime(1970, 1, 1, tzinfo=UTC)
_SECOND = timedelta(seconds=1)
_POLICIES = ("skip", "coalesce", "catch_up")


def encode_json(value: Any) -> str:
    """Canonical JSON for timer inputs and results; no coercion of dictionary keys."""

    def check(node: Any) -> None:
        if isinstance(node, dict):
            if any(not isinstance(key, str) for key in node):
                raise ValueError("JSON dictionaries require string keys")
            for child in node.values():
                check(child)
        elif isinstance(node, (list, tuple)):
            for child in node:
                check(child)

    check(value)
    return json.dumps(value, allow_nan=False, sort_keys=True)


@dataclass(frozen=True)
class TimerBatch:
    """The next checkpoint includes deliberately skipped slots, even in an empty batch."""

    cursor: str
    records: list[EventRecord[Any]]


@dataclass(frozen=True)
class TimerSource:
    """A poll-only source. A missing cursor starts the schedule without historical events.

    Slot boundaries are whole multiples of `every_seconds` from the UTC epoch. If one
    slot is due, all policies emit it. For a backlog, `skip` drops it, `coalesce`
    emits just the newest slot, and `catch_up` emits at most the newest `max_catch_up`
    slots in order. A backward clock never rewinds a checkpoint.
    """

    kind: ClassVar[str] = "timer_source"

    name: str
    every_seconds: int
    payload: Any = field(repr=False)
    policy: str = "coalesce"
    max_catch_up: int = 10
    payload_json: str = field(init=False, repr=False)

    def __post_init__(self) -> None:
        if not isinstance(self.name, str) or not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,79}", self.name):
            raise ValueError("a timer source name uses 1 to 80 letters, digits, dots, underscores or hyphens")
        if type(self.every_seconds) is not int or not 0 < self.every_seconds < 2**63:
            raise ValueError("a timer source interval must be a positive duration")
        if self.policy not in _POLICIES:
            raise ValueError("a timer source policy must be skip, coalesce, or catch_up")
        if type(self.max_catch_up) is not int or not 1 <= self.max_catch_up <= 100:
            raise ValueError("a timer source max_catch_up must be an integer from 1 to 100")
        try:
            encoded = encode_json(self.payload)
        except (TypeError, ValueError, RecursionError) as exc:
            raise ValueError("a timer source payload must be JSON data") from exc
        object.__setattr__(self, "payload_json", encoded)

    @classmethod
    def from_declaration(cls, source: Mapping[str, Any]) -> TimerSource:
        every = source["every"]
        if not isinstance(every, dict) or every.get("kind") != "duration":
            raise ValueError("a timer source interval must be a positive duration")
        return cls(
            source["name"],
            every["seconds"],
            json.loads(source["payload_json"]),
            source["policy"],
            source["max_catch_up"],
        )

    def poll(self, cursor: str | None, now: datetime) -> list[EventRecord[Any]]:
        return self.plan(cursor, now).records

    def plan(self, cursor: str | None, now: datetime) -> TimerBatch:
        if now.utcoffset() is None:
            raise ValueError("timer polling requires a timezone-aware clock")
        now = now.astimezone(UTC)
        latest = ((now - _EPOCH) // _SECOND) // self.every_seconds
        checkpoint = str(latest * self.every_seconds)
        if cursor is None:
            return TimerBatch(checkpoint, [])
        due = latest - int(cursor) // self.every_seconds
        if due <= 0:
            return TimerBatch(cursor, [])
        if self.policy == "skip" and due > 1:
            return TimerBatch(checkpoint, [])
        count = min(due, self.max_catch_up) if self.policy == "catch_up" else 1
        records = [
            EventRecord(self.name, str(slot * self.every_seconds), now, json.loads(self.payload_json))
            for slot in range(latest - count + 1, latest + 1)
        ]
        return TimerBatch(checkpoint, records)


def check_timer_graph(graph: RuleGraph) -> None:
    """Timers have no handoff authority, including on alternate branches or entries."""
    if graph.arity != 2:
        raise ValueError(f"{graph.name}: a timer graph takes the timer event and bound attributes")
    if graph.analysis.effects:
        effects = ", ".join(sorted(graph.analysis.effects))
        raise ValueError(f"{graph.name}: a timer graph must be completion-only; declared effects: {effects}")


def bind_timer(target: Mapping[str, Any], trigger: Mapping[str, Any]) -> TimerSource:
    """Validate the narrow standing, completion-only timer contract at build and bind time."""
    if trigger.get("on") != []:
        raise ValueError("source.timer supplies its own schedule; omit on")
    repo = target["attr"].get("repo")
    if not isinstance(repo, dict) or repo.get("kind") != "git_repo" or not repo.get("forge") or not repo.get("repo"):
        raise ValueError("a timer target needs a concrete repo")
    if not target.get("implementation") or any(
        target.get(field) for field in ("adapter", "template", "roles", "resources", "attachments", "actions")
    ):
        raise ValueError("a timer trigger requires a completion-only flow implementation, not an adapter or actor")
    if target.get("param_bindings"):
        raise ValueError("timer targets do not have a runtime parameter store")
    return TimerSource.from_declaration(trigger["source"])
