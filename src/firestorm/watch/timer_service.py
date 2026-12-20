"""Run timers from applied bundles under the dispatcher's single-writer lock."""

from __future__ import annotations

import sqlite3
from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import Any

from firestorm._watch_queries import Queries

from firestorm.bundles.binding import active_storms
from firestorm.bundles.execution import PinnedRules
from firestorm.bundles.history import opaque_payload
from firestorm.bundles.runtime import is_graph
from firestorm.watch.sources import EventRecord
from firestorm.watch.timer import TimerSource, bind_timer, check_timer_graph, encode_json


def _bind_completion(rules: PinnedRules, ref: Any, attrs: dict[str, Any]) -> Callable[[dict[str, Any]], Any]:
    if not is_graph(ref):

        def complete(event: dict[str, Any]) -> Any:
            return rules.history.complete(ref, {**event, "payload": opaque_payload(event["payload"])}, attrs)[0]

        return complete
    graph = rules.native.graph(ref)
    check_timer_graph(graph)
    return lambda event: graph.evaluate([event, attrs], [])[0]


@dataclass(frozen=True)
class BoundTimer:
    scope: str
    manifest_id: str
    source: TimerSource
    complete: Callable[[dict[str, Any]], Any]

    def replay(self, record: EventRecord[Any]) -> Any:
        event = {
            "kind": "timer",
            "source": record.source,
            "key": record.key,
            "observed_at": record.observed_at.isoformat(),
            "payload": record.payload,
            "manifest_id": self.manifest_id,
        }
        return self.complete(event)


class TimerService:
    def __init__(self, db: sqlite3.Connection, instance: Path) -> None:
        self.db, self.instance = db, instance
        self.q = Queries(db)
        self.bindings: dict[str, BoundTimer] = {}

    def refresh(self) -> None:
        """Rebind trusted policy on pointer changes, not on every poll."""
        bindings = {}
        for bundle, flowset in active_storms(self.instance):
            targets = {target["name"]: target for target in flowset["flows"]}
            for trigger in flowset.get("triggers", ()):
                if trigger["source"]["kind"] != TimerSource.kind:
                    continue
                target = targets[trigger["target"]]
                repo = target["attr"]["repo"]
                scope = f"{repo['forge']}/{repo['repo']}:{target['name']}"
                if scope not in bindings:
                    source = bind_timer(target, trigger)
                    rules = PinnedRules(bundle)
                    complete = _bind_completion(rules, target["implementation"], target["attr"])
                    bindings[scope] = BoundTimer(scope, bundle.manifest_id, source, complete)
        self.bindings = bindings

    def run_once(self, now: datetime) -> list[dict[str, Any]]:
        outcomes = []
        for timer in self.bindings.values():
            try:
                if keys := self._deliver(timer, now):
                    outcomes.append({"timer": timer.scope, "source": timer.source.name, "ticks": keys})
            except Exception as exc:  # noqa: BLE001 -- isolate each policy from other timers and watches
                outcomes.append({"timer": timer.scope, "source": timer.source.name, "error": str(exc)})
        return outcomes

    def _deliver(self, timer: BoundTimer, now: datetime) -> list[str]:
        source = timer.source
        identity = {"scope": timer.scope, "source_name": source.name}
        checkpoint = self.q.timer_checkpoint(**identity)
        previous = checkpoint.through_tick if checkpoint else None
        same_cadence = checkpoint is not None and checkpoint.every_seconds == source.every_seconds
        batch = source.plan(str(previous) if same_cadence else None, now)
        through = int(batch.cursor)
        # A cadence change starts at activation, but cannot erase history or replay past ticks.
        if previous is not None:
            through = max(through, previous)
        if same_cadence and through == previous:
            return []
        # Evaluation is pure, so an interrupted attempt can run again. Checkpoint and receipts
        # become visible together, including skip batches with no receipt.
        with self.db:
            for event in batch.records:
                self.q.insert_timer_receipt(
                    **identity,
                    tick=int(event.key),
                    observed_at=event.observed_at.isoformat(),
                    manifest_id=timer.manifest_id,
                    payload_json=source.payload_json,
                    result_json=encode_json(timer.replay(event)),
                )
            self.q.save_timer_checkpoint(**identity, every_seconds=source.every_seconds, through_tick=through)
        return [event.key for event in batch.records]
