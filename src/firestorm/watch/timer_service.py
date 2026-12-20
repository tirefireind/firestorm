"""Run timers from applied bundles under the dispatcher's single-writer lock."""

from __future__ import annotations

import sqlite3
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import Any

from firestorm._watch_queries import Queries

from firestorm.bundles.binding import active_storms
from firestorm.bundles.manifest import bundle_loader
from firestorm.bundles.rule_graph import RuleGraph
from firestorm.bundles.runtime import FlowError, FlowHost
from firestorm.watch.sources import EventRecord
from firestorm.watch.timer import TimerSource, bind_timer, check_timer_graph, encode_json


def _payload(value: Any) -> Any:
    """Do not let user JSON be interpreted as FlowHost's wire records."""
    if isinstance(value, list):
        return [_payload(item) for item in value]
    if isinstance(value, dict):
        fields = {key: _payload(item) for key, item in value.items()}
        if value.keys() == {"kind", "fields"} and value["kind"] in ("starlark_struct", "starlark_dict"):
            return {"kind": "starlark_dict", "fields": fields}
        return fields
    return value


@dataclass(frozen=True)
class BoundTimer:
    scope: str
    manifest_id: str
    source: TimerSource
    attrs: dict[str, Any]
    host: FlowHost | RuleGraph

    def replay(self, record: EventRecord[Any]) -> Any:
        event = {
            "kind": "timer",
            "source": record.source,
            "key": record.key,
            "observed_at": record.observed_at.isoformat(),
            "payload": record.payload,
            "manifest_id": self.manifest_id,
        }
        if isinstance(self.host, RuleGraph):
            completion, _ = self.host.evaluate([event, self.attrs], [])
            return completion
        event["payload"] = _payload(record.payload)
        plan = self.host.replay(event, self.attrs, {})
        if plan["actors"] or plan["publications"] or plan["suspended"] or len(plan["completions"]) != 1:
            raise FlowError("a timer flow must complete without actor or publication effects")
        return plan["completions"][0]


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
                    ref = target["implementation"]
                    if isinstance(ref, dict) and ref.get("kind") == "graph_ref":
                        host = RuleGraph(ref, bundle_loader(bundle))
                        check_timer_graph(host)
                    else:
                        host = FlowHost(bundle, ref)
                    bindings[scope] = BoundTimer(scope, bundle.manifest_id, source, target["attr"], host)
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
