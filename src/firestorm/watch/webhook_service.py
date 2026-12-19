"""Evaluate durable webhook receipts under the dispatcher's single-writer lock."""

from __future__ import annotations

import base64
import json
import math
import uuid
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from firestorm._queries import IngressEvent, Queries

from firestorm.bundles.manifest import Bundle
from firestorm.bundles.runtime import FlowError, FlowHost
from firestorm.bundles.webhooks import find_webhook, read_pinned_bundle
from firestorm.store import Store, watched
from firestorm.storms import ARCHIVED, DONE, STOPPED
from firestorm.watch import commands
from firestorm.watch.config import INGRESS_TRIGGER_PREFIX, REVIEW, TRACKER_BY_KIND

_BATCH_SIZE = 16
_MAX_RESULT_BYTES = 1024 * 1024
_OWNER_EVENTS = frozenset({"ci_failure", "changes_requested", "merged", "closed"})


def _reject_constant(value: str) -> float:
    raise ValueError(f"invalid JSON constant {value}")


def _finite_float(value: str) -> float:
    number = float(value)
    if not math.isfinite(number):
        raise ValueError("JSON number exceeds floating-point range")
    return number


def _opaque_json(value: Any) -> Any:
    """Prevent caller-controlled JSON maps from becoming FlowHost wire records."""
    if isinstance(value, list):
        return [_opaque_json(item) for item in value]
    if isinstance(value, dict):
        fields = {key: _opaque_json(item) for key, item in value.items()}
        if value.keys() == {"kind", "fields"} and value["kind"] in ("starlark_struct", "starlark_dict"):
            return {"kind": "starlark_dict", "fields": fields}
        return fields
    return value


def _event(row: IngressEvent) -> dict[str, Any]:
    try:
        payload = _opaque_json(json.loads(row.payload, parse_constant=_reject_constant, parse_float=_finite_float))
        encoding = "json"
    except (ValueError, RecursionError):
        payload = base64.b64encode(row.payload).decode("ascii")
        encoding = "base64"
    return {
        "kind": "webhook",
        "source": row.source,
        "project": row.project,
        "forge": row.forge,
        "headers": json.loads(row.headers_json),
        "key": str(row.id),
        "observed_at": row.received_at,
        "payload": payload,
        "payload_encoding": encoding,
        "manifest_id": row.manifest_id,
    }


class WebhookService:
    def __init__(self, store: Store, instance: Path) -> None:
        self.store, self.instance = store, instance

    def run_once(self) -> list[dict[str, Any]]:
        """A crash may repeat pure evaluation, but committed results are never delivered again."""
        bundles: dict[str, Bundle] = {}
        outcomes = []
        for event in self.store.q.pending_ingress_events(batch_size=_BATCH_SIZE).fetchall():
            failure = None
            try:
                if event.manifest_id not in bundles:
                    bundles[event.manifest_id] = read_pinned_bundle(self.instance, event.manifest_id)
                result, effects = self._deliver(event, bundles[event.manifest_id])
                with self.store.q.transaction(mode="IMMEDIATE") as tx:
                    if not tx.complete_ingress_event(
                        id=event.id, completed_at=datetime.now(UTC).isoformat(), result_json=result, failure=None,
                    ):
                        continue
                    triggered = self._enqueue(tx, event, effects)
            except (OSError, KeyError, TypeError, ValueError, OverflowError, RecursionError) as exc:
                # Record policy failure and move on; it must not block other deliveries.
                failure = (str(exc) or type(exc).__name__)[:1000]
                with self.store.db:
                    self.store.q.complete_ingress_event(
                        id=event.id, completed_at=datetime.now(UTC).isoformat(), result_json=None, failure=failure,
                    )
            else:
                if triggered:
                    commands.wake_dispatcher(self.instance)
            outcomes.append({"ingress_event": event.id, "status": "failed" if failure is not None else "completed"})
        return outcomes

    def _enqueue(self, tx: Queries, event: IngressEvent, effects: list[dict[str, Any]]) -> bool:
        """Apply only scoped requests. The review watch owns all live PR verification and delivery."""
        if len(effects) > 16:
            raise FlowError("a webhook may request at most 16 effects")
        targets: dict[str, tuple[set[int], set[str]]] = {}
        for effect in effects:
            action, watch = effect["action"], effect["watch"]
            job = tx.job(id=watch) if isinstance(watch, str) and 1 <= len(watch) <= 80 else None
            if not job or not watched(job.tracker) or (
                job.project, (job.project_forge or "").rstrip("/")
            ) != (event.project, event.forge):
                raise FlowError("webhook effects must target a watch in the bound project and forge")
            if job.state in (ARCHIVED, DONE, STOPPED):
                continue
            retry, owner_events = targets.setdefault(watch, (set(), set()))
            if action == "wake_pr_owner":
                kind, pr = effect["event_kind"], effect["pr"]
                if (
                    job.tracker != f"{TRACKER_BY_KIND[REVIEW]}:{event.project}"
                    or not isinstance(kind, str)
                    or kind not in _OWNER_EVENTS
                ):
                    raise FlowError("an owner wake requires a review watch and a supported PR event kind")
                numbers = [] if pr is None else [pr]
                owner_events.add(kind)
            else:
                numbers = effect["retry"]
            if not isinstance(numbers, list) or len(numbers) > 64 or not all(
                type(number) is int and 0 < number < 2**63 for number in numbers
            ):
                raise FlowError("a webhook PR scope must be a list of at most 64 positive PR numbers")
            retry.update(numbers)
            if len(retry) > 64:
                raise FlowError("a webhook may scope at most 64 PR numbers per watch")
        for watch, (retry, owner_events) in targets.items():
            self.store.wq.insert_watch_trigger(
                id=str(uuid.uuid4()), watch_id=watch, source=INGRESS_TRIGGER_PREFIX + event.source,
                reason=("Verify PR status: " + ", ".join(sorted(owner_events))) if owner_events else "Project webhook",
                retry=json.dumps(sorted(retry)),
            )
        return bool(targets)

    @staticmethod
    def _deliver(event: IngressEvent, bundle: Bundle) -> tuple[str, list[dict[str, Any]]]:
        found = find_webhook(bundle, project=event.project, forge=event.forge, name=event.source)
        if found is None:
            raise FlowError("no webhook target for this ingress event in its pinned bundle")
        _, target = found
        plan = FlowHost(bundle, target["implementation"]).replay(_event(event), target["attr"], {}, webhook=True)
        if plan["actors"] or plan["publications"] or plan["suspended"] or len(plan["completions"]) != 1:
            raise FlowError("a webhook flow must complete without actor or publication effects")
        result = json.dumps(plan["completions"][0], allow_nan=False, separators=(",", ":"))
        if len(result) > _MAX_RESULT_BYTES:
            raise FlowError("webhook completion is too large")
        return result, plan["webhook_effects"]
