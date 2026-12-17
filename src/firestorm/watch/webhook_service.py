"""Evaluate durable webhook receipts under the dispatcher's single-writer lock."""

from __future__ import annotations

import base64
import json
import math
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from firestorm._queries import IngressEvent

from firestorm.bundles.manifest import Bundle
from firestorm.bundles.runtime import FlowError, FlowHost
from firestorm.bundles.webhooks import find_webhook, read_pinned_bundle
from firestorm.store import Store

_BATCH_SIZE = 16
_MAX_RESULT_BYTES = 1024 * 1024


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
            result, failure = None, None
            try:
                if event.manifest_id not in bundles:
                    bundles[event.manifest_id] = read_pinned_bundle(self.instance, event.manifest_id)
                result = self._deliver(event, bundles[event.manifest_id])
            except (OSError, KeyError, TypeError, ValueError, OverflowError, RecursionError) as exc:
                # Record policy failure and move on; it must not block other deliveries.
                failure = (str(exc) or type(exc).__name__)[:1000]
            with self.store.db:
                self.store.q.complete_ingress_event(
                    id=event.id,
                    completed_at=datetime.now(UTC).isoformat(),
                    result_json=result,
                    failure=failure,
                )
            outcomes.append({"ingress_event": event.id, "status": "failed" if failure is not None else "completed"})
        return outcomes

    @staticmethod
    def _deliver(event: IngressEvent, bundle: Bundle) -> str:
        found = find_webhook(bundle, project=event.project, forge=event.forge, name=event.source)
        if found is None:
            raise FlowError("no webhook target for this ingress event in its pinned bundle")
        _, target = found
        plan = FlowHost(bundle, target["implementation"]).replay(_event(event), target["attr"], {})
        if plan["actors"] or plan["publications"] or plan["suspended"] or len(plan["completions"]) != 1:
            raise FlowError("a webhook flow must complete without actor or publication effects")
        result = json.dumps(plan["completions"][0], allow_nan=False, separators=(",", ":"))
        if len(result) > _MAX_RESULT_BYTES:
            raise FlowError("webhook completion is too large")
        return result
