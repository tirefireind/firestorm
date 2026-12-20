"""Shared decision trace retention and replay boundaries."""

from __future__ import annotations

import json
import math
from datetime import timedelta
from typing import Any

from firestorm._watch_queries import Queries

from firestorm.bundles.manifest import digest

OBSERVATION_RETENTION = timedelta(days=30)


def is_delivery_receipt(chart: str, slot: str | None) -> bool:
    # Delivery replay joins phases by their original invocation timestamp. Even
    # identical inputs in one phase can accompany different receipts in another.
    # Continuation inputs can share storage without sharing a receipt. Publication
    # 'write' also serves as an intent journal, not a polling sample.
    return chart in {"review_continuation", "review_publication"} or slot in {
        "review_continuation",
        "review_publication",
        "landing",
    }


# Review policy ages (including finished-case age). Review selection embeds
# upstream decisions, so walk inside those snapshots as well. All other fields
# stay in the template, including recorded outcome and map insertion order.
_CLOCK_FIELDS = frozenset({"age_seconds", "activity_seconds", "head_age_seconds", "elapsed_seconds"})
_REVIEW_TURN_SLOTS = frozenset({None, "turn", "turn_baseline", "turn_compat"})
# An intermediate marker, never persisted. The result is verified against the
# exact input bytes, so even a marker supplied by a custom policy is harmless.
_CLOCK_MARKER = "$firestorm-clock$"


def _json(value: Any) -> str:
    return json.dumps(value, separators=(",", ":"), allow_nan=False)


def _number(value: Any) -> bool:
    return type(value) is int or (type(value) is float and math.isfinite(value))


def _extract_clocks(value: Any, clocks: list[str]) -> None:
    if isinstance(value, dict):
        for key, child in value.items():
            if key in _CLOCK_FIELDS and _number(child):
                # Store the serialized number as text; a SQLite REAL conversion
                # would lose some precision and change negative zero.
                clocks.append(_json(child))
                value[key] = _CLOCK_MARKER
            else:
                _extract_clocks(child, clocks)
    elif isinstance(value, list):
        for child in value:
            _extract_clocks(child, clocks)


def pack_trace_payload(chart: str, entity_key: str, raw: str) -> tuple[str, str | None] | None:
    """Return an internable template and optional lossless clock vector."""
    if chart == "review_continuation":
        return raw, None
    is_pr = entity_key.startswith("pr:")
    if not (is_pr or entity_key == "review:queue"):
        return None
    observation = json.loads(raw)
    slot = observation.get("decision_slot")
    if is_delivery_receipt(chart, slot) or not (slot == "review_sweep" or (is_pr and slot in _REVIEW_TURN_SLOTS)):
        return None
    clocks: list[str] = []
    _extract_clocks(observation, clocks)
    if not clocks:
        return None
    chunks = _json(observation).split(_json(_CLOCK_MARKER))
    if len(chunks) != len(clocks) + 1:
        return None  # The original input also contained the marker.
    if "".join(chunk + clock for chunk, clock in zip(chunks, [*clocks, ""], strict=True)) != raw:
        return None  # Older/noncanonical JSON stays inline; equality is still byte-for-byte.
    return _json(chunks), _json(clocks)


def intern_trace_payload(q: Queries, template: str) -> int:
    fingerprint = digest(template)
    q.intern_decision_payload(digest=fingerprint, observation_json=template)
    row = q.decision_payload_id(digest=fingerprint, observation_json=template)
    if row is None:
        raise ValueError("decision payload fingerprint does not match its stored input")
    return row.id
