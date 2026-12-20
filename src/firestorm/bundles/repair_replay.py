"""Shadow replay of owner repair delivery intent; no forge, store writer or runner."""

from __future__ import annotations

import json
from contextlib import closing
from pathlib import Path
from typing import Any

from firestorm._queries import Queries

from firestorm.bundles.repair import RepairPolicy, delivery_intent, pickup_intent, pinned_bundle
from firestorm.connections import read_only


def replay_repair_delivery(
    instance: Path,
    message_key: str,
    *,
    web_state: Path | None = None,
    revision: str | None = None,
    reference: dict[str, str] | None = None,
) -> list[dict[str, Any]]:
    """Compare pinned or candidate intent against each captured pickup/result in order.

    Host outcomes are observations, not replayed effects. In particular a candidate
    intending to send does not override the recorded hard refusals or claim a message.
    """
    with closing(read_only((web_state or instance / "state.sqlite3").resolve(), database="web")) as db:
        rows = Queries(db).pr_repair_delivery_receipts(message_key=message_key).fetchall()
    if not rows:
        raise ValueError(f"No repair delivery recorded for {message_key}")
    report = []
    for row in rows:
        receipt = json.loads(row.receipt)
        phase = row.phase
        replayed, matches = None, None
        if receipt["intent"] is not None and "revision" in receipt and phase in ("pickup", "delivery_result"):
            recorded = receipt["function"]
            selected = recorded if reference is None else reference
            candidate = revision is not None or reference is not None
            # Preserve comparisons of historical pickup callbacks. They cannot
            # substitute for a graph handoff on a new delivery disposition.
            historical = not candidate or (phase == "pickup" and recorded["kind"] == selected["kind"] == "function")
            policy = RepairPolicy(
                pinned_bundle(instance, revision or receipt["revision"]), selected, "step", historical
            )
            facts = receipt["facts"]
            replayed = pickup_intent(policy, facts) if phase == "pickup" else delivery_intent(policy, facts)
            matches = replayed == receipt["intent"]
        report.append({"phase": phase, **receipt, "replayed_intent": replayed, "matches": matches})
    return report
