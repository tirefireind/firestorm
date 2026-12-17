"""Read-only mailbox pressure, disjoint actor-cycle time and causal critical paths."""

from __future__ import annotations

import sqlite3
import time
from collections import defaultdict
from collections.abc import Collection
from contextlib import closing
from itertools import pairwise
from pathlib import Path
from typing import Any

from firestorm.connections import read_only
from firestorm.mailbox import ACTIVE, QUERIES


def _cycle(events, parked, start: float, now: float) -> dict[str, float]:
    cycle = {"active_s": 0.0, "waiting_mailbox_s": 0.0, "waiting_provider_s": 0.0, "idle_s": 0.0}
    if start >= now:
        return cycle

    at = defaultdict(list)
    for index, event in enumerate(events):
        at[event["at"]].append((index, event["session_id"], event["phase"]))
    points = {start, now, *at}
    parked_delta = defaultdict(int)
    for a, b in parked:
        # Preserve the boundaries even for empty intervals, but never count them as parked.
        points.update(t for t in (a, b) if start <= t <= now)
        left, right = max(a, start), min(b, now)
        if left < right:
            parked_delta[left] += 1
            parked_delta[right] -= 1

    sessions = {}
    phase_count = defaultdict(int)
    parked_count = 0
    for left, right in pairwise(sorted(points)):
        for index, session, phase in at.get(left, ()):
            if session in sessions:
                previous, old_phase = sessions[session]
                # The last eligible row in input order wins, including ties. SQLite
                # supplies chronological rows; retain the same rule for direct callers.
                if previous > index:
                    continue
                phase_count[old_phase] -= 1
            sessions[session] = index, phase
            phase_count[phase] += 1
        parked_count += parked_delta.get(left, 0)
        phase = (
            "active"
            if phase_count["active"]
            else "waiting_provider"
            if phase_count["waiting_provider"]
            else "waiting_mailbox"
            if parked_count
            else "idle"
        )
        cycle[f"{phase}_s"] += right - left
    return cycle


def project(messages: list[dict[str, Any]], activities: list[dict[str, Any]], *, now: float) -> dict[str, Any]:
    by_sender, by_recipient, by_actor, correlations = (defaultdict(list) for _ in range(4))
    for row in messages:
        by_sender[row["from_actor"]].append(row)
        by_recipient[row["to_actor"]].append(row)
        correlations[row["correlation_id"]].append(row)
    for event in activities:
        events = by_actor[event["actor"]]
        if event["at"] <= now:
            events.append(event)

    result = []
    for actor in sorted(by_sender.keys() | by_recipient.keys() | by_actor.keys()):
        incoming = by_recipient.get(actor, ())
        outgoing = by_sender.get(actor, ())
        events = by_actor.get(actor, ())
        parked = [
            (
                r["backpressured_at"],
                r["backpressured_at"] + r["backpressure_wait_s"] if r["state"] != "backpressured" else now,
            )
            for r in outgoing
            if r["backpressured_at"] is not None
        ]
        starts = [r["queued_at"] for group in (incoming, outgoing) for r in group] + [e["at"] for e in events]
        start = min(starts, default=now)
        cycle = _cycle(events, parked, start, now)
        waiting = {"mailbox": cycle["waiting_mailbox_s"], "provider": cycle["waiting_provider_s"]}
        bottleneck = max(waiting, key=waiting.get) if any(waiting.values()) else None
        if any(r["state"] == "backpressured" for r in incoming):
            bottleneck = "mailbox_headroom"
        result.append(
            {
                "actor": actor,
                "queue_depth": sum(r["state"] in ACTIVE for r in incoming),
                "backpressured_depth": sum(r["state"] == "backpressured" for r in incoming),
                "outbound_parked": sum(r["state"] == "backpressured" for r in outgoing),
                "dead_lettered": sum(r["state"] == "dead_lettered" for r in incoming),
                "backpressure_wait_s": sum(max(0, b - a) for a, b in parked),
                "cycle_started_at": start,
                **cycle,
                "bottleneck": bottleneck,
            }
        )

    paths = []
    for correlation, rows in sorted(correlations.items()):
        by_id = {r["id"]: r for r in rows}
        memo = {}

        def chain(row: dict[str, Any]) -> tuple[float, float, int]:
            wanted = row["id"]
            trail = []
            while row["id"] not in memo:
                trail.append(row)
                parent = by_id.get(row["parent_msg_id"])
                if parent is None:
                    break
                row = parent
            for item in reversed(trail):
                end = item["settled_at"] if item["settled_at"] is not None else now
                parent = by_id.get(item["parent_msg_id"])
                if parent:
                    duration, previous_end, length = memo[parent["id"]]
                    memo[item["id"]] = (
                        duration + max(0, end - max(previous_end, item["queued_at"])),
                        max(end, previous_end),
                        length + 1,
                    )
                else:
                    memo[item["id"]] = (max(0, end - item["queued_at"]), end, 1)
            return memo[wanted]

        leaf = max(rows, key=lambda row: (chain(row)[0], chain(row)[2]))
        duration = memo[leaf["id"]][0]
        sequence = []
        while leaf:
            sequence.append(leaf["id"])
            leaf = by_id.get(leaf["parent_msg_id"])
        sequence.reverse()
        waits = defaultdict(float)
        for id in sequence:
            row = by_id[id]
            waits[row["to_actor"]] += max(
                0,
                (
                    row["acked_at"]
                    if row["acked_at"] is not None
                    else row["settled_at"]
                    if row["settled_at"] is not None
                    else now
                )
                - row["queued_at"],
            )
        paths.append(
            {
                "correlation_id": correlation,
                "sequence": sequence,
                "duration_s": duration,
                "bottleneck_actor": max(waits, key=waits.get) if waits and any(waits.values()) else None,
            }
        )
    return {"actors": result, "critical_paths": paths}


def _read_snapshot(path: Path | None, now: float | None) -> tuple[dict[str, Any], list[dict[str, Any]]] | None:
    if path is None or not path.is_file():
        return None
    try:
        with closing(read_only(path, database="dispatch")) as db, db:
            QUERIES.begin_mailbox(db)
            messages = [dict(r) for r in QUERIES.messages(db)]
            activities = [dict(r) for r in QUERIES.activities(db)]
            refusals = [dict(r) for r in QUERIES.protocol_refusals(db)]
    except sqlite3.OperationalError:
        # The read-only console may start against a pre-mailbox dispatch database.
        return None
    view = project(messages, activities, now=time.time() if now is None else now)
    if refusals:
        affected = {row["id"]: row for row in messages}
        visible = [r for r in refusals if r["message_id"] in affected]
        if visible:
            view["protocol_refusals"] = visible
        blocked = {
            affected[r["message_id"]]["to_actor"]
            for r in refusals
            if r["message_id"] in affected and affected[r["message_id"]]["state"] == "queued"
        }
        for row in view["actors"]:
            if row["actor"] in blocked:
                row["bottleneck"] = "runner_protocol"
    return view, messages


def _actor_views(view, messages, actors: Collection[str]) -> dict[str, dict[str, Any]]:
    focused = {actor: {"actors": [], "critical_paths": []} for actor in actors}
    for row in view["actors"]:
        if row["actor"] in focused:
            focused[row["actor"]]["actors"].append(row)

    participants = defaultdict(set)
    recipients_by_message = {}
    for row in messages:
        endpoints = {row["from_actor"], row["to_actor"]} & focused.keys()
        if endpoints:
            participants[row["correlation_id"]].update(endpoints)
            recipients_by_message[row["id"]] = endpoints
    # Include the full critical path for each participant in the correlation, even
    # if that participant's message was not on the winning branch of the path.
    for path in view["critical_paths"]:
        for actor in participants.get(path["correlation_id"], ()):
            focused[actor]["critical_paths"].append(path)
    for refusal in view.get("protocol_refusals", ()):
        for actor in recipients_by_message.get(refusal["message_id"], ()):
            focused[actor].setdefault("protocol_refusals", []).append(refusal)
    return focused


def snapshot(path: Path | None, actor: str | None = None, *, now: float | None = None) -> dict[str, Any] | None:
    if (data := _read_snapshot(path, now)) is None:
        return None
    view, messages = data
    return _actor_views(view, messages, (actor,))[actor] if actor else view


def snapshots(
    path: Path | None, actors: Collection[str], *, now: float | None = None
) -> dict[str, dict[str, Any]] | None:
    """Get multiple focused views from a single SQLite snapshot and projection."""
    if not actors:
        return {}
    if (data := _read_snapshot(path, now)) is None:
        return None
    return _actor_views(*data, actors)
