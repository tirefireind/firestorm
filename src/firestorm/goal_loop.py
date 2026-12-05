"""What a prime is paying attention to in its goal loop: its latest turn grade, the ledgers and plan items
it is driving, and its tracked ledgers split into the active few and the dormant rest.

A ledger sampled on a working branch and on the trusted ref is one ledger: the trusted ref's count is a
comparison column on it, never a second ledger. The active list leads with ledgers nearest completion,
including those that have yet to move. Completed ledgers are listed separately."""

from __future__ import annotations

from typing import Any

#: How a prime grades its last turn.
GRADES = ("progress", "verified_wait", "no_progress", "blocked")
#: The most ledgers and plan items a prime names as its focus at once.
MAX_FOCUS_LEDGERS, MAX_FOCUS_ITEMS = 5, 8


def tracked_rows(found: dict[str, Any]) -> list[dict[str, Any]]:
    """Each tracked ledger on each ref, with its count now, at the start of tracking, and its history."""
    history: dict[tuple[str, str], list[int]] = {}
    for point in found.get("timeline", []):
        history.setdefault((point["ref"], point["name"]), []).append(point["count"])
    rows = []
    for item in found.get("ledgers", []):
        counts = history.get((item["ref"], item["name"]), [])
        # Like the burndown, start at the first measured debt and retain later zeros.
        start = next((index for index, count in enumerate(counts) if count > 0), 0)
        counts = counts[start:]
        latest = item["latest"] or {}
        rows.append(
            {
                "name": item["name"],
                "ref": item["ref"],
                "kind": item["definition"]["kind"],
                "state": item["state"],
                "completed": item["completed"],
                "reason": item["reason"],
                "path": item["definition"]["path"],
                "reader": item["definition"]["reader"],
                "present": latest.get("present", False),
                "count": latest.get("count"),
                "sha": latest.get("sha"),
                "sampled_at": latest.get("sampled_at"),
                "baseline": counts[0] if counts else None,
                "history": counts,
            }
        )
    return rows


def goal_loop_ledgers(
    rows: list[dict[str, Any]], trusted_refs: list[str], focus: list[str] | tuple[str, ...] = ()
) -> dict[str, list[dict[str, Any]]]:
    """Prefer the working ref and rank active ledgers by their remaining row count."""
    by_name: dict[str, dict[str, Any]] = {}
    for row in rows:
        working = row["ref"] not in trusted_refs
        held = by_name.get(row["name"])
        if held is None or (working and held["_trusted"]) or (working and row["state"] == "tracked" != held["state"]):
            trunk = held["trunk_count"] if held else None
            by_name[row["name"]] = {**row, "_trusted": not working, "trunk_count": trunk}
        if not working:
            by_name[row["name"]]["trunk_count"] = row["count"] if row.get("present", True) else None
    open_tracked = sorted(
        (
            row
            for row in by_name.values()
            if row["state"] == "tracked" and row.get("present", True) and (row["count"] or 0) > 0
        ),
        key=lambda row: (row["count"], row["name"]),
    )
    nearest = {row["name"] for row in open_tracked[:6]}
    active, dormant, completed = [], [], []
    for record in by_name.values():
        trusted = record.pop("_trusted")
        if trusted:
            record["trunk_count"] = None  # a ledger only the trusted ref tracks has no comparison column
        present = record.get("present", True)
        done = record.get("completed", present and record["count"] == 0)
        moved = (
            present
            and record["state"] == "tracked"
            and record["count"] is not None
            and record["baseline"] is not None
            and record["count"] != record["baseline"]
        )
        record["delta"] = (
            record["count"] - record["baseline"]
            if (present or done) and record["count"] is not None and record["baseline"] is not None
            else None
        )
        tracked = record["state"] == "tracked"
        count = record["count"] if present else None
        near = count is not None and (0 < count <= 25 or record["name"] in nearest)
        record["active"] = tracked and not done and (near or record["name"] in focus or (moved and not trusted))
        (completed if done else active if record["active"] else dormant).append(record)
    active.sort(key=lambda row: (row["count"] is None, row["count"] or 0, row["name"]))
    dormant.sort(key=lambda row: (row["state"] != "tracked", row["count"] is None, row["count"] or 0, row["name"]))
    completed.sort(key=lambda row: row["name"])
    return {"active": active, "dormant": dormant, "completed": completed}
