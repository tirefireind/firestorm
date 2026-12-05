"""What any agent may read of a storm's burndown and plan (`firestorm_look` `ledgers`): its tracked ledgers,
the active ones first, each with its largest remaining targets; its plan's burndown rows; and its plan's
open items ranked by actionability, filtered by status and by words anywhere in them."""

from __future__ import annotations

from pathlib import Path
from typing import Any

from firestorm.burndown_list import hotspots, label
from firestorm.goal_loop import goal_loop_ledgers, tracked_rows
from firestorm.watch.cases import read_debt_rows, read_goal_loop, read_ledgers

#: Statuses an item leaves only by being re-queued; listed only when asked for.
_TERMINAL = ("integrated", "discarded")


def _matches(item: dict[str, Any], words: list[str]) -> bool:
    """Every word, case-insensitively, somewhere in the item: its id, lane, done, rows, blocker or discoveries."""
    text = " ".join(
        [
            item["id"],
            item.get("lane") or "",
            item.get("done") or "",
            " ".join(item.get("rows") or []),
            (item.get("block") or {}).get("blocker") or "",
            *(found.get("note") or "" for found in item.get("discovered") or []),
        ]
    ).lower()
    return all(word in text for word in words)


def look_ledgers(
    *,
    driver_path: Path | None,
    instance_root: Path,
    job_id: str,
    trusted_ref: str,
    ledger: str = "plan",
    query: str | None = None,
    status: str | None = None,
    include_rows: bool = False,
    limit: int = 20,
) -> dict[str, Any]:
    from firestorm.trackers.tattle import packaged_tracker  # noqa: PLC0415 -- the tracker needs Node

    found = (read_ledgers(driver_path, job_id) if driver_path else None) or {"ledgers": [], "timeline": []}
    loop = read_goal_loop(driver_path, job_id) if driver_path else None
    split = goal_loop_ledgers(tracked_rows(found), [trusted_ref], (loop or {}).get("focus_ledgers", []))
    refs = {row["ref"] for row in found["ledgers"]} - {trusted_ref}
    debt = (read_debt_rows(driver_path, job_id, refs) if driver_path else None) or {}

    def summary(row: dict[str, Any]) -> dict[str, Any]:
        rows = debt.get(row["name"], [])
        out = {key: row[key] for key in ("name", "ref", "count", "baseline", "delta", "trunk_count")}
        out["hotspots"] = [[label(row["name"], spot), count] for spot, count in hotspots(rows, 4)]
        if include_rows:
            out["rows"] = rows
        return out

    result: dict[str, Any] = {
        "job_id": job_id,
        "ledgers": {group: [summary(row) for row in rows] for group, rows in split.items()},
    }
    plan = instance_root / "ledgers" / job_id / f"{ledger}.jsonl"
    if not plan.is_file():
        result["plan"] = None
        return result
    state = packaged_tracker(plan).state()
    items = state["items"]
    words = (query or "").lower().split()
    chosen = [
        item
        for item in items
        if (item["status"] == status if status else item["status"] not in _TERMINAL) and _matches(item, words)
    ]
    chosen.sort(key=lambda item: -float(item.get("score") or 0))
    acceptance = state.get("acceptance")
    result["plan"] = {
        "ledger": ledger,
        "counts": state["counts"],
        **{status_name: state["counts"].get(status_name, 0) for status_name in _TERMINAL},
        "burndown": None
        if acceptance is None
        else {key: acceptance.get(key) for key in ("open", "baseline", "unlanded")}
        | {"unmapped": len(acceptance.get("unmapped") or [])},
        "items": [
            {
                key: item.get(key)
                for key in (
                    "id",
                    "status",
                    "lane",
                    "done",
                    "rows",
                    "unmet",
                    "holder",
                    "sha",
                    "score",
                    "resumable",
                    "burndown",
                )
                if item.get(key) not in (None, [])
            }
            | ({"blocker": item["block"]["blocker"]} if item.get("block") else {})
            for item in chosen[:limit]
        ],
        "more": max(0, len(chosen) - limit),
    }
    return result
