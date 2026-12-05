"""A run measured by debt ledgers burns down a list: the files, or failing a file the owners, its tracked
debt ledgers still hold rows in. Firestorm writes that list beside the plan as its acceptance rows
(`plan.rows.json`, tattle's rows.v1), one row per ledger and target, so plan items map onto it many to
one, and names the largest remaining targets as the run's hotspots.

A list Firestorm wrote says so (`source`); one a prime or the director made by hand is never rewritten."""

from __future__ import annotations

import json
import os
import re
from collections import Counter
from pathlib import Path

#: Marks a list Firestorm wrote and may rewrite.
SOURCE = "firestorm: tracked debt ledgers"
_PARTS = re.compile(r"\s+(?:::|->)\s+")
#: What a tattle row label may not hold.
_UNSAFE = re.compile(r'[\s",]+')


def target(row: str) -> str:
    """What a ledger row is counted against: the first path it names, or else its owner."""
    parts = [part.strip() for part in _PARTS.split(row.strip()) if part.strip()]
    if not parts:
        return row.strip()
    paths = [part for part in parts if "/" in part]
    return paths[0] if paths else (parts[1] if len(parts) > 1 else parts[0])


def label(ledger: str, name: str) -> str:
    """The acceptance row for a ledger's target, as plan items name it."""
    return _UNSAFE.sub("_", f"{ledger}:{name}").strip("_")[:200]


def hotspots(rows: list[str], limit: int = 4) -> list[tuple[str, int]]:
    """The targets holding the most rows, most first; ties in the order the ledger lists them."""
    return Counter(target(row) for row in rows).most_common(limit)


def sync(path: Path, debt: dict[str, list[str]]) -> bool:
    """Write the list for `debt` (each debt ledger's rows now) at `path`; True when it changed. A target
    whose rows are all retired stays on the list, closed, so the items that named it still read."""
    previous: dict | None = None
    if path.exists():
        try:
            previous = json.loads(path.read_text())
        except ValueError:
            return False
        if not isinstance(previous, dict) or previous.get("source") != SOURCE:
            return False
    live = {label(ledger, name): ledger for ledger, rows in debt.items() for name in Counter(map(target, rows))}
    listed = {row["label"]: row.get("family", "") for row in (previous or {}).get("rows", [])}
    if not live and not listed:
        return False
    document = {
        "source": SOURCE,
        "rows": [
            {"label": name, "status": "OPEN" if name in live else "CLOSED", "family": live.get(name) or listed[name]}
            for name in sorted({*live, *listed})
        ],
    }
    if document == previous:
        return False
    staged = path.with_name(f".{path.name}.tmp")
    staged.write_text(json.dumps(document, indent=1) + "\n")
    os.replace(staged, path)
    return True
