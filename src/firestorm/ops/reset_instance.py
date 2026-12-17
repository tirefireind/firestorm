"""Archive an existing Firestorm instance's databases and active bundle pointers for a clean-break reset.

Moves `web.sqlite3*`, `dispatch.sqlite3*`, and `bundles/active/` into
`<instance>/archive/<YYYYMMDDTHHMMSSZ>/` so Firestorm boots cold with an empty,
current-schema store and zero historical storms.
"""

from __future__ import annotations

import argparse
import json
import shutil
import sys
from datetime import datetime, timezone
from pathlib import Path
from typing import Any


def archive_instance(
    instance_root: Path,
    *,
    web_state: Path | None = None,
    now: datetime | None = None,
) -> dict[str, Any]:
    """Move live SQLite databases and active bundle pointers into a timestamped archive directory."""
    root = instance_root.expanduser().resolve()
    stamp = (now or datetime.now(timezone.utc)).strftime("%Y%m%dT%H%M%SZ")
    archive_dir = root / "archive" / stamp
    suffix = 1
    while archive_dir.exists():
        archive_dir = root / "archive" / f"{stamp}-{suffix}"
        suffix += 1
    moved: list[str] = []

    def _move(src: Path, dest_rel: str) -> None:
        if not src.exists():
            return
        dest = archive_dir / dest_rel
        dest.parent.mkdir(parents=True, exist_ok=True)
        shutil.move(str(src), str(dest))
        moved.append(dest_rel)

    # Dispatch DB (and WAL/SHM sidecars).
    for name in ("dispatch.sqlite3", "dispatch.sqlite3-wal", "dispatch.sqlite3-shm"):
        _move(root / name, name)

    # Web state DB (and WAL/SHM sidecars), either at explicit path or default under instance_root.
    web_db = web_state.expanduser().resolve() if web_state else (root / "web.sqlite3")
    for ext in ("", "-wal", "-shm"):
        candidate = web_db.parent / f"{web_db.name}{ext}"
        _move(candidate, f"web/{candidate.name}")

    # Active bundle pointers (content-addressed bundles/<digest> stay intact as immutable history).
    active_dir = root / "bundles" / "active"
    if active_dir.is_dir():
        for pointer in sorted(active_dir.glob("*.json")):
            _move(pointer, f"bundles/active/{pointer.name}")

    return {
        "instance_root": str(root),
        "archive_dir": str(archive_dir) if moved else None,
        "archived": moved,
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--instance", required=True, type=Path, help="Firestorm instance root directory")
    parser.add_argument("--web-state", type=Path, default=None, help="Path to web SQLite DB (default: <instance>/web.sqlite3)")
    args = parser.parse_args(argv)
    result = archive_instance(args.instance, web_state=args.web_state)
    print(json.dumps(result, indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
