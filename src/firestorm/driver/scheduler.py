"""One-writer dispatch SQLite store backing Firestorm's watch services."""

from __future__ import annotations

import sqlite3
from datetime import datetime, timezone
from pathlib import Path

from firestorm._watch_queries import SCHEMA as WATCH_SCHEMA

from firestorm.connections import writable
from firestorm.schema import prepare
from firestorm.watch.cases import WatchStore


class DispatchStore:
    """One-writer dispatcher state for watch services."""

    def __init__(self, path: Path, *, migrate: bool = True) -> None:
        path.parent.mkdir(parents=True, exist_ok=True)
        self.db = writable(path, database="dispatch")
        self.db.isolation_level = ""
        self.db.row_factory = sqlite3.Row
        try:
            if not migrate:
                prepare(self.db, WATCH_SCHEMA, migrate=False, store="dispatch")
            self.watches = WatchStore(self.db, migrate=migrate)
        except Exception:
            self.db.close()
            raise
        self.db.commit()

    def maintenance(self, *, now: datetime | None = None) -> int:
        """Bound observation storage independently of any individual watch's activity."""
        return self.watches.prune_observations(now or datetime.now(timezone.utc))
