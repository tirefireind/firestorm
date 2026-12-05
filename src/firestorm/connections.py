"""Opening Firestorm's SQLite databases for a reader that must never write."""

from __future__ import annotations

import sqlite3
from pathlib import Path

from anosqlc_runtime import ConnectionBuilder


def read_only(path: Path) -> sqlite3.Connection:
    """A connection that can only read the database at `path`: each has exactly one writer."""
    db = ConnectionBuilder(path.as_uri() + "?mode=ro", pragmas=("query_only=ON", "busy_timeout=30000"), uri=True).open()
    db.row_factory = sqlite3.Row
    return db
