"""Firestorm's synchronous SQLite boundary, with safe query timing logs."""

from __future__ import annotations

import json
import logging
import os
import sqlite3
from pathlib import Path
from threading import Lock
from time import monotonic_ns
from typing import Literal

from anosqlc_runtime import ConnectionBuilder, QueryTiming
from anosqlc_runtime.timing import Outcome, Phase

Database = Literal["web", "dispatch"]
SLOW_QUERY_NS = 50_000_000
_WINDOW_NS = 60_000_000_000
_LOGS_PER_WINDOW = 60
_log = logging.getLogger("firestorm.sqlite")


class _Budget:
    """Process-wide ceiling for default logs, even during a lock or failure storm."""

    def __init__(self) -> None:
        self._lock = Lock()
        self._until = 0
        self._logged = 0
        self._suppressed = 0

    def take(self) -> int | None:
        with self._lock:
            now = monotonic_ns()
            if now >= self._until:
                self._until = now + _WINDOW_NS
                self._logged = 0
            if self._logged >= _LOGS_PER_WINDOW:
                self._suppressed += 1
                return None
            self._logged += 1
            suppressed, self._suppressed = self._suppressed, 0
            return suppressed


_budget = _Budget()


def _timing(database: Database) -> QueryTiming:
    all_queries = os.environ.get("FIRESTORM_SQLITE_TIMING") == "all"

    def observe(query: str, phase: Phase, elapsed_ns: int, outcome: Outcome) -> None:
        if not all_queries and outcome == "ok" and elapsed_ns < SLOW_QUERY_NS:
            return
        suppressed = 0 if all_queries else _budget.take()
        if suppressed is None:
            return
        # A JSON message survives even the default stderr formatter/fallback handler.
        _log.warning(
            json.dumps(
                {
                    "event": "firestorm.sqlite.query",
                    "database": database,
                    "query": query,
                    "phase": phase,
                    "elapsed_ms": round(elapsed_ns / 1_000_000, 3),
                    "outcome": outcome,
                    "suppressed": suppressed,
                }
            )
        )

    return QueryTiming(observe, step_batch_ns=SLOW_QUERY_NS)


def writable(path: Path, *, database: Database, check_same_thread: bool = True) -> sqlite3.Connection:
    return ConnectionBuilder(str(path), check_same_thread=check_same_thread, timing=_timing(database)).open()


def read_only(path: Path, *, database: Database) -> sqlite3.Connection:
    """A connection that can only read the database at `path`: each has exactly one writer."""
    db = ConnectionBuilder(
        path.as_uri() + "?mode=ro",
        pragmas=("query_only=ON", "busy_timeout=30000"),
        uri=True,
        timing=_timing(database),
    ).open()
    db.row_factory = sqlite3.Row
    return db
