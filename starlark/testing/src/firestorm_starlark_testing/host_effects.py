"""An in-memory document store and scripted embeddings for workflow scenarios.

The fake uses the real effect interpreter on disposable SQLite, so predicates,
revision fences, cache hydration and receipts have exactly the host semantics.
"""

from __future__ import annotations

import sqlite3
from collections.abc import Callable, Mapping, Sequence
from datetime import datetime
from types import TracebackType
from typing import Any, Self

from firestorm._watch_queries import Queries

from firestorm.plugins.protocol import HostAccess
from firestorm.plugins.workflow_effects import SYNC_REPLAY_LIMIT, WORKFLOW_HOST_GRANTS, WorkflowHostEffects


class FakeEmbeddings:
    """Supply a vector per exact input; an absent input makes the batch unavailable."""

    def __init__(self, vectors: Mapping[str, Sequence[float]] | None = None, *, space: str = "fixture") -> None:
        self.vectors = dict(vectors or {})
        self.space = space
        self.calls: list[tuple[str, ...]] = []

    def embed(self, texts: Sequence[str]) -> list[tuple[float, ...]] | None:
        self.calls.append(tuple(texts))
        if any(text not in self.vectors for text in texts):
            return None
        return [tuple(self.vectors[text]) for text in texts]


class MemoryHostEffects:
    def __init__(self, *, embeddings: FakeEmbeddings | None = None) -> None:
        self.embeddings = embeddings
        self.db = sqlite3.connect(":memory:")
        self.db.row_factory = sqlite3.Row
        try:
            self.db.execute("PRAGMA foreign_keys = ON")
            with self.db:
                self.q = Queries(self.db)
                self.q.migrate()
        except BaseException:
            self.db.close()
            raise

    def __enter__(self) -> Self:
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        trace: TracebackType | None,
    ) -> None:
        self.db.close()

    def start(self, storm_id: str, run_id: str) -> None:
        """Bind a scenario run as the host would; neither ID comes from Starlark."""
        with self.db:
            self.db.execute(
                """INSERT INTO review_run (id, watch_id, pr, head_sha, base_ref, base_sha, manifest_id, rule_key, event_json)
                   VALUES (?, ?, 1, ?, 'trunk', 'base', 'fixture', ?, '{}')""",
                (run_id, storm_id, run_id, run_id),
            )

    def replay(
        self,
        storm_id: str,
        run_id: str,
        now: datetime,
        plan: Callable[[dict[str, Any]], dict[str, Any]],
        *,
        actor_results: Mapping[str, Any] | None = None,
    ) -> dict[str, Any]:
        """Run until completion or a wait on actors; repeated calls reuse receipts."""
        runner = WorkflowHostEffects(
            self.db,
            HostAccess(WORKFLOW_HOST_GRANTS, holds=lambda _: False, storm_id=storm_id),
            run_id,
            now,
            lambda: self.embeddings,
        )
        settled: dict[str, Any] = {}
        actor_keys: set[str] = set()
        for _ in range(SYNC_REPLAY_LIMIT):
            turn = plan(settled)
            count = len(settled)
            actor_keys.update(turn["actors"])
            if actor_results is not None:
                for key in turn["actors"].keys() & actor_results.keys():
                    settled[key] = actor_results[key]
            runner.advance(turn, settled, actor_keys=actor_keys)
            if len(settled) == count:
                runner.require_complete_prefix(turn)
                return turn
        raise ValueError("fixture exceeded its synchronous replay limit")
