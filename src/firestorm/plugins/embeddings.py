"""Host embedding client and transaction-scoped cache, independent of their callers."""

from __future__ import annotations

import hashlib
import json
import logging
import math
import sqlite3
import struct
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime
from http.client import HTTPException
from urllib.request import Request, urlopen

from firestorm._watch_queries import Queries

from firestorm.plugins.vectors import unit_vector

log = logging.getLogger(__name__)

DEFAULT_CACHE_ENTRIES = 4096


def text_sha256(text: str) -> str:
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def _vector(value: object) -> tuple[float, ...]:
    if not isinstance(value, list) or not value or any(type(item) not in (int, float) for item in value):
        raise ValueError("expected a nonempty numeric embedding")
    vector = tuple(float(item) for item in value)
    if not 0 < math.hypot(*vector) < math.inf:
        raise ValueError("expected a finite nonzero embedding")
    return vector


def cosine(left: Sequence[float], right: Sequence[float]) -> float | None:
    if len(left) != len(right):
        return None
    lhs, rhs = math.hypot(*left), math.hypot(*right)
    if not (0 < lhs < math.inf and 0 < rhs < math.inf):
        return None
    return max(-1.0, min(1.0, math.fsum((a / lhs) * (b / rhs) for a, b in zip(left, right, strict=True))))


@dataclass(frozen=True)
class EmbeddingClient:
    url: str
    model: str
    api_key: str = field(repr=False)

    @classmethod
    def from_env(cls, env: Mapping[str, str]) -> EmbeddingClient | None:
        url = env.get("FIRESTORM_EMBEDDING_URL", "").strip().rstrip("/")
        if not url:
            return None
        return cls(
            url if url.endswith("/embeddings") else f"{url}/embeddings",
            env.get("FIRESTORM_EMBEDDING_MODEL") or "qwen3-embedding:latest",
            env.get("FIRESTORM_EMBEDDING_API_KEY", ""),
        )

    @property
    def space(self) -> str:
        # Never compare embeddings from different deployments/models, even at the same dimension.
        return hashlib.sha256(f"{self.url}\n{self.model}".encode()).hexdigest()

    def embed(self, texts: Sequence[str]) -> list[tuple[float, ...]] | None:
        payload = json.dumps({"model": self.model, "input": list(texts)}).encode()
        headers = {"Content-Type": "application/json"}
        if self.api_key:
            headers["Authorization"] = f"Bearer {self.api_key}"
        try:
            if not self.url.startswith(("http://", "https://")):
                raise ValueError("expected an HTTP(S) embedding URL")
            with urlopen(Request(self.url, data=payload, headers=headers), timeout=2) as response:
                data = json.loads(response.read(8 * 1024 * 1024))["data"]
            if not isinstance(data, list) or len(data) != len(texts):
                raise ValueError("expected one embedding per input")
            ordered = sorted(data, key=lambda item: item["index"])
            if [item["index"] for item in ordered] != list(range(len(texts))):
                raise ValueError("embedding response indices did not match inputs")
            vectors = [_vector(item["embedding"]) for item in ordered]
            if len({len(vector) for vector in vectors}) > 1:
                raise ValueError("inconsistent embedding dimensions")
        except (OSError, HTTPException, TypeError, ValueError, KeyError, OverflowError) as exc:
            # No URLs, credentials, response bodies, or unpublished findings in operator logs.
            log.warning("Embeddings unavailable (%s)", type(exc).__name__)
            return None
        return vectors


def _timestamp(now: datetime) -> str:
    if now.utcoffset() is None:
        raise ValueError("embedding cache timestamps must be timezone-aware")
    return now.astimezone(UTC).isoformat(timespec="microseconds")


class EmbeddingCache:
    """Caller owns the dispatch connection and transaction; this never commits or does HTTP.

    Store cache misses and write journal receipts in the same transaction.
    A hit without ``now`` is read-only, for replay. Use the stored float32 values
    even on the first run. Offline pruning preserves journaled references.
    """

    def __init__(self, db: sqlite3.Connection) -> None:
        self._queries = Queries(db)

    def get(self, embedding_space: str, text_sha256: str, *, now: datetime | None = None) -> tuple[float, ...] | None:
        row = self._queries.cached_embedding(embedding_space=embedding_space, text_sha256=text_sha256)
        if row is None:
            return None
        vector = struct.unpack(f"<{row.dim}f", row.vector_blob)
        if now is not None:
            self._queries.touch_embedding(embedding_space=embedding_space, text_sha256=text_sha256, now=_timestamp(now))
        return vector

    def put(
        self, embedding_space: str, text_sha256: str, vector: Sequence[float], *, now: datetime
    ) -> tuple[float, ...]:
        """Insert a normalized vector; never replace bytes that a receipt may already reference."""
        unit = unit_vector(vector)
        self._queries.insert_embedding(
            embedding_space=embedding_space,
            text_sha256=text_sha256,
            dim=len(unit),
            vector_blob=struct.pack(f"<{len(unit)}f", *unit),
            now=_timestamp(now),
        )
        stored = self.get(embedding_space, text_sha256, now=now)
        if stored is None:
            raise RuntimeError("embedding cache insert did not leave a vector")
        return stored

    def prune(self, *, max_entries: int = DEFAULT_CACHE_ENTRIES, protected: Iterable[tuple[str, str]] = ()) -> int:
        """Bound total entries by LRU, except when the protected keys alone exceed the cap.

        The journal's receipts protect their keys in SQL. ``protected`` can additionally
        pin (embedding_space, text_sha256) keys for the caller's own retention policy.
        """
        if type(max_entries) is not int or max_entries < 0:
            raise ValueError("max_entries must be a nonnegative integer")
        return self._queries.prune_embeddings(max_entries=max_entries, protected_json=json.dumps(list(protected)))
