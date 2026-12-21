"""The dispatch cache owns an immutable, normalized float32 value per space/text."""

import math
import struct
from contextlib import closing
from datetime import UTC, datetime, timedelta

import pytest

from firestorm import _watch_queries
from firestorm.driver.scheduler import DispatchStore
from firestorm.plugins.embeddings import EmbeddingCache, text_sha256

NOW = datetime(2026, 1, 1, tzinfo=UTC)


@pytest.fixture
def dispatch_db(tmp_path):
    with closing(DispatchStore(tmp_path / "dispatch.sqlite3").db) as db:
        yield db


def test_roundtrip_keeps_first_normalized_float32_value_per_key(dispatch_db):
    cache = EmbeddingCache(dispatch_db)
    key = text_sha256("λ")
    assert key == "6bb5604cb68c1e249874295f9dad38394b818646a41a813af58598b72f0c221b"
    assert cache.get("a", key) is None
    with dispatch_db:
        stored = cache.put("a", key, [3, 4], now=NOW)
        assert cache.put("b", key, [0, 9], now=NOW) == (0.0, 1.0)
        assert cache.put("a", key, [0, -1], now=NOW + timedelta(seconds=1)) == stored
    assert stored == pytest.approx((0.6, 0.8))
    assert math.hypot(*stored) == pytest.approx(1.0)
    row = _watch_queries.Queries(dispatch_db).cached_embedding(embedding_space="a", text_sha256=key)
    assert (row.dim, row.vector_blob) == (2, struct.pack("<2f", 0.6, 0.8))
    changes = dispatch_db.total_changes
    assert cache.get("a", key) == stored
    assert dispatch_db.total_changes == changes  # Hydrating an existing receipt need not touch LRU.


def test_prune_respects_last_use_and_protected_space_text_keys(dispatch_db):
    cache = EmbeddingCache(dispatch_db)
    pinned, read, idle = map(text_sha256, ["pinned", "read", "idle"])
    with dispatch_db:
        cache.put("a", pinned, [1], now=NOW)
        cache.put("b", pinned, [1], now=NOW)
        cache.put("a", read, [1], now=NOW + timedelta(seconds=1))
        cache.put("a", idle, [1], now=NOW + timedelta(seconds=2))
        cache.get("a", read, now=NOW + timedelta(seconds=3))
        assert cache.prune(max_entries=2, protected=[("a", pinned)]) == 2
        assert cache.get("a", pinned) == (1.0,)
        assert cache.get("a", read) == (1.0,)
        assert cache.get("b", pinned) is None
        assert cache.get("a", idle) is None
        assert cache.prune(max_entries=0, protected=[("a", pinned)]) == 1
        assert cache.get("a", pinned) == (1.0,)
        assert cache.prune(max_entries=0) == 1


def test_cache_changes_follow_the_callers_transaction(dispatch_db):
    cache = EmbeddingCache(dispatch_db)
    before, staged = map(text_sha256, ["committed", "staged"])
    with dispatch_db:
        cache.put("space", before, [1], now=NOW)
    dispatch_db.execute("BEGIN IMMEDIATE")
    cache.put("space", staged, [1], now=NOW)
    assert cache.prune(max_entries=0) == 2
    dispatch_db.rollback()
    assert cache.get("space", staged) is None
    assert cache.get("space", before) == (1.0,)


@pytest.mark.parametrize("value", [[], [0], [True], [float("nan")], [float("inf")], [1] * 8193])
def test_invalid_vectors_are_not_cached(dispatch_db, value):
    cache = EmbeddingCache(dispatch_db)
    key = text_sha256("bad")
    with pytest.raises(ValueError):
        cache.put("space", key, value, now=NOW)
    assert cache.get("space", key) is None


def test_previous_dispatch_schema_gains_the_cache_without_rebuilding(tmp_path, monkeypatch):
    path = tmp_path / "dispatch.sqlite3"
    with monkeypatch.context() as previous:
        previous.setattr(
            _watch_queries,
            "_MIGRATIONS",
            tuple(entry for entry in _watch_queries._MIGRATIONS if entry[0] != "migration_0059_embedding_cache"),
        )
        with closing(DispatchStore(path).db) as db, db:
            db.execute("INSERT INTO watch(id) VALUES ('retained')")
    with closing(DispatchStore(path).db) as db, db:
        assert db.execute("SELECT id FROM watch").fetchone()[0] == "retained"
        assert EmbeddingCache(db).put("space", text_sha256("text"), [1], now=NOW) == (1.0,)
    with closing(DispatchStore(path, migrate=False).db) as db:
        assert EmbeddingCache(db).get("space", text_sha256("text")) == (1.0,)
