"""Firestorm's processes share their SQLite databases. A writer waits its turn instead of failing at once:
every connection waits on a busy database, and a store's read-then-write methods take the write lock up
front, never upgrading a stale read snapshot (which SQLite refuses at once, whatever the timeout)."""

from __future__ import annotations

import sqlite3
from pathlib import Path

import pytest

from firestorm.connections import read_only
from firestorm.driver.scheduler import DispatchStore
from firestorm.store import Store


@pytest.fixture
def store(tmp_path: Path):
    store = Store(tmp_path / "state.sqlite3")
    store.register_job("sv-x", "X", "goal:o/r")
    yield store
    store.db.close()


def _stale_snapshot(store: Store, path: Path, other_job: str) -> None:
    """The store's connection left reading an old snapshot, and another process writing since."""
    store.db.execute("BEGIN")
    store.session("nobody")
    other = sqlite3.connect(path, isolation_level=None)
    other.execute("INSERT INTO job(id, title, tracker, state) VALUES (?, 'Other', 'goal:o/r', 'running')", (other_job,))
    other.close()


def test_registering_an_activation_takes_the_write_lock_instead_of_upgrading_a_stale_read(store, tmp_path) -> None:
    _stale_snapshot(store, tmp_path / "state.sqlite3", "sv-one")
    store.register_activation(activation_id="mn-1", job_id="sv-x", role="mender", task_ref="span:1", tasking="t")
    assert store.session("mn-1")["status"] == "running"
    _stale_snapshot(store, tmp_path / "state.sqlite3", "sv-two")
    store.set_session_status("mn-1", "archived")
    assert store.session("mn-1")["status"] == "archived"


def test_every_store_opens_with_the_house_pragmas(tmp_path: Path) -> None:

    web = Store(tmp_path / "web.sqlite3")
    dispatch = DispatchStore(tmp_path / "dispatch.sqlite3")
    reader = read_only(tmp_path / "web.sqlite3")
    try:
        for db in (web.db, dispatch.db):
            assert [
                db.execute(f"PRAGMA {name}").fetchone()[0]
                for name in ("journal_mode", "busy_timeout", "synchronous", "foreign_keys")
            ] == ["wal", 30000, 1, 1]
        assert reader.execute("PRAGMA busy_timeout").fetchone()[0] == 30000
    finally:
        reader.close()
        dispatch.db.close()
        web.db.close()
