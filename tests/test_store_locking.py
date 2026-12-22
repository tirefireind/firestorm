"""Firestorm's processes share their SQLite databases. A writer waits its turn instead of failing at once:
every connection waits on a busy database, and a store's read-then-write methods take the write lock up
front, never upgrading a stale read snapshot (which SQLite refuses at once, whatever the timeout)."""

from __future__ import annotations

import json
import sqlite3
from pathlib import Path

import pytest
from job_fixtures import add_job

from firestorm.connections import read_only
from firestorm.driver.scheduler import DispatchStore
from firestorm.store import Store


@pytest.fixture
def store(tmp_path: Path):
    store = Store(tmp_path / "state.sqlite3")
    add_job(store, "sv-x", "X", "goal:o/r")
    yield store
    store.db.close()


def _stale_snapshot(store: Store, path: Path, other_job: str) -> None:
    """The store's connection left reading an old snapshot, and another process writing since."""
    store.db.execute("BEGIN")
    store.console_session("nobody")
    other = sqlite3.connect(path, isolation_level=None)
    other.execute("INSERT INTO job(id, title, tracker, state) VALUES (?, 'Other', 'goal:o/r', 'running')", (other_job,))
    other.close()


def test_registering_an_activation_takes_the_write_lock_instead_of_upgrading_a_stale_read(store, tmp_path) -> None:
    _stale_snapshot(store, tmp_path / "state.sqlite3", "sv-one")
    store.register_activation(activation_id="mn-1", job_id="sv-x", role="mender", task_ref="span:1", tasking="t")
    assert store.console_session("mn-1")["status"] == "running"
    _stale_snapshot(store, tmp_path / "state.sqlite3", "sv-two")
    store.set_session_status("mn-1", "archived")
    assert store.console_session("mn-1")["status"] == "archived"


def test_busy_snapshot_is_reported_without_changing_the_error_or_transaction(store, tmp_path, caplog):
    _stale_snapshot(store, tmp_path / "state.sqlite3", "sv-other")
    with pytest.raises(sqlite3.OperationalError) as got:
        store.q.upsert_job(id="sv-private", title="test", tracker="goal:o/r", dispatch_managed=0)
    assert got.value.sqlite_errorcode == sqlite3.SQLITE_BUSY_SNAPSHOT
    assert store.db.in_transaction
    store.db.rollback()
    assert store.job("sv-private") is None
    records = [json.loads(r.getMessage()) for r in caplog.records if r.name == "firestorm.sqlite"]
    assert any(r["query"] == "upsert_job" and r["outcome"] == "busy" and r["phase"] == "execute" for r in records)
    assert "sv-private" not in caplog.text


def test_every_store_opens_with_the_house_pragmas(tmp_path: Path) -> None:

    web = Store(tmp_path / "web.sqlite3")
    dispatch = DispatchStore(tmp_path / "dispatch.sqlite3")
    reader = read_only(tmp_path / "web.sqlite3", database="web")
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
