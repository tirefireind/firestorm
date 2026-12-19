from __future__ import annotations

import json
import sqlite3
from contextlib import closing

import pytest
from anosqlc_runtime import ConnectionBuilder, timing
from firestorm._queries import Queries
from firestorm._watch_queries import Queries as WatchQueries
from job_fixtures import add_job

from firestorm import connections
from firestorm.driver.scheduler import DispatchStore
from firestorm.store import Store


def _records(caplog):
    return [json.loads(r.getMessage()) for r in caplog.records if r.name == "firestorm.sqlite"]


def test_all_mode_names_generated_and_filtered_queries_without_values(tmp_path, monkeypatch, caplog):
    monkeypatch.setenv("FIRESTORM_SQLITE_TIMING", "all")
    secret = "private-job-and-binding"
    web = Store(tmp_path / "private-web-file.sqlite3")
    dispatch_path = tmp_path / "private-dispatch-file.sqlite3"
    dispatch = DispatchStore(dispatch_path)
    with (
        closing(web.db),
        closing(dispatch.db),
        closing(connections.read_only(dispatch_path, database="dispatch")) as ro,
    ):
        assert {r["database"] for r in _records(caplog) if r["query"] == "setup_pragma"} == {"web", "dispatch"}
        add_job(web, secret, "private-title", "goal:o/r")
        caplog.clear()
        assert web.q.session(id=secret) is None
        assert web.q.jobs(include_conversations=0).filter(id=secret).fetchall()[0].id == secret
        assert not WatchQueries(ro).all_supervisor_branches().fetchall()

    records = _records(caplog)
    assert {(r["database"], r["query"], r["phase"], r["outcome"]) for r in records} == {
        (database, query, phase, "ok")
        for database, query in [("web", "session"), ("web", "jobs"), ("dispatch", "all_supervisor_branches")]
        for phase in ("execute", "fetch")
    }
    for record in records:
        assert set(record) == {"event", "database", "query", "phase", "elapsed_ms", "outcome", "suppressed"}
        assert record["event"] == "firestorm.sqlite.query"
        assert record["elapsed_ms"] >= 0
    assert secret not in caplog.text
    assert "private-title" not in caplog.text
    assert "sqlite3" not in caplog.text
    assert "SELECT" not in caplog.text


def test_default_threshold_covers_bulk_fetch_and_cumulative_steps(tmp_path, monkeypatch, caplog):
    monkeypatch.delenv("FIRESTORM_SQLITE_TIMING", raising=False)
    monkeypatch.setattr(connections, "_budget", connections._Budget())
    now = 0
    monkeypatch.setattr(timing, "monotonic_ns", lambda: now)
    web = Store(tmp_path / "web.sqlite3")
    with closing(web.db):
        for i in range(2):
            add_job(web, f"sv-{i}", "test", "goal:o/r")
        assert len(web.q.jobs(include_conversations=0).fetchall()) == 2
        assert not _records(caplog)

        def row_factory(cursor, row):
            nonlocal now
            now += 25_000_000
            return sqlite3.Row(cursor, row)

        web.db.row_factory = row_factory
        assert len(web.q.jobs(include_conversations=0).fetchall()) == 2
        # Each step is below the threshold, but the combined SQLite time is not.
        rows = iter(web.q.jobs(include_conversations=0))
        try:
            next(rows)
            now += 1_000_000_000  # consumer time isn't SQLite time
            next(rows)
            assert [r["phase"] for r in _records(caplog)] == ["fetch", "step"]
        finally:
            rows.close()

    assert [(r["query"], r["phase"], r["elapsed_ms"]) for r in _records(caplog)] == [
        ("jobs", "fetch", 50),
        ("jobs", "step", 50),
    ]


def test_sqlite_busy_timeout_is_included_in_elapsed_time(tmp_path, monkeypatch, caplog):
    monkeypatch.delenv("FIRESTORM_SQLITE_TIMING", raising=False)
    monkeypatch.setattr(connections, "_budget", connections._Budget())
    path = tmp_path / "web.sqlite3"
    web = Store(path)
    with closing(web.db):
        # Shorten only the test contender's busy timeout; do not change the
        # application default. Keep the write lock held until SQLite gives up.
        contender = ConnectionBuilder(str(path), pragmas=("busy_timeout=75",), timing=connections._timing("web")).open()
        with closing(contender), web.q.transaction(mode="IMMEDIATE"):
            caplog.clear()
            with pytest.raises(sqlite3.OperationalError) as got, Queries(contender).transaction(mode="IMMEDIATE"):
                pytest.fail("a second writer got the write lock")
            assert got.value.sqlite_errorcode == sqlite3.SQLITE_BUSY
            assert not contender.in_transaction
            assert web.db.in_transaction
            [record] = _records(caplog)
            assert (record["query"], record["phase"], record["outcome"]) == ("begin", "execute", "busy")
            assert record["elapsed_ms"] >= 50


def test_default_timing_budget_reports_suppression_on_next_window(monkeypatch, caplog):
    monkeypatch.delenv("FIRESTORM_SQLITE_TIMING", raising=False)
    monkeypatch.setattr(connections, "_budget", connections._Budget())
    now = 0
    monkeypatch.setattr(connections, "monotonic_ns", lambda: now)
    observer = connections._timing("dispatch")
    for _ in range(61):
        observer.report("begin", "execute", 0, "busy")
    assert len(_records(caplog)) == 60
    now += 60_000_000_000
    observer.report("statement", "fetch", 50_000_000, "ok")
    assert _records(caplog)[-1]["suppressed"] == 1


def test_fetch_error_is_unchanged_and_failure_to_log_does_not_break_rollback(tmp_path, monkeypatch, caplog):
    monkeypatch.delenv("FIRESTORM_SQLITE_TIMING", raising=False)
    monkeypatch.setattr(connections, "_budget", connections._Budget())
    web = Store(tmp_path / "web.sqlite3")
    with closing(web.db):
        add_job(web, "sv-existing", "test", "goal:o/r")
        caplog.clear()
        original = ValueError("secret row factory error")

        def bad_row(*_):
            raise original

        web.db.row_factory = bad_row
        with pytest.raises(ValueError) as got:
            web.q.jobs(include_conversations=0).fetchall()
        assert got.value is original
        assert [(r["query"], r["phase"], r["outcome"]) for r in _records(caplog)] == [("jobs", "fetch", "error")]
        assert "secret" not in caplog.text
        web.db.row_factory = sqlite3.Row

        def bad_logger(*_):
            raise RuntimeError("sink failed")

        monkeypatch.setenv("FIRESTORM_SQLITE_TIMING", "all")
        monkeypatch.setattr(connections._log, "warning", bad_logger)
        other = Store(tmp_path / "other.sqlite3")
        with closing(other.db):
            with pytest.raises(ValueError) as got, other.q.transaction(mode="IMMEDIATE"):
                other.q.upsert_job(id="sv-rolled-back", title="test", tracker="goal:o/r", dispatch_managed=0)
                raise original
            assert got.value is original
            assert not other.db.in_transaction
            assert not other.q.jobs(include_conversations=0).fetchall()
