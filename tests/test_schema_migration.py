from __future__ import annotations

import sqlite3
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from pathlib import Path

import pytest
from job_fixtures import add_job

from firestorm.driver.scheduler import DispatchStore
from firestorm.ops.migrate import migrate_databases
from firestorm.store import Store


def test_managed_services_require_prepared_schemas(tmp_path: Path) -> None:
    instance_root = tmp_path / "instance"
    web_state = tmp_path / "web" / "state.sqlite3"
    with pytest.raises(RuntimeError, match="web schema is not prepared: it lacks job"):
        Store(web_state, migrate=False)
    with pytest.raises(RuntimeError, match="dispatch schema is not prepared: it lacks watch"):
        DispatchStore(instance_root / "dispatch.sqlite3", migrate=False)

    with ThreadPoolExecutor(max_workers=2) as pool:
        futures = [pool.submit(migrate_databases, instance_root, web_state) for _ in range(2)]
        for future in futures:
            future.result(timeout=10)

    web = Store(web_state, migrate=False)
    dispatch = DispatchStore(instance_root / "dispatch.sqlite3", migrate=False)
    try:
        add_job(web, "watch-a", "Watch A", "forgejo:owner/repo")
        dispatch.watches.ensure("watch-a")
    finally:
        web.db.close()
        dispatch.db.close()

    migrate_databases(instance_root, web_state)
    web = Store(web_state, migrate=False)
    dispatch = DispatchStore(instance_root / "dispatch.sqlite3", migrate=False)
    try:
        assert web.job("watch-a") is not None
        assert dispatch.watches.q.watch_row(watch_id="watch-a") is not None
    finally:
        web.db.close()
        dispatch.db.close()


def test_managed_migration_rekeys_legacy_repair_receipts(tmp_path: Path) -> None:
    web_state = tmp_path / "state.sqlite3"
    with sqlite3.connect(web_state) as db:
        db.execute("""CREATE TABLE pr_repair_dispatch (
            repo TEXT NOT NULL, pr_number INTEGER NOT NULL, publication TEXT NOT NULL,
            PRIMARY KEY (repo, pr_number, publication)
        )""")
        db.execute("INSERT INTO pr_repair_dispatch VALUES ('owner/repo', 42, 'publication-a')")

    migrate_databases(tmp_path, web_state)
    store = Store(web_state, migrate=False)
    try:
        receipt = dict(repo="owner/repo", pr_number=42, publication="publication-a")
        assert store.q.record_pr_repair_dispatch(**receipt, retry_of=None) == 0
        assert store.q.record_pr_repair_dispatch(**receipt, retry_of="refused-command") == 1
        assert store.q.record_pr_repair_dispatch(**receipt, retry_of="refused-command") == 0
        store.db.commit()
    finally:
        store.db.close()

    migrate_databases(tmp_path, web_state)
    with sqlite3.connect(web_state) as db:
        assert db.execute("SELECT * FROM pr_repair_dispatch ORDER BY attempt_key").fetchall() == [
            ("owner/repo", 42, "publication-a", ""),
            ("owner/repo", 42, "publication-a", "refused-command"),
        ]


def test_managed_services_open_a_newer_schema(tmp_path: Path) -> None:
    instance_root = tmp_path / "instance"
    web_state = tmp_path / "web.sqlite3"
    migrate_databases(instance_root, web_state)
    for path, table in ((web_state, "job"), (instance_root / "dispatch.sqlite3", "watch")):
        db = sqlite3.connect(path)
        db.execute(f"ALTER TABLE {table} ADD COLUMN from_a_newer_release TEXT")
        db.execute("PRAGMA user_version=99")
        db.commit()
        db.close()
    # Both schemas are reconciled, not versioned: a newer one only adds, and an older reader opens it.
    Store(web_state, migrate=False).db.close()
    dispatch = DispatchStore(instance_root / "dispatch.sqlite3", migrate=False)
    try:
        dispatch.watches.ensure("watch-a")
        assert dispatch.watches.q.watch_row(watch_id="watch-a") is not None
    finally:
        dispatch.db.close()
    migrate_databases(instance_root, web_state)


def test_worktree_gc_indexes_on_existing_database_preserve_retention(tmp_path: Path) -> None:
    web_state = tmp_path / "state.sqlite3"
    web = Store(web_state)
    with closing(web.db):
        # Simulate the previous schema on a connection that stays open during upgrade.
        web.db.execute("DROP INDEX event_conversation_retention")
        web.db.execute("DROP INDEX agent_session_by_job_status")
        for job, state, status, kind in (
            ("closed", "done", "hibernated", "conversation_auto_closed"),
            ("retired", "stopped", "hibernated", "conversation_legacy_retired"),
            ("archived", "archived", "archived", "conversation_auto_closed"),
            ("ordinary", "done", "hibernated", "runner_ready"),
            ("running", "stopped", "running", None),
            ("unknown", "archived", "unknown", None),
            ("hibernating", "done", "hibernating", None),
        ):
            add_job(web, job, job, "forgejo:owner/repo")
            web.q.insert_conversation(
                id=job, job_id=job, project="owner/repo", forge="", mode="implementer", launch=None
            )
            web.q.register_session(
                id=job, job_id=job, persona="implementer", daemon="pi", tasking="", task_ref="", status=status
            )
            web.set_job_state(job, state)
            if kind:
                web.append(job, job, kind, {})
        # A retention event must belong to a session of the same job.
        web.append("retired", "ordinary", "conversation_legacy_retired", {})
        web.db.commit()

        migrate_databases(tmp_path, web_state)
        migrate_databases(tmp_path, web_state)
        statements: list[str] = []
        web.db.set_trace_callback(statements.append)
        try:
            rows = web.q.worktree_gc_candidates(cutoff=10**12, job_id=None).fetchall()
        finally:
            web.db.set_trace_callback(None)
        assert [row.id for row in rows] == ["archived", "ordinary"]
        assert not web.q.worktree_gc_candidates(cutoff=10**12, job_id="closed").fetchall()
        assert [row.id for row in web.q.worktree_gc_candidates(cutoff=0, job_id=None).fetchall()] == ["archived"]

        (sql,) = statements
        plan = [row[3] for row in web.db.execute("EXPLAIN QUERY PLAN " + sql)]
        assert any(line.startswith("SEARCH e ") and "event_conversation_retention" in line for line in plan), plan
        assert any(line.startswith("SEARCH s ") and "agent_session_by_job_status" in line for line in plan), plan
        assert not any(line.startswith(("SCAN e ", "SCAN s ")) or line in ("SCAN e", "SCAN s") for line in plan), plan