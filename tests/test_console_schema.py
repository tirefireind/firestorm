"""The console's schema is declared once, in its anosqlc query files, and reconciled on open: a
console from before a table or column existed gains it, and a schema-managed service refuses a
database a migration has not yet brought up to date, naming what is missing."""

from __future__ import annotations

import sqlite3
from pathlib import Path

import pytest

from firestorm.store import Store
from firestorm.watch import commands

#: The console as an older Firestorm left it: some tables, some of their columns, its old ladder's mark.
OLD = """
CREATE TABLE job (id TEXT PRIMARY KEY, title TEXT NOT NULL, tracker TEXT NOT NULL, state TEXT NOT NULL,
                  updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP);
CREATE TABLE notification (
    id TEXT PRIMARY KEY, consultation_id TEXT NOT NULL, revision INTEGER NOT NULL,
    recipient TEXT NOT NULL, channel TEXT NOT NULL, delivery_state TEXT NOT NULL,
    read_at TEXT, created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
    UNIQUE(consultation_id, revision, recipient, channel));
INSERT INTO job(id, title, tracker, state) VALUES ('job-a', 'Job A', 'goal:o/r', 'running');
PRAGMA user_version=3;
"""


def _old(path: Path) -> None:
    db = sqlite3.connect(path)
    db.executescript(OLD)
    db.close()


def _columns(path: Path, table: str) -> set[str]:
    db = sqlite3.connect(path)
    try:
        return {row[1] for row in db.execute(f"PRAGMA table_info({table})")}
    finally:
        db.close()


def test_an_older_console_gains_the_tables_and_columns_it_lacks_and_keeps_its_rows(tmp_path: Path) -> None:
    path = tmp_path / "web.sqlite3"
    _old(path)
    store = Store(path)
    try:
        assert store.job("job-a")["title"] == "Job A"
        assert store.job("job-a")["dispatch_managed"] == 0
    finally:
        store.db.close()
    assert {"payload", "attempts", "next_attempt_at", "last_error", "delivered_at"} <= _columns(path, "notification")
    assert {"agent_session", "event", "consultation"} <= {
        row[0] for row in sqlite3.connect(path).execute("SELECT name FROM sqlite_master WHERE type='table'")
    }


def test_a_schema_managed_service_refuses_a_console_not_yet_migrated_and_opens_one_that_is(tmp_path: Path) -> None:
    path = tmp_path / "web.sqlite3"
    _old(path)
    with pytest.raises(RuntimeError, match=r"lacks job\.dispatch_managed, .*conversation, agent_session"):
        Store(path, migrate=False)
    Store(path).db.close()  # The migration a deploy runs first.
    Store(path, migrate=False).db.close()


def test_legacy_conversations_keep_their_activations_and_storms_keep_their_boards(tmp_path: Path) -> None:
    path = tmp_path / "web.sqlite3"
    store = Store(path)
    for name, mode, apex in (("manual", "implementer", False), ("advisor", "summit", True), ("prime", "prime", True)):
        commands.create_supervisor(
            store,
            name=name,
            title=name.title(),
            goal="Explore the project",
            mode=mode,
            apex=apex,
            initial_prompt="Explore first." if apex else None,
        )
    store.register_activation(
        activation_id="existing-impl",
        job_id="sv-manual",
        role="implementer",
        task_ref="goal:sv-manual",
        tasking="Explore",
    )
    store.append("existing-impl", "sv-manual", "message_end", {"role": "assistant", "message": "An existing turn"})
    review = store.create_source_job("review")["job_id"]
    with store.db:
        store.q.set_job_project(job_id="sv-prime", project=None, forge="")
        store.q.set_job_project(job_id=review, project=None, forge="")
    store.db.close()

    upgraded = Store(path)
    try:
        assert {row["id"] for row in upgraded.jobs()} == {"sv-prime", review}
        for job in upgraded.jobs():
            assert job["project"] == "contact-light/source"
            assert job["project_forge"] == "https://git.tirefireind.us"
        assert {row["id"]: row["mode"] for row in upgraded.conversations()} == {
            "sv-manual": "implementer",
            "sv-advisor": "summit",
        }
        assert upgraded.session_url("sv-manual", "existing-impl") == "/conversations/sv-manual?session=existing-impl"
        assert upgraded.console_events_page("existing-impl")["items"][0]["message"] == "An existing turn"
    finally:
        upgraded.db.close()


def test_archived_session_duration_uses_its_first_finish_despite_late_updates(tmp_path: Path) -> None:
    store = Store(tmp_path / "web.sqlite3")
    store.register_job("job-a", "Job A", "goal:o/r")
    session = dict(activation_id="finished", job_id="job-a", role="mender", task_ref="span:1", tasking="Repair")
    store.register_activation(**session)
    store.set_session_status("finished", "archived")
    with store.db:
        store.db.execute(
            "UPDATE agent_session SET started_at=?, ended_at=? WHERE id='finished'",
            ("2026-11-20 01:00:00", "2026-11-20 02:30:00"),
        )
    store.set_session_status("finished", "archived")
    store.register_activation(**session, status="archived")
    store.append("finished", "job-a", "message_end", {"role": "assistant", "message": "Late transcript"})
    [row] = store.sessions_with_activity("job-a")
    assert row["ended_epoch"] - row["started_epoch"] == 90 * 60
    assert row["last_update_epoch"] > row["ended_epoch"]

    store.register_activation(**{**session, "activation_id": "already-archived"}, status="archived")
    instant = next(row for row in store.sessions_with_activity("job-a") if row["id"] == "already-archived")
    assert instant["started_epoch"] == instant["ended_epoch"]


def test_director_chat_recovers_older_outbox_timestamps_after_schema_preparation(tmp_path: Path) -> None:
    path = tmp_path / "web.sqlite3"
    store = Store(path)
    store.register_job("sv-old", "Old storm", "goal:o/r")
    store.register_activation(
        activation_id="old-head", job_id="sv-old", role="supervisor", task_ref="goal:sv-old", tasking="Old storm"
    )
    store.db.close()
    with sqlite3.connect(path) as db:
        db.execute("ALTER TABLE session_message DROP COLUMN created_at")
        db.execute(
            "INSERT INTO session_message(idempotency_key,session_id,message,status) "
            "VALUES ('old-directive','old-head','Retain the legacy contract.','accepted')"
        )
        db.execute(
            "INSERT INTO event(job_id,session_id,kind,body,created_at) "
            "VALUES ('sv-old','old-head','owner_message',?, '2026-11-12 11:15:00')",
            ('{"command_id":"old-directive"}',),
        )
    Store(path).db.close()
    managed = Store(path, migrate=False)
    try:
        [directive] = managed.director_directives("sv-old")
        assert (directive["text"], directive["at"]) == ("Retain the legacy contract.", "2026-11-12 11:15:00")
    finally:
        managed.db.close()
