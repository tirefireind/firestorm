"""The console's schema is declared once, in its anosqlc query files, and reconciled on open: a
console from before a table or column existed gains it, and a schema-managed service refuses a
database a migration has not yet brought up to date, naming what is missing."""

from __future__ import annotations

import sqlite3
from contextlib import closing
from pathlib import Path

import pytest
from firestorm._queries import Queries
from job_fixtures import add_job

from firestorm.ops.reset_instance import archive_instance
from firestorm.store import Store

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
        assert store.original_assignment("job-a") is None  # A legacy title is not an assignment.
    finally:
        store.db.close()
    assert {"payload", "attempts", "next_attempt_at", "last_error", "delivered_at"} <= _columns(path, "notification")
    assert {"agent_session", "event", "consultation", "job_assignment"} <= {
        row[0] for row in sqlite3.connect(path).execute("SELECT name FROM sqlite_master WHERE type='table'")
    }


def test_a_schema_managed_service_refuses_a_console_not_yet_migrated_and_opens_one_that_is(tmp_path: Path) -> None:
    path = tmp_path / "web.sqlite3"
    _old(path)
    with pytest.raises(RuntimeError, match=r"lacks job\.dispatch_managed, .*conversation, .*agent_session") as error:
        Store(path, migrate=False)
    assert "job_assignment" in str(error.value)
    Store(path).db.close()  # The migration a deploy runs first.
    Store(path, migrate=False).db.close()


# The old registration query names the required column and changes only mutable fields on retry.
PREVIOUS_REGISTER = """
INSERT INTO agent_session (id, job_id, persona, daemon, tasking, task_ref, control, status, ended_at)
VALUES (?, 'job-a', ?, 'Named', 'Original task', 'span:1', 'canonical', ?,
        CASE WHEN ? = 'archived' THEN CURRENT_TIMESTAMP END)
ON CONFLICT (id) DO UPDATE SET status = excluded.status,
ended_at = CASE
    WHEN excluded.status != 'archived' THEN NULL
    WHEN agent_session.status = 'archived' THEN agent_session.ended_at
    ELSE excluded.ended_at
END;
"""


def _previous_session_schema(path: Path) -> None:
    store = Store(path)
    with closing(store.db) as db:
        add_job(store, "job-a", "Job A", "goal:o/r")
        with db:
            # The pre-bridge schema had neither the trigger nor the views that read the new column.
            db.execute("DROP TRIGGER mirror_session_class")
            db.execute("DROP VIEW parked_conversation_reply")
            db.execute("DROP VIEW consultation_goal_receiver")
            db.execute("ALTER TABLE agent_session DROP COLUMN session_class")


def test_session_classes_preserve_old_rows_and_mix_release_writes(tmp_path: Path) -> None:
    path = tmp_path / "web.sqlite3"
    _previous_session_schema(path)
    with closing(sqlite3.connect(path)) as previous:
        with previous:
            previous.execute(PREVIOUS_REGISTER, ("existing", "Unknown.Legacy-Class", "running", "running"))
            previous.execute("UPDATE agent_session SET runner_cursor = 24 WHERE id = 'existing'")
            previous.execute(
                "INSERT INTO event (seq, job_id, session_id, kind, body) VALUES (31, 'job-a', 'existing', 'note', ?)",
                ('{"type":"note","message":"Previous history"}',),
            )
        Store(path).db.close()
        current = Store(path, migrate=False)
        with closing(current.db):
            # Opening the old schema for migration also installs both consultation views.
            assert current.q.active_consultation_owner_session(job_id="job-a") is None
            assert not current.conversation_wake_pending("job-a")
            with previous:
                previous.execute(PREVIOUS_REGISTER, ("from-previous", "mender", "running", "running"))
            current.register_activation(
                activation_id="from-current", job_id="job-a", role="critic", task_ref="span:1", tasking="Review"
            )
            with previous:
                previous.execute(PREVIOUS_REGISTER, ("from-current", "critic", "archived", "archived"))
            current.register_activation(
                activation_id="from-previous",
                job_id="job-a",
                role="mender",
                task_ref="span:1",
                tasking="Retry",
                status="archived",
            )
            expected = {
                "existing": ("Unknown.Legacy-Class", "running"),
                "from-previous": ("mender", "archived"),
                "from-current": ("critic", "archived"),
            }
            previous_rows = previous.execute("SELECT id, persona, status FROM agent_session")
            assert {sid: (cls, status) for sid, cls, status in previous_rows} == expected
            assert {row["id"]: (row["persona"], row["status"]) for row in current.sessions("job-a")} == expected
            for session in (current.session("existing"), *current.sessions_with_activity("job-a")):
                assert session["persona"] == expected[session["id"]][0]
                assert "session_class" not in session
            assert current.session("existing")["runner_cursor"] == 24
            assert current.session("from-previous")["tasking"] == "Original task"
            assert current.events("existing") == [
                {"seq": 31, "job_id": "job-a", "session_id": "existing", "type": "note", "message": "Previous history"}
            ]
            event = {
                "activation_id": "existing",
                "sequence": 25,
                "type": "message_end",
                "recorded_at": "2026-12-01T00:00:00Z",
                "message": {"role": "assistant", "usage": {"input": 2, "output": 1}},
            }
            assert current.append_runner_event("existing", event)
            assert not current.append_runner_event("existing", event)
            assert current.events("existing")[-1]["runner_sequence"] == 25
            usage = current.effectiveness_report("job-a", since=event["recorded_at"])["by_role"]
            assert list(usage) == ["Unknown.Legacy-Class"]
            assert usage["Unknown.Legacy-Class"]["calls"] == 1
        reader = Store.open_read_only(path)
        with closing(reader.db):
            assert reader.session("from-previous")["persona"] == "mender"
            assert reader.session("existing")["runner_cursor"] == 25


def test_session_class_upgrade_rolls_back_column_backfill_and_bridge(tmp_path: Path, monkeypatch) -> None:
    path = tmp_path / "web.sqlite3"
    _previous_session_schema(path)
    with closing(sqlite3.connect(path)) as previous:
        with previous:
            previous.execute(PREVIOUS_REGISTER, ("before", "mender", "running", "running"))
        install = Queries.mirror_session_class

        def interrupt(tx):
            install(tx)
            assert tx.session(id="before").session_class == "mender"
            # A reader already using the database does not see a half-installed schema.
            assert "session_class" not in {row[1] for row in previous.execute("PRAGMA table_info(agent_session)")}
            raise RuntimeError("interrupted session class upgrade")

        with monkeypatch.context() as fault:
            fault.setattr(Queries, "mirror_session_class", interrupt)
            with pytest.raises(RuntimeError, match="interrupted session class upgrade"):
                Store(path)
        assert "session_class" not in _columns(path, "agent_session")
        assert not Queries(previous).session_class_bridge_ready()
        with previous:
            previous.execute(PREVIOUS_REGISTER, ("after-failure", "critic", "running", "running"))
        store = Store(path)
        with closing(store.db):
            assert {row["id"]: row["persona"] for row in store.sessions("job-a")} == {
                "before": "mender",
                "after-failure": "critic",
            }


def test_non_migrating_session_readers_require_a_completed_bridge(tmp_path: Path) -> None:
    path = tmp_path / "web.sqlite3"
    _previous_session_schema(path)
    with pytest.raises(RuntimeError, match=r"lacks agent_session\.session_class"):
        Store(path, migrate=False)
    assert "session_class" not in _columns(path, "agent_session")

    # A column alone is not a readiness receipt: no candidate can read unsynchronized legacy rows.
    with closing(sqlite3.connect(path)) as db, db:
        db.execute("ALTER TABLE agent_session ADD COLUMN session_class TEXT")
        db.execute(PREVIOUS_REGISTER, ("unbridged", "mender", "running", "running"))
    with pytest.raises(RuntimeError, match="lacks the session class bridge"):
        Store(path, migrate=False)
    with pytest.raises(RuntimeError, match="lacks the session class bridge"):
        Store.open_read_only(path)
    with closing(sqlite3.connect(path)) as db:
        assert db.execute("SELECT session_class FROM agent_session").fetchone() == (None,)
        assert not Queries(db).session_class_bridge_ready()


def test_reset_instance_archives_historical_dbs_and_boots_clean(tmp_path: Path) -> None:
    instance = tmp_path / "instance"
    instance.mkdir()
    web = instance / "web.sqlite3"
    dispatch = instance / "dispatch.sqlite3"
    Store(web).db.close()
    dispatch.write_text("old-dispatch")
    active = instance / "bundles" / "active"
    active.mkdir(parents=True)
    (active / "contact-light.json").write_text('{"manifest_id":"sha256:old"}')

    result = archive_instance(instance)
    assert result["archive_dir"] is not None
    assert not web.exists() and not dispatch.exists()
    assert list(active.glob("*.json")) == []
    archived = Path(result["archive_dir"])
    assert (archived / "web" / "web.sqlite3").is_file()
    assert (archived / "dispatch.sqlite3").is_file()
    assert (archived / "bundles" / "active" / "contact-light.json").is_file()

    fresh = Store(web)
    try:
        assert fresh.projects() == []
        assert fresh.jobs() == []
        assert fresh.conversations() == []
    finally:
        fresh.db.close()


def test_archived_session_duration_uses_its_first_finish_despite_late_updates(tmp_path: Path) -> None:
    store = Store(tmp_path / "web.sqlite3")
    add_job(store, "job-a", "Job A", "goal:o/r")
    session = {
        "activation_id": "finished",
        "job_id": "job-a",
        "role": "mender",
        "task_ref": "span:1",
        "tasking": "Repair",
    }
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
    add_job(store, "sv-old", "Old storm", "goal:o/r")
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
