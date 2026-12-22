"""The console's schema is declared once, in its anosqlc query files, and reconciled on open: a
console from before a table or column existed gains it, and a schema-managed service refuses a
database a migration has not yet brought up to date, naming what is missing."""

from __future__ import annotations

import sqlite3
from contextlib import closing
from pathlib import Path

import pytest
from firestorm._queries import _MIGRATIONS, SCHEMA, Queries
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
            db.execute("DROP TABLE goal_session_routing_v1")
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
            assert {row.id: (row.session_class, row.status) for row in current.q.all_sessions().fetchall()} == expected
            first_running = current.first_running_session("job-a")
            assert (first_running["id"], first_running["session_class"]) == ("existing", "Unknown.Legacy-Class")
            assert "persona" not in first_running
            sessions = current.console_sessions("job-a")
            assert {row["id"]: (row["session_class"], row["status"]) for row in sessions} == expected
            for session in (current.console_session("existing"), *current.console_sessions_with_activity("job-a")):
                assert session["session_class"] == expected[session["id"]][0]
                assert "persona" not in session
            assert current.console_session("existing")["runner_cursor"] == 24
            assert current.console_session("from-previous")["tasking"] == "Original task"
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
            assert reader.console_session("from-previous")["session_class"] == "mender"
            assert reader.console_session("existing")["runner_cursor"] == 25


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
            assert {row["id"]: row["session_class"] for row in store.console_sessions("job-a")} == {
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
    # The schema-managed service checks all declared tables first; the thread-local
    # reader checks the session bridge before routing because it never reconciles.
    with pytest.raises(RuntimeError, match="lacks goal_session_routing_v1"):
        Store(path, migrate=False)
    with pytest.raises(RuntimeError, match="lacks the session class bridge"):
        Store.open_read_only(path)
    with closing(sqlite3.connect(path)) as db:
        assert db.execute("SELECT session_class FROM agent_session").fetchone() == (None,)
        assert not Queries(db).session_class_bridge_ready()


def test_goal_session_routing_upgrade_is_atomic_and_keeps_previous_readers(tmp_path, monkeypatch) -> None:
    path = tmp_path / "web.sqlite3"
    old_views = ("parked_conversation_reply", "consultation_goal_receiver")
    historical = dict(_MIGRATIONS)
    store = Store(path)
    with closing(store.db) as db:
        add_job(store, "job-a", "Job A", "goal:o/r")
        db.executescript(
            "DROP VIEW parked_conversation_reply; DROP VIEW consultation_goal_receiver; "
            "DROP TABLE goal_session_routing_v1;"
        )
        db.executescript(historical["migration_0029_parked_conversation_replies"])
        db.executescript(historical["migration_0030_consultation_goal_receivers"])

    def old_write(db, sid, persona):
        with db:
            db.execute(PREVIOUS_REGISTER, (sid, persona, "running", "running"))
            db.execute("UPDATE agent_session SET task_ref = 'goal:job-a' WHERE id = ?", (sid,))

    with closing(sqlite3.connect(path)) as previous:
        old_write(previous, "old-head", "supervisor")
        old_write(previous, "unknown", "legacy.uninstalled")
        with pytest.raises(RuntimeError, match="lacks goal-session routing"):
            Store.open_read_only(path)
        old_ddl = [previous.execute("SELECT sql FROM sqlite_schema WHERE name = ?", (v,)).fetchone() for v in old_views]
        seed = Queries.seed_goal_session_routing

        def interrupt(tx, **row):
            seed(tx, **row)
            assert len(tx.goal_session_routing_facts().fetchall()) == 1
            assert not previous.execute("SELECT 1 FROM sqlite_schema WHERE name = 'goal_session_routing_v1'").fetchone()
            assert previous.execute("SELECT id FROM consultation_goal_receiver").fetchall() == [("old-head",)]
            raise RuntimeError("interrupted goal-session policy seed")

        with monkeypatch.context() as fault:
            fault.setattr(Queries, "seed_goal_session_routing", interrupt)
            with pytest.raises(RuntimeError, match="interrupted goal-session policy seed"):
                Store(path)
        assert not previous.execute("SELECT 1 FROM sqlite_schema WHERE name = 'goal_session_routing_v1'").fetchone()
        assert [
            previous.execute("SELECT sql FROM sqlite_schema WHERE name = ?", (v,)).fetchone() for v in old_views
        ] == old_ddl
        old_write(previous, "after-rollback", "implementer")

        Store(path).db.close()
        # The generated single-statement upgrade must reach the same schema as
        # the compiler's declaration, including the two previous-release views.
        with closing(sqlite3.connect(":memory:")) as declared:
            declared.executescript(SCHEMA)
            for name in (*old_views, "goal_session_routing_v1"):
                lookup = "SELECT sql FROM sqlite_schema WHERE name = ?"
                assert previous.execute(lookup, (name,)).fetchone() == declared.execute(lookup, (name,)).fetchone()
        current = Store(path, migrate=False)
        with closing(current.db):
            assert current.q.active_consultation_owner_session(job_id="job-a").id == "after-rollback"
            old_write(previous, "old-release-after-upgrade", "supervisor")
            current.register_activation(
                activation_id="candidate", job_id="job-a", role="implementer", task_ref="goal:job-a", tasking="Goal"
            )
            assert current.q.active_consultation_owner_session(job_id="job-a").id == "candidate"
        assert previous.execute("SELECT id FROM consultation_goal_receiver ORDER BY session_order").fetchall() == [
            ("old-head",),
            ("after-rollback",),
            ("old-release-after-upgrade",),
            ("candidate",),
        ]
        reader = Store.open_read_only(path)
        with closing(reader.db):
            assert reader.console_session("old-release-after-upgrade")["session_class"] == "supervisor"
            assert reader.q.active_consultation_owner_session(job_id="job-a").id == "candidate"


def test_goal_session_routing_keeps_lane_history_and_storm_authority_distinct(tmp_path: Path) -> None:
    store = Store(tmp_path / "web.sqlite3")
    with closing(store.db) as db:
        job = "job-a"
        goal = f"goal:{job}"
        add_job(store, job, "Initial title", "goal:o/r")
        with db:
            store.q.insert_conversation(
                id=job, job_id=job, project="o/r", forge="example", mode="implementer", launch="{}"
            )
        for sid, role, task in (
            ("operator", "implementer", goal),
            ("coordinator", "supervisor", goal),
            ("worker", "critic", goal),  # A goal-shaped task ref alone grants nothing.
        ):
            store.register_activation(activation_id=sid, job_id=job, role=role, task_ref=task, tasking="Goal")
        with db:
            assert not store.q.title_conversation_from_compaction(job_id=job, session_id="operator", title="Stale")
            assert not store.q.title_conversation_from_compaction(job_id=job, session_id="worker", title="Worker")
            assert store.q.title_conversation_from_compaction(job_id=job, session_id="coordinator", title="Current")
            db.execute("UPDATE job SET title_pinned = 1 WHERE id = ?", (job,))
            assert not store.q.title_conversation_from_compaction(job_id=job, session_id="coordinator", title="Auto")
            assert store.job(job)["title"] == "Current"

            for sid in ("operator", "coordinator", "worker"):
                cutoff = store.q.insert_event(job_id=job, session_id=sid, kind="note", body="{}")
                db.execute(
                    "INSERT INTO consultation (id, job_id, session_id, title, question, state) "
                    "VALUES (?, ?, ?, 'Title', 'Question?', 'resolved')",
                    (sid, job, sid),
                )
                store.q.insert_consultation_message(
                    id=sid,
                    consultation_id=sid,
                    revision=1,
                    role="owner",
                    kind="option",
                    body='{"message":"Proceed"}',
                    idempotency_key=sid,
                )
            assert store.q.fork_session(job_id=job, seq=cutoff, task_ref=goal).id == "coordinator"
            assert [row.session_id for row in store.q.fork_history(job_id=job, seq=cutoff, task_ref=goal)] == [
                "operator",
                "coordinator",
            ]
            assert [row["session_id"] for row in store.director_directives(job)] == ["coordinator"]

            db.execute("UPDATE agent_session SET status = 'hibernated' WHERE id = 'operator'")
            db.execute(
                "INSERT INTO session_message (idempotency_key, session_id, message, status) "
                "VALUES ('follow', 'operator', 'Follow up', 'queued')"
            )
            assert store.q.conversation_wake_pending(job_id=job).pending
            assert not store.q.carry_queued_conversation_messages(session_id="coordinator")
        store.register_activation(
            activation_id="replacement", job_id=job, role="implementer", task_ref=goal, tasking="Goal"
        )
        with db:
            assert store.q.carry_queued_conversation_messages(session_id="replacement") == 1
            assert not store.q.conversation_wake_pending(job_id=job).pending


@pytest.mark.parametrize(
    ("asker_class", "head_class", "inherits"),
    [
        ("legacy.uninstalled", "legacy.uninstalled", False),
        ("critic", "critic", False),
        ("supervisor", "implementer", False),
        ("implementer", "implementer", True),
    ],
)
def test_parked_asker_handoff_requires_eligible_sessions_in_the_same_lane(
    tmp_path: Path, asker_class: str, head_class: str, inherits: bool
) -> None:
    store = Store(tmp_path / "web.sqlite3")
    with closing(store.db) as db:
        add_job(store, "job-a", "Goal", "goal:o/r")
        with db:
            store.q.insert_conversation(
                id="chat", job_id="job-a", project="o/r", forge="example", mode="implementer", launch="{}"
            )
            for sid, cls, status in (("asker", asker_class, "hibernated"), ("head", head_class, "running")):
                # Include stored classes that current registration would not admit.
                store.q.register_session(
                    id=sid,
                    job_id="job-a",
                    session_class=cls,
                    daemon="Test",
                    tasking="Goal",
                    task_ref="goal:job-a",
                    status=status,
                )
            db.execute(
                "INSERT INTO consultation (id, job_id, session_id, title, question, state) "
                "VALUES ('question', 'job-a', 'asker', 'Title', 'Question?', 'awaiting_owner')"
            )
        question = store.consultation_by_id("question")
        assert store.owns_agent_question(question, "asker")  # Authorship is not a handoff.
        assert store.owns_agent_question(question, "head") is inherits
        if inherits:
            result = store.supersede_agent_question("question", 1, "Obsolete", source_session="head")
            assert result["question_state"] == "superseded"
        else:
            with pytest.raises(ValueError, match="does not belong"):
                store.supersede_agent_question("question", 1, "Obsolete", source_session="head")
            assert store.consultation_by_id("question")["state"] == "awaiting_owner"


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
    [row] = store.console_sessions_with_activity("job-a")
    assert row["ended_epoch"] - row["started_epoch"] == 90 * 60
    assert row["last_update_epoch"] > row["ended_epoch"]

    store.register_activation(**{**session, "activation_id": "already-archived"}, status="archived")
    instant = next(row for row in store.console_sessions_with_activity("job-a") if row["id"] == "already-archived")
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
