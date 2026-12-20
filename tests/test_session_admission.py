"""The installed admission policy preserves the previous release's two entry points."""

import sqlite3
from contextlib import closing
from pathlib import Path

import pytest
from job_fixtures import add_job

from firestorm.runtime.runner_main import _parser
from firestorm.store import Store

# Previous-release contracts, deliberately independent of the installed profiles.
CONSOLE_CLASSES = ("critic", "mender", "supervisor", "implementer", "watchdog", "search")
ROOM_CLASSES = ("tank-reader", "tank-writer")
RUNNER_CLASSES = CONSOLE_CLASSES + ROOM_CLASSES
NOT_ADMITTED = ("orchestrator", "prime", "summit", "unknown")


def test_runner_cli_preserves_choices_order_and_default() -> None:
    parser = _parser()
    argv = [
        "--activation-id",
        "session-a",
        "--cwd",
        "checkout",
        "--session-dir",
        "sessions",
        "--journal",
        "journal.jsonl",
        "--control-socket",
        "control.sock",
        "--events-socket",
        "events.sock",
        "--activation-token-file",
        "token",
    ]
    assert f"--role {{{','.join(RUNNER_CLASSES)}}}" in parser.format_help()
    assert parser.parse_args(argv).role == "mender"
    for role in RUNNER_CLASSES:
        assert parser.parse_args([*argv, "--role", role]).role == role
    for role in NOT_ADMITTED:
        with pytest.raises(SystemExit) as error:
            parser.parse_args([*argv, "--role", role])
        assert error.value.code == 2


def test_console_preserves_admission_and_rollback_wire_values(tmp_path: Path) -> None:
    path = tmp_path / "web.sqlite3"
    store = Store(path)
    with closing(store.db):
        add_job(store, "job-a", "Job A", "goal:o/r")
        # A row left by a previous release must still be registered under its exact ID and class.
        with store.db:
            store.db.execute(
                "INSERT INTO agent_session (id, job_id, persona, daemon, tasking, task_ref, control, status) "
                "VALUES ('session-supervisor', 'job-a', 'supervisor', 'Supervisor', 'Old task', 'task:1', '', 'running')"
            )
        for role in CONSOLE_CLASSES:
            store.register_activation(
                activation_id=f"session-{role}", job_id="job-a", role=role, task_ref="task:1", tasking="Resume"
            )
        for role in (*ROOM_CLASSES, *NOT_ADMITTED):
            with pytest.raises(ValueError, match="invalid session role or status"):
                store.register_activation(
                    activation_id=f"session-{role}", job_id="job-a", role=role, task_ref="task:1", tasking="Reject"
                )
        with pytest.raises(ValueError, match="activation ID belongs to a different session"):
            store.register_activation(
                activation_id="session-supervisor", job_id="job-a", role="search", task_ref="task:1", tasking="Reject"
            )

    # A rollback can read the candidate's rows directly with the old table and values, without migration.
    with closing(sqlite3.connect(path)) as previous:
        assert set(previous.execute("SELECT id, job_id, persona, daemon, task_ref, status FROM agent_session")) == {
            (f"session-{role}", "job-a", role, role.title(), "task:1", "running") for role in CONSOLE_CLASSES
        }
