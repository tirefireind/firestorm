"""The installed admission policy preserves the previous release's capability and admission contracts."""

import sqlite3
from contextlib import closing
from dataclasses import replace
from pathlib import Path

import pytest
from job_fixtures import add_job

from firestorm.bundles.actions import prime_actions
from firestorm.plugins import agent
from firestorm.plugins.agent import admitted_session_classes, profile_for
from firestorm.runtime.runner_main import _parser
from firestorm.store import Store
from firestorm.watch import commands

CONVERSATION_CONTROL = {
    "send_storm_message",
    "steer_subgoals",
    "discard_plan_items",
    "create_storm",
    "start_conversation",
    "close_conversation",
    "retire_legacy_helper",
    "answer_consultation",
    "pause_storm",
    "resume_storm",
    "cancel_storm",
    "archive_storm",
    "steer_goal",
    "queue_plan_item",
}


@pytest.mark.parametrize(
    ("mode", "extra"),
    [
        (
            "implementer",
            CONVERSATION_CONTROL | {"create_branch", "open_pull", "register_pr", "edit_pull", "close_pull"},
        ),
        ("summit", CONVERSATION_CONTROL),
        ("investigate", set()),
        ("text-only", set()),
        ("unknown-historical-mode", set()),
    ],
)
def test_conversation_action_ceiling_preserves_the_legacy_allowlist(mode, extra):
    actions = set(prime_actions().manifest) | {"unknown-action"}
    allowed = {"set_title"} | extra
    assert {action for action in actions if commands.conversation_allows_action(mode, action)} == allowed
    assert {action for action in actions if commands.conversation_allows_action(mode, action, cross_job_control=True)} == (
        allowed | {"close_pull"}
    )
    # Finish is handled separately against the durable launch provenance, not
    # admitted by the ordinary command/dispatch allowlist.
    assert not commands.conversation_allows_action(mode, "finish")


# Previous-release contracts, deliberately independent of the installed profiles.
CONSOLE_CLASSES = ("critic", "mender", "supervisor", "implementer", "watchdog", "search")
ROOM_CLASSES = ("tank-reader", "tank-writer")
RUNNER_CLASSES = CONSOLE_CLASSES + ROOM_CLASSES
NOT_ADMITTED = (
    "orchestrator",
    "prime",
    "summit",
    "unknown",
    "coordinator",
    "reviewer",
    "worker",
    "researcher",
    "auditor",
    "operator",
)


# The old installed policy, independent of the preset mapping. Check exact
# sets (and tool order), not an allowlist of only the expected positive examples.
@pytest.mark.parametrize(
    ("role", "filesystem", "scope", "lifecycle", "elapsed", "tools", "grants"),
    [
        (
            "critic",
            "source_read_only",
            "job",
            "task",
            3600,
            "read bash grep find ls codemode firestorm_log firestorm_submit_review "
            "firestorm_directions checkpoint rewind ast_grep",
            "consult withdraw_consultation source_credentials actor_environment codemode "
            "ci_diagnostics directions wake notify review_result system_prompt",
        ),
        (
            "mender",
            "source_writable",
            "job",
            "task",
            None,
            "read bash edit write grep find ls codemode firestorm_log firestorm_submit_repair "
            "firestorm_directions checkpoint rewind ast_grep ast_edit lsp",
            "withdraw_consultation source_credentials actor_environment ledger codemode "
            "ci_diagnostics directions wake repair_result worker_checks explicit_skills "
            "readable_mounts checkout_credentials continue_session",
        ),
        (
            "supervisor",
            "host_read_only",
            "coordination",
            "conversation",
            None,
            "read grep find ls codemode firestorm_log firestorm_look firestorm_supervise "
            "firestorm_bundles firestorm_consult firestorm_directions checkpoint rewind",
            "consult withdraw_consultation source_credentials actor_environment ledger codemode "
            "ci_diagnostics directions wake notify supervise tune look bundles unsandboxed "
            "unsandboxed_shell text_only action_manifest consume_action_manifest system_prompt "
            "readable_mounts stable_head project_topics continue_session",
        ),
        (
            "implementer",
            "source_writable",
            "conversation",
            "conversation",
            None,
            "read bash edit write grep find ls codemode firestorm_log firestorm_look "
            "firestorm_supervise firestorm_bundles firestorm_consult firestorm_directions checkpoint "
            "rewind ast_grep ast_edit lsp",
            "consult withdraw_consultation source_credentials actor_environment ledger "
            "conversation_ledger codemode ci_diagnostics directions wake notify supervise look "
            "bundles unsandboxed action_manifest system_prompt readable_mounts checkout_credentials "
            "implementation_secrets continue_session",
        ),
        (
            "watchdog",
            "host_read_only",
            "job",
            "task",
            None,
            "read grep find ls firestorm_log firestorm_look firestorm_watchdog",
            "consult withdraw_consultation actor_environment watchdog_report look readable_mounts",
        ),
        (
            "search",
            "host_read_only",
            "local",
            "task",
            None,
            "read grep find ls",
            "consult withdraw_consultation",
        ),
        (
            "tank-reader",
            "room_read_only",
            "room",
            "task",
            None,
            "read grep find ls",
            "system_prompt",
        ),
        (
            "tank-writer",
            "room_writable",
            "room",
            "task",
            None,
            "read grep find ls edit write",
            "system_prompt",
        ),
    ],
)
def test_installed_presets_preserve_exact_capabilities(role, filesystem, scope, lifecycle, elapsed, tools, grants):
    profile = profile_for(role)
    assert profile.label == role
    assert (profile.filesystem, profile.scope, profile.lifecycle, profile.default_elapsed_seconds) == (
        filesystem,
        scope,
        lifecycle,
        elapsed,
    )
    assert profile.tools == tuple(tools.split())
    assert profile.grants == frozenset(grants.split())
    assert profile.default_linear_git == (role == "mender")


def test_installed_memberships_preserve_legacy_sets():
    assert admitted_session_classes("room") == ROOM_CLASSES
    assert admitted_session_classes("console") == CONSOLE_CLASSES
    assert admitted_session_classes("persona") == CONSOLE_CLASSES
    assert admitted_session_classes("owner_question") == CONSOLE_CLASSES
    assert admitted_session_classes("source") == ("critic", "mender", "supervisor", "implementer")
    for role in NOT_ADMITTED:
        with pytest.raises(ValueError, match="invalid activation role"):
            profile_for(role)


@pytest.mark.parametrize("read_only", [True, False])
def test_room_selection_requires_one_matching_installed_profile(monkeypatch, read_only):
    profile = profile_for("tank-reader" if read_only else "tank-writer")
    profiles = {
        "new-class": profile,
        "wrong-scope": replace(profile, scope="job"),
        "wrong-filesystem": replace(profile, filesystem="source_writable"),
        "runner-only": replace(profile, admission=frozenset({"runner"})),
        "not-a-runner": replace(profile, admission=frozenset({"room"})),
    }
    monkeypatch.setattr(agent, "PROFILES", profiles)
    assert agent.room_session_class(read_only=read_only) == "new-class"

    profiles["duplicate"] = profile
    with pytest.raises(ValueError, match="found 2"):
        agent.room_session_class(read_only=read_only)
    del profiles["new-class"]
    del profiles["duplicate"]
    with pytest.raises(ValueError, match="found 0"):
        agent.room_session_class(read_only=read_only)


def test_room_selection_rejects_non_boolean_access_mode():
    with pytest.raises(ValueError, match="must be a boolean"):
        agent.room_session_class(read_only=None)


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
