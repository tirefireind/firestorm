"""The activation bridge, durable wake outbox, and console waits and notifications."""

from __future__ import annotations

import asyncio
import json
import sqlite3
from contextlib import closing
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest
from starlette.testclient import TestClient

from firestorm import app as console
from firestorm.plugins import agent
from firestorm.runtime import control_sandbox, runner_host, runner_main
from firestorm.runtime.activation import ActivationManager
from firestorm.runtime.journal import EventJournal
from firestorm.store import AGENT_WAKE_MESSAGE_PREFIX, Store
from firestorm.watch import commands
from firestorm.watch.supervise import Supervising

JOB = "conv-test"
ORIGIN = "activation-head"
NOW = datetime(2030, 1, 2, 12, tzinfo=UTC)
EMPTY = {"running_children": [], "pending_timers": [], "pending_consultations": [], "auto_wakes": []}


def open_conversation(store, job, *, mode="summit", started_by=None, parent_job_id=None, apex=False):
    title = f"Conversation {job}"
    options = commands._supervisor_options(
        job_id=job,
        title=title,
        goal="Do work",
        project={"name": "owner/repo", "forge": "https://forge.test"},
    )
    options["apex"] = apex
    store.register_conversation_config(
        job, title, mode, options=options, defaults={}, started_by=started_by, parent_job_id=parent_job_id,
    )


def register_head(store, activation, job=JOB):
    store.register_activation(
        activation_id=activation,
        job_id=job,
        role="supervisor",
        task_ref=f"goal:{job}",
        tasking="Head",
    )


@pytest.fixture
def rig(tmp_path, monkeypatch):
    path = tmp_path / "web.sqlite3"
    runner_root = tmp_path / "activations"
    monkeypatch.setenv("FIRESTORM_STATE", str(path))
    monkeypatch.setenv("FIRESTORM_RUNNER_ROOT", str(runner_root))
    monkeypatch.delenv("FIRESTORM_INSTANCE_ROOT", raising=False)
    monkeypatch.delenv("FIRESTORM_SCHEMA_MANAGED", raising=False)
    runtime = console.Runtime()
    monkeypatch.setattr(console, "runtime", runtime, raising=False)
    open_conversation(runtime.store, JOB)
    register_head(runtime.store, ORIGIN)
    token_path = runner_root / ORIGIN / "activation.token"
    token_path.parent.mkdir(parents=True)
    token_path.write_text("activation-secret")
    # Do not enter the ASGI lifespan: this fixture supplies its own runtime and clock.
    with (
        closing(runtime.store.db),
        closing(TestClient(console.app, headers={"Authorization": "Bearer activation-secret"})) as client,
    ):
        yield runtime, client, path


@pytest.mark.parametrize("tail", [b"", b'{"sequence":3,"payload":"' + b"x" * 10_000])
def test_caught_up_runner_replay_reads_only_the_journal_tail(rig, monkeypatch, tail):
    runtime, _, _ = rig
    path = runtime.runner_root / ORIGIN / "events.jsonl"
    journal = EventJournal(path, ORIGIN)
    for size in (200_000, 25):
        event = journal.append({"type": "journal_test", "payload": "a" * size})
        runtime.store.append_runner_event(ORIGIN, event)
    with path.open("ab") as stream:
        stream.write(tail)

    orig_open = Path.open
    read_sizes = []

    class TailReader:
        def __enter__(self):
            return self

        def __exit__(self, *_):
            self.stream.close()

        def __iter__(self):
            pytest.fail("caught-up journal was scanned from the beginning")

        def seek(self, offset):
            assert offset > 0
            return self.stream.seek(offset)

        def read(self, count):
            read_sizes.append(count)
            return self.stream.read(count)

    def open_tail(candidate, *args, **kwargs):
        stream = orig_open(candidate, *args, **kwargs)
        if candidate != path:
            return stream
        reader = TailReader()
        reader.stream = stream
        return reader

    monkeypatch.setattr(Path, "open", open_tail)
    runtime._replay_runner_journal(ORIGIN)
    stat = path.stat()
    assert 0 < sum(read_sizes) < 20_000
    assert runtime.journal_stamps[ORIGIN] == (2, stat.st_size, stat.st_mtime_ns)
    read_sizes.clear()
    runtime._replay_runner_journal(ORIGIN)
    assert not read_sizes


def test_runner_replay_drains_only_complete_records(rig):
    runtime, _, _ = rig
    path = runtime.runner_root / ORIGIN / "events.jsonl"
    journal = EventJournal(path, ORIGIN)
    runtime._replay_runner_journal(ORIGIN)
    assert runtime.journal_stamps[ORIGIN][0:2] == (0, 0)

    first = journal.append({"type": "journal_test"})
    runtime.store.append_runner_event(ORIGIN, first)
    # The last complete record itself spans several tail blocks.
    journal.append({"type": "journal_test", "payload": "a" * 20_000})
    with path.open("ab") as stream:
        stream.write(json.dumps({"sequence": 3, "activation_id": ORIGIN, "type": "journal_test"}).encode())
    runtime._replay_runner_journal(ORIGIN)
    assert runtime.store.console_session(ORIGIN)["runner_cursor"] == 2
    assert runtime.journal_stamps[ORIGIN][0] == 2

    # A valid JSON value isn't committed by the journal until its terminating newline arrives.
    with path.open("ab") as stream:
        stream.write(b"\n")
    runtime._replay_runner_journal(ORIGIN)
    assert runtime.store.console_session(ORIGIN)["runner_cursor"] == 3


@pytest.fixture
def resident_mender(rig):
    runtime, _, _ = rig
    activation = "resident-mender"
    runtime.store.register_activation(
        activation_id=activation, job_id=JOB, role="mender", task_ref="repair:1", tasking="Repair PR"
    )
    token_path = runtime.runner_root / activation / "activation.token"
    token_path.parent.mkdir()
    token_path.write_text("activation-secret")
    return activation


def signal(client, operation, request_id, **params):
    return client.post(
        f"/api/agent/signals/{operation}",
        json={
            "activation_id": ORIGIN,
            "idempotency_key": request_id,
            **params,
        },
    )


def test_withdraw_own_question_cancels_a_queued_reply_without_sending(rig):
    runtime, client, _ = rig
    store = runtime.store
    question = client.post(
        "/api/agent/consult",
        json={
            "activation_id": ORIGIN,
            "idempotency_key": "ask-before-withdraw",
            "title": "Validation scope",
            "question": "Is the second validation still needed?",
            "decision_needed": "Choose a scope.",
            "understanding": "The first validation passed.",
            "unresolved_reason": "The second might be redundant.",
            "options": [
                {"id": "both", "label": "Validate both", "consequence": "Check both patches.", "recommended": True},
                {"id": "one", "label": "Validate one", "consequence": "Leave the second unchecked."},
            ],
        },
    )
    assert question.status_code == 200, question.text
    cid = question.json()["consultation_id"]
    store.answer_consultation_durable(
        job_id=JOB, consultation_id=cid, expected_revision=1, key="pending-answer", message="Tell me more."
    )
    params = {"consultation_id": cid, "expected_revision": 1, "reason": "Both validations passed independently."}
    # Even another live session in the same job cannot withdraw this session's question.
    register_head(store, "other")
    other = runtime.runner_root / "other" / "activation.token"
    other.parent.mkdir()
    other.write_text("activation-secret")
    response = client.post(
        "/api/agent/signals/withdraw-consultation",
        json={"activation_id": "other", "idempotency_key": "bad-withdraw", **params},
    )
    assert response.status_code == 400
    assert store.q.reply(idempotency_key="pending-answer").status == "queued"
    for _ in range(2):
        withdrawn = signal(client, "withdraw-consultation", "withdraw", **params)
        assert withdrawn.json() == {"ok": True, "question_state": "superseded"}
    assert store.q.reply(idempotency_key="pending-answer").status == "cancelled"
    assert not store.awaiting_owner_input_for_session(ORIGIN)
    assert not store.q.conversation_has_pending_consultation(job_id=JOB, include_discussing=True)
    assert not store.q.conversation_has_pending_reply(job_id=JOB)
    assert not store.conversation_wake_pending(JOB)
    assert store.job(JOB)["state"] == "running"


def test_schedule_replace_and_cancel_through_activation_bridge(rig):
    runtime, client, _ = rig
    store = runtime.store

    def schedule(request_id, seconds, reason, clamped):
        before = datetime.now(UTC)
        response = signal(client, "wake-in", request_id, seconds=seconds, key="check-pr", reason=reason)
        after = datetime.now(UTC)
        assert response.status_code == 200, response.text
        result = response.json()
        offset = timedelta(seconds=clamped)
        assert before + offset <= datetime.fromisoformat(result["wake_at"]) <= after + offset
        return result

    first = schedule("first", 0, "Original follow-up", 10)
    later = schedule("replacement", 100_000, "Check PR #1113", 86400)
    assert later["wake_id"] != first["wake_id"]
    assert store.q.agent_wake(id=first["wake_id"]).state == "cancelled"
    assert signal(client, "wake-in", "first", seconds=0, key="check-pr", reason="Original follow-up").json() == first
    assert signal(client, "cancel-wake", "stale-cancel", key=first["wake_id"]).json()["cancelled"] is False
    assert client.get(f"/api/conversations/{JOB}/wakes").json()["pending_timers"] == [
        {
            "id": later["wake_id"],
            "key": "check-pr",
            "wake_at": later["wake_at"],
            "reason": "Check PR #1113",
        }
    ]
    cancelled = signal(client, "cancel-wake", "cancel", key="check-pr").json()
    assert cancelled["cancelled"] is True
    renewed = signal(client, "wake-in", "renewed", seconds=15, key="check-pr", reason="Try again").json()
    assert signal(client, "cancel-wake", "cancel", key="check-pr").json() == cancelled
    assert store.q.agent_wake(id=renewed["wake_id"]).state == "pending"
    assert signal(client, "cancel-wake", "cancel-renewed", key="check-pr").json()["cancelled"] is True
    anonymous = signal(client, "wake-in", "anonymous", seconds=15, reason="Another follow-up").json()
    assert anonymous["key"] == anonymous["wake_id"]
    assert signal(client, "cancel-wake", "by-id", key=anonymous["wake_id"]).json()["cancelled"] is True
    assert not store.pending_session_messages(ORIGIN)
    assert client.get(f"/api/conversations/{JOB}/wakes").json() == EMPTY
    assert signal(client, "wake-in", "bad-delay", seconds=True, reason="Invalid").status_code == 400


@pytest.mark.parametrize(
    ("path", "payload"),
    [
        (
            "/api/agent/consult",
            {
                "title": "Repair scope",
                "question": "Which change should I validate?",
                "decision_needed": "Choose a scope.",
                "options": [
                    {"id": "both", "label": "Validate both", "consequence": "Check both patches.", "recommended": True},
                    {"id": "one", "label": "Validate one", "consequence": "Leave the second unchecked."},
                ],
            },
        ),
        ("/api/agent/signals/notify", {"title": "Repair update", "body": "The patch is ready."}),
    ],
)
def test_resident_mender_cannot_contact_director_through_bridge(rig, resident_mender, path, payload):
    runtime, client, _ = rig
    response = client.post(
        path, json={"activation_id": resident_mender, "idempotency_key": "resident-request", **payload}
    )
    assert response.status_code == 409, response.text
    assert response.json()["error"] == "activation is not a live permitted agent session"
    assert not runtime.store.consultation_for_session(resident_mender)
    assert not runtime.store.needs_attention()


def test_resident_mender_can_schedule_and_cancel_wake_through_bridge(rig, resident_mender):
    runtime, client, _ = rig
    wake = signal(client, "wake-in", "mender-wake", activation_id=resident_mender, seconds=10, reason="Check PR")
    assert wake.status_code == 200, wake.text
    wake_id = wake.json()["wake_id"]
    assert runtime.store.q.agent_wake(id=wake_id).state == "pending"
    cancel = signal(client, "cancel-wake", "mender-cancel", activation_id=resident_mender, key=wake_id)
    assert cancel.status_code == 200, cancel.text
    assert cancel.json()["cancelled"] is True
    assert runtime.store.q.agent_wake(id=wake_id).state == "cancelled"


@pytest.mark.parametrize("status", ["running", "queued", "unknown", "hibernating", "archived"])
def test_head_command_admission_matches_the_previous_class_and_status_gate(rig, monkeypatch, status):
    runtime, client, _ = rig
    store = runtime.store
    session = store.console_session(ORIGIN)
    # Inject canonical records so the check also covers classes registration would refuse.
    classes = agent.PROFILES.keys() | {"orchestrator", "worker", "unknown-class"}
    for session_class in sorted(classes):
        row = {**session, "session_class": session_class, "status": status}
        monkeypatch.setattr(store, "console_session", lambda session_id, row=row: row if session_id == ORIGIN else None)
        admitted = session_class in {"supervisor", "implementer"} and status == "running"
        command_id = f"{session_class}:{status}"
        payload = {"title": "A new title"}
        response = client.post(
            "/api/agent/supervise",
            json={
                "activation_id": ORIGIN,
                "idempotency_key": command_id,
                "action": "set_title",
                **payload,
            },
        )
        assert response.status_code == (200 if admitted else 409), (session_class, status, response.text)
        kwargs = {"dispatch_path": None, "activation_id": ORIGIN, "action": "set_title", "payload": payload}
        if admitted:
            assert response.json() == {"ok": True, "command_id": command_id, "duplicate": False}
            assert commands.submit(store, command_id=command_id, **kwargs)["duplicate"] is True
            assert store.wq.job_command(id=command_id).activation_id == ORIGIN
        else:
            assert response.json()["error"] == "activation is not a live permitted agent session"
            with pytest.raises(ValueError, match="activation is not live"):
                commands.submit(store, command_id=command_id, **kwargs)
            assert store.wq.job_command(id=command_id) is None


def test_head_command_rechecks_the_grant_after_bridge_journal_replay(rig, monkeypatch):
    runtime, client, _ = rig
    profile = agent.PROFILES["supervisor"]

    def revoke_grant(activation_id):
        assert activation_id == ORIGIN
        monkeypatch.setattr(
            agent,
            "PROFILES",
            {
                **agent.PROFILES,
                "supervisor": replace(profile, grants=profile.grants - {"supervise"}),
            },
        )

    monkeypatch.setattr(runtime, "_replay_runner_journal", revoke_grant)
    data = {"activation_id": ORIGIN, "idempotency_key": "rename", "action": "set_title", "title": "New title"}
    wrong_token = client.post("/api/agent/supervise", json=data, headers={"Authorization": "Bearer wrong"})
    assert wrong_token.status_code == 401 and agent.PROFILES["supervisor"].allows("supervise")
    response = client.post("/api/agent/supervise", json=data)
    assert (
        response.status_code == 409
        and response.json()["error"] == "supervisor or interactive chat activation is not live"
    )
    assert runtime.store.wq.job_command(id="rename") is None


CONSULT_REQUEST = {
    "title": "Scope",
    "question": "Which checks should we run?",
    "decision_needed": "Choose a scope.",
    "options": [
        {"id": "all", "label": "Run all", "consequence": "Run the complete suite.", "recommended": True},
        {"id": "one", "label": "Run one", "consequence": "Run the targeted check."},
    ],
}


@pytest.mark.parametrize(
    ("path", "grant", "payload"),
    [
        ("signals/wake-in", "wake", {"seconds": 10, "reason": "Check status"}),
        ("signals/cancel-wake", "wake", {"key": "status"}),
        ("signals/notify", "notify", {"title": "Status", "body": "Checks passed."}),
        ("consult", "consult", CONSULT_REQUEST),
        ("signals/withdraw-consultation", "withdraw_consultation", {"reason": "Obsolete"}),
        ("watchdog", "watchdog_report", {"action": "report_finding", "severity": "info", "summary": "All clear"}),
    ],
)
def test_authenticated_bridge_honors_revoked_grants(rig, monkeypatch, path, grant, payload):
    runtime, client, _ = rig
    activation = ORIGIN
    if grant == "watchdog_report":
        activation = "audit-session"
        runtime.store.register_activation(
            activation_id=activation, job_id=JOB, role="watchdog", task_ref="audit:1", tasking="Audit"
        )
        token = runtime.runner_root / activation / "activation.token"
        token.parent.mkdir()
        token.write_text("activation-secret")
    if grant == "withdraw_consultation":
        ask = client.post(
            "/api/agent/consult", json={"activation_id": activation, "idempotency_key": "ask", **CONSULT_REQUEST}
        )
        assert ask.status_code == 200, ask.text
        question = ask.json()
        payload = payload | {"consultation_id": question["consultation_id"], "expected_revision": question["revision"]}
    data = {"activation_id": activation, "idempotency_key": "before-revocation", **payload}
    url = f"/api/agent/{path}"
    allowed = client.post(url, json=data)
    assert allowed.status_code == 200, allowed.text

    # Change only the installed host policy, keeping the registered session and its token.
    session_class = runtime.store.console_session(activation)["session_class"]
    profile = agent.PROFILES[session_class]
    monkeypatch.setattr(
        agent, "PROFILES", {**agent.PROFILES, session_class: replace(profile, grants=profile.grants - {grant})}
    )
    denied = client.post(url, json=data | {"idempotency_key": "after-revocation"})
    assert denied.status_code == 409, denied.text
    assert denied.json()["error"] == "activation is not a live permitted agent session"


def test_display_label_cannot_confer_tools_sandbox_or_bridge_grants(rig, tmp_path, monkeypatch):
    runtime, client, _ = rig
    # Install the reviewer under its scheduler class, but with a writable worker's display label.
    profiles = {**agent.PROFILES, "critic": replace(agent.PROFILES["critic"], label=agent.PROFILES["mender"].label)}
    monkeypatch.setattr(agent, "PROFILES", profiles)

    # Capture the runner command without starting tmux. Relative paths keep the socket names short.
    monkeypatch.chdir(tmp_path)
    manager = ActivationManager(instance_root=Path("."), runner_command=["runner"])
    launched = {}
    monkeypatch.setattr(manager.tmux, "launch", lambda **kwargs: launched.update(kwargs))
    activation = manager.launch(
        activation_id="review", role="critic", cwd=tmp_path, bazel_cache_dir=tmp_path / "cache"
    )
    args = runner_main._parser().parse_args(launched["command"][1:])
    tools = set(args.pi_arg[args.pi_arg.index("--tools") + 1].split(","))
    assert "firestorm_submit_review" in tools
    assert not tools & {"edit", "write", "ast_edit", "firestorm_submit_repair"}

    # Run the production sandbox selection, stopping before bwrap or Pi starts.
    class ReadOnlySandboxSelected(Exception):
        pass

    def read_only_checkout(*_args, **kwargs):
        assert kwargs["writable_worktree"] == tmp_path
        assert kwargs["git_store_readonly"] is True
        raise ReadOnlySandboxSelected

    monkeypatch.setattr(control_sandbox, "prepare_control_sandbox", read_only_checkout)
    monkeypatch.setattr(runner_main, "run_host", runner_host.RunnerHost.start)
    with pytest.raises(ReadOnlySandboxSelected):
        asyncio.run(runner_main._run(args))

    runtime.store.register_activation(
        activation_id=activation.activation_id, job_id=JOB, role="critic", task_ref="pr:1@" + "a" * 40, tasking="Review"
    )
    response = client.post(
        "/api/agent/repair",
        headers={"Authorization": "Bearer " + activation.token_file.read_text().strip()},
        json={
            "activation_id": activation.activation_id,
            "idempotency_key": "repair-with-review-token",
            "span": 1,
            "outcome": "no_fix",
            "summary": "No change.",
            "root_cause": "No repair needed.",
        },
    )
    assert response.status_code == 409, response.text
    assert response.json() == {"error": "activation is not a live permitted agent session"}


def test_credential_and_job_ownership_are_enforced(rig):
    runtime, client, _ = rig
    result = client.post(
        "/api/agent/signals/notify",
        headers={"Authorization": "Bearer wrong"},
        json={
            "activation_id": ORIGIN,
            "idempotency_key": "bad-token",
            "title": "No",
            "body": "No",
        },
    )
    assert result.status_code == 401
    assert not runtime.store.needs_attention()
    open_conversation(runtime.store, "other")
    register_head(runtime.store, "other-head", "other")
    other = runtime.store.schedule_agent_wake("other-head", "req", 10, "Different job", now=NOW)
    assert signal(client, "cancel-wake", "cross-job", key=other["wake_id"]).json()["cancelled"] is False
    assert runtime.store.q.agent_wake(id=other["wake_id"]).state == "pending"


def test_due_wake_publication_and_delivery_survive_restarts(rig):
    runtime, client, path = rig
    wake = runtime.store.schedule_agent_wake(ORIGIN, "w", 10, "Check PR #1113", "pr", now=NOW)
    due = NOW + timedelta(seconds=10)
    assert runtime.store.fire_due_agent_wakes(JOB, due - timedelta(microseconds=1)) == (0, False)

    dispatch = Store(path)
    assert dispatch.fire_due_agent_wakes(JOB, due) == (1, False)
    dispatch.db.close()
    dispatch = Store(path, migrate=False)
    try:
        assert dispatch.fire_due_agent_wakes(JOB, due + timedelta(hours=1)) == (0, False)
        assert dispatch.q.agent_wake(id=wake["wake_id"]).state == "fired"
        assert dispatch.q.agent_wake(id=wake["wake_id"]).fired_at == due.isoformat()
        [message] = dispatch.pending_session_messages(ORIGIN)
        assert message.idempotency_key == AGENT_WAKE_MESSAGE_PREFIX + wake["wake_id"]
        assert message.message == "[Scheduled wake] Check PR #1113"
    finally:
        dispatch.db.close()

    # A lost bridge response retries the same runner command, not a second wake.
    send = AsyncMock(side_effect=[ConnectionError("web connection lost"), {"status": "accepted"}])
    runner = type("Runner", (), {"send_notice": send, "initial_status": AsyncMock(return_value={"status": "accepted"})})()
    for _ in range(3):
        asyncio.run(runtime._deliver_pending_session_messages(ORIGIN, runner))
    assert [args.args for args in send.await_args_list] == [(message.idempotency_key, message.message)] * 2
    assert not runtime.store.pending_session_messages(ORIGIN)
    events = client.get("/api/events", params={"job_id": JOB, "kind": "trigger"}).json()["events"]
    [event] = [item for item in events if item["source"] == "agent_wake_fired"]
    assert event["detail"]["wake_id"] == wake["wake_id"]


def test_fired_wake_does_not_enter_or_displace_director_context(rig):
    runtime, _, _ = rig
    store = runtime.store
    with store.db:
        store.q.insert_session_message(
            idempotency_key="owner-1",
            session_id=ORIGIN,
            message="Keep changes small",
            status="accepted",
            attachments="[]",
        )
    before = store.director_directives(JOB, limit=1)
    assert [row["text"] for row in before] == ["Keep changes small"]
    wake = store.schedule_agent_wake(ORIGIN, "timer", 10, "Check on review", now=NOW)
    assert store.fire_due_agent_wakes(JOB, NOW + timedelta(seconds=10)) == (1, False)
    [message] = store.pending_session_messages(ORIGIN)
    assert message.idempotency_key == AGENT_WAKE_MESSAGE_PREFIX + wake["wake_id"]
    assert store.director_directives(JOB, limit=1) == before
    assert store.claim_agent_wake_message(message.idempotency_key, ORIGIN)
    assert store.finish_session_message_delivery(message.idempotency_key, "accepted", session_id=ORIGIN)
    assert store.director_directives(JOB) == before


@pytest.mark.parametrize("evidence", ["intent", "missing", "incomplete", "accepted", "rejected"])
def test_retired_claim_respects_journal_evidence_and_surfaces_failures(rig, tmp_path, evidence):
    runtime, client, path = rig
    store = runtime.store
    wake = store.schedule_agent_wake(ORIGIN, "timer", 10, "Check deployment", now=NOW)
    due = NOW + timedelta(seconds=10)
    assert store.fire_due_agent_wakes(JOB, due) == (1, False)
    key = AGENT_WAKE_MESSAGE_PREFIX + wake["wake_id"]
    assert store.claim_agent_wake_message(key, ORIGIN)
    assert store.finish_session_message_delivery(key, "uncertain", session_id=ORIGIN)
    journal_path = tmp_path / "events.jsonl"
    if evidence != "missing":
        journal = EventJournal(journal_path, ORIGIN)
        journal.append({"type": "runner_started"}, durable=True)
        if evidence == "incomplete":
            with journal_path.open("ab") as stream:
                stream.write(b'{"type": "command_intent"')
        else:
            journal.append({"type": "command_intent", "command_id": key}, durable=True)
            if evidence in ("accepted", "rejected"):
                journal.append({"type": "command_result", "command_id": key, "status": evidence}, durable=True)
    store.set_session_status(ORIGIN, "archived")
    dispatch = Store(path, migrate=False)
    with closing(dispatch.db):
        for _ in range(2):
            dispatch.recover_retired_agent_wakes(ORIGIN, journal_path)
            assert dispatch.fire_due_agent_wakes(JOB, due) == (0, False)
    status = evidence if evidence in ("accepted", "rejected") else "unconfirmed"
    assert store.q.session_message(idempotency_key=key).status == status
    events = client.get("/api/events", params={"job_id": JOB, "kind": "notification"}).json()["events"]
    if status == "accepted":
        assert not store.needs_attention() and not events
    else:
        [notification] = store.needs_attention()
        assert notification["severity"] == "warning" and "Check deployment" in notification["question"]
        [event] = events
        assert event["detail"]["wake_id"] == wake["wake_id"]
        assert event["detail"]["delivery_status"] == status


def test_missing_head_is_readmitted_and_queued_wake_follows_on_retirement(rig):
    runtime, _, _ = rig
    store = runtime.store
    wake = store.schedule_agent_wake(ORIGIN, "one", 10, "Resume follow-up", now=NOW)
    store.set_session_status(ORIGIN, "archived")
    store.set_job_state(JOB, "done")
    due = NOW + timedelta(seconds=10)
    assert store.fire_due_agent_wakes(JOB, due) == (0, True)
    assert store.job(JOB)["state"] == "running"
    assert store.q.agent_wake(id=wake["wake_id"]).state == "pending"
    register_head(store, "next-head")
    assert store.fire_due_agent_wakes(JOB, due) == (1, False)
    store.set_session_status("next-head", "archived")
    assert store.fire_due_agent_wakes(JOB, due) == (0, True)
    register_head(store, "final-head")
    store.resume_conversation_delivery(JOB, "final-head")
    assert not store.pending_session_messages("final-head")  # Only the wake path may retarget it.
    assert store.fire_due_agent_wakes(JOB, due) == (0, False)
    assert not store.pending_session_messages("next-head")
    [message] = store.pending_session_messages("final-head")
    assert message.idempotency_key == AGENT_WAKE_MESSAGE_PREFIX + wake["wake_id"]
    assert not store.claim_agent_wake_message(message.idempotency_key, "next-head")


def test_retired_worker_does_not_leave_a_wake_or_route_it_to_the_head(rig):
    runtime, _, _ = rig
    store = runtime.store
    store.register_activation(
        activation_id="worker",
        job_id=JOB,
        role="mender",
        task_ref="span:2",
        tasking="Repair tests",
    )
    fired = store.schedule_agent_wake("worker", "one", 10, "Wake before worker stops", now=NOW)
    pending = store.schedule_agent_wake("worker", "two", 30, "Wake after worker stops", now=NOW)
    assert store.fire_due_agent_wakes(JOB, NOW + timedelta(seconds=10)) == (1, False)
    store.set_session_status("worker", "archived")
    assert store.fire_due_agent_wakes(JOB, NOW + timedelta(seconds=30)) == (0, False)
    assert store.q.session_message(idempotency_key=AGENT_WAKE_MESSAGE_PREFIX + fired["wake_id"]).status == "rejected"
    assert store.q.agent_wake(id=pending["wake_id"]).state == "cancelled"
    assert not store.pending_session_messages(ORIGIN)


def test_pause_preserves_wake_but_end_chat_cancels_it(rig):
    runtime, _, _ = rig
    store = runtime.store
    timer = store.schedule_agent_wake(ORIGIN, "pause", 10, "Wait until resumed", now=NOW)
    store.set_job_state(JOB, "paused")
    due = NOW + timedelta(seconds=10)
    assert store.fire_due_agent_wakes(JOB, due) == (0, False)
    assert store.q.agent_wake(id=timer["wake_id"]).state == "pending"
    store.close_conversation(JOB)
    assert store.fire_due_agent_wakes(JOB, due) == (0, False)
    assert store.q.agent_wake(id=timer["wake_id"]).state == "cancelled"
    assert store.job(JOB)["state"] == "done"


def test_end_chat_prevents_replaying_a_retired_claim(rig, tmp_path):
    runtime, _, _ = rig
    store = runtime.store
    wake = store.schedule_agent_wake(ORIGIN, "timer", 10, "Do not reopen", now=NOW)
    due = NOW + timedelta(seconds=10)
    assert store.fire_due_agent_wakes(JOB, due) == (1, False)
    key = AGENT_WAKE_MESSAGE_PREFIX + wake["wake_id"]
    assert store.claim_agent_wake_message(key, ORIGIN)
    store.close_conversation(JOB)
    journal = EventJournal(tmp_path / "events.jsonl", ORIGIN)
    journal.append({"type": "runner_started"}, durable=True)
    store.set_session_status(ORIGIN, "archived")
    store.recover_retired_agent_wakes(ORIGIN, journal.path)
    assert store.q.session_message(idempotency_key=key).status == "rejected"
    assert store.fire_due_agent_wakes(JOB, due) == (0, False)
    assert store.job(JOB)["state"] == "done"
    assert not store.needs_attention()


def test_notify_posts_once_to_the_bell_and_events_without_an_owner_wait(rig):
    runtime, client, _ = rig
    params = {"title": "Build ready", "body": "Review is optional.", "severity": "warning"}
    first = signal(client, "notify", "notification", **params)
    assert first.status_code == 200, first.text
    assert signal(client, "notify", "notification", **params).json() == first.json()
    nid = first.json()["notification_id"]
    assert runtime.store.job(JOB)["state"] == "running"
    assert runtime.store.console_session(ORIGIN)["status"] == "running"
    assert client.get(f"/api/conversations/{JOB}/wakes").json() == EMPTY
    [item] = runtime.store.needs_attention()
    assert (item["id"], item["title"], item["question"], item["severity"], item["state"]) == (
        nid,
        "Build ready",
        "Review is optional.",
        "warning",
        "notification",
    )
    [event] = client.get("/api/events", params={"job_id": JOB, "kind": "notification"}).json()["events"]
    assert event["source"] == "agent_notification"
    assert event["detail"]["notification_id"] == nid and event["detail"]["body"] == params["body"]
    assert "Build ready" in client.get("/events", params={"kind": "notification"}).text
    assert client.post(f"/api/notifications/{nid}/read").status_code == 200
    assert runtime.store.needs_attention() == []


def test_notify_records_action_needed_and_coalesces_unread_dedupe_keys_across_jobs(rig):
    runtime, client, _ = rig
    store = runtime.store
    first = signal(
        client,
        "notify",
        "alert-1",
        title="bazel-warm queue stalled",
        body="No CI runner picked up PR #1284 for 20 minutes.",
        action_needed="Check bazel-warm service status on bignode.",
        dedupe_key="infra:bazel-warm-queue",
        severity="warning",
    )
    assert first.status_code == 200, first.text
    first_nid = first.json()["notification_id"]
    assert "deduped" not in first.json()

    open_conversation(store, "conv-other")
    register_head(store, "other-head", job="conv-other")
    other_token = runtime.runner_root / "other-head" / "activation.token"
    other_token.parent.mkdir(parents=True)
    other_token.write_text("other-secret")
    dup = client.post(
        "/api/agent/signals/notify",
        headers={"Authorization": "Bearer other-secret"},
        json={
            "activation_id": "other-head",
            "idempotency_key": "alert-2",
            "title": "bazel-warm queue stalled",
            "body": "PR #1285 also queued for 20 minutes.",
            "action_needed": "Check bazel-warm service status on bignode.",
            "dedupe_key": "infra:bazel-warm-queue",
            "severity": "warning",
        },
    )
    assert dup.status_code == 200, dup.text
    assert dup.json() == {"notification_id": first_nid, "deduped": True}

    [item] = store.needs_attention()
    assert item["id"] == first_nid
    assert item["action_needed"] == "Check bazel-warm service status on bignode."
    assert item["dedupe_key"] == "infra:bazel-warm-queue"
    events = client.get("/api/events", params={"kind": "notification"}).json()["events"]
    assert len(events) == 1
    assert events[0]["detail"]["action_needed"] == "Check bazel-warm service status on bignode."
    assert events[0]["detail"]["dedupe_key"] == "infra:bazel-warm-queue"

    assert client.post(f"/api/notifications/{first_nid}/read").status_code == 200
    reopened = signal(
        client,
        "notify",
        "alert-3",
        title="bazel-warm queue stalled again",
        body="Queue stalled after restart.",
        action_needed="Inspect runner journal.",
        dedupe_key="infra:bazel-warm-queue",
        severity="error",
    )
    assert reopened.status_code == 200, reopened.text
    assert reopened.json()["notification_id"] != first_nid
    assert "deduped" not in reopened.json()

    bad = signal(
        client,
        "notify",
        "alert-bad",
        title="Bad key",
        body="Bad key test.",
        dedupe_key="Not Valid Key!",
    )
    assert bad.status_code == 400


def test_waits_api_and_conversation_page_show_only_current_waits(rig):
    runtime, client, _ = rig
    store = runtime.store
    url = f"/api/conversations/{JOB}/wakes"
    page = f"/conversations/{JOB}"
    assert client.get("/api/conversations/no-such-id/wakes").status_code == 404
    assert client.get(url).json() == EMPTY
    assert 'id="conversation-waits" hidden' in client.get(page).text
    open_conversation(store, "child", parent_job_id=JOB)
    register_head(store, "child-head", "child")
    open_conversation(store, "legacy-child", started_by=JOB)
    open_conversation(store, "unrelated")
    open_conversation(store, "other-child", parent_job_id="unrelated", started_by=JOB)
    register_head(store, "unrelated-head", "unrelated")
    storm = commands.create_supervisor(
        store,
        name="inherited",
        title="Inherited child",
        goal="Work on a slice",
        parent=JOB,
        project={"name": "owner/repo", "forge": "https://forge.test"},
    )["job_id"]
    store.register_activation(
        activation_id="worker",
        job_id=JOB,
        role="mender",
        task_ref="span:2",
        tasking="Repair tests",
    )
    question = client.post(
        "/api/agent/consult",
        json={
            "activation_id": ORIGIN,
            "idempotency_key": "question",
            "title": "Pick a strategy",
            "question": "Which policy should we use?",
            "decision_needed": "Pick a strategy.",
            "understanding": "Both could work.",
            "unresolved_reason": "Needs the owner.",
            "options": [
                {"id": "a", "label": "A", "consequence": "Do A", "recommended": True},
                {"id": "b", "label": "B", "consequence": "Do B"},
            ],
        },
    )
    assert question.status_code == 200, question.text
    cid = question.json()["consultation_id"]
    timer = store.schedule_agent_wake(ORIGIN, "timer", 60, "Recheck deployment", now=NOW)
    waits = client.get(url).json()
    assert {row["id"] for row in waits["running_children"]} == {"child", "legacy-child", "worker", storm}
    assert waits["running_children"][0] == {
        "id": "child",
        "title": "Conversation child",
        "url": "/conversations/child",
        "phase": "starting",
    }
    assert [row["id"] for row in waits["pending_timers"]] == [timer["wake_id"]]
    assert [row["id"] for row in waits["pending_consultations"]] == [cid]
    rendered = client.get(page).text
    log, _ = rendered.split('<button id="jump-bottom"', 1)
    log = log.split('<div id="events" class="chat-log"', 1)[1]
    tools, panel = log.split('id="conversation-waits">', 1)
    assert 'id="tool-count"' in tools
    assert panel.rsplit("</details>", 1)[1].strip() == "</div>"
    assert "Waiting on…" in panel
    assert 'href="/conversations/child"' in panel and "Recheck deployment" in panel
    store.close_conversation("child")
    store.close_conversation("legacy-child")
    store.set_job_state(storm, "done")
    store.set_session_status("worker", "archived")
    store.cancel_agent_wake(ORIGIN, "cancel", timer["wake_id"])
    store.q.move_consultation(id=cid, state="ignored")
    store.db.commit()
    assert client.get(url).json() == EMPTY
    assert 'id="conversation-waits" hidden' in client.get(page).text


def _job_session_frames(query, *updates):
    """Poll the routed feed on explicit ASGI messages rather than on its timer."""
    path = f"/ws/jobs/{JOB}/sessions"
    scope = {"type": "websocket", "path": path, "query_string": query, "headers": []}
    messages = []
    steps = iter(updates)
    connected = False

    async def receive():
        nonlocal connected
        if not connected:
            connected = True
            return {"type": "websocket.connect"}
        update = next(steps, None)
        if update is None:
            return {"type": "websocket.disconnect", "code": 1000}
        update()
        # A received text frame releases the feed's wait and triggers its next poll.
        return {"type": "websocket.receive", "text": ""}

    async def send(message):
        messages.append(message)

    async def run():
        await asyncio.wait_for(console.app(scope, receive, send), timeout=5)

    asyncio.run(run())
    accepted, *frames = messages
    assert accepted["type"] == "websocket.accept"
    assert all(frame["type"] == "websocket.send" for frame in frames)
    return [json.loads(frame["text"]) for frame in frames]


def test_running_conversation_receives_live_wake_updates(rig):
    _, _, path = rig
    writer = Store(path, migrate=False)
    timer_id = None

    def schedule():
        nonlocal timer_id
        timer_id = writer.schedule_agent_wake(ORIGIN, "live", 30, "Live update", now=NOW)["wake_id"]

    with closing(writer.db):
        initial, scheduled, cancelled = _job_session_frames(
            b"wakes=1", schedule, lambda: writer.cancel_agent_wake(ORIGIN, "cancel", timer_id)
        )
    assert initial["wakes"] == EMPTY
    [row] = scheduled["wakes"]["pending_timers"]
    assert row["id"] == timer_id
    assert cancelled["wakes"] == EMPTY


def test_job_feed_preserves_idle_for_watchers_when_hibernation_is_blocked(rig):
    _, _, path = rig
    writer = Store(path, migrate=False)
    reason = "HEAD is detached"

    def settle():
        writer.record_hibernation(ORIGIN, reason=reason)
        writer.append_runner_event(ORIGIN, {"activation_id": ORIGIN, "sequence": 1, "type": "agent_settled"})

    with closing(writer.db):
        starting, settled = _job_session_frames(b"", settle)
    [session] = starting["sessions"]
    assert session["status"] == "running" and session["activity"]["phase"] == "starting"
    [session] = settled["sessions"]
    assert session["status"] == "running"
    assert session["activity"] == {"phase": "idle", "label": "Idle", "hibernation_blocker": reason}
    assert session["sidebar_badge"] == {
        "phase": "hibernation_blocked",
        "label": "Hibernation blocked",
        "detail": reason,
    }


def test_review_repair_watches_in_conversation_waits(rig):
    runtime, client, _ = rig
    store = runtime.store
    job = "conv-implementer"
    open_conversation(store, job, mode="implementer")
    with store.db:
        for pr, status in ((12, "open"), (13, "merged")):
            store.q.record_pr_owner(
                repo="owner/repo",
                pr_number=pr,
                owner_job_id=job,
                head_ref=f"work-{pr}",
                base_ref="trunk",
                state=status,
                origin_task=None,
            )
    [item] = client.get(f"/api/conversations/{job}/wakes").json()["auto_wakes"]
    assert item["kind"] == "review_repair" and item["url"].endswith("/pulls/12")


QUESTION = {
    "decision_needed": "Choose a validation scope.",
    "options": [
        {"id": "all", "label": "Validate all", "consequence": "Check both patches.", "recommended": True},
        {"id": "one", "label": "Validate one", "consequence": "Leave the second unchecked."},
    ],
}


def ask_scope(runtime, job=JOB, sid=ORIGIN, **kwargs):
    return asyncio.run(runtime.question(
        job, "Validation scope", "Is the second check needed?", session_id=sid, details=QUESTION, **kwargs,
    ))


@pytest.mark.parametrize("author", ["director", "apex:conv-parent", "legacy"])
def test_consultation_author_is_not_interchangeable_at_director_gate(rig, author):
    runtime, client, _ = rig
    store = runtime.store
    cid = ask_scope(runtime)
    answers = {"expected_revision": 1, "option_id": "all", "message": "Check everything", "idempotency_key": "answer"}
    if author == "director":
        response = client.post(f"/api/consultations/{cid}/reply", json=answers)
        assert response.status_code == 200, response.text
    else:
        store.answer_consultation_durable(
            job_id=JOB, consultation_id=cid, expected_revision=1, key="answer", option_id="all",
            answered_by=author if author != "legacy" else "director",
        )
    question = store.consultation_detail(cid)
    if author == "legacy":
        decision = question["decision"]
        del decision["answered_by"]
        store.q.decide_consultation(id=cid, state="applied", decision=json.dumps(decision), decision_revision=1)
        store.db.commit()
        assert store.consultation_detail(cid)["decision"]["answered_by"] == "director"
    else:
        assert question["decision"]["answered_by"] == author
        assert json.loads(question["messages"][-1]["body"])["answered_by"] == author
        assert question["messages"][-1]["role"] == ("owner" if author == "director" else "apex")
        [event] = [e for e in store.events(ORIGIN) if e.get("answered_by") == author]
        assert event["consultation_id"] == cid
        [display] = [e for e in store.console_events_after(ORIGIN, event["seq"] - 1) if e["seq"] == event["seq"]]
        assert display["answer_attribution"] == ("Apex (conv-parent)" if author.startswith("apex:") else None)

    gate = SimpleNamespace(service=SimpleNamespace(web_store=store), config=SimpleNamespace(id=JOB))
    assert bool(Supervising._owner_answered_consultation(gate, cid)) == (not author.startswith("apex:"))


def discuss_scope(runtime):
    cid = ask_scope(runtime)
    store = runtime.store
    store.answer_consultation_durable(
        job_id=JOB, consultation_id=cid, expected_revision=1, key="discussion", message="What evidence do you have?",
    )
    assert store.claim_consultation_reply(ORIGIN, "discussion")
    assert store.finish_consultation_reply(ORIGIN, "discussion", "accepted")
    assert store.consultation_by_id(cid)["state"] == "discussing"
    return cid


@pytest.mark.parametrize("ignore", [False, True])
def test_apex_cannot_override_director_discussion(rig, ignore):
    runtime, _, _ = rig
    store = runtime.store
    cid = discuss_scope(runtime)
    args = dict(job_id=JOB, consultation_id=cid, expected_revision=1, key="apex-answer", answered_by="apex:parent")
    before = store.consultation_detail(cid)
    with pytest.raises(ValueError, match="active discussion with the director"):
        store.answer_consultation_durable(**args, ignore=ignore, option_id=None if ignore else "all")
    assert store.consultation_detail(cid) == before
    # An already terminated legacy job can still carry an unretired discussion.
    store.q.set_job_state(job_id=JOB, state="stopped")
    store.db.commit()
    assert store.answer_consultation_durable(**args, ignore=True)["state"] == "ignored"
    assert store.q.reply(idempotency_key=f"ignore:{cid}") is None


@pytest.mark.parametrize("state", ["done", "stopped", "cancelled"])
def test_job_termination_retires_discussion(rig, state):
    runtime, _, _ = rig
    store = runtime.store
    cid = discuss_scope(runtime)
    store.set_job_state(JOB, state)
    question = store.consultation_detail(cid)
    assert question["state"] == "superseded"
    assert question["messages"][-1]["role"] == "owner"
    assert not store.has_open_consultation_for_session(ORIGIN)
    assert not store.unread_question_notification(cid, 1)
    assert store.q.reply(idempotency_key="discussion").status == "accepted"


@pytest.mark.parametrize("state", ["done", "stopped", "cancelled"])
@pytest.mark.parametrize("claimed", [False, True], ids=["queued", "in-flight"])
def test_job_termination_fences_pending_discussion_reply(rig, state, claimed):
    runtime, _, _ = rig
    store = runtime.store
    cid = ask_scope(runtime)
    store.answer_consultation_durable(
        job_id=JOB, consultation_id=cid, expected_revision=1, key="discussion", message="What evidence do you have?",
    )
    if claimed:
        assert store.claim_consultation_reply(ORIGIN, "discussion")["state"] == "delivering"
    before = store.consultation_detail(cid)

    store.set_job_state(JOB, state)
    if claimed:
        assert not store.finish_consultation_reply(ORIGIN, "discussion", "accepted")
    else:
        assert store.claim_consultation_reply(ORIGIN, "discussion") is None

    question = store.consultation_detail(cid)
    assert question["state"] == "superseded"
    assert question["decision"] == before["decision"]
    assert question["messages"] == before["messages"]
    assert store.q.reply(idempotency_key="discussion").status == "cancelled"
    assert not store.list_consultations(job_id=JOB, include_discussing=True)


def test_parent_apex_gets_parallel_notices_once_even_before_head_exists(rig):
    runtime, _, path = rig
    store = runtime.store
    parent, child, sid = "parent", "delegate", "delegate-head"
    open_conversation(store, parent, apex=True)
    open_conversation(store, child, mode="implementer", parent_job_id=parent)
    register_head(store, sid, child)
    cid = ask_scope(runtime, child, sid, idempotency_key="ask")
    assert store.unread_question_notification(cid, 1)
    assert store.consultation_by_id(cid)["state"] == "awaiting_owner"
    assert ask_scope(runtime, child, sid, idempotency_key="ask") == cid
    assert store.fire_due_agent_wakes(parent, NOW) == (0, False)  # Head not admitted yet.

    assert ask_scope(runtime, child, sid, idempotency_key="revise", consultation_id=cid, expected_revision=1) == cid
    assert store.unread_question_notification(cid, 2)
    assert not store.unread_question_notification(cid, 1)
    alert = store.post_agent_notification(sid, "alert", "CI down", "Runner offline", action_needed="Restart runner.", dedupe_key="ci")
    assert store.post_agent_notification(sid, "alert", "CI down", "Runner offline", dedupe_key="ci") == alert
    assert store.post_agent_notification(sid, "another", "CI down", "Runner offline", dedupe_key="ci")["deduped"]
    system_id = "system-circuit"
    with store.q.transaction(mode="IMMEDIATE") as tx:
        details = {key: store.consultation_by_id(cid)[key] for key in (
            "title", "question", "decision_needed", "understanding", "options", "unresolved_reason", "evidence_refs",
            "blocked_scope", "independent_work", "affected_assignments",
        )}
        store._open_system_consultation(tx, system_id, child, sid, details)
    assert store.unread_question_notification(system_id, 1)
    store.set_job_state(child, "failed", summary="Admission could not start.")
    store.set_job_state(child, "failed")  # Reobserving the same state isn't another transition.

    dispatch = Store(path)
    with closing(dispatch.db):
        register_head(dispatch, "parent-head", parent)
        assert dispatch.fire_due_agent_wakes(parent, NOW) == (5, False)
        assert dispatch.fire_due_agent_wakes(parent, NOW) == (0, False)
        assert not dispatch.pending_session_messages(sid)
    send = AsyncMock(return_value={"status": "accepted"})
    runner = SimpleNamespace(send_notice=send, initial_status=AsyncMock(return_value={"status": "accepted"}))
    for _ in range(2):
        asyncio.run(runtime._deliver_pending_session_messages("parent-head", runner))
    calls = [call.args for call in send.await_args_list]
    assert len({key for key, _ in calls}) == len(calls) == 5
    assert all(key.startswith("agent-wake:parent-notice:") and child in text for key, text in calls)
    messages = [text for _, text in calls]
    assert sum(cid in text and "Validate all" in text for text in messages) == 2
    assert any(system_id in text and "Choose a validation scope" in text for text in messages)
    assert any(alert["notification_id"] in text and "Restart runner." in text for text in messages)
    assert any("failed. Admission could not start." in text for text in messages)


def test_parent_wake_is_fail_open_and_requires_running_apex(rig, monkeypatch):
    runtime, _, _ = rig
    store = runtime.store
    open_conversation(store, "parent", apex=True)
    open_conversation(store, "delegate", mode="implementer", parent_job_id="parent")
    register_head(store, "delegate-head", "delegate")
    with monkeypatch.context() as patch:
        patch.setattr(type(store.q), "insert_parent_notice", Mock(side_effect=sqlite3.OperationalError("outbox unavailable")))
        cid = ask_scope(runtime, "delegate", "delegate-head")
    assert store.unread_question_notification(cid, 1)
    assert store.consultation_by_id(cid)["state"] == "awaiting_owner"
    store.set_job_state("parent", "paused")
    store.post_agent_notification("delegate-head", "notify", "Test notice", "No parent wake while paused.")
    store.set_job_state("parent", "running")
    # A malformed self edge and a non-Apex parent cannot receive child wakes either.
    store.q.set_job_parent(job_id="parent", parent_job_id="parent")
    store.db.commit()
    register_head(store, "parent-head", "parent")
    ask_scope(runtime, "parent", "parent-head")
    open_conversation(store, "grandchild", mode="implementer", parent_job_id="delegate")
    register_head(store, "grandchild-head", "grandchild")
    ask_scope(runtime, "grandchild", "grandchild-head")
    assert not store.q.pending_parent_notice(job_id="delegate")
    assert not store.q.pending_parent_notice(job_id="parent")


def test_agent_look_lists_delegate_consultations_by_depth_and_state(rig):
    runtime, client, _ = rig
    store = runtime.store
    root = "apex-root"
    open_conversation(store, root, apex=True)
    register_head(store, "apex-head", root)
    token = runtime.runner_root / "apex-head" / "activation.token"
    token.parent.mkdir()
    token.write_text("activation-secret")
    for job, parent in (("direct", root), ("nested", "direct"), ("other", None)):
        open_conversation(store, job, mode="implementer", parent_job_id=parent)
        register_head(store, f"{job}-head", job)
    direct = ask_scope(runtime, "direct", "direct-head")
    nested = ask_scope(runtime, "nested", "nested-head")
    ask_scope(runtime, "other", "other-head")
    store.answer_consultation_durable(
        job_id="nested", consultation_id=nested, expected_revision=1, key="nested-reply", message="Explain the risk.",
    )
    assert store.claim_consultation_reply("nested-head", "nested-reply")
    assert store.finish_consultation_reply("nested-head", "nested-reply", "accepted")

    def look(**args):
        response = client.post("/api/agent/look", json={
            "activation_id": "apex-head", "what": "consultations", "arguments": {"parent_job_id": root, **args},
        })
        assert response.status_code == 200, response.text
        return {c["id"] for c in response.json()["result"]}

    assert look() == {direct}
    assert look(subtree=True) == {direct}
    assert look(include_discussing=True) == {direct}
    assert look(subtree=True, include_discussing=True) == {direct, nested}
    assert look(subtree=True, state="discussing") == {nested}
    assert look(subtree=True, limit=1) == {direct}  # State and scope are evaluated before LIMIT.
