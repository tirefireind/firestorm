from __future__ import annotations

import asyncio
import json
import os
import sqlite3
import subprocess
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta, timezone
from http.server import BaseHTTPRequestHandler, HTTPServer
from importlib.resources import files
from pathlib import Path
from threading import Thread
from urllib.error import HTTPError

import httpx
import pytest
from job_fixtures import add_job
from starlette.requests import Request

from firestorm import app as app_module
from firestorm import storms
from firestorm.app import Runtime
from firestorm.driver.main import _config
from firestorm.driver.notifications import NotificationDelivery
from firestorm.store import Store
from firestorm.version import SERVER_VERSION, content_version
from firestorm.watch import commands


def _register_demo_job(store: Store) -> None:
    add_job(store, "demo-job", "Demo Job", "goal:contact-light/source")
    store.register_activation(
        activation_id="buer-001", job_id="demo-job", role="mender", task_ref="span:1", tasking="Demo"
    )


def test_failed_model_settlement_records_one_body_free_incident(tmp_path):
    store = Store(tmp_path / "state.sqlite3")
    _register_demo_job(store)

    def emit(sequence, kind, **fields):
        return store.append_runner_event("buer-001", {
            "activation_id": "buer-001", "sequence": sequence, "type": kind, **fields,
        })

    emit(1, "agent_start")
    emit(2, "message_end", message={"role": "assistant", "stopReason": "error", "errorMessage": "secret"})
    assert store.needs_attention() == []
    assert emit(3, "agent_settled", model_error_sequence=2)
    assert not emit(3, "agent_settled", model_error_sequence=2)
    [incident] = store.needs_attention()
    assert incident["kind"] == "model_error"
    assert "secret" not in str(incident)
    assert store.session_activity("buer-001", "running") == {"phase": "failed", "label": "Model turn failed"}
    emit(4, "agent_start")
    emit(5, "agent_settled", aborted=True)
    assert store.needs_attention() == [incident]
    emit(6, "agent_start")
    emit(7, "agent_settled")
    assert store.needs_attention() == []


@pytest.fixture
def runtime(tmp_path, monkeypatch):
    monkeypatch.setenv("FIRESTORM_STATE", str(tmp_path / "state.sqlite3"))
    rt = Runtime()
    monkeypatch.setattr(app_module, "runtime", rt, raising=False)
    try:
        yield rt
    finally:
        rt.store.db.close()


@asynccontextmanager
async def _notifications_socket(*, sidebar=False):
    """Drive the routed WebSocket with a bounded receive, without running app lifespan."""
    inbox = asyncio.Queue()
    outbox = asyncio.Queue()
    scope = {
        "type": "websocket",
        "path": "/ws/notifications",
        "query_string": b"sidebar=1" if sidebar else b"",
        "headers": [],
    }
    inbox.put_nowait({"type": "websocket.connect"})
    task = asyncio.create_task(app_module.app(scope, inbox.get, outbox.put))

    async def receive():
        frame = await asyncio.wait_for(outbox.get(), timeout=3)
        assert frame["type"] == "websocket.send"
        return json.loads(frame["text"])

    try:
        assert (await asyncio.wait_for(outbox.get(), timeout=3))["type"] == "websocket.accept"
        yield receive
    finally:
        inbox.put_nowait({"type": "websocket.disconnect", "code": 1000})
        await asyncio.wait_for(task, timeout=3)


def _post_job_notifications(store, job, session):
    store.record_model_incident(session, 1)
    return store.post_agent_notification(session, "posted", "Build ready", "Review is optional.")["notification_id"]


def _assert_retired(store, job, session):
    assert not any(item["job_id"] == job for item in store.needs_attention())
    [row] = store.console_sessions_with_activity(job)
    assert row["id"] == session and row["attention_count"] == 0
    for query in (
        "SELECT read_at FROM agent_notification WHERE job_id = ?",
        "SELECT read_at FROM owner_incident WHERE job_id = ?",
    ):
        [row] = store.db.execute(query, (job,)).fetchall()
        assert row["read_at"] is not None


@pytest.mark.parametrize("auto_close", [False, True], ids=["manual", "merged-pr"])
def test_conversation_close_retires_notifications(runtime, auto_close):
    job, session = "conv-demo", "conv-head"
    store = runtime.store
    options = commands._supervisor_options(
        job_id=job, title="Demo", goal="Do work", project={"name": "owner/repo", "forge": "https://forge.test"}
    )
    store.register_conversation_config(job, "Demo", "implementer", options=options, defaults={})
    store.register_activation(
        activation_id=session, job_id=job, role="supervisor", task_ref=f"goal:{job}", tasking="Head"
    )
    _post_job_notifications(store, job, session)
    [row] = store.console_sessions_with_activity(job)
    assert row["attention_count"] == 1

    async def exercise():
        async with _notifications_socket(sidebar=True) as receive:
            frame = await receive()
            assert frame["type"] == "notifications"
            assert {item["state"] for item in frame["items"]} == {"incident", "notification"}
            assert await receive() == {"type": "sidebar_changed"}
            if auto_close:
                now = datetime.now(timezone.utc)
                # An idle check alone cannot close a conversation or retire its notifications.
                assert not store.close_conversation(job, idle_sessions=(session,), auto_close_at=now)
                assert len(store.needs_attention()) == 2
                store.q.record_pr_owner(
                    repo="https://forge.test/owner/repo",
                    pr_number=1,
                    owner_job_id=job,
                    head_ref=f"arrdem/{job}-work",
                    base_ref="trunk",
                    state="merged",
                    origin_task=0,
                )
                store.db.commit()
                assert store.close_conversation(job, idle_sessions=(session,), auto_close_at=now)
            else:
                commands.close_conversation(store, job)
            assert store.conversation(job)["state"] == "done"
            _assert_retired(store, job, session)
            assert await receive() == {"type": "notifications", "items": [], "version": SERVER_VERSION}
            assert await receive() == {"type": "sidebar_changed"}

    asyncio.run(exercise())


def test_storm_finish_retires_only_its_own_notifications(runtime):
    store = runtime.store
    _register_demo_job(store)
    _post_job_notifications(store, "demo-job", "buer-001")
    add_job(store, "other-job", "Other Job", "goal:contact-light/source")
    store.register_activation(
        activation_id="other-head", job_id="other-job", role="supervisor", task_ref="goal:other-job", tasking="Head"
    )
    _post_job_notifications(store, "other-job", "other-head")
    unread = {item["id"] for item in store.needs_attention() if item["job_id"] == "other-job"}
    assert len(unread) == 2

    storms.pause(store, "demo-job")
    assert len(store.needs_attention()) == 4
    storms.finish(store, "demo-job")
    assert store.job("demo-job")["state"] == "done"
    _assert_retired(store, "demo-job", "buer-001")
    assert {item["id"] for item in store.needs_attention()} == unread


def test_read_notification_pushes_to_connected_consoles(runtime, monkeypatch):
    # Disable timer-driven polls for this test: only a real wake can beat the receive watchdog.
    monkeypatch.setattr(app_module, "FEED_POLL_SECONDS", 60)
    store = runtime.store
    _register_demo_job(store)
    _post_job_notifications(store, "demo-job", "buer-001")

    async def exercise():
        question = await runtime.question(
            "demo-job",
            "Adapter contract",
            "Should it stay private?",
            details={
                "decision_needed": "Choose the scope.",
                "understanding": "The contract is unsettled.",
                "unresolved_reason": "Standing instructions do not settle it.",
                "options": [
                    {"id": "private", "label": "Keep private", "consequence": "No migration.", "recommended": True},
                    {"id": "public", "label": "Make public", "consequence": "Migrate consumers."},
                ],
            },
            idempotency_key="question",
        )
        unread = {item["id"] for item in store.needs_attention()}
        assert len(unread) == 3

        async with (
            httpx.AsyncClient(transport=httpx.ASGITransport(app=app_module.app), base_url="http://console") as client,
            _notifications_socket() as first,
            _notifications_socket(sidebar=True) as second,
        ):
            for receive in (first, second):
                frame = await receive()
                assert frame["type"] == "notifications"
                assert {item["id"] for item in frame["items"]} == unread
            assert await second() == {"type": "sidebar_changed"}

            for notification_id in sorted(unread):
                response = await client.post(f"/api/notifications/{notification_id}/read")
                assert response.status_code == 200 and response.json() == {"ok": True}
                unread.remove(notification_id)
                for receive in (first, second):
                    frame = await receive()
                    assert frame["type"] == "notifications"
                    assert {item["id"] for item in frame["items"]} == unread
                assert await second() == {"type": "sidebar_changed"}

        assert store.needs_attention() == []
        # Reading the notification does not answer or dismiss the question itself.
        assert store.consultation_by_id(question)["state"] == "awaiting_owner"
        for query in (
            "SELECT read_at FROM agent_notification",
            "SELECT read_at FROM owner_incident",
            "SELECT read_at FROM notification WHERE channel = 'in_app'",
        ):
            [row] = store.db.execute(query).fetchall()
            assert row["read_at"] is not None

    asyncio.run(exercise())


_ADAPTER_QUESTION = {
    "decision_needed": "Choose the adapter scope.",
    "options": [
        {"id": "private", "label": "Keep private", "consequence": "No migration.", "recommended": True},
        {"id": "public", "label": "Make public", "consequence": "Migrate consumers."},
    ],
}


@pytest.mark.parametrize("via_agent", [False, True], ids=["console", "activation-bridge"])
@pytest.mark.parametrize("session_class", ["supervisor", "implementer", "mender"])
def test_owner_question_plan_limit_at_both_admissions(runtime, tmp_path, via_agent, session_class):
    add_job(runtime.store, "demo-job", "Demo Job", "goal:contact-light/source")
    runtime.store.register_activation(
        activation_id="asker", job_id="demo-job", role=session_class, task_ref="goal:demo-job", tasking="Demo"
    )
    runtime.runner_root = tmp_path / "runners"
    activation_root = runtime.runner_root / "asker"
    activation_root.mkdir(parents=True)
    (activation_root / "activation.token").write_text("test-token")

    async def exercise():
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app_module.app), base_url="http://console"
        ) as client:
            if via_agent:
                path, identity = "/api/agent/consult", {"activation_id": "asker"}
                client.headers["Authorization"] = "Bearer test-token"
            else:
                path, identity = "/api/question", {"job_id": "demo-job"}
            payload = {
                **identity,
                **_ADAPTER_QUESTION,
                "title": "Adapter",
                "question": "Which scope?",
                "idempotency_key": "plan-question",
                "evidence_refs": [" plan:one ", "plan:two"],
            }
            result = await client.post(path, json=payload)
            if via_agent and session_class == "mender":
                assert result.status_code == 409
                assert result.json() == {"error": "activation is not a live permitted agent session"}
                assert runtime.store.needs_attention() == []
                return
            if session_class == "supervisor":
                assert result.status_code == 409
                assert result.json() == {
                    "error": "Ask for one decision per consultation with at most one plan item reference."
                }
                assert runtime.store.needs_attention() == []
                payload["evidence_refs"] = [" plan:one ", " docs/adapter.md "]
                result = await client.post(path, json=payload)

            assert result.status_code == 200, result.text
            receipt = result.json()
            cid = receipt["consultation_id"]
            assert receipt["ok"] and cid in receipt["url"]
            if via_agent:
                assert (receipt["state"], receipt["revision"]) == ("awaiting_owner", 1)
            item = runtime.store.consultation_by_id(cid)
            assert json.loads(item["evidence_refs"]) == [ref.strip() for ref in payload["evidence_refs"]]
            # An exact replay wins even when its new content and revision would be rejected.
            assert (
                await client.post(
                    path,
                    json={
                        **payload,
                        "evidence_refs": ["plan:one", "plan:two"],
                        "expected_revision": False,
                    },
                )
            ).json() == receipt
            assert [row["kind"] for row in runtime.store.consultation_messages(cid)] == ["question"]
            if session_class != "supervisor":
                changed = await client.post(
                    path,
                    json={
                        **payload,
                        "idempotency_key": "new-ask",
                        "decision_needed": "Choose another contract.",
                    },
                )
                assert changed.status_code == 200 and changed.json()["consultation_id"] == cid
                assert runtime.store.consultation_by_id(cid)["revision"] == 2

    asyncio.run(exercise())


def test_owner_question_decision_scope_survives_reopen(runtime):
    store = runtime.store
    add_job(store, "demo-job", "Demo Job", "goal:contact-light/source")
    store.register_activation(
        activation_id="asker", job_id="demo-job", role="supervisor", task_ref="goal:demo-job", tasking="Demo"
    )
    details = {**_ADAPTER_QUESTION, "blocked_scope": "adapter", "evidence_refs": ["plan:one", "docs/one"]}
    cid = asyncio.run(runtime.question("demo-job", "Adapter", "Which scope?", details=details, idempotency_key="first"))
    reopened = Runtime()

    async def ask(key, changed=None, **revision):
        return await reopened.question(
            "demo-job",
            "Updated title",
            "More context?",
            session_id="asker",
            details=details | (changed or {}),
            idempotency_key=key,
            **revision,
        )

    async def exercise():
        same = {
            "evidence_refs": ["docs/two", " plan:one "],
            "blocked_scope": " adapter ",
            "decision_needed": f" {_ADAPTER_QUESTION['decision_needed']} ",
        }
        other = await ask("other-plan", {"evidence_refs": ["plan:two"]})
        assert other != cid
        assert await ask("retry", same) == cid  # Not simply the newest question for this session.
        assert reopened.store.consultation_by_id(cid)["title"] == "Adapter"
        assert [(r["kind"], r["revision"]) for r in reopened.store.consultation_messages(cid)] == [
            ("question", 1),
            ("question_retry", 1),
        ]
        assert len(reopened.store.needs_attention()) == 2
        with pytest.raises(ValueError, match="current consultation for this same decision"):
            await ask("revise", same, consultation_id=other, expected_revision=1)
        assert await ask("revise", same, consultation_id=cid, expected_revision=1) == cid
        assert reopened.store.consultation_by_id(cid)["revision"] == 2
        assert await ask("retry", same, consultation_id=cid, expected_revision=1) == cid
        with pytest.raises(ValueError, match="this agent's current consultation"):
            await ask("stale", same, consultation_id=cid, expected_revision=1)
        for key, change in [
            ("different-text", {"decision_needed": "Choose another contract."}),
            ("different-block", {"blocked_scope": "another component"}),
            ("no-plan", {"evidence_refs": ["Plan:one", "docs/one"]}),
        ]:
            assert await ask(key, change) != cid

        mailbox_id = reopened.store.mailbox_consultation(
            {
                "id": "dead-letter",
                "from_actor": "demo-job",
                "to_actor": "unavailable",
                "dead_letter_reason": "unavailable",
                "correlation_id": "mail-1",
            }
        )
        mailbox = reopened.store.consultation_by_id(mailbox_id)
        with pytest.raises(ValueError, match="this agent's current consultation"):
            await ask(
                "not-agent-owned",
                {
                    "decision_needed": mailbox["decision_needed"],
                    "blocked_scope": mailbox["blocked_scope"],
                    "evidence_refs": json.loads(mailbox["evidence_refs"]),
                },
                consultation_id=mailbox_id,
                expected_revision=1,
            )
        assert reopened.store.consultation_by_id(mailbox_id) == mailbox

    try:
        asyncio.run(exercise())
    finally:
        reopened.store.db.close()


@pytest.mark.parametrize("claim_before_loss", [False, True])
def test_sweep_retires_reply_to_archived_asker_without_replaying_it(runtime, claim_before_loss):
    store = runtime.store
    _register_demo_job(store)
    job, asker, key = "demo-job", "buer-001", "saved-answer"
    cid = asyncio.run(runtime.question(job, "Adapter", "Which scope?", session_id=asker, details=_ADAPTER_QUESTION))
    store.answer_consultation_durable(
        job_id=job, consultation_id=cid, expected_revision=1, key=key, message="Keep it internal."
    )
    if claim_before_loss:
        assert store.claim_consultation_reply(asker, key)
    store.settle_owner_waits()
    assert store.job(job)["state"] == "needs_owner"
    store.set_session_status(asker, "archived")
    store.register_activation(
        activation_id="replacement", job_id=job, role="mender", task_ref="span:1", tasking="Retry"
    )

    store.settle_owner_waits()
    assert store.job(job)["state"] == "running"
    assert store.consultation_by_id(cid)["state"] == "superseded"
    saved = store.q.reply(idempotency_key=key)
    assert (saved.status, saved.message) == ("cancelled", "Keep it internal.")
    assert not store.q.deliverable_replies(session_id="replacement").fetchall()
    assert not store.finish_consultation_reply(asker, key, "accepted")  # A late RPC cannot revive it.
    assert store.q.reply(idempotency_key=key) == saved
    events = store.console_events_after(asker, 0)
    assert any(e.get("state") == "superseded" and e.get("consultation_id") == cid for e in events)
    store.settle_owner_waits()
    assert store.console_events_after(asker, 0) == events


@pytest.mark.parametrize(("receipt", "state"), [("accepted", "discussing"), ("rejected", "superseded")])
def test_reply_receipt_releases_only_its_own_owner_hold(runtime, receipt, state):
    store = runtime.store
    _register_demo_job(store)
    job, asker, key = "demo-job", "buer-001", "saved-answer"
    store.register_activation(
        activation_id="other", job_id=job, role="mender", task_ref="span:2", tasking="Other task"
    )

    class Receiver:
        async def send_message(self, command_id, message, attachments):
            assert (command_id, message, attachments) == (key, "Keep it internal.", [])
            return {"status": receipt}

    async def exercise():
        cid = await runtime.question(job, "Adapter", "Which scope?", session_id=asker, details=_ADAPTER_QUESTION)
        other = await runtime.question(
            job, "Other adapter", "Which scope?", session_id="other", details=_ADAPTER_QUESTION
        )
        store.answer_consultation_durable(
            job_id=job, consultation_id=cid, expected_revision=1, key=key, message="Keep it internal."
        )
        await runtime._deliver_pending_replies(asker, Receiver())
        assert store.consultation_by_id(cid)["state"] == state
        assert store.q.reply(idempotency_key=key).status == receipt
        assert store.job(job)["state"] == "needs_owner"
        assert store.consultation_by_id(other)["state"] == "awaiting_owner"
        note = store.needs_attention()[0]
        assert note["consultation_id"] == other
        issued = datetime.fromisoformat(note["created_at"]).replace(tzinfo=UTC)
        assert runtime.expire_owner_questions(now=issued + timedelta(seconds=runtime.owner_question_ttl)) == 1
        assert store.job(job)["state"] == "running"

    asyncio.run(exercise())


def test_consultation_expiry_wakes_a_replacement_prime_once(tmp_path: Path, monkeypatch) -> None:
    monkeypatch.setenv("FIRESTORM_STATE", str(tmp_path / "state.sqlite3"))
    runtime = Runtime()
    store = runtime.store
    add_job(store, "sv-prime", "Prime", "goal:contact-light/source")
    for activation in ("first-head", "next-head"):
        store.register_activation(
            activation_id=activation, job_id="sv-prime", role="supervisor", task_ref="goal:sv-prime", tasking="Prime"
        )
    question = asyncio.run(
        runtime.question(
            "sv-prime",
            "Adapter contract",
            "Should it stay private?",
            details={
                "decision_needed": "Choose the adapter scope.",
                "options": [
                    {"id": "private", "label": "Keep private", "consequence": "No migration.", "recommended": True},
                    {"id": "public", "label": "Make public", "consequence": "Migrate consumers."},
                ],
            },
            session_id="first-head",
            idempotency_key="first-question",
        )
    )
    note = store.needs_attention()[0]
    deadline = datetime.fromisoformat(note["created_at"]).replace(tzinfo=timezone.utc) + timedelta(
        seconds=runtime.owner_question_ttl
    )
    store.set_session_status("first-head", "archived")

    assert runtime.expire_owner_questions(now=deadline) == 1
    assert runtime.expire_owner_questions(now=deadline) == 0
    assert store.fire_due_agent_wakes("sv-prime", deadline) == (1, False)
    assert store.fire_due_agent_wakes("sv-prime", deadline) == (0, False)
    [message] = store.pending_session_messages("next-head")
    assert question in message.message and "expired" in message.message


@pytest.mark.parametrize("dismiss_first", [False, True])
def test_unanswered_owner_questions_expire_and_the_agent_can_ask_again(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, dismiss_first: bool
) -> None:

    monkeypatch.setenv("FIRESTORM_STATE", str(tmp_path / "state.sqlite3"))
    runtime = Runtime()
    _register_demo_job(runtime.store)
    monkeypatch.setattr(app_module, "runtime", runtime, raising=False)
    details = {
        "decision_needed": "Choose the adapter scope.",
        "understanding": "The public contract is unsettled.",
        "unresolved_reason": "Standing instructions do not define it.",
        "options": [
            {"id": "private", "label": "Keep private", "consequence": "No migration.", "recommended": True},
            {"id": "public", "label": "Make public", "consequence": "Migrate consumers."},
        ],
    }

    async def exercise():
        first = await runtime.question(
            "demo-job", "Adapter contract", "Should it stay private?", details=details, idempotency_key="first-question"
        )
        note = runtime.store.needs_attention()[0]
        issued = datetime.fromisoformat(note["created_at"]).replace(tzinfo=timezone.utc)
        deadline = issued + timedelta(hours=1)
        assert runtime.expire_owner_questions(now=deadline - timedelta(seconds=1)) == 0
        assert runtime.store.job("demo-job")["state"] == "needs_owner"
        if dismiss_first:
            runtime.mark_notification_read(note["id"])
            assert runtime.store.needs_attention() == []
            assert runtime.store.consultation_by_id(first)["state"] == "awaiting_owner"
            assert runtime.store.job("demo-job")["state"] == "needs_owner"
        assert runtime.expire_owner_questions(now=deadline) == 1
        assert runtime.expire_owner_questions(now=deadline) == 0
        assert runtime.store.consultation_by_id(first)["state"] == "expired"
        assert runtime.store.job("demo-job")["state"] == "running"
        assert not runtime.store.awaiting_owner_input_for_session("buer-001")
        with pytest.raises(ValueError, match="question expired"):
            await runtime.reply(
                "demo-job", "Keep it internal.", "late-reply", consultation_id=first, expected_revision=1
            )
        assert (
            await runtime.question(
                "demo-job",
                "Adapter contract",
                "Should it stay private?",
                details=details,
                idempotency_key="first-question",
            )
            == first
        )
        assert runtime.store.needs_attention() == []
        second = await runtime.question(
            "demo-job",
            "Adapter contract",
            "Is it still private after today's change?",
            details={**details, "affected_assignments": ["assignment-a"]},
            idempotency_key="fresh-question",
        )
        assert second != first
        assert [item["consultation_id"] for item in runtime.store.needs_attention()] == [second]
        assert (
            await runtime.reply(
                "demo-job", "", "accepted-option", option_id="private", consultation_id=second, expected_revision=1
            )
        )["status"] == "applied"
        assert runtime.expire_owner_questions(now=deadline + timedelta(hours=1)) == 0
        assert runtime.store.consultation_by_id(second)["state"] == "applied"
        for _ in range(85):
            await runtime.emit("buer-001", "delivery", status="received")
        page = await app_module.session_view(
            Request(
                {
                    "type": "http",
                    "method": "GET",
                    "scheme": "http",
                    "path": "/sessions/buer-001",
                    "query_string": f"embed=1&question={first}".encode(),
                    "headers": [],
                    "path_params": {"session_id": "buer-001"},
                }
            )
        )
        assert page.status_code == 200
        # Its link opens the log where it was asked, however much came after, and it reads as expired there.
        body = page.body.decode()
        events = json.loads(
            body.split('<script id="initial-events" type="application/json">', 1)[1].split("</script>", 1)[0]
        )
        assert (events[-1].get("consultation_id"), events[-1].get("current_state")) == (first, "expired")

    try:
        asyncio.run(exercise())
    finally:
        runtime.store.db.close()


def test_webhook_delivery_retries_same_question_after_dispatch_restart(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    asyncio.run(_test_webhook_delivery_retries_same_question_after_dispatch_restart(tmp_path, monkeypatch))


async def _test_webhook_delivery_retries_same_question_after_dispatch_restart(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    received: list[tuple[str, dict]] = []

    class Handler(BaseHTTPRequestHandler):
        def do_POST(self):
            body = self.rfile.read(int(self.headers["Content-Length"]))
            received.append((self.headers["Idempotency-Key"], json.loads(body)))
            self.send_response(503 if len(received) == 1 else 204)
            self.end_headers()

        def log_message(self, *_args):
            pass

    server = HTTPServer(("127.0.0.1", 0), Handler)
    thread = Thread(target=server.serve_forever, daemon=True)
    thread.start()
    state = tmp_path / "web.sqlite3"
    monkeypatch.setenv("FIRESTORM_STATE", str(state))
    runtime = Runtime()
    _register_demo_job(runtime.store)
    try:
        cid = await runtime.question(
            "demo-job",
            "Adapter contract",
            "Should it stay private?",
            details={
                "decision_needed": "Choose the adapter scope.",
                "understanding": "The public contract is not settled.",
                "unresolved_reason": "Standing instructions do not define migration timing.",
                "options": [
                    {
                        "id": "private",
                        "label": "Keep private",
                        "consequence": "No consumer migration.",
                        "recommended": True,
                    },
                    {"id": "public", "label": "Make public", "consequence": "Migrate consumers."},
                ],
            },
            idempotency_key="question-for-webhook",
        )
        url = f"http://127.0.0.1:{server.server_port}/hook"
        first = NotificationDelivery(
            runtime.store, webhook_url=url, console_url="http://127.0.0.1:8765", job_ids=("demo-job",)
        )
        assert (await first.run_once(now=1000))[0]["state"] == "retry"
        row = runtime.store.db.execute("SELECT * FROM notification WHERE channel=?", (first.channel,)).fetchone()
        assert row["attempts"] == 1 and row["next_attempt_at"] == 1030
        assert received[0][0] == row["id"] == received[0][1]["notification_id"]
        assert received[0][1]["consultation_id"] == cid
        assert received[0][1]["url"] == f"http://127.0.0.1:8765/sessions/buer-001?question={cid}"
        runtime.store.db.close()

        reopened = Store(state)
        try:
            second = NotificationDelivery(
                reopened, webhook_url=url, console_url="http://127.0.0.1:8765", job_ids=("demo-job",)
            )
            assert await second.run_once(now=1029) == []
            assert len(received) == 1
            assert (await second.run_once(now=1030))[0]["state"] == "delivered"
            assert received[1] == received[0]
            assert await second.run_once(now=1031) == []
            assert reopened.db.execute(
                "SELECT attempts,delivery_state FROM notification WHERE id=?", (row["id"],)
            ).fetchone()[:] == (2, "delivered")
            assert (
                reopened.db.execute(
                    """SELECT read_at FROM notification
                WHERE consultation_id=? AND channel='in_app'""",
                    (cid,),
                ).fetchone()[0]
                is None
            )
            assert len(received) == 2
        finally:
            reopened.db.close()
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=2)


def test_webhook_configuration_is_explicit_and_validated(tmp_path: Path) -> None:
    path = tmp_path / "dispatch.json"
    data = {
        "instance_root": str(tmp_path / "instance"),
        "notification_webhook": {"url": "http://127.0.0.1:9999/hook", "console_url": "http://127.0.0.1:8765"},
    }
    path.write_text(json.dumps(data))
    with pytest.raises(ValueError, match="requires web_state"):
        _config(path)
    data["web_state"] = str(tmp_path / "web.sqlite3")
    data["notification_webhook"]["url"] = "file:///unwanted"
    path.write_text(json.dumps(data))
    with pytest.raises(ValueError, match="HTTP\\(S\\)"):
        _config(path)
    data["notification_webhook"]["url"] = "http://127.0.0.1:9999/hook"
    path.write_text(json.dumps(data))
    assert data["notification_webhook"] in _config(path)


def test_agent_followup_supersedes_old_webhook_and_sends_current_revision(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    asyncio.run(_test_agent_followup_supersedes_old_webhook_and_sends_current_revision(tmp_path, monkeypatch))


async def _test_agent_followup_supersedes_old_webhook_and_sends_current_revision(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("FIRESTORM_STATE", str(tmp_path / "state.sqlite3"))
    runtime = Runtime()
    _register_demo_job(runtime.store)
    details = {
        "decision_needed": "Choose the adapter scope.",
        "understanding": "The public contract is unsettled.",
        "unresolved_reason": "Standing instructions do not define it.",
        "options": [
            {"id": "private", "label": "Keep private", "consequence": "No migration.", "recommended": True},
            {"id": "public", "label": "Make public", "consequence": "Migrate consumers."},
        ],
    }
    try:
        cid = await runtime.question(
            "demo-job",
            "Adapter contract",
            "Should it stay private?",
            details=details,
            idempotency_key="initial-question",
        )
        delivery = NotificationDelivery(
            runtime.store,
            webhook_url="http://127.0.0.1:1/hook",
            console_url="http://127.0.0.1:8765",
            job_ids=("demo-job",),
        )

        def fail(_payload: str, _notification_id: str) -> None:
            raise OSError("connection unavailable")

        monkeypatch.setattr(delivery, "_post", fail)
        assert (await delivery.run_once(now=1000))[0]["state"] == "retry"
        assert (
            await runtime.reply(
                "demo-job", "Keep it internal.", "owner-reply", consultation_id=cid, expected_revision=1
            )
        )["status"] == "accepted"
        assert runtime.store.needs_attention() == []
        await runtime.question(
            "demo-job",
            "Migration timing",
            "Should callers migrate now?",
            details=details,
            session_id="buer-001",
            idempotency_key="followup-question",
        )
        assert [item["revision"] for item in runtime.store.needs_attention()] == [2]
        sent: list[tuple[str, dict]] = []
        monkeypatch.setattr(delivery, "_post", lambda payload, key: sent.append((key, json.loads(payload))))
        assert (await delivery.run_once(now=1030))[0]["state"] == "delivered"
        assert len(sent) == 1 and sent[0][1]["revision"] == 2
        assert sent[0][1]["question"] == "Should callers migrate now?"
        assert sent[0][0] == sent[0][1]["notification_id"]
        rows = runtime.store.db.execute(
            """SELECT revision,delivery_state FROM notification
            WHERE consultation_id=? AND channel=? ORDER BY revision""",
            (cid, delivery.channel),
        ).fetchall()
        assert [tuple(row) for row in rows] == [(1, "superseded"), (2, "delivered")]
    finally:
        runtime.store.db.close()


def test_existing_notification_table_gains_delivery_columns(tmp_path: Path) -> None:
    path = tmp_path / "old-web.sqlite3"
    with sqlite3.connect(path) as db:
        db.execute("""CREATE TABLE notification (
            id TEXT PRIMARY KEY, consultation_id TEXT NOT NULL, revision INTEGER NOT NULL,
            recipient TEXT NOT NULL, channel TEXT NOT NULL, delivery_state TEXT NOT NULL,
            read_at TEXT, created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
            UNIQUE(consultation_id, revision, recipient, channel))""")
        db.execute("""INSERT INTO notification(id,consultation_id,revision,recipient,channel,delivery_state)
            VALUES('old-notice','question-1',1,'owner','in_app','ready')""")
    store = Store(path)
    try:
        row = store.db.execute("SELECT * FROM notification WHERE id='old-notice'").fetchone()
        assert row["payload"] is None and row["attempts"] == 0 and row["next_attempt_at"] == 0
        assert row["delivery_state"] == "ready"
    finally:
        store.db.close()


def test_incident_webhook_is_durable_bounded_and_independent_of_owner_read(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    state = tmp_path / "web.sqlite3"
    store = Store(state)
    _register_demo_job(store)
    try:
        store.record_model_incident("buer-001", 7)
        incident = next(item for item in store.needs_attention() if item["kind"] == "model_error")
        store.mark_notification_read(incident["id"])
        assert all(item["id"] != incident["id"] for item in store.needs_attention())
        delivery = NotificationDelivery(
            store, webhook_url="http://127.0.0.1:1/hook", console_url="http://127.0.0.1:8765", job_ids=("demo-job",)
        )
        attempted = []

        def fail(payload, key):
            attempted.append((key, json.loads(payload)))
            raise OSError("receiver unavailable")

        monkeypatch.setattr(delivery, "_post", fail)
        assert asyncio.run(delivery.run_once(now=1000))[0]["state"] == "retry"
        assert len(attempted) == 1
        key, payload = attempted[0]
        assert payload == {
            "type": "agent_incident",
            "notification_id": key,
            "incident_id": incident["id"],
            "kind": "model_error",
            "job_id": "demo-job",
            "session_id": "buer-001",
            "title": "Agent model turn failed",
            "url": "http://127.0.0.1:8765/sessions/buer-001",
        }
        assert "model error text" not in str(payload)
    finally:
        store.db.close()

    reopened = Store(state)
    try:
        second = NotificationDelivery(
            reopened, webhook_url="http://127.0.0.1:1/hook", console_url="http://127.0.0.1:8765", job_ids=("demo-job",)
        )
        sent = []
        monkeypatch.setattr(second, "_post", lambda body, notice_id: sent.append((notice_id, json.loads(body))))
        assert asyncio.run(second.run_once(now=1029)) == []
        assert asyncio.run(second.run_once(now=1030))[0]["state"] == "delivered"
        assert sent == attempted
        assert asyncio.run(second.run_once(now=1031)) == []
        row = reopened.db.execute("SELECT delivery_state,attempts FROM notification WHERE id=?", (key,)).fetchone()
        assert tuple(row) == ("delivered", 2)
    finally:
        reopened.db.close()


def test_webhook_refuses_redirect_of_question_payload(tmp_path: Path) -> None:
    received = []

    class Handler(BaseHTTPRequestHandler):
        def do_POST(self):
            received.append(self.path)
            self.send_response(302)
            self.send_header("Location", f"http://127.0.0.1:{self.server.server_port}/forwarded")
            self.end_headers()

        def do_GET(self):
            received.append(self.path)
            self.send_response(204)
            self.end_headers()

        def log_message(self, *_args):
            pass

    server = HTTPServer(("127.0.0.1", 0), Handler)
    thread = Thread(target=server.serve_forever, daemon=True)
    thread.start()
    store = Store(tmp_path / "web.sqlite3")
    try:
        delivery = NotificationDelivery(
            store,
            webhook_url=f"http://127.0.0.1:{server.server_port}/hook",
            console_url="http://127.0.0.1:8765",
            job_ids=("demo-job",),
        )
        with pytest.raises(HTTPError) as failure:
            delivery._post('{"question":"private"}', "stable-notification-id")
        assert failure.value.code == 302
        assert received == ["/hook"]
    finally:
        store.db.close()
        server.shutdown()
        server.server_close()
        thread.join(timeout=2)


def test_notifications_ws_projects_action_needed(runtime):
    _register_demo_job(runtime.store)
    with_action = runtime.store.post_agent_notification(
        "buer-001",
        "ws-action",
        "bazel-warm stalled",
        "Queue wedged for 20 minutes.",
        "warning",
        action_needed="Restart bazel-warm runner",
    )["notification_id"]
    without_action = runtime.store.post_agent_notification(
        "buer-001",
        "ws-plain",
        "Legacy alert",
        "No action field supplied.",
        "info",
    )["notification_id"]

    async def read_initial_frame():
        async with _notifications_socket() as receive:
            return await receive()

    frame = asyncio.run(read_initial_frame())
    assert frame["type"] == "notifications"
    by_id = {item["id"]: item for item in frame["items"]}
    assert by_id[with_action]["action_needed"] == "Restart bazel-warm runner"
    assert by_id[with_action]["severity"] == "warning"
    assert "action_needed" not in by_id[without_action]


def test_the_console_version_is_a_digest_of_what_it_is_made_from(tmp_path):
    root = tmp_path / "pkg"
    (root / "static").mkdir(parents=True)
    (root / "app.py").write_text("x = 1\n")
    (root / "static" / "page.js").write_text("go()\n")
    first = content_version(root)
    assert first == content_version(root) and len(first) == 12
    # A restart on the same code keeps it: bytecode and caches are not what a page depends on.
    (root / "__pycache__").mkdir()
    (root / "__pycache__" / "app.cpython-314.pyc").write_bytes(b"compiled")
    (root / "static" / "stale.pyc").write_bytes(b"compiled")
    assert content_version(root) == first
    # A change to any file, or to where one is, changes it.
    (root / "static" / "page.js").write_text("go(2)\n")
    changed = content_version(root)
    assert changed != first
    (root / "static" / "page.js").rename(root / "page.js")
    assert content_version(root) not in (first, changed)
    assert SERVER_VERSION == content_version(files("firestorm"))


def test_pages_and_the_notifications_feed_report_the_console_version(runtime):
    request = Request({"type": "http", "method": "GET", "path": "/", "headers": [], "query_string": b""})
    page = asyncio.run(app_module.index(request)).body.decode()
    head = page.split("</head>", 1)[0]
    assert f'<meta name="firestorm-version" content="{SERVER_VERSION}">' in head
    # The version script runs before the feed that reports the console's version is opened.
    assert head.index("/app/version.js?v=") < head.index("/app/notifications.js?v=")

    async def exercise():
        async with _notifications_socket() as receive:
            # The inbox is the first frame on connect (online_restart checks it); the version rides along.
            first = await receive()
            assert first["type"] == "notifications" and first["version"] == SERVER_VERSION

    asyncio.run(exercise())


def test_a_page_reloads_when_the_console_changes_under_it_but_keeps_unsent_work():
    """The shipped version, notifications and composer scripts preserve unsent work (version_reload.mjs)."""
    static = Path(app_module.__file__).with_name("static")
    result = subprocess.run(
        [
            os.environ["FIRESTORM_TEST_NODE"],
            str(Path(__file__).with_name("version_reload.mjs")),
            str(static / "version.js"),
            str(static / "notifications.js"),
            str(static / "composer.js"),
        ],
        capture_output=True,
        timeout=10,
        check=False,
    )
    assert result.returncode == 0, result.stderr.decode()
