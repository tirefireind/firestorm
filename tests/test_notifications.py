from __future__ import annotations

import asyncio
import json
import sqlite3
from datetime import datetime, timedelta, timezone
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path
from threading import Thread
from urllib.error import HTTPError

import pytest
from starlette.requests import Request

from firestorm import app as app_module
from firestorm.app import Runtime
from firestorm.driver.main import _config
from firestorm.driver.notifications import NotificationDelivery
from firestorm.store import Store


def _register_demo_job(store: Store) -> None:
    store.register_job("demo-job", "Demo Job", "goal:contact-light/source")
    store.register_activation(
        activation_id="buer-001", job_id="demo-job", role="mender", task_ref="span:1", tasking="Demo"
    )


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
