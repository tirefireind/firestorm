"""The console's live feeds tell a quiet feed from a dead connection: each sends a heartbeat when it
has had nothing to send for a while, so a browser that hears nothing at all knows to reconnect."""

from __future__ import annotations

import asyncio
from pathlib import Path
from types import SimpleNamespace

import pytest
from job_fixtures import add_job
from starlette.websockets import WebSocket

from firestorm import app as app_module
from firestorm.store import Store


async def _drive(handler, path: str, path_params: dict[str, str], seconds: float, query: bytes = b"") -> list[dict]:
    """Run one feed handler against a client that connects, listens for `seconds`, then leaves."""
    sent: list[dict] = []
    leaves_at: float | None = None

    async def receive() -> dict:
        # The handler gives up on a pending receive every half second; the client leaves on schedule.
        nonlocal leaves_at
        loop = asyncio.get_running_loop()
        if leaves_at is None:
            leaves_at = loop.time() + seconds
            return {"type": "websocket.connect"}
        await asyncio.sleep(max(0.0, leaves_at - loop.time()))
        return {"type": "websocket.disconnect", "code": 1000}

    async def send(message: dict) -> None:
        sent.append(message)

    scope = {
        "type": "websocket",
        "path": path,
        "path_params": path_params,
        "query_string": query,
        "headers": [],
        "subprotocols": [],
    }
    await asyncio.wait_for(handler(WebSocket(scope, receive, send)), timeout=seconds + 5)
    return [app_module.json.loads(message["text"]) for message in sent if message["type"] == "websocket.send"]


@pytest.fixture
def console(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Store:
    store = Store(tmp_path / "web.sqlite3")
    add_job(store, "job-a", "Job A", "tattle:job-a")
    store.register_activation(activation_id="s-1", job_id="job-a", role="mender", task_ref="span:1", tasking="task")
    monkeypatch.setattr(
        app_module,
        "runtime",
        SimpleNamespace(
            store=store,
            driver_path=None,
            notification_wakes=set(),
            session_paused=lambda *_a, **_k: False,
            planning_episodes=lambda _: [],
            task_queue=lambda *_a: None,
        ),
        raising=False,
    )
    monkeypatch.setattr(app_module, "HEARTBEAT_SECONDS", 0.3, raising=False)
    yield store
    store.db.close()


def test_runner_tail_projects_activity_without_writing_an_event(console: Store) -> None:
    def activity():
        return console.session_activity("s-1", "running", include_since=False)["phase"]

    async def tail(after, *, activity: bool):
        assert after == 0 and activity is True
        yield {"type": "turn_start", "activation_id": "s-1", "sequence": 1}
        yield {"type": "runner_activity", "after_sequence": 1, "activity": {"phase": "thinking", "label": "Thinking"}}
        assert console.session_activity("s-1", "running")["phase"] == "thinking"
        assert console.console_session("s-1")["runner_cursor"] == 1
        assert [event["type"] for event in console.events("s-1")] == ["turn_start"]
        yield {"type": "agent_settled", "activation_id": "s-1", "sequence": 2}
        assert console.session_activity("s-1", "running")["phase"] == "idle"
        raise asyncio.CancelledError

    with pytest.raises(asyncio.CancelledError):
        asyncio.run(app_module.Runtime._tail_runner(app_module.runtime, "s-1", SimpleNamespace(tail=tail)))
    assert activity() == "idle"


@pytest.mark.parametrize("route", ["notifications", "sidebar", "sessions", "job"])
def test_an_idle_feed_heartbeats(console: Store, route: str) -> None:
    handler, path, params = {
        "notifications": (app_module.notifications_websocket, "/ws/notifications", {}),
        "sidebar": (app_module.notifications_websocket, "/ws/notifications", {}),
        "sessions": (app_module.websocket, "/ws/sessions/s-1", {"session_id": "s-1"}),
        "job": (app_module.job_sessions_websocket, "/ws/jobs/job-a/sessions", {"job_id": "job-a"}),
    }[route]
    frames = asyncio.run(_drive(handler, path, params, seconds=2.0, query=b"sidebar=1" if route == "sidebar" else b""))
    beats = [frame for frame in frames if frame.get("type") == "heartbeat"]
    assert len(beats) >= 2, frames
    assert sum(frame["type"] == "sidebar_changed" for frame in frames) == int(route == "sidebar")


def test_sidebar_feed_invalidates_only_on_sidebar_changes(console: Store, tmp_path: Path) -> None:
    # A separate connection stands in for the dispatcher; no in-process creation callback is needed.
    writer = Store(tmp_path / "web.sqlite3")

    def emit(kind, **body):
        writer.append("s-2", "job-b", kind, {"type": kind, **body})

    changes = [
        (True, lambda: add_job(writer, "job-b", "New storm", "goal:o/r")),
        (
            True,
            lambda: writer.register_activation(
                activation_id="s-2", job_id="job-b", role="supervisor", task_ref="goal:job-b", tasking="New storm"
            ),
        ),
        (True, lambda: emit("runner_ready")),
        (True, lambda: emit("agent_start")),
        (True, lambda: emit("turn_start")),
        (True, lambda: emit("message_update", assistantMessageEvent={"type": "thinking_delta"})),
        (False, lambda: emit("message_update", assistantMessageEvent={"type": "thinking_delta", "delta": "more"})),
        (True, lambda: emit("tool_execution_start", toolName="bash")),
        (False, lambda: emit("tool_execution_update", toolName="bash")),
        (True, lambda: emit("agent_settled")),
        (False, lambda: emit("message_end", message={"role": "user"})),
        (True, lambda: writer.set_session_status("s-2", "archived")),
        (True, lambda: writer.set_job_title("job-b", "Retitled storm")),
        (False, lambda: writer.set_job_title("job-b", "  Retitled   storm  ")),
        (True, lambda: writer.set_job_state("job-b", "paused")),
        (False, lambda: writer.set_job_state("job-b", "paused")),
    ]
    frames: list[str] = []
    scope = {
        "type": "websocket",
        "path": "/ws/notifications",
        "query_string": b"sidebar=1",
        "headers": [],
        "subprotocols": [],
    }

    async def send(message: dict) -> None:
        if message["type"] == "websocket.send":
            frames.append(app_module.json.loads(message["text"])["type"])

    async def run() -> None:
        steps = iter(changes)
        expected = 1
        connected = False

        async def receive() -> dict:
            nonlocal connected, expected
            if not connected:
                connected = True
                return {"type": "websocket.connect"}
            assert frames.count("sidebar_changed") == expected, frames
            step = next(steps, None)
            if step is None:
                return {"type": "websocket.disconnect", "code": 1000}
            changed, mutate = step
            mutate()
            expected += changed
            return {"type": "websocket.receive", "text": ""}

        await asyncio.wait_for(app_module.notifications_websocket(WebSocket(scope, receive, send)), timeout=5)

    try:
        asyncio.run(run())
    finally:
        writer.db.close()
    assert frames.count("notifications") == 1
