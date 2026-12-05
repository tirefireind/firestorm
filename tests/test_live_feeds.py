"""The console's live feeds tell a quiet feed from a dead connection: each sends a heartbeat when it
has had nothing to send for a while, so a browser that hears nothing at all knows to reconnect."""

from __future__ import annotations

import asyncio
from pathlib import Path
from types import SimpleNamespace

import pytest
from starlette.websockets import WebSocket

from firestorm import app as app_module
from firestorm.store import Store


async def _drive(handler, path: str, path_params: dict[str, str], seconds: float) -> list[dict]:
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
        "query_string": b"",
        "headers": [],
        "subprotocols": [],
    }
    await asyncio.wait_for(handler(WebSocket(scope, receive, send)), timeout=seconds + 5)
    return [app_module.json.loads(message["text"]) for message in sent if message["type"] == "websocket.send"]


@pytest.fixture
def console(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Store:
    store = Store(tmp_path / "web.sqlite3")
    store.register_job("job-a", "Job A", "tattle:job-a")
    store.register_activation(activation_id="s-1", job_id="job-a", role="mender", task_ref="span:1", tasking="task")
    monkeypatch.setattr(
        app_module,
        "runtime",
        SimpleNamespace(
            store=store,
            driver_path=None,
            session_paused=lambda *_a, **_k: False,
            planning_episodes=lambda _: [],
            driver_history=lambda *_a, **_k: None,
            task_queue=lambda *_a: None,
        ),
        raising=False,
    )
    monkeypatch.setattr(app_module, "HEARTBEAT_SECONDS", 0.3, raising=False)
    yield store
    store.db.close()


@pytest.mark.parametrize("route", ["notifications", "sessions", "job"])
def test_an_idle_feed_heartbeats(console: Store, route: str) -> None:
    handler, path, params = {
        "notifications": (app_module.notifications_websocket, "/ws/notifications", {}),
        "sessions": (app_module.websocket, "/ws/sessions/s-1", {"session_id": "s-1"}),
        "job": (app_module.job_sessions_websocket, "/ws/jobs/job-a/sessions", {"job_id": "job-a"}),
    }[route]
    frames = asyncio.run(_drive(handler, path, params, seconds=2.0))
    beats = [frame for frame in frames if frame.get("type") == "heartbeat"]
    assert len(beats) >= 2, frames
