"""Opt-in integration of the system Pi, bubblewrap, and a stub HTTP provider."""

from __future__ import annotations

import asyncio
import json
import shutil
import subprocess
import tempfile
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

import pytest
from job_fixtures import add_job
from phase_handoff_fixture import events, git_checkout, handoff_host, initial

from firestorm.runtime.handoff import PhaseHandoff
from firestorm.runtime.runner_client import RunnerClient
from firestorm.session_transcript import native_slices
from firestorm.store import Store


@pytest.mark.parametrize("mode", ["plan", "first_write"])
def test_live_pi_rpc_handoff_and_accounting(tmp_path, monkeypatch, mode):
    if not Path("/usr/bin/pi").is_file() or not shutil.which("bwrap"):
        pytest.fail("this opt-in check requires system Pi and bubblewrap")
    probe = subprocess.run(
        ["bwrap", "--unshare-pid", "--ro-bind", "/", "/", "--", "/usr/bin/true"], capture_output=True, check=False
    )
    if probe.returncode:
        pytest.fail("this opt-in check requires bubblewrap namespaces")
    checkout, common = git_checkout(tmp_path)
    home = tmp_path / "home"
    monkeypatch.setattr(Path, "home", lambda: home)
    config = home / ".pi/agent"
    config.mkdir(parents=True)
    (config / "auth.json").write_text(
        json.dumps({provider: {"type": "api_key", "key": "test-token"} for provider in ("test-primary", "test-target")})
    )
    private = subprocess.check_output(
        ["git", "-C", str(checkout), "rev-parse", "--absolute-git-dir"], text=True
    ).strip()
    calls = []
    if mode == "plan":
        primary = [
            (
                "bash",
                {
                    "command": f'set -e; test "$PWD" = {checkout}; test "$GIT_OPTIONAL_LOCKS" = 0; '
                    f"git status --porcelain; ! touch forbidden; ! touch {common}/forbidden; "
                    f"! touch {private}/forbidden; touch /tmp/probe; echo READONLY_OK"
                },
            ),
            (None, "PLAN_OK"),
        ]
    else:
        primary = [("read", {"path": "notes"}), ("write", {"path": "first", "content": "written once"})]
    target = [("write", {"path": "done", "content": "phase 2 was writable"}), (None, "EXECUTOR_OK")]
    plan = mode == "plan"
    spec = PhaseHandoff(
        mode,
        "test-target",
        "executor",
        "off",
        "Continue from the prior phase.",
        "Clean launch task" if plan else None,
        ("bash",) if plan else None,
        plan,
    )

    class Provider(BaseHTTPRequestHandler):
        def do_POST(self):
            call = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
            is_primary = self.path == "/test-primary/chat/completions"
            index = sum(path == self.path for path, _ in calls)
            calls.append((self.path, call))
            steps = primary if is_primary else target
            tool, args = steps[index] if index < len(steps) else (None, "UNEXPECTED_EXTRA_TURN")
            if tool is None:
                delta, reason = {"content": args}, "stop"
            else:
                delta, reason = (
                    {
                        "tool_calls": [
                            {
                                "index": 0,
                                "id": f"call_{len(calls)}",
                                "type": "function",
                                "function": {"name": tool, "arguments": json.dumps(args)},
                            }
                        ]
                    },
                    "tool_calls",
                )
            packet = {
                "id": f"reply-{len(calls)}",
                "object": "chat.completion.chunk",
                "created": 1,
                "model": call["model"],
                "choices": [{"index": 0, "delta": {"role": "assistant", **delta}, "finish_reason": reason}],
                "usage": {"prompt_tokens": 12, "completion_tokens": 3, "total_tokens": 15},
            }
            self.send_response(200)
            self.send_header("Content-Type", "text/event-stream")
            self.end_headers()
            self.wfile.write(f"data: {json.dumps(packet)}\n\ndata: [DONE]\n\n".encode())

        def log_message(self, *_args):
            pass

    async def verify(root):
        host = handoff_host(root, checkout, spec)
        try:
            await host.start()
            assert (await initial(host))["status"] == "accepted"
            async with asyncio.timeout(15), host._event_condition:
                await host._event_condition.wait_for(
                    lambda: host._stop_event.is_set() or host.driver_summary()["agent_phase"] == "settled"
                )
            assert not host._stop_event.is_set(), events(host)
            live = await RunnerClient(host.control_socket, host.events_socket).live_transcript()
            assert live["ok"] and live["path"] == host.snapshot()["pi_session_file"]
        finally:
            await host.close()
        receipts = events(host)
        assert [event["type"] for event in receipts if event["type"].startswith("phase_handoff_")] == [
            "phase_handoff_started",
            "phase_handoff_completed",
        ], events
        assert sum(event["type"] == "agent_settled" for event in receipts) == 1
        assert [event["causal_command_id"] for event in receipts if event["type"] == "agent_start"] == [
            "initial:phase"
        ] * 2
        ready = [event for event in receipts if event["type"] == "runner_ready"]
        assert len(ready) == 2
        first, second = [Path(event["transcript"]["path"]) for event in ready]
        headers = [json.loads(path.read_bytes().splitlines()[0]) for path in (first, second)]
        assert [header["cwd"] for header in headers] == [str(checkout)] * 2
        assert headers[0]["id"] != headers[1]["id"] == host.snapshot()["pi_session_id"]
        assert host.snapshot()["pi_session_file"] == str(second) and second.is_file()
        store = Store(root / "web.sqlite3")
        try:
            add_job(store, "demo-job", "Demo Job", "goal:test/demo")
            store.register_activation(
                activation_id="phase", job_id="demo-job", role="mender", task_ref="demo", tasking="Demo"
            )
            for event in receipts:
                store.append_runner_event("phase", event)
            assert store.pi_session_identity("phase") == headers[1]["id"]
            slices = native_slices(store, ["phase"])
            assert [item.path for item in slices] == [str(second), str(first)]
            assert slices[0].start_offset == ready[1]["transcript"]["start_offset"] > 0
            assert slices[1].end_offset > 0
            records = store.uq.model_calls_for_activation(activation_id="phase").fetchall()
            assert sorted((item.provider, item.model) for item in records) == [
                ("test-primary", "primary"),
                ("test-primary", "primary"),
                ("test-target", "executor"),
                ("test-target", "executor"),
            ]  # Copied prefix is replay context, not a second round of model usage.
        finally:
            store.db.close()

    with ThreadingHTTPServer(("127.0.0.1", 0), Provider) as server:
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        (config / "models.json").write_text(
            json.dumps(
                {
                    "providers": {
                        provider: {
                            "api": "openai-completions",
                            "baseUrl": f"http://127.0.0.1:{server.server_port}/{provider}",
                            "models": [{"id": model, "name": model}],
                        }
                        for provider, model in [("test-primary", "primary"), ("test-target", "executor")]
                    }
                }
            )
        )
        try:
            with tempfile.TemporaryDirectory(prefix="phase-live-") as root:
                asyncio.run(verify(Path(root)))
        finally:
            server.shutdown()
            thread.join()
    assert [call["model"] for _, call in calls] == ["primary", "primary", "executor", "executor"]
    assert (checkout / "done").read_text() == "phase 2 was writable"
    messages = str(calls[2][1]["messages"])
    assert "Continue from the prior phase." in messages
    if plan:
        assert {tool["function"]["name"] for tool in calls[0][1]["tools"]} == {"bash"}
        assert "READONLY_OK" in str(calls[1][1]["messages"])
        assert "PLAN_OK" in messages and "Clean launch task" in messages and "Phase 1 opening" not in messages
        assert not any((path / "forbidden").exists() for path in (checkout, common, Path(private)))
    else:
        assert (checkout / "first").read_text() == "written once"
        assert "written once" in messages and "Look here" in messages
