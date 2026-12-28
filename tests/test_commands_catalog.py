"""The live composer posts to the host; only Pi-loaded commands may reach Pi's prompt RPC."""

from __future__ import annotations

import asyncio
import os
import subprocess
from pathlib import Path
from types import SimpleNamespace

import httpx
import pytest
from starlette.applications import Starlette
from starlette.routing import Route

from firestorm import app as app_module
from firestorm.bundles.personas import coordinator_actor_defaults
from firestorm.runtime.runner_client import RunnerClient
from firestorm.runtime.runner_host import RunnerHost
from firestorm.store import Store
from firestorm.watch import commands

PROJECT = {"name": "o/r", "forge": "https://forge", "clone": "ssh://forge/o/r.git", "trusted_ref": "trunk"}
OLD = {"provider": "openai", "model": "old", "thinking": "high"}


class FakePi:
    def __init__(self):
        self.state = {
            "isStreaming": False,
            "thinkingLevel": OLD["thinking"],
            "model": {"provider": OLD["provider"], "id": OLD["model"], "contextWindow": 20_000},
        }
        self.calls = []
        self.process = SimpleNamespace(returncode=None)

    async def command(self, kind, **fields):
        self.calls.append((kind, fields))
        if kind == "get_state":
            return {"success": True, "data": dict(self.state)}
        if kind == "get_session_stats":
            window = self.state["model"]["contextWindow"]
            return {"success": True, "data": {"contextUsage": {"tokens": 500, "contextWindow": window}}}
        if kind == "get_commands":
            return {
                "success": True,
                "data": {
                    "commands": [
                        {"name": "firestorm-notice", "source": "extension"},
                        {"name": "firestorm-context-notice", "source": "extension"},
                        {"name": "model", "source": "extension"},
                        {"name": "reload", "source": "extension"},
                        {"name": "bad name", "source": "extension"},
                        {"name": "not-loaded", "source": "other"},
                        {"name": "skill:triage", "source": "skill", "description": "Triage\n work", "path": "/private"},
                        {"name": "review", "source": "prompt"},
                        {"name": "inspect", "source": "extension"},
                    ]
                },
            }
        if kind == "set_model":
            if fields["modelId"] == "missing":
                return {"success": False, "error": "Model not found: openai/missing"}
            if fields["modelId"] == "ignored":
                return {"success": True}  # ACK without changing live state must not pass verification.
            self.state.update(
                model={"provider": fields["provider"], "id": fields["modelId"], "contextWindow": 80_000},
                thinkingLevel="medium",
            )  # Pi can apply a per-model default.
            return {"success": True, "data": self.state["model"]}
        elif kind == "set_thinking_level":
            self.state["thinkingLevel"] = "high" if fields["level"] == "max" else fields["level"]
        elif kind == "prompt":
            assert fields["message"].split()[0] in ("/skill:triage", "/review", "/inspect")
            return {"success": True, "data": {"disposition": "handled"}}
        else:
            assert kind == "compact", (kind, fields)
        return {"success": True}


def _api():
    paths = {
        "/api/commands",
        "/api/sessions/{session_id}/messages",
        "/api/sessions/{session_id}/context-usage",
        "/api/agents",
    }
    return Starlette(
        routes=[route for route in app_module.app.routes if isinstance(route, Route) and route.path in paths]
    )


@pytest.mark.parametrize(
    ("role", "status", "goal", "diagnostic"),
    [
        ("implementer", "running", "A goal", "only available on a prime with a goal"),
        ("unrecognized", "running", "A goal", "only available on a prime with a goal"),
        ("supervisor", "archived", "A goal", "This command needs a live session"),
        ("supervisor", "unknown", "A goal", "This command needs a live session"),
        ("supervisor", "running", None, "only available on a prime with a goal"),
    ],
)
def test_console_does_not_advertise_or_execute_ineligible_goal_edits(
    tmp_path, monkeypatch, role, status, goal, diagnostic
):
    monkeypatch.setenv("FIRESTORM_STATE", str(tmp_path / "state.sqlite3"))
    monkeypatch.setattr(app_module, "job_goal", lambda _store, _job: goal)
    runtime = app_module.Runtime()
    monkeypatch.setattr(runtime, "runner_client", lambda _: None)
    session = {"id": "head", "job_id": "job", "session_class": role, "status": status}

    async def exercise():
        assert {item["name"] for item in await runtime.commands(session)}.isdisjoint({"/goal", "/subgoal"})
        for name in ("/goal", "/subgoal"):
            with pytest.raises(ValueError, match=diagnostic):
                await runtime._run_slash(session, name, "Edit", f"{name} Edit", "key")

    try:
        asyncio.run(exercise())
    finally:
        runtime.store.db.close()


@pytest.mark.parametrize("prime", [False, True])
def test_composer_messages_dispatch_slash_commands_without_user_turns(tmp_path, monkeypatch, prime):
    async def exercise():
        monkeypatch.setenv("FIRESTORM_STATE", str(tmp_path / "state.sqlite3"))
        runtime = app_module.Runtime()
        monkeypatch.setattr(app_module, "runtime", runtime, raising=False)
        job = "sv-slash" if prime else "conv-slash"
        if prime:
            commands.create_supervisor(
                runtime.store, name="slash", title="Slash", goal="Original goal", project=PROJECT, chat_model=OLD
            )
        else:
            options = commands._supervisor_options(
                job_id=job,
                title="Slash",
                goal="Original task",
                project=PROJECT,
                minions=[],
                readable=[],
                interactive=True,
                chat_model=OLD,
            )
            runtime.store.register_conversation_config(
                job, "Slash", "implementer", options=options, defaults=coordinator_actor_defaults()
            )
        sid = "slash-head"
        runtime.store.register_activation(
            activation_id=sid,
            job_id=job,
            role="supervisor" if prime else "implementer",
            task_ref=f"goal:{job}",
            tasking="Slash",
        )
        runtime.runner_root = tmp_path
        root = tmp_path / sid
        host = RunnerHost(
            activation_id=sid,
            cwd=tmp_path,
            session_dir=root / "pi",
            journal_path=root / "events.jsonl",
            control_socket=root / "control.sock",
            events_socket=root / "events.sock",
        )
        pi = host.rpc = FakePi()
        host._phase = "running"
        host._summary["agent_phase"] = "idle"
        monkeypatch.setattr(runtime, "runner_client", lambda _: RunnerClient(host.control_socket, host.events_socket))
        base = f"/api/sessions/{sid}"
        async with (
            await asyncio.start_unix_server(host._control_client, path=host.control_socket),
            httpx.AsyncClient(transport=httpx.ASGITransport(app=_api()), base_url="http://test") as client,
        ):
            n = 0

            async def send(message, status=200, **fields):
                nonlocal n
                n += 1
                response = await client.post(
                    f"{base}/messages", json={"message": message, "idempotency_key": f"key-{n}", **fields}
                )
                assert response.status_code == status, response.text
                return response.json()

            assert (await client.get("/api/commands")).json() == []
            assert (await client.post("/api/agents", json={"task": "/model openai/new"})).status_code == 409
            catalog = (await client.get(f"/api/commands?session_id={sid}")).json()
            names = {entry["name"] for entry in catalog}
            assert names == {
                "/model",
                "/compact",
                "/reload",
                "/status",
                "/help",
                "/review",
                "/inspect",
                "/skill:triage",
            } | ({"/goal", "/subgoal"} if prime else set())
            assert {item["name"]: item for item in catalog}["/skill:triage"] == {
                "name": "/skill:triage",
                "insert": "/skill:triage ",
                "kind": "skill",
                "description": "Triage work",
            }
            assert (await send("/help"))["commands"] == catalog
            assert "slash-head" in (await send("/status"))["feedback"]
            assert (await send("/reload extra", 409))["error"] == "Usage: /reload"
            assert "Start a separate conversation" in (await send("/clear", 409))["error"]
            for name in (
                "/not-loaded",
                "/firestorm-notice something",
                "/firestorm-context-notice {}",
                "/skill:unknown",
            ):
                assert (await send(name, 409))["error"]
            assert "Remove attachments" in (await send("/model openai/new", 409, attachments=[{}]))["error"]
            assert "Usage:" in (await send("/model"))["feedback"]
            assert (await send("/model"))["chat_model"] == OLD
            invalid = await send("/model openai/new banana", 409)
            assert "Usage:" in invalid["error"] and invalid["chat_model"] == OLD
            pi.state["isStreaming"] = True
            assert "idle" in (await send("/model openai/new", 409))["error"]
            assert "idle" in (await send("/compact", 409))["error"]
            pi.state["isStreaming"] = False
            assert not any(
                kind in {"set_model", "set_thinking_level", "prompt", "steer", "compact"} for kind, _ in pi.calls
            )
            assert "Model not found" in (await send("/model openai/missing", 409))["error"]
            assert "did not confirm" in (await send("/model openai/ignored", 409))["error"]
            assert (await send("/compact"))["feedback"] == "Pi compacted the session context."
            assert "openai/new (high effort)" in (await send(" /model openai/new "))["feedback"]
            assert (await send("/model openai/new max", 409))["chat_model"]["thinking"] == "high"
            result = await send("/model openai/new low")
            choice = {"provider": "openai", "model": "new", "thinking": "low"}
            assert result["chat_model"] == choice and result["status"] == "handled"
            assert commands.job_settings(runtime.store, job).chat_model == choice
            assert (await RunnerClient(host.control_socket, host.events_socket).snapshot())["chat_model"] == choice
            usage = (await client.get(f"{base}/context-usage")).json()
            assert usage["chat_model"] == choice and usage["context_usage"]["context_window"] == 80_000
            assert [(c, fields.get("level")) for c, fields in pi.calls if c == "set_thinking_level"] == [
                ("set_thinking_level", level) for level in ("high", "max", "low")
            ]
            if prime:
                assert (await send("/subgoal Test slash commands"))["subgoals"] == ["Test slash commands"]
                assert (await send("/subgoal list"))["subgoals"] == ["Test slash commands"]
                assert "Usage:" in (await send("/subgoal clear extra", 409))["error"]
                assert (await send("/subgoal remove 1"))["subgoals"] == []
                assert (await send("/goal Ship the fix"))["status"] == "handled"
                assert commands.job_goal(runtime.store, job) == "Ship the fix"
            else:
                assert "only available on a prime" in (await send("/goal Ship the fix", 409))["error"]
            assert not any(kind in {"prompt", "steer"} for kind, _ in pi.calls)
            assert not any(event.get("role") == "user" for event in host.journal.iter_after(0))
            # An old queued invocation cannot bypass dispatch on a new runner.
            with pytest.raises(ValueError, match="no prompt was sent"):
                await host.send_message({"command_id": "stale-queue", "message": "/model openai/missing"})
            for text in ("/inspect", "/review this", "/skill:triage next"):
                assert "Pi handled" in (await send(text))["feedback"]
            assert [fields["message"] for kind, fields in pi.calls if kind == "prompt"] == [
                "/inspect",
                "/review this",
                "/skill:triage next",
            ]

        for record in host.journal.iter_after(0):
            runtime.store.append_runner_event(sid, record)
        runtime.store.db.close()
        reopened = Store(tmp_path / "state.sqlite3")
        try:
            assert reopened.latest_chat_model(sid) == choice
            assert commands.job_settings(reopened, job).chat_model == choice
        finally:
            reopened.db.close()

    asyncio.run(exercise())


def test_composer_keyboard_behavior_under_node() -> None:
    assets = Path(__file__).parent
    subprocess.run([os.environ["FIRESTORM_TEST_NODE"], "--test", str(assets / "slash_complete.mjs")], check=True)
