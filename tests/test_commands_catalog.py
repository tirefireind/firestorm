"""Slash catalogs are scoped to registered projects and live sessions."""

from __future__ import annotations

import asyncio
import os
import subprocess
from pathlib import Path
from types import SimpleNamespace

import pytest
from starlette.applications import Starlette
from starlette.routing import Route
from starlette.testclient import TestClient

from firestorm import app as app_module
from firestorm.runtime.runner_client import RunnerClient
from firestorm.runtime.runner_host import RunnerHost
from firestorm.store import Store


def _file(root: Path, dirname: str, content: bytes) -> Path:
    path = root / dirname / "SKILL.md"
    path.parent.mkdir(parents=True)
    path.write_bytes(content)
    return path


def _checkout(root: Path, name: str) -> Path:
    root.mkdir()
    subprocess.run(["git", "init", "-q", "-b", "trunk"], cwd=root, check=True)
    subprocess.run(["git", "remote", "add", "origin", f"https://example.test/owner/{name}.git"], cwd=root, check=True)
    return root


def _by_name(response):
    assert response.status_code == 200, response.text
    assert response.headers["cache-control"] == "no-store"
    commands = response.json()
    assert len({item["name"] for item in commands}) == len(commands)
    for item in commands:
        assert set(item) == {"name", "insert", "kind", "description"}
        assert item["insert"] == item["name"] + " "
        assert item["kind"] in {"command", "skill"}
    return {item["name"]: item for item in commands}


@pytest.fixture
def console(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    home = tmp_path / "home"
    monkeypatch.setenv("HOME", str(home))
    store = Store(tmp_path / "state.sqlite3")
    runtime = SimpleNamespace(store=store, runner_client=lambda _: None)
    monkeypatch.setattr(app_module, "runtime", runtime, raising=False)
    route = next(route for route in app_module.app.routes if isinstance(route, Route) and route.path == "/api/commands")
    try:
        with TestClient(Starlette(routes=[route])) as client:
            yield client, runtime, home
    finally:
        store.db.close()


def test_catalog_scopes_project_and_global_skills_and_only_parses_bounded_metadata(console, tmp_path: Path) -> None:
    client, runtime, home = console
    alpha = _checkout(tmp_path / "alpha", "alpha")
    beta = _checkout(tmp_path / "beta", "beta")
    for path in (alpha, beta):
        runtime.store.add_project(path=str(path))
    claude = alpha / ".claude/skills"
    _file(
        claude,
        "different-folder",
        b"\xef\xbb\xbf---\r\nname: triage\r\ndescription: >-\r\n  Fix bugs: with YAML\r\n  safely.\r\n---\r\nThis body is not a catalog entry.\xff",
    )
    _file(alpha / ".pi/skills", "local", b"---\nname: local\ndescription: 'Project Pi skill'\n---\n")
    _file(beta / ".claude/skills", "beta", b"---\nname: beta\ndescription: Beta only\n---\n")
    global_skills = home / ".pi/agent/skills"
    _file(global_skills, "triage", b"---\nname: triage\ndescription: Global fallback\n---\n")
    hidden = _file(tmp_path, "outside", b"---\nname: outside\ndescription: Not in the catalog\n---\n")
    (claude / "symlink-file").mkdir()
    (claude / "symlink-file/SKILL.md").symlink_to(hidden)
    (claude / "symlink-dir").symlink_to(hidden.parent, target_is_directory=True)
    (beta / ".pi").symlink_to(alpha / ".pi", target_is_directory=True)
    (claude / "pipe").mkdir()
    os.mkfifo(claude / "pipe/SKILL.md")
    for i, content in enumerate(
        (
            b"No frontmatter here\n",
            b"---\nname: invalid\ndescription: [broken\n---\n",
            b"---\nname: invalid\ndescription: [not, scalar]\n---\n",
            b"---\nname: bad name\ndescription: Unsafe name\n---\n",
            b"---\nname: missing-desc\n---\n",
            b"---\nname: unclosed\ndescription: Never closed\n",
            b"---\nname: huge\ndescription: " + b"x" * 8192 + b"\n---\n",
            b"---\nname: invalid\ndescription: \xff\n---\n",
            b"---\nname: unsafe\ndescription: !!python/object:builtins.object {}\n---\n",
        )
    ):
        _file(claude, f"broken-{i}", content)

    catalog = _by_name(client.get("/api/commands", params={"project": "owner/alpha"}))
    builtins = {"/compact", "/clear", "/model", "/status", "/help"}
    assert catalog.keys() == builtins | {"/skill:local", "/skill:triage"}
    assert all(catalog[name]["kind"] == "command" for name in builtins)
    assert catalog["/skill:triage"] == {
        "name": "/skill:triage",
        "insert": "/skill:triage ",
        "kind": "skill",
        "description": "Fix bugs: with YAML safely.",
    }
    second = _by_name(client.get("/api/commands", params={"project": "owner/beta"}))
    assert second.keys() == builtins | {"/skill:beta", "/skill:triage"}
    assert second["/skill:triage"]["description"] == "Global fallback"
    assert _by_name(client.get("/api/commands")).keys() == builtins | {"/skill:triage"}
    assert client.get("/api/commands", params={"project": str(tmp_path)}).status_code == 404
    assert client.get("/api/commands?session_id=unknown").status_code == 404
    assert client.get("/api/commands?project=owner/alpha&session_id=unknown").status_code == 400


def test_session_catalog_adds_prime_and_runner_commands_and_falls_back_if_disconnected(console, tmp_path: Path) -> None:
    client, runtime, _ = console
    path = _checkout(tmp_path / "alpha", "alpha")
    _file(path / ".pi/skills", "local", b"---\nname: local\ndescription: From the checkout\n---\n")
    project = runtime.store.add_project(path=str(path))
    runtime.store.register_job("sv-catalog", "Catalog", "goal:sv-catalog", project=project)
    for role, session in (("supervisor", "prime-live"), ("implementer", "worker-live")):
        runtime.store.register_activation(
            activation_id=session, job_id="sv-catalog", role=role, task_ref="goal:sv-catalog", tasking="Catalog"
        )

    async def commands():
        return [{"name": "/review", "insert": "/review ", "description": "Runner extension", "kind": "command"}]

    runtime.runner_client = lambda session: SimpleNamespace(commands=commands) if session == "prime-live" else None
    prime_url = "/api/commands?session_id=prime-live"
    catalog = _by_name(client.get(prime_url))
    assert {"/goal", "/subgoal", "/review", "/skill:local"} <= catalog.keys()
    worker = _by_name(client.get("/api/commands?session_id=worker-live"))
    assert "/skill:local" in worker
    assert worker.keys().isdisjoint({"/goal", "/subgoal", "/review"})

    async def disconnected():
        raise ConnectionError("old runner disconnected")

    runtime.runner_client = lambda _: SimpleNamespace(commands=disconnected)
    assert _by_name(client.get(prime_url)).keys() == catalog.keys() - {"/review"}


def test_runner_control_catalog_only_returns_public_completion_fields(tmp_path: Path) -> None:
    async def exercise() -> None:
        host = RunnerHost(
            activation_id="catalog",
            cwd=tmp_path,
            session_dir=tmp_path / "pi",
            journal_path=tmp_path / "journal.jsonl",
            control_socket=tmp_path / "control.sock",
            events_socket=tmp_path / "events.sock",
        )

        async def command(kind):
            assert kind == "get_commands"
            return {
                "success": True,
                "data": {
                    "commands": [
                        {"name": "firestorm-notice", "source": "extension"},
                        {
                            "name": "skill:runner",
                            "source": "skill",
                            "description": "Runner\n skill",
                            "sourceInfo": {"path": "/private"},
                        },
                        {"name": "review", "source": "prompt"},
                        {"name": "bad name", "description": "Invalid"},
                    ]
                },
            }

        host.rpc = SimpleNamespace(command=command)
        async with await asyncio.start_unix_server(host._control_client, path=host.control_socket):
            assert await RunnerClient(host.control_socket, host.events_socket).commands() == [
                {"name": "/skill:runner", "insert": "/skill:runner ", "kind": "skill", "description": "Runner skill"},
                {"name": "/review", "insert": "/review ", "kind": "command", "description": ""},
            ]

    asyncio.run(exercise())


def test_composer_keyboard_behavior_under_node() -> None:
    assets = Path(__file__).parent
    subprocess.run([os.environ["FIRESTORM_TEST_NODE"], "--test", str(assets / "slash_complete.mjs")], check=True)
