from __future__ import annotations

import asyncio
import base64
import fcntl
import hashlib
import json
import os
import re
import shlex
import shutil
import signal
import socket
import subprocess
import sys
import time
from datetime import UTC, datetime
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest
from job_fixtures import add_job
from libtmux.exc import LibTmuxException
from starlette.requests import Request

import firestorm.app as app_module
import firestorm.runtime.pi_rpc as pi_rpc_module
import firestorm.runtime.runner_host as runner_host_module
from firestorm import storms
from firestorm.app import Runtime
from firestorm.commands_catalog import runner_commands
from firestorm.driver import main as dispatch
from firestorm.driver.scheduler import DispatchStore
from firestorm.runtime import activation as activation_module
from firestorm.runtime import control_sandbox, runner_main
from firestorm.runtime.activation import ActivationManager
from firestorm.runtime.attachments import INLINE_TEXT_BYTES, decode_text
from firestorm.runtime.boot_identity import current_boot_id
from firestorm.runtime.control_sandbox import prepare_control_sandbox
from firestorm.runtime.journal import EventJournal, runner_journal_path
from firestorm.runtime.live_transcript import LIVE_BYTES, LIVE_FRAMES, LiveTranscript
from firestorm.runtime.paths import CHECKOUT_PIN, control_cwd, write_checkout_pin
from firestorm.runtime.pi_credentials import ABSENT, CredentialCache, auth_path
from firestorm.runtime.pi_resources import HeadPiResources, SkillBinding, head_pi_resources, stage_head_pi_resources
from firestorm.runtime.pi_rpc import CommandExpired, PiRpcProcess
from firestorm.runtime.runner_client import DriverClient, RunnerClient, RunnerSuspended, RunnerUnsupported
from firestorm.runtime.runner_host import RunnerHost, _queue_entries, _queued_prompts, run_host
from firestorm.runtime.suspension import suspension_clock
from firestorm.runtime.tmux_sessions import TmuxActivation, TmuxSessionManager
from firestorm.store import Store
from firestorm.watch import duty_records

FAKE_PI = Path(__file__).with_name("fake_pi.py")


def _register_demo_job(store: Store, *, role: str = "mender") -> None:
    add_job(store, "demo-job", "Demo Job", "goal:contact-light/source")
    store.register_activation(
        activation_id="buer-001", job_id="demo-job", role=role, task_ref="span:1", tasking="Demo"
    )


def test_dispatch_client_exposes_no_owner_transcript_or_chat_methods() -> None:
    client = DriverClient(Path("/instance/driver.sock"))
    assert all(
        not hasattr(client, name) for name in ("tail", "snapshot", "send_message", "events_socket", "control_socket")
    )


def test_long_socket_path_fails_before_runner_birth_or_pi_launch(tmp_path: Path) -> None:
    root = tmp_path / ("long-activation-path-" + "x" * 90)
    host = RunnerHost(
        activation_id="path-too-long",
        cwd=tmp_path,
        session_dir=tmp_path / "session",
        journal_path=tmp_path / "events.jsonl",
        control_socket=root / "control.sock",
        events_socket=root / "events.sock",
    )
    with pytest.raises(ValueError, match="Unix socket path exceeds"):
        asyncio.run(host.start())
    assert host.journal.sequence == 0
    assert not (root / "birth.json").exists()


def test_journal_truncates_only_an_incomplete_final_record(tmp_path: Path) -> None:
    path = tmp_path / "activation" / "events.jsonl"
    journal = EventJournal(path, "activation")
    journal.append({"type": "agent_start"}, durable=True)
    with path.open("ab") as stream:
        stream.write(b'{"activation_id":"activation","sequence":2')
    recovered = EventJournal(path, "activation")
    assert recovered.sequence == 1
    assert recovered.read_after(0)[0]["type"] == "agent_start"


def test_model_error_summary_survives_runner_journal_reopen_without_transcript(tmp_path: Path) -> None:
    async def exercise() -> None:
        root = tmp_path / "runner"
        options = dict(
            activation_id="mender-a",
            cwd=tmp_path,
            session_dir=root / "pi-session",
            journal_path=root / "events.jsonl",
            control_socket=root / "control.sock",
            events_socket=root / "events.sock",
        )
        host = RunnerHost(**options)
        await host._on_pi_event(
            {
                "type": "message_end",
                "message": {
                    "role": "assistant",
                    "stopReason": "error",
                    "content": [],
                    "errorMessage": "secret provider detail",
                },
            }
        )
        await host._on_pi_event({"type": "agent_settled"})
        summary = host.driver_summary()
        assert summary["model_error"] is True and type(summary["model_error_sequence"]) is int
        assert "secret provider detail" not in str(summary)
        recovered = RunnerHost(**options)
        assert recovered.driver_summary()["model_error_sequence"] == summary["model_error_sequence"]
        assert recovered.driver_summary()["model_error"] is True
        await host._on_pi_event(
            {
                "type": "message_end",
                "message": {
                    "role": "assistant",
                    "stopReason": "stop",
                    "content": [{"type": "text", "text": "recovered"}],
                },
            }
        )
        assert host.driver_summary()["model_error"] is False
        assert RunnerHost(**options).driver_summary()["model_error"] is False

    asyncio.run(exercise())


@pytest.mark.parametrize("journal", ["events.jsonl", "lifecycle.jsonl"])
@pytest.mark.parametrize(
    ("error", "auth"),
    [
        ('OAuth refresh failed for openai (400): {"error": "invalid_grant"}', True),
        ("HTTP 401 Unauthorized", True),
        ("403", True),
        ('provider response: {"statusCode": 403}', True),
        ('{"error":{"code":403,"message":"Permission denied.","status":"PERMISSION_DENIED"}}', True),
        ("invalid_api_key", True),
        ("No API key found for openai", True),
        ("HTTP 503: upstream authentication service unavailable", False),
        ('{"error":{"code":503,"message":"Authentication service unavailable.","status":"UNAVAILABLE"}}', False),
        ("The provider rejected batch (403 entries).", False),
        ('{"error":{"message":"Expected 403 entries."},"count":403}', False),
        ("Request timed out while checking credentials", False),
        ("Context window overflow (401 tokens)", False),
        ("Malformed response", False),
    ],
)
def test_model_auth_metadata_replays_and_clears(tmp_path: Path, journal: str, error: str, auth: bool) -> None:
    async def exercise() -> None:
        credentials = tmp_path / "auth.json"
        credentials.write_text('{"OpenAI": {"key": "secret-test-credential"}}')
        options = {
            "activation_id": "chat",
            "cwd": tmp_path,
            "session_dir": tmp_path / "pi-session",
            "journal_path": tmp_path / journal,
            "control_socket": tmp_path / "control.sock",
            "events_socket": tmp_path / "events.sock",
            "credentials_path": credentials,
        }
        host = RunnerHost(**options)
        await host._on_pi_event({"type": "agent_start"})
        await host._on_pi_event({
            "type": "message_end", "message": {
                "role": "assistant", "stopReason": "error", "provider": " OpenAI ", "errorMessage": error,
            },
        })
        assert host.driver_summary()["model_error_auth"] is auth
        await host._on_pi_event({"type": "agent_settled"})
        settled = host.journal.read_after(0)[-1]
        assert (settled["model_error_provider"], settled["model_error_auth"]) == ("openai", auth)
        assert "secret-test-credential" not in options["journal_path"].read_text()
        recovered = RunnerHost(**options)
        summary = recovered.driver_summary()
        assert (summary["model_error_provider"], summary["model_error_auth"]) == ("openai", auth)
        assert error not in summary.values()
        credentials.write_text('{"OpenAI": {"key": "replacement-test-credential"}}')
        recovered._phase = "running"
        recovered._state["model"] = {"provider": "OpenAI"}
        assert bool(recovered.driver_summary().get("auth_retry_fingerprint")) is auth
        await recovered._on_pi_event({"type": "agent_start"})
        summary = recovered.driver_summary()
        assert summary["model_error_provider"] is None and not summary["model_error_auth"]
        await recovered._on_pi_event({
            "type": "message_end", "message": {"role": "assistant", "provider": "openai", "stopReason": "stop"},
        })
        await recovered._on_pi_event({"type": "agent_settled"})
        summary = RunnerHost(**options).driver_summary()
        assert summary["settled_model_error_sequence"] is None
        assert summary["model_error_provider"] is None and not summary["model_error_auth"]

    asyncio.run(exercise())


def test_unreadable_first_auth_baseline_arms_on_first_valid_read(tmp_path: Path) -> None:
    async def exercise() -> None:
        credentials = tmp_path / "auth.json"
        credentials.write_text('{"openai":')
        options = {
            "activation_id": "chat", "cwd": tmp_path, "session_dir": tmp_path / "pi-session",
            "journal_path": tmp_path / "lifecycle.jsonl", "control_socket": tmp_path / "control.sock",
            "events_socket": tmp_path / "events.sock", "credentials_path": credentials,
        }
        host = RunnerHost(**options)
        host._phase = "running"
        await host._on_pi_event({"type": "agent_start"})
        await host._on_pi_event({
            "type": "message_end", "message": {
                "role": "assistant", "provider": "openai", "stopReason": "error", "errorMessage": "invalid_api_key",
            },
        })
        await host._on_pi_event({"type": "agent_settled"})
        assert "auth_retry_fingerprint" not in host.driver_summary()

        credentials.write_text('{"openai":{"key":"first-valid"}}')
        assert "auth_retry_fingerprint" not in host.driver_summary()  # No evidence of rotation yet.
        credentials.write_text('{"openai":{"key":"rotated"}}')
        recovered = RunnerHost(**options)
        recovered._phase = "running"
        assert "auth_retry_fingerprint" in recovered.driver_summary()

        # Reopening the same journal under a different launch binding cannot
        # mistake switching files for a rotation within the configured cache.
        other = tmp_path / "other" / "auth.json"
        other.parent.mkdir()
        other.write_text('{"openai":{"key":"different-cache"}}')
        rebound = RunnerHost(**(options | {"credentials_path": other}))
        rebound._phase = "running"
        assert "auth_retry_fingerprint" not in rebound.driver_summary()
        other.write_text('{"openai":{"key":"other-rotated"}}')
        assert "auth_retry_fingerprint" in rebound.driver_summary()

    asyncio.run(exercise())


def test_credential_fingerprints_are_canonical_and_provider_local(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("HOME", str(tmp_path))
    monkeypatch.delenv("PI_CODING_AGENT_DIR", raising=False)
    assert auth_path() == tmp_path / ".pi/agent/auth.json"
    monkeypatch.setenv("PI_CODING_AGENT_DIR", str(tmp_path))
    credentials = tmp_path / "auth.json"
    assert auth_path() == credentials
    cache = CredentialCache(credentials)
    assert cache.fingerprint("openai") is None
    assert cache.settlement_baseline("openai") == ABSENT
    credentials.write_text("{}")
    assert cache.fingerprint("openai") == ABSENT
    credentials.write_text('{"openai":{"type":"api_key","key":"secret-one"},"openrouter":{"key":"secret-two"}}')
    original = cache.fingerprint("openai")
    assert re.fullmatch(r"[a-f0-9]{64}", original)
    other = cache.fingerprint("openrouter")
    credentials.write_text('{ "openrouter": {"key":"secret-three"}, "openai": {"key":"secret-one","type":"api_key"} }')
    assert cache.fingerprint("openai") == original
    assert cache.fingerprint("openrouter") != other
    credentials.write_text('{"openai":')
    assert cache.fingerprint("openai") is None
    credentials.write_text('{"openai": {"key":"secret-four"}}')
    rotated = cache.fingerprint("openai")
    assert rotated not in {None, ABSENT, original}
    assert cache.fingerprint("openrouter") == ABSENT
    assert "secret-" not in repr(vars(cache))
    credentials.unlink()
    assert cache.fingerprint("openai") is None
    assert cache.settlement_baseline("openai") == rotated


@pytest.mark.parametrize("journal", ["events.jsonl", "lifecycle.jsonl"])
@pytest.mark.parametrize("retry", ["none", "exhausted", "recovered", "aborted"])
def test_provider_error_is_terminal_only_at_pi_settlement(tmp_path: Path, journal: str, retry: str) -> None:
    async def exercise() -> None:
        options = dict(
            activation_id="chat",
            cwd=tmp_path,
            session_dir=tmp_path / "pi-session",
            journal_path=tmp_path / journal,
            control_socket=tmp_path / "control.sock",
            events_socket=tmp_path / "events.sock",
            start_idle=True,
        )
        host = RunnerHost(**options)
        host._phase = "running"
        host.rpc = SimpleNamespace(process=SimpleNamespace(returncode=None))
        # A tool has already returned. Never replay its input to recover the model call.
        await host._on_pi_event({"type": "agent_start"})
        await host._on_pi_event({"type": "tool_execution_end", "toolCallId": "done", "toolName": "bash"})
        failed = {
            "type": "message_end",
            "message": {
                "role": "assistant",
                "stopReason": "error",
                "errorMessage": "JSON error injected into SSE stream",
            },
        }
        await host._on_pi_event(failed)
        await host._on_pi_event({"type": "turn_end"})
        await host._on_pi_event({"type": "agent_end"})
        assert host.driver_summary().get("settled_model_error_sequence") is None
        if retry != "none":
            await host._on_pi_event({"type": "auto_retry_start", "attempt": 1})
            if retry != "aborted":
                await host._on_pi_event({"type": "agent_start"})
                await host._on_pi_event(
                    failed
                    if retry == "exhausted"
                    else {"type": "message_end", "message": {"role": "assistant", "stopReason": "stop"}}
                )
            await host._on_pi_event({"type": "auto_retry_end", "success": retry == "recovered"})
        await host._on_pi_event({"type": "agent_settled", "aborted": retry == "aborted"})
        events = host.journal.read_after(0)
        settled = events[-1]
        error_sequence = max(e["sequence"] for e in events if e.get("message", {}).get("stopReason") == "error")
        expected = error_sequence if retry in {"none", "exhausted"} else None
        assert settled.get("model_error_sequence") == expected
        for runner in (host, RunnerHost(**options)):
            summary = runner.driver_summary()
            assert not summary["is_streaming"]
            assert summary["settled_model_error_sequence"] == expected
        if expected is not None:
            assert host._can_compact(manual=True) and host._idle_timer is None
            with pytest.raises(RuntimeError, match="model turn failed"):
                host.request_stop_after_settled("hibernate:chat", hibernate_at=settled["sequence"])
            with pytest.raises(RuntimeError, match="did not stay idle"):
                host.request_stop_after_settled(
                    "hibernate:chat", hibernate_at=settled["sequence"] - 1, finish_handback=True,
                )
        # A new successful turn clears the failed outcome (and makes the old idle fence stale).
        await host._on_pi_event({"type": "agent_start"})
        await host._on_pi_event({"type": "message_end", "message": {"role": "assistant", "stopReason": "stop"}})
        await host._on_pi_event({"type": "agent_settled"})
        assert host.driver_summary()["settled_model_error_sequence"] is None
        assert RunnerHost(**options).driver_summary()["settled_model_error_sequence"] is None
        assert host._idle_timer is not None
        host._idle_timer.cancel()

    asyncio.run(exercise())


def test_failed_finish_handback_can_stop_without_compacting(tmp_path: Path) -> None:
    async def exercise() -> None:
        host = RunnerHost(
            activation_id="chat", cwd=tmp_path, session_dir=tmp_path / "pi-session",
            journal_path=tmp_path / "lifecycle.jsonl", control_socket=tmp_path / "control.sock",
            events_socket=tmp_path / "events.sock", start_idle=True,
        )
        host._phase = "running"
        host.rpc = SimpleNamespace(process=SimpleNamespace(returncode=None))
        await host._on_pi_event({"type": "agent_start"})
        await host._on_pi_event({"type": "message_end", "message": {"role": "assistant", "stopReason": "error"}})
        await host._on_pi_event({"type": "agent_settled"})
        summary = host.driver_summary()
        assert summary["settled_model_error_sequence"] is not None
        host._state["pendingMessageCount"] = 1
        with pytest.raises(RuntimeError, match="message has not settled"):
            host.request_stop_after_settled(
                "hibernate:chat", hibernate_at=summary["settled_sequence"], finish_handback=True,
            )
        host._state["pendingMessageCount"] = 0
        result = host.request_stop_after_settled(
            "hibernate:chat", hibernate_at=summary["settled_sequence"], finish_handback=True,
        )
        assert result["status"] == "accepted"
        assert host.driver_summary()["settled_model_error_sequence"] == summary["settled_model_error_sequence"]
        assert host.journal.read_after(0)[-1]["type"] == "runner_stop_requested"

    asyncio.run(exercise())


def test_runner_metered_budget_checkpoints_and_replays_without_double_counting(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.chdir(tmp_path)

    async def exercise() -> None:
        root = Path("r")
        settings = dict(
            activation_id="mender-budget",
            role="supervisor",
            bazel_cache_dir=Path("cache"),
            task_ref="span:1",
            task_revision=1,
            cwd=Path.cwd(),
            session_dir=root / "pi-session",
            journal_path=root / "events.jsonl",
            control_socket=root / "control.sock",
            events_socket=root / "events.sock",
            executable=str(FAKE_PI),
            budget_json='{"max_input_tokens":10,"max_output_tokens":5}',
        )
        host = RunnerHost(**settings)
        await host.start()
        try:
            client = RunnerClient(root / "control.sock", root / "events.sock")
            assert (
                await client.start_activation(
                    activation_id="mender-budget",
                    role="supervisor",
                    task_ref="span:1",
                    task_revision=None,
                    message="Repair span",
                )
            )["status"] == "accepted"
            usage = {
                "input": 4,
                "cacheRead": 3,
                "cacheWrite": 2,
                "output": 7,
                "reasoning": 3,
                "totalTokens": 16,
                "cost": {"total": 0.002},
            }
            response = {
                "type": "message_end",
                "message": {"role": "assistant", "responseId": "provider-response-1", "content": [], "usage": usage},
            }
            await host._on_pi_event(response)
            for _ in range(100):
                if host.driver_summary()["budget"]["state"] == "stopped":
                    break
                await asyncio.sleep(0.01)
            summary = host.driver_summary()
            assert summary["budget"]["state"] == "stopped"
            assert summary["budget"]["reasons"] == ["output_tokens"]
            assert summary["budget"]["overshoot"] == {"output_tokens": 2}
            assert summary["usage"] == {
                "input": 4,
                "cache_read": 3,
                "cache_write": 2,
                "output": 7,
                "reasoning": 3,
                "total_tokens": 16,
                "cost_usd": 0.002,
            }
            assert summary["outcome"] == "checkpoint"
            await host._on_pi_event(response)
            assert host.driver_summary()["usage"] == summary["usage"]
            with pytest.raises(RuntimeError, match="budget reached"):
                await host.send_message({"command_id": "owner-after-budget", "message": "Do more"})
            assert sum(event["type"] == "budget_limit_reached" for event in host.journal.iter_after(0)) == 1
        finally:
            await host.close()
        recovered = RunnerHost(**settings)
        assert recovered.driver_summary()["usage"] == summary["usage"]
        assert recovered.driver_summary()["budget"]["state"] == "stopped"

    asyncio.run(exercise())


def test_an_agent_is_named_by_firestorm_unless_it_has_a_name_and_a_name_it_takes_is_honoured(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.chdir(tmp_path)

    async def exercise() -> None:
        repo = tmp_path / "repo"
        repo.mkdir()
        subprocess.run(["git", "init", "-q", str(repo)], check=True)

        async def run(
            root: str, activation_id: str, role: str, task_ref: str, message: str | None = None, **extra
        ) -> RunnerHost:
            base = Path(root)
            host = RunnerHost(
                activation_id=activation_id,
                role=role,
                task_ref=task_ref,
                task_revision=1,
                cwd=repo,
                **extra,
                session_dir=base / "pi-session",
                journal_path=base / "events.jsonl",
                control_socket=base / "control.sock",
                events_socket=base / "events.sock",
                executable=str(FAKE_PI),
                bazel_cache_dir=base / "cache",
            )
            await host.start()
            try:
                if message:
                    await RunnerClient(base / "control.sock", base / "events.sock").start_activation(
                        activation_id=activation_id, role=role, task_ref=task_ref, task_revision=None, message=message
                    )
                    for _ in range(100):
                        if host.driver_summary().get("agent_name") != activation_id:
                            break
                        await asyncio.sleep(0.01)
            finally:
                await host.close()
            return host

        def named(host: RunnerHost) -> list[tuple[str, str]]:
            return [
                (event["name"], event["source"])
                for event in host.journal.iter_after(0)
                if event["type"] == "agent_named"
            ]

        head = await run("head", "sv660f-0-abc-15", "supervisor", "goal:sv-x")
        assert (head.driver_summary()["agent_name"], named(head)) == ("head:sv-x", [("head:sv-x", "firestorm")])
        task = await run("task", "mn-53-abc-2", "mender", "span:53", agent_id="sv-x:task-53")
        assert named(task) == [("sv-x:task-53", "firestorm")]
        kept = await run("kept", "mender-b", "mender", "span:2", extra_args=("--fake-name=my-own-name",))
        assert (kept.driver_summary()["agent_name"], named(kept)) == ("my-own-name", [("my-own-name", "pi")])
        renamed = await run("renamed", "mender-c", "mender", "span:3", message="call yourself reviewer-of-c")
        assert renamed.driver_summary()["agent_name"] == "reviewer-of-c"
        assert named(renamed) == [("mender-c", "firestorm"), ("reviewer-of-c", "pi")]

    asyncio.run(exercise())


def test_runner_elapsed_budget_stops_without_another_model_call(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr(runner_host_module, "HARD_DEADLINE_GRACE_SECONDS", 0.05)

    async def exercise() -> None:
        root = Path("elapsed")
        host = RunnerHost(
            activation_id="mender-elapsed",
            role="supervisor",
            bazel_cache_dir=Path("cache"),
            task_ref="span:1",
            task_revision=1,
            cwd=Path.cwd(),
            session_dir=root / "pi-session",
            journal_path=root / "events.jsonl",
            control_socket=root / "control.sock",
            events_socket=root / "events.sock",
            executable=str(FAKE_PI),
            budget_json='{"max_elapsed_seconds":1}',
        )
        await host.start()
        try:
            client = RunnerClient(root / "control.sock", root / "events.sock")
            await client.start_activation(
                activation_id="mender-elapsed",
                role="supervisor",
                task_ref="span:1",
                task_revision=None,
                message="Repair span",
            )
            for _ in range(150):
                if host.driver_summary()["budget"]["state"] == "stopped":
                    break
                await asyncio.sleep(0.01)
            assert host.driver_summary()["budget"]["state"] == "stopped"
            assert host.driver_summary()["budget"]["reasons"] == ["elapsed_seconds"]
            assert sum(event["type"] == "activation_prompt" for event in host.journal.iter_after(0)) == 1
            await asyncio.wait_for(host.serve(), timeout=2)
            assert any(event["type"] == "runner_hard_deadline_exit" for event in host.journal.iter_after(0))
        finally:
            await host.close()

    asyncio.run(exercise())


def test_a_runner_booted_without_an_initial_prompt_exits_and_closes_pi(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr(runner_host_module, "UNPROMPTED_TIMEOUT_SECONDS", 0.05)

    async def exercise() -> None:
        host = RunnerHost(
            activation_id="unprompted",
            cwd=tmp_path,
            session_dir=Path("pi-session"),
            journal_path=Path("events.jsonl"),
            control_socket=Path("control.sock"),
            events_socket=Path("events.sock"),
            executable=str(FAKE_PI),
        )
        await asyncio.wait_for(run_host(host), timeout=3)
        assert host.rpc is None
        events = [event["type"] for event in host.journal.iter_after(0)]
        assert "runner_unprompted_timeout" in events and events[-1] == "runner_stopped"
        assert not host.control_socket.exists()

    asyncio.run(exercise())


@pytest.mark.parametrize("tmux_error", [FileNotFoundError("tmux"), LibTmuxException("no server running")])
@pytest.mark.parametrize("record", ["birth", "exit", "other-exit", None])
def test_orphan_cleanup_without_tmux(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, tmux_error, record) -> None:
    manager = ActivationManager(instance_root=tmp_path, runner_command=["runner"])
    activation = "finished-runner"
    root = tmp_path / "activations" / activation
    root.mkdir(parents=True)
    (root / "activation.token").touch()
    driver = tmp_path / "driver" / activation
    driver.mkdir(parents=True)
    if record == "birth":
        (driver / "birth.json").write_text(
            json.dumps(
                {
                    "activation_id": activation,
                    "boot_id": current_boot_id(),
                    "runner_pid": os.getpid(),
                    "runner_sequence": 1,
                }
            )
        )
    elif record in {"exit", "other-exit"}:
        (driver / "exit.json").write_text(
            json.dumps(
                {
                    "activation_id": activation if record == "exit" else "another-runner",
                    "runner_pid": os.getpid(),
                    "stop_command_id": f"stop:{activation}",
                    "journal_sequence": 2,
                }
            )
        )

    lookups = []

    def unavailable(*args, **kwargs):
        lookups.append(True)
        raise tmux_error

    monkeypatch.setattr(type(manager.tmux.server), "sessions", property(unavailable))
    assert manager.stop_orphaned(activation)
    assert bool(lookups) == (record in {None, "other-exit"})


def test_recycled_birth_pid_does_not_hide_a_live_control_peer(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.chdir(tmp_path)
    manager = ActivationManager(instance_root=Path("."), runner_command=["runner"])
    activation = "finished-runner"
    root = tmp_path / "activations" / activation
    root.mkdir(parents=True)
    driver = tmp_path / "driver" / activation
    driver.mkdir(parents=True)
    (driver / "birth.json").write_text(
        json.dumps(
            {
                "activation_id": activation,
                "boot_id": current_boot_id(),
                "runner_pid": 1,
                "runner_sequence": 1,
            }
        )
    )
    pids = []

    def stop_bound(_activation, _root, pid):
        pids.append(pid)
        return False if pid == os.getpid() else None

    monkeypatch.setattr(manager, "_stop_bound_process", stop_bound)
    with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as peer:
        # Both sides use a relative socket name: pytest's absolute temp path can exceed sun_path.
        peer.bind("activations/finished-runner/control.sock")
        peer.listen()
        assert not manager.stop_orphaned(activation)
    assert pids == [1, os.getpid()]


def test_orphan_cleanup_signals_only_the_process_bound_to_that_activation(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    manager = ActivationManager(instance_root=tmp_path, runner_command=["runner"])
    monkeypatch.setattr(manager.tmux, "find", lambda _activation: None)
    activation = "the-finished-runner"
    root = tmp_path / "activations" / activation
    root.mkdir(parents=True)
    driver = tmp_path / "driver" / activation
    driver.mkdir(parents=True)
    child = subprocess.Popen(
        [
            sys.executable,
            "-c",
            "import time; time.sleep(30)",
            "--activation-id",
            activation,
            "--control-socket",
            str(root / "control.sock"),
            "--journal",
            str(root / "events.jsonl"),
        ]
    )
    try:
        marker = {
            "activation_id": activation,
            "boot_id": current_boot_id(),
            "runner_pid": child.pid,
            "runner_sequence": 1,
        }
        (driver / "birth.json").write_text(json.dumps(marker))
        other = tmp_path / "driver" / "another-activation"
        other.mkdir(parents=True)
        (other / "birth.json").write_text(json.dumps({**marker, "activation_id": "another-activation"}))
        assert manager.stop_orphaned("another-activation") and child.poll() is None
        assert not manager.stop_orphaned(activation)
        child.wait(timeout=5)
        assert manager.stop_orphaned(activation)
    finally:
        if child.poll() is None:
            child.terminate()
            child.wait(timeout=5)


def test_pausing_and_playing_keeps_the_same_local_tool_processes(tmp_path: Path) -> None:
    manager = ActivationManager(instance_root=tmp_path, runner_command=["runner"])
    activation = "pausable"
    root = tmp_path / "activations" / activation
    root.mkdir(parents=True)
    driver = tmp_path / "driver" / activation
    driver.mkdir(parents=True)
    heartbeat = tmp_path / "tool-progress"
    tool = (
        "import os,sys,time\n"
        "with open(sys.argv[1], 'w', buffering=1) as out:\n"
        "    while True:\n"
        "        print(os.getpid(), file=out)\n"
        "        time.sleep(0.02)\n"
    )
    pi = "import subprocess,sys; subprocess.run([sys.executable, '-c', sys.argv[1], sys.argv[2]])"
    launcher = "import subprocess,sys; subprocess.run([sys.executable, '-c', sys.argv[1], sys.argv[2], sys.argv[3]])"
    runner = subprocess.Popen(
        [
            sys.executable,
            "-c",
            launcher,
            pi,
            tool,
            str(heartbeat),
            "--activation-id",
            activation,
            "--control-socket",
            str(root / "control.sock"),
            "--journal",
            str(root / "events.jsonl"),
        ],
        start_new_session=True,
    )

    def wait_for_lines(minimum: int) -> list[str]:
        for _ in range(100):
            lines = heartbeat.read_text().splitlines() if heartbeat.is_file() else []
            if len(lines) >= minimum:
                return lines
            time.sleep(0.02)
        pytest.fail("the fixture tool stopped reporting progress")

    try:
        (driver / "birth.json").write_text(
            json.dumps(
                {
                    "activation_id": activation,
                    "boot_id": current_boot_id(),
                    "runner_pid": runner.pid,
                    "runner_sequence": 1,
                }
            )
        )
        [tool_pid] = set(wait_for_lines(2))
        assert manager.pause_activation(activation)
        assert manager.pause_activation(activation)
        count = len(heartbeat.read_text().splitlines())
        time.sleep(0.1)
        assert len(heartbeat.read_text().splitlines()) == count and runner.poll() is None
        assert suspension_clock(root)[0]
        assert manager.resume_activation(activation)
        assert set(wait_for_lines(count + 2)) == {tool_pid}
        paused, elapsed = suspension_clock(root)
        assert not paused and elapsed >= 0.1
    finally:
        manager.resume_activation(activation)
        os.killpg(runner.pid, signal.SIGTERM)
        runner.wait(timeout=5)


def test_a_paused_storm_queues_owner_messages_until_play(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("FIRESTORM_STATE", str(tmp_path / "state.sqlite3"))
    runtime = Runtime()
    add_job(runtime.store, "sv-held", "Held", "fixture:hold")
    runtime.store.register_activation(
        activation_id="held-head", job_id="sv-held", role="supervisor", task_ref="goal:sv-held", tasking="Goal"
    )
    delivered = []

    class Runner:
        async def send_message(self, key, message, attachments):
            delivered.append((key, message, attachments))
            return {"status": "accepted"}

    async def exercise() -> None:
        storms.pause(runtime.store, "sv-held")
        assert await runtime.message("held-head", "Continue when played.", "held-message", []) == {
            "status": "queued",
            "duplicate": False,
        }
        await runtime._deliver_pending_session_messages("held-head", Runner())
        assert not delivered
        storms.resume(runtime.store, "sv-held")
        await runtime._deliver_pending_session_messages("held-head", Runner())
        assert delivered == [("held-message", "Continue when played.", [])]
        assert runtime.store.q.session_message(idempotency_key="held-message").status == "accepted"

    try:
        asyncio.run(exercise())
    finally:
        runtime.store.db.close()


def test_pi_rpc_keeps_reading_after_large_and_malformed_records(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    async def exercise() -> None:
        received = []

        async def observe(event):
            received.append(event)

        rpc = await PiRpcProcess.start(
            cwd=tmp_path, session_dir=tmp_path / "session", on_event=observe, executable=str(FAKE_PI)
        )
        try:
            assert (await rpc.command("prompt", message="large output"))["success"] is True
            for _ in range(100):
                if any(
                    event.get("type") == "message_end" and len(event.get("message", {}).get("content", "")) == 262144
                    for event in received
                ):
                    break
                await asyncio.sleep(0.01)
            assert any(
                event.get("type") == "message_end" and len(event.get("message", {}).get("content", "")) == 262144
                for event in received
            )
            assert (await rpc.command("prompt", message="malformed output"))["success"] is True
            assert (await asyncio.wait_for(rpc.command("get_state"), 2))["success"] is True
            assert sum(event.get("type") == "rpc_protocol_error" for event in received) >= 2
        finally:
            await rpc.close()

        monkeypatch.setattr(pi_rpc_module, "MAX_RPC_LINE_BYTES", 1024)
        received.clear()
        rpc = await PiRpcProcess.start(
            cwd=tmp_path, session_dir=tmp_path / "oversized-session", on_event=observe, executable=str(FAKE_PI)
        )
        try:
            assert (await rpc.command("prompt", message="oversized output"))["success"] is True
            assert (await asyncio.wait_for(rpc.command("get_state"), 2))["success"] is True
            assert any(
                event.get("type") == "rpc_protocol_error" and "size" in event.get("detail", "") for event in received
            )
        finally:
            await rpc.close()

    asyncio.run(exercise())


def test_an_uncertain_opening_does_not_fence_later_owner_messages(tmp_path, monkeypatch):
    async def exercise():
        root = tmp_path / "chat"
        monkeypatch.setenv("FIRESTORM_STATE", str(tmp_path / "state.sqlite3"))
        runtime = Runtime()
        runtime.store.register_conversation_config(
            "chat", "Chat", "implementer", defaults={},
            options=dict(forge="https://forge", repo="o/r", clone="ssh://forge/o/r.git", login="claude",
                         credential="env:AUTHOR", role="supervisor", interactive=True, goal="Chat", minions=[],
                         repair={"branch_prefix": "arrdem/task-"}),
        )
        runtime.store.register_activation(
            activation_id="chat-1", job_id="chat", role="supervisor", task_ref="goal:chat", tasking="Chat"
        )
        host = RunnerHost(
            activation_id="chat-1", role="supervisor", task_ref="goal:chat", cwd=tmp_path,
            bazel_cache_dir=tmp_path / "cache",
            session_dir=root / "pi-session", journal_path=root / "events.jsonl", control_socket=root / "control.sock",
            events_socket=root / "events.sock", executable=str(FAKE_PI),
        )
        await host.start()
        client = RunnerClient(root / "control.sock", root / "events.sock")
        initial = asyncio.Event()
        lose_reply = asyncio.Event()
        rpc = host.rpc.command

        async def lose_opening_response(kind, *, request_id=None, **fields):
            result = await rpc(kind, request_id=request_id, **fields)
            if request_id == "initial:chat-1":
                assert result["success"]
                initial.set()
                await lose_reply.wait()
                raise TimeoutError("lost prompt response")
            return result

        monkeypatch.setattr(host.rpc, "command", lose_opening_response)
        launch = asyncio.create_task(client.start_activation(
            activation_id="chat-1", role="supervisor", task_ref="goal:chat", message="Start the adapter."
        ))
        try:
            await asyncio.wait_for(initial.wait(), 5)
            assert (await client.initial_status())["status"] == "sending"
            assert (await runtime.message("chat-1", "Continue with tests.", "followup", []))["status"] == "queued"
            await runtime._deliver_pending_session_messages("chat-1", client)
            assert runtime.store.q.session_message(idempotency_key="followup").status == "queued"
            lose_reply.set()
            assert (await asyncio.wait_for(launch, 5))["status"] == "uncertain"
            assert (await client.initial_status())["status"] == "uncertain"
            for _ in range(2):
                await runtime._deliver_pending_session_messages("chat-1", client)
            assert runtime.store.q.session_message(idempotency_key="followup").status == "accepted"
            assert [event["command_id"] for event in host.journal.iter_after(0) if event["type"] == "command_intent"] == [
                "initial:chat-1", "followup",
            ]
        finally:
            lose_reply.set()
            await asyncio.gather(launch, return_exceptions=True)
            await host.close()
            runtime.store.db.close()

    asyncio.run(exercise())


def test_rpc_deadline_includes_a_stalled_stdin_drain():
    async def exercise():
        async def stalled_drain():
            await asyncio.Future()

        rpc = PiRpcProcess.__new__(PiRpcProcess)
        rpc.process = SimpleNamespace(returncode=None, stdin=SimpleNamespace(write=lambda _: None, drain=stalled_drain))
        rpc.pending = {}
        rpc._writer_lock = asyncio.Lock()
        # Use an outer deadline that raises a different error if PiRpcProcess has no drain deadline.
        task = asyncio.create_task(rpc.command("prompt", message="with attachment", timeout=0.01))
        try:
            done, _ = await asyncio.wait({task}, timeout=1)
            assert task in done
            with pytest.raises(TimeoutError):
                task.result()
            assert not rpc.pending and not rpc._writer_lock.locked()
        finally:
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)

    asyncio.run(exercise())


@pytest.mark.parametrize("hibernate", [False, True])
def test_driver_stop_survives_client_restart_and_records_pi_exit(tmp_path: Path, hibernate: bool) -> None:
    async def exercise() -> None:
        root = tmp_path / "mender-stop"
        settings = dict(
            activation_id="mender-stop",
            role="supervisor",
            bazel_cache_dir=Path("cache"),
            task_ref="span:1",
            task_revision=7,
            cwd=tmp_path,
            session_dir=root / "pi-session",
            journal_path=root / "events.jsonl",
            control_socket=root / "control.sock",
            events_socket=root / "events.sock",
            executable=str(FAKE_PI),
        )
        host = RunnerHost(**settings)
        task = asyncio.create_task(run_host(host))
        try:
            for _ in range(200):
                if (root / "driver.sock").exists():
                    break
                await asyncio.sleep(0.01)
            client = RunnerClient(root / "control.sock", root / "events.sock")
            with pytest.raises(RuntimeError, match="initial activation command is not accepted"):
                await client.stop_after_settled("mender-stop")
            result = await client.start_activation(
                activation_id="mender-stop",
                role="supervisor",
                task_ref="span:1",
                task_revision=None,
                message="Repair span",
            )
            assert result["status"] == "accepted"
            for _ in range(200):
                if (await client.summary())["agent_phase"] == "settled":
                    break
                await asyncio.sleep(0.01)
            pi_pid = host.rpc.process.pid
            client = RunnerClient(root / "control.sock", root / "events.sock")
            assert (await client.initial_status())["status"] == "accepted"
            assert host.rpc.process.pid == pi_pid and host.rpc.process.returncode is None
            with pytest.raises(RuntimeError, match="already started"):
                await RunnerHost(**settings).start()
            settled = (await client.summary())["settled_sequence"]
            if hibernate:
                with pytest.raises(RuntimeError, match="did not stay idle"):
                    await client.stop_after_settled("mender-stop", hibernate_at=settled - 1)
            pi = host.rpc.process
            if hibernate:
                result = await _stop_waiting_for_compaction(client, "mender-stop", hibernate_at=settled)
            else:
                # Even a resumable role stops immediately on an ordinary stop.
                result = await client.stop_after_settled("mender-stop")
            command_id = "hibernate:mender-stop" if hibernate else "stop:mender-stop"
            assert result == {"command_id": command_id, "status": "accepted"}
            assert not _compactions(host)  # A tiny conversation needs no summarization call.
            await asyncio.wait_for(task, timeout=5)
            assert pi.returncode == 0
            assert not client.control_socket.exists() and not client.driver_socket.exists()
            marker = json.loads((root / "exit.json").read_text())
            assert marker["activation_id"] == "mender-stop" and marker["pi_returncode"] == 0
            assert marker["stop_command_id"] == command_id
            events = list(host.journal.iter_after(0))
            assert events[-1]["type"] == "runner_stopped" and marker["journal_sequence"] == events[-1]["sequence"]
            with pytest.raises(RuntimeError, match="stopped activation cannot start"):
                await RunnerHost(**settings).start()
        finally:
            if not task.done():
                task.cancel()
                await asyncio.gather(task, return_exceptions=True)

    asyncio.run(exercise())


def test_interrupt_stops_an_active_critic_pi_turn(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(runner_host_module, "prepare_session_sandbox", lambda *a, **kw: None)

    async def exercise() -> None:
        root = tmp_path / "critic"
        task_ref = "pr:42@" + "a" * 40
        host = RunnerHost(
            activation_id="critic",
            role="critic",
            task_ref=task_ref,
            bazel_cache_dir=Path("cache"),
            cwd=tmp_path,
            session_dir=root / "pi-session",
            journal_path=root / "events.jsonl",
            control_socket=root / "control.sock",
            events_socket=root / "events.sock",
            executable=str(FAKE_PI),
        )
        task = asyncio.create_task(run_host(host))
        try:
            for _ in range(200):
                if (root / "driver.sock").exists():
                    break
                await asyncio.sleep(0.01)
            client = RunnerClient(root / "control.sock", root / "events.sock")
            started = await client.start_activation(
                activation_id="critic",
                role="critic",
                task_ref=task_ref,
                task_revision=None,
                message="hold until interrupted",
            )
            assert started["status"] == "accepted"
            pi = host.rpc.process
            with pytest.raises(RuntimeError, match="Pi turn is not settled"):
                await client.stop_after_settled("critic")
            result = await client.interrupt_activation(
                activation_id="critic",
                outcome="cancelled",
                role="critic",
                task_ref=task_ref,
            )
            assert result["status"] == "confirmed"
            assert (await client.summary())["agent_phase"] == "settled"
            assert (await client.stop_after_settled("critic"))["status"] == "accepted"
            await asyncio.wait_for(task, timeout=5)
            assert pi.returncode == 0
            events = list(host.journal.iter_after(0))
            assert any(e["type"] == "agent_settled" and e.get("aborted") for e in events)
            assert any(e["type"] == "runner_interrupt_confirmed" and e["outcome"] == "cancelled" for e in events)
        finally:
            if not task.done():
                task.cancel()
                await asyncio.gather(task, return_exceptions=True)

    asyncio.run(exercise())


@pytest.mark.parametrize(
    ("version", "opened_saved_file", "session_id", "error"),
    [
        (3, True, "local_pi-123", None),
        (3, False, "local_pi-123", "Pi did not open the selected saved transcript"),
        (3, True, "different-id", "Pi opened a different session ID"),
        (2, True, "local_pi-123", "saved Pi transcript is not in append-only Pi session format (version 3)"),
    ],
)
def test_exact_pi_resume_verifies_the_id_and_file(tmp_path, monkeypatch, version, opened_saved_file, session_id, error):
    session_dir = tmp_path / "previous" / "pi-session"
    session_dir.mkdir(parents=True)
    saved = session_dir / "imported_local_pi-123.jsonl"
    before = f'{{"type":"session","version":{version},"id":"local_pi-123"}}\n'
    saved.write_text(before)
    blank = session_dir / "fresh_local_pi-123.jsonl"
    rpc_calls, listeners = [], []

    class Pi:
        process = SimpleNamespace(wait=lambda: asyncio.Event().wait())

        async def command(self, kind, **_fields):
            if kind == "set_session_name":
                return {"success": True}
            assert kind == "get_state"
            return {"success": True, "data": {
                "isStreaming": False, "sessionId": session_id,
                "sessionFile": str(saved if opened_saved_file else blank),
            }}

        async def close(self, **_kwargs):
            pass

    async def start_pi(**options):
        rpc_calls.append((options["session_dir"], options["extra_args"]))
        return Pi()

    async def start_server(_handler, *, path, limit):
        listeners.append(path)
        path.touch()

    monkeypatch.setattr(PiRpcProcess, "start", start_pi)
    monkeypatch.setattr(asyncio, "start_unix_server", start_server)
    host = RunnerHost(
        activation_id="resumed",
        cwd=tmp_path,
        session_dir=session_dir,
        journal_path=tmp_path / "events.jsonl",
        control_socket=tmp_path / "c",
        events_socket=tmp_path / "e",
        driver_socket=tmp_path / "d",
        resume_pi_session_id="local_pi-123",
        start_idle=True,
        idle_compaction_seconds=0,
    )
    if error is None:
        asyncio.run(host.start())
        assert host.snapshot()["pi_session_file"] == str(saved)
        ready = next(event for event in host.journal.iter_after(0) if event["type"] == "runner_ready")
        assert ready["transcript"] == {
            "path": str(saved),
            "native_session_id": session_id,
            "start_offset": len(before.encode()),
        }
        assert len(listeners) == 3
    else:
        error_type = RuntimeError if version == 3 else ValueError
        with pytest.raises(error_type, match=re.escape(error)):
            asyncio.run(host.start())
        assert not listeners
        assert not any(event["type"] == "runner_ready" for event in host.journal.iter_after(0))
        failure = json.loads((tmp_path / "failure.json").read_text())
        assert (failure["activation_id"], failure["startup_error"]) == ("resumed", error)
    assert rpc_calls == ([(session_dir, ("--session", str(saved)))] if version == 3 else [])
    assert saved.read_text() == before


def test_reload_ready_prime_opens_same_pi_file_with_new_resources(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("FIRESTORM_IDLE_COMPACTION_SECONDS", "0")
    workspace = tmp_path / "workspace"
    workspace.mkdir()
    skill = workspace / "triage" / "SKILL.md"
    guide = skill.parent / "references" / "guide.md"
    guide.parent.mkdir(parents=True)
    (guide.parent / "unbound.md").write_text("Do not expose undeclared neighbors")
    prompt = workspace / "investigate.md"
    instance = Path("i")
    trusted_extension = instance / "pi-extensions" / "local.ts"
    trusted_extension.parent.mkdir(parents=True)
    (workspace / "local.ts").write_text('export default pi => pi.registerCommand("untrusted", {});')
    saved = (instance / "activations/source/pi-session/2026_reload-test.jsonl").absolute()
    saved.parent.mkdir(parents=True)
    before = json.dumps({"type": "session", "version": 3, "id": "reload-test", "cwd": str(workspace)}) + "\n"
    saved.write_text(before)
    repo = "https://forge.test/owner/project"
    (instance / "pi-resources.json").write_text(
        json.dumps(
            {
                repo: {
                    "skills": [{"entry": "triage/SKILL.md", "companions": ["triage/references/guide.md"]}],
                    "prompt_templates": ["investigate.md"],
                    "extensions": ["local.ts"],
                }
            }
        )
    )
    manager = ActivationManager(instance_root=instance, runner_command=["runner"])
    monkeypatch.setattr(manager.tmux, "find", lambda _name: None)
    commands = []
    monkeypatch.setattr(manager.tmux, "launch", lambda *, command, **_kw: commands.append(command))
    hosts = []

    class Pi:
        process = SimpleNamespace(wait=lambda: asyncio.Event().wait())

        def __init__(self, options):
            # Simulate Pi's resource lookup, not the policy that selects resources. If the
            # production launcher forgets an explicit path, the fake loads nothing for it.
            args = options["extra_args"]
            assert {"--no-skills", "--no-prompt-templates", "--no-extensions"} <= set(args)
            assert ("--session", str(saved)) == args[-2:]
            (action,) = json.loads(options["env_overrides"]["FIRESTORM_ACTIONS_MANIFEST"])
            self.catalog = [{"name": action, "source": "extension"}]
            # Only the staged operator extension should appear after the stock and builtin
            # entries, and it must have come through Pi's explicit extension option.
            local_paths = [
                Path(value)
                for flag, value in zip(args, args[1:])
                if flag == "--extension" and value.endswith("/local.ts")
            ]
            (local,) = local_paths
            assert not local.is_relative_to(workspace)
            name = re.search(r'registerCommand\("([a-z-]+)"', local.read_text())[1]
            self.catalog.append({"name": name, "source": "extension"})
            for flag, source in (("--skill", "skill"), ("--prompt-template", "prompt")):
                if flag not in args:
                    continue
                resource = Path(args[args.index(flag) + 1])
                if source == "skill":
                    self.skill_entry = resource
                assert not resource.is_relative_to(workspace)
                header = dict(line.split(": ", 1) for line in resource.read_text().split("---")[1].splitlines() if line)
                self.catalog.append(
                    {
                        "name": header.get("name", resource.stem),
                        "source": source,
                        "description": header["description"],
                    }
                )

        async def command(self, kind, **_fields):
            if kind == "get_commands":
                return {"success": True, "data": {"commands": self.catalog}}
            if kind == "prompt":
                assert _fields["message"] == "/skill:triage"
                # The test Pi models the real skill command's base directory rule.
                link = re.search(r"\[guide\]\(([^)]+)\)", self.skill_entry.read_text())[1]
                self.invoked_guide = (self.skill_entry.parent / link).read_text()
                return {"success": True, "data": {"disposition": "handled"}}
            assert kind == "get_state"
            return {
                "success": True,
                "data": {
                    "isStreaming": False,
                    "sessionId": "reload-test",
                    "sessionFile": str(saved),
                    "sessionName": "head",
                },
            }

    async def start_pi(**options):
        return Pi(options)

    async def start_server(_handler, *, path, limit):
        path.touch()

    async def run_host(host):
        await host.start()
        hosts.append(host)

    monkeypatch.setattr(PiRpcProcess, "start", start_pi)
    monkeypatch.setattr(asyncio, "start_unix_server", start_server)
    monkeypatch.setattr(runner_main, "run_host", run_host)

    async def start(binding):
        actions = tmp_path / f"{binding}-actions.json"
        actions.write_text(json.dumps([f"{binding}-action"]))
        skill.write_text(
            f"---\nname: triage\ndescription: {binding}-skill\n---\nRead the [guide](references/guide.md).\n"
        )
        guide.write_text(f"{binding}-guide")
        prompt.write_text(f"---\ndescription: {binding}-prompt\n---\nInvestigate the work.\n")
        trusted_extension.write_text(
            f'export default pi => pi.registerCommand("{binding}-local", {{description: "Local", handler: async () => {{}}}});',
        )
        manager.launch(
            campaign_id="sv-reload",
            activation_id=binding,
            cwd=workspace,
            pi="pi",
            role="supervisor",
            task_ref="goal:sv-reload",
            worker_session_root="source",
            worker_pi_session_id="reload-test",
            start_idle=True,
            unsandboxed=True,
            actions_manifest=actions,
            bazel_cache_dir=tmp_path / "bazel-cache",
            head_resources=head_pi_resources(instance, repo),
            system_prompt=f"{binding}-system",
            model_config={
                "template": "prime",
                "provider": "openai",
                "model": "test",
                "thinking": "low",
                "parameters": {},
                "budget": {"max_elapsed_seconds": 120},
            },
        )
        parsed = runner_main._parser().parse_args(commands[-1][1:])
        (mount,) = parsed.readable_path
        assert (mount / "skill/triage/SKILL.md").is_file() and (mount / "prompt-template/investigate.md").is_file()
        assert not (mount / "skill/triage/references/unbound.md").exists()
        assert parsed.pi_arg.count("--skill") == 1  # Companion files are not commands.
        assert parsed.head_extension == [mount / "extension/local.ts"]
        assert runner_host_module.firestorm_extension(parsed.pi_arg) == activation_module.PI_EXTENSION
        await runner_main._run(parsed)
        host = hosts[-1]
        assert host._budget_watchdog is not None
        assert ("--append-system-prompt", f"{binding}-system") == host.extra_args[-2:]
        return host

    async def exercise():
        old = await start("before")
        old_catalog = {
            row["name"]: row["description"] for row in runner_commands(await old.rpc.command("get_commands"))
        }
        assert old_catalog == {
            "/before-action": "",
            "/before-local": "",
            "/skill:triage": "before-skill",
            "/investigate": "before-prompt",
        }
        sequence = old.driver_summary()["settled_sequence"]
        with pytest.raises(RuntimeError, match="did not stay idle"):
            old.request_stop_after_settled("stop:before", reload_at=sequence + 1)
        assert old.request_stop_after_settled("stop:before", reload_at=sequence)["status"] == "accepted"
        new = await start("after")
        new_catalog = {
            row["name"]: row["description"] for row in runner_commands(await new.rpc.command("get_commands"))
        }
        assert new_catalog == {
            "/after-action": "",
            "/after-local": "",
            "/skill:triage": "after-skill",
            "/investigate": "after-prompt",
        }
        # Reload used a fresh snapshot, not live paths in the old Pi process.
        assert old.rpc.catalog[1]["name"] == "before-local"
        assert old.head_extensions[0].read_text().find("before-local") >= 0
        assert new.driver_summary()["initial_status"] == "accepted"
        assert new.snapshot()["pi_session_file"] == str(saved)
        assert not hasattr(new.rpc, "invoked_guide")  # Reload itself has not started a turn.
        result = await new.run_slash({"message": "/skill:triage", "command_id": "invoke-refreshed-skill"})
        assert result["feedback"] == "Pi handled /skill:triage."
        assert new.rpc.invoked_guide == "after-guide"
        assert (old.rpc.skill_entry.parent / "references/guide.md").read_text() == "before-guide"

    asyncio.run(exercise())
    assert saved.read_text() == before


def test_head_resource_binding_refuses_workspace_symlinks(tmp_path):
    workspace = tmp_path / "workspace"
    workspace.mkdir()
    outside = tmp_path / "outside"
    outside.mkdir()
    (outside / "SKILL.md").write_text("Do not load this")
    (workspace / "escape").symlink_to(outside, target_is_directory=True)
    with pytest.raises(ValueError, match="without following symlinks"):
        stage_head_pi_resources(
            HeadPiResources(skills=(SkillBinding(Path("escape/SKILL.md")),)),
            workspace,
            tmp_path,
            instance_root=tmp_path,
        )


@pytest.mark.parametrize("companion, diagnostic", [("../guide.md", "outside"), ("references/missing.md", "missing")])
def test_head_skill_binding_refuses_invalid_companions(tmp_path, companion, diagnostic):
    workspace = tmp_path / "workspace"
    workspace.mkdir()
    (workspace / "SKILL.md").write_text("# Skill")
    resources = HeadPiResources(skills=(SkillBinding(Path("SKILL.md"), (Path(companion),)),))
    with pytest.raises(ValueError, match=diagnostic):
        stage_head_pi_resources(resources, workspace, tmp_path, instance_root=tmp_path)
    assert not list(tmp_path.glob("pi-resources-*"))


def test_head_extension_binding_never_falls_back_to_workspace_code(tmp_path):
    workspace = tmp_path / "workspace"
    workspace.mkdir()
    local = workspace / "local.ts"
    local.write_text('export default pi => pi.registerCommand("untrusted", {});')
    trusted = tmp_path / "pi-extensions"
    trusted.mkdir()
    resources = HeadPiResources(extensions=(Path("local.ts"),))
    with pytest.raises(ValueError, match="trusted Pi extension is missing"):
        stage_head_pi_resources(resources, workspace, tmp_path, instance_root=tmp_path)
    (trusted / "local.ts").symlink_to(local)
    with pytest.raises(ValueError, match="without following symlinks"):
        stage_head_pi_resources(resources, workspace, tmp_path, instance_root=tmp_path)
    (trusted / "local.ts").unlink()
    os.link(local, trusted / "local.ts")
    with pytest.raises(ValueError, match="singly linked file"):
        stage_head_pi_resources(resources, workspace, tmp_path, instance_root=tmp_path)


@pytest.mark.parametrize("real_pi", [False, True], ids=["runner-wire", "system-pi"])
def test_launch_opens_private_fork_at_canonical_cwd_with_child_model(tmp_path, monkeypatch, real_pi):
    if real_pi:
        if not Path("/usr/bin/pi").is_file() or not shutil.which("bwrap"):
            pytest.skip("requires system Pi and bwrap")
        probe = subprocess.run(
            ["bwrap", "--unshare-pid", "--ro-bind", "/", "/", "--", "/usr/bin/true"], capture_output=True, check=False
        )
        if probe.returncode:
            pytest.skip("bubblewrap namespaces unavailable")
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("HOME", str(tmp_path / "home"))
    checkout = tmp_path / "slots/42"
    subprocess.run(["git", "init", "-q", str(tmp_path / "upstream")], check=True)
    subprocess.run([
        "git", "-C", str(tmp_path / "upstream"), "-c", "user.name=Test", "-c", "user.email=test@example.invalid",
        "commit", "-qm", "base", "--allow-empty",
    ], check=True)
    subprocess.run(["git", "-C", str(tmp_path / "upstream"), "worktree", "add", "-q", "--detach", str(checkout)], check=True)
    # Only the Pi CLI model/session logic is under test, not the extension's tools.
    extension = tmp_path / "code/firestorm/pi/src/index.ts"
    tattle = tmp_path / "code/tattle/pi/src/extension.ts"
    for path in (extension, tattle):
        path.parent.mkdir(parents=True)
        path.write_text("export default function () {}\n")
    monkeypatch.setattr(activation_module, "PI_EXTENSION", extension)
    source = tmp_path / "parent.jsonl"
    entries = [
        {"type": "session", "version": 3, "id": "parent", "cwd": str(checkout)},
        {"type": "model_change", "id": "m", "parentId": None, "provider": "anthropic", "modelId": "claude-sonnet-4-6"},
        {"type": "thinking_level_change", "id": "t", "parentId": "m", "thinkingLevel": "low"},
        {"type": "session_info", "id": "n", "parentId": "t", "name": "source agent"},
        {"type": "message", "id": "u", "parentId": "n", "message": {"role": "user", "content": "Orient yourself."}},
        {"type": "custom_message", "id": "notice", "parentId": "u", "customType": "notice",
         "content": f"Open {checkout}/notes.", "display": False},
        {"type": "message", "id": "failed", "parentId": "notice", "message": {
            "role": "assistant", "api": "anthropic-messages", "provider": "anthropic", "model": "claude-sonnet-4-6",
            "content": [], "stopReason": "error", "errorMessage": "retryable error",
        }},
        {"type": "context_edit", "id": "omit", "parentId": "failed", "targetId": "failed", "replacement": None},
        {"type": "message", "id": "a", "parentId": "omit", "message": {
            "role": "assistant", "api": "anthropic-messages", "provider": "anthropic", "model": "claude-sonnet-4-6",
            "content": [{"type": "text", "text": f"I read {checkout}/notes."}], "stopReason": "stop",
        }},
    ]
    source.write_text("".join(json.dumps(entry) + "\n" for entry in entries))
    before = source.read_bytes()
    manager = ActivationManager(instance_root=Path("i"), runner_command=["runner"])
    spawn = Mock()
    monkeypatch.setattr(manager.tmux, "launch", spawn)
    options = dict(
        activation_id="child", cwd=checkout, role="critic", bazel_cache_dir=tmp_path / "configured-cache",
        canonical_workspace=True,
        fork_from_session={"source_transcript": source, "rewrite_opening_user": "Read the notes.", "cut_turn": 2},
        model_config={
            "template": "test", "provider": "openai", "model": "gpt-5.4", "thinking": "high", "parameters": {}, "budget": {},
        },
    )
    with pytest.raises(ValueError, match="cannot continue or recover"):
        manager.launch(**options, worker_session_root="prior", worker_pi_session_id="parent")
    spawn.assert_not_called()
    activation = manager.launch(**options)
    args = runner_main._parser().parse_args(spawn.call_args.kwargs["command"][1:])
    assert args.canonical_workspace and args.resume_pi_session_id != "parent"
    fork_file = (activation.runner_root / "pi-session" / f"fork_{args.resume_pi_session_id}.jsonl").resolve()
    fork = [json.loads(line) for line in fork_file.read_text().splitlines()]
    assert fork[0]["cwd"] == "/workspace"
    assert fork[1:3] == entries[1:3]
    assert fork[3] == {**entries[3], "name": ""}
    assert fork[4]["message"]["content"] == "Read the notes."
    assert fork[5] == {**entries[5], "content": "Open /workspace/notes."}
    assert fork[6:8] == entries[6:8]
    assert fork[8]["message"]["content"][0]["text"] == "I read /workspace/notes."
    if not real_pi:
        which = shutil.which
        monkeypatch.setattr(shutil, "which", lambda name: "/unused/bwrap" if name == "bwrap" else which(name))
        # Substitute only the RPC transport; run the real runner's option and transcript selection.
        exited = asyncio.Event()
        rpc = SimpleNamespace(
            process=SimpleNamespace(wait=exited.wait, returncode=0), close=AsyncMock(side_effect=lambda **_: exited.set()),
            command=AsyncMock(return_value={"success": True, "data": {
                "sessionId": args.resume_pi_session_id, "sessionFile": str(fork_file),
                "model": {"provider": "openai", "id": "gpt-5.4"}, "thinkingLevel": "high",
            }}),
        )
        start = AsyncMock(return_value=rpc)
        monkeypatch.setattr(PiRpcProcess, "start", start)

    async def check(host):
        try:
            await host.start()
            ready = next(event for event in host.journal.iter_after(0) if event["type"] == "runner_ready")
            assert ready["pi"]["model"]["provider"] == "openai"
            assert ready["pi"]["model"]["id"] == "gpt-5.4"
            assert ready["pi"]["thinkingLevel"] == "high"
            assert ready["transcript"]["path"] == str(fork_file)
            assert host.driver_summary()["agent_name"] == "child"
            if real_pi:
                response = await host.rpc.command("get_messages")
                assert response["success"]
                messages = response["data"]["messages"]
                assert [m["content"] for m in messages if m["role"] == "user"] == ["Read the notes."]
                assert [m["content"] for m in messages if m["role"] == "custom"] == ["Open /workspace/notes."]
                assert [m["stopReason"] for m in messages if m["role"] == "assistant"] == ["stop"]
        finally:
            await host.close()

    monkeypatch.setattr(runner_main, "run_host", check)
    asyncio.run(runner_main._run(args))
    if not real_pi:
        pi = start.call_args.kwargs
        assert pi["cwd"] == checkout  # subprocess cwd is on the host; bwrap sets the guest cwd
        assert pi["command_prefix"][-3:] == ("--chdir", "/workspace", "--")
        assert pi["resume_in_cwd"] is None
        assert pi["extra_args"][-2:] == ("--session", str(fork_file))
        for flag, value in (("--provider", "openai"), ("--model", "gpt-5.4"), ("--thinking", "high")):
            assert pi["extra_args"][pi["extra_args"].index(flag) + 1] == value
    assert source.read_bytes() == before


def test_prepared_fork_cannot_continue_recover_or_open_another_activation(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    manager = ActivationManager(instance_root=Path("i"), runner_command=["runner"])
    spawn = Mock()
    monkeypatch.setattr(manager.tmux, "launch", spawn)
    options = {"activation_id": "child", "cwd": tmp_path, "role": "critic", "bazel_cache_dir": tmp_path / "cache"}
    with pytest.raises(ValueError, match="needs a source activation"):
        manager.launch(**options, worker_pi_session_id="prepared")
    for conflict in ({"worker_session_root": "parent", "worker_pi_session_id": "prior"}, {"recover_only": True}):
        with pytest.raises(ValueError, match="cannot continue or recover"):
            manager.launch(**options, prepared_fork_id="prepared", **conflict)
    root = Path("i/activations/child")
    prior = root.with_name("parent") / "pi-session" / "fork_prepared.jsonl"
    prior.parent.mkdir(parents=True)
    prior.write_text('{"type":"session","version":3,"id":"prepared"}\n')
    with pytest.raises(ValueError, match="transcript is unavailable"):
        manager.launch(**options, prepared_fork_id="prepared")
    local = root / "pi-session" / prior.name
    local.parent.mkdir()
    shutil.copyfile(prior, local)
    runner_journal_path(root).write_text('{"type":"runner_stopped"}\n')
    with pytest.raises(ValueError, match="requires a fresh activation session"):
        manager.launch(**options, prepared_fork_id="prepared")
    spawn.assert_not_called()


def test_a_restored_runner_waits_for_the_wake_message_without_a_model_turn(tmp_path: Path) -> None:
    async def exercise() -> None:
        root = tmp_path / "resumed"
        session_dir = tmp_path / "previous" / "pi-session"
        session_dir.mkdir(parents=True)
        (session_dir / "saved_fake-session.jsonl").write_text('{"type":"session","version":3,"id":"fake-session"}\n')
        host = RunnerHost(
            activation_id="resumed",
            role="supervisor",
            task_ref="goal:conversation",
            bazel_cache_dir=Path("cache"),
            cwd=tmp_path,
            session_dir=session_dir,
            journal_path=root / "events.jsonl",
            control_socket=root / "control.sock",
            events_socket=root / "events.sock",
            executable=str(FAKE_PI),
            resume_pi_session_id="fake-session",
            start_idle=True,
        )
        await host.start()
        client = RunnerClient(root / "control.sock", root / "events.sock")
        try:
            summary = await client.summary()
            assert summary["agent_phase"] == "idle" and summary["start_idle"]
            assert (await client.initial_status())["status"] == "absent"
            before = list(host.journal.iter_after(0))
            assert sum(event["type"] == "runner_ready" and event.get("start_idle") for event in before) == 1
            assert not any(event["type"] in {"agent_start", "activation_prompt"} for event in before)
            initial_sequence = (await client.summary())["settled_sequence"]
            assert initial_sequence > 0
            assert (await client.send_message("queued-1", "Wake up"))["status"] == "accepted"
            for _ in range(200):
                if (await client.summary())["settled_sequence"] > initial_sequence:
                    break
                await asyncio.sleep(0.01)
            after = list(host.journal.iter_after(0))
            assert [event["message"] for event in after if event["type"] == "owner_message"] == ["Wake up"]
            assert sum(event["type"] == "agent_start" for event in after) == 1

        finally:
            await host.close()

    asyncio.run(exercise())


async def _stop_waiting_for_compaction(
    client: DriverClient, activation_id: str, *, hibernate_at: int | None = None
) -> dict:
    async with asyncio.timeout(5):
        while (result := await client.stop_after_settled(activation_id, hibernate_at=hibernate_at))[
            "status"
        ] == "compacting":
            await asyncio.sleep(0.01)
        return result


async def _wait_for_runner(check):
    async with asyncio.timeout(5):
        while not (result := check()):
            await asyncio.sleep(0.005)
        return result


def _compactions(host: RunnerHost, kind: str = "finished") -> list[dict]:
    return [event for event in host.journal.iter_after(0) if event["type"] == f"auto_compaction_{kind}"]


def _compaction_settings(tmp_path: Path, *, delay: float, hang: bool = False, tokens: int = 200_000) -> dict:
    root = tmp_path / "runner"
    return dict(
        activation_id="chat",
        cwd=tmp_path,
        session_dir=root / "pi-session",
        journal_path=root / "events.jsonl",
        control_socket=root / "control.sock",
        events_socket=root / "events.sock",
        executable=str(FAKE_PI),
        extra_args=(f"--fake-context-tokens={tokens}", *(("--fake-compact-hangs",) if hang else ())),
        idle_compaction_seconds=delay,
        allow_restart=True,
    )


async def _start_chat(host: RunnerHost, text: str = "Investigate the checkout") -> RunnerClient:
    client = RunnerClient(host.control_socket, host.events_socket)
    result = await client.start_activation(activation_id="chat", role="supervisor", task_ref=None, message=text)
    assert result["status"] == "accepted"
    return client


@pytest.mark.parametrize("follow_up", [False, True])
def test_conversation_runner_starts_ready_without_an_initial_command(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, follow_up: bool
) -> None:
    async def exercise() -> None:
        host = RunnerHost(**_compaction_settings(tmp_path, delay=0), start_idle=True)
        await host.start()
        try:
            client = RunnerClient(host.control_socket, host.events_socket)
            summary = await client.summary()
            assert summary["activation_started"] and summary["agent_phase"] == "idle"
            assert not summary["is_streaming"]
            assert await client.initial_status() == {"status": "absent", "result": None}
            with pytest.raises(RuntimeError, match="does not take an initial prompt"):
                await client.start_activation(
                    activation_id="chat", role="supervisor", task_ref=None, message="Original launch prompt"
                )
            assert host._unprompted_watchdog is None
            assert not any(e["type"] == "agent_start" for e in host.journal.iter_after(0))

            if follow_up:
                assert (await client.send_message("follow-up", "Please check the status."))["status"] == "accepted"
                await _wait_for_runner(lambda: host.driver_summary()["agent_phase"] == "settled")
            assert not any(e.get("command_id") == "initial:chat" for e in host.journal.iter_after(0))
            assert (await client.stop_after_settled("chat"))["status"] == "accepted"
        finally:
            await host.close()

    monkeypatch.setattr(runner_host_module, "UNPROMPTED_TIMEOUT_SECONDS", 0)
    asyncio.run(exercise())


@pytest.mark.parametrize(
    ("tokens", "status", "error"),
    [
        (196_608, "skipped", None),
        (196_609, "failed", "Summarizer failed"),
        (200_000, "failed", "Nothing to compact"),
        (200_000, "timed_out", None),
    ],
)
def test_idle_compaction_checks_each_context_once(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, tokens: int, status: str, error: str | None
) -> None:
    async def exercise() -> None:
        delay = 0.05
        host = RunnerHost(**_compaction_settings(tmp_path, delay=delay, hang=status == "timed_out", tokens=tokens))
        await host.start()
        try:
            rpc = host.rpc
            command = rpc.command
            checks = []
            attempts = []

            async def track_command(kind, **kwargs):
                if kind == "get_session_stats" and asyncio.current_task() is host._compaction_task:
                    checks.append(host._context_sequence)
                elif kind == "compact":
                    # The host deadline and abort grace, not the ordinary RPC timeout, govern compaction.
                    assert kwargs.get("timeout", 30) is None
                    attempts.append(host._context_sequence)
                    if error:
                        return {"success": False, "error": error}
                return await command(kind, **kwargs)

            monkeypatch.setattr(rpc, "command", track_command)
            client = await _start_chat(host)

            async def assert_checked_once(count: int) -> None:
                await _wait_for_runner(lambda: len(checks) >= count and host._compaction_task is None)
                assert checks[-1] == host._compaction_checked == host._context_sequence
                assert host._idle_timer is None
                await asyncio.sleep(3 * delay)
                assert len(checks) == count
                assert len(attempts) == (0 if status == "skipped" else count)

            await assert_checked_once(1)
            if status == "skipped":
                assert not _compactions(host)
            else:
                [done] = _compactions(host)
                assert done["status"] == status
                if error:
                    assert done["error"] == error
            assert (await client.send_message("new-context", "Keep going"))["status"] == "accepted"
            await assert_checked_once(2)
            assert checks[0] < checks[1]
        finally:
            await host.close()

    if status == "timed_out":
        monkeypatch.setattr(runner_host_module, "COMPACTION_TIMEOUT_SECONDS", 0.25)
    asyncio.run(exercise())


def test_pi_compaction_events_do_not_rearm_idle_timer(tmp_path: Path) -> None:
    async def exercise() -> None:
        host = RunnerHost(**_compaction_settings(tmp_path, delay=3600))
        await host.start()
        try:
            await _start_chat(host)
            await _wait_for_runner(lambda: host._idle_timer)
            timer = host._idle_timer
            await host._on_pi_event({"type": "compaction_start", "reason": "manual"})
            await host._on_pi_event({"type": "compaction_end", "reason": "manual", "aborted": True})
            assert host._idle_timer is timer and not timer.cancelled()
        finally:
            await host.close()

    asyncio.run(exercise())


def test_idle_compaction_is_once_per_context_even_across_host_restart(tmp_path: Path) -> None:
    async def exercise() -> None:
        settings = _compaction_settings(tmp_path, delay=0.12)
        host = RunnerHost(**settings)
        await host.start()
        try:
            client = await _start_chat(host, "hold until interrupted")
            await _wait_for_runner(lambda: host.driver_summary()["agent_phase"] == "running")
            await asyncio.sleep(0.16)
            assert not _compactions(host, "started")
            settled_at = time.monotonic()
            await host.rpc.command("abort")  # Fake Pi settles the held turn now.
            await _wait_for_runner(lambda: _compactions(host))
            assert time.monotonic() - settled_at >= settings["idle_compaction_seconds"]
            [first] = _compactions(host)
            assert (first["reason"], first["status"], first["estimatedTokensAfter"]) == ("idle", "succeeded", 100_000)
            [compacted] = [event for event in host.journal.iter_after(0) if event["type"] == "compaction_end"]
            assert (await client.summary())["last_compaction_sequence"] == compacted["sequence"] > 0
            await asyncio.sleep(0.16)
            assert _compactions(host) == [first]
        finally:
            await host.close()

        # Both test hosts use this test's PID. A real restart has a dead prior PID.
        host.driver_socket.with_name("birth.json").unlink()
        restarted = RunnerHost(**settings)
        await restarted.start()
        try:
            await asyncio.sleep(0.16)
            assert _compactions(restarted) == [first]
            assert (await client.summary())["last_compaction_sequence"] == compacted["sequence"]
            assert (await client.send_message("new-turn", "Now review your findings"))["status"] == "accepted"
            await _wait_for_runner(lambda: len(_compactions(restarted)) == 2)
            second = _compactions(restarted)[-1]
            assert second["context_sequence"] > first["context_sequence"] and second["reason"] == "idle"
        finally:
            await restarted.close()

    asyncio.run(exercise())


def test_compact_journal_replays_compaction_cursor_without_the_summary(tmp_path: Path) -> None:
    async def exercise() -> None:
        settings = _compaction_settings(tmp_path, delay=0)
        settings["journal_path"] = tmp_path / "lifecycle.jsonl"
        host = RunnerHost(**settings)
        result = {"summary": "Pi's private compaction summary"}
        await host._on_pi_event({"type": "compaction_end", "result": result})
        await host._on_pi_event({"type": "compaction_end", "result": result, "errorMessage": "Failed"})

        done, failed = host.journal.read_after(0)
        assert done["succeeded"] and "result" not in done
        assert "succeeded" not in failed
        assert host.driver_summary()["last_compaction_sequence"] == done["sequence"] > 0
        assert RunnerHost(**settings).driver_summary()["last_compaction_sequence"] == done["sequence"]

    asyncio.run(exercise())


def test_live_detach_waits_for_settlement_then_compacts_without_stopping(tmp_path: Path) -> None:
    async def exercise() -> None:
        host = RunnerHost(**_compaction_settings(tmp_path, delay=3600))
        await host.start()
        try:
            client = await _start_chat(host, "hold until interrupted")
            await _wait_for_runner(lambda: host.driver_summary()["agent_phase"] == "running")
            await client.compact_detached("chat")
            assert not _compactions(host, "started")
            await host.rpc.command("abort")
            [done] = await _wait_for_runner(lambda: _compactions(host))
            assert (done["reason"], done["status"]) == ("detach", "succeeded")
            await client.compact_detached("chat")
            assert (await client.summary())["phase"] == "running"
            assert (await client.send_message("after-detach", "new turn"))["status"] == "accepted"
            await _wait_for_runner(lambda: host.driver_summary()["agent_phase"] == "settled")
            assert _compactions(host) == [done]
        finally:
            await host.close()

    asyncio.run(exercise())


async def _settled_compaction_host(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    *,
    role: str = "supervisor",
    tokens: int = 200_000,
    **options,
) -> tuple[RunnerHost, AsyncMock, Mock]:
    host = RunnerHost(
        activation_id="chat",
        cwd=tmp_path,
        session_dir=tmp_path / "pi-session",
        journal_path=tmp_path / "events.jsonl",
        control_socket=tmp_path / "control.sock",
        events_socket=tmp_path / "events.sock",
        bazel_cache_dir=tmp_path / "cache",
        role=role,
        **options,
    )
    # Exercise the real runner fences without launching Pi, preparing a Git
    # sandbox, or waiting on a socket, model turn, or idle deadline.
    replies = {
        "prompt": {},
        "get_session_stats": {"contextUsage": {"tokens": tokens}},
        "get_state": {"isStreaming": False},
        "compact": {"tokensBefore": tokens},
    }

    async def reply(kind, **_kwargs):
        return {"success": True, "data": replies[kind]}

    command = AsyncMock(side_effect=reply)
    call_later = Mock(return_value=Mock(spec=asyncio.TimerHandle))
    monkeypatch.setattr(asyncio.get_running_loop(), "call_later", call_later)
    host.rpc = SimpleNamespace(command=command, process=SimpleNamespace(returncode=None))
    host._phase = "running"
    result = await host.send_message({"command_id": "initial:chat", "message": "Check it"}, source="driver")
    assert result["status"] == "accepted"
    await host._on_pi_event({"type": "agent_start"})
    await host._on_pi_event({"type": "message_end", "message": {"role": "assistant", "stopReason": "stop"}})
    await host._on_pi_event({"type": "agent_settled"})
    command.reset_mock()
    return host, command, call_later


@pytest.mark.parametrize(
    ("role", "hibernate"),
    [
        ("critic", False),
        ("mender", False),
        ("search", False),
        ("watchdog", False),
        ("supervisor", False),
        ("mender", True),
    ],
)
def test_stop_skips_compaction_unless_it_hibernates_a_resumable_head(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, role: str, hibernate: bool,
) -> None:
    async def exercise() -> None:
        # A mender can be bound to an earlier Pi transcript and still be one-shot.
        host, command, call_later = await _settled_compaction_host(
            tmp_path, monkeypatch, role=role, resume_pi_session_id="saved-session" if hibernate else None,
        )
        if role == "supervisor":
            assert call_later.call_args.args[0] == 900
        else:
            call_later.assert_not_called()
            reader = asyncio.StreamReader()
            reader.feed_data(b'{"operation":"compact_detached","activation_id":"chat"}\n')
            writer = SimpleNamespace(write=Mock(), drain=AsyncMock(), close=Mock(), wait_closed=AsyncMock())
            await host._driver_client(reader, writer)
            assert json.loads(writer.write.call_args.args[0]) == {"ok": True}
            call_later.assert_not_called()

        settled = host.driver_summary()["settled_sequence"]
        stop = (
            host.request_stop_after_settled("hibernate:chat", hibernate_at=settled)
            if hibernate else host.request_stop_after_settled("stop:chat")
        )
        assert stop["status"] == "accepted"
        assert host._compaction_task is None
        command.assert_not_called()

    asyncio.run(exercise())


def test_resumable_idle_timer_compacts_at_the_scheduled_deadline(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def exercise() -> None:
        host, _, call_later = await _settled_compaction_host(tmp_path, monkeypatch)
        call_later.assert_called_once()
        delay, fire, *args = call_later.call_args.args
        assert delay == 900 and host._compaction_task is None
        fire(*args)
        assert host._compaction_task is not None
        assert (await host._compaction_task)["status"] == "succeeded"
        [done] = _compactions(host)
        assert done["reason"] == "idle"

    asyncio.run(exercise())


@pytest.mark.parametrize(("tokens", "delay"), [(199_999, 900), (200_000, 900), (200_001, 900), (200_001, 0)])
def test_hibernation_compacts_only_above_threshold_and_when_enabled(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, tokens: int, delay: float,
) -> None:
    async def exercise() -> None:
        host, command, call_later = await _settled_compaction_host(
            tmp_path, monkeypatch, idle_compaction_seconds=delay, tokens=tokens, min_compaction_tokens=200_000,
        )
        settled = host.driver_summary()["settled_sequence"]
        stop = host.request_stop_after_settled("hibernate:chat", hibernate_at=settled)
        if delay:
            assert stop["status"] == "compacting"
            assert host._compaction_task is not None
            result = await host._compaction_task
            assert result["status"] == ("succeeded" if tokens > 200_000 else "skipped")
            stop = host.request_stop_after_settled("hibernate:chat", hibernate_at=settled)
        else:
            call_later.assert_not_called()
            command.assert_not_called()
        assert stop["status"] == "accepted"
        assert [event["reason"] for event in _compactions(host, "started")] == (
            ["detach"] if delay and tokens > 200_000 else []
        )

    asyncio.run(exercise())


def test_manual_compact_ignores_automatic_compaction_policy(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    async def exercise() -> None:
        host, command, call_later = await _settled_compaction_host(
            tmp_path, monkeypatch, idle_compaction_seconds=0, tokens=1000,
        )
        assert await host.run_slash({"command_id": "slash:compact", "message": "/compact"}) == {
            "feedback": "Pi compacted the session context."
        }
        assert [call.args[0] for call in command.await_args_list] == ["get_state", "compact"]
        call_later.assert_not_called()
        [done] = _compactions(host)
        assert (done["reason"], done["status"]) == ("owner", "succeeded")

    asyncio.run(exercise())


@pytest.mark.parametrize("hang", [False, True])
def test_hibernation_compacts_before_acknowledging_and_does_not_hang(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, hang: bool
) -> None:
    async def exercise() -> None:
        host = RunnerHost(**_compaction_settings(tmp_path, delay=3600, hang=hang))
        await host.start()
        serving = asyncio.create_task(host.serve())
        try:
            client = await _start_chat(host)
            settled = await _wait_for_runner(lambda: host.driver_summary()["settled_sequence"])
            assert (await client.stop_after_settled("chat", hibernate_at=settled))["status"] == "compacting"
            assert (await _stop_waiting_for_compaction(client, "chat", hibernate_at=settled))["status"] == "accepted"
            await asyncio.wait_for(serving, timeout=1)
            [done] = _compactions(host)
            assert done["reason"] == "detach"
            assert done["status"] == ("timed_out" if hang else "succeeded")
            [stopped] = [event for event in host.journal.iter_after(0) if event["type"] == "runner_stop_requested"]
            assert done["sequence"] < stopped["sequence"]
        finally:
            serving.cancel()
            await asyncio.gather(serving, return_exceptions=True)
            await host.close()
        with pytest.raises(OSError):
            await client.stop_after_settled("chat")

    if hang:
        monkeypatch.setattr(runner_host_module, "COMPACTION_TIMEOUT_SECONDS", 0.25)
    asyncio.run(exercise())


@pytest.mark.parametrize("abort_mode", ["hangs", "ack-only"])
def test_unconfirmed_compaction_keeps_stop_pending_until_pi_exits(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, abort_mode: str
) -> None:
    async def exercise() -> None:
        settings = _compaction_settings(tmp_path, delay=3600, hang=True)
        settings["extra_args"] += (f"--fake-compact-abort-{abort_mode}",)
        host = RunnerHost(**settings)
        task = asyncio.create_task(run_host(host))
        closing, allow_exit = asyncio.Event(), asyncio.Event()
        try:
            await _wait_for_runner(host.driver_socket.is_socket)
            rpc = host.rpc
            close_pi = rpc.close

            async def hold_pi_open(*, timeout):
                closing.set()
                await allow_exit.wait()
                await close_pi(timeout=timeout)

            monkeypatch.setattr(rpc, "close", hold_pi_open)
            client = await _start_chat(host)
            settled = await _wait_for_runner(lambda: host.driver_summary()["settled_sequence"])
            assert (await client.stop_after_settled("chat", hibernate_at=settled))["status"] == "compacting"
            await asyncio.wait_for(closing.wait(), timeout=5)
            [result] = _compactions(host)
            assert (result["status"], result["recovery"]) == ("timed_out", "stopping_runner")
            assert rpc.process.returncode is None
            assert (await client.stop_after_settled("chat", hibernate_at=settled))["status"] == "compacting"
            assert not task.done()

            allow_exit.set()
            await asyncio.wait_for(task, timeout=5)
            assert rpc.process.returncode is not None
            with pytest.raises(OSError):
                await client.stop_after_settled("chat")
        finally:
            allow_exit.set()
            if not task.done():
                task.cancel()
                await asyncio.gather(task, return_exceptions=True)

    monkeypatch.setattr(runner_host_module, "COMPACTION_TIMEOUT_SECONDS", 0.25)
    monkeypatch.setattr(runner_host_module, "COMPACTION_ABORT_TIMEOUT_SECONDS", 0.25)
    asyncio.run(exercise())


def test_a_prompt_arriving_during_compaction_is_delivered_after_it(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    async def exercise() -> None:
        host = RunnerHost(**_compaction_settings(tmp_path, delay=3600, hang=True))
        await host.start()
        try:
            client = await _start_chat(host)
            await client.compact_detached("chat")
            await _wait_for_runner(lambda: _compactions(host, "started"))
            assert (await client.send_message("follow-up", "Please continue"))["status"] == "accepted"
            [done] = _compactions(host)
            [prompt] = [event for event in host.journal.iter_after(0) if event.get("type") == "owner_message"]
            assert done["status"] == "timed_out" and done["sequence"] < prompt["sequence"]
            assert (await client.summary())["last_compaction_sequence"] == 0
        finally:
            await host.close()

    monkeypatch.setattr(runner_host_module, "COMPACTION_TIMEOUT_SECONDS", 0.25)
    asyncio.run(exercise())


@pytest.mark.parametrize("live_cursor", [6, 7], ids=["offline-first-delta", "live-first-delta"])
def test_web_restart_replays_legacy_journal_without_repersisting_spam(
    tmp_path: Path, monkeypatch, live_cursor: int
) -> None:
    sid = "buer-001"
    state = tmp_path / "state.sqlite3"
    root = tmp_path / "activations"
    monkeypatch.setenv("FIRESTORM_STATE", str(state))
    monkeypatch.setenv("FIRESTORM_RUNNER_ROOT", str(root))
    journal = EventJournal(root / sid / "events.jsonl", sid)

    def at(seconds: int) -> datetime:
        return datetime.fromtimestamp(seconds, UTC)

    def append(seconds: int, event: dict) -> dict:
        monkeypatch.setattr(EventJournal, "_timestamp", staticmethod(lambda: at(seconds).isoformat()))
        return journal.append(event)

    delta = {"type": "message_update", "assistantMessageEvent": {"type": "text_delta"}}
    prefix = [
        append(1, {"type": "command_intent", "command_id": "opening"}),
        append(2, {"type": "command_result", "command_id": "opening", "status": "accepted"}),
        append(3, {"type": "runner_ready"}),
        append(30, {"type": "agent_start", "causal_command_id": "opening"}),
        append(35, delta),  # Must not bleed across the next turn_start.
        append(40, {"type": "turn_start"}),
        append(50, delta),
    ]

    async def tail(after, *, activity: bool):
        assert after == 0 and activity is True
        for record in prefix[:live_cursor]:
            yield record
        raise asyncio.CancelledError

    old_store = Store(state)
    try:
        _register_demo_job(old_store)
        # Recreate the pre-upgrade session schema with the activation still registered.
        with old_store.db:
            old_store.db.execute("ALTER TABLE agent_session DROP COLUMN runner_first_output_at")
    finally:
        old_store.db.close()

    live = Runtime()
    try:
        with pytest.raises(asyncio.CancelledError):
            asyncio.run(live._tail_runner(sid, SimpleNamespace(tail=tail)))
        assert live.store.console_session(sid)["runner_cursor"] == live_cursor
        assert [event["runner_sequence"] for event in live.store.events(sid)] == [1, 2, 3, 4, 6]
    finally:
        live.store.db.close()

    for seconds, event in (
        (
            52,
            {
                "type": "message_start",
                "message": {"role": "toolResult", "toolCallId": "call-1", "content": ["start-copy"]},
            },
        ),
        (53, {"type": "tool_execution_update", "toolCallId": "call-1", "partialResult": {"content": ["chunk"]}}),
        (55, delta),
        (60, {"type": "message_end", "message": {"role": "assistant", "content": ["final"]}}),
        (
            61,
            {
                "type": "turn_end",
                "message": {"content": ["turn-copy"]},
                "toolResults": ["result-copy"],
                "outcome": "ok",
            },
        ),
        (70, {"type": "agent_end", "messages": ["agent-copy"], "willRetry": True}),
        (71, {"type": "agent_settled", "aborted": False}),
    ):
        append(seconds, event)
    journal_before = journal.path.read_bytes()
    runtime = Runtime()
    try:
        runtime._replay_runner_journal(sid)
        assert runtime.store.console_session(sid)["runner_cursor"] == journal.sequence
        records = runtime.store.events(sid)
        assert [(event["runner_sequence"], event["type"]) for event in records] == [
            (1, "command_intent"),
            (2, "command_result"),
            (3, "runner_ready"),
            (4, "agent_start"),
            (6, "turn_start"),
            (8, "message_start"),
            (11, "message_end"),
            (12, "turn_end"),
            (13, "agent_end"),
            (14, "agent_settled"),
        ]
        assert records[1]["command_id"] == records[3]["causal_command_id"] == "opening"
        assert records[5]["message"] == {"role": "toolResult", "toolCallId": "call-1"}
        assert records[6]["first_output_at"] == at(50).isoformat()
        assert records[7]["outcome"] == "ok" and "message" not in records[7] and "toolResults" not in records[7]
        assert records[8]["willRetry"] is True and "messages" not in records[8]
        assert journal.path.read_bytes() == journal_before
        assert not runtime.store.append_runner_event(sid, prefix[-1])
        with pytest.raises(ValueError, match="sequence has a gap"):
            runtime.store.append_runner_event(sid, {**prefix[-1], "sequence": journal.sequence + 2})
        assert runtime.store.events(sid) == records

        path = tmp_path / "dispatch.sqlite3"
        dispatch_store = DispatchStore(path).watches
        with dispatch_store.db:
            dispatch_store.q.insert_dispatch_head(
                activation_id=sid, watch_id="demo-job", session_root="", started_at=at(1).isoformat(), goal_digest=""
            )
        duty_records.project(dispatch_store, runtime.store, "demo-job", at(80), {})
        rollup = duty_records.read(path, runtime.store, "demo-job", at(1), at(80))["rollup"]
        assert (rollup["before_output_s"], rollup["streaming_s"]) == (10, 10)
    finally:
        runtime.store.db.close()


def test_guarded_notice_requires_a_fresh_compaction_cursor(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    async def exercise() -> None:
        host = RunnerHost(**_compaction_settings(tmp_path, delay=3600))
        entered, release = asyncio.Event(), asyncio.Event()
        await host.start()
        try:
            client = await _start_chat(host)
            rpc = host.rpc.command

            async def command(kind, **kwargs):
                if kind == "get_commands":
                    commands = [{"name": "firestorm-notice", "source": "extension"}]
                    return {"success": True, "data": {"commands": commands}}
                if kind == "prompt" and kwargs["message"].startswith("/firestorm-notice "):
                    return {"success": True, "data": {"disposition": "handled"}}
                if kind == "compact":
                    entered.set()
                    await release.wait()
                return await rpc(kind, **kwargs)

            monkeypatch.setattr(host.rpc, "command", command)
            before = (await client.summary())["last_compaction_sequence"]
            assert before == 0
            await client.compact_detached("chat")
            await asyncio.wait_for(entered.wait(), timeout=2)

            notice = "wake:prime:1"
            reply = await asyncio.wait_for(client.send_notice(notice, "stale", expected_compaction_sequence=before), 2)
            assert reply["status"] == "compaction_changed"
            assert not [e for e in host.journal.iter_after(0) if e.get("command_id") == notice]

            release.set()
            await _wait_for_runner(lambda: host._compaction_task is None)
            [finished] = [e for e in host.journal.iter_after(0) if e["type"] == "compaction_end"]
            after = (await client.summary())["last_compaction_sequence"]
            assert after == finished["sequence"] > before
            stale = await client.send_notice(notice, "stale", expected_compaction_sequence=before)
            assert stale["status"] == "compaction_changed"
            fresh = await client.send_notice(notice, "fresh snapshot", expected_compaction_sequence=after)
            assert fresh["status"] == "accepted"
            [admitted] = [e for e in host.journal.iter_after(0) if e["type"] == "firestorm_notice"]
            assert admitted["message"] == "fresh snapshot" and admitted["sequence"] > after
        finally:
            release.set()
            await host.close()

    asyncio.run(exercise())


@pytest.mark.parametrize("supports_context_notice", [True, False])
def test_guarded_delta_carries_a_compaction_snapshot(tmp_path: Path, supports_context_notice: bool) -> None:
    async def exercise() -> None:
        host = RunnerHost(**_compaction_settings(tmp_path, delay=3600))
        calls = []
        commands = [{"name": "firestorm-notice", "source": "extension"}]
        if supports_context_notice:
            commands.append({"name": "firestorm-context-notice", "source": "extension"})

        async def command(kind, **fields):
            if kind == "get_commands":
                return {"success": True, "data": {"commands": commands}}
            calls.append((kind, fields["message"]))
            return {"success": True, "data": {"disposition": "handled"}}

        host.rpc = SimpleNamespace(command=command)
        host._phase = "running"
        await host._on_pi_event({"type": "agent_settled"})
        wake = {"command_id": "wake:prime:1", "message": "delta", "expected_compaction_sequence": 0}
        snapshot = "<objective>Current objective.</objective>"
        wake["compaction_context"] = snapshot
        assert (await host.send_message(wake, source="notice"))["status"] == "accepted"
        [(kind, argument)] = calls
        slash, payload = argument.split(" ", 1)
        assert kind == "prompt"
        if supports_context_notice:
            assert slash == "/firestorm-context-notice"
            assert json.loads(payload) == {"message": "delta", "compactionContext": snapshot}
            [notice] = [e for e in host.journal.iter_after(0) if e["type"] == "firestorm_notice"]
            assert notice["message"] == "delta"
            assert "compaction_context" not in notice
        else:
            assert slash == "/firestorm-notice"
            assert json.loads(payload) == f"delta\n\n{snapshot}"

    asyncio.run(exercise())


def test_runner_close_drains_open_tail_with_terminal_event(tmp_path: Path) -> None:
    async def exercise() -> None:
        root = tmp_path / "runner"
        host = RunnerHost(
            activation_id="tail-close",
            cwd=tmp_path,
            session_dir=root / "pi-session",
            journal_path=root / "events.jsonl",
            control_socket=root / "control.sock",
            events_socket=root / "events.sock",
            executable=str(FAKE_PI),
        )
        await host.start()
        tail = RunnerClient(root / "control.sock", root / "events.sock").tail(0)
        try:
            started = await asyncio.wait_for(anext(tail), timeout=2)
            assert started["type"] == "runner_started"
            # The workspace, and the directory Pi itself runs in, where a relative path it names starts: this
            # fixture's read-only sandbox runs Pi in its private directory beside the session.
            private = control_cwd((root / "pi-session").resolve())
            assert (started["cwd"], started["pi_cwd"]) == (str(tmp_path), str(private))
            closing = asyncio.create_task(host.close())
            observed = []
            while True:
                event = await asyncio.wait_for(anext(tail), timeout=5)
                observed.append(event["type"])
                if event["type"] == "runner_stopped":
                    break
            await tail.aclose()
            await asyncio.wait_for(closing, timeout=5)
            assert observed[-1] == "runner_stopped"
        finally:
            await tail.aclose()
            if host._phase != "exited":
                await asyncio.wait_for(host.close(), timeout=5)

    asyncio.run(exercise())


def test_driver_starts_only_its_bound_activation_once_and_replays_events(tmp_path: Path) -> None:
    async def exercise() -> None:
        root = tmp_path / "mender-a"
        host = RunnerHost(
            activation_id="mender-a",
            role="supervisor",
            bazel_cache_dir=Path("cache"),
            task_ref="span:1",
            task_revision=7,
            cwd=tmp_path,
            session_dir=root / "pi-session",
            artifact_root=root / "artifacts",
            journal_path=root / "events.jsonl",
            control_socket=root / "control.sock",
            events_socket=root / "events.sock",
            executable=str(FAKE_PI),
            request_parameters_json='{"temperature":0.25,"max_output_tokens":4096}',
        )
        await host.start()
        try:
            configured = next(
                event for event in host.journal.iter_after(0) if event["type"] == "activation_bridge_configured"
            )
            assert configured["model_parameters"] == {"temperature": 0.25, "max_output_tokens": 4096}
            client = RunnerClient(root / "control.sock", root / "events.sock")
            summary = await client.summary()
            assert (summary["role"], summary["task_ref"]) == ("supervisor", "span:1")
            with pytest.raises(RuntimeError, match="does not match runner binding"):
                await client.start_activation(
                    activation_id="mender-a", role="supervisor", task_ref="other", task_revision=None, message="Work"
                )
            prompt = "Repair the test.\n" + "ready task\n" * 500
            assert (
                await client.start_activation(
                    activation_id="mender-a", role="supervisor", task_ref="span:1", task_revision=None, message=prompt
                )
            )["status"] == "accepted"
            assert (
                await client.start_activation(
                    activation_id="mender-a", role="supervisor", task_ref="span:1", task_revision=None, message=prompt
                )
            )["status"] == "accepted"
            assert sum(event["type"] == "activation_prompt" for event in host.journal.iter_after(0)) == 1
            with pytest.raises(RuntimeError, match="different payload"):
                await client.start_activation(
                    activation_id="mender-a", role="supervisor", task_ref="span:1", task_revision=None, message="Other"
                )
            second = RunnerClient(root / "control.sock", root / "events.sock")
            denied = await second._request(second.driver_socket, {"operation": "tail", "after": 0})
            assert denied["ok"] is False and denied["error"] == "unsupported driver operation"
        finally:
            await host.close()

    asyncio.run(exercise())


def test_runner_passes_persisted_images_and_bridge_env_to_pi(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("FIRESTORM_BRIDGE_URL", "http://firestorm-test")

    async def exercise() -> None:
        runner_root = tmp_path / "activation-image"
        artifact_root = runner_root / "artifacts"
        artifact_root.mkdir(parents=True)
        token_file = runner_root / "activation.token"
        token_file.write_text("test-secret-token")
        image_data = b"\x89PNG\r\n\x1a\nprototype"
        digest = hashlib.sha256(image_data).hexdigest()
        (artifact_root / f"{digest}.png").write_bytes(image_data)
        host = RunnerHost(
            activation_id="activation-image",
            cwd=tmp_path,
            session_dir=runner_root / "pi-session",
            artifact_root=artifact_root,
            journal_path=runner_root / "events.jsonl",
            control_socket=runner_root / "control.sock",
            events_socket=runner_root / "events.sock",
            activation_token_file=token_file,
            executable=str(FAKE_PI),
        )
        await host.start()
        try:
            bridge = next(
                event for event in host.journal.iter_after(0) if event["type"] == "activation_bridge_configured"
            )
            assert bridge["configured"] is True and "test-secret-token" not in str(bridge)
            client = RunnerClient(runner_root / "control.sock", runner_root / "events.sock")
            result = await client.send_message(
                "image-command",
                "What is in this picture?",
                [{"id": f"{digest}.png", "mime_type": "image/png", "name": "sample.png"}],
            )
            assert result["status"] == "accepted"
            events = host.journal.read_after(0)
            received = next(event for event in events if event["type"] == "images_received")
            assert received["count"] == 1 and received["mime_types"] == ["image/png"]
            user_turn = next(
                event
                for event in events
                if event["type"] == "message_end" and event.get("message", {}).get("role") == "user"
            )
            image_block = next(part for part in user_turn["message"]["content"] if part.get("type") == "image")
            assert "data" not in image_block and user_turn["attachments"][0]["sha256"] == digest
        finally:
            await host.close()

    asyncio.run(exercise())


def test_queued_mixed_uploads_keep_their_own_transcript_attachments(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    async def exercise() -> None:
        artifacts = tmp_path / "artifacts"
        artifacts.mkdir()

        def save_artifact(name: str, mime: str, data: bytes) -> dict:
            artifact_id = hashlib.sha256(data).hexdigest() + Path(name).suffix
            (artifacts / artifact_id).write_bytes(data)
            return {"id": artifact_id, "name": name, "mime_type": mime}

        notes = save_artifact("notes.md", "text/markdown", b"# The same notes")
        screenshots = [save_artifact(f"{n}.png", "image/png", b"\x89PNG\r\n\x1a\n" + str(n).encode()) for n in (1, 2)]
        host = RunnerHost(
            activation_id="activation-queued-uploads",
            cwd=tmp_path,
            session_dir=tmp_path / "pi-session",
            artifact_root=artifacts,
            journal_path=tmp_path / "events.jsonl",
            control_socket=tmp_path / "control.sock",
            events_socket=tmp_path / "events.sock",
            executable=str(FAKE_PI),
        )
        await host.start()
        original_command = host.rpc.command
        queued = []

        async def queue_steer(kind, **fields):
            if kind != "steer":
                return await original_command(kind, **fields)
            queued.append(fields)
            return {"success": True, "data": {"disposition": "queued"}}

        monkeypatch.setattr(host.rpc, "command", queue_steer)
        try:
            await host._on_pi_event({"type": "agent_start"})
            client = RunnerClient(tmp_path / "control.sock", tmp_path / "events.sock")
            for screenshot in screenshots:
                result = await client.send_message(screenshot["name"], "Review this", [notes, screenshot])
                assert result["status"] == "accepted"
            assert len(queued) == 2
            await host._on_pi_event({"type": "queue_update", "steering": [fields["message"] for fields in queued]})
            # A page opened now draws what Pi holds as the director typed it, not its attachment markers.
            # A page opened now draws what Pi holds as the director typed it, each with its send's key.
            assert host.snapshot()["queued_prompts"] == [
                {"key": screenshot["name"], "text": "Review this", "truncated": False} for screenshot in screenshots
            ]
            for fields, screenshot in zip(queued, screenshots, strict=True):
                assert base64.b64decode(fields["images"][0]["data"]) == (artifacts / screenshot["id"]).read_bytes()
                # Pi can resize screenshots before echoing the prompt back.
                content = [
                    {"type": "text", "text": fields["message"] + "\n\n[Image resized by Pi]"},
                    {**fields["images"][0], "data": base64.b64encode(b"resized").decode()},
                ]
                for event_type in ("message_start", "message_end"):
                    await host._on_pi_event({"type": event_type, "message": {"role": "user", "content": content}})
            events = host.journal.read_after(0)
            queue = next(event for event in events if event["type"] == "queue_update")
            assert queue["steering"] == ["Review this", "Review this"]
            for event_type in ("message_start", "message_end"):
                echoes = [e for e in events if e["type"] == event_type and e.get("message", {}).get("role") == "user"]
                assert [[a["id"] for a in e["attachments"]] for e in echoes] == [
                    [notes["id"], screenshot["id"]] for screenshot in screenshots
                ]
                assert all(e["message"]["content"][0]["text"] == "Review this" for e in echoes)
            await host._on_pi_event({"type": "queue_update", "steering": [queued[1]["message"]]})
            # A turn aborted by a cancelled tool settles with steering still held: settling lets nothing go.
            await host._on_pi_event({"type": "agent_settled", "aborted": True})
            assert [item["key"] for item in host.snapshot()["queued_prompts"]] == [screenshots[1]["name"]]
            await host._on_pi_event({"type": "queue_update", "steering": []})
            assert host.snapshot()["queued_prompts"] == []
            # Each change to what Pi holds is journaled by send key: a page settles a held send as its key leaves.
            held = [e["command_ids"] for e in host.journal.read_after(0) if e["type"] == "pi_queue"]
            assert held == [[s["name"] for s in screenshots], [screenshots[1]["name"]], []]
        finally:
            await host.close()

    asyncio.run(exercise())


def test_dispatcher_launch_delivers_text_attachment_from_separate_web_state(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    instance_root = tmp_path / "dispatch"
    web_state = tmp_path / "web" / "state.sqlite3"
    config = tmp_path / "dispatch.json"
    config.write_text(json.dumps({"instance_root": str(instance_root), "web_state": str(web_state)}))
    monkeypatch.setenv("FIRESTORM_STATE", str(web_state))
    monkeypatch.setenv("FIRESTORM_RUNNER_ROOT", str(instance_root / "activations"))
    monkeypatch.setenv("FIRESTORM_WORKSPACE_ROOT", str(tmp_path))
    monkeypatch.setenv("FIRESTORM_RUNNER_BIN", "test-runner")
    monkeypatch.delenv("FIRESTORM_SCHEMA_MANAGED", raising=False)
    commands = []

    def capture_launch(_tmux, *, activation_id, command, **_kwargs):
        commands.append(command)
        return TmuxActivation(activation_id, "test", None, (), True)

    async def launch_test_session(service):
        service.manager.launch(
            activation_id="buer-001", cwd=tmp_path, pi=str(FAKE_PI), bazel_cache_dir=tmp_path / "cache"
        )
        return {"collected": 0, "sweep": 0}

    monkeypatch.setattr(TmuxSessionManager, "launch", capture_launch)
    monkeypatch.setattr(dispatch.WatchService, "run_once", launch_test_session)
    monkeypatch.setattr(runner_host_module, "prepare_session_sandbox", lambda *a, **kw: None)

    async def exercise() -> None:
        runtime = Runtime()
        _register_demo_job(runtime.store)

        async def send_upload(host: RunnerHost) -> None:
            await host.start()
            try:
                notes = base64.b64encode("Dispatch attachment: café\n".encode()).decode()
                result = await runtime.message(
                    "buer-001",
                    "Read these notes",
                    "dispatch-attachment",
                    [{"name": "notes.md", "mime_type": "", "data": notes}],
                )
                assert result == {"status": "accepted", "duplicate": False}, runtime.store.events("buer-001")
            finally:
                await host.close()

        try:
            monkeypatch.setattr(runner_main, "run_host", send_upload)
            assert await dispatch._run(SimpleNamespace(config=config, once=True, interval=1)) == 0
            ([_, *argv],) = commands
            await runner_main._run(runner_main._parser().parse_args(argv))
        finally:
            runtime.store.db.close()

    asyncio.run(exercise())


@pytest.mark.parametrize(
    ("message", "include_text", "include_image"),
    [("Review this proof", True, True), ("", True, False), ("", False, True)],
)
def test_web_runtime_restart_reconnects_to_live_runner_without_duplicate_prompt(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, message: str, include_text: bool, include_image: bool
) -> None:
    async def exercise() -> None:
        state_root = tmp_path / "state"
        runner_root = tmp_path / "runners"
        activation_root = runner_root / "buer-001"
        artifact_root = state_root / "artifacts"
        monkeypatch.setenv("FIRESTORM_STATE", str(state_root / "state.sqlite3"))
        monkeypatch.setenv("FIRESTORM_RUNNER_ROOT", str(runner_root))
        host = RunnerHost(
            activation_id="buer-001",
            cwd=tmp_path,
            session_dir=activation_root / "pi-session",
            artifact_root=artifact_root,
            journal_path=activation_root / "events.jsonl",
            control_socket=activation_root / "control.sock",
            events_socket=activation_root / "events.sock",
            executable=str(FAKE_PI),
        )
        await host.start()
        runtime = Runtime()
        _register_demo_job(runtime.store)
        try:
            await runtime.start_runner_tails()
            image_data = b"\x89PNG\r\n\x1a\nweb-to-runner"
            notes = "# Notes\nUTF-8: café 雪\n"
            uploads = []
            if include_text:
                uploads.append(
                    {"name": 'draft "notes".md', "mime_type": "", "data": base64.b64encode(notes.encode()).decode()}
                )
            if include_image:
                uploads.append(
                    {"name": "proof.png", "mime_type": "image/png", "data": base64.b64encode(image_data).decode()}
                )
            command = host.rpc.command
            on_event = host.rpc.on_event
            sent = []

            async def record_command(kind, **fields):
                if kind in {"prompt", "steer"}:
                    sent.append(fields)
                return await command(kind, **fields)

            async def echo_with_resize_hint(event):
                user = event.get("message", {})
                if include_image and event["type"] == "message_end" and user.get("role") == "user":
                    user["content"][0]["text"] += "\n\n[Image resized by Pi]"
                await on_event(event)

            monkeypatch.setattr(host.rpc, "command", record_command)
            monkeypatch.setattr(host.rpc, "on_event", echo_with_resize_hint)
            result = await runtime.message("buer-001", message, "web-runner-command", uploads)
            assert result["status"] == "accepted"
            (fields,) = sent
            # Every file is kept beside the transcript and named by path; small text is in the prompt as well.
            kept = (activation_root / "files" / "attachments").resolve()
            if include_text:
                prefix = message or "Attached files:"
                notes_path = kept / f"{hashlib.sha256(notes.encode()).hexdigest()[:12]}-draft__notes_.md"
                assert fields["message"].startswith(
                    f'{prefix}\n\n<attached_file name="draft &quot;notes&quot;.md" path="{notes_path}"'
                    f' bytes="{len(notes.encode())}">\n{notes}\n</attached_file>'
                )
                assert notes_path.read_text() == notes
            if include_image:
                image_path = kept / f"{hashlib.sha256(image_data).hexdigest()[:12]}-proof.png"
                block = f'<attached_file name="proof.png" path="{image_path}" bytes="{len(image_data)}">\n'
                assert f"{block}Sent with this message as an image.\n</attached_file>" in fields["message"]
                assert fields["message"].startswith(message or ("See attached images." if not include_text else ""))
                assert image_path.read_bytes() == image_data
                assert fields["images"] == [{"type": "image", "data": uploads[-1]["data"], "mimeType": "image/png"}]
            else:
                assert "images" not in fields
            for _ in range(100):
                seen = [
                    event
                    for event in runtime.store.events("buer-001")
                    if event.get("type") == "message_end"
                    and isinstance(event.get("message"), dict)
                    and event["message"].get("role") == "user"
                ]
                if seen:
                    break
                await asyncio.sleep(0.01)
            assert seen
            assert [item["name"] for item in seen[-1]["attachments"]] == [upload["name"] for upload in uploads]
            expected_content = [{"type": "text", "text": message if include_text else "See attached images."}]
            if include_image:
                expected_content.append({"type": "image", "mimeType": "image/png"})
            assert seen[-1]["message"]["content"] == expected_content
            assert "<attached_file" not in json.dumps(seen[-1])
            if include_text:
                text_artifact = runtime.store.artifact(seen[-1]["attachments"][0]["id"])
                assert text_artifact["mime_type"] == "text/markdown"
                assert Path(text_artifact["path"]).read_text() == notes
            if include_image:
                image_artifact = runtime.store.artifact(seen[-1]["attachments"][-1]["id"])
                assert image_artifact["mime_type"] == "image/png"
                assert Path(image_artifact["path"]).read_bytes() == image_data

            first_cursor = runtime.store.console_session("buer-001")["runner_cursor"]
            pi_pid = host.rpc.process.pid
            await runtime.stop_runner_tails()
            runtime.store.db.close()
            runtime = Runtime()
            await runtime.start_runner_tails()
            duplicate = await runtime.message("buer-001", message, "web-runner-command", uploads)
            assert duplicate == {"status": "accepted", "duplicate": True}
            await asyncio.sleep(0.05)
            assert runtime.store.console_session("buer-001")["runner_cursor"] >= first_cursor
            assert sum(event.get("type") == "command_intent" for event in host.journal.iter_after(0)) == 1
            assert host.rpc.process.pid == pi_pid and host.rpc.process.returncode is None
        finally:
            await runtime.stop_runner_tails()
            runtime.store.db.close()
            await host.close()

    asyncio.run(exercise())


def test_consultation_revisions_options_and_activation_token_auth(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    async def exercise() -> None:
        monkeypatch.setenv("FIRESTORM_STATE", str(tmp_path / "state.sqlite3"))
        runner_root = tmp_path / "activations"
        monkeypatch.setenv("FIRESTORM_RUNNER_ROOT", str(runner_root))
        activation_root = runner_root / "buer-001"
        activation_root.mkdir(parents=True)
        (activation_root / "activation.token").write_text("private-token")
        runtime = Runtime()
        _register_demo_job(runtime.store, role="implementer")
        monkeypatch.setattr(app_module, "runtime", runtime, raising=False)
        details = {
            "decision_needed": "May this compatibility adapter change?",
            "understanding": "The consumer contract should remain stable.",
            "options": [
                {"id": "preserve", "label": "Preserve", "consequence": "Keep internal.", "recommended": True},
                {"id": "expand", "label": "Expand", "consequence": "Migrate callers."},
            ],
            "unresolved_reason": "Repository instructions do not define this API boundary.",
            "affected_assignments": ["assignment-a"],
        }
        try:
            payload = {
                "activation_id": "buer-001",
                "idempotency_key": "pi-tool-call-1",
                "title": "API compatibility",
                "question": "Should the adapter stay private?",
                **details,
            }
            denied = SimpleNamespace(
                headers={"authorization": "Bearer wrong"}, path_params={}, json=lambda: asyncio.sleep(0, result=payload)
            )
            assert (await app_module.agent_consult(denied)).status_code == 401
            authed = SimpleNamespace(
                headers={"authorization": "Bearer private-token"},
                path_params={},
                json=lambda: asyncio.sleep(0, result=payload),
            )
            first = await app_module.agent_consult(authed)
            assert first.status_code == 200
            cid = json.loads(first.body)["consultation_id"]
            dup = await app_module.agent_consult(authed)
            assert json.loads(dup.body)["consultation_id"] == cid

            runtime.runner_root = None
            reply = await runtime.reply(
                "demo-job", "Keep it internal.", "owner-reply-1", consultation_id=cid, expected_revision=1
            )
            assert reply["status"] == "accepted" and runtime.store.consultation_by_id(cid)["state"] == "discussing"

            await runtime.question(
                "demo-job",
                "Confirm boundary",
                "Apply only to internal adapter?",
                details=details,
                session_id="buer-001",
                idempotency_key="agent-question-2",
            )
            assert runtime.store.consultation_by_id(cid)["revision"] == 2
            with pytest.raises(ValueError, match="stale consultation revision"):
                await runtime.reply(
                    "demo-job", "", "stale-option", consultation_id=cid, expected_revision=1, option_id="preserve"
                )
            with pytest.raises(ValueError, match="option is not part"):
                await runtime.reply(
                    "demo-job", "", "wrong-option", consultation_id=cid, expected_revision=2, option_id="old-option"
                )
            chosen = await runtime.reply(
                "demo-job", "", "owner-option-2", consultation_id=cid, expected_revision=2, option_id="preserve"
            )
            assert chosen["status"] == "applied" and chosen["decision_revision"] == 1
            assert runtime.store.job("demo-job")["state"] == "running"
            status_req = Request(
                {
                    "type": "http",
                    "method": "GET",
                    "scheme": "http",
                    "path": f"/consultations/{cid}",
                    "query_string": b"",
                    "headers": [],
                    "path_params": {"consultation_id": cid},
                }
            )
            assert json.loads((await app_module.consultation_status(status_req)).body)["pending_applications"] == 0
        finally:
            runtime.store.db.close()

    asyncio.run(exercise())


@pytest.mark.skipif(shutil.which("tmux") is None, reason="tmux integration requires a local tmux binary")
def test_libtmux_reuses_an_existing_activation_instead_of_relaunching(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    fake_runner = tmp_path / "fake-runner"
    fake_runner.write_text("#!/bin/sh\nsleep 60\n")
    fake_runner.chmod(0o755)
    monkeypatch.chdir(tmp_path)
    manager = ActivationManager(instance_root=Path("i"), runner_command=[str(fake_runner)])
    try:
        first = manager.launch(
            activation_id="activation-2", cwd=tmp_path, role="supervisor", bazel_cache_dir=tmp_path / "cache"
        )
        second = manager.launch(
            activation_id="activation-2", cwd=tmp_path, role="supervisor", bazel_cache_dir=tmp_path / "cache"
        )
        assert first.tmux.created and not second.tmux.created
        assert first.tmux.pane_id == second.tmux.pane_id
        assert first.token_file.read_text() == second.token_file.read_text()
        assert first.token_file.stat().st_mode & 0o777 == 0o600
        with pytest.raises(ValueError, match="unsafe"):
            manager.launch(activation_id="../escape", cwd=tmp_path)
    finally:
        subprocess.run(["tmux", "-S", str(manager.tmux.socket_path), "kill-server"], check=False, capture_output=True)


@pytest.mark.skipif(shutil.which("tmux") is None, reason="tmux integration requires a local tmux binary")
def test_critic_launch_transports_large_system_prompt_through_tmux(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    # Capture the real pane's argv, then feed it to the runner without starting Pi.
    fake_runner = tmp_path / "fake-runner"
    fake_runner.write_text(
        "#!/bin/sh\nprintf '%s\\0' \"$@\" > runner-args.tmp\nmv runner-args.tmp runner-args\nexec sleep 60\n"
    )
    fake_runner.chmod(0o755)
    monkeypatch.chdir(tmp_path)
    manager = ActivationManager(instance_root=Path("i"), runner_command=[str(fake_runner)])
    system_prompt = "# Trusted instructions\n" + "Review only the pinned patch’s changes.\n" * 500
    assert len(system_prompt.encode("utf-8")) > 16_380  # tmux 3.8's packed argument limit
    try:
        activation = manager.launch(
            activation_id="critic-test",
            cwd=tmp_path,
            role="critic",
            bazel_cache_dir=tmp_path / "cache",
            system_prompt=system_prompt,
        )
        assert activation.tmux.created
        packet = tmp_path / "runner-args"
        deadline = time.monotonic() + 5
        while not packet.exists() and time.monotonic() < deadline:
            time.sleep(0.02)
        assert packet.exists(), "tmux pane never received the runner arguments"
        argv = packet.read_bytes().decode("utf-8").removesuffix("\0").split("\0")
        args = runner_main._parser().parse_args(argv)
        assert args.system_prompt_file.parent == activation.runner_root.resolve()
        assert args.system_prompt_file.stat().st_mode & 0o777 == 0o600
        assert "--append-system-prompt" not in args.pi_arg

        async def verify_pi_args(host: RunnerHost) -> None:
            assert host.extra_args[-2:] == ("--append-system-prompt", system_prompt)

        monkeypatch.setattr(runner_main, "run_host", verify_pi_args)
        asyncio.run(runner_main._run(args))
    finally:
        subprocess.run(["tmux", "-S", str(manager.tmux.socket_path), "kill-server"], check=False, capture_output=True)

@pytest.mark.skipif(shutil.which("bwrap") is None, reason="control namespace requires bubblewrap")
def test_control_pi_namespace_exposes_own_session_and_tattle_but_not_host_trees(tmp_path: Path) -> None:
    own_session = tmp_path / "activation/pi-session"
    other_tree = tmp_path / "other-tree"
    other_tree.mkdir()
    secret = other_tree / "secret"
    secret.write_text("private")
    sandbox = prepare_control_sandbox(own_session, str(FAKE_PI))

    def visible(path: Path) -> bool:
        return (
            subprocess.run([*sandbox.prefix, "/usr/bin/test", "-e", str(path)], env=sandbox.env, check=False).returncode
            == 0
        )

    entry = (Path(control_sandbox.__file__).resolve().parents[3] / "pi/src/index.ts").resolve()
    imported = (entry.parent / "../../../tattle/pi/src/extension.ts").resolve()
    assert imported.is_file()
    assert (
        subprocess.run([*sandbox.prefix, "/usr/bin/test", "-r", str(imported)], env=sandbox.env, check=False).returncode
        == 0
    )
    assert visible(own_session) and not visible(secret) and not visible(other_tree)
    assert sandbox.cwd != tmp_path and "--unshare-pid" in sandbox.prefix

    symlinked = tmp_path / "symlinked"
    symlinked.mkdir()
    (symlinked / "control-cwd").symlink_to(other_tree, target_is_directory=True)
    with pytest.raises(RuntimeError, match="working directory must not be a symlink"):
        prepare_control_sandbox(symlinked / "pi-session", str(FAKE_PI))


@pytest.mark.parametrize("profile", ["existing", "missing", "blocked"])
def test_warm_tmux_runner_uses_launch_bound_auth_cache(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, profile: str,
) -> None:
    home = tmp_path / "home"
    stale = home / ".pi/agent"
    stale.mkdir(parents=True)
    (stale / "auth.json").write_text('{"openai":{"key":"stale"}}')
    custom = tmp_path / "profiles" / "custom cache"
    if profile == "existing":
        custom.mkdir(parents=True)
        (custom / "auth.json").write_text('{"openai":{"key":"configured"}}')
        (custom / "models.json").write_text("{}")
        (custom / "unrelated.txt").write_text("hidden")
    elif profile == "blocked":
        custom.parent.mkdir()
        custom.write_text("not a directory")
    else:
        assert not custom.parent.exists()
    monkeypatch.setenv("HOME", str(home))
    monkeypatch.setenv("PI_CODING_AGENT_DIR", str(custom))
    manager = ActivationManager(instance_root=tmp_path / "fs", runner_command=["firestorm-runner"])
    new_session = Mock(return_value=Mock(active_window=None))
    # Exercise argv construction and quoting without launching a real tmux server.
    manager.tmux.server = SimpleNamespace(sessions=SimpleNamespace(get=Mock(return_value=None)), new_session=new_session)
    manager.launch(
        activation_id="head", cwd=tmp_path, role="supervisor", task_ref="goal:sv-auth",
        bazel_cache_dir=tmp_path / "bazel", pi=str(FAKE_PI),
    )
    pane = new_session.call_args.kwargs
    warm_environment = {"PI_CODING_AGENT_DIR": str(stale)} | pane["environment"]
    monkeypatch.setenv("PI_CODING_AGENT_DIR", warm_environment["PI_CODING_AGENT_DIR"])
    monkeypatch.setattr(control_sandbox.shutil, "which", lambda name: "/usr/bin/bwrap" if name == "bwrap" else None)
    expected = CredentialCache(custom / "auth.json").fingerprint("openai")

    async def inspect(host: RunnerHost) -> None:
        assert host._credentials.fingerprint("openai") == expected
        if profile == "blocked":
            with pytest.raises(RuntimeError, match="cannot establish the shared Pi agent directory"):
                host._pi_sandbox()
            return
        sandbox = host._pi_sandbox()
        target = home / ".pi/agent"
        mounts = list(zip(sandbox.prefix, sandbox.prefix[1:], sandbox.prefix[2:], strict=False))
        assert ("--bind", str(custom), str(target)) in mounts  # File creation and replacement stay visible.
        assert sandbox.env["PI_CODING_AGENT_DIR"] == str(target)
        if profile == "existing":
            assert ("--ro-bind", str(custom / "models.json"), str(target / "models.json")) in mounts
            neutral = host.session_dir.parent / "empty-config.json"
            assert ("--ro-bind", str(neutral), str(target / "unrelated.txt")) in mounts
        else:
            assert custom.stat().st_mode & 0o077 == 0
            auth = custom / "auth.json"
            assert not auth.exists()
            auth.write_text('{"openai":{"key":"first-sign-in"}}')
            assert host._credentials.fingerprint("openai") is not None

    monkeypatch.setattr(runner_main, "run_host", inspect)
    args = runner_main._parser().parse_args(shlex.split(pane["window_command"])[1:])
    asyncio.run(runner_main._run(args))


def test_control_sandbox_fails_closed_without_bubblewrap(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr("firestorm.runtime.control_sandbox.shutil.which", lambda _name: None)
    with pytest.raises(RuntimeError, match="require bubblewrap"):
        prepare_control_sandbox(tmp_path / "session", str(FAKE_PI))


def test_pi_writer_rechecks_mailbox_deadline_after_lock_wait():
    async def exercise():
        written = []

        class Input:
            def write(self, data):
                written.append(data)

            async def drain(self):
                pass

        rpc = PiRpcProcess.__new__(PiRpcProcess)
        rpc.process = SimpleNamespace(stdin=Input(), returncode=None)
        rpc.pending = {}
        rpc._writer_lock = asyncio.Lock()
        await rpc._writer_lock.acquire()
        deadline = time.time() + 0.03
        task = asyncio.create_task(rpc.command("prompt", request_id="expired", expires_at=deadline, message="late"))
        await asyncio.sleep(0.06)
        rpc._writer_lock.release()
        with pytest.raises(CommandExpired):
            await task
        assert not written and not rpc.pending

    asyncio.run(exercise())


@pytest.mark.parametrize("auth_recovery", [False, True])
def test_read_only_head_defers_input_admission_during_host_refresh(tmp_path: Path, auth_recovery: bool):
    async def exercise():
        host = RunnerHost(
            activation_id="checkout-refresh",
            cwd=tmp_path,
            session_dir=tmp_path / "pi",
            journal_path=tmp_path / "events.jsonl",
            control_socket=tmp_path / "c.sock",
            events_socket=tmp_path / "e.sock",
        )
        stat = tmp_path.stat()
        host._read_only_head = [str(tmp_path), stat.st_dev, stat.st_ino]
        command = AsyncMock(return_value={"success": True})
        host.rpc = SimpleNamespace(command=command)
        host._phase = "running"
        request = {"command_id": "next-turn", "message": "Read the checkout."}
        retry = None
        if auth_recovery:
            # Credential recovery is another direct input; even a current retry
            # must pass the same checkout fence as an owner or mailbox turn.
            settled = host.journal.append({"type": "agent_settled"})["sequence"]
            host._last_settled_sequence = settled
            host._auth_retry_fingerprint = lambda: "a" * 64
            retry = (settled, "a" * 64)
        pin = host.driver_socket.with_name(CHECKOUT_PIN)
        with pin.open("w+") as stream:
            fcntl.flock(stream, fcntl.LOCK_EX)
            write_checkout_pin(stream, None)
            with pytest.raises(RuntimeError, match="checkout is unavailable; retry causal input when settled"):
                await host.send_message(request, auth_retry=retry)
        with pytest.raises(RuntimeError, match="checkout is unverified; retry causal input when settled"):
            await host.send_message(request, auth_retry=retry)
        assert not host.driver_summary()["pending_messages"]
        command.assert_not_awaited()
        inode = pin.stat().st_ino
        with pin.open("r+") as stream:
            fcntl.flock(stream, fcntl.LOCK_EX)
            write_checkout_pin(stream, "Checkout: /mounted at trunk " + "a" * 40)
        assert pin.stat().st_ino == inode
        assert (await host.send_message(request, auth_retry=retry))["status"] == "accepted"
        assert host.driver_summary()["pending_messages"]

    asyncio.run(exercise())


def test_mailbox_deadline_does_not_reject_already_accepted_replay(tmp_path: Path):
    async def exercise():
        host = RunnerHost(
            activation_id="deadline-replay",
            cwd=tmp_path,
            session_dir=tmp_path / "pi",
            journal_path=tmp_path / "events.jsonl",
            control_socket=tmp_path / "c.sock",
            events_socket=tmp_path / "e.sock",
        )
        calls = []

        async def command(kind, **fields):
            calls.append(kind)
            return {"success": True}

        host.rpc = SimpleNamespace(command=command)
        host._phase = "running"
        deadline = time.time() + 1
        request = {"command_id": "accepted", "message": "on time", "expires_at": deadline}
        assert (await host.send_message(request))["status"] == "accepted"
        assert host.driver_summary()["pending_messages"] is True
        # Reconstruct the journal as after a runner restart, then keep it compacting.
        recovered = RunnerHost(
            activation_id="deadline-replay",
            cwd=tmp_path,
            session_dir=tmp_path / "pi",
            journal_path=tmp_path / "events.jsonl",
            control_socket=tmp_path / "c.sock",
            events_socket=tmp_path / "e.sock",
        )
        recovered.rpc, recovered._phase = host.rpc, "running"
        assert recovered.driver_summary()["pending_messages"] is True
        blocked = asyncio.create_task(asyncio.Event().wait())
        recovered._compaction_task = blocked

        # Move only the admission clock; the async scheduling clock remains untouched.
        class PastDeadline:
            @staticmethod
            def now(tz):
                from datetime import datetime  # noqa: PLC0415 -- test clock

                return datetime.fromtimestamp(deadline + 1, tz)

        original_datetime = runner_host_module.datetime
        runner_host_module.datetime = PastDeadline
        try:
            assert (await asyncio.wait_for(recovered.send_message(request), timeout=0.1))["status"] == "accepted"
            assert calls == ["prompt"]
        finally:
            runner_host_module.datetime = original_datetime
            blocked.cancel()
            await asyncio.gather(blocked, return_exceptions=True)

    asyncio.run(exercise())


@pytest.mark.parametrize("late_start", [False, True])
def test_uncertain_idle_prompt_recovers_without_misattributing_the_next_turn(tmp_path: Path, late_start: bool) -> None:
    async def exercise() -> None:
        root = tmp_path / "runner"
        options = dict(
            activation_id="prompt-timeout",
            cwd=tmp_path,
            session_dir=root / "pi",
            journal_path=root / "events.jsonl",
            control_socket=root / "control.sock",
            events_socket=root / "events.sock",
            executable=str(FAKE_PI),
            start_idle=True,
        )
        host = RunnerHost(**options)
        await host.start()
        task = asyncio.create_task(host.serve())
        try:
            command = host.rpc.command

            async def short_prompt_timeout(kind, **fields):
                return await command(kind, timeout=0.01, **fields)

            host.rpc.command = short_prompt_timeout
            client = RunnerClient(host.control_socket, host.events_socket)
            message = "late prompt" if late_start else "unanswered prompt"
            assert (await client.send_message("ambiguous", message))["status"] == "uncertain"
            await asyncio.wait_for(task, 2)  # Host must request recovery without a Pi turn settling first.
            assert (await client.send_message("ambiguous", message))["status"] == "uncertain"
            with pytest.raises(RunnerSuspended, match="retry causal input"):
                await client.send_message("next", "fresh input")
        finally:
            await host.close()

        events = host.journal.read_after(0)
        assert [event["command_id"] for event in events if event["type"] == "command_intent"] == ["ambiguous"]
        assert [event["causal_command_id"] for event in events if event["type"] == "agent_start"] == (
            ["ambiguous"] if late_start else []
        )
        assert RunnerHost(**options)._commands["ambiguous"]["status"] == "uncertain"

        replacement_root = tmp_path / "new"
        replacement = RunnerHost(
            **{
                **options,
                "activation_id": "replacement",
                "journal_path": replacement_root / "events.jsonl",
                "control_socket": replacement_root / "control.sock",
                "events_socket": replacement_root / "events.sock",
            }
        )
        await replacement.start()
        try:
            client = RunnerClient(replacement.control_socket, replacement.events_socket)
            assert (await client.send_message("next", "fresh input"))["status"] == "accepted"
            await _wait_for_runner(lambda: replacement.driver_summary()["agent_phase"] == "settled")
            starts = [event for event in replacement.journal.read_after(0) if event["type"] == "agent_start"]
            assert [event["causal_command_id"] for event in starts] == ["next"]
        finally:
            await replacement.close()

    asyncio.run(exercise())


def test_old_resident_runner_cannot_silently_ignore_mailbox_deadline():
    async def exercise():
        client = RunnerClient(Path("c.sock"), Path("e.sock"))
        operations = []

        async def request(path, body):
            operations.append(body)
            return {"ok": False, "error": "unsupported operation"}

        client._request = request
        with pytest.raises(RunnerUnsupported, match="unsupported operation"):
            await client.send_message("mail", "must not lose TTL", expires_at=time.time() + 1)
        assert len(operations) == 1 and operations[0]["operation"] == "send_causal_mailbox_message"
        assert "expires_at" in operations[0]

    asyncio.run(exercise())


def test_firestorm_notice_uses_pi_extension_and_legacy_wake_is_distinct(tmp_path: Path) -> None:
    async def exercise() -> None:
        host_args = {
            "activation_id": "notice-test",
            "cwd": tmp_path,
            "session_dir": tmp_path / "pi",
            "journal_path": tmp_path / "events.jsonl",
            "control_socket": tmp_path / "control.sock",
            "events_socket": tmp_path / "events.sock",
            "start_idle": True,
        }
        host = RunnerHost(**host_args)
        calls = []

        async def command(kind, **fields):
            if kind == "get_commands":
                return {"success": True, "data": {"commands": [{"name": "firestorm-notice", "source": "extension"}]}}
            calls.append((kind, fields))
            return {"success": True, "data": {"disposition": "handled"}}

        host.rpc = SimpleNamespace(command=command)
        host._phase = "running"
        await host._on_pi_event({"type": "agent_settled"})
        text = "Status includes a quote and spaces.\n  New line."
        request = {"command_id": "wake:demo:1", "message": text}
        assert (await host.send_message(request, source="notice"))["status"] == "accepted"
        assert (await host.send_message(request, source="notice"))["status"] == "accepted"
        assert host.driver_summary()["pending_messages"] is True
        with pytest.raises(RuntimeError, match="message has not settled"):
            host.request_stop_after_settled("stop:notice-test")
        assert RunnerHost(**host_args).driver_summary()["pending_messages"] is True
        [(kind, fields)] = calls
        assert kind == "prompt" and json.loads(fields["message"].split(" ", 1)[1]) == text
        entries = [json.loads(line) for line in (tmp_path / "events.jsonl").read_text().splitlines()]
        assert [entry["type"] for entry in entries[1:]] == ["command_intent", "firestorm_notice", "command_result"]

        await host._on_pi_event({"type": "agent_start"})
        await host._on_pi_event({"type": "agent_settled"})
        assert host.driver_summary()["pending_messages"] is False
        # Other slash commands that finish on acknowledgement do not hold the runner open.
        assert (await host.send_message({"command_id": "other", "message": "/inspect"}, pi_slash=True))[
            "status"
        ] == "accepted"
        assert host.driver_summary()["pending_messages"] is False
        assert RunnerHost(**host_args).driver_summary()["pending_messages"] is False
        assert host.request_stop_after_settled("stop:notice-test")["status"] == "accepted"

    asyncio.run(exercise())

    store = Store(tmp_path / "console.sqlite3")
    _register_demo_job(store)
    try:
        session = "buer-001"
        text = "Firestorm, since you last heard:\n- CI failure"
        echo = {"type": "message_end", "message": {"role": "user", "content": [{"type": "text", "text": text}]}}
        for sequence, event in enumerate(
            [
                {"type": "owner_message", "command_id": "wake:demo:2", "role": "user", "message": text},
                echo,
                {"type": "owner_message", "command_id": "typed-by-owner", "role": "user", "message": text},
                echo,
            ],
            1,
        ):
            store.append_runner_event(session, {"activation_id": session, "sequence": sequence, **event})
        feed = store.console_events_after(session, 0)
        by_index = {event["runner_sequence"]: event for event in feed if "runner_sequence" in event}
        assert [by_index[index]["type"] for index in range(1, 5)] == [
            "firestorm_notice",
            "firestorm_notice_echo",
            "owner_message",
            "message_end",
        ]
    finally:
        store.db.close()


def test_a_job_held_for_acknowledgements_nobody_sends_goes_back_to_running(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("FIRESTORM_STATE", str(tmp_path / "state.sqlite3"))
    runtime = Runtime()
    _register_demo_job(runtime.store)
    try:
        db = runtime.store.db
        db.execute("""INSERT INTO consultation(id,job_id,session_id,title,question,state,revision,decision_revision)
            VALUES('old','demo-job','buer-001','Old question','Which way?','resolved',1,1)""")
        db.execute("""INSERT INTO consultation_application(consultation_id,decision_revision,assignment_id,state)
            VALUES('old',1,'tasks 41, 49','pending')""")
        db.execute("UPDATE job SET state='needs_owner' WHERE id='demo-job'")
        db.commit()
        runtime.store.settle_owner_waits()
        assert runtime.store.job("demo-job")["state"] == "running"
    finally:
        runtime.store.db.close()


@pytest.mark.parametrize("journal_name", ["events.jsonl", "lifecycle.jsonl"])
def test_chat_settings_are_handed_to_pi_and_its_extension_never_decided_by_the_runner(
    tmp_path: Path,
    journal_name: str,
) -> None:
    calls: list[tuple[str, dict]] = []
    state = {
        "model": {"provider": "openai", "id": "gpt-6.2-sol"},
        "thinkingLevel": "high",
        "isStreaming": False,
    }
    extension = {"name": "firestorm-compact-at", "source": "extension"}
    switching: list[bool] = []

    class Pi:
        commands = [extension]

        async def command(self, kind: str, **fields):
            calls.append((kind, fields))
            if kind == "get_commands":
                return {"success": True, "data": {"commands": self.commands}}
            if kind == "set_model":
                switching.append(host._model_switching)
                state["model"] = {
                    "provider": fields["provider"],
                    "id": fields["modelId"],
                }
                return {"success": True, "data": dict(state["model"])}
            if kind == "set_thinking_level":
                state["thinkingLevel"] = fields["level"]
            if kind == "get_state":
                return {"success": True, "data": dict(state)}
            return {"success": True}

    host = RunnerHost(
        activation_id="chat-head",
        cwd=tmp_path,
        session_dir=tmp_path / "session",
        journal_path=tmp_path / journal_name,
        control_socket=tmp_path / "c.sock",
        events_socket=tmp_path / "e.sock",
        compact_at_tokens=300_000,
    )
    assert host.pi_environment()["FIRESTORM_COMPACT_AT_TOKENS"] == "300000"
    with pytest.raises(RuntimeError, match="not running"):
        asyncio.run(host.apply_chat_settings({"thinking": "low"}))
    host.rpc, host._phase = Pi(), "running"
    result = asyncio.run(
        host.apply_chat_settings(
            {
                "model": {"provider": "openrouter", "model": "google/gemini-4-carbon"},
                "thinking": "xhigh",
                "compact_at_tokens": 200_000,
            }
        )
    )
    assert result == {
        "chat_model": {
            "provider": "openrouter",
            "model": "google/gemini-4-carbon",
            "thinking": "xhigh",
        },
        "compact_at_tokens": 200_000,
    }
    # Model and effort take /model's verified path; the threshold is Firestorm's extension's.
    assert [(kind, fields) for kind, fields in calls if kind not in {"get_commands", "get_state"}] == [
        ("set_model", {"provider": "openrouter", "modelId": "google/gemini-4-carbon", "timeout": 5}),
        ("set_thinking_level", {"level": "xhigh", "timeout": 5}),
        ("prompt", {"message": "/firestorm-compact-at 200000"}),
    ]
    # The same guarded switch as /model: prompts, compaction and hibernation wait while it runs.
    assert switching == [True] and host._model_switching is False
    [switched] = [event for event in host.journal.read_after(0) if event["type"] == "chat_model_changed"]
    assert switched["chat_model"] == result["chat_model"]
    assert host.snapshot()["compact_at_tokens"] == 200_000
    [changed] = [event for event in host.journal.read_after(0) if event["type"] == "chat_settings_changed"]
    assert changed["compact_at_tokens"] == 200_000 and "chat_model" not in changed
    # Like /model, a switch waits for Pi to be idle.
    state["isStreaming"] = True
    with pytest.raises(RuntimeError, match="idle"):
        asyncio.run(host.apply_chat_settings({"thinking": "low"}))
    state["isStreaming"] = False

    calls.clear()
    asyncio.run(host.apply_chat_settings({"compact_at_tokens": None}))
    assert (
        "prompt",
        {"message": "/firestorm-compact-at off"},
    ) in calls and host.compact_at_tokens is None
    for bad in (
        {},
        {"thinking": "ludicrous"},
        {"compact_at_tokens": 5},
        {"model": {"provider": "openai"}},
    ):
        with pytest.raises(ValueError):
            asyncio.run(host.apply_chat_settings(bad))
    Pi.commands = []
    with pytest.raises(RuntimeError, match="predates"):
        asyncio.run(host.apply_chat_settings({"compact_at_tokens": 200_000}))


def test_slow_live_reader_does_not_backpressure_pi_or_write_updates(tmp_path):
    async def exercise():
        native = tmp_path / "time_pi-id.jsonl"
        header = b'{"type":"session","id":"pi-id"}\n'
        native.write_bytes(header + b'{"unfinished":')
        host = RunnerHost(
            activation_id="live",
            cwd=tmp_path,
            session_dir=tmp_path,
            journal_path=tmp_path / "events.jsonl",
            control_socket=tmp_path / "control",
            events_socket=tmp_path / "events",
            driver_socket=tmp_path / "driver",
        )
        host._transcript_path = native

        async def text(delta):
            await host._on_pi_event(
                {"type": "message_update", "assistantMessageEvent": {"type": "text_delta", "delta": delta}}
            )

        await text("opening ")
        assert host._live_transcript.snapshot() == [
            {"key": "assistant", "base_committed_offset": len(header), "text": "opening "}
        ]
        # Park a real control handler in drain. It owns just one bounded response;
        # new events continue into the ring rather than into a client queue.
        blocked, release = asyncio.Event(), asyncio.Event()
        response = []

        class SlowWriter:
            def write(self, data):
                response.append(json.loads(data))

            async def drain(self):
                blocked.set()
                await release.wait()

            def close(self):
                pass

            async def wait_closed(self):
                pass

        reader = asyncio.StreamReader()
        reader.feed_data(b'{"operation":"live_transcript"}\n')
        client = asyncio.create_task(host._control_client(reader, SlowWriter()))
        try:
            await blocked.wait()
            await text("reply")
            assert host._live_transcript.snapshot()[0]["text"] == "opening reply"
            for i in range(LIVE_FRAMES + 1):
                await host._on_pi_event(
                    {
                        "type": "tool_execution_update",
                        "toolCallId": str(i),
                        "partialResult": {"content": [{"type": "text", "text": "x" * 4096}]},
                    }
                )
            frames = host._live_transcript.snapshot()
            assert len(frames) <= LIVE_FRAMES
            assert len(json.dumps(frames, separators=(",", ":")).encode()) <= LIVE_BYTES + 2
            assert frames[-1]["key"] == f"tool:{LIVE_FRAMES}"
            assert response[0]["frames"][0]["text"] == "opening "
            assert host.journal.sequence == 0 and host.journal.path.read_bytes() == b""
            assert not client.done()
        finally:
            release.set()
            await client

    asyncio.run(exercise())


def test_a_running_calls_arguments_are_live_until_pi_commits_them(tmp_path: Path) -> None:
    """Pi commits the message that asked for a call only as its turn ends: until then, the live transcript carries what
    the call runs, so the console can show a long command while it runs. Arguments too large for a frame wait."""
    native = tmp_path / "time_pi-id.jsonl"
    native.write_bytes(b'{"type":"session","id":"pi-id"}\n')
    live = LiveTranscript()
    command = {"command": "bazel test //projects/firestorm/...", "timeout": 600}
    live.observe({"type": "tool_execution_start", "toolCallId": "long", "toolName": "bash", "args": command}, native)
    huge = {"type": "tool_execution_start", "toolCallId": "huge", "toolName": "write", "args": {"content": "x" * 70_000}}
    live.observe(huge, native)
    assert live.snapshot() == [
        {"key": "call:long", "base_committed_offset": native.stat().st_size, "text": json.dumps(command, indent=2)}
    ]
    live.observe({"type": "agent_settled"}, native)
    assert live.snapshot() == [], "a settled turn has committed it"


def test_compact_runner_hands_off_live_text_and_recovers_budget_from_native_bytes(tmp_path):
    async def exercise():
        native = tmp_path / "time_pi-id.jsonl"
        header = b'{"type":"session","id":"pi-id"}\n'
        native.write_bytes(header)
        options = dict(
            activation_id="live",
            cwd=tmp_path,
            session_dir=tmp_path,
            journal_path=runner_journal_path(tmp_path),
            control_socket=tmp_path / "control",
            events_socket=tmp_path / "events",
            driver_socket=tmp_path / "driver",
        )
        host = RunnerHost(**options)
        host._transcript_path = native
        host.journal.append(
            {
                "type": "runner_ready",
                "native_summaries": True,
                "transcript": {
                    "path": str(native),
                    "native_session_id": "pi-id",
                    "start_offset": 0,
                },
            }
        )
        await host._on_pi_event({"type": "agent_start"})
        await host._on_pi_event(
            {
                "type": "message_update",
                "assistantMessageEvent": {"type": "text_delta", "delta": "live only"},
            }
        )
        assert host._live_transcript.snapshot()[0]["base_committed_offset"] == len(header)
        response = {"role": "assistant", "content": "native only", "usage": {"input": 42}, "timestamp": 10}
        await host._on_pi_event({"type": "message_end", "message": response})
        with native.open("ab") as stream:
            stream.write(json.dumps({"type": "message", "id": "one", "message": response}).encode() + b"\n")
        await host._on_pi_event({"type": "turn_end", "message": response, "toolResults": ["tool body"]})
        await host._on_pi_event({"type": "agent_settled", "aborted": False})
        records = host.journal.read_after(0)
        assert [r["type"] for r in records] == [
            "runner_ready",
            "agent_start",
            "message_end",
            "turn_end",
            "agent_settled",
        ]
        assert records[-2]["native_through"] == native.stat().st_size
        assert records[2]["first_output_at"]
        assert records[2]["message"] == {"role": "assistant"}
        assert not any(
            text in host.journal.path.read_text() for text in ("live only", "native only", "tool body", "usage")
        )
        assert not (tmp_path / "events.jsonl").exists()
        assert RunnerHost(**options).driver_summary()["usage"]["input"] == 42

    asyncio.run(exercise())


def test_pi_queue_lists_steering_then_follow_ups_without_firestorm_notices() -> None:
    steered = {
        "send-1": "Stop and check shard 4.",
        "send-2": "Then write it up.",
        "send-3": "Continue.",
        "send-4": "Continue.",
    }
    event = {
        "type": "queue_update",
        "steering": ["Stop and check shard 4.", '/firestorm-notice "CI passed"', "Continue.", "Continue."],
        "followUp": ["Then write it up.", 7, "Typed elsewhere."],
    }
    queues = _queue_entries(event, steered, {})
    # Each held prompt is the send the runner steered Pi with, by its exact text; two alike are taken oldest first.
    assert [send for send, _ in queues["steering"]] == ["send-1", "send-3", "send-4"]
    assert queues["followUp"] == [("send-2", "Then write it up."), (None, "Typed elsewhere.")]
    assert _queue_entries({"type": "queue_update"}, steered, {}) == {"steering": [], "followUp": []}
    # Pi takes from the front: the prompts still held keep their keys. Of two sends alike, taking the first leaves the
    # second its own key, not the first's again.
    taken = _queue_entries({"type": "queue_update", "steering": ["Continue.", "Continue."]}, steered, queues)
    assert [send for send, _ in taken["steering"]] == ["send-3", "send-4"]
    steered.pop("send-1")  # the host lets a send's text go once Pi has taken it (RunnerHost._held)
    one_left = _queue_entries({"type": "queue_update", "steering": ["Continue."]}, steered, taken)
    assert one_left["steering"] == [("send-4", "Continue.")]
    steered.pop("send-3")
    # A prompt added behind them that no send still waiting has the text of is nobody's to settle.
    again = _queue_entries(
        {"type": "queue_update", "steering": ["Continue.", "Stop and check shard 4."]}, steered, one_left
    )
    assert [send for send, _ in again["steering"]] == ["send-4", None]


def test_held_prompts_keep_the_snapshot_inside_its_line() -> None:
    """A 70 KiB log pasted into a busy chat, held by Pi, must not push the control snapshot past RunnerClient's line."""
    pasted = "E   assert response.status == 200\n" * 2200
    entries = [("paste", pasted), ("retry", "Then retry."), *(((None, "é" * 5000),) * 20)]
    previews = _queued_prompts(entries)
    assert previews[0] == {"key": "paste", "text": pasted[:1000], "truncated": True}
    assert previews[1] == {"key": "retry", "text": "Then retry.", "truncated": False}
    # Non-ASCII text escapes to six bytes a character; the previews still stop inside their budget.
    assert len(json.dumps(previews)) <= 16 << 10
    assert len(json.dumps({"ok": True, "snapshot": {"queued_prompts": previews}})) < 65536


def test_an_aborted_settlement_leaves_held_sends_held(tmp_path: Path) -> None:
    """Cancelling a tool aborts Pi's turn but not its queue: a send still held stays held until Pi lets it go."""
    host = RunnerHost(
        activation_id="activation-held-abort",
        cwd=tmp_path,
        session_dir=tmp_path / "pi-session",
        journal_path=tmp_path / "events.jsonl",
        control_socket=tmp_path / "control.sock",
        events_socket=tmp_path / "events.sock",
        executable=str(FAKE_PI),
    )
    host._steered.update({"send-a": "First.", "send-b": "Second."})

    async def exercise() -> None:
        await host._on_pi_event({"type": "queue_update", "steering": ["First.", "Second."]})
        await host._on_pi_event({"type": "queue_update", "steering": ["Second."]})
        await host._on_pi_event({"type": "agent_settled", "aborted": True})
        assert [item["key"] for item in host.snapshot()["queued_prompts"]] == ["send-b"]
        await host._on_pi_event({"type": "queue_update", "steering": []})

    asyncio.run(exercise())
    held = [e["command_ids"] for e in host.journal.read_after(0) if e["type"] == "pi_queue"]
    assert held == [["send-a", "send-b"], ["send-b"], []], "the settlement journals nothing; Pi's own update does"


def test_every_attachment_is_kept_at_a_path_and_only_small_text_is_also_in_the_prompt(tmp_path: Path) -> None:
    """Each file is kept beside the transcript and its path named; text up to INLINE_TEXT_BYTES is in the prompt too.

    Larger text would swamp the model's context, so it is only at its path. A session with no tool to read a file is
    given no paths: small text inline, images only as images, and larger text refused."""

    def host(activation_id: str, *extra_args: str) -> RunnerHost:
        return RunnerHost(
            activation_id=activation_id,
            cwd=tmp_path,
            session_dir=tmp_path / "activations" / "root-1" / "pi-session",
            journal_path=tmp_path / activation_id / "events.jsonl",
            control_socket=tmp_path / activation_id / "control.sock",
            events_socket=tmp_path / activation_id / "events.sock",
            executable=str(FAKE_PI),
            extra_args=extra_args,
        )

    kept = tmp_path.resolve() / "activations" / "root-1" / "files" / "attachments"

    def block(name: str, data: bytes, *, image: bool = False, on: RunnerHost | None = None) -> str | None:
        return (on or host("activation-1"))._attachment_block(name, hashlib.sha256(data).hexdigest(), data, image=image)

    def path(name: str, data: bytes) -> Path:
        return kept / f"{hashlib.sha256(data).hexdigest()[:12]}-{name}"

    small = b"x" * INLINE_TEXT_BYTES
    assert block("notes.md", small) == (
        f'<attached_file name="notes.md" path="{path("notes.md", small)}" bytes="{len(small)}">\n'
        f"{small.decode()}\n</attached_file>"
    )
    assert path("notes.md", small).read_bytes() == small

    large = b"line of a long log\n" * ((2 << 20) // 19)
    expected = (
        f'<attached_file name="ci &quot;full&quot;.log" path="{path("ci__full_.log", large)}" bytes="{len(large)}">\n'
        "Too large to include here (2.0 MiB): read it from its path with your tools.\n</attached_file>"
    )
    assert block('ci "full".log', large) == expected
    assert path("ci__full_.log", large).read_bytes() == large, "the file, whole, where every sandbox policy mounts it"
    over = small + b"x"
    assert f'bytes="{len(over)}">\nToo large to include here' in block("over.txt", over)

    image = b"\x89PNG\r\n\x1a\nproof"
    assert block("proof.png", image, image=True) == (
        f'<attached_file name="proof.png" path="{path("proof.png", image)}" bytes="{len(image)}">\n'
        "Sent with this message as an image.\n</attached_file>"
    )
    assert path("proof.png", image).read_bytes() == image

    # A chat that wakes resumes the transcript under a new activation: the path its prompt names is the same.
    assert block('ci "full".log', large, on=host("activation-woken")) == expected
    assert block('ci "full".log', large, on=host("narrowed", "--tools", "read,edit")) == expected
    for unread in (("--no-tools", "--no-context-files"), ("--tools", "firestorm_notify")):
        text_only = host("text-only", *unread)
        assert block("notes.md", small, on=text_only) == (
            f'<attached_file name="notes.md">\n{small.decode()}\n</attached_file>'
        )
        assert block("proof.png", image, image=True, on=text_only) is None
        with pytest.raises(ValueError, match="no tools to read one"):
            block("over.txt", over, on=text_only)


def test_text_up_to_32_kib_reaches_the_agent_in_its_prompt_and_larger_text_only_by_path(tmp_path: Path) -> None:
    """The cutoff as an agent meets it, in fixed sizes: what Pi is sent, and what the path it names holds."""
    artifacts = tmp_path / "artifacts"
    artifacts.mkdir()
    # Distinct lines, so a file cut short, or any part of it left in the prompt, shows.
    text = "".join(f"log line {n:06}\n" for n in range(4096))
    sent: list[dict] = []

    async def command(kind: str, **fields) -> dict:
        sent.append({"kind": kind, **fields})
        return {"success": True}

    async def deliver(size: int) -> tuple[bytes, str]:
        data = text.encode()[:size]
        assert len(data) == size
        artifact = f"{hashlib.sha256(data).hexdigest()}.log"
        (artifacts / artifact).write_bytes(data)
        host = RunnerHost(
            activation_id=f"cutoff-{size}",
            cwd=tmp_path,
            session_dir=tmp_path / "activations" / "root-1" / "pi-session",
            artifact_root=artifacts,
            journal_path=tmp_path / str(size) / "events.jsonl",
            control_socket=tmp_path / str(size) / "control.sock",
            events_socket=tmp_path / str(size) / "events.sock",
            executable=str(FAKE_PI),
        )
        host.rpc = SimpleNamespace(command=command, process=SimpleNamespace(returncode=None))
        host._phase = "running"
        reference = {"id": artifact, "name": "ci.log", "mime_type": "text/plain"}
        await host.send_message({"command_id": "send", "message": "Read this", "attachments": [reference]})
        prompt = next(fields for fields in reversed(sent) if fields["kind"] == "prompt")
        return data, prompt["message"]

    data, prompt = asyncio.run(deliver(32 * 1024))
    assert data.decode() in prompt, "32 KiB is in the prompt, whole"
    data, prompt = asyncio.run(deliver(32 * 1024 + 1))
    assert "log line" not in prompt, "one byte more, and none of it is"
    assert "Too large to include here (32.0 KiB)" in prompt
    named = re.search(r'<attached_file name="ci.log" path="([^"]+)" bytes="32769">', prompt)
    assert named and Path(named[1]).read_bytes() == data, "the path it gives holds the whole file"


def test_text_attachments_up_to_16_mib_are_checked_quickly() -> None:
    """A 16 MiB text file is legitimate; its check for binary bytes is one scan, not a loop over its characters."""
    text = ("x" * 1023 + "\n") * (16 << 10)
    started = time.monotonic()
    assert decode_text(text.encode()) == text
    assert time.monotonic() - started < 2
    for bad in (b"tab\tand form\x0cfeed are text\x00", b"bell\x07", "c1 \u0085".encode()):
        with pytest.raises(ValueError, match="not binary data"):
            decode_text(bad)
    assert decode_text(b"tab\tnewline\ncarriage\rform\x0c") == "tab\tnewline\ncarriage\rform\x0c"
    with pytest.raises(ValueError, match="16 MiB"):
        decode_text(b"x" * ((16 << 20) + 1))
