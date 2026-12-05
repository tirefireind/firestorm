from __future__ import annotations

import asyncio
import base64
import hashlib
import json
import os
import shutil
import signal
import subprocess
import sys
import time
from pathlib import Path
from types import SimpleNamespace

import pytest
from starlette.requests import Request

import firestorm.app as app_module
import firestorm.runtime.pi_rpc as pi_rpc_module
import firestorm.runtime.runner_host as runner_host_module
from firestorm import storms
from firestorm.app import Runtime
from firestorm.runtime import control_sandbox
from firestorm.runtime.activation import ActivationManager
from firestorm.runtime.boot_identity import current_boot_id
from firestorm.runtime.control_sandbox import prepare_control_sandbox
from firestorm.runtime.journal import EventJournal
from firestorm.runtime.pi_rpc import PiRpcProcess
from firestorm.runtime.runner_client import DriverClient, RunnerClient
from firestorm.runtime.runner_host import RunnerHost, run_host
from firestorm.runtime.suspension import suspension_clock
from firestorm.store import Store

FAKE_PI = Path(__file__).with_name("fake_pi.py")


def _register_demo_job(store: Store) -> None:
    store.register_job("demo-job", "Demo Job", "goal:contact-light/source")
    store.register_activation(
        activation_id="buer-001", job_id="demo-job", role="mender", task_ref="span:1", tasking="Demo"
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
    runtime.store.register_job("sv-held", "Held", "fixture:hold")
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


def test_driver_stop_survives_client_restart_and_records_pi_exit(tmp_path: Path) -> None:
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
            assert await client.stop_after_settled("mender-stop") == {
                "command_id": "stop:mender-stop",
                "status": "accepted",
            }
            await asyncio.wait_for(task, timeout=5)
            marker = json.loads((root / "exit.json").read_text())
            assert marker["activation_id"] == "mender-stop" and marker["pi_returncode"] == 0
            events = list(host.journal.iter_after(0))
            assert events[-1]["type"] == "runner_stopped" and marker["journal_sequence"] == events[-1]["sequence"]
            with pytest.raises(RuntimeError, match="stopped activation cannot start"):
                await RunnerHost(**settings).start()
        finally:
            if not task.done():
                task.cancel()
                await asyncio.gather(task, return_exceptions=True)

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
            assert (await asyncio.wait_for(anext(tail), timeout=2))["type"] == "runner_started"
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


def test_web_runtime_restart_reconnects_to_live_runner_without_duplicate_prompt(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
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
            uploads = [{"name": "proof.png", "mime_type": "image/png", "data": base64.b64encode(image_data).decode()}]
            result = await runtime.message("buer-001", "Review this proof", "web-runner-command", uploads)
            assert result["status"] == "accepted"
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
            assert seen and seen[-1]["attachments"][0]["name"] == "proof.png"

            first_cursor = runtime.store.session("buer-001")["runner_cursor"]
            pi_pid = host.rpc.process.pid
            await runtime.stop_runner_tails()
            runtime.store.db.close()
            runtime = Runtime()
            await runtime.start_runner_tails()
            duplicate = await runtime.message("buer-001", "Review this proof", "web-runner-command", uploads)
            assert duplicate == {"status": "accepted", "duplicate": True}
            await asyncio.sleep(0.05)
            assert runtime.store.session("buer-001")["runner_cursor"] >= first_cursor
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
        _register_demo_job(runtime.store)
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


def test_control_sandbox_fails_closed_without_bubblewrap(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr("firestorm.runtime.control_sandbox.shutil.which", lambda _name: None)
    with pytest.raises(RuntimeError, match="require bubblewrap"):
        prepare_control_sandbox(tmp_path / "session", str(FAKE_PI))


def test_firestorm_notice_uses_pi_extension_and_legacy_wake_is_distinct(tmp_path: Path) -> None:
    async def exercise() -> None:
        host = RunnerHost(
            activation_id="notice-test",
            cwd=tmp_path,
            session_dir=tmp_path / "pi",
            journal_path=tmp_path / "events.jsonl",
            control_socket=tmp_path / "control.sock",
            events_socket=tmp_path / "events.sock",
        )
        calls = []

        async def command(kind, **fields):
            if kind == "get_commands":
                return {"success": True, "data": {"commands": [{"name": "firestorm-notice", "source": "extension"}]}}
            calls.append((kind, fields))
            return {"success": True, "data": {"disposition": "handled"}}

        host.rpc = SimpleNamespace(command=command)
        host._phase = "running"
        text = "Status includes a quote and spaces.\n  New line."
        request = {"command_id": "wake:demo:1", "message": text}
        assert (await host.send_message(request, source="notice"))["status"] == "accepted"
        assert (await host.send_message(request, source="notice"))["status"] == "accepted"
        [(kind, fields)] = calls
        assert kind == "prompt" and json.loads(fields["message"].split(" ", 1)[1]) == text
        entries = [json.loads(line) for line in (tmp_path / "events.jsonl").read_text().splitlines()]
        assert [entry["type"] for entry in entries] == ["command_intent", "firestorm_notice", "command_result"]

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
        runtime.settle_owner_waits()
        assert runtime.store.job("demo-job")["state"] == "running"
    finally:
        runtime.store.db.close()
