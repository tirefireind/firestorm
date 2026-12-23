"""Event-driven handoff checks without Pi, bubblewrap, or a model provider."""

from __future__ import annotations

import asyncio
import json
import tempfile
import uuid
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from phase_handoff_fixture import events, git_checkout, handoff_host, initial

from firestorm.runtime import runner_host
from firestorm.runtime.control_sandbox import ControlSandbox
from firestorm.runtime.handoff import PhaseHandoff


def _message(role, content, **fields):
    return {"role": role, "content": content, **fields}


def _transcript(path, native_id, checkout, messages, *, model="primary", provider="test-primary"):
    header = {"type": "session", "id": native_id, "version": 3, "cwd": str(checkout)}
    entries = [header]
    for i, message in enumerate(messages):
        if message["role"] == "assistant":
            message = {
                "provider": provider,
                "model": model,
                "api": "openai-completions",
                "timestamp": i + 1,
                "responseId": f"{model}-{i}",
                "usage": {"input": i + 1},
                **message,
            }
        entries.append({"type": "message", "id": f"e{i}", "parentId": f"e{i - 1}" if i else None, "message": message})
    path.write_text("".join(json.dumps(entry) + "\n" for entry in entries))
    return entries


@pytest.mark.parametrize(
    "scenario",
    [
        "no-write",
        "edit",
        "bash",
        "initially-dirty",
        "first-write-fork-refusal",
        "plan",
        "planner-aborted",
        "planner-error",
        "planner-exited",
        "planner-startup",
        "plan-fork-refusal",
    ],
)
def test_two_phase_rpc_and_graceful_fallback(tmp_path, monkeypatch, scenario):
    checkout, _ = git_checkout(tmp_path)
    plan = scenario.startswith("plan")
    spec = PhaseHandoff(
        "plan" if plan else "first_write",
        "test-target",
        "executor",
        "high",
        "Continue the task.",
        "Clean task" if plan else None,
        ("read",) if plan else None,
        plan,
    )
    launches, sandboxes, prompts = [], [], []

    def sandbox(_profile, _session_dir, _executable, **options):
        sandboxes.append(options)
        return ControlSandbox((), "fake-pi", options["worktree"], {})

    monkeypatch.setattr(runner_host, "prepare_session_sandbox", sandbox)

    async def start(**options):
        args = options["extra_args"]
        phase2 = "executor" in args
        if scenario == "planner-startup" and not phase2:
            raise OSError("fixture could not start Pi")
        if phase2 and launches:
            assert launches[0][0].process.returncode is not None
        native_id = "executor-native" if phase2 else "opening-native"
        native = options["session_dir"] / f"fixture_{native_id}.jsonl"
        options["session_dir"].mkdir(exist_ok=True)
        if "--session" in args:
            native = Path(args[args.index("--session") + 1])
            native_id = json.loads(native.read_text().splitlines()[0])["id"]
        exited = asyncio.Event()
        process = SimpleNamespace(returncode=None, wait=exited.wait)

        async def command(kind, **fields):
            if kind == "get_state":
                return {
                    "success": True,
                    "data": {
                        "sessionId": native_id,
                        "sessionFile": str(native),
                        "model": {
                            "provider": args[args.index("--provider") + 1],
                            "id": args[args.index("--model") + 1],
                        },
                        "thinkingLevel": args[args.index("--thinking") + 1],
                    },
                }
            if kind == "prompt":
                prompts.append(fields["message"])
            return {"success": True}

        async def close(**_):
            process.returncode = 0
            exited.set()

        rpc = SimpleNamespace(
            process=process, command=command, close=close, drain_events=AsyncMock(), respond_to_confirmation=AsyncMock()
        )
        launches.append((rpc, native, options))
        return rpc

    monkeypatch.setattr(runner_host.PiRpcProcess, "start", start)
    if scenario.endswith("fork-refusal"):

        def refuse(*_args, **_kw):
            raise ValueError("fixture refused")

        monkeypatch.setattr(runner_host, "fork_pi_session", refuse)
    if scenario == "initially-dirty":
        (checkout / "already-dirty").touch()

    async def exercise(root):
        host = handoff_host(root, checkout, spec, tool_timeouts_json='{"default":60}')
        try:
            await host.start()
            assert (await initial(host))["status"] == "accepted"
            if scenario == "planner-startup":
                assert prompts == ["Clean task"] and len(launches) == 1
                assert host.driver_summary()["pi_session_id"] == "executor-native"
                (fallback,) = (event for event in events(host) if event["type"] == "phase_handoff_fallback")
                assert fallback["reason"] == "phase1_startup_OSError"
                return
            with pytest.raises(RuntimeError, match="handoff owns the initial turn"):
                await host.send_message({"command_id": "owner:1", "message": "Do not lose this input"})
            rpc, native, launch = launches[0]
            emit = launch["on_event"]
            await emit({"type": "agent_start"})
            assert launch["cwd"] == checkout
            tools_at = launch["extra_args"].index("--tools")
            assert launch["extra_args"][tools_at + 1] == ("read" if plan else "read,edit,write,bash,codemode")
            assert bool(sandboxes[0].get("readonly_workspace")) is plan
            messages = [_message("user", "Phase 1 opening")]
            if plan:
                error = scenario == "planner-error"
                messages.append(_message("assistant", [], stopReason="error" if error else "stop"))
                entries = _transcript(native, "opening-native", checkout, messages)
                await emit({"type": "message_end", "message": entries[-1]["message"]})
                if scenario == "planner-exited":
                    monitor = host._process_monitor
                    await rpc.close()
                    await monitor
                else:
                    await emit({"type": "agent_settled", "aborted": scenario == "planner-aborted"})
            else:
                for tool_name, error in [
                    ("read", False),
                    ("bash" if scenario in {"bash", "initially-dirty"} else "edit", scenario == "no-write"),
                ]:
                    call = f"call-{tool_name}"
                    messages.extend(
                        [
                            _message(
                                "assistant",
                                [{"type": "toolCall", "id": call, "name": tool_name, "arguments": {}}],
                                stopReason="toolUse",
                            ),
                            _message(
                                "toolResult",
                                [{"type": "text", "text": "tool result"}],
                                toolName=tool_name,
                                toolCallId=call,
                                isError=error,
                            ),
                        ]
                    )
                    await emit({"type": "tool_execution_start", "toolName": tool_name, "toolCallId": call})
                    if tool_name != "read" and not error:
                        (checkout / "written").write_text("keep these edits")
                    entries = _transcript(native, "opening-native", checkout, messages)
                    await emit({"type": "message_end", "message": entries[-2]["message"]})
                    await emit(
                        {"type": "tool_execution_end", "toolName": tool_name, "toolCallId": call, "isError": error}
                    )
                    assert len(launches) == 1 and host._handoff_task is None
                    await emit({"type": "turn_end"})
                if scenario in {"no-write", "initially-dirty"}:
                    await emit({"type": "agent_settled"})
                    assert len(launches) == 1 and host._handoff_task is None
                    assert host.driver_summary()["agent_phase"] == "settled"
                    assert not any(event["type"].startswith("phase_handoff_") for event in events(host))
                    await emit(
                        {
                            "type": "extension_ui_request",
                            "method": "confirm",
                            "id": "late",
                            "title": "firestorm:phase-handoff",
                        }
                    )
                    rpc.respond_to_confirmation.assert_awaited_once_with("late", False)
                    return
                # Retired Pi may emit a settlement after the turn fence. It is not the activation settling.
                await emit({"type": "agent_settled", "aborted": True})
            if task := host._handoff_task:
                await task
            assert not host._stop_event.is_set(), events(host)
            assert len(launches) == 2 and len(sandboxes) == 2
            assert not host._active_tools and not host._tool_watchdogs
            _, target, launch = launches[1]
            args = launch["extra_args"]
            assert not sandboxes[1].get("readonly_workspace") and launch["cwd"] == checkout
            assert args[args.index("--tools") + 1] == "read,edit,write,bash,codemode"
            for flag, expected in [("--provider", "test-target"), ("--model", "executor"), ("--thinking", "high")]:
                assert args.count(flag) == 1 and args[args.index(flag) + 1] == expected
            fallback = scenario in {
                "planner-aborted",
                "planner-error",
                "planner-exited",
                "plan-fork-refusal",
                "first-write-fork-refusal",
            }
            records = events(host)
            assert sum(event["type"] == "runner_started" for event in records) == 1
            assert sum(event["type"] == "runner_ready" for event in records) == 2
            assert not any(
                event["type"] in {"agent_settled", "runner_stopped", "pi_process_exited"} for event in records
            )
            assert (
                bool([event for event in records if event["type"] == "phase_handoff_fallback" and event["reason"]])
                is fallback
            )
            started, completed = [
                event for event in records if event["type"] in {"phase_handoff_started", "phase_handoff_completed"}
            ]
            native_id = host.driver_summary()["pi_session_id"]
            assert host.snapshot()["pi_session_file"] == str(target)
            for event in (started, completed):
                assert event["mode"] == spec.mode and event["from_model"] == "test-primary/primary"
                assert event["to_model"] == "test-target/executor"
                assert event["forked_session_id"] == (None if fallback else native_id)
            if fallback:
                assert "--session" not in args
                if plan:
                    assert prompts[-1] == "Clean task"
                else:
                    assert "git diff" in prompts[-1] and (checkout / "written").read_text() == "keep these edits"
            else:
                assert args[-2:] == ("--session", str(target)) and uuid.UUID(native_id).version == 4
                assert target.stat().st_mode & 0o777 == 0o600
                assert prompts[-1] == spec.continuation_prompt
                entries = [json.loads(line) for line in target.read_text().splitlines()]
                assert entries[1]["message"]["content"] == ("Clean task" if plan else "Phase 1 opening")
                assert entries[-1]["message"]["role"] == ("assistant" if plan else "toolResult")
        finally:
            await host.close()

    with tempfile.TemporaryDirectory(prefix="phase-") as root:
        asyncio.run(exercise(Path(root)))
