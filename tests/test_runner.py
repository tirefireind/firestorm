"""Runner birth identity, launch, and two-phase wire validation."""

import asyncio
import json
import os
import stat
from dataclasses import replace
from pathlib import Path
from unittest.mock import Mock

import pytest

from firestorm.runtime import boot_identity, runner_main
from firestorm.runtime.activation import ActivationManager
from firestorm.runtime.handoff import PhaseHandoff

SPEC = PhaseHandoff("plan", "test", "target", "high", "Execute now.", "Original task", ("read",), True)


@pytest.mark.parametrize(
    "changes",
    [
        {"mode": "missing"},
        {"target_provider": ""},
        {"target_model": "--resume"},
        {"target_thinking": []},
        {"continuation_prompt": None},
        {"continuation_prompt": " "},
        {"rewrite_opening_user": ""},
        {"phase1_tools": ("read", "read")},
        {"phase1_tools": ("*",)},
        {"phase1_tools": ("-read",)},
        {"phase1_readonly_workspace": 1},
        {"mode": "first_write"},
    ],
)
def test_handoff_rejects_invalid_values(changes):
    with pytest.raises(ValueError):
        replace(SPEC, **changes)


@pytest.mark.parametrize(
    "payload",
    ["[]", "{}", '{"mode": "plan", "mode": "first_write"}', json.dumps({**json.loads(SPEC.to_json()), "extra": 1})],
)
def test_handoff_rejects_invalid_wire_shape(payload):
    with pytest.raises(ValueError):
        PhaseHandoff.from_json(payload)


def test_manager_passes_private_spec_through_cli_and_rejects_conflicts(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)  # short socket paths
    manager = ActivationManager(instance_root=tmp_path / "i", runner_command=["runner"])
    spawn = Mock()
    monkeypatch.setattr(manager.tmux, "launch", spawn)
    options = {"activation_id": "phase", "role": "mender", "cwd": tmp_path, "bazel_cache_dir": tmp_path / "cache"}
    for conflict in (
        {"worker_session_root": "old", "worker_pi_session_id": "old"},
        {"recover_only": True},
        {"canonical_workspace": True, "role": "critic"},
        {"start_idle": True},
        {"fork_from_session": {"source_transcript": tmp_path / "old.jsonl"}},
        {"prepared_fork_id": "old"},
        {"unsandboxed": True, "role": "director"},
    ):
        with pytest.raises(ValueError):
            manager.launch(**(options | conflict), phase_handoff=SPEC)
    with pytest.raises(ValueError, match="writable executor checkout"):
        manager.launch(
            **(options | {"role": "supervisor"}), phase_handoff=replace(SPEC, phase1_readonly_workspace=False)
        )
    with pytest.raises(ValueError, match="subset"):
        manager.launch(**options, phase_handoff=replace(SPEC, phase1_tools=("unknown_tool",)))
    spawn.assert_not_called()
    activation = manager.launch(**options, phase_handoff=SPEC)
    command = spawn.call_args.kwargs["command"]
    assert SPEC.continuation_prompt not in " ".join(command)
    args = runner_main._parser().parse_args(command[1:])
    assert args.phase_handoff_file.parent == activation.runner_root
    assert stat.S_IMODE(args.phase_handoff_file.stat().st_mode) == 0o600
    assert PhaseHandoff.from_json(args.phase_handoff_file.read_text()) == SPEC

    async def receive(host):
        assert host.phase_handoff == SPEC

    monkeypatch.setattr(runner_main, "run_host", receive)
    asyncio.run(runner_main._run(args))
    for flags in (["--resume-runner"], ["--resume-pi-session-id", "old"], ["--start-idle"], ["--pi-arg=--continue"]):
        with pytest.raises(ValueError, match="phase handoff requires a fresh"):
            asyncio.run(runner_main._run(runner_main._parser().parse_args([*command[1:], *flags])))


@pytest.mark.parametrize("ticks", [None, 123])
def test_write_birth_marker_records_start_ticks_only_when_available(tmp_path, monkeypatch, ticks):
    birth = tmp_path / "birth.json"
    monkeypatch.setattr(boot_identity, "_process_start_ticks", lambda pid: ticks if pid == os.getpid() else None)
    boot_identity.write_birth_marker(birth, activation_id="runner", runner_sequence=1)
    marker = boot_identity.read_birth_marker(birth, "runner")
    assert marker is not None
    assert marker["runner_pid"] == os.getpid()
    if ticks is None:
        assert "process_start_ticks" not in marker
    else:
        assert marker["process_start_ticks"] == ticks


@pytest.mark.parametrize("invalid_ticks", [None, True, 0, -1, "123", 123.0])
def test_read_birth_marker_rejects_invalid_start_ticks(tmp_path, invalid_ticks):
    birth = tmp_path / "birth.json"
    marker = {
        "activation_id": "runner",
        "boot_id": boot_identity.current_boot_id(),
        "runner_pid": os.getpid(),
        "runner_sequence": 1,
        "process_start_ticks": invalid_ticks,
    }
    birth.write_text(json.dumps(marker))
    assert boot_identity.read_birth_marker(birth, "runner") is None


@pytest.mark.parametrize("current_ticks", [456, 123, None])
def test_replace_birth_marker_requires_proof_prior_runner_is_gone(tmp_path, monkeypatch, current_ticks):
    birth = tmp_path / "birth.json"
    monkeypatch.setattr(boot_identity, "_process_start_ticks", lambda _pid: 123)
    boot_identity.write_birth_marker(birth, activation_id="runner", runner_sequence=1)
    monkeypatch.setattr(boot_identity, "_process_start_ticks", lambda _pid: current_ticks)
    if current_ticks == 456:
        boot_identity.write_birth_marker(birth, activation_id="runner", runner_sequence=2, replace_stopped=True)
        assert boot_identity.read_birth_marker(birth, "runner")["process_start_ticks"] == 456
        assert boot_identity.read_birth_marker(birth, "runner")["runner_sequence"] == 2
    else:
        with pytest.raises(RuntimeError, match="prior runner process is still alive"):
            boot_identity.write_birth_marker(birth, activation_id="runner", runner_sequence=2, replace_stopped=True)
        assert boot_identity.read_birth_marker(birth, "runner")["runner_sequence"] == 1


def test_missing_pid_short_circuits_birth_marker_probe(monkeypatch):
    kill = Mock(side_effect=ProcessLookupError)
    ticks = Mock(side_effect=AssertionError("no /proc read needed for ESRCH"))
    monkeypatch.setattr(os, "kill", kill)
    monkeypatch.setattr(boot_identity, "_process_start_ticks", ticks)
    assert boot_identity.birth_marker_pid_absent({"runner_pid": 123, "process_start_ticks": 456})
    kill.assert_called_once_with(123, 0)
    ticks.assert_not_called()


@pytest.mark.parametrize("stopped", [True, False])
def test_manager_recovers_reused_pid_only_with_interrupted_journal(tmp_path, monkeypatch, stopped):
    monkeypatch.chdir(tmp_path)  # short socket paths
    manager = ActivationManager(instance_root=Path("i"), runner_command=["runner"])
    spawn = Mock()
    monkeypatch.setattr(manager.tmux, "launch", spawn)
    sid = "recover"
    runner_root = manager.instance_root / "activations" / sid
    driver_root = manager.instance_root / "driver" / sid
    driver_root.mkdir(parents=True)
    (runner_root / "pi-session").mkdir(parents=True)
    (runner_root / "pi-session" / "saved.jsonl").touch()
    (runner_root / "lifecycle.jsonl").write_text(
        json.dumps({"activation_id": sid, "type": "runner_stopped" if stopped else "runner_started"}) + "\n"
    )
    monkeypatch.setattr(boot_identity, "_process_start_ticks", lambda _pid: 123)
    boot_identity.write_birth_marker(driver_root / "birth.json", activation_id=sid, runner_sequence=1)
    monkeypatch.setattr(boot_identity, "_process_start_ticks", lambda _pid: 456)

    options = {
        "activation_id": sid,
        "role": "mender",
        "cwd": tmp_path,
        "bazel_cache_dir": tmp_path / "cache",
        "recover_only": True,
    }
    if stopped:
        manager.launch(**options)
        assert "--resume-runner" in spawn.call_args.kwargs["command"]
    else:
        with pytest.raises(ValueError, match="existing activation was not interrupted"):
            manager.launch(**options)
        spawn.assert_not_called()
