"""Launch and wire validation for a fresh two-phase runner."""

import asyncio
import json
import stat
from dataclasses import replace
from unittest.mock import Mock

import pytest

from firestorm.runtime import runner_main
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
