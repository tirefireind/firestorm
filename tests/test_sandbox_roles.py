"""Firestorm runner isolation, tools, and launch-bound configuration."""

from __future__ import annotations

import asyncio
import json

import pytest

from firestorm.plugins.agent import admitted_session_classes
from firestorm.runtime import runner_host, runner_main
from firestorm.runtime.activation import ActivationManager
from firestorm.runtime.control_sandbox import ControlSandbox
from firestorm.runtime.runner_host import RunnerHost, sandbox_kind
from firestorm.runtime.runner_main import _parser
from firestorm.runtime.worker_checks import default_ship_when_green_packet


def _manager(tmp_path):
    manager = ActivationManager(instance_root=tmp_path / "instance", runner_command=["runner"])
    launched = {}
    manager.tmux = type(
        "Tmux",
        (),
        {
            "session_name": staticmethod(lambda activation_id: activation_id),
            "launch": lambda self, **kwargs: launched.update(kwargs),
        },
    )()
    return manager, launched


def _required(aid: str) -> list[str]:
    return [
        "--activation-id",
        aid,
        "--cwd",
        "c",
        "--session-dir",
        "s",
        "--journal",
        "j",
        "--control-socket",
        "c.sock",
        "--events-socket",
        "v.sock",
        "--activation-token-file",
        "t",
    ]


def _host(tmp_path, activation_id: str, role: str, **extra) -> RunnerHost:
    return RunnerHost(
        activation_id=activation_id,
        role=role,
        cwd=tmp_path,
        session_dir=tmp_path / "s",
        journal_path=tmp_path / "j.jsonl",
        control_socket=tmp_path / "c.sock",
        events_socket=tmp_path / "v.sock",
        bazel_cache_dir=tmp_path / "cache",
        **extra,
    )


@pytest.mark.parametrize("role", admitted_session_classes("runner"))
def test_every_role_runs_sandboxed(role: str) -> None:
    assert sandbox_kind(role) is not None


@pytest.mark.parametrize("role", admitted_session_classes("runner"))
def test_pi_packet_preserves_legacy_fields_and_projects_installed_policy(tmp_path, role) -> None:
    env = _host(tmp_path, "act", role).pi_environment()
    if role in {"tank-reader", "tank-writer"}:
        assert env == {}  # No bridge credentials or extension policy in a room.
        return
    assert env["FIRESTORM_ROLE"] == role  # An older extension can still use this.
    assert json.loads(env["FIRESTORM_COMMAND_GUARD"]) == {
        "linear_git": role == "mender",
        "exclude_build_tags": ["standalone-concept-bake"],
    }


@pytest.mark.parametrize(
    ("role", "apex", "prepare"),
    [
        ("supervisor", True, None),
        ("implementer", True, None),
        ("supervisor", False, "prepare_supervisor_sandbox"),
        ("mender", False, "prepare_mender_sandbox"),
        ("implementer", False, "prepare_mender_sandbox"),
    ],
)
def test_apex_runner_launch(tmp_path_factory, monkeypatch, role, apex, prepare) -> None:
    # Keep the derived socket paths short. No sockets or subprocesses are opened.
    root = tmp_path_factory.mktemp("apex")
    manager, launched = _manager(root)
    credential = root / "forge.json"
    credential.write_text(json.dumps({"token": "assigned-token", "host": "https://forge.example", "repo": "o/r"}))
    monkeypatch.setenv("FORGEJO_TOKEN", "ambient-token")
    monkeypatch.setenv("FIRESTORM_APEX_TOKEN", "host-mcp-token")
    monkeypatch.setenv("FIRESTORM_LANDING_TOKEN", "not-for-pi")

    def sandbox(name):
        def prepare_sandbox(*args, **kwargs):
            assert name == prepare, f"unexpected sandbox preparation: {name}"
            return ControlSandbox(("bwrap", "--"), "sandboxed-pi", root, {"HOME": "/private"})

        return prepare_sandbox

    for name in ("prepare_supervisor_sandbox", "prepare_mender_sandbox", "prepare_control_sandbox"):
        monkeypatch.setattr(runner_host, name, sandbox(name))

    class PiLaunchCaptured(Exception):
        pass

    launch = {}

    async def capture(*argv, **kwargs):
        launch.update(argv=argv, **kwargs)
        raise PiLaunchCaptured

    monkeypatch.setattr(asyncio, "create_subprocess_exec", capture)
    monkeypatch.setattr(runner_main, "run_host", RunnerHost.start)
    manager.launch(
        activation_id="head",
        cwd=root,
        role=role,
        task_ref="goal:head" if role != "mender" else "span:1@x",
        bazel_cache_dir=root / "cache",
        ledger_home=root / "ledger",
        forge_file=credential,
        **({"unsandboxed": True} if apex else {}),
    )
    args = _parser().parse_args(launched["command"][1:])
    with pytest.raises(PiLaunchCaptured):
        asyncio.run(runner_main._run(args))

    env = launch["env"]
    assert launch["cwd"] == root
    assert env["FORGEJO_TOKEN"] == "assigned-token"
    assert "FIRESTORM_LANDING_TOKEN" not in env
    if apex:
        assert launch["argv"][:3] == ("pi", "--mode", "rpc")
        assert env["FIRESTORM_APEX_TOKEN"] == "host-mcp-token"
        assert env["TATTLE_HOME"] == str(root / "ledger")
    else:
        assert launch["argv"][:3] == ("bwrap", "--", "sandboxed-pi")
        assert env["HOME"] == "/private"
        assert "FIRESTORM_APEX_TOKEN" not in env
    tools = launch["argv"][launch["argv"].index("--tools") + 1].split(",")
    assert ("bash" in tools) == (apex or role != "supervisor")


def test_a_primes_auditor_reads_as_its_prime_does() -> None:
    assert sandbox_kind("watchdog") == sandbox_kind("supervisor")
    assert sandbox_kind("search") == "supervisor"


def test_a_primes_auditor_launches_as_its_watch_starts_it(tmp_path) -> None:
    manager, launched = _manager(tmp_path)
    manager.launch(
        activation_id="wd-1",
        cwd=tmp_path,
        role="watchdog",
        task_ref="watchdog:sv-x",
        bazel_cache_dir=tmp_path / "cache",
        readable_paths=[tmp_path / "book"],
    )
    command = launched["command"]
    assert command[command.index("--role") + 1] == "watchdog"
    [tools] = [part for part in command if part.startswith("--pi-arg=read")]
    assert tools.startswith("--pi-arg=read,grep,find,ls,firestorm_log,firestorm_look,firestorm_watchdog")
    assert not any(
        "bash" in part or "firestorm_supervise" in part for part in command if part.startswith("--pi-arg=read")
    )
    assert str(tmp_path / "book") in command
    _host(tmp_path, "wd-1", "watchdog", readable_paths=(tmp_path / "book",))


def test_worker_checks_and_command_guard_reach_pi_and_translate_ship_when_green(tmp_path) -> None:
    manager, launched = _manager(tmp_path)
    base = "a" * 40
    path = tmp_path / "tools" / "focused" / "SKILL.md"
    path.parent.mkdir(parents=True)
    path.write_text("# Focused work\n")
    guard_json = json.dumps({"linear_git": True, "exclude_build_tags": ["gpu"]})
    manager.launch(
        activation_id="mn-1",
        cwd=tmp_path,
        role="mender",
        task_ref="span:1@x",
        bazel_cache_dir=tmp_path / "cache",
        ship_when_green=True,
        guard_json=guard_json,
        test_policy="existing_first",
        test_base=base,
        skill_paths=(path.relative_to(tmp_path),),
    )
    cmd = launched["command"]
    assert "--ship-when-green" not in cmd
    assert cmd[cmd.index("--worker-checks") + 1] == default_ship_when_green_packet()
    assert cmd[cmd.index("--command-guard") + 1] == guard_json
    assert "--pi-arg=--no-skills" in cmd
    assert cmd[cmd.index("--pi-arg=--skill") + 1] == f"--pi-arg={path}"
    policy = cmd.index("--test-policy")
    assert cmd[policy : policy + 4] == ["--test-policy", "existing_first", "--test-base", base]
    manager.launch(
        activation_id="mn-2", cwd=tmp_path, role="mender", task_ref="span:2@x", bazel_cache_dir=tmp_path / "cache"
    )
    assert "--worker-checks" not in launched["command"] and "--command-guard" not in launched["command"]
    assert "--pi-arg=--no-skills" in launched["command"] and "--pi-arg=--skill" not in launched["command"]

    parsed = _parser().parse_args(
        [*_required("mn-1"), "--worker-checks", default_ship_when_green_packet(), "--command-guard", guard_json]
    )
    assert parsed.worker_checks == default_ship_when_green_packet() and parsed.command_guard == guard_json
    assert not _parser().parse_args(_required("mn-1")).worker_checks

    env = _host(tmp_path, "mn-1", "mender", ship_when_green=True, guard_json=guard_json).pi_environment()
    assert "FIRESTORM_SHIP_WHEN_GREEN" not in env
    rules = json.loads(env["FIRESTORM_WORKER_CHECKS"])["rules"]
    assert any("--runs_per_test" in r["match"] for r in rules) and any(
        "--flaky_test_attempts" in r["match"] for r in rules
    )
    assert json.loads(env["FIRESTORM_COMMAND_GUARD"]) == {"linear_git": True, "exclude_build_tags": ["gpu"]}
    env_policy = _host(tmp_path, "mn-1", "mender", test_policy="existing_first", test_base=base).pi_environment()
    assert (env_policy["FIRESTORM_TEST_POLICY"], env_policy["FIRESTORM_TEST_BASE"]) == ("existing_first", base)
    assert "FIRESTORM_WORKER_CHECKS" not in _host(tmp_path, "mn-1", "mender").pi_environment()


def test_a_heads_own_actions_reach_its_tool_whole_from_the_runner(tmp_path) -> None:
    manifest = tmp_path / "actions.json"
    manifest.write_text('{"version": 1, "actions": {"retire_pull": {}}}')
    manager, launched = _manager(tmp_path)
    manager.launch(
        activation_id="sv-1",
        cwd=tmp_path,
        role="supervisor",
        task_ref="goal:sv-x",
        bazel_cache_dir=tmp_path / "cache",
        actions_manifest=manifest,
    )
    assert launched["command"][launched["command"].index("--actions-manifest") + 1] == str(manifest)
    with pytest.raises(ValueError, match="for a supervisor or interactive chat"):
        manager.launch(
            activation_id="mn-1",
            cwd=tmp_path,
            role="mender",
            task_ref="span:1@x",
            bazel_cache_dir=tmp_path / "cache",
            actions_manifest=manifest,
        )
    assert _parser().parse_args([*_required("sv-1"), "--actions-manifest", str(manifest)]).actions_manifest == manifest
    assert (
        _host(tmp_path, "sv-1", "supervisor", actions_manifest=manifest).pi_environment()["FIRESTORM_ACTIONS_MANIFEST"]
        == manifest.read_text()
    )


def test_ci_diagnostics_runner_flag_reaches_only_source_roles(tmp_path) -> None:
    args = _parser().parse_args([*_required("cr-1"), "--ci-diagnostics"])
    assert _host(tmp_path, "cr-1", "critic", ci_diagnostics=args.ci_diagnostics).pi_environment()[
        "FIRESTORM_CI_DIAGNOSTICS"
    ] == "1"
    assert _host(tmp_path, "wd-1", "watchdog", ci_diagnostics=True).pi_environment()["FIRESTORM_CI_DIAGNOSTICS"] == "0"


def test_the_interactive_implementer_can_build_and_edit_without_storm_control(tmp_path) -> None:
    manager, launched = _manager(tmp_path)
    manager.launch(
        activation_id="im-1",
        cwd=tmp_path,
        role="implementer",
        task_ref="goal:sv-x",
        bazel_cache_dir=tmp_path / "cache",
        forge_file=tmp_path / "forge.json",
    )
    command = launched["command"]
    tools = next(part.removeprefix("--pi-arg=").split(",") for part in command if part.startswith("--pi-arg=read"))
    assert {
        "bash",
        "edit",
        "write",
        "firestorm_look",
        "firestorm_supervise",
        "firestorm_bundles",
        "firestorm_consult",
    } <= set(tools)
    assert "firestorm_ci_diagnostics" not in tools
    assert "firestorm_submit_repair" not in tools
    assert "--worker-checks" not in command and "--ship-when-green" not in command
    assert sandbox_kind("implementer") == "source"
