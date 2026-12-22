"""Firestorm runner isolation, tools, and launch-bound configuration."""

from __future__ import annotations

import asyncio
import json
import sys
from dataclasses import replace
from pathlib import Path

import pytest

from firestorm.plugins.agent import PROFILES, admitted_session_classes, room_session_class
from firestorm.runtime import activation, activation_main, control_sandbox, runner_main
from firestorm.runtime.activation import ActivationManager, prime_harness_digests
from firestorm.runtime.control_sandbox import ControlSandbox
from firestorm.runtime.pi_rpc import PiRpcProcess
from firestorm.runtime.runner_host import RunnerHost
from firestorm.runtime.runner_main import _parser
from firestorm.runtime.tmux_sessions import TmuxActivation
from firestorm.runtime.worker_checks import default_ship_when_green_packet


def _manager(tmp_path):
    manager = ActivationManager(instance_root=tmp_path / "instance", runner_command=["runner"])
    launched = {}
    manager.tmux = type(
        "Tmux",
        (),
        {
            "session_name": staticmethod(lambda activation_id: activation_id),
            "launch": lambda self, **kwargs: (
                launched.update(kwargs) or TmuxActivation(kwargs["activation_id"], "test", None, (), True)
            ),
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


def _host(tmp_path, activation_id: str, role: str | None, *, explicit_cache=True, **extra) -> RunnerHost:
    return RunnerHost(
        activation_id=activation_id,
        role=role,
        cwd=tmp_path,
        session_dir=tmp_path / "s",
        journal_path=tmp_path / "j.jsonl",
        control_socket=tmp_path / "c.sock",
        events_socket=tmp_path / "v.sock",
        bazel_cache_dir=tmp_path / "cache" if explicit_cache else None,
        **extra,
    )


def test_launch_defaults_keep_cli_worker_and_direct_host_coordination(tmp_path, monkeypatch):
    # Short paths for the activation manager, including the derived socket names.
    monkeypatch.chdir(tmp_path)
    manager, launched = _manager(tmp_path)
    manager.launch(activation_id="worker", cwd=tmp_path, bazel_cache_dir=tmp_path / "cache")
    assert _parser().parse_args(launched["command"][1:]).role == "mender"
    assert _parser().parse_args(_required("worker")).role == "mender"

    monkeypatch.setattr(activation_main, "ActivationManager", lambda **_: manager)
    monkeypatch.setattr(sys, "argv", ["activate", "--activation-id", "cli", "--cwd", "."])
    assert activation_main.main() == 0
    assert _parser().parse_args(launched["command"][1:]).role == "mender"

    assert _host(tmp_path, "direct", None, explicit_cache=False).driver_summary()["role"] == "supervisor"
    with pytest.raises(ValueError, match="needs an explicit Bazel cache"):
        _host(tmp_path, "explicit", "supervisor", explicit_cache=False)


@pytest.mark.parametrize(
    ("role", "mode"),
    [
        ("critic", "build_no_refs"),
        ("mender", "build"),
        ("supervisor", "read"),
        ("implementer", "build"),
        ("watchdog", "read"),
        ("search", "read"),
    ],
)
def test_legacy_runner_classes_keep_mount_boundaries(tmp_path, monkeypatch, role, mode):
    parsed = _parser().parse_args([*_required("act"), "--role", role])
    host = _host(tmp_path, "act", parsed.role, local_only=True, readable_paths=(tmp_path / "extra",))
    checkout, artifact, extra = tmp_path / "checkout", tmp_path / "artifact", tmp_path / "extra"
    mounted = {}
    monkeypatch.setattr(control_sandbox, "prepare_control_sandbox", lambda *_, **mounts: mounted.update(mounts))
    control_sandbox.prepare_session_sandbox(
        host.profile,
        host.session_dir,
        host.executable,
        worktree=checkout,
        bazel_cache_dir=host.bazel_cache_dir,
        artifact_dir=artifact,
        readable_paths=host.readable_paths,
        local_only=host.local_only,
    )
    expected = {"extension_path": None}
    if mode.startswith("build"):
        expected.update(
            writable_worktree=checkout,
            git_store_readonly=mode == "build_no_refs",
            bazel_cache_dir=tmp_path / "cache",
            artifact_dir=artifact,
            extra_readable=(extra,),
            local_only=True,
            ledger_home=None,
            cache_root=None,
        )
    else:
        expected.update(readable_worktree=checkout, extra_readable=(extra,), ledger_home=None)
    assert mounted == expected


@pytest.mark.parametrize("role", ["watchdog", "mender"])
def test_missing_readable_extra_does_not_discard_valid_mounts_or_bypass_validation(tmp_path, monkeypatch, caplog, role):
    checkout = tmp_path / "checkout"
    checkout.mkdir()
    common = tmp_path / "repo.git"
    common.mkdir()
    extra = tmp_path / "extra"
    extra.mkdir()
    stale = tmp_path / "deleted" / "scratch"
    dangling = tmp_path / "dangling"
    dangling.symlink_to(stale)
    extension = tmp_path / "projects/firestorm/pi/src/index.ts"
    tattle = tmp_path / "projects/tattle/pi/src/extension.ts"
    for path in (extension, tattle):
        path.parent.mkdir(parents=True)
        path.touch()
    bwrap = tmp_path / "bwrap"
    bwrap.touch(mode=0o700)
    monkeypatch.setenv("PATH", str(tmp_path), prepend=":")
    monkeypatch.setattr(Path, "home", lambda: tmp_path / "home")
    monkeypatch.setattr(control_sandbox.subprocess, "check_output", lambda *_, **__: str(common))

    def sandbox(*paths):
        return control_sandbox.prepare_session_sandbox(
            PROFILES[role],
            tmp_path / "runner/pi",
            sys.executable,
            worktree=checkout,
            extension_path=extension,
            readable_paths=paths,
            bazel_cache_dir=tmp_path / "cache",
            artifact_dir=tmp_path / "artifact",
        )

    prefix = sandbox(stale, extra).prefix
    assert str(stale) not in prefix
    assert f"Skipping missing extra readable path: {stale}" in caplog.text
    assert any(prefix[i : i + 3] == ("--ro-bind", str(extra), str(extra)) for i in range(len(prefix) - 2))
    for invalid in (dangling, Path("relative")):
        with pytest.raises(RuntimeError, match="extra readable path is unavailable"):
            sandbox(invalid)
    if role == "mender":
        for overlap in (extra / ".." / checkout.name, common):
            with pytest.raises(RuntimeError, match="extra readable path overlaps the worktree or Git store"):
                sandbox(overlap)


@pytest.mark.parametrize("role", ["critic", "mender", "supervisor", "tank-reader", "tank-writer"])
def test_every_filesystem_policy_reads_the_transcripts_kept_files(tmp_path, monkeypatch, role):
    """Large attachments are kept beside the transcript and named in its prompts by path: every policy mounts them
    read-only, whichever activation resumes the transcript. (The mount contract only: a tank's own file tools still
    refuse paths outside its checkout, and tanks take no uploads.)"""
    checkout = tmp_path / "checkout"
    checkout.mkdir()
    common = tmp_path / "repo.git"
    common.mkdir()
    pi = tmp_path / "projects/firestorm/pi/src"
    pi.mkdir(parents=True)
    for entry in ("index.ts", "tank-files.ts"):
        (pi / entry).touch()
    tattle = tmp_path / "projects/tattle/pi/src/extension.ts"
    tattle.parent.mkdir(parents=True)
    tattle.touch()
    (tmp_path / "bwrap").touch(mode=0o700)
    monkeypatch.setenv("PATH", str(tmp_path), prepend=":")
    monkeypatch.setattr(Path, "home", lambda: tmp_path / "home")
    linked = common / "worktrees" / "checkout"  # a critic's checkout is a linked worktree of the store
    linked.mkdir(parents=True)

    def git(command, **_):
        return str(linked if "--absolute-git-dir" in command else common)

    monkeypatch.setattr(control_sandbox.subprocess, "check_output", git)
    session_dir = tmp_path / "activations" / "root-1" / "pi-session"
    session_dir.mkdir(parents=True)
    entry = "tank-files.ts" if role.startswith("tank-") else "index.ts"

    prefix = control_sandbox.prepare_session_sandbox(
        PROFILES[role],
        session_dir,
        sys.executable,
        worktree=checkout,
        extension_path=pi / entry,
        bazel_cache_dir=tmp_path / "cache",
        artifact_dir=tmp_path / "artifact",
    ).prefix
    kept = str((tmp_path / "activations" / "root-1" / "files").resolve())
    binds = [
        prefix[i : i + 3]
        for i in range(len(prefix) - 2)
        if prefix[i].startswith("--") and kept in prefix[i + 1 : i + 3]
    ]
    assert binds == [("--ro-bind", kept, kept)]


@pytest.mark.parametrize(
    ("read_only", "role", "bind"), [(True, "tank-reader", "--ro-bind"), (False, "tank-writer", "--bind")]
)
def test_room_launch_mounts_only_its_workspace_and_room_resources(tmp_path_factory, monkeypatch, read_only, role, bind):
    root = tmp_path_factory.mktemp("room")
    manager, launched = _manager(root)
    checkout = root / "room"
    checkout.mkdir()
    cache = root / "cache"
    cache.mkdir()
    home = root / "home"
    config = home / ".pi/agent"
    config.mkdir(parents=True)
    auth = config / "auth.json"
    auth.write_text("{}")
    monkeypatch.setattr(Path, "home", lambda: home)
    monkeypatch.setenv("FORGEJO_TOKEN", "host-token")

    # Build the real mount plan without requiring bubblewrap on the test worker.
    bwrap = root / "bwrap"
    bwrap.touch(mode=0o700)
    monkeypatch.setenv("PATH", str(root), prepend=":")

    class PiLaunchCaptured(Exception):
        pass

    async def capture(*, cwd, command_prefix, base_env, env_overrides, **_):
        prefix = tuple(command_prefix)
        assert prefix[0] == str(bwrap) and cwd == checkout
        mounts = [prefix[i : i + 3] for i, flag in enumerate(prefix) if flag in {"--bind", "--ro-bind"}]
        assert [mount for mount in mounts if mount[2] == str(checkout)] == [(bind, str(checkout), str(checkout))]
        assert not {str(cache), str(config)}.intersection(src for _, src, _ in mounts)
        entry = str(activation.PI_EXTENSION.with_name("tank-files.ts").resolve())
        assert ("--ro-bind", entry, entry) in mounts
        assert ("--ro-bind", str(auth), base_env["PI_CODING_AGENT_DIR"] + "/auth.json") in mounts
        assert "FORGEJO_TOKEN" not in base_env
        assert env_overrides == {}
        raise PiLaunchCaptured

    monkeypatch.setattr(PiRpcProcess, "start", staticmethod(capture))
    monkeypatch.setattr(runner_main, "run_host", RunnerHost.start)
    session_class = room_session_class(read_only=read_only)
    assert session_class == role
    manager.launch(activation_id="fish", cwd=checkout, role=session_class, bazel_cache_dir=cache, pi=sys.executable)
    # Skip the env prefix that clears inherited Bazel runfiles for the room runner.
    command = launched["command"]
    args = _parser().parse_args(command[command.index("runner") + 1 :])
    with pytest.raises(PiLaunchCaptured):
        asyncio.run(runner_main._run(args))


@pytest.mark.parametrize("role", ["tank-reader", "tank-writer"])
def test_room_launch_refuses_extra_readable_paths_before_tmux(tmp_path, role):
    manager, launched = _manager(tmp_path)
    extra = tmp_path / "private.txt"
    extra.touch()
    with pytest.raises(ValueError, match="a tank cannot mount extra readable paths"):
        manager.launch(
            activation_id="fish", cwd=tmp_path, role=role, bazel_cache_dir=tmp_path / "cache", readable_paths=[extra]
        )
    assert not launched


def test_resident_harness_uses_installed_head_grant_and_immutable_files(tmp_path, monkeypatch):
    manager, _ = _manager(tmp_path)
    extension = tmp_path / "release/pi/src/index.ts"
    extension.parent.mkdir(parents=True)
    extension.write_text("// entrypoint")
    actions = tmp_path / "actions-immutable.json"
    actions.write_text("{}")
    monkeypatch.setattr(activation, "current_boot_id", lambda: "this-boot")
    marker = {"boot_id": "this-boot", "runner_pid": 10}
    monkeypatch.setattr(activation, "read_birth_marker", lambda *_: marker)
    fields = {"--role": "supervisor", f"--pi-arg={extension}": "--actions-manifest", "--actions-manifest": str(actions)}
    monkeypatch.setattr(manager, "_bound_runner_fields", lambda *_: fields)
    digests = prime_harness_digests(extension, actions)
    assert all(digests)
    assert manager.prime_harness("head") == digests

    fields["--role"] = "implementer"  # Conversation lifecycle alone does not make this the resident head.
    assert manager.prime_harness("head") is None
    fields["--role"] = "not-installed"
    assert manager.prime_harness("head") is None
    fields.pop("--role")  # Never default unidentified resident processes to the head profile.
    assert manager.prime_harness("head") is None
    fields["--role"] = "installed-head"
    monkeypatch.setattr(activation, "PROFILES", {**PROFILES, "installed-head": PROFILES["supervisor"]})
    mutable = tmp_path / "actions.json"
    mutable.write_text("{}")
    fields["--actions-manifest"] = str(mutable)
    assert manager.prime_harness("head") == (digests[0], None)
    marker["boot_id"] = "old-boot"
    assert manager.prime_harness("head") is None


def test_unrecognized_installed_filesystem_cannot_start_a_sandbox(tmp_path):
    with pytest.raises(ValueError, match="unknown sandbox filesystem policy"):
        control_sandbox.prepare_session_sandbox(
            replace(PROFILES["mender"], filesystem="source_not_a_policy"), tmp_path, "pi", worktree=tmp_path
        )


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
    ("role", "apex"),
    [
        ("supervisor", True),
        ("implementer", True),
        ("supervisor", False),
        ("mender", False),
        ("implementer", False),
    ],
)
def test_apex_runner_launch(tmp_path_factory, monkeypatch, role, apex) -> None:
    # Keep the derived socket paths short. No sockets or subprocesses are opened.
    root = tmp_path_factory.mktemp("apex")
    manager, launched = _manager(root)
    credential = root / "forge.json"
    credential.write_text(json.dumps({"token": "assigned-token", "host": "https://forge.example", "repo": "o/r"}))
    monkeypatch.setenv("FORGEJO_TOKEN", "ambient-token")
    monkeypatch.setenv("FIRESTORM_APEX_TOKEN", "host-mcp-token")
    monkeypatch.setenv("FIRESTORM_LANDING_TOKEN", "not-for-pi")

    def prepare_sandbox(*args, **kwargs):
        assert not apex, "unsandboxed launches must not prepare a mount namespace"
        assert kwargs["readable_worktree" if role == "supervisor" else "writable_worktree"] == root
        assert kwargs["ledger_home"] == root / "ledger"
        return ControlSandbox(("bwrap", "--"), "sandboxed-pi", root, {"HOME": "/private"})

    monkeypatch.setattr(control_sandbox, "prepare_control_sandbox", prepare_sandbox)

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


@pytest.mark.parametrize(
    ("role", "local_only", "error"),
    [
        pytest.param("mender", False, "only a director's head can run unsandboxed", id="missing-grant"),
        pytest.param("supervisor", True, "only a director's head can run unsandboxed", id="local-only"),
        pytest.param("unknown", False, "invalid activation role", id="unknown-role"),
    ],
)
def test_activation_and_direct_runner_independently_refuse_unsandboxed(tmp_path, role, local_only, error):
    manager, launched = _manager(tmp_path)
    with pytest.raises(ValueError, match=error):
        manager.launch(
            activation_id="act",
            cwd=tmp_path,
            role=role,
            bazel_cache_dir=tmp_path / "cache",
            unsandboxed=True,
            local_only=local_only,
        )
    assert not launched
    with pytest.raises(ValueError, match=error):
        _host(tmp_path, "act", role, unsandboxed=True, local_only=local_only)


def test_activation_refuses_unsandboxed_text_only_session(tmp_path):
    manager, launched = _manager(tmp_path)
    with pytest.raises(ValueError, match="only a director's head can run unsandboxed"):
        manager.launch(
            activation_id="act",
            cwd=tmp_path,
            role="supervisor",
            bazel_cache_dir=tmp_path / "cache",
            unsandboxed=True,
            text_only=True,
        )
    assert not launched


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
    target = "b" * 64
    env_policy = _host(
        tmp_path, "mn-1", "mender", test_policy="existing_first", test_base=base, test_target=target
    ).pi_environment()
    assert (env_policy["FIRESTORM_TEST_POLICY"], env_policy["FIRESTORM_TEST_BASE"]) == ("existing_first", base)
    assert env_policy["FIRESTORM_TEST_TARGET"] == target
    assert "FIRESTORM_WORKER_CHECKS" not in _host(tmp_path, "mn-1", "mender").pi_environment()


@pytest.mark.parametrize(
    ("role", "options", "activation_error", "runner_error"),
    [
        ("critic", {"checks_json": "{}"}, "worker checks require a mender", "worker checks require a mender"),
        ("mender", {"checks_json": "{}"}, "missing worker rules", "missing worker rules"),
        (
            "critic",
            {"test_policy": "open", "test_base": "a" * 40},
            "a test policy requires a mender and its pinned Git base",
            "a mender test policy requires pinned Git objects",
        ),
        (
            "mender",
            {"test_policy": "open"},
            "a test policy requires a mender and its pinned Git base",
            "a mender test policy requires pinned Git objects",
        ),
    ],
    ids=["ungranted-packet", "malformed-packet", "ungranted-test-policy", "missing-base"],
)
def test_activation_and_direct_runner_independently_refuse_worker_policy(
    tmp_path, monkeypatch, role, options, activation_error, runner_error
):
    monkeypatch.chdir(tmp_path)
    manager, launched = _manager(Path("."))
    with pytest.raises(ValueError, match=activation_error):
        manager.launch(activation_id="act", cwd=tmp_path, role=role, bazel_cache_dir=tmp_path / "cache", **options)
    assert not launched
    with pytest.raises(ValueError, match=runner_error):
        _host(tmp_path, "act", role, **options)


@pytest.mark.parametrize(("base", "target"), [("main", None), ("a" * 40, "main")], ids=["base", "target"])
def test_runner_refuses_unpinned_test_objects_in_activation_argv(tmp_path, monkeypatch, base, target):
    async def unexpected_start(_host):
        pytest.fail("runner accepted a ref name instead of a pinned object")

    monkeypatch.setattr(runner_main, "run_host", unexpected_start)
    monkeypatch.chdir(tmp_path)
    manager, launched = _manager(Path("."))
    manager.launch(
        activation_id="act",
        cwd=tmp_path,
        role="mender",
        bazel_cache_dir=tmp_path / "cache",
        test_policy="open",
        test_base=base,
        test_target=target,
    )
    args = _parser().parse_args(launched["command"][1:])
    assert (args.test_base, args.test_target) == (base, target)
    with pytest.raises(ValueError, match="a mender test policy requires pinned Git objects"):
        asyncio.run(runner_main._run(args))


def test_activation_omits_and_runner_refuses_a_pin_without_test_policy(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    manager, launched = _manager(Path("."))
    target = "b" * 64
    manager.launch(
        activation_id="act", cwd=tmp_path, role="mender", bazel_cache_dir=tmp_path / "cache", test_target=target
    )
    assert "--test-target" not in launched["command"]
    with pytest.raises(ValueError, match="a mender test policy requires pinned Git objects"):
        _host(tmp_path, "act", "mender", test_target=target)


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
    assert (
        _host(tmp_path, "cr-1", "critic", ci_diagnostics=args.ci_diagnostics).pi_environment()[
            "FIRESTORM_CI_DIAGNOSTICS"
        ]
        == "1"
    )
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
