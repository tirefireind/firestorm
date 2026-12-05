"""A critic builds and tests one checkout; it cannot move a ref or see beyond its mounts.
A mender commits on a branch in its own, as the account it was given."""

from __future__ import annotations

import asyncio
import json
import shutil
import subprocess
from pathlib import Path

import pytest

from firestorm.runtime.activation import ActivationManager
from firestorm.runtime.control_sandbox import (
    forge_environment,
    prepare_critic_sandbox,
    prepare_mender_sandbox,
    prepare_supervisor_sandbox,
)
from firestorm.runtime.runner_host import RunnerHost, firestorm_extension
from firestorm.watch.checkout import CheckoutError, ReviewCheckout

FAKE_PI = Path(__file__).with_name("fake_pi.py")
IDENTITY = ("-c", "user.name=Firestorm", "-c", "user.email=firestorm@example.invalid")


def git(cwd: Path, *args: str) -> str:
    return subprocess.run(["git", "-C", str(cwd), *args], check=True, capture_output=True, text=True).stdout.strip()


@pytest.fixture
def forge(tmp_path: Path) -> Path:
    """An upstream with a trunk and one pull request head, as a forge would serve them."""
    upstream = tmp_path / "upstream"
    subprocess.run(["git", "init", "-q", "-b", "trunk", str(upstream)], check=True)
    (upstream / "source.txt").write_text("base\n")
    (upstream / ".gitignore").write_text("bazel-*\n")
    git(upstream, "add", ".")
    git(upstream, *IDENTITY, "commit", "-qm", "base")
    git(upstream, "checkout", "-q", "-b", "feature")
    (upstream / "source.txt").write_text("changed\n")
    git(upstream, *IDENTITY, "commit", "-qam", "change")
    git(upstream, "update-ref", "refs/pull/7/head", "HEAD")
    git(upstream, "checkout", "-q", "trunk")
    return upstream


def test_checkout_pins_the_three_commits_and_reuses_a_slot_without_losing_its_build_outputs(
    tmp_path: Path, forge: Path
) -> None:
    checkout = ReviewCheckout(tmp_path / "watch", str(forge))
    fetched = checkout.fetch(7, "trunk", "trunk")
    assert fetched.head_sha == git(forge, "rev-parse", "refs/pull/7/head")
    assert fetched.base_sha == fetched.trusted_sha == fetched.merge_base == git(forge, "rev-parse", "trunk")
    slot = checkout.prepare_slot(0, fetched.head_sha)
    assert (slot / "source.txt").read_text() == "changed\n"
    # What a review leaves behind: an edit, a stray file, and ignored build output.
    (slot / "source.txt").write_text("tampered\n")
    (slot / "stray.txt").write_text("left over\n")
    (slot / "bazel-out").mkdir()
    assert checkout.prepare_slot(0, fetched.trusted_sha) == slot
    assert (slot / "source.txt").read_text() == "base\n"
    assert not (slot / "stray.txt").exists()
    assert (slot / "bazel-out").is_dir()
    with pytest.raises(CheckoutError, match="git fetch failed"):
        checkout.fetch(8, "trunk", "trunk")


@pytest.mark.skipif(shutil.which("bwrap") is None, reason="critic namespace requires bubblewrap")
def test_critic_namespace_reads_history_and_builds_but_cannot_move_a_ref(tmp_path: Path, forge: Path) -> None:
    checkout = ReviewCheckout(tmp_path / "watch", str(forge))
    fetched = checkout.fetch(7, "trunk", "trunk")
    slot = checkout.prepare_slot(0, fetched.head_sha)
    book = tmp_path / "book"
    book.mkdir()
    (book / "chapter.md").write_text("authoritative\n")
    private = tmp_path / "private"
    private.mkdir()
    sandbox = prepare_critic_sandbox(
        tmp_path / "runner/pi-session",
        str(FAKE_PI),
        worktree=slot,
        bazel_cache_dir=tmp_path / "watch/bazel-cache",
        artifact_dir=tmp_path / "artifacts/critic",
        readable_paths=(book,),
    )

    def inside(*command: str) -> subprocess.CompletedProcess[str]:
        return subprocess.run([*sandbox.prefix, *command], env=sandbox.env, capture_output=True, text=True, check=False)

    assert sandbox.cwd == slot.resolve()
    diff = inside("/usr/bin/git", "diff", "--name-only", fetched.merge_base, fetched.head_sha)
    assert (diff.returncode, diff.stdout.strip()) == (0, "source.txt")
    assert inside("/usr/bin/git", "show", f"{fetched.trusted_sha}:source.txt").stdout == "base\n"
    assert inside("/usr/bin/git", "status", "--short").returncode == 0
    # It may scribble in its checkout and its Bazel cache; the watch resets the first and reuses the second.
    assert inside("/usr/bin/touch", str(slot / "scratch.txt")).returncode == 0
    assert inside("/usr/bin/touch", str(Path.home() / ".cache/bazel/probe")).returncode == 0
    assert (tmp_path / "watch/bazel-cache/probe").is_file()
    assert inside("/usr/bin/cat", str(book / "chapter.md")).stdout == "authoritative\n"
    assert inside("/usr/bin/touch", str(book / "edit.md")).returncode != 0
    assert inside("/usr/bin/test", "-e", str(private)).returncode == 1
    # No ref moves and no object lands: the store is read-only apart from this worktree's own index.
    before = git(checkout.repo, "for-each-ref")
    assert inside("/usr/bin/git", "update-ref", "refs/firestorm/trusted", fetched.head_sha).returncode != 0
    assert inside("/usr/bin/git", *IDENTITY, "commit", "-qam", "sneak").returncode != 0
    assert inside("/usr/bin/git", "branch", "sneak").returncode != 0
    assert git(checkout.repo, "for-each-ref") == before

    with pytest.raises(RuntimeError, match="read-only Git store needs a linked worktree"):
        prepare_critic_sandbox(
            tmp_path / "other/pi-session",
            str(FAKE_PI),
            worktree=forge,
            bazel_cache_dir=tmp_path / "watch/bazel-cache",
            artifact_dir=tmp_path / "artifacts/other",
        )
    with pytest.raises(RuntimeError, match="extra readable path is unavailable"):
        prepare_critic_sandbox(
            tmp_path / "other/pi-session",
            str(FAKE_PI),
            worktree=slot,
            bazel_cache_dir=tmp_path / "watch/bazel-cache",
            artifact_dir=tmp_path / "artifacts/other",
            readable_paths=(tmp_path / "absent",),
        )


@pytest.mark.skipif(shutil.which("bwrap") is None, reason="supervisor namespace requires bubblewrap")
def test_a_supervisor_reads_its_checkout_and_its_paths_and_writes_nothing(tmp_path: Path, forge: Path) -> None:
    checkout = ReviewCheckout(tmp_path / "watch", str(forge))
    head = checkout.checkout_at(tmp_path / "watch/head", checkout.fetch_ref("trunk"))
    goal = tmp_path / "goal"
    goal.mkdir()
    (goal / "GOAL.md").write_text("required reading\n")
    sandbox = prepare_supervisor_sandbox(
        tmp_path / "runner/pi-session", str(FAKE_PI), worktree=head, readable_paths=(goal,)
    )

    def inside(*command: str) -> subprocess.CompletedProcess[str]:
        return subprocess.run([*sandbox.prefix, *command], env=sandbox.env, capture_output=True, text=True, check=False)

    assert inside("/usr/bin/cat", str(head / "source.txt")).stdout == "base\n"
    assert inside("/usr/bin/cat", str(goal / "GOAL.md")).stdout == "required reading\n"
    assert inside("/usr/bin/touch", str(head / "edit.txt")).returncode != 0
    assert inside("/usr/bin/touch", str(goal / "edit.md")).returncode != 0
    assert inside("/usr/bin/test", "-e", str(Path.home() / ".cache/bazel")).returncode == 1


@pytest.mark.skipif(shutil.which("bwrap") is None, reason="supervisor namespace requires bubblewrap")
def test_a_supervisor_writes_its_jobs_ledger_home_with_tattle_beside_its_extension(tmp_path: Path, forge: Path) -> None:
    checkout = ReviewCheckout(tmp_path / "watch", str(forge))
    head = checkout.checkout_at(tmp_path / "watch/head", checkout.fetch_ref("trunk"))
    home = tmp_path / "ledgers/sv-x"
    home.mkdir(parents=True)
    sandbox = prepare_supervisor_sandbox(tmp_path / "runner/pi-session", str(FAKE_PI), worktree=head, ledger_home=home)
    assert sandbox.env["TATTLE_HOME"] == str(home)

    def inside(*command: str) -> subprocess.CompletedProcess[str]:
        return subprocess.run([*sandbox.prefix, *command], env=sandbox.env, capture_output=True, text=True, check=False)

    assert inside("/usr/bin/sh", "-c", 'echo "{}" >> "$TATTLE_HOME/plan.jsonl"').returncode == 0
    assert (home / "plan.jsonl").read_text() == "{}\n"
    assert inside("/usr/bin/touch", str(head / "edit.txt")).returncode != 0  # Still nothing else.
    tattle = Path(__file__).resolve().parents[2] / "tattle/pi/src/extension.ts"
    assert inside("/usr/bin/test", "-r", str(tattle.resolve())).returncode == 0


@pytest.mark.skipif(shutil.which("bwrap") is None, reason="mender namespace requires bubblewrap")
def test_mender_namespace_commits_on_its_branch_as_the_account_it_was_given(
    tmp_path: Path, forge: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("OP_SERVICE_ACCOUNT_TOKEN", "test-op-service-token")
    checkout = ReviewCheckout(tmp_path / "watch", str(forge))
    head = checkout.fetch_ref("trunk")
    assert head == git(forge, "rev-parse", "trunk")
    slot = checkout.prepare_slot(0, head)
    private = tmp_path / "private"
    private.mkdir()
    toolkit = slot / "bin"
    toolkit.mkdir()
    for name in ("dotslash", "bazel"):
        (toolkit / name).write_text("#!/bin/sh\nexit 0\n")
        (toolkit / name).chmod(0o755)
    cache = tmp_path / "cache"
    sandbox = prepare_mender_sandbox(
        tmp_path / "runner/pi-session",
        str(FAKE_PI),
        worktree=slot,
        bazel_cache_dir=tmp_path / "watch/bazel-cache",
        artifact_dir=tmp_path / "artifacts/mender",
        cache_root=cache,
    )
    account = {
        "token": "author-secret",
        "host": "https://forge.example",
        "repo": "o/r",
        "user": "claude",
        "name": "claude",
        "email": "claude@claude.ai",
    }
    env = {**sandbox.env, **forge_environment(account)}

    def inside(*command: str, stdin: str | None = None) -> subprocess.CompletedProcess[str]:
        return subprocess.run(
            [*sandbox.prefix, *command], env=env, input=stdin, capture_output=True, text=True, check=False
        )

    assert inside("/usr/bin/printenv", "OP_SERVICE_ACCOUNT_TOKEN").returncode == 1
    assert "test-op-service-token" not in " ".join(sandbox.prefix)
    # Its bazel, whatever process runs it, is Firestorm's guard: a startup option is refused inside.
    shim = Path(__file__).resolve().parents[1] / "pi" / "bin" / "bazel"
    assert inside("/bin/sh", "-c", "command -v bazel").stdout.strip() == str(shim)
    assert inside("/bin/sh", "-c", "command -v dotslash").stdout.strip() == str(toolkit / "dotslash")
    seeded = inside("/bin/sh", "-c", 'printf blob > "$DOTSLASH_CACHE/pinned"; printf cache > "$COHESION_CACHE_DIR/key"')
    assert seeded.returncode == 0, seeded.stderr
    assert (cache / "dotslash" / "pinned").read_text() == "blob"
    assert (cache / "cohesion" / "key").read_text() == "cache"
    refused = inside("/bin/sh", "-c", "bazel --output_user_root=/tmp/x build //a")
    assert refused.returncode == 2 and "startup option" in refused.stderr

    name = "arrdem/flake-14-repository-wall-clock-gate"
    assert inside("/usr/bin/git", "switch", "-qc", name).returncode == 0
    (slot / "source.txt").write_text("repaired\n")
    committed = inside("/usr/bin/git", "commit", "-qam", "fix(test): arm the timer first")
    assert committed.returncode == 0, committed.stderr
    # The commit is the account's, whatever Git identity the host's own configuration carries.
    assert git(checkout.repo, "log", "-1", "--format=%an <%ae> / %cn <%ce>", name) == (
        "claude <claude@claude.ai> / claude <claude@claude.ai>"
    )
    # A push to the forge authenticates as the account, from the environment alone.
    filled = inside("/usr/bin/git", "credential", "fill", stdin="protocol=https\nhost=forge.example\n\n")
    assert filled.returncode == 0 and "username=claude\npassword=author-secret\n" in filled.stdout
    elsewhere = inside("/usr/bin/git", "credential", "fill", stdin="protocol=https\nhost=other.example\n\n")
    assert "author-secret" not in elsewhere.stdout + elsewhere.stderr
    assert "author-secret" not in " ".join(sandbox.prefix)
    assert inside("/usr/bin/test", "-e", str(private)).returncode == 1
    # The next attempt on the span starts from the head again: the slot is detached, the branch dropped.
    assert checkout.prepare_slot(0, head) == slot and (slot / "source.txt").read_text() == "base\n"
    checkout.drop_branch(name)
    checkout.drop_branch("arrdem/never-existed")
    assert name not in git(checkout.repo, "for-each-ref")


def test_a_slot_worktree_goes_whole_when_its_activation_ends_and_can_be_made_again(tmp_path: Path, forge: Path) -> None:
    checkout = ReviewCheckout(tmp_path / "watch", str(forge))
    head = checkout.fetch_ref("trunk")
    slot = checkout.prepare_slot(0, head)
    scratch = slot / ".tmp" / "agent"
    scratch.mkdir(parents=True)
    (scratch / "build.log").write_text("output\n")
    (scratch / "build.log").chmod(0o444)
    scratch.chmod(0o555)
    (slot / "bazel-out").symlink_to(tmp_path / "elsewhere")  # a convenience link into a cache, dangling
    checkout.remove_worktree(slot)
    assert not slot.exists() and str(slot) not in git(checkout.repo, "worktree", "list")
    assert checkout.prepare_slot(0, head) == slot and (slot / "source.txt").read_text() == "base\n"
    checkout.remove_worktree(tmp_path / "watch" / "slots" / "9")  # one that was never made


def test_an_unpublished_worktree_snapshot_survives_slot_reuse(tmp_path: Path, forge: Path) -> None:
    checkout = ReviewCheckout(tmp_path / "watch", str(forge))
    trunk = checkout.fetch_ref("trunk")
    slot = checkout.prepare_slot(0, trunk)
    ref = "refs/firestorm/wip/sv-goal/span-1"
    assert checkout.save_wip(slot, trunk, ref) is None
    (slot / "source.txt").write_text("committed\n")
    git(slot, *IDENTITY, "commit", "-qam", "local repair")
    commit = git(slot, "rev-parse", "HEAD")
    assert checkout.save_wip(slot, trunk, ref) == commit
    (slot / "source.txt").unlink()
    (slot / "new.txt").write_text("uncommitted\n")
    (slot / "bazel-out").mkdir()
    status = git(slot, "status", "--porcelain")
    sha = checkout.save_wip(slot, trunk, ref)
    assert sha and git(slot, "rev-parse", "HEAD") == commit
    assert git(slot, "status", "--porcelain") == status
    assert git(checkout.repo, "rev-parse", f"{sha}^") == commit
    checkout.remove_worktree(slot)
    slot = checkout.prepare_slot(0, trunk)
    assert checkout.wip_sha(ref) == sha
    assert git(slot, "ls-tree", "--name-only", sha).splitlines() == [".gitignore", "new.txt"]
    assert checkout.show(sha, "new.txt") == "uncommitted"
    checkout.clear_wip(ref)
    assert checkout.wip_sha(ref) is None


def test_a_branch_another_slot_still_holds_is_released_before_it_is_dropped(tmp_path: Path, forge: Path) -> None:
    # A repair ran in slot 2 and left it on its branch; its follow-up is given slot 0.
    checkout = ReviewCheckout(tmp_path / "watch", str(forge))
    head = checkout.fetch_ref("trunk")
    held = checkout.prepare_slot(2, head)
    name = "arrdem/flake-56-test-eva-ship-parity"
    git(held, "switch", "-qc", name)
    checkout.prepare_slot(0, head)
    checkout.drop_branch(name)
    assert name not in git(checkout.repo, "for-each-ref")
    assert git(held, "rev-parse", "--abbrev-ref", "HEAD") == "HEAD"  # detached, at the same commit
    assert git(held, "rev-parse", "HEAD") == head


def test_an_account_for_git_is_all_or_nothing() -> None:
    reader = {"token": "t", "host": "https://forge.example", "repo": "o/r"}
    assert forge_environment(reader) == {
        "FORGEJO_TOKEN": "t",
        "FORGEJO_HOST": "https://forge.example",
        "FORGEJO_REPO": "o/r",
    }
    assert forge_environment({}) == {}
    for broken in (
        {**reader, "user": "claude"},
        {"token": "t"},
        {**reader, "shell": "rm -rf"},
        {**reader, "user": "claude", "name": "claude\nx", "email": "c@x"},
    ):
        with pytest.raises(ValueError, match="invalid forge credential file"):
            forge_environment(broken)


@pytest.mark.skipif(shutil.which("bwrap") is None, reason="critic namespace requires bubblewrap")
@pytest.mark.parametrize("role", ["critic", "mender"])
def test_a_source_runner_starts_in_its_namespace_with_the_watch_cache(
    tmp_path: Path, forge: Path, role: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    checkout = ReviewCheckout(tmp_path / "watch", str(forge))
    slot = checkout.prepare_slot(0, checkout.fetch(7, "trunk", "trunk").head_sha)
    monkeypatch.setenv("OP_SERVICE_ACCOUNT_TOKEN", "ambient-token")

    async def launch() -> None:
        root = tmp_path / "host"
        root.mkdir()
        forge_file = root / "forge.json"
        account = {"token": "forge-secret", "host": "https://forge.example", "repo": "o/r"}
        if role == "mender":
            account["secrets"] = {"OP_SERVICE_ACCOUNT_TOKEN": "provisioned-token"}
        forge_file.write_text(json.dumps(account))
        host = RunnerHost(
            activation_id=f"{role}-a",
            role=role,
            cwd=slot,
            session_dir=root / "pi-session",
            journal_path=root / "events.jsonl",
            control_socket=root / "control.sock",
            events_socket=root / "events.sock",
            executable=str(FAKE_PI),
            task_ref="pr:7@abc",
            bazel_cache_dir=tmp_path / "watch/bazel-cache",
            forge_file=forge_file,
        )
        # The watch deletes the file when the review ends; the runner must not need it again.
        forge_file.unlink()
        await host.start()
        try:
            assert host.rpc and host.rpc.process.returncode is None
            assert (host.driver_summary()["phase"], host.driver_summary()["role"]) == ("running", role)
            assert (tmp_path / "watch/bazel-cache").is_dir()
            configured = next(
                event for event in host.journal.iter_after(0) if event["type"] == "activation_bridge_configured"
            )
            assert configured["forge"] == {"token": "forge-secret", "host": "https://forge.example", "repo": "o/r"}
            assert configured["has_op_service_account"] == (role == "mender")
            assert "forge-secret" not in str(host.driver_summary())
            assert "provisioned-token" not in str(host.driver_summary())
        finally:
            await host.close()

    asyncio.run(launch())


def test_the_runner_accepts_the_command_the_manager_builds_for_every_source_role(tmp_path: Path) -> None:
    """The launch command and the runner that reads it must agree: a role's runner that refuses its
    own command dies before writing a journal, and every activation of that role fails to start."""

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
    for role, task in (("critic", "pr:7@abc"), ("mender", "span:1@abc"), ("supervisor", "goal:sv-x")):
        manager.launch(
            activation_id=role[0], cwd=tmp_path, role=role, task_ref=task, bazel_cache_dir=tmp_path / "cache"
        )
        pi_args = [arg[len("--pi-arg=") :] for arg in launched["command"] if arg.startswith("--pi-arg=")]
        assert "builtin:codemode" in pi_args
        assert firestorm_extension(pi_args).name == "index.ts"
    with pytest.raises(ValueError, match="only one Firestorm extension"):
        firestorm_extension(["--extension", "/a/index.ts", "--extension", "/b/other.ts"])


def test_only_a_critic_takes_a_watch_cache_and_it_gets_review_tools_only(
    tmp_path_factory: pytest.TempPathFactory,
) -> None:
    tmp_path = tmp_path_factory.mktemp("runner")
    with pytest.raises(ValueError, match="a critic needs an explicit Bazel cache"):
        RunnerHost(
            activation_id="critic-b",
            role="critic",
            cwd=tmp_path,
            session_dir=tmp_path / "s",
            journal_path=tmp_path / "e.jsonl",
            control_socket=tmp_path / "c.sock",
            events_socket=tmp_path / "v.sock",
        )
    with pytest.raises(ValueError, match="invalid activation role"):
        RunnerHost(
            activation_id="worker-b",
            role="worker",
            cwd=tmp_path,
            session_dir=tmp_path / "s",
            journal_path=tmp_path / "e.jsonl",
            control_socket=tmp_path / "c.sock",
            events_socket=tmp_path / "v.sock",
            bazel_cache_dir=tmp_path / "cache",
        )
    credential = tmp_path / "forge.json"
    credential.write_text('{"token": "t", "host": "h", "repo": "o/r"}')
    with pytest.raises(ValueError, match="handed only to a source's agent"):
        RunnerHost(
            activation_id="watchdog-c",
            role="watchdog",
            cwd=tmp_path,
            session_dir=tmp_path / "s",
            journal_path=tmp_path / "e.jsonl",
            control_socket=tmp_path / "c.sock",
            events_socket=tmp_path / "v.sock",
            bazel_cache_dir=tmp_path / "cache",
            forge_file=credential,
        )
    credential.write_text('{"token": "t", "shell": "rm -rf"}')
    with pytest.raises(ValueError, match="invalid forge credential file"):
        RunnerHost(
            activation_id="critic-e",
            role="critic",
            cwd=tmp_path,
            session_dir=tmp_path / "s",
            journal_path=tmp_path / "e.jsonl",
            control_socket=tmp_path / "c.sock",
            events_socket=tmp_path / "v.sock",
            bazel_cache_dir=tmp_path / "cache",
            forge_file=credential,
        )
    manager = ActivationManager(instance_root=tmp_path / "instance", runner_command=["runner"])
    with pytest.raises(ValueError, match="watch activations require a Bazel cache"):
        manager.launch(activation_id="critic-c", cwd=tmp_path, role="critic")
    with pytest.raises(ValueError, match="invalid activation role"):
        manager.launch(activation_id="worker-c", cwd=tmp_path, role="worker", bazel_cache_dir=tmp_path / "cache")
    launched = {}
    manager.tmux = type(
        "Tmux",
        (),
        {
            "session_name": staticmethod(lambda activation_id: activation_id),
            "launch": lambda self, **kwargs: launched.update(kwargs),
        },
    )()
    with pytest.raises(ValueError, match="only source roles take a forge credential"):
        manager.launch(
            activation_id="watchdog-d",
            cwd=tmp_path,
            role="watchdog",
            bazel_cache_dir=tmp_path / "cache",
            forge_file=credential,
        )
    manager.launch(
        activation_id="critic-d",
        cwd=tmp_path,
        role="critic",
        task_ref="pr:7@abc",
        bazel_cache_dir=tmp_path / "cache",
        readable_paths=[tmp_path / "book"],
        forge_file=credential,
    )
    command = launched["command"]
    assert "--pi-arg=builtin:codemode" in command
    # The command line carries where the credential is, never what it is.
    assert command[command.index("--forge-file") + 1] == str(credential)
    assert not any("rm -rf" in part for part in command)
    assert (
        "--pi-arg=read,bash,grep,find,ls,codemode,firestorm_log,firestorm_submit_review,firestorm_ci_diagnostics"
        in command
    )
    assert command[command.index("--bazel-cache-dir") + 1] == str(tmp_path / "cache")
    assert command[command.index("--readable-path") + 1] == str(tmp_path / "book")
    assert command[command.index("--role") + 1] == "critic"
    # A mender is launched the same way, with the tools to change files and its own way to answer.
    manager.launch(
        activation_id="mender-a",
        cwd=tmp_path,
        role="mender",
        task_ref="span:14@abc",
        bazel_cache_dir=tmp_path / "cache",
        readable_paths=[tmp_path / "book"],
        forge_file=credential,
    )
    command = launched["command"]
    assert (
        "--pi-arg=read,bash,edit,write,grep,find,ls,codemode,firestorm_log,firestorm_submit_repair,firestorm_consult,firestorm_ci_diagnostics"
        in command
    )
    assert not any("firestorm_submit_review" in part for part in command)
    assert command[command.index("--forge-file") + 1] == str(credential)
    # A supervisor's head reads and asks: no shell, no editing, no forge credential.
    manager.launch(
        activation_id="sv-a",
        cwd=tmp_path,
        role="supervisor",
        task_ref="goal:sv-x",
        bazel_cache_dir=tmp_path / "cache",
        readable_paths=[tmp_path / "book"],
    )
    command = launched["command"]
    assert (
        "--pi-arg=read,grep,find,ls,codemode,firestorm_log,firestorm_look,firestorm_supervise,firestorm_bundles,firestorm_consult,firestorm_ci_diagnostics"
        in command
    )
    assert "--forge-file" not in command and command[command.index("--role") + 1] == "supervisor"
    assert "--ledger-home" not in command and not any("ledger_read" in part for part in command)
    # With the job's ledger home, a head and a mender get tattle's tools, pointed at it.
    ledgers = tmp_path / "ledgers/sv-x"
    manager.launch(
        activation_id="sv-l",
        cwd=tmp_path,
        role="supervisor",
        task_ref="goal:sv-x",
        bazel_cache_dir=tmp_path / "cache",
        ledger_home=ledgers,
        agent_id="head:sv-x",
    )
    command = launched["command"]
    assert command[command.index("--agent-id") + 1] == "head:sv-x"
    assert command[command.index("--ledger-home") + 1] == str(ledgers)
    tools = next(part for part in command if "firestorm_supervise" in part)
    assert (
        ",ledger_queue,ledger_claim,ledger_checkpoint,ledger_discover,ledger_block,ledger_release,ledger_integrate,"
        "ledger_discard,ledger_rows,ledger_read,"
    ) in tools
    manager.launch(
        activation_id="mender-l",
        cwd=tmp_path,
        role="mender",
        task_ref="span:14@abc",
        bazel_cache_dir=tmp_path / "cache",
        ledger_home=ledgers,
    )
    assert "ledger_checkpoint" in next(part for part in launched["command"] if "firestorm_submit_repair" in part)
    with pytest.raises(ValueError, match="a ledger home is for a supervisor and its menders"):
        manager.launch(
            activation_id="critic-l",
            cwd=tmp_path,
            role="critic",
            task_ref="pr:7@abc",
            bazel_cache_dir=tmp_path / "cache",
            ledger_home=ledgers,
        )
    # A follow-up continues the Pi session of the repair that opened the pull request.
    session = "01a20654-b5c7-70fb-a9c0-a4bad425cb25"
    saved = tmp_path / "instance/activations/mender-a/pi-session"
    saved.mkdir(parents=True, exist_ok=True)
    manager.tmux.find = lambda _name: None
    with pytest.raises(ValueError, match="previous worker Pi transcript is unavailable"):
        manager.launch(
            activation_id="mender-b",
            cwd=tmp_path,
            role="mender",
            task_ref="span:14@abd",
            bazel_cache_dir=tmp_path / "cache",
            worker_session_root="mender-a",
            worker_pi_session_id=session,
        )
    (saved / f"2026-11-23T02-55-44-584Z_{session}.jsonl").write_text("{}\n")
    manager.launch(
        activation_id="mender-b",
        cwd=tmp_path,
        role="mender",
        task_ref="span:14@abd",
        bazel_cache_dir=tmp_path / "cache",
        worker_session_root="mender-a",
        worker_pi_session_id=session,
    )
    command = launched["command"]
    assert command[command.index("--session-dir") + 1] == str(saved)
    assert (
        f"--pi-arg={session}" in command
        and command[command.index(f"--pi-arg={session}") - 1] == "--pi-arg=--session-id"
    )
    # A head lost with its runner continues its own session in the next.
    head_saved = tmp_path / "instance/activations/sv-a/pi-session"
    head_saved.mkdir(parents=True, exist_ok=True)
    (head_saved / f"2026-11-27T02-55-44-584Z_{session}.jsonl").write_text("{}\n")
    manager.launch(
        activation_id="sv-b",
        cwd=tmp_path,
        role="supervisor",
        task_ref="goal:sv-x",
        bazel_cache_dir=tmp_path / "cache",
        worker_session_root="sv-a",
        worker_pi_session_id=session,
    )
    assert launched["command"][launched["command"].index("--session-dir") + 1] == str(head_saved)
    # A critic starts every review afresh.
    with pytest.raises(ValueError, match="invalid worker session continuation"):
        manager.launch(
            activation_id="critic-z",
            cwd=tmp_path,
            role="critic",
            task_ref="pr:7@abc",
            bazel_cache_dir=tmp_path / "cache",
            worker_session_root="mender-a",
            worker_pi_session_id=session,
        )


def test_an_interactive_worktree_reuses_its_branch_without_discarding_edits(tmp_path: Path, forge: Path) -> None:
    checkout = ReviewCheckout(tmp_path / "watch", str(forge))
    head = checkout.fetch_ref("trunk")
    branch = "arrdem/sv-pair-work"
    path = checkout.checkout_session(tmp_path / "watch" / "head", branch, head)
    assert checkout._git("symbolic-ref", "--short", "HEAD", cwd=path) == branch
    (path / "pending-edit").write_text("Still here.")
    checkout.checkout_session(path, branch, head)
    assert (path / "pending-edit").read_text() == "Still here."
