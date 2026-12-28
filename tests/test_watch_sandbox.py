"""A critic builds and tests one checkout; it cannot move a ref or see beyond its mounts.
A mender commits on a branch in its own, as the account it was given."""

from __future__ import annotations

import asyncio
import json
import os
import shutil
import subprocess
import tempfile
from pathlib import Path

import pytest

from firestorm.driver.scheduler import DispatchStore
from firestorm.plugins.agent import profile_for
from firestorm.plugins.forgejo import parse_pull
from firestorm.plugins.git import CheckoutError, ReviewCheckout
from firestorm.runtime.activation import ActivationManager
from firestorm.runtime.control_sandbox import (
    forge_environment,
    prepare_control_sandbox,
    prepare_session_sandbox,
    project_scratch_path,
)
from firestorm.runtime.pi_rpc import PiRpcProcess
from firestorm.runtime.runner_host import RunnerHost, firestorm_extension
from firestorm.store import Store
from firestorm.transcript import TranscriptStore

# Reads the monorepo itself through Bazel's runfiles, so it has nothing to check
# in Firestorm's exported repo.
_MONOREPO = pytest.mark.skipif("TEST_SRCDIR" not in os.environ, reason="needs the monorepo's Bazel runfiles")

FAKE_PI = Path(__file__).with_name("fake_pi.py")
IDENTITY = ("-c", "user.name=Firestorm", "-c", "user.email=firestorm@example.invalid")
DRM_SYSFS = ("/sys/class/drm", "/sys/dev/char", "/sys/devices", "/sys/bus/pci")
HOST_RUNTIME = "/run/user/12345"


def _mock_sysfs(monkeypatch: pytest.MonkeyPatch, paths: tuple[str, ...]) -> None:
    exists = Path.exists

    def path_exists(path: Path) -> bool:
        return str(path) in paths if path.is_relative_to("/sys") else exists(path)

    monkeypatch.setattr(Path, "exists", path_exists)


@_MONOREPO
@pytest.mark.parametrize("source", [None, "", "explicit"])
def test_repo_bazel_resolves_source_from_the_launcher_when_unset(tmp_path: Path, source: str | None) -> None:
    runfiles = Path(os.environ["TEST_SRCDIR"]) / os.environ["TEST_WORKSPACE"]
    root = tmp_path / "checkout with spaces"
    wrapper = root / "bin/bazel"
    wrapper.parent.mkdir(parents=True)
    shutil.copy(runfiles / "bin/bazel", wrapper)
    actual_source = tmp_path / source if source else root
    shim = actual_source / "projects/bazelshim/src/bazelshim/__main__.py"
    shim.parent.mkdir(parents=True)
    shim.write_text('#!/bin/sh\nprintf "%s\\n" "$@"\n')
    shim.chmod(0o755)
    env = os.environ.copy()
    env.pop("SOURCE", None)
    if source is not None:
        env["SOURCE"] = str(actual_source) if source else ""
    result = subprocess.run(
        [str(wrapper), "test", "//foo"], cwd=tmp_path, env=env, text=True, capture_output=True, check=True
    )
    assert result.stdout.splitlines() == [f"--bazelshim_exclude={actual_source}/bin", "test", "//foo"]


@pytest.mark.parametrize("isolated", [False, True])
def test_sandbox_inherits_only_compaction_reserves(tmp_path, monkeypatch, isolated):
    home = tmp_path / "home"
    config = home / ".pi/agent"
    config.mkdir(parents=True)
    monkeypatch.setenv("HOME", str(home))
    monkeypatch.setattr(shutil, "which", lambda name: "/usr/bin/true")
    monkeypatch.setenv("XDG_RUNTIME_DIR", HOST_RUNTIME)
    _mock_sysfs(monkeypatch, DRM_SYSFS)
    (tmp_path / "tattle/pi/src").mkdir(parents=True)
    (tmp_path / "tattle/pi/src/extension.ts").touch()
    extension = tmp_path / "firestorm/pi/src" / ("tank-files.ts" if isolated else "index.ts")
    extension.parent.mkdir(parents=True)
    extension.touch()
    model = "openai/gpt-6.3-astra"
    settings = config / "settings.json"
    settings.write_text(json.dumps({
        "packages": ["npm:unwanted"], "defaultModel": "other", "extensions": ["local.ts"],
        "compaction": {"enabled": False, "modelOverrides": {
            model: {"reserveTokens": 500_000, "secret": "private"},
            "bad/string": {"reserveTokens": "private"}, "bad/negative": {"reserveTokens": -1},
            "bad/bool": {"reserveTokens": True}, "bad/list": [],
        }},
    }))
    (config / "other.json").write_text("private")
    session = tmp_path / "activation/session"
    (tmp_path / "work").mkdir()
    sandbox = prepare_control_sandbox(
        session, "true", extension_path=extension, isolated_worktree=isolated,
        writable_worktree=tmp_path / "work" if isolated else None,
    )
    dest = Path(sandbox.env.get("PI_CODING_AGENT_DIR", config)) / "settings.json"
    bindings = {target: Path(src) for kind, src, target in zip(
        sandbox.prefix, sandbox.prefix[1:], sandbox.prefix[2:]
    ) if kind == "--ro-bind"}
    filtered = bindings[str(dest)]
    assert filtered != settings
    assert not any(Path(arg).is_relative_to("/sys") for arg in sandbox.prefix)
    assert "/tmp/xdg-runtime" not in sandbox.prefix
    assert "XDG_RUNTIME_DIR" not in sandbox.env
    assert json.loads(filtered.read_text()) == {"compaction": {"modelOverrides": {model: {"reserveTokens": 500_000}}}}
    if not isolated:
        assert json.loads(bindings[str(config / "other.json")].read_text()) == {}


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


@pytest.fixture
def canonical_workspaces(tmp_path, forge, monkeypatch):
    monkeypatch.setenv("HOME", str(tmp_path / "home"))
    slots = tmp_path / "slots"
    slots.mkdir()
    common = forge / ".git"

    def prepare(slot, *, role="critic", readable_paths=()):
        checkout = slots / str(slot)
        if not checkout.exists():
            git(forge, "worktree", "add", "--detach", str(checkout), "feature")
            (checkout / "source.txt").write_text("dirty checkout\n")
        activation = tmp_path / "activations" / str(slot)
        sandbox = prepare_session_sandbox(
            profile_for(role),
            activation / "pi-session",
            str(FAKE_PI),
            worktree=checkout,
            bazel_cache_dir=tmp_path / "watch" / "bazel-cache",
            activation_cache_dir=activation / "bazel-cache",
            artifact_dir=activation / "artifacts",
            readable_paths=readable_paths,
            canonical_workspace=True,
        )
        return checkout, common, Path(git(checkout, "rev-parse", "--absolute-git-dir")), sandbox

    return prepare


def test_canonical_workspace_mount_plan(canonical_workspaces, monkeypatch, tmp_path):
    which = shutil.which
    monkeypatch.setattr(shutil, "which", lambda name: "/unused/bwrap" if name == "bwrap" else which(name))
    for slot in (0, 1):
        checkout, common, private, sandbox = canonical_workspaces(slot)
        mounts = set(zip(sandbox.prefix, sandbox.prefix[1:], sandbox.prefix[2:]))
        assert ("--ro-bind", str(checkout), "/workspace") in mounts
        assert ("--ro-bind", str(common), str(common)) in mounts
        assert ("--ro-bind", str(private), str(private)) in mounts
        assert (
            "--bind", str(tmp_path / "activations" / str(slot) / "bazel-cache"), str(tmp_path / "home/.cache/bazel")
        ) in mounts
        assert ("--tmpfs", "/tmp") in set(zip(sandbox.prefix, sandbox.prefix[1:]))
        assert not any(target == str(checkout) for kind, _, target in mounts if kind in ("--bind", "--ro-bind"))
        assert sandbox.prefix[-3:] == ("--chdir", "/workspace", "--")
        assert sandbox.cwd == Path("/workspace")
        assert sandbox.env["GIT_OPTIONAL_LOCKS"] == "0"
    with pytest.raises(ValueError, match="canonical workspace overlaps"):
        canonical_workspaces(0, readable_paths=(tmp_path / "slots",))
    with pytest.raises(ValueError, match="read-only source worktree"):
        canonical_workspaces(0, role="mender")


@pytest.mark.skipif(shutil.which("bwrap") is None, reason="requires bubblewrap")
def test_canonical_workspace_git_and_private_tmp(canonical_workspaces, tmp_path):
    probe = subprocess.run(
        ["bwrap", "--unshare-pid", "--ro-bind", "/", "/", "--", "/usr/bin/true"], capture_output=True, check=False
    )
    if probe.returncode:
        pytest.skip("bubblewrap namespaces unavailable")
    script = r"""
import errno, os, subprocess, sys
from pathlib import Path

assert os.getcwd() == '/workspace'
print(f'<cwd>{os.getcwd()}</cwd>')
checkout, common, private = map(Path, sys.argv[1:])
assert not checkout.exists()
assert not Path('/tmp/canonical-probe').exists()
Path('/tmp/canonical-probe').touch()
cache = Path.home() / '.cache/bazel/probe'
assert not cache.exists()
cache.touch()
for root in (Path.cwd(), common, private):
    try:
        (root / 'canonical-probe').touch()
    except OSError as exc:
        assert exc.errno == errno.EROFS, exc
    else:
        raise AssertionError(f'wrote into {root}')

def git(*args):
    return subprocess.check_output(['git', *args], text=True)

assert git('rev-parse', '--show-toplevel').strip() == '/workspace'
assert '+dirty checkout' in git('diff')
assert git('show', 'HEAD:source.txt') == 'changed\n'
assert git('log', '-1', '--format=%s') == 'change\n'
assert git('status', '--short') == ' M source.txt\n'
"""
    for slot in (0, 1):
        checkout, common, private, sandbox = canonical_workspaces(slot)
        index = private / "index"
        before = index.read_bytes(), index.stat().st_mtime_ns
        result = subprocess.run(
            [*sandbox.prefix, "/usr/bin/python3", "-c", script, str(checkout), str(common), str(private)],
            env=sandbox.env, check=True, capture_output=True, text=True,
        )
        assert result.stdout == "<cwd>/workspace</cwd>\n"
        assert (index.read_bytes(), index.stat().st_mtime_ns) == before
        assert not (private / "index.lock").exists()
        assert (tmp_path / "activations" / str(slot) / "bazel-cache/probe").is_file()


@pytest.fixture
def graphics_worker(tmp_path: Path, forge: Path, monkeypatch: pytest.MonkeyPatch):
    monkeypatch.setenv("HOME", str(tmp_path / "home"))
    monkeypatch.setenv("XDG_RUNTIME_DIR", HOST_RUNTIME)
    worktree = tmp_path / "worker"
    git(forge, "worktree", "add", "--detach", str(worktree), "trunk")

    def prepare(role):
        return prepare_session_sandbox(
            profile_for(role),
            tmp_path / "runner/pi-session",
            str(FAKE_PI),
            worktree=worktree,
            bazel_cache_dir=tmp_path / "bazel-cache",
            artifact_dir=tmp_path / "artifacts",
        )

    return prepare


@pytest.mark.parametrize("role", ["mender", "critic"])
@pytest.mark.parametrize("present", [DRM_SYSFS, ("/sys/devices",), ()], ids=["all", "partial", "none"])
def test_worker_graphics_mounts(graphics_worker, monkeypatch, role, present):
    _mock_sysfs(monkeypatch, present)
    which = shutil.which
    monkeypatch.setattr(shutil, "which", lambda name: "/unused/bwrap" if name == "bwrap" else which(name))
    sandbox = graphics_worker(role)
    args = sandbox.prefix
    mounts = {
        (kind, source, target)
        for kind, source, target in zip(args, args[1:], args[2:])
        if kind in {"--bind", "--dev-bind", "--ro-bind"} and Path(target).is_relative_to("/sys")
    }
    assert mounts == {("--ro-bind", path, path) for path in present}
    tmpfs = args.index("--tmpfs")
    assert args[tmpfs : tmpfs + 6] == ("--tmpfs", "/tmp", "--perms", "0700", "--dir", "/tmp/xdg-runtime")
    assert sandbox.env["XDG_RUNTIME_DIR"] == "/tmp/xdg-runtime"
    assert HOST_RUNTIME not in args


@pytest.mark.skipif(shutil.which("bwrap") is None, reason="worker graphics namespace requires bubblewrap")
def test_worker_graphics_namespace(graphics_worker, tmp_path, monkeypatch):
    # Use a writable fixture as the bind source so no GPU or host sysfs is needed.
    # Keep the generated mount type and destination intact and test what bwrap applies.
    drm = tmp_path / "drm"
    drm.mkdir()
    (drm / "metadata").write_text("render node")
    target = "/sys/class/drm"
    _mock_sysfs(monkeypatch, (target,))
    sandbox = graphics_worker("mender")
    args = list(sandbox.prefix)
    args[args.index(target)] = str(drm)
    probe = """
import os
import stat
from pathlib import Path

runtime = Path(os.environ["XDG_RUNTIME_DIR"])
assert runtime == Path("/tmp/xdg-runtime")
assert stat.S_IMODE(runtime.stat().st_mode) == 0o700
assert runtime.stat().st_uid == os.getuid()
(runtime / "socket-probe").touch()
drm = Path("/sys/class/drm")
assert (drm / "metadata").read_text() == "render node"
assert os.statvfs(drm).f_flag & os.ST_RDONLY
"""
    result = subprocess.run(
        [*args, "/usr/bin/python3", "-c", probe], env=sandbox.env, capture_output=True, text=True, check=False
    )
    assert result.returncode == 0, result.stderr


@pytest.mark.skipif(shutil.which("bwrap") is None, reason="requires bubblewrap")
def test_host_readonly_control_reads_exact_linked_head_in_bwrap(tmp_path, forge, monkeypatch):
    probe = subprocess.run(
        ["bwrap", "--unshare-pid", "--ro-bind", "/", "/", "--", "/usr/bin/true"], capture_output=True, check=False
    )
    if probe.returncode:
        pytest.skip("bubblewrap namespaces unavailable")
    monkeypatch.setenv("HOME", str(tmp_path / "home"))
    instance = tmp_path / "instance"
    instance.mkdir()
    short = tmp_path / "fs"
    short.symlink_to(instance, target_is_directory=True)
    checkout = ReviewCheckout(short / "watch", str(forge))
    commit = checkout.fetch_tracked("trunk")
    slot = checkout.prepare_slot(0, commit)
    session = short / "activation/pi-session"
    sandbox = prepare_control_sandbox(session, str(FAKE_PI), readable_worktree=slot)
    observed = subprocess.check_output(
        [
            *sandbox.prefix,
            "/usr/bin/sh",
            "-ec",
            'test -f "$1/source.txt"; test ! -e "$3/source.txt"; '
            'read -r marker private < "$1/.git"; test "$marker" = gitdir:; '
            'test ! -e "$private/gitdir"; test ! -e "$2/objects"; test ! -e "$2/refs"; cat "$private/HEAD"',
            "sh",
            str(slot.resolve()),
            str(checkout.repo.resolve()),
            str(slot),
        ],
        env=sandbox.env,
        text=True,
    )
    assert observed == commit + "\n"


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


def test_checkout_rescues_stale_pull_head_only_at_the_exact_branch_tip(tmp_path: Path, forge: Path) -> None:
    checkout = ReviewCheckout(tmp_path / "watch", str(forge))
    stale = checkout.fetch(7, "trunk", "trunk")
    git(forge, *IDENTITY, "commit", "--allow-empty", "-qm", "advance trunk")
    base = git(forge, "rev-parse", "trunk")
    git(forge, "checkout", "-qB", "feature")
    git(forge, *IDENTITY, "commit", "--allow-empty", "-qm", "rewrite feature onto the new base")
    head = git(forge, "rev-parse", "feature")

    assert checkout.fetch(7, "trunk", "trunk", head_ref="feature", expected_head_sha=head[:12]).head_sha == stale.head_sha
    assert checkout.merge_base(base, head) is None  # An abbreviated pin did not trigger the branch fetch.
    fetched = checkout.fetch(7, "trunk", "trunk", head_ref="feature", expected_head_sha=head)
    assert fetched.head_sha == head
    assert fetched.base_sha == fetched.trusted_sha == fetched.merge_base == base

    git(forge, *IDENTITY, "commit", "--allow-empty", "-qm", "advance feature past the pin")
    fetched = checkout.fetch(7, "trunk", "trunk", head_ref="feature", expected_head_sha=head)
    assert fetched.head_sha == stale.head_sha  # Do not present an old pin as the current head to a workflow.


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
    sandbox = prepare_session_sandbox(
        profile_for("critic"),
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
        prepare_session_sandbox(
            profile_for("critic"),
            tmp_path / "other/pi-session",
            str(FAKE_PI),
            worktree=forge,
            bazel_cache_dir=tmp_path / "watch/bazel-cache",
            artifact_dir=tmp_path / "artifacts/other",
        )
    symlink = tmp_path / "symlink"
    symlink.symlink_to(tmp_path / "absent")
    with pytest.raises(RuntimeError, match="extra readable path is unavailable"):
        prepare_session_sandbox(
            profile_for("critic"),
            tmp_path / "other/pi-session",
            str(FAKE_PI),
            worktree=slot,
            bazel_cache_dir=tmp_path / "watch/bazel-cache",
            artifact_dir=tmp_path / "artifacts/other",
            readable_paths=(symlink,),
        )


@pytest.mark.skipif(shutil.which("bwrap") is None, reason="supervisor namespace requires bubblewrap")
def test_a_supervisor_reads_its_checkout_and_its_paths_and_writes_nothing(tmp_path: Path, forge: Path) -> None:
    checkout = ReviewCheckout(tmp_path / "watch", str(forge))
    head = checkout.checkout_at(tmp_path / "watch/head", checkout.fetch_ref("trunk"))
    goal = tmp_path / "goal"
    goal.mkdir()
    (goal / "GOAL.md").write_text("required reading\n")
    sandbox = prepare_session_sandbox(
        profile_for("supervisor"), tmp_path / "runner/pi-session", str(FAKE_PI), worktree=head, readable_paths=(goal,)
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
    sandbox = prepare_session_sandbox(
        profile_for("supervisor"), tmp_path / "runner/pi-session", str(FAKE_PI), worktree=head, ledger_home=home
    )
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
    scratch = forge / ".tmp"
    scratch.mkdir()
    (scratch / "notes.md").write_text("scratch notes\n")
    (scratch / "git-link").symlink_to(forge / ".git", target_is_directory=True)
    assert project_scratch_path(forge) == scratch
    cache = tmp_path / "cache"
    sandbox = prepare_session_sandbox(
        profile_for("mender"),
        tmp_path / "runner/pi-session",
        str(FAKE_PI),
        worktree=slot,
        bazel_cache_dir=tmp_path / "watch/bazel-cache",
        artifact_dir=tmp_path / "artifacts/mender",
        readable_paths=(scratch,),
        cache_root=cache,
    )
    mounts = list(zip(sandbox.prefix, sandbox.prefix[1:], sandbox.prefix[2:]))
    assert ("--ro-bind", str(scratch), str(scratch)) in mounts
    assert ("--bind", str(scratch), str(scratch)) not in mounts
    account = {
        "token": "author-secret",
        "host": "https://forge.example",
        "repo": "o/r",
        "user": "claude",
        "name": "claude",
        "email": "claude@claude.ai",
    }
    origin = "forgejo@forge.example:o/r.git"
    git(checkout.repo, "remote", "set-url", "origin", origin)
    env = {**sandbox.env, **forge_environment(account, worktree=slot)}

    def inside(*command: str, stdin: str | None = None) -> subprocess.CompletedProcess[str]:
        return subprocess.run(
            [*sandbox.prefix, *command], env=env, input=stdin, capture_output=True, text=True, check=False
        )

    assert inside("/usr/bin/printenv", "OP_SERVICE_ACCOUNT_TOKEN").returncode == 1
    assert "test-op-service-token" not in " ".join(sandbox.prefix)
    assert inside("/usr/bin/cat", str(scratch / "notes.md")).stdout == "scratch notes\n"
    assert inside("/usr/bin/touch", str(scratch / "edit.md")).returncode != 0
    assert inside("/usr/bin/test", "-e", str(forge / ".git")).returncode == 1
    assert inside("/usr/bin/test", "-e", str(scratch / "git-link")).returncode == 1
    # Its bazel, whatever process runs it, is Firestorm's guard: a startup option is refused inside.
    shim = Path(__file__).resolve().parents[1] / "pi" / "bin" / "bazel"
    assert inside("/bin/sh", "-c", "command -v bazel").stdout.strip() == str(shim)
    assert inside("/bin/sh", "-c", "command -v dotslash").stdout.strip() == str(toolkit / "dotslash")
    seeded = inside("/bin/sh", "-c", 'printf blob > "$DOTSLASH_CACHE/pinned"')
    assert seeded.returncode == 0, seeded.stderr
    assert (cache / "dotslash" / "pinned").read_text() == "blob"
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
    # Both fetch and push resolve to HTTPS inside the sandbox, but host Git retains its SSH origin.
    for flag in ((), ("--push",)):
        url = inside("/usr/bin/git", "remote", "get-url", *flag, "origin")
        assert url.stdout.strip() == "https://forge.example/o/r.git", url.stderr
    assert git(checkout.repo, "remote", "get-url", "origin") == origin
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


def test_wip_import_copies_only_missing_refs_for_this_job_and_does_not_repeat(tmp_path: Path, forge: Path) -> None:
    source = ReviewCheckout(tmp_path / "watch", str(forge))
    target = ReviewCheckout(source.root / "storm", str(forge))
    trunk = source.fetch_ref("trunk")
    namespace = "refs/firestorm/wip/sv-goal/"
    saved = namespace + "span-1"
    newer = namespace + "span-2"
    other = "refs/firestorm/wip/sv-other/span-1"
    branch = "refs/heads/chat-work"
    for ref in (saved, newer, other, branch):
        git(source.repo, "update-ref", ref, trunk)

    target.fetch_ref("trunk")
    slot = target.prepare_slot(0, trunk)
    (slot / "new.txt").write_text("newer snapshot\n")
    updated = target.save_wip(slot, trunk, newer)
    assert updated and updated != trunk
    target.import_wip_once(source.repo, namespace)
    assert target.wip_sha(saved) == trunk
    assert target.wip_sha(newer) == updated
    assert target.wip_sha(other) is None
    assert target.wip_sha(branch) is None

    target.clear_wip(saved)
    restarted = ReviewCheckout(target.root, str(forge))
    restarted.import_wip_once(source.repo, namespace)
    assert source.wip_sha(saved) == trunk
    assert restarted.wip_sha(saved) is None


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


def test_branch_cleanup_refuses_to_detach_a_conversation_checkout(tmp_path: Path, forge: Path) -> None:
    checkout = ReviewCheckout(tmp_path / "watch", str(forge))
    name = "arrdem/chat-work"
    chat = checkout.checkout_session(checkout.root / "head", name, checkout.fetch_ref("trunk"))
    (chat / "source.txt").write_text("unpublished edit\n")

    with pytest.raises(CheckoutError, match="checked out outside a reusable slot"):
        checkout.drop_branch(name)
    assert checkout.session_branch(chat) == name
    assert (chat / "source.txt").read_text() == "unpublished edit\n"


@pytest.mark.parametrize(
    ("origin", "rewrite"),
    [
        ("git@forge.example:o/r", True),
        ("ssh://forgejo@forge.example:2222/o/r.git", True),
        ("git@forge.example:o/different.git", False),
        ("git@other.example:o/r.git", False),
        ("https://forge.example/o/r.git", False),
    ],
)
def test_origin_rewrite_is_scoped_to_the_account_repository(tmp_path: Path, origin: str, rewrite: bool) -> None:
    git(tmp_path, "init", "-q")
    git(tmp_path, "remote", "add", "origin", origin)
    account = {
        "token": "t",
        "host": "https://forge.example",
        "repo": "o/r",
        "user": "claude",
        "name": "claude",
        "email": "claude@example.invalid",
    }
    env = forge_environment(account, worktree=tmp_path)
    assert ("GIT_CONFIG_VALUE_2" in env) is rewrite
    if rewrite:
        assert env["GIT_CONFIG_VALUE_2"] == origin


@pytest.mark.skipif(shutil.which("bwrap") is None, reason="fork namespace requires bubblewrap")
def test_local_only_fork_can_commit_without_parent_access(tmp_path, forge, monkeypatch):
    parent = ReviewCheckout(tmp_path / "parent", str(forge))
    parent.checkout_session(tmp_path / "parent/head", "arrdem/parent-work", parent.fetch_ref("trunk"))
    child = ReviewCheckout(tmp_path / "fork", str(forge))
    head = child.checkout_session(tmp_path / "fork/head", "arrdem/fork-work", child.fetch_ref("trunk"))
    before = (git(parent.repo, "for-each-ref"), git(forge, "for-each-ref"))
    home = tmp_path / "home"
    home.mkdir()
    (home / ".gitconfig").write_text('[credential]\nhelper = !echo password=shared-parent-writer\n')
    (home / ".config/git").mkdir(parents=True)
    (home / ".config/git/config").write_text('[http]\nextraHeader = Authorization: token shared-parent-writer\n')
    monkeypatch.setattr(Path, "home", lambda: home)
    monkeypatch.setenv("FORGEJO_TOKEN", "shared-parent-writer")
    sandbox = prepare_session_sandbox(
        profile_for("mender"),
        tmp_path / "runner/pi-session",
        str(FAKE_PI),
        worktree=head,
        bazel_cache_dir=tmp_path / "fork/bazel-cache",
        artifact_dir=tmp_path / "artifacts/fork",
        local_only=True,
    )

    def inside(*command):
        return subprocess.run([*sandbox.prefix, *command], env=sandbox.env, capture_output=True, text=True)

    assert inside("/usr/bin/test", "-e", str(home / ".gitconfig")).returncode == 1
    assert inside("/usr/bin/test", "-e", str(home / ".config/git/config")).returncode == 1
    assert not any(key.startswith("FORGEJO_") for key in sandbox.env)
    config = inside("/usr/bin/git", "config", "--get-regexp", r"^(credential\.helper|http\.extraheader)$")
    assert config.returncode == 1 and not config.stdout and not config.stderr
    (head / "local.txt").write_text("fork-only commit\n")
    assert inside("/usr/bin/git", "add", "local.txt").returncode == 0
    assert inside("/usr/bin/git", *IDENTITY, "commit", "-qm", "local fork edit").returncode == 0
    # Even a file-transport origin cannot reach the parent's store outside the namespace.
    assert inside("/usr/bin/git", "push", str(forge), "HEAD:refs/heads/feature").returncode != 0
    assert inside("/usr/bin/git", "push", str(parent.repo), "HEAD:refs/heads/arrdem/parent-work").returncode != 0
    assert (git(parent.repo, "for-each-ref"), git(forge, "for-each-ref")) == before

    # A fork can edit its own .git file, but cannot use that to obtain a writable
    # mount of the parent's common directory on its next activation.
    (head / ".git").write_text((tmp_path / "parent/head/.git").read_text())
    with pytest.raises(RuntimeError, match="local-only fork must use its independent Git store"):
        prepare_session_sandbox(
            profile_for("mender"),
            tmp_path / "runner-two/pi-session",
            str(FAKE_PI),
            worktree=head,
            bazel_cache_dir=tmp_path / "fork/bazel-cache",
            artifact_dir=tmp_path / "artifacts/other",
            local_only=True,
        )
    assert (git(parent.repo, "for-each-ref"), git(forge, "for-each-ref")) == before


def test_local_only_manager_and_runner_reject_forge_files(tmp_path):
    manager = ActivationManager(instance_root=tmp_path / "instance", runner_command=["runner"])
    with pytest.raises(ValueError, match="local-only fork activations cannot receive forge credentials"):
        manager.launch(activation_id="fork", cwd=tmp_path, role="implementer", local_only=True,
                       forge_file=tmp_path / "forge.json", bazel_cache_dir=tmp_path / "cache")
    with pytest.raises(ValueError, match="local-only fork runners cannot receive forge credentials"):
        RunnerHost(activation_id="fork", cwd=tmp_path, role="implementer", local_only=True,
                   forge_file=tmp_path / "forge.json", bazel_cache_dir=tmp_path / "cache",
                   session_dir=tmp_path / "session", journal_path=tmp_path / "events.jsonl",
                   control_socket=tmp_path / "control.sock", events_socket=tmp_path / "events.sock")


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
@pytest.mark.parametrize("role", ["critic", "mender", "implementer"])
@pytest.mark.parametrize("local_only", [False, True])
def test_a_source_runner_starts_in_its_namespace_with_the_watch_cache(
    tmp_path: Path, forge: Path, role: str, local_only: bool, monkeypatch: pytest.MonkeyPatch
) -> None:
    checkout = ReviewCheckout(tmp_path / "watch", str(forge))
    slot = checkout.prepare_slot(0, checkout.fetch(7, "trunk", "trunk").head_sha)
    monkeypatch.setenv("OP_SERVICE_ACCOUNT_TOKEN", "ambient-token")
    monkeypatch.setenv("FORGEJO_TOKEN", "ambient-writer")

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
            forge_file=None if local_only else forge_file,
            local_only=local_only,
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
            assert configured["forge"] == ({"token": "", "host": "", "repo": ""} if local_only else {
                "token": "forge-secret", "host": "https://forge.example", "repo": "o/r",
            })
            assert configured["has_op_service_account"] == (role == "mender" and not local_only)
            assert "forge-secret" not in str(host.driver_summary())
            assert "provisioned-token" not in str(host.driver_summary())
        finally:
            await host.close()

    asyncio.run(launch())


@pytest.mark.parametrize("role", ["mender", "supervisor", "implementer"])
def test_mender_has_neither_consult_nor_notify(tmp_path, monkeypatch, role):
    manager = ActivationManager(instance_root=tmp_path / "instance", runner_command=["runner"])
    launched = {}
    monkeypatch.setattr(manager.tmux, "launch", lambda **kwargs: launched.update(kwargs))
    manager.launch(activation_id="worker", cwd=tmp_path, role=role, bazel_cache_dir=tmp_path / "cache")

    command = launched["command"]
    tools = set(command[command.index("--pi-arg=--tools") + 1].removeprefix("--pi-arg=").split(","))
    assert {"firestorm_wake_in", "firestorm_cancel_wake"} <= tools
    owner_tools = {"firestorm_consult", "firestorm_notify"}
    assert tools & owner_tools == (set() if role == "mender" else owner_tools)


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
    for role, task in (("critic", "pr:7@abc"), ("mender", "span:1@abc"),
                       ("supervisor", "goal:sv-x"), ("implementer", "goal:fork")):
        local_only = role == "implementer"
        manager.launch(
            activation_id=role[0], cwd=tmp_path, role=role, task_ref=task, bazel_cache_dir=tmp_path / "cache",
            local_only=local_only,
        )
        from firestorm.runtime.runner_main import _parser

        parsed = _parser().parse_args(launched["command"][1:])
        assert parsed.local_only is local_only and parsed.forge_file is None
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
    signals = ",firestorm_wake_in,firestorm_cancel_wake,firestorm_notify"
    assert (
        "--pi-arg=read,bash,grep,find,ls,codemode,firestorm_log,firestorm_submit_review,"
        "firestorm_directions,checkpoint,rewind,ast_grep" + signals
    ) in command
    assert "--ci-diagnostics" not in command
    assert command[command.index("--bazel-cache-dir") + 1] == str(tmp_path / "cache")
    assert command[command.index("--readable-path") + 1] == str(tmp_path / "book")
    assert command[command.index("--role") + 1] == "critic"
    # A mender is launched the same way, with the tools to change files and submit a repair.
    manager.launch(
        activation_id="mender-a",
        cwd=tmp_path,
        role="mender",
        ci_diagnostics=True,
        task_ref="span:14@abc",
        bazel_cache_dir=tmp_path / "cache",
        readable_paths=[tmp_path / "book"],
        forge_file=credential,
    )
    command = launched["command"]
    assert (
        "--pi-arg=read,bash,edit,write,grep,find,ls,codemode,firestorm_log,firestorm_submit_repair,"
        "firestorm_directions,checkpoint,rewind,ast_grep,ast_edit,lsp,firestorm_ci_diagnostics"
        ",firestorm_wake_in,firestorm_cancel_wake"
    ) in command
    assert "--ci-diagnostics" in command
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
        "--pi-arg=read,grep,find,ls,codemode,firestorm_log,firestorm_look,firestorm_supervise,"
        "firestorm_bundles,firestorm_consult,firestorm_directions,checkpoint,rewind" + signals
    ) in command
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
        "ledger_discard,ledger_rows,ledger_read"
    ) in tools
    assert "firestorm_ci_diagnostics" not in tools and "--ci-diagnostics" not in command
    manager.launch(
        activation_id="mender-l",
        cwd=tmp_path,
        role="mender",
        task_ref="span:14@abc",
        bazel_cache_dir=tmp_path / "cache",
        ledger_home=ledgers,
    )
    assert "ledger_checkpoint" in next(part for part in launched["command"] if "firestorm_submit_repair" in part)
    with pytest.raises(ValueError, match="a ledger home is for a supervisor, mender, or interactive chat"):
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
    assert command[command.index("--resume-pi-session-id") + 1] == session
    (saved / f"duplicate_{session}.jsonl").write_text("{}\n")
    with pytest.raises(ValueError, match="previous worker Pi transcript is ambiguous"):
        manager.launch(
            activation_id="mender-c",
            cwd=tmp_path,
            bazel_cache_dir=tmp_path / "cache",
            worker_session_root="mender-a",
            worker_pi_session_id=session,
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


@pytest.mark.skipif(not Path("/usr/bin/pi").is_file(), reason="requires system Pi")
@pytest.mark.parametrize("unsandboxed", [False, True], ids=["sandboxed-mender", "unsandboxed-head"])
@pytest.mark.parametrize("shorter", [False, True], ids=["longer-cwd", "shorter-cwd"])
def test_real_pi_opens_saved_history_from_another_slot(tmp_path, forge, monkeypatch, unsandboxed, shorter):
    if not unsandboxed:
        if not shutil.which("bwrap"):
            pytest.skip("requires bubblewrap")
        probe = subprocess.run(
            ["bwrap", "--unshare-pid", "--ro-bind", "/", "/", "--", "/usr/bin/true"], capture_output=True
        )
        if probe.returncode:
            pytest.skip("bubblewrap namespaces unavailable")
    checkout = ReviewCheckout(tmp_path / "watch", str(forge))
    head = checkout.fetch_ref("trunk")
    slots = (100, 0) if shorter else (0, 100)
    first, second = (checkout.prepare_slot(slot, head).resolve() for slot in slots)
    home = tmp_path / "home"
    home.mkdir()
    env = {"HOME": str(home), "PATH": "/usr/bin:/bin", "LANG": "C.UTF-8"}
    monkeypatch.setattr(os, "environ", env)
    session_dir = tmp_path / "prior" / "pi-session"
    # Let real Pi persist a message without credentials, a provider, or a model turn.
    seed = tmp_path / "seed.ts"
    seed.write_text("""
export default function(pi) {
  pi.on("session_start", async (_event, ctx) => {
    ctx.sessionManager.appendMessage({role: "user", content: "cross-slot history", timestamp: Date.now()});
  });
}
""")
    pi_args = (
        "--offline", "--no-extensions", "--no-skills", "--no-mcp", "--no-prompt-templates",
        "--no-context-files", "--no-tools",
    )

    async def ignore_event(_event):
        pass

    async def exercise(root: Path):
        initial = await PiRpcProcess.start(
            cwd=first, session_dir=session_dir, executable="/usr/bin/pi",
            extra_args=(*pi_args, "--extension", str(seed)), on_event=ignore_event, base_env=env,
        )
        try:
            state = (await initial.command("get_state"))["data"]
        finally:
            await initial.close(timeout=1)
        saved = Path(state["sessionFile"])
        before = saved.read_bytes()
        assert json.loads(before.splitlines()[0])["cwd"] == str(first)
        store = TranscriptStore.for_pi(session_dir, state["sessionId"])
        with store.snapshot() as predecessor:
            boundary = predecessor.committed_bytes
            history = [entry.raw for entry in predecessor.page(20)]
        assert boundary == len(before)
        assert history[-1]["message"]["content"] == "cross-slot history"
        sidecar_prefix = store.index_path.read_bytes()
        inode = saved.stat().st_ino

        host = RunnerHost(
            activation_id="second", role="supervisor" if unsandboxed else "mender",
            cwd=second, session_dir=session_dir,
            journal_path=root / "events.jsonl", control_socket=root / "control.sock",
            events_socket=root / "events.sock", driver_socket=root / "driver.sock",
            extra_args=pi_args, resume_pi_session_id=state["sessionId"], start_idle=unsandboxed,
            bazel_cache_dir=tmp_path / "bazel-cache", unsandboxed=unsandboxed,
        )
        try:
            await host.start()
        except Exception as exc:
            pytest.fail(f"{exc}: {list(host.journal.iter_after(0))}")
        try:
            resumed = await host.rpc.command("get_messages")
            assert resumed["data"]["messages"][0]["content"] == "cross-slot history"
            assert host.snapshot()["pi_session_id"] == state["sessionId"]
            assert host.snapshot()["pi_session_file"] == str(saved)
            assert list(session_dir.glob("*.jsonl")) == [saved]
            # Pi's own bash execution uses its runtime cwd and appends a record to the native log.
            result = await host.rpc.command("bash", command="pwd")
            assert result["success"], result
            assert result["data"]["output"].strip() == str(second)
            with store.snapshot(end_offset=boundary) as predecessor:
                assert [entry.raw for entry in predecessor.page(20)] == history
            assert saved.read_bytes().startswith(before)
            assert saved.stat().st_ino == inode
            with store.snapshot(start_offset=boundary) as successor:
                appended = [entry.raw["message"] for entry in successor.page(20) if entry.raw["type"] == "message"]
                assert [(message["role"], message["output"].strip()) for message in appended] == [
                    ("bashExecution", str(second)),
                ]
            assert store.index_path.read_bytes().startswith(sidecar_prefix)
        finally:
            await host.close()

    # Keep socket paths under the AF_UNIX limit even in Bazel's long test temp paths.
    with tempfile.TemporaryDirectory(dir="/tmp", prefix="pi-resume-") as root:
        asyncio.run(exercise(Path(root)))


def test_an_interactive_worktree_reuses_its_branch_without_discarding_edits(tmp_path: Path, forge: Path) -> None:
    checkout = ReviewCheckout(tmp_path / "watch", str(forge))
    head = checkout.fetch_ref("trunk")
    branch = "arrdem/sv-pair-work"
    path = checkout.checkout_session(tmp_path / "watch" / "head", branch, head)
    assert checkout._git("symbolic-ref", "--short", "HEAD", cwd=path) == branch
    (path / "pending-edit").write_text("Still here.")
    checkout.checkout_session(path, branch, head)
    assert (path / "pending-edit").read_text() == "Still here."


def test_an_up_to_date_push_from_a_second_clone_does_not_claim_a_pr(tmp_path: Path, forge: Path) -> None:
    branch = "wild/custom"
    owner = ReviewCheckout(tmp_path / "watch" / "owner", str(forge))
    head = owner.fetch_ref("trunk")
    path = owner.checkout_session(owner.root / "head", "primary", head)
    git(path, "switch", "-c", branch)
    git(path, "push", "origin", branch)
    (path / "pending-edit").write_text("Keep edits on the repair branch")
    owner.checkout_session(path, "primary", head, owned=(branch,))
    assert owner.session_branch(path) == branch
    assert (path / "pending-edit").exists()

    other = ReviewCheckout(tmp_path / "watch" / "other", str(forge))
    other_path = other.checkout_session(other.root / "head", "unrelated", head)
    git(other_path, "config", "remote.origin.fetch", "+refs/heads/*:refs/remotes/origin/*")
    git(other_path, "config", "core.logAllRefUpdates", "true")
    push = git(other_path, "push", "--porcelain", "origin", f"HEAD:refs/heads/{branch}")
    assert "[up to date]" in push
    assert git(other_path, "reflog", "show", "--format=%gs", f"refs/remotes/origin/{branch}") == "update by push"

    web = Store(tmp_path / "web.sqlite3")
    watch = DispatchStore(tmp_path / "dispatch.sqlite3").watches
    project, url = "test/repo", "https://forge.example"
    repo = f"{url}/{project}"
    for job in ("owner", "other"):
        web.register_bundle_job(job, job, f"goal:{project}", project=project, forge=url)
    pr = parse_pull({
        "number": 7, "state": "open", "user": {"login": "shared-agent"},
        "head": {"ref": branch, "sha": head, "repo": {"full_name": project}},
        "base": {"ref": "trunk", "sha": head, "repo": {"full_name": project}},
    })
    assert watch.observe_pr_owner(web, repo, project, pr) is None
    assert web.q.pr_owner(repo=repo, pr_number=pr.number) is None
    with watch.db:
        watch.q.insert_dispatch_branch(watch_id="owner", branch=branch, base="trunk", sha=head,
                                         created_at="2026-01-01T00:00:00+00:00")
    assert watch.observe_pr_owner(web, repo, project, pr) == "owner"
