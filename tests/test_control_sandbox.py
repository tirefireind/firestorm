"""Mount contracts for read-only control and handoff sandboxes."""

import json
import os
import select
import shutil
import subprocess
from pathlib import Path

import pytest

from firestorm.plugins.agent import profile_for
from firestorm.plugins.git import ReviewCheckout
from firestorm.runtime.control_sandbox import prepare_control_sandbox, prepare_session_sandbox
from firestorm.runtime.paths import CHECKOUT_PIN, checkout_identity, write_checkout_pin
from firestorm.runtime.runner_host import RunnerHost


@pytest.fixture
def linked_checkout(tmp_path, monkeypatch):
    monkeypatch.setenv("HOME", str(tmp_path))
    source = tmp_path / "source"
    repo = tmp_path / "repo.git"
    checkout = tmp_path / "head"
    subprocess.run(["git", "init", "-q", str(source)], check=True)
    subprocess.run(
        [
            "git",
            "-C",
            str(source),
            "-c",
            "user.name=Test",
            "-c",
            "user.email=test@example.invalid",
            "commit",
            "-qm",
            "base",
            "--allow-empty",
        ],
        check=True,
    )
    commit = subprocess.check_output(["git", "-C", str(source), "rev-parse", "HEAD"], text=True).strip()
    subprocess.run(["git", "clone", "-q", "--bare", str(source), str(repo)], check=True)
    subprocess.run(
        ["git", "--git-dir", str(repo), "worktree", "add", "-q", "--detach", str(checkout), commit], check=True
    )
    return checkout, repo, repo / "worktrees" / checkout.name / "HEAD"


def test_host_readonly_control_mounts_only_checkout_and_linked_head(tmp_path, monkeypatch, linked_checkout):
    checkout, repo, head = linked_checkout
    which = shutil.which
    monkeypatch.setattr(shutil, "which", lambda name: "/not-run/bwrap" if name == "bwrap" else which(name))
    session = tmp_path / "activation/pi-session"
    sandbox = prepare_session_sandbox(profile_for("search"), session, "/usr/bin/true", worktree=checkout)
    assert sandbox.cwd == session.parent / "control-cwd"
    mounts = zip(sandbox.prefix, sandbox.prefix[1:], sandbox.prefix[2:])
    assert {
        (mode, source, target)
        for mode, source, target in mounts
        if mode in {"--bind", "--ro-bind"} and Path(source).is_relative_to(repo)
    } == {("--ro-bind", str(head), str(head))}
    assert ("--ro-bind", str(checkout), str(checkout)) in zip(sandbox.prefix, sandbox.prefix[1:], sandbox.prefix[2:])

    plain = tmp_path / "plain"
    plain.mkdir()
    sandbox = prepare_control_sandbox(session, "/usr/bin/true", readable_worktree=plain)
    assert sandbox.cwd == session.parent / "control-cwd"
    assert ("--ro-bind", str(plain), str(plain)) in zip(sandbox.prefix, sandbox.prefix[1:], sandbox.prefix[2:])


def test_host_readonly_refreshable_mounts_receipt_instead_of_git_head(tmp_path, monkeypatch, linked_checkout):
    checkout, repo, _ = linked_checkout
    pin = tmp_path / CHECKOUT_PIN
    pin.touch()
    which = shutil.which
    monkeypatch.setattr(shutil, "which", lambda name: "/not-run/bwrap" if name == "bwrap" else which(name))
    sandbox = prepare_session_sandbox(
        profile_for("supervisor"), tmp_path / "activation/pi-session", "/usr/bin/true", worktree=checkout, checkout_pin=pin,
    )
    mounts = {
        (mode, source, target)
        for mode, source, target in zip(sandbox.prefix, sandbox.prefix[1:], sandbox.prefix[2:])
        if mode in {"--bind", "--ro-bind"}
    }
    assert ("--ro-bind", str(pin), str(pin)) in mounts
    assert ("--ro-bind", str(checkout), str(checkout)) in mounts
    assert not any(Path(source).is_relative_to(repo) for _, source, _ in mounts)


@pytest.mark.parametrize("alias", ["gitfile", "private", "head"])
def test_host_readonly_control_does_not_bind_aliased_linked_head(tmp_path, monkeypatch, linked_checkout, alias):
    checkout, _, head = linked_checkout
    path = {"gitfile": checkout / ".git", "private": head.parent, "head": head}[alias]
    moved = path.rename(path.with_name(path.name + ".original"))
    path.symlink_to(moved)
    which = shutil.which
    monkeypatch.setattr(shutil, "which", lambda name: "/not-run/bwrap" if name == "bwrap" else which(name))
    sandbox = prepare_control_sandbox(tmp_path / "activation/pi-session", "/usr/bin/true", readable_worktree=checkout)
    assert str(head) not in sandbox.prefix


@pytest.mark.parametrize("refreshable", [False, True])
def test_host_readonly_control_refuses_overlapping_git_store(tmp_path, monkeypatch, linked_checkout, refreshable):
    checkout, repo, _ = linked_checkout
    which = shutil.which
    monkeypatch.setattr(shutil, "which", lambda name: "/not-run/bwrap" if name == "bwrap" else which(name))
    pin = tmp_path / CHECKOUT_PIN if refreshable else None
    if pin is not None:
        pin.touch()
    with pytest.raises(ValueError, match="Git storage overlaps"):
        prepare_control_sandbox(
            tmp_path / "activation/pi-session",
            "/usr/bin/true",
            readable_worktree=checkout,
            extra_readable=(repo / "objects",),
            checkout_pin=pin,
        )


@pytest.mark.skipif(shutil.which("bwrap") is None, reason="requires bubblewrap")
def test_resident_checkout_uses_only_the_pin_after_refresh(tmp_path, linked_checkout):
    probe = subprocess.run(
        ["bwrap", "--unshare-pid", "--ro-bind", "/", "/", "--", "/usr/bin/true"], capture_output=True, timeout=10,
    )
    if probe.returncode:
        pytest.skip("bubblewrap namespaces unavailable")
    checkout, _, git_head = linked_checkout
    source = tmp_path / "source"
    git = ReviewCheckout(tmp_path, str(source))
    pin = tmp_path / CHECKOUT_PIN
    old_line = f"Checkout: {checkout} at trunk {git.detached_head(checkout)}"
    with pin.open("w") as stream:
        write_checkout_pin(stream, old_line)
    host = RunnerHost(
        activation_id="checkout-refresh",
        cwd=checkout,
        executable="/usr/bin/true",
        session_dir=tmp_path / "activation/pi-session",
        journal_path=tmp_path / "activation/events.jsonl",
        control_socket=tmp_path / "activation/control.sock",
        events_socket=tmp_path / "activation/events.sock",
        driver_socket=tmp_path / "driver.sock",
    )
    sandbox = host._pi_sandbox()
    assert host._read_only_head == checkout_identity(checkout)
    assert sandbox is not None
    assert str(git_head) not in sandbox.prefix

    # The process stays in the same mount namespace across the transition.
    # In particular, it must not see a launch-time HEAD alongside new files.
    script = """
        test ! -e "$1"
        test ! -e "$2"
        /usr/bin/flock --shared --no-fork -- "$3" /usr/bin/cat "$3"; printf '\n'
        read -r ready
        test ! -e "$2"
        cat "$3"; printf '\n'
        cat "$1"
    """
    visible = checkout / "added.txt"
    with subprocess.Popen(
        [*sandbox.prefix, "/bin/sh", "-ec", script, "probe", str(visible), str(git_head), str(pin)],
        env=sandbox.env, text=True, stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
    ) as guest:
        try:
            assert guest.stdout is not None and select.select([guest.stdout], [], [], 10)[0]
            assert json.loads(guest.stdout.readline()) == old_line
            (source / visible.name).write_text("new checkout contents\n")
            subprocess.run(["git", "-C", str(source), "add", visible.name], check=True)
            subprocess.run(
                ["git", "-C", str(source), "-c", "user.name=Test", "-c", "user.email=test@example.invalid",
                 "commit", "-qm", "advance"], check=True,
            )
            ref = subprocess.check_output(["git", "-C", str(source), "branch", "--show-current"], text=True).strip()
            new = git.fetch_ref(ref)
            git.refresh_detached_head(checkout, new)
            new_line = f"Checkout: {checkout} at trunk {new}"
            with pin.open("r+") as stream:
                write_checkout_pin(stream, new_line)
            out, error = guest.communicate("ready\n", timeout=10)
            assert guest.returncode == 0, error
            assert out.splitlines() == [json.dumps(new_line), "new checkout contents"]
        finally:
            if guest.poll() is None:
                guest.kill()


@pytest.mark.parametrize("linked", [True, False])
def test_same_path_readonly_workspace_preserves_git_and_cwd(tmp_path, monkeypatch, linked):
    checkout = tmp_path / "checkout"
    source = tmp_path / "source" if linked else checkout
    subprocess.run(["git", "init", "-q", str(source)], check=True)
    subprocess.run(
        [
            "git",
            "-c",
            "user.name=Test",
            "-c",
            "user.email=test@example.invalid",
            "-C",
            str(source),
            "commit",
            "-qm",
            "base",
            "--allow-empty",
        ],
        check=True,
    )
    if linked:
        subprocess.run(["git", "-C", str(source), "worktree", "add", "-q", "--detach", str(checkout)], check=True)
    git = source / ".git"
    options = {"worktree": checkout, "bazel_cache_dir": tmp_path / "cache", "artifact_dir": tmp_path / "artifacts"}
    profile = profile_for("mender")
    session = tmp_path / "activation/pi-session"
    which = shutil.which
    monkeypatch.setattr(shutil, "which", lambda name: "/not-run/bwrap" if name == "bwrap" else which(name))
    planning = prepare_session_sandbox(profile, session, "/usr/bin/true", readonly_workspace=True, **options)
    normal = prepare_session_sandbox(profile, session, "/usr/bin/true", **options)
    assert planning.cwd == normal.cwd == checkout
    assert planning.prefix[-3:] == normal.prefix[-3:] == ("--chdir", str(checkout), "--")
    assert ("--tmpfs", "/tmp") in tuple(zip(planning.prefix, planning.prefix[1:]))
    assert planning.env["GIT_OPTIONAL_LOCKS"] == "0" and "GIT_OPTIONAL_LOCKS" not in normal.env
    planning_mounts = set(zip(planning.prefix, planning.prefix[1:], planning.prefix[2:]))
    normal_mounts = set(zip(normal.prefix, normal.prefix[1:], normal.prefix[2:]))
    for path in (checkout, git):
        assert ("--ro-bind", str(path), str(path)) in planning_mounts
    for path in (checkout, git) if linked else (checkout,):
        assert ("--bind", str(path), str(path)) in normal_mounts
    if linked:
        private = Path(
            os.fsdecode(
                subprocess.check_output(["git", "-C", str(checkout), "rev-parse", "--absolute-git-dir"]).strip()
            )
        )
        assert private.is_relative_to(git)
        assert ("--ro-bind", str(private), str(private)) in planning_mounts
    with pytest.raises(ValueError, match="overlaps a writable sandbox mount"):
        prepare_session_sandbox(profile, checkout / "pi-session", "/usr/bin/true", readonly_workspace=True, **options)
