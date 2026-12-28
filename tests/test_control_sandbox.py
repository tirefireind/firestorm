"""Mount contracts for read-only control and handoff sandboxes."""

import os
import shutil
import subprocess
from pathlib import Path

import pytest

from firestorm.plugins.agent import profile_for
from firestorm.runtime.control_sandbox import prepare_control_sandbox, prepare_session_sandbox


@pytest.fixture
def linked_checkout(tmp_path, monkeypatch):
    monkeypatch.setenv("HOME", str(tmp_path))
    source = tmp_path / "source"
    repo = tmp_path / "repo.git"
    checkout = tmp_path / "slot"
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
    sandbox = prepare_control_sandbox(session, "/usr/bin/true", readable_worktree=checkout)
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


def test_host_readonly_control_refuses_overlapping_git_store(tmp_path, monkeypatch, linked_checkout):
    checkout, repo, _ = linked_checkout
    which = shutil.which
    monkeypatch.setattr(shutil, "which", lambda name: "/not-run/bwrap" if name == "bwrap" else which(name))
    with pytest.raises(ValueError, match="Git storage overlaps"):
        prepare_control_sandbox(
            tmp_path / "activation/pi-session",
            "/usr/bin/true",
            readable_worktree=checkout,
            extra_readable=(repo / "objects",),
        )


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
