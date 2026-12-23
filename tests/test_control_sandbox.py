"""Same-path mount contract for the first side of a read-only handoff."""

import os
import shutil
import subprocess
from pathlib import Path

import pytest

from firestorm.plugins.agent import profile_for
from firestorm.runtime.control_sandbox import prepare_session_sandbox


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
