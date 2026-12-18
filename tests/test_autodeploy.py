"""The trunk auto-deployer ships a landed commit only when it changes the Firestorm release."""

from __future__ import annotations

import importlib.machinery
import importlib.util
import json
import os
import shutil
import subprocess
import sys
from argparse import Namespace
from pathlib import Path

import pytest

BIN = Path(__file__).parents[1] / "bin"
TARGETS = ("svc", "tool")


def load(name: str, path: Path):
    loader = importlib.machinery.SourceFileLoader(name, str(path))
    spec = importlib.util.spec_from_loader(name, loader)
    module = importlib.util.module_from_spec(spec)
    loader.exec_module(module)
    return module


@pytest.fixture()
def autodeploy(tmp_path, monkeypatch):
    """The deployer as installed: a copy of both scripts outside any checkout."""
    installed = tmp_path / "installed"
    installed.mkdir()
    for name in ("firestorm-autodeploy", "firestorm-stage-release"):
        shutil.copy(BIN / name, installed / name)
    module = load("firestorm_autodeploy", installed / "firestorm-autodeploy")
    monkeypatch.setattr(module.stager, "TARGETS", TARGETS)
    real_digest = module.stager.release_digest
    monkeypatch.setattr(
        module.stager, "release_digest", lambda directory, targets=TARGETS: real_digest(directory, targets)
    )
    return module


def bazel_tree(root: Path, content: str) -> Path:
    """A launcher directory shaped like Bazel's: manifests naming files elsewhere, a tree artifact, an empty file."""
    store, out = root / "store", root / "bin"
    (store / "venv/bin").mkdir(parents=True)
    out.mkdir(parents=True)
    (store / "app.py").write_text(content)
    (store / "venv/bin/python3").write_text("#!interpreter\n")
    os.symlink("python3", store / "venv/bin/python")
    for target in TARGETS:
        (out / target).write_text(f"launcher {target}\n")
        (out / f"{target}.runfiles_manifest").write_text(
            f"_main/app.py {store / 'app.py'}\n_main/.venv {store / 'venv'}\n_main/__init__.py \n"
        )
    return out


def staged_copy(source: Path, destination: Path) -> Path:
    """What firestorm-stage-release makes of it: resolved copies and rewritten manifests."""
    destination.mkdir(parents=True)
    for target in TARGETS:
        shutil.copy2(source / target, destination / target)
        lines = []
        for line in (source / f"{target}.runfiles_manifest").read_text().splitlines():
            logical, _, path = line.partition(" ")
            staged = destination / f"{target}.runfiles" / logical
            staged.parent.mkdir(parents=True, exist_ok=True)
            if not path:
                staged.touch()
            elif Path(path).is_dir():
                shutil.copytree(path, staged, symlinks=False)
            else:
                shutil.copy2(path, staged)
            lines.append(f"{logical} {staged}")
        (destination / f"{target}.runfiles_manifest").write_text("\n".join(lines) + "\n")
    return destination


def test_digest_matches_between_bazel_output_and_its_staged_copy(tmp_path, autodeploy):
    built = bazel_tree(tmp_path / "a", "print('one')\n")
    staged = staged_copy(built, tmp_path / "releases/r1")
    assert autodeploy.stager.release_digest(built) == autodeploy.stager.release_digest(staged)

    other = bazel_tree(tmp_path / "b", "print('two')\n")
    assert autodeploy.stager.release_digest(other) != autodeploy.stager.release_digest(built)


def test_releases_named_by_live_processes_are_in_use(tmp_path, autodeploy):
    releases = tmp_path / "releases"
    for name in ("r1", "r2", "auto-1"):
        (releases / name).mkdir(parents=True)
    proc = tmp_path / "proc"
    runner, sandbox, other = proc / "10", proc / "11", proc / "self"
    for entry in (runner, sandbox, other):
        entry.mkdir(parents=True)
    os.symlink(releases / "r1/runner.runfiles/bin/python3", runner / "exe")
    (runner / "cmdline").write_bytes(b"python3\0-B\0")
    (sandbox / "cmdline").write_bytes(f"bwrap\0--ro-bind\0{releases}/auto-1\0{releases}/auto-1\0".encode())
    (other / "cmdline").write_bytes(f"{releases}/r2/firestorm\0".encode())

    assert autodeploy.releases_in_use(releases, proc) == {releases / "r1", releases / "auto-1"}


def test_prune_keeps_newest_protected_and_manual_releases(tmp_path, autodeploy):
    releases = tmp_path / "releases"
    names = [
        "r7",
        "auto-20261201T000000Z-a",
        "auto-20261202T000000Z-b",
        "auto-20261203T000000Z-c",
        "auto-20261204T000000Z-d",
    ]
    for name in names:
        (releases / name).mkdir(parents=True)
    pinned = releases / "auto-20261201T000000Z-a"
    assert autodeploy.prune_candidates(releases, 2, {pinned}) == [releases / "auto-20261202T000000Z-b"]


class Rig:
    """A trunk remote, a deployer checkout, and an instance whose activation is simulated."""

    def __init__(self, tmp_path: Path, autodeploy, monkeypatch, *, stub_activate: bool = True) -> None:
        self.tmp = tmp_path
        self.module = autodeploy
        self.remote = tmp_path / "remote.git"
        self.work = tmp_path / "work"
        root = tmp_path / "instance"
        self.releases = root / "releases"
        self.releases.mkdir(parents=True)
        self.git("init", "--quiet", "--bare", "--initial-branch=trunk", str(self.remote), cwd=tmp_path)
        self.git("clone", "--quiet", str(self.remote), str(self.work), cwd=tmp_path)
        self.commit("app.py", "print('one')\n")
        self.git("clone", "--quiet", str(self.remote), str(root / "autodeploy/source"), cwd=tmp_path)

        current = staged_copy(bazel_tree(tmp_path / "first", "print('one')\n"), self.releases / "r1")
        self.env = tmp_path / "instance.env"
        self.select(current)
        self.activations: list[Path] = []
        self.builds = 0
        self.activation_result = "activated"
        self.args = Namespace(
            instance="pilot",
            url="http://127.0.0.1:1/",
            env_file=self.env,
            checkout=None,
            build_dir=None,
            releases=None,
            remote="origin",
            branch="trunk",
            interval=0,
            keep=1,
            retry_failed_after=3600,
            activation_timeout=10,
        )
        monkeypatch.setattr(autodeploy, "releases_in_use", lambda releases, proc=None: set())
        monkeypatch.setattr(autodeploy.stager, "build", self.build)
        monkeypatch.setattr(autodeploy.stager, "locked_stage", self.stage)
        if stub_activate:
            monkeypatch.setattr(
                autodeploy.Deployer, "activate", lambda deployer, release: self.activate(deployer, release)
            )

    def git(self, *args: str, cwd: Path | None = None) -> str:
        return subprocess.run(
            ["git", "-c", "user.name=t", "-c", "user.email=t@t", *args],
            cwd=cwd or self.work,
            check=True,
            capture_output=True,
            text=True,
        ).stdout.strip()

    def commit(self, path: str, content: str) -> str:
        (self.work / path).parent.mkdir(parents=True, exist_ok=True)
        (self.work / path).write_text(content)
        self.git("add", path)
        self.git("commit", "--quiet", "-m", path)
        self.git("push", "--quiet", "origin", "HEAD:trunk")
        return self.git("rev-parse", "HEAD")

    def select(self, release: Path) -> None:
        self.env.write_text(
            f"FIRESTORM_INSTANCE_ROOT={self.releases.parent}\nFIRESTORM_DISPATCH_BIN={release / 'svc'}\n"
        )

    def build(self, build: Path, root: Path, flags: tuple[str, ...] = ()) -> Path:
        """The fake build's output is the checkout's app.py; unrelated files do not reach it."""
        self.builds += 1
        return bazel_tree(self.tmp / f"build-{self.builds}", (root / "app.py").read_text())

    def stage(self, destination: Path, build: Path, root: Path, metadata: dict) -> None:
        built = self.build(build, root)
        staged_copy(built, destination)
        record = {"digest": self.module.stager.release_digest(destination), **metadata}
        (destination / "RELEASE.json").write_text(json.dumps(record))

    def activate(self, deployer, release: Path) -> str:
        self.activations.append(release)
        if self.activation_result == "activated":
            self.select(release)
        return self.activation_result

    def deployer(self):
        return self.module.Deployer(self.args)

    def active(self) -> str:
        return self.module.active_release(self.env).name


def test_unrelated_commit_is_skipped_and_a_firestorm_change_is_activated(tmp_path, autodeploy, monkeypatch):
    rig = Rig(tmp_path, autodeploy, monkeypatch)
    deployer = rig.deployer()

    deployer.tick()
    assert rig.activations == [] and rig.active() == "r1"
    assert deployer.state["last"]["outcome"] == "unchanged"

    rig.commit("README.md", "unrelated\n")
    deployer.tick()
    assert rig.activations == [] and deployer.state["last"]["outcome"] == "unchanged"

    commit = rig.commit("app.py", "print('two')\n")
    deployer.tick()
    assert len(rig.activations) == 1 and rig.active().startswith("auto-") and rig.active().endswith(commit[:10])
    saved = json.loads((tmp_path / "instance/autodeploy/state.json").read_text())
    assert saved["deployed"]["commit"] == commit and saved["seen"] == commit

    # Nothing new on trunk: no work at all.
    deployer.tick()
    assert len(rig.activations) == 1


def test_failed_activation_is_not_retried_until_the_release_changes(tmp_path, autodeploy, monkeypatch):
    rig = Rig(tmp_path, autodeploy, monkeypatch)
    deployer = rig.deployer()
    rig.activation_result = "failed"
    rig.commit("app.py", "print('broken')\n")
    deployer.tick()
    assert len(rig.activations) == 1 and rig.active() == "r1"
    assert deployer.state["last"]["outcome"] == "activation_failed"

    rig.commit("README.md", "unrelated\n")
    deployer.tick()
    assert len(rig.activations) == 1 and deployer.state["last"]["outcome"] == "known_bad"

    rig.activation_result = "activated"
    rig.commit("app.py", "print('fixed')\n")
    deployer.tick()
    assert len(rig.activations) == 2 and rig.active().startswith("auto-")
    assert deployer.state["failed"] is None


def test_busy_release_lock_retries_the_same_commit(tmp_path, autodeploy, monkeypatch):
    rig = Rig(tmp_path, autodeploy, monkeypatch)
    deployer = rig.deployer()
    rig.activation_result = "busy"
    rig.commit("app.py", "print('two')\n")
    deployer.tick()
    assert "seen" not in deployer.state or deployer.state.get("last", {}).get("outcome") != "activated"
    rig.activation_result = "activated"
    deployer.tick()
    assert len(rig.activations) == 2 and rig.active().startswith("auto-")


def test_pause_file_holds_deploys(tmp_path, autodeploy, monkeypatch):
    rig = Rig(tmp_path, autodeploy, monkeypatch)
    deployer = rig.deployer()
    (tmp_path / "instance/autodeploy/paused").touch()
    rig.commit("app.py", "print('two')\n")
    deployer.tick()
    assert rig.activations == []
    (tmp_path / "instance/autodeploy/paused").unlink()
    deployer.tick()
    assert len(rig.activations) == 1


def test_trunk_deployer_replaces_the_installed_copy_and_restarts(tmp_path, autodeploy, monkeypatch):
    rig = Rig(tmp_path, autodeploy, monkeypatch)
    deployer = rig.deployer()
    installed = Path(autodeploy.__file__).parent
    for name in ("firestorm-stage-release", "firestorm-autodeploy"):
        rig.commit(f"projects/firestorm/bin/{name}", (installed / name).read_text() + "# newer\n")
    execs = []

    def exec_(path, argv):
        execs.append(argv)
        raise SystemExit(0)

    monkeypatch.setattr(autodeploy.os, "execv", exec_)
    with pytest.raises(SystemExit):
        deployer.tick()
    assert execs and execs[0][0] == sys.executable
    assert (installed / "firestorm-autodeploy").read_text().endswith("# newer\n")


@pytest.mark.parametrize("journal_timeout", [False, True])
def test_contended_activation_then_failed_health_check_is_parked(tmp_path, autodeploy, monkeypatch, journal_timeout):
    rig = Rig(tmp_path, autodeploy, monkeypatch, stub_activate=False)
    deployer = rig.deployer()
    commit = rig.commit("app.py", "print('broken')\n")
    attempts = []
    run = subprocess.run

    def run_activation(command, **kwargs):
        if command[0] == "systemd-run":
            assert "--wait" in command
            attempts.append(Path(command[-3]))
            return subprocess.CompletedProcess(command, 75 if len(attempts) == 1 else 1)
        if command[0] == "journalctl":
            # The second attempt reuses the staged release and the unit name.
            # Its journal can still contain the first attempt's lock error.
            journal = "release.lock: Resource temporarily unavailable\n"
            if len(attempts) == 2:
                if journal_timeout:
                    raise subprocess.TimeoutExpired(command, kwargs["timeout"])
                journal += "web failed health check\nRestored r1.\n"
            return subprocess.CompletedProcess(command, 0, stdout=journal)
        return run(command, **kwargs)

    monkeypatch.setattr(autodeploy.subprocess, "run", run_activation)
    deployer.tick()
    assert len(attempts) == 1 and deployer.state.get("seen") is None
    assert deployer.state.get("failed") is None

    deployer.tick()
    assert attempts == [attempts[0]] * 2
    assert deployer.state.get("seen") == commit
    saved = json.loads((tmp_path / "instance/autodeploy/state.json").read_text())
    assert saved["seen"] == commit and saved["last"]["outcome"] == "activation_failed"
    assert saved["failed"]["digest"] == autodeploy.stager.release_digest(attempts[0])
    assert rig.active() == "r1"

    deployer.tick()
    assert len(attempts) == 2


def test_force_reactivates_an_unchanged_trunk(tmp_path, autodeploy, monkeypatch):
    rig = Rig(tmp_path, autodeploy, monkeypatch)
    deployer = rig.deployer()
    deployer.tick()
    assert rig.activations == []
    deployer.force = True
    deployer.tick()
    assert len(rig.activations) == 1 and rig.active().startswith("auto-")

    deployer.tick()
    assert len(rig.activations) == 2
    assert rig.activations[1] != rig.activations[0]
    assert rig.active() == rig.activations[1].name
