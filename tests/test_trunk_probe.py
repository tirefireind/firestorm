from __future__ import annotations

import hashlib
import json
import os
import subprocess

import pytest

from firestorm.watch import trunk_probe as probe
from firestorm.watch.checkout import ReviewCheckout

_LABEL = "//packages/clients/player/game:test_network_walk_smooth"
_SHA = "a" * 40


def _events(status="FAILED"):
    config = {"id": "target-config"}
    pattern = {"pattern": {"pattern": [_LABEL]}}
    run = {"testResult": {"label": _LABEL, "configuration": config, "run": 1, "shard": 1, "attempt": 1}}
    summary = {"testSummary": {"label": _LABEL, "configuration": config.copy()}}
    finished = {"buildFinished": {}}
    logs = {"buildToolLogs": {}}
    return [
        {"id": {"started": {}}, "started": {"command": "test"}, "children": [pattern, finished]},
        {"id": pattern, "expanded": {}, "children": [run, summary]},
        {"id": run, "testResult": {"status": status, "executionInfo": {"strategy": "remote"}}},
        {"id": summary, "testSummary": {"overallStatus": status, "totalRunCount": 1}},
        {
            "id": finished,
            "finished": {
                "exitCode": {"name": "TESTS_FAILED", "code": 3} if status == "FAILED" else {"name": "SUCCESS"}
            },
            "children": [logs],
        },
        {"id": logs, "buildToolLogs": {}, "lastMessage": True},
    ]


def _jsonl(events):
    return "".join(json.dumps(event) + "\n" for event in events).encode()


@pytest.mark.parametrize(
    "label",
    [
        "//...",
        "-//pkg:t",
        "@outside//p:t",
        "//pkg:all",
        "//pkg:all-targets",
        "//pkg:*",
        "//a/...:t",
        "//a/../b:t",
        "//a//b:t",
        "//a/:t",
        "//a:t/../x",
        "//a:t/...",
        "//a:t//x",
        "//a:t\n",
        "//a:t --jobs=1",
        "//pkg",
        "//pkg:",
        "//pkg:t //pkg:other",
        "//pkg:t\\x",
    ],
)
def test_rejects_noncanonical_labels_without_creating_output(tmp_path, label):
    output = tmp_path / "result"
    probe_result = probe.run_probe(ReviewCheckout(tmp_path, ""), _SHA, label, output)
    assert probe_result == {
        "status": "inconclusive",
        "sha": _SHA,
        "label": "",
        "detail": "invalid commit ID or single canonical test label",
        "bep_sha256": "",
        "log_sha256": "",
    }
    assert not output.exists()


def test_validates_sha_and_allows_explicit_root_and_file_labels(tmp_path):
    assert probe._valid_label("//:test")
    assert probe._valid_label("//some-pkg/v1.2:subdir/my_test+tool")
    assert (
        probe.run_probe(ReviewCheckout(tmp_path, ""), "HEAD", _LABEL, tmp_path / "result")["status"] == "inconclusive"
    )
    assert not (tmp_path / "result").exists()


def test_accepts_only_matching_normal_completion():
    assert probe._verdict(_jsonl(_events()), 3, _LABEL)[0] == "failed"
    assert probe._verdict(_jsonl(_events("PASSED")), 0, _LABEL)[0] == "passed"
    assert probe._verdict(_jsonl(_events()), 1, _LABEL)[0] == "inconclusive"
    assert probe._verdict(_jsonl(_events()), -9, _LABEL)[0] == "inconclusive"
    assert probe._verdict(_jsonl(_events()), 3, "//pkg:different")[0] == "inconclusive"
    events = _events("PASSED")
    fetch = {"id": {"fetch": {"downloader": "GRPC", "url": "https://example.com/dependency"}}, "fetch": {}}
    events[0:0] = [fetch, fetch]
    assert probe._verdict(_jsonl(events), 0, _LABEL)[0] == "passed"


@pytest.mark.parametrize(
    "change",
    [
        lambda e: e[2]["testResult"].update(cachedLocally=True),
        lambda e: e[2]["testResult"]["executionInfo"].update(cachedRemotely=True),
        lambda e: e[2]["testResult"]["executionInfo"].update(strategy="linux-sandbox"),
        lambda e: e[2]["testResult"].pop("executionInfo"),
        lambda e: e[2]["testResult"].update(status="TIMEOUT"),
        lambda e: (
            e[2]["testResult"].update(status="REMOTE_FAILURE"),
            e[3]["testSummary"].update(overallStatus="REMOTE_FAILURE"),
        ),
        lambda e: e[1]["id"]["pattern"]["pattern"].append("//pkg:other"),
        lambda e: e[3]["id"]["testSummary"]["configuration"].update(id="different"),
        lambda e: e[2]["id"]["testResult"].update(attempt=2),
        lambda e: e[2]["id"]["testResult"].update(shard=2),
        lambda e: e[3]["testSummary"].update(totalRunCount=2),
        lambda e: e[3]["testSummary"].update(totalNumCached=1),
        lambda e: e[3]["testSummary"].update(overallStatus="FLAKY"),
        lambda e: e[4]["finished"]["exitCode"].update(name="BUILD_FAILURE"),
        lambda e: e.insert(3, e[2]),
        lambda e: e.insert(3, {"id": {"testResult": {"label": "//pkg:other"}}, "testResult": e[2]["testResult"]}),
        lambda e: e.insert(3, {"id": {"actionCompleted": {"primaryOutput": "other"}}, "aborted": {}}),
        lambda e: e.pop(3),
        lambda e: e.pop(),
        lambda e: e[-1].pop("lastMessage"),
    ],
)
def test_bep_rejects_cache_multi_mismatch_infra_and_incomplete(change):
    events = _events()
    change(events)
    assert probe._verdict(_jsonl(events), 3, _LABEL)[0] == "inconclusive"


def test_bep_rejects_corrupt_tail():
    bep = _jsonl(_events())
    for corrupt in (bep[:-1], bep + b'{"id":', b"not-json\n", b"[]\n", b"\xff\n"):
        assert probe._verdict(corrupt, 3, _LABEL)[0] == "inconclusive"


@pytest.mark.parametrize("failure", [None, "timeout", "symlink"])
def test_executor_retains_evidence_and_fails_closed(monkeypatch, tmp_path, failure):
    checkout = ReviewCheckout(tmp_path / "mirror", "")
    checkout.repo.mkdir(parents=True)
    output = tmp_path / "private-output"
    secret = tmp_path / "secret"
    secret.write_bytes(b"parent secret")
    monkeypatch.setenv("DISPATCH_SECRET", "not for Bazel")

    def prepare(repo, sha, work, log, deadline):
        assert repo == checkout.repo
        assert sha == _SHA
        work.mkdir()

    def launch(args, cwd, env, log, deadline):
        assert env == {"PATH": "/usr/bin:/bin"}
        assert "--clearenv" in args and "--unshare-pid" in args
        assert str(output) not in args and str(tmp_path) not in args
        assert str(checkout.repo) not in args and str(secret) not in args
        assert args[args.index("test") :] == [
            "test",
            "--nocache_test_results",
            "--build_event_json_file=/evidence/bep.jsonl",
            "--",
            _LABEL,
        ]
        bep = cwd / "evidence" / "bep.jsonl"
        log.write(b"Bazel transcript\n")
        if failure == "symlink":
            bep.symlink_to(secret)
        else:
            bep.write_bytes(_jsonl(_events()))
        if failure == "timeout":
            raise probe._Unavailable("probe timed out")
        return 3, None

    monkeypatch.setattr(probe, "_checkout", prepare)
    monkeypatch.setattr(probe, "_run", launch)
    result = probe.run_probe(checkout, _SHA, _LABEL, output)
    assert result["status"] == ("inconclusive" if failure else "failed")
    assert (result["sha"], result["label"]) == (_SHA, _LABEL)
    assert output.stat().st_mode & 0o777 == 0o700
    assert result["log_sha256"] == hashlib.sha256(b"Bazel transcript\n").hexdigest()
    if failure == "symlink":
        assert not result["bep_sha256"]
        assert sorted(p.name for p in output.iterdir()) == ["bazel.log"]
    else:
        assert result["bep_sha256"] == hashlib.sha256(_jsonl(_events())).hexdigest()
        assert sorted(p.name for p in output.iterdir()) == ["bazel.log", "bep.jsonl"]
    assert probe.run_probe(checkout, _SHA, _LABEL, output)["status"] == "inconclusive"


@pytest.mark.skipif(
    not all(os.access(path, os.X_OK) for path in ("/usr/bin/git", "/usr/bin/git-lfs")),
    reason="requires host Git and LFS",
)
def test_checkout_pins_commit_and_verifies_local_lfs(tmp_path):
    repo = tmp_path / "repo.git"
    env = {"PATH": "/usr/bin:/bin", "GIT_CONFIG_NOSYSTEM": "1", "GIT_CONFIG_GLOBAL": "/dev/null"}

    def git(*args):
        return subprocess.check_output(["/usr/bin/git", *args], cwd=repo, env=env).strip()

    repo.mkdir()
    git("init", "--quiet", "--template=")
    asset = repo / "asset.png"
    data = b"a real test asset"
    oid = hashlib.sha256(data).hexdigest()
    asset.write_text(f"version https://git-lfs.github.com/spec/v1\noid sha256:{oid}\nsize {len(data)}\n")
    git("add", "asset.png")
    git("-c", "user.name=Test", "-c", "user.email=test@example.com", "commit", "-qm", "pinned commit")
    pinned = git("rev-parse", "HEAD").decode()
    asset.write_text("untracked edit must not show up in the probe")

    # ReviewCheckout points directly to the Git store, not a worktree.
    git_dir = repo / ".git"
    obj = git_dir / "lfs" / "objects" / oid[:2] / oid[2:4] / oid
    with (tmp_path / "checkout.log").open("ab") as log:
        with pytest.raises(probe._Unavailable, match="LFS objects are unavailable"):
            probe._checkout(git_dir, pinned, tmp_path / "missing", log, probe.monotonic() + 30)
        obj.parent.mkdir(parents=True)
        obj.write_bytes(b"x" * len(data))
        with pytest.raises(probe._Unavailable, match="object hash did not match"):
            probe._checkout(git_dir, pinned, tmp_path / "bad", log, probe.monotonic() + 30)
        obj.write_bytes(data)
        private = tmp_path / "private"
        probe._checkout(git_dir, pinned, private, log, probe.monotonic() + 30)
    assert (private / "asset.png").read_bytes() == data
    assert (private / ".git" / "HEAD").read_text().strip() == pinned
    assert not (private / ".git" / "objects" / "info" / "alternates").exists()
    assert str(repo) not in (private / ".git" / "config").read_text()
    assert asset.read_text() == "untracked edit must not show up in the probe"
