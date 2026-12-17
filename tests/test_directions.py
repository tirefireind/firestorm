from __future__ import annotations

import subprocess
from collections.abc import Iterator
from dataclasses import replace
from pathlib import Path

import pytest

from firestorm.directions import DirectionProject, DirectionSource, DirectionStore
from firestorm.store import Store

_SCOPE = {"role": "mender", "topic": "testing"}


def _git(repo: Path, *args: str) -> str:
    return subprocess.run(["git", "-C", str(repo), *args], capture_output=True, text=True, check=True).stdout.strip()


def _commit(repo: Path) -> str:
    _git(repo, "add", "--all")
    _git(repo, "-c", "user.name=Test", "-c", "user.email=test@example.test", "commit", "-m", "snapshot")
    return _git(repo, "rev-parse", "HEAD")


def _source(repo: Path, *, forge: str = "https://git.example.test", project: str = "owner/repo") -> DirectionSource:
    repo.mkdir()
    _git(repo, "init", "--initial-branch=trunk")
    _git(repo, "remote", "add", "origin", f"{forge}/{project}.git")
    (repo / "anchor.py").write_text("class Runner:\n    def check(self):\n        return 1\n")
    (repo / "other.txt").write_text("unchanged")
    _commit(repo)
    return DirectionSource(DirectionProject(forge, project), repo, "refs/heads/trunk")


@pytest.fixture
def directions(tmp_path: Path) -> Iterator[DirectionStore]:
    store = Store(tmp_path / "web.sqlite3")
    try:
        yield store.directions
    finally:
        store.db.close()


def test_scoped_fts_and_graveyard_survive_reopen(tmp_path: Path) -> None:
    source = _source(tmp_path / "one")
    other = _source(tmp_path / "two", project="other/repo")
    same_name = _source(tmp_path / "three", forge="https://other.example.test")
    db = tmp_path / "web.sqlite3"
    store = Store(db)
    directions = store.directions
    scope = {**_SCOPE, "body": 'Use the "fixture runner" for regression tests.', "path": "anchor.py"}
    retained = directions.record(source, **scope)
    rejected = directions.record(source, **scope)
    directions.record(source, **(scope | {"role": "reviewer"}))
    directions.record(source, **(scope | {"topic": "ci"}))
    directions.record(other, **scope)
    directions.record(same_name, **scope)
    assert not directions.reject(other.project, retained, rejected_because="cross-project")
    assert directions.inspect(same_name.project, retained) is None
    assert directions.reject(source.project, rejected, rejected_because="Too slow", reconsider_if="Fixtures are cached")
    assert not directions.reject(source.project, rejected, rejected_because="Do not overwrite the decision")
    store.db.close()

    # Both the managed open and an idempotent migration must leave the index searchable.
    Store(db, migrate=False).db.close()
    store = Store(db)
    try:
        directions = store.directions
        assert [r.id for r in directions.search(source, **_SCOPE, text='"fixture runner"')] == [retained]
        assert directions.search(source, **_SCOPE, text="fixture OR regression") == []
        [row] = directions.graveyard(source.project, **_SCOPE)
        assert (row.id, row.rejected_because, row.reconsider_if) == (rejected, "Too slow", "Fixtures are cached")
        assert directions.graveyard(other.project, **_SCOPE) == []
        assert directions.graveyard(same_name.project, **_SCOPE) == []
    finally:
        store.db.close()


def test_exact_blob_freshness_and_explicit_reverification(tmp_path: Path, directions: DirectionStore) -> None:
    source = _source(tmp_path / "repo")
    original = _git(source.repo, "rev-parse", "HEAD")
    keep = directions.record(source, **_SCOPE, body="Retain this check", path="other.txt")
    expire = directions.record(source, **_SCOPE, body="Retain this runner", path="anchor.py", symbol="Runner.check")
    (source.repo / "unrelated.txt").write_text("unrelated commit")
    _commit(source.repo)
    assert [row.id for row in directions.search(source, **_SCOPE)] == [expire, keep]
    assert directions.inspect(source.project, expire).verified_at == original

    # An uncommitted edit does not change validity. Once committed, even keeping the same
    # qualified declaration cannot carry the old advice into the changed file.
    anchor = source.repo / "anchor.py"
    anchor.write_text(anchor.read_text().replace("return 1", "return 2"))
    assert [row.id for row in directions.search(source, **_SCOPE, text="runner")] == [expire]
    changed = _commit(source.repo)
    assert [row.id for row in directions.search(source, **_SCOPE, text="retain", limit=1)] == [keep]
    row = directions.inspect(source.project, expire)
    assert (row.state, row.verified_at, row.expired_at_sha) == ("expired", original, changed)
    assert directions.graveyard(source.project, **_SCOPE) == []

    new = directions.record(source, **_SCOPE, body="Retain this runner", path="anchor.py", symbol="Runner.check")
    assert [row.id for row in directions.search(source, **_SCOPE, text="runner")] == [new]
    assert directions.inspect(source.project, new).verified_at == changed
    (source.repo / "other.txt").unlink()
    anchor.unlink()
    removed = _commit(source.repo)
    assert directions.expire_stale(source) == 2
    assert directions.expire_stale(source) == 0
    assert directions.search(source, **_SCOPE) == []
    assert directions.inspect(source.project, keep).expired_at_sha == removed


def test_recall_withholds_stale_failures_and_scopes_both_result_sets(
    tmp_path: Path, directions: DirectionStore
) -> None:
    source = _source(tmp_path / "repo")
    foreign = _source(tmp_path / "foreign", forge="https://other.example.test")
    advice = directions.record(source, **_SCOPE, body="Use the fixture runner", path="anchor.py")
    failure = directions.record(source, **_SCOPE, body="Switch the fixture runner", path="anchor.py")
    outside = directions.record(foreign, **_SCOPE, body="Remove the fixture runner", path="anchor.py")
    other_role = directions.record(
        source, role="critic", topic="testing", body="Use the fixture runner", path="other.txt"
    )
    other_topic = directions.record(source, role="mender", topic="ci", body="Use the fixture runner", path="other.txt")
    for record in (failure, other_role, other_topic):
        directions.reject(source.project, record, rejected_because="Too slow", reconsider_if="Fixtures are cached")
    directions.reject(foreign.project, outside, rejected_because="Not applicable")

    def recall() -> dict[str, list[int]]:
        return {
            kind: [row.id for row in rows]
            for kind, rows in directions.recall(source, **_SCOPE, text="fixture runner").items()
        }

    assert recall() == {"directions": [advice], "failed_approaches": [failure]}
    (source.repo / "anchor.py").write_text("def check():\n    pass\n")
    changed = _commit(source.repo)
    assert recall() == {"directions": [], "failed_approaches": []}
    assert directions.inspect(source.project, advice).expired_at_sha == changed
    [rejected] = directions.graveyard(source.project, **_SCOPE)
    assert (rejected.id, rejected.rejected_because, rejected.reconsider_if) == (
        failure,
        "Too slow",
        "Fixtures are cached",
    )


def test_unverifiable_snapshot_withholds_without_retiring(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, directions: DirectionStore
) -> None:
    source = _source(tmp_path / "repo")
    other = _source(tmp_path / "other", project="other/repo")
    _git(source.repo, "branch", "behind")
    (source.repo / "anchor.py").write_text("def new_check():\n    pass\n")
    _commit(source.repo)
    record = directions.record(source, **_SCOPE, body="Test new code", path="anchor.py")
    for unproved in (
        replace(source, repo=other.repo),
        replace(source, repo=tmp_path / "missing"),
        replace(source, repo=Path("relative")),
        replace(source, ref="refs/heads/behind"),
        replace(source, ref="refs/heads/missing"),
        replace(source, ref="HEAD"),
    ):
        assert directions.search(unproved, **_SCOPE) == []
        assert directions.expire_stale(unproved) == 0
    assert directions.inspect(source.project, record).state == "active"
    with pytest.raises(ValueError, match="cannot verify"):
        directions.record(replace(source, repo=other.repo), **_SCOPE, body="Wrong project", path="anchor.py")

    # Inherited repo configuration and replace refs must not forge the proof.
    monkeypatch.setenv("GIT_DIR", str(other.repo / ".git"))
    assert [row.id for row in directions.search(source, **_SCOPE)] == [record]
    monkeypatch.delenv("GIT_DIR")
    _git(source.repo, "replace", "HEAD", "behind")
    assert [row.id for row in directions.search(source, **_SCOPE)] == [record]
    _git(source.repo, "replace", "-d", "HEAD")

    # A mirror with an expressly pinned trusted ref can verify without a checkout.
    mirror = tmp_path / "mirror.git"
    _git(tmp_path, "clone", "--bare", str(source.repo), str(mirror))
    _git(mirror, "remote", "set-url", "origin", f"{source.project.forge}/{source.project.project}.git")
    assert [row.id for row in directions.search(replace(source, repo=mirror), **_SCOPE)] == [record]


def test_anchor_validation_fails_closed(tmp_path: Path, directions: DirectionStore) -> None:
    source = _source(tmp_path / "repo")
    (source.repo / "link.py").symlink_to("anchor.py")
    (source.repo / "fake.py").write_text('# def check():\nmsg = "def check():"\n')
    (source.repo / "syntax.py").write_text("def check\n")
    (source.repo / "duplicate.py").write_text("def check():\n    pass\ndef check():\n    pass\n")
    (source.repo / "other.ts").write_text("function check() {}\n")
    (source.repo / "nested").mkdir()
    (source.repo / "nested/file.py").write_text("async def run():\n    pass\n")
    (source.repo / ":(glob)*.py").write_text("def check():\n    pass\n")
    _commit(source.repo)
    (source.repo / "untracked.py").write_text("def check():\n    pass\n")
    for path, symbol in (
        ("untracked.py", "check"),
        ("missing.py", None),
        ("nested", None),
        ("link.py", None),
        ("fake.py", "check"),
        ("syntax.py", "check"),
        ("duplicate.py", "check"),
        ("other.ts", "check"),
        ("anchor.py", "check"),
        ("anchor.py", "Other.check"),
        ("anchor.py", "Runner."),
    ):
        with pytest.raises(ValueError, match="cannot verify"):
            directions.record(source, **_SCOPE, body="Advice", path=path, symbol=symbol)
    for path in ("", "./anchor.py", "../anchor.py", "/anchor.py", "nested//file.py", "anchor.py\0"):
        with pytest.raises(ValueError, match="repository-relative"):
            directions.record(source, **_SCOPE, body="Advice", path=path)
    async_id = directions.record(source, **_SCOPE, body="Advice", path="nested/file.py", symbol="run")
    literal_id = directions.record(source, **_SCOPE, body="Advice", path=":(glob)*.py", symbol="check")
    assert [row.id for row in directions.search(source, **_SCOPE)] == [literal_id, async_id]
