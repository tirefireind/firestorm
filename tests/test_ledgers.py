"""Measuring a ledger at a commit: the packaged readers, a coordinator's own reader, and deltas."""

from __future__ import annotations

import hashlib
import json
import subprocess
from pathlib import Path

import pytest

from firestorm.flows.ledgers import Ledger, LedgerError, delta, measure

HEADER = "# sinbin ledger: survivors of rule `r`.\n# REMOVE-ONLY.\n"


def _git(repo: Path, *args: str) -> str:
    return subprocess.run(
        ["git", "-c", "init.defaultBranch=trunk", "-c", "user.name=t", "-c", "user.email=t@t", *args],
        cwd=repo,
        check=True,
        capture_output=True,
        text=True,
    ).stdout.strip()


def _commit(repo: Path, files: dict[str, str]) -> str:
    for path, text in files.items():
        (repo / path).parent.mkdir(parents=True, exist_ok=True)
        (repo / path).write_text(text)
    _git(repo, "add", "--all")
    _git(repo, "commit", "--quiet", "-m", "change")
    return _git(repo, "rev-parse", "HEAD")


def _expected(rows: list[str]) -> str:
    return hashlib.sha256("".join(row + "\n" for row in sorted(rows)).encode()).hexdigest()


@pytest.fixture
def repo(tmp_path: Path) -> Path:
    _git(tmp_path, "init", "--quiet")
    return tmp_path


def test_a_sinbin_ledger_is_its_keys_repeated_by_count_without_the_producer(repo: Path) -> None:
    sha = _commit(repo, {"l.sinbin": HEADER + "2 sites.txt :: a.rs :: A :: x\n1 sites.txt :: b.rs :: B :: y\n"})
    ledger = Ledger.from_json({"name": "state", "path": "l.sinbin", "reader": "sinbin"})
    result = measure(repo, sha, ledger)
    rows = ["a.rs :: A :: x", "a.rs :: A :: x", "b.rs :: B :: y"]
    assert (result["present"], result["count"], result["digest"]) == (True, 3, _expected(rows))
    kept = measure(repo, sha, Ledger.from_json({**ledger.to_json(), "options": {"strip_source": False}}))
    assert kept["rows"][0].startswith("sites.txt :: ")


def test_toml_and_json_ledgers_are_read_by_their_structure(repo: Path) -> None:
    sha = _commit(
        repo,
        {
            "seams.toml": 'ceiling = 3\n[[seam]]\npath = "p.rs"\nscope = "s"\nkind = "k"\nnote = "n"\n'
            '[[seam]]\npath = "q.rs"\nscope = "t"\nkind = "k"\n',
            "own.json": json.dumps(
                {"about": "x", "classes": {"Walker": {"ownership": "gap", "n": 1}, "Ship": {"ownership": "authority"}}}
            ),
        },
    )
    seams = measure(
        repo,
        sha,
        Ledger.from_json(
            {
                "name": "seams",
                "path": "seams.toml",
                "format": "toml",
                "reader": "table",
                "options": {"array": "seam", "fields": ["path", "scope", "kind"]},
            }
        ),
    )
    assert seams["rows"] == ["p.rs :: s :: k", "q.rs :: t :: k"]
    gaps = measure(
        repo,
        sha,
        Ledger.from_json(
            {
                "name": "gaps",
                "path": "own.json",
                "format": "json",
                "reader": "entries",
                "options": {"path": "classes", "where": {"ownership": "gap"}},
            }
        ),
    )
    assert gaps["rows"] == ["Walker"]
    pairs = measure(
        repo,
        sha,
        Ledger.from_json(
            {
                "name": "own",
                "path": "own.json",
                "format": "json",
                "reader": "entries",
                "options": {"path": "classes", "key": "pair"},
                "kind": "declaration",
            }
        ),
    )
    assert pairs["rows"] == sorted(
        json.dumps(pair, sort_keys=True)
        for pair in [["Walker", {"ownership": "gap", "n": 1}], ["Ship", {"ownership": "authority"}]]
    )


def test_a_coordinators_own_reader_is_hermetic_starlark(repo: Path) -> None:
    sha = _commit(repo, {"sites.txt": "a\n# not a row\nb\nb\n"})
    mine = Ledger.from_json(
        {
            "name": "mine",
            "path": "sites.txt",
            "reader": "custom",
            "source": "def rows(content):\n    return [line for line in content.splitlines()"
            " if line and not line.startswith('#')]\n",
        }
    )
    assert measure(repo, sha, mine)["rows"] == ["a", "b", "b"]
    sneaky = Ledger.from_json(
        {
            **mine.to_json(),
            "name": "sneaky",
            "source": 'load("@firestorm//:prelude.star", "flow")\ndef rows(content):\n    return []\n',
        }
    )
    with pytest.raises(Exception):
        measure(repo, sha, sneaky)  # A reader cannot load anything, so it can reach nothing.
    broken = Ledger.from_json({**mine.to_json(), "name": "broken", "source": "def rows(content):\n    return 1 // 0\n"})
    with pytest.raises(LedgerError, match="broken's reader failed"):
        measure(repo, sha, broken)


def test_a_file_the_commit_lacks_measures_absent_not_zero_by_accident(repo: Path) -> None:
    sha = _commit(repo, {"other": "x\n"})
    result = measure(repo, sha, Ledger.from_json({"name": "gone", "path": "missing.sinbin", "reader": "sinbin"}))
    assert (result["present"], result["count"]) == (False, 0)


def test_failed_lookup_invalid_parse_and_non_utf8_raise_ledger_error(repo: Path) -> None:
    _commit(repo, {"bad.json": "not json"})
    (repo / "raw.sinbin").write_bytes(b"\xff\xfe\x00invalid")
    _git(repo, "add", "raw.sinbin")
    _git(repo, "commit", "--quiet", "-m", "binary")
    bad_json = Ledger.from_json({"name": "evidence", "path": "bad.json", "reader": "entries", "format": "json"})
    with pytest.raises(LedgerError, match="invalid json"):
        measure(repo, "HEAD", bad_json)
    with pytest.raises(LedgerError, match="git could not read"):
        measure(repo, "does not exist", bad_json)
    with pytest.raises(LedgerError, match="not UTF-8"):
        measure(repo, "HEAD", Ledger.from_json({"name": "bin", "path": "raw.sinbin", "reader": "sinbin"}))


def test_two_measurements_differ_by_what_a_change_retired_and_added(repo: Path) -> None:
    ledger = Ledger.from_json({"name": "state", "path": "l.sinbin", "reader": "sinbin"})
    before = _commit(repo, {"l.sinbin": HEADER + "2 s :: a\n1 s :: b\n1 s :: c\n"})
    after = _commit(repo, {"l.sinbin": HEADER + "1 s :: a\n1 s :: c\n1 s :: d\n"})
    change = delta(measure(repo, before, ledger)["rows"], measure(repo, after, ledger)["rows"])
    assert change == {"removed": {"a": 1, "b": 1}, "added": {"d": 1}}


@pytest.mark.parametrize(
    "bad",
    [
        {"name": "x y", "path": "l", "reader": "sinbin"},
        {"name": "x", "path": "/etc/passwd", "reader": "sinbin"},
        {"name": "x", "path": "../up", "reader": "sinbin"},
        {"name": "x", "path": "l", "reader": "shell"},
        {"name": "x", "path": "l", "reader": "custom", "source": ""},
        {"name": "x", "path": "l", "reader": "custom", "source": "def rows(c):\n    return []\n", "options": {"a": 1}},
        {"name": "x", "path": "l", "reader": "sinbin", "kind": "vibes"},
    ],
)
def test_a_definition_that_cannot_be_measured_safely_is_refused(bad: dict) -> None:
    with pytest.raises(LedgerError):
        Ledger.from_json(bad)
