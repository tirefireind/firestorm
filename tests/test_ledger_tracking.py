"""A goal tracks ledgers on a git ref: measured when tracked, sampled whenever the ref moves, each
change told with the commits it is credited to; untracking keeps the history."""

from __future__ import annotations

import sqlite3
import subprocess
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest

from firestorm.watch.cases import WatchStore
from firestorm.watch.checkout import ReviewCheckout
from firestorm.watch.ledger_tracking import LedgerTracking

T0 = datetime(2026, 11, 28, 22, 0, tzinfo=timezone.utc)
HEADER = "# sinbin ledger.\n# REMOVE-ONLY.\n"
WORKING = "arrdem/sv-goal-working"
STATE = {"name": "state", "path": "tools/state.sinbin", "reader": "sinbin", "kind": "additive"}


def _git(cwd: Path, *args: str) -> str:
    return subprocess.run(
        ["git", "-c", "init.defaultBranch=trunk", "-c", "user.name=t", "-c", "user.email=t@t", *args],
        cwd=cwd,
        check=True,
        capture_output=True,
        text=True,
    ).stdout.strip()


class Forge:
    """Branch heads, as the forge reports them: read from the remote itself."""

    def __init__(self, remote: Path) -> None:
        self.remote = remote

    def branch_head(self, name: str) -> str | None:
        out = _git(self.remote, "ls-remote", str(self.remote), f"refs/heads/{name}").split()
        return out[0] if out else None


class Goal:
    def __init__(self, tmp_path: Path) -> None:
        self.remote, self.author = tmp_path / "remote.git", tmp_path / "author"
        _git(tmp_path, "init", "--quiet", "--bare", str(self.remote))
        _git(tmp_path, "init", "--quiet", str(self.author))
        _git(self.author, "remote", "add", "origin", str(self.remote))
        self.commit("Start", HEADER + "2 sites.txt :: a.rs :: A :: x\n1 sites.txt :: b.rs :: B :: y\n")
        _git(self.author, "push", "--quiet", "origin", "trunk")
        _git(self.author, "checkout", "--quiet", "-b", WORKING)
        _git(self.author, "push", "--quiet", "origin", WORKING)
        self.store = WatchStore(sqlite3.connect(tmp_path / "dispatch.sqlite3"))
        self.tracking = LedgerTracking(
            self.store, ReviewCheckout(tmp_path / "clone", str(self.remote)), Forge(self.remote)
        )

    def commit(self, subject: str, ledger: str) -> str:
        (self.author / "tools").mkdir(exist_ok=True)
        (self.author / "tools/state.sinbin").write_text(ledger)
        _git(self.author, "add", "--all")
        _git(self.author, "commit", "--quiet", "-m", subject)
        return _git(self.author, "rev-parse", "HEAD")

    def push(self, subject: str, ledger: str) -> str:
        sha = self.commit(subject, ledger)
        _git(self.author, "push", "--quiet", "origin", WORKING)
        return sha


@pytest.fixture
def goal(tmp_path: Path) -> Goal:
    return Goal(tmp_path)


def test_tracking_takes_a_baseline_on_the_ref_and_each_move_is_told_with_its_commits(goal: Goal) -> None:
    said = goal.tracking.track(
        "sv-goal", "trunk", {WORKING}, {"ref": WORKING, "ledger": STATE, "reason": "the goal's state ledger"}, T0
    )
    assert said.startswith(f"tracking state (additive) on {WORKING}: 3 rows at ") and said.endswith("its baseline")
    assert goal.tracking.sample("sv-goal", T0 + timedelta(minutes=1)) == []  # Nothing moved.
    sha = goal.push(
        "refactor: retire A's x (#1618)", HEADER + "1 sites.txt :: a.rs :: A :: x\n1 sites.txt :: b.rs :: B :: y\n"
    )
    [told] = goal.tracking.sample("sv-goal", T0 + timedelta(minutes=2))
    assert told.startswith(f"Ledger state on {WORKING}: 3 → 2 rows at {sha[:10]} (1 retired, 0 added; additive)")
    assert "refactor: retire A's x (#1618)" in told and "Rows: -a.rs :: A :: x" in told
    # A move that leaves the ledger as it was is sampled, and nobody is told.
    goal.author.joinpath("README").write_text("unrelated\n")
    _git(goal.author, "add", "README")
    _git(goal.author, "commit", "--quiet", "-m", "docs")
    _git(goal.author, "push", "--quiet", "origin", WORKING)
    assert goal.tracking.sample("sv-goal", T0 + timedelta(minutes=3)) == []
    timeline = goal.tracking.timeline("sv-goal")
    assert [(point["count"], point["ref"]) for point in timeline] == [(3, WORKING), (2, WORKING), (2, WORKING)]
    [status] = goal.tracking.status("sv-goal")
    assert (status["state"], status["latest"]["count"], status["definition"]["path"]) == (
        "tracked",
        2,
        "tools/state.sinbin",
    )


def test_a_goal_tracks_only_its_own_branches_or_the_trusted_ref(goal: Goal) -> None:
    with pytest.raises(ValueError, match="own branches or on trunk"):
        goal.tracking.track("sv-goal", "trunk", set(), {"ref": WORKING, "ledger": STATE, "reason": "r"}, T0)
    said = goal.tracking.track("sv-goal", "trunk", set(), {"ref": "trunk", "ledger": STATE, "reason": "compare"}, T0)
    assert said.startswith("tracking state (additive) on trunk: 3 rows")


def test_untracking_needs_the_ledger_tracked_and_keeps_its_history(goal: Goal) -> None:
    goal.tracking.track("sv-goal", "trunk", {WORKING}, {"ref": WORKING, "ledger": STATE, "reason": "r"}, T0)
    with pytest.raises(ValueError, match="no ledger time is tracked"):
        goal.tracking.untrack("sv-goal", {"ref": WORKING, "name": "time", "reason": "typo"}, T0)
    assert "samples are kept" in goal.tracking.untrack(
        "sv-goal", {"ref": WORKING, "name": "state", "reason": "superseded"}, T0
    )
    goal.push("change after untracking", HEADER + "1 sites.txt :: b.rs :: B :: y\n")
    assert goal.tracking.sample("sv-goal", T0 + timedelta(minutes=1)) == []  # No longer sampled.
    [status] = goal.tracking.status("sv-goal")
    assert (status["state"], status["reason"], status["latest"]["count"]) == ("untracked", "superseded", 3)


def test_a_ledger_whose_file_appears_later_is_tracked_absent_then_counted(goal: Goal) -> None:
    later = {"name": "later", "path": "tools/later.sinbin", "reader": "sinbin"}
    said = goal.tracking.track("sv-goal", "trunk", {WORKING}, {"ref": WORKING, "ledger": later, "reason": "r"}, T0)
    assert ": absent at " in said
    (goal.author / "tools/later.sinbin").write_text(HEADER + "4 f :: k\n")
    _git(goal.author, "add", "--all")
    _git(goal.author, "commit", "--quiet", "-m", "add the later ledger")
    _git(goal.author, "push", "--quiet", "origin", WORKING)
    [told] = goal.tracking.sample("sv-goal", T0 + timedelta(minutes=1))
    assert told.startswith(f"Ledger later on {WORKING}: 0 → 4 rows") and "0 retired, 4 added" in told


def _rows(*keys: str) -> str:
    return HEADER + "".join(f"1 sites.txt :: {key}\n" for key in keys)


def test_tracking_measures_every_first_parent_commit_since_the_ref_left_trunk(goal: Goal) -> None:
    goal.push("retire A", _rows("b.rs :: B :: y", "c.rs :: C :: z"))
    goal.push("retire B", _rows("c.rs :: C :: z"))
    goal.tracking.track("sv-goal", "trunk", {WORKING}, {"ref": WORKING, "ledger": STATE, "reason": "r"}, T0)
    burn = goal.tracking.burndown("sv-goal", WORKING)
    # Newest first, as midden draws a ref: back to where the branch left trunk.
    assert [commit["subject"] for commit in burn["commits"]] == ["retire B", "retire A", "Start"]
    [series] = burn["series"]
    assert (series["name"], series["kind"], series["start"]) == ("state", "additive", 3)
    assert series["points"] == [[0, 1, 33.3], [1, 2, 66.7], [2, 3, 100.0]]
    # Two commits land between sweeps: each is measured, and the head is what the ledger reads now.
    goal.push("add D", _rows("c.rs :: C :: z", "d.rs :: D :: w"))
    goal.push("retire everything", HEADER)
    goal.tracking.sample("sv-goal", T0 + timedelta(minutes=1), trusted_ref="trunk")
    burn = goal.tracking.burndown("sv-goal", WORKING)
    assert [commit["subject"] for commit in burn["commits"]][:2] == ["retire everything", "add D"]
    assert burn["series"][0]["points"][:3] == [[0, 0, 0.0], [1, 2, 66.7], [2, 1, 33.3]]
    [status] = goal.tracking.status("sv-goal")
    assert status["latest"]["count"] == 0


def test_a_ledger_tracked_before_backfilling_is_backfilled_on_the_next_sweep(goal: Goal) -> None:
    goal.push("retire A", _rows("b.rs :: B :: y", "c.rs :: C :: z"))
    goal.tracking.track("sv-goal", "trunk", {WORKING}, {"ref": WORKING, "ledger": STATE, "reason": "r"}, T0)
    # As a ledger tracked before Firestorm measured history: only its baseline at the head.
    with goal.store.db:
        goal.store.db.execute("DELETE FROM ledger_sample WHERE sha != (SELECT sha FROM ledger_ref_head)")
        goal.store.db.execute("UPDATE tracked_ledger SET backfilled = 0")
    assert len(goal.tracking.burndown("sv-goal", WORKING)["series"][0]["points"]) == 1
    goal.tracking.sample("sv-goal", T0 + timedelta(minutes=1), trusted_ref="trunk")  # Nothing moved.
    points = goal.tracking.burndown("sv-goal", WORKING)["series"][0]["points"]
    assert points == [[0, 2, 66.7], [1, 3, 100.0]]


#: Reads the ledger's rows unless the file says it cannot be read, as a reader whose source file
#: once had another shape fails on the commits from before the change.
FRAGILE = {
    "name": "fragile",
    "path": "tools/state.sinbin",
    "reader": "custom",
    "kind": "debt",
    "source": "def rows(content):\n"
    "    if 'BROKEN' in content:\n"
    "        fail('this commit has the old shape')\n"
    "    return [line for line in content.splitlines() if line and not line.startswith('#')]\n",
}


def test_a_commit_in_history_the_reader_cannot_read_is_skipped_not_fatal(goal: Goal) -> None:
    goal.push("old shape", HEADER + "# BROKEN\n")
    goal.push("new shape", _rows("c.rs :: C :: z"))
    said = goal.tracking.track("sv-goal", "trunk", {WORKING}, {"ref": WORKING, "ledger": FRAGILE, "reason": "r"}, T0)
    assert (
        said.startswith(f"tracking fragile (debt) on {WORKING}: 1 rows")
        and "1 earlier commit could not be read" in said
    )
    points = goal.tracking.burndown("sv-goal", WORKING)["series"][0]["points"]
    assert [point[0] for point in points] == [0, 2]  # The unreadable commit has no point.


def test_a_head_the_reader_cannot_read_is_told_once_and_does_not_stop_the_others(goal: Goal) -> None:
    goal.tracking.track("sv-goal", "trunk", {WORKING}, {"ref": WORKING, "ledger": FRAGILE, "reason": "r"}, T0)
    goal.tracking.track("sv-goal", "trunk", {WORKING}, {"ref": WORKING, "ledger": STATE, "reason": "r"}, T0)
    sha = goal.push("break it", HEADER + "# BROKEN\n2 sites.txt :: a.rs :: A :: x\n")
    told = goal.tracking.sample("sv-goal", T0 + timedelta(minutes=1), trusted_ref="trunk")
    assert any(
        text.startswith(f"Ledger fragile on {WORKING}: could not be read at {sha[:10]}")
        and "the last good count, 2 rows, stands" in text
        and "this commit has the old shape" in text
        for text in told
    ), told
    by_name = {item["name"]: item for item in goal.tracking.status("sv-goal")}
    assert by_name["state"]["latest"]["sha"] == sha  # The other ledger was still measured.
    assert by_name["fragile"]["latest"]["count"] == 2  # The last good count stands.
    assert goal.tracking.sample("sv-goal", T0 + timedelta(minutes=2), trusted_ref="trunk") == []  # Told once.
    goal.push("fix it", _rows("c.rs :: C :: z"))
    recovered = goal.tracking.sample("sv-goal", T0 + timedelta(minutes=3), trusted_ref="trunk")
    assert any(text.startswith(f"Ledger fragile on {WORKING}: 2 → 1 rows") for text in recovered), recovered


def test_a_ledger_that_was_empty_when_it_appeared_burns_down_from_when_it_first_had_rows(goal: Goal) -> None:
    later = {"name": "later", "path": "tools/later.sinbin", "reader": "sinbin", "kind": "debt"}

    def push(subject: str, ledger: str) -> None:
        (goal.author / "tools/later.sinbin").write_text(ledger)
        _git(goal.author, "add", "--all")
        _git(goal.author, "commit", "--quiet", "-m", subject)
        _git(goal.author, "push", "--quiet", "origin", WORKING)

    push("empty ledger", HEADER)
    push("audit lands", _rows("a.rs :: A :: x", "b.rs :: B :: y", "c.rs :: C :: z", "d.rs :: D :: w"))
    push("retire two", _rows("c.rs :: C :: z", "d.rs :: D :: w"))
    goal.tracking.track("sv-goal", "trunk", {WORKING}, {"ref": WORKING, "ledger": later, "reason": "r"}, T0)
    burn = goal.tracking.burndown("sv-goal", WORKING)
    assert [commit["subject"] for commit in burn["commits"]] == ["retire two", "audit lands", "empty ledger", "Start"]
    [series] = burn["series"]
    # Not "100% of nothing": before the file existed there is no point, and while it was empty
    # there is nothing to burn down; the audit that filled it is the start.
    assert (series["start"], series["points"]) == (4, [[0, 2, 50.0], [1, 4, 100.0]])
