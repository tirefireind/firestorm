"""A job's ledgers are part of its state on its page: every ledger it tracks on a ref, with its
count now and when tracking began and its history, and every tattle ledger in its ledger home;
any ledger's rows open on demand, with what its last sample added and removed."""

from __future__ import annotations

import asyncio
import json
import sqlite3
from pathlib import Path

import pytest
from job_fixtures import add_job
from starlette.requests import Request

from firestorm import app as app_module
from firestorm.app import Runtime
from firestorm.flows.ledgers import Ledger, digest
from firestorm.watch.cases import WatchStore
from firestorm.watch.ledger_tracking import LedgerTracking, definition_digest

WORKING = "arrdem/goal-working"
DEFINITION = {
    "name": "state",
    "path": "tools/state.sinbin",
    "format": "text",
    "reader": "sinbin",
    "options": {},
    "kind": "debt",
    "done": "",
    "source": "",
}
PLAN = [
    {"v": 1, "ts": "2026-11-29T00:00:00Z", "by": "head:sv-x", "event": "queued", "item": "a", "done": "d"},
    {"v": 1, "ts": "2026-11-29T00:00:01Z", "by": "head:sv-x", "event": "queued", "item": "b", "done": "d"},
    {"v": 1, "ts": "2026-11-29T00:00:02Z", "by": "sv-x:task-1", "event": "claimed", "item": "a"},
]


def _sample(store: WatchStore, sha: str, at: str, rows: list[str], *, present: bool = True) -> None:
    with store.db:
        store.q.insert_ledger_sample(
            watch_id="sv-x",
            ref=WORKING,
            name="state",
            sha=sha,
            definition_digest=definition_digest(Ledger.from_json(DEFINITION)),
            sampled_at=at,
            present=int(present),
            count=len(rows),
            digest=digest(rows),
            rows=json.dumps(sorted(rows)),
        )


@pytest.fixture
def console(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):

    store = WatchStore(sqlite3.connect(tmp_path / "dispatch.sqlite3"))
    with store.db:
        store.q.track_ledger(
            watch_id="sv-x",
            ref=WORKING,
            name="state",
            definition=json.dumps(DEFINITION),
            reason="the goal's measure",
            at="2026-11-29T00:00:00+00:00",
        )
    _sample(store, "f" * 40, "2026-11-28T23:00:00+00:00", [])
    _sample(store, "a" * 40, "2026-11-29T00:00:00+00:00", ["x.rs :: A", "x.rs :: A", "y.rs :: B"])
    _sample(store, "b" * 40, "2026-11-29T01:00:00+00:00", ["x.rs :: A", "y.rs :: B"])
    _sample(store, "c" * 40, "2026-11-29T02:00:00+00:00", ["y.rs :: B", "z.rs :: C"])
    with store.db:
        for sha, parent, subject in (
            ("f" * 40, None, "Before the scanner"),
            ("a" * 40, "f" * 40, "Start"),
            ("b" * 40, "a" * 40, "retire one A"),
            ("c" * 40, "b" * 40, "retire the other A, add C"),
        ):
            store.q.record_ledger_commit(
                watch_id="sv-x",
                ref=WORKING,
                sha=sha,
                parent=parent,
                committed_at="2026-11-29T00:00:00+00:00",
                subject=subject,
            )
        store.q.set_ledger_ref_head(watch_id="sv-x", ref=WORKING, sha="c" * 40, at="2026-11-29T02:00:00+00:00")
    store.db.close()
    home = tmp_path / "ledgers" / "sv-x"
    home.mkdir(parents=True)
    (home / "plan.jsonl").write_text("".join(json.dumps(line) + "\n" for line in PLAN))
    monkeypatch.setenv("FIRESTORM_STATE", str(tmp_path / "state.sqlite3"))
    monkeypatch.setenv("FIRESTORM_INSTANCE_ROOT", str(tmp_path))
    runtime = Runtime()
    monkeypatch.setattr(app_module, "runtime", runtime, raising=False)
    add_job(runtime.store, "sv-x", "Goal X", "goal:o/r")
    yield app_module, runtime
    runtime.store.db.close()


def _get(view, path: str, query: bytes = b"", **params):
    return asyncio.run(
        view(
            Request(
                {
                    "type": "http",
                    "method": "GET",
                    "scheme": "http",
                    "path": path,
                    "query_string": query,
                    "headers": [],
                    "path_params": params,
                }
            )
        )
    )


def test_the_job_page_lists_every_ledger_with_its_count_and_history(console) -> None:
    app, _runtime = console
    body = _get(app.job_view, "/jobs/sv-x", job_id="sv-x").body.decode()
    panel = json.loads(
        body.split('<script id="initial-ledgers" type="application/json">', 1)[1].split("</script>", 1)[0]
    )
    [tracked] = panel["tracked"]
    assert (tracked["name"], tracked["ref"], tracked["kind"], tracked["state"]) == ("state", WORKING, "debt", "tracked")
    assert (tracked["baseline"], tracked["count"], tracked["history"]) == (3, 2, [3, 2, 2])
    assert tracked["sha"] == "c" * 40 and "<svg" in tracked["sparkline"]
    [plan] = panel["tattle"]
    assert (plan["name"], plan["open"], plan["counts"]) == ("plan", 2, {"claimed": 1, "ready": 1})
    assert 'id="ledger-panel"' in body


def test_a_ledgers_rows_open_with_what_its_last_sample_added_and_removed(console) -> None:
    app, _runtime = console
    page = _get(
        app.watch_ledger_rows, "/api/watches/sv-x/ledgers", query=f"ref={WORKING}&name=state".encode(), watch_id="sv-x"
    )
    rows = json.loads(page.body)
    assert (rows["sha"], rows["count"], rows["rows"]) == ("c" * 40, 2, ["y.rs :: B", "z.rs :: C"])
    assert (rows["added"], rows["removed"]) == ({"z.rs :: C": 1}, {"x.rs :: A": 1})
    missing = _get(app.watch_ledger_rows, "/api/watches/sv-x/ledgers", query=b"ref=trunk&name=state", watch_id="sv-x")
    assert missing.status_code == 404


def test_each_tracked_ref_draws_a_burndown_across_its_commits(console) -> None:
    app, _runtime = console
    body = _get(app.job_view, "/jobs/sv-x", job_id="sv-x").body.decode()
    assert '<script src="/app/echarts.min.js"></script>' in body
    assert f'class="burndown" data-ref="{WORKING}"' in body
    page = _get(
        app.watch_ledger_burndown,
        "/api/watches/sv-x/ledgers/burndown",
        query=f"ref={WORKING}".encode(),
        watch_id="sv-x",
    )
    burn = json.loads(page.body)
    assert [commit["subject"] for commit in burn["commits"]] == [
        "retire the other A, add C",
        "retire one A",
        "Start",
        "Before the scanner",
    ]
    [series] = burn["series"]
    assert (series["name"], series["start"], series["points"]) == (
        "state",
        3,
        [[0, 2, 66.7], [1, 2, 66.7], [2, 3, 100.0]],
    )


@pytest.mark.parametrize(
    "present,reason,completed",
    [
        (True, None, True),
        (True, "Retired the last rows", True),
        (False, None, True),
        (False, "Retired the last rows", True),
        (True, "Auxiliary ledgers belong to separate work", False),
    ],
)
def test_a_completed_storm_keeps_its_burndown_and_shows_the_done_ledger(
    console, present: bool, reason: str | None, completed: bool
) -> None:
    app, runtime = console
    sha, at = "d" * 40, "2026-11-29T03:00:00+00:00"
    store = WatchStore(sqlite3.connect(runtime.driver_path))
    _sample(store, sha, at, [], present=present)
    with store.db:
        store.q.record_ledger_commit(
            watch_id="sv-x",
            ref=WORKING,
            sha=sha,
            parent="c" * 40,
            committed_at=at,
            subject="Retire the last rows",
        )
        store.q.set_ledger_ref_head(watch_id="sv-x", ref=WORKING, sha=sha, at=at)
        if reason:
            store.q.untrack_ledger(watch_id="sv-x", ref=WORKING, name="state", reason=reason, at=at)
    assert LedgerTracking(store, None, None).debt_rows("sv-x", {WORKING}) == ({} if reason else {"state": []})
    store.db.close()

    body = _get(app.job_view, "/jobs/sv-x", job_id="sv-x").body.decode()
    if not completed:
        assert 'class="burndown"' not in body
        assert "0 rows — done" not in body
        return
    assert f'class="burndown" data-ref="{WORKING}" data-names="state"' in body
    assert '<details class="ledger-more" open><summary>1 completed ledger</summary>' in body
    assert "0 rows — done" in body
    panel = json.loads(
        body.split('<script id="initial-ledgers" type="application/json">', 1)[1].split("</script>", 1)[0]
    )
    [tracked] = panel["tracked"]
    assert (tracked["baseline"], tracked["count"], tracked["history"]) == (3, 0, [3, 2, 2, 0])

    page = _get(
        app.watch_ledger_burndown,
        "/api/watches/sv-x/ledgers/burndown",
        query=f"ref={WORKING}&names=state".encode(),
        watch_id="sv-x",
    )
    [series] = json.loads(page.body)["series"]
    assert series["points"][0] == [0, 0, 0.0]


@pytest.mark.parametrize("previous_branch", [False, True])
def test_an_absent_ledger_without_a_file_on_its_ancestry_stays_unresolved(console, previous_branch: bool) -> None:
    app, runtime = console
    store = WatchStore(sqlite3.connect(runtime.driver_path))
    absent, at = "e" * 40, "2026-11-29T03:00:00+00:00"
    _sample(store, absent, at, [], present=False)
    with store.db:
        if not previous_branch:
            store.db.execute("UPDATE ledger_sample SET present = 0, count = 0 WHERE watch_id = ?", ("sv-x",))
        store.q.record_ledger_commit(
            watch_id="sv-x",
            ref=WORKING,
            sha=absent,
            parent=None if previous_branch else "c" * 40,
            committed_at=at,
            subject="A head without the ledger file",
        )
        store.q.set_ledger_ref_head(watch_id="sv-x", ref=WORKING, sha=absent, at=at)
    store.db.close()

    body = _get(app.job_view, "/jobs/sv-x", job_id="sv-x").body.decode()
    assert "0 rows — done" not in body
    assert ">absent<" in body
    page = _get(
        app.watch_ledger_burndown,
        "/api/watches/sv-x/ledgers/burndown",
        query=f"ref={WORKING}".encode(),
        watch_id="sv-x",
    )
    assert json.loads(page.body)["series"] == []


def test_a_failed_new_head_does_not_complete_a_ledger_at_a_previous_zero(console) -> None:
    app, runtime = console
    store = WatchStore(sqlite3.connect(runtime.driver_path))
    at = "2026-11-29T03:00:00+00:00"
    _sample(store, "d" * 40, at, [])
    with store.db:
        store.q.set_ledger_failure(watch_id="sv-x", ref=WORKING, name="state", sha="e" * 40)
        store.q.set_ledger_ref_head(watch_id="sv-x", ref=WORKING, sha="e" * 40, at=at)
    store.db.close()

    body = _get(app.job_view, "/jobs/sv-x", job_id="sv-x").body.decode()
    assert "0 rows — done" not in body
