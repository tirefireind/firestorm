"""A prime pays attention to a few ledgers and plan items at a time. It records its turn's grade and its
focus with grade_turn; its wakes, its Job screen and its Resources & Ledgers popover lead with that focus,
one record per ledger whatever refs it is sampled on, and tuck the dormant rest away."""

from __future__ import annotations

import asyncio
import json
from datetime import timedelta
from pathlib import Path
from types import SimpleNamespace

import pytest
from starlette.applications import Starlette
from starlette.testclient import TestClient
from test_supervise import NOW, WORKING, Rig, _apply_bundle, seed_review_job

from firestorm import app as app_module
from firestorm.bundles.manifest import build_stormfile, install
from firestorm.flows.ledgers import Ledger, digest
from firestorm.goal_loop import goal_loop_ledgers
from firestorm.lookout import build_lookout
from firestorm.runtime.runner_host import RunnerHost
from firestorm.storm_ledgers import look_ledgers
from firestorm.trackers.tattle import packaged_tracker
from firestorm.watch import commands
from firestorm.watch.cases import read_ledger_rows, record_queue
from firestorm.watch.ledger_tracking import LedgerTracking, definition_digest
from firestorm.watch.supervise import Records
from firestorm.watch.telemetry import read_telemetry


def row(name: str, ref: str, count: int, baseline: int, state: str = "tracked") -> dict:
    return {
        "name": name,
        "ref": ref,
        "kind": "debt",
        "state": state,
        "reason": "",
        "path": "p",
        "reader": "sinbin",
        "present": True,
        "count": count,
        "sha": "a" * 40,
        "sampled_at": None,
        "baseline": baseline,
        "history": [baseline, count],
        "sparkline": "",
    }


def test_a_ledger_on_the_working_branch_and_trunk_is_one_ledger_in_count_order() -> None:
    rows = [
        row("owners", WORKING, 7, 10),
        row("owners", "trunk", 10, 10),
        row("dormant", WORKING, 5, 5),
        row("retired", WORKING, 3, 4, state="untracked"),
        row("focus-flat", WORKING, 2, 2),
        row("trunk-only", "trunk", 9, 9),
    ]
    split = goal_loop_ledgers(rows, ["trunk"], focus=["focus-flat"])
    assert [ledger["name"] for ledger in split["active"]] == ["focus-flat", "dormant", "owners", "trunk-only"]
    owners = split["active"][2]
    assert (owners["ref"], owners["count"], owners["baseline"], owners["delta"], owners["trunk_count"]) == (
        WORKING,
        7,
        10,
        -3,
        10,
    )
    assert [ledger["name"] for ledger in split["dormant"]] == ["retired"]
    # Never a ledger twice: trunk is a column of the working-branch ledger.
    names = [ledger["name"] for ledger in split["active"] + split["dormant"]]
    assert len(names) == len(set(names))


def test_nearest_open_ledgers_lead_and_zero_ledgers_are_complete() -> None:
    rows = [
        row("large-moving", WORKING, 103, 106),
        row("large-flat", WORKING, 102, 102),
        row("completed", WORKING, 0, 4),
    ]
    rows.extend(row(f"ledger-{count}", WORKING, count, count) for count in (26, 22, 31, 7, 3, 1, 2))
    split = goal_loop_ledgers(rows, ["trunk"], focus=["completed"])
    assert [ledger["count"] for ledger in split["active"]] == [1, 2, 3, 7, 22, 26, 103]
    assert [ledger["count"] for ledger in split["completed"]] == [0]
    assert [ledger["count"] for ledger in split["dormant"]] == [31, 102]


def _track(rig: Rig, name: str, counts: list[int], ref: str = WORKING) -> None:

    definition = {
        "name": name,
        "path": f"tools/{name}.sinbin",
        "format": "text",
        "reader": "sinbin",
        "options": {},
        "kind": "debt",
        "done": "",
        "source": "",
    }
    store = rig.dispatch.watches
    # Sampled through to the ref's head as the forge has it, and backfilled: as a live ledger stands
    # between moves of its ref, so the sweep has nothing to fetch.
    head = rig.forgejo.branch_head(ref) or "f" * 40
    with store.db:
        store.q.track_ledger(
            watch_id="sv-netauth",
            ref=ref,
            name=name,
            definition=json.dumps(definition),
            reason="the goal's measure",
            at="2026-11-22T11:00:00+00:00",
        )
        for n, count in enumerate(counts):
            rows = [f"row {i}" for i in range(count)]
            store.q.insert_ledger_sample(
                watch_id="sv-netauth",
                ref=ref,
                name=name,
                sha=head if n == len(counts) - 1 else f"{n:x}" * 40,
                definition_digest=definition_digest(Ledger.from_json(definition)),
                sampled_at=f"2026-11-22T11:0{n}:00+00:00",
                present=1,
                count=count,
                digest=digest(rows),
                rows=json.dumps(rows),
            )
        store.q.mark_ledger_backfilled(watch_id="sv-netauth", ref=ref, name=name)


def test_a_prime_grades_its_turn_without_waking_itself_and_its_wakes_lead_with_its_focus(tmp_path: Path) -> None:
    rig = Rig(tmp_path)
    head = rig.start()
    rig.ask(head, "create_branch", branch=WORKING)
    rig.tick(5)
    _track(rig, "owners", [10, 7])
    _track(rig, "dormant", [5, 5])
    rig.ask(head, "spawn_task", title="Task", brief="b", base=WORKING)
    rig.tick(10)
    rig.settle(head)
    rig.tick(20)
    count = len(rig.runners.messages.get(head, []))
    with pytest.raises(ValueError, match="grade_turn: grade is not a valid grade"):
        rig.ask(head, "grade_turn", grade="great", summary="x")
    rig.ask(
        head,
        "grade_turn",
        grade="progress",
        summary="Retired three owners.",
        focus_ledgers=["owners"],
        focus_items=["walker-owner"],
    )
    rig.tick(30)
    rig.settle(head)
    rig.tick(40)
    assert len(rig.runners.messages.get(head, [])) == count  # grading is never news that wakes the prime
    rig.ask(head, "grade_turn", grade="progress", summary="x", focus_ledgers=["nope"])
    rig.ask(head, "create_branch", branch="arrdem/sv-netauth-other")
    rig.tick(50)
    rig.settle(head)
    rig.tick(60)
    told = rig.runners.messages[head][-1][1]
    present = told.split("What stands now:")[1]
    assert "Your last grade: progress: Retired three owners." in present
    assert present.index("- dormant: 5") < present.index("- owners: 7 (start 10, Δ -3)")
    assert "focus_ledgers names nope, which this prime does not track" in told


def _plan(rig: Rig, tmp_path: Path) -> None:
    lines = [
        ("head:sv-netauth", {"event": "queued", "item": "owner-claimed", "depends": [], "done": "Claimed work."}),
        ("mender-7", {"event": "claimed", "item": "owner-claimed"}),
        ("head:sv-netauth", {"event": "queued", "item": "owner-blocked", "depends": [], "done": "Blocked work."}),
        ("mender-8", {"event": "claimed", "item": "owner-blocked"}),
        (
            "mender-8",
            {
                "event": "blocked",
                "item": "owner-blocked",
                "blocker": "needs the director's call on #1601",
                "awaits": "owner",
            },
        ),
        *[
            (
                "head:sv-netauth",
                {"event": "queued", "item": f"ready-{n}", "depends": [], "lane": "native", "done": f"Ready work {n}."},
            )
            for n in range(7)
        ],
        ("head:sv-netauth", {"event": "queued", "item": "waits", "depends": ["owner-claimed"], "done": "Later."}),
        ("head:sv-netauth", {"event": "queued", "item": "landed", "depends": [], "done": "Done long ago."}),
        ("mender-1", {"event": "claimed", "item": "landed"}),
        ("mender-1", {"event": "integrated", "item": "landed", "sha": "a" * 40}),
        # The director slips an item in, though what it depends on is not done.
        (
            "director",
            {
                "event": "queued",
                "item": "director-slip",
                "depends": ["owner-blocked"],
                "done": "The director wants this.",
            },
        ),
        # Landed once, and reopened: the work on it is a start.
        ("head:sv-netauth", {"event": "queued", "item": "reopened", "depends": [], "done": "Again."}),
        ("mender-2", {"event": "claimed", "item": "reopened"}),
        ("mender-2", {"event": "checkpoint", "item": "reopened", "sha": "b" * 40}),
        ("head:sv-netauth", {"event": "integrated", "item": "reopened", "sha": "b" * 40}),
        ("head:sv-netauth", {"event": "queued", "item": "reopened", "depends": [], "done": "Again, properly."}),
    ]
    plan = tmp_path / "ledgers" / "sv-netauth" / "plan.jsonl"
    plan.parent.mkdir(parents=True, exist_ok=True)
    plan.write_text(
        "".join(
            json.dumps({"v": 1, "ts": f"2026-11-22T11:{n:02d}:00.000Z", "by": by, **line}) + "\n"
            for n, (by, line) in enumerate(lines)
        )
    )


def _history(rig: Rig, counts: dict[str, list[int]], ref: str = WORKING, kind: str = "debt") -> list[str]:
    """Debt ledgers measured at each first-parent commit of `ref`, oldest first, ending at its head as the
    forge has it: as the sampler leaves a ref it has walked."""

    store = rig.dispatch.watches
    length = len(next(iter(counts.values())))
    shas = [f"{n:x}" * 40 for n in range(length - 1)] + [rig.forgejo.branch_head(ref)]
    with store.db:
        for n, sha in enumerate(shas):
            store.q.record_ledger_commit(
                watch_id="sv-netauth",
                ref=ref,
                sha=sha,
                parent=shas[n - 1] if n else None,
                committed_at=f"2026-11-22T11:0{n}:00+00:00",
                subject=f"merge {n}",
            )
        store.q.set_ledger_ref_head(watch_id="sv-netauth", ref=ref, sha=shas[-1], at="2026-11-22T11:30:00+00:00")
        for name, series in counts.items():
            definition = {
                "name": name,
                "path": f"tools/{name}.sinbin",
                "format": "text",
                "reader": "sinbin",
                "options": {},
                "kind": kind,
                "done": "",
                "source": "",
            }
            store.q.track_ledger(
                watch_id="sv-netauth",
                ref=ref,
                name=name,
                definition=json.dumps(definition),
                reason="the goal's measure",
                at="2026-11-22T11:00:00+00:00",
            )
            for n, (sha, count) in enumerate(zip(shas, series)):
                rows = [f"row {i}" for i in range(count)]
                store.q.insert_ledger_sample(
                    watch_id="sv-netauth",
                    ref=ref,
                    name=name,
                    sha=sha,
                    definition_digest=definition_digest(Ledger.from_json(definition)),
                    sampled_at=f"2026-11-22T11:0{n}:00+00:00",
                    present=1,
                    count=count,
                    digest=digest(rows),
                    rows=json.dumps(rows),
                )
            store.q.mark_ledger_backfilled(watch_id="sv-netauth", ref=ref, name=name)
    return shas


def test_ledger_rows_follow_the_head_and_its_parent_when_backfill_is_newer(tmp_path: Path) -> None:
    rig = Rig(tmp_path)
    head = rig.start()
    rig.ask(head, "create_branch", branch=WORKING)
    rig.tick(5)
    shas = _history(rig, {"owners": [6, 5, 3, 2]})
    with rig.dispatch.db:
        rig.dispatch.db.execute(
            "UPDATE ledger_sample SET sampled_at = ? WHERE sha != ?",
            ("2026-11-22T11:30:00+00:00", shas[-1]),
        )
    rows = read_ledger_rows(rig.dispatch_path, "sv-netauth", WORKING, "owners")
    assert rows is not None
    assert (rows["sha"], rows["previous_sha"], rows["count"]) == (shas[-1], shas[-2], 2)
    assert rows["removed"] == {"row 2": 1} and rows["added"] == {}
    with rig.dispatch.db:
        rig.dispatch.db.execute("DELETE FROM ledger_ref_head")
    unanchored = read_ledger_rows(rig.dispatch_path, "sv-netauth", WORKING, "owners")
    assert unanchored is not None
    assert (unanchored["sha"], unanchored["previous_sha"]) == (shas[-2], shas[-3])


def test_merges_that_retire_no_burndown_row_are_counted(tmp_path: Path) -> None:
    rig = Rig(tmp_path)
    head = rig.start()
    rig.ask(head, "create_branch", branch=WORKING)
    rig.tick(5)
    shas = _history(rig, {"owners": [10, 7, 7, 7, 7], "readers": [4, 4, 4, 4, 4]})
    tracking = LedgerTracking(rig.dispatch.watches, None, None)
    assert tracking.zero_delta_merges("sv-netauth", WORKING) == shas[:0:-1][:3]
    assert tracking.zero_delta_merges("sv-netauth", "trunk") == []


def test_every_tracked_ledger_is_a_burndown_and_an_untracked_one_leaves_the_chart(tmp_path: Path) -> None:
    """A tracked ledger is a list of rows driven toward zero, whatever kind an older definition named; one
    the prime stops tracking stops being drawn, so it cannot stretch the chart past its start."""

    assert Ledger.from_json({"name": "x", "path": "p", "format": "text", "reader": "sinbin"}).kind == "debt"
    rig = Rig(tmp_path)
    head = rig.start()
    rig.ask(head, "create_branch", branch=WORKING)
    rig.tick(5)
    _history(rig, {"owners": [10, 7], "grows": [12, 19]})
    _history(rig, {"legacy": [5, 5]}, kind="additive")
    store = rig.dispatch.watches
    with store.db:
        store.q.untrack_ledger(
            watch_id="sv-netauth", ref=WORKING, name="grows", reason="not in this goal", at="2026-11-22T12:00:00+00:00"
        )
    tracking = LedgerTracking(store, None, None)
    assert sorted(series["name"] for series in tracking.burndown("sv-netauth", WORKING)["series"]) == [
        "legacy",
        "owners",
    ]
    assert sorted(tracking.debt_rows("sv-netauth", {WORKING})) == ["legacy", "owners"]


def test_any_storm_reads_a_storms_burndown_and_searches_its_plan(tmp_path: Path) -> None:
    """firestorm_look ledgers: a storm's tracked burndown ledgers with their hotspots, and its plan's open items
    ranked by actionability, filtered by status and by words in any field, for any agent to read."""

    rig = Rig(tmp_path)
    head = rig.start()
    rig.ask(head, "create_branch", branch=WORKING)
    rig.tick(5)
    _history(rig, {"owners": [10, 7]})
    _plan(rig, tmp_path)

    def look(**arguments):
        return look_ledgers(
            driver_path=rig.dispatch_path, instance_root=tmp_path, job_id="sv-netauth", trusted_ref="trunk", **arguments
        )

    seen = look()
    [owners] = seen["ledgers"]["active"]
    assert (owners["name"], owners["count"], owners["baseline"], owners["delta"]) == ("owners", 7, 10, -3)
    assert owners["hotspots"] and "rows" not in owners
    items = seen["plan"]["items"]
    assert "landed" not in [item["id"] for item in items] and seen["plan"]["integrated"] == 1
    assert [item["score"] for item in items] == sorted((item["score"] for item in items), reverse=True)
    assert [item["id"] for item in look(query="READY work 3")["plan"]["items"]] == ["ready-3"]
    assert [item["id"] for item in look(status="blocked")["plan"]["items"]] == ["owner-blocked"]
    assert [item["id"] for item in look(query="director's call")["plan"]["items"]] == ["owner-blocked"]
    limited = look(limit=2)["plan"]
    assert len(limited["items"]) == 2 and limited["more"] == len(items) - 2
    [owners] = look(include_rows=True)["ledgers"]["active"]
    assert owners["rows"] == [f"row {n}" for n in range(7)]


def test_create_then_send_cannot_bypass_recipient_before_first_bind(tmp_path: Path):
    rig = Rig(tmp_path, apex=True)
    _apply_bundle(rig.runners.root, tmp_path, "deny-mailbox")
    stormfile = tmp_path / "stormfile-deny-mailbox" / "Stormfile"
    stormfile.write_text(stormfile.read_text().replace('name = "prime",', 'name = "prime", accepts = [],'))
    install(
        build_stormfile(stormfile),
        rig.runners.root,
        environ={"FIRESTORM_AUTHOR_TOKEN": "a", "FIRESTORM_REVIEWER_TOKEN": "r", "FIRESTORM_MIDDEN_TOKEN": "m"},
        read_1password=lambda _: True,
    )
    head = rig.start()
    rig.ask(head, "create_storm", name="denied", title="Denied actor", goal="Do work.", template="cl-prime")
    rig.ask(head, "send_storm_message", job="sv-denied", message="Do not deliver this.")
    rig.tick(10)
    assert rig.web.job("sv-denied")
    assert json.loads(rig.dispatch.watches.mailbox.policy("sv-denied")["accepts"]) == []
    assert not rig.dispatch.watches.mailbox.messages()
    rig.settle(head)
    rig.tick(20)
    assert "undeclared directed edge" in rig.told(head)
    recipient = rig.make("sv-denied")
    rig.tick(30, service=recipient)
    assert not rig.dispatch.watches.mailbox.messages()


def test_a_prime_steers_another_storm_in_its_project_without_restarting_it(tmp_path: Path) -> None:
    """Across storms a prime tells another's prime something, restates its subgoals, prunes and extends its plan
    (superseding what the new item absorbs), and starts a new storm; never its own storm this way."""

    rig = Rig(tmp_path, apex=True)
    _apply_bundle(rig.runners.root, tmp_path, "goal_loop_bundle")
    head = rig.start()
    commands.create_supervisor(rig.web, name="other", title="Other", goal="Other goal.", project=rig.web.projects()[0])
    commands.set_job_subgoals(rig.web, "sv-other", ["First.", "Second."], note="test")
    plan = tmp_path / "ledgers" / "sv-other" / "plan.jsonl"
    plan.parent.mkdir(parents=True, exist_ok=True)
    plan.write_text(
        "".join(
            json.dumps(
                {
                    "v": 1,
                    "ts": "2026-11-22T11:00:00.000Z",
                    "by": "head:sv-other",
                    "event": "queued",
                    "item": item,
                    "depends": [],
                    "done": f"{item}.",
                }
            )
            + "\n"
            for item in ("a", "b")
        )
    )
    rig.ask(head, "send_storm_message", job="sv-other", message="Rebase onto my branch.")
    rig.ask(head, "steer_subgoals", job="sv-other", remove=1, add="Third.")
    rig.ask(head, "discard_plan_items", job="sv-other", items=["a"], reason="obsolete")
    rig.ask(head, "queue_plan_item", job="sv-other", item="c", done="C.", supersedes=["b"])
    rig.ask(head, "create_storm", name="fresh", title="Fresh", goal="Fresh goal.", subgoals=["One."])
    rig.ask(head, "send_storm_message", job="sv-netauth", message="Me.")
    rig.tick(10)
    rig.settle(head)
    rig.tick(20)
    told = rig.told(head)
    [message] = rig.dispatch.watches.mailbox.messages()
    assert (message["from_actor"], message["to_actor"], message["state"]) == ("sv-netauth", "sv-other", "queued")
    assert json.loads(message["payload_json"])["message"] == "sv-netauth: Rebase onto my branch."
    assert not Records(rig.dispatch.watches).events("sv-other")
    assert commands.job_subgoals(rig.web, "sv-other") == ["Second.", "Third."]
    states = {item["id"]: item for item in packaged_tracker(plan).state()["items"]}
    assert (states["a"]["status"], states["b"]["status"], states["c"]["status"]) == ("discarded", "discarded", "ready")
    assert states["b"]["discarded"]["superseded_by"] == "c"
    assert rig.web.job("sv-fresh") and commands.job_subgoals(rig.web, "sv-fresh") == ["One."]
    assert "refused: that is your own storm" in told


def test_only_the_directors_apex_session_crosses_into_another_storm(tmp_path: Path) -> None:
    """A prime keeps to its own storm: acting on another one, creating one or starting a prime under it is the
    director's apex session's alone. A prime still asks for a review, a structured request."""
    rig = Rig(tmp_path)
    head = rig.start()
    commands.create_supervisor(rig.web, name="other", title="Other", goal="Other goal.", project=rig.web.projects()[0])
    for action, payload in (
        ("send_storm_message", {"job": "sv-other", "message": "hi"}),
        ("steer_subgoals", {"job": "sv-other", "add": "More."}),
        ("discard_plan_items", {"job": "sv-other", "items": ["a"], "reason": "r"}),
        ("queue_plan_item", {"job": "sv-other", "item": "a", "done": "A."}),
        ("steer_goal", {"job": "sv-other", "goal": "g", "reason": "r"}),
        ("pause_storm", {"job": "sv-other"}),
        ("cancel_storm", {"job": "sv-other", "reason": "r"}),
        ("create_storm", {"name": "fresh", "title": "Fresh", "goal": "g"}),
        ("spawn_prime", {"name": "child", "title": "Child", "goal": "g"}),
    ):
        with pytest.raises(ValueError, match="the director's apex session's"):
            rig.ask(head, action, **payload)
    rig.ask(head, "request_review", pr=1401)  # structured requests stay open to every prime
    # The console's summit is the director's apex session.
    made = commands.create_agent(rig.web, task="Survey the walker owners.", mode="summit")
    assert commands.job_settings(rig.web, made["job_id"]).apex
    assert not commands.job_settings(
        rig.web, commands.create_agent(rig.web, task="Drive it.", mode="prime")["job_id"]
    ).apex


@pytest.mark.parametrize("journal_name", ["events.jsonl", "lifecycle.jsonl"])
def test_pipeline_telemetry_accounts_for_waits_and_uses_task_time_once(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    journal_name: str,
) -> None:

    rig = Rig(tmp_path)
    rig.start()
    seed_review_job(rig.web)
    records, watch = rig.service.work.records, rig.dispatch.watches
    job, reviewer, pr = "sv-netauth", "cl-review", 100

    def at(seconds: int):
        return NOW + timedelta(seconds=seconds)

    task = records.add_task(job, title="Move state", brief="Move owned state.", base=WORKING, now=at(0))
    common = dict(graph_revision=1, actor_profile_revision=1, actor={}, prompt="fixture")
    queue = {
        "job": job,
        "key": f"span:{task}",
        "class": "new",
        "role": "mender",
        "compute": 1,
        "reason": "ready",
        "held": "no free slot",
        "waiting_since": at(0).isoformat(),
    }
    policy = dict(policy_revision=1, fault=None, slots=1, compute=1, slots_used=1, compute_used=1)
    record_queue(watch, {**policy, "at": at(0).isoformat()}, [queue])
    record_queue(watch, {**policy, "at": at(10).isoformat()}, [])
    watch.mends.start_case(
        activation_id="mender-1",
        watch_id=job,
        span=task,
        label="Move state",
        branch="task",
        trunk_sha="a" * 40,
        attempt=1,
        slot=0,
        now=at(10),
        **common,
    )
    rig.web.register_activation(
        activation_id="mender-1",
        job_id=job,
        role="mender",
        task_ref=f"span:{task}",
        tasking="Move state",
    )
    host = RunnerHost(
        activation_id="mender-1",
        cwd=tmp_path,
        session_dir=tmp_path / "session",
        journal_path=tmp_path / journal_name,
        control_socket=tmp_path / "control.sock",
        events_socket=tmp_path / "events.sock",
    )
    for kind, seconds, call_id, command in (
        ("tool_execution_start", 11, "inspect", "git status"),
        ("tool_execution_end", 16, "inspect", ""),
        ("tool_execution_start", 20, "verify", "bazel test --build_tag_filters=-standalone-concept-bake //..."),
        ("tool_execution_end", 32, "verify", ""),
    ):
        monkeypatch.setattr(host.journal, "_timestamp", lambda seconds=seconds: at(seconds).isoformat())
        asyncio.run(
            host._on_pi_event(
                {
                    "type": kind,
                    "toolCallId": call_id,
                    "toolName": "bash",
                    **({"args": {"command": command}} if command else {}),
                }
            )
        )
    for event in host.journal.read_after(0):
        if journal_name == "lifecycle.jsonl" and event["type"] == "tool_execution_start":
            assert event["is_test_command"] == (event["toolCallId"] == "verify")
            assert "args" not in event and "input" not in event
        rig.web.append_runner_event("mender-1", event)
    watch.mends.finish_case("mender-1", "opened", pr=pr, now=at(40))
    records.set_task_pr(job, task, pr)

    head = "b" * 40
    watch.observe_head(reviewer, pr, head, at(40))
    obs = dict(pr=pr, title="Move state", head_sha=head, reason="fixture")
    watch.replace_observations(reviewer, [{**obs, "turn": "settling"}], at(40))
    watch.replace_observations(reviewer, [{**obs, "turn": "reviewer"}], at(44))
    watch.start_case(
        activation_id="review-1",
        watch_id=reviewer,
        pr=pr,
        head_sha=head,
        base_ref=WORKING,
        base_sha="a" * 40,
        attempt=1,
        slot=0,
        now=at(50),
        **common,
    )
    watch.finish_case("review-1", "posted", verdict="approve", now=at(60))
    watch.replace_observations(reviewer, [], at(60))
    watch.record_pipeline_wait(job, f"pr:{pr}", "ci_tail_wait", at(60))
    watch.record_pipeline_wait(job, f"pr:{pr}", "merge_wait", at(75))
    watch.record_pipeline_wait(job, f"pr:{pr}", None, at(85))
    records.close_task(job, task, "merged", "merged", at(85))
    records.add_task(job, title="Open task", brief="Follow through.", base=WORKING, now=at(80))

    telemetry = read_telemetry(rig.dispatch_path, rig.web, job, now=at(100))
    [merged] = [row for row in telemetry["tasks"] if row["state"] == "merged"]
    expected = {
        "lead_time_s": 85,
        "queue_wait_s": 10,
        "mend_active_s": 30,
        "mend_code_s": 18,
        "mend_test_s": 12,
        "settle_wait_s": 4,
        "review_wait_s": 6,
        "review_active_s": 10,
        "review_runs": 1,
        "ci_tail_wait_s": 15,
        "rebase_churn_s": 0,
        "rebase_count": 0,
        "merge_wait_s": 10,
        "unattributed_s": 0,
    }
    assert {key: merged[key] for key in expected} == expected
    [opened] = [row for row in telemetry["tasks"] if row["state"] == "open"]
    assert opened["lead_time_s"] == opened["unattributed_s"] == 20
    summary = telemetry["summary"]
    assert summary["lead_time_p50_s"] == summary["lead_time_p90_s"] == 85
    assert (summary["open_tasks"], summary["merged_tasks"], summary["reviews_per_pr"]) == (1, 1, 1)
    assert (summary["active_pct"], summary["wait_pct"], summary["unattributed_pct"]) == (38.1, 42.9, 19.0)
    assert summary["mend_test_pct"] == 40

    with watch.db:
        watch.q.insert_efficacy_sample(
            watch_id=job, at=at(100).isoformat(), card="{}", starved_since=None, alarm_key="", woke=0
        )
    runtime = SimpleNamespace(driver_path=rig.dispatch_path, store=rig.web)
    monkeypatch.setattr(app_module, "runtime", runtime, raising=False)
    with TestClient(Starlette(routes=app_module.app.routes)) as client:
        response = client.get(f"/api/jobs/{job}/telemetry")
        assert response.status_code == 200 and response.json()["summary"]["lead_time_p50_s"] == 85
        assert client.get(f"/api/jobs/{reviewer}/telemetry").status_code == 404
        efficacy = client.get(f"/api/jobs/{job}/efficacy")
        assert efficacy.status_code == 200 and efficacy.json()["telemetry"]["lead_time_p50_s"] == 85
    look = build_lookout(lambda: runtime)
    seen = asyncio.run(look._tool_manager.call_tool("watch", {"watch_id": job}))
    assert seen["watch"]["telemetry"]["reviews_per_pr"] == 1
