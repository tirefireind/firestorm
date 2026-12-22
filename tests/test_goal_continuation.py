"""Ordinary prime wakes are short; an authoritative snapshot follows a restatement or compaction."""

from __future__ import annotations

import asyncio
from pathlib import Path

from starlette.applications import Starlette
from starlette.requests import Request
from starlette.routing import Route
from starlette.testclient import TestClient
from test_supervise import GOAL, NOW, Rig, _opened

from firestorm import app as app_module
from firestorm.watch import commands


def with_subgoals(rig: Rig, subgoals: list[str]) -> None:
    cfg = rig.web.storm_configuration("sv-netauth")
    rig.web.revise_storm_configuration(
        "sv-netauth",
        expected_revision=cfg["revision"],
        options={**cfg["options"], "subgoals": subgoals},
        note="Subgoals",
    )


def test_initial_prompt_carries_objective_and_ordinary_wakes_stay_delta_only(tmp_path: Path) -> None:
    rig = Rig(tmp_path)
    with_subgoals(
        rig, ["Merge partial migrations into the working branch.", "A green CI status is the only merge test."]
    )
    head = rig.start()
    opening = rig.runners.prompts[head]
    assert f"<objective>\n{GOAL}\n</objective>" in opening
    assert (
        "<subgoals>\n1. Merge partial migrations into the working branch.\n"
        "2. A green CI status is the only merge test.\n</subgoals>"
    ) in opening
    for check in ("Continuation & Fidelity:", "Progress vs. Verified wait:", "Blocked & Hygiene:"):
        assert check in opening.split("</subgoals>")[1]

    # Ordinary wakes carry only the delta, live state, and a 1-line grade_turn reminder.
    _opened(rig, head)
    woken = rig.runners.messages[head][-1][1]
    tail = woken.split("What stands now:")[1]
    assert "<objective>" not in tail
    assert "<subgoals>" not in tail
    assert "Close this turn with `grade_turn {grade, summary, focus_ledgers?, focus_items?}`." in tail
    assert "The subgoals below supersede" not in woken


def test_restated_subgoals_are_told_as_superseding_without_ending_the_session(tmp_path: Path) -> None:
    rig = Rig(tmp_path)
    head = rig.start()
    _opened(rig, head)
    assert "<subgoals>" not in rig.runners.messages[head][-1][1]
    assert commands.job_subgoals(rig.web, "sv-netauth") == []
    before_restatement = len(rig.runners.messages[head])
    assert commands.set_job_subgoals(rig.web, "sv-netauth", ["Do not invent new tests."], note="director")
    assert commands.job_subgoals(rig.web, "sv-netauth") == ["Do not invent new tests."]
    rig.settle(head)
    rig.tick(310)
    [(_, notice)] = rig.runners.messages[head][before_restatement:]
    assert "The subgoals below supersede any earlier ones" in notice
    assert f"<objective>\n{GOAL}\n</objective>" in notice
    assert "<subgoals>\n1. Do not invent new tests.\n</subgoals>" in notice
    assert head not in rig.runners.stopped  # the same session: only a restated objective re-drives
    # Told once: the next ordinary wake returns to delta-only without repeating objective or subgoals.
    rig.service.work.records.event("sv-netauth", "Director follow-up", NOW)
    rig.settle(head)
    rig.tick(330)
    [(_, follow_up)] = rig.runners.messages[head][before_restatement + 1 :]
    assert "Director follow-up" in follow_up
    assert "The subgoals below supersede" not in follow_up
    assert "<objective>" not in follow_up
    assert "<subgoals>" not in follow_up


def test_resident_prime_hears_subgoal_edit_after_dispatcher_restart(tmp_path: Path) -> None:
    rig = Rig(tmp_path)
    with_subgoals(rig, ["An old constraint."])
    head = rig.start()
    _opened(rig, head)
    count = len(rig.runners.messages[head])
    rig.service.work.records.event("sv-netauth", "An implementer finished", NOW)
    rig.service = rig.make("sv-netauth")
    assert commands.set_job_subgoals(rig.web, "sv-netauth", [], note="Remove the old constraint")
    rig.settle(head)
    rig.tick(310)

    [(_, wake)] = rig.runners.messages[head][count:]
    assert "The subgoals below supersede any earlier ones" in wake
    assert f"<objective>\n{GOAL}\n</objective>" in wake
    assert "<subgoals>\nNone.\n</subgoals>" in wake
    assert "An old constraint." not in wake
    assert head not in rig.runners.stopped

    rig.service.work.records.event("sv-netauth", "Next ordinary wake", NOW)
    rig.settle(head)
    rig.tick(330)
    assert "<objective>" not in rig.runners.messages[head][-1][1]


def test_wake_retries_with_full_context_when_compaction_finishes_during_admission(tmp_path: Path, monkeypatch) -> None:
    rig = Rig(tmp_path)
    with_subgoals(rig, ["Keep wakes compact."])
    head = rig.start()
    _opened(rig, head)
    count = len(rig.runners.messages[head])
    client = type(rig.runners.messenger(head))
    send_notice = client.send_notice
    attempts = []

    async def finish_compaction_then_admit(
        self, command, message, *, expected_compaction_sequence=None, compaction_context=None
    ):
        attempts.append((command, message, expected_compaction_sequence, compaction_context))
        if len(attempts) == 1:
            # The runner has finished compacting, but web transcript ingestion has not caught up.
            rig.runners.summaries[head]["last_compaction_sequence"] = rig.web.console_session(head)["runner_cursor"] + 1
        return await send_notice(
            self,
            command,
            message,
            expected_compaction_sequence=expected_compaction_sequence,
            compaction_context=compaction_context,
        )

    monkeypatch.setattr(client, "send_notice", finish_compaction_then_admit)
    rig.service.work.records.event("sv-netauth", "An implementer finished", NOW)
    rig.settle(head)
    rig.tick(310)
    [(command, stale, cursor, fallback)] = attempts
    assert cursor == 0 and "<objective>" not in stale
    assert f"<objective>\n{GOAL}\n</objective>" in fallback
    assert "<subgoals>\n1. Keep wakes compact.\n</subgoals>" in fallback
    assert len(rig.runners.messages[head]) == count

    rig.tick(330)
    [(retried, wake)] = rig.runners.messages[head][count:]
    assert retried == command
    assert attempts[1][-1] is None
    assert "An implementer finished" in wake
    assert "Context compacted:" in wake
    assert f"<objective>\n{GOAL}\n</objective>" in wake
    assert "<subgoals>\n1. Keep wakes compact.\n</subgoals>" in wake

    rig.service.work.records.event("sv-netauth", "Next ordinary wake", NOW)
    rig.settle(head)
    rig.tick(350)
    next_wake = rig.runners.messages[head][-1][1]
    assert "Next ordinary wake" in next_wake
    assert "Context compacted:" not in next_wake
    assert "<objective>" not in next_wake


def test_legacy_resident_runner_still_gets_full_objective_without_a_fence(tmp_path: Path) -> None:
    rig = Rig(tmp_path)
    with_subgoals(rig, ["Keep the resident runner working."])
    head = rig.start()
    del rig.runners.summaries[head]["last_compaction_sequence"]
    _opened(rig, head)

    _, wake = rig.runners.messages[head][-1]
    assert f"<objective>\n{GOAL}\n</objective>" in wake
    assert "<subgoals>\n1. Keep the resident runner working.\n</subgoals>" in wake


def test_the_console_restates_a_primes_goal_and_subgoals(tmp_path: Path, monkeypatch) -> None:
    monkeypatch.setenv("FIRESTORM_STATE", str(tmp_path / "state.sqlite3"))
    runtime = app_module.Runtime()
    monkeypatch.setattr(app_module, "runtime", runtime, raising=False)
    commands.create_supervisor(
        runtime.store,
        name="goals",
        title="Goals",
        goal="The first goal.",
        project={"name": "o/r", "forge": "https://forge", "clone": "ssh://forge/o/r.git", "trusted_ref": "trunk"},
    )
    client = TestClient(
        Starlette(
            routes=[
                route
                for route in app_module.app.routes
                if isinstance(route, Route) and route.path in ("/api/jobs/{job_id}/goal", "/api/jobs/{job_id}/subgoals")
            ]
        )
    )
    try:
        added = client.post("/api/jobs/sv-goals/subgoals", json={"add": "Merge partial migrations."})
        assert added.status_code == 200 and added.json()["subgoals"] == ["Merge partial migrations."]
        client.post("/api/jobs/sv-goals/subgoals", json={"add": "CI green is the only merge test."})
        assert client.post("/api/jobs/sv-goals/subgoals", json={"list": True}).json()["subgoals"] == [
            "Merge partial migrations.",
            "CI green is the only merge test.",
        ]
        removed = client.post("/api/jobs/sv-goals/subgoals", json={"remove": 1})
        assert removed.json()["subgoals"] == ["CI green is the only merge test."]
        assert client.post("/api/jobs/sv-goals/subgoals", json={"clear": True}).json()["subgoals"] == []
        assert client.post("/api/jobs/sv-goals/subgoals", json={"remove": 4}).status_code == 409
        restated = client.post("/api/jobs/sv-goals/goal", json={"goal": "The second goal."})
        assert restated.status_code == 200 and commands.job_goal(runtime.store, "sv-goals") == "The second goal."
        assert client.post("/api/jobs/sv-goals/goal", json={"goal": " "}).status_code == 409
        # A prime's conversation offers both in its composer.
        runtime.store.register_activation(
            activation_id="sv-head-1", job_id="sv-goals", role="supervisor", task_ref="goal:sv-goals", tasking="Goals"
        )
        runtime.store.db.commit()
        page = asyncio.run(
            app_module.session_view(
                Request(
                    {
                        "type": "http",
                        "method": "GET",
                        "scheme": "http",
                        "path": "/sessions/sv-head-1",
                        "query_string": b"embed=1",
                        "headers": [],
                        "path_params": {"session_id": "sv-head-1"},
                    }
                )
            )
        ).body.decode()
        assert 'data-slash-url="/api/commands?session_id=sv-head-1"' in page
        assert 'src="/app/slash_complete.js?v=' in page
    finally:
        runtime.store.db.close()
