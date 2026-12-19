"""A prime's objective, its numbered subgoals and the self-grading rubric close every wake, where its
attention is; the director restates either from the console, and a restated subgoal list is told as
superseding the old one without ending the prime's session."""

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


def test_every_wake_ends_with_the_objective_its_subgoals_and_the_rubric(tmp_path: Path) -> None:
    rig = Rig(tmp_path)
    with_subgoals(
        rig, ["Merge partial migrations into the working branch.", "A green CI status is the only merge test."]
    )
    head = rig.start()
    _opened(rig, head)
    woken = rig.runners.messages[head][-1][1]
    tail = woken.split("What stands now:")[1]
    assert f"<objective>\n{GOAL}\n</objective>" in tail
    assert (
        "<subgoals>\n1. Merge partial migrations into the working branch.\n"
        "2. A green CI status is the only merge test.\n</subgoals>"
    ) in tail
    for check in ("Continuation:", "Progress:", "Fidelity:", "Blocked:"):
        assert check in tail.split("</subgoals>")[1]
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
    assert "<subgoals>\n1. Do not invent new tests.\n</subgoals>" in notice
    assert head not in rig.runners.stopped  # the same session: only a restated objective re-drives
    # Told once: the next wake carries them without the notice.
    rig.service.work.records.event("sv-netauth", "Director follow-up", NOW)
    rig.settle(head)
    rig.tick(330)
    [(_, follow_up)] = rig.runners.messages[head][before_restatement + 1 :]
    assert "Director follow-up" in follow_up
    assert "The subgoals below supersede" not in follow_up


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
