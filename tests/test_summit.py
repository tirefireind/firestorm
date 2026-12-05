"""A summit: a prime with no minions attached, the director's partner for surveying and planning. It
waits quietly for the director instead of being told to dispatch work it cannot, steers other primes'
goals and plans, and is promoted in place by attaching its minions."""

from __future__ import annotations

import asyncio
import json
from pathlib import Path

from starlette.testclient import TestClient

from test_supervise import Rig

from firestorm import app as app_module
from firestorm.watch import commands
from firestorm.workflow import packaged_chart


def summit(rig: Rig) -> str:
    graph = rig.web.graph_bundle("sv-netauth")
    rig.web.add_graph_bundle(
        "sv-netauth",
        expected_revision=graph["revision"],
        persona_refs=graph["persona_refs"],
        source=graph["source"].replace("    follow_up =", "    minions = [],\n    follow_up =", 1),
        note="A summit",
    )
    return rig.start()


def test_a_summit_waits_quietly_for_the_director_until_it_is_promoted(tmp_path: Path) -> None:
    rig = Rig(tmp_path)
    head = summit(rig)
    rig.settle(head)
    rig.tick(10)
    rig.tick(20)
    assert "Nothing of yours is in flight" not in rig.told(head)
    # Promoted in place: with an implementer attached, an idle prime is told to dispatch again.
    rig.ask(head, "attach_minion", minion="mend")
    rig.tick(30)
    rig.settle(head)
    rig.tick(40)
    rig.settle(head)
    rig.tick(50)
    assert "attached the mend minion" in rig.told(head) and "Nothing of yours is in flight" in rig.told(head)


def test_a_prime_steers_another_primes_goal_and_plan_but_never_its_own_goal(tmp_path: Path) -> None:
    rig = Rig(tmp_path, apex=True)
    head = summit(rig)
    commands.create_supervisor(rig.web, name="other", title="Other", goal="The old goal.")
    rig.ask(head, "steer_goal", job="sv-other", goal="Retire the walker owners first.", reason="survey found it")
    rig.ask(head, "steer_goal", job="sv-netauth", goal="Something easier.", reason="tired")
    rig.ask(
        head,
        "queue_plan_item",
        job="sv-other",
        item="walker-owner",
        done="WalkerOwner leaves Godot.",
        depends=["survey"],
        note="From the summit's survey.",
    )
    rig.tick(10)
    rig.settle(head)
    rig.tick(20)
    told = rig.told(head)
    assert commands.job_goal(rig.web, "sv-other") == "Retire the walker owners first."
    assert "restated sv-other's goal: its prime starts again on a fresh session with it" in told
    assert "refused: a prime does not restate its own goal; the director does" in told
    assert commands.job_goal(rig.web, "sv-netauth") != "Something easier."
    queued = json.loads((tmp_path / "ledgers" / "sv-other" / "plan.jsonl").read_text().splitlines()[-1])
    assert {key: queued[key] for key in ("event", "item", "done", "depends", "by")} == {
        "event": "queued",
        "item": "walker-owner",
        "done": "WalkerOwner leaves Godot.",
        "depends": ["survey"],
        "by": "head:sv-netauth",
    }
    assert "queued walker-owner on sv-other's plan" in told


def test_apex_drives_conversations_and_answers_worker_consultations(tmp_path: Path) -> None:
    rig = Rig(tmp_path)
    apex = commands.create_agent(rig.web, task="Survey the work.", mode="summit")
    service = rig.make(apex["job_id"])
    rig.tick(0, service=service)
    [head] = [launch["activation_id"] for launch in rig.runners.launched if launch["role"] == "supervisor"]
    rig.ask(head, "steer_subgoals", job="sv-netauth", subgoals=["Preserve existing shader descriptors."])
    rig.ask(head, "start_conversation", mode="implementer", task="Inspect shader cache layout.")
    rig.tick(10, service=service)
    rig.settle(head)
    rig.tick(20, service=service)
    assert commands.job_subgoals(rig.web, "sv-netauth") == ["Preserve existing shader descriptors."]
    [conversation] = [entry for entry in rig.web.conversations() if entry["mode"] == "implementer"]
    conv_job = conversation["job_id"]
    rig.web.register_activation(
        activation_id="impl-1", job_id=conv_job, role="implementer", task_ref=f"goal:{conv_job}", tasking="Inspect"
    )
    rig.ask(head, "send_storm_message", job=conversation["id"], message="Check pipeline descriptors too.")
    rig.tick(30, service=service)
    assert "Check pipeline descriptors too." in rig.web.pending_session_messages("impl-1")[0].message

    runtime = app_module.Runtime.__new__(app_module.Runtime)
    runtime.store = rig.web
    runtime.driver_path = rig.dispatch_path
    runtime.runner_root = None
    runtime.owner_question_ttl = 3600
    runtime.chart = app_module.StateChart("charts/consultation.star")
    runtime.chart.load()
    cid = asyncio.run(
        runtime.question(
            conv_job,
            "Descriptor layout",
            "Should cache keys include pipeline flags?",
            session_id="impl-1",
            details={
                "decision_needed": "Include pipeline flags in cache key?",
                "understanding": "Avoids stale shader reuse.",
                "unresolved_reason": "Changes binary cache format.",
                "options": [
                    {"id": "include", "label": "Include flags", "consequence": "Cold cache once.", "recommended": True},
                    {"id": "skip", "label": "Keep format", "consequence": "Manual invalidation."},
                ],
            },
        )
    )
    assert rig.web.list_consultations(job_id=conv_job)[0]["id"] == cid
    rig.ask(
        head,
        "answer_consultation",
        job=conversation["id"],
        consultation_id=cid,
        expected_revision=1,
        option_id="include",
    )
    rig.ask(head, "close_conversation", job=conversation["id"])
    rig.tick(40, service=service)
    assert rig.web.consultation_detail(cid)["state"] == "applied"
    assert rig.web.job(conv_job)["state"] == "done"


def test_loose_apex_discovers_and_acts_on_storm_ids_across_projects(tmp_path: Path, monkeypatch) -> None:
    rig = Rig(tmp_path)
    other = {
        **commands.packaged_project(),
        "name": "infra/platform",
        "forge": "https://other.invalid",
        "clone": "ssh://other.invalid/infra/platform.git",
    }
    target = "infra_rollout"
    source = commands.supervisor_source(
        packaged_chart("supervise"), job_id=target, title="Infra rollout", goal="Prepare the rollout.", project=other
    )
    rig.web.register_storm(target, "Infra rollout", "goal:infra/platform", source)
    review = rig.web.create_source_job("review")["job_id"]
    rig.web.register_activation(
        activation_id="reviewer", job_id=review, role="critic", task_ref="pr:17", tasking="Review PR 17"
    )
    apex = commands.create_agent(rig.web, task="Find all storms.", mode="summit")
    service = rig.make(apex["job_id"])
    rig.tick(0, service=service)
    [launch] = rig.runners.launched
    head = launch["activation_id"]

    runtime = app_module.Runtime.__new__(app_module.Runtime)
    runtime.store = rig.web
    runtime.driver_path = rig.dispatch_path
    runtime.runner_root = tmp_path / "bridge"
    token_path = runtime.runner_root / head / "activation.token"
    token_path.parent.mkdir(parents=True)
    token_path.write_text("test-apex-token")
    monkeypatch.setattr(app_module, "runtime", runtime, raising=False)
    client = TestClient(app_module.app, headers={"Authorization": "Bearer test-apex-token"})

    def look(what, **arguments):
        response = client.post("/api/agent/look", json={"activation_id": head, "what": what, "arguments": arguments})
        assert response.status_code == 200, response.text
        return response.json()["result"]

    def act(action, **arguments):
        response = client.post(
            "/api/agent/supervise",
            json={"activation_id": head, "idempotency_key": f"apex:{action}", "action": action, **arguments},
        )
        assert response.status_code == 200, response.text

    jobs = {row["id"]: row for row in look("overview")["jobs"]}
    assert set(jobs) == {"sv-netauth", target, review}
    assert {row["project"] for row in jobs.values()} == {"infra/platform", "contact-light/source"}
    assert (jobs[target]["project"], jobs[target]["project_forge"]) == (other["name"], other["forge"])
    assert look("storm", job_id=target)["goal"] == "Prepare the rollout."
    assert look("storm", job_id=review)["project"] == "contact-light/source"

    act("steer_goal", job=target, goal="Roll out after the canary.", reason="Canary first.")
    act("pause_storm", job=review, reason="Check the pending backlog.")
    act("send_storm_message", job=review, message="Check the middleware change.")
    rig.tick(10, service=service)
    assert look("storm", job_id=target)["goal"] == "Roll out after the canary."
    assert look("storm", job_id=review)["state"] == "paused"
    [message] = rig.web.pending_session_messages("reviewer")
    assert message.message.endswith("Check the middleware change.")
