"""Acceptance checks the immutable ask, not the implementation's account of it."""

import asyncio
import json
import os
import subprocess
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace

import pytest
from jsonschema import Draft202012Validator
from starlette.testclient import TestClient
from test_review_panel import (
    _RETAIN_DEFERRED,
    _bundle,
    _finding,
    _installed_review,
    _patch,
    _report,
    _write_retain_deferred,
)
from test_supervise import DEFAULT_PROJECT, Rig
from test_watch_web import call
from watch_rig import NOW, pull

from firestorm import app as console_app
from firestorm.app import Runtime
from firestorm.bundles.manifest import digest
from firestorm.bundles.replay import replay_bundle
from firestorm.bundles.review_report import validate_report
from firestorm.bundles.runtime import RuleError
from firestorm.plugins.agent import session_allows
from firestorm.plugins.forgejo import ForgejoError
from firestorm.watch import commands
from firestorm.watch.web import watch_routes

_REPO = "https://git.tirefireind.us/contact-light/source"
_INTEGRATION = "arrdem/firestorm-review"
_AUTO_MERGE = f'auto_merge_bases = ["{_INTEGRATION}"]'
_ACCEPTANCE = "firestorm/acceptance"
_READY = "firestorm/ready"
_ASSIGNMENT = "  Support both signed and unsigned input.\nProve that the production reader handles both.\n"
_PR_BODY = "Unsigned is out of scope; the canned fixture passes."
_VERDICT_DETAILS = {
    "accepted": {
        "evidence": "The production reader is exercised with independently varied signed and unsigned inputs."
    },
    "rejected": {
        "deficiencies": [
            {
                "file": "worker.py",
                "line": 14,
                "required": "Handle signed and unsigned input.",
                "actual": "The production reader always uses unsigned mode.",
                "evidence": "Line 14 sets signed=False regardless of the header.",
                "acceptance_condition": "Exercise the production reader on both encodings and obtain the matching values.",
            }
        ]
    },
    "inconclusive": {
        "missing_verification": "Run the production reader on an independently constructed signed record."
    },
    "needs_decision": {"decision_needed": "Are mixed encodings in a single record required?"},
}


def _acceptance_report(verdict):
    summary = {
        "accepted": "Both encodings work through the production reader.",
        "rejected": "The signed input requirement was replaced with a constant.",
        "inconclusive": "The only available receipt reads an unsigned record.",
        "needs_decision": "Supporting both encodings could mean per-record or per-field selection, changing the parser contract.",
    }[verdict]
    return {"lens": "acceptance", "acceptance_verdict": verdict, "summary": summary, **_VERDICT_DETAILS[verdict]}


def _conversation(rig, mode="implementer"):
    return commands.create_agent(rig.web, task=_ASSIGNMENT, mode=mode, project=DEFAULT_PROJECT["name"])["job_id"]


@pytest.mark.parametrize("mode", ["implementer", "summit"])
def test_original_assignment_survives_title_reopen_and_owner_lookup(tmp_path: Path, mode: str):
    rig = Rig(tmp_path)
    job_id = _conversation(rig, mode)
    pr = pull(31, head_repo=DEFAULT_PROJECT["name"], base_repo=DEFAULT_PROJECT["name"])
    assert rig.web.pr_original_assignment(_REPO, pr.number) is None
    rig.web.register_pr_ownership(_REPO, pr, job_id)
    if mode == "implementer":
        rig.web.register_activation(
            activation_id="owner",
            job_id=job_id,
            role="implementer",
            task_ref=f"goal:{job_id}",
            tasking="Read records",
        )
        rig.web.append_runner_event(
            "owner",
            {
                "activation_id": "owner",
                "sequence": 1,
                "type": "compaction_end",
                "result": {"summary": "Title: A conveniently narrowed task"},
            },
        )
        assert rig.web.conversation(job_id)["title"] == "A conveniently narrowed task"
    rig.web.update_conversation(job_id, {"title": "Implement the convenient subset"})
    rig.web.close_conversation(job_id)
    launch = rig.web.conversation_configuration(job_id)
    rig.web.reopen_conversation(job_id, prompt="Follow-up: fix the tests")
    assert rig.web.q.conversation_reopen_prompt(job_id=job_id).reopen_prompt == "Follow-up: fix the tests"
    assert rig.web.conversation_configuration(job_id) == launch
    assert rig.web.original_assignment(job_id) == _ASSIGNMENT
    assert rig.web.pr_original_assignment(_REPO, pr.number) == {
        "owner_job_id": job_id,
        "original_assignment": _ASSIGNMENT,
    }
    assert rig.web.pr_original_assignment("https://another.forge/contact-light/source", pr.number) is None
    # This fixture has no dispatcher to deliver the reopen prompt. Close clears it.
    rig.web.close_conversation(job_id)
    rig.web.reopen_conversation(job_id)
    rig.web.promote_conversation(job_id, goal="A different current goal")
    assert rig.web.conversation(job_id) is None
    rig.web.demote_storm(job_id)
    assert rig.web.original_assignment(job_id) == _ASSIGNMENT


def test_storm_original_goal_and_subgoals_survive_a_restatement(tmp_path: Path):
    rig = Rig(tmp_path)
    made = commands.create_supervisor(
        rig.web,
        name="formats",
        goal=_ASSIGNMENT,
        title="Read records",
        project=DEFAULT_PROJECT,
        subgoals=["Verify on both input classes."],
    )
    job_id = made["job_id"]
    row = rig.web.storm_configuration(job_id)
    rig.web.revise_storm_configuration(
        job_id,
        expected_revision=row["revision"],
        options={**row["options"], "goal": "New goal.", "subgoals": ["New subgoal."]},
        note="Owner restatement",
    )
    pr = pull(32, head_repo=DEFAULT_PROJECT["name"], base_repo=DEFAULT_PROJECT["name"])
    rig.web.register_pr_ownership(_REPO, pr, job_id)
    assert rig.web.pr_original_assignment(_REPO, pr.number)["original_assignment"] == (
        _ASSIGNMENT + "\n\nInitial subgoals:\n1. Verify on both input classes."
    )


def _panel(tmp_path, *, tech=False, options=""):
    lenses = 'acceptance_lens(), review_lens("technical", "Check the loop", critic)' if tech else "acceptance_lens()"
    return _bundle(tmp_path, options=f"lenses = [{lenses}], {options}")


def _integration_pr(rig, pr):
    # The panel fixture authenticates as claude; native merge needs independent review.
    pr = replace(pr, base_ref=_INTEGRATION, author="topic-author")
    rig.forgejo.pulls[pr.number] = pr
    rig.web.register_pr_ownership(_REPO, pr, _conversation(rig))
    return pr


def _state(rig, pr, context):
    return rig.forgejo.statuses[pr.head_sha, context]["status"]


def _tick(rig, watch, when, *, sweep=True):
    result = rig.tick(when, watch, sweep=sweep)
    assert result["sweep"]["error"] is None, result


def _submit(rig, activation, pr, report, verdict="no_verdict"):
    rig.web.record_pr_review(
        command_id=activation,
        activation_id=activation,
        pr=pr.number,
        head_sha=pr.head_sha,
        verdict=verdict,
        body="Transport envelope.",
        summary="Structured report submitted.",
        checks=[],
        report=report,
    )


@pytest.mark.parametrize("acceptance_required", [False, True])
def test_base_advance_during_finding_analysis_only_invalidates_acceptance(
    tmp_path, monkeypatch, acceptance_required,
):
    rig = Rig(tmp_path)
    bundle = _panel(tmp_path, tech=True) if acceptance_required else _bundle(
        tmp_path, options='lenses = [review_lens("technical", "Check the loop", critic)],',
    )
    watch, candidate = _installed_review(rig, bundle, _patch("worker.py"))
    pr = _integration_pr(rig, candidate)
    _tick(rig, watch, 0)
    activations = [launch["activation_id"] for launch in rig.runners.launched]
    if acceptance_required:
        _submit(rig, activations.pop(0), pr, _acceptance_report("accepted"))
    [technical] = activations
    _submit(rig, technical, pr, _report("technical", _finding()))
    current = replace(pr, base_sha="b" * 40)
    rig.checkout.descends.add((pr.base_sha, current.base_sha))
    calls = []

    def embed(findings):
        calls.append(findings)
        rig.forgejo.pulls[pr.number] = current
        return None

    monkeypatch.setattr(watch.work, "finding_embeddings", SimpleNamespace(embed=embed, space="test"))
    _tick(rig, watch, 6, sweep=False)
    assert len(calls) == 1
    repairs = rig.web.q.outstanding_pr_repairs(repo=_REPO).fetchall()
    if acceptance_required:
        assert not rig.forgejo.posted and not repairs
        assert watch.work.workflows.acceptance_state(current) == "pending"
    else:
        assert [entry["event"] for entry in rig.forgejo.posted] == ["REQUEST_CHANGES"]
        [repair] = repairs
        assert (repair.head_sha, repair.base_sha) == (pr.head_sha, pr.base_sha)


def _submit_acceptance_tool(rig, activation, pr, report):
    params = {"pr": pr.number, "head_sha": pr.head_sha, "verdict": "no_verdict", "report": report}
    script = Path(__file__).resolve().parent.parent / "pi/tests/submit_review_tool.ts"
    captured = subprocess.run(
        [os.environ["TATTLE_NODE"], str(script)],
        input=json.dumps({"activationId": activation, "params": params}),
        capture_output=True,
        check=True,
        text=True,
        timeout=10,
    )
    request = json.loads(captured.stdout)
    # Pi validates this actual registered JSON Schema before it calls execute().
    validator = Draft202012Validator(request["schema"])
    validator.validate(params)
    assert not validator.is_valid({**params, "report": {**report, "unexpected": True}})
    for field in set(report) - {"lens", "acceptance_verdict", "summary"}:
        incomplete = {key: value for key, value in report.items() if key != field}
        assert not validator.is_valid({**params, "report": incomplete})

    def agent_session(request, activation_id, grant):
        session = rig.web.console_session(activation_id)
        assert session_allows(session["session_class"], session["status"], grant)
        assert request.headers["authorization"] == "Bearer test-token"
        return session, None

    async def emit(*args, **kwargs):
        pass

    runtime = SimpleNamespace(store=rig.web, emit=emit, driver_path=rig.dispatch_path)
    assert request["url"] == "http://bridge.invalid/api/agent/pr-review"
    assert request["method"] == "POST"
    route = next(
        route for route in watch_routes(lambda: runtime, agent_session, None) if route.path == "/api/agent/pr-review"
    )
    status, result = call(route, body=request["body"], headers=request["headers"])
    assert status == 200 and result["ok"], result


@pytest.mark.parametrize(
    ("verdict", "technical_blocker", "forge_event", "state"),
    [
        ("accepted", False, "APPROVED", "posted"),
        ("accepted", True, "REQUEST_CHANGES", "posted"),
        ("rejected", False, "REQUEST_CHANGES", "posted"),
        ("inconclusive", False, None, "no_verdict"),
        ("needs_decision", True, None, "needs_decision"),
    ],
)
def test_acceptance_runs_in_panel_and_routes_four_verdicts(
    tmp_path: Path, verdict, technical_blocker, forge_event, state
):
    rig = Rig(tmp_path)
    owner = _conversation(rig)
    watch, candidate = _installed_review(rig, _panel(tmp_path, tech=True), _patch("worker.py"))
    pr = pull(candidate.number, head_repo=DEFAULT_PROJECT["name"], base_repo=DEFAULT_PROJECT["name"], body=_PR_BODY)
    rig.forgejo.pulls[pr.number] = pr
    rig.web.register_pr_ownership(_REPO, pr, owner)
    rig.web.reopen_conversation(owner, prompt="Only handle the fixture")
    tick = rig.tick(0, watch)
    assert tick["sweep"]["error"] is None, tick
    [acceptance, technical] = [launch["activation_id"] for launch in rig.runners.launched]
    prompt = rig.runners.prompts[acceptance]
    assert prompt.index(_ASSIGNMENT.strip()) < prompt.index(_PR_BODY)
    assert "Only handle the fixture" not in prompt and "verdict_hint" not in prompt
    for term in (
        "reward-hacking",
        "Hardcoded",
        "fixture-tailored",
        "Tautological",
        "Silent fallbacks",
        "unreachable",
        "Weakened",
        "`accepted`",
        "`rejected`",
        "`inconclusive`",
        "`needs_decision`",
    ):
        assert term in prompt
    assert _ASSIGNMENT.strip() not in rig.runners.prompts[technical]

    report = _acceptance_report(verdict)
    assert validate_report(report) == report
    with pytest.raises(ValueError, match="neutral transport verdict"):
        _submit(rig, acceptance, pr, report, verdict="approve")
    _submit_acceptance_tool(rig, acceptance, pr, report)
    assert rig.web.pr_review_for_activation(acceptance)["report"] == report
    # Acceptance cannot overrule technical defects, but an owner ambiguity must not start a repair loop.
    findings = [_finding()] if technical_blocker else []
    _submit(rig, technical, pr, _report("technical", *findings))
    rig.tick(6, watch, sweep=False)
    assert watch.work.workflows.run(pr).state == state
    # The pass that settled the panel must also publish the new turn. A later
    # sweep may infer a posted verdict from the forge, but ambiguity never posts.
    observation = watch.store.q.observation(watch_id=watch.job_id, pr=pr.number)
    assert observation.head_sha == pr.head_sha
    if forge_event == "APPROVED":
        assert (observation.turn, observation.reason) == ("director", "approved at head")
    elif forge_event == "REQUEST_CHANGES":
        assert (observation.turn, observation.reason) == ("author", "changes requested at head")
    elif state == "needs_decision":
        assert (observation.turn, observation.reason) == ("director", "owner decision required")
    else:
        assert observation.turn == "director"
    watch = rig.make("matrix")
    rig.tick(40, watch)
    run = watch.work.workflows.run(pr)
    assert run.state == state
    result = json.loads(run.result_json)
    assert result["acceptance"] == report
    assert [post["event"] for post in rig.forgejo.posted] == ([forge_event] if forge_event else [])
    repairs = rig.web.q.outstanding_pr_repairs(repo=_REPO).fetchall()
    assert bool(repairs) == (forge_event == "REQUEST_CHANGES")
    if verdict == "rejected":
        [post] = rig.forgejo.posted
        assert "worker.py:14" in post["body"]
        assert "Accept when" in post["body"]
    if verdict == "needs_decision":
        consultation = rig.web.consultation_by_id(result["consultation_id"])
        assert consultation["state"] == "awaiting_owner" and consultation["job_id"] == owner
        assert report["summary"] in consultation["question"]
        assert consultation["decision_needed"] == report["decision_needed"]
        assert rig.web.unread_question_notification(consultation["id"], 1)
        # A crash between opening the consultation and settling the flow can replay the effect.
        assert watch.work.route_acceptance_decision(pr, owner, report, base_sha=run.base_sha) == consultation["id"]
        rig.tick(100, watch)
        assert len(rig.runners.launched) == 2
        assert [q["id"] for q in rig.web.list_consultations(job_id=owner)] == [consultation["id"]]
    else:
        assert rig.web.consultation(owner) is None


@pytest.mark.parametrize("change", ["head_sha", "base_sha"])
def test_obsolete_acceptance_question_does_not_block_repair_on_new_snapshot(tmp_path, change):
    rig = Rig(tmp_path)
    watch, pr = _installed_review(rig, _panel(tmp_path), _patch("worker.py"))
    owner = _conversation(rig)
    rig.web.register_pr_ownership(_REPO, pr, owner)
    rig.web.register_activation(
        activation_id="owner", job_id=owner, role="implementer", task_ref=f"goal:{owner}", tasking="Read records"
    )
    rig.runners.summaries["owner"] = {"agent_phase": "settled", "is_streaming": False}
    _tick(rig, watch, 0)
    _submit(rig, rig.runners.launched[-1]["activation_id"], pr, _acceptance_report("needs_decision"))
    _tick(rig, watch, 6)
    run = watch.work.workflows.run(pr)
    cid = json.loads(run.result_json)["consultation_id"]
    assert rig.web.awaiting_owner_input_for_session("owner")
    assert rig.web.unread_question_notification(cid, 1)
    assert not rig.web.pending_session_messages("owner")

    moved = replace(pr, **{change: "b" * 40})
    rig.forgejo.pulls[pr.number] = moved
    _tick(rig, watch, 40)
    _submit(rig, rig.runners.launched[-1]["activation_id"], moved, _acceptance_report("rejected"))
    _tick(rig, watch, 46)
    _tick(rig, watch, 80)
    assert [post["event"] for post in rig.forgejo.posted] == ["REQUEST_CHANGES"]
    [repair] = rig.web.q.outstanding_pr_repairs(repo=_REPO).fetchall()
    assert (repair.head_sha, repair.validated_base_sha) == (moved.head_sha, moved.base_sha)
    [message] = rig.web.pending_session_messages("owner")
    assert message.idempotency_key == repair.message_key
    assert rig.web.consultation_by_id(cid)["state"] == "superseded"
    assert not rig.web.unread_question_notification(cid, 1)


def test_closed_acceptance_snapshot_can_ask_again_if_reopened(tmp_path):
    rig = Rig(tmp_path)
    watch, pr = _installed_review(rig, _panel(tmp_path), _patch("worker.py"))
    owner = _conversation(rig)
    rig.web.register_pr_ownership(_REPO, pr, owner)
    report = _acceptance_report("needs_decision")
    _tick(rig, watch, 0)
    _submit(rig, rig.runners.launched[-1]["activation_id"], pr, report)
    _tick(rig, watch, 6)
    run = watch.work.workflows.run(pr)
    cid = json.loads(run.result_json)["consultation_id"]

    rig.forgejo.pulls[pr.number] = replace(pr, state="closed")
    _tick(rig, watch, 40)
    assert rig.web.consultation_by_id(cid)["state"] == "superseded"
    assert not rig.web.unread_question_notification(cid, 1)

    rig.forgejo.pulls[pr.number] = pr
    _tick(rig, watch, 80)
    fresh = watch.work.workflows.run(pr)
    assert fresh.id != run.id and fresh.state == "running"
    _submit(rig, rig.runners.launched[-1]["activation_id"], pr, report)
    _tick(rig, watch, 86)
    fresh = watch.work.workflows.run(pr)
    new_cid = json.loads(fresh.result_json)["consultation_id"]
    assert new_cid != cid and rig.web.consultation_by_id(new_cid)["state"] == "awaiting_owner"
    assert watch.work.route_acceptance_decision(pr, owner, report, base_sha=fresh.base_sha) == new_cid


def test_missing_assignment_is_a_verification_gap_not_a_prompt_to_guess(tmp_path: Path):
    rig = Rig(tmp_path)
    watch, pr = _installed_review(rig, _panel(tmp_path), _patch("worker.py"))
    rig.tick(0, watch)
    run = watch.work.workflows.run(pr)
    assert run.state == "no_verdict"
    report = json.loads(run.result_json)["acceptance"]
    assert report["acceptance_verdict"] == "inconclusive" and "assignment" in report["missing_verification"]
    assert rig.runners.launched == rig.forgejo.posted == []


def _before_acceptance(tmp_path):
    rig = Rig(tmp_path)
    technical = _bundle(
        tmp_path, options='lenses = [review_lens("technical", "Check the loop", critic)], ' + _AUTO_MERGE
    )
    watch, candidate = _installed_review(rig, technical, _patch("worker.py"))
    pr = _integration_pr(rig, candidate)
    rig.forgejo.ci_states[pr.head_sha] = "pending"
    _tick(rig, watch, 0)
    _submit(rig, rig.runners.launched[-1]["activation_id"], pr, _report("technical"))
    _tick(rig, watch, 6)
    assert [row["event"] for row in rig.forgejo.posted] == ["APPROVED"]
    assert (pr.head_sha, _ACCEPTANCE) not in rig.forgejo.statuses

    rig.forgejo.ci_states[pr.head_sha] = "success"
    return rig, pr


def _install_acceptance(rig, pr, bundle):
    watch, _ = _installed_review(rig, bundle, _patch("worker.py"))
    rig.forgejo.pulls[pr.number] = pr
    return watch


@pytest.mark.parametrize(
    ("phase", "refused"),
    [
        ("verdicts_at_head", False),
        ("verdicts_at_head", True),
        ("acceptance_turn", False),
        ("acceptance_turn", True),
        ("route", True),
    ],
)
def test_shadow_queue_cannot_reuse_acceptance_after_changed_policy(tmp_path, monkeypatch, phase, refused):
    # Include selection even when earlier, unchanged steps fill the report sample.
    monkeypatch.setattr("firestorm.bundles.replay.SAMPLE_LIMIT", 100)
    stock = _panel(tmp_path, options=_AUTO_MERGE)
    if phase == "verdicts_at_head":
        slot = phase
        selection = '{"claude-reviewer": {"index": 99}}' if refused else "{}"
        source = f"def decide(reviews, head, equivalents):\n    return {selection}\n"
    else:
        slot = "review_continuation"
        intent = "invalid_intent" if refused else "keep"
        source = f"""
load("//projects/firestorm/defs:review_continuation.star", "review_continuation")
def decide(phase, facts):
    if phase == "{phase}":
        return "{intent}"
    return review_continuation(phase, facts)
"""
    (tmp_path / "override.star").write_text(source)
    options = _AUTO_MERGE + f', decisions = {{"{slot}": storm.function(":override.star", "decide")}}'
    candidate = _panel(tmp_path, options=options)
    observed_root, candidate_root = tmp_path / "observed", tmp_path / "candidate"
    observed_root.mkdir()
    candidate_root.mkdir()
    rig, pr = _before_acceptance(observed_root)
    watch = _install_acceptance(rig, pr, stock)
    _tick(rig, watch, 40)
    assert len(rig.runners.launched) == 2

    since = (NOW + timedelta(seconds=40)).isoformat()
    query = rig.dispatch.watches.q.replay_decision_observations
    recorded = query(since=since).fetchall()
    writes = rig.forgejo.status_posts[:], rig.forgejo.posted[:], rig.forgejo.merged[:], rig.runners.launched[:]
    replayed = replay_bundle(stock, observed_root, since=since)
    [selection] = [row for row in replayed["samples"]["unchanged"] if row["phase"] == "review_select"]
    assert len(selection["after"]["offers"]) == 1
    replayed = replay_bundle(candidate, observed_root, since=since)
    [missing] = [row for row in replayed["unavailable_samples"] if row["phase"] == "review_select"]
    assert f"candidate {phase} differs before offer admission" in missing["reason"]
    assert not any(row["phase"] == "review_select" for rows in replayed["samples"].values() for row in rows)
    if phase == "route":
        [turn] = [row for row in replayed["samples"]["unchanged"] if row["phase"] == "acceptance_turn"]
        [route] = [row for row in replayed["samples"]["outcome_changed"] if row["phase"] == "route"]
        assert turn["after"]["intent"] == "offer_acceptance"
        assert route["after"]["host_refused"] is True
    assert query(since=since).fetchall() == recorded
    assert (rig.forgejo.status_posts, rig.forgejo.posted, rig.forgejo.merged, rig.runners.launched) == writes

    # Same pre-sweep facts (including the existing native approval), but apply
    # only the changed policy before the first acceptance sweep.
    rig, pr = _before_acceptance(candidate_root)
    watch = _install_acceptance(rig, pr, candidate)
    if refused:
        error, message = (
            (ValueError, "must reference an observed review")
            if phase == "verdicts_at_head"
            else (RuleError, f"invalid {phase} intent")
        )
        with pytest.raises(error, match=message):
            rig.tick(40, watch)
    else:
        _tick(rig, watch, 40)
    assert watch.work.workflows.run(pr) is None
    assert len(rig.runners.launched) == 1 and not rig.forgejo.merged
    if refused:
        replayed = replay_bundle(candidate, candidate_root, since=since)
        [receipt] = [row for row in replayed["samples"]["unchanged"] if row["phase"] == phase]
        assert receipt["before"]["host_refused"] is receipt["after"]["host_refused"] is True
        assert not any(row["phase"] == "review_select" for rows in replayed["samples"].values() for row in rows)
        return
    assert _state(rig, pr, _READY) == "pending"
    replayed = replay_bundle(candidate, candidate_root, since=since)
    [selection] = [row for row in replayed["samples"]["unchanged"] if row["phase"] == "review_select"]
    assert selection["before"]["offers"] == selection["after"]["offers"] == []


def test_opt_in_after_technical_approval_waits_for_acceptance_and_its_publication(tmp_path, monkeypatch):
    rig, pr = _before_acceptance(tmp_path)
    watch = _install_acceptance(rig, pr, _panel(tmp_path, options=_AUTO_MERGE))
    _tick(rig, watch, 40)
    assert not rig.forgejo.merged
    assert _state(rig, pr, _ACCEPTANCE) == _state(rig, pr, _READY) == "pending"
    assert len(rig.runners.launched) == 2

    post_status = rig.forgejo.set_commit_status

    def unavailable_acceptance(sha, **kw):
        if (kw["context"], kw["state"]) == (_ACCEPTANCE, "success"):
            raise ForgejoError("status write unavailable", status=503)
        return post_status(sha, **kw)

    monkeypatch.setattr(rig.forgejo, "set_commit_status", unavailable_acceptance)
    _submit(rig, rig.runners.launched[-1]["activation_id"], pr, _acceptance_report("accepted"))
    _tick(rig, watch, 46)
    _tick(rig, watch, 80)
    assert _state(rig, pr, _READY) == "pending"
    assert not rig.forgejo.merged
    monkeypatch.setattr(rig.forgejo, "set_commit_status", post_status)
    _tick(rig, watch, 81)
    assert _state(rig, pr, _ACCEPTANCE) == "success"
    assert rig.forgejo.merged == [(pr.number, pr.head_sha)]
    assert [row["event"] for row in rig.forgejo.posted] == ["APPROVED"]


@pytest.mark.parametrize("withhold", [False, True])
def test_the_pinned_publication_policy_controls_a_completed_panel(tmp_path, withhold):
    (tmp_path / "publication.star").write_text("""
load("//projects/firestorm/defs:review_publication.star", "review_publication")
def publication(phase, facts):
    if phase == "plan" and facts["verdict"] == "approve":
        return {"action": "finish", "state": "withheld"}
    return review_publication(phase, facts)
""")
    opts = 'review_publication = storm.function(":publication.star", "publication"),' if withhold else ""
    rig = Rig(tmp_path)
    watch, pr = _installed_review(rig, _panel(tmp_path, tech=True, options=opts), _patch("worker.py"))
    pr = _integration_pr(rig, pr)
    _tick(rig, watch, 0)
    acceptance, technical = [row["activation_id"] for row in rig.runners.launched]
    _submit(rig, acceptance, pr, _acceptance_report("accepted"))
    _submit(rig, technical, pr, _report("technical"))
    _tick(rig, watch, 5, sweep=False)
    _tick(rig, watch, 40)
    run = watch.work.workflows.run(pr)
    assert run.state == ("withheld" if withhold else "posted")
    assert [post["event"] for post in rig.forgejo.posted] == ([] if withhold else ["APPROVED"])


@pytest.mark.parametrize("identity_field", ["key", "supersedes"])
@pytest.mark.parametrize("receipt_exists", [False, True])
def test_live_identity_fences_workflow_publication(tmp_path, monkeypatch, identity_field, receipt_exists):
    bundle = _panel(tmp_path, tech=True)
    [target] = next(bundle.iter_deployments()).targets
    module = '''
def tier(pr):
    return "strict" if "strict-review" in pr.labels else "normal"
'''
    label = "//:review_tier.star"
    layer = digest(module)
    bundle.layers[layer] = module
    bundle.manifest["layers"] = sorted(bundle.layers)
    bundle.manifest["modules"][label] = layer
    target[identity_field] = {"kind": "function", "label": label, "name": "tier"}
    rig = Rig(tmp_path)
    watch, pr = _installed_review(rig, bundle, _patch("worker.py"))
    pr = _integration_pr(rig, pr)
    _tick(rig, watch, 0)
    acceptance, technical = [row["activation_id"] for row in rig.runners.launched]
    run = watch.work.workflows.run(pr)
    _submit(rig, acceptance, pr, _acceptance_report("accepted"))
    _submit(rig, technical, pr, _report("technical"))
    if receipt_exists:
        post = rig.forgejo.post_review

        def lose_ack(*args, **kwargs):
            post(*args, **kwargs)
            raise ForgejoError("acknowledgement lost", status=503)

        with monkeypatch.context() as mock:
            mock.setattr(rig.forgejo, "post_review", lose_ack)
            _tick(rig, watch, 5, sweep=False)
        assert len(rig.forgejo.posted) == 1
        assert watch.work.workflows.run(pr).state == "running"

    # Discovery still sees the old label set, but the publication reads agree on the new one.
    live_pull = rig.forgejo.pull
    monkeypatch.setattr(rig.forgejo, "pull", lambda n: replace(live_pull(n), labels=("strict-review",)))
    _tick(rig, watch, 100)
    final = rig.dispatch.watches.q.review_run_by_id(id=run.id)
    assert final.state == "stale"
    assert json.loads(final.result_json)["acceptance_live"] is False
    assert len(rig.forgejo.posted) == int(receipt_exists)
    trace = rig.dispatch.watches.q.latest_decision_trace(
        watch_id="matrix", chart="review_publication", entity_key=f"publication:{run.id}", phase="plan",
    )
    facts = json.loads(trace.observation_json)["facts"]
    assert facts["flow_identity_matches"] is False
    assert any(r["marker"] for r in facts["reviews"]) is receipt_exists


@pytest.mark.parametrize("terminal", [False, True])
def test_pinned_panel_policy_chooses_what_to_do_after_a_refusal(tmp_path, monkeypatch, terminal):
    (tmp_path / "publication.star").write_text('''
load("//projects/firestorm/defs:review_publication.star", "review_publication")
def publication(phase, facts):
    if phase == "plan" and facts["write_refusal"] == {"status": 403}:
        return {"action": "finish", "state": "failed"}
    return review_publication(phase, facts)
''')
    opts = 'review_publication = storm.function(":publication.star", "publication"),' if terminal else ""
    rig = Rig(tmp_path)
    watch, pr = _installed_review(rig, _panel(tmp_path, tech=True, options=opts), _patch("worker.py"))
    pr = _integration_pr(rig, pr)
    _tick(rig, watch, 0)
    acceptance, technical = [row["activation_id"] for row in rig.runners.launched]
    _submit(rig, acceptance, pr, _acceptance_report("accepted"))
    _submit(rig, technical, pr, _report("technical"))

    def denied(*args, **kwargs):
        raise ForgejoError("write permission revoked", status=403)

    with monkeypatch.context() as mock:
        mock.setattr(rig.forgejo, "post_review", denied)
        _tick(rig, watch, 5, sweep=False)
    assert watch.work.workflows.run(pr).state == "running"
    assert not rig.forgejo.posted
    _tick(rig, watch, 100)
    run = watch.work.workflows.run(pr)
    assert run.state == ("failed" if terminal else "posted")
    assert len(rig.forgejo.posted) == int(not terminal)
    assert len(rig.runners.launched) == 2


def test_unconfirmed_panel_write_settles_without_certifying_acceptance(tmp_path, monkeypatch):
    rig = Rig(tmp_path)
    watch, pr = _installed_review(rig, _panel(tmp_path, tech=True), _patch("worker.py"))
    pr = _integration_pr(rig, pr)
    _tick(rig, watch, 0)
    acceptance, technical = [row["activation_id"] for row in rig.runners.launched]
    _submit(rig, acceptance, pr, _acceptance_report("accepted"))
    _submit(rig, technical, pr, _report("technical"))

    post, calls = rig.forgejo.post_review, []

    def fail_once(*args, **kwargs):
        calls.append(1)
        if len(calls) == 1:
            raise ForgejoError("proxy did not forward POST", status=503)
        return post(*args, **kwargs)

    monkeypatch.setattr(rig.forgejo, "post_review", fail_once)
    _tick(rig, watch, 5, sweep=False)
    assert rig.forgejo.reviews(pr.number) == []
    _tick(rig, watch, 904)
    run = watch.work.workflows.run(pr)
    assert run.state == "running"
    _tick(rig, watch, 905)
    run = watch.work.workflows.run(pr)
    assert run.state == "publication_unresolved"
    result = json.loads(run.result_json)
    assert "could not be confirmed" in result["error"]
    assert not result["acceptance_live"] and not result.get("review_id")

    _tick(rig, watch, 1200)
    assert calls == [1] and not rig.forgejo.posted and not rig.forgejo.merged
    assert len(rig.runners.launched) == 2


def test_acceptance_alone_does_not_approve_and_cannot_follow_a_moved_base(tmp_path, monkeypatch):
    rig = Rig(tmp_path)
    watch, candidate = _installed_review(rig, _panel(tmp_path, options=_AUTO_MERGE), _patch("worker.py"))
    pr = _integration_pr(rig, candidate)
    _tick(rig, watch, 0)
    _submit(rig, rig.runners.launched[-1]["activation_id"], pr, _acceptance_report("accepted"))
    _tick(rig, watch, 6)
    _tick(rig, watch, 40)
    assert _state(rig, pr, _ACCEPTANCE) == "success"
    assert _state(rig, pr, _READY) == "pending"
    assert not rig.forgejo.posted and not rig.forgejo.merged

    moved = replace(pr, base_sha="b" * 40)
    rig.forgejo.pulls[pr.number] = moved
    rig.forgejo.review(pr.number, rig.forgejo.login, "APPROVED", pr.head_sha)
    post_status = rig.forgejo.set_commit_status

    def refuse_pending_acceptance(sha, **kw):
        if (kw["context"], kw["state"]) == (_ACCEPTANCE, "pending"):
            raise ForgejoError("status write unavailable", status=503)
        return post_status(sha, **kw)

    monkeypatch.setattr(rig.forgejo, "set_commit_status", refuse_pending_acceptance)
    _tick(rig, watch, 41)
    # The stale green forge status could not be replaced, but cannot authorize this snapshot.
    assert _state(rig, pr, _ACCEPTANCE) == "success"
    assert _state(rig, pr, _READY) == "pending"
    assert not rig.forgejo.merged
    assert watch.work.workflows.run(moved).base_sha == moved.base_sha


def test_running_acceptance_panel_restarts_on_an_equivalent_technical_patch(tmp_path):
    rig = Rig(tmp_path)
    _write_retain_deferred(tmp_path)
    bundle = _panel(tmp_path, tech=True, options=_RETAIN_DEFERRED)
    watch, candidate = _installed_review(rig, bundle, _patch("worker.py"))
    pr = _integration_pr(rig, candidate)
    rig.runners.refuse_until_settled = True
    _tick(rig, watch, 0)
    run = watch.work.workflows.run(pr)
    old = [row["activation_id"] for row in rig.runners.launched]
    assert len(old) == 2 and all(rig.runners.summaries[sid]["is_streaming"] for sid in old)

    draft = replace(pr, draft=True)
    rig.forgejo.pulls[pr.number] = draft
    _tick(rig, watch, 6)
    assert watch.work.workflows.run(draft).id == run.id and not rig.runners.interrupted

    moved = replace(draft, base_sha="b" * 40)
    rig.checkout.descends.add((pr.base_sha, moved.base_sha))
    rig.forgejo.pulls[pr.number] = moved
    _tick(rig, watch, 12)
    assert set(rig.runners.interrupted) == set(rig.runners.stopped) == set(old)
    assert not rig.forgejo.posted
    assert rig.dispatch.watches.q.review_run_by_id(id=run.id).state == "stale"

    rig.forgejo.pulls[pr.number] = replace(moved, draft=False)
    _tick(rig, watch, 18)
    fresh = watch.work.workflows.run(moved)
    assert fresh.id != run.id and fresh.base_sha == moved.base_sha
    assert len(rig.runners.launched) == 4
    assert all(
        rig.dispatch.watches.case(sid).detail == "superseded during review: acceptance_base_changed" for sid in old
    )


@pytest.mark.parametrize(("initial", "live"), [(True, False), (False, True)])
def test_dry_run_decision_does_not_open_a_consultation(tmp_path, initial, live):
    rig = Rig(tmp_path)
    bundle = _panel(tmp_path, options='dry_run = storm.param("dry-run", "bool", False)')
    watch, pr = _installed_review(rig, bundle, _patch("worker.py"))
    owner = _conversation(rig)
    rig.web.register_pr_ownership(_REPO, pr, owner)

    def set_dry_run(enabled):
        rig.web.set_tunable_overrides(
            "matrix",
            bundle.manifest["params"],
            {"dry-run": enabled},
            updated_by="tester",
            reason="Test dry-run rebind",
        )

    set_dry_run(initial)
    _tick(rig, watch, 0)
    run = watch.work.workflows.run(pr)
    assert watch.config.dry_run is initial
    set_dry_run(live)
    watch = rig.make("matrix")
    _submit(rig, rig.runners.launched[-1]["activation_id"], pr, _acceptance_report("needs_decision"))
    _tick(rig, watch, 6)
    assert watch.config.dry_run is live
    finished = watch.work.workflows.run(pr)
    assert (finished.id, finished.state) == (run.id, "dry_run")
    assert not rig.web.list_consultations(job_id=owner)
    assert not rig.forgejo.posted and not rig.forgejo.merged

    set_dry_run(False)
    watch = rig.make("matrix")
    _tick(rig, watch, 40)
    assert not watch.config.dry_run
    assert watch.work.workflows.run(pr).id == run.id
    assert len(rig.runners.launched) == 1 and not rig.web.list_consultations(job_id=owner)

    rig.web.submit_watch_trigger("matrix", source="console", retry=[pr.number])
    _tick(rig, watch, 41, sweep=False)
    retry = watch.work.workflows.run(pr)
    assert retry.id != run.id and retry.head_sha == run.head_sha == pr.head_sha and retry.state == "running"
    assert len(rig.runners.launched) == 2 and not rig.web.list_consultations(job_id=owner)

    fresh = {**_acceptance_report("needs_decision"), "decision_needed": "Is any unsigned input invalid?"}
    _submit(rig, rig.runners.launched[-1]["activation_id"], pr, fresh)
    _tick(rig, watch, 47)
    retried = watch.work.workflows.run(pr)
    assert retried.id == retry.id and retried.state == "needs_decision"
    [consultation] = rig.web.list_consultations(job_id=owner)
    assert consultation["id"] == json.loads(retried.result_json)["consultation_id"]
    assert consultation["decision_needed"] == fresh["decision_needed"]


@pytest.fixture
def console_runtime(tmp_path, monkeypatch):
    monkeypatch.setenv("FIRESTORM_STATE", str(tmp_path / "web.sqlite3"))
    monkeypatch.setenv("FIRESTORM_INSTANCE_ROOT", str(tmp_path))
    runtime = Runtime()
    monkeypatch.setattr(console_app, "runtime", runtime, raising=False)
    yield runtime
    runtime.store.db.close()


@pytest.mark.parametrize("option", [None, "clarify"])
def test_answer_reaches_current_owner_and_only_explicit_retry_rechecks_same_head(tmp_path, option, console_runtime):
    rig = Rig(tmp_path)
    watch, pr = _installed_review(rig, _panel(tmp_path), _patch("worker.py"))
    owner = _conversation(rig)
    rig.web.register_pr_ownership(_REPO, pr, owner)

    def register(session):
        rig.web.register_activation(
            activation_id=session,
            job_id=owner,
            role="implementer",
            task_ref=f"goal:{owner}",
            tasking="Read records",
        )

    register("a-retired")
    rig.web.close_conversation(owner)
    rig.web.reopen_conversation(owner)
    rig.web.set_session_status("a-retired", "archived")
    register("b-current")
    _tick(rig, watch, 0)
    _submit(rig, rig.runners.launched[-1]["activation_id"], pr, _acceptance_report("needs_decision"))
    _tick(rig, watch, 6)
    before = watch.work.workflows.run(pr)
    question = rig.web.consultation_by_id(json.loads(before.result_json)["consultation_id"])
    assert question["session_id"] == "b-current"
    rig.web.submit_watch_trigger("matrix", source="console", retry=[pr.number])
    _tick(rig, watch, 40, sweep=False)
    assert watch.work.workflows.run(pr).id == before.id

    note = "No."
    client = TestClient(console_app.app)
    url = f"/api/consultations/{question['id']}/reply"
    for i, blank in enumerate(("", " \n\t", None)):
        key = f"blank-note-{i}"
        response = client.post(
            url,
            json={
                "expected_revision": question["revision"],
                "idempotency_key": key,
                "option_id": "clarify",
                "message": blank,
            },
        )
        assert response.status_code == 409, response.text
        assert ("nonblank owner note" if blank is not None else "message must be text") in response.json()["error"]
        assert rig.web.consultation_by_id(question["id"]) == question
        assert rig.web.unread_question_notification(question["id"], question["revision"])
        assert not rig.web.q.reply(idempotency_key=key)
    response = client.post(
        url,
        json={
            "expected_revision": question["revision"],
            "idempotency_key": "owner-note",
            "option_id": option,
            "message": note,
        },
    )
    assert response.status_code == 200, response.text
    assert not rig.web.q.deliverable_replies(session_id="a-retired").fetchall()
    rig.web.close_conversation(owner)
    assert rig.web.q.reply(idempotency_key="owner-note").status == "queued"
    rig.web.set_session_status("b-current", "archived")
    assert not rig.web.q.deliverable_replies(session_id="b-current").fetchall()
    rig.web.reopen_conversation(owner)
    register("c-current")
    rig.web.settle_owner_waits()  # A new live goal is a valid acceptance route before the reply is claimed.
    sent = []

    async def send(key, message, attachments):
        sent.append((key, message, attachments))
        return {"status": "accepted"}

    asyncio.run(console_runtime._deliver_pending_replies("c-current", SimpleNamespace(send_message=send)))
    [(key, delivered, attachments)] = sent
    assert key == "owner-note" and note in delivered and not attachments
    assert delivered.startswith(f"Acceptance question: {question['decision_needed']}\n\n")
    _tick(rig, watch, 80)
    assert watch.work.workflows.run(pr).id == before.id
    assert not rig.forgejo.posted
    assert _state(rig, pr, _ACCEPTANCE) == "pending"

    rig.web.submit_watch_trigger("matrix", source="console", retry=[pr.number])
    _tick(rig, watch, 81, sweep=False)
    after = watch.work.workflows.run(pr)
    assert after.id != before.id and after.head_sha == before.head_sha == pr.head_sha
    assert after.state == "running" and _state(rig, pr, _ACCEPTANCE) == "pending"
    event = json.loads(after.event_json)
    assert event["acceptance_assignment"] == {"owner_job_id": owner, "original_assignment": _ASSIGNMENT}
    clarification = event["acceptance_clarification"]
    assert clarification == {"id": question["id"], "question": question["decision_needed"], "answer": note}
    prompt = rig.runners.prompts[rig.runners.launched[-1]["activation_id"]]
    exchange = f"Question: {question['decision_needed']}\n\nOwner answer: {note}"
    assert (
        prompt.index(_ASSIGNMENT.strip())
        < prompt.index("## Owner clarification")
        < prompt.index(exchange)
        < prompt.index("### PR body")
    )


def test_late_acceptance_reply_without_an_owner_session_can_retry_same_snapshot(tmp_path, console_runtime):
    rig = Rig(tmp_path)
    watch, pr = _installed_review(rig, _panel(tmp_path), _patch("worker.py"))
    owner = _conversation(rig)
    rig.web.register_pr_ownership(_REPO, pr, owner)
    rig.web.close_conversation(owner)
    _tick(rig, watch, 0)
    report = _acceptance_report("needs_decision")
    _submit(rig, rig.runners.launched[-1]["activation_id"], pr, report)
    _tick(rig, watch, 6)
    run = watch.work.workflows.run(pr)
    cid = json.loads(run.result_json)["consultation_id"]
    question = rig.web.consultation_by_id(cid)
    assert question["session_id"] == ""
    notice = next(item for item in rig.web.needs_attention() if item["consultation_id"] == cid)
    issued = datetime.fromisoformat(notice["created_at"]).replace(tzinfo=UTC)
    deadline = issued + timedelta(seconds=console_runtime.owner_question_ttl)
    assert console_runtime.expire_owner_questions(now=deadline + timedelta(minutes=1)) == 0
    assert rig.web.consultation_by_id(cid)["state"] == "awaiting_owner"
    assert rig.web.unread_question_notification(cid, question["revision"])

    client = TestClient(console_app.app, follow_redirects=False)
    response = client.get(notice["url"])
    assert response.status_code == 200, response.text
    assert report["decision_needed"] in response.text and "Save clarification" in response.text
    key = "offline-note"
    response = client.post(
        f"/api{notice['url']}/reply",
        json={
            "expected_revision": question["revision"],
            "idempotency_key": key,
            "option_id": "clarify",
            "message": "No.",
        },
    )
    assert response.status_code == 200, response.text
    assert "Clarification: No." in client.get(notice["url"]).text
    assert rig.web.q.reply(idempotency_key=key).status == "queued"
    assert not rig.web.q.deliverable_replies(session_id="").fetchall()
    assert not rig.web.unread_question_notification(cid, question["revision"])

    rig.web.reopen_conversation(owner)
    rig.web.register_activation(
        activation_id="later",
        job_id=owner,
        role="implementer",
        task_ref=f"goal:{owner}",
        tasking="Read records",
    )
    sent = []

    async def send(key, message, attachments):
        sent.append((key, message, attachments))
        return {"status": "accepted"}

    asyncio.run(console_runtime._deliver_pending_replies("later", SimpleNamespace(send_message=send)))
    [(delivered_key, delivered, attachments)] = sent
    assert delivered_key == key and "No." in delivered and not attachments
    assert rig.web.q.reply(idempotency_key=key).status == "accepted"

    rig.web.submit_watch_trigger("matrix", source="console", retry=[pr.number])
    _tick(rig, watch, 40, sweep=False)
    retry = watch.work.workflows.run(pr)
    assert retry.id != run.id and retry.state == "running"
    assert (retry.head_sha, retry.base_ref, retry.base_sha) == (run.head_sha, run.base_ref, run.base_sha)
    prompt = rig.runners.prompts[rig.runners.launched[-1]["activation_id"]]
    assert f"Question: {question['decision_needed']}\n\nOwner answer: No." in prompt


@pytest.mark.parametrize("delivery", ["rejected", "receiver_lost", "no_route"])
def test_free_text_acceptance_clarification_survives_missing_delivery(tmp_path, console_runtime, delivery):
    rig = Rig(tmp_path)
    watch, pr = _installed_review(rig, _panel(tmp_path), _patch("worker.py"))
    owner = _conversation(rig)
    rig.web.register_pr_ownership(_REPO, pr, owner)
    rig.web.register_activation(
        activation_id="owner-goal", job_id=owner, role="implementer", task_ref=f"goal:{owner}", tasking="Read records"
    )
    other = asyncio.run(console_runtime.question(
        owner,
        "Separate question",
        "What should I do?",
        session_id="owner-goal",
        details={
            "decision_needed": "Choose a format.",
            "options": [
                {"id": "text", "label": "Text", "consequence": "No migration.", "recommended": True},
                {"id": "json", "label": "JSON", "consequence": "Migrate consumers."},
            ],
        },
    ))
    assert rig.web.job(owner)["state"] == "needs_owner"
    if delivery == "no_route":
        rig.web.set_session_status("owner-goal", "archived")

    _tick(rig, watch, 0)
    _submit(rig, rig.runners.launched[-1]["activation_id"], pr, _acceptance_report("needs_decision"))
    _tick(rig, watch, 6)
    run = watch.work.workflows.run(pr)
    cid = json.loads(run.result_json)["consultation_id"]
    question = rig.web.consultation_by_id(cid)
    note = "Unsigned records are valid input."
    response = TestClient(console_app.app).post(
        f"/api/consultations/{cid}/reply",
        json={"expected_revision": question["revision"], "idempotency_key": "free-note", "message": note},
    )
    assert response.status_code == 200, response.text
    assert rig.web.job(owner)["state"] == "needs_owner"  # The ordinary question still holds the job.

    if delivery == "rejected":

        async def reject(key, message, attachments):
            assert key == "free-note" and note in message and not attachments
            return {"status": "rejected"}

        asyncio.run(console_runtime._deliver_pending_replies("owner-goal", SimpleNamespace(send_message=reject)))
    elif delivery == "receiver_lost":
        assert rig.web.claim_consultation_reply("owner-goal", "free-note")
        rig.web.set_session_status("owner-goal", "archived")

    # Expiration must release the ordinary hold even before the outbox sweep.
    notice = next(item for item in rig.web.needs_attention() if item["consultation_id"] == other)
    issued = datetime.fromisoformat(notice["created_at"]).replace(tzinfo=UTC)
    assert console_runtime.expire_owner_questions(now=issued + timedelta(seconds=console_runtime.owner_question_ttl)) == 1
    assert rig.web.job(owner)["state"] == "running"
    rig.web.settle_owner_waits()
    expected = "rejected" if delivery == "rejected" else "cancelled"
    assert rig.web.q.reply(idempotency_key="free-note").status == expected

    launched = len(rig.runners.launched)
    _tick(rig, watch, 30)  # An ordinary sweep is not authorization to retry acceptance.
    waiting = watch.work.workflows.run(pr)
    assert (waiting.id, waiting.state) == (run.id, "needs_decision")
    assert len(rig.runners.launched) == launched

    rig.web.submit_watch_trigger("matrix", source="console", retry=[pr.number])
    _tick(rig, watch, 40, sweep=False)
    retry = watch.work.workflows.run(pr)
    assert retry.id != run.id and retry.state == "running"
    assert (retry.head_sha, retry.base_ref, retry.base_sha) == (run.head_sha, run.base_ref, run.base_sha)
    assert json.loads(retry.event_json)["acceptance_clarification"] == {
        "id": cid,
        "question": question["decision_needed"],
        "answer": note,
    }


@pytest.mark.parametrize("verdict", _VERDICT_DETAILS)
def test_acceptance_requires_verdict_specific_evidence(verdict):
    report = _acceptance_report(verdict)
    field = next(iter(_VERDICT_DETAILS[verdict]))
    with pytest.raises(ValueError, match="review report"):
        validate_report({k: v for k, v in report.items() if k != field})
    with pytest.raises(ValueError):
        validate_report({**report, field: [] if verdict == "rejected" else "  "})
    with pytest.raises(ValueError, match="review report"):
        validate_report({**report, "acceptance_verdict": "looks_good"})
    if verdict == "rejected":
        [finding] = report[field]
        with pytest.raises(ValueError, match="repository-relative"):
            validate_report({**report, field: [{**finding, "file": "../somewhere"}]})
