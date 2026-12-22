"""A prime's efficacy watchdog over a real supervising service: its scorecard sampled at no model cost
and the auditor woken once per alarm, the dossier it is handed, and the bounded actions its
authority allows."""

from __future__ import annotations

import asyncio
import hashlib
import json
from copy import deepcopy
from dataclasses import replace
from datetime import timedelta
from pathlib import Path

import pytest
from test_supervise import GOAL, NOW, TRUNK, WORKING, Rig, pull

from firestorm.bundles.binding import active_bundles
from firestorm.bundles.manifest import digest, install
from firestorm.watch import commands
from firestorm.watch.audit_operations import AUDIT_OPERATIONS
from firestorm.watch.cases import read_efficacy
from firestorm.watch.efficacy import SamplingPolicy
from firestorm.watch.watchdog import Watchdog


def dry_run(tmp_path: Path, tasks: int = 5, *, authority: str | None = None) -> tuple[Rig, str]:
    """A prime whose first tasks all ended without a pull request; with an authority, one whose
    source runs a model auditor on its alarms."""
    rig = Rig(tmp_path)
    if authority:
        cfg = rig.web.storm_configuration("sv-netauth")
        rig.web.revise_storm_configuration(
            "sv-netauth",
            expected_revision=cfg["revision"],
            options={**cfg["options"], "watchdog": {"authority": authority}},
            note="An auditor",
        )
    head = rig.start()
    rig.ask(head, "create_branch", branch=WORKING)
    for number in range(1, tasks + 1):
        rig.ask(head, "spawn_task", title=f"Task {number}", brief="b", base=WORKING)
        rig.tick(60 * number)
        [implementer] = [
            launch["activation_id"]
            for launch in rig.runners.launched
            if launch["role"] == "mender" and launch["task_ref"].startswith(f"span:{number}@")
        ]
        rig.web.record_repair(
            command_id=f"r{number}",
            activation_id=implementer,
            span=number,
            outcome="no_fix",
            summary="Pushed a private checkpoint.",
            root_cause="c",
            evidence=[],
        )
        rig.tick(60 * number + 30, sweep=False)
    return rig, head


def test_the_watchdog_scores_a_dry_run_and_wakes_its_auditor_once(tmp_path: Path) -> None:
    rig, _head = dry_run(tmp_path)
    watchdog = Watchdog(rig.service.work, on_branch=lambda _sha: True)
    first = watchdog.sample(NOW + timedelta(hours=1))
    assert [alarm["name"] for alarm in first.card.alarms] == ["dry_spin"]
    assert first.card.dry_tasks == [1, 2, 3, 4, 5] and first.wake
    # The same alarm again is not news: the auditor is not woken twice for it.
    assert not watchdog.sample(NOW + timedelta(hours=1, minutes=15)).wake
    dossier = watchdog.dossier(first.card)
    assert "## Alarms\n- dry_spin: 5 tasks ended without a pull request" in dossier
    assert GOAL.split("\n")[0] in dossier
    assert "| 5 | no_fix |  | Task 5 | Pushed a private checkpoint. |" in dossier


def test_an_unrelated_merge_does_not_reset_a_cause_cooldown(tmp_path: Path, monkeypatch):
    rig, _head = dry_run(tmp_path, tasks=1)
    work = rig.service.work
    watchdog = Watchdog(work)
    at = NOW + timedelta(hours=4)
    original = watchdog.gather(at)
    original.alarms = [{"name": "escalation_churn", "detail": "Parked #1668"}]
    original.director_parked = [1668]
    monkeypatch.setattr(watchdog, "gather", lambda now, **_options: replace(original, last_merge=now.isoformat()))
    first = watchdog.sample(at)
    duplicate = watchdog.sample(at + timedelta(minutes=15))
    again = watchdog.sample(at + timedelta(hours=2))
    assert first.wake and not duplicate.wake and again.wake
    assert first.key == duplicate.key == again.key


def test_watchdog_credits_first_parent_debt_reduction_and_names_neglected_smallest_ledger(
    tmp_path: Path,
    monkeypatch,
):
    rig = Rig(tmp_path)
    rig.start()
    work = rig.service.work
    job = work.config.id
    now = NOW + timedelta(hours=8)
    at = now - timedelta(hours=1)
    landed = "a" * 40
    work.records.add_branch(job, WORKING, "trunk", TRUNK, NOW)
    work.records.event(job, f"Merged #55 into {WORKING} at {landed}", at + timedelta(seconds=1))
    work.records.add_task(job, title="Small follow-up", brief="Finish small", base=WORKING, pr=55, now=NOW)
    work.records.close_task(job, 1, "no_change", "CI attribution", NOW + timedelta(hours=2))
    work.records.put_signature(job, 55, json.dumps(["open", "b" * 40, False, [], "failure"]))
    work.records.add_task(job, title="Other work", brief="Fix large", base=WORKING, now=at)
    monkeypatch.setattr(work, "_debt_rows", lambda: {"small": ["a"], "large": ["b"] * 6})
    monkeypatch.setattr(
        work.ledgers,
        "status",
        lambda _job: [{"name": "small", "state": "tracked", "ref": WORKING, "tracked_at": NOW.isoformat()}],
    )
    monkeypatch.setattr(
        work.ledgers,
        "burndown",
        lambda _job, _ref: {
            "commits": [
                {"sha": landed, "committed_at": at.isoformat()},
                {"sha": TRUNK, "committed_at": NOW.isoformat()},
            ],
            "series": [
                {"name": "large", "points": [[0, 6, 66.7], [1, 9, 100.0]]},
                {"name": "small", "points": [[0, 1, 100.0], [1, 1, 100.0]]},
                {"name": "retired", "state": "untracked", "points": [[0, 0, 0.0], [1, 5, 100.0]]},
            ],
        },
    )
    watchdog = Watchdog(work)
    sampled = watchdog.gather(now)
    assert sampled.ledger_reduction == 3
    [stall] = [alarm for alarm in sampled.alarms if alarm["name"] == "priority_stall"]
    assert "small" in stall["detail"] and "#55" in stall["recommendation"]
    work.records.put_signature(job, 55, json.dumps(["open", "c" * 40, True, [], "running"]))
    assert all(alarm["name"] != "priority_stall" for alarm in watchdog.gather(now).alarms)


def test_the_auditor_acts_only_as_far_as_its_authority_goes(tmp_path: Path) -> None:
    rig, head = dry_run(tmp_path, tasks=1)
    watchdog = Watchdog(rig.service.work, on_branch=lambda _sha: True)
    rig.ask(head, "spawn_task", title="Stuck", brief="b", base=WORKING)
    rig.tick(200)
    act = lambda authority, action, payload: asyncio.run(watchdog.act(authority, action, payload, NOW))  # noqa: E731
    with pytest.raises(ValueError, match="refused: prune_deadlock needs more than the advise authority"):
        act("advise", "prune_deadlock", {"stop_tasks": [2]})
    # A finding that needs the director reaches them.
    assert act(
        "advise",
        "report_finding",
        {
            "severity": "needs_director",
            "summary": "Tasks end without pull requests.",
            "evidence": "5 no_fix",
            "recommendation": "Re-drive.",
        },
    ).startswith("recorded")
    assert "Efficacy watchdog finding" in [item["title"] for item in rig.web.needs_attention()]
    # Steering frees a dead task's token even if a later item in the command fails.
    with pytest.raises(ValueError, match="invalid literal"):
        act("steer", "prune_deadlock", {"stop_tasks": [2, "not a task"], "note": "dead for six hours"})
    assert rig.dispatch.watches.q.dispatch_task(watch_id="sv-netauth", task=2).state == "stopped"
    with pytest.raises(ValueError, match="needs more than the steer authority"):
        act("steer", "redrive_prime", {"amendment": "x"})
    # Re-driving amends the goal, and the prime starts again on a fresh session with it.
    act(
        "redrive",
        "redrive_prime",
        {"amendment": "Merge partial migrations into the working branch.", "reason": "dry spin"},
    )
    assert "Watchdog amendment" in rig.web.storm_configuration("sv-netauth")["options"]["goal"]
    rig.tick(300)
    assert head in rig.runners.stopped


def test_the_auditor_releases_a_thrashing_plan_item_through_tattle(tmp_path: Path) -> None:
    rig, _head = dry_run(tmp_path, tasks=1)
    plan = tmp_path / "ledgers" / "sv-netauth" / "plan.jsonl"
    plan.parent.mkdir(parents=True, exist_ok=True)
    plan.write_text(
        "".join(
            json.dumps({"v": 1, "ts": "2026-11-22T11:00:00.000Z", "by": "head:sv-netauth", **line}) + "\n"
            for line in (
                {"event": "queued", "item": "ship-owner", "depends": [], "done": "Land it."},
                {"event": "claimed", "item": "ship-owner"},
            )
        )
    )
    watchdog = Watchdog(rig.service.work, on_branch=lambda _sha: True)
    said = asyncio.run(
        watchdog.act(
            "steer",
            "prune_deadlock",
            {"release_plan_items": ["ship-owner"], "note": "thrashed without integrating"},
            NOW,
        )
    )
    assert said == "released plan item ship-owner"
    last = json.loads(plan.read_text().splitlines()[-1])
    assert (last["event"], last["item"], last["by"]) == ("released", "ship-owner", "firestorm-watchdog")


def test_a_prime_samples_its_scorecard_and_tells_the_director_of_a_new_alarm_once(tmp_path: Path) -> None:
    """The prime's own sweep samples its scorecard every fifteen minutes, at no model cost. A new alarm
    is recorded as a finding with the dossier as its evidence, and the director is told, once."""

    rig, _head = dry_run(tmp_path)
    rig.tick(20 * 60)
    seen = read_efficacy(rig.dispatch_path, "sv-netauth")
    assert [alarm["name"] for alarm in seen["sample"]["card"]["alarms"]] == ["dry_spin"]
    [finding] = seen["findings"]
    assert finding["severity"] == "needs_director" and finding["summary"].startswith("dry_spin: 5 tasks ended")
    assert finding["evidence"].startswith("# Efficacy dossier: sv-netauth")
    [incident] = [item for item in rig.web.needs_attention() if item.get("kind") == "efficacy_finding"]
    assert incident["state"] == "incident" and incident["dedupe_key"] == str(finding["id"])
    assert auditor_of(rig) == []
    rig.tick(40 * 60)
    assert len(read_efficacy(rig.dispatch_path, "sv-netauth")["findings"]) == 1


def test_a_prime_that_has_finished_is_not_sampled(tmp_path: Path) -> None:
    """A finished prime has no run left to land: scoring it only tells the director about history."""

    rig, head = dry_run(tmp_path)
    rig.ask(head, "finish", summary="Done as far as it goes.")
    rig.tick(10 * 60)
    rig.tick(40 * 60)
    seen = read_efficacy(rig.dispatch_path, "sv-netauth")
    assert seen["findings"] == [] and "Efficacy watchdog finding" not in [i["title"] for i in rig.web.needs_attention()]


def test_an_integration_is_checked_against_the_branch_as_fetched(tmp_path: Path) -> None:
    """An integration on the working branch's newest head is landed work. The watch's clone may not
    hold that head yet: the branch is fetched before its history is read, or every recent merge would
    read as a fake closure."""

    rig, _head = dry_run(tmp_path, tasks=1)
    landed = "a" * 40
    plan = tmp_path / "ledgers" / "sv-netauth" / "plan.jsonl"
    plan.parent.mkdir(parents=True, exist_ok=True)
    plan.write_text(
        "".join(
            json.dumps({"v": 1, "ts": "2026-11-22T12:30:00.000Z", "by": "head:sv-netauth", **line}) + "\n"
            for line in (
                {"event": "queued", "item": "ship-owner", "depends": [], "done": "Land it."},
                {"event": "integrated", "item": "ship-owner", "sha": landed},
            )
        )
    )
    rig.checkout.descends.add((landed, TRUNK))  # the clone, once fetched, has it on the branch's head
    rig.forgejo.branches[WORKING] = "e" * 40  # the forge's head, which the clone has not fetched
    card = Watchdog(rig.service.work).gather(NOW + timedelta(hours=1))
    assert card.fake_closures == []


def test_an_integration_named_by_an_abbreviated_sha_is_landed_work(tmp_path: Path) -> None:
    """A plan names a merge as the forge shows it, ten characters long; git names the merge base in
    full. The abbreviation is the same commit, not a fake closure."""

    rig, _head = dry_run(tmp_path, tasks=1)
    landed = "a" * 40
    plan = tmp_path / "ledgers" / "sv-netauth" / "plan.jsonl"
    plan.parent.mkdir(parents=True, exist_ok=True)
    plan.write_text(
        "".join(
            json.dumps({"v": 1, "ts": "2026-11-22T12:30:00.000Z", "by": "head:sv-netauth", **line}) + "\n"
            for line in (
                {"event": "queued", "item": "ship-owner", "depends": [], "done": "Land it."},
                {"event": "integrated", "item": "ship-owner", "sha": landed[:10]},
            )
        )
    )
    rig.checkout.descends.add((landed, TRUNK))
    card = Watchdog(rig.service.work).gather(NOW + timedelta(hours=1))
    assert card.fake_closures == []


def test_a_pull_request_merged_after_its_task_was_stopped_is_still_the_runs_merge(tmp_path: Path) -> None:
    """A head may stop a task while its pull request is still open; the pull request can merge anyway.
    That merge is landed work: the task is marked merged, and the scorecard counts it."""

    rig, head = dry_run(tmp_path, tasks=0)
    rig.ask(head, "spawn_task", title="Task", brief="b", base=WORKING)
    rig.tick(60)
    rig.ask(head, "stop_task", task=1, reason="superseded")
    rig.tick(70)
    assert rig.dispatch.watches.q.dispatch_task(watch_id="sv-netauth", task=1).state == "stopped"
    repo = rig.service.config.repo
    rig.forgejo.pulls[1401] = pull(
        1401, head_ref="arrdem/sv-netauth-1-task", base_ref=WORKING, author="claude", head_repo=repo, base_repo=repo
    )
    rig.tick(80)
    assert rig.service.work.records.task("sv-netauth", 1).pr == 1401
    rig.forgejo.pulls[1401] = replace(rig.forgejo.pulls[1401], state="closed", merged=True)
    rig.tick(90)
    row = rig.dispatch.watches.q.dispatch_task(watch_id="sv-netauth", task=1)
    assert (row.state, row.detail) == ("merged", f"#1401 merged into {WORKING}")
    assert Watchdog(rig.service.work, on_branch=lambda _sha: True).gather(NOW + timedelta(hours=1)).last_merge


def auditor_of(rig: Rig) -> list[dict]:
    return [launch for launch in rig.runners.launched if launch["role"] == "watchdog"]


def test_a_new_alarm_wakes_the_model_auditor_once_with_its_dossier(tmp_path: Path) -> None:
    """A prime whose source names a watchdog authority has a model auditor woken on each new alarm:
    a bounded session, handed the dossier and told its authority. The same alarm does not wake it again."""
    rig, head = dry_run(tmp_path, authority="steer")
    rig.tick(20 * 60)
    [initial] = read_efficacy(rig.dispatch_path, "sv-netauth")["findings"]
    assert initial["severity"] == "warning" and initial["summary"].startswith("dry_spin:")
    assert initial["evidence"].startswith("# Efficacy dossier: sv-netauth")
    assert not any(item.get("kind") == "efficacy_finding" for item in rig.web.needs_attention())
    [auditor] = auditor_of(rig)
    head_launch = next(launch for launch in rig.runners.launched if launch["activation_id"] == head)
    assert auditor["model_config"]["model"] == head_launch["model_config"]["model"]
    assert auditor["model_config"]["budget"]["max_elapsed_seconds"] == 900
    assert auditor["forge_file"] is None and "ledger_home" not in auditor
    prompt = rig.runners.prompts[auditor["activation_id"]]
    assert "Your authority is steer" in prompt and initial["evidence"] in prompt
    assert "`prune_deadlock`" in prompt and "`redrive_prime`" not in prompt

    commands.submit_audit_command(
        rig.web,
        command_id="escalate",
        activation_id=auditor["activation_id"],
        action="report_finding",
        payload={"severity": "needs_director", "summary": "Needs a director decision"},
    )
    rig.tick(21 * 60)
    escalation, unchanged = read_efficacy(rig.dispatch_path, "sv-netauth")["findings"]
    assert escalation["severity"] == "needs_director" and unchanged == initial
    [incident] = [item for item in rig.web.needs_attention() if item.get("kind") == "efficacy_finding"]
    assert incident["state"] == "incident" and incident["dedupe_key"] == str(escalation["id"])
    rig.tick(40 * 60)
    assert len(auditor_of(rig)) == 1


def test_failed_auditor_launch_retries_the_dossier_during_cooldown(tmp_path: Path, monkeypatch) -> None:
    rig, _head = dry_run(tmp_path, authority="advise")
    launch = rig.runners.launch

    def fail_auditor_once(**kwargs):
        if kwargs.get("role") == "watchdog":
            monkeypatch.setattr(rig.runners, "launch", launch)
            raise OSError("auditor runner temporarily unavailable")
        return launch(**kwargs)

    monkeypatch.setattr(rig.runners, "launch", fail_auditor_once)
    rig.tick(20 * 60)
    job = "sv-netauth"
    seen = read_efficacy(rig.dispatch_path, job)
    [initial] = seen["findings"]
    assert initial["severity"] == "warning" and seen["sample"]["woke"]
    assert auditor_of(rig) == []
    [failed] = rig.service.work.records.audits(job)
    assert failed.state == "failed" and "runner temporarily unavailable" in failed.detail

    # A fresh watch service still retries the original dossier even though the alarm itself is in cooldown.
    rig.service = rig.make(job)
    rig.tick(40 * 60)
    [auditor] = auditor_of(rig)
    assert initial["evidence"] in rig.runners.prompts[auditor["activation_id"]]
    seen = read_efficacy(rig.dispatch_path, job)
    assert seen["findings"] == [initial] and not seen["sample"]["woke"]
    assert not any(item.get("kind") == "efficacy_finding" for item in rig.web.needs_attention())

    rig.settle(auditor["activation_id"])
    rig.tick(60 * 60)
    assert len(auditor_of(rig)) == 1  # A successful handoff is not retried again.


def test_historical_sampling_slots_keep_their_abi_and_missing_slots_use_installed_rules(tmp_path: Path) -> None:
    rig = Rig(tmp_path, visible_hold=True)
    [stock] = active_bundles(tmp_path)
    bundle = replace(stock, manifest=deepcopy(stock.manifest))
    manifest = bundle.manifest
    [auditor] = [
        target
        for deployment in bundle.iter_deployments()
        for target in deployment.targets
        if target["adapter"] == "watchdog"
    ]
    label = auditor["decisions"]["score"]["label"]
    # The saved prompt predates the generated help input.
    auditor["inputs"]["auditor"] = ["job", "dossier", "authority"]
    # Use the same label but pin a different layer with the historical positional ABI.
    historical = """\
def score(facts):
    return dict(facts.card, held = 0, running = 0, starved = False, idle = [], thrash = [],
                director_parked = [], parked_tasks = [], alarms = [{"name": "dry_spin", "detail": "pinned"}])

def wake(card, recent):
    alarms = [dict(a, target = "saved", recommendation = "look") for a in card["alarms"]]
    key = "dry_spin:saved"
    return {"alarms": alarms, "fresh": [] if key in recent else alarms, "keys": [key]}

def cooldown_seconds():
    return 600

def initial_severity(alarms, has_auditor):
    return "info" if has_auditor and alarms[0]["target"] == "saved" else "needs_director"
"""
    key = digest(historical)
    template = "Pinned audit for {{ job }} ({{ authority }}): {{ dossier }}"
    prompt_key = digest(template)
    actor = auditor["attr"]["auditor"]
    actor["template"]["digest"] = prompt_key
    actor["budget"]["elapsed"]["seconds"] = 1200
    manifest["modules"][label] = key
    manifest["layers"] = sorted([*manifest["layers"], key, prompt_key])
    auditor["decisions"] = {
        name: {"kind": "function", "label": label, "name": name}
        for name in ("score", "wake", "cooldown_seconds", "initial_severity")
    }
    bundle = replace(bundle, layers=stock.layers | {key: historical, prompt_key: template})
    install(
        bundle,
        tmp_path,
        environ={"FIRESTORM_AUTHOR_TOKEN": "a", "FIRESTORM_REVIEWER_TOKEN": "r", "FIRESTORM_MIDDEN_TOKEN": "m"},
        read_1password=lambda _: True,
    )
    rig.start()
    work = rig.service.work
    assert work.config.watchdog_authority == "redrive"
    watchdog = Watchdog(work)
    at = NOW + timedelta(hours=1)
    first = watchdog.sample(at)
    duplicate = watchdog.sample(at + timedelta(minutes=9))
    again = watchdog.sample(at + timedelta(minutes=10))
    assert first.key == duplicate.key == again.key == '["dry_spin:saved"]'
    expected = {"name": "dry_spin", "detail": "pinned", "target": "saved", "recommendation": "look"}
    assert first.fresh == again.fresh == [expected]
    assert first.wake and not duplicate.wake and again.wake
    last = work.service.store.q.latest_efficacy_sample(watch_id=work.config.id)
    assert (json.loads(last.card), last.alarm_key, last.woke) == (again.card.as_dict(), again.key, 1)
    assert watchdog.initial_severity(first.fresh, has_auditor=True) == "info"

    # A saved bundle lacking just this slot uses the installed graph, not a same-named function in its own layer.
    partial = SamplingPolicy(
        bundle, {name: ref for name, ref in auditor["decisions"].items() if name != "initial_severity"}
    )
    assert partial.decide("initial_severity", first.fresh, True) == "warning"
    assert watchdog.initial_severity(first.fresh, has_auditor=True) == "info"

    # The launch uses the actor from that same binding, not the fallbacks.
    [launch] = auditor_of(rig)
    activation = launch["activation_id"]
    packet = rig.dispatch.watches.packet(activation)
    assert packet["actor"]["manifest_id"] == rig.service.bound.manifest_id
    assert packet["actor_profile_revision"] == 0  # The actor comes from a bundle, not a saved profile row.
    assert packet["prompt"].startswith("Pinned audit for sv-netauth (redrive): # Efficacy dossier: sv-netauth")
    assert launch["model_config"]["model"] == "gpt-6.1-sol"
    assert launch["model_config"]["budget"]["max_elapsed_seconds"] == 1200
    # The supervisor's existing audit ceiling still applies to explicit actor budgets.
    asyncio.run(work._tend_auditors(NOW + timedelta(minutes=15)))
    assert work.records.audit(activation).state == "failed"


def test_typed_wake_requires_a_handoff_before_auditor_receipts(tmp_path: Path) -> None:
    rig = Rig(tmp_path, visible_hold=True)
    rig.start()
    source = """\
def _wake(card, recent):
    alarm = {"name": "dry_spin", "detail": "pinned", "target": "saved", "recommendation": "look"}
    return {"alarms": [alarm], "fresh": [alarm], "keys": ["dry_spin:saved"]}

wake = storm.rule(name = "wake", arguments = [storm.provider("dict"), storm.provider("list")],
                  graph = {"run": storm.node(_wake, storm.provider("dict"))})
"""
    layer = digest(source)
    label = "//test:wake.star"
    bound = rig.service.bound
    bundle = replace(
        bound.bundle,
        manifest=bound.bundle.manifest | {"modules": bound.bundle.manifest["modules"] | {label: layer}},
        layers=bound.bundle.layers | {layer: source},
    )
    policy = SamplingPolicy(bundle, {"wake": {"kind": "graph_ref", "label": label, "name": "wake"}})
    rig.service.bound = replace(bound, efficacy_policy=policy)
    store = rig.service.store
    before = store.q.latest_efficacy_sample(watch_id=rig.service.config.id)
    with pytest.raises(ValueError, match="does not bind the host's spawn_actor effect"):
        Watchdog(rig.service.work).sample(NOW + timedelta(hours=1))
    assert store.q.latest_efficacy_sample(watch_id=rig.service.config.id) == before
    assert not auditor_of(rig)


@pytest.mark.parametrize(("busy", "severity"), [(False, "info"), (True, "warning"), (False, "needs_director")])
def test_a_watchdog_finding_is_recorded_without_waking_the_prime(tmp_path: Path, busy, severity) -> None:
    rig, head = dry_run(tmp_path, authority="advise")
    rig.tick(20 * 60)
    [auditor] = auditor_of(rig)
    if busy:
        rig.ask(head, "spawn_task", title="Still working", brief="b", base=WORKING)
        rig.tick(20 * 60 + 10)
    rig.settle(head)
    rig.tick(21 * 60)  # Deliver task/efficacy updates before the independent idle check.
    rig.settle(head)
    rig.tick(21 * 60 + 1)  # Deliver any first idle wake, which must still work.
    before = rig.told(head)
    work = rig.service.work
    [case] = work._heads_running()
    assert work._idle(case) is not busy

    commands.submit_audit_command(
        rig.web,
        command_id="finding",
        activation_id=auditor["activation_id"],
        action="report_finding",
        payload={"severity": severity, "summary": "An observation, not an action"},
    )
    rig.settle(head)
    rig.tick(22 * 60)
    [echo] = [row for row in work.records.events(work.config.id) if "watchdog asked report_finding" in row.text]
    assert echo.ambient and "recorded finding" in echo.text
    assert rig.told(head) == before
    assert any(
        finding["summary"] == "An observation, not an action"
        for finding in read_efficacy(rig.dispatch_path, work.config.id)["findings"]
    )
    work.records.event(work.config.id, "New actionable evidence", NOW + timedelta(minutes=23))
    rig.tick(23 * 60)
    assert echo.text in rig.told(head)[len(before):]


def test_the_auditor_acts_through_its_tool_only_as_far_as_its_authority_goes(tmp_path: Path) -> None:
    assert AUDIT_OPERATIONS.keys() == Watchdog._handlers.keys()

    rig, head = dry_run(tmp_path, authority="steer")
    rig.ask(head, "spawn_task", title="Stuck", brief="b", base=WORKING)
    rig.tick(200)
    rig.tick(20 * 60)
    auditor = auditor_of(rig)[0]["activation_id"]
    # Intake accepts the raw object: numeric strings and extra fields are not Pi-schema validated.
    payload = {"stop_tasks": ["6"], "note": "dead for six hours", "extra": True}
    request = {"command_id": "w1", "action": "prune_deadlock", "payload": payload}
    assert not commands.submit_audit_command(rig.web, activation_id=auditor, **request)["duplicate"]
    queued = rig.web.wq.job_command(id="w1")
    assert queued.action == "watchdog.prune_deadlock" and json.loads(queued.payload) == payload
    expected_digest = hashlib.sha256(json.dumps([queued.action, payload], sort_keys=True).encode()).hexdigest()
    assert queued.payload_hash == expected_digest
    reordered = {**request, "payload": dict(reversed(tuple(payload.items())))}
    assert commands.submit_audit_command(rig.web, activation_id=auditor, **reordered)["duplicate"]
    with pytest.raises(ValueError, match="not a live watchdog"):
        commands.submit_audit_command(rig.web, activation_id=head, **request)
    with pytest.raises(ValueError, match="the watchdog's actions are report_finding, prune_deadlock, redrive_prime"):
        commands.submit_audit_command(rig.web, activation_id=auditor, **(request | {"action": "stop_task"}))
    commands.submit_audit_command(
        rig.web,
        command_id="w2",
        activation_id=auditor,
        action="redrive_prime",
        payload={"amendment": "x", "reason": "y"},
    )
    # An old pending row with an unknown suffix still settles on the audit route.
    with rig.web.db:
        rig.web.wq.insert_job_command(
            id="old",
            job_id="sv-netauth",
            activation_id=auditor,
            action="watchdog.stop_task",
            payload='{"task":6}',
            payload_hash="old",
        )
    rig.settle(head)
    rig.tick(21 * 60)
    assert rig.dispatch.watches.q.dispatch_task(watch_id="sv-netauth", task=6).state == "stopped"
    told = "\n".join(text for _key, text in rig.runners.messages.get(auditor, []))
    assert "prune_deadlock (w1): task 6 is stopped" in told
    assert "redrive_prime (w2): refused: redrive_prime needs more than the steer authority" in told
    assert "stop_task (old): refused: stop_task needs more than the steer authority" in told
    assert told.index("(w1)") < told.index("(w2)") < told.index("(old)")
    assert rig.web.wq.job_command(id="old").taken_at is not None
    # Unlike a finding, a state-changing action qualifies to wake the prime.
    work = rig.service.work
    [echo] = [row for row in work.records.events(work.config.id) if "watchdog asked prune_deadlock" in row.text]
    assert not echo.ambient and "task 6 is stopped" in echo.text
    assert echo.text in rig.told(head)


@pytest.mark.parametrize("provider_failed", [False, True])
def test_the_auditor_ends_when_it_settles(tmp_path: Path, provider_failed: bool) -> None:
    rig, _head = dry_run(tmp_path, authority="advise")
    rig.tick(20 * 60)
    auditor = auditor_of(rig)[0]["activation_id"]
    rig.settle(auditor)
    rig.runners.summaries[auditor]["settled_model_error_sequence"] = 1 if provider_failed else None
    rig.tick(21 * 60)
    assert rig.web.console_session(auditor)["status"] == "archived"
    audit = rig.service.work.records.audit(auditor)
    assert (audit.state, audit.detail) == (
        ("failed", "model turn failed") if provider_failed else ("finished", "the audit settled")
    )


def test_a_merge_the_prime_was_told_of_is_the_runs_last_merge_whatever_its_task(tmp_path: Path) -> None:
    """A merge Firestorm made, or saw, is in the prime's record even when no open task took it: the
    scorecard counts from it."""
    rig, _head = dry_run(tmp_path, tasks=1)
    merged_at = NOW + timedelta(minutes=50)
    rig.service.work.records.event(
        "sv-netauth", f"Merged #1628 into {WORKING}: approved at its head and CI green.", merged_at
    )
    rig.service.work.records.event(
        "sv-netauth", "#1629 fix: change (a into b) is merged at 1234567890", merged_at - timedelta(minutes=5)
    )
    card = Watchdog(rig.service.work, on_branch=lambda _sha: True).gather(NOW + timedelta(hours=1))
    assert card.last_merge == merged_at.isoformat()


def test_a_squash_merged_head_the_prime_was_told_of_is_landed_work(tmp_path: Path) -> None:
    """A squash merge rewrites a pull request's head into a new commit on the branch: the head the plan
    names is never the branch's ancestor. Firestorm recorded both when it merged; either is landed."""
    rig, _head = dry_run(tmp_path, tasks=1)
    rig.service.work.records.event(
        "sv-netauth",
        f"#1641 fix: change (task into {WORKING}) is merged at 9e1c0ffee5 (head 6ab4b7225a)",
        NOW + timedelta(minutes=40),
    )
    plan = tmp_path / "ledgers" / "sv-netauth" / "plan.jsonl"
    plan.parent.mkdir(parents=True, exist_ok=True)
    plan.write_text(
        "".join(
            json.dumps({"v": 1, "ts": f"2026-11-22T12:4{n}:00.000Z", "by": "head:sv-netauth", **line}) + "\n"
            for n, line in enumerate(
                [
                    {"event": "queued", "item": "owner-a", "depends": [], "done": "A."},
                    {"event": "integrated", "item": "owner-a", "sha": "6ab4b7225a"},
                    {"event": "queued", "item": "owner-b", "depends": [], "done": "B."},
                    {"event": "integrated", "item": "owner-b", "sha": "9e1c0ffee5"},
                    {"event": "queued", "item": "owner-c", "depends": [], "done": "C."},
                    {"event": "integrated", "item": "owner-c", "sha": "deadbeef12"},
                ]
            )
        )
    )
    card = Watchdog(rig.service.work).gather(NOW + timedelta(hours=1))
    assert [entry["item"] for entry in card.fake_closures] == ["owner-c"]
