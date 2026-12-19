"""Drive applied decision hooks through their Python harness and bundled Starlark."""

from __future__ import annotations

import json
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest

from firestorm.bundles.binding import applied_chart
from firestorm.bundles.manifest import build_stormfile, read, write
from firestorm.bundles.runtime import FlowHost, record
from firestorm.plugins.forgejo import Review, parse_pull
from firestorm.statechart import StateChart
from firestorm.watch.efficacy import Activity, Thresholds, scorecard
from firestorm.watch.policy import Policy, decide, verdicts_at_head

FIXTURE = Path(__file__).parent / "fixtures" / "stormfile" / "contact_light" / "Stormfile"
NOW = datetime(2026, 12, 4, 12, tzinfo=UTC)


@pytest.fixture(scope="module")
def applied_directory(tmp_path_factory):
    return write(build_stormfile(FIXTURE), tmp_path_factory.mktemp("decision-bundle"))


@pytest.fixture(scope="module")
def applied(applied_directory):
    bundle = read(applied_directory)
    [flowset] = bundle.manifest["flowsets"]
    hooks = {}
    for target in flowset["flows"]:
        for name, reference in target["decisions"].items():
            # The three mend targets share an adapter and should point to the same hook.
            key = (target["adapter"], name)
            assert hooks.setdefault(key, reference) == reference
    assert set(hooks) == {
        ("review", "turn"),
        ("review", "turn_baseline"),
        ("review", "turn_compat"),
        ("review", "review_sweep"),
        ("review", "auto_rebase"),
        ("review", "review_continuation"),
        ("review", "landing"),
        ("review", "review_status"),
        ("review", "owner_ci_wake"),
        ("review", "verdicts_at_head"),
        ("mend", "turn"),
        ("mend", "follow"),
        ("prime", "follow"),
        ("prime", "catch_up"),
        ("prime", "merge_phase"),
        ("prime", "prime_event_ambient"),
        ("prime", "release_orphan_hold"),
        ("rebase", "conflict_phase"),
        ("watchdog", "score"),
        ("watchdog", "wake"),
        ("watchdog", "cooldown_seconds"),
        ("watchdog", "initial_severity"),
    }
    return bundle, hooks


@pytest.mark.parametrize(
    ("adapter", "clock", "boundary", "waiting", "ready"),
    [
        pytest.param(
            "review", "quiet_seconds", 120,
            ("wait_quiet", "wait", "settling", False, ("scope", "wait_hold", "wait_quiet")),
            ("review", "active", "reviewer", True, ("scope", "wait_hold", "wait_quiet", "review")),
            id="review-quiet-period",
        ),
        pytest.param(
            "mend", "burnin_seconds", 259_200,
            ("burnin", "wait", "burnin", False, ("scope", "open", "burnin")),
            ("burnin", "escalated", "director", False, ("scope", "open", "burnin")),
            id="mend-burn-in",
        ),
    ],
)
def test_pinned_turn_log_replays_across_time_boundary(
    applied, applied_directory, adapter, clock, boundary, waiting, ready,
) -> None:
    bundle, hooks = applied
    turn_ref = hooks[adapter, "turn"]
    ages = (boundary - 1, boundary, boundary + 1)
    observations = [
        {"head_age_seconds": age} if adapter == "review" else
        {"pulls": [{"number": 41, "state": "merged", "changed_seconds_ago": age}]}
        for age in ages
    ]

    def run(pin, rows, threshold):
        chart = applied_chart(pin, turn_ref)
        decisions = [chart.decide(row, {clock: threshold}) for row in rows]
        assert all(type(r["dispatch"]) is bool for r in decisions)
        return [(r["state"], r["_exit"], r["turn"], r["dispatch"], chart.trace(r).path) for r in decisions]

    assert run(bundle, observations, boundary) == [waiting, ready, ready]
    for offset in (1, 2):
        # Save observations only, then reopen the applied pin and recompute its trace.
        saved = json.loads(json.dumps(observations[:offset]))
        restarted = read(applied_directory)
        assert restarted.manifest_id == bundle.manifest_id
        assert run(restarted, [*saved, *observations[offset:]], boundary) == [waiting, ready, ready]
    assert run(bundle, observations, boundary + 1) == [waiting, waiting, ready]


def test_old_strict_review_pin_keeps_reviewing_with_new_host_observations() -> None:
    old_turn = FIXTURE.parent.parent / "review_upgrade" / "review_turn.star"
    chart = StateChart.from_source(old_turn.read_text())
    decision = decide(
        parse_pull({"number": 10}), (), first_seen=NOW - timedelta(hours=1), cases=(), now=NOW,
        policy=Policy("claude-reviewer"), chart=chart, integration_branch=True, open_children=2, requested=True,
    )
    assert (decision.turn, decision.reason, decision.dispatch) == ("reviewer", "ready for review", True)


def test_default_review_landing_returns_director_even_with_live_evidence(applied) -> None:
    bundle, hooks = applied
    chart = applied_chart(bundle, hooks["review", "landing"])
    result = chart.decide({"detailed": True, "delivery": "review-watch", "ci": "success", "direct_approval": True})
    assert (result["turn"], result["action"], result["dispatch"]) == ("director", "director", False)
    assert result["reason"] == "No automatic landing policy is bound"
    assert "landing" not in result
    assert chart.trace(result).path == ("director",)


@pytest.mark.parametrize(
    ("scenario", "turn", "dispatch", "action"),
    [
        ("unrelated", "director", False, ""),
        ("reproduced_at_base", "director", False, ""),
        ("critic_report_without_base_samples", "mender", True, ""),
        ("package_distance_only", "mender", True, ""),
        ("sibling_dependency_changed", "mender", True, ""),
        ("changes_requested", "mender", True, ""),
        ("conflict", "mender", True, ""),
        ("brief", "mender", True, ""),
        ("partly_related", "mender", True, ""),
        ("missing_scope", "mender", True, ""),
        ("compiler_error", "mender", True, ""),
        ("unknown", "mender", True, ""),
        ("legacy_facts", "mender", True, ""),
        ("credential_service", "settling", False, "rerun_ci"),
        ("already_reran", "mender", True, ""),
    ],
)
def test_pinned_mend_ci_decision(applied, scenario, turn, dispatch, action) -> None:
    bundle, hooks = applied
    chart = applied_chart(bundle, hooks["mend", "turn"])
    label = "//app/other:camera_test"
    ci = dict(
        kind="real_bazel_test_failure",
        retryable=False,
        rerun=False,
        failed_targets=[label],
        target_failures_only=True,
        touched_packages=["app/repair"],
        outside_touched_packages=[label],
        ci_unrelated=[label],
        matching_base_failures=[label],
    )
    pull = dict(
        number=41,
        state="open",
        head_sha="head",
        changed_seconds_ago=42,
        mergeable=True,
        labels=[],
        active_hold=False,
        restack="",
        claimed=True,
        ci_state="failure",
        ci_logs=True,
        ci=ci,
        head_age_seconds=42,
        verdicts=[dict(user="critic", state="APPROVED", commit_id="head")],
    )
    facts = {"pulls": [pull]}
    if scenario == "reproduced_at_base":
        ci["ci_unrelated"] = []
        ci["matching_base_failures"] = [label]
    elif scenario in ("package_distance_only", "critic_report_without_base_samples"):
        ci["matching_base_failures"] = []
        if scenario == "package_distance_only":
            ci["ci_unrelated"] = []
    elif scenario == "sibling_dependency_changed":
        ci["changed_inputs"] = [label]
    elif scenario == "changes_requested":
        pull["verdicts"][0]["state"] = "REQUEST_CHANGES"
    elif scenario == "conflict":
        pull["mergeable"] = False
    elif scenario == "brief":
        pull["claimed"] = False
        facts["assigned_pr"] = 41
    elif scenario == "partly_related":
        ci["failed_targets"].append("//app/repair:related_test")
    elif scenario == "missing_scope":
        ci["touched_packages"] = None
    elif scenario == "compiler_error":
        ci["compiler_errors"] = ["error[E0308]: mismatched types"]
    elif scenario == "unknown":
        ci["kind"] = "unknown"
    elif scenario == "legacy_facts":
        pull["ci"] = {key: ci[key] for key in ("kind", "retryable", "rerun", "failed_targets")}
    elif scenario in ("credential_service", "already_reran"):
        pull["ci"] = dict(kind="infra_transient", retryable=True, rerun=scenario == "already_reran", failed_targets=[])
    result = chart.decide(facts)
    assert (result["turn"], result["dispatch"]) == (turn, dispatch)
    assert chart.trace(result).action == action
    if turn == "director":
        assert chart.trace(result).exit == "escalated"
        assert label in result["reason"]


def test_review_verdict_hook_maps_observed_evidence_back_to_forge_reviews(applied) -> None:
    bundle, hooks = applied
    host = FlowHost(bundle)
    approval = Review(
        id=1,
        user="critic",
        state="APPROVED",
        commit_id="old-head",
        dismissed=False,
        body="Reviewed.",
        submitted_at=NOW,
        html_url="",
    )

    def select(*args):
        return host.call(hooks["review", "verdicts_at_head"], *args)

    assert verdicts_at_head([approval], "rebased-head", {"old-head"}, select=select) == {"critic": approval}
    assert verdicts_at_head([approval], "rebased-head", set(), select=select) == {}


@pytest.mark.parametrize(
    ("adapter", "hook", "facts", "expected"),
    [
        (
            "prime",
            "merge_phase",
            {
                "mode": "auto",
                "open": True,
                "owned_base": True,
                "mergeable": True,
                "held": False,
                "restacking": False,
                "approved": True,
                "ci": "success",
            },
            "merge_wait",
        ),
        (
            "prime",
            "merge_phase",
            {
                "mode": "director",
                "open": True,
                "owned_base": True,
                "mergeable": True,
                "held": False,
                "restacking": False,
                "approved": True,
                "ci": "success",
            },
            None,
        ),
        (
            "prime",
            "release_orphan_hold",
            {"enabled": True, "labelled": True, "owned_pull": True, "working": False, "rebasing": False},
            True,
        ),
        (
            "prime",
            "release_orphan_hold",
            {"enabled": True, "labelled": True, "owned_pull": True, "working": False, "rebasing": True},
            False,
        ),
        (
            "prime",
            "prime_event_ambient",
            {"kind": "watchdog_action", "action": "redrive_prime", "has_free_slot": True, "idle": True},
            False,
        ),
        ("rebase", "conflict_phase", {"conflicts": [], "resolver_available": False}, "publish"),
        ("rebase", "conflict_phase", {"conflicts": ["src/file.py"], "resolver_available": True}, "resolve"),
        ("rebase", "conflict_phase", {"conflicts": ["src/file.py"], "resolver_available": False}, "escalate"),
    ],
)
def test_native_decision_functions_receive_records_and_return_policy_choices(
    applied, adapter, hook, facts, expected
) -> None:
    bundle, hooks = applied
    assert FlowHost(bundle).call(hooks[adapter, hook], record(**facts)) == expected


def test_prime_catch_up_preserves_green_and_in_flight_heads(applied) -> None:
    bundle, hooks = applied
    chart = applied_chart(bundle, hooks["prime", "catch_up"])
    facts = {
        "phase": "settled",
        "job": "sv-ktf",
        "catch_up_jobs": ["sv-ktf"],
        "automatic": True,
        "minions": ["mend", "rebase"],
        "state": "open",
        "author": "author",
        "login": "author",
        "head_ref": "arrdem/sv-ktf-task",
        "branch_prefix": "arrdem/sv-ktf-",
        "head_sha": "h",
        "base_ref": "trunk",
        "trusted_ref": "trunk",
        "base_sha": "b",
        "merge_base": "m",
        "mergeable": True,
        "pr": 31,
        "tasks": [{"span": 1, "pr": 31, "base": "trunk", "state": "no_change"}],
        "owner": {"job": "sv-ktf", "state": "open", "head": "arrdem/sv-ktf-task", "base": "trunk"},
        "reviews": [{"user": "critic", "commit_id": "h", "state": "APPROVED", "dismissed": False}],
    }
    for status in ("none", "pending", "running", "warning", "success"):
        assert chart.decide(facts | {"checks": [{"context": "test", "status": status}]})["action"] == "follow"
    red = facts | {"checks": [{"context": "test", "status": "failure"}]}
    assert chart.decide(red | {"reviews": []})["turn"] == "reviewer"
    objection = {"user": "operator", "commit_id": "h", "state": "REQUEST_CHANGES", "dismissed": False}
    assert chart.decide(red | {"reviews": [*facts["reviews"], objection]})["action"] == "follow"
    stopped = {**facts["tasks"][0], "state": "stopped"}
    assert chart.decide(red | {"tasks": [stopped]})["action"] == "follow"
    replay = chart.decide(red)
    assert replay["action"] == "rebase" and not replay["dispatch"]
    assert chart.trace(replay).path == ("assess",)
    assert chart.decide(red | {"phase": "publication"})["action"] == "publish"
    assert chart.decide(red | {"phase": "result", "effect": {"outcome": "rebased"}})["action"] == "next_sweep"


def test_watchdog_scores_observed_activity_and_suppresses_a_recent_alarm(applied) -> None:
    bundle, hooks = applied
    host = FlowHost(bundle)

    def decide(name, *args):
        return host.call(hooks["watchdog", name], *args)

    card = scorecard(
        now=NOW,
        last_merge=None,
        window_start=NOW - timedelta(hours=1),
        activities=[Activity(8, "no_fix", NOW - timedelta(minutes=30), NOW - timedelta(minutes=5))],
        held=[],
        tokens=2,
        plan=[],
        expired_consultations=0,
        on_branch=lambda _: False,
        branch_base=None,
        thresholds=Thresholds(dry_spin_tasks=1),
        decide=decide,
    )
    assert card.dry_tasks == [8]
    assert [alarm["name"] for alarm in card.alarms] == ["dry_spin"]
    first = decide("wake", card.as_dict(), [])
    assert first["keys"] == ["dry_spin:8"]
    assert first["fresh"][0]["target"] == "8"
    assert decide("initial_severity", first["fresh"], True) == "warning"
    assert decide("initial_severity", first["fresh"], False) == "needs_director"
    assert decide("cooldown_seconds") == 7200
    assert decide("wake", card.as_dict(), first["keys"])["fresh"] == []


def test_custom_decisions_use_the_pinned_import_after_source_changes(tmp_path: Path) -> None:
    evidence = tmp_path / "evidence.star"
    evidence.write_text("def eligible(facts):\n    return facts.score >= 4\n")
    (tmp_path / "policy.star").write_text(
        """
load(":evidence.star", "eligible")

def scope(facts):
    if not eligible(facts):
        return step.out_of_scope("score too low")
    return dispatch

def dispatch(facts):
    return step.dispatch(turn = "reviewer", reason = "score accepted")

admission = storm.machine(name = "admission", entry = scope, decision = True)
"""
    )
    (tmp_path / "rule.star").write_text(
        """
load(":evidence.star", "eligible")

def complete(ctx):
    ctx.actions.done(ctx.item.number)

def accept(facts):
    return eligible(facts)

pull = storm.rule(
    name = "tested_pull",
    implementation = storm.function(":rule.star", "complete"),
    attrs = {"repo": attr.repo(mandatory = True), "identity": attr.identity(mandatory = True)},
    decisions = {
        "accept": storm.function(":rule.star", "accept"),
        "admission": storm.machine_ref(":policy.star", "admission"),
    },
)
"""
    )
    stormfile = tmp_path / "Stormfile"
    stormfile.write_text(
        """
load(":rule.star", "pull")

repo = storm.repo(name = "example", forge = "https://forge.invalid", repo = "org/example",
                  clone = "ssh://forge.invalid/org/example.git")
reviewer = storm.identity(login = "critic", token = storm.env_secret("REVIEW_TOKEN"))
watch = pull(name = "pulls", repo = repo, identity = reviewer)
storm.apply([storm.flowset(name = "local", flows = [watch], triggers = [
    storm.trigger(watch, source.forgejo_pulls(repo, reviewer), on = [storm.timer(duration.minutes(1))]),
])])
"""
    )
    directory = write(build_stormfile(stormfile), tmp_path / "bundle")
    evidence.write_text("def eligible(facts):\n    return False\n")
    bundle = read(directory)
    [flowset] = bundle.manifest["flowsets"]
    [watch] = flowset["flows"]
    hooks = watch["decisions"]
    host = FlowHost(bundle)
    chart = applied_chart(bundle, hooks["admission"])

    assert host.call(hooks["accept"], record(score=4)) is True
    rejected = chart.decide({"score": 3})
    assert (rejected["turn"], chart.trace(rejected).path) == ("out_of_scope", ("scope",))
    accepted = chart.decide({"score": 4})
    assert accepted["dispatch"] and chart.trace(accepted).path == ("scope", "dispatch")
