"""Replay repair and recovery decisions without performing the requested effects."""

import json
from pathlib import Path

import pytest
from firestorm.testing.scenario_log import assert_effects
from storm_modules.auto_rebase import assess as assess_integration
from storm_modules.catch_up import assess as assess_topic
from storm_modules.mend_turn import scope
from storm_modules.replay_without_repair import no_repair

from firestorm.bundles.binding import applied_chart
from firestorm.bundles.manifest import read, write
from firestorm.bundles.stormfile import _PRELAYER_PRELUDE
from firestorm.statechart import StateChart

HEAD = "a1" * 20
APPROVAL = {"user": "critic", "state": "APPROVED", "commit_id": HEAD, "dismissed": False, "stale": False}
CHANGE_REQUEST = {**APPROVAL, "state": "REQUEST_CHANGES"}


@pytest.fixture(scope="module")
def captured():
    return json.loads(Path(__file__).with_name("fixtures").joinpath("recovery.json").read_text())


@pytest.fixture
def open_chart(tmp_path):
    def open_pin(entry, name, *, kind):
        # Read back the bundle just as a restarting host would. No checkout
        # lookup is needed after storm_test has captured the shipped sources.
        bundle = read(write(entry.bundle, tmp_path / "pins"))
        return applied_chart(bundle, {"kind": kind, "label": entry.label, "name": name})

    return open_pin


@pytest.fixture
def mend(open_chart):
    return open_chart(scope, "mend_turn", kind="graph_ref")


def snapshots(patches):
    """Apply shallow changes only; nested receipts are complete observations."""
    facts = {}
    for patch in patches:
        facts = facts | patch
        yield facts


def requests(decisions):
    """Project chart directives, not claims that those effects ran."""
    for decision in decisions:
        if decision["dispatch"]:
            yield [dict(action="dispatch", **{key: decision[key] for key in ("pr", "needs") if key in decision})]
        elif decision["_exit"] == "active" and decision["tier"] == "classical":
            fields = ("action", "pr", "approval", "carry_approval")
            yield [{key: decision[key] for key in fields if key in decision}]
        else:
            yield []


def repair_pull(**changes):
    return {
        "number": 1301,
        "state": "open",
        "head_sha": HEAD,
        "mergeable": True,
        "labels": [],
        "verdicts": [],
        "ci_state": "failure",
        "head_age_seconds": 3_600,
        "restack": None,
        "claimed": True,
        "changed_seconds_ago": 3_600,
        "active_hold": False,
        "ci_logs": False,
        "ci": None,
    } | changes


def attempt(state, number=1, *, kind="repair", elapsed=None, detail="", needs=()):
    follow_up = kind == "follow_up"
    return {
        "kind": kind,
        "state": state,
        "attempt": number,
        "elapsed_seconds": elapsed,
        "detail": detail,
        "needs": list(needs),
        "pr": 1301 if follow_up else None,
        "head_sha": HEAD if follow_up else "",
    }


def test_hold_and_red_ci_wait_then_dispatch_once(mend):
    inputs = list(
        snapshots(
            [
                {"pulls": [repair_pull(labels=["wip"])]},
                {"pulls": [repair_pull(head_age_seconds=2 * 3_600)]},
                {"pulls": [repair_pull(head_age_seconds=5 * 3_600)]},
                {"cases": [attempt("running", kind="follow_up")]},
            ]
        )
    )
    decisions = [mend.decide(facts, {"author_login": "author"}) for facts in inputs]
    assert_effects(requests(decisions), [[], [], [{"action": "dispatch", "pr": 1301, "needs": ["ci_failing"]}], []])
    assert [(r["turn"], r["reason"]) for r in decisions] == [
        ("author", "#1301 is labelled wip: someone is changing it"),
        ("review", "#1301 waits for a review"),
        ("mender", "#1301 has ci failing"),
        ("mender", "follow-up on #1301 in flight"),
    ]
    # Identical late red CI still waits under a longer review window.
    delayed = mend.decide(inputs[2], {"verdict_wait_seconds": 6 * 3_600})
    assert_effects(requests([delayed]), [[]])
    assert delayed["turn"] == "review"

    # A strict visible hold does not lapse; the legacy lease does. Review
    # has already asked for changes, so expiry alone makes the work eligible.
    held = repair_pull(labels=["wip"], ci_state="success", verdicts=[CHANGE_REQUEST])
    stale = {"pulls": [held | {"changed_seconds_ago": 13 * 3_600}]}
    assert_effects(
        requests([mend.decide(stale)]), [[{"action": "dispatch", "pr": 1301, "needs": ["changes_requested"]}]]
    )
    strict = mend.decide(stale, {"visible_follow_up_hold": True})
    assert_effects(requests([strict]), [[]])
    assert strict["turn"] == "author"


def test_follow_up_backs_off_and_exhausts_only_at_the_current_head(mend):
    asked = repair_pull(ci_state="success", verdicts=[CHANGE_REQUEST])
    fail = attempt("failed", 2, kind="follow_up", elapsed=60, detail="runner is gone")
    failures = [fail | {"attempt": number} for number in (2, 3, 4)]
    decisions = [
        mend.decide(facts)
        for facts in snapshots(
            [
                {
                    "pulls": [asked],
                    "cases": [attempt("no_change", 2, kind="follow_up", detail="the finding misreads the fixture")],
                },
                {"cases": [fail]},
                {"cases": [fail | {"elapsed_seconds": 1_801}]},
                {"cases": failures},
                {"cases": [row | {"head_sha": "b2" * 20} for row in failures]},
            ]
        )
    ]
    follow_up = [{"action": "dispatch", "pr": 1301, "needs": ["changes_requested"]}]
    assert_effects(requests(decisions), [[], [], follow_up, [], follow_up])
    assert [decisions[i]["reason"] for i in (0, 1, 3)] == [
        "follow-up on #1301 at this head pushed nothing: the finding misreads the fixture",
        "follow-up on #1301 failed; retry after 1800s",
        "follow-up on #1301 failed 3 times: runner is gone",
    ]


def test_repair_backoff_exhaustion_and_explicit_retry(mend):
    first = attempt("failed", elapsed=60)
    second = attempt("failed", 2, elapsed=3_000)
    decisions = [
        mend.decide(facts)
        for facts in snapshots(
            [
                {"cases": [attempt("running")]},
                {"cases": [first]},
                {"cases": [first | {"elapsed_seconds": 1_800}]},
                {"cases": [first, second]},
                {"cases": [first, second, attempt("failed", 3, detail="runner is gone")]},
                {"cases": []},  # Operator retires the failed attempts.
                {"cases": [attempt("no_fix", detail="passes 200 of 200 fresh runs")]},
                {},  # A sweep on the same unchanged facts still offers nothing.
                {"cases": []},  # The explicit retry retired the previous cases.
            ]
        )
    ]
    dispatch = [{"action": "dispatch"}]
    assert_effects(requests(decisions), [[], [], dispatch, [], [], dispatch, [], [], dispatch])
    assert [(r["turn"], r["reason"]) for r in decisions] == [
        ("mender", "repair in flight"),
        ("mender", "attempt 1 failed; retry after 1800s"),
        ("mender", "ready for repair"),
        ("mender", "attempt 2 failed; retry after 3600s"),
        ("director", "repair failed 3 times: runner is gone"),
        ("mender", "ready for repair"),
        ("director", "mender found nothing to repair: passes 200 of 200 fresh runs"),
        ("director", "mender found nothing to repair: passes 200 of 200 fresh runs"),
        ("mender", "ready for repair"),
    ]
    # One successful launch already produced a closed PR; the failure streak
    # has not exhausted the attempt budget and another repair may be offered.
    closed = {"number": 1301, "state": "closed"}
    recovered = mend.decide({"pulls": [closed], "cases": [first, second, attempt("opened", 3)]})
    assert_effects(requests([recovered]), [[{"action": "dispatch"}]])


def test_recorded_ci_inspection_rerun_and_repair(captured, mend):
    facts = list(snapshots(captured["ci"]))
    policy = {"author_login": "claude"}
    decisions = [mend.decide(row, policy) for row in facts]
    inspect = [{"action": "inspect_ci", "pr": 1301}]
    follow = [{"action": "dispatch", "pr": 1301, "needs": ["ci_failing"]}]
    assert_effects(
        requests(decisions), [inspect, [{"action": "rerun_ci", "pr": 1301}], inspect, follow, inspect, follow]
    )
    assert decisions[1]["path"] == ["scope", "open", "review", "ci_triage"]
    assert decisions[-1]["reason"] == "#1301 has ci failing (//projects/foo:gate_test)"
    # Same inspection receipt with an active hold: no rerun request. The
    # service test still checks a hold racing the live rerun at the adapter.
    [pull] = facts[1]["pulls"]
    held = mend.decide(facts[1] | {"pulls": [pull | {"active_hold": True}]}, policy)
    assert_effects(requests([held]), [[]])
    assert held["turn"] == "author"


@pytest.mark.parametrize(
    ("case", "requested", "terminal", "reason"),
    [
        ("conflict", ["observe", "rebase"], "follow", "Catch-up ended: conflict"),
        ("late_ci", ["observe", "rebase", None], "follow", "Catch-up ended: refused"),
        (
            "rebased",
            ["observe", "rebase", "publish"],
            "next_sweep",
            "Observe the new topic head; require fresh CI and review",
        ),
    ],
)
def test_catch_up_observes_publication_and_routes_result(captured, open_chart, case, requested, terminal, reason):
    chart = open_chart(assess_topic, "catch_up_v2", kind="graph_ref")
    # Keep the same policy body and saved library layers, but compile the
    # declaration an installed phased machine would have used.
    old = json.loads(chart.definition)
    old["prelude"] = _PRELAYER_PRELUDE
    old["source"] = old["source"].split("catch_up_v2 = storm.rule(", 1)[0] + (
        'catch_up_v2 = storm.machine(name = "catch_up_v2", entry = assess, args = [Topic], decision = True)\n'
    )
    historical = StateChart.from_definition(json.dumps(old), "catch_up_v2")
    assert chart.arity == historical.arity == 1
    assert chart.entries == historical.entries == ("assess",)
    assert chart.observation_fields == historical.observation_fields
    decisions = []
    for facts in snapshots(captured["catch_up_" + case]):
        result = chart.decide(facts)
        previous = historical.decide(facts)
        assert result == previous
        assert chart.trace(result).observation_json == historical.trace(previous).observation_json
        decisions.append(result)
    assert_effects(requests(decisions), [[{"action": action}] if action else [] for action in [*requested, None]])
    assert (decisions[-1]["action"], decisions[-1]["reason"]) == (terminal, reason)
    if case == "late_ci":
        assert (decisions[-2]["action"], decisions[-2]["reason"]) == ("follow", "Keep green or pending heads unchanged")


def test_same_integration_conflict_can_route_repair_or_return_to_review(open_chart):
    stock = open_chart(assess_integration, "auto_rebase_v1", kind="graph_ref")
    alternate = open_chart(no_repair, "replay_without_repair", kind="graph_ref")
    pull = {
        "pr": 1192,
        "head_sha": HEAD,
        "base_sha": "b2" * 20,
        "method": "fast-forward-only",
        "mergeable": False,
        "owner_can_repair": True,
        "login": "critic",
        "effects": {},
    }
    # Feed only the acknowledged observations at this fixed pair, in their
    # actual order. Never replay the recorded route receipt after divergence.
    history = [{"effects": {}}]
    for action, receipt in (
        ("observe_restack", {"awaiting": False}),
        ("observe_approval", {"outcome": "observed", "reviews": [APPROVAL], "checks": []}),
        ("replay", {"outcome": "conflict"}),
        ("observe_git", {"clean": False}),
        ("route_conflict", {"outcome": "queued"}),
    ):
        history.append({"effects": history[-1]["effects"] | {action: receipt}})

    def decisions(chart, rows):
        return [chart.decide(pull | row) for row in rows]

    prefix = [
        [{"action": "observe_restack"}],
        [{"action": "observe_approval"}],
        [{"action": "replay", "carry_approval": True}],
    ]
    baseline = decisions(stock, history)
    assert_effects(
        requests(baseline),
        [*prefix, [{"action": "observe_git"}], [{"action": "route_conflict", "approval": "review"}], []],
    )
    assert baseline[-1]["reason"] == "Conflict handling is complete for this sweep"
    refused = decisions(alternate, history[:4])
    assert_effects(requests(refused), [*prefix, []])
    assert (refused[-1]["action"], refused[-1]["reason"]) == (
        "continue",
        "Leave conflict resolution to the reviewer",
    )
