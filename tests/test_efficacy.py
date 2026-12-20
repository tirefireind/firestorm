"""The Efficacy Scorecard trips on each failure a prime's run has shown, and stays quiet on a run
that is landing work."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone

import pytest

from firestorm.watch.efficacy import Activity, Held, PlanEvent, SamplingPolicy, Thresholds, scorecard

NOW = datetime(2026, 11, 29, 18, 0, tzinfo=timezone.utc)
BASE = "b" * 40


def hours(n: float) -> datetime:
    return NOW - timedelta(hours=n)


def card(**changes):
    inputs = dict(
        now=NOW,
        last_merge=hours(1),
        window_start=hours(24),
        activities=[],
        held=[],
        tokens=10,
        plan=[],
        expired_consultations=0,
        on_branch=lambda sha: sha.startswith("a"),
        branch_base=BASE,
    )
    return scorecard(**{**inputs, **changes})


def alarms(result) -> list[str]:
    return [alarm["name"] for alarm in result.alarms]


@pytest.mark.parametrize(
    ("names", "has_auditor", "expected"),
    [
        (["priority_stall"], False, "warning"),
        (["dry_spin"], False, "needs_director"),
        (["priority_stall", "dry_spin"], False, "needs_director"),
        (["priority_stall", "dry_spin"], True, "warning"),
    ],
)
def test_packaged_initial_severity(names, has_auditor, expected) -> None:
    assert SamplingPolicy().decide("initial_severity", [{"name": name} for name in names], has_auditor) == expected


def test_a_run_landing_work_trips_nothing() -> None:
    landing = card(
        activities=[Activity(1, "opened", hours(0.9), hours(0.5), pr=1601)],
        held=[
            Held(1, "review", "#1601 waits for a review", hours(0.5), running=False, pr=1601),
            Held(2, "mender", "repair in flight", hours(0.2), running=True),
        ],
        plan=[
            PlanEvent("ship-owner", "claimed", hours(0.8)),
            PlanEvent("ship-owner", "integrated", hours(0.3), sha="a" * 40),
        ],
    )
    assert alarms(landing) == []


def test_a_dry_spin_is_tasks_ending_without_a_pull_request_or_hours_without_a_merge() -> None:
    # Five tasks in a row ended without a pull request since the last merge.
    streak = [Activity(n, "no_fix", hours(1.0), hours(0.5)) for n in range(1, 6)]
    assert alarms(card(last_merge=hours(2), activities=streak)) == ["dry_spin"]
    stopped = [Activity(n, "failed", hours(1.0), hours(0.5), detail="stopped: superseded") for n in range(1, 6)]
    assert alarms(card(last_merge=hours(2), activities=stopped)) == []
    # Four is not a streak; one before the last merge does not count.
    assert alarms(card(last_merge=hours(2), activities=streak[:4] + [Activity(9, "no_fix", hours(4), hours(3))])) == []
    # Three hours of work with nothing merged is one too, whatever the tasks ended as.
    long = [Activity(1, "running", hours(3.5))]
    assert alarms(card(last_merge=hours(6), activities=long)) == ["dry_spin"]
    # Unless tracked ledger rows were retired meanwhile: that is progress, merged or not.
    assert alarms(card(last_merge=hours(6), activities=long, ledger_reduction=12)) == []


def test_token_starvation_is_tokens_held_with_nothing_running_or_pending() -> None:
    # Tasks parked on the author's or director's turn for over two hours hold tokens for nothing.
    parked = [
        Held(82, "author", "#1629 is labelled wip", hours(7), running=False, pr=1629),
        Held(83, "author", "#1630 is labelled wip", hours(7), running=False, pr=1630),
    ]
    result = card(held=parked)
    assert alarms(result) == ["token_starvation"]
    assert [token["task"] for token in result.idle] == [82, 83]
    # Waiting on review or CI is pending work, not starvation.
    assert alarms(card(held=[Held(1, "review", "#1 waits for CI", hours(7), running=False, pr=1)])) == []
    # Most tokens held while few run, for longer than the lapse.
    crowded = [Held(n, "mender", "in flight", hours(0.1), running=n < 2) for n in range(8)]
    assert card(held=crowded).starved
    assert alarms(card(held=crowded, starved_since=hours(0.5))) == []
    assert alarms(card(held=crowded, starved_since=hours(1))) == ["token_starvation"]


def test_waiting_and_parked_prs_release_tokens_and_full_slots_are_a_graceful_drain():
    waiting = [
        Held(1, "review", "review pending", hours(3), False, 1),
        Held(2, "settling", "CI running", hours(3), False, 2),
        Held(3, "director", "follow-up ceiling", hours(3), False, 3),
    ]
    assert card(held=waiting).held == 0
    assert not card(held=waiting).starved
    drain = [Held(n, "mender", "assigned", hours(3), n < 4, pr=n + 10) for n in range(9)]
    result = card(held=drain, slots=4, tokens=5, starved_since=hours(2))
    assert result.held == 9 and result.running == 4 and not result.starved
    assert "token_starvation" not in alarms(result)


def test_plan_thrash_is_an_item_churning_without_being_integrated() -> None:
    churn = [
        PlanEvent("native-scene-query-boundary", kind, hours(0.9) + timedelta(minutes=n))
        for n, kind in enumerate(["claimed", "checkpoint", "blocked", "released"] * 3)
    ]
    result = card(plan=churn)
    assert alarms(result) == ["plan_thrash"]
    assert result.thrash == [{"item": "native-scene-query-boundary", "events": 12}]
    # Integrated, the item starts over.
    assert (
        alarms(card(plan=churn + [PlanEvent("native-scene-query-boundary", "integrated", hours(0.1), sha="a" * 40)]))
        == []
    )
    # The plan as a whole churning since the last merge: the prime re-queuing across items.
    spread = [PlanEvent(f"item-{n}", "queued", hours(0.5), by="head:sv-x") for n in range(35)]
    assert alarms(card(plan=spread)) == ["plan_thrash"]


def test_workers_claiming_and_checkpointing_in_parallel_is_progress_not_plan_churn() -> None:
    """Nine workers each claiming, checkpointing and releasing their item, and the prime landing and
    discarding some, is a healthy run: only the prime's own re-planning counts toward the plan's churn."""
    work = [
        PlanEvent(f"item-{n}", kind, hours(0.5), by=f"mender-{n}")
        for n in range(9)
        for kind in ("claimed", "checkpoint", "checkpoint", "released")
    ]
    closures = [PlanEvent(f"item-{n}", "integrated", hours(0.4), sha=f"a{n}" * 20, by="head:sv-x") for n in range(3)]
    closures += [PlanEvent(f"old-{n}", "discarded", hours(0.4), by="head:sv-x") for n in range(4)]
    result = card(plan=work + closures)
    assert alarms(result) == [] and result.plan_events == 0


def test_a_fake_closure_is_an_item_integrated_at_nothing_landed() -> None:
    at_base = PlanEvent("existing-validation-scope", "integrated", hours(0.4), sha=BASE)
    elsewhere = PlanEvent("merge-gate-verdict-discrepancy", "integrated", hours(0.3), sha="c" * 40)
    landed = PlanEvent("ship-owner", "integrated", hours(0.2), sha="a" * 40)
    result = card(plan=[at_base, elsewhere, landed])
    assert alarms(result) == ["fake_closure"]
    assert [entry["item"] for entry in result.fake_closures] == [
        "existing-validation-scope",
        "merge-gate-verdict-discrepancy",
    ]


def test_escalation_churn_is_questions_left_to_expire_or_pulls_parked_on_the_director() -> None:
    assert alarms(card(expired_consultations=2)) == ["escalation_churn"]
    parked = [Held(n, "director", "approved: queue it", hours(1), running=False, pr=1600 + n) for n in (1, 2)]
    result = card(held=parked)
    assert alarms(result) == ["escalation_churn"] and result.director_parked == [1601, 1602]


def test_thresholds_are_the_watchdogs_to_set() -> None:
    streak = [Activity(n, "no_fix", hours(1.0), hours(0.5)) for n in range(1, 4)]
    assert alarms(card(last_merge=hours(2), activities=streak)) == []
    assert alarms(card(last_merge=hours(2), activities=streak, thresholds=Thresholds(dry_spin_tasks=3))) == ["dry_spin"]


def test_only_what_happened_since_the_last_merge_alarms() -> None:
    """An item that churned, or was closed falsely, before the last merge is history: it does not keep
    the alarm tripped for the rest of the run."""
    old_churn = [
        PlanEvent("dormant", kind, hours(5) + timedelta(minutes=n))
        for n, kind in enumerate(["claimed", "checkpoint", "blocked", "released"] * 3)
    ]
    old_fake = PlanEvent("closed-long-ago", "integrated", hours(4), sha="c" * 40)
    assert alarms(card(plan=old_churn + [old_fake])) == []
    # Nor does one more event since the merge make the old churn count again: only what happened since counts.
    assert alarms(card(plan=old_churn + [PlanEvent("dormant", "claimed", hours(0.5))])) == []


def test_one_working_branch_merge_can_close_multiple_plan_items() -> None:
    first = PlanEvent("ship-owner", "integrated", hours(3), sha="a" * 40)
    again = PlanEvent("retire-owner", "integrated", hours(0.5), sha="a" * 10)
    result = card(plan=[first, again])
    assert alarms(result) == [] and result.fake_closures == []


def test_a_pull_request_just_handed_to_the_director_is_not_parked_until_it_has_waited() -> None:
    """A follow-up that finishes hands its pull request to the prime's director turn; the prime needs time
    to act on it. Only one that has waited a starvation window is parked, and one ready for the merge
    queue is waiting on the queue, not on anyone."""
    fresh = [Held(n, "director", "follow-up finished: decide", hours(0.02), running=False, pr=1640 + n) for n in (1, 2)]
    assert alarms(card(held=fresh)) == []
    # Past the starvation window, short of the idle-token lapse: only the parking rule is in play.
    queued = [
        Held(n, "director", "approved: ready for the merge queue", hours(1), running=False, pr=1640 + n) for n in (1, 2)
    ]
    assert alarms(card(held=queued)) == []


def test_churn_before_the_last_merge_does_not_count_toward_an_items_thrash() -> None:
    before = [PlanEvent("probe-gait-owner", "checkpoint", hours(3) + timedelta(minutes=n)) for n in range(27)]
    after = [PlanEvent("probe-gait-owner", "checkpoint", hours(0.5))]
    result = card(plan=before + after)
    assert result.thrash == [] and alarms(result) == []


def test_discarding_an_item_is_pruning_not_churn_and_never_a_fake_closure() -> None:
    churn = [
        PlanEvent("superseded-owner", kind, hours(0.9) + timedelta(minutes=n))
        for n, kind in enumerate(["claimed", "checkpoint", "blocked", "released"] * 3)
    ]
    dropped = PlanEvent("superseded-owner", "discarded", hours(0.1))
    result = card(plan=churn + [dropped])
    assert alarms(result) == [] and result.fake_closures == [] and result.thrash == []


def test_zero_delta_drift_is_three_merges_in_a_row_that_retired_no_burndown_row() -> None:
    # One or two enabling merges that move no count are normal in a many-to-one plan.
    assert alarms(card(zero_delta_merges=2)) == []
    result = card(zero_delta_merges=3)
    assert alarms(result) == ["zero_delta_drift"] and result.zero_delta_merges == 3


@pytest.mark.parametrize(
    ("activities", "dry_target", "dry_prefix"),
    [
        (
            [Activity(n, "no_fix", hours(1), hours(0.5)) for n in range(1, 6)],
            "1, 2, 3, 4, 5",
            "Review the outcomes of tasks 1, 2, 3, 4, 5 and dispatch",
        ),
        ([Activity(1, "running", hours(3.5))], "no-landing", "Dispatch"),
    ],
)
def test_watchdog_wake_recommends_substantive_batches(activities, dry_target, dry_prefix) -> None:
    result = card(last_merge=hours(4), activities=activities, zero_delta_merges=3)
    wake = SamplingPolicy().wake(result.as_dict(), [], has_auditor=False)
    assert wake["keys"] == [f"dry_spin:{dry_target}", "zero_delta_drift:zero-delta-drift"]
    dry_spin, drift = wake["fresh"]
    assert dry_spin["recommendation"] == (
        f"{dry_prefix} a substantive logical batch (or a substantial enabling refactor) "
        "tied to the current debt ledger."
    )
    assert drift["recommendation"] == (
        "Avoid PR dust: bundle prerequisites with actual ledger row or tag retirement in a substantive logical batch. "
        "Split out refactor or setup PRs only when they are substantial and enable a concrete logical change."
    )


def test_discarding_an_item_retracts_its_mistaken_closure() -> None:
    """Discarding an item retracts its mistaken closure at a commit outside the working branch."""
    first = PlanEvent("ship-owner", "integrated", hours(0.4), sha="a" * 40)
    mistaken = PlanEvent("retire-redundant-components", "integrated", hours(0.3), sha="e" * 40)
    assert alarms(card(plan=[first, mistaken])) == ["fake_closure"]
    dropped = PlanEvent("retire-redundant-components", "discarded", hours(0.2))
    result = card(plan=[first, mistaken, dropped])
    assert alarms(result) == [] and result.fake_closures == []
