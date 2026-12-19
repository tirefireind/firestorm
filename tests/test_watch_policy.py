"""Whose turn a pull request is follows from forge state and the watch's own attempts."""

from __future__ import annotations

import json
from dataclasses import replace
from datetime import datetime, timedelta, timezone

import pytest

from firestorm.plugins.forgejo import Forgejo, PullRequest, Review, parse_pull, parse_review
from firestorm.statechart import StateChart
from firestorm.watch.policy import (
    AUTHOR,
    DIRECTOR,
    OUT_OF_SCOPE,
    REVIEWER,
    SETTLING,
    CaseView,
    Policy,
    decide,
    verdicts_at_head,
)

NOW = datetime(2026, 11, 22, 12, tzinfo=timezone.utc)
HEAD, OLD, OLDER = "a" * 40, "b" * 40, "c" * 40
POLICY = Policy(reviewer_login="claude-reviewer", max_age_seconds=48 * 3600, exclude_labels=("stale: needs rework",))
PR = PullRequest(
    number=1209,
    title="test(physics): characterize damping",
    body="",
    author="claude",
    state="open",
    draft=False,
    merged=False,
    head_sha=HEAD,
    head_ref="chits/x",
    head_repo="o/r",
    base_sha="d" * 40,
    base_ref="trunk",
    base_repo="o/r",
    labels=(),
    created_at=NOW - timedelta(hours=25),
    updated_at=NOW - timedelta(hours=24),
    html_url="",
)
QUIET = NOW - timedelta(hours=1)


def review(state: str, commit: str, *, user: str = "claude-reviewer", at: int = 0, dismissed: bool = False) -> Review:
    return Review(
        id=at + 1,
        user=user,
        state=state,
        commit_id=commit,
        dismissed=dismissed,
        body="",
        submitted_at=NOW - timedelta(hours=10) + timedelta(minutes=at),
        html_url="",
    )


def turn(pr: PullRequest = PR, reviews=(), *, first_seen: datetime = QUIET, cases=(), policy: Policy = POLICY):
    return decide(pr, reviews, first_seen=first_seen, cases=cases, now=NOW, policy=policy)


def test_quiet_unreviewed_pull_request_is_dispatched() -> None:
    decision = turn()
    assert (decision.turn, decision.dispatch, decision.last_reviewed_sha) == (REVIEWER, True, None)


@pytest.mark.parametrize(
    ("integration_branch", "open_children", "requested", "expected"),
    [
        (True, 2, False, (AUTHOR, "waiting on 2 open child PR(s)", False)),
        (True, 0, False, (REVIEWER, "ready for review", True)),
        (True, 2, True, (REVIEWER, "ready for review", True)),
        (False, 1, False, (REVIEWER, "ready for review", True)),
    ],
)
def test_open_children_only_defer_unrequested_integration_reviews(
    integration_branch: bool, open_children: int, requested: bool, expected: tuple[str, str, bool],
) -> None:
    decision = decide(
        PR, (), first_seen=QUIET, cases=(), now=NOW, policy=POLICY,
        integration_branch=integration_branch, open_children=open_children, requested=requested,
    )
    assert (decision.turn, decision.reason, decision.dispatch) == expected


def test_pinned_starlark_policy_can_disable_umbrella_deferral() -> None:
    enabled = StateChart.from_defs("review_turn.star")
    source = json.loads(enabled.definition)["source"]
    disabled = StateChart.from_source(
        source.replace("defer_with_open_children = True", "defer_with_open_children = False")
    )
    kwargs = dict(first_seen=QUIET, cases=(), now=NOW, policy=POLICY, integration_branch=True, open_children=2)
    assert decide(PR, (), chart=enabled, **kwargs).reason == "waiting on 2 open child PR(s)"
    decision = decide(PR, (), chart=disabled, **kwargs)
    assert (decision.turn, decision.reason, decision.dispatch) == (REVIEWER, "ready for review", True)


@pytest.mark.parametrize(
    ("pr", "expected"),
    [
        (replace(PR, title="WIP: wire: enforce bounds"), AUTHOR),
        (replace(PR, title="wip: lower case"), AUTHOR),
        (replace(PR, draft=True), AUTHOR),
        (replace(PR, labels=("playtest", "stale: needs rework")), OUT_OF_SCOPE),
        (replace(PR, created_at=NOW - timedelta(hours=49)), OUT_OF_SCOPE),
        (replace(PR, number=3), OUT_OF_SCOPE),
    ],
)
def test_pull_requests_nobody_should_review_are_never_dispatched(pr: PullRequest, expected: str) -> None:
    decision = turn(pr, policy=replace(POLICY, min_pr=59))
    assert (decision.turn, decision.dispatch) == (expected, False)


def test_an_activity_window_follows_the_forges_clock_not_the_pull_requests_age() -> None:
    recent = replace(POLICY, max_age_seconds=None, active_within_seconds=72 * 3600)
    old_but_touched = replace(PR, created_at=NOW - timedelta(days=40), updated_at=NOW - timedelta(hours=71))
    assert turn(old_but_touched, policy=recent).dispatch
    gone_quiet = replace(PR, created_at=NOW - timedelta(days=4), updated_at=NOW - timedelta(hours=73))
    quiet = turn(gone_quiet, policy=recent)
    assert (quiet.turn, quiet.dispatch, quiet.reason) == (OUT_OF_SCOPE, False, "no activity in the last 72h")
    # A quiet draft is out of scope too, rather than forever the author's turn.
    assert turn(replace(gone_quiet, title="WIP: parked"), policy=recent).turn == OUT_OF_SCOPE
    assert turn(replace(old_but_touched, title="WIP: in progress"), policy=recent).turn == AUTHOR


HOLD = replace(POLICY, hold_labels=("wip",))


def test_a_hold_label_keeps_reviewers_off_a_branch_someone_is_changing() -> None:
    held = replace(PR, labels=("wip",), updated_at=NOW - timedelta(minutes=30))
    decision = turn(held, policy=HOLD)
    assert (decision.turn, decision.dispatch, decision.reason) == (AUTHOR, False, "held: labelled wip")
    # Whatever else is true of it: CI finished, a quiet head, even an approval at that head.
    assert turn(held, reviews=[review("APPROVED", HEAD)], policy=HOLD).turn == AUTHOR
    # Taking the label off is the handoff, and it needs nothing else.
    assert turn(replace(held, labels=()), policy=HOLD).dispatch
    # A watch that was not told about the label ignores it.
    assert turn(held).dispatch


def test_a_hold_nobody_renews_lapses_so_a_dead_session_cannot_park_a_pull_request() -> None:
    abandoned = replace(PR, labels=("wip",), updated_at=NOW - timedelta(hours=13))
    lapsed = turn(abandoned, policy=HOLD)
    assert (lapsed.turn, lapsed.dispatch) == (REVIEWER, True)
    assert lapsed.reason == "ready for review; wip label lapsed after 12h without activity"
    # Any activity renews it: the author pushed or commented eleven hours ago.
    assert turn(replace(abandoned, updated_at=NOW - timedelta(hours=11)), policy=HOLD).turn == AUTHOR
    # A watch may be told a hold never lapses.
    assert turn(abandoned, policy=replace(HOLD, hold_expires_seconds=None)).turn == AUTHOR
    # A lapsed hold does not reopen a verdict: changes requested at head is still the author's turn.
    assert turn(abandoned, reviews=[review("REQUEST_CHANGES", HEAD)], policy=HOLD).turn == AUTHOR


def test_scope_outranks_wip_so_the_backlog_reads_as_out_of_scope() -> None:
    assert turn(replace(PR, title="WIP: old", labels=("stale: needs rework",))).turn == OUT_OF_SCOPE


def test_a_verdict_counts_only_at_the_current_head() -> None:
    assert turn(reviews=[review("APPROVED", HEAD)]).turn == DIRECTOR
    assert turn(reviews=[review("REQUEST_CHANGES", HEAD)]).turn == AUTHOR
    # The author pushed after the review: an approval of a superseded head authorizes nothing.
    pushed = turn(reviews=[review("APPROVED", OLD)])
    assert (pushed.turn, pushed.dispatch, pushed.last_reviewed_sha) == (REVIEWER, True, OLD)


def test_an_equivalent_head_carries_only_a_still_valid_approval() -> None:
    approval = review("APPROVED", OLD)

    def decision(reviews):
        return decide(PR, reviews, first_seen=QUIET, cases=(), now=NOW, policy=POLICY, equivalent_heads={OLD})

    inherited = decision([approval])
    assert inherited.turn == DIRECTOR and inherited.last_reviewed_sha == OLD
    assert decision([approval, review("REQUEST_CHANGES", OLDER, at=3)]).dispatch
    assert decision([approval, review("REQUEST_CHANGES", OLD, user="another-reviewer", at=3)]).dispatch
    assert decision([replace(approval, dismissed=True)]).dispatch
    assert decision([approval, review("REQUEST_CHANGES", HEAD, at=4)]).turn == AUTHOR


def test_an_inapplicable_carried_approval_does_not_revive_an_older_one() -> None:
    newer = review("APPROVED", OLD, at=3)
    older = review("APPROVED", OLDER)

    checked = []

    def applies(candidate):
        checked.append(candidate)
        return candidate == older

    def decision(reviews):
        return decide(
            PR, reviews, first_seen=QUIET, cases=(), now=NOW, policy=POLICY,
            equivalent_heads={OLD, OLDER}, approval_applies=applies,
        )

    rejected = decision([newer, older])  # Intentionally unsorted.
    assert rejected.dispatch and rejected.last_reviewed_sha == OLD
    assert decision([newer, older, review("APPROVED", HEAD, at=2)]).turn == DIRECTOR
    assert decision([newer, older, review("REQUEST_CHANGES", HEAD, at=2)]).turn == AUTHOR
    assert checked == [newer]  # Neither the older nor the exact-head verdict is checked.


def test_verdict_selection_can_only_choose_observed_head_or_patch_equivalent_reviews() -> None:
    older = review("APPROVED", OLD)
    current = review("COMMENT", HEAD, at=1)
    records = [older, current]

    def select(evidence, head, parents):
        assert head == HEAD and parents == [OLD]
        return {older.user: evidence[0]}

    assert verdicts_at_head(records, HEAD, {OLD}, select=select) == {older.user: older}
    with pytest.raises(ValueError, match="unverified changes"):
        verdicts_at_head(records, HEAD, set(), select=lambda evidence, *_: {older.user: evidence[0]})
    with pytest.raises(ValueError, match="invalid review"):
        verdicts_at_head(records, HEAD, {OLD}, select=lambda evidence, *_: {"other": evidence[1]})


def test_a_managed_head_can_start_as_soon_as_its_hold_is_released() -> None:
    recent = replace(PR, updated_at=NOW)

    def decision(pr, policy):
        return decide(pr, [], first_seen=NOW, cases=(), now=NOW, policy=policy, managed=True)

    assert decision(recent, HOLD).dispatch
    assert decision(replace(recent, labels=("wip",)), HOLD).turn == AUTHOR
    assert decision(recent, POLICY).turn == SETTLING


def test_the_newest_verdict_at_head_wins_and_other_reviewers_do_not_count() -> None:
    assert turn(reviews=[review("REQUEST_CHANGES", HEAD, at=0), review("APPROVED", HEAD, at=5)]).turn == DIRECTOR
    assert turn(reviews=[review("APPROVED", HEAD, user="arrdem")]).dispatch
    assert turn(reviews=[review("COMMENT", HEAD)]).dispatch
    assert turn(reviews=[review("APPROVED", HEAD, dismissed=True)]).dispatch


def test_the_third_change_request_stops_the_loop_for_the_director() -> None:
    two = [review("REQUEST_CHANGES", OLDER, at=0), review("REQUEST_CHANGES", OLD, at=1)]
    assert turn(reviews=two).dispatch
    three = [*two, review("REQUEST_CHANGES", "e" * 40, at=2)]
    diverged = turn(reviews=three)
    assert (diverged.turn, diverged.dispatch) == (DIRECTOR, False)
    assert "diverged" in diverged.reason
    # Two requests at one head are one round, not two.
    assert turn(reviews=[review("REQUEST_CHANGES", OLD, at=0), review("REQUEST_CHANGES", OLD, at=1)]).dispatch


def test_a_fresh_head_settles_before_review_but_a_long_quiet_one_does_not_wait_on_a_new_watch() -> None:
    just_pushed = replace(PR, updated_at=NOW - timedelta(seconds=30))
    settling = turn(just_pushed, first_seen=NOW - timedelta(seconds=20))
    assert (settling.turn, settling.dispatch) == (SETTLING, False)
    # A watch that has only just started has seen nothing for long; the forge's clock still proves quiet.
    assert turn(first_seen=NOW).dispatch
    # A comment bumps updated_at; the head the watch has seen sitting still is still quiet.
    assert turn(just_pushed, first_seen=NOW - timedelta(minutes=30)).dispatch


def test_one_review_per_head_at_a_time() -> None:
    running = turn(cases=[CaseView("running", 1, None)])
    assert (running.turn, running.dispatch) == (REVIEWER, False)


def test_failed_attempts_back_off_and_then_give_up() -> None:
    recent = [CaseView("failed", 1, NOW - timedelta(minutes=10), "runner is gone")]
    assert not turn(cases=recent).dispatch
    assert turn(cases=[CaseView("failed", 1, NOW - timedelta(minutes=31))]).dispatch
    # The second failure waits twice as long.
    second = [CaseView("failed", 1, NOW - timedelta(hours=3)), CaseView("failed", 2, NOW - timedelta(minutes=45))]
    assert not turn(cases=second).dispatch
    exhausted = turn(cases=[CaseView("failed", 4, NOW - timedelta(days=1), "runner is gone")])
    assert (exhausted.turn, exhausted.dispatch) == (DIRECTOR, False)


def test_a_verdict_discarded_as_stale_is_no_failure() -> None:
    """A review whose pull request moved under it did its work; it is neither retried later nor counted
    toward giving up."""
    stale = [
        CaseView("stale", n, NOW - timedelta(minutes=1), "pull request moved before the verdict could be posted")
        for n in (1, 2, 3, 4)
    ]
    decision = turn(cases=stale)
    assert (decision.turn, decision.dispatch) == (REVIEWER, True)
    # Failures still count, and only they: one failure after three stale reviews waits as a first failure.
    once = [*stale[:3], CaseView("failed", 4, NOW - timedelta(minutes=31), "runner is gone")]
    assert turn(cases=once).dispatch


def test_no_verdict_and_a_held_dry_run_are_final_until_the_head_moves() -> None:
    for state in ("no_verdict", "held"):
        decision = turn(cases=[CaseView(state, 1, NOW - timedelta(days=2), "CI logs unavailable")])
        assert (decision.turn, decision.dispatch) == (DIRECTOR, False)


def test_forge_payloads_parse_to_the_fields_the_policy_reads() -> None:
    pull = parse_pull(
        {
            "number": 7,
            "title": "WIP: x",
            "user": {"login": "claude"},
            "state": "open",
            "head": {"sha": HEAD, "ref": "f", "repo": {"full_name": "o/r"}},
            "base": {"sha": OLD, "ref": "trunk", "repo": {"full_name": "o/r"}},
            "labels": [{"name": "playtest"}],
            "created_at": "2026-11-21T10:00:00Z",
            "updated_at": "2026-11-21T11:00:00+01:00",
        }
    )
    assert (pull.wip, pull.labels, pull.updated_at) == (
        True,
        ("playtest",),
        datetime(2026, 11, 21, 10, tzinfo=timezone.utc),
    )
    assert parse_review({"id": 3, "state": "APPROVED", "commit_id": HEAD, "user": None}) is None
    parsed = parse_review({"id": 3, "state": "APPROVED", "commit_id": HEAD, "user": {"login": "claude-reviewer"}})
    assert (parsed.user, parsed.commit_id, parsed.dismissed) == ("claude-reviewer", HEAD, False)


def test_mergeability_must_be_confirmed_by_forgejo() -> None:
    assert not parse_pull({"number": 7}).mergeable
    assert not parse_pull({"number": 7, "mergeable": None}).mergeable
    assert parse_pull({"number": 7, "mergeable": True}).mergeable


def test_forgejo_squash_merge_pins_the_head_and_explicitly_deletes_the_branch(monkeypatch) -> None:
    forge = Forgejo("https://forge", "o/r", "test")
    calls = []
    monkeypatch.setattr(forge, "_call", lambda method, path, **kwargs: calls.append((method, path, kwargs["body"])))
    forge.merge(7, head_sha=HEAD, message="", style="squash", delete_branch_after_merge=True)
    assert calls == [
        ("POST", "/repos/o/r/pulls/7/merge", {
            "Do": "squash",
            "head_commit_id": HEAD,
            "merge_message_field": "",
            "delete_branch_after_merge": True,
        }),
    ]
