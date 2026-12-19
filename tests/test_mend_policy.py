"""Whose turn a flake span is depends only on midden, the forge, and what was already tried."""

from __future__ import annotations

from dataclasses import replace
from datetime import datetime, timedelta, timezone

import pytest

from firestorm.plugins.midden import Span, parse_span
from firestorm.watch.mend_policy import MendPolicy, MendView, RepairPull, Verdict, branch, claims, decide

NOW = datetime(2026, 11, 23, 12, tzinfo=timezone.utc)
POLICY = MendPolicy(author_login="claude")
LABEL = "//packages/clients/player/game:test_dock_jitter"
SPAN = Span(id=41, label=LABEL, open_sha="a" * 40, opened_at=NOW - timedelta(days=2), opened_by="ci", active=True)


def case(
    state: str,
    attempt: int = 1,
    *,
    ago: float = 0,
    detail: str = "",
    kind: str = "repair",
    pr: int | None = None,
    head: str = "",
    needs: tuple[str, ...] = (),
) -> MendView:
    finished = None if state == "running" else NOW - timedelta(seconds=ago)
    return MendView(
        kind=kind, state=state, attempt=attempt, finished_at=finished, detail=detail, pr=pr, head_sha=head, needs=needs
    )


def pull(number: int, state: str, *, days: float = 0, **changes) -> RepairPull:
    base = RepairPull(number=number, state=state, changed_at=NOW - timedelta(days=days))
    return replace(base, **changes)


def turn(span: Span = SPAN, pulls=(), cases=(), policy: MendPolicy = POLICY) -> tuple[str, str, bool]:
    decision = decide(span, list(pulls), list(cases), now=NOW, policy=policy)
    return decision.turn, decision.reason, decision.dispatch


def test_a_span_in_effect_that_nobody_is_repairing_is_the_menders() -> None:
    assert turn() == ("mender", "ready for repair", True)


@pytest.mark.parametrize(
    "policy,span,reason",
    [
        (replace(POLICY, only_spans=(7,)), SPAN, "not on the allowlist"),
        (replace(POLICY, labels=("//packages/sim/...", "//packages/sim:*")), SPAN, "not a label this source mends"),
        (replace(POLICY, exclude_labels=("//packages/clients/*",)), SPAN, "excluded by //packages/clients/*"),
        # Nothing is forgiven where midden cannot tell, and nothing is repaired there either.
        (POLICY, replace(SPAN, active=None), "midden cannot tell whether this span is in effect"),
    ],
)
def test_scope_is_decided_from_the_span_alone(policy: MendPolicy, span: Span, reason: str) -> None:
    assert turn(span, policy=policy) == ("out_of_scope", reason, False)
    # Scope wins over everything else known about the span.
    assert turn(span, pulls=[pull(9, "open")], cases=[case("running")], policy=policy)[0] == "out_of_scope"


def test_a_label_glob_selects_what_this_source_mends() -> None:
    assert turn(policy=replace(POLICY, labels=("//packages/clients/*",)))[2] is True
    assert turn(policy=replace(POLICY, only_spans=(41,), exclude_labels=("//tools/*",)))[2] is True


def test_label_patterns_preserve_fnmatch_class_and_separator_semantics() -> None:
    span = replace(SPAN, label="//tools/build:check7.py")
    policy = replace(POLICY, labels=("//*/build:check[0-9].py",))
    assert turn(span, policy=policy)[2] is True
    assert turn(span, policy=replace(policy, exclude_labels=("*check[!0-6].py",))) == (
        "out_of_scope", "excluded by *check[!0-6].py", False,
    )
    assert turn(span, policy=replace(policy, labels=("*/build:check[0-6].py",)))[0] == "out_of_scope"


HEAD, OLDER, NEWER = "a1" * 20, "b2" * 20, "c3" * 20


def open_pull(**changes) -> RepairPull:
    """The repair pull request, open at HEAD, CI green, no review yet, first seen an hour ago."""
    base = pull(
        1301,
        "open",
        head_sha=HEAD,
        ci_state="success",
        head_seen_at=NOW - timedelta(hours=1),
        changed_at=NOW - timedelta(hours=1),
    )
    return replace(base, **changes)


def asks(user: str, state: str = "REQUEST_CHANGES", at: str = HEAD) -> Verdict:
    return Verdict(user=user, state=state, commit_id=at)


def follow(state: str, head: str = HEAD, attempt: int = 2, **changes) -> MendView:
    return case(state, attempt, kind="follow_up", pr=1301, head=head, **changes)


def test_an_open_repair_pull_request_waits_on_ci_and_the_reviewer_while_nothing_is_asked_of_it() -> None:
    assert turn(pulls=[open_pull()]) == ("review", "#1301 waits for a review", False)
    assert turn(pulls=[open_pull(ci_state="pending")]) == ("review", "#1301 waits for CI", False)
    # A change request at an older head is history: the push answered it, and the reviewer goes again.
    assert turn(pulls=[open_pull(verdicts=(asks("claude-reviewer", at=OLDER),))]) == (
        "review",
        "#1301 waits for a review",
        False,
    )
    # Its own author cannot ask itself for changes.
    assert turn(pulls=[open_pull(verdicts=(asks("claude"),))])[2] is False


def test_an_approval_with_ci_passing_hands_the_pull_request_to_the_director_to_queue() -> None:
    approved = (asks("claude-reviewer", "APPROVED"),)
    assert turn(pulls=[open_pull(verdicts=approved)]) == (
        "director",
        "#1301 approved at its head by claude-reviewer; ready for the merge queue",
        False,
    )
    assert turn(pulls=[open_pull(verdicts=approved, ci_state="warning")])[0] == "director"
    assert turn(pulls=[open_pull(verdicts=approved, ci_state="pending")]) == ("review", "#1301 waits for CI", False)


def test_a_change_request_a_conflict_or_reviewed_red_ci_at_the_head_is_the_menders_to_answer() -> None:
    decision = decide(
        SPAN, [open_pull(verdicts=(asks("claude-reviewer"), asks("arrdem", "APPROVED")))], [], now=NOW, policy=POLICY
    )
    assert (decision.turn, decision.reason, decision.dispatch, decision.pr, decision.needs) == (
        "mender",
        "#1301 has changes requested",
        True,
        1301,
        ("changes_requested",),
    )
    every = decide(
        SPAN, [open_pull(mergeable=False, ci_state="failure", verdicts=(asks("arrdem"),))], [], now=NOW, policy=POLICY
    )
    assert every.needs == ("conflict", "changes_requested", "ci_failing")
    assert every.reason == "#1301 has conflict, changes requested, ci failing"
    assert decide(SPAN, [open_pull(mergeable=False)], [], now=NOW, policy=POLICY).needs == ("conflict",)
    # Red CI at an approved head: the author's to answer, so the mender is asked to fix it.
    red = decide(
        SPAN, [open_pull(ci_state="error", verdicts=(asks("claude-reviewer", "APPROVED"),))], [], now=NOW, policy=POLICY
    )
    assert (red.dispatch, red.needs) == (True, ("ci_failing",))


def test_red_ci_waits_for_the_review_that_is_coming_but_not_for_ever() -> None:
    assert turn(pulls=[open_pull(ci_state="failure")]) == ("review", "#1301 waits for a review", False)
    late = open_pull(ci_state="failure", head_seen_at=NOW - timedelta(hours=5))
    assert decide(SPAN, [late], [], now=NOW, policy=POLICY).needs == ("ci_failing",)
    assert turn(pulls=[late], policy=replace(POLICY, verdict_wait_seconds=6 * 3600))[2] is False


def test_one_follow_up_at_a_time_and_none_while_someone_holds_the_pull_request() -> None:
    asked = open_pull(verdicts=(asks("claude-reviewer"),))
    assert turn(pulls=[asked], cases=[follow("running")]) == ("mender", "follow-up on #1301 in flight", False)
    held = replace(asked, labels=("wip",))
    assert turn(pulls=[held]) == ("author", "#1301 is labelled wip: someone is changing it", False)
    # A hold nobody renews lapses, as the reviewers' does.
    assert turn(pulls=[replace(held, changed_at=NOW - timedelta(hours=13))])[2] is True


def test_a_follow_up_that_pushed_nothing_answers_only_what_it_was_asked() -> None:
    """Pushing nothing for red CI says nothing about a change request or a conflict that came after it at
    the same head. #1594, #1628, #1629 and #1630 each had a ci_failing follow-up end no_change before
    their reviews landed, and sat on the director's turn for good."""
    red = open_pull(ci_state="failure", verdicts=(asks("claude-reviewer"),))
    answered = follow("no_change", needs=("ci_failing",), detail="the failure is not this change's")
    decision = decide(SPAN, [red], [answered], now=NOW, policy=POLICY)
    assert decision.dispatch and "changes_requested" in decision.needs
    conflicted = open_pull(ci_state="failure", mergeable=False, head_seen_at=NOW - timedelta(hours=5))
    assert decide(SPAN, [conflicted], [answered], now=NOW, policy=POLICY).dispatch
    # The same need, answered with no change at this head, is the director's: it would only be asked again.
    alone = open_pull(ci_state="failure", head_seen_at=NOW - timedelta(hours=5))
    assert turn(pulls=[alone], cases=[answered]) == (
        "director",
        "follow-up on #1301 at this head pushed nothing: the failure is not this change's",
        False,
    )


def test_a_follow_up_that_pushed_nothing_or_kept_failing_is_the_directors() -> None:
    asked = open_pull(verdicts=(asks("claude-reviewer"),))
    assert turn(pulls=[asked], cases=[follow("no_change", detail="the finding misreads the fixture")]) == (
        "director",
        "follow-up on #1301 at this head pushed nothing: the finding misreads the fixture",
        False,
    )
    assert turn(pulls=[asked], cases=[follow("failed", ago=60)]) == (
        "mender",
        "follow-up on #1301 failed; retry after 1800s",
        False,
    )
    assert turn(pulls=[asked], cases=[follow("failed", ago=1801)])[2] is True
    three = [follow("failed", attempt=n, detail="runner is gone") for n in (2, 3, 4)]
    assert turn(pulls=[asked], cases=three) == ("director", "follow-up on #1301 failed 3 times: runner is gone", False)
    # Failures at an earlier head do not count against this one.
    assert turn(pulls=[asked], cases=[follow("failed", head=OLDER, attempt=n) for n in (2, 3, 4)])[2] is True


def test_a_pull_request_that_does_not_converge_is_handed_over_after_the_rounds_allowed() -> None:
    asked = open_pull(verdicts=(asks("claude-reviewer"),))
    rounds = [follow("updated", head=head, attempt=n) for n, head in enumerate((OLDER, NEWER, "d4" * 20), 2)]
    assert turn(pulls=[asked], cases=rounds) == (
        "director",
        "#1301 still has changes requested after 3 follow-ups: it is not converging",
        False,
    )
    assert turn(pulls=[asked], cases=rounds[:2])[2] is True
    assert turn(pulls=[asked], cases=rounds, policy=replace(POLICY, max_follow_ups=4))[2] is True
    # An open repair pull request is followed up, never repaired again from scratch.
    assert turn(pulls=[asked], cases=[case("failed", 1), case("failed", 2), case("failed", 3)])[2] is True


def test_a_merged_repair_waits_for_burnin_and_then_is_the_directors() -> None:
    assert turn(pulls=[pull(1301, "merged", days=1)]) == (
        "burnin",
        "repaired by #1301; the span closes when burn-in passes on trunk",
        False,
    )
    held = turn(pulls=[pull(1301, "merged", days=4)])
    assert held[0] == "director" and held[1].startswith("#1301 merged 4d ago and the span is still open")
    assert turn(pulls=[pull(1301, "merged", days=4)], policy=replace(POLICY, burnin_seconds=7 * 86400))[0] == "burnin"
    # The newest merge is the one being waited on.
    assert turn(pulls=[pull(1290, "merged", days=9), pull(1301, "merged", days=1)])[0] == "burnin"


def test_one_repair_per_span_at_a_time() -> None:
    assert turn(cases=[case("running")]) == ("mender", "repair in flight", False)


def test_a_young_span_is_left_for_burnin_to_close_when_the_source_says_so() -> None:
    policy = replace(POLICY, min_age_seconds=72 * 3600)
    assert turn(policy=policy) == ("settling", "opened less than 72h ago; burn-in may close it", False)
    assert turn(replace(SPAN, opened_at=NOW - timedelta(days=4)), policy=policy)[2] is True
    # A span midden gave no time for cannot be shown to be young.
    assert turn(replace(SPAN, opened_at=None), policy=policy)[2] is True


def test_a_closed_repair_is_tried_again_until_the_limit() -> None:
    again = turn(pulls=[pull(1301, "closed")], cases=[case("opened")])
    assert again == ("mender", "ready for repair", True)
    assert turn(pulls=[pull(1301, "closed"), pull(1310, "closed")], cases=[case("opened", 1), case("opened", 2)]) == (
        "director",
        "2 repair pull requests were closed unmerged, last #1310",
        False,
    )


def test_finding_nothing_to_repair_is_final_until_someone_retries() -> None:
    assert turn(cases=[case("no_fix", detail="passes 200 of 200 fresh runs")]) == (
        "director",
        "mender found nothing to repair: passes 200 of 200 fresh runs",
        False,
    )
    # A retry retires that attempt: the watch passes only the cases that still count.
    assert turn(cases=[])[2] is True


def test_a_failed_repair_backs_off_and_is_given_up_after_the_limit() -> None:
    assert turn(cases=[case("failed", ago=60)]) == ("mender", "attempt 1 failed; retry after 1800s", False)
    assert turn(cases=[case("failed", ago=1801)])[2] is True
    assert turn(cases=[case("failed", 1, ago=9000), case("failed", 2, ago=3000)]) == (
        "mender",
        "attempt 2 failed; retry after 3600s",
        False,
    )
    assert turn(cases=[case("failed", 1), case("failed", 2), case("failed", 3, detail="runner is gone")]) == (
        "director",
        "repair failed 3 times: runner is gone",
        False,
    )
    # A repair that produced a pull request since is not a failure streak.
    assert (
        turn(pulls=[pull(1301, "closed")], cases=[case("failed", 1), case("failed", 2), case("opened", 3)])[2] is True
    )


def test_a_spans_branch_names_it_so_any_sweep_can_find_its_pull_request() -> None:
    assert branch(SPAN, POLICY) == "firestorm/flake-41-test-dock-jitter"
    assert (
        branch(
            replace(SPAN, id=7, label="//tools/Wall_Clock:repository.wall_clock_gate"),
            replace(POLICY, branch_prefix="mend/"),
        )
        == "mend/7-repository-wall-clock-gate"
    )
    assert len(branch(replace(SPAN, label="//x:" + "y" * 200), POLICY)) == len("firestorm/flake-41-") + 40
    assert claims("firestorm/flake-41-test-dock-jitter", SPAN, POLICY)
    assert claims("firestorm/flake-41-renamed-by-hand", SPAN, POLICY)
    # Span 4 does not claim span 41's branch, nor the other way about.
    assert not claims("firestorm/flake-41-test-dock-jitter", replace(SPAN, id=4), POLICY)
    assert not claims("firestorm/flake-411-test-dock-jitter", SPAN, POLICY)
    assert not claims("arrdem/fix-test-dock-jitter", SPAN, POLICY)


def test_a_span_is_read_from_midden_as_it_reports_one() -> None:
    absorbed = parse_span(
        {
            "id": 14,
            "kind": "ci/flake",
            "key": "//tools/wall_clock:repository_wall_clock_gate",
            "active": True,
            "value": {
                "reason": "TESTS_FAILED on trunk at 67154e66ab; absorbed, untriaged: https://forge/runs/6361",
                "absorbed": {"sha": "6" * 40, "status": "TESTS_FAILED", "run_url": "https://forge/runs/6361"},
            },
            "open": "6" * 40,
            "opened_at": "2026-11-22 19:41:07",
            "opened_by": "midden-ci",
            "closes": [],
        }
    )
    assert (absorbed.id, absorbed.label, absorbed.active, absorbed.opened_by) == (
        14,
        "//tools/wall_clock:repository_wall_clock_gate",
        True,
        "midden-ci",
    )
    assert absorbed.opened_at == datetime(2026, 11, 22, 19, 41, 7, tzinfo=timezone.utc)
    assert absorbed.absorbed == {"sha": "6" * 40, "status": "TESTS_FAILED", "run_url": "https://forge/runs/6361"}
    hand = parse_span(
        {
            "id": 43,
            "key": "//x:y",
            "value": {"reason": "races the dock timer"},
            "open": "b" * 40,
            "opened_at": "2026-11-20T08:00:00+00:00",
            "opened_by": "arrdem",
            "active": None,
        }
    )
    assert (hand.absorbed, hand.reason, hand.active) == (None, "races the dock timer", None)
    # Not a test label, or not a span: nothing a mender could be pointed at.
    assert parse_span({"id": 44, "key": "release-freeze", "value": {}, "open": "c" * 40}) is None
    assert parse_span({"key": "//x:y", "value": {}}) is None
