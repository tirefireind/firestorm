"""Forge observations and adapters for the Starlark review turn chart."""

from __future__ import annotations

from collections.abc import Callable, Sequence
from dataclasses import dataclass, field
from datetime import datetime
from functools import cache

from firestorm.statechart import DecisionTrace, StateChart, validate_turn_result
from firestorm.watch.forgejo import VERDICT_STATES, PullRequest, Review

OUT_OF_SCOPE, AUTHOR, SETTLING, REVIEWER, DIRECTOR = ("out_of_scope", "author", "settling", "reviewer", "director")


@cache
def _review_chart() -> StateChart:
    return StateChart.from_defs("review_turn.star")


@dataclass(frozen=True)
class Policy:
    reviewer_login: str
    min_pr: int = 0
    only_pulls: tuple[int, ...] = ()
    max_age_seconds: int | None = None
    active_within_seconds: int | None = None
    exclude_labels: tuple[str, ...] = ()
    hold_labels: tuple[str, ...] = ()
    hold_expires_seconds: int | None = 12 * 3600
    debounce_seconds: int = 300
    max_change_requests: int = 3
    max_attempts: int = 4
    redispatch_after_seconds: int = 1800
    redispatch_backoff_cap_seconds: int = 21600


@dataclass(frozen=True)
class CaseView:
    state: str
    attempt: int
    finished_at: datetime | None
    detail: str = ""


@dataclass(frozen=True)
class Decision:
    turn: str
    reason: str
    dispatch: bool = False
    last_reviewed_sha: str | None = None
    trace: DecisionTrace | None = field(default=None, compare=False)


def _pull(pr: PullRequest, now: datetime) -> dict:
    return {
        "number": pr.number,
        "title": pr.title,
        "draft": pr.draft,
        "author": pr.author,
        "head_sha": pr.head_sha,
        "labels": list(pr.labels),
        "age_seconds": (now - pr.created_at).total_seconds(),
        "activity_seconds": (now - pr.updated_at).total_seconds(),
    }


def _policy(policy: Policy) -> dict:
    return {
        "reviewer_login": policy.reviewer_login,
        "min_pr": policy.min_pr,
        "only_pulls": list(policy.only_pulls),
        "max_age_seconds": policy.max_age_seconds,
        "active_within_seconds": policy.active_within_seconds,
        "exclude_labels": list(policy.exclude_labels),
        "hold_labels": list(policy.hold_labels),
        "hold_expires_seconds": policy.hold_expires_seconds,
        "quiet_seconds": policy.debounce_seconds,
        "max_change_requests": policy.max_change_requests,
        "max_attempts": policy.max_attempts,
        "after_seconds": policy.redispatch_after_seconds,
        "cap_seconds": policy.redispatch_backoff_cap_seconds,
    }


def _reviews(reviews: Sequence[Review]) -> list[dict]:
    return [
        {
            "index": idx,
            "user": review.user,
            "state": review.state,
            "commit_id": review.commit_id,
            "dismissed": review.dismissed,
        }
        for idx, review in sorted(enumerate(reviews), key=lambda pair: (pair[1].submitted_at, pair[1].id))
    ]


def _decision(chart: StateChart, result: dict) -> Decision:
    validate_turn_result(result)
    return Decision(result["turn"], result["reason"], result["dispatch"], result.get("sha"), chart.trace(result))


def hold(pr: PullRequest, *, now: datetime, policy: Policy) -> tuple[str | None, bool]:
    label, fresh = _review_chart().call(
        "hold_status",
        list(pr.labels),
        list(policy.hold_labels),
        (now - pr.updated_at).total_seconds(),
        policy.hold_expires_seconds,
    )
    return label, fresh


def scope(
    pr: PullRequest, *, now: datetime, policy: Policy, active_hold: bool = False, chart: StateChart | None = None,
    observe: Callable[[DecisionTrace], None] | None = None,
) -> Decision | None:
    """Run the same entry chart before requesting expensive forge observations."""
    chart = chart or _review_chart()
    result = chart.decide({**_pull(pr, now), "scope_only": True, "active_hold": active_hold}, _policy(policy))
    decision = None if result.get("action") == "observe" else _decision(chart, result)
    if observe is not None:
        observe(chart.trace(result))
    return decision


def review_status(reviews: Sequence[Review], *facts: object, select: Callable[..., object] | None) -> dict:
    evidence = _reviews(reviews)
    baseline = _review_chart().call("review_status", evidence, *facts)
    # A mandatory projection must reach the forge even if a project override
    # would return a conflicting status or fail during evaluation.
    if baseline.get("mandatory"):
        return baseline
    result = select(evidence, *facts) if select else baseline
    if not isinstance(result, dict) or result.get("review") not in ("success", "pending", "failure", "error"):
        raise ValueError("invalid review status")
    if result.get("ready") not in ("success", "pending", "failure"):
        raise ValueError("invalid readiness status")
    # An applied policy can withhold success, never manufacture approval or bypass CI.
    if any(result[k] == "success" and baseline[k] != "success" for k in ("review", "ready")):
        raise ValueError("review status attempted to promote unverified evidence")
    if result["ready"] == "success" and result["review"] != "success":
        raise ValueError("readiness requires successful review")
    index = result.get("index")
    if index is not None and (type(index) is not int or not 0 <= index < len(reviews)):
        raise ValueError("invalid review status evidence")
    return result


def verdicts_at_head(
    reviews: Sequence[Review],
    head: str,
    equivalent_heads: set[str] | frozenset[str],
    *,
    select: Callable[..., object] | None = None,
) -> dict[str, Review]:
    """Resolve a Starlark verdict selection back to observed forge records."""
    evidence = _reviews(reviews)
    parents = sorted(equivalent_heads)
    result = (
        select(evidence, head, parents)
        if select is not None
        else _review_chart().call("verdicts_at_head", evidence, head, parents)
    )
    if not isinstance(result, dict):
        raise ValueError("verdict selection must map reviewer names to observed reviews")  # noqa: TRY004
    selected = {}
    for user, value in result.items():
        index = value.get("index") if isinstance(value, dict) else None
        if type(index) is not int or not 0 <= index < len(reviews):
            raise ValueError("verdict selection must reference an observed review")
        review = reviews[index]
        same_patch = review.state == "APPROVED" and review.commit_id in equivalent_heads
        if review.user != user or review.dismissed or review.state not in VERDICT_STATES:
            raise ValueError("verdict selection returned an invalid review")
        if review.commit_id != head and not same_patch:
            raise ValueError("verdict selection returned a review for unverified changes")
        selected[user] = review
    return selected


def decide(
    pr: PullRequest,
    reviews: Sequence[Review],
    *,
    first_seen: datetime,
    cases: Sequence[CaseView],
    now: datetime,
    policy: Policy,
    equivalent_heads: set[str] | frozenset[str] = frozenset(),
    approval_applies: Callable[[Review], bool] | None = None,
    managed: bool = False,
    awaiting_rebase: bool = False,
    integration_branch: bool = False,
    open_children: int = 0,
    requested: bool = False,
    chart: StateChart | None = None,
) -> Decision:
    chart = chart or _review_chart()
    if approval_applies is not None and equivalent_heads:
        # Applied charts have a strict PullObservation schema. Use the existing equivalent_heads
        # field, and suppress inheritance only after selecting the verdict so an older one cannot revive.
        eligible = [review for review in reviews if review.user != pr.author]
        verdict = verdicts_at_head(eligible, pr.head_sha, equivalent_heads).get(policy.reviewer_login)
        if verdict is not None and verdict.commit_id != pr.head_sha and not approval_applies(verdict):
            equivalent_heads = frozenset()
    # Older pinned records reject unknown keys. Only send new facts the pin accepts.
    fields = chart.observation_fields
    child_facts = {"integration_branch": integration_branch, "open_children": open_children, "requested": requested}
    result = chart.decide(
        {
            **_pull(pr, now),
            **{key: value for key, value in child_facts.items() if fields is None or key in fields},
            "head_age_seconds": (now - first_seen).total_seconds(),
            "equivalent_heads": sorted(equivalent_heads),
            "reviews": _reviews(reviews),
            "cases": [
                {
                    "state": case.state,
                    "attempt": case.attempt,
                    "detail": case.detail,
                    "elapsed_seconds": (now - case.finished_at).total_seconds() if case.finished_at else None,
                }
                for case in cases
            ],
            "managed": managed,
            "awaiting_rebase": awaiting_rebase,
        },
        _policy(policy),
    )
    return _decision(chart, result)
