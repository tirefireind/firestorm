"""Forge observations and adapters for the Starlark review turn chart."""

from __future__ import annotations

from collections.abc import Callable, Sequence
from dataclasses import dataclass, field
from datetime import datetime
from functools import cache, partial
from typing import Protocol

import starlark

from firestorm.bundles.execution import PinnedRules
from firestorm.bundles.manifest import Bundle, digest
from firestorm.bundles.runtime import RuleError
from firestorm.bundles.stormfile import DEFS, DEFS_LABEL, REPOSITORY_DEFS_LABEL
from firestorm.plugins.forgejo import VERDICT_STATES, PullRequest, Review
from firestorm.statechart import DecisionTrace, StateChart, validate_turn_result

OUT_OF_SCOPE, AUTHOR, SETTLING, REVIEWER, DIRECTOR = ("out_of_scope", "author", "settling", "reviewer", "director")


class TurnObserver(Protocol):
    def __call__(self, trace: DecisionTrace, slot: str | None = None, /) -> None: ...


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
    slot: str | None = field(default=None, compare=False)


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


def _decision(chart: StateChart, result: dict, slot: str | None = None) -> Decision:
    validate_turn_result(result)
    return Decision(result["turn"], result["reason"], result["dispatch"], result.get("sha"), chart.trace(result), slot)


def hold(pr: PullRequest, *, now: datetime, policy: Policy) -> tuple[str | None, bool]:
    label, fresh = _review_chart().call(
        "hold_status",
        list(pr.labels),
        list(policy.hold_labels),
        (now - pr.updated_at).total_seconds(),
        policy.hold_expires_seconds,
    )
    return label, fresh


@cache
def legacy_review_admission() -> StateChart:
    filename = "review_sweep.star"
    contract = "review_turn.star"
    return StateChart.from_source(
        DEFS.joinpath(filename).read_text(),
        "review_admission",
        filename=f"defs/{filename}",
        modules={f"{DEFS_LABEL}:{contract}": DEFS.joinpath(contract).read_text()},
    )


def _intake_chart(chart: StateChart | None, compat: StateChart | None) -> tuple[StateChart, str | None]:
    """Select the chart and any override of the caller's primary receipt slot."""
    if chart is not None and chart.arity == 3:
        return chart, None
    if compat is not None:
        return compat, "turn_compat"
    if chart is not None:
        # Replay binds this fixed policy for bundles that predate the explicit slot.
        return legacy_review_admission(), "turn_compat"
    return _review_chart(), None


def intake_fault(result: dict, start: str | None, facts: dict) -> ValueError | None:
    """Validate intake at the same live/shadow boundary."""
    action = result.get("action")
    if (start is None and action == "observe") or (start == "observe_review" and action == "observe"):
        return None
    if start == "observe_review" and action == "probe_git":
        return ValueError("review observation requested the same Git probe twice") if facts.get("git_probed") else None
    try:
        validate_turn_result(result)
        if start != "admit_offer" and result["dispatch"]:
            raise ValueError("a review observation cannot dispatch before evidence is collected")
    except ValueError as exc:
        return exc
    return None


def _evaluate(
    chart: StateChart,
    args: tuple[dict, ...],
    observe: TurnObserver | None,
    *,
    slot: str | None = None,
    start: str | None = None,
    intake: bool = False,
    compatibility_probe: bool = False,
) -> dict:
    try:
        result = chart.decide(*args, start=start)
    except (ValueError, starlark.StarlarkError):
        if observe is not None and intake:
            observe(chart.trace_attempt(*args, start=start, disposition="evaluation_error"), slot)
        raise
    fault = intake_fault(result, start, args[-1]) if intake else None
    if observe is not None and not (compatibility_probe and result.get("action") == "observe"):
        observe(chart.trace(result, host_disposition="refused") if fault else chart.trace(result), slot)
    if fault is not None:
        raise fault
    return result


def _observation_gate(chart: StateChart, result: dict, slot: str | None = None) -> Decision:
    decision = _decision(chart, result, slot)
    if decision.dispatch:
        raise ValueError("a review observation cannot dispatch before evidence is collected")
    return decision


def scope(
    pr: PullRequest,
    *,
    now: datetime,
    policy: Policy,
    active_hold: bool = False,
    chart: StateChart | None = None,
    observe: TurnObserver | None = None,
    intake: dict | None = None,
    compat: StateChart | None = None,
) -> Decision | None:
    """Run the pinned intake before requesting expensive forge observations."""
    chart = chart or _review_chart()
    args = ({**_pull(pr, now), "scope_only": True, "active_hold": active_hold}, _policy(policy))
    if chart.arity == 3 or intake is not None:
        selected, slot = _intake_chart(chart, compat)
        result = _evaluate(
            selected, (*args, (intake or {}) | {"legacy": slot is not None}), observe,
            slot=slot, intake=True, compatibility_probe=slot is not None,
        )
        if slot is None or result.get("action") != "observe":
            return None if result.get("action") == "observe" else _observation_gate(selected, result, slot)
    result = _evaluate(chart, args, observe)
    return None if result.get("action") == "observe" else _observation_gate(chart, result)


def observe_review(
    pr: PullRequest,
    *,
    now: datetime,
    policy: Policy,
    chart: StateChart | None,
    intake: dict,
    observe: TurnObserver,
    compat: StateChart | None = None,
) -> tuple[str | None, Decision | None, bool]:
    selected, slot = _intake_chart(chart, compat)
    result = _evaluate(
        selected, (_pull(pr, now), _policy(policy), intake), observe, slot=slot, start="observe_review", intake=True,
    )
    action = result.get("action")
    gate = None if action in {"observe", "probe_git"} else _observation_gate(selected, result, slot)
    return action, gate, result.get("managed", False)


def admit_offer(
    pr: PullRequest,
    *,
    now: datetime,
    policy: Policy,
    chart: StateChart | None,
    intake: dict,
    decision: Decision,
    recovering: bool,
    observe: TurnObserver,
    compat: StateChart | None = None,
) -> Decision:
    selected, slot = _intake_chart(chart, compat)
    facts = intake | {
        "previous": {
            "turn": decision.turn,
            "reason": decision.reason,
            "dispatch": decision.dispatch,
            "sha": decision.last_reviewed_sha,
        },
        "recovering": recovering,
    }
    result = _evaluate(selected, (_pull(pr, now), _policy(policy), facts), observe, slot=slot, start="admit_offer")
    return _decision(selected, result, slot)


def unavailable_offer_trace(
    chart: StateChart | None, missing: str, compat: StateChart | None,
) -> tuple[DecisionTrace, str | None]:
    # No offer evaluation happened; record the same slot the offer would have used.
    selected, slot = _intake_chart(chart, compat)
    return selected.trace_attempt(start="admit_offer", disposition="unavailable", missing=missing), slot


def review_inputs(reviews: Sequence[Review], *facts: object) -> list:
    return [_reviews(reviews), *facts]


@cache
def review_status_baseline() -> tuple[dict, Callable[..., dict]]:
    filename = "review_status_v1.star"
    layer = "sha256:a514c78110136509a9af9f527188db0db8c241f412795d2e00fec186b0ffcefc"
    label = f"{REPOSITORY_DEFS_LABEL}:{filename}"
    ref = {"kind": "function", "label": label, "name": "review_status"}
    source = (DEFS / "review_status.star").read_text()
    if digest(source) != layer:
        raise RuleError("immutable review status v1 module has changed")
    bundle = Bundle({"modules": {label: layer}}, {layer: source})
    return {"ref": ref, "layer": layer}, PinnedRules(bundle).policy(ref)


def evaluate_review_status(
    inputs: list,
    *,
    baseline: Callable[..., dict],
    select: Callable[..., object] | None,
) -> dict:
    baseline = baseline(*inputs)
    # A mandatory projection must reach the forge even if a project override
    # would return a conflicting status or fail during evaluation.
    if baseline.get("mandatory"):
        return baseline
    result = select(*inputs) if select else baseline
    if not isinstance(result, dict) or result.get("review") not in ("success", "pending", "failure", "error"):
        raise ValueError("invalid review status")
    if result.get("ready") not in ("success", "pending", "failure"):
        raise ValueError("invalid readiness status")
    if not isinstance(result.get("description"), str):
        raise ValueError("invalid review status description")
    # An applied policy can withhold success, never manufacture approval or bypass CI.
    if any(result[k] == "success" and baseline[k] != "success" for k in ("review", "ready")):
        raise ValueError("review status attempted to promote unverified evidence")
    if result["ready"] == "success" and result["review"] != "success":
        raise ValueError("readiness requires successful review")
    index = result.get("index")
    if index is not None and (type(index) is not int or not 0 <= index < len(inputs[0])):
        raise ValueError("invalid review status evidence")
    return result


def review_status(reviews: Sequence[Review], *facts: object, select: Callable[..., object] | None) -> dict:
    _, baseline = review_status_baseline()
    return evaluate_review_status(review_inputs(reviews, *facts), baseline=baseline, select=select)


def verdicts_at_head(
    reviews: Sequence[Review],
    head: str,
    equivalent_heads: set[str] | frozenset[str],
    *,
    select: Callable[..., object] | None = None,
) -> dict[str, Review]:
    """Resolve a Starlark verdict selection back to observed forge records."""
    evidence = review_inputs(reviews, head, sorted(equivalent_heads))
    select = select or partial(_review_chart().call, "verdicts_at_head")
    return {user: reviews[index] for user, index in evaluate_verdict_selection(evidence, select).items()}


def evaluate_verdict_selection(inputs: list, select: Callable[..., object]) -> dict[str, int]:
    evidence, head, equivalent_heads = inputs
    by_index = {row["index"]: row for row in evidence}
    result = select(*inputs)
    if not isinstance(result, dict):
        raise ValueError("verdict selection must map reviewer names to observed reviews")  # noqa: TRY004
    selected = {}
    for user, value in result.items():
        index = value.get("index") if isinstance(value, dict) else None
        if type(index) is not int or index not in by_index:
            raise ValueError("verdict selection must reference an observed review")
        review = by_index[index]
        same_patch = review["state"] == "APPROVED" and review["commit_id"] in equivalent_heads
        if review["user"] != user or review["dismissed"] or review["state"] not in VERDICT_STATES:
            raise ValueError("verdict selection returned an invalid review")
        if review["commit_id"] != head and not same_patch:
            raise ValueError("verdict selection returned a review for unverified changes")
        selected[user] = index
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
    intake: dict | None = None,
    compat: StateChart | None = None,
    observe: TurnObserver | None = None,
) -> Decision:
    chart = chart or _review_chart()
    if approval_applies is not None and equivalent_heads:
        # Applied charts have a strict PullObservation schema. Use the existing equivalent_heads
        # field, and suppress inheritance only after selecting the verdict so an older one cannot revive.
        eligible = [review for review in reviews if review.user != pr.author]
        verdict = verdicts_at_head(eligible, pr.head_sha, equivalent_heads).get(policy.reviewer_login)
        if verdict is not None and verdict.commit_id != pr.head_sha and not approval_applies(verdict):
            equivalent_heads = frozenset()
    pull = _pull(pr, now)
    child_facts = {"integration_branch": integration_branch, "open_children": open_children, "requested": requested}
    facts = {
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
    }

    def turn_facts(pin: StateChart) -> dict:
        # The compatibility adapter and the delegated turn have independent strict schemas.
        fields = pin.observation_fields
        return {**pull, **{key: value for key, value in child_facts.items() if fields is None or key in fields}, **facts}

    args = (turn_facts(chart), _policy(policy))
    if chart.arity == 3:
        return _decision(chart, _evaluate(chart, (*args, intake or {}), observe))
    if intake is not None:
        selected, slot = _intake_chart(chart, compat)
        result = _evaluate(selected, (turn_facts(selected), args[1], intake | {"legacy": True}), observe, slot=slot)
        if result.get("action") != "delegate":
            return _decision(selected, result, slot)
        args[1]["max_change_requests"] = result["change_limit"]
    return _decision(chart, _evaluate(chart, args, observe))
