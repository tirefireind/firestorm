"""Turn policy for flake spans and open repair pull requests, evaluated via Starlark mend_turn."""

from __future__ import annotations

import re
from collections.abc import Callable, Sequence
from dataclasses import asdict, dataclass, field
from datetime import datetime
from functools import cache

from firestorm.statechart import DecisionTrace, StateChart, validate_turn_result
from firestorm.watch.ci_triage import TriageResult
from firestorm.watch.forgejo import PullRequest
from firestorm.watch.midden import Span

OUT_OF_SCOPE, SETTLING, REVIEW, BURNIN, MENDER, AUTHOR, DIRECTOR = (
    "out_of_scope",
    "settling",
    "review",
    "burnin",
    "mender",
    "author",
    "director",
)
FAILING = ("failure", "error")
CONFLICT, CHANGES, CI, REBASE = "conflict", "changes_requested", "ci_failing", "rebase"


@cache
def _mend_chart() -> StateChart:
    return StateChart.from_defs("mend_turn.star")


MEND_BRANCH_PREFIX = "firestorm/flake-"


@dataclass(frozen=True)
class MendPolicy:
    author_login: str
    labels: tuple[str, ...] = ()
    exclude_labels: tuple[str, ...] = ()
    only_spans: tuple[int, ...] = ()
    min_age_seconds: int = 0
    branch_prefix: str = MEND_BRANCH_PREFIX
    max_pull_requests: int = 2
    burnin_seconds: int = 3 * 86400
    max_attempts: int = 3
    redispatch_after_seconds: int = 1800
    redispatch_backoff_cap_seconds: int = 21600
    max_follow_ups: int = 3
    max_open_pull_requests: int | None = 6
    hold_label: str = "wip"
    visible_follow_up_hold: bool = False
    hold_seconds: int = 12 * 3600
    verdict_wait_seconds: int = 4 * 3600


@dataclass(frozen=True)
class Verdict:
    user: str
    state: str
    commit_id: str


@dataclass(frozen=True)
class RepairPull:
    number: int
    state: str
    changed_at: datetime
    head_sha: str = ""
    mergeable: bool = True
    labels: tuple[str, ...] = ()
    verdicts: tuple[Verdict, ...] = ()
    ci_state: str = "none"
    head_seen_at: datetime | None = None
    head_ref: str = ""
    restack: str = ""
    active_hold: bool = False
    ci_logs: bool = False
    ci: TriageResult | None = None
    ci_rerun: bool = False


@dataclass(frozen=True)
class PendingRebase:
    number: int
    requested: bool


@dataclass(frozen=True)
class MendView:
    kind: str
    state: str
    attempt: int
    finished_at: datetime | None
    detail: str = ""
    pr: int | None = None
    head_sha: str = ""
    needs: tuple[str, ...] = ()


@dataclass(frozen=True)
class MendDecision:
    turn: str
    reason: str
    dispatch: bool = False
    pr: int | None = None
    needs: tuple[str, ...] = field(default=())
    requested_rebase: bool = False
    action: str = ""
    trace: DecisionTrace | None = field(default=None, compare=False)


def branch(span: Span, policy: MendPolicy) -> str:
    target = span.label.rpartition(":")[2] or span.label.rpartition("/")[2]
    slug = re.sub(r"[^a-z0-9]+", "-", target.lower()).strip("-")[:40] or "test"
    return f"{policy.branch_prefix}{span.id}-{slug}"


def claims(head_ref: str, span: Span, policy: MendPolicy) -> bool:
    return head_ref.startswith(f"{policy.branch_prefix}{span.id}-")


def holds_pull(pr: PullRequest, *, now: datetime, policy: MendPolicy) -> bool:
    """Recheck a human hold using fresh forge evidence before applying an effect."""
    return bool(
        _mend_chart().call(
            "hold_status",
            list(pr.labels),
            policy.hold_label,
            (now - pr.updated_at).total_seconds(),
            policy.hold_seconds,
            policy.visible_follow_up_hold,
        )
    )


def _span(span: Span, now: datetime | None, policy: MendPolicy) -> dict:
    includes, excludes = _mend_chart().call(
        "match_label_patterns", span.label, list(policy.labels), list(policy.exclude_labels)
    ) if policy.labels or policy.exclude_labels else ([], [])
    return {
        "id": span.id,
        "active": span.active,
        "opened_seconds_ago": (now - span.opened_at).total_seconds() if now and span.opened_at else None,
        "assigned_pr": span.pr,
        "included_labels": includes,
        "excluded_labels": excludes,
    }


def _case(case: MendView, now: datetime) -> dict:
    return {
        "kind": case.kind,
        "state": case.state,
        "attempt": case.attempt,
        "detail": case.detail,
        "needs": list(case.needs),
        "pr": case.pr,
        "head_sha": case.head_sha,
        "elapsed_seconds": (now - case.finished_at).total_seconds() if case.finished_at else None,
    }


def _policy(policy: MendPolicy) -> dict:
    return {
        "author_login": policy.author_login,
        "only_spans": list(policy.only_spans),
        "require_label": bool(policy.labels),
        "hold_label": policy.hold_label,
        # Old pinned turn charts reject unknown fields. Only a new minion rule can opt in.
        **({"visible_follow_up_hold": True} if policy.visible_follow_up_hold else {}),
        "hold_seconds": policy.hold_seconds,
        "verdict_wait_seconds": policy.verdict_wait_seconds,
        "min_age_seconds": policy.min_age_seconds,
        "burnin_seconds": policy.burnin_seconds,
        "max_pull_requests": policy.max_pull_requests,
        "max_attempts": policy.max_attempts,
        "max_follow_ups": policy.max_follow_ups,
        "after_seconds": policy.redispatch_after_seconds,
        "cap_seconds": policy.redispatch_backoff_cap_seconds,
    }


def _pull(pr: RepairPull, span: Span, now: datetime, policy: MendPolicy) -> dict:
    return {
        "number": pr.number,
        "state": pr.state,
        "head_sha": pr.head_sha,
        "mergeable": pr.mergeable,
        "labels": list(pr.labels),
        "verdicts": [asdict(verdict) for verdict in pr.verdicts],
        "ci_state": pr.ci_state,
        "head_age_seconds": (now - pr.head_seen_at).total_seconds() if pr.head_seen_at else None,
        "restack": pr.restack,
        "claimed": claims(pr.head_ref, span, policy),
        "changed_seconds_ago": (now - pr.changed_at).total_seconds(),
        "active_hold": pr.active_hold,
        "ci_logs": pr.ci_logs,
        "ci": {
            "kind": pr.ci.kind,
            "retryable": pr.ci.retryable,
            "rerun": pr.ci_rerun,
            "failed_targets": list(pr.ci.failed_targets),
            "compiler_errors": list(pr.ci.compiler_errors),
            "infra_signatures": list(pr.ci.infra_signatures),
            "target_failures_only": pr.ci.target_failures_only,
            "touched_files": list(pr.ci.touched_files) if pr.ci.touched_files is not None else None,
            "touched_packages": list(pr.ci.touched_packages) if pr.ci.touched_packages is not None else None,
            "outside_touched_packages": list(pr.ci.outside_touched_packages),
            "ci_unrelated": list(pr.ci.ci_unrelated),
            "diff_merge_base": pr.ci.diff_merge_base,
            "failed_invocations": [list(failure) for failure in pr.ci.failed_invocations],
            "changed_inputs": list(pr.ci.changed_inputs),
            "matching_base_failures": list(pr.ci.matching_base_failures),
        }
        if pr.ci is not None
        else None,
    }


def _decision(chart: StateChart, result: dict) -> MendDecision:
    validate_turn_result(result)
    return MendDecision(
        result["turn"],
        result["reason"],
        result["dispatch"],
        pr=result.get("pr"),
        needs=tuple(result.get("needs", ())),
        requested_rebase=result.get("requested_rebase", False),
        action=result.get("action", ""),
        trace=chart.trace(result),
    )


def scope(
    span: Span, *, policy: MendPolicy, chart: StateChart | None = None,
    observe: Callable[[DecisionTrace], None] | None = None,
) -> MendDecision | None:
    """Check chart scope before fetching pull requests for the span."""
    chart = chart or _mend_chart()
    result = chart.decide({**_span(span, None, policy), "scope_only": True}, _policy(policy))
    decision = None if result.get("action") == "observe" else _decision(chart, result)
    if observe is not None:
        observe(chart.trace(result))
    return decision


def decide(
    span: Span,
    pulls: Sequence[RepairPull],
    cases: Sequence[MendView],
    *,
    now: datetime,
    policy: MendPolicy,
    pending_rebase: PendingRebase | None = None,
    chart: StateChart | None = None,
) -> MendDecision:
    chart = chart or _mend_chart()
    result = chart.decide(
        {
            **_span(span, now, policy),
            "pulls": [_pull(pr, span, now, policy) for pr in pulls],
            "cases": [_case(case, now) for case in cases],
            "pending_rebase": asdict(pending_rebase) if pending_rebase is not None else None,
        },
        _policy(policy),
    )
    return _decision(chart, result)
