"""Turn policy for flake spans and open repair pull requests, evaluated via Starlark mend_turn."""

from __future__ import annotations

import re
from collections.abc import Callable, Sequence
from dataclasses import asdict, dataclass, field, replace
from datetime import datetime
from functools import cache

from firestorm.bundles.manifest import digest
from firestorm.bundles.stormfile import DEFS
from firestorm.plugins.forgejo import PullRequest
from firestorm.plugins.midden import Span
from firestorm.statechart import DecisionTrace, StateChart, validate_turn_result
from firestorm.watch.ci_triage import TriageResult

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
EXECUTION_ENTRIES = frozenset({"after_ci_rerun", "execute_follow_up", "follow_up_result"})


@cache
def _mend_chart() -> StateChart:
    return StateChart.from_defs("mend_turn.star")


def bind_mend_turn(chart: StateChart | None) -> StateChart:
    """Use the installed graph only when the watch has no saved turn pin."""
    chart = chart or _mend_chart()
    if chart.rule_graph is not None:
        if chart.arity != 2:
            raise ValueError("a mend turn graph requires observations and policy")
        if missing := EXECUTION_ENTRIES.difference(chart.entries):
            raise ValueError(f"a mend turn graph is missing execution entries: {', '.join(sorted(missing))}")
    return chart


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
    wip: bool = False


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
    head_sha: str = ""
    visible_hold: bool = False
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


def _validate_result(result: dict) -> None:
    validate_turn_result(result)
    if type(result.get("visible_hold", False)) is not bool:
        raise ValueError("invalid mend decision: visible_hold must be bool")


def _decision(chart: StateChart, result: dict) -> MendDecision:
    return MendDecision(
        result["turn"],
        result["reason"],
        result["dispatch"],
        pr=result.get("pr"),
        needs=tuple(result.get("needs", ())),
        requested_rebase=result.get("requested_rebase", False),
        action=result.get("action", ""),
        visible_hold=result.get("visible_hold", False),
        trace=chart.trace(result),
    )


def _require_handoff(chart: StateChart, result: dict, action: str) -> None:
    if chart.rule_graph is not None:
        # Resolve the declaration, never an executor or a grant. Live callers
        # still revalidate the witnesses before acting; replay stops here.
        chart.rule_graph.resolve_handoff(result["visited_state"], action, f"mend_{action}")


def evaluate_turn(
    chart: StateChart, item: dict, policy: dict, *saved_args: dict, start: str | None = None,
) -> dict:
    """Settle and validate a scope/turn decision without observing or mutating the host."""
    # Saved machines can declare additional defaulted records. A typed replacement
    # only takes the two inputs it would receive live.
    args = saved_args if chart.rule_graph is None else ()
    result = chart.decide(item, policy, *args, start=start)
    action = result.get("action", "")
    if item.get("scope_only") and action == "observe":
        _require_handoff(chart, result, "observe_repairs")
        return result
    _validate_result(result)
    if chart.rule_graph is not None:
        if action and (action not in {"inspect_ci", "rerun_ci"} or result["dispatch"]):
            raise ValueError(f"invalid mend turn action: {action!r}")
        if result["dispatch"]:
            action = "offer_follow_up" if result.get("pr") is not None else "offer_repair"
        if action:
            _require_handoff(chart, result, action)
    return result


def scope(
    span: Span, *, policy: MendPolicy, chart: StateChart | None = None,
    observe: Callable[[DecisionTrace], None] | None = None,
) -> MendDecision | None:
    """Check chart scope before fetching pull requests for the span."""
    chart = bind_mend_turn(chart)
    result = evaluate_turn(chart, {**_span(span, None, policy), "scope_only": True}, _policy(policy))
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
    chart = bind_mend_turn(chart)
    result = evaluate_turn(
        chart,
        {
            **_span(span, now, policy),
            "pulls": [_pull(pr, span, now, policy) for pr in pulls],
            "cases": [_case(case, now) for case in cases],
            "pending_rebase": asdict(pending_rebase) if pending_rebase is not None else None,
        },
        _policy(policy),
    )
    decision = _decision(chart, result)
    return replace(decision, head_sha=next((pr.head_sha for pr in pulls if pr.number == decision.pr), ""))


_LEGACY_EXECUTION = "mend_execution_v1.star"
_LEGACY_EXECUTION_DIGEST = "sha256:46d0dd65af950ef67ae4adea91abe84df243c83d898ac8817b2dacaef259b016"


@cache
def _legacy_execution_chart() -> StateChart:
    source = DEFS.joinpath("mend_execution.star").read_text()
    if digest(source) != _LEGACY_EXECUTION_DIGEST:
        raise ValueError("the immutable mend execution v1 compatibility module has changed")
    return StateChart.from_source(source, filename=f"defs/{_LEGACY_EXECUTION}")


def _validate_execution(entry: str, facts: dict, result: dict) -> None:
    """An execution exit can act only on the pull/head it observed."""
    _validate_result(result)
    for key in ("pr", "head_sha"):
        if key in result and (type(result[key]) is not type(facts[key]) or result[key] != facts[key]):
            raise ValueError(f"mend execution cannot change the observed {key}")

    action, dispatch = result.get("action", ""), result["dispatch"]
    if entry == "after_ci_rerun":
        valid = action in ("", "start_follow_up") if dispatch else action in ("", "reobserve_turn")
    elif entry == "execute_follow_up":
        valid = action == "start_follow_up" if dispatch else action in ("", "start_restack")
    else:  # follow_up_result: it can wait or close the existing activation, not dispatch another.
        valid = not dispatch and (action == "" or (
            action == "close_follow_up" and result["turn"] in {"updated", "no_change", "failed"}
        ))
        if action == "close_follow_up" and result["turn"] == "updated":
            pull = facts["pull"]
            if pull is None or pull["state"] != "open" or pull["merged"] or pull["head_sha"] == facts["head_sha"]:
                raise ValueError("mend follow-up cannot record an update without a new open head")
    if not valid:
        raise ValueError(f"invalid mend execution exit for {entry}: {action!r}, dispatch={dispatch}")


def evaluate_execution(
    entry: str, item: dict, policy: dict, *saved_args: dict, chart: StateChart | None,
) -> tuple[StateChart, dict]:
    """Resolve and validate the same execution entry in live dispatch and bundle replay."""
    if entry not in EXECUTION_ENTRIES:
        raise ValueError(f"unknown mend execution entry: {entry}")
    chart = bind_mend_turn(chart)
    if entry in chart.entries:
        execution = chart
        args = saved_args if chart.rule_graph is None else ()
    else:
        # Only historical machines can get here; the fallback has its own two-input contract.
        execution = _legacy_execution_chart()
        args = ()
    result = execution.decide(item, policy, *args, start=entry)
    _validate_execution(entry, item["execution"], result)
    action = result.get("action", "")
    if entry == "after_ci_rerun" and result["dispatch"]:
        # The scheduler still needs to admit this follow-up before it starts.
        action = "offer_follow_up"
    if action:
        _require_handoff(execution, result, action)
    return execution, result


def execution_decision(
    entry: str, facts: dict, *, policy: MendPolicy, chart: StateChart | None,
) -> MendDecision:
    execution, result = evaluate_execution(entry, {"execution": facts}, _policy(policy), chart=chart)
    # Unlike a top-level turn, execution is already scoped to a single pull at
    # an exact head. Keep that witness through the scheduler's live preflight.
    return replace(_decision(execution, result), pr=facts["pr"], head_sha=facts["head_sha"])
