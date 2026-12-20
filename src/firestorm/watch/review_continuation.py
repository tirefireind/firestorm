"""Pinned readiness and landing intent, journaled separately from review publication."""

from __future__ import annotations

import json
from collections.abc import Callable
from copy import copy
from dataclasses import dataclass
from enum import StrEnum
from functools import cache, partial
from typing import TYPE_CHECKING, Any

from firestorm.bundles.binding import target_scope
from firestorm.bundles.execution import PinnedRules
from firestorm.bundles.manifest import Bundle, digest
from firestorm.bundles.runtime import RuleError
from firestorm.bundles.stormfile import DEFS, REPOSITORY_DEFS_LABEL
from firestorm.plugins.forgejo import ANNOTATIONS
from firestorm.statechart import DecisionTrace, StateChart
from firestorm.watch.policy import (
    evaluate_review_status,
    evaluate_verdict_selection,
    review_inputs,
    review_status_baseline,
)

if TYPE_CHECKING:
    from collections.abc import Sequence
    from datetime import datetime

    from firestorm.plugins.forgejo import ForgejoMergeRebaseConflict, PullRequest, Review
    from firestorm.watch.review import Reviewing

CONTINUATION = "review_continuation"
STATUS = "review_status"
VERDICTS = "verdicts_at_head"
_FILENAME = "review_continuation_v1.star"
_COMPAT_DIGEST = "sha256:1f11c1f0729b40940466e1a1dee4b3df7c8d5cbb33a0c0a1cad93de86e984a34"
_REFERENCE = {"kind": "function", "label": f"{REPOSITORY_DEFS_LABEL}:{_FILENAME}", "name": CONTINUATION}


class MergeOutcome(StrEnum):
    WAIT = "wait"
    REFUSED = "refused"
    UNCONFIRMED = "unconfirmed"
    NEEDS_UPDATE = "needs_update"
    REBASE_CONFLICT = "rebase_conflict"
    MERGED = "merged"


@dataclass(frozen=True)
class MergeReceipt:
    outcome: MergeOutcome
    pull: PullRequest | None = None
    conflict: ForgejoMergeRebaseConflict | None = None
    reason: str = ""


@dataclass(frozen=True)
class Readiness:
    state: str | None = None
    attempted: str | None = None
    base_sha: str | None = None
    checks: tuple[str, ...] = ()
    ci: str = "none"


class StatusPolicy:
    def __init__(
        self,
        bundle: Bundle | None = None,
        ref: dict[str, str] | None = None,
        *,
        chart: StateChart | None = None,
    ) -> None:
        if chart is None:
            baseline_pin, self.baseline = review_status_baseline()
        else:
            # Read-only support for receipts from before the versioned module.
            baseline_pin, self.baseline = chart.definition, partial(chart.call, "review_status")
        self.select = None
        override = None
        if ref is not None:
            assert bundle is not None
            self.select = PinnedRules(bundle).policy(ref)
            override = {
                "manifest_id": bundle.manifest_id,
                "ref": ref,
                "layer": bundle.manifest["modules"][ref["label"]],
            }
        self.definition = {"baseline": baseline_pin, "override": override}

    def decide(self, facts: dict[str, Any]) -> dict:
        return evaluate_review_status(facts["inputs"], baseline=self.baseline, select=self.select)


@cache
def _verdict_baseline() -> tuple[dict, Callable[..., Any]]:
    filename = "review_verdicts_v1.star"
    layer = "sha256:3c477e9797d3a5a184ea2b3464aa52bb3e4c0bfd8dec6f122be1bd237beea96a"
    label = f"{REPOSITORY_DEFS_LABEL}:{filename}"
    ref = {"kind": "function", "label": label, "name": VERDICTS}
    source = (DEFS / "review_verdicts.star").read_text()
    if digest(source) != layer:
        raise RuleError("immutable review verdicts v1 module has changed")
    bundle = Bundle({"modules": {label: layer}}, {layer: source})
    return {"ref": ref, "layer": layer}, PinnedRules(bundle).policy(ref)


class VerdictPolicy:
    def __init__(self, bundle: Bundle | None = None, ref: dict[str, str] | None = None) -> None:
        baseline, self.baseline = _verdict_baseline()
        self.select = None
        override = None
        if ref is not None:
            assert bundle is not None
            self.select = PinnedRules(bundle).policy(ref)
            override = {
                "manifest_id": bundle.manifest_id,
                "ref": ref,
                "layer": bundle.manifest["modules"][ref["label"]],
            }
        self.definition = {"baseline": baseline, "override": override}

    def decide(self, facts: dict[str, Any]) -> int | None:
        inputs, reviewer = facts["inputs"], facts["reviewer"]
        latest = evaluate_verdict_selection(inputs, self.baseline).get(reviewer)
        if self.select is None:
            return latest
        chosen = evaluate_verdict_selection(inputs, self.select).get(reviewer)
        reviews = {row["index"]: row for row in inputs[0]}
        # Selection can withhold approval, but cannot revive one over a newer
        # native objection from the same reviewer. Other reviewers' vetoes are
        # evaluated over all native reviews by review_status and protected landing.
        if (
            chosen is not None
            and reviews[chosen]["state"] == "APPROVED"
            and (latest is None or reviews[latest]["state"] != "APPROVED")
        ):
            raise ValueError("review verdict selection attempted to override a native objection")
        return chosen


class ContinuationPolicy:
    def __init__(
        self,
        bundle: Bundle,
        ref: dict[str, str],
        *,
        status: StatusPolicy | None = None,
        verdicts: VerdictPolicy | None = None,
    ) -> None:
        self.evaluate = PinnedRules(bundle).policy(ref)
        self.status = status or StatusPolicy()
        self.verdicts = verdicts or VerdictPolicy()
        self.definition = {
            "manifest_id": bundle.manifest_id,
            "ref": ref,
            "layer": bundle.manifest["modules"][ref["label"]],
        }

    @classmethod
    def bind(cls, bundle: Bundle | None, target: dict[str, Any]) -> ContinuationPolicy:
        decisions = target.get("decisions", {})
        ref = decisions.get(CONTINUATION)
        status_ref, verdict_ref = decisions.get(STATUS), decisions.get(VERDICTS)
        if ref is not None:
            assert bundle is not None
            return cls(
                bundle, ref, status=StatusPolicy(bundle, status_ref), verdicts=VerdictPolicy(bundle, verdict_ref)
            )
        fallback = compatibility_policy()
        if bundle is None or (status_ref is None and verdict_ref is None):
            return fallback
        policy = copy(fallback)
        policy.status = StatusPolicy(bundle, status_ref)
        policy.verdicts = VerdictPolicy(bundle, verdict_ref)
        return policy

    def decide(self, phase: str, facts: dict[str, Any]) -> Any:
        return self.evaluate(phase, facts)


@cache
def compatibility_policy() -> ContinuationPolicy:
    text = (DEFS / "review_continuation.star").read_text()
    if digest(text) != _COMPAT_DIGEST:
        raise RuleError("immutable review continuation v1 module has changed")
    bundle = Bundle({"modules": {_REFERENCE["label"]: _COMPAT_DIGEST}}, {_COMPAT_DIGEST: text})
    return ContinuationPolicy(bundle, _REFERENCE)


def continuation_allowed_v1(phase: str, origin: str) -> tuple[str, ...]:
    """Host action grammar, also used by receipts predating an explicit allowlist."""
    if phase == "entry":
        return ("project", "skip") if origin == "verdict" else ("project", "revoke", "skip")
    return {
        "acceptance_turn": ("keep", "offer_acceptance"),
        "route": ("wait", "protected", "integration"),
        "integration": ("wait", "merge"),
        "receipt": ("wait", "reconcile", "needs_update", "merge_conflict"),
    }.get(phase, ())


def continuation_fault(
    phase: str,
    facts: dict[str, Any],
    intent: Any,
    *,
    allowed: Sequence[str] = (),
) -> str | None:
    """Validate effect intent against the same captured evidence in live and shadow."""
    if allowed and intent not in allowed:
        return f"review continuation returned an invalid {phase} intent"
    if (
        phase == "acceptance_turn"
        and intent == "offer_acceptance"
        and (not facts["required"] or facts["review"] != "success")
    ):
        return "acceptance offer lacks the required technical approval"
    if phase == "checks" and (
        not isinstance(intent, list)
        or any(
            not isinstance(name, str) or not name or name in ANNOTATIONS or name.startswith("firestorm/")
            for name in intent
        )
        or len(set(intent)) != len(intent)
    ):
        return "readiness requires distinct, named repository CI contexts"
    if phase == "ready" or (phase == "acceptance" and facts["required"]):
        projection = phase == "ready"
        can_succeed = (
            (
                facts["projection"]["ready"] == "success"
                and facts["review_ack"]
                and facts["acceptance_ack"]
                and facts["mergeable"] is True
            )
            if projection
            else facts["verdict"] == "accepted"
        )
        if (
            not isinstance(intent, list)
            or len(intent) != 2
            or not isinstance(intent[1], str)
            or intent[0] not in ("success", "pending", "failure")
            or (intent[0] == "success" and not can_succeed)
        ):
            return (
                "readiness projection exceeds live or acknowledged evidence"
                if projection
                else "acceptance projection exceeds live acceptance evidence"
            )
    return None


@dataclass(frozen=True)
class Continuation:
    watch: Reviewing
    policy: ContinuationPolicy
    pr: PullRequest
    now: datetime
    origin: str
    entity: str
    acceptance_required: bool = False
    target: dict[str, Any] | None = None
    offer_inputs: dict[str, Any] | None = None

    def _facts(self, facts: dict[str, Any]) -> dict[str, Any]:
        return {
            "origin": self.origin,
            "pr": self.pr.number,
            "head_sha": self.pr.head_sha,
            "base_ref": self.pr.base_ref,
            "base_sha": self.pr.base_sha,
            **facts,
        }

    def select_verdict(self, reviews: Sequence[Review], reviewer: str, *, stage: str) -> Review | None:
        facts = self._facts(
            {
                "inputs": review_inputs(reviews, self.pr.head_sha, []),
                "reviewer": reviewer,
                "stage": stage,
            }
        )
        selector = self.policy.verdicts
        try:
            index = selector.decide(facts)
        except ValueError:
            self._record(VERDICTS, facts, None, selector.definition, refused=True)
            raise
        self._record(VERDICTS, facts, index, selector.definition)
        return reviews[index] if index is not None else None

    def project_review(self, reviews: Sequence[Review], *inputs: object) -> dict:
        facts = self._facts({"inputs": review_inputs(reviews, *inputs)})
        status = self.policy.status
        try:
            intent = status.decide(facts)
        except ValueError:
            self._record(STATUS, facts, None, status.definition, refused=True)
            raise
        self._record(STATUS, facts, intent, status.definition)
        return intent

    def decide(self, phase: str, **facts: Any) -> Any:
        facts = self._facts(facts)
        intent = self.policy.decide(phase, facts)
        allowed = continuation_allowed_v1(phase, self.origin)
        fault = continuation_fault(phase, facts, intent, allowed=allowed)
        self._record(phase, facts, intent, self.policy.definition, refused=bool(fault))
        if fault:
            raise RuleError(fault)
        return intent

    def _record(
        self,
        phase: str,
        facts: dict[str, Any],
        intent: Any,
        policy: dict,
        *,
        refused: bool = False,
    ) -> None:
        definition = json.dumps(policy, sort_keys=True)
        observation = {
            # A v3 ready receipt has a preceding status decision, not just its output.
            "version": 3 if phase == "ready" else 2,
            "facts": facts,
            "outcome": intent,
            **({"policy": policy} if phase != STATUS else {}),
            "host_refused": refused,
            **({"target_scope_recorded": True} if self.target is not None else {}),
        }
        if self.offer_inputs is not None:
            self.offer_inputs["steps"].append({"phase": phase, **observation})
        trace = DecisionTrace(
            CONTINUATION,
            digest(definition),
            definition,
            (phase,),
            "function",
            "refused" if refused else intent if isinstance(intent, str) else phase,
            json.dumps(observation, allow_nan=False),
        )
        watch = self.watch
        target = self.target or {}
        watch.cases.record_decision(
            watch.config.id,
            self.entity,
            self.pr.head_sha,
            trace,
            self.now,
            phase=phase,
            decision_slot=CONTINUATION,
            invoked_from=target.get("invoked_from"),
            target_scope=target_scope(target),
        )

    def checks(self, contexts: list[dict[str, str]] | None) -> list[str]:
        return self.decide(
            "checks",
            contexts=None
            if contexts is None
            else [{"context": row["context"], "status": row["status"]} for row in contexts],
        )


def checked_ci(contexts: list[dict[str, str]], aggregate: str, required: tuple[str, ...]) -> str:
    if not required:
        return aggregate
    statuses = {row["context"]: row["status"] for row in contexts}
    states = [statuses.get(name) for name in required]
    return next(
        (state for state in ("failure", "error") if state in states),
        "success" if all(state == "success" for state in states) else "pending",
    )
