"""Compile the live review slots from one applied target and its pinned bundle."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any

from firestorm.bundles.execution import PinnedRules
from firestorm.bundles.repair import DEFAULT_VERDICT, RepairPolicy
from firestorm.statechart import StateChart
from firestorm.watch.owner_ci_wake import OwnerCIWakePolicy
from firestorm.watch.review_continuation import ContinuationPolicy
from firestorm.watch.review_reactor import ReviewReactor
from firestorm.watch.review_sweep import SWEEP, ReviewSweep
from firestorm.watch.review_turn import ReviewTurnBinding, ReviewTurns, TurnPin

AUTO_REBASE = "auto_rebase"


@dataclass(frozen=True)
class ReviewBinding:
    """One source revision's live policies, not a selector for already-pinned work."""

    turns: ReviewTurns
    continuation: ContinuationPolicy
    reactor: ReviewReactor
    owner_ci_wake: OwnerCIWakePolicy
    sweep: ReviewSweep | None = None
    auto_rebase: TurnPin | None = None
    landing: StateChart | None = None
    on_verdict: RepairPolicy | None = None
    repair_step: RepairPolicy | None = None
    repair_arbitrator: RepairPolicy | None = None

    @classmethod
    def compile(cls, rules: PinnedRules | None, target: dict[str, Any], *, trigger_bound: bool) -> ReviewBinding:
        bundle = rules.bundle if rules else None
        decisions = target.get("decisions", {})
        attrs = target.get("attr", {})
        turns = ReviewTurnBinding(decisions, rules).resolved()
        sweep_ref = decisions.get(SWEEP)
        sweep = ReviewSweep(bundle, sweep_ref) if sweep_ref else None
        auto_rebase = TurnPin.bind(rules, decisions.get(AUTO_REBASE))
        if auto_rebase is not None and auto_rebase.chart.arity != 1:
            raise ValueError("a pinned auto_rebase must decide on one facts record")
        compat = turns.compat_chart
        if compat is not None and (compat.arity != 3 or not {"observe_review", "admit_offer"}.issubset(compat.entries)):
            raise ValueError("a pinned review turn_compat must support v2 observation and admission")
        landing_ref = decisions.get("landing") if trigger_bound else None
        landing = rules.decision(landing_ref) if landing_ref else None
        route, step = attrs.get("on_verdict"), attrs.get("repair_step")
        # Before repair_step, stock routes used trunk's compatibility policy.
        on_verdict = RepairPolicy(bundle, route, "verdict") if route and (step or route != DEFAULT_VERDICT) else None
        arbitrator = attrs.get("repair_arbitrator")
        return cls(
            turns=turns,
            sweep=sweep,
            auto_rebase=auto_rebase,
            landing=landing,
            continuation=ContinuationPolicy.bind(bundle, target),
            reactor=ReviewReactor.bind(bundle, target),
            owner_ci_wake=OwnerCIWakePolicy.bind(bundle, target),
            on_verdict=on_verdict,
            repair_step=RepairPolicy(bundle, step, "step") if step else None,
            repair_arbitrator=RepairPolicy(bundle, arbitrator, "arbitration") if arbitrator else None,
        )
