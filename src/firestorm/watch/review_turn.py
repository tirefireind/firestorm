"""Resolve the review turn's offer and observation pins without running either chart."""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass, replace
from enum import StrEnum
from functools import cached_property
from typing import Literal, TypedDict, cast

from firestorm.bundles.binding import review_turn_slot
from firestorm.bundles.execution import PinnedRules
from firestorm.statechart import StateChart


class TurnSlot(StrEnum):
    TURN = "turn"
    BASELINE = "turn_baseline"
    COMPAT = "turn_compat"


class ChartRef(TypedDict):
    kind: Literal["graph_ref", "machine_ref"]
    label: str
    name: str


@dataclass(frozen=True)
class TurnPin:
    reference: ChartRef
    chart: StateChart

    @classmethod
    def bind(cls, rules: PinnedRules | None, ref: ChartRef | None) -> TurnPin | None:
        if not ref:
            return None
        assert rules is not None  # A declared reference always belongs to a bundle.
        return cls(ref, rules.decision(cast("dict[str, str]", ref)))


@dataclass(frozen=True)
class ReviewTurns:
    turn: TurnPin | None = None
    baseline: TurnPin | None = None
    compat: TurnPin | None = None
    scope_slot: TurnSlot = TurnSlot.TURN

    @classmethod
    def resolve(
        cls,
        decisions: Mapping[str, ChartRef],
        rules: PinnedRules | None,
        *,
        offer_abi: str = "the v2 ABI",
    ) -> ReviewTurns:
        turn_ref, baseline_ref = decisions.get(TurnSlot.TURN), decisions.get(TurnSlot.BASELINE)
        turn = TurnPin.bind(rules, turn_ref)
        baseline = turn if baseline_ref == turn_ref else TurnPin.bind(rules, baseline_ref)
        # Exact aliases share the chart object but keep separate receipt slots.
        scope_slot = TurnSlot(
            review_turn_slot("scope", turn.chart if turn else None, baseline.chart if baseline else None)
        )
        if scope_slot is TurnSlot.BASELINE:
            if turn.chart.arity != 3 or baseline is None:
                raise ValueError(f"an offer-only review turn requires {offer_abi} and a pinned turn_baseline")
            if baseline.chart.arity != 3 or "observe_review" not in baseline.chart.entries:
                raise ValueError("the pinned review turn_baseline must support v2 observations")
        return cls(turn=turn, baseline=baseline, scope_slot=scope_slot)

    def pin(self, slot: TurnSlot) -> TurnPin | None:
        match slot:
            case TurnSlot.TURN:
                return self.turn
            case TurnSlot.BASELINE:
                return self.baseline
            case TurnSlot.COMPAT:
                return self.compat

    def chart(self, slot: TurnSlot) -> StateChart | None:
        pin = self.pin(slot)
        return pin.chart if pin else None

    def reference(self, slot: TurnSlot) -> ChartRef | None:
        pin = self.pin(slot)
        return pin.reference if pin else None

    @property
    def scope_chart(self) -> StateChart | None:
        return self.chart(self.scope_slot)

    @property
    def offer_chart(self) -> StateChart | None:
        return self.chart(TurnSlot.TURN) or self.scope_chart

    @property
    def compat_chart(self) -> StateChart | None:
        return self.chart(TurnSlot.COMPAT)

    def slot_for(self, phase: str) -> TurnSlot:
        return TurnSlot.TURN if phase in {"review_offer", "review_offer_grant"} else self.scope_slot


class ReviewTurnBinding:
    """Resolve each portion once, on first use, so slot diagnostics retain their order."""

    def __init__(self, decisions: Mapping[str, ChartRef], rules: PinnedRules | None, *, offer_abi: str = "the v2 ABI"):
        self.decisions = decisions
        self.rules = rules
        self.offer_abi = offer_abi

    @cached_property
    def pair(self) -> ReviewTurns:
        return ReviewTurns.resolve(self.decisions, self.rules, offer_abi=self.offer_abi)

    @cached_property
    def compat(self) -> TurnPin | None:
        return TurnPin.bind(self.rules, self.decisions.get(TurnSlot.COMPAT))

    def resolved(self) -> ReviewTurns:
        return replace(self.pair, compat=self.compat)
