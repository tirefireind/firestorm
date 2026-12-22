"""Effect-free consultation rules; the caller owns authorization and persistence."""

from __future__ import annotations

import json
from collections.abc import Iterable
from dataclasses import dataclass
from functools import cache

from firestorm.bundles.rule_graph import InvalidRuleSelector, Reachability, RuleGraph
from firestorm.bundles.stormfile import DEFS, DEFS_LABEL, library_loader
from firestorm.plugins.agent import owner_question_plan_limit


def _plan_refs(evidence_refs: Iterable[str]) -> frozenset[str]:
    return frozenset(ref for ref in evidence_refs if ref.startswith("plan:"))


@dataclass(frozen=True)
class OwnerDecisionScope:
    decision_needed: str
    blocked_scope: str
    plan_refs: frozenset[str]

    @classmethod
    def for_question(
        cls, session_class: str, decision_needed: str, blocked_scope: str, evidence_refs: list[str]
    ) -> OwnerDecisionScope | None:
        """Use normalized, already-unique evidence; None retains session-only matching."""
        limit = owner_question_plan_limit(session_class)
        if limit is None:
            return None
        plan_refs = _plan_refs(evidence_refs)
        if len(plan_refs) > limit:
            raise ValueError("Ask for one decision per consultation with at most one plan item reference.")
        return cls(decision_needed, blocked_scope, plan_refs)

    def matches_stored(self, decision_needed: str, blocked_scope: str, evidence_refs_json: str) -> bool:
        """Compare stored values as written; apply the plan limit only to incoming questions."""
        return (
            self.decision_needed == decision_needed
            and self.blocked_scope == blocked_scope
            and self.plan_refs == _plan_refs(json.loads(evidence_refs_json))
        )

_RESUME = "resume"
_NEXT = "next:"


@cache
def consultation_graph() -> RuleGraph:
    label = f"{DEFS_LABEL}:consultation.star"
    loader = library_loader({label: DEFS.joinpath("consultation.star").read_text()})
    graph = RuleGraph({"kind": "graph_ref", "label": label, "name": "consultation"}, loader)
    if graph.analysis.effects:
        raise ValueError("consultation transitions must not declare effects")
    if graph.selector_cases(_RESUME) != _lifecycle_reachability(graph, event=None).states:
        raise ValueError("consultation state declarations do not match the reachable lifecycle")
    return graph


def advance_consultation(current: str, event: str) -> str:
    """Return the next stored state, or reject without any writes."""
    graph = consultation_graph()
    try:
        target, _ = graph.evaluate([current, event], [], start=_RESUME)
    except InvalidRuleSelector:
        target = None
    if target is None:
        raise ValueError(f"event {event!r} is not allowed from {current!r}")
    return target


def consultation_reachability(*, event: str | None = None) -> Reachability:
    """Compose declared one-call outcomes from the initial states, optionally fixing the event at every call."""
    return _lifecycle_reachability(consultation_graph(), event=event)


def _lifecycle_reachability(graph: RuleGraph, *, event: str | None) -> Reachability:
    pending = set(graph.entries) - {_RESUME}
    states: set[str] = set()
    edges: set[tuple[str, str]] = set()
    while pending:
        current = pending.pop()
        states.add(current)
        cases = {0: current}
        if event is not None:
            cases[1] = event
        for node in graph.reachable(_RESUME, cases=cases).states:
            if node.startswith(_NEXT):
                target = node.removeprefix(_NEXT)
                edges.add((current, target))
                if target not in states:
                    pending.add(target)
    return Reachability(frozenset(states), frozenset(edges), {})
