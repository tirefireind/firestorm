"""Effect-free consultation transitions; the caller owns authorization and persistence."""

from __future__ import annotations

from functools import cache

from firestorm.bundles.rule_graph import InvalidRuleSelector, Reachability, RuleGraph
from firestorm.bundles.stormfile import DEFS, DEFS_LABEL, library_loader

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
