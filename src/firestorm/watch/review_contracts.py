"""Authoring checks for the native graphs consumed by the review watch.

Check call signatures and settlement providers without running callbacks. The
host still validates values and resolves effects at the actual settlement node.
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass, field
from typing import Any

from firestorm.bundles.binding import review_turn_slot
from firestorm.bundles.execution import PinnedRules
from firestorm.bundles.repair import _HANDOFFS as REPAIR_HANDOFFS  # same phase ceilings as RepairPolicy
from firestorm.bundles.rule_graph import Handoff, RuleGraph
from firestorm.watch.review_reactor import REACTOR_ACTIONS, reactor_effect
from firestorm.watch.review_sweep import ORDER, SELECT, SWEEP_HANDOFFS


@dataclass(frozen=True)
class Invocation:
    entry: str
    # Alternatives are legitimate host results (not fallback values after refusal).
    # None means the host passes the value through without interpreting its kind.
    result_kind: str | tuple[str, ...] | None
    phase: str | None = None
    handoffs: Mapping[str, str] = field(default_factory=dict)
    required: tuple[str, str] | None = None

    def check(self, graph: RuleGraph) -> frozenset[Handoff]:
        try:
            reach = graph.invocation(
                self.entry,
                cases=None if self.phase is None else {0: self.phase},
                required=self.required,
                result_kinds=(self.result_kind,) if isinstance(self.result_kind, str) else self.result_kind,
            )
            for handoff in sorted(reach.handoffs):
                if self.handoffs.get(handoff.action) != handoff.effect:
                    raise ValueError(
                        f"{handoff.source}.{handoff.action} -> {handoff.effect} exceeds the host handoff ceiling"
                    )
        except ValueError as exc:
            raise ValueError(f"{self.phase or self.entry}: {exc}") from exc
        return reach.handoffs


# Plain calls through PinnedRules.policy (except refinement, which calls the graph directly).
_VALUE_DECISIONS = {
    "on_review_draft": (("dict", "int"), ("dict", "NoneType")),
    "owner_ci_wake": (("dict",), "dict"),
    "review_status": (("list", "string", "string", "string", "string", "string", "string", "bool"), "dict"),
    "verdicts_at_head": (("list", "string", "list"), "dict"),
}


_TURN_SLOTS = {"turn", "turn_baseline", "turn_compat"}
_TURN_V2 = ("dict", "dict", "dict")


def _turn_calls(
    graph: RuleGraph,
    slot: str,
    decisions: Mapping[str, Any],
    rules: PinnedRules,
) -> tuple[tuple[str, ...] | None, list[Invocation]]:
    primary = Invocation(graph.entry, "dict")
    observation, admission = Invocation("observe_review", "dict"), Invocation("admit_offer", "dict")
    if slot == "turn_compat":
        return _TURN_V2, [primary, observation, admission]

    # Resolve the pair as the watch does. An exact alias stays a single chart,
    # even when scope/observation receipts are attributed to turn_baseline.
    turn_ref, baseline_ref = decisions.get("turn"), decisions.get("turn_baseline")
    turn = rules.decision(turn_ref) if turn_ref else None
    baseline = (
        rules.decision(baseline_ref) if baseline_ref and baseline_ref != turn_ref else (turn if baseline_ref else None)
    )
    if turn is not None and review_turn_slot("scope", turn, baseline) == "turn_baseline":
        if turn.arity != 3 or baseline is None:
            raise ValueError("an offer-only review turn requires three arguments and a pinned turn_baseline")
        if baseline.arity != 3 or "observe_review" not in baseline.entries:
            raise ValueError("the pinned review turn_baseline must support v2 observations")
        if turn is not baseline:
            return _TURN_V2, [admission] if slot == "turn" else [primary, observation]
    elif slot == "turn_baseline":
        # Binding still compiles a dormant baseline, but no live call supplies its arguments.
        return None, []
    elif graph.arity == 2:
        # Only here does the watch use compatibility intake before the old main turn.
        return ("dict", "dict"), [primary]
    return _TURN_V2, [primary, observation, admission]


def _decision_calls(graph: RuleGraph, slot: str) -> tuple[tuple[str, ...], list[Invocation]] | None:
    if slot in _VALUE_DECISIONS:
        inputs, kind = _VALUE_DECISIONS[slot]
        return inputs, [Invocation(graph.entry, kind)]
    if slot == "review_continuation":
        return ("string", "dict"), [
            Invocation(graph.entry, kind, phase)
            for phase, kind in {
                "entry": "string",
                "acceptance_turn": "string",
                "checks": "list",
                "acceptance": "list",  # None is valid only when acceptance is not required.
                "ready": "list",
                "route": "string",
                "integration": "string",
                "receipt": "string",
            }.items()
        ]
    if slot not in {"review_sweep", "auto_rebase", "landing"}:
        return None
    if not graph.decision:
        raise ValueError("the host requires a decision graph")
    if slot == "review_sweep":
        # Selection always requests a handoff, even for an empty queue. This also
        # keeps current authors out of the saved sweep's value-only execution path.
        return ("dict",), [
            Invocation(
                ORDER, "dict", handoffs={key: effect for key, effect in SWEEP_HANDOFFS.items() if key != SELECT}
            ),
            Invocation(
                SELECT, "dict", handoffs={SELECT: SWEEP_HANDOFFS[SELECT]}, required=(SELECT, SWEEP_HANDOFFS[SELECT])
            ),
        ]
    return ("dict",), [Invocation(graph.entry, "dict")]


_REPAIR_SLOTS = {"on_verdict": "verdict", "repair_arbitrator": "arbitration", "repair_step": "step"}
_REPAIR_STEP_RESULTS = {
    "budget": ("string", "dict"),
    "conflict": "string",
    "resume": "string",
    "validation_result": "string",
    "publisher": "string",
    "pickup": "string",
    "delivery_result": ("string", "dict"),
    "offer": ("dict", "NoneType"),
}


def _repair_calls(graph: RuleGraph, slot: str) -> tuple[tuple[str, ...], list[Invocation]]:
    if slot == "verdict":
        return ("struct",), [Invocation(graph.entry, "dict", handoffs=REPAIR_HANDOFFS[slot])]
    if slot == "arbitration":
        return ("struct",), [Invocation(graph.entry, ("int", "NoneType"), handoffs=REPAIR_HANDOFFS[slot])]
    # review_circuit is read-only; other phases have conditional handoffs.
    return ("string", "struct"), [Invocation(graph.entry, "string", "review_circuit")] + [
        Invocation(graph.entry, _REPAIR_STEP_RESULTS[phase], phase, handoffs=handoffs)
        for phase, handoffs in REPAIR_HANDOFFS.items()
        if phase not in {"verdict", "arbitration"}
    ]


def check_review_slot(
    target: Mapping[str, Any],
    path: tuple[str | int, ...],
    graph: RuleGraph,
    rules: PinnedRules,
) -> None:
    """Check a known review slot on a current target, without reading or rewriting saved pins."""
    if path == ("key",):
        inputs, calls = ("struct",), [Invocation(graph.entry, "string")]
    elif path == ("supersedes",):
        inputs, calls = ("struct",), [Invocation(graph.entry, ("string", "NoneType"))]
    elif len(path) == 2 and path[0] == "resources":
        # The workflow event carries resource values without interpreting them.
        inputs, calls = ("struct",), [Invocation(graph.entry, None)]
    elif len(path) == 2 and path[0] == "decisions":
        slot = str(path[1])
        if slot in _TURN_SLOTS:
            if not graph.decision:
                raise ValueError("the host requires a decision graph")
            inputs, calls = _turn_calls(graph, slot, target["decisions"], rules)
        else:
            contract = _decision_calls(graph, slot)
            if contract is None:
                return
            inputs, calls = contract
        if slot == "review_status":
            graph.check_inputs(*inputs[:6], "NoneType", "bool")
    elif len(path) == 2 and path[0] == "attr" and (repair_slot := _REPAIR_SLOTS.get(str(path[1]))):
        inputs, calls = _repair_calls(graph, repair_slot)
    elif path == ("attr", "reactor"):
        inputs = ("string", "dict")
        calls = [
            Invocation(
                graph.entry,
                "dict" if phase in {"before_collect", "after_collect"} else "string",
                phase,
                {action: reactor_effect(action) for action in actions},
                required=("collect", reactor_effect("collect")) if phase == "before_collect" else None,
            )
            for phase, actions in REACTOR_ACTIONS.items()
        ]
    elif path == ("attr", "workflow"):
        inputs = ("string", "dict", "struct", "dict")
        calls = [
            Invocation(graph.entry, "list", "offer", {"spawn_actor": "spawn_actor"}),
            Invocation(graph.entry, "dict", "aggregate", {"post": "post"}, required=("post", "post")),
        ]
    elif path == ("attr", "review_publication"):
        inputs = ("string", "dict")
        calls = [
            Invocation(graph.entry, kind, phase, {"post": "post_review"} if phase == "plan" else {})
            for phase, kind in {"recipient": "int", "answer": "dict", "settle": "list", "plan": "dict"}.items()
        ]
    elif path == ("attr", "review_retention"):
        inputs, calls = ("dict",), [Invocation(graph.entry, "dict")]
    else:
        return
    if inputs is not None:
        graph.check_inputs(*inputs)
    invoked = set().union(*(call.check(graph) for call in calls))
    if unused := graph.analysis.handoffs - invoked:
        handoff = min(unused)
        raise ValueError(f"{handoff.source}.{handoff.action} has no review host invocation")
