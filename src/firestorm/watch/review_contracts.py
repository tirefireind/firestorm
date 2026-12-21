"""Authoring checks for the native graphs consumed by the review watch.

Check call signatures and settlement providers without running callbacks. The
host still validates values and resolves effects at the actual settlement node.
"""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any

from firestorm.bundles.binding import review_turn_slot
from firestorm.bundles.execution import PinnedRules
from firestorm.bundles.manifest import REVIEW_ROSTER_ATTR
from firestorm.bundles.repair import _HANDOFFS as REPAIR_HANDOFFS  # same phase ceilings as RepairPolicy
from firestorm.bundles.rule_graph import Invocation, RuleGraph, check_invocations
from firestorm.bundles.runtime import pack_records
from firestorm.watch.review_call import AGGREGATE_PHASE, OFFER_PHASE, PANEL_PLAN_HANDOFFS, review_roster
from firestorm.watch.review_reactor import REACTOR_ACTIONS, reactor_effect
from firestorm.watch.review_sweep import ORDER, SELECT, SWEEP_HANDOFFS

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
            if slot == "turn":
                return _TURN_V2, [admission]
            # A separate baseline can be observation-only or reuse a complete
            # turn. Check its optional offer entry against the same ABI, even
            # though this wiring calls the separate turn for live offers.
            calls = [primary, observation]
            if admission.entry in graph.entries:
                calls.append(admission)
            return _TURN_V2, calls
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
                "acceptance": ("list", "NoneType"),  # None is valid only when acceptance is not required.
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


def _check_workflow(target: Mapping[str, Any], graph: RuleGraph) -> None:
    if target["attr"].get("panel") is not None:
        graph.check_inputs("dict", "dict", "dict")
        check_invocations(
            graph,
            [Invocation(graph.entry, "dict", handoffs=PANEL_PLAN_HANDOFFS, required=("post", "post"))],
            host="fresh-eyes panel host",
        )
        return
    # A scalar override can replace a falsey default with a non-record at bind time.
    # Overrides of fields *inside* the roster (e.g. a reviewer's model) are unaffected.
    if any(binding["path"] == [REVIEW_ROSTER_ATTR] for binding in target.get("param_bindings", ())):
        raise ValueError(f"{REVIEW_ROSTER_ATTR} cannot be a scalar tunable")
    _, records = pack_records([review_roster(target["attr"])])
    if [0] not in records:
        raise ValueError(f"{REVIEW_ROSTER_ATTR} must resolve to a struct for the review workflow roster")
    graph.check_inputs("string", "dict", "struct", "dict")

    calls = [
        Invocation(graph.entry, "list", OFFER_PHASE, {"spawn_actor": "spawn_actor"}),
        Invocation(graph.entry, "dict", AGGREGATE_PHASE, {"post": "post"}, required=("post", "post")),
    ]
    check_invocations(graph, calls, host="review workflow host")


def check_review_slot(
    target: Mapping[str, Any],
    path: tuple[str | int, ...],
    graph: RuleGraph,
    rules: PinnedRules,
) -> bool:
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
                return False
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
    elif path in {("attr", "workflow"), ("implementation",)}:
        _check_workflow(target, graph)
        return True
    elif path == ("attr", "review_publication"):
        inputs = ("string", "dict")
        calls = [
            Invocation(graph.entry, kind, phase, {"post": "post_review"} if phase == "plan" else {})
            for phase, kind in {"recipient": "int", "answer": "dict", "settle": "list", "plan": "dict"}.items()
        ]
    elif path == ("attr", "review_retention"):
        inputs, calls = ("dict",), [Invocation(graph.entry, "dict")]
    else:
        return False
    if inputs is not None:
        graph.check_inputs(*inputs)
    check_invocations(graph, calls, host="review host")
    return True
