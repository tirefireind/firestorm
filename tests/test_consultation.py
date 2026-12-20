"""Parity with the consultation AST machine shipped before the RuleGraph cutover."""

import pytest

from firestorm.bundles.rule_graph import Reachability
from firestorm.consultation import advance_consultation, consultation_graph, consultation_reachability

# The old machine's stored names and accepted moves, transposed by event.
# All other state/event pairs were rejected, including every event at terminal states.
LEAD, ORCHESTRATOR, OWNER = "awaiting_lead", "awaiting_orchestrator", "awaiting_owner"
ENTRIES = (LEAD, ORCHESTRATOR, OWNER)
TERMINAL = {"superseded", "ignored", "expired", "applied"}
STATES = {*ENTRIES, "response_queued", "delivering", "discussing", "resolved"} | TERMINAL
MOVES = {
    "question_superseded": dict.fromkeys((*ENTRIES, "response_queued", "delivering", "discussing"), "superseded"),
    "owner_ignore": dict.fromkeys((*ENTRIES, "discussing"), "ignored"),
    "owner_reply": dict.fromkeys((*ENTRIES, "discussing"), "response_queued"),
    "lead_reply": {LEAD: "response_queued"},
    "lead_escalate": {LEAD: OWNER},
    "lead_route_orchestrator": {LEAD: ORCHESTRATOR},
    "orchestrator_reply": {ORCHESTRATOR: "response_queued"},
    "orchestrator_escalate": {ORCHESTRATOR: OWNER},
    "agent_followup": dict.fromkeys((*ENTRIES, "discussing"), LEAD),
    "agent_followup_owner": {OWNER: OWNER, "discussing": OWNER},
    "structured_option": {OWNER: "resolved", "discussing": "resolved"},
    "timeout": {OWNER: "expired"},
    "delivery_started": {"response_queued": "delivering"},
    "delivery_accepted": {"delivering": "discussing"},
    "decision_resolved": {"discussing": "resolved"},
    "assignments_acknowledged": {"resolved": "applied"},
}


def test_consultation_rule_covers_the_pre_cutover_domain_and_has_no_effects():
    graph = consultation_graph()
    assert graph.entry == LEAD
    assert tuple(entry for entry in graph.entries if entry != "resume") == ENTRIES
    assert graph.selector_cases("resume") == STATES
    for state in STATES:
        assert graph.selector_cases(state) == {event for event, transitions in MOVES.items() if state in transitions}
    assert graph.analysis.effects == {}


@pytest.mark.parametrize("state", sorted(STATES) + ["unknown_state"])
@pytest.mark.parametrize("event", [*MOVES, "unknown_event"])
def test_every_consultation_move_or_rejection(state, event):
    target = MOVES.get(event, {}).get(state)
    if target is None:
        with pytest.raises(ValueError) as rejected:
            advance_consultation(state, event)
        assert str(rejected.value) == f"event {event!r} is not allowed from {state!r}"
    else:
        assert advance_consultation(state, event) == target

    narrowed = consultation_graph().reachable("resume", cases={0: state, 1: event})
    assert {node for node in narrowed.states if node.startswith("next:")} == ({f"next:{target}"} if target else set())
    assert narrowed.effects == {}


def test_consultation_reachability_composes_across_calls_and_supports_counterfactuals():
    edges = frozenset(edge for transitions in MOVES.values() for edge in transitions.items())
    assert consultation_reachability() == Reachability(frozenset(STATES), edges, {})
    assert STATES - {source for source, _ in edges} == TERMINAL
    assert consultation_reachability(event="timeout") == Reachability(
        frozenset((*ENTRIES, "expired")), frozenset({(OWNER, "expired")}), {}
    )
    assert consultation_reachability(event="agent_followup") == Reachability(
        frozenset(ENTRIES), frozenset((entry, LEAD) for entry in ENTRIES), {}
    )
    assert consultation_reachability(event="unknown_event") == Reachability(frozenset(ENTRIES), frozenset(), {})
