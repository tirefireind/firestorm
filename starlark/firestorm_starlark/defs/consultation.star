# One persisted-state transition per evaluation. An outcome is a state for the
# next call, not a jump back into this call's acyclic rule graph.
_TRANSITIONS = {
    "awaiting_lead": {
        "question_superseded": "superseded",
        "owner_ignore": "ignored",
        "lead_reply": "response_queued",
        "owner_reply": "response_queued",
        "lead_escalate": "awaiting_owner",
        "lead_route_orchestrator": "awaiting_orchestrator",
        "agent_followup": "awaiting_lead",
    },
    "awaiting_orchestrator": {
        "question_superseded": "superseded",
        "owner_ignore": "ignored",
        "orchestrator_reply": "response_queued",
        "owner_reply": "response_queued",
        "orchestrator_escalate": "awaiting_owner",
        "agent_followup": "awaiting_lead",
    },
    "awaiting_owner": {
        "question_superseded": "superseded",
        "owner_ignore": "ignored",
        "owner_reply": "response_queued",
        "structured_option": "resolved",
        "agent_followup": "awaiting_lead",
        "agent_followup_owner": "awaiting_owner",
        "timeout": "expired",
    },
    "response_queued": {
        "question_superseded": "superseded",
        "delivery_started": "delivering",
    },
    "delivering": {
        "question_superseded": "superseded",
        "delivery_accepted": "discussing",
    },
    "discussing": {
        "question_superseded": "superseded",
        "owner_ignore": "ignored",
        "agent_followup": "awaiting_lead",
        "agent_followup_owner": "awaiting_owner",
        "structured_option": "resolved",
        "decision_resolved": "resolved",
        "owner_reply": "response_queued",
    },
    "resolved": {"assignments_acknowledged": "applied"},
    "superseded": {},
    "ignored": {},
    "expired": {},
    "applied": {},
}

_State = storm.provider("string", nullable = True)

def _outcome(target):
    def run(_current, _event):
        return target

    return storm.node(run, returns = _State)

def _nodes():
    nodes = {"resume": storm.select(0, {state: state for state in _TRANSITIONS})}
    for state, transitions in _TRANSITIONS.items():
        cases = {}
        for event, target in transitions.items():
            leaf = "next:" + target
            if leaf not in nodes:
                nodes[leaf] = _outcome(target)
            cases[event] = leaf
        nodes[state] = storm.select(1, cases) if cases else _outcome(None)
    return nodes

consultation = storm.rule(
    name = "consultation",
    arguments = [storm.provider("string"), storm.provider("string")],
    entry = "awaiting_lead",
    entries = ["awaiting_lead", "awaiting_orchestrator", "awaiting_owner", "resume"],
    graph = _nodes(),
)
