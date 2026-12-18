# Consultation lifecycle as trampolined Starlark functions.
#
# Each state is a function `def <state>(event):`. Returning another state
# function transitions there; terminal states settle with `step.terminal()`.

def superseded(event):
    return step.terminal()

def ignored(event):
    return step.terminal()

def expired(event):
    return step.terminal()

def applied(event):
    return step.terminal()

def awaiting_lead(event):
    if event == "question_superseded":
        return superseded
    if event == "owner_ignore":
        return ignored
    if event in ("lead_reply", "owner_reply"):
        return response_queued
    if event == "lead_escalate":
        return awaiting_owner
    if event == "lead_route_orchestrator":
        return awaiting_orchestrator
    if event == "agent_followup":
        return awaiting_lead
    return step.reject(event)

def awaiting_orchestrator(event):
    if event == "question_superseded":
        return superseded
    if event == "owner_ignore":
        return ignored
    if event in ("orchestrator_reply", "owner_reply"):
        return response_queued
    if event == "orchestrator_escalate":
        return awaiting_owner
    if event == "agent_followup":
        return awaiting_lead
    return step.reject(event)

def awaiting_owner(event):
    if event == "question_superseded":
        return superseded
    if event == "owner_ignore":
        return ignored
    if event == "owner_reply":
        return response_queued
    if event == "structured_option":
        return resolved
    if event == "agent_followup":
        return awaiting_lead
    if event == "agent_followup_owner":
        return awaiting_owner
    if event == "timeout":
        return expired
    return step.reject(event)

def response_queued(event):
    if event == "question_superseded":
        return superseded
    if event == "delivery_started":
        return delivering
    return step.reject(event)

def delivering(event):
    if event == "question_superseded":
        return superseded
    if event == "delivery_accepted":
        return discussing
    return step.reject(event)

def discussing(event):
    if event == "question_superseded":
        return superseded
    if event == "owner_ignore":
        return ignored
    if event == "agent_followup":
        return awaiting_lead
    if event == "agent_followup_owner":
        return awaiting_owner
    if event in ("structured_option", "decision_resolved"):
        return resolved
    if event == "owner_reply":
        return response_queued
    return step.reject(event)

def resolved(event):
    if event == "assignments_acknowledged":
        return applied
    return step.reject(event)

consultation = storm.machine(
    name = "consultation",
    entry = awaiting_lead,
    entries = [awaiting_lead, awaiting_orchestrator, awaiting_owner],
)
