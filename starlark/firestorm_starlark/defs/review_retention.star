"""Choose whether deferred review work should stay live; never authorize publication."""

def review_retention(facts):
    if facts["circuit_paused"]:
        return {"action": "retire", "reason": "review_repair_circuit_open"}
    if facts["kind"] == "panel":
        # Keep the workflow and its settled lenses for replay. Its *running*
        # lenses follow the same deferral policy as standalone critics.
        return {"action": "retain", "reason": "panel_waits_for_eligibility"}
    if facts["human_hold"]:
        return {"action": "retire", "reason": "publication_held"}
    if facts["wip"]:
        return {"action": "retire", "reason": "review_no_longer_eligible"}
    return {"action": "retain", "reason": "review_remains_eligible"}
