"""Review-watch decisions over one tick and one runner at a time."""

def _schedule(facts, triggers):
    if triggers:
        sources = {t["source"]: True for t in triggers}
        return {
            "reason": "trigger:" + ",".join(sorted(sources)),
            "triggers": [t["id"] for t in triggers],
        }
    age = facts["sweep_age"]
    if age == None:
        return {"reason": "startup"}
    if facts["interval"] and age >= facts["interval"]:
        return {"reason": "interval"}
    replay = facts["workflow_replay_in"]
    if (replay != None and (replay <= 0 or facts["freed"])) or (
        not facts["dry_run"] and age >= 15 and facts["repair_pending"]
    ):
        return {"reason": "flow_replay"}
    if facts["backlog"] and facts["freed"]:
        # Refresh the forge snapshot before admitting a previously queued review.
        return {"reason": "slot_freed"}
    return {}

def review_reactor(phase, facts):
    if phase in ("before_collect", "after_collect"):
        selected, dropped = [], []
        for t in facts["triggers"]:
            if facts["trigger_bound"] and t["source"].startswith("webhook:") and t["source"][8:] not in facts["webhook_events"]:
                dropped.append(t["id"])
            else:
                selected.append(t)
    if phase == "before_collect":
        return dict(_schedule(facts, selected), effects = ["collect", "fire_wakes"], drop_triggers = dropped)
    if phase == "after_collect":
        if facts["freed"]:
            decision = _schedule(facts, selected)
            if decision:
                return dict(decision, drop_triggers = dropped)
        if facts["wake_needs_head"] and not facts["head_waiting"]:
            return {"reason": "scheduled_wake", "drop_triggers": dropped}
        if facts["allocation_changed"]:
            return {"reason": "allocation_changed", "drop_triggers": dropped}
        if facts["bundle_changed"]:
            return {"reason": "bundle_changed", "drop_triggers": dropped}
        if facts["offers_invalidated"]:
            return {"reason": "offers_invalidated", "drop_triggers": dropped}
        return {"drop_triggers": dropped}
    if phase == "held":
        return "release"
    if phase == "collect":
        if facts["inactive"]:
            return "retire"
        if facts["reported"]:
            return "deliver"
        if facts["expired"]:
            return "expire"
        return "inspect_runner"
    if phase == "runner":
        if not facts["present"]:
            return "abandon_missing" if facts["past_startup_grace"] else "wait"
        if facts["budget_reached"]:
            return "abandon_budget"
        if facts["never_started"] and facts["past_startup_grace"]:
            return "restart"
        if facts["settled_sequence"] and not facts["continuation_queued"]:
            if facts["continuations"] >= facts["max_nudges"]:
                return "abandon_settled"
            return "continue"
        return "wait"
    fail("unknown review reactor phase: " + phase)
