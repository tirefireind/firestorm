"""Decide which repository effects a supervisor should request."""

def prime_event_ambient(facts):
    """Keep routine events for the next wake without waking the prime on their own."""
    if facts.kind == "watchdog_action":
        return facts.action == "report_finding"
    if facts.kind == "plan_reminder":
        return not facts.idle and (not facts.has_free_slot or facts.already_reminded)
    if facts.kind == "pr_status":
        if facts.state != "open":
            return False
        if facts.follow_unassigned:
            return not (facts.terminal_ci or facts.changes_requested or facts.alert)
        if facts.managed:
            return True
        return (facts.mergeable != False and not facts.alert and not facts.has_verdicts and
                facts.ci_state not in ("failure", "error"))
    return False


def merge_phase(facts):
    if (facts.mode != "auto" or not facts.open or not facts.owned_base or
        not facts.mergeable or facts.held or facts.restacking or not facts.approved):
        return None
    if facts.ci in ["success", "warning"]:
        return "merge_wait"
    if facts.ci in ["none", "pending", "running"]:
        return "ci_tail_wait"
    return None

def release_orphan_hold(facts):
    return facts.enabled and facts.labelled and facts.owned_pull and not facts.working and not facts.rebasing

def rebase_conflict_phase(facts):
    if not facts.conflicts:
        return "publish"
    if facts.resolver_available:
        return "resolve"
    return "escalate"
