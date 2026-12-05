"""Decide which repository effects a supervisor should request."""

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
