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


def _intake(f):
    if not f.eligible or not f.enabled:
        return False
    if f.requested:
        return f.lane == "managed"
    if not f.automatic:
        return False
    changed = f.conflict or f.rewritten
    if f.lane == "managed":
        return f.tracked == "pending" or (f.tracked in [None, "stale"] and changed)
    return f.tracked in [None, "pending"] and changed and f.approved and not f.held and not f.busy


def _snapshot(f):
    managed = f.open and f.mend and f.assigned and f.assignment_base and f.authored_here
    orphan = f.open and not f.assigned and f.authored_here and f.owned_base
    approved_orphan = orphan and f.approved and f.task_branch and not f.wip
    return dict(
        managed = managed,
        follow_orphan = approved_orphan or (orphan and f.no_change),
        restack_orphan = approved_orphan and f.mend and f.span != None,
    )


def _notice(f):
    previous = f.previous
    if previous and previous[0] in ["merged", "closed"]:
        return None
    same = previous != None and previous[1] == f.head
    warned = same and len(previous) > 5 and previous[5]
    attention = f.follow_orphan and (f.mergeable == False or f.orphan_restack)
    alert = attention and not warned
    signature = [f.state, f.head, f.mergeable, f.verdicts, f.ci,
                 attention or (warned and f.follow_orphan and f.mergeable == None)]
    if signature == previous:
        return None
    ambient = f.managed
    if f.follow_orphan:
        terminal_ci = f.ci in ["success", "warning", "failure", "error"] and (not same or f.ci != previous[4])
        old_verdicts = previous[3] if same else []
        changes = any([v[1] == "REQUEST_CHANGES" and v not in old_verdicts for v in f.verdicts])
        ambient = not (terminal_ci or changes or alert)
    return dict(signature = signature, ambient = ambient and not f.landed_here, alert = alert, close_tasks = f.state == "merged")


def supervisor_follow_v1(f):
    """Choose the next supervisor effects from observations, including refusals."""
    if f.stage == "parent":
        return f.automatic
    if f.stage == "scope":
        return f.owned_base or f.owned_head or f.task_branch or f.assigned or f.known
    if f.stage == "observe":
        if not f.selected or f.legacy_refresh:
            return dict(effects = [], inspect = False)
        effects = []
        if f.merged:
            effects = ["record_merge"] + (["retarget"] if f.automatic and f.mend else []) + ["link"]
        elif f.open:
            effects = ["link", "release_hold"]
        return dict(effects = effects, inspect = True)
    if f.stage == "hold":
        return release_orphan_hold(f)
    if f.stage == "collect":
        return "publish" if f.candidate else "escalate"
    if f.stage == "snapshot":
        return _snapshot(f)
    if f.stage == "intake":
        return _intake(f)
    if f.stage == "managed":
        return f.tracked if f.tracked in ["contained", "escalated"] else "pending" if f.admitted else None
    if f.stage == "follow_up":
        if f.admitted and (f.requested or "rebase" in f.needs or "conflict" in f.needs):
            return "restack"
        if "rebase" in f.needs and (f.requested or len(f.needs) == 1):
            return "wait"
        return "mend"
    if f.stage == "fetched":
        if f.contains_base or (not f.requested and not f.rewritten and f.clean == True):
            return "current"
        if not f.requested and not f.rewritten and f.clean == None:
            return "wait"
        return "prepare"
    if f.stage == "prepared":
        if f.lane == "orphan":
            return "escalate" if f.conflicts else "publish"
        return rebase_conflict_phase(f)
    if f.stage == "landing":
        phase = f.legacy_phase if f.legacy else merge_phase(f)
        effects = ["land"] if phase == "merge_wait" else []
        if f.automatic and f.mend:
            effects.append("retarget")
        return dict(phase = phase, effects = effects)
    if f.stage == "notice":
        return _notice(f)
    fail("unknown supervisor follow stage: %s" % f.stage)
