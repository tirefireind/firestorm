"""Follow and event-wake rules. Effects are requests to the bound watch, not grants."""

_Record = storm.provider(record = lambda facts: struct(**facts))
_Dict = storm.provider("dict")
_Bool = storm.provider("bool")
_Text = storm.provider("string")
_MaybeText = storm.provider("string", nullable = True)

def _request(result, *actions):
    return dict(result = result, actions = list(actions))

def _parent(f):
    return f.automatic

def _scope(f):
    return f.owned_base or f.owned_head or f.task_branch or f.assigned or f.known

def _observe(f):
    if not f.selected or f.legacy_refresh:
        return _request(dict(inspect = False))
    actions = []
    if f.merged:
        actions = ["record_merge"] + (["retarget"] if f.automatic and f.mend else []) + ["link", "close_tasks"]
    elif f.open:
        actions = ["link", "release_hold"]
    else:
        actions = ["close_tasks"]
    return _request(dict(inspect = True), *actions)

def _hold(f):
    if f.enabled and f.labelled and f.owned_pull and not f.working and not f.rebasing:
        return _request(True, "release_hold")
    return _request(False)

def _snapshot(f):
    managed = f.open and f.mend and f.assigned and f.assignment_base and f.authored_here
    orphan = f.open and not f.assigned and f.authored_here and f.owned_base
    approved_orphan = orphan and f.approved and f.task_branch and not f.wip
    return dict(
        managed = managed,
        follow_orphan = approved_orphan or (orphan and f.no_change),
        restack_orphan = approved_orphan and f.mend and f.span != None,
    )

def _admit(f):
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

def restack_intake(f):
    return _request(True, "offer_restack") if _admit(f) else _request(False)

def _managed(f):
    return f.tracked if f.tracked in ["contained", "escalated"] else "pending" if f.admitted else None

def _route(action):
    return _request(action, action)

def _follow_up(f):
    if f.admitted and (f.requested or "rebase" in f.needs or "conflict" in f.needs):
        return _route("restack")
    if "rebase" in f.needs and (f.requested or len(f.needs) == 1):
        return _request("wait")
    return _route("mend")

def _fetched(f):
    if f.contains_base or (not f.requested and not f.rewritten and f.clean == True):
        return _route("current")
    if not f.requested and not f.rewritten and f.clean == None:
        return _request("wait")
    return _route("prepare")

def _prepared(f):
    if not f.conflicts:
        return _route("publish")
    if f.lane != "orphan" and f.resolver_available:
        return _route("resolve")
    return _route("escalate")

def _collect(f):
    return _route("publish" if f.candidate else "escalate")

def _landing_phase(f):
    if (f.mode != "auto" or not f.open or not f.owned_base or not f.mergeable or
        f.held or f.restacking or not f.approved):
        return None
    if f.ci in ["success", "warning"]:
        return "merge_wait"
    if f.ci in ["none", "pending", "running"]:
        return "ci_tail_wait"
    return None

def _landing(f):
    phase = _landing_phase(f)
    actions = ["land"] if phase == "merge_wait" else []
    if f.automatic and f.mend:
        actions.append("retarget")
    return _request(dict(phase = phase), *actions)

def follow_notice(f):
    previous = f.previous
    if previous and previous[0] in ["merged", "closed"]:
        return _request(None)
    same_head = previous != None and previous[1] == f.head
    warned = same_head and len(previous) > 5 and previous[5]
    attention = f.follow_orphan and (f.mergeable == False or f.orphan_restack)
    alert = attention and not warned
    signature = [
        f.state,
        f.head,
        f.mergeable,
        f.verdicts,
        f.ci,
        attention or (warned and f.follow_orphan and f.mergeable == None),
    ]
    if signature == previous:
        return _request(None)
    actions = ["close_tasks"] if f.state == "merged" else []
    return _request(
        dict(signature = signature, alert = alert, activity = _status_activity(f, alert)),
        *(actions + ["record_signature", "notify"])
    )

_FOLLOW_STAGES = {
    "parent": (_parent, _Bool, []),
    "scope": (_scope, _Bool, []),
    "observe": (_observe, _Dict, ["record_merge", "retarget", "link", "close_tasks", "release_hold"]),
    "hold": (_hold, _Dict, ["release_hold"]),
    "collect": (_collect, _Dict, ["publish", "escalate"]),
    "snapshot": (_snapshot, _Dict, []),
    "intake": (restack_intake, _Dict, ["offer_restack"]),
    "managed": (_managed, _MaybeText, []),
    "follow_up": (_follow_up, _Dict, ["restack", "mend"]),
    "fetched": (_fetched, _Dict, ["current", "prepare"]),
    "prepared": (_prepared, _Dict, ["publish", "resolve", "escalate"]),
    "landing": (_landing, _Dict, ["land", "retarget"]),
    "notice": (follow_notice, _Dict, ["close_tasks", "record_signature", "notify"]),
}

def _stage(run):
    return lambda _phase, facts: run(facts)

def follow_rule(overrides = {}):
    """Compose a follow rule with the same host boundary and selected stage policies."""
    unknown = [stage for stage in overrides if stage not in _FOLLOW_STAGES]
    if unknown:
        fail("unknown follow phases: %s" % unknown)
    nodes = {"run": storm.select(0, {stage: stage for stage in _FOLLOW_STAGES})}
    for stage, (run, returns, actions) in _FOLLOW_STAGES.items():
        handoffs = {action: "follow_" + action for action in actions}
        nodes[stage] = storm.node(_stage(overrides.get(stage, run)), returns, handoffs = handoffs)
        for effect in handoffs.values():
            nodes[effect] = storm.effect(effect)
    return storm.rule(name = "follow", arguments = [_Text, _Record], graph = nodes)

follow = follow_rule()

def _ambient(f):
    if f.kind == "watchdog_action":
        return f.action == "report_finding"
    if f.kind == "plan_reminder":
        return not f.idle and (not f.has_free_slot or f.already_reminded)
    if f.kind == "pr_status":
        if f.state != "open":
            return False
        if f.follow_unassigned:
            return not (f.terminal_ci or f.changes_requested or f.alert)
        if f.managed:
            return True
        return (f.mergeable != False and not f.alert and not f.has_verdicts and
                f.ci_state not in ("failure", "error"))
    return False

prime_event_ambient = storm.rule(
    name = "event_ambient",
    arguments = [_Record],
    graph = {"run": storm.node(_ambient, _Bool)},
)

def _status_activity(f, alert):
    """Project a follow notice to the pinned wake-policy facts ABI."""
    same_head = f.previous != None and f.previous[1] == f.head
    return dict(
        kind = "pr_status",
        state = f.state,
        managed = f.managed,
        follow_unassigned = f.follow_orphan,
        ci_state = f.ci,
        has_verdicts = bool(f.verdicts),
        changes_requested = any([
            v[1] == "REQUEST_CHANGES" and (not same_head or v not in f.previous[3])
            for v in f.verdicts
        ]),
        terminal_ci = f.ci in ["success", "warning", "failure", "error"] and (not same_head or f.ci != f.previous[4]),
        mergeable = f.mergeable,
        alert = alert,
        has_free_slot = getattr(f, "has_free_slot", False),
        idle = getattr(f, "idle", False),
    )

def _notice_activity(f):
    return _status_activity(f, f.alert)

notice_activity = storm.rule(
    name = "notice_activity",
    arguments = [_Record],
    graph = {"run": storm.node(_notice_activity, _Dict)},
)
