"""Decide which repository effects a supervisor should request."""

load(
    "//projects/firestorm/defs:supervision_v1.star",
    _legacy_follow = "supervisor_follow_v1",
    _merge_phase = "merge_phase",
    _rebase_conflict_phase = "rebase_conflict_phase",
    _release_orphan_hold = "release_orphan_hold",
)

merge_phase = _merge_phase
rebase_conflict_phase = _rebase_conflict_phase
release_orphan_hold = _release_orphan_hold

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

def _notice_activity(f):
    """Project a follow notice to the established prime wake-policy ABI."""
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
        alert = f.alert,
        has_free_slot = f.has_free_slot,
        idle = f.idle,
    )

notice_activity = _notice_activity

def _supervisor_follow_v1(facts):
    result = _legacy_follow(facts)
    if facts.stage == "observe" and facts.selected and not facts.legacy_refresh and (facts.merged or not facts.open):
        # A close notice may precede a reopen, reassignment, and merge. Notice deduplication
        # must not strand the new task or prevent release of the activation's slot.
        result["effects"].append("close_tasks")
    return result

supervisor_follow_v1 = _supervisor_follow_v1
