# Immutable compatibility policy for turn pins that predate execution entries.
# This is not the current stock turn policy. Do not edit it in place.

def after_ci_rerun(item, policy):
    result = item.execution
    if result.outcome == "already_reserved":
        return step.classical(turn = "settling", reason = "CI rerun already reserved", action = "reobserve_turn")
    if result.outcome == "stale_or_held":
        return step.wait(turn = "settling", reason = "CI rerun deferred after the pull changed or was held")
    if result.outcome == "forge_unavailable":
        return step.wait(turn = "settling", reason = "CI rerun deferred: could not verify the live pull")
    if result.sent == result.runs:
        return step.wait(turn = "settling", reason = "reran transient CI failure at head")
    return step.wait(turn = "settling", reason = "requested CI rerun at head; forge confirmed %d of %d runs" % (result.sent, result.runs))


def execute_follow_up(item, policy):
    f = item.execution
    # Historical trunk routing for pins that predate execution entries.
    restack = "rebase" in f.needs
    if f.admitted and not f.restack_unavailable and (restack or (f.automatic and "conflict" in f.needs)):
        return step.classical(turn = "mender", reason = f.reason, action = "start_restack")
    if restack:
        return step.wait(turn = "mender", reason = "rebase request is stale, deferred, or already handled")
    return step.dispatch(turn = "mender", reason = f.reason, action = "start_follow_up", visible_hold = getattr(policy, "visible_follow_up_hold", False))


def follow_up_result(item, policy):
    f = item.execution
    if f.pull == None:
        if not f.abandoned:
            return step.wait(turn = "running", reason = f.forge_error)
        return step.done(turn = "failed", reason = f.summary, action = "close_follow_up")
    moved = f.pull.head_sha != f.head_sha
    if f.pull.state == "open" and not f.pull.merged and moved:
        reason = "#%d moved on the forge; %s" % (f.pr, f.summary) if f.abandoned else f.summary
        return step.done(turn = "updated", reason = reason, action = "close_follow_up")
    if f.abandoned:
        return step.done(turn = "failed", reason = f.summary, action = "close_follow_up")
    if f.outcome == "no_fix" and not moved:
        return step.done(turn = "no_change", reason = f.summary, action = "close_follow_up")
    if f.pull.state != "open" or f.pull.merged:
        reason = "#%d is %s" % (f.pr, "merged" if f.pull.merged else f.pull.state)
    else:
        reason = "reported a push, but #%d is still at %s" % (f.pr, f.head_sha[:10])
    return step.done(turn = "failed", reason = reason, action = "close_follow_up")


mend_turn = storm.machine(
    name = "mend_turn",
    entry = follow_up_result,
    entries = [after_ci_rerun, execute_follow_up, follow_up_result],
    decision = True,
)
