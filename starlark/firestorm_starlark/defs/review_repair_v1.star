# Classical review routing. This decides what to offer, not how to acquire a worktree
# or send a message. The host fences the offer to its owner and reviewed head.
def on_verdict(facts):
    if facts.owner_job_id == None or facts.verdict != "request_changes":
        return {"action": "ignore"}
    return {
        "action": "enqueue_repair",
        "job_id": facts.owner_job_id,
        "pr": facts.pr,
        "branch": facts.head_ref,
        "prompt": (
            "Automated review posted REQUEST_CHANGES on %s#%s (%s, commit %s). %s\n\n" +
            "Summary: %s\n\nReview findings:\n%s\n\n" +
            "Use your worktree to repair branch %s. Verify the PR still points to the reviewed head " +
            "before editing; if needed, switch to the PR branch without discarding local work. " +
            "Address the blocking findings, run the relevant tests, and push to that PR's head branch. " +
            "If the branch or your worktree is not safe to use, stop and tell the director."
        ) % (
            facts.repo, facts.pr, facts.head_ref, facts.head_sha, facts.review_url or "",
            facts.summary, facts.body[:6000], facts.head_ref,
        ),
    }

# These effects address only the route, repair slot or outbox row in the observation.
# The host still verifies the publisher, receiver, and exact PR evidence at mutation time.
def repair_step(phase, facts):
    # The host always fences repair sends while the circuit is open. Pausing
    # review dispatch and publication too is a policy choice.
    if phase == "review_circuit":
        return "pause"
    if phase == "budget":
        if facts.attempts < facts.limit:
            return "allow"
        return {
            "extension": facts.attempts - facts.limit + 2,
            "reason": (
                "%s#%s has used %s automated repair attempts (limit: %s). " +
                "Further automated repair is paused.\n\n" +
                "Latest blocking verdict: %s\n%s"
            ) % (facts.repo, facts.pr, facts.attempts, facts.limit, facts.summary, facts.body[:6000]),
        }
    if phase == "conflict":
        return (
            "Approved PR #%s now conflicts with `%s`. " +
            "Rebase `%s` onto the latest `%s`, resolve the conflicts, " +
            "run focused tests, and push the rebased PR branch with `--force-with-lease`."
        ) % (facts.pr, facts.base_ref, facts.head_ref, facts.base_ref)
    if phase == "resume":
        return "route" if facts.current else "discard"
    if phase == "validation_result":
        return "retry" if facts.inconclusive else "finish"
    if phase == "publisher":
        return "inspect" if facts.enabled else "defer"
    if phase == "pickup":
        if facts.blockers.get("conflict_ineligible", False):
            return "defer"
        return "wait" if any(facts.blockers.values()) else "send"
    if phase == "delivery_result":
        # A definitive refusal may settle, retry with a fresh activation, or
        # open a circuit using the same reason/extension effect as the budget phase.
        return "settle"
    if phase == "offer":
        return _offer(facts)
    fail("Unknown owner repair phase: %s" % phase)

def _offer(facts):
    for index, candidate in enumerate(facts.candidates):
        if candidate["deferred"] or candidate["conflict_unapproved"]:
            continue
        # A queued conflict rebase cannot rewrite a parent with an open child,
        # so it must not prevent that child's ordinary repair.
        if any([not parent["publication"].startswith("conflict-rebase:") for parent in candidate["queued_parents"]]):
            continue
        # A parent's first verdict can arrive a tick after its child's. After a
        # parent repair, don't block the child on the parent's next review.
        if candidate["parent_review_attempts"] == 0:
            continue
        if facts.state in ("stopped", "done"):
            return {"index": index, "action": "reopen"}
        if facts.state != "running":
            break
        if facts.parked:
            return {"index": index, "action": "wake"}
        if candidate["held"]:
            break
        if candidate.get("receiver_blocked", False):
            return {
                "index": index,
                "action": "escalate",
                "reason": (
                    "A runner refused the repair for PR #%s. The retry needs a fresh activation, " +
                    "but the active receiver has already been used. Decide how to proceed without interrupting the conversation."
                ) % candidate["pr"],
            }
        if not facts.ready:
            break
        return {"index": index, "action": "start"}
    return None
