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
