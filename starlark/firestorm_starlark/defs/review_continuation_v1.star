"""Readiness and landing continuations. Host receipts are evidence, not permissions."""

def review_continuation(phase, f):
    if phase == "entry":
        if f["recovering"] or f["rebased"]:
            return "skip"
        if f["origin"] != "sweep" or (f["observed"] and f["has_review_evidence"]):
            return "project"
        return "revoke" if f["previous_ready"] and not f["observed"] else "skip"
    if phase == "acceptance_turn":
        if f["required"] and f["review"] == "success" and f["turn"] == "director" and f["run"] in [None, "running", "held"]:
            return "offer_acceptance"
        return "keep"
    if phase == "checks":
        # Empty means strict aggregate CI. Projects may instead name the exact
        # required contexts; offer timing and webhook policy are independent.
        return []
    if phase == "acceptance":
        if not f["required"]:
            return None
        return {
            "accepted": ["success", "Accepted"],
            "rejected": ["failure", "Acceptance rejected"],
        }.get(f["verdict"], ["pending", "Waiting for acceptance"])
    if phase == "ready":
        p = f["projection"]
        if p["ready"] == "failure" and p.get("mandatory"):
            return [p["ready"], p["reason"]]
        if f["mergeable"] == False:
            return ["pending", "Pull request conflicts with its base"]
        if f["mergeable"] == None:
            return ["pending", "Mergeability has not been verified"]
        if p["ready"] == "success":
            if not f["review_ack"]:
                return ["pending", "Technical review status not published"]
            if not f["acceptance_ack"]:
                return ["pending", "Acceptance status not published"]
        return [p["ready"], p["reason"]]
    if phase == "route":
        if f["protected"]:
            # Default protected delivery remains sweep-only. It has a separate
            # chart, authority and credential, and must never try integration.
            return "protected" if f["origin"] == "sweep" else "wait"
        if f["ready"] == "success" and f["integration"]:
            return "integration"
        return "wait"
    if phase == "integration":
        if f["exact"] and f["admitted"] and f["approval"] and f["ready"] == "success" and f["ci"] == "success":
            return "merge"
        return "wait"
    if phase == "receipt":
        if f["outcome"] == "merged":
            return "reconcile"
        if f["route"] == "integration" and f["origin"] == "sweep":
            if f["outcome"] == "needs_update":
                return "needs_update"
            if f["outcome"] == "rebase_conflict":
                return "merge_conflict"
        return "wait"
    fail("unknown review continuation phase: " + phase)
