"""Publication policy for critic reports and finished pull flows."""

# An unconfirmed POST is never retried. Give Forgejo time to expose its receipt,
# then release the review for operator reconciliation rather than wait forever.
_RECEIPT_WAIT_SECONDS = 15 * 60

def review_publication(phase, f):
    if phase == "recipient":
        for role in ("owner", "critic", "watch"):
            if role in f["roles"]:
                return f["roles"].index(role)
        fail("no consultation recipient observed")
    if phase == "answer":
        state, verdict = f["state"], f["verdict"]
        automatic = f["assigned"] and (verdict == "request_changes" or (verdict == "approve" and f["integration"]))
        quiet = state in ("held", "stale", "duplicate_finding") or (state == "posted" and automatic)
        return {
            "mode": "ambient" if quiet else "wake",
            "close": state in ("posted", "no_verdict", "needs_decision", "withheld", "duplicate_finding", "publication_unresolved"),
        }
    if phase == "settle":
        if f["outcome"] == "posted" and f["receipt_live"]:
            effects = ["findings"] if f["verdict"] == "request_changes" else []
            return effects + ["status", "repair", "answer"]
        effects = []
        if f["outcome"] == "no_verdict" and not f["acceptance"] and f["writable"]:
            effects = ["status"]
        return effects + ["answer"]

    if phase != "plan":
        fail("unknown review publication phase: " + phase)
    if f["snapshot"] == "unknown":
        return {"action": "wait"}
    if f["snapshot"] == "stale" or f["wip"] or f["human_hold"]:
        return {"action": "finish", "state": "stale"}
    if f["activation_hold"] or f["circuit_open"]:
        return {"action": "finish", "state": "held"}
    if f["acceptance"] == "needs_decision":
        if f["dry_run"]:
            return {"action": "finish", "state": "dry_run"}
        return {"action": "consult_acceptance"}
    if f["publish"] == False or (f["publish"] == None and f["verdict"] == "no_verdict"):
        return {"action": "finish", "state": "no_verdict" if f["verdict"] == "no_verdict" else "withheld"}
    if f["dry_run"]:
        return {"action": "finish", "state": "held"}
    markers = [r for r in f["reviews"] if r["marker"] and r["reviewer"] == f["reviewer"]]
    if f["reviews_complete"] and markers:
        if len(markers) == 1:
            r = markers[0]
            if r["head"] == f["head"] and r["event"] == f["event"]:
                return {"action": "recover", "review": r["index"]}
        return {"action": "finish", "state": "failed"}
    if f["write_attempted"]:
        age = f.get("write_intent_age_seconds")
        if age != None and age >= _RECEIPT_WAIT_SECONDS:
            return {"action": "finish", "state": "publication_unresolved"}
        return {"action": "wait"}
    if not f["reviews_complete"]:
        return {"action": "wait"}
    if f["verdict"] == "request_changes":
        if f["repeat_rejection"]:
            return {"action": "consult_repeat"}
        if f["embeddings_available"] and not f["findings_observed"]:
            return {"action": "observe_findings"}
        best = None
        dismissed = {r["id"]: True for r in f["reviews"] if r["dismissed"]}
        for m in f["matches"]:
            if m["prior_review"] in dismissed:
                continue
            threshold = min(f["threshold"], f["shared_file_threshold"]) if m["shared_files"] else f["threshold"]
            if m["score"] >= threshold and (best == None or m["score"] > best["score"]):
                best = m
        if best != None:
            return {"action": "consult_repeat", "match": best["index"]}
    return {"action": "post"}
