"""Immutable readiness baseline for review continuation v1, including native review vetoes."""

def review_status(reviews, author, critic, technical, description, ci, acceptance, reviewable):
    # Keep this independent of the turn chart: that chart may evolve without
    # changing the ceilings or default projection on an already applied pin.
    latest = {}
    for review in reviews:
        user = review["user"].lower()
        if user not in [author.lower(), critic.lower()] and not review["dismissed"] and review["state"] in ["APPROVED", "REQUEST_CHANGES"]:
            latest[user] = review
    for review in latest.values():
        if review["state"] == "REQUEST_CHANGES":
            reason = "Changes requested by @" + review["user"]
            return dict(
                review = "failure", description = reason, ready = "failure", reason = reason,
                index = review["index"], mandatory = True,
            )
    if not reviewable:
        ready, reason = "pending", "Pull request must be open and non-draft"
    elif technical == "failure":
        ready, reason = "failure", description
    elif acceptance in ["failure", "error"]:
        ready, reason = "failure", "Acceptance failed"
    elif ci in ["failure", "error"]:
        ready, reason = "failure", "Repository CI failed"
    elif technical != "success":
        ready, reason = "pending", description
    elif acceptance not in [None, "success"]:
        ready, reason = "pending", "Waiting for acceptance"
    elif ci != "success":
        ready, reason = "pending", "Waiting for successful repository CI"
    else:
        ready, reason = "success", "Technical review, acceptance (if present), and repository CI passed"
    return dict(review = technical, description = description, ready = ready, reason = reason, index = None)
