"""Scope of the KTF delivery delegation. No credentials or merge authority."""

FOLLOW_UP_HOLD = True
REVIEW_HOLDS = ["wip", "firestorm:catch-up"]
REQUIRED_CHECKS = ["Bazel Test / Test (pull_request)"]

def ktf_delegated(pr):
    """Director delivery is the default, including for other storms in this repository."""
    return (
        pr.repo == "https://git.tirefireind.us/contact-light/source" and
        pr.job == "cl-review" and
        pr.owner == "sv-ktf" and
        pr.base_ref == "trunk" and
        pr.trusted_ref == "trunk" and
        pr.head_repo == "contact-light/source" and
        pr.base_repo == "contact-light/source" and
        pr.head_ref.startswith("arrdem/sv-ktf-") and
        pr.author == "claude" and
        pr.reviewer == "claude-reviewer" and
        pr.delivery == "review-watch"
    )
