"""Two test-only pins; neither grants a host effect."""

load("//projects/firestorm/defs:supervision.star", "supervisor_follow_v1")

# A project can request a combined follow-up instead of a resolver-first turn.
def combined_follow(facts):
    if facts.stage == "follow_up" and "changes_requested" in facts.needs:
        return "mend"
    return supervisor_follow_v1(facts)

# #1186: the readiness override looks valid but its evidence index does not.
def invalid_readiness(reviews, _author, _critic, technical, description, _ci, _acceptance, _reviewable):
    return dict(review = technical, description = description, ready = "pending", reason = "Manual gate", index = len(reviews))
