"""Two test-only pins; neither grants a host effect."""

load("@firestorm//defs:supervision.star", "follow_rule")

# A project can send overlapping findings to a single repair turn.
def mend_first(facts):
    return dict(result = "mend", actions = ["mend"])

combined_follow = follow_rule(overrides = {"follow_up": mend_first})

# #1186: the readiness override looks valid but its evidence index does not.
def invalid_readiness(reviews, _author, _critic, technical, description, _ci, _acceptance, _reviewable):
    return dict(review = technical, description = description, ready = "pending", reason = "Manual gate", index = len(reviews))
