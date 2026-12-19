"""Immutable verdict selection for review watches without an applied selector."""

def verdicts_at_head(reviews, head, equivalent_heads):
    direct = {}
    inherited = {}
    for review in storm.wrap(reviews):
        if review.dismissed or review.state not in ["APPROVED", "REQUEST_CHANGES"]:
            continue
        if review.commit_id == head:
            direct[review.user] = review
        if review.state == "REQUEST_CHANGES":
            inherited = {}
        elif review.commit_id in equivalent_heads:
            inherited[review.user] = review
    inherited.update(direct)
    return inherited
