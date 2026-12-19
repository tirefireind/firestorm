# Offers have already been authorized by their own pinned repair_step.
def arbitrate_offers(facts):
    return min([offer["queue_index"] for offer in facts.offers]) if facts.offers else None
