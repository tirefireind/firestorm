# Order read-side effects. A grant may observe but can never replay a branch.
Sweep = storm.record(
    grant = False,
    pull = {},
    restack_queued = False,
    restack_tips = [],
    effects = {},
    candidates = [],
)

def review_sweep_turn(facts):
    effects = facts.effects
    if not facts.grant and not hasattr(effects, "before_review"):
        return step.classical(action = "before_review")
    if not facts.restack_queued and facts.restack_tips and not hasattr(effects, "probe_restack"):
        return step.classical(action = "probe_restack")
    # Delegate exact-head Git/Forge observation to the pinned turn, including
    # any project override of the conflict policy.
    return step.classical(action = "observe_turn")

def select_review(facts):
    # Equal priority keeps the scheduler's ordinary explicit request / FIFO
    # ordering. A project can suppress candidates or prioritize them here.
    return step.classical(offers = [dict(key = item.key, priority = 0) for item in storm.wrap(facts.candidates)])

review_sweep = storm.machine(
    name = "review_sweep",
    entry = review_sweep_turn,
    entries = [review_sweep_turn, select_review],
    args = [Sweep],
    decision = True,
)
