load("@firestorm//defs:review_turn.star", "ReviewIntake", "uses_custom_reviewer")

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

_Step = storm.provider("dict")
review_sweep = storm.rule(
    name = "review_sweep",
    entry = "review_sweep_turn",
    entries = ["review_sweep_turn", "select_review"],
    arguments = [storm.provider(record = Sweep)],
    graph = {
        "review_sweep_turn": storm.node(review_sweep_turn, _Step, handoffs = {
            "before_review": "before_review",
            "probe_restack": "probe_restack",
            "observe_turn": "observe_turn",
        }),
        "select_review": storm.node(select_review, _Step, handoffs = {"select_review": "offers"}),
        "before_review": storm.effect("review_before_review"),
        "probe_restack": storm.effect("review_probe_restack"),
        "observe_turn": storm.effect("review_observe_turn"),
        "offers": storm.effect("review_select_offers"),
    },
    decision = True,
)

# Admission of applied two-argument review turns is a distinct policy. Keep
# these entries and observation shapes stable for receipts and older bundles.
PullObservation = storm.record(
    number = 0,
    title = "",
    draft = False,
    author = "",
    head_sha = "",
    labels = [],
    age_seconds = 0,
    activity_seconds = 0,
    head_age_seconds = 0,
    equivalent_heads = [],
    reviews = [],
    cases = [],
    managed = False,
    active_hold = False,
    awaiting_rebase = False,
    scope_only = False,
)

ReviewPolicy = storm.record(
    reviewer_login = "",
    min_pr = 0,
    only_pulls = [],
    max_age_seconds = None,
    active_within_seconds = None,
    exclude_labels = [],
    hold_labels = [],
    hold_expires_seconds = 12 * 3600,
    quiet_seconds = 300,
    max_change_requests = 3,
    max_attempts = 4,
    after_seconds = 1800,
    cap_seconds = 21600,
)

def scope(pr, policy, intake):
    if intake.circuit_paused:
        return step.escalate("review-repair circuit open; awaiting a human decision")
    if pr.scope_only:
        return step.classical(action = "observe")
    if uses_custom_reviewer(intake):
        return step.dispatch(turn = "reviewer", reason = "custom pull flow")
    limit = policy.max_change_requests
    if intake.owner_can_repair:
        limit = max(limit, len(pr.reviews) + 1)
    return step.classical(action = "delegate", change_limit = limit)

def observe_review(pr, policy, intake):
    managed = intake.same_base_repo and (intake.base_managed or (intake.same_head_repo and intake.author_managed))
    if intake.restack_pending:
        return step.wait(turn = "author", reason = "awaiting rebase")
    if managed and not intake.forge_mergeable:
        if not intake.git_probed:
            return step.classical(action = "probe_git", managed = managed)
        if intake.git_clean == False:
            return step.wait(turn = "author", reason = "awaiting rebase")
    return step.classical(action = "observe", managed = managed)

def admit_offer(pr, policy, intake):
    previous = intake.previous
    if previous.dispatch or intake.recovering:
        return step.dispatch(turn = previous.turn, reason = previous.reason, sha = previous.sha)
    return step.wait(turn = previous.turn, reason = previous.reason, sha = previous.sha)

review_admission = storm.rule(
    name = "review_admission",
    entry = "scope",
    entries = ["scope", "observe_review", "admit_offer"],
    arguments = [storm.provider(record = p) for p in [PullObservation, ReviewPolicy, ReviewIntake]],
    graph = {
        "scope": storm.node(scope, _Step),
        "observe_review": storm.node(observe_review, _Step),
        "admit_offer": storm.node(admit_offer, _Step),
    },
    decision = True,
)
