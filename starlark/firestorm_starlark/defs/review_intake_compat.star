# Frozen adapter for applied two-argument review turns. Do not load the
# evolving native policy here: pre-intake bundles need the same fallback
# even when the host is upgraded. New bundles explicitly pin this module.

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

ReviewIntake = storm.record(
    circuit_paused = False,
    same_base_repo = False,
    same_head_repo = False,
    base_managed = False,
    author_managed = False,
    forge_mergeable = None,
    git_probed = False,
    git_clean = None,
    restack_pending = False,
    owner_can_repair = False,
    custom_flow = False,
    checks = None,
    previous = None,
    recovering = False,
    legacy = False,
)

def scope(pr, policy, intake):
    if intake.circuit_paused:
        return step.escalate("review-repair circuit open; awaiting a human decision")
    if pr.scope_only:
        return step.classical(action = "observe")
    if intake.custom_flow:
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

review_intake_compat = storm.machine(
    name = "review_intake_compat",
    entry = scope,
    entries = [scope, observe_review, admit_offer],
    args = [PullObservation, ReviewPolicy, ReviewIntake],
    decision = True,
)
