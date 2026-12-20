"""Select integration replays and route their results on one pinned pull snapshot."""

load("@firestorm//defs:review_verdicts.star", "verdicts_at_head")

Replay = storm.record(
    phase = "before_review",
    pr = 0,
    head_ref = "",
    base_ref = "",
    base_sha = "",
    labels = [],
    publication = False,
    authority_refusal = None,
    method = "squash",
    mergeable = False,
    branch_users = [],
    owner = None,
    owner_can_repair = False,
    prior_attempt = None,
    head_sha = "",
    login = "",
    url = "",
    effects = {},
)

def _continue(reason):
    return step.done(action = "continue", reason = reason)

def _effect(action, reason, **args):
    return step.classical(action = action, reason = reason, **args)

# The host's durable claim independently permits only confirmed no-write retries.
# Failed/unfinished attempts may have pushed. A stale poll cannot reopen them.
_RETRYABLE = [
    "the pull is draft or held",
    "the pull is outside review scope at publication",
    "the pinned replay policy declined publication",
    "the pull changed during replay reauthorization",
    "CI or review evidence changed or became unavailable during replay",
    "Forgejo observations were temporarily unavailable before push",
    "no verified fork point: first observed base is not the merge base",
    "no verified fork point: integration base dropped a previously seen tip",
]

def _can_attempt(prior):
    return prior == None or (prior.finished and prior.outcome == "noop" and prior.detail in _RETRYABLE)

def _replay(pull, reason):
    if not hasattr(pull.effects, "observe_approval"):
        return _effect("observe_approval", "Read CI and review evidence at the selecting head")
    if pull.effects.observe_approval.outcome != "observed":
        return _continue("CI or review evidence is unavailable")
    # CI can be pending: this updates the branch, it does not land it. The host
    # may only carry independently verified approval for an identical patch.
    return _effect("replay", reason, carry_approval = True)

def _approval(pull, observed):
    if observed.outcome != "observed":
        return None
    verdict = verdicts_at_head(observed.reviews, pull.head_sha, []).get(pull.login)
    if verdict:
        return "review" if verdict.state == "APPROVED" and verdict.stale != True else None
    for review in observed.reviews:
        if review.user == pull.login and review.commit_id == pull.head_sha and review.dismissed and review.state in ["APPROVED", "REQUEST_CHANGES"]:
            return None
    for check in observed.checks:
        # A handoff projection is not independent approval, even if it is still green.
        if pull.url and check.context == "firestorm/review" and check.status == "success" and check.target_url == pull.url and not getattr(check, "handoff_projection", False):
            return "status"
    return None

def _notify(pull, git_conflict):
    if not hasattr(pull.effects, "observe_restack_queue"):
        return _effect("observe_restack_queue", "Check whether the supervisor can handle the conflict")
    for row in pull.effects.observe_restack_queue.queues:
        if row.state == "pending" and row.same_base:
            return _continue("The supervisor already has a pending restack")
        if row.assigned and (git_conflict or (row.state == "pending" and row.legacy)) and row.state in [None, "pending", "stale"]:
            return _continue("The supervisor can handle the restack")
    if pull.branch_users:
        return _effect("notify", "The head needs an update but is shared by other open PRs; coordinate the restack", code = "stack_guard")
    if pull.owner:
        return _effect("notify", "The recorded owner cannot receive automated conflict repair", code = "no_eligible_owner")
    return _effect("notify", "No recorded owner can receive automated conflict repair", code = "no_recorded_owner")

def assess(pull):
    effects = pull.effects
    if pull.phase == "review_handoff":
        if not hasattr(effects, "observe_handoff"):
            return _effect("observe_handoff", "Check for verified exact-patch approval")
        if effects.observe_handoff.proof:
            return step.done(action = "adopt_handoff", reason = effects.observe_handoff.proof)
        return _continue("No verified approval handoff; keep the current review turn")
    if hasattr(effects, "notify") or hasattr(effects, "route_conflict"):
        return _continue("Conflict handling is complete for this sweep")
    if pull.authority_refusal:
        return _continue(pull.authority_refusal)
    if not hasattr(effects, "observe_restack"):
        return _effect("observe_restack", "Check for a managed replay or rewritten base")
    if effects.observe_restack.awaiting:
        return _continue("Managed restack takes precedence over plain replay")

    if pull.phase == "needs_update":
        if pull.branch_users:
            return _notify(pull, False)
        if not hasattr(effects, "replay") and _can_attempt(pull.prior_attempt):
            return _replay(pull, "Forgejo explicitly required a branch update")
        return _continue("Branch update did not replace the head")

    git_conflict = False
    recorded_conflict = getattr(pull.prior_attempt, "outcome", None) == "conflict"
    if pull.phase == "merge_conflict":
        if pull.branch_users or not pull.owner_can_repair or recorded_conflict:
            return _continue("No new merge-conflict repair can be routed")
        if not hasattr(effects, "verify_merge_conflict"):
            return _effect("verify_merge_conflict", "Independently verify the commit-by-commit merge rejection")
        if not effects.verify_merge_conflict.verified:
            return _continue("Merge conflict was not verified at the pinned refs")
    elif pull.phase == "before_review":
        can_rewrite = not pull.branch_users and _can_attempt(pull.prior_attempt)
        if can_rewrite and not hasattr(effects, "replay") and pull.method == "fast-forward-only":
            return _replay(pull, "The integration branch requires fast-forward updates")
        if not hasattr(effects, "observe_git") and ((can_rewrite and not hasattr(effects, "replay")) or not pull.mergeable):
            return _effect("observe_git", "Measure Git mergeability rather than assuming Forgejo found a conflict")
        git_conflict = getattr(getattr(effects, "observe_git", None), "clean", None) == False
        if can_rewrite and not hasattr(effects, "replay") and git_conflict:
            return _replay(pull, "Git found a conflict with the integration base")
        git_conflict = git_conflict and not pull.mergeable
        if not (git_conflict or recorded_conflict or getattr(getattr(effects, "replay", None), "outcome", None) == "conflict"):
            return _continue("No integration conflict to route")
    else:
        return _continue("No replay rule for this phase")

    if not hasattr(effects, "observe_approval"):
        return _effect("observe_approval", "Read approval evidence for this pull and exact head")
    approval = _approval(pull, effects.observe_approval)
    if not approval:
        return _continue("No approval at this pull and head")
    if not pull.branch_users and pull.owner_can_repair:
        return _effect("route_conflict", "Ask the recorded repair owner to resolve the conflict", approval = approval)
    return _notify(pull, git_conflict)

auto_rebase_v1 = storm.rule(
    name = "auto_rebase_v1",
    entry = "assess",
    arguments = [storm.provider(record = Replay)],
    graph = {"assess": storm.node(assess, storm.provider("dict"))},
    decision = True,
)
