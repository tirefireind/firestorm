"""Protected landing is a classical decision. The requesting chart has no forge authority."""

Landing = storm.record(
    repo = "",
    job = "",
    reviewer = "",
    trusted_ref = "",
    dry_run = False,
    pr = 0,
    author = "",
    head_repo = "",
    head_ref = "",
    head_sha = "",
    base_repo = "",
    base_ref = "",
    base_sha = "",
    owner = "",
    owner_is_conversation = False,
    delivery = "director",
    owner_policy = "",
    open = False,
    wip = False,
    mergeable = False,
    labels = [],
    hold_label = False,
    held = False,
    repair = False,
    rebase = False,
    stack_parents = [],  # One normalized ref or None per declaration; None is not evidence of the trusted base.
    detailed = False,
    shared_branch = False,
    ancestry = "unknown",
    graph = [],
    reviews = [],
    direct_approval = False,
    ci = "none",
    contexts = [],
    acceptance_required = False,
    acceptance = None,
    handoff = False,
)
Verdict = storm.record(id = 0, user = "", state = "", commit_id = "", dismissed = False, stale = None)
Check = storm.record(context = "", status = "")

def _landing_blocker(pr, required_checks = []):
    """Reusable readiness policy. A host effect must still independently enforce its fences."""
    if not pr.open or pr.wip or not pr.mergeable or pr.hold_label or pr.held or pr.repair or pr.rebase:
        return "PR is not open, mergeable and unheld, or there is a repair or rebase in progress"
    if pr.shared_branch or pr.ancestry != "independent" or pr.stack_parents not in [[], [pr.base_ref]]:
        return "PR is stacked or its Git ancestry could not be verified"
    latest = {}
    for raw in pr.reviews:
        review = Verdict(raw)
        user = review.user.lower()
        if user != pr.author.lower() and not review.dismissed and review.state in ["APPROVED", "REQUEST_CHANGES"]:
            latest[user] = review
    if any([review.state == "REQUEST_CHANGES" for review in latest.values()]):
        return "An undismissed change request is still outstanding"
    approval = latest.get(pr.reviewer.lower())
    if not approval or approval.state != "APPROVED" or approval.stale or approval.commit_id != pr.head_sha or not pr.direct_approval or pr.handoff:
        return "Waiting for an independent approval at the live head"
    statuses = {check.context: check.status for check in [Check(raw) for raw in pr.contexts]}
    ci_ready = all([statuses.get(name) == "success" for name in required_checks]) if required_checks else pr.ci == "success"
    if not ci_ready:
        return "Waiting for green repository CI and all campaign checks"
    if statuses.get("firestorm/review") != "success" or statuses.get("firestorm/ready") != "success":
        return "Waiting for Firestorm readiness"
    if statuses.get("firestorm/acceptance") not in [None, "success"] or (pr.acceptance_required and
                                                                         (statuses.get("firestorm/acceptance") != "success" or pr.acceptance != "success")):
        return "Waiting for applicable acceptance at this head and base"
    return None

def _squash_request(pr):
    """A request, not a capability. Bind the effect to the observation's PR and both tips."""
    return dict(
        repo = pr.repo,
        pr = pr.pr,
        head_ref = pr.head_ref,
        head_sha = pr.head_sha,
        base_ref = pr.base_ref,
        base_sha = pr.base_sha,
        method = "squash",
    )

landing_blocker = _landing_blocker
squash_request = _squash_request

# Without an explicit landing decision, leave protected merges to the director.

def director(pr):
    return step.done(turn = "director", action = "director", reason = "No automatic landing policy is bound")

director_landing = storm.rule(
    name = "director_landing",
    entry = "director",
    arguments = [storm.provider(record = Landing)],
    graph = {"director": storm.node(director, storm.provider("dict"))},
    decision = True,
)
