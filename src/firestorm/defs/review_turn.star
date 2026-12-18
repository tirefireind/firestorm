# Decide a review turn from current forge and activation observations.
# The chart settles once per sweep. Actor effects and publication belong to the review flow.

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
    integration_branch = False,
    open_children = 0,
    requested = False,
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
    defer_with_open_children = True,
)

def _hold(labels, hold_labels, activity_seconds, lease):
    held = sorted([label for label in labels if label in hold_labels])
    if not held:
        return [None, False]
    return [held[0], lease == None or activity_seconds <= lease]

def _is_verdict(review):
    return not review.dismissed and review.state in ["APPROVED", "REQUEST_CHANGES"]

def _verdicts_at_head(reviews, head, equivalent_heads, author = ""):
    direct = {}
    inherited = {}
    for review in storm.wrap(reviews):
        if not _is_verdict(review) or (author and author == review.user):
            continue
        if review.commit_id == head:
            direct[review.user] = review
        if review.state == "REQUEST_CHANGES":
            inherited = {}
        elif review.commit_id in equivalent_heads:
            inherited[review.user] = review
    inherited.update(direct)
    return inherited

hold_status = _hold
verdicts_at_head = _verdicts_at_head

def _backoff_seconds(after_seconds, cap_seconds, failures):
    delay = after_seconds * (1 << (failures - 1))
    return cap_seconds if delay > cap_seconds else delay

def scope(pr, policy):
    if pr.number < policy.min_pr:
        return step.out_of_scope("below the floor #%d" % policy.min_pr)
    if policy.only_pulls and pr.number not in policy.only_pulls:
        return step.out_of_scope("not on the allowlist")
    excluded = sorted([label for label in pr.labels if label in policy.exclude_labels])
    if excluded:
        return step.out_of_scope("labelled %s" % excluded[0])
    limit = policy.max_age_seconds
    if limit != None and pr.age_seconds > limit:
        return step.out_of_scope("opened more than %dh ago" % (limit // 3600))
    limit = policy.active_within_seconds
    if limit != None and pr.activity_seconds > limit:
        return step.out_of_scope("no activity in the last %dh" % (limit // 3600))
    return wait_hold

def wait_hold(pr, policy):
    if pr.draft or pr.title.strip().upper().startswith("WIP:"):
        return step.wait(turn = "author", reason = "WIP")
    label, fresh = _hold(pr.labels, policy.hold_labels, pr.activity_seconds, policy.hold_expires_seconds)
    if label and fresh:
        return step.wait(turn = "author", reason = "held: labelled " + label)
    if pr.active_hold:
        return step.wait(turn = "author", reason = "held: active Firestorm activation")
    if pr.awaiting_rebase:
        return step.wait(turn = "author", reason = "awaiting rebase")
    if policy.defer_with_open_children and pr.integration_branch and pr.open_children > 0 and not pr.requested:
        return step.wait(turn = "author", reason = "waiting on %d open child PR(s)" % pr.open_children)
    if pr.scope_only:
        return step.classical(action = "observe")
    return wait_quiet

def _last_reviewed(pr, policy):
    mine = [review for review in pr.reviews if review.user == policy.reviewer_login and _is_verdict(review)]
    return mine[-1].commit_id if mine else None

def _objection(reviews, author, critic):
    # Native requests by other reviewers are not superseded by a critic's later
    # approval, a comment, or a push. Match the protected landing contract.
    latest = {}
    for review in storm.wrap(reviews):
        user = review.user.lower()
        if user not in [author.lower(), critic.lower()] and _is_verdict(review):
            latest[user] = review
    for review in latest.values():
        if review.state == "REQUEST_CHANGES":
            return review
    return None

def _reason(review):
    return "Changes requested by @" + review.user

def _review_status(reviews, author, critic, technical, description, ci, acceptance, reviewable):
    objection = _objection(reviews, author, critic)
    if objection != None:
        reason = _reason(objection)
        return dict(
            review = "failure", description = reason, ready = "failure", reason = reason,
            index = objection.index, mandatory = True,
        )
    if not reviewable:
        ready, reason = "pending", "Pull request must be open and non-draft"
    elif technical == "failure":
        ready, reason = "failure", description
    elif acceptance in ["failure", "error"]:
        ready, reason = "failure", "Acceptance failed"
    elif ci in ["failure", "error"]:
        ready, reason = "failure", "Repository CI failed"
    elif technical != "success":
        ready, reason = "pending", description
    elif acceptance not in [None, "success"]:
        ready, reason = "pending", "Waiting for acceptance"
    elif ci != "success":
        ready, reason = "pending", "Waiting for successful repository CI"
    else:
        ready, reason = "success", "Technical review, acceptance (if present), and repository CI passed"
    return dict(review = technical, description = description, ready = ready, reason = reason, index = None)

review_status = _review_status

def wait_quiet(pr, policy):
    sha = _last_reviewed(pr, policy)
    verdicts = _verdicts_at_head(pr.reviews, pr.head_sha, pr.equivalent_heads, pr.author)
    verdict = verdicts.get(policy.reviewer_login)
    objection = _objection(pr.reviews, pr.author, policy.reviewer_login)
    if objection != None and (verdict != None or objection.commit_id == pr.head_sha):
        return step.wait(turn = "author", reason = _reason(objection), sha = sha)
    if verdict != None:
        if verdict.commit_id != pr.head_sha:
            return step.escalate("approved at patch-equivalent head %s" % verdict.commit_id[:10], sha = verdict.commit_id)
        if verdict.state == "APPROVED":
            return posted
        return follow_up

    rounds = {
        review.commit_id: True
        for review in pr.reviews
        if review.user == policy.reviewer_login and _is_verdict(review) and review.state == "REQUEST_CHANGES"
    }
    if len(rounds) >= policy.max_change_requests:
        return step.escalate("diverged: %d change requests without convergence" % len(rounds), sha = sha)
    if any([case.state == "running" for case in pr.cases]):
        return step.wait(turn = "reviewer", reason = "review in flight", sha = sha)

    latest = max(pr.cases, key = lambda case: case.attempt) if pr.cases else None
    if latest != None:
        if latest.state == "no_verdict":
            return step.escalate(("reviewer reached no verdict: " + latest.detail)[:300], sha = sha)
        if latest.state == "held":
            return step.escalate("dry run: verdict recorded, not posted", sha = sha)
        failures = latest.attempt - len([case for case in pr.cases if case.state == "stale"])
        if latest.state != "stale" and failures > 0:
            if failures >= policy.max_attempts:
                return step.escalate(("review failed %d times: %s" % (failures, latest.detail))[:300], sha = sha)
            wait = _backoff_seconds(policy.after_seconds, policy.cap_seconds, failures)
            if latest.elapsed_seconds != None and latest.elapsed_seconds < wait:
                return step.wait(
                    turn = "reviewer",
                    reason = "attempt %d %s; retry after %ds" % (latest.attempt, latest.state, wait),
                    sha = sha,
                )

    handoff = pr.managed and policy.hold_labels
    if not handoff and max(pr.head_age_seconds, pr.activity_seconds) < policy.quiet_seconds:
        return step.wait(turn = "settling", reason = "head changed recently", sha = sha)
    return review

def review(pr, policy):
    label, fresh = _hold(pr.labels, policy.hold_labels, pr.activity_seconds, policy.hold_expires_seconds)
    lapsed = ""
    if label and not fresh:
        lapsed = "; %s label lapsed after %dh without activity" % (label, policy.hold_expires_seconds // 3600)
    return step.dispatch(turn = "reviewer", reason = "ready for review" + lapsed, sha = _last_reviewed(pr, policy))

def follow_up(pr, policy):
    return step.wait(turn = "author", reason = "changes requested at head", sha = _last_reviewed(pr, policy))

def posted(pr, policy):
    return step.done(turn = "director", reason = "approved at head", sha = _last_reviewed(pr, policy))

review_turn = storm.machine(
    name = "review_turn",
    entry = scope,
    args = [PullObservation, ReviewPolicy],
    decision = True,
)
