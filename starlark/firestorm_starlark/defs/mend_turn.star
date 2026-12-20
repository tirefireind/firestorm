# Decide repairs, follow-ups and classical actions from observed work and forge state.

MendObservation = storm.record(
    id = 0,
    active = True,
    opened_seconds_ago = None,
    assigned_pr = None,
    included_labels = [],
    excluded_labels = [],
    pulls = [],
    cases = [],
    pending_rebase = None,
    scope_only = False,
    execution = None,
)

MendPolicy = storm.record(
    author_login = "",
    only_spans = [],
    require_label = False,
    hold_label = "wip",
    visible_follow_up_hold = False,
    hold_seconds = 12 * 3600,
    verdict_wait_seconds = 4 * 3600,
    min_age_seconds = 0,
    burnin_seconds = 3 * 86400,
    max_pull_requests = 2,
    max_attempts = 3,
    max_follow_ups = 3,
    after_seconds = 1800,
    cap_seconds = 21600,
    escalate_unrelated_ci = True,
)

def _class(pattern, start):
    negated = start < len(pattern) and pattern[start] == "!"
    first = start + int(negated)
    end = first + int(first < len(pattern) and pattern[first] == "]")
    return first, pattern.find("]", end), negated

def _class_contains(members, char):
    skip = 0
    for i in range(len(members)):
        if i < skip:
            continue
        if i + 2 < len(members) and members[i + 1] == "-":
            if members[i] <= char and char <= members[i + 2]:
                return True
            skip = i + 3
        elif members[i] == char:
            return True
    return False

def _label_glob(pattern, label):
    positions = [0]
    skip = 0
    for i in range(len(pattern)):
        if i < skip:
            continue
        token = pattern[i]
        if token == "*":
            positions = range(positions[0], len(label) + 1) if positions else []
        elif token == "[":
            first, end, negated = _class(pattern, i + 1)
            if end == -1:
                positions = [j + 1 for j in positions if j < len(label) and label[j] == "["]
            else:
                positions = [
                    j + 1 for j in positions
                    if j < len(label) and _class_contains(pattern[first:end], label[j]) != negated
                ]
                skip = end + 1
        else:
            positions = [j + 1 for j in positions if j < len(label) and (token == "?" or token == label[j])]
    return len(label) in positions

def _match_label_patterns(label, includes, excludes):
    return [
        [pattern for pattern in includes if _label_glob(pattern, label)],
        [pattern for pattern in excludes if _label_glob(pattern, label)],
    ]

match_label_patterns = _match_label_patterns

def _backoff_seconds(after_seconds, cap_seconds, failures):
    delay = after_seconds * (1 << (failures - 1))
    return cap_seconds if delay > cap_seconds else delay

def _retry_backoff(latest, failures, policy, subject, prefix):
    if latest == None or latest.state != "failed":
        return None
    if failures >= policy.max_attempts:
        return step.escalate(("%s failed %d times: %s" % (subject, failures, latest.detail))[:300])
    wait = _backoff_seconds(policy.after_seconds, policy.cap_seconds, failures)
    if latest.elapsed_seconds != None and latest.elapsed_seconds < wait:
        return step.wait(turn = "mender", reason = "%s failed; retry after %ds" % (prefix, wait))
    return None

def _latest(cases):
    return max(cases, key = lambda case: case.attempt) if cases else None

def _failures(cases):
    return len([case for case in cases if case.state == "failed"])

def _hold_status(labels, label, activity_seconds, lease, strict = False):
    return label in labels and (strict or activity_seconds <= lease)

hold_status = _hold_status

def _held(pr, policy):
    return _hold_status(pr.labels, policy.hold_label, pr.changed_seconds_ago, policy.hold_seconds, policy.visible_follow_up_hold)

def _pending_rebase(item, policy):
    pending = item.pending_rebase
    if pending == None or any([case.state == "running" for case in item.cases]):
        return None
    for pr in item.pulls:
        if pr.state == "open" and pr.number == pending.number and not _held(pr, policy) and not pr.active_hold:
            return pr
    return None

def _open_pr(item):
    pulls = [pr for pr in item.pulls if pr.state == "open"]
    return pulls[-1] if pulls else None

def _merged_pr(item):
    pulls = [pr for pr in item.pulls if pr.state == "merged"]
    return min(pulls, key = lambda pr: pr.changed_seconds_ago) if pulls else None

def _at_head(pr, policy):
    return [v for v in pr.verdicts if v.commit_id == pr.head_sha and v.user != policy.author_login]

def _running(item, pr):
    return any([
        case.state == "running" and case.pr == pr.number and case.kind in ["follow_up", "rebase"]
        for case in item.cases
    ])

def _follow_ups(item, pr):
    return [case for case in item.cases if case.pr == pr.number and case.kind == "follow_up"]

def _ci_passing(pr):
    return pr.ci_state in ["success", "warning"]

def _ci_failing(pr):
    return pr.ci_state in ["failure", "error"]

def _needs(item, pr, policy, verdicts, cases):
    needs = []
    if item.assigned_pr == pr.number and not pr.claimed and not cases:
        needs.append("brief")
    if not pr.mergeable or pr.restack == "escalated":
        needs.append("conflict")
    if any([v.state == "REQUEST_CHANGES" for v in verdicts]):
        needs.append("changes_requested")
    overdue = pr.head_age_seconds != None and pr.head_age_seconds >= policy.verdict_wait_seconds
    if _ci_failing(pr) and (verdicts or overdue):
        needs.append("ci_failing")
    return needs

def scope(item, policy):
    if policy.only_spans and item.id not in policy.only_spans:
        return step.out_of_scope("not on the allowlist")
    if policy.require_label and not item.included_labels:
        return step.out_of_scope("not a label this source mends")
    if item.excluded_labels:
        return step.out_of_scope("excluded by " + item.excluded_labels[0])
    if item.active == None:
        return step.out_of_scope("midden cannot tell whether this span is in effect")
    if item.scope_only:
        return step.classical(action = "observe")
    return open

def open(item, policy):
    if _pending_rebase(item, policy) != None:
        return rebase
    if _open_pr(item) != None:
        return review
    if _merged_pr(item) != None:
        return burnin
    if any([case.state == "running" for case in item.cases]):
        return mender
    if item.opened_seconds_ago != None and item.opened_seconds_ago < policy.min_age_seconds:
        return step.wait(
            turn = "settling",
            reason = "opened less than %dh ago; burn-in may close it" % (policy.min_age_seconds // 3600),
        )
    closed = [pr for pr in item.pulls if pr.state == "closed"]
    if len(closed) >= policy.max_pull_requests:
        return step.escalate(
            "%d repair pull requests were closed unmerged, last #%d" % (len(closed), closed[-1].number if closed else 0),
        )
    repairs = [case for case in item.cases if case.kind == "repair"]
    latest = _latest(repairs)
    if latest != None and latest.state == "no_fix":
        return step.escalate(("mender found nothing to repair: %s" % latest.detail)[:300])
    if latest != None:
        hold = _retry_backoff(latest, _failures(repairs), policy, "repair", "attempt %d" % latest.attempt)
        if hold != None:
            return hold
    return mender

def mender(item, policy):
    if any([case.state == "running" for case in item.cases]):
        return step.wait(turn = "mender", reason = "repair in flight")
    return step.dispatch(turn = "mender", reason = "ready for repair")

def review(item, policy):
    pr = _open_pr(item)
    if _running(item, pr):
        return follow_up
    if _held(pr, policy):
        return step.wait(
            turn = "author",
            reason = "#%d is labelled %s: someone is changing it" % (pr.number, policy.hold_label),
        )
    if pr.active_hold:
        return step.wait(turn = "author", reason = "#%d is held by an active Firestorm activation" % pr.number)
    if pr.restack == "contained":
        return step.escalate("all PR changes in #%d are already in base" % pr.number)
    if pr.restack == "pending":
        return rebase
    if _ci_failing(pr) and pr.ci_logs and pr.ci == None:
        return ci_triage
    if _ci_failing(pr) and pr.ci != None and pr.ci.kind == "infra_transient" and pr.ci.retryable and not pr.ci.rerun:
        return ci_triage
    verdicts = _at_head(pr, policy)
    if _needs(item, pr, policy, verdicts, _follow_ups(item, pr)):
        return follow_up
    approved = sorted({v.user: True for v in verdicts if v.state == "APPROVED"}.keys())
    if approved and _ci_passing(pr):
        return step.escalate("#%d approved at its head by %s; ready for the merge queue" % (pr.number, ", ".join(approved)))
    waiting = "CI"
    if _ci_passing(pr) or _ci_failing(pr):
        waiting = "a review" if not verdicts else "the reviewer's next verdict"
    return step.wait(turn = "review", reason = "#%d waits for %s" % (pr.number, waiting))

def ci_triage(item, policy):
    pr = _open_pr(item)
    if pr.ci == None:
        return step.classical(turn = "settling", reason = "inspect CI failure", action = "inspect_ci", pr = pr.number)
    return step.classical(
        turn = "settling",
        reason = "reran transient CI failure at head",
        action = "rerun_ci",
        pr = pr.number,
    )

def rebase(item, policy):
    pending = _pending_rebase(item, policy)
    pr = pending if pending != None else _open_pr(item)
    return step.dispatch(
        turn = "mender",
        tier = "classical",
        reason = "#%d awaits restack" % pr.number if pending != None else "#%d awaits automatic restack" % pr.number,
        pr = pr.number,
        needs = ["rebase"],
        requested_rebase = pending != None and item.pending_rebase.requested,
    )

def follow_up(item, policy):
    pr = _open_pr(item)
    if _running(item, pr):
        return step.wait(turn = "mender", reason = "follow-up on #%d in flight" % pr.number)
    cases = _follow_ups(item, pr)
    needs = _needs(item, pr, policy, _at_head(pr, policy), cases)
    ci = pr.ci
    if (policy.escalate_unrelated_ci and needs == ["ci_failing"] and ci != None and
        ci.kind == "real_bazel_test_failure" and getattr(ci, "target_failures_only", False) and
        not getattr(ci, "compiler_errors", []) and getattr(ci, "touched_packages", None)):
        outside = getattr(ci, "outside_touched_packages", [])
        reported = getattr(ci, "ci_unrelated", [])
        matched = getattr(ci, "matching_base_failures", [])
        changed = getattr(ci, "changed_inputs", [])
        # Package distance and a critic finding no link are not proof of unchanged inputs.
        if ci.failed_targets and all([
            label in outside and label not in changed and label in matched
            for label in ci.failed_targets
        ]):
            labels = ", ".join(ci.failed_targets[:4])
            if len(ci.failed_targets) > 4:
                labels += " (+%d more)" % (len(ci.failed_targets) - 4)
            corroboration = " (also noted by a critic at this head)" if all([label in reported for label in ci.failed_targets]) else ""
            return step.escalate(("#%d has CI failures outside the PR's touched packages reproduced at the merge base: %s%s" % (pr.number, labels, corroboration))[:300])
    said = ", ".join([need.replace("_", " ") for need in needs])
    here = [case for case in cases if case.head_sha == pr.head_sha and case.state != "retired"]
    latest = _latest(here)
    if latest != None:
        unanswered = [need for need in needs if need not in latest.needs]
        if latest.state == "no_change" and (not latest.needs or not unanswered):
            return step.escalate(("follow-up on #%d at this head pushed nothing: %s" % (pr.number, latest.detail))[:300])
        hold = _retry_backoff(latest, _failures(here), policy, "follow-up on #%d" % pr.number, "follow-up on #%d" % pr.number)
        if hold != None:
            return hold
    rounds = {case.head_sha: True for case in cases if case.state != "retired" and case.head_sha != pr.head_sha}
    if len(rounds) >= policy.max_follow_ups:
        return step.escalate("#%d still has %s after %d follow-ups: it is not converging" % (pr.number, said, len(rounds)))
    reason = "#%d has %s" % (pr.number, said)
    if "ci_failing" in needs and pr.ci != None and pr.ci.failed_targets:
        reason = ("%s (%s)" % (reason, ", ".join(pr.ci.failed_targets[:4])))[:300]
    return step.dispatch(turn = "mender", reason = reason, pr = pr.number, needs = needs)

def after_ci_rerun(item, policy):
    result = item.execution
    if result.outcome == "already_reserved":
        return step.classical(turn = "settling", reason = "CI rerun already reserved", action = "reobserve_turn")
    if result.outcome == "stale_or_held":
        return step.wait(turn = "settling", reason = "CI rerun deferred after the pull changed or was held")
    if result.outcome == "forge_unavailable":
        return step.wait(turn = "settling", reason = "CI rerun deferred: could not verify the live pull")
    if result.sent == result.runs:
        return step.wait(turn = "settling", reason = "reran transient CI failure at head")
    return step.wait(turn = "settling", reason = "requested CI rerun at head; forge confirmed %d of %d runs" % (result.sent, result.runs))


def execute_follow_up(item, policy):
    f = item.execution
    restack = "rebase" in f.needs
    if f.admitted and not f.restack_unavailable and (restack or (f.automatic and "conflict" in f.needs)):
        return step.classical(turn = "mender", reason = f.reason, action = "start_restack")
    if restack:
        return step.wait(turn = "mender", reason = "rebase request is stale, deferred, or already handled")
    return step.dispatch(turn = "mender", reason = f.reason, action = "start_follow_up", visible_hold = policy.visible_follow_up_hold)


def follow_up_result(item, policy):
    f = item.execution
    if f.pull == None:
        if not f.abandoned:
            return step.wait(turn = "running", reason = f.forge_error)
        return step.done(turn = "failed", reason = f.summary, action = "close_follow_up")
    moved = f.pull.head_sha != f.head_sha
    if f.pull.state == "open" and not f.pull.merged and moved:
        reason = "#%d moved on the forge; %s" % (f.pr, f.summary) if f.abandoned else f.summary
        return step.done(turn = "updated", reason = reason, action = "close_follow_up")
    if f.abandoned:
        return step.done(turn = "failed", reason = f.summary, action = "close_follow_up")
    if f.outcome == "no_fix" and not moved:
        return step.done(turn = "no_change", reason = f.summary, action = "close_follow_up")
    if f.pull.state != "open" or f.pull.merged:
        reason = "#%d is %s" % (f.pr, "merged" if f.pull.merged else f.pull.state)
    else:
        reason = "reported a push, but #%d is still at %s" % (f.pr, f.head_sha[:10])
    return step.done(turn = "failed", reason = reason, action = "close_follow_up")


def burnin(item, policy):
    merged = _merged_pr(item)
    if merged.changed_seconds_ago < policy.burnin_seconds:
        return step.wait(
            turn = "burnin",
            reason = "repaired by #%d; the span closes when burn-in passes on trunk" % merged.number,
        )
    days = int(merged.changed_seconds_ago // 86400)
    return step.escalate(
        "#%d merged %dd ago and the span is still open: the repair did not hold, or burn-in is not running" % (merged.number, days),
    )

# The watch consumes handoffs only after checking the captured observations and
# the live forge/activation fences. A graph evaluation itself never runs them.
_Step = storm.provider("dict")
mend_turn = storm.rule(
    name = "mend_turn",
    entry = "scope",
    entries = ["scope", "after_ci_rerun", "execute_follow_up", "follow_up_result"],
    arguments = [storm.provider(record = p) for p in [MendObservation, MendPolicy]],
    graph = {
        "scope": storm.node(scope, _Step, next = ["open"], handoffs = {"observe_repairs": "observe_repairs"}),
        "open": storm.node(open, _Step, next = ["rebase", "review", "burnin", "mender"]),
        "rebase": storm.node(rebase, _Step, handoffs = {"offer_follow_up": "offer_follow_up"}),
        "review": storm.node(review, _Step, next = ["follow_up", "rebase", "ci_triage"]),
        "burnin": storm.node(burnin, _Step),
        "mender": storm.node(mender, _Step, handoffs = {"offer_repair": "offer_repair"}),
        "follow_up": storm.node(follow_up, _Step, handoffs = {"offer_follow_up": "offer_follow_up"}),
        "ci_triage": storm.node(ci_triage, _Step, handoffs = {"inspect_ci": "inspect_ci", "rerun_ci": "rerun_ci"}),
        "after_ci_rerun": storm.node(after_ci_rerun, _Step, handoffs = {"reobserve_turn": "reobserve_turn"}),
        "execute_follow_up": storm.node(execute_follow_up, _Step, handoffs = {
            "start_follow_up": "start_follow_up",
            "start_restack": "start_restack",
        }),
        "follow_up_result": storm.node(follow_up_result, _Step, handoffs = {"close_follow_up": "close_follow_up"}),
        "observe_repairs": storm.effect("mend_observe_repairs"),
        "offer_repair": storm.effect("mend_offer_repair"),
        "offer_follow_up": storm.effect("mend_offer_follow_up"),
        "inspect_ci": storm.effect("mend_inspect_ci"),
        "rerun_ci": storm.effect("mend_rerun_ci"),
        "reobserve_turn": storm.effect("mend_reobserve_turn"),
        "start_follow_up": storm.effect("mend_start_follow_up"),
        "start_restack": storm.effect("mend_start_restack"),
        "close_follow_up": storm.effect("mend_close_follow_up"),
    },
    decision = True,
)
