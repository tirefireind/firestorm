"""Decide when to refresh a task branch and what to do with that attempt."""

load("@firestorm//defs:review_turn.star", "verdicts_at_head")

Topic = storm.record(
    phase = "scope",
    job = "", catch_up_jobs = [], enabled = True, dry_run = False, minions = [], automatic = None,
    repo = "", login = "", trusted_ref = "", branch_prefix = "", protected = [],
    tasks = [], branch_task_span = None,
    pr = 0, state = "", merged = False, wip = False, author = "", labels = [], mergeable = False,
    head_repo = "", head_ref = "", head_sha = "", base_repo = "", base_ref = "", base_sha = "", merge_base = None,
    branch_users = [], owner = None, held = False, pending = False, rebase_state = None, base_rewritten = False,
    workers = [], reviews = [], checks = [], effect = None, selected_verdicts = None,
)

def _follow(reason):
    return step.done(turn = "director", action = "follow", reason = reason)

def _scope_reason(topic):
    if topic.job not in topic.catch_up_jobs or not topic.enabled or topic.dry_run or not topic.automatic:
        return "This invocation has not opted into automatic topic catch-up"
    if "mend" not in topic.minions or "rebase" not in topic.minions:
        return "The prime has no attached mend and rebase minions"
    if topic.state != "open" or topic.merged or topic.wip or topic.labels:
        return "Keep non-open, draft or labelled pulls unchanged"
    if topic.head_repo != topic.repo or topic.base_repo != topic.repo or topic.author != topic.login:
        return "Not a same-repository topic by the task author"
    if topic.base_ref != topic.trusted_ref or not topic.head_ref.startswith(topic.branch_prefix) or topic.head_ref in topic.protected:
        return "Not a task branch into the trusted base"
    assigned = [task for task in topic.tasks if task.pr == topic.pr and task.state == "open"]
    branch = [task for task in topic.tasks if task.span == topic.branch_task_span and task.state == "open"]
    if not any([task.pr == topic.pr and task.state == "no_change" for task in topic.tasks]):
        task = assigned[-1] if assigned else branch[0] if branch else None
        if task == None:
            return "No open task or no-change task for this pull"
        if task.base != topic.base_ref and not (topic.base_ref in topic.protected and task.base.startswith(topic.branch_prefix)):
            return "The open task targets a different base"
    if not topic.mergeable or not topic.merge_base or topic.merge_base in [topic.head_sha, topic.base_sha]:
        return "No clean topic behind its base to refresh"
    return None

def assess(topic):
    if topic.phase == "result":
        if topic.effect.outcome == "rebased":
            return step.done(turn = "reviewer", action = "next_sweep", reason = "Observe the new topic head; require fresh CI and review")
        return _follow("Catch-up ended: " + topic.effect.outcome)

    reason = _scope_reason(topic)
    if reason != None:
        return _follow(reason)
    if topic.phase == "scope":
        return step.classical(turn = "author", action = "observe", reason = "Read ownership, ancestry, reviews and checks at the topic snapshot")

    owner = topic.owner
    if owner == None or owner.job != topic.job or owner.state != "open" or owner.head != topic.head_ref or owner.base != topic.base_ref:
        return _follow("The prime does not own the observed pull refs")
    if topic.held or topic.pending or topic.branch_users or topic.rebase_state == "contained" or topic.base_rewritten:
        return _follow("Defer to the hold, shared branch, or restack lane")
    if any([worker.pr == topic.pr or worker.branch == topic.head_ref for worker in topic.workers]):
        return _follow("There is already a worker on the topic")
    latest = verdicts_at_head(topic.reviews, topic.head_sha, [], topic.author)
    states = [verdict.state for verdict in latest.values()]
    if "APPROVED" not in states or "REQUEST_CHANGES" in states:
        return step.wait(turn = "reviewer", action = "follow", reason = "Waiting for independent approval at the topic head")
    if topic.selected_verdicts != None:
        selected = [verdict.state for verdict in topic.selected_verdicts]
        if "APPROVED" not in selected or "REQUEST_CHANGES" in selected:
            return step.wait(turn = "reviewer", action = "follow", reason = "The bound review selector did not select an approval")
    if not any([check.status in ["failure", "error"] for check in topic.checks
                if check.context != "ci/forgiven" and not check.context.startswith("firestorm/")]):
        return _follow("Keep green or pending heads unchanged")
    if topic.phase == "publication":
        return step.classical(turn = "author", action = "publish", reason = "Fresh reviews and checks still warrant the prepared topic replay")
    return step.classical(turn = "author", action = "rebase", reason = "Retry failing checks on the newer base")

# Keep the phased host protocol and its single Topic input. The host feeds each
# phase back in after the corresponding observation or leased Git operation.
catch_up_v2 = storm.rule(
    name = "catch_up_v2",
    entry = "assess",
    arguments = [storm.provider(record = Topic)],
    graph = {"assess": storm.node(assess, storm.provider("dict"))},
    decision = True,
)
