# What a prime can ask Firestorm to do, declared once. Evaluated after the prelude by
# firestorm.bundles.actions: the pi tool's schema, the check a command passes before it is queued, and
# what carrying it out does are all read from here.
#
# An implementation acts only through the harness bindings on ctx: each call is carried out by the host,
# in order, after the implementation returns. Limits the host also enforces elsewhere come from it
# (_host_limits), so they are written once.

_LIMITS = _host_limits()

# The host's bindings, by group. A binding the host does not offer is not on ctx.
_BINDINGS = {
    "tasks": ["spawn", "stop"],
    "search": ["scout"],
    "pulls": ["open", "register", "edit", "close", "rebase", "review", "dismiss_review", "rerun_ci"],
    "branches": ["create", "adopt", "refresh"],
    "incidents": ["record", "investigate"],
    "topics": ["negative_finding"],
    "ledgers": ["track", "untrack"],
    "goal": ["grade", "steer", "queue_item", "finish"],
    "job": ["set_title"],
    "minions": ["attach", "invoke"],
    "primes": ["spawn", "stop"],
    "storms": ["message", "subgoals", "create", "pause", "resume", "stop", "archive", "start_conversation", "close_conversation", "retire_legacy_helper", "answer_consultation"],
    "plans": ["discard"],
}

def _binding(name):
    def call(**kwargs):
        return _host_binding(name, kwargs)

    return call

def harness():
    return struct(**{
        group: struct(**{verb: _binding(group + "." + verb) for verb in verbs})
        for group, verbs in _BINDINGS.items()
    })

# -- argument shapes -------------------------------------------------------------------------------

_NONBLANK = "(?s).*\\S.*"
_ITEM = "[a-z0-9][a-z0-9-]{0,80}"
_LEDGER_NAME = "[A-Za-z0-9_-]{1,64}"

def _line(doc, mandatory = True):
    return attr.string(mandatory = mandatory, doc = doc, pattern = "[^\n]{1,200}", kind = "line")

def _text(doc, mandatory = True):
    return attr.string(mandatory = mandatory, doc = doc, pattern = _NONBLANK, max_len = 60000, kind = "text")

def _branch(doc, mandatory = True):
    return attr.string(mandatory = mandatory, doc = doc, pattern = _LIMITS["BRANCH"], kind = "branch")

def _number(doc, mandatory = True):
    return attr.int(mandatory = mandatory, doc = doc, min = 1, kind = "number")

def _slug(doc, mandatory = True):
    return attr.string(mandatory = mandatory, doc = doc, pattern = "[a-z0-9][a-z0-9-]{1,39}", kind = "slug")

def _repair_path(doc, mandatory = True):
    return attr.string(mandatory = mandatory, doc = doc, pattern = "[A-Za-z0-9_.-][A-Za-z0-9_./-]{0,199}")

def _job(doc):
    return attr.string(mandatory = True, doc = doc, pattern = "[a-z][a-z0-9_-]{0,63}", kind = "job")

def _goal(doc):
    return attr.string(mandatory = True, doc = doc, pattern = _NONBLANK, max_len = _LIMITS["MAX_GOAL"], kind = "goal")

def _minion(doc):
    return attr.string(mandatory = True, doc = doc, pattern = "[a-z0-9][a-z0-9_-]{0,63}", kind = "minion")

# -- the actions -----------------------------------------------------------------------------------

def _scout_impl(ctx, **args):
    ctx.search.scout(**args)

def _spawn_task_impl(ctx, **args):
    ctx.tasks.spawn(**args)

def _stop_task_impl(ctx, **args):
    ctx.tasks.stop(**args)

def _spawn_supervisor_impl(ctx, **args):
    ctx.primes.spawn(**args)

def _stop_supervisor_impl(ctx, **args):
    ctx.primes.stop(**args)

def _create_branch_impl(ctx, **args):
    ctx.branches.create(**args)

def _adopt_branch_impl(ctx, **args):
    ctx.branches.adopt(**args)

def _refresh_trusted_ref_impl(ctx, **args):
    ctx.branches.refresh(**args)

def _record_external_incident_impl(ctx, **args):
    ctx.incidents.record(**args)

def _record_negative_finding_impl(ctx, **args):
    ctx.topics.negative_finding(**args)

def _open_pull_impl(ctx, **args):
    ctx.pulls.open(**args)

def _register_pr_impl(ctx, **args):
    ctx.pulls.register(**args)

def _edit_pull_impl(ctx, **args):
    ctx.pulls.edit(**args)

def _close_pull_impl(ctx, **args):
    ctx.pulls.close(**args)

def _rebase_pull_impl(ctx, **args):
    ctx.pulls.rebase(**args)

def _rerun_ci_impl(ctx, **args):
    ctx.pulls.rerun_ci(**args)

def _request_review_impl(ctx, **args):
    ctx.pulls.review(**args)

def _dismiss_review_impl(ctx, **args):
    ctx.pulls.dismiss_review(**args)

def _track_ledger_impl(ctx, **args):
    ctx.ledgers.track(**args)

def _untrack_ledger_impl(ctx, **args):
    ctx.ledgers.untrack(**args)

def _exempt_ledger_rows_impl(ctx, **args):
    ctx.ledgers.untrack(exempt = True, **args)

def _steer_goal_impl(ctx, **args):
    ctx.goal.steer(**args)

def _queue_plan_item_impl(ctx, **args):
    ctx.goal.queue_item(**args)

def _set_title_impl(ctx, **args):
    ctx.job.set_title(**args)

def _grade_turn_impl(ctx, **args):
    ctx.goal.grade(**args)

def _attach_minion_impl(ctx, **args):
    ctx.minions.attach(**args)

def _invoke_minion_impl(ctx, **args):
    ctx.minions.invoke(**args)

def _finish_impl(ctx, **args):
    ctx.goal.finish(**args)

def _send_storm_message_impl(ctx, **args):
    ctx.storms.message(**args)

def _steer_subgoals_impl(ctx, **args):
    ctx.storms.subgoals(**args)

def _discard_plan_items_impl(ctx, **args):
    ctx.plans.discard(**args)

def _create_storm_impl(ctx, **args):
    ctx.storms.create(**args)

def _pause_storm_impl(ctx, **args):
    ctx.storms.pause(**args)

def _resume_storm_impl(ctx, **args):
    ctx.storms.resume(**args)

def _cancel_storm_impl(ctx, **args):
    ctx.storms.stop(**args)

def _archive_storm_impl(ctx, **args):
    ctx.storms.archive(**args)

def _start_conversation_impl(ctx, **args):
    ctx.storms.start_conversation(**args)

def _close_conversation_impl(ctx, **args):
    ctx.storms.close_conversation(**args)

def _retire_legacy_helper_impl(ctx, **args):
    ctx.storms.retire_legacy_helper(**args)

def _answer_consultation_impl(ctx, **args):
    ctx.storms.answer_consultation(**args)

PRIME_ACTIONS = [
    _runtime_action("set_title", _set_title_impl, doc = "give your own conversation or storm a short display title unless the director pinned it; does not change the task or goal", args = {
        "title": attr.string(mandatory = True, pattern = _NONBLANK, max_len = _LIMITS["MAX_JOB_TITLE"], doc = "short, descriptive title"),
    }),
    _runtime_action("scout", _scout_impl, doc = "ask a bounded read-only scout a focused codebase question; the answer wakes this prime. One search at a time, no implementer assignment", args = {
        "question": attr.string(
            mandatory = True,
            pattern = _NONBLANK,
            max_len = _LIMITS["MAX_SCOUT_QUESTION"],
            strip = True,
            doc = "one line, at most %d characters" % _LIMITS["MAX_SCOUT_QUESTION"],
        ),
        "paths": attr.string_list(doc = "up to %d repository-relative file or directory hints" % _LIMITS["MAX_SCOUT_PATHS"], max_len = _LIMITS["MAX_SCOUT_PATHS"], pattern = ".{1,300}"),
        "item": attr.string(doc = "optional related plan item slug", pattern = _ITEM, kind = "item"),
    }),
    _runtime_action("spawn_task", _spawn_task_impl, doc = "an implementer cuts a branch from base, does its part of your goal and opens one pull request into base, or with pr, finishes that open pull request into base instead; it is given your goal and the repository's rules, so brief names only the plan item, the files or classes and the ledger rows it moves", args = {
        "title": _line("one line"),
        "brief": attr.string(
            mandatory = True,
            pattern = _NONBLANK,
            max_len = _LIMITS["MAX_BRIEF"],
            kind = "brief",
            doc = "at most %d characters: the plan item, the files or classes and the ledger rows this task moves; its implementer is given your goal and the repository's rules itself" % _LIMITS["MAX_BRIEF"],
        ),
        "base": _branch("the branch to start from and to open the pull request into"),
        "pr": _number("an open pull request to take over", mandatory = False),
        "item": attr.string(doc = "worklist item id this slice covers", pattern = _ITEM, kind = "item"),
        "rows": attr.string_list(
            doc = "acceptance or ledger row labels this slice covers",
            max_len = 64,
            pattern = "[^\\s\",]{1,200}",
            kind = "rows",
        ),
        "incident_key": _slug("same stable incident key, when the finisher owns that repair", mandatory = False),
        "repair_path": _repair_path("same repository-relative incident repair path", mandatory = False),
        "allow_new_tests": attr.bool(doc = "permit new regression or unit tests when this task requires them"),
    }),
    _runtime_action("spawn_supervisor", _spawn_supervisor_impl, aliases = ["spawn_prime"], doc = "the director's apex session only: a prime under you, with its own goal; it reads your plan and your checkout", args = {
        "name": _slug("a short lowercase slug; its job is sv-<name>"),
        "title": _line("one line"),
        "goal": _goal("its whole goal, as you were given yours"),
        "readable": attr.string_list(
            doc = "absolute paths outside the repository it may read; yours by default",
            max_len = 16,
            pattern = "(/.*|~(/.*)?)",
            kind = "paths",
        ),
    }),
    _runtime_action("stop_supervisor", _stop_supervisor_impl, aliases = ["stop_prime"], doc = "the director's apex session only: stop a prime you started, freeing its token", args = {
        "name": _slug("its job's name, sv-<name> without the sv-"),
        "reason": _line("why"),
    }),
    _runtime_action("stop_task", _stop_task_impl, doc = "stop a task, freeing its token; a task whose pull request is open and worked is closed with close_pull instead", args = {
        "task": _number("the task number"),
        "reason": _line("why"),
    }),
    _runtime_action("create_branch", _create_branch_impl, doc = "a branch under arrdem/ from the forge's head of start (trunk by default); pull requests into your branches merge when a reviewer approves their head and CI is green", args = {
        "branch": _branch("the new branch, under arrdem/"),
        "start": _branch("the branch to start it from; trunk by default", mandatory = False),
    }),
    _runtime_action("adopt_branch", _adopt_branch_impl, doc = "an existing branch under arrdem/ becomes yours", args = {
        "branch": _branch("the existing branch"),
    }),
    _runtime_action("refresh_trusted_ref", _refresh_trusted_ref_impl, doc = "rebase your owned working branch onto the current trusted ref. Firestorm pins both heads, replays outstanding working commits and lease-checks publication. The existing integration PR keeps its review and CI workflow at the new head", args = {
        "branch": _branch("your working branch that should contain the trusted ref"),
    }),
    _runtime_action("record_external_incident", _record_external_incident_impl, doc = "record a repeatable external failure and its repair target. Reuse the same key across runs and heads. Supply repair_base only when your storm is authorized to assign the repair on its owned branch", args = {
        "incident_key": _slug("stable cause key, independent of run or head"),
        "repair_repo": attr.string(mandatory = True, doc = "repository that owns the repair", pattern = "[A-Za-z0-9_.-]{1,60}/[A-Za-z0-9_.-]{1,60}"),
        "repair_path": _repair_path("repository-relative repair path"),
        "summary": _line("repeatable failure and the repair needed"),
        "pr": _number("pull request where the failure was seen"),
        "run": _number("latest evidence run number"),
        "head_sha": attr.string(mandatory = True, doc = "full head commit of that run", pattern = "[0-9a-f]{40}([0-9a-f]{24})?"),
        "repair_base": _branch("owned branch authorized to take the repair", mandatory = False),
        "finisher_task": _number("existing live task on this PR that handles the same repair", mandatory = False),
    }),
    _runtime_action("record_negative_finding", _record_negative_finding_impl, doc = "share a verified dead end as passive context for sibling primes in your project. This does not wake or assign work to anyone", args = {
        "key": attr.string(mandatory = True, doc = "stable lowercase key for the finding; reuse it when retrying", pattern = _ITEM),
        "summary": attr.string(mandatory = True, doc = "what did not work and the evidence, without secrets", pattern = _NONBLANK, max_len = 240),
    }),
    _runtime_action("open_pull", _open_pull_impl, doc = "open a pull request from a branch you made", args = {
        "head": _branch("the branch with the changes"),
        "base": _branch("the branch to open it into"),
        "title": _line("one line"),
        "body": _text("the pull request description"),
    }),
    _runtime_action("register_pr", _register_pr_impl, doc = "register an open PR you published (including via fj/API) from a branch Firestorm assigned to this job", args = {
        "pr": _number("the pull request to register"),
    }),
    _runtime_action("edit_pull", _edit_pull_impl, doc = "change the title, the body or both of a pull request you opened", args = {
        "pr": _number("the pull request to edit"),
        "title": _line("one line", mandatory = False),
        "body": _text("the pull request description", mandatory = False),
    }),
    _runtime_action("close_pull", _close_pull_impl, doc = "close an obsolete open pull request in this repository, including into trunk; direct closure requires job ownership (or Apex) and the same forge login, otherwise pass an answered consultation that authorizes closure; the branch stays", args = {
        "pr": _number("the pull request to close"),
        "reason": _line("why"),
        "consultation_id": _line("a consultation for this job that names the PR and selects the exact option id 'close-pr-N', label 'Close PR #N', who_acts 'agent', consequence 'Authorize immediate closure. The branch and commits stay on Forgejo.' without a note; substitute the PR number for N. Director required for other authors, director or Apex for the same login", mandatory = False),
    }),
    _runtime_action("rebase_pull", _rebase_pull_impl, doc = "rebase an assigned pull request via the job's rebase workflow", args = {
        "pr": _number("an assigned pull request to rebase"),
    }),
    _runtime_action("rerun_ci", _rerun_ci_impl, doc = "rerun failed Forgejo Actions runs once at the unchanged head of an open pull request into your working branch, after a mender confirms an external infrastructure or fetch transient", args = {
        "pr": _number("the pull request with the failed run"),
        "reason": _line("evidence that the failure was transient and outside the pull request's changes"),
    }),
    _runtime_action("request_review", _request_review_impl, doc = "give the review watch a reason for exceptional prioritization or evidence it cannot infer from the pull request", args = {
        "pr": _number("the pull request to review"),
        "note": _text("your account for the reviewer, who checks it: what the change is for and what evidence exists. Never ask for a verdict", mandatory = False),
    }),
    _runtime_action("dismiss_review", _dismiss_review_impl, doc = "dismiss change requests on a pull request into one of this prime's own working branches; for P0, ask the director for permission and pass the answered consultation ID", args = {
        "pr": _number("the pull request being reviewed"),
        "reason": _line("why the review should be dismissed"),
        "review_id": _number("dismiss only this review; omit to dismiss all active change requests", mandatory = False),
        "consultation_id": _line("the director-answered consultation authorizing dismissal of a P0 review", mandatory = False),
    }),
    _runtime_action("track_ledger", _track_ledger_impl, doc = "track a ledger your goal burns down, on one of your branches (or the trusted ref, for comparison): Firestorm measures it now, as its baseline, and again whenever that ref moves, and tells you each change with the commits it is credited to; never track one outside your goal, or one expected to grow", args = {
        "ref": _branch("the branch the ledger is tracked on"),
        "ledger": attr.object(
            mandatory = True,
            check = "ledger",
            kind = "ledger",
            doc = "{name, path, format: text|json|toml, reader: sinbin|lines|table|entries|custom, options?, done?, source?}: a list of rows your goal burns down to zero; a custom reader is Starlark defining rows(content) that returns one key per row",
        ),
        "reason": _line("why"),
    }),
    _runtime_action("untrack_ledger", _untrack_ledger_impl, doc = "stop tracking a ledger", args = {
        "ref": _branch("the branch the ledger is tracked on"),
        "name": attr.string(mandatory = True, doc = "the ledger's name", pattern = _LEDGER_NAME, kind = "ledger_name"),
        "reason": _line("why"),
    }),
    _runtime_action("exempt_ledger_rows", _exempt_ledger_rows_impl, doc = "record owner-authorized residual row exemptions for a tracked ledger; requires an owner-answered consultation_id for this job", args = {
        "ref": _branch("the working branch the ledger is tracked on"),
        "name": attr.string(mandatory = True, doc = "the ledger's name", pattern = _LEDGER_NAME, kind = "ledger_name"),
        "rows": attr.string_list(
            mandatory = True,
            min_len = 1,
            max_len = 64,
            pattern = "[^\\s\",]{1,200}",
            kind = "rows",
            doc = "the ledger rows authorized for exemption",
        ),
        "consultation_id": _line("the owner-answered consultation authorizing these exemptions"),
        "reason": _line("why these rows are exempt"),
    }),
    _runtime_action("steer_goal", _steer_goal_impl, doc = "the director's apex session only: restate another prime's goal, which starts it again on a fresh session (never your own)", args = {
        "job": _job("the other prime's storm ID"),
        "goal": _goal("the other prime's restated goal"),
        "reason": _line("why"),
    }),
    _runtime_action("queue_plan_item", _queue_plan_item_impl, doc = "the director's apex session only: queue an item on another prime's plan", args = {
        "job": _job("the other prime's storm ID"),
        "item": attr.string(mandatory = True, doc = "the plan item's slug", pattern = _ITEM, kind = "item"),
        "done": _text("what makes the item done"),
        "depends": attr.string_list(doc = "items it waits on", max_len = 16, pattern = _ITEM, kind = "items"),
        "rows": attr.string_list(
            doc = "the burndown rows it advances, from that plan's list",
            max_len = 16,
            pattern = "[^\\s\",]{1,200}",
            kind = "rows",
        ),
        "supersedes": attr.string_list(
            doc = "open items on that plan it absorbs: each is discarded, superseded by it",
            max_len = 16,
            pattern = _ITEM,
            kind = "items",
        ),
        "note": _text("the item's note", mandatory = False),
    }),
    _runtime_action("send_storm_message", _send_storm_message_impl, doc = "the director's apex session only: message a storm in any project by its ID, or address a conversation", args = {
        "job": _job("the other storm or conversation ID"),
        "message": _text("what to tell it"),
        "session_id": _line("target session ID when messaging a specific runner directly", mandatory = False),
        "message_id": attr.string(doc = "stable mailbox idempotency key (host-generated when omitted)", pattern = "[^\n]{1,128}", kind = "line"),
        "correlation_id": _line("causal sequence ID (inherited from parent when omitted)", mandatory = False),
        "parent_msg_id": _line("message this actor is replying to or continuing", mandatory = False),
        "kind": attr.string(values = ["request", "notice", "reply", "escalation"], doc = "directed message kind"),
        "ttl_seconds": _number("seconds to wait for acknowledgement before dead-lettering (default 3600)", mandatory = False),
    }),
    _runtime_action("start_conversation", _start_conversation_impl, doc = "the director's apex session only: start a conversation, delegate a bounded helper, or start a prime storm", args = {
        "mode": attr.string(mandatory = True, values = _LIMITS["START_CONVERSATION_MODES"], kind = "mode", doc = "conversation or storm mode; use investigate for read-only helpers (summit is director-started only)"),
        "task": _goal("opening task or prompt for the conversation/storm"),
        "bounded": attr.bool(doc = "only for implementer or investigate conversations, not for prime storms; a bounded helper calls finish and retires once safely idle"),
        "project": _line("repository owner/name, defaulting to this session's project", mandatory = False),
        "model": _line("optional provider/model override for the conversation", mandatory = False),
        "readable": attr.string_list(doc = "additional readable host paths", max_len = 16, pattern = "(/.*|~(/.*)?)", kind = "paths"),
    }),
    _runtime_action("close_conversation", _close_conversation_impl, doc = "the director's apex session only: close an idle conversation you started", args = {
        "job": _job("the child conversation ID"),
        "session_id": _line("an optional runner session ID in this conversation", mandatory = False),
        "force": attr.bool(doc = "close even if the conversation is busy"),
    }),
    _runtime_action("retire_legacy_helper", _retire_legacy_helper_impl, doc = "the starting Apex only: dry-run one legacy helper, or retire it with independently verified completion evidence and the reviewed head and event; retain its workspace", args = {
        "job": _job("one selected legacy conversation ID"),
        "expected_head": _line("current head ID from the reviewed dry-run", mandatory = False),
        "expected_event": _number("transcript event cursor from the reviewed dry-run", mandatory = False),
        "evidence": attr.string(doc = "independently verified completion evidence with references; confirm transcript, forge and workspace review", pattern = _NONBLANK, max_len = 4000, kind = "text"),
    }),
    _runtime_action("answer_consultation", _answer_consultation_impl, doc = "the director's apex session only: answer or dismiss an open consultation on another storm or conversation", args = {
        "job": _job("the storm or conversation owning the consultation"),
        "consultation_id": _line("the consultation ID to answer or ignore"),
        "expected_revision": _number("the observed consultation revision"),
        "option_id": _line("selected structured option ID", mandatory = False),
        "message": _text("reply or dismissal note for the asking session", mandatory = False),
        "ignore": attr.bool(doc = "dismiss the question without choosing an option"),
    }),
    _runtime_action("steer_subgoals", _steer_subgoals_impl, doc = "the director's apex session only: restate another storm's numbered subgoals without restarting it: replace them, add one or remove one by its number", args = {
        "job": _job("the other storm ID"),
        "subgoals": attr.string_list(doc = "the whole new list", max_len = 16, pattern = _NONBLANK, kind = "subgoals"),
        "add": _line("a subgoal to add at the end", mandatory = False),
        "remove": _number("the number of a subgoal to remove", mandatory = False),
    }),
    _runtime_action("discard_plan_items", _discard_plan_items_impl, doc = "the director's apex session only: drop obsolete or absorbed items from another storm's plan", args = {
        "job": _job("the other storm ID"),
        "items": attr.string_list(
            mandatory = True,
            min_len = 1,
            max_len = 16,
            pattern = _ITEM,
            kind = "items",
            doc = "the plan items to discard",
        ),
        "reason": _line("why they are dropped"),
        "superseded_by": attr.string(doc = "the item that absorbed them", pattern = _ITEM, kind = "item"),
    }),
    _runtime_action("pause_storm", _pause_storm_impl, doc = "the director's apex session only: pause another storm: it admits no new work and wakes no prime; what is running finishes its turn", args = {
        "job": _job("the other storm ID"),
        "reason": _line("why", mandatory = False),
    }),
    _runtime_action("resume_storm", _resume_storm_impl, doc = "the director's apex session only: resume a paused, stopped or done storm", args = {
        "job": _job("the other storm ID"),
    }),
    _runtime_action("cancel_storm", _cancel_storm_impl, doc = "the director's apex session only: stop another storm: every agent it runs is stopped, its rebases cancelled and its pull requests' holds released", args = {
        "job": _job("the other storm ID"),
        "reason": _line("why"),
    }),
    _runtime_action("archive_storm", _archive_storm_impl, doc = "the director's apex session only: archive another storm that runs nothing: its checkouts go, its ledgers and history stay", args = {
        "job": _job("the other storm ID"),
        "reason": _line("why", mandatory = False),
    }),
    _runtime_action("create_storm", _create_storm_impl, doc = "the director's apex session only: start a new independent storm, sv-<name>, from a repo-scoped or global prime template, with its own goal and subgoals", args = {
        "name": _slug("a short lowercase slug; the storm is sv-<name>"),
        "title": _line("one line"),
        "goal": _goal("its whole goal"),
        "project": attr.string(doc = "target project owner/repo; defaults to this session's project", pattern = "[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+", kind = "project"),
        "subgoals": attr.string_list(doc = "its first numbered subgoals", max_len = 16, pattern = _NONBLANK, kind = "subgoals"),
        "template": attr.string(doc = "the prime template to invoke (repo-scoped or global)", pattern = "[a-z0-9][a-z0-9-]{0,63}", kind = "template"),
    }),
    _runtime_action("grade_turn", _grade_turn_impl, doc = "close every turn, including direct messages from the director, by recording this turn’s outcome and the in-scope ledgers and plan items you are driving now", args = {
        "grade": attr.string(mandatory = True, values = _LIMITS["GRADES"], kind = "grade", doc = "this turn’s outcome after your actions"),
        "summary": attr.string(
            mandatory = True,
            pattern = "[^\n]{1,240}",
            strip = True,
            kind = "summary",
            doc = "one line, at most 240 characters, of what moved or what you are waiting on",
        ),
        "focus_ledgers": attr.string_list(
            min_len = 1,
            max_len = _LIMITS["MAX_FOCUS_LEDGERS"],
            pattern = _LEDGER_NAME,
            kind = "focus_ledgers",
            doc = "1-%d tracked ledger names you are driving now" % _LIMITS["MAX_FOCUS_LEDGERS"],
        ),
        "focus_items": attr.string_list(
            min_len = 1,
            max_len = _LIMITS["MAX_FOCUS_ITEMS"],
            pattern = _ITEM,
            kind = "focus_items",
            doc = "1-%d plan item slugs you are driving now" % _LIMITS["MAX_FOCUS_ITEMS"],
        ),
    }),
    _runtime_action("attach_minion", _attach_minion_impl, doc = "bring a minion from firestorm_look minions online for your job, keeping this session", args = {
        "minion": _minion("a minion's name from firestorm_look minions: mend, rebase, review, or an applied bundle's minion target"),
    }),
    _runtime_action("invoke_minion", _invoke_minion_impl, doc = "invoke an attached minion on one item: mend {title, brief, base, pr?, allow_new_tests?} is spawn_task, rebase {pr} is rebase_pull, review {pr, note?} is request_review", args = {
        "minion": _minion("an attached minion's name"),
        "pr": _number("its item's pull request", mandatory = False),
        "title": _line("mend: one line", mandatory = False),
        "brief": attr.string(
            pattern = _NONBLANK,
            max_len = _LIMITS["MAX_BRIEF"],
            kind = "brief",
            doc = "mend: at most %d characters, as for spawn_task" % _LIMITS["MAX_BRIEF"],
        ),
        "base": _branch("mend: the branch to start from", mandatory = False),
        "allow_new_tests": attr.bool(doc = "mend: permit new regression or unit tests when this task requires them"),
        "note": _text("review: your account for the reviewer", mandatory = False),
    }),
    _runtime_action("finish", _finish_impl, doc = "complete a prime goal, a bounded Apex assignment, or your own implementer conversation after the turn settles", args = {
        "summary": _text("what you achieved and what is left, for whoever you answer to"),
    }),
]

# A job's own library follows this file and defines CUSTOM, its own actions over the same bindings (the
# host defines it empty when there is none).
def _all():
    return PRIME_ACTIONS + CUSTOM

def manifest():
    return action_manifest(_all())

def run_action(name, args):
    for a in _all():
        if a["name"] == name:
            return a["implementation"](harness(), **args)
    fail("no action %s" % name)
