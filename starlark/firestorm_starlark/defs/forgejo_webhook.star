"""Route signed Forgejo events to a review watch; the watch verifies live PR state."""

_EVENTS = ["pull_request", "pull_request_review", "pull_request_comment", "issue_comment", "status", "action_run_job", "workflow_run", "check_run", "push"]
_STATES = ["blocked", "cancelled", "failure", "running", "skipped", "success", "waiting"]


def _map(value):
    return value if type(value) == "dict" else {}


def _event_name(event):
    # Forgejo 17.0.3's HookEventType.Event() maps internal review types onto
    # the approved / rejected wire names, but retains each Actions outcome.
    if event in ["pull_request_approved", "pull_request_rejected"] or event.startswith("pull_request_review_"):
        return "pull_request_review"
    if event in ["action_run_failure", "action_run_success"] or event in ["workflow_run_" + state for state in _STATES]:
        return "workflow_run"
    if event in ["workflow_job_" + state for state in _STATES]:
        return "action_run_job"
    return event


def _pr(event, payload, run):
    candidates = [_map(payload.get("pull_request")).get("number")]
    if event.startswith("pull_request"):
        candidates.append(payload.get("number"))
    issue = _map(payload.get("issue"))
    if type(issue.get("pull_request")) == "dict":
        candidates.append(issue.get("number"))
    checks = _map(payload.get(event)).get("pull_requests")
    if type(checks) == "list":
        candidates.extend([_map(pull).get("number") for pull in checks])
    ref = run.get("prettyref")
    # PrettyRef renders PR head refs as #<number>. Pushes can have that branch name.
    if run.get("event") == "pull_request" and type(ref) == "string" and ref.startswith("#"):
        number = ref[1:]
        if number and len(number) <= 19 and not [c for c in number.elems() if c not in "0123456789"]:
            candidates.append(int(number))
    numbers = {n: True for n in candidates if type(n) == "int" and n > 0 and n < 9223372036854775808}
    return list(numbers)[0] if len(numbers) == 1 else None


def _wake_kind(wire, event, payload, run):
    if event == "pull_request" and payload.get("action") == "closed":
        return "merged" if _map(payload.get("pull_request")).get("merged") == True else "closed"
    if event == "pull_request_review" and (
        wire in ["pull_request_rejected", "pull_request_review_rejected"] or
        _map(payload.get("review")).get("type") in ["pull_request_review_rejected", "REQUEST_CHANGES"]
    ):
        return "changes_requested"
    if event == "status" and payload.get("state", payload.get("status")) in ["failure", "error"]:
        return "ci_failure"
    if event in ["action_run_job", "workflow_run", "check_run"]:
        result = _map(payload.get("job")) if event == "action_run_job" else run
        if not result:
            result = _map(payload.get(event))
        if wire.endswith("_failure") or result.get("conclusion", result.get("status")) in ["failure", "error"]:
            return "ci_failure"
    return None


def _ignore(reason):
    return {"completion": {"ignored": reason}, "hints": []}


def _receive_forgejo(event, attrs):
    headers = event["headers"]
    wire = headers.get("x-forgejo-event") or headers.get("x-gitea-event") or ""
    name = _event_name(wire)
    payload = _map(event["payload"])
    if name not in _EVENTS:
        return _ignore("unsupported event")
    run = _map(payload.get("run")) if name in ["action_run_job", "workflow_run"] else {}
    repo = _map(run.get("repository") if run else payload.get("repository"))
    url = repo.get("html_url")
    if repo.get("full_name") != event["project"] or type(url) != "string" or url.rstrip("/") != event["forge"] + "/" + event["project"]:
        return _ignore("signed repository does not match the bound project")
    context = payload.get("context")
    if name == "status" and type(context) == "string" and context.startswith("firestorm/"):
        return _ignore("Firestorm projection")
    pr = _pr(name, payload, run)
    wake = _wake_kind(wire, name, payload, run)
    watch = attrs["watch"]
    hint = {"action": "wake_pr_owner", "watch": watch, "event_kind": wake, "pr": pr} if wake else {
        "action": "trigger_watch",
        "watch": watch,
        "retry": [pr] if pr != None else [],
    }
    return {"completion": {"event": name, "pr": pr, "wake": wake}, "hints": [hint]}


_Dict = storm.provider("dict")

receive_forgejo = storm.rule(
    name = "receive_forgejo",
    arguments = [_Dict, _Dict],
    graph = {
        "run": storm.node(_receive_forgejo, _Dict, handoffs = {
            "trigger_watch": "trigger_watch",
            "wake_pr_owner": "wake_pr_owner",
        }),
        "trigger_watch": storm.effect("ingress_trigger_watch"),
        "wake_pr_owner": storm.effect("ingress_wake_pr_owner"),
    },
)

forgejo_receiver = storm.rule(
    name = "forgejo_receiver",
    implementation = storm.graph_ref("@firestorm//defs:forgejo_webhook.star", "receive_forgejo"),
    attrs = {"repo": attr.repo(), "watch": attr.string()},
)
