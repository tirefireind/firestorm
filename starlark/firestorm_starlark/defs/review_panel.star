"""Path-routed matrix reviews, using the same typed target as a standalone critic."""

load("@firestorm//defs:minions.star", "review_minion")
load("@firestorm//defs:review.star", "select_reviewers")

_ACCEPTANCE_ACTOR = "firestorm/acceptance"

def review_lens(name, focus, actor, paths = None, always = False, required = True, deadline = None, retry = None):
    """Describe one independently configurable critic. Omit paths for an unconditional lens."""
    if type(always) != "bool":
        fail("review_lens always must be a bool")
    return struct(
        name = name,
        actor = actor,
        instructions = focus,
        globs = [] if always or paths == None else paths,
        required = required,
        deadline = deadline,
        retry = retry,
    )

def _critic(name):
    return storm.actor(
        name = name,
        role = "critic",
        model = storm.model("openai/gpt-6.2-sol", thinking = "high", tier = "workhorse"),
        template = storm.prompt("prompts/review_lens.md.j2"),
        budget = storm.budget(elapsed = duration.minutes(30)),
    )

def acceptance_lens(model = None, deadline = None, retry = None):
    """Opt in to independent acceptance; use alone or alongside technical lenses."""
    return review_lens(
        "acceptance", "Judge the delivery against the original assignment.",
        storm.actor(
            name = _ACCEPTANCE_ACTOR,
            role = "critic",
            model = model or storm.model("openai/gpt-6.2-sol", thinking = "high", tier = "workhorse"),
            template = storm.prompt("prompts/acceptance_critic.md.j2"),
            budget = storm.budget(elapsed = duration.minutes(30)),
        ),
        always = True,
        deadline = deadline,
        retry = retry,
    )

DEFAULT_LENSES = [
    review_lens(
        "correctness_and_races", "Concurrency, state-machine invariants, error handling, and edge cases.",
        _critic("correctness_and_races"), always = True,
    ),
    review_lens(
        "reward_hack_and_tests", "Weakened or deleted assertions, fake mocks, swallowed exceptions, unverified test claims, and shortcuts.",
        _critic("reward_hack_and_tests"), always = True,
    ),
    review_lens(
        "sql_and_transactions", "Transaction boundaries, locking, inline SQL, and migrations.",
        _critic("sql_and_transactions"), paths = ["**/*.sql", "**/store.py", "**/cases.py"],
    ),
    review_lens(
        "ui_and_live_state", "DOM, SSE and WebSocket state synchronization, XSS, and layout stability.",
        _critic("ui_and_live_state"), paths = ["**/*.html", "**/*.js", "**/*.css"],
    ),
    review_lens(
        "security_and_capabilities", "Capability leaks, secret handling, and the trunk trust boundary.",
        _critic("security_and_capabilities"), paths = ["**/*.star", "**/sandbox*", "**/activation.py"],
    ),
]

def review_panel(name, lenses = None, slots = 5, report_protocol = storm.prompt("prompts/review_lens_protocol.md.j2"), **kwargs):
    """Build a review_minion with the packaged matrix, or replace it with project lenses."""
    return review_minion(
        name = name,
        slots = slots,
        workflow = storm.graph_ref("@firestorm//defs:review_panel.star", "panel_workflow"),
        workflow_options = struct(reviewers = DEFAULT_LENSES if lenses == None else lenses),
        report_protocol = report_protocol,
        **kwargs
    )

def _rank(finding):
    return (
        finding["severity"], 1 if finding["reproduction"] == None else 0, finding["file"], finding["line"],
        finding["claim"], finding["title"], finding["reproduction"] or "", finding["lens"],
    )

def _words(claim):
    claim = claim.lower()
    for mark in [".", ",", ":", ";", "!", "?", "(", ")", "`", "\n", "\r", "\t"]:
        claim = claim.replace(mark, " ")
    return {word: True for word in claim.split(" ") if len(word) > 2}

def _similar(left, right):
    shared = len([word for word in left if word in right])
    return shared >= 3 and 5 * shared >= 3 * (len(left) + len(right) - shared)

def _deduplicate(findings):
    groups, at_line = [], {}
    for finding in sorted(findings, key = _rank):
        path, line = finding["file"], finding["line"]
        words = _words(finding["claim"])
        by_line = at_line.setdefault(path, {})
        index = by_line.get(line)
        if index == None:
            # Only compare nearby representatives, not chains of progressively less similar claims.
            nearby = [
                by_line[n] for n in range(line - 3, line + 4) if n in by_line and
                groups[by_line[n]]["finding"]["line"] == n and _similar(groups[by_line[n]]["words"], words)
            ]
            index = min(nearby) if nearby else len(groups)
            by_line[line] = index
        if index == len(groups):
            groups.append({"finding": finding, "words": words, "lenses": {}, "blocker": None})
        group = groups[index]
        group["lenses"][finding["lens"]] = True
        if group["blocker"] == None and finding["severity"] in ("P0", "P1") and finding["reproduction"] != None:
            group["blocker"] = finding
    return [dict(group["finding"], lenses = sorted(group["lenses"]), blocker = group["blocker"]) for group in groups]

def _text(value):
    # Reports are untrusted text, not Markdown, tags, mentions or publication markers.
    value = " ".join(value.split()).replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;").replace("@", "&#64;")
    for char in ["\\", "`", "*", "_", "[", "]", "~", "|", ":"]:
        value = value.replace(char, "\\" + char)
    return value

def _render(finding):
    path = finding["file"].replace("`", "&#96;")
    lenses = ", ".join(["`%s`" % lens for lens in finding["lenses"]])
    evidence = finding["blocker"] or finding
    # The review dismissal guard treats a P0 in the posted body as established. Keep higher,
    # unverified severity in the structured result, but do not present it as a P0 verdict.
    severity = evidence["severity"]
    if finding["blocker"] == None and severity in ("P0", "P1"):
        severity = "Unverified"
    line = "- **%s** `%s:%d` — %s (%s)\n  %s" % (
        severity, path, evidence["line"], _text(evidence["title"]), lenses, _text(evidence["claim"]),
    )
    if finding["severity"] != severity and finding["blocker"] != None:
        line += " (Higher severity was not verified.)"
    if evidence["reproduction"] != None:
        line += "\n  Evidence (%s, `%s`): %s" % (severity, evidence["lens"], _text(evidence["reproduction"]))
    return line

def _render_acceptance(report):
    verdict = report["acceptance_verdict"]
    lines = ["\n### Acceptance: " + verdict, "", _text(report["summary"])]
    if verdict == "accepted":
        lines.append("\nEvidence: " + _text(report["evidence"]))
    elif verdict == "inconclusive":
        lines.append("\nMissing verification: " + _text(report["missing_verification"]))
    elif verdict == "needs_decision":
        lines.append("\nOwner decision needed: " + _text(report["decision_needed"]))
    else:
        for finding in report["deficiencies"]:
            lines.append("\n- `%s:%d`" % (finding["file"].replace("`", "&#96;"), finding["line"]))
            for label, field in [
                ("Asked", "required"), ("Built", "actual"), ("Evidence", "evidence"),
                ("Accept when", "acceptance_condition"),
            ]:
                lines.append("  - %s: %s" % (label, _text(finding[field])))
    return lines

def combine_reports(lenses, results):
    """Fold technical evidence and an optional independent acceptance gate into one publication."""
    findings, missing, coverage, abstentions = [], [], [], []
    acceptance, acceptance_required, technical = None, False, False
    for lens in lenses:
        result = results[lens.name]
        report, state = result.get("report"), result["state"]
        is_acceptance = lens.actor["name"] == _ACCEPTANCE_ACTOR
        if is_acceptance:
            acceptance_required = True
        if report == None or report.get("lens") != lens.name or is_acceptance != ("acceptance_verdict" in report):
            state = "invalid report" if report != None else state
        elif is_acceptance:
            if state == "reported":
                acceptance = report
                state = report["acceptance_verdict"]
        else:
            findings.extend([dict(finding, lens = lens.name) for finding in report["findings"]])
            if report["verdict_hint"] == "no_verdict":
                state = "incomplete"
                abstentions.append((lens.name, report["summary"]))
            elif state == "reported":
                technical = True
        if (is_acceptance and acceptance == None) or (not is_acceptance and state != "reported" and getattr(lens, "required", True)):
            missing.append(lens.name)
        coverage.append((lens.name, state))
    groups = _deduplicate(findings)
    blocking = [finding for finding in groups if finding["blocker"] != None]
    advisory = [finding for finding in groups if finding["severity"] in ("P2", "P3")]
    unverified = [finding for finding in groups if finding["severity"] in ("P0", "P1") and finding["blocker"] == None]
    acceptance_verdict = acceptance["acceptance_verdict"] if acceptance else None
    if acceptance_required and acceptance_verdict in (None, "inconclusive", "needs_decision"):
        # An unresolved requirement is not a repair instruction, even with technical findings.
        verdict = "no_verdict"
    elif blocking or acceptance_verdict == "rejected":
        verdict = "request_changes"
    elif missing or not technical:
        # Missing reviewer coverage is an operational failure. Leave this head retryable
        # rather than asking the author for a change or approving an incomplete review.
        verdict = "no_verdict"
    else:
        verdict = "approve"
    summary = "%d blocking, %d advisory, %d unverified; %d required lens reports missing" % (
        len(blocking), len(advisory), len(unverified), len(missing),
    )
    lines = [summary + "."]
    if acceptance:
        summary = "Acceptance %s: %s" % (acceptance_verdict, acceptance["summary"])
        lines.extend(_render_acceptance(acceptance))
    if not lenses:
        lines.append("No lens matched the changed paths.")
    if missing:
        lines.append("\n**Required lens reports missing:** %s. This review does not have complete coverage." %
                     ", ".join(["`%s`" % name for name in sorted(missing)]))
        if verdict == "no_verdict" and acceptance_verdict != "needs_decision":
            lines.append("No verdict was posted. The watch can retry this head once coverage is restored.")
    if coverage:
        lines.append("\nLens coverage: " + ", ".join(["`%s` (%s)" % entry for entry in sorted(coverage)]))
        lines.extend(["- `%s`: %s" % (name, _text(note)) for name, note in sorted(abstentions)])
    severities = sorted({finding["blocker"]["severity"]: True for finding in blocking})
    for heading, section in [
        ("Blocking " + "/".join(severities), blocking), ("Non-blocking P2/P3", advisory), ("Unverified (non-blocking)", unverified),
    ]:
        if section:
            lines.extend(["", "### " + heading, ""] + [_render(finding) for finding in section])
    result = {"verdict": verdict, "body": "\n".join(lines), "summary": summary, "findings": groups, "missing": sorted(missing)}
    if acceptance:
        result["acceptance"] = acceptance
    return result

def _offer(_phase, patch, roster, _results):
    # Review the whole pinned PR diff, not just the changes since the last review.
    return [
        dict(
            key = lens.name,
            actor = lens.actor,
            deadline = getattr(lens, "deadline", None) or duration.hours(2),
            retry = getattr(lens, "retry", None) or struct(attempts = 2, initial = duration.minutes(1), cap = duration.minutes(5)),
            inputs = {"patch": patch, "novelty": dict(patch, full = True), "instructions": lens.instructions},
        )
        for lens in select_reviewers(roster.reviewers, patch)
    ]

def _aggregate(_phase, patch, roster, results):
    result = combine_reports(select_reviewers(roster.reviewers, patch), results)
    return dict(result = result, publish = result["verdict"] != "no_verdict", max_body_chars = 59000)

_Phase = storm.provider("string")
_Patch = storm.provider("dict")
_Roster = storm.provider("struct")
_LensResults = storm.provider("dict")
_LensOffers = storm.provider("list")
_Publication = storm.provider("dict")

panel_workflow = storm.rule(
    name = "review_panel",
    arguments = [_Phase, _Patch, _Roster, _LensResults],
    graph = {
        "run": storm.select(0, {"offer": "offer", "aggregate": "aggregate"}),
        "offer": storm.node(_offer, _LensOffers, handoffs = {"spawn_actor": "launch_lens"}),
        "launch_lens": storm.effect("spawn_actor"),
        "aggregate": storm.node(_aggregate, _Publication, handoffs = {"post": "publish"}),
        "publish": storm.effect("post"),
    },
)
