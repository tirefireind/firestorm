"""Path-routed matrix reviews, using the same typed target as a standalone critic."""

load("@firestorm//defs:findings.star", "COMPOSITE_COLLECTION", "FRAGMENT_COLLECTION", "findings")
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

def _critic(name, model = None):
    return storm.actor(
        name = name,
        role = "critic",
        model = model or storm.model("openai/gpt-6.2-sol", thinking = "high", tier = "workhorse"),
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

def _structured_lens(name, focus, paths = None, model = None):
    return review_lens(name, focus, _critic(name, model = model), paths = paths)

_SEMANTIC_MODEL = storm.model("openai/gpt-6.1-terra", thinking = "high", tier = "workhorse")
_MECHANICAL_MODEL = storm.model("openai/gpt-6-luna", thinking = "high", tier = "workhorse")

FRESH_EYES_LENSES = [
    _structured_lens("correctness_and_invariants", "Behavior, contracts, and invariants.", model = _SEMANTIC_MODEL),
    _structured_lens("tests_and_boundaries", "Test integrity, missing boundary cases, and verified behavior.", model = _MECHANICAL_MODEL),
    _structured_lens("lifecycle_and_concurrency", "State transitions, concurrency, retries, and failure edges.", [
        "**/watch/**", "**/*worker*", "**/*scheduler*", "**/*lifecycle*", "**/*async*", "**/*.go", "**/*.rs",
    ], model = _SEMANTIC_MODEL),
    _structured_lens("sql_and_transactions", "Transaction boundaries, locking, and migrations.", [
        "**/*.sql", "**/*store*", "**/cases.py", "**/*migration*",
    ], model = _SEMANTIC_MODEL),
    _structured_lens("security_and_capabilities", "Trust boundaries, capabilities, and secret handling.", [
        "**/*.star", "**/*sandbox*", "**/*auth*", "**/*capabilit*", "**/activation.py",
    ], model = _SEMANTIC_MODEL),
    _structured_lens("ui_and_live_state", "Client behavior and live-state synchronization.", [
        "**/*.html", "**/*.html.j2", "**/*.css", "**/*.tsx", "**/*.jsx", "**/static/**/*.js", "**/static/**/*.ts", "**/templates/**",
    ], model = _MECHANICAL_MODEL),
]

_PREWALK_KEY = "prewalk"
_PREWALK_ACTOR = storm.actor(
    name = _PREWALK_KEY,
    role = "critic",
    model = storm.model("openai/gpt-6.2-sol", thinking = "medium", tier = "workhorse"),
    template = storm.prompt("prompts/review_prewalk.md.j2"),
    budget = storm.budget(elapsed = duration.minutes(8)),
)

_RECHECK_KEY = "p0_recheck"
_RECHECK_ACTOR = storm.actor(
    name = _RECHECK_KEY,
    role = "critic",
    model = storm.model("openai/gpt-6.2-sol", thinking = "medium", tier = "workhorse"),
    template = storm.prompt("prompts/p0_recheck.md.j2"),
    budget = storm.budget(elapsed = duration.minutes(8)),
)


def review_panel(name, lenses = None, slots = 5, report_protocol = None, version = 1, workflow = None, prewalk = True, prewalk_actor = None, **kwargs):
    """V1 is the default. V2 can bind a graph using local scorer callables."""
    if type(prewalk) != "bool":
        fail("review_panel prewalk must be a bool")
    if version == 1 and workflow == None:
        workflow = storm.graph_ref("@firestorm//defs:review_panel.star", "panel_workflow")
        options = dict(workflow_options = struct(reviewers = DEFAULT_LENSES if lenses == None else lenses))
    elif version == 2:
        workflow = workflow or storm.graph_ref("@firestorm//defs:review_panel.star", "fresh_eyes_panel")
        options = dict(panel = struct(
            reviewers = FRESH_EYES_LENSES if lenses == None else lenses,
            fresh_eyes = True,
            report_version = 2,
            recheck_actor = _RECHECK_ACTOR,
            prewalk_actor = (prewalk_actor or _PREWALK_ACTOR) if prewalk else None,
        ))
    else:
        fail("review_panel requires version 1 or 2; workflow overrides require version 2")
    return review_minion(
        name = name,
        slots = slots,
        workflow = workflow,
        report_protocol = report_protocol or storm.prompt("prompts/review_lens_protocol.md.j2"),
        **dict(options, **kwargs)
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

def _lens_offer(lens, patch):
    return dict(
        key = lens.name,
        actor = lens.actor,
        deadline = getattr(lens, "deadline", None) or duration.hours(2),
        retry = getattr(lens, "retry", None) or struct(attempts = 2, initial = duration.minutes(1), cap = duration.minutes(5)),
        inputs = {"patch": patch, "novelty": dict(patch, full = True), "instructions": lens.instructions},
    )


def _offer(_phase, patch, roster, _results):
    # Review the whole pinned PR diff, not just the changes since the last review.
    return [_lens_offer(lens, patch) for lens in select_reviewers(roster.reviewers, patch)]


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
# The query reads the run prefix named in the journaled pointer receipt, not
# whatever is latest on replay. Live pointers are advanced only by the host
# when it settles a live publication; pinned dry runs keep their own history.
_ROUNDS = "finding_rounds"
_BATCH = 128
_HISTORY_LIMIT = 256


def _put_batches(effects, key, collection, documents):
    for i in range(0, len(documents), _BATCH):
        effects["%s-%d" % (key, i)] = dict(
            effect = "docs_put",
            args = dict(collection = collection, documents = documents[i:i + _BATCH]),
        )


def _embeddings(effects, settled, rows):
    vectors, space, compatible = {}, None, True
    keys = []
    for i in range(0, len(rows), _BATCH):
        batch = rows[i:i + _BATCH]
        key = "panel-embed-%d" % i
        keys.append(key)
        effects[key] = dict(effect = "embed", args = dict(texts = [text for _, text in batch], profile = "default"))
        receipt = settled.get(key)
        if receipt == None or receipt["status"] != "ok":
            continue
        current = (receipt["embedding_space"], len(receipt["vectors"][0]))
        if space != None and current != space:
            # Never compare vectors from different models or dimensions.
            compatible = False
        space = current
        vectors.update(zip([key for key, _ in batch], receipt["vectors"]))
    if any([key not in settled for key in keys]):
        return None
    return vectors if compatible else {}


def _acceptance_observations(report):
    return [dict(
        location = dict(path = f["file"], start_line = f["line"], end_line = f["line"]),
        classification = dict(category = "requirement_drift", raw_severity = "P1", fault_steps = 1, evidence_kind = "code_trace"),
        title = "Delivery does not meet the requirement",
        claim = f["actual"],
        evidence = f["evidence"],
        acceptance = {field: f[field] for field in ["required", "actual", "acceptance_condition"]},
    ) for f in report.get("deficiencies", [])]


def _collect(event, lenses, reports):
    fragments, coverage, missing = [], {}, []
    pr, change = event["pr"], event["change"]
    acceptance, technical = None, False
    for lens, result in zip(lenses, reports):
        observations = []
        state, report = result["state"], result.get("report")
        is_acceptance = lens.actor["name"] == _ACCEPTANCE_ACTOR
        if state == "reported":
            if is_acceptance and report.get("lens") == lens.name and "acceptance_verdict" in report:
                acceptance = report
                state = report["acceptance_verdict"]
                observations = _acceptance_observations(report)
            elif not is_acceptance and report.get("schema_version") == 2 and "rechecks" not in report:
                observations = report["findings"]
                state = "incomplete" if report.get("incomplete") == True else "reported"
                technical = technical or state == "reported"
            else:
                state = "invalid report"
        coverage[lens.name] = state
        if (is_acceptance and acceptance == None) or (not is_acceptance and state != "reported" and lens.required):
            missing.append(lens.name)
        if observations:
            model = lens.actor["model"]
            fragments.extend(findings.fragment_docs(observations, dict(
                run_id = event["run_id"], activation_id = result["activation_id"],
                pr = pr["number"], head_sha = pr["head_sha"], base_sha = change["base_sha"],
                lens = lens.name, actor = lens.actor["name"], model = model["provider"] + "/" + model["model"],
            )))
    return struct(fragments = fragments, coverage = coverage, missing = missing, acceptance = acceptance, technical = technical)


def _prewalk_offer(actor, patch):
    return dict(
        key = _PREWALK_KEY,
        actor = actor,
        deadline = duration.minutes(8),
        retry = None,
        inputs = dict(patch = patch, mode = "prewalk"),
    )


def _recheck_offer(actor, patch, candidates):
    return dict(
        key = _RECHECK_KEY,
        actor = actor,
        deadline = duration.minutes(10),
        retry = None,
        inputs = dict(patch = patch, candidates = [dict(
            finding_key = c["finding_key"], location = c["match_anchor"]["location"],
            title = c["match_anchor"]["title"], claim = c["match_anchor"]["claim"][:1500],
        ) for c in candidates]),
    )


def _checked(settled, candidates):
    report = settled.get("report") or {}
    results = report.get("rechecks", [])
    if settled["state"] != "reported" or report.get("schema_version") != 2 or report.get("incomplete") == True or report.get("findings"):
        return {}
    expected = {c["finding_key"]: True for c in candidates}
    by_key = {check["finding_key"]: check for check in results}
    if len(by_key) != len(results) or sorted(by_key) != sorted(expected):
        return {}
    return by_key


def _publication(composites, coverage, verdict, summary, acceptance = None, **details):
    result = dict(
        schema_version = 2, verdict = verdict, summary = summary, coverage = coverage,
        body = findings.render_review(composites, coverage, summary), findings = composites, **details
    )
    if acceptance != None:
        result["acceptance"] = acceptance
    return dict(result = result, publish = verdict != "no_verdict", max_body_chars = 59000)


def _sort_document(document):
    return document["sort_key"]


def panel_workflow_v2(event, attrs, settled, scorer = findings.default_scorer, shadow_scorers = []):
    """Return the deterministic request prefix and, once settled, a publication."""
    change = event["change"]
    patch = change["patch"]
    panel = attrs["panel"]
    lenses = select_reviewers(panel.reviewers, patch)
    actors, effects = [], {}
    plan = dict(actors = actors, host_effects = effects, publication = None)
    prewalk = getattr(panel, "prewalk_actor", None)
    rewrite = None
    if prewalk != None and any([lens.actor["name"] != _ACCEPTANCE_ACTOR for lens in lenses]):
        actors.append(_prewalk_offer(prewalk, patch))
        if _PREWALK_KEY not in settled:
            return plan
        receipt = settled[_PREWALK_KEY]
        if receipt["state"] == "completed" and type(receipt.get("activation_id")) == "string" and receipt["activation_id"]:
            rewrite = "Orient on PR #%d (`%s..%s`, base `%s`): inspect the diff, touched symbols, direct callers, related tests, and applicable ratchets in this checkout." % (
                event["pr"]["number"], patch["from_sha"], patch["to_sha"], change["base_sha"],
            )
    for lens in lenses:
        offer = _lens_offer(lens, patch)
        if rewrite != None and lens.actor["name"] != _ACCEPTANCE_ACTOR:
            offer = dict(
                offer, fork_from = _PREWALK_KEY, rewrite_opening_user = rewrite,
                inputs = dict(offer["inputs"], prewalk_forked = True),
            )
        actors.append(offer)
    if any([lens.name not in settled for lens in lenses]):
        return plan
    collected = _collect(event, lenses, [settled[lens.name] for lens in lenses])
    _put_batches(effects, "panel-fragments", FRAGMENT_COLLECTION, collected.fragments)
    if any([key not in settled for key in effects]):
        return plan

    acceptance = collected.acceptance
    gate = acceptance["acceptance_verdict"] if acceptance else None
    if gate in ["inconclusive", "needs_decision"]:
        return dict(plan, publication = _publication([], collected.coverage, "no_verdict",
                                                      "Acceptance did not establish a verdict.", acceptance))
    if collected.missing or (not collected.technical and gate != "rejected"):
        return dict(plan, publication = _publication([], collected.coverage, "no_verdict",
                                                      "Review coverage is incomplete; prior findings were not changed.",
                                                      acceptance if gate == "accepted" else None))

    run_id, pr = event["run_id"], event["pr"]["number"]
    partition = "pr:%d" % pr
    dry_run = event.get("dry_run") or attrs.get("dry_run")
    pointer = ("dry:" if dry_run else "") + partition
    effects["panel-round"] = dict(effect = "docs_get", args = dict(collection = _ROUNDS, doc_id = pointer))
    if "panel-round" not in settled:
        return plan
    previous = settled["panel-round"]["document"]
    prior = []
    number = 1
    if previous != None:
        tip = previous["doc"]
        number = tip["round"] + 1
        query = dict(sort_gt = None, sort_gte = None, sort_lt = None, sort_lte = None, where = {})
        query.update(findings.prior_query(pr))
        effects["panel-priors"] = dict(effect = "docs_query", args = dict(query, sort_prefix = tip["run_id"] + ":"))
        if "panel-priors" not in settled:
            return plan
        prior = [row["doc"] for row in settled["panel-priors"]["documents"]]
    fragments = [row["doc"] for row in collected.fragments]
    embeddings = _embeddings(effects, settled, [
        (f["fragment_id"], f["canonical_text"]) for f in fragments
    ] + [
        (p["medoid_fragment_id"], p["match_anchor"]["canonical_text"]) for p in prior if p["status"] != "expired"
    ])
    if embeddings == None:
        return plan
    blobs = event["change"].get("head_blobs", {})
    unchanged = {
        p["finding_key"]: True for p in prior if p.get("resolved_blob") and
        p["resolved_blob"] == blobs.get(p["match_anchor"]["location"]["path"])
    }
    merged = findings.merge(fragments, embeddings)
    reconciled = findings.reconcile_prior(merged, prior, embeddings = embeddings, round_number = number, unchanged_lines = unchanged)
    candidates = reconciled.recheck_candidates
    confirmed, resolved = [], []
    coverage = dict(collected.coverage)
    if candidates:
        actors.append(_recheck_offer(attrs["panel"].recheck_actor, patch, candidates))
        if _RECHECK_KEY not in settled:
            return plan
        checked = _checked(settled[_RECHECK_KEY], candidates)
        if not checked or any([c["disposition"] == "inconclusive" for c in checked.values()]):
            coverage[_RECHECK_KEY] = "incomplete"
            return dict(plan, publication = _publication([], coverage, "no_verdict",
                                                          "A prior critical finding still needs verification; prior findings were not changed.",
                                                          acceptance if gate == "accepted" else None))
        coverage[_RECHECK_KEY] = "reported"
        for c in candidates:
            check = checked[c["finding_key"]]
            if check["disposition"] == "resolved":
                resolved.append(dict(c, status = "resolved", resolved_round = number,
                                     resolved_head_sha = patch["to_sha"], recheck_evidence = check["evidence"],
                                     resolved_blob = blobs.get(c["match_anchor"]["location"]["path"])))
            else:
                # Refresh the evidence without manufacturing a lens vote or a
                # new observation identity.
                confirmed.append(dict(c, status = "persisting", rounds_seen = c["rounds_seen"] + 1,
                                      last_seen_round = number, evidence = check["evidence"]))

    score_ctx = struct(pr = pr, round_number = number, head_sha = patch["to_sha"], base_sha = event["change"]["base_sha"])
    active = findings.score_composites(reconciled.composites + confirmed, score_ctx, scorer, shadow_scorers)
    if len(active) > _HISTORY_LIMIT:
        fail("too many active findings to reconcile the next review round")
    active_keys = {c["finding_key"]: True for c in active}
    closed = [p for p in prior if p["status"] in ["expired", "resolved"] and p["finding_key"] not in active_keys]
    state = findings.composite_docs(active + reconciled.expired + resolved + closed)
    snapshot = sorted(state, key = _sort_document, reverse = True)[:_HISTORY_LIMIT]
    _put_batches(effects, "panel-composites", COMPOSITE_COLLECTION, [
        dict(row, doc_id = run_id + ":" + row["doc_id"], sort_key = run_id + ":" + row["sort_key"])
        for row in snapshot
    ])
    # The snapshot is staged until publication; only pinned dry runs can move
    # their own non-live pointer before the host's settlement.
    if any([key not in settled for key in effects]):
        return plan
    if dry_run:
        effects["panel-save-round"] = dict(effect = "docs_put", args = dict(collection = _ROUNDS, documents = [
            dict(doc_id = pointer, doc = dict(run_id = run_id, round = number), partition_key = partition, schema_ver = 2),
        ]))
        if "panel-save-round" not in settled:
            return plan
    blocking = len([c for c in active if c["policy"]["blocking"]])
    verdict = "request_changes" if blocking or gate == "rejected" else "approve"
    summary = "%d blocking, %d advisory; %d expired, %d resolved, %d suppressed." % (
        blocking, len(active) - blocking, len(reconciled.expired), len(resolved), len(reconciled.oscillation_suppressed),
    )
    return dict(plan, publication = _publication(
        active, coverage, verdict, summary, acceptance,
        finding_round = number,
        expired = [c["finding_key"] for c in reconciled.expired], resolved = [c["finding_key"] for c in resolved],
        oscillation_suppressed = [c["finding_key"] for c in reconciled.oscillation_suppressed],
    ))


def fresh_eyes_workflow(plan = panel_workflow_v2):
    """Declare the receipt-driven panel graph, optionally with a custom scorer plan."""
    return storm.rule(
        name = "fresh_eyes_panel",
        arguments = [_Patch, _Patch, _Patch],  # Event, pinned attributes, settled receipts.
        entry = "plan",
        graph = {
            "plan": storm.node(plan, _Patch, handoffs = {
                "spawn_actor": "launch_lens", "docs_get": "read_round", "docs_query": "read_findings",
                "docs_put": "save_documents", "embed": "compute_embeddings", "post": "publish",
            }),
            "launch_lens": storm.effect("spawn_actor"),
            "read_round": storm.effect("docs_get"),
            "read_findings": storm.effect("docs_query"),
            "save_documents": storm.effect("docs_put"),
            "compute_embeddings": storm.effect("embed"),
            "publish": storm.effect("post"),
        },
    )


fresh_eyes_panel = fresh_eyes_workflow()
