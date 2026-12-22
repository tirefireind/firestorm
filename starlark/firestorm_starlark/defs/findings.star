"""Review-domain policy over validated v2 observations. No host effects here.

Document helpers return arguments/records for docs, not futures. After storing
fragments, pass their `doc` values to merge and map any embeddings by fragment_id.
The round pipeline is merge -> reconcile_prior -> score_composites -> publish/store.
"""

FRAGMENT_COLLECTION = "finding_fragments"
COMPOSITE_COLLECTION = "finding_composites"
DEFAULT_MERGE = struct(
    nearby_lines = 5,
    nearby_cosine = 0.72,
    nearby_lexical = 0.35,
    same_file_cosine = 0.78,
    related_cosine = 0.84,
    same_category_cosine = 0.88,
)

_SEVERITIES = ["P0", "P1", "P2", "P3"]
_EVIDENCE = ["executed_check", "code_trace", "speculative"]
_RUNTIME_CATEGORIES = ["bug_or_contract", "convergence_or_lifecycle", "race_or_failure_edge"]
_BLOCKING_CATEGORIES = _RUNTIME_CATEGORIES + ["requirement_drift", "build_ci_or_config", "test_integrity"]
_ACTIVE = ["new", "persisting", "recheck_candidate"]
_SAFE_ID = "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789_-"
_TILE = 128  # vector.pairwise_cosine limits each call to 16,384 cells.


def _one_line(text):
    return " ".join(text.split())


def embedding_text(finding):
    """Only stable semantic fields, in fixed order; no coordinates or policy labels."""
    location = finding["location"]
    return "\n".join([
        "path: " + location["path"],
        "symbol: " + _one_line(location.get("symbol", "")),
        "category: " + finding["classification"]["category"],
        "title: " + _one_line(finding["title"]),
        "claim: " + _one_line(finding["claim"]),
    ])


def _partition(pr):
    if type(pr) != "int" or pr < 1:
        fail("findings require a positive PR number")
    return "pr:%d" % pr


def _safe_id(value, alphabet = _SAFE_ID):
    if type(value) != "string" or not value or any([c not in alphabet for c in value.elems()]):
        fail("invalid finding identity: %r" % value)
    return value


def _document(doc_id, sort_key, doc):
    return dict(doc_id = doc_id, partition_key = _partition(doc["pr"]), sort_key = sort_key, schema_ver = 2, doc = doc)


def fragment_docs(observations, provenance):
    """Envelopes for one validated report, with host-supplied run/lens identity.

    Keep report order: its zero-based ordinal is part of the replay-stable ID.
    Pass FRAGMENT_COLLECTION separately to docs.put_many, batching as needed.
    """
    run = _safe_id(provenance["run_id"])
    activation = _safe_id(provenance["activation_id"])
    identity = {field: provenance[field] for field in ["run_id", "activation_id", "pr", "head_sha", "base_sha", "lens", "actor", "model"]}
    result = []
    for i, observation in enumerate(observations):
        fragment_id = "%s.%s.%d" % (run, activation, i)
        fragment = dict(observation, **identity)
        fragment.update(fragment_id = fragment_id, canonical_text = embedding_text(observation))
        result.append(_document(fragment_id, fragment["head_sha"], fragment))
    return result


def prior_query(pr, limit = 256):
    """Read live lineages first, then newest closed history in remaining slots.

    The limit must cover the live set for complete lineage matching. The docs
    store orders by descending sort key before limiting the result.
    """
    if type(limit) != "int" or limit < 1 or limit > 256:
        fail("findings prior query limit must be 1..256")
    return dict(collection = COMPOSITE_COLLECTION, partition_key = _partition(pr), limit = limit)


def _round_key(number):
    if type(number) != "int" or number < 1 or number > 999999999999:
        fail("invalid finding round number")
    return ("000000000000" + str(number))[-12:]


def composite_docs(composites):
    """Upsert latest state per lineage. An explicit resolution needs resolved_round.

    Persist scored active findings, expiry records, and verified recheck results;
    do not pass the suppressed observations (they do not change lineage state).
    To close a recheck, retain the prior observation and policy, set status to
    resolved, set resolved_round and last_round to the verifying round, and
    record resolved_head_sha where the matching span was verified.
    """
    result = []
    for composite in composites:
        state = composite["status"]
        if state not in _ACTIVE + ["expired", "resolved"]:
            fail("not a persistable finding state: " + state)
        if state == "resolved" and (composite.get("resolved_round") != composite["last_round"] or not composite.get("resolved_head_sha")):
            fail("the finding resolution needs a verifying head in its latest round")
        if composite["policy"]["policy_severity"] not in _SEVERITIES:
            fail("cannot persist a finding without policy severity")
        key = _safe_id(composite["finding_key"], _SAFE_ID + ".")
        # Use the same live set as reconcile_prior. Recency breaks ties within
        # each tier; a new expiry or resolution cannot displace a live lineage.
        tier = "1" if state in _ACTIVE else "0"
        sort_key = ":".join([tier, _round_key(composite["last_round"]), key])
        result.append(_document(key, sort_key, composite))
    return result


def _priority(fragment):
    c = fragment["classification"]
    return (1 if c["evidence_kind"] == "speculative" else 0, c["fault_steps"], _EVIDENCE.index(c["evidence_kind"]), fragment["fragment_id"])


def _words(finding):
    text = (finding["title"] + " " + finding["claim"]).lower()
    for mark in "_-/\\.:;,()[]{}<>=!?\"'`".elems():
        text = text.replace(mark, " ")
    return {word: True for word in text.split() if len(word) > 1 and word not in ["the", "and", "this", "that", "with", "for", "from", "are", "was"]}


def _jaccard(a, b):
    overlap = len([word for word in a if word in b])
    union = len(a) + len(b) - overlap
    return float(overlap) / union if union else 0.0


def _compatible(a, b):
    # Runtime defects can be described in contract, lifecycle or race terms.
    # Never let word/embedding similarity collapse one into a requirement,
    # coverage, trust or maintainability finding with different policy intent.
    return a == b or (a in _RUNTIME_CATEGORIES and b in _RUNTIME_CATEGORIES)


def _match(a, b, cosine, config, a_words, b_words):
    """A match strength (not a probability), or None when a gate rejects it."""
    ac, bc = a["classification"]["category"], b["classification"]["category"]
    if not _compatible(ac, bc):
        return None
    al, bl = a["location"], b["location"]
    if al["path"] == bl["path"]:
        gap = max(al["start_line"] - bl["end_line"], bl["start_line"] - al["end_line"], 0)
        near = gap <= config.nearby_lines
        if cosine != None:
            return cosine if cosine >= (config.nearby_cosine if near else config.same_file_cosine) else None
        if near:
            lexical = _jaccard(a_words, b_words)
            return lexical if lexical >= config.nearby_lexical else None
    elif cosine != None:
        symbol = al.get("symbol")
        related = (symbol and symbol == bl.get("symbol")) or al["path"] in bl.get("related_paths", []) or bl["path"] in al.get("related_paths", [])
        if (related and cosine >= config.related_cosine) or (ac == bc and cosine >= config.same_category_cosine):
            return cosine
    return None


def _present_vectors(vectors):
    return [(i, v) for i, v in enumerate(vectors) if v != None]


def _cosine_rows(left, right = None):
    # One bounded comparison path for merge (symmetric) and lineage matching
    # (rectangular). Omit absent vectors from calls, not their source indices.
    symmetric = right == None
    lhs = _present_vectors(left)
    rhs = lhs if symmetric else _present_vectors(right)
    rows = [{} for _ in left]
    for first in range(0, len(lhs), _TILE):
        a_tile = lhs[first:first + _TILE]
        a_vectors = [v for _, v in a_tile]
        for second in range(first if symmetric else 0, len(rhs), _TILE):
            b_tile = rhs[second:second + _TILE]
            block = vector.pairwise_cosine(a_vectors, [v for _, v in b_tile])
            for i, row in enumerate(block):
                for j, value in enumerate(row):
                    a, b = a_tile[i][0], b_tile[j][0]
                    rows[a][b] = value
                    if symmetric:
                        rows[b][a] = value
    return rows


def _view(fragment):
    return {field: fragment[field] for field in ["location", "classification", "title", "claim", "canonical_text"]}


def _locations(group):
    # Related paths are hints, not observed spans. The original fragment docs
    # retain those hints; avoid repeating them in every composite's location list.
    locations = {}
    for fragment in group:
        loc = fragment["location"]
        key = (_span(fragment), loc.get("symbol"))
        if key not in locations:
            locations[key] = {field: value for field, value in loc.items() if field != "related_paths"}
    return list(locations.values())


def _composite(group, medoid):
    # Use the strongest observation for evidence/classification. The medoid is
    # the semantic anchor for the next round, not a vote on policy severity.
    primary = group[0]
    lenses = sorted({f["lens"]: True for f in group})
    severities = sorted({f["classification"]["raw_severity"]: True for f in group})
    return dict(
        primary,
        member_fragment_ids = [f["fragment_id"] for f in group],
        medoid_fragment_id = medoid["fragment_id"],
        match_anchor = _view(medoid),
        lenses = lenses,
        corroboration_count = len(lenses),
        all_locations = _locations(group),
        raw_severities = severities,
    )


def _total(scores):
    total = 0.0
    for score in scores.values():
        total += score
    return total


def merge(fragments, embeddings = None, config = DEFAULT_MERGE):
    """Claim stars in priority order, then pick a medoid linked to every member.

    A member never claims another member. Every admission is tested against the
    original center; medoid refinement cannot grow the star. Missing vectors
    fall back per pair, only on near lines in the same file. Inputs never mutate.
    """
    ordered = sorted(fragments, key = _priority)
    if not ordered:
        return []
    identity = (ordered[0]["pr"], ordered[0]["head_sha"])
    ids = {}
    for f in ordered:
        if (f["pr"], f["head_sha"]) != identity or f["fragment_id"] in ids:
            fail("merge requires unique fragments from one PR head")
        ids[f["fragment_id"]] = True
    embeddings = embeddings or {}
    vectors = _cosine_rows([embeddings.get(f["fragment_id"]) for f in ordered])
    words = [_words(f) for f in ordered]
    edges = [{} for _ in ordered]
    claimed = {}
    composites = []
    for i, anchor in enumerate(ordered):
        if i in claimed:
            continue
        members = [i]
        for j in range(i + 1, len(ordered)):
            if j not in claimed:
                strength = _match(anchor, ordered[j], vectors[i].get(j), config, words[i], words[j])
                if strength != None:
                    members.append(j)
                    claimed[j] = True
                    edges[i][j] = strength
                    edges[j][i] = strength
        best, best_score = i, _total(edges[i])
        for offset, j in enumerate(members[1:]):
            for k in members[offset + 2:]:
                strength = _match(ordered[j], ordered[k], vectors[j].get(k), config, words[j], words[k])
                if strength != None:
                    edges[j][k] = strength
                    edges[k][j] = strength
            if len(edges[j]) == len(members) - 1:
                score = _total(edges[j])
                if score > best_score:
                    best, best_score = j, score
        composites.append(_composite([ordered[j] for j in members], ordered[best]))
    return composites


def _span(view):
    location = view["location"]
    return (location["path"], location["start_line"], location["end_line"])


def _unchanged_resolution(current, previous, round_number, unchanged_lines):
    return (
        previous["status"] == "resolved" and
        round_number - previous["resolved_round"] >= 2 and
        _span(current["match_anchor"]) == _span(previous["match_anchor"]) and
        (current["head_sha"] == previous["resolved_head_sha"] or unchanged_lines.get(previous["finding_key"], False) == True)
    )


def _reassign(root, found, parents, by_current, by_prior):
    # Trace the alternating path from a free prior node back to the root.
    for _ in range(len(parents)):
        current = parents[found]
        displaced = by_current.get(current)
        by_prior[found] = current
        by_current[current] = found
        if current == root:
            break
        found = displaced


def _assign(root, edges, by_current, by_prior):
    queue = [root]
    parents = {}
    reached = {root: True}
    for index in range(len(edges)):
        if index >= len(queue):
            return
        current = queue[index]
        for _, _, prior in edges[current]:
            if prior not in parents:
                parents[prior] = current
                if prior not in by_prior:
                    _reassign(root, prior, parents, by_current, by_prior)
                    return
                owner = by_prior[prior]
                if owner not in reached:
                    queue.append(owner)
                    reached[owner] = True


def _bipartite(edges, order):
    # Augment for maximum cardinality, visiting strongest edges first with
    # stable ID tie breaks. No split or merge can inherit a key twice.
    by_current, by_prior = {}, {}
    for _, _, i in sorted([(edges[i][0][0], key, i) for key, i in order if edges[i]]):
        _assign(i, edges, by_current, by_prior)
    return by_current


def reconcile_prior(composites, prior_composites, similarity_matrix = None, *, embeddings = None, round_number = None, unchanged_lines = None):
    """Match active lineages first, then resolved lineages.

    A speculative match is linked to the prior P0, but cannot refresh it.
    Return the prior as a recheck candidate instead of a new advisory lineage.
    An unchanged span can suppress speculation about a resolved finding, but
    current executed checks and code traces can reopen its lineage.

    Pass embeddings keyed by medoid_fragment_id for both rounds (one embedding
    space, from each match_anchor), or an already computed current-by-prior
    cosine matrix in caller order. Missing vectors or None cells fall back to
    lexical matching. unchanged_lines maps prior finding_key to caller-proven
    spans unchanged since resolved_head_sha; equal line numbers alone are not
    proof. Supply a monotonic round_number if rounds may go by without writes.
    """
    if similarity_matrix != None:
        if embeddings != None:
            fail("pass either a similarity matrix or embeddings, not both")
        if len(similarity_matrix) != len(composites) or any([len(row) != len(prior_composites) for row in similarity_matrix]):
            fail("expected a current-by-prior finding similarity matrix")
    last_round = max([0] + [p["last_round"] for p in prior_composites])
    number = last_round + 1 if round_number == None else round_number
    _round_key(number)
    if number <= last_round:
        fail("finding reconciliation round must follow stored state")
    order = sorted([(c["fragment_id"], i) for i, c in enumerate(composites)])
    pr_numbers = {c["pr"]: True for c in composites + prior_composites}
    if len(pr_numbers) > 1 or len({p["finding_key"]: True for p in prior_composites}) != len(prior_composites) or len({key: True for key, _ in order}) != len(order):
        fail("reconcile requires one PR and unique current/prior identities")
    if similarity_matrix == None:
        embeddings = embeddings or {}
        similarities = _cosine_rows(
            [embeddings.get(c["medoid_fragment_id"]) for c in composites],
            [embeddings.get(p["medoid_fragment_id"]) for p in prior_composites],
        )
    else:
        similarities = similarity_matrix
    active, resolved = [[] for _ in composites], [[] for _ in composites]
    prior_words = [_words(p["match_anchor"]) for p in prior_composites]
    for _, i in order:
        current = composites[i]
        view = current["match_anchor"]
        words = _words(view)
        speculative = current["classification"]["evidence_kind"] == "speculative"
        for j, previous in enumerate(prior_composites):
            live = previous["status"] in _ACTIVE
            if not live and not (
                previous["status"] == "resolved" and
                (not speculative or _unchanged_resolution(current, previous, number, unchanged_lines or {}))
            ):
                continue
            cosine = similarities[i].get(j) if similarity_matrix == None else similarities[i][j]
            strength = _match(view, previous["match_anchor"], cosine, DEFAULT_MERGE, words, prior_words[j])
            if strength != None:
                (active if live else resolved)[i].append((-strength, previous["finding_key"], j))
        active[i] = sorted(active[i])
        resolved[i] = sorted(resolved[i])
    matched = _bipartite(active, order)
    matched.update(_bipartite(resolved, [(key, i) for key, i in order if i not in matched]))
    refreshed = {}
    persisted = []
    oscillations = []
    for _, i in order:
        current = composites[i]
        if i in matched:
            j = matched[i]
            prior = prior_composites[j]
            if current["classification"]["evidence_kind"] == "speculative":
                if prior["status"] == "resolved":
                    oscillations.append(dict(current, status = "oscillation_suppressed", finding_key = prior["finding_key"], resolved_round = prior["resolved_round"]))
                    continue
                if prior["policy"]["policy_severity"] == "P0":
                    # Keep the match for identity, but leave the critical lineage
                    # unrefreshed so it takes the same recheck path as a missing P0.
                    continue
            refreshed[j] = True
            fields = dict(status = "persisting", finding_key = prior["finding_key"], rounds_seen = prior["rounds_seen"] + 1, first_seen_round = prior["first_seen_round"])
        else:
            fields = dict(status = "new", finding_key = "f-" + current["fragment_id"], rounds_seen = 1, first_seen_round = number)
        persisted.append(dict(current, last_round = number, last_seen_round = number, **fields))
    expired, recheck = [], []
    for _, j in sorted([(p["finding_key"], j) for j, p in enumerate(prior_composites)]):
        prior = prior_composites[j]
        if j not in refreshed and prior["status"] in _ACTIVE:
            if prior["policy"]["policy_severity"] == "P0":
                recheck.append(dict(prior, status = "recheck_candidate", last_round = number))
            else:
                expired.append(dict(prior, status = "expired", last_round = number))
    return struct(composites = persisted, expired = expired, recheck_candidates = recheck, oscillation_suppressed = oscillations)


def default_scorer(composite, ctx):
    """Classify by evidence and fault steps, without promoting reported impact."""
    c = composite["classification"]
    category, fault_steps, evidence = c["category"], c["fault_steps"], c["evidence_kind"]
    bonus = 0.0
    if evidence == "speculative":
        score, severity, reason = 0.20, "P3", "Speculative evidence does not establish a defect."
    elif category == "style_or_maintainability":
        score, severity, reason = 0.20, "P3", "Style or maintainability feedback is advisory."
    elif fault_steps > 1:
        score, severity, reason = 0.40, "P2", "The finding requires multiple fault steps."
        if fault_steps == 2 and (category in _BLOCKING_CATEGORIES or category == "security_or_trust"):
            if evidence == "executed_check":
                score, severity, reason = 0.88, "P1", "An executed check demonstrates a two-fault defect."
            elif category == "security_or_trust" and composite["corroboration_count"] >= 3:
                score, severity, reason = 0.80, "P1", "At least three lenses corroborate a two-fault trust or security failure."
    elif category == "test_coverage_gap":
        score, severity, reason = 0.40, "P2", "Missing test coverage alone does not establish a defect."
    elif category == "security_or_trust":
        score, severity = (0.96, "P0") if evidence == "executed_check" else (0.88, "P1")
        reason = "A single-fault trust or security failure is backed by %s." % evidence.replace("_", " ")
    elif category in _BLOCKING_CATEGORIES:
        score, severity = (0.88 if evidence == "executed_check" else 0.80), "P1"
        reason = "A single-fault %s finding is backed by %s." % (category.replace("_", " "), evidence.replace("_", " "))
        if category in ["bug_or_contract", "convergence_or_lifecycle"]:
            bonus = 0.08 * max(0, composite["corroboration_count"] - 1)
    else:
        score, severity, reason = 0.50, "P2", "This category does not block under the default policy."
    raw_severity = c["raw_severity"]
    if _SEVERITIES.index(severity) < _SEVERITIES.index(raw_severity):
        reason = "Reported impact caps severity at %s (otherwise %s). %s" % (raw_severity, severity, reason)
        severity = raw_severity
    return struct(
        scorer_id = "default-v1",
        score = min(1.0, score + bonus),
        policy_severity = severity,
        blocking = severity in ["P0", "P1"],
        factors = dict(category = category, fault_steps = fault_steps, evidence_kind = evidence, extra_lens_bonus = bonus),
        rationale = reason,
    )


def _evaluate_scorer(scorer, composite, ctx):
    result = scorer(composite, ctx)
    if type(result) != "struct" or type(result.scorer_id) != "string" or not result.scorer_id.strip():
        fail("finding scorer must return a struct with a nonempty scorer_id")
    if (type(result.score) not in ["float", "int"] or not (0 <= result.score and result.score <= 1) or
        result.policy_severity not in _SEVERITIES or type(result.blocking) != "bool" or
        type(result.factors) != "dict" or type(result.rationale) != "string" or not result.rationale.strip()):
        fail("finding scorer returned an invalid policy")
    return dict(scorer_id = result.scorer_id, score = result.score, policy_severity = result.policy_severity, blocking = result.blocking, factors = result.factors, rationale = result.rationale)


def score_composites(composites, ctx, scorer = default_scorer, shadow_scorers = []):
    """Apply only the selected scorer to publication; store shadow outputs separately."""
    result = []
    for composite in composites:
        if composite.get("status") not in _ACTIVE:
            fail("score_composites requires reconciled, active findings")
        policy = _evaluate_scorer(scorer, composite, ctx)
        shadow = {}
        for alternate in shadow_scorers:
            value = _evaluate_scorer(alternate, composite, ctx)
            id = value["scorer_id"]
            if id == policy["scorer_id"] or id in shadow:
                fail("duplicate finding scorer_id: " + id)
            shadow[id] = value
        result.append(dict(composite, policy = policy, shadow_policies = shadow))
    return result


def _markdown(text):
    # Actor prose is text, never a source of Markdown finding tags or mentions.
    text = _one_line(text).replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;").replace("@", "&#64;")
    for char in "\\`*_[]~|".elems():
        text = text.replace(char, "\\" + char)
    return text


def _render_order(composite):
    policy = composite["policy"]
    return (_SEVERITIES.index(policy["policy_severity"]), -policy["score"], composite["finding_key"])


def _render_finding(composite):
    policy = composite["policy"]
    severity = policy["policy_severity"]
    key = _safe_id(composite["finding_key"], _SAFE_ID + ".")
    tag = " [fk:%s]" % key if policy["blocking"] else ""
    loc = composite["location"]
    location = "%s:%d" % (_markdown(loc["path"]), loc["start_line"])
    if loc["end_line"] != loc["start_line"]:
        location += "-%d" % loc["end_line"]
    lines = ["- **%s · %s** (%s)%s" % (severity, _markdown(composite["title"]), location, tag)]
    lines.append("  %s Evidence: %s" % (_markdown(composite["claim"]), _markdown(composite["evidence"])))
    if composite.get("suggestion"):
        lines.append("  Suggestion: " + _markdown(composite["suggestion"]))
    if composite.get("acceptance"):
        a = composite["acceptance"]
        lines.append("  Required: %s. Actual: %s. Acceptance condition: %s" % (_markdown(a["required"]), _markdown(a["actual"]), _markdown(a["acceptance_condition"])))
    if not policy["blocking"] and any([s in ["P0", "P1"] for s in composite["raw_severities"]]):
        lines.append("  Advisory despite reported %s: %s" % ("/".join(composite["raw_severities"]), _markdown(policy["rationale"])))
    return "\n".join(lines)


def render_review(composites, coverage, summary):
    """Forgejo Markdown from active scored composites and lens status, not reports.

    coverage is a mapping of lens name to status (e.g. completed or timed_out).
    No advice or shadow result can produce a blocking marker.
    """
    for c in composites:
        if c.get("status") not in _ACTIVE or not c.get("policy"):
            fail("render_review requires active scored composites")
    blocking, advisory = [], []
    scorers = {}
    collapsed = 0
    for c in sorted(composites, key = _render_order):
        (blocking if c["policy"]["blocking"] else advisory).append(_render_finding(c))
        scorers[c["policy"]["scorer_id"]] = True
        collapsed += len(c["member_fragment_ids"]) - 1
    lenses = ", ".join([_markdown(lens) + ": " + _markdown(coverage[lens]) for lens in sorted(coverage)])
    footer = "Coverage: %s. Dedup: %d duplicate fragment(s) collapsed into %d composite(s). Scorer: %s." % (
        lenses or "none reported", collapsed, len(composites), ", ".join([_markdown(id) for id in sorted(scorers)]) or "not run",
    )
    return "\n\n".join([
        _markdown(summary),
        "### Blocking findings\n\n" + ("\n\n".join(blocking) if blocking else "None."),
        "### Non-blocking advisories\n\n" + ("\n\n".join(advisory) if advisory else "None."),
        footer,
    ])


findings = struct(
    fragment_docs = fragment_docs,
    prior_query = prior_query,
    composite_docs = composite_docs,
    embedding_text = embedding_text,
    merge = merge,
    reconcile_prior = reconcile_prior,
    default_scorer = default_scorer,
    score_composites = score_composites,
    render_review = render_review,
)
