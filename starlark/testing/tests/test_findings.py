"""Exercise the shipped Starlark library through the pinned bundle loader."""

import math
import re

import pytest
from storm_modules import findings, findings_fixture

from firestorm.bundles.review_report import validate_report
from firestorm.bundles.runtime import RuleError


def observation(
    title="Restack skips the review admission gate",
    claim="The stale approval returns before a live-head request reaches admission.",
    *,
    path="starlark/defs/review_turn.star",
    line=193,
    end=None,
    symbol=None,
    related=(),
    category="bug_or_contract",
    evidence_kind="code_trace",
    steps=1,
    raw="P1",
):
    loc = {"path": path, "start_line": line, "end_line": line if end is None else end}
    if symbol:
        loc["symbol"] = symbol
    if related:
        loc["related_paths"] = list(related)
    return {
        "location": loc,
        "classification": {
            "category": category,
            "evidence_kind": evidence_kind,
            "fault_steps": steps,
            "raw_severity": raw,
        },
        "title": title,
        "claim": claim,
        "evidence": "The early return precedes the next state transition.",
    }


def documents(*observations, run="round1", activation="a", head="a" * 40, lens="invariants", pr=1369):
    report = validate_report({"schema_version": 2, "findings": list(observations)})
    provenance = {
        "run_id": run,
        "activation_id": activation,
        "pr": pr,
        "head_sha": head,
        "base_sha": "b" * 40,
        "lens": lens,
        "actor": "review-reader",
        "model": "model-a",
    }
    return findings.fragment_docs(report["findings"], provenance)


def fragment(obs=None, **kwargs):
    return documents(observation() if obs is None else obs, **kwargs)[0]["doc"]


def merged(*fragments):
    return findings.merge(list(fragments))


def scored(*composites):
    result = findings.reconcile_prior(list(composites), [])
    return findings.score_composites(result["composites"], {})


def full_round(directory, run):
    lenses = ("invariants", "tests", "lifecycle", "transactions", "trust", "ui")
    return [
        item["doc"]
        for i, lens in enumerate(lenses)
        for item in documents(
            *(observation(path=f"{directory}/{lens}/job_{j}.py") for j in range(24)),
            activation=f"a{i}",
            lens=lens,
            run=run,
        )
    ]


def read_priors(store, pr=1369, limit=256):
    # The docs contract orders by sort_key DESC before applying LIMIT. Each
    # composite sort key includes its unique doc_id, so there are no ties.
    query = findings.prior_query(pr, limit)
    partition = [d for d in store.values() if d["partition_key"] == query["partition_key"]]
    return [d["doc"] for d in sorted(partition, key=lambda d: d["sort_key"], reverse=True)[: query["limit"]]]


def test_document_contract_and_canonical_embedding_text():
    obs = observation(title="Restack  skips\n review", claim="An exact-head  request is ignored.", symbol="wait_quiet")
    changed = observation(
        title="Restack skips review", claim="An exact-head request is ignored.", symbol="wait_quiet", line=250, raw="P0"
    )
    first, second = documents(obs, changed)
    assert first == documents(obs, changed)[0]
    assert first["doc_id"] == first["doc"]["fragment_id"] == "round1.a.0"
    assert second["doc_id"] == "round1.a.1"
    assert first["partition_key"] == "pr:1369"
    assert first["sort_key"] == "a" * 40
    assert first["schema_ver"] == 2
    assert first["doc"]["actor"] == "review-reader"
    assert (
        first["doc"]["canonical_text"]
        == second["doc"]["canonical_text"]
        == (
            "path: starlark/defs/review_turn.star\nsymbol: wait_quiet\ncategory: bug_or_contract\n"
            "title: Restack skips review\nclaim: An exact-head request is ignored."
        )
    )
    assert findings.prior_query(1369) == {"collection": "finding_composites", "partition_key": "pr:1369", "limit": 256}
    [composite] = scored(*merged(first["doc"]))
    [document] = findings.composite_docs([composite])
    assert document["doc_id"] == composite["finding_key"]
    assert document["partition_key"] == first["partition_key"]
    assert document["sort_key"] == "1:000000000001:" + composite["finding_key"]
    with pytest.raises(RuleError, match="positive PR number"):
        findings.prior_query(0)
    with pytest.raises(RuleError, match="1..256"):
        findings.prior_query(1369, 257)


def test_unavailable_embeddings_merge_real_restack_reports_without_double_counting_a_lens():
    # Firestorm #1369 (afec6005): a patch-equivalent approval shadowed a new
    # exact-head request. Adapt distinct lens descriptions of the same fault.
    invariant = observation(claim="A stale approval returns before a live-head request reaches admission.")
    lifecycle = observation(
        title="Stale approval bypasses admission for a live-head request",
        claim="A stale approval returns before the live-head request enters admission.",
        line=196,
        category="convergence_or_lifecycle",
        raw="P2",
    )
    a, sibling = [d["doc"] for d in documents(invariant, invariant)]
    b = fragment(lifecycle, activation="b", lens="lifecycle")
    distractor = fragment(observation(category="test_coverage_gap"), activation="c", lens="tests")
    result = findings.merge([distractor, b, sibling, a], {a["fragment_id"]: [1, 0]})
    assert result == merged(a, sibling, b, distractor)
    duplicate, independent = result
    assert duplicate["member_fragment_ids"] == [a["fragment_id"], sibling["fragment_id"], b["fragment_id"]]
    assert duplicate["all_locations"] == [a["location"], b["location"]]
    assert duplicate["lenses"] == ["invariants", "lifecycle"]
    assert duplicate["corroboration_count"] == 2
    assert duplicate["raw_severities"] == ["P1", "P2"]
    assert independent["member_fragment_ids"] == [distractor["fragment_id"]]


def cosine_vector(value):
    return [value, math.sqrt(1 - value**2)]


@pytest.mark.parametrize(
    ("path", "line", "relation", "similarity", "expected"),
    [
        ("a.py", 16, False, 0.721, 1),
        ("a.py", 16, False, 0.719, 2),
        ("a.py", 17, False, 0.781, 1),
        ("a.py", 17, False, 0.779, 2),
        ("b.py", 10, True, 0.841, 1),
        ("b.py", 10, True, 0.839, 2),
        ("b.py", 10, False, 0.881, 1),
        ("b.py", 10, False, 0.879, 2),
    ],
)
def test_structural_cosine_thresholds(path, line, relation, similarity, expected):
    a = fragment(observation(path="a.py", line=10, end=11, related=("b.py",) if relation else ()))
    b = fragment(observation(path=path, line=line, title="Different vocabulary", claim="Other words."), activation="b")
    vectors = {a["fragment_id"]: [1, 0], b["fragment_id"]: cosine_vector(similarity)}
    assert len(findings.merge([b, a], vectors)) == expected


def test_cross_file_symbol_domain_gate_and_no_cross_file_lexical_guess():
    primary = fragment(observation(path="view.py", symbol="render"))
    same_symbol = fragment(observation(path="layout.py", symbol="render"), activation="b")
    incompatible = fragment(observation(path="view.py", category="style_or_maintainability"), activation="c")
    vectors = {
        primary["fragment_id"]: [1, 0],
        same_symbol["fragment_id"]: cosine_vector(0.85),
        incompatible["fragment_id"]: [1, 0],
    }
    assert [len(c["member_fragment_ids"]) for c in findings.merge([primary, same_symbol, incompatible], vectors)] == [
        2,
        1,
    ]
    assert len(merged(primary, same_symbol)) == 2


def test_anchor_does_not_chain_and_medoid_refinement_does_not_grow_the_cluster():
    a, b, c, d = [fragment(activation=key) for key in "abcd"]
    vectors = {
        f["fragment_id"]: [math.cos(angle), math.sin(angle)]
        for f, angle in zip([a, b, c, d], [0, 0.35, 0.7, 1.05], strict=True)
    }
    cluster, independent = findings.merge([d, b, c, a], vectors)
    assert cluster["member_fragment_ids"] == [f["fragment_id"] for f in [a, b, c]]
    assert cluster["medoid_fragment_id"] == b["fragment_id"]  # central, but may not recruit d
    assert cluster["fragment_id"] == a["fragment_id"]  # primary evidence stays put
    assert independent["member_fragment_ids"] == [d["fragment_id"]]


def test_pairs_across_vector_tile_boundary_are_not_lost():
    # Each actor is capped at 24 observations; more than 128 is legal across lenses.
    fragments = [fragment(activation=f"a{i:03}") for i in range(129)]
    [result] = findings.merge(fragments, {f["fragment_id"]: [1, 0] for f in fragments})
    assert result["member_fragment_ids"] == [f["fragment_id"] for f in fragments]


def test_bipartite_match_inherits_both_keys_when_a_stronger_edge_needs_reassigning():
    def at(line, activation, run="round1"):
        return fragment(observation(line=line), activation=activation, run=run)

    first, second = scored(*merged(at(10, "a"), at(25, "b")))
    one, two = merged(at(40, "a", run="round2"), at(55, "b", run="round2"))
    result = findings.reconcile_prior([one, two], [first, second], [[0.99, 0.91], [0.97, 0.10]])
    assert result == findings.reconcile_prior([two, one], [second, first], [[0.10, 0.97], [0.91, 0.99]])
    assert [c["finding_key"] for c in result["composites"]] == [second["finding_key"], first["finding_key"]]
    assert all(
        (c["status"], c["rounds_seen"], c["first_seen_round"], c["last_seen_round"]) == ("persisting", 2, 1, 2)
        for c in result["composites"]
    )
    assert result["expired"] == result["recheck_candidates"] == []
    split = findings.reconcile_prior([one, two], [first], [[0.99], [0.97]])
    assert [c["status"] for c in split["composites"]] == ["persisting", "new"]
    assert len({c["finding_key"] for c in split["composites"]}) == 2


def test_reconciliation_tiles_two_full_rounds_and_inherits_moved_finding_keys():
    # Six lenses x 24 observations in each round. The affected files moved,
    # so lexical fallback cannot recover their lineages. Rotate three prior
    # rows to exercise both off-diagonal tiles with asymmetric matches, and
    # leave a match in the tail x tail.
    prior_leads = full_round("old", "round1")
    current_leads = full_round("new", "round2")
    size = len(prior_leads)
    current = merged(*current_leads)
    prior = scored(*merged(*prior_leads))
    expected_keys = [p["finding_key"] for p in prior]
    prior[0], prior[1], prior[128] = prior[1], prior[128], prior[0]
    embeddings = {
        f["fragment_id"]: [int(i == j) for j in range(size)]
        for leads in (prior_leads, current_leads)
        for i, f in enumerate(leads)
    }
    result = findings_fixture.recon_embeddings(current, prior, embeddings)
    assert len(result["composites"]) == size
    assert [c["finding_key"] for c in result["composites"]] == expected_keys
    assert all(c["status"] == "persisting" and c["rounds_seen"] == 2 for c in result["composites"])
    assert result["expired"] == []


def test_reconciliation_vector_lookup_uses_medoids_and_only_missing_pairs_fall_back():
    a, b, c = [fragment(activation=key, run="round2") for key in "abc"]
    vectors = {
        f["fragment_id"]: [math.cos(angle), math.sin(angle)] for f, angle in zip([a, b, c], [0, 0.35, 0.7], strict=True)
    }
    [current] = findings.merge([a, b, c], vectors)
    assert current["medoid_fragment_id"] == b["fragment_id"]
    [previous] = scored(*merged(fragment()))
    prior = [previous]
    # The primary has a strong vector match, but the medoid does not. A present
    # weak cosine rejects the pair even though its lexical match is exact.
    embeddings = {a["fragment_id"]: [1, 0], b["fragment_id"]: [0, 1], previous["medoid_fragment_id"]: [1, 0]}
    result = findings_fixture.recon_embeddings([current], prior, embeddings)
    assert result["composites"][0]["status"] == "new"
    del embeddings[b["fragment_id"]]
    result = findings_fixture.recon_embeddings([current], prior, embeddings)
    assert result["composites"][0]["finding_key"] == previous["finding_key"]
    assert result["composites"][0]["status"] == "persisting"
    with pytest.raises(RuleError, match="either a similarity matrix or embeddings"):
        findings_fixture.recon_embeddings([current], prior, embeddings, [[1.0]])


def test_expire_p1_to_p3_but_carry_prior_p0_until_rechecked():
    inputs = [
        observation(category="security_or_trust", evidence_kind="executed_check", raw="P0"),
        observation(category="build_ci_or_config"),
        observation(category="test_coverage_gap", raw="P0"),
        observation(category="style_or_maintainability"),
    ]
    prior = scored(*merged(*(fragment(o, activation=f"a{i}") for i, o in enumerate(inputs))))
    result = findings.reconcile_prior([], prior)
    [candidate] = result["recheck_candidates"]
    assert candidate["status"] == "recheck_candidate"
    assert candidate["policy"]["policy_severity"] == "P0"
    assert candidate["last_seen_round"] == 1 and candidate["last_round"] == 2
    assert {c["policy"]["policy_severity"] for c in result["expired"]} == {"P1", "P2", "P3"}
    docs = findings.composite_docs([*result["expired"], candidate])
    following = findings.reconcile_prior([], [d["doc"] for d in docs])
    assert following["expired"] == []
    assert following["recheck_candidates"][0]["finding_key"] == candidate["finding_key"]


def test_bounded_prior_read_preserves_all_live_keys_after_a_full_round_of_expiries():
    # Run IDs are opaque. Give the older run larger IDs to force its expiries
    # ahead of the live records if the sort key only uses last_round and ID.
    first = scored(*merged(*full_round("old", "z-run")))
    store = {d["doc_id"]: d for d in findings.composite_docs(first)}
    second = findings.reconcile_prior(merged(*full_round("new", "a-run")), read_priors(store))
    assert len(second["expired"]) == len(second["composites"]) == 144
    active = findings.score_composites(second["composites"], {})
    store.update((d["doc_id"], d) for d in findings.composite_docs([*active, *second["expired"]]))
    assert len(store) == 288
    prior = read_priors(store)
    assert len(prior) == 256

    third = findings.reconcile_prior(merged(*full_round("new", "b-run")), prior)
    assert [c["finding_key"] for c in third["composites"]] == [c["finding_key"] for c in active]
    assert all(c["status"] == "persisting" and c["rounds_seen"] == 2 for c in third["composites"])
    assert third["expired"] == []


def test_prior_read_keeps_pending_rechecks_ahead_of_closed_history_and_retains_recent_resolutions():
    pending, old, verified = scored(
        *merged(
            fragment(observation(category="security_or_trust", evidence_kind="executed_check", raw="P0"), activation="a"),
            fragment(observation(path="retired.py"), activation="b"),
            fragment(observation(path="rechecked.py"), activation="c"),
        )
    )
    pending = {**pending, "status": "recheck_candidate", "last_round": 8}
    old = {**old, "status": "expired", "last_round": 9}
    verified = {**verified, "status": "resolved", "last_round": 10, "resolved_round": 10, "resolved_head_sha": "a" * 40}
    store = {d["doc_id"]: d for d in findings.composite_docs([old, verified, pending])}
    prior = read_priors(store, limit=2)
    assert prior == [pending, verified]
    repeat = merged(fragment(observation(path="rechecked.py", evidence_kind="speculative"), run="later"))
    result = findings_fixture.recon(repeat, prior, None, 12)
    assert [c["finding_key"] for c in result["recheck_candidates"]] == [pending["finding_key"]]
    assert [c["finding_key"] for c in result["oscillation_suppressed"]] == [verified["finding_key"]]


def test_oscillation_needs_a_verified_resolution_old_enough_and_unchanged_span():
    [prior] = scored(*merged(fragment()))
    resolved = {**prior, "status": "resolved", "resolved_round": 2, "last_round": 2, "resolved_head_sha": "b" * 40}
    [doc] = findings.composite_docs([resolved])
    speculative = observation(evidence_kind="speculative")
    [again] = merged(fragment(speculative, run="round4", head="c" * 40))
    unchanged = {prior["finding_key"]: True}
    assert findings_fixture.recon([again], [doc["doc"]], None, 3, unchanged)["oscillation_suppressed"] == []
    assert findings_fixture.recon([again], [doc["doc"]], None, 4)["oscillation_suppressed"] == []
    suppressed = findings_fixture.recon([again], [doc["doc"]], None, 4, unchanged)
    assert suppressed["composites"] == []
    assert suppressed["oscillation_suppressed"][0]["finding_key"] == prior["finding_key"]
    [at_resolution_head] = merged(fragment(speculative, run="round4", head="b" * 40))
    assert findings_fixture.recon([at_resolution_head], [resolved], None, 4)["composites"] == []
    [at_original_head] = merged(fragment(speculative, run="round4", head="a" * 40))
    assert findings_fixture.recon([at_original_head], [resolved], None, 4)["composites"][0]["status"] == "new"
    [moved] = merged(fragment(observation(line=194, evidence_kind="speculative"), run="round4", head="c" * 40))
    assert findings_fixture.recon([moved], [resolved], None, 4, unchanged)["composites"][0]["status"] == "new"
    expired = {**resolved, "status": "expired"}
    assert findings_fixture.recon([again], [expired], None, 4, unchanged)["composites"][0]["status"] == "new"


@pytest.mark.parametrize("evidence_kind", ["executed_check", "code_trace"])
@pytest.mark.parametrize("same_blob", [True, False])
def test_current_evidence_reopens_resolved_identity(evidence_kind, same_blob):
    [prior] = scored(*merged(fragment()))
    resolved = {**prior, "status": "resolved", "resolved_round": 2, "last_round": 2, "resolved_head_sha": "b" * 40}
    current = merged(fragment(observation(evidence_kind=evidence_kind), run="round4", head="c" * 40))
    result = findings_fixture.recon(current, [resolved], None, 4, {prior["finding_key"]: same_blob})
    [reopened] = result["composites"]
    assert reopened["status"] == "persisting" and reopened["finding_key"] == prior["finding_key"]
    assert reopened["rounds_seen"] == 2 and reopened["last_seen_round"] == 4
    assert not result["oscillation_suppressed"] and not result["recheck_candidates"]


@pytest.mark.parametrize(
    ("category", "evidence", "steps", "raw", "lenses", "policy"),
    [
        ("security_or_trust", "executed_check", 1, "P0", 1, "P0"),
        ("security_or_trust", "executed_check", 1, "P1", 1, "P1"),
        ("security_or_trust", "executed_check", 1, "P2", 1, "P2"),
        ("security_or_trust", "code_trace", 1, "P0", 1, "P1"),
        ("security_or_trust", "speculative", 1, "P0", 1, "P3"),
        ("bug_or_contract", "executed_check", 1, "P3", 1, "P3"),
        ("convergence_or_lifecycle", "code_trace", 1, "P0", 1, "P1"),
        ("requirement_drift", "code_trace", 1, "P0", 1, "P1"),
        ("requirement_drift", "executed_check", 3, "P0", 1, "P2"),
        ("build_ci_or_config", "executed_check", 1, "P0", 1, "P1"),
        ("test_integrity", "code_trace", 1, "P0", 1, "P1"),
        ("test_coverage_gap", "executed_check", 2, "P0", 1, "P2"),
        ("race_or_failure_edge", "code_trace", 1, "P0", 1, "P1"),
        ("race_or_failure_edge", "code_trace", 2, "P0", 3, "P2"),
        ("bug_or_contract", "executed_check", 2, "P0", 1, "P1"),
        ("bug_or_contract", "executed_check", 2, "P2", 1, "P2"),
        ("security_or_trust", "executed_check", 2, "P0", 1, "P1"),
        ("security_or_trust", "code_trace", 2, "P0", 2, "P2"),
        ("security_or_trust", "code_trace", 2, "P0", 3, "P1"),
        ("security_or_trust", "code_trace", 2, "P3", 3, "P3"),
        ("security_or_trust", "speculative", 2, "P0", 3, "P3"),
        ("style_or_maintainability", "executed_check", 1, "P0", 1, "P3"),
    ],
)
def test_default_policy_checks_evidence_and_respects_raw_severity_ceiling(category, evidence, steps, raw, lenses, policy):
    obs = observation(category=category, evidence_kind=evidence, steps=steps, raw=raw)
    [composite] = merged(*(fragment(obs, activation=f"a{i}", lens=f"lens{i}") for i in range(lenses)))
    result = findings.default_scorer(composite, {})
    assert result["policy_severity"] == policy
    assert result["blocking"] is (policy in {"P0", "P1"})
    assert result["rationale"]


def test_traced_lost_update_blocks_regardless_of_primary_runtime_category():
    def lost_update(category):
        obs = observation(
            "Concurrent attempts lose a retry increment",
            "Two workers read the same retry count and each writes count plus one, so one attempt is lost.",
            path="watch/retry.py",
            symbol="record_attempt",
            category=category,
            raw="P1",
        )
        obs["evidence"] = (
            "The SELECT and absolute UPDATE are separate transactions; both workers can read the old count."
        )
        return obs

    stale_cursor = observation(
        "Crash and failed cleanup can leave a cursor stale",
        "A crash before checkpointing only loses the cursor if its retry cleanup also fails.",
        path="watch/retry.py",
        line=240,
        category="race_or_failure_edge",
        steps=2,
        raw="P0",
    )
    for category, second in [("race_or_failure_edge", "bug_or_contract"), ("bug_or_contract", "race_or_failure_edge")]:
        primary = fragment(lost_update(category))
        corroborating = fragment(lost_update(second), activation="b", lens="concurrency")
        advisory = fragment(stale_cursor, activation="c", lens="concurrency")
        blocker, note = scored(*merged(primary, corroborating, advisory))
        assert blocker["classification"]["category"] == category
        assert blocker["corroboration_count"] == 2
        assert blocker["policy"]["blocking"] and blocker["policy"]["policy_severity"] == "P1"
        assert not note["policy"]["blocking"] and note["policy"]["policy_severity"] == "P2"
        rendered = findings.render_review([blocker, note], {}, "Checked retry handling.")
        assert re.findall(r"\[fk:([\w.-]+)\]", rendered) == [blocker["finding_key"]]
        assert "Advisory despite reported P0: The finding requires multiple fault steps." in rendered


def test_composite_policy_and_forgejo_render_for_real_finished_command_case():
    # Firestorm #1391 (57ec73ad): closed rows got summarized inputs rather than
    # the command the actor actually submitted. This appears in two lenses.
    path = "src/firestorm/templates/session_pane.html"
    base = observation(
        "Finished rows lose original command",
        "A finished row shows summarized arguments instead of the original command.",
        path=path,
        line=910,
        evidence_kind="executed_check",
        raw="P2",
    )
    same = observation(
        "Finished rows lose the original command",
        "Finished command rows display summarized arguments instead of original arguments.",
        path=path,
        line=913,
    )
    advisory = observation(
        "Add a second display test [fk:fake]",
        "\n@person There is no coverage of a second display case.",
        path=path,
        line=915,
        category="test_coverage_gap",
        raw="P0",
    )
    current = merged(
        fragment(base), fragment(same, activation="b", lens="ui"), fragment(advisory, activation="c", lens="tests")
    )
    active = findings.reconcile_prior(current, [])["composites"]
    scored_by_default = findings_fixture.score(active, "shadow")
    defect, note = scored_by_default
    assert defect["policy"]["score"] == pytest.approx(0.96)
    assert defect["policy"]["factors"]["extra_lens_bonus"] == 0.08
    assert not defect["policy"]["blocking"] and defect["policy"]["policy_severity"] == "P2"
    assert not note["policy"]["blocking"] and note["shadow_policies"]["strict"]["blocking"]
    coverage = {"ui": "completed", "invariants": "completed", "tests": "timed_out"}
    rendered = findings.render_review([note, defect], coverage, "Checked the finished command display.")
    assert rendered == findings.render_review(scored_by_default, coverage, "Checked the finished command display.")
    assert not re.findall(r"(?<!\\)\[fk:([\w.-]+)\]", rendered)
    assert "Reported impact caps severity at P2" in rendered
    assert rendered.count("Finished rows lose") == 1
    assert "### Non-blocking advisories" in rendered
    assert "Advisory despite reported P0: Missing test coverage" in rendered
    assert "@person" not in rendered
    assert "Coverage: invariants: completed, tests: timed\\_out, ui: completed." in rendered
    assert "Dedup: 1 duplicate fragment(s) collapsed into 2 composite(s). Scorer: default-v1." in rendered
    strict = findings_fixture.score(active, "strict")
    rendered_strict = findings.render_review(strict, {}, "Custom policy.")
    assert re.findall(r"\[fk:([\w.-]+)\]", rendered_strict) == [c["finding_key"] for c in strict]
    assert "Scorer: strict." in rendered_strict and "default-v1" not in rendered_strict
    for mode, message in [("duplicate", "duplicate finding scorer_id"), ("invalid", "invalid policy")]:
        with pytest.raises(RuleError, match=message):
            findings_fixture.score(active, mode)


def test_requirement_deficiency_keeps_acceptance_evidence_in_the_composite():
    obs = observation(category="requirement_drift")
    obs["acceptance"] = {
        "required": "An exact-head review before merge",
        "actual": "Only a prior-head approval is available",
        "acceptance_condition": "A request on the live revision starts a review",
    }
    [result] = scored(*merged(fragment(obs)))
    assert result["acceptance"] == obs["acceptance"]
    assert result["policy"]["blocking"]
    rendered = findings.render_review([result], {}, "Acceptance checked.")
    assert "Required: An exact-head review before merge" in rendered
    assert "Acceptance condition: A request on the live revision starts a review" in rendered


def test_invalid_identity_scope_and_unscored_publication_are_refused():
    one = fragment()
    with pytest.raises(RuleError, match="unique fragments from one PR head"):
        merged(one, one)
    with pytest.raises(RuleError, match="unique fragments from one PR head"):
        merged(one, fragment(activation="b", pr=1))
    current = merged(one)
    with pytest.raises(RuleError, match="current-by-prior"):
        findings.reconcile_prior(current, [], [[1.0]])
    with pytest.raises(RuleError, match="active scored composites"):
        findings.render_review(current, {}, "Cannot publish raw merges.")
    assert "0 composite(s). Scorer: not run." in findings.render_review([], {}, "No findings.")
