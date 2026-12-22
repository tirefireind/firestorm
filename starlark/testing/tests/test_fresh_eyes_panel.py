"""Run the packaged panel against pinned Stormfiles and journaled host effects."""

from datetime import UTC, datetime, timedelta
from functools import partial

import pytest
from firestorm_starlark_testing.host_effects import FakeEmbeddings, MemoryHostEffects

from firestorm.bundles.execution import PinnedRules
from firestorm.bundles.manifest import build_stormfile
from firestorm.bundles.review_report import validate_report
from firestorm.bundles.runtime import RuleError
from firestorm.plugins.documents import DocumentStore
from firestorm.plugins.protocol import HostAccess
from firestorm.watch.review_workflow import ReviewRule

NOW = datetime(2026, 1, 2, tzinfo=UTC)
STORM = "fixture"
PREWALK = "prewalk"
LOGIC = "correctness_and_invariants"
TESTS = "tests_and_boundaries"
RECHECK = "p0_recheck"


_CUSTOM_SCORER = """
load("@firestorm//defs:review_panel.star", "fresh_eyes_workflow", "panel_workflow_v2")
load("@firestorm//defs:findings.star", "default_scorer")

def local_scorer(finding, ctx):
    return struct(scorer_id = "local", score = 0.4, policy_severity = "P2", blocking = False,
                  factors = {"round": ctx.round_number}, rationale = "Nonblocking on this project.")

def plan(event, attrs, settled):
    return panel_workflow_v2(event, attrs, settled, scorer = local_scorer, shadow_scorers = [default_scorer])

run = fresh_eyes_workflow(plan)
"""


def _binding(tmp_path, *, policy=None):
    override = ""
    if policy is not None:
        (tmp_path / "policy.star").write_text(policy)
        override = ', workflow = storm.graph_ref(":policy.star", "run")'
    stormfile = tmp_path / "Stormfile"
    stormfile.write_text(
        """
load("@firestorm//defs:review_panel.star", "review_panel")
repo = storm.repo(name = "example", forge = "https://forge.example", repo = "project/source", clone = "ssh://git@forge.example/project/source.git")
identity = storm.identity(login = "critic", token = storm.env_secret("FORGE_TOKEN"))
"""
        + f'target = review_panel(name = "panel", repo = repo, identity = identity, version = 2{override})\n'
        + """
storm.apply([storm.flowset(name = "reviews", flows = [target], triggers = [
    storm.trigger(target = target, source = source.forgejo_pulls(repo, identity),
                  on = [storm.timer(every = duration.minutes(1))]),
])])
"""
    )
    bundle = build_stormfile(stormfile)
    [target] = bundle.named_targets("panel")
    return ReviewRule(bundle, target, PinnedRules(bundle), target["attr"]["workflow"])


def _finding(title, claim, *, line=10, category="bug_or_contract", kind="code_trace", raw="P1"):
    return {
        "title": title,
        "claim": claim,
        "evidence": "Check of boundary behavior at the cited span.",
        "location": {"path": "queue.py", "start_line": line, "end_line": line},
        "classification": {"category": category, "evidence_kind": kind, "fault_steps": 1, "raw_severity": raw},
    }


DROP = _finding("Dropped acknowledgment", "Lost acknowledgments leave completions pending forever.")
COSINE = _finding("Worker never retires", "A finished delivery stays in the running set.", line=13)
LEXICAL = _finding("Acknowledgment dropped", "Lost completions leave acknowledgments pending forever.", line=12)
CRITICAL = _finding(
    "Cross-tenant visibility",
    "A reader sees another tenant's final total.",
    line=31,
    category="security_or_trust",
    kind="executed_check",
    raw="P0",
)


def _embedding_text(finding):
    return (
        f"path: queue.py\nsymbol: \ncategory: {finding['classification']['category']}\n"
        f"title: {finding['title']}\nclaim: {finding['claim']}"
    )


def _event(run, *, blob="first"):
    return {
        "run_id": run,
        "pr": {"number": 1, "head_sha": run},
        "change": {
            "base_sha": "base",
            "patch": {
                "from_sha": "base",
                "to_sha": run,
                "files": [{"path": "queue.py", "status": "M"}],
                "text": "full pinned diff",
                "truncated": False,
            },
            "head_blobs": {"queue.py": blob},
        },
    }


def _settled(run, lens, findings=(), **report):
    return {
        "state": "reported",
        "activation_id": f"{run}-{lens}",
        "report": validate_report(
            {
                "schema_version": 2,
                "findings": list(findings),
                **report,
            }
        ),
    }


def _prewalk(run):
    return {PREWALK: {"state": "completed", "activation_id": f"{run}-{PREWALK}"}}


def _reports(run, left=(), right=()):
    return {**_prewalk(run), LOGIC: _settled(run, LOGIC, left), TESTS: _settled(run, TESTS, right)}


def _round(host, binding, run, *, blob="first"):
    host.start(STORM, run)
    def replay(*, actor_results=None):
        plan = host.replay(STORM, run, NOW, partial(binding.plan, _event(run, blob=blob)), actor_results=actor_results)
        for publication in plan["publications"]:
            if publication["publish"]:
                # This fixture accepts the publication; the real watch tests
                # exercise the receipt and its live-mode/snapshot guards.
                result = publication["result"]
                with host.db:
                    docs = DocumentStore(host.q, HostAccess(frozenset(), lambda _: False, storm_id=STORM), run, NOW)
                    docs.put("finding_rounds", [{
                        "doc_id": "pr:1", "partition_key": "pr:1", "schema_ver": 2,
                        "doc": {"run_id": run, "round": result["finding_round"]},
                    }])
        return plan

    return replay


def _published(plan, verdict, *, publish=True):
    [publication] = plan["publications"]
    assert publication["publish"] is publish
    assert publication["result"]["verdict"] == verdict
    return publication["result"]


def test_fresh_eyes_routes_ui_changes_and_uses_mixed_models(tmp_path):
    binding = _binding(tmp_path)
    event = _event("head1")
    patch = event["change"]["patch"]

    def offers(*paths):
        patch["files"] = [{"path": path, "status": "M"} for path in paths]
        return binding.plan(event, _prewalk(event["run_id"]))["actors"]

    assert set(offers("projects/firestorm/pi/src/index.ts")) == {PREWALK, LOGIC, TESTS}
    for path in (
        "templates/pane.j2", "web/static/js/pane.js", "web/static/pane.ts",
        "web/index.html", "web/meta.html.j2", "web/pane.tsx", "web/pane.jsx", "web/pane.css",
    ):
        assert "ui_and_live_state" in offers(path), path

    roster = offers("templates/pane.j2", "worker.go", "db/migration.sql", "rules.star")
    expected_models = {
        LOGIC: "gpt-6.1-terra",
        TESTS: "gpt-6-luna",
        "lifecycle_and_concurrency": "gpt-6.1-terra",
        "sql_and_transactions": "gpt-6.1-terra",
        "security_and_capabilities": "gpt-6.1-terra",
        "ui_and_live_state": "gpt-6-luna",
    }
    assert set(roster) == {PREWALK, *expected_models}
    for lens, name in expected_models.items():
        offer = roster[lens]
        assert offer["fork_from"] == PREWALK
        model = offer["actor"]["model"]
        assert (model["provider"], model["model"], model["thinking"], model["tier"]) == (
            "openai", name, "high", "workhorse",
        )


@pytest.mark.parametrize("report_fields", [
    {"limitations": ["Build not run."]},
    {"limitations": ["Build not run."], "incomplete": False},
    {"incomplete": True},
])
def test_required_lens_only_withholds_verdict_for_explicit_incompleteness(tmp_path, report_fields):
    binding = _binding(tmp_path)
    with MemoryHostEffects() as host:
        replay = _round(host, binding, "head1")
        reports = _reports("head1")
        reports[LOGIC] = _settled("head1", LOGIC, **report_fields)
        complete = not report_fields.get("incomplete")
        result = _published(replay(actor_results=reports), "approve" if complete else "no_verdict", publish=complete)
        assert result["coverage"][LOGIC] == ("reported" if complete else "incomplete")


def test_fresh_rounds_merge_cosine_fall_back_expire_and_target_critical_rechecks(tmp_path):
    binding = _binding(tmp_path)
    vectors = FakeEmbeddings(
        {_embedding_text(f): [0, 1] if f is CRITICAL else [1, 0] for f in (DROP, COSINE, CRITICAL)}
    )
    with MemoryHostEffects(embeddings=vectors) as host:
        first = _round(host, binding, "head1")
        phase_zero = first()
        assert list(phase_zero["actors"]) == [PREWALK] and phase_zero["suspended"]
        offered = first(actor_results=_prewalk("head1"))["actors"]
        assert list(offered) == [PREWALK, LOGIC, TESTS]
        assert offered[PREWALK] == phase_zero["actors"][PREWALK]
        assert offered[LOGIC]["inputs"]["patch"] == _event("head1")["change"]["patch"]
        reports = _reports("head1", [DROP, CRITICAL], [COSINE])
        plan = first(actor_results=reports)
        published = _published(plan, "request_changes")
        by_category = {f["classification"]["category"]: f for f in published["findings"]}
        defect = by_category["bug_or_contract"]
        critical = by_category["security_or_trust"]
        assert defect["lenses"] == [LOGIC, TESTS]
        assert defect["corroboration_count"] == 2
        assert critical["policy"]["policy_severity"] == "P0"
        assert f"[fk:{defect['finding_key']}]" in published["body"]
        assert len(vectors.calls) == 1
        host.embeddings = None

        # Matching the prior P0's claim is not evidence that it still holds on this head.
        speculative = {
            **CRITICAL,
            "classification": {**CRITICAL["classification"], "evidence_kind": "speculative"},
            "evidence": "Could still happen; not verified on this head.",
        }
        confirmation = {
            "finding_key": critical["finding_key"],
            "disposition": "confirmed",
            "evidence": "Still returned.",
        }
        for head, recheck in (
            ("expired", {"state": "expired"}),
            ("incomplete", _settled("incomplete", RECHECK, rechecks=[confirmation], incomplete=True)),
        ):
            attempt = _round(host, binding, head)
            inconclusive = _published(
                attempt(actor_results={**_reports(head, [speculative]), RECHECK: recheck}),
                "no_verdict",
                publish=False,
            )
            assert inconclusive["coverage"][RECHECK] == "incomplete"

        second = _round(host, binding, "head2")
        reports2 = _reports("head2", [speculative], [LEXICAL])
        waiting = second(actor_results=reports2)
        assert waiting["suspended"]
        assert waiting["publications"] == []
        recheck = waiting["actors"][RECHECK]
        assert "fork_from" not in recheck and "prewalk_forked" not in recheck["inputs"]
        assert recheck["actor"]["budget"]["elapsed"]["seconds"] < 600
        assert [c["finding_key"] for c in recheck["inputs"]["candidates"]] == [critical["finding_key"]]
        reports2[RECHECK] = _settled("head2", RECHECK, rechecks=[confirmation], limitations=["Build not run."])
        persisted = _published(second(actor_results=reports2), "request_changes")
        active = {f["finding_key"]: f for f in persisted["findings"]}
        assert active[defect["finding_key"]]["status"] == "persisting"  # lexical across rounds
        assert active[defect["finding_key"]]["rounds_seen"] == 2
        assert len(persisted["findings"]) == len(active) == 2
        assert active[critical["finding_key"]]["policy"]["policy_severity"] == "P0"
        assert active[critical["finding_key"]]["rounds_seen"] == 2
        assert active[critical["finding_key"]]["evidence"] == "Still returned."

        third = _round(host, binding, "head3", blob="fixed")
        resolution = {**confirmation, "disposition": "resolved", "evidence": "Current trace stops before the read."}
        settled3 = {**_reports("head3"), RECHECK: _settled("head3", RECHECK, rechecks=[resolution])}
        cleared = _published(third(actor_results=settled3), "approve")
        assert cleared["findings"] == []
        assert cleared["expired"] == [defect["finding_key"]]
        assert cleared["resolved"] == [critical["finding_key"]]

        fourth = _round(host, binding, "head4", blob="fixed")
        _published(fourth(actor_results=_reports("head4")), "approve")
        fifth = _round(host, binding, "head5", blob="fixed")
        suppressed = _published(fifth(actor_results=_reports("head5", [speculative])), "approve")
        assert suppressed["oscillation_suppressed"] == [critical["finding_key"]]

        # A caller-only change restores the defect without modifying the cited file.
        sixth = _round(host, binding, "head6", blob="fixed")
        reopened = _published(sixth(actor_results=_reports("head6", [CRITICAL])), "request_changes")
        assert not reopened["oscillation_suppressed"]
        [recurrence] = reopened["findings"]
        assert recurrence["finding_key"] == critical["finding_key"]
        assert recurrence["policy"]["policy_severity"] == "P0"

        seventh = _round(host, binding, "head7", blob="fixed")
        waiting = seventh(actor_results=_reports("head7"))
        assert waiting["suspended"] and not waiting["publications"]
        assert [c["finding_key"] for c in waiting["actors"][RECHECK]["inputs"]["candidates"]] == [critical["finding_key"]]

        # Replaying against the old receipts neither calls embeddings nor reads the new round pointer.
        replay = host.replay(
            STORM, "head1", NOW + timedelta(days=1), partial(binding.plan, _event("head1")), actor_results=reports
        )
        assert replay == plan
        assert len(vectors.calls) == 1


def test_stormfile_scorer_override_and_shadow_policy_with_intra_round_lexical_fallback(tmp_path):
    binding = _binding(tmp_path, policy=_CUSTOM_SCORER)
    with MemoryHostEffects() as host:
        first = _round(host, binding, "head1")
        settled = _reports("head1", [DROP], [LEXICAL])
        result = _published(first(actor_results=settled), "approve")
        [composite] = result["findings"]
        assert composite["lenses"] == [LOGIC, TESTS]
        assert composite["policy"]["scorer_id"] == "local"
        assert composite["shadow_policies"]["default-v1"]["blocking"] is True
        assert "[fk:" not in result["body"]
        second = _round(host, binding, "head2")
        result = _published(second(actor_results=_reports("head2", right=[LEXICAL])), "approve")
        [persisting] = result["findings"]
        assert persisting["finding_key"] == composite["finding_key"]
        assert persisting["policy"]["factors"]["round"] == 2


@pytest.mark.parametrize(
    ("plan", "message"),
    [
        ("dict(actors = [], host_effects = {}, publication = None)", "must make progress"),
        (
            'dict(actors = [], host_effects = {"q": dict(effect = "docs_get", args = {})}, publication = None)',
            "must match a declared handoff signature",
        ),
        (
            (
                'dict(actors = [], host_effects = {"q": dict(effect = "docs_get", '
                'args = dict(collection = "test", doc_id = "round"))}, publication = {})'
            ),
            "cannot publish with unsettled futures",
        ),
        (
            'dict(actors = [], host_effects = {"q": dict(effect = "docs_put", '
            'args = dict(collection = "finding_rounds", documents = [dict(doc_id = "pr:1")]))}, publication = None)',
            "only live publication may advance a live finding round",
        ),
    ],
)
def test_panel_refuses_invalid_plans_before_dispatch(tmp_path, plan, message):
    binding = _binding(tmp_path, policy=f"""
load("@firestorm//defs:review_panel.star", "fresh_eyes_workflow")

def plan(event, attrs, settled):
    return {plan}

run = fresh_eyes_workflow(plan)
""")
    with pytest.raises(RuleError, match=message):
        binding.plan(_event("unsettled"), {})
