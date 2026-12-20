"""Replay the deployed source-review policy pin without actors or forge writes."""

import os
from pathlib import Path

import pytest
from firestorm.testing.scenario_log import assert_effects, replay

from firestorm.bundles.binding import applied_chart, trigger_config
from firestorm.bundles.continuation_replay import DeliveryReplay, MissingDeliveryEvidence
from firestorm.bundles.manifest import build_stormfile, read, write
from firestorm.bundles.review_report import validate_report
from firestorm.bundles.rule_graph import RuleGraph
from firestorm.bundles.runtime import FlowHost, record
from firestorm.bundles.stormfile import library_loader
from firestorm.bundles.topology import analyze_bundle
from firestorm.plugins.protocol import HostAccess
from firestorm.statechart import StateChart
from firestorm.watch.review_continuation import STATUS, VERDICTS, ContinuationPolicy
from firestorm.watch.review_publication import PublicationError
from firestorm.watch.review_publication import bind as bind_publication

HEAD, BASE, MOVED = (digit * 40 for digit in "abc")
NUMBER = 1209
REVIEWER = "claude-reviewer"
AUTHOR = "claude"
BRANCH = "arrdem/replay-example"


def review_publication(bundle, target):
    # source-review runs a standalone critic on trunk today. Simulate its report
    # with the shipped panel implementation from the same pinned review module,
    # using the applied critic as the only panelist. This is not a panel rollout.
    host = FlowHost(bundle, {"kind": "function", "label": "@firestorm//defs:review.star", "name": "review_workflow"})
    actor = target["attr"]["critic"]
    attrs = {"workflow_options": record(reviewers=[record(name="critic", actor=actor)])}
    patch = {"from_sha": BASE, "to_sha": HEAD, "files": [{"path": "docs/guide.md"}]}
    event = {
        "pr": {"number": NUMBER, "head_sha": HEAD, "base_ref": "trunk"},
        "change": {"patch": patch},
        "manifest_id": bundle.manifest_id,
    }
    report = {"state": "reported", "report": validate_report({"schema_version": 1, "findings": [], "checks": []})}
    log = [
        {"kind": "facts", "event": event},
        {"kind": "reply", "key": "critic", "result": report},
    ]
    [offer], [publication] = replay(host, log, attrs=attrs)
    assert offer["kind"] == "actor" and offer["key"] == "critic"
    assert offer["request"]["actor"] == actor
    assert offer["request"]["inputs"]["patch"]["to_sha"] == HEAD
    assert (publication["kind"], publication["publish"], publication["result"]["verdict"]) == (
        "publication",
        True,
        "approve",
    )


def observed(facts, intent):
    return {"version": 3, "facts": facts, "outcome": intent}


@pytest.fixture(params=[False, True], ids=["direct-landing", "aliased-landing"])
def source_pin(tmp_path, request):
    root = Path(os.environ["TEST_SRCDIR"]) / os.environ["TEST_WORKSPACE"]
    config = root / ".firestorm"
    if request.param:
        checkout = tmp_path / ".firestorm"
        checkout.mkdir()
        for name in ("Stormfile", "campaign.bzl", "_landing.star"):
            source = (config / name).read_text()
            if name == "_landing.star":
                source = source.replace("source_landing = storm.rule(", "landing_rule = storm.rule(")
                source += "\nsource_landing = landing_rule\n"
            (checkout / name).write_text(source)
        config = checkout
    bundle = read(write(build_stormfile(config / "Stormfile"), tmp_path / "pin"))
    [deployment] = bundle.manifest["flowsets"]
    [target] = [flow for flow in deployment["flows"] if flow["name"] == "source-review"]
    return bundle, deployment, target


def test_source_review_rule_reachability_and_lease_ceiling(source_pin):
    bundle, deployment, target = source_pin
    applied = analyze_bundle(bundle).targets[target["name"]]
    bindings = {slot.symbol: slot for slot in applied.slots if slot.graph is not None}
    assert applied.deployment == deployment["name"]
    assert [(trigger["source"]["kind"], [on["kind"] for on in trigger["on"]]) for trigger in applied.triggers] == [
        ("forgejo_pulls", ["timer", "webhook"]),
    ]
    assert all(ref["kind"] == "graph_ref" for ref in target["decisions"].values())
    assert {ref["name"] for ref in target["decisions"].values()} <= bindings.keys()
    landing = bindings["source_landing"]
    assert landing.path == ("decisions", "landing")
    assert landing.digest == bundle.manifest["modules"][landing.label]
    assert landing.graph.analysis.edges == {("campaign", "readiness")}
    assert not landing.graph.analysis.effects  # A squash request never receives the protected credential.
    turn = bindings["review_turn"].graph
    assert turn.reachable("scope").states == {"scope", "wait_hold", "wait_quiet", "posted", "follow_up", "review"}
    assert turn.reachable("admit_offer").states == {"admit_offer"}

    publication = bindings["review_publication"].graph
    assert publication.reachable(cases={0: "settle"}).states == {"run", "settle"}
    assert not publication.reachable(cases={0: "settle"}).effects
    writes = publication.reachable(cases={0: "plan"})
    assert writes.edges == {("run", "plan"), ("plan", "post_review")}
    requirement = writes.effects["post_review"]
    assert (requirement.plugin, requirement.signature.grant, requirement.signature.lease) == (
        "forgejo",
        "publish_review",
        "review_head",
    )
    with pytest.raises(PermissionError, match="publish_review"):
        writes.check(HostAccess(frozenset(), lambda _: True))
    no_lease = HostAccess(frozenset({"publish_review"}), lambda _: False)
    with pytest.raises(PermissionError, match="review_head"):
        writes.check(no_lease)

    assert set(bindings["on_verdict"].graph.analysis.effects) == {"repair_enqueue", "repair_consult_owner"}
    assert set(bindings["arbitrate_offers"].graph.analysis.effects) == {"repair_select_offer"}
    repair = bindings["repair_step"].graph
    pickup = repair.reachable(cases={0: "pickup"})
    assert set(pickup.effects) == {"repair_send", "repair_defer"}
    with pytest.raises(PermissionError, match="repair_message"):
        pickup.check(HostAccess(frozenset({"send_repair_message", "write_repair_state"}), lambda lease: lease == "repair_slot"))
    assert set(repair.reachable(cases={0: "delivery_result"}).effects) == {
        "repair_open_circuit", "repair_retry", "repair_settle",
    }

    posts = []

    class Forge:
        def post_review(self, number, **fields):
            posts.append((number, fields))
            return "receipt"

    policy = bind_publication(bundle, target)
    facts = dict.fromkeys(("wip", "human_hold", "activation_hold", "circuit_open", "dry_run", "write_attempted"), False)
    intent, trace = policy.decide("plan", facts | {
        "snapshot": "live", "acceptance": None, "publish": True, "verdict": "approve",
        "reviews": [], "reviews_complete": True,
    })
    assert intent == {"action": "post"}
    fields = {"number": NUMBER, "event": "APPROVED", "commit_id": HEAD, "body": "review"}
    with pytest.raises(PublicationError, match="inputs do not match"):
        policy.bind_post(trace, Forge(), **fields, extra=None)
    post = policy.bind_post(trace, Forge(), **fields)
    with pytest.raises(PermissionError, match="review_head"):
        post(no_lease)
    assert posts == []
    access = HostAccess(no_lease.grants, lambda lease: lease == "review_head")
    writes.check(access)
    assert post(access) == "receipt"
    assert posts == [(NUMBER, {key: value for key, value in fields.items() if key != "number"})]


@pytest.mark.parametrize(
    ("graph", "error"),
    [
        ('{"run": storm.node(leaf, Text, next = ["run"])}', "cyclic graph"),
        ('{"run": storm.node(leaf, Text), "unused": storm.node(leaf, Text)}', "unreachable graph nodes"),
        (
            '{"run": storm.node(leaf, Text, handoffs = {"post": "write"}), "write": storm.effect("unregistered")}',
            "unknown plugin effect",
        ),
    ],
)
def test_invalid_rule_graphs_fail_before_the_runtime(graph, error):
    source = f"""
Text = storm.provider("string")
def leaf():
    fail("abstract interpretation must never invoke the leaf")
rule = storm.rule(name = "bad-rule", graph = {graph})
"""
    with pytest.raises(ValueError, match=error):
        RuleGraph({"kind": "graph_ref", "label": ":bad.star", "name": "rule"}, library_loader({":bad.star": source}))


def test_graph_trace_reloads_the_export_not_the_rule_display_name():
    source = """
def hold():
    return step.wait(turn = "director", reason = "pinned policy")

landing = storm.rule(name = "my-landing", decision = True, graph = {
    "run": storm.node(hold, storm.provider("dict")),
})
"""
    chart = StateChart.from_source(source, "landing")
    result = chart.decide()
    trace = chart.trace(result)
    assert trace.chart == chart.trace_attempt(disposition="held").chart == "landing"
    reloaded = StateChart.from_definition(trace.definition, trace.chart)
    assert reloaded.trace(reloaded.decide()) == trace


def test_source_review_pin_from_admission_to_landing(source_pin):
    bundle, deployment, target = source_pin
    [trigger] = [trigger for trigger in deployment["triggers"] if trigger["target"] == target["name"]]
    config = trigger_config(target, trigger)
    decisions = target["decisions"]
    turn = applied_chart(bundle, decisions["turn"])
    policy = {
        "reviewer_login": config.login,
        "hold_labels": target["attr"]["hold_labels"],
        "quiet_seconds": target["attr"]["quiet"]["seconds"],
    }
    pull = {"number": NUMBER, "author": AUTHOR, "head_sha": HEAD}
    assert_effects(
        (
            [result["turn"], result["dispatch"]]
            for result in (turn.decide(pull | {"head_age_seconds": age}, policy) for age in (59, 60))
        ),
        [["settling", False], ["reviewer", True]],
    )
    review_publication(bundle, target)

    # A publication intent is not an approval. The subsequent sweep has a
    # simulated independent Forgejo review and separate status acknowledgments.
    approval = {"user": REVIEWER, "state": "APPROVED", "commit_id": HEAD, "dismissed": False}
    indexed_reviews = [approval | {"index": 0}]
    contexts = [
        {"context": name, "status": "success"}
        for name in ("Bazel Test / test (pull_request)", "Bazel Test / workspace (pull_request)")
    ]
    continuation = ContinuationPolicy.bind(bundle, target)
    projection = {
        "review": "success",
        "description": "Approved at head",
        "ready": "success",
        "index": None,
        "reason": "Technical review, acceptance (if present), and repository CI passed",
    }
    status = "success"
    prefix = [
        (
            continuation.verdicts,
            VERDICTS,
            {"stage": "sweep", "reviewer": config.login, "inputs": [indexed_reviews, HEAD, []]},
            0,
        ),
        (
            continuation,
            "entry",
            {"observed": True, "has_review_evidence": True, "recovering": False, "rebased": False},
            "project",
        ),
        (continuation, "checks", {"contexts": contexts}, []),
        (continuation, "acceptance", {"required": False}, None),
        (
            continuation.status,
            STATUS,
            {"inputs": [indexed_reviews, AUTHOR, config.login, status, projection["description"], status, None, True]},
            projection,
        ),
        (
            continuation,
            "ready",
            {"projection": projection, "mergeable": True, "review_ack": True, "acceptance_ack": True, "ci": status},
            [status, projection["reason"]],
        ),
        (
            continuation,
            "route",
            {"protected": True, "integration": False, "ready": status, "status_attempted": status},
            "protected",
        ),
    ]

    def replay_prefix():
        delivery = DeliveryReplay()
        for hook, phase, facts, intent in prefix:
            _, result, refused = delivery.run(hook, phase, observed({"origin": "sweep", **facts}, intent))
            assert not refused, phase
            assert result == intent, phase
        return delivery

    landing = applied_chart(bundle, decisions["landing"])
    assert landing.name == "source_landing"
    pins = {
        "repo": config.repo_key,
        "pr": NUMBER,
        "head_ref": BRANCH,
        "head_sha": HEAD,
        "base_ref": "trunk",
        "base_sha": BASE,
    }
    scope = pins | {
        "job": target["name"],
        "reviewer": config.login,
        "author": AUTHOR,
        "trusted_ref": config.trusted_ref,
        "head_repo": "arrdem/source",
        "base_repo": "arrdem/source",
        "open": True,
        "mergeable": True,
    }
    settled = scope | {
        "detailed": True,
        "ancestry": "independent",
        "direct_approval": True,
        "reviews": [approval],
        "contexts": contexts
        + [{"context": name, "status": status} for name in ("firestorm/review", "firestorm/ready")],
    }
    scope_intent = landing.decide(scope)
    settled_intent = landing.decide(settled)
    trace = landing.trace(settled_intent)
    assert trace.chart == "source_landing"
    reloaded = StateChart.from_definition(trace.definition, trace.chart)
    assert reloaded.trace(reloaded.decide(settled)) == trace
    assert scope_intent["action"] == "observe"
    assert settled_intent["action"] == "squash"
    assert settled_intent["landing"] == pins | {"method": "squash"}
    receipt = observed({"origin": "sweep", "route": "protected", "outcome": "merged"}, "reconcile")

    delivery = replay_prefix()
    delivery.run(landing, "scope", observed(scope, scope_intent))
    delivery.run(landing, "settled", observed(settled, settled_intent))
    assert delivery.run(continuation, "receipt", receipt)[1] == "reconcile"

    # An otherwise green observation cannot carry an approval over to a new tip.
    stale = landing.decide(settled | {"head_sha": MOVED})
    assert stale["action"] == "wait"
    assert stale["reason"] == "Waiting for an independent approval at the live head"
    assert not stale.get("landing")

    # Replay the same prefix with the source_landing override absent. It
    # diverges at scope; neither detailed evidence nor the squash receipt is
    # available to a policy that never requested it.
    director = applied_chart(
        bundle,
        {
            "kind": "graph_ref",
            "label": "@firestorm//defs:landing.star",
            "name": "director_landing",
        },
    )
    alternative = replay_prefix()
    assert alternative.run(director, "scope", observed(scope, scope_intent))[1]["action"] == "director"
    with pytest.raises(MissingDeliveryEvidence, match="no receipt for changed scope intent"):
        alternative.run(director, "settled", observed(settled, settled_intent))
    with pytest.raises(MissingDeliveryEvidence, match="no receipt for changed scope intent"):
        alternative.run(continuation, "receipt", receipt)
