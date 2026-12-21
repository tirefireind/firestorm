"""Replay the deployed source-review policy pin without live actors or Forgejo writes."""

import asyncio
import os
from datetime import timedelta
from pathlib import Path

import pytest
from firestorm.testing.scenario_log import assert_effects
from pin_conformance import assert_review_sweep
from watch_rig import NOW, FakeCheckout, FakeForgejo, Runners, pull

from firestorm.bundles.binding import applied_chart, trigger_config
from firestorm.bundles.continuation_replay import DeliveryReplay, MissingDeliveryEvidence
from firestorm.bundles.manifest import build_stormfile, install, read, write
from firestorm.bundles.rule_graph import RuleGraph
from firestorm.bundles.stormfile import library_loader
from firestorm.bundles.topology import analyze_bundle
from firestorm.driver.scheduler import DispatchStore
from firestorm.plugins.protocol import HostAccess
from firestorm.statechart import StateChart
from firestorm.store import Store
from firestorm.watch.review_continuation import STATUS, VERDICTS, ContinuationPolicy
from firestorm.watch.review_publication import PublicationError
from firestorm.watch.review_publication import bind as bind_publication
from firestorm.watch.service import WatchService

HEAD, BASE, MOVED, FORMER = (digit * 40 for digit in "abcd")
NUMBER = 1209
REVIEWER = "claude-reviewer"
AUTHOR = "claude"
BRANCH = "arrdem/replay-example"


def replay_standalone_critic(instance, bundle, config, *, restacked, hold, quiet):
    # Run the actual sweep, offer/grant, and publication against simulated
    # Forgejo, Git, and runner boundaries. Install the unmodified source pin.
    environ = {key: "test-token" for key in ("FIRESTORM_AUTHOR_TOKEN", "FIRESTORM_REVIEWER_TOKEN")}
    install(bundle, instance, environ=environ, now=NOW)
    web = Store(instance / "web.sqlite3", seed_demo=False)
    web.register_bundle_job(
        config.id, config.id, f"forgejo:{config.repo}", project=config.repo, forge=config.forgejo_url
    )
    cases = DispatchStore(instance / "dispatch.sqlite3").watches
    cases.ensure(config.id)
    pr = pull(
        NUMBER,
        author=AUTHOR,
        head_sha=HEAD,
        head_ref=BRANCH,
        head_repo=config.repo,
        base_repo=config.repo,
        base_sha=BASE,
        mergeable=True,
        updated_at=NOW,
    )
    forge = FakeForgejo([pr])
    checkout = FakeCheckout(forge, instance)
    runners = Runners(instance)
    service = WatchService(
        config.id,
        store=cases,
        web_store=web,
        manager=runners,
        instance_root=instance,
        environ=environ,
        forge=lambda *_: forge,
        checkout=lambda *_: checkout,
        driver=runners.driver,
        runner_ready_timeout=1,
    )

    def sweep(after):
        web.submit_watch_trigger(config.id, source="scenario")
        result = asyncio.run(service.run_once(now=NOW + timedelta(seconds=after)))
        assert not result.get("fault") and not result["sweep"]["error"], result
        return result

    def turn_reason():
        [row] = cases.status(config.id)["pulls"]
        return row["reason"]

    if restacked:
        forge.review(NUMBER, config.login, "APPROVED", FORMER)
        edge = {"watch_id": config.id, "pr": NUMBER, "head_sha": FORMER, "base_sha": BASE}
        cases.q.remember_rebase(**edge, span=1, updated_at=NOW.isoformat())
        cases.q.finish_rebase(
            **edge, state="published", detail="pushed", updated_at=NOW.isoformat(), activation_id=None
        )
        cases.q.record_rebase_publication(**edge, repo_key=config.repo_key, new_head_sha=HEAD, patch_equivalent=1)
    assert sweep(0)["sweep"]["dispatched"] == []
    assert service.bound.bundle.manifest_id == bundle.manifest_id
    assert service.bound.rule_workflow is None  # No panel/future on this pin.
    if restacked:
        assert turn_reason() == f"approved at patch-equivalent head {FORMER[:10]}"
        # The supervisor's authorized ingress has already put the request in the watch inbox.
        cases.request_review(
            config.id, NUMBER, requester="owner", agent_id="head:owner", note="Review live head", now=NOW
        )
        forge.add_label(NUMBER, hold)
        assert sweep(quiet)["sweep"]["dispatched"] == []
        assert turn_reason() == f"held: labelled {hold}"
        assert not runners.launched and not forge.posted
        forge.remove_label(NUMBER, hold)
        grant_at = quiet + 1
    else:
        assert sweep(quiet - 1)["sweep"]["dispatched"] == []
        assert turn_reason() == "head changed recently"
        grant_at = quiet

    dispatched = sweep(grant_at)["sweep"]["dispatched"]
    assert len(dispatched) == 1, f"expected one standalone dispatch, got {dispatched}: {turn_reason()}"
    [activation] = dispatched
    [launch] = runners.launched
    assert (launch["activation_id"], launch["role"], launch["task_ref"]) == (
        activation,
        "critic",
        f"pr:{NUMBER}@{HEAD}",
    )
    [(_, checked_out)] = checkout.prepared
    assert checked_out == HEAD
    if restacked:
        assert "Review live head" in runners.prompts[activation]
    # Report against the launched task, not a separately supplied head fixture.
    task, head = launch["task_ref"].split("@")
    web.record_pr_review(
        command_id="scenario-review",
        activation_id=activation,
        pr=int(task.removeprefix("pr:")),
        head_sha=head,
        verdict="approve",
        body="No blocking findings.",
        summary="Approved.",
        checks=[],
    )
    result = sweep(grant_at + 1)
    assert [(row["activation_id"], row["state"]) for row in result["collected"]] == [(activation, "posted")]
    [receipt] = forge.posted
    assert (receipt["pr"], receipt["event"], receipt["commit_id"]) == (NUMBER, "APPROVED", HEAD)
    assert result["sweep"]["dispatched"] == []
    assert turn_reason() == "approved at head"
    return [
        {"user": review.user, "state": review.state, "commit_id": review.commit_id, "dismissed": review.dismissed}
        for review in forge.reviews(NUMBER)
    ]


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
    built = build_stormfile(config / "Stormfile")
    bundle = read(write(built, tmp_path / "pin"))
    assert bundle.manifest_id == built.manifest_id
    [deployment] = bundle.iter_deployments()
    [target] = [target for target in deployment.targets if target["name"] == "source-review"]
    return bundle, deployment, target


def test_source_review_rule_reachability_and_lease_ceiling(source_pin):
    bundle, deployment, target = source_pin
    applied = analyze_bundle(bundle).targets[target["name"]]
    assert_review_sweep(bundle, applied)
    bindings = {slot.symbol: slot for slot in applied.slots if slot.graph is not None}
    assert applied.deployment == deployment.name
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


@pytest.mark.parametrize("restacked", [False, True], ids=["new-head", "requested-after-restack"])
def test_source_review_pin_from_admission_to_landing(source_pin, tmp_path, restacked):
    bundle, deployment, target = source_pin
    [trigger] = [trigger for trigger in deployment.triggers(required=True) if trigger["target"] == target["name"]]
    config = trigger_config(target, trigger)
    decisions = target["decisions"]
    turn = applied_chart(bundle, decisions["turn"])
    policy = {
        "reviewer_login": config.login,
        "hold_labels": target["attr"]["hold_labels"],
        "quiet_seconds": target["attr"]["quiet"]["seconds"],
        "max_attempts": config.policy.max_attempts,
    }
    quiet, hold = policy["quiet_seconds"], policy["hold_labels"][0]
    reviews = replay_standalone_critic(
        tmp_path / "instance", bundle, config, restacked=restacked, hold=hold, quiet=quiet
    )
    *prior_reviews, approval = reviews
    pull = {"number": NUMBER, "author": AUTHOR, "head_sha": HEAD}
    equivalents = [FORMER] if restacked else []
    if restacked:
        [carried] = prior_reviews
        pull |= {"equivalent_heads": equivalents, "reviews": prior_reviews, "head_age_seconds": quiet}
        objection = carried | {"user": "human-reviewer", "state": "REQUEST_CHANGES"}
        exact_rejection = approval | {"state": "REQUEST_CHANGES"}
        attempts = policy["max_attempts"]
        last_failure = {"state": "failed", "attempt": attempts, "detail": "actor failed"}
        # `requested` is the host observation of a pending authorized request, not a PR label.
        log = [
            ({"requested": True, "active_hold": True}, "held: active Firestorm activation", False),
            ({"requested": True, "awaiting_rebase": True}, "awaiting rebase", False),
            ({"requested": True, "reviews": [objection, carried]}, "Changes requested by @human-reviewer", False),
            ({"requested": True, "reviews": [carried, exact_rejection]}, "changes requested at head", False),
            ({"requested": True, "cases": [{"state": "running", "attempt": 1}]}, "review in flight", False),
            ({"requested": True, "cases": [last_failure]}, f"review failed {attempts} times: actor failed", False),
            ({"requested": True, "head_age_seconds": quiet - 1}, "head changed recently", False),
            ({"requested": True}, "ready for review", True),
        ]
        decisions_at_head = [turn.decide(pull | facts, policy) for facts, _, _ in log]
        assert_effects(
            ([result["reason"], result["dispatch"]] for result in decisions_at_head),
            ([reason, dispatch] for _, reason, dispatch in log),
        )
        ready = decisions_at_head[-1]
        assert ready["sha"] == FORMER  # Review history, not the tip to offer to the critic.
    indexed_reviews = [review | {"index": i} for i, review in enumerate(reviews)]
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
            {
                "stage": "sweep",
                "reviewer": config.login,
                "inputs": [indexed_reviews, HEAD, equivalents],
            },
            len(prior_reviews),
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
        "reviews": reviews,
        "contexts": contexts
        + [{"context": name, "status": status} for name in ("firestorm/review", "firestorm/ready")],
    }
    scope_intent = landing.decide(scope)
    if restacked:
        # Even an admitted request and green statuses do not satisfy protected landing.
        only_carried = landing.decide(settled | {"reviews": prior_reviews, "direct_approval": False})
        assert only_carried["action"] == "wait"
        assert only_carried["reason"] == "Waiting for an independent approval at the live head"
        assert not only_carried.get("landing")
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
