"""Replay the deployed source-review policy pin without actors or forge writes."""

import os
from pathlib import Path

import pytest
from firestorm.testing.scenario_log import assert_effects, replay

from firestorm.bundles.binding import applied_chart, trigger_config
from firestorm.bundles.continuation_replay import DeliveryReplay, MissingDeliveryEvidence
from firestorm.bundles.manifest import build_stormfile, read, write
from firestorm.bundles.review_report import validate_report
from firestorm.bundles.runtime import FlowHost, record
from firestorm.watch.review_continuation import STATUS, VERDICTS, ContinuationPolicy

HEAD, BASE, MOVED = (digit * 40 for digit in "abc")
NUMBER = 1209
REVIEWER = "claude-reviewer"
AUTHOR = "claude"
BRANCH = "arrdem/replay-example"


def review_publication(bundle, target):
    # source-review runs a standalone critic on trunk today. Simulate its report
    # with the shipped panel implementation from the same pinned review module,
    # using the applied critic as the only panelist. This is not a panel rollout.
    host = FlowHost(bundle, target["key"] | {"name": "review_workflow"})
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


def test_source_review_pin_from_admission_to_landing(tmp_path):
    root = Path(os.environ["TEST_SRCDIR"]) / os.environ["TEST_WORKSPACE"]
    bundle = read(write(build_stormfile(root / ".firestorm" / "Stormfile"), tmp_path / "pin"))
    [flowset] = bundle.manifest["flowsets"]
    [target] = [flow for flow in flowset["flows"] if flow["name"] == "source-review"]
    [trigger] = [trigger for trigger in flowset["triggers"] if trigger["target"] == target["name"]]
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
            "kind": "machine_ref",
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
