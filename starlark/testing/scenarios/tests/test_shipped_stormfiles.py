"""Exercise the shipped widget deployments, not a bundle synthesized from selected modules."""

import os
from pathlib import Path

import pytest
from firestorm.testing.scenario_log import assert_effects

from firestorm.bundles.binding import Resolved, applied_chart, applied_config, trigger_config
from firestorm.bundles.continuation_replay import DeliveryReplay
from firestorm.bundles.manifest import build_stormfile, read, write
from firestorm.bundles.topology import analyze_bundle
from firestorm.bundles.webhooks import evaluate_webhook_graph, find_webhook
from firestorm.plugins.protocol import HostAccess
from firestorm.watch.review_publication import bind as bind_publication

REVIEW = "widget-review"
SWEEP_SLOT = ("decisions", "review_sweep")
INGRESS = "forgejo-events"
FORGE = "https://forge.example.com"
REPO = "example/widget"
HEAD, MOVED = "a" * 40, "b" * 40

# Allowed (plugin, grant, lease) combinations per target. A new handoff cannot
# borrow authority from another target, or replace a leased grant with an unleased one.
# The sweep has its own exact, entry-specific contract below.
REVIEW_CEILING = {
    *(
        ("watch", grant, None)
        for grant in (
            "consume_review_triggers",
            "schedule_review_sweep",
            "collect_reviews",
            "fire_agent_wakes",
            "release_held_review",
            "retire_review",
            "deliver_review",
            "expire_review",
            "inspect_runner",
            "abandon_review",
            "restart_runner",
            "nudge_runner",
            "route_owner_repair",
            "consult_repair_owner",
            "write_repair_state",
            "inspect_repair",
            "wake_repair_owner",
        )
    ),
    ("watch", "route_owner_repair", "repair_slot"),
    ("watch", "write_repair_state", "repair_slot"),
    ("watch", "write_repair_state", "repair_message"),
    ("watch", "send_repair_message", "repair_message"),
    ("forgejo", "publish_review", "review_head"),
}
FOLLOW_CEILING = {
    ("watch", "schedule_restack", None),
    ("watch", "record_restack", None),
    ("watch", "write_watch_state", None),
    ("watch", "close_owned_assignments", None),
    ("watch", "notify_watch", None),
    ("forgejo", "retarget_pull", None),
    ("forgejo", "release_owned_hold", None),
    ("forgejo", "merge_working_branch", None),
    ("git", "prepare_checkout", None),
    ("git", "publish_owned_branch", "pull_head"),
    ("agent", "launch_session", "workspace"),
}
MEND_TURN_CEILING = {
    ("watch", grant, None)
    for grant in (
        "read_pulls", "schedule_repair", "read_failed_ci", "rerun_failed_ci",
        "start_repair", "schedule_restack", "close_repair",
    )
}
FULL_CEILINGS = {
    INGRESS: {("watch", "queue_ingress_hint", None)},
    "widget-rebase": set(),
    "widget-tasks": FOLLOW_CEILING,
    "widget-prime": FOLLOW_CEILING,
    "widget-watchdog": {("agent", "launch_session", "workspace")},
}


@pytest.fixture(scope="module")
def pin(tmp_path_factory):
    shipped = os.environ["SHIPPED_STORM"]
    root = Path(os.environ["TEST_SRCDIR"]) / os.environ["TEST_WORKSPACE"]
    stormfile = root / "projects/firestorm/storms" / f"{shipped}.Stormfile"
    bundle = read(write(build_stormfile(stormfile), tmp_path_factory.mktemp("pin")))
    return shipped, bundle, analyze_bundle(bundle)


def pinned_graph(target, *path):
    [slot] = [slot for slot in target.slots if slot.path == path]
    assert slot.graph is not None, (target.name, path, slot.unknown)
    return slot.graph


def test_trigger_targets_and_graph_authority(pin):
    shipped, _, topology = pin
    ceilings = {REVIEW: REVIEW_CEILING}
    expected_ingress = {REVIEW: [("forgejo_pulls", ("timer", "webhook"))]}
    if shipped == "full":
        ceilings.update(FULL_CEILINGS)
        expected_ingress = {REVIEW: [("forgejo_pulls", ("timer",))], INGRESS: [("ingress_webhook", ())]}
        assert topology.targets[INGRESS].declaration["attr"]["watch"] == REVIEW
        assert topology.reaches("widget-prime").keys() == ceilings.keys() - {INGRESS}
    assert topology.targets.keys() == ceilings.keys()

    for name, target in topology.targets.items():
        assert [
            (trigger["source"]["kind"], tuple(event["kind"] for event in trigger["on"])) for trigger in target.triggers
        ] == expected_ingress.get(name, [])
        for slot in target.slots:
            if name == REVIEW and slot.path == SWEEP_SLOT:
                continue  # Checked exactly by test_review_sweep_authority, not granted target-wide.
            if slot.kind != "graph_ref":
                continue  # The analyzer cannot infer effects of historical machines or native adapters.
            assert slot.graph is not None, (name, slot.path, slot.unknown)
            authority = {
                (req.plugin, req.signature.grant, req.signature.lease) for req in slot.graph.analysis.effects.values()
            }
            if name == "widget-tasks" and slot.path == ("decisions", "turn"):
                # These are existing host operations made visible by the mend graph.
                assert authority == MEND_TURN_CEILING
            else:
                assert authority <= ceilings[name], (name, slot.path, authority - ceilings[name])

    review = topology.targets[REVIEW]
    turn = pinned_graph(review, "decisions", "turn")
    assert "review" in turn.reachable("scope").states
    assert not turn.analysis.effects
    publication = pinned_graph(review, "attr", "review_publication")
    assert not publication.reachable(cases={0: "settle"}).effects
    post = publication.reachable(cases={0: "plan"})
    assert post.effects.keys() == {"post_review"}
    with pytest.raises(PermissionError, match="publish_review"):
        post.check(HostAccess(frozenset(), lambda _: True))
    grants = frozenset({"publish_review"})
    with pytest.raises(PermissionError, match="review_head"):
        post.check(HostAccess(grants, lambda _: False))
    post.check(HostAccess(grants, lambda lease: lease == "review_head"))


def test_review_sweep_authority(pin):
    _, _, topology = pin
    sweep = pinned_graph(topology.targets[REVIEW], *SWEEP_SLOT)
    expected = {
        "review_sweep_turn": {
            "before_review": ("review_before_review", "authorize_review_integration"),
            "probe_restack": ("review_probe_restack", "observe_restack"),
            "observe_turn": ("review_observe_turn", "observe_review_turn"),
        },
        "select_review": {
            "select_review": ("review_select_offers", "offer_review_requests"),
        },
    }
    # Stock sweep delegates Git observation to the turn; direct probe_git is
    # available to custom graphs, not part of either shipped entry's ceiling.
    assert set(sweep.entries) == expected.keys()
    for entry, actions in expected.items():
        reachable = sweep.reachable(entry)
        assert {(h.source, h.action, h.effect) for h in reachable.handoffs} == {
            (entry, action, effect) for action, (effect, _) in actions.items()
        }
        assert {
            effect: (req.plugin, req.signature.grant, req.signature.lease) for effect, req in reachable.effects.items()
        } == {effect: ("watch", grant, None) for effect, grant in actions.values()}


def test_review_offer_replay(pin):
    shipped, bundle, topology = pin
    review = topology.targets[REVIEW]
    target = review.declaration
    [trigger] = review.triggers
    targets = {name: item.declaration for name, item in topology.targets.items()}
    resolved = Resolved(bundle.manifest_id, bundle, target, targets, [trigger])
    config = applied_config(trigger_config(target, trigger), resolved)
    assert (config.repo, config.login, config.interval_seconds) == (REPO, "widget-reviewer", 300)
    policy = {
        "reviewer_login": config.policy.reviewer_login,
        "hold_labels": list(config.policy.hold_labels),
        "hold_expires_seconds": config.policy.hold_expires_seconds,
        "quiet_seconds": config.policy.debounce_seconds,
    }
    turn = applied_chart(bundle, target["decisions"]["turn"])
    pull = {"number": 17, "author": "widget-bot", "head_sha": HEAD}
    approval = {"state": "APPROVED", "user": "widget-reviewer", "commit_id": HEAD, "dismissed": False}
    log = [
        {"head_age_seconds": 59},
        {"head_age_seconds": 60},
        {"head_age_seconds": 120, "labels": ["do not merge"]},
        {"head_age_seconds": 120},
        {"head_age_seconds": 120, "reviews": [approval]},
        {"head_sha": MOVED, "reviews": [approval]},
    ]
    waiting = [("settling", "head changed recently", False)]
    offer = [("reviewer", "ready for review", True)]

    def offers():
        for observation in log:
            result = turn.decide(pull | observation, policy)
            yield [(result["turn"], result["reason"], result["dispatch"])]

    assert_effects(
        offers(),
        [
            waiting,
            offer if shipped == "full" else waiting,
            [("author", "held: labelled do not merge", False)],
            offer,
            [("director", "approved at head", False)],
            waiting,
        ],
    )


def test_publication_receipt_replay(pin):
    _, bundle, topology = pin
    target = topology.targets[REVIEW].declaration
    policy = bind_publication(bundle, target)
    assert policy.definition["ref"] == target["attr"]["review_publication"]
    facts = dict.fromkeys(("wip", "human_hold", "activation_hold", "circuit_open", "dry_run", "write_attempted"), False)
    live = facts | {
        "snapshot": "live",
        "acceptance": None,
        "publish": True,
        "verdict": "approve",
        "reviews": [],
        "reviews_complete": True,
    }
    # A plan offers a write, but it is not a receipt. A later preflight can refuse
    # it; the stale settlement must not send status or schedule owner repair.
    log = [
        ("plan", live, {"action": "post"}, None),
        ("plan", live | {"snapshot": "stale"}, {"action": "finish", "state": "stale"}, None),
        (
            "settle",
            {"outcome": "stale", "receipt_live": False, "writable": True, "verdict": "approve"},
            ["answer"],
            False,
        ),
    ]
    delivery = DeliveryReplay()
    assert_effects(
        (
            [delivery.run(policy, phase, {"version": 3, "facts": observed, "outcome": intent})[1:]]
            for phase, observed, intent, _ in log
        ),
        ([(intent, refused)] for _, _, intent, refused in log),
    )


def test_webhook_hint_replay(pin):
    shipped, bundle, topology = pin
    found = find_webhook(bundle, project=REPO, forge=FORGE, name="forgejo")
    if shipped == "review":
        assert found is None  # This Stormfile wakes through the pull source instead.
        return
    bound, target = found
    assert (target["name"], bound.verify, bound.credential) == (INGRESS, "hmac_sha256", "env:WIDGET_WEBHOOK_SECRET")
    graph = pinned_graph(topology.targets[INGRESS], "implementation")
    repo = {"full_name": REPO, "html_url": f"{FORGE}/{REPO}"}
    # Already-authenticated receipt facts: only project-local hints may leave the rule.
    log = [
        ("pull_request", {"repository": repo, "number": 17}),
        ("pull_request_rejected", {"repository": repo, "number": 17}),
        ("status", {"repository": repo, "context": "firestorm/review"}),
        ("pull_request", {"repository": repo | {"full_name": "other/widget"}, "number": 17}),
    ]
    completions = []

    def hints():
        for kind, payload in log:
            completion, offers = evaluate_webhook_graph(
                graph,
                {
                    "headers": {"x-forgejo-event": kind},
                    "project": bound.project,
                    "forge": bound.forge,
                    "payload": payload,
                },
                target["attr"],
            )
            completions.append(completion)
            yield offers

    assert_effects(
        hints(),
        [
            [{"action": "trigger_watch", "watch": REVIEW, "retry": [17]}],
            [{"action": "wake_pr_owner", "watch": REVIEW, "event_kind": "changes_requested", "pr": 17}],
            [],
            [],
        ],
    )
    assert completions == [
        {"event": "pull_request", "pr": 17, "wake": None},
        {"event": "pull_request_review", "pr": 17, "wake": "changes_requested"},
        {"ignored": "Firestorm projection"},
        {"ignored": "signed repository does not match the bound project"},
    ]
