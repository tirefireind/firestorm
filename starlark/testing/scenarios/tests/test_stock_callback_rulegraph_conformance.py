"""Conformance of current stock pins, not replay of saved callback bodies."""

import os
from pathlib import Path

import pytest
from pin_conformance import assert_pinned_graph, assert_review_sweep

from firestorm.bundles.manifest import build_stormfile, digest, read, validate_current, write
from firestorm.bundles.stormfile import DEFS
from firestorm.bundles.topology import analyze_bundle

# Reconciled against minions.star immediately before #1335, #1339 and #1340:
# 12 review callbacks, four watchdog callbacks + Python's priority-stall decision,
# and two distinct supervision graphs. The old conflict_phase, merge_phase and
# release_orphan_hold callbacks were absorbed into follow's prepared, landing
# and hold stages respectively. Follow occupies both the minion and prime slots.
REVIEW = {
    ("key",): "review_key",
    ("supersedes",): "review_supersedes",
    ("attr", "on_verdict"): "on_verdict",
    ("attr", "reactor"): "review_reactor",
    ("attr", "review_publication"): "review_publication",
    ("attr", "review_retention"): "review_retention",
    ("attr", "repair_step"): "repair_step",
    ("attr", "repair_arbitrator"): "arbitrate_offers",
    ("decisions", "review_continuation"): "review_continuation",
    ("decisions", "owner_ci_wake"): "owner_ci_wake",
    ("decisions", "review_status"): "review_status",
    ("decisions", "verdicts_at_head"): "verdicts_at_head",
}
WATCHDOG = ("score", "wake", "cooldown_seconds", "initial_severity", "priority_stall")

# Explicit expectations, not inferred from the registry or from the slot's graph.
# Each phase must reach exactly its own effects, including phases that are pure.
REVIEW_PHASES = {
    "on_verdict": {"run": ("repair_enqueue", "repair_consult_owner")},
    "arbitrate_offers": {"run": ("repair_select_offer",)},
    "review_publication": {"recipient": (), "answer": (), "settle": (), "plan": ("post_review",)},
    "review_continuation": dict.fromkeys(
        ("entry", "acceptance_turn", "checks", "acceptance", "ready", "route", "integration", "receipt"), ()
    ),
    "review_reactor": {
        "before_collect": ("review_take_triggers", "review_sweep", "review_collect", "review_fire_wakes"),
        "after_collect": ("review_take_triggers", "review_sweep"),
        "held": ("review_release",),
        "collect": ("review_retire", "review_deliver", "review_expire", "review_inspect_runner"),
        "runner": (
            "review_abandon_missing",
            "review_abandon_budget",
            "review_restart",
            "review_abandon_settled",
            "review_continue",
        ),
    },
    "repair_step": {
        "review_circuit": (),
        "budget": ("repair_open_circuit",),
        "conflict": ("repair_route_conflict",),
        "resume": ("repair_resume", "repair_discard_resumption"),
        "validation_result": ("repair_finish_validation",),
        "publisher": ("repair_inspect", "repair_defer"),
        "pickup": ("repair_defer", "repair_send"),
        "delivery_result": ("repair_settle", "repair_retry", "repair_open_circuit"),
        "offer": ("repair_reopen_owner", "repair_wake_owner", "repair_start", "repair_escalate_offer"),
    },
}
FOLLOW_PHASES = {
    "parent": (),
    "scope": (),
    "observe": ("record_merge", "retarget", "link", "close_tasks", "release_hold"),
    "hold": ("release_hold",),
    "collect": ("publish", "escalate"),
    "snapshot": (),
    "intake": ("offer_restack",),
    "managed": (),
    "follow_up": ("restack", "mend"),
    "fetched": ("current", "prepare"),
    "prepared": ("publish", "resolve", "escalate"),
    "landing": ("land", "retarget"),
    "notice": ("close_tasks", "record_signature", "notify"),
}


def authority(plugin, grant, lease=None, *filesystems):
    return plugin, grant, lease, frozenset(filesystems)


REVIEW_AUTHORITY = {
    **{
        effect: authority("watch", grant)
        for effect, grant in {
            "review_take_triggers": "consume_review_triggers",
            "review_sweep": "schedule_review_sweep",
            "review_collect": "collect_reviews",
            "review_fire_wakes": "fire_agent_wakes",
            "review_release": "release_held_review",
            "review_retire": "retire_review",
            "review_deliver": "deliver_review",
            "review_expire": "expire_review",
            "review_inspect_runner": "inspect_runner",
            "review_abandon_missing": "abandon_review",
            "review_abandon_budget": "abandon_review",
            "review_abandon_settled": "abandon_review",
            "review_restart": "restart_runner",
            "review_continue": "nudge_runner",
            "repair_enqueue": "route_owner_repair",
            "repair_consult_owner": "consult_repair_owner",
            "repair_select_offer": "route_owner_repair",
            "repair_open_circuit": "consult_repair_owner",
            "repair_route_conflict": "route_owner_repair",
            "repair_resume": "route_owner_repair",
            "repair_discard_resumption": "write_repair_state",
            "repair_finish_validation": "write_repair_state",
            "repair_inspect": "inspect_repair",
            "repair_reopen_owner": "wake_repair_owner",
            "repair_wake_owner": "wake_repair_owner",
            "repair_escalate_offer": "consult_repair_owner",
        }.items()
    },
    "post_review": authority("forgejo", "publish_review", "review_head"),
    "repair_defer": authority("watch", "write_repair_state", "repair_slot"),
    "repair_send": authority("watch", "send_repair_message", "repair_message"),
    "repair_settle": authority("watch", "write_repair_state", "repair_message"),
    "repair_retry": authority("watch", "write_repair_state", "repair_message"),
    "repair_start": authority("watch", "route_owner_repair", "repair_slot"),
}
FOLLOW_AUTHORITY = {
    "follow_offer_restack": authority("watch", "schedule_restack"),
    "follow_restack": authority("watch", "schedule_restack"),
    "follow_current": authority("watch", "record_restack"),
    "follow_escalate": authority("watch", "record_restack"),
    "follow_record_merge": authority("watch", "write_watch_state"),
    "follow_link": authority("watch", "write_watch_state"),
    "follow_record_signature": authority("watch", "write_watch_state"),
    "follow_close_tasks": authority("watch", "close_owned_assignments"),
    "follow_notify": authority("watch", "notify_watch"),
    "follow_land": authority("forgejo", "merge_working_branch"),
    "follow_retarget": authority("forgejo", "retarget_pull"),
    "follow_release_hold": authority("forgejo", "release_owned_hold"),
    "follow_prepare": authority("git", "prepare_checkout", None, "host_workspace"),
    "follow_publish": authority("git", "publish_owned_branch", "pull_head", "host_workspace"),
    "follow_mend": authority("agent", "launch_session", "workspace"),
    "follow_resolve": authority("agent", "launch_session", "workspace"),
}


@pytest.fixture(scope="module")
def stock_pins(tmp_path_factory):
    root = Path(os.environ["TEST_SRCDIR"]) / os.environ["TEST_WORKSPACE"]
    stormfiles = {
        "review": "projects/firestorm/storms/review.Stormfile",
        "full": "projects/firestorm/storms/full.Stormfile",
        "source": ".firestorm/Stormfile",
    }
    pins = {}
    for name, relative in stormfiles.items():
        built = build_stormfile(root / relative)
        reopened = read(write(built, tmp_path_factory.mktemp(name)))
        assert reopened.manifest_id == built.manifest_id
        validate_current(reopened)
        pins[name] = reopened, analyze_bundle(reopened)
    return pins


def pinned_graph(bundle, target, path, module, symbol):
    return assert_pinned_graph(
        bundle, target, path, f"@firestorm//defs:{module}", symbol, digest(DEFS.joinpath(module).read_text())
    )


def assert_reach(graph, phases, ceiling):
    assert graph.entries == ("run",)
    if "run" not in phases:
        assert {dst for src, dst in graph.analysis.edges if src == "run"} == phases.keys()
    for phase, effects in phases.items():
        reach = graph.reachable(cases=None if phase == "run" else {0: phase})
        expected = set(effects)
        assert phase in reach.states
        assert reach.effects.keys() == expected, (graph.name, phase)
        assert {(h.source, h.effect) for h in reach.handoffs} == {(phase, effect) for effect in expected}
    assert {
        effect: authority(req.plugin, req.signature.grant, req.signature.lease, *req.signature.filesystems)
        for effect, req in graph.analysis.effects.items()
    } == {effect: ceiling[effect] for effects in phases.values() for effect in effects}


@pytest.mark.parametrize("name", ["review", "full", "source"])
def test_review_callback_pins(stock_pins, name):
    bundle, topology = stock_pins[name]
    review = topology.targets["source-review" if name == "source" else "widget-review"]
    if name != "source":
        assert_review_sweep(bundle, review)  # Source checks its sweep in its own Stormfile suite.
    for path, symbol in REVIEW.items():
        graph = pinned_graph(bundle, review, path, "review_rules.star", symbol)
        assert_reach(graph, REVIEW_PHASES.get(symbol, {"run": ()}), REVIEW_AUTHORITY)


@pytest.mark.parametrize(
    ("name", "watchdog", "prime", "tasks", "rebase"),
    [
        ("full", "widget-watchdog", "widget-prime", "widget-tasks", "widget-rebase"),
        ("source", "source-watchdog", "logic-audit-prime", "logic-audit-tasks", "source-rebase"),
    ],
)
def test_watchdog_and_supervision_callback_pins(stock_pins, name, watchdog, prime, tasks, rebase):
    bundle, topology = stock_pins[name]
    reached = topology.reaches(prime)
    for symbol in WATCHDOG:
        graph = pinned_graph(bundle, reached[watchdog], ("decisions", symbol), "watchdog.star", symbol)
        effects = ("spawn_actor",) if symbol == "wake" else ()
        assert_reach(graph, {"run": effects}, {"spawn_actor": authority("agent", "launch_session", "workspace")})

    phases = {stage: tuple(f"follow_{action}" for action in actions) for stage, actions in FOLLOW_PHASES.items()}
    for target in (prime, tasks):
        graph = pinned_graph(bundle, reached[target], ("decisions", "follow"), "supervision.star", "follow")
        assert_reach(graph, phases, FOLLOW_AUTHORITY)
    ambient = pinned_graph(
        bundle, reached[prime], ("decisions", "prime_event_ambient"), "supervision.star", "prime_event_ambient"
    )
    assert_reach(ambient, {"run": ()}, {})
    for symbol in ("head_offer", "task_offer"):
        graph = pinned_graph(bundle, reached[prime], ("attr", symbol), "offers.star", symbol)
        assert_reach(graph, {"run": ()}, {})

    # The graph stages above replaced these separate opaque bindings.
    assert not {"merge_phase", "release_orphan_hold"} & reached[prime].declaration["decisions"].keys()
    assert "conflict_phase" not in reached[rebase].declaration.get("decisions", {})


@pytest.mark.parametrize(
    ("name", "coordinator"), [("source", "logic-audit-prime"), ("full", "widget-prime"), ("review", None)]
)
def test_trusted_ref_refresh_authority(stock_pins, name, coordinator):
    bundle, topology = stock_pins[name]
    path = ("attr", "trusted_ref_refresh")
    # Follow's child publication uses pull_head; no other slot gets working_ref.
    slots = {(target.name, slot.path): slot for target in topology.targets.values() for slot in target.slots}
    expected = {(coordinator, path)} if coordinator is not None else set()
    assert {key for key in slots if key[1] == path} == expected
    assert {
        key
        for key, slot in slots.items()
        if slot.graph is not None
        and any(r.signature.lease == "working_ref" for r in slot.graph.analysis.effects.values())
    } == expected
    if coordinator is None:
        return

    graph = pinned_graph(bundle, topology.targets[coordinator], path, "trusted_ref_refresh.star", "trusted_ref_refresh")
    handoffs = {
        "admit": {},
        "request": {"queue": "refresh_queue"},
        "observe": {"missing": "refresh_settle", "landed": "refresh_landed"},
        "repinned": {
            "landed": "refresh_landed",
            "current": "refresh_settle",
            "unrelated": "refresh_settle",
            "queue": "refresh_queue",
        },
        "advance": {"prepare": "refresh_prepare", "publish": "refresh_publish"},
    }
    assert_reach(
        graph,
        {phase: actions.values() for phase, actions in handoffs.items()},
        {
            "refresh_queue": authority("watch", "write_watch_state"),
            "refresh_settle": authority("watch", "write_watch_state"),
            "refresh_landed": authority("watch", "write_watch_state"),
            "refresh_prepare": authority("git", "prepare_checkout", None, "host_workspace"),
            "refresh_publish": authority("git", "publish_owned_branch", "working_ref", "host_workspace"),
        },
    )
    assert {(h.source, h.action, h.target, h.effect) for h in graph.analysis.handoffs} == {
        (phase, action, effect, effect) for phase, actions in handoffs.items() for action, effect in actions.items()
    }


@pytest.mark.parametrize(
    ("fault", "problem"),
    [
        ("opaque", "opaque policy body"),
        ("missing_slot", "expected one pin, found 0"),
        ("missing_export", "pinned graph unavailable"),
        ("missing_layer", "pinned module body missing"),
    ],
)
def test_current_conformance_rejects_unresolved_slots(stock_pins, tmp_path, fault, problem):
    bundle, _ = stock_pins["review"]
    # Work on a separate pin; neither live sources nor the positive pin are changed.
    directory = write(bundle, tmp_path)
    broken = read(directory)
    [review] = next(broken.iter_deployments()).targets
    if fault == "opaque":
        review["key"] = {"kind": "function", "label": "@firestorm//defs:review.star", "name": "review_key"}
    elif fault == "missing_slot":
        del review["key"]
    elif fault == "missing_export":
        review["key"]["name"] = "no_such_export"
    else:
        layer = broken.manifest["modules"][review["key"]["label"]]
        (directory / "layers" / layer.removeprefix("sha256:")).unlink()
        del broken.layers[layer]

    # Model read-only inspection of a partial pin; it must not fill the hole from
    # the shipped module on disk or let opaque slots count as analyzed coverage.
    broken = read(write(broken, directory), allow_missing_layers=True)
    target = analyze_bundle(broken).targets["widget-review"]
    with pytest.raises(AssertionError, match=problem):
        pinned_graph(broken, target, ("key",), "review_rules.star", "review_key")
