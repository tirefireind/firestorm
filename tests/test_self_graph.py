"""The self-graph describes declarations, not apparent call sites or live authority."""

from __future__ import annotations

from pathlib import Path

import pytest
from saved_fixture import build_saved_fixture

from firestorm.bundles.binding import resolve
from firestorm.bundles.manifest import BundleError, build_stormfile, install
from firestorm.bundles.mirror import self_graph
from firestorm.bundles.topology import analyze_bundle
from firestorm.flows.graph import render_ascii, render_dot
from firestorm.plugins.protocol import Effect

STORMFILE = Path(__file__).parent / "fixtures" / "stormfile" / "contact_light" / "Stormfile"


def test_native_adapter_semantics_are_unknown_even_with_declared_policy_slots() -> None:
    bundle = build_stormfile(STORMFILE)
    review = analyze_bundle(bundle).targets["cl-review"]
    assert review.unknown == "native review semantics unknown"
    assert any(slot.graph is not None for slot in review.slots)
    assert review.document()["unknown"] in render_ascii(bundle, "cl-review")


def test_panel_graph_exposes_phase_local_requirements(tmp_path: Path) -> None:
    stormfile = tmp_path / "Stormfile"
    stormfile.write_text("""
load("@firestorm//defs:review_panel.star", "review_panel")
identity = storm.identity(login = "critic", token = storm.env_secret("TEST_TOKEN"))
storm.apply([storm.flowset(name = "reviews", flows = [review_panel(name = "matrix", identity = identity)])])
""")
    bundle = build_stormfile(stormfile)
    [slot] = [slot for slot in analyze_bundle(bundle).targets["matrix"].slots if slot.path == ("attr", "workflow")]
    assert slot.unknown is None and slot.kind == "graph_ref"
    graph = slot.graph
    assert graph is not None
    assert graph.analysis.effects.keys() == {"spawn_actor", "post"}

    offers = graph.reachable(cases={0: "offer"})
    assert offers.states == {"run", "offer", "launch_lens"}
    assert {(edge.source, edge.action, edge.target, edge.effect) for edge in offers.handoffs} == {
        ("offer", "spawn_actor", "launch_lens", "spawn_actor"),
    }
    spawn = offers.effects["spawn_actor"]
    assert (spawn.plugin, spawn.signature.grant, spawn.signature.lease) == ("agent", "launch_session", "workspace")

    aggregate = graph.reachable(cases={0: "aggregate"})
    assert aggregate.states == {"run", "aggregate", "publish"}
    assert {(edge.source, edge.action, edge.target, edge.effect) for edge in aggregate.handoffs} == {
        ("aggregate", "post", "publish", "post"),
    }
    post = aggregate.effects["post"]
    assert (post.plugin, post.signature.grant, post.signature.lease) == ("forgejo", "publish_review", "review_head")


def test_a_prime_sees_itself_and_every_minion_it_reaches() -> None:
    text = render_ascii(build_stormfile(STORMFILE), "cl-prime")
    lines = text.splitlines()
    # A template: no title of its own, and its tasks branch under whichever storm is invoked from it.
    assert lines[0] == "prime cl-prime (template)"
    assert "  head: prime (openai/gpt-6.1-sol); allocation: 16 tokens (implementer 8, finisher 8, prime 1)" in lines
    assert "  ├─ minion_ref → cl-tasks (mend_minion): 6 slots, at most 12 open, merges itself" in lines
    assert (
        "  │    mender: implementer (openai/gpt-6.1-sol); branches arrdem/<storm>-<item>-<slug>; local hold during follow-ups"
        in lines
    )
    assert "  ├─ review_ref → cl-review (review_minion): 3 slots" in lines
    assert "  │    triggered by: timer every 5m; webhook pull_request, pull_request_review" in lines
    assert "  ├─ rebase_ref → cl-rebase (rebase_minion)" in lines
    assert "  └─ watchdog_ref → cl-watchdog (watchdog_minion)" in lines
    # Only what this prime reaches: the flake mender is another flow's.
    assert "cl-mend" not in text


def test_the_whole_flowset_renders_every_flow_once() -> None:
    text = render_ascii(build_stormfile(STORMFILE))
    for name in ("cl-prime", "cl-mend", "cl-isolated", "cl-review", "cl-rebase"):
        assert f" {name} (" in text or text.startswith((f"prime {name}", f"{name} (")) or f"\n{name} (" in text
    assert render_ascii(build_stormfile(STORMFILE)) == text  # deterministic


def test_the_dot_graph_has_the_targets_their_edges_and_their_triggers() -> None:
    dot = render_dot(build_stormfile(STORMFILE))
    assert dot.startswith("digraph firestorm {") and dot.rstrip().endswith("}")
    assert "rankdir=TB;" in dot
    assert '"cl-prime" -> "cl-tasks" [label="minion_ref"];' in dot
    assert '"cl-prime" -> "cl-watchdog" [label="watchdog_ref"];' in dot
    assert '"cl-tasks" -> "cl-rebase" [label="rebase_ref"];' in dot
    assert '"trigger:cl-review" -> "cl-review"' in dot
    assert "reflexes" not in dot


LOGIC = """
def do_not_invoke(phase):
    fail("analysis ran a compute node")

logic = storm.rule(
    name = "pinned-logic",
    arguments = [storm.provider(kind = "string")],
    graph = {
        "run": storm.select(argument = 0, cases = {"read": "observe", "write": "propose"}),
        "observe": storm.node(run = do_not_invoke, returns = storm.provider(kind = "dict")),
        "propose": storm.node(run = do_not_invoke, returns = storm.provider(kind = "dict"),
                              handoffs = {"publish": "publication"}),
        "publication": storm.effect("post_review"),
    },
)

def opaque(ctx):
    ctx.actions.imagined_effect()
    fail("analysis ran the opaque body")
"""

CONFIG = """
pin = storm.graph_ref(":alias.star", "exported")
opaque = storm.function(":logic.star", "opaque")
policy = storm.rule(name = "policy", implementation = opaque,
                    attrs = {"spec": attr.object()}, decisions = {"decide": pin})
leaf = policy(name = "leaf", spec = {"nested": [pin, pin]})
parent = storm.rule(name = "parent", implementation = opaque, attrs = {"members": attr.ref_list(rule = "policy")})
storm.apply([
    storm.flowset(name = "active", flows = [leaf, parent(name = "root", members = [leaf])]),
    storm.flowset(name = "sibling", flows = [policy(name = "unattached")]),
])
"""


def write_policy(directory: Path, *, config: str = CONFIG, logic: str = LOGIC) -> Path:
    (directory / "logic.star").write_text(logic)
    (directory / "alias.star").write_text('load(":logic.star", original = "logic")\nexported = original\n')
    stormfile = directory / "Stormfile"
    stormfile.write_text(config)
    return stormfile


def test_opaque_call_names_are_not_effect_evidence(tmp_path: Path) -> None:
    bundle = build_saved_fixture(write_policy(tmp_path))
    assert "imagined_effect" not in render_ascii(bundle, "leaf")
    assert "imagined_effect" not in render_dot(bundle, "leaf")


def test_apply_inspect_exact_pin_without_running_policy_or_effect(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    def run_forbidden(*args, **kwargs):
        pytest.fail("inspecting a declaration must not execute an effect")

    monkeypatch.setattr(Effect, "run", run_forbidden)
    bundle = build_saved_fixture(write_policy(tmp_path))
    instance = tmp_path / "instance"
    stored = install(bundle, instance, environ={}, publish_deployments={"active"})
    # The working source changed after install. Inspection must not consult it, even via an alias.
    (tmp_path / "logic.star").write_text('fail("analysis read the checkout rather than the bundle")')
    topology = analyze_bundle(bundle)
    assert set(topology.targets) == {"root", "leaf", "unattached"}
    assert self_graph(instance, "unattached", draw=False) is None  # that deployment wasn't published
    graph = self_graph(instance, "root", draw=False)
    assert graph["analysis"]["manifest_id"] == bundle.manifest_id
    assert graph["analysis"]["mode"] == "declared-may-reach"
    assert "runtime grants" in graph["analysis"]["unknown"]
    assert set(graph["analysis"]["targets"]) == {"root", "leaf"}
    assert graph["analysis"]["targets"]["root"]["references"] == [
        {"path": ["attr", "members", 0], "target": "leaf"},
    ]
    slots = graph["analysis"]["targets"]["leaf"]["slots"]
    graphs = [slot for slot in slots if slot["kind"] == "graph_ref"]
    assert [slot["path"] for slot in graphs] == [
        ["attr", "spec", "nested", 0],
        ["attr", "spec", "nested", 1],
        ["decisions", "decide"],
    ]
    for slot in graphs:
        assert (slot["label"], slot["symbol"], slot["digest"]) == (
            ":alias.star",
            "exported",
            bundle.manifest["modules"][":alias.star"],
        )
        assert slot["graph"]["entries"] == ["run"]
        assert slot["graph"]["handoffs"] == [
            {"source": "propose", "action": "publish", "target": "publication", "effect": "post_review"},
        ]
        assert slot["graph"]["requirements"]["post_review"]["grant"] == "publish_review"
        assert slot["graph"]["requirements"]["post_review"]["lease"] == "review_head"
    assert slots[-1]["unknown"].startswith("opaque") and slots[-1]["graph"] is None
    assert "possible-handoff" in {edge["kind"] for edge in graph["edges"]}
    assert "sequence" not in {edge["kind"] for edge in graph["edges"]}
    compiled = topology.targets["leaf"].slots[0].graph
    assert compiled.reachable(cases={0: "read"}).states == {"run", "observe"}
    assert not compiled.reachable(cases={0: "read"}).handoffs
    assert compiled.reachable().effects.keys() == {"post_review"}

    # A missing transitive import preserves the pin and topology, but cannot supply effect evidence.
    (stored / "layers" / bundle.manifest["modules"][":logic.star"].removeprefix("sha256:")).unlink()
    assert resolve(instance, "root") is None  # execution still requires a complete verified bundle
    missing = self_graph(instance, "root", draw=False)["analysis"]
    assert missing["manifest_id"] == bundle.manifest_id
    [decision] = [slot for slot in missing["targets"]["leaf"]["slots"] if slot["path"] == ["decisions", "decide"]]
    assert decision["graph"] is None and "no module :logic.star" in decision["unknown"]
    assert decision["digest"] == bundle.manifest["modules"][":alias.star"]


def test_build_validates_a_graph_used_only_in_an_unattached_target_attribute(tmp_path: Path) -> None:
    stormfile = write_policy(
        tmp_path,
        logic=LOGIC.replace('storm.effect("post_review")', 'storm.effect("unknown")'),
        config=CONFIG.replace('storm.function(":logic.star", "opaque")', 'None')
        .replace('implementation = opaque', 'adapter = "review"')
        .replace('decisions = {"decide": pin}', "decisions = {}")
        .replace(
            'policy(name = "unattached")',
            'policy(name = "unattached", spec = {"only": pin})',
        )
        .replace('spec = {"nested": [pin, pin]}', "spec = None"),
    )
    with pytest.raises(
        BundleError, match="unknown plugin effect"
    ):
        build_stormfile(stormfile)
