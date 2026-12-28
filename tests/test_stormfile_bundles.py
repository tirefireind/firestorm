"""A Stormfile builds into a hermetic, content-addressed bundle: its flows as data, its prompts as
layers, its secrets as markers, every prompt checked against what its rule passes it. It holds no goal:
it is a set of templates a job is invoked from, and the job brings its goal."""

from __future__ import annotations

import copy
import hashlib
import json
import os
import re
import shutil
import subprocess
import sys
from dataclasses import replace
from pathlib import Path
from textwrap import dedent
from types import SimpleNamespace

import pytest

from firestorm.bundles import stormfile
from firestorm.bundles.binding import (
    actor_launch_settings,
    applied_chart,
    standing_job_settings,
    standing_targets,
    trigger_config,
)
from firestorm.bundles.cli import main
from firestorm.bundles.execution import PinnedRules
from firestorm.bundles.history import HistoricalRules
from firestorm.bundles.manifest import (
    Bundle,
    BundleError,
    actor_contracts,
    build_stormfile,
    bundle_loader,
    check,
    digest,
    install,
    read,
    validate_current,
    write,
)
from firestorm.bundles.personas import PARAMETER_BOUNDS
from firestorm.bundles.prompt_fragments import fragment
from firestorm.bundles.repair import RepairPolicy, choose_offer, decide_repair, step
from firestorm.bundles.runtime import RuleError, RuleRuntime, record
from firestorm.bundles.stormfile import StormfileError, evaluate
from firestorm.bundles.topology import analyze_graph_export, graph_problems
from firestorm.statechart import StateChart
from firestorm.watch.config import WatchConfig
from firestorm.watch.review_reactor import ReactorError, ReviewReactor
from firestorm.watch.review_sweep import ReviewSweep
from firestorm.watch.review_turn import ReviewTurnBinding, TurnSlot

FIXTURE = Path(__file__).parent / "fixtures" / "stormfile" / "contact_light"
STORMFILE = FIXTURE / "Stormfile"
SECRETS = {
    "FIRESTORM_AUTHOR_TOKEN": "author-value",
    "FIRESTORM_REVIEWER_TOKEN": "reviewer-value",
    "FIRESTORM_MIDDEN_TOKEN": "midden-value",
}


def _flows(bundle) -> dict[str, dict]:
    [deployment] = bundle.iter_deployments()
    return deployment.target_index()


def _project(tmp_path: Path, stormfile: str) -> Path:
    """A Stormfile of its own, loading Firestorm's rule library."""
    tmp_path.mkdir(parents=True, exist_ok=True)
    (tmp_path / "Stormfile").write_text(stormfile)
    return tmp_path / "Stormfile"


REVIEW_ONLY = """
load("//projects/firestorm/defs:minions.star", "review_minion")
REPO = git_repo(name = "r", forge = "https://forge", repo = "o/r", clone = "ssh://forge/o/r.git")
REVIEWER = forge_identity(login = "reviewer", token = env_secret("REVIEWER_TOKEN"))
critic = actor_bundle(name = "critic", role = "critic", model = ModelRef("openai/gpt-6.1-sol"),
                      template = PromptRef("prompts/critic.md.j2"))
review = review_minion(name = "review", repo = REPO, critic = critic, identity = REVIEWER{extra})
apply([flowset(name = "small", flows = [review])])
"""

PANEL_ONLY = """
load("@firestorm//defs:review_panel.star", "DEFAULT_LENSES", "acceptance_lens", "review_panel")
repo = storm.repo(name = "r", forge = "https://forge", repo = "o/r", clone = "ssh://forge/o/r.git")
reviewer = storm.identity(login = "reviewer", token = env_secret("REVIEWER_TOKEN"))
review = review_panel(name = "panel", repo = repo, identity = reviewer, lenses = DEFAULT_LENSES + [acceptance_lens()])
apply([flowset(name = "panel", flows = [review])])
"""


@pytest.mark.parametrize("phase", ["before_collect", "after_collect", "held", "collect", "runner"])
def test_review_reactor_requires_every_host_phase(tmp_path: Path, phase: str) -> None:
    (tmp_path / "custom.star").write_text(f"""
load("@firestorm//defs:review_rules.star", stock = "review_reactor")
cases = {{key: value for key, value in stock.nodes["run"].cases.items() if key != "{phase}"}}
cases["not_a_host_phase"] = "{phase}"
custom = storm.rule(name = "reactor", arguments = stock.arguments,
                    graph = dict(stock.nodes, run = storm.select(0, cases)))
""")
    path = _project(tmp_path, REVIEW_ONLY.format(extra=', reactor = storm.graph_ref(":custom.star", "custom")'))
    with pytest.raises(BundleError, match=rf"attr\.reactor.*{phase}: run: missing route for '{phase}'"):
        build_stormfile(path)


@pytest.mark.parametrize(
    ("phase", "kind"),
    [
        ("before_collect", "dict"),
        ("after_collect", "dict"),
        ("held", "string"),
        ("collect", "string"),
        ("runner", "string"),
    ],
)
def test_review_reactor_settlement_provider_matches_host(tmp_path: Path, phase: str, kind: str) -> None:
    custom = tmp_path / "custom.star"
    source = f"""
load("@firestorm//defs:review_rules.star", stock = "review_reactor")

leaf = stock.nodes["{phase}"]
def run(phase, facts):
    return 42 if facts.get("invalid") else leaf.run(phase, facts)

nodes = dict(stock.nodes)
nodes["{phase}"] = storm.node(run, storm.provider(KINDS), handoffs = leaf.handoffs)
custom = storm.rule(name = "reactor", arguments = stock.arguments, graph = nodes)
"""
    path = _project(tmp_path, REVIEW_ONLY.format(extra=', reactor = storm.graph_ref(":custom.star", "custom")'))
    for kinds in ('"int"', f'["{kind}", "int"]'):
        custom.write_text(source.replace("KINDS", kinds))
        with pytest.raises(BundleError, match=rf"attr\.reactor.*{phase}: {phase}: return provider .*host needs {kind}"):
            build_stormfile(path)

    custom.write_text(source.replace("KINDS", f'"{kind}"'))
    bundle = build_stormfile(path)
    reactor = ReviewReactor.bind(bundle, _flows(bundle)["review"])
    match phase:
        case "before_collect":
            facts = {"triggers": [], "sweep_age": None}
            assert reactor.evaluate(phase, facts, None).handoffs == (
                "review_sweep",
                "review_collect",
                "review_fire_wakes",
            )
        case "after_collect":
            facts = dict.fromkeys(
                ["freed", "wake_needs_head", "allocation_changed", "bundle_changed", "offers_invalidated"], False
            ) | {"triggers": []}
            assert reactor.evaluate(phase, facts, None).handoffs == ()
        case "held":
            facts = {}
            assert reactor.choose(phase, facts, ["release"]) == "release"
        case "collect":
            facts = {"inactive": False, "reported": False, "expired": False}
            assert reactor.choose(phase, facts, ["inspect_runner"]) == "inspect_runner"
        case "runner":
            facts = {"present": False, "past_startup_grace": False}
            assert reactor.choose(phase, facts, ["wait"]) == "wait"
    # The runtime's result guard still handles out-of-contract historical pins.
    saved_source = source.replace("KINDS", f'["{kind}", "int"]')
    bundle.layers[digest(saved_source)] = saved_source
    bundle.manifest["modules"][":custom.star"] = digest(saved_source)
    bundle.manifest["layers"] = sorted(bundle.layers)
    saved_reactor = ReviewReactor.bind(bundle, _flows(bundle)["review"])
    with pytest.raises(ReactorError, match="invalid review reactor schedule|review reactor refused"):
        saved_reactor.evaluate(phase, facts | {"invalid": True}, ["wait"])


@pytest.mark.parametrize("handoffs", ["{}", '{"collect": "review_fire_wakes"}', '{"collect": "review_collect"}'])
def test_review_reactor_requires_collect_at_the_successor(tmp_path: Path, handoffs: str) -> None:
    (tmp_path / "custom.star").write_text(f"""
load("@firestorm//defs:review_rules.star", stock = "review_reactor")
start = stock.nodes["before_collect"]

def continue_or_settle(phase, facts):
    return start.run if facts.get("continue") else {{"effects": ["collect"]}}

nodes = dict(stock.nodes)
nodes["before_collect"] = storm.node(continue_or_settle, start.returns, next = ["finish"], handoffs = start.handoffs)
nodes["finish"] = storm.node(start.run, start.returns, handoffs = {handoffs})
custom = storm.rule(name = "reactor", arguments = stock.arguments, graph = nodes)
""")
    path = _project(tmp_path, REVIEW_ONLY.format(extra=', reactor = storm.graph_ref(":custom.star", "custom")'))
    if '"review_collect"' in handoffs:
        assert build_stormfile(path).manifest_id
    else:
        with pytest.raises(BundleError, match=r"before_collect: .*finish\.collect does not bind.*review_collect"):
            build_stormfile(path)


@pytest.mark.parametrize(
    ("slot", "stock", "arguments", "decision", "message"),
    [
        ("auto_rebase", "auto_rebase_v1", "[storm.provider('dict')] * 2", True, "host supplies 1; graph declares 2 arguments"),
        ("auto_rebase", "auto_rebase_v1", "[storm.provider('struct')]", True, "host supplies dict at argument 0"),
        ("auto_rebase", "auto_rebase_v1", "stock.arguments", False, "host requires a decision graph"),
        ("review_sweep", "review_sweep", "[storm.provider('struct')]", True, "host supplies dict at argument 0"),
    ],
)
def test_review_decision_inputs_match_watch(
    tmp_path: Path,
    slot: str,
    stock: str,
    arguments: str,
    decision: bool,
    message: str,
) -> None:
    (tmp_path / "custom.star").write_text(f"""
load("@firestorm//defs:{slot}.star", stock = "{stock}")
custom = storm.rule(name = "custom", arguments = {arguments}, graph = stock.nodes,
                    entry = stock.entry, entries = stock.entries, decision = {decision})
""")
    path = _project(
        tmp_path, REVIEW_ONLY.format(extra=f', decisions = {{"{slot}": storm.graph_ref(":custom.star", "custom")}}')
    )
    with pytest.raises(BundleError, match=rf"decisions\.{slot}.*{message}"):
        build_stormfile(path)


@pytest.mark.parametrize(
    ("slot", "stock", "arguments", "override", "message"),
    [
        ("on_verdict", "on_verdict", "[storm.provider('dict')]", "", "host supplies struct at argument 0"),
        (
            "on_verdict",
            "on_verdict",
            "stock.arguments",
            'leaf = nodes["run"]\nnodes["run"] = storm.node(leaf.run, storm.provider("int"), handoffs = leaf.handoffs)',
            "return provider .*host needs dict",
        ),
        ("repair_arbitrator", "arbitrate_offers", "[storm.provider('dict')]", "", "host supplies struct at argument 0"),
        (
            "repair_step",
            "repair_step",
            "[stock.arguments[0], storm.provider('dict')]",
            "",
            "host supplies struct at argument 1",
        ),
        (
            "repair_step",
            "repair_step",
            "stock.arguments",
            """
            cases = dict(nodes["run"].cases)
            cases["uninvoked"] = cases.pop("review_circuit")
            nodes["run"] = storm.select(0, cases)
        """,
            "review_circuit: run: missing route",
        ),
        (
            "repair_step",
            "repair_step",
            "stock.arguments",
            """
            publisher = nodes["publisher"]
            nodes["publisher"] = storm.node(publisher.run, publisher.returns,
                handoffs = dict(publisher.handoffs, send = "repair_send"))
        """,
            r"publisher: publisher\.send -> repair_send exceeds the host handoff ceiling",
        ),
        (
            "on_verdict",
            "on_verdict",
            "stock.arguments",
            'nodes["enqueue"] = storm.effect("repair_send")',
            r"run\.enqueue_repair -> repair_send exceeds the host handoff ceiling",
        ),
        (
            "repair_arbitrator",
            "arbitrate_offers",
            "stock.arguments",
            'nodes["select"] = storm.effect("repair_send")',
            r"run\.select -> repair_send exceeds the host handoff ceiling",
        ),
    ],
)
def test_owner_repair_slots_match_the_bound_policy(
    tmp_path: Path,
    slot: str,
    stock: str,
    arguments: str,
    override: str,
    message: str,
) -> None:
    (tmp_path / "custom.star").write_text(f"""
load("@firestorm//defs:review_rules.star", stock = "{stock}")
nodes = dict(stock.nodes)
{dedent(override)}
custom = storm.rule(name = "custom", arguments = {arguments}, graph = nodes)
""")
    path = _project(tmp_path, REVIEW_ONLY.format(extra=f', {slot} = storm.graph_ref(":custom.star", "custom")'))
    with pytest.raises(BundleError, match=rf"attr\.{slot}: .*{message}"):
        build_stormfile(path)


def test_current_owner_repair_policies_bind_and_request_only_the_declared_effect(tmp_path: Path) -> None:
    bundle = build_stormfile(_project(tmp_path, REVIEW_ONLY.format(extra="")))
    attrs = _flows(bundle)["review"]["attr"]
    verdict = RepairPolicy(bundle, attrs["on_verdict"], "verdict", historical=False)
    repair = RepairPolicy(bundle, attrs["repair_step"], "step", historical=False)
    arbiter = RepairPolicy(bundle, attrs["repair_arbitrator"], "arbitration", historical=False)
    facts = {
        "owner_job_id": "owner",
        "verdict": "request_changes",
        "repo": "o/r",
        "pr": 1,
        "head_ref": "fix",
        "head_sha": "abc",
        "review_url": "https://forge/o/r/pulls/1",
        "summary": "Fix it",
        "body": "Blocking finding",
    }
    assert decide_repair(facts, verdict)["action"] == "enqueue_repair"
    assert decide_repair(facts | {"owner_job_id": None}, verdict) == {"action": "ignore"}
    assert step(repair, "publisher", enabled=True) == "inspect"
    assert step(repair, "pickup", blockers={}) == "send"
    assert choose_offer(arbiter, {"offers": [{"queue_index": 3}]}) == 3
    assert choose_offer(arbiter, {"offers": []}) is None


def test_review_repair_arbitrator_allows_a_nullable_abstention(tmp_path: Path) -> None:
    (tmp_path / "custom.star").write_text("""
def abstain(facts):
    return None

custom = storm.rule(name = "arbitration", arguments = [storm.provider("struct")],
                    graph = {"run": storm.node(abstain, storm.provider("int", nullable = True))})
""")
    path = _project(
        tmp_path, REVIEW_ONLY.format(extra=', repair_arbitrator = storm.graph_ref(":custom.star", "custom")')
    )
    bundle = build_stormfile(path)
    ref = _flows(bundle)["review"]["attr"]["repair_arbitrator"]
    assert (
        choose_offer(RepairPolicy(bundle, ref, "arbitration", historical=False), {"offers": [{"queue_index": 3}]})
        is None
    )


@pytest.mark.parametrize("entry", ["review_sweep_turn", "select_review"])
def test_review_sweep_settlement_provider_matches_host(tmp_path: Path, entry: str) -> None:
    custom = tmp_path / "custom.star"
    source = f"""
load("@firestorm//defs:review_sweep.star", stock = "review_sweep")

nodes = dict(stock.nodes)
leaf = nodes["{entry}"]
nodes["{entry}"] = storm.node(leaf.run, storm.provider(KINDS), handoffs = leaf.handoffs)
custom = storm.rule(name = "sweep", arguments = stock.arguments, graph = nodes,
                    entry = stock.entry, entries = stock.entries, decision = True)
"""
    path = _project(
        tmp_path, REVIEW_ONLY.format(extra=', decisions = {"review_sweep": storm.graph_ref(":custom.star", "custom")}')
    )
    for kinds in ('"int"', '["dict", "int"]'):
        custom.write_text(source.replace("KINDS", kinds))
        with pytest.raises(BundleError, match=rf"decisions\.review_sweep.*{entry}: .*return provider .*host needs dict"):
            build_stormfile(path)

    custom.write_text(source.replace("KINDS", '"dict"'))
    bundle = build_stormfile(path)
    sweep = ReviewSweep(bundle, _flows(bundle)["review"]["decisions"]["review_sweep"])
    if entry == "select_review":
        assert sweep.evaluate(entry, {"candidates": []})["offers"] == []
    else:
        assert sweep.evaluate(entry, {"grant": True, "effects": {}})["action"] == "observe_turn"


def test_current_review_sweep_cannot_use_value_only_selection(tmp_path: Path) -> None:
    (tmp_path / "custom.star").write_text("""
load("@firestorm//defs:review_sweep.star", stock = "review_sweep")

def select(facts):
    return step.classical(offers = [])

custom = storm.rule(name = "custom", arguments = stock.arguments, decision = True,
                    entry = "review_sweep_turn", entries = ["review_sweep_turn", "select_review"],
                    graph = {phase: storm.node(select, storm.provider("dict"))
                             for phase in ["review_sweep_turn", "select_review"]})
""")
    path = _project(
        tmp_path, REVIEW_ONLY.format(extra=', decisions = {"review_sweep": storm.graph_ref(":custom.star", "custom")}')
    )
    with pytest.raises(BundleError, match=r"select_review\.select_review does not bind.*review_select_offers"):
        build_stormfile(path)


@pytest.mark.parametrize(
    ("trusted", "base"), [("trunk", "trunk"), ("main", "main"), ("main", "trunk"), ("main", "refs/heads/main")]
)
def test_review_auto_merge_refuses_human_gated_branches(tmp_path: Path, trusted: str, base: str) -> None:
    with pytest.raises(ValueError, match="auto_merge_bases.*human-gated"):
        WatchConfig(
            "review", "https://forge", "o/r", "ssh://forge/o/r.git", "env:REVIEWER",
            trusted_ref=trusted, auto_merge_bases=(base,),
        )
    source = REVIEW_ONLY.replace(
        'clone = "ssh://forge/o/r.git")', f'clone = "ssh://forge/o/r.git", trusted_ref = "{trusted}")'
    )
    stormfile = _project(tmp_path, source.format(extra=f', auto_merge_bases = ["{base}"]'))
    with pytest.raises(BundleError, match="auto_merge_bases.*human-gated"):
        build_stormfile(stormfile)


def test_review_auto_rebase_bases_must_also_be_auto_merge_bases(tmp_path: Path) -> None:
    with pytest.raises(ValueError, match="auto_rebase_bases must be a subset"):
        WatchConfig(
            "review",
            "https://forge",
            "o/r",
            "ssh://forge/o/r.git",
            "env:REVIEWER",
            auto_rebase_bases=("arrdem/integration",),
        )
    stormfile = _project(tmp_path, REVIEW_ONLY.format(extra=', auto_rebase_bases = ["arrdem/integration"]'))
    with pytest.raises(BundleError, match="auto_rebase_bases must be a subset"):
        build_stormfile(stormfile)


def test_the_contact_light_stormfile_builds_to_its_flows_as_data() -> None:
    bundle = build_stormfile(STORMFILE)
    flows = _flows(bundle)
    assert sorted(flows) == ["cl-isolated", "cl-mend", "cl-prime", "cl-rebase", "cl-review", "cl-tasks", "cl-watchdog"]
    assert {name: flow["rule"] for name, flow in flows.items()} == {
        "cl-rebase": "rebase_minion",
        "cl-review": "review_minion",
        "cl-mend": "mend_minion",
        "cl-isolated": "mend_minion",
        "cl-tasks": "mend_minion",
        "cl-prime": "prime",
        "cl-watchdog": "watchdog_minion",
    }
    # Ref edges are by name; the rebaser's default resolver is a bundle of its own.
    tasks = flows["cl-tasks"]["attr"]
    assert (tasks["review_ref"], tasks["rebase_ref"], tasks["merge"]) == (
        {"ref": "cl-review"},
        {"ref": "cl-rebase"},
        "auto",
    )
    assert flows["cl-mend"]["attr"]["rebase_ref"] is None
    assert tasks["finisher"] is None
    assert tasks["planner"] is None
    assert tasks["strategy"] == "heavy"
    assert flows["cl-tasks"]["inputs"]["finisher"] == flows["cl-tasks"]["inputs"]["mender"]
    resolver = flows["cl-rebase"]["attr"]["resolver"]["model"]
    assert (resolver["provider"], resolver["model"], resolver["thinking"], resolver["tier"]) == (
        "openai", "gpt-6.1-terra", "high", "fast",
    )
    assert flows["cl-prime"]["attr"]["head"]["model"]["tier"] == "apex"
    assert flows["cl-review"]["attr"]["critic"]["model"]["tier"] == "workhorse"
    # A prime's allocation names its own bucket for primes under it.
    assert flows["cl-prime"]["attr"]["allocation"]["buckets"] == {"implementer": 8, "finisher": 8, "prime": 1}
    assert flows["cl-prime"]["attr"]["head"]["template"]["path"] == "prompts/prime.md.j2"
    # The triggers and the view came through.
    [flowset] = bundle.manifest["flowsets"]
    assert [trigger["target"] for trigger in flowset["triggers"]] == ["cl-review", "cl-mend", "cl-isolated"]
    assert [view["name"] for view in flowset["views"]] == ["cl-deliver"]


def test_pi_accepts_packaged_actor_request_parameters(tmp_path: Path) -> None:
    contact_light = build_stormfile(STORMFILE)
    panel = build_stormfile(_project(tmp_path, PANEL_ONLY))
    profiles = [
        (f"{flow['name']}/{actor['name']}", actor_launch_settings(actor, bundle.layers).parameters)
        for bundle in (contact_light, panel)
        for flow in _flows(bundle).values()
        for _, actor in actor_contracts(flow["attr"])
    ]
    profiles.append(("Python allowlist", {key: low for key, (low, _) in PARAMETER_BOUNDS.items()}))

    script = Path(__file__).parents[1] / "pi/tests/check_model_parameters.ts"
    subprocess.run(
        [os.environ["FIRESTORM_TEST_NODE"], str(script)],
        input=json.dumps(profiles),
        check=True,
        text=True,
        timeout=10,
    )
    assert dict(profiles)["cl-rebase/resolver"] == {"max_output_tokens": 10000}


def test_stormfile_rejects_an_unknown_model_parameter(tmp_path: Path) -> None:
    source = REVIEW_ONLY.format(extra="").replace(
        'ModelRef("openai/gpt-6.1-sol")',
        'storm.model("openai/gpt-6.1-sol", parameters = {"max_output_tokens": 10000, "max_prompt_chars": 24000})',
    )
    with pytest.raises(BundleError, match="unsupported provider request parameter.*max_prompt_chars"):
        build_stormfile(_project(tmp_path, source))


def test_a_bundle_is_content_addressed_and_holds_no_secret(tmp_path: Path) -> None:
    first, again = build_stormfile(STORMFILE), build_stormfile(STORMFILE)
    assert first.manifest_id == again.manifest_id and first.manifest_id.startswith("sha256:")
    text = json.dumps(first.manifest)
    assert "<SECRET:env:FIRESTORM_AUTHOR_TOKEN>" in text
    assert "<SECRET:1password:op://vault/item/field>" in text
    assert '"secret"' not in text  # every secret is a marker, none a reference the sandbox could follow
    # A changed template is a different bundle.
    copy = tmp_path / "contact_light"
    shutil.copytree(FIXTURE, copy, copy_function=shutil.copyfile)  # runfiles are read-only
    stormfile = copy / "Stormfile"
    stormfile.write_text(stormfile.read_text().replace("tokens = 16,", "tokens = 12,"))
    assert build_stormfile(stormfile).manifest_id != first.manifest_id


def test_deployment_authoring_preserves_the_legacy_payload(tmp_path: Path) -> None:
    source = STORMFILE.read_text()
    legacy_path = _project(tmp_path / "legacy", source.replace("storm.apply([", "storm.apply(flowsets = ["))
    canonical_path = _project(
        tmp_path / "canonical",
        source.replace("storm.flowset(", "storm.deployment(").replace("    flows = [", "    targets = ["),
    )
    legacy, canonical = build_stormfile(legacy_path), build_stormfile(canonical_path)
    assert canonical.deployments == legacy.deployments  # Includes targets, triggers, and views in order.
    assert canonical.manifest_id != legacy.manifest_id  # The pinned Stormfile source did change.
    validate_current(canonical)


@pytest.mark.parametrize(
    "terminal",
    [
        'storm.apply(flowsets = [storm.flowset(name = _deployment("review"), flows = [review])])',
        'apply(flowsets = [flowset(name = _deployment("review"), flows = [review])])',
        'storm.apply([storm.deployment(name = _deployment("review"), targets = [review])])',
    ],
    ids=["namespaced-legacy", "unqualified-legacy", "canonical"],
)
def test_deployment_constructor_keeps_its_binding_when_a_stormfile_defines_a_helper(
    tmp_path: Path, terminal: str
) -> None:
    declarations = REVIEW_ONLY.format(extra="").split("apply([flowset", 1)[0]
    path = _project(
        tmp_path,
        declarations + 'def _deployment(component):\n    return "legacy-" + component\n' + terminal + "\n",
    )
    bundle = build_stormfile(path)
    [deployment] = bundle.iter_deployments()
    assert deployment.name == "legacy-review"
    assert list(deployment.target_index()) == ["review"]
    validate_current(bundle)


def test_runtime_policies_are_pinned_with_the_watched_targets() -> None:
    bundle = build_stormfile(STORMFILE)
    flows = _flows(bundle)
    assert flows["cl-prime"]["attachments"] == {"minion_ref": "mend", "rebase_ref": "rebase"}
    assert flows["cl-mend"]["attr"]["burnin"]["seconds"] == 3 * 86400
    for target in ("cl-review", "cl-mend"):
        turn = flows[target]["decisions"]["turn"]
        assert turn["kind"] == "graph_ref"
        assert bundle.manifest["modules"][turn["label"]] in bundle.layers
    assert bundle.manifest["prelude"] in bundle.layers
    assert "machine_prelude" not in bundle.manifest
    assert all("reflexes" not in flow and "secrets" not in flow for flow in flows.values())


def test_replay_pre_layer_bundle_uses_legacy_bindings(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    # Pre-layer module syntax, not a modern graph with its layer keys deleted.
    label = ":old.star"
    source = """
def run(ctx):
    ctx.actions.done(ctx.attr["message"] + ctx.event["suffix"])

act = action(":old.star.run")
old_flow = flow_rule(":old.star.run", attrs = {}, actions = [act])
deployment = flowset(name = "old", flows = [old_flow(name = "old-job")])

def decide(facts):
    return step.done(reason = deployment["flows"][0]["rule"] + facts["suffix"])

stored_chart = storm.machine(name = "old_chart", entry = decide, args = [dict], decision = True)
"""
    layer = digest(source)
    old = Bundle({"version": 1, "layers": [layer], "modules": {label: layer}}, {layer: source})
    directory = write(old, tmp_path / "old-pin")
    saved = read(directory)
    assert saved.manifest_id == old.manifest_id
    assert saved.manifest == old.manifest and saved.layers == old.layers
    assert not {"prelude", "machine_prelude"}.intersection(saved.manifest)
    rules = PinnedRules(saved, old.manifest_id)
    ref = {"kind": "machine_ref", "label": label, "name": "old_chart"}
    chart = rules.decision(ref)
    assert chart.rule_graph is None and (chart.name, chart.entries) == ("old_chart", ("decide",))
    trace = chart.trace(chart.decide({"suffix": "!"}))
    assert json.loads(trace.observation_json)["outcome"]["reason"] == "run!"
    assert json.loads(trace.definition)["prelude"] is None

    monkeypatch.setattr(stormfile, "PRELUDE", 'fail("not the historical prelude")')
    replayed = PinnedRules(read(directory), old.manifest_id)
    result, effects = replayed.history.complete(":old.star.run", {"suffix": "!"}, {"message": "saved"})
    assert result == "saved!" and effects == []
    embedded = StateChart.from_definition(trace.definition, trace.chart, expected_digest=trace.digest)
    for pinned_chart in (replayed.decision(ref), embedded):
        assert pinned_chart.trace(pinned_chart.decide({"suffix": "!"})) == trace


def test_replay_loads_both_saved_prelude_layers(tmp_path: Path) -> None:
    # Minimal older split prelude with different output from the installed prelude.
    prelude = """
saved_reason = "saved rule layer"
flow_rule = None
action = None
flowset = None
apply = None
"""
    machine_prelude = """
def _record(**defaults):
    def build(data):
        return struct(**dict(defaults, **data))
    return build

def _wrap(value):
    return struct(**value)

def _machine(name, entry, args, decision = False):
    return struct(entry = entry, args = args, decision = decision)

def _done(reason):
    return {"_exit": "terminal", "turn": "director", "reason": reason + ": saved chart layer",
            "tier": "classical", "dispatch": False}

storm = struct(record = _record, machine = _machine, wrap = _wrap)
step = struct(done = _done)
"""
    # An old/retired label must resolve from the bundle, not the shipped tree.
    helper = "//projects/firestorm/defs:historical_v1.star"
    module = ":chart.star"
    sources = {
        helper: "def reason():\n    return saved_reason\n",
        module: f"""
load({json.dumps(helper)}, "reason")

def decide(facts):
    return step.done(reason = reason())

chart = storm.machine(name = "chart", entry = decide, args = [storm.record()], decision = True)
""",
    }
    layers = {digest(text): text for text in [prelude, machine_prelude, *sources.values()]}
    manifest = {
        "layers": sorted(layers),
        "modules": {label: digest(source) for label, source in sources.items()},
        "prelude": digest(prelude),
        "machine_prelude": digest(machine_prelude),
    }
    saved = read(write(Bundle(manifest, layers), tmp_path / "bundle"))
    reference = {"kind": "machine_ref", "label": module, "name": "chart"}
    chart = applied_chart(saved, reference)
    replayed = StateChart.from_definition(chart.definition, chart.name)
    assert replayed.digest == chart.digest
    assert replayed.decide({})["reason"] == "saved rule layer: saved chart layer"
    # Decoding an existing receipt must not re-encode it to the current serializer's bytes.
    original = json.dumps(json.loads(chart.definition), indent=2)
    embedded = StateChart.from_definition(original, chart.name)
    assert embedded.definition == original and embedded.digest == digest(original).removeprefix("sha256:")
    assert embedded.decide({}) == replayed.decide({})
    history = HistoricalRules(saved, saved.manifest_id)
    assert history.call({"kind": "function", "label": helper, "name": "reason"}) == "saved rule layer"

    # Repeat from an independent copy, then change one layer at a time at the same labels.
    ref = {"kind": "function", "label": module, "name": "decide"}
    copy = Bundle(dict(saved.manifest), dict(saved.layers))
    same_pin = HistoricalRules(copy, saved.manifest_id)
    assert bundle_loader(copy) is bundle_loader(saved)
    assert same_pin.call(ref, {})["reason"] == "saved rule layer: saved chart layer"
    for layer_key, original, updated, expected in (
        ("prelude", "saved rule layer", "new rule layer", "new rule layer: saved chart layer"),
        ("machine_prelude", "saved chart layer", "new chart layer", "saved rule layer: new chart layer"),
        ("modules", "return saved_reason", 'return "new helper"', "new helper: saved chart layer"),
    ):
        altered = Bundle(dict(saved.manifest), dict(saved.layers))
        if layer_key == "modules":
            altered.manifest["modules"] = dict(saved.manifest["modules"])
            refs, key = altered.manifest["modules"], helper
        else:
            refs, key = altered.manifest, layer_key
        text = altered.layers[refs[key]].replace(original, updated)
        refs[key] = digest(text)
        altered.layers[refs[key]] = text
        with pytest.raises(RuleError, match="does not match its recorded revision"):
            HistoricalRules(altered, saved.manifest_id)
        assert HistoricalRules(altered, altered.manifest_id).call(ref, {})["reason"] == expected
        assert history.call(ref, {})["reason"] == "saved rule layer: saved chart layer"

    corrupt = Bundle(saved.manifest, {**saved.layers, saved.manifest["modules"][helper]: "changed source"})
    with pytest.raises(RuleError, match="does not match its digest"):
        HistoricalRules(corrupt, saved.manifest_id)
    with pytest.raises(RuleError, match="native execution requires a graph_ref"):
        RuleRuntime(saved).graph(ref)


def test_a_stormfile_can_pin_its_own_review_repair_policy(tmp_path: Path) -> None:
    default = build_stormfile(STORMFILE)
    default_hook = _flows(default)["cl-review"]["attr"]["on_verdict"]
    assert default_hook["name"] == "on_verdict"
    assert default.manifest["modules"][default_hook["label"]] in default.layers

    path = _project(tmp_path, REVIEW_ONLY.replace(
        "{extra}", ', max_repairs = 1, on_verdict = storm.graph_ref(":repair.star", "hook")',
    ))
    (tmp_path / "repair.star").write_text(
        'def route(facts):\n    if facts.pr != 27:\n        fail("expected PR 27")\n    return {"action": "ignore"}\n'
        'hook = storm.rule(name = "route", arguments = [storm.provider("struct")], '
        'graph = {"run": storm.node(route, storm.provider("dict"))})\n',
    )
    bundle = build_stormfile(path)
    attributes = _flows(bundle)["review"]["attr"]
    assert attributes["max_repairs"] == 1
    assert PinnedRules(bundle).policy(attributes["on_verdict"])(record(pr=27)) == {"action": "ignore"}


def test_prime_instruction_templates_are_content_addressed(tmp_path: Path) -> None:
    bundle = read(write(build_stormfile(STORMFILE), tmp_path / "bundle"))
    pinned = bundle.manifest["prompt_fragments"]
    assert pinned["prime_wake"] in bundle.layers
    assert pinned["prime_conversation"] in bundle.layers
    assert "Unaccounted open debt rows remain: foo: 2." in fragment(
        "prime_wake", bundle, kind="idle", unaccounted="foo: 2",
    )
    assert "Continue from the conversation above." in fragment("prime_conversation", bundle, kind="apex_resume")


def test_prime_wake_fragments_keep_the_old_render_contract() -> None:
    standing = {"kind": "standing", "restated": False, "goal": "Keep CI green.", "subgoals": ()}
    # New fragments still work with older runtimes that do not pass the new keywords.
    assert "<objective>\nKeep CI green.\n</objective>" in fragment("prime_wake", None, **standing)
    # Compaction also restates the absence of constraints so stale ones are not revived.
    assert "<subgoals>\nNone.\n</subgoals>" in fragment("prime_wake", None, **standing, compacted=True)
    # A previously applied fragment can ignore the new keywords and keep its own full wake text.
    layer = "{% if kind == 'standing' %}<objective>{{ goal }}</objective>{% endif %}"
    digest = hashlib.sha256(layer.encode()).hexdigest()
    old = Bundle(manifest={"prompt_fragments": {"prime_wake": digest}}, layers={digest: layer})
    assert fragment("prime_wake", old, **standing, include_objective=False, compacted=False).strip() == (
        "<objective>Keep CI green.</objective>"
    )


def test_a_project_can_apply_a_custom_rule_and_pin_its_graphs(tmp_path: Path) -> None:
    (tmp_path / "flow.star").write_text(
        "def offer(phase, patch, roster, results):\n    return []\n"
        "def finish(phase, patch, roster, results):\n    return {}\n"
        "_dict = storm.provider('dict')\n"
        "run = storm.rule(name='run', arguments=[storm.provider('string'), _dict, storm.provider('struct'), _dict], graph={\n"
        "    'run': storm.select(0, {'offer': 'offer', 'aggregate': 'finish'}),\n"
        "    'offer': storm.node(offer, storm.provider('list')),\n"
        "    'finish': storm.node(finish, _dict, handoffs={'post': 'post'}), 'post': storm.effect('post')})\n"
        "def identity(pr):\n"
        "    return str(pr.number)\n\n"
        "def resource(ctx):\n"
        "    return ctx.item.head\n"
        "identity_graph = storm.rule(name='identity', arguments=[storm.provider('struct')], "
        "graph={'run': storm.node(identity, storm.provider('string'))})\n"
        "resource_graph = storm.rule(name='resource', arguments=[storm.provider('struct')], "
        "graph={'run': storm.node(resource, storm.provider('string'))})\n"
    )
    (tmp_path / "rules.star").write_text(
        """
custom = storm.rule(
    name = "custom", implementation = storm.graph_ref(":flow.star", "run"),
    key = storm.graph_ref(":flow.star", "identity_graph"),
    resources = {"starting_head": storm.graph_ref(":flow.star", "resource_graph")},
    attrs = {
        "repo": attr.repo(mandatory = True),
        "identity": attr.identity(mandatory = True),
        "options": attr.object(),
    },
)
""",
    )
    stormfile = _project(
        tmp_path,
        """
load(":rules.star", "custom")
repo = storm.repo(name = "r", forge = "https://forge", repo = "o/r", clone = "ssh://forge/o/r.git")
reviewer = storm.identity(login = "reviewer", token = storm.env_secret("REVIEWER_TOKEN"))
custom_pull = custom(
    name = "custom-pull", repo = repo, identity = reviewer,
    options = struct(greeting = "hi", literal = {"kind": "starlark_struct", "fields": {"a": 1}}),
)
apply([flowset(name = "custom", flows = [custom_pull], triggers = [
    storm.trigger(custom_pull, source.forgejo_pulls(repo, reviewer), on = [storm.timer(duration.minutes(1))]),
])])
""",
    )
    bundle = build_stormfile(stormfile)
    target = _flows(bundle)["custom-pull"]
    assert target["rule"] == "custom" and target["adapter"] is None
    assert target["implementation"] == {"kind": "graph_ref", "label": ":flow.star", "name": "run"}
    assert target["key"]["name"] == "identity_graph"
    assert target["resources"]["starting_head"] == {"kind": "graph_ref", "label": ":flow.star", "name": "resource_graph"}
    assert target["attr"]["options"] == {
        "kind": "starlark_struct",
        "fields": {
            "greeting": "hi",
            "literal": {"kind": "starlark_dict", "fields": {"kind": "starlark_struct", "fields": {"a": 1}}},
        },
    }
    assert bundle.layers[bundle.manifest["modules"][":flow.star"]].startswith("def offer(")
    flow_source = tmp_path / "flow.star"
    flow_source.write_text(
        flow_source.read_text() + '\nrun = "not a graph"\n'
    )
    assert check(stormfile) == [":flow.star run must be a graph_ref"]


def test_deployment_pipeline_hooks_configure_the_applied_watch(tmp_path: Path) -> None:
    (tmp_path / "transforms.star").write_text("""
def add_slot(target):
    attributes = target["attr"]
    return dict(target, attr = dict(attributes, slots = attributes["slots"] + 1))

def double_slots(target):
    attributes = target["attr"]
    return dict(target, attr = dict(attributes, slots = attributes["slots"] * 2))
""")
    declarations = REVIEW_ONLY.format(extra="").split("apply([flowset", 1)[0]
    stormfile = _project(
        tmp_path,
        'load(":transforms.star", "add_slot", "double_slots")\n'
        + declarations
        + """
smoke = review_minion(name = "smoke", repo = REPO, critic = critic, identity = REVIEWER, slots = 1)
storm.apply([storm.deployment(
    name = "small",
    targets = [review, smoke],
    triggers = [
        storm.trigger(target, source.forgejo_pulls(REPO, REVIEWER), on = [storm.timer(duration.minutes(1))])
        for target in [review, smoke]
    ],
    pipeline = [add_slot, double_slots],
)])
""",
    )
    instance = tmp_path / "instance"
    install(build_stormfile(stormfile), instance, environ={"REVIEWER_TOKEN": "test-token"})

    targets = standing_targets(instance)
    assert {name: config.slots for name, (config, _) in targets.items()} == {"review": 8, "smoke": 4}


def test_nested_reviewer_prompt_is_checked_and_critic_is_optional(tmp_path: Path) -> None:
    options = """
    workflow = storm.graph_ref("@firestorm//defs:review_panel.star", "panel_workflow"),
    workflow_options = struct(reviewers = [struct(name = "schema", actor = critic)]),
"""
    source = REVIEW_ONLY.format(extra="," + options).replace(", critic = critic", "")
    stormfile = _project(tmp_path, source.replace('PromptRef("prompts/critic.md.j2")', 'PromptRef("local.md.j2")'))
    local = tmp_path / "local.md.j2"
    local.write_text("Check {{ novelty.files }} and {{ mispelled }}.")
    [problem] = check(stormfile)
    assert "local.md.j2 uses mispelled, which review_minion does not pass its workflow_options.reviewers.actor" in problem
    local.write_text("Check {{ novelty.files }}.")
    flow = _flows(build_stormfile(stormfile))["review"]
    assert flow["attr"]["critic"] is None
    profile = flow["attr"]["workflow_options"]["fields"]["reviewers"][0]
    assert profile["kind"] == "starlark_struct"
    assert profile["fields"]["actor"]["template"]["digest"].startswith("sha256:")
    assert flow["attr"]["report_protocol"]["digest"].startswith("sha256:")
    stormfile.write_text(source.replace('name = "schema"', 'name = "with spaces"'))
    assert "reviewer name" in check(stormfile)[0]


def test_standing_trigger_descriptors_preserve_transport_and_refuse_mismatches(tmp_path: Path) -> None:
    install(build_stormfile(STORMFILE), tmp_path, environ=SECRETS, read_1password=lambda _: True)
    installed = standing_targets(tmp_path)
    for job in ("cl-review", "cl-mend", "cl-isolated"):
        applied, found = installed[job]
        trigger = copy.deepcopy(next(trigger for trigger in found.triggers if trigger["target"] == job))
        config = trigger_config(found.target, trigger)
        repo, identity = found.target["attr"]["repo"], found.target["attr"]["identity"]
        assert (config.id, config.kind, config.forgejo_url, config.repo, config.clone_url, config.trusted_ref) == (
            job,
            applied.kind,
            repo["forge"],
            repo["repo"],
            repo["clone"],
            repo["trusted_ref"],
        )
        assert config.credential == f"env:{identity['token'].removeprefix('<SECRET:env:').removesuffix('>')}"
        assert config.trigger_bound
        if job == "cl-review":
            assert config.interval_seconds == 300
            assert config.webhook_events == ("pull_request", "pull_request_review")
            assert config.policy.active_within_seconds == 72 * 3600
            assert config.policy.exclude_labels == ("stale: needs rework", "do not merge")
            trigger["on"].extend(
                [
                    {"kind": "timer", "every": {"seconds": 30}},
                    {"kind": "webhook", "events": ["push", "pull_request"]},
                ]
            )
            normalized = trigger_config(found.target, trigger)
            assert normalized.interval_seconds == 30
            assert normalized.webhook_events == ("pull_request", "pull_request_review", "push")
        else:
            assert config.interval_seconds == 900 and config.webhook_events == ()
            assert (config.author_name, config.author_email) == ("claude", "claude@claude.ai")
            if job == "cl-mend":
                assert (config.midden_url, config.midden_credential) == (
                    "https://midden.tirefireind.us",
                    "env:FIRESTORM_MIDDEN_TOKEN",
                )
            else:
                assert config.ledger_path == "tools/ci/isolated/isolated-tests.sinbin"
        for key in ("repo", "identity"):
            bad = copy.deepcopy(trigger)
            bad["source"][key] = "wrong"
            with pytest.raises(BundleError, match="same repository and identity"):
                trigger_config(found.target, bad)
        bad = copy.deepcopy(trigger)
        bad["source"]["kind"] = "unsupported"
        with pytest.raises(KeyError):
            trigger_config(found.target, bad)


def test_standing_saved_policy_refusal_and_precedence(tmp_path: Path) -> None:
    install(build_stormfile(STORMFILE), tmp_path, environ=SECRETS, read_1password=lambda _: True)
    installed = standing_targets(tmp_path)
    common = {
        "forge": "https://git.tirefireind.us",
        "repo": "contact-light/source",
        "clone": "ssh://saved/clone.git",
        "login": "saved-user",
        "credential": "env:SAVED_TOKEN",
        "enabled": False,
        "retry": {"attempts": 5, "nudges": 0},
    }
    repairs = {
        **common,
        "role": "mender",
        "repair": {"branch_prefix": "saved/repair-"},
        "scope": {"labels": ["saved-*"], "only_spans": [7]},
        "runner_secrets": {"mender": {"RUNNER_KEY": "saved-secret"}},
    }
    review = {
        **common,
        "role": "critic",
        "scope": {"only_pulls": [17], "exclude_labels": ["saved-exclude"]},
        "runner_secrets": {"critic": {"RUNNER_KEY": "saved-secret"}},
    }
    for job, options in (
        ("cl-review", review),
        ("cl-mend", {**repairs, "midden": "https://saved", "midden_credential": "env:SAVED_MIDDEN"}),
        ("cl-isolated", {**repairs, "ledger": "saved/tests.sinbin"}),
    ):
        applied, found = installed[job]
        saved = {"kind": applied.kind, "options": options}
        merged = standing_job_settings(installed[job], saved)
        assert (merged.id, merged.forgejo_url, merged.clone_url, merged.credential) == (
            applied.id,
            applied.forgejo_url,
            applied.clone_url,
            applied.credential,
        )
        assert (merged.enabled, merged.max_nudges, merged.runner_secrets) == (False, 0, options["runner_secrets"])
        assert merged.slots == applied.slots and merged.policy.max_attempts == 5
        assert standing_job_settings(installed[job], {"kind": "different", "options": {}}) == applied
        with pytest.raises(ValueError):
            standing_job_settings(installed[job], {"kind": applied.kind, "options": {}})
        if job == "cl-review":
            assert merged.policy.only_pulls == (17,)
            assert merged.policy.exclude_labels == (*applied.policy.exclude_labels, "saved-exclude")
            assert merged.policy.hold_labels == applied.policy.hold_labels
        else:
            assert merged.policy.branch_prefix == applied.policy.branch_prefix != "saved/repair-"
            assert (merged.policy.labels, merged.policy.only_spans) == (("saved-*",), (7,))
            assert (merged.midden_url, merged.ledger_path) == (applied.midden_url, applied.ledger_path)
            no_prefix = replace(
                found,
                target={**found.target, "attr": {**found.target["attr"], "branch_prefix": ""}},
            )
            assert standing_job_settings((applied, no_prefix), saved).policy.branch_prefix == "saved/repair-"


@pytest.mark.parametrize(
    "source,schedule,error",
    [
        ("source.forgejo_pulls(REPO, REVIEWER)", "storm.timer(duration.minutes(0))", "need positive timers"),
        ('source.sinbin_entries(REPO, path = "ledger")', "storm.timer(duration.minutes(1))", "not a supported source"),
        ("source.forgejo_pulls(REPO, other)", "storm.timer(duration.minutes(1))", "same repository and identity"),
    ],
)
def test_bad_trigger_cannot_be_installed(tmp_path: Path, source: str, schedule: str, error: str) -> None:
    built = REVIEW_ONLY.format(extra="").replace(
        'apply([flowset(name = "small", flows = [review])])',
        'other = storm.identity(login = "other", token = storm.env_secret("OTHER_TOKEN"))\n'
        f'watch = storm.trigger(review, {source}, on = [{schedule}])\n'
        'apply([flowset(name = "small", flows = [review], triggers = [watch])])',
    )
    assert error in check(_project(tmp_path, built))[0]


@pytest.mark.parametrize(
    "key,secret",
    [("OP_SERVICE_ACCOUNT_TOKEN", "OTHER_TOKEN"), ("RENAMED", "OP_CONNECT_TOKEN")],
)
def test_actor_cannot_forward_host_password_manager_credentials(tmp_path: Path, key: str, secret: str) -> None:
    source = REVIEW_ONLY.format(extra="").replace(
        'template = PromptRef("prompts/critic.md.j2")',
        f'template = PromptRef("prompts/critic.md.j2"), env = {{"{key}": env_secret("{secret}")}}',
    )
    assert "forward host-only credentials" in check(_project(tmp_path, source))[0]


def test_stormfile_cannot_name_the_landing_credential(tmp_path: Path) -> None:
    source = REVIEW_ONLY.format(extra="").replace(
        'template = PromptRef("prompts/critic.md.j2")',
        'template = PromptRef("prompts/critic.md.j2"), env = {"RENAMED": env_secret("FIRESTORM_LANDING_TOKEN")}',
    )
    assert "landing credential cannot be referenced" in check(_project(tmp_path, source))[0]


@pytest.mark.parametrize("text", ["", " \n\t"])
def test_blank_actor_prompt_fails_the_check(tmp_path: Path, text: str) -> None:
    stormfile = _project(tmp_path, REVIEW_ONLY.format(extra=""))
    (tmp_path / "prompts").mkdir()
    (tmp_path / "prompts" / "critic.md.j2").write_text(text)
    assert check(stormfile) == ["review: critic's template prompts/critic.md.j2 is blank"]


def test_a_prompt_using_what_its_rule_does_not_pass_fails_the_check(tmp_path: Path) -> None:
    stormfile = _project(tmp_path, REVIEW_ONLY.format(extra=""))
    # A prompt beside the Stormfile is taken before Firestorm's packaged one of the same name.
    (tmp_path / "prompts").mkdir()
    (tmp_path / "prompts" / "critic.md.j2").write_text("Review #{{ pr }}. The plan: {{ head_plan }}.")
    [problem] = check(stormfile)
    assert problem == (
        "review: critic's template prompts/critic.md.j2 uses head_plan, which review_minion does not pass its critic"
    )
    # Firestorm's own critic prompt is within what the rule passes.
    (tmp_path / "prompts" / "critic.md.j2").unlink()
    assert check(stormfile) == []


@pytest.mark.parametrize(
    "extra,complaint",
    [
        (', slots = "three"', "review (review_minion): slots must be a int"),
        (", cadence = 5", "review (review_minion) takes no cadence"),
        (", identity = REVIEWER", "repeated named argument"),
    ],
)
def test_a_target_is_checked_against_its_rule(tmp_path: Path, extra: str, complaint: str) -> None:
    with pytest.raises(StormfileError, match=re.escape(complaint)):
        evaluate(_project(tmp_path, REVIEW_ONLY.format(extra=extra)))


def test_a_mandatory_attr_and_a_ref_of_the_wrong_rule_are_refused(tmp_path: Path) -> None:
    missing = REVIEW_ONLY.format(extra="").replace(", identity = REVIEWER", "")
    with pytest.raises(StormfileError, match="review \\(review_minion\\) needs identity"):
        evaluate(_project(tmp_path, missing))
    wrong = REVIEW_ONLY.format(extra="").replace(
        'apply([flowset(name = "small", flows = [review])])',
        'load("//projects/firestorm/defs:minions.star", "mend_minion")\n'
        'mend = mend_minion(name = "m", repo = REPO, mender = critic, identity = REVIEWER, review_ref = review,\n'
        '                   rebase_ref = review, branch_prefix = "x-")\n'
        'apply([flowset(name = "small", flows = [review, mend])])',
    )
    with pytest.raises(StormfileError, match="m \\(mend_minion\\): rebase_ref must be a rebase_minion target"):
        evaluate(_project(tmp_path, wrong))


def test_apply_installs_once_every_secret_resolves_and_writes_none(tmp_path: Path) -> None:
    bundle = build_stormfile(STORMFILE)
    instance = tmp_path / "instance"
    with pytest.raises(BundleError, match="no FIRESTORM_MIDDEN_TOKEN in the host's environment"):
        install(bundle, instance, environ={**SECRETS, "FIRESTORM_MIDDEN_TOKEN": ""}, read_1password=lambda _: True)
    with pytest.raises(BundleError, match="1Password cannot read it"):
        install(bundle, instance, environ=SECRETS, read_1password=lambda _: False)
    assert not (instance / "bundles").exists()
    installed = install(bundle, instance, environ=SECRETS, read_1password=lambda _: True)
    assert installed == instance / "bundles" / bundle.manifest_id.removeprefix("sha256:")
    assert read(installed).manifest_id == bundle.manifest_id
    pointer = json.loads((instance / "bundles" / "active" / "contact-light.json").read_text())
    assert pointer["manifest_id"] == bundle.manifest_id
    written = "".join(path.read_text() for path in instance.rglob("*") if path.is_file())
    assert not any(value in written for value in SECRETS.values())


def test_a_written_bundle_is_checked_against_its_digests_when_read(tmp_path: Path) -> None:
    bundle = build_stormfile(STORMFILE)
    written = write(bundle, tmp_path / "bundle")
    layer = next(path for path in (written / "layers").iterdir())
    layer.write_text("Something else entirely.")
    with pytest.raises(BundleError, match="does not match its digest"):
        read(written)


@pytest.mark.parametrize("strategy", ["heavy", "prewalk_light", "plan_light", "unknown"])
def test_mend_authoring_strategy_compiles_with_a_finisher(tmp_path: Path, strategy: str) -> None:
    path = _project(
        tmp_path,
        STORMFILE.read_text().replace(
            'name = "cl-tasks",',
            f'name = "cl-tasks", strategy = "{strategy}", finisher = implementer_bundle,',
        ),
    )
    if strategy == "unknown":
        with pytest.raises(BundleError, match="strategy"):
            build_stormfile(path)
        bundle = build_stormfile(STORMFILE)
        _flows(bundle)["cl-tasks"]["attr"]["strategy"] = strategy
        with pytest.raises(BundleError, match="invalid mend strategy"):
            read(write(bundle, tmp_path / "bundle"))
        return
    bundle = build_stormfile(path)
    tasks = _flows(read(write(bundle, tmp_path / "bundle")))["cl-tasks"]
    assert tasks["attr"]["strategy"] == strategy
    assert tasks["attr"]["planner"] is None
    assert tasks["inputs"]["planner"] == tasks["inputs"]["mender"]


@pytest.mark.parametrize("strategy", ["prewalk_light", "plan_light"])
def test_mend_light_strategy_requires_a_finisher_when_built_or_read(tmp_path: Path, strategy: str) -> None:
    path = _project(
        tmp_path, STORMFILE.read_text().replace('name = "cl-tasks",', f'name = "cl-tasks", strategy = "{strategy}",')
    )
    with pytest.raises(BundleError, match=rf"cl-tasks: strategy {strategy} requires finisher"):
        build_stormfile(path)

    bundle = build_stormfile(STORMFILE)
    _flows(bundle)["cl-tasks"]["attr"]["strategy"] = strategy
    with pytest.raises(BundleError, match=rf"cl-tasks: strategy {strategy} requires finisher"):
        read(write(bundle, tmp_path / "bundle"))


def test_mend_planner_must_be_an_actor_bundle(tmp_path: Path) -> None:
    path = _project(
        tmp_path, STORMFILE.read_text().replace('name = "cl-tasks",', 'name = "cl-tasks", planner = "not an actor",')
    )
    with pytest.raises(BundleError, match="planner.*actor_bundle"):
        build_stormfile(path)

    bundle = build_stormfile(STORMFILE)
    _flows(bundle)["cl-tasks"]["attr"]["planner"] = "not an actor"
    with pytest.raises(BundleError, match="planner.*actor_bundle"):
        read(write(bundle, tmp_path / "bundle"))


def test_the_cli_checks_builds_and_applies(tmp_path: Path, capsys, monkeypatch) -> None:
    assert main(["check", str(STORMFILE)]) == 0
    assert (
        main(["build", str(STORMFILE), "-o", str(tmp_path / "bundle"), "--pin", "critic.model=openai/gpt-6-luna"]) == 0
    )
    built = capsys.readouterr().out.strip()
    bundle = read(tmp_path / "bundle")
    assert bundle.manifest_id == built
    assert _flows(bundle)["cl-review"]["attr"]["critic"]["model"]["model"] == "gpt-6-luna"
    env = tmp_path / "firestorm.env"
    env.write_text("".join(f"{key}={value}\n" for key, value in SECRETS.items()))
    for key in SECRETS:
        monkeypatch.delenv(key, raising=False)
    assert (
        main(
            [
                "apply",
                str(tmp_path / "bundle"),
                "--instance",
                str(tmp_path / "instance"),
                "--env-file",
                str(env),
                "--skip-1password",
            ]
        )
        == 0
    )
    assert (tmp_path / "instance" / "bundles" / "active" / "contact-light.json").is_file()
    bad = _project(tmp_path / "bad", REVIEW_ONLY.format(extra=", cadence = 5"))
    assert main(["check", str(bad)]) == 1
    assert "takes no cadence" in capsys.readouterr().err


def test_prompts_resolve_when_firestorm_spans_several_directories(tmp_path: Path) -> None:
    """firestorm is a namespace package: a deployment may put more than one portion of it on the path,
    and a packaged prompt is still found in whichever portion holds it."""

    # Another portion with templates of its own, as a release beside a source tree has.
    (tmp_path / "firestorm" / "templates").mkdir(parents=True)
    code = (
        "import sys; from pathlib import Path; from firestorm.bundles.manifest import build_stormfile; "
        "build_stormfile(Path(sys.argv[1])); print('built')"
    )
    env = {**os.environ, "PYTHONPATH": os.pathsep.join([str(tmp_path), *sys.path])}
    done = subprocess.run(
        [sys.executable, "-c", code, str(STORMFILE)], env=env, capture_output=True, text=True, timeout=120, check=False
    )
    assert done.stdout.strip() == "built", done.stderr[-2000:]


def test_a_watchdog_minion_audits_primes_by_the_authority_it_is_given(tmp_path: Path) -> None:
    watchdog = _flows(build_stormfile(STORMFILE))["cl-watchdog"]
    attr = watchdog["attr"]
    # It names no prime itself: the prime template points at it, and it audits every storm invoked from that.
    assert (attr["targets"], attr["authority"], attr["every"]["seconds"]) == ([], "redrive", 900)
    assert _flows(build_stormfile(STORMFILE))["cl-prime"]["attr"]["watchdog_ref"] == {"ref": "cl-watchdog"}
    assert attr["auditor"]["template"]["path"] == "prompts/watchdog.md.j2"
    # Only a prime is audited.
    over_minion = STORMFILE.read_text().replace(
        "    auditor = watchdog_bundle,\n", "    auditor = watchdog_bundle,\n    targets = [cl_mend],\n"
    )
    with pytest.raises(
        StormfileError, match=re.escape("cl-watchdog (watchdog_minion): targets must be a list of prime targets")
    ):
        evaluate(_project(tmp_path / "over-minion", over_minion))


def test_a_stormfile_is_a_set_of_templates_and_holds_no_goal(tmp_path: Path) -> None:
    """A prime is a template a storm is invoked from: its goal, title and working branch are the storm's, so
    none of them can be written in a Stormfile, and its task minion's branches follow whichever storm runs it."""
    flows = _flows(build_stormfile(STORMFILE))
    prime = flows["cl-prime"]["attr"]
    assert not {"goal", "title", "working_branch", "integration_pr"} & set(prime)
    assert flows["cl-tasks"]["attr"]["branch_prefix"] == ""
    with_goal = STORMFILE.read_text().replace(
        '    name = "cl-prime",\n', '    name = "cl-prime",\n    goal = "Do it.",\n'
    )
    with pytest.raises(StormfileError, match="cl-prime \\(prime\\) takes no goal"):
        evaluate(_project(tmp_path / "with-goal", with_goal))
    with_ref = STORMFILE.read_text().replace(
        '    name = "cl-prime",\n', '    name = "cl-prime",\n    title = GoalRef("g.md"),\n'
    )
    with pytest.raises(StormfileError, match="GoalRef"):
        evaluate(_project(tmp_path / "with-ref", with_ref))


def test_apply_counts_a_secret_the_instance_is_provisioned_with(tmp_path: Path) -> None:
    """An instance's services may be given their tokens at run time (systemd credentials its wrapper exports),
    not by the shell that applies a bundle: its config.json names those, and they resolve."""
    bundle = build_stormfile(STORMFILE)
    instance = tmp_path / "instance"
    instance.mkdir()
    with pytest.raises(BundleError, match="no FIRESTORM_AUTHOR_TOKEN in the host's environment"):
        install(bundle, instance, environ={}, read_1password=None)
    (instance / "config.json").write_text(
        json.dumps({"instance_root": str(instance), "provisioned_secrets": sorted(SECRETS)})
    )
    installed = install(bundle, instance, environ={}, read_1password=None)
    assert read(installed).manifest_id == bundle.manifest_id


_GRAPH_BODY = """
def body(*args):
    fail("authoring must not execute compute nodes")

D = storm.provider("dict")
policy = storm.rule(name = "policy", arguments = [D, D], graph = {"run": storm.node(body, D)})
"""


def test_graph_composition_cannot_mutate_the_checked_declaration(tmp_path):
    (tmp_path / "policy.star").write_text(_GRAPH_BODY.replace('graph = {"run": storm.node(body, D)}', 'graph = nodes')
        .replace('policy = storm.rule', 'nodes = {"run": storm.node(body, D)}\npolicy = storm.rule') + '''
nodes.update(run = storm.node(body, D, handoffs = {"send": "effect"}), effect = storm.effect("unknown"))
policy.nodes.update(nodes)
''')
    bundle = build_stormfile(_project(tmp_path, _WEBHOOK_TARGETS + "\nstorm.apply([first])\n"))
    [target] = next(bundle.iter_deployments()).targets
    graph = RuleRuntime(bundle).graph(target["implementation"])
    assert graph.analysis.states == {"run"}
    assert not graph.analysis.handoffs


@pytest.mark.parametrize("shape", ["conflicting_selectors", "ambiguous_successors"])
def test_unused_graph_rejects_dead_branches(tmp_path, shape):
    if shape == "conflicting_selectors":
        graph = '''{
    "run": storm.select(0, {"on": "inner"}),
    "inner": storm.select(0, {"on": "leaf", "off": "leaf"}),
    "leaf": storm.node(body, D),
}'''
        expected = "unreachable selector branch inner['off']"
    else:
        graph = '''{
    "run": storm.node(body, D, next = ["a", "b"]),
    "a": storm.node(body, D),
    "b": storm.node(body, D),
}'''
        expected = "a and b share a successor callable"
    path = _project(tmp_path, _GRAPH_BODY.replace('graph = {"run": storm.node(body, D)}', 'graph = ' + graph).replace(
        'arguments = [D, D]', 'arguments = [storm.provider("string")]'
    ) + "\nstorm.apply([])\n")
    assert expected in "\n".join(check(path))


@pytest.mark.parametrize("stage", ["default", "unattached", "staged", "applied"])
def test_review_slot_is_checked_before_and_after_attachment(tmp_path, stage):
    (tmp_path / "policy.star").write_text(_GRAPH_BODY.replace('arguments = [D, D]', 'arguments = [D], decision = True'))
    ref = 'storm.graph_ref(":policy.star", "policy")'
    stock = 'storm.graph_ref("@firestorm//defs:review_sweep.star", "review_admission")'
    default = ref if stage == "default" else stock
    declaration = f'''
review = storm.rule(name = "review", adapter = "review", attrs = {{}},
                    decisions = {{"turn_compat": {default}}})
'''
    if stage != "default":
        assert check(_project(tmp_path, declaration + "storm.apply([])\n")) == []
        declaration += f'target = review(name = "target", decisions = {{"turn_compat": {ref}}})\n'
    if stage in {"applied", "staged"}:
        declaration += 'deployment = storm.flowset(name = "reviews", flows = [target])\n'
    path = _project(tmp_path, declaration + ('storm.apply([deployment])' if stage == "applied" else 'storm.apply([])'))
    assert "the host supplies 3; graph declares 1" in "\n".join(check(path))


@pytest.mark.parametrize(("adapter", "slot", "args", "expected"), [
    ("mend", "turn", '[S, D]', "host supplies dict at argument 0"),
    ("mend", "turn", '[D, S]', "host supplies dict at argument 1"),
    ("watchdog", "wake", '[D]', "the host supplies 2; graph declares 1"),
    ("prime", "follow", '[S, D]', "missing route"),
    ("prime", "catch_up", '[D]', "the host requires a decision graph"),
])
def test_uninstantiated_non_review_slot_uses_host_arguments_and_routes(tmp_path, adapter, slot, args, expected):
    (tmp_path / "policy.star").write_text('''
def body(*args): fail("do not execute")
S = storm.provider("string")
D = storm.provider("dict")
''' + ('''nodes = {"run": storm.select(0, {"observe": "leaf"}), "leaf": storm.node(body, D)}
''' if slot == "follow" else 'nodes = {"run": storm.node(body, D)}\n') + f'''
policy = storm.rule(name = "policy", arguments = {args}, graph = nodes, decision = {slot != "catch_up"})
''')
    path = _project(tmp_path, f'''
unused = storm.rule(name = "unused", adapter = "{adapter}", attrs = {{}},
                    decisions = {{"{slot}": storm.graph_ref(":policy.star", "policy")}})
storm.apply([])
''')
    assert expected in "\n".join(check(path))


def test_unbound_implementation_must_fit_a_supported_host(tmp_path):
    (tmp_path / "policy.star").write_text(_GRAPH_BODY.replace(
        '{"run": storm.node(body, D)}',
        '{"run": storm.node(body, D, handoffs = {"collect": "effect"}), "effect": storm.effect("review_collect")}',
    ))
    path = _project(tmp_path, '''
unused = storm.rule(name = "unused", implementation = storm.graph_ref(":policy.star", "policy"), attrs = {})
storm.apply([])
''')
    assert "implementation has no supported host contract" in "\n".join(check(path))


_WEBHOOK_TARGETS = '''
repo = storm.repo(name = "r", forge = "https://forge", repo = "o/r", clone = "ssh://forge/o/r.git")
rule = storm.rule(name = "receiver", implementation = storm.graph_ref(":policy.star", "policy"), attrs = {"repo": attr.repo()})
a = rule(name = "a", repo = repo)
b = rule(name = "b", repo = repo)
hook = source.webhook(name = "notice", path = "/api/webhooks/o/r/notice", secret_ref = storm.env_secret("HOOK"), verify = "bearer")
first = storm.flowset(name = "first", flows = [a], triggers = [storm.trigger(a, hook)])
'''


@pytest.mark.parametrize("applied", ["[]", "[first]", "[first, duplicate]"])
def test_webhook_paths_are_unique_across_current_declarations(tmp_path, applied):
    (tmp_path / "policy.star").write_text(_GRAPH_BODY)
    path = _project(tmp_path, _WEBHOOK_TARGETS + f'''
duplicate = storm.flowset(name = "duplicate", flows = [b], triggers = [storm.trigger(b, hook)])
storm.apply({applied})
''')
    assert check(path) == ["webhook source paths must be unique across a bundle"]


def test_staged_only_reference_is_an_admission_input_not_a_runtime_pin(tmp_path):
    policy = tmp_path / "policy.star"
    policy.write_text(_GRAPH_BODY)
    path = _project(tmp_path, _WEBHOOK_TARGETS + "\nstorm.apply([])\n")
    before = build_stormfile(path)
    assert not before.deployments and not before.manifest["secrets"] and ":policy.star" not in before.manifest["modules"]
    assert ":policy.star" in before.manifest["authoring"]["modules"]
    policy.write_text(_GRAPH_BODY + "\n# This is not part of the applied module closure.\n")
    after = build_stormfile(path)
    nonruntime = {"authoring", "layers"}
    assert {k: v for k, v in before.manifest.items() if k not in nonruntime} == {
        k: v for k, v in after.manifest.items() if k not in nonruntime
    }
    assert after.manifest_id != before.manifest_id
    path.unlink()
    policy.unlink()
    validate_current(read(write(after, tmp_path / "prebuilt")))


_UNBOUND_GRAPH = """
def never_run(mode): fail("static analysis must not call this")

unbound = storm.rule(name = "unbound", arguments = [storm.provider("string")], graph = {
    "run": storm.select(0, {"preview": "preview", "publish": "gate"}),
    "gate": storm.select(0, {"publish": "publish"}),
    "preview": storm.node(never_run, storm.provider("dict")),
    "publish": storm.node(never_run, storm.provider("dict"), handoffs = {"save": "write"}),
    "write": storm.effect("docs_put"),
})
"""


@pytest.mark.parametrize("staged_only", [False, True])
def test_analyze_frozen_unbound_graph_export_without_host(tmp_path, staged_only):
    module = tmp_path / "policy.star"
    if staged_only:
        module.write_text(_GRAPH_BODY + _UNBOUND_GRAPH)
        path = _project(tmp_path, _WEBHOOK_TARGETS + "storm.apply([])\n")
    else:
        module.write_text(_UNBOUND_GRAPH)
        path = _project(tmp_path, 'load(":policy.star", "unbound")\nstorm.apply([])\n')
    bundle = build_stormfile(path)
    assert not bundle.deployments
    assert (":policy.star" in bundle.manifest["modules"]) == (not staged_only)
    assert (":policy.star" in bundle.manifest["authoring"]["modules"]) == staged_only
    assert build_stormfile(path).manifest_id == bundle.manifest_id
    module.unlink()
    path.unlink()
    reopened = read(write(bundle, tmp_path / "prebuilt"))
    validate_current(reopened)

    # The intrinsic signature can name an effect even though there is no slot or grant.
    graph = analyze_graph_export(reopened, ":policy.star", "unbound")
    requirement = graph.analysis.effects["docs_put"]
    assert (requirement.plugin, requirement.signature.grant) == ("docs", "write_storm_documents")
    preview = graph.reachable(cases={0: "preview"})
    assert preview.states == {"run", "preview"}
    assert not preview.effects and not preview.handoffs
    publish = graph.reachable(cases={0: "publish"})
    assert publish.states == {"run", "gate", "publish", "write"}
    assert publish.effects == {"docs_put": requirement}
    if staged_only:
        with pytest.raises(RuleError, match="rule must come from a bundled module"):
            RuleRuntime(reopened).graph({"kind": "graph_ref", "label": ":policy.star", "name": "unbound"})


def test_analyze_frozen_entrypoint_export_uses_authoring_context(tmp_path):
    source = _UNBOUND_GRAPH.replace('name = "unbound"', 'name = storm.current_repo()["name"]')
    path = _project(tmp_path, source + "\nstorm.apply([])\n")
    bundle = build_stormfile(path, current_repo={"name": "pinned-repo"})
    path.unlink()
    reopened = read(write(bundle, tmp_path / "prebuilt"))
    validate_current(reopened)
    graph = analyze_graph_export(reopened, path.name, "unbound")
    assert graph.name == "pinned-repo"
    assert graph.reachable(cases={0: "publish"}).effects.keys() == {"docs_put"}


def test_impossible_branch_in_unbound_export_refused_in_staged_and_frozen_authoring(tmp_path):
    module = tmp_path / "policy.star"
    source = _GRAPH_BODY + _UNBOUND_GRAPH
    module.write_text(source)
    path = _project(tmp_path, _WEBHOOK_TARGETS + "storm.apply([])\n")
    bundle = build_stormfile(path)
    assert not bundle.deployments and ":policy.star" not in bundle.manifest["modules"]
    assert ":policy.star" in bundle.manifest["authoring"]["modules"]

    # 'preview' is a valid destination, but it cannot be selected again after 'publish'.
    invalid = source.replace('{"publish": "publish"}', '{"publish": "publish", "preview": "preview"}')
    module.write_text(invalid)
    expected = "unbound: unreachable selector branch gate['preview']"
    assert expected in "\n".join(check(path))

    old_key = bundle.manifest["authoring"]["modules"][":policy.star"]
    key = digest(invalid)
    bundle.layers[key] = invalid
    del bundle.layers[old_key]
    bundle.manifest["authoring"]["modules"][":policy.star"] = key
    bundle.manifest["layers"] = sorted(bundle.layers)
    module.unlink()
    path.unlink()
    reopened = read(write(bundle, tmp_path / "prebuilt"))
    with pytest.raises(BundleError, match=re.escape(expected)):
        validate_current(reopened)
    with pytest.raises(StormfileError, match=re.escape(expected)):
        analyze_graph_export(reopened, ":policy.star", "unbound")


@pytest.mark.parametrize(("invalid", "expected"), [
    ("duplicate", "webhook source paths must be unique"),
    ("opaque", "implementation must be a storm.graph_ref"),
    ("wrong_pair", "trigger_watch -> ingress_wake_pr_owner exceeds"),
    ("wrong_result", "host needs dict"),
    ("schedule", "omit on"),
    ("unused_graph", "unknown graph node absent"),
    ("unused_target", "unused: decisions.turn_compat: :policy.star policy: the host requires a decision graph"),
    ("identical_staged", "webhook source paths must be unique"),
    ("no_authoring", "fresh apply requires current authoring inputs"),
])
def test_prebuilt_apply_rechecks_policy_and_transport_before_writes(tmp_path, capsys, invalid, expected):
    (tmp_path / "policy.star").write_text(_GRAPH_BODY)
    path = _project(tmp_path, _WEBHOOK_TARGETS + "\nstorm.apply([first])\n")
    bundle = build_stormfile(path)
    instance = tmp_path / "instance"
    deployment = bundle.deployments[0]
    [target] = deployment["flows"]
    [trigger] = deployment["triggers"]
    if invalid == "duplicate":
        deployment["flows"].append(dict(target, name="b"))
        deployment["triggers"].append(dict(trigger, target="b"))
    elif invalid == "opaque":
        target["implementation"]["kind"] = "function"
    elif invalid == "no_authoring":
        del bundle.manifest["authoring"]
    elif invalid == "identical_staged":
        source = path.read_text().replace("storm.apply([first])", _IDENTICAL_STAGED + "\nstorm.apply([first])")
        bundle.manifest["modules"][path.name] = digest(source)
        bundle.layers[digest(source)] = source
    elif invalid == "schedule":
        trigger["on"] = [{"kind": "timer", "every": {"kind": "duration", "seconds": 60}}]
    else:
        source = _GRAPH_BODY.replace('storm.node(body, D)', 'storm.node(body, storm.provider("string"))')
        if invalid == "wrong_pair":
            source = _GRAPH_BODY.replace('{"run": storm.node(body, D)}', '''{
                "run": storm.node(body, D, handoffs = {"trigger_watch": "hint"}),
                "hint": storm.effect("ingress_wake_pr_owner"),
            }''')
        elif invalid == "unused_graph":
            source = _GRAPH_BODY + """
unused = storm.rule(name = "unused", graph = {"run": storm.node(body, D, next = ["absent"])})
"""
        elif invalid == "unused_target":
            source = _GRAPH_BODY + """
unused = storm.rule(name = "unused", attrs = {}, adapter = "review",
                    decisions = {"turn_compat": storm.graph_ref(":policy.star", "policy")})
"""
        layer = digest(source)
        bundle.layers[layer] = source
        bundle.manifest["modules"][":policy.star"] = layer
    bundle.manifest["layers"] = sorted(bundle.layers)
    prebuilt = write(bundle, tmp_path / "prebuilt")
    assert read(prebuilt).manifest_id == bundle.manifest_id  # Integrity alone is not admission.
    assert main(["apply", str(prebuilt), "--instance", str(instance)]) == 1
    assert expected in capsys.readouterr().err
    assert not instance.exists()


@pytest.mark.parametrize(("invalid", "expected"), [
    ("schedule", "source.timer supplies its own schedule"),
    ("string_input", "host supplies dict at argument 0"),
    ("unusable_selector", "no fixed host selector value at argument 0"),
    ("alternate_entry", "other: no host invocation as an entry"),
    ("handoff", "timer graph must be completion-only"),
])
def test_staged_timer_checks_bound_call_and_schedule(tmp_path, invalid, expected):
    source = _GRAPH_BODY
    schedules = ''
    if invalid == "schedule":
        schedules = ', on = [storm.timer(duration.minutes(1))]'
    elif invalid == "string_input":
        source = source.replace('arguments = [D, D]', 'arguments = [storm.provider("string"), D]')
    elif invalid == "unusable_selector":
        source = source.replace('arguments = [D, D]', 'arguments = [storm.provider(["dict", "string"]), D]').replace(
            '{"run": storm.node(body, D)}', '{"run": storm.select(0, {"tick": "leaf"}), "leaf": storm.node(body, D)}',
        )
    elif invalid == "alternate_entry":
        source = source.replace('graph = {"run": storm.node(body, D)}',
                                'entries = ["run", "other"], graph = {"run": storm.node(body, D), "other": storm.node(body, D)}')
    else:
        source = source.replace('{"run": storm.node(body, D)}',
                                '{"run": storm.node(body, D, handoffs = {"hint": "send"}), "send": storm.effect("ingress_trigger_watch")}')
    (tmp_path / "policy.star").write_text(source)
    common = _WEBHOOK_TARGETS.split("hook =", 1)[0]
    path = _project(tmp_path, common + f'''
beat = source.timer("beat", duration.minutes(1), {{}})
staged = storm.flowset(name = "timers", flows = [a], triggers = [storm.trigger(a, beat{schedules})])
storm.apply([])
''')
    assert expected in "\n".join(check(path))


_IDENTICAL_STAGED = 'second = storm.flowset(name = "first", flows = [a], triggers = [storm.trigger(a, hook)])'


def test_identical_staged_webhook_is_a_distinct_declaration(tmp_path):
    (tmp_path / "policy.star").write_text(_GRAPH_BODY)
    path = _project(tmp_path, _WEBHOOK_TARGETS + _IDENTICAL_STAGED + "\nstorm.apply([first])\n")
    assert check(path) == ["webhook source paths must be unique across a bundle"]
    path.write_text(_WEBHOOK_TARGETS + "second = first\nstorm.apply([second])\n")
    assert check(path) == []  # An alias does not introduce another declaration.


@pytest.mark.parametrize("claimed_snapshot", [False, True])
def test_raw_graph_exports_cannot_bypass_current_constructor_invariants(tmp_path, claimed_snapshot):
    module = tmp_path / "policy.star"
    module.write_text(_GRAPH_BODY)
    path = _project(tmp_path, _WEBHOOK_TARGETS + "\nstorm.apply([first])\n")
    bundle = build_stormfile(path)
    source = _GRAPH_BODY.split("policy = ", 1)[0] + """
raw = struct(kind = "rule_graph", name = "bad name", entry = "run", entries = ["run"],
             arguments = [D, D], decision = None, nodes = {"run": storm.node(body, D)})
policy = raw
"""
    if claimed_snapshot:
        source += """
def snapshot(): return raw
policy = struct(kind = "rule_graph", graph_abi = "isolated-declaration", snapshot = snapshot)
"""
    module.write_text(source)
    expected = "boolean decision flag" if claimed_snapshot else "expected a canonical storm.rule graph"
    assert expected in "\n".join(check(path))
    bundle.manifest["modules"][":policy.star"] = digest(source)
    bundle.layers[digest(source)] = source
    bundle.manifest["layers"] = sorted(bundle.layers)
    reopened = read(write(bundle, tmp_path / "prebuilt"))
    with pytest.raises(BundleError, match=expected):
        validate_current(reopened)
    # Decoding an already-pinned raw graph does not opt into fresh admission.
    target = next(reopened.iter_deployments()).targets[0]
    assert RuleRuntime(reopened).graph(target["implementation"]).name == "bad name"


@pytest.mark.parametrize("attach", [False, True])
def test_pull_implementation_and_key_must_fit_the_same_host(tmp_path, attach):
    (tmp_path / "policy.star").write_text("""
def body(*args): fail("do not execute")
D = storm.provider("dict")
S = storm.provider("string")
R = storm.provider("struct")
run = storm.rule(name = "run", arguments = [S, D, R, D], graph = {
    "run": storm.select(0, {"offer": "offer", "aggregate": "aggregate"}),
    "offer": storm.node(body, storm.provider("list")),
    "aggregate": storm.node(body, D, handoffs = {"post": "post"}),
    "post": storm.effect("post"),
})
key = storm.rule(name = "key", arguments = [R], graph = {"run": storm.node(body, storm.provider("int"))})
""")
    declarations = """
repo = storm.repo(name = "r", forge = "https://forge", repo = "o/r", clone = "ssh://forge/o/r.git")
identity = storm.identity(login = "reviewer", token = storm.env_secret("REVIEWER_TOKEN"))
rule = storm.rule(name = "pull", implementation = storm.graph_ref(":policy.star", "run"),
                  key = storm.graph_ref(":policy.star", "key"), attrs = {"repo": attr.repo(), "identity": attr.identity()})
a = rule(name = "a", repo = repo, identity = identity)
"""
    if attach:
        declarations += """
route = storm.trigger(a, source.forgejo_pulls(repo, identity), on = [storm.timer(duration.minutes(1))])
staged = storm.flowset(name = "pulls", flows = [a], triggers = [route])
"""
    path = _project(tmp_path, declarations + "storm.apply([])\n")
    assert re.search(r"a: key: .*return provider .*host needs string", "\n".join(check(path)))
    policy = tmp_path / "policy.star"
    policy.write_text(policy.read_text().replace('storm.provider("int")', 'S'))
    assert check(path) == []


def test_review_reactor_rejects_alias_of_live_phase(tmp_path):
    (tmp_path / "custom.star").write_text("""
load("@firestorm//defs:review_rules.star", stock = "review_reactor")
nodes = dict(stock.nodes)
nodes["run"] = storm.select(0, dict(nodes["run"].cases, never_called = nodes["run"].cases["before_collect"]))
custom = storm.rule(name = "reactor", arguments = stock.arguments, graph = nodes)
""")
    path = _project(tmp_path, REVIEW_ONLY.format(extra=', reactor = storm.graph_ref(":custom.star", "custom")'))
    assert "run: no review host invocation for 'never_called'" in "\n".join(check(path))


@pytest.mark.parametrize(
    ("adapter", "phase", "provider", "required"),
    [
        ("prime", "snapshot", '"string"', "dict"),
        ("prime", "snapshot", '["dict", "string"]', "dict"),
        ("mend", "snapshot", '"string"', "dict"),
        ("prime", "parent", '"int"', "bool"),
        ("prime", "scope", '"int"', "bool"),
        ("mend", "managed", '"dict"', "string or NoneType"),
    ],
)
def test_follow_value_phases_require_the_host_result(tmp_path, capsys, adapter, phase, provider, required):
    path = _project(
        tmp_path,
        f'''
rule = storm.rule(name = "work", adapter = "{adapter}", attrs = {{}},
                  decisions = {{"follow": storm.graph_ref(":follow.star", "custom")}})
deployment = storm.flowset(name = "work", flows = [rule(name = "work")])
storm.apply([deployment])
''',
    )
    module = tmp_path / "follow.star"
    module.write_text('load("@firestorm//defs:supervision.star", custom = "follow")\n')
    bundle = build_stormfile(path)
    source = f'''
load("@firestorm//defs:supervision.star", stock = "follow")

def result_to_skip(phase, facts):
    fail("the analyzer must not execute compute nodes")

def later_settlement(phase, facts):
    return "wrong settlement"

nodes = dict(stock.nodes)
leaf = nodes["{phase}"]
nodes["{phase}"] = storm.node(result_to_skip, leaf.returns, next = ["later"])
nodes["later"] = storm.node(later_settlement, storm.provider({provider}))
custom = storm.rule(name = "follow", arguments = stock.arguments, graph = nodes)
'''
    module.write_text(source)
    path.write_text(path.read_text().replace("storm.apply([deployment])", "storm.apply([])"))
    expected = rf"decisions\.follow: .*{phase}: later: return provider .*host needs {required}"
    assert re.search(expected, "\n".join(check(path)))
    layer = digest(source)
    bundle.layers[layer] = source
    bundle.manifest["modules"][":follow.star"] = layer
    bundle.manifest["layers"] = sorted(bundle.layers)
    instance = tmp_path / "instance"
    assert main(["apply", str(write(bundle, tmp_path / "prebuilt")), "--instance", str(instance)]) == 1
    assert re.search(expected, capsys.readouterr().err)
    assert not instance.exists()


@pytest.mark.parametrize(
    ("adapter", "slot", "provider", "value"),
    [
        ("prime", "release_orphan_hold", "bool", "True"),
        ("mend", "release_orphan_hold", "bool", "True"),
        ("prime", "merge_phase", "string", '"merge_wait"'),
        ("rebase", "conflict_phase", "string", '"publish"'),
        ("review", "unregistered", "dict", "{}"),
    ],
)
def test_fresh_apply_requires_a_registered_host_slot(tmp_path, capsys, adapter, slot, provider, value):
    path = _project(
        tmp_path,
        f'''
load(":override.star", "override")
rule = storm.rule(name = "work", adapter = "{adapter}", attrs = {{}})
deployment = storm.flowset(name = "work", flows = [rule(name = "work")])
storm.apply([deployment])
''',
    )
    (tmp_path / "override.star").write_text(f'''
def choose(facts): return {value}
override = storm.rule(name = "override", arguments = [storm.provider("dict")],
                      graph = {{"run": storm.node(choose, storm.provider("{provider}"))}})
''')
    bundle = build_stormfile(path)
    source = path.read_text().replace(
        "attrs = {})", f'attrs = {{}}, decisions = {{"{slot}": storm.graph_ref(":override.star", "override")}})'
    )
    path.write_text(source.replace("storm.apply([deployment])", "storm.apply([])"))
    expected = rf"decisions\.{slot}: .*no current host contract"
    assert re.search(expected, "\n".join(check(path)))
    [target] = next(bundle.iter_deployments()).targets
    target["decisions"][slot] = {"kind": "graph_ref", "label": ":override.star", "name": "override"}
    layer = digest(source)
    bundle.layers[layer] = source
    bundle.manifest["modules"][path.name] = layer
    bundle.manifest["layers"] = sorted(bundle.layers)
    instance = tmp_path / "instance"
    assert main(["apply", str(write(bundle, tmp_path / "prebuilt")), "--instance", str(instance)]) == 1
    assert re.search(expected, capsys.readouterr().err)
    assert not instance.exists()


@pytest.mark.parametrize(
    ("optional", "expected"),
    [
        ('"admit_offer"', None),
        ('"unregistered"', "unregistered: no review host invocation"),
    ],
)
def test_offer_only_turn_allows_a_known_optional_baseline_entry(tmp_path, optional, expected, monkeypatch):
    (tmp_path / "split.star").write_text(f"""
load("@firestorm//defs:review_turn.star", stock = "review_turn")

turn = storm.rule(name = "turn", arguments = stock.arguments, decision = True, entry = "admit_offer",
                  graph = {{"admit_offer": stock.nodes["admit_offer"]}})
nodes = {{name: node for name, node in stock.nodes.items() if name != "admit_offer"}}
nodes[{optional}] = stock.nodes["admit_offer"]
baseline = storm.rule(name = "baseline", arguments = stock.arguments, decision = True, entry = "scope",
                      entries = ["scope", "observe_review", {optional}], graph = nodes)
""")
    path = _project(
        tmp_path,
        REVIEW_ONLY.format(
            extra=""", decisions = {
        "turn": storm.graph_ref(":split.star", "turn"), "turn_baseline": storm.graph_ref(":split.star", "baseline"),
    }"""
        ),
    )
    if expected:
        assert expected in "\n".join(check(path))
    else:
        bundle = build_stormfile(path)
        validate_current(bundle)
        calls = []
        decision = PinnedRules.decision

        def count(rules, ref):
            calls.append((ref["label"], ref["name"]))
            return decision(rules, ref)

        monkeypatch.setattr(PinnedRules, "decision", count)
        assert list(graph_problems(bundle)) == []
        split = [name for label, name in calls if label.endswith(":split.star")]
        assert split == ["turn", "baseline"]
        assert sum(name == "review_admission" for _, name in calls) == 1


def test_review_turn_binding_resolves_alias_once_and_keeps_compat_diagnostics_independent():
    ref = {"kind": "graph_ref", "label": ":turn.star", "name": "turn"}
    compat = {"kind": "graph_ref", "label": ":compat.star", "name": "compat"}
    chart = SimpleNamespace(arity=3, entries=("scope", "observe_review"), name="turn", digest="digest")

    class Rules:
        def __init__(self):
            self.calls = []

        def decision(self, reference):
            self.calls.append(reference)
            return chart

    rules = Rules()
    binding = ReviewTurnBinding({"turn": ref, "turn_baseline": ref, "turn_compat": compat}, rules)
    pair = binding.resolved()
    assert pair.turn is pair.baseline and pair.scope_slot is TurnSlot.BASELINE
    assert binding.resolved().compat is binding.compat
    assert rules.calls == [ref, compat]

    chart.arity, chart.entries = 2, ("admit_offer",)
    rules = Rules()
    binding = ReviewTurnBinding({"turn": ref, "turn_compat": compat}, rules, offer_abi="three arguments")
    assert binding.compat is not None
    with pytest.raises(ValueError, match="offer-only review turn requires three arguments"):
        _ = binding.pair
    assert rules.calls == [compat, ref]


@pytest.mark.parametrize(
    ("slot", "arguments", "kind", "other", "expected"),
    [
        ("webhook", '[storm.provider("dict")] * 2', "dict", "string", "host needs dict"),
        ("cooldown_seconds", "[]", "int", "string", "host needs int"),
        ("score", '[storm.provider("struct")]', "dict", "string", "host needs dict"),
        ("wake", '[storm.provider("dict"), storm.provider("list")]', "dict", "string", "host needs dict"),
        ("initial_severity", '[storm.provider("list"), storm.provider("bool")]', "string", "int", "host needs string"),
        ("priority_stall", '[storm.provider("dict")]', "dict", "int", "host needs dict or NoneType"),
        ("catch_up", '[storm.provider("dict")]', "dict", None, "retired: no host invocation as an entry"),
    ],
)
def test_current_invocation_covers_settlement_domain_and_roots(
    tmp_path, capsys, slot, arguments, kind, other, expected
):
    if slot == "webhook":
        declarations = _WEBHOOK_TARGETS
        deployment = "first"
    else:
        adapter = "prime" if slot == "catch_up" else "watchdog"
        declarations = f'''
rule = storm.rule(name = "bound", adapter = "{adapter}", attrs = {{}},
                  decisions = {{"{slot}": storm.graph_ref(":policy.star", "policy")}})
selected = storm.flowset(name = "bound", flows = [rule(name = "bound")])
'''
        deployment = "selected"
    handoffs = '{"audit": "audit"}' if slot == "wake" else "{}"
    literals = {"dict": "{}", "int": "30", "string": '"witness"'}
    source = f'''
def choose(*args): return retired

def retired(*args): return {literals[kind]}

handoffs = {handoffs}
nodes = {{
    "run": storm.node(choose, storm.provider("{kind}"), next = ["retired"], handoffs = handoffs),
    "retired": storm.node(retired, storm.provider("{kind}"), handoffs = handoffs),
}}
if handoffs:
    nodes["audit"] = storm.effect("spawn_actor")
policy = storm.rule(name = "policy", arguments = {arguments}, graph = nodes, decision = {slot == "catch_up"})
'''
    module = tmp_path / "policy.star"
    module.write_text(source)
    path = _project(tmp_path, declarations + f"\nstorm.apply([{deployment}])\n")
    bundle = build_stormfile(path)
    if other is None:
        source = source.replace("graph = nodes,", 'graph = nodes, entries = ["run", "retired"],')
    else:
        # A possible settlement at a successor is subject to the same ABI as run.
        source = source.replace(
            f'storm.node(retired, storm.provider("{kind}")',
            f'storm.node(retired, storm.provider(["{kind}", "{other}"])',
        )
        source = source.replace(
            f"def retired(*args): return {literals[kind]}", f"def retired(*args): return {literals[other]}"
        )
    module.write_text(source)
    path.write_text(declarations + "\nstorm.apply([])\n")
    assert expected in "\n".join(check(path))

    layer = digest(source)
    bundle.layers[layer] = source
    bundle.manifest["modules"][":policy.star"] = layer
    bundle.manifest["layers"] = sorted(bundle.layers)
    instance = tmp_path / "instance"
    assert main(["apply", str(write(bundle, tmp_path / "prebuilt")), "--instance", str(instance)]) == 1
    assert expected in capsys.readouterr().err
    assert not instance.exists()
