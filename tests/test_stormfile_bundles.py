"""A Stormfile builds into a hermetic, content-addressed bundle: its flows as data, its prompts as
layers, its secrets as markers, every prompt checked against what its rule passes it. It holds no goal:
it is a set of templates a job is invoked from, and the job brings its goal."""

from __future__ import annotations

import hashlib
import json
import os
import re
import shutil
import subprocess
import sys
from pathlib import Path
from textwrap import dedent

import pytest

from firestorm.bundles import stormfile
from firestorm.bundles.binding import actor_settings, applied_chart, standing_targets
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
    write,
)
from firestorm.bundles.personas import PARAMETER_BOUNDS
from firestorm.bundles.prompt_fragments import fragment
from firestorm.bundles.repair import RepairPolicy, choose_offer, decide_repair, step
from firestorm.bundles.runtime import RuleError, RuleRuntime, record
from firestorm.bundles.stormfile import StormfileError, evaluate
from firestorm.statechart import StateChart
from firestorm.watch.config import WatchConfig
from firestorm.watch.review_reactor import ReactorError, ReviewReactor
from firestorm.watch.review_sweep import ReviewSweep

FIXTURE = Path(__file__).parent / "fixtures" / "stormfile" / "contact_light"
STORMFILE = FIXTURE / "Stormfile"
SECRETS = {
    "FIRESTORM_AUTHOR_TOKEN": "author-value",
    "FIRESTORM_REVIEWER_TOKEN": "reviewer-value",
    "FIRESTORM_MIDDEN_TOKEN": "midden-value",
}


def _flows(bundle) -> dict[str, dict]:
    [flowset] = bundle.manifest["flowsets"]
    return {flow["name"]: flow for flow in flowset["flows"]}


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
    custom.write_text(source.replace("KINDS", '"int"'))
    with pytest.raises(BundleError, match=rf"attr\.reactor.*{phase}: {phase}: return provider .*host needs {kind}"):
        build_stormfile(path)

    custom.write_text(source.replace("KINDS", f'["{kind}", "int"]'))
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
    with pytest.raises(ReactorError, match="invalid review reactor schedule|review reactor refused"):
        reactor.evaluate(phase, facts | {"invalid": True}, ["wait"])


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
                    graph = {"run": storm.node(abstain, storm.provider("string", nullable = True))})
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
    custom.write_text(source.replace("KINDS", '"int"'))
    with pytest.raises(BundleError, match=rf"decisions\.review_sweep.*{entry}: .*return provider .*host needs dict"):
        build_stormfile(path)

    custom.write_text(source.replace("KINDS", '["dict", "int"]'))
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
    assert flows["cl-rebase"]["attr"]["resolver"]["model"]["model"] == "gpt-6.2-sol"
    assert flows["cl-rebase"]["attr"]["resolver"]["model"]["tier"] == "fast"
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
        (f"{flow['name']}/{actor['name']}", actor_settings(actor, bundle.layers)["persona"]["parameters"])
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
        "{extra}", ', max_repairs = 1, on_verdict = storm.function(":repair.star", "route")',
    ))
    (tmp_path / "repair.star").write_text(
        'def route(facts):\n    if facts.pr != 27:\n        fail("expected PR 27")\n    return {"action": "ignore"}\n',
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


def test_a_project_can_apply_a_custom_rule_and_pin_its_functions(tmp_path: Path) -> None:
    (tmp_path / "flow.star").write_text(
        "def run(ctx):\n"
        "    return ctx.attr.options.greeting\n\n"
        "def identity(pr):\n"
        "    return str(pr.number)\n\n"
        "def resource(ctx):\n"
        "    return ctx.item.head\n"
    )
    (tmp_path / "rules.star").write_text(
        """
custom = storm.rule(
    name = "custom", implementation = storm.function(":flow.star", "run"),
    key = storm.function(":flow.star", "identity"),
    resources = {"starting_head": storm.function(":flow.star", "resource")},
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
    assert target["implementation"] == {"kind": "function", "label": ":flow.star", "name": "run"}
    assert target["key"]["name"] == "identity"
    assert target["resources"]["starting_head"] == {"kind": "function", "label": ":flow.star", "name": "resource"}
    assert target["attr"]["options"] == {
        "kind": "starlark_struct",
        "fields": {
            "greeting": "hi",
            "literal": {"kind": "starlark_dict", "fields": {"kind": "starlark_struct", "fields": {"a": 1}}},
        },
    }
    assert bundle.layers[bundle.manifest["modules"][":flow.star"]].startswith("def run(ctx):")
    flow_source = tmp_path / "flow.star"
    flow_source.write_text(
        flow_source.read_text().replace("def run(ctx):\n    return ctx.attr.options.greeting", 'run = "not callable"')
    )
    assert check(stormfile) == [":flow.star run must be a function"]


def test_flowset_pipeline_hooks_configure_the_applied_watch(tmp_path: Path) -> None:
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
apply([flowset(
    name = "small",
    flows = [review, smoke],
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
    workflow = storm.function("//projects/firestorm/defs:review.star", "review_workflow"),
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
