"""Recorded inputs, bounded retention and side-effect-free candidate policy comparison."""

from __future__ import annotations

import asyncio
import json
import sqlite3
from contextlib import closing
from dataclasses import replace
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace

import pytest
from saved_fixture import SAVED_PRELUDE, build_saved_fixture, replay_saved_fixture

from firestorm.bundles import manifest
from firestorm.bundles.cli import main
from firestorm.bundles.continuation_replay import replay_review_continuation
from firestorm.bundles.execution import PinnedRules
from firestorm.bundles.replay import CATEGORIES, SAMPLE_LIMIT, parse_since, replay_bundle, replay_stormfile
from firestorm.bundles.runtime import RuleError
from firestorm.bundles.stormfile import DEFS
from firestorm.connections import read_only
from firestorm.driver.scheduler import DispatchStore
from firestorm.statechart import DecisionTrace, StateChart
from firestorm.watch.review_continuation import CONTINUATION
from firestorm.watch.review_publication import PUBLICATION
from firestorm.watch.review_replay import MissingReplayEvidence, shadow_replay
from firestorm.watch.review_workflow import ReviewWorkflow

NOW = datetime(2026, 12, 15, 12, tzinfo=timezone.utc)
SINCE = "2026-12-14T12:00:00+00:00"
SOURCE = '''
Facts = storm.record(item = "", dispatch = False, nested = {})
Prior = storm.record(reason = "recorded reason")
def observe(facts, prior):
    if facts.dispatch:
        return step.dispatch(turn = "worker", reason = prior.reason, action = "mend")
    return step.wait(turn = "waiting", reason = prior.reason)
policy = storm.machine(name = "policy", entry = observe, args = [Facts, Prior], decision = True)
'''
CANDIDATE = SOURCE.replace(
    "if facts.dispatch:",
    'if facts.item == "wake" or (facts.dispatch and facts.item != "suppress"):',
).replace(
    'return step.wait(turn = "waiting", reason = prior.reason)',
    'return step.wait(turn = "waiting", reason = "candidate reason" if facts.item == "reason" else prior.reason)',
)


@pytest.mark.parametrize("state", ["completed", "failed", "expired", "unavailable", "no-activation", "old-pin"])
def test_fresh_eyes_plan_replays_prewalk_receipts_from_the_pin(tmp_path, state):
    stormfile = tmp_path / "Stormfile"
    stormfile.write_text("""
load("@firestorm//defs:review_panel.star", "review_panel")
repo = storm.repo(name = "repo", forge = "https://forge.example", repo = "owner/repo",
                  clone = "ssh://git@forge.example/owner/repo.git")
identity = storm.identity(login = "reviewer", token = storm.env_secret("REVIEWER_TOKEN"))
panel = review_panel(name = "panel", repo = repo, identity = identity, version = 2)
trigger = storm.trigger(target = panel, source = source.forgejo_pulls(repo, identity),
                        on = [storm.timer(every = duration.minutes(5))])
storm.apply([storm.flowset(name = "reviews", flows = [panel], triggers = [trigger])])
""")
    bundle = manifest.build_stormfile(stormfile)
    if state == "old-pin":
        [target] = bundle.named_targets("panel")
        del target["attr"]["panel"]["fields"]["prewalk_actor"]
    manifest_id = bundle.manifest_id
    manifest.write(bundle, tmp_path / "bundles" / manifest_id.removeprefix("sha256:"))
    stormfile.unlink()
    review = SimpleNamespace(service=SimpleNamespace(instance_root=tmp_path), config=SimpleNamespace(id="panel"))

    def load_pin():
        return ReviewWorkflow(review)._load(manifest_id)

    event = {
        "pr": {"number": 17}, "run_id": "replay-panel",
        "change": {"base_sha": "base", "patch": {"from_sha": "from", "to_sha": "head", "files": []}},
    }
    technical = {"correctness_and_invariants", "tests_and_boundaries"}
    settled = {}
    first = load_pin().plan(event, settled)
    if state == "old-pin":
        assert set(first["actors"]) == technical
    else:
        assert list(first["actors"]) == ["prewalk"]
        settled["prewalk"] = (
            {"state": "completed"} if state == "no-activation" else {"state": state, "activation_id": "walk"}
        )
    plan = load_pin().plan(event, settled)
    assert plan == load_pin().plan(event, settled)
    assert set(plan["actors"]) == technical | settled.keys()
    if settled:
        assert plan["actors"]["prewalk"] == first["actors"]["prewalk"]
    for lens in technical:
        offer = plan["actors"][lens]
        if state == "completed":
            assert offer["fork_from"] == "prewalk" and offer["inputs"]["prewalk_forked"] is True
            assert offer["rewrite_opening_user"].startswith("Orient on PR #17 (`from..head`, base `base`)")
        else:
            assert "fork_from" not in offer and "prewalk_forked" not in offer["inputs"]
        settled[lens] = {"state": "reported", "activation_id": lens, "report": {"schema_version": 2, "findings": []}}
    assert load_pin().plan(event, settled)["host_effects"]["panel-round"]["effect"] == "docs_get"
    settled["panel-round"] = {"document": None}
    [publication] = load_pin().plan(event, settled)["publications"]
    assert publication["publish"] and publication["result"]["verdict"] == "approve"
    assert set(publication["result"]["coverage"]) == technical


@pytest.fixture
def frozen_graph(tmp_path):
    # Serialize the old pin directly: this target need not be admitted by today's Stormfile builder.
    label = ":policy.star"
    modules = {
        label: """
load(":helper.star", "reason")
def inspect(facts):
    effects = facts["effects"]
    if not effects:
        return step.classical(turn = "reviewer", action = "observe_restack", reason = reason())
    if "observe_git" not in effects:
        return step.classical(turn = "reviewer", action = "observe_git", reason = reason())
    if facts.get("fail") or effects.keys() != ["observe_restack", "observe_git"]:
        fail("saved evaluation failed")
    return step.done(turn = "reviewer", action = "continue", reason = reason())
def finish(facts):
    return step.done(turn = "reviewer", reason = reason() + ": alternate")
observe = storm.node(inspect, storm.provider("dict"))
settle = storm.node(finish, storm.provider("dict"))
exported = storm.rule(name = "old-display", arguments = [storm.provider("dict")],
    entry = "inspect", entries = ["inspect", "finish"],
    graph = {"inspect": observe, "finish": settle}, decision = True)
sibling = storm.rule(name = "other-display", arguments = [storm.provider("dict")],
    entry = "finish", graph = {"finish": settle}, decision = True)
# Valid Starlark outside the legacy machine analyzer's AST subset. Neither graph
# export should depend on whether the analyzer can decode this sibling declaration.
entrypoints = {"finish": finish}
storm.machine(name = "not_decision", entry = entrypoints["finish"], args = [dict], decision = True)
not_decision = storm.rule(name = "not-decision", arguments = [storm.provider("dict")],
    entry = "finish", graph = {"finish": settle})
""",
        ":helper.star": "def reason():\n    return saved_marker\n",
    }
    prelude = SAVED_PRELUDE + '\nsaved_marker = "snapshot"\n'
    layers = {manifest.digest(source): source for source in [*modules.values(), prelude]}
    ref = {"kind": "graph_ref", "label": label, "name": "exported"}
    bundle = manifest.Bundle(
        {
            "version": 1,
            "flowsets": [{"name": "frozen", "flows": [{"name": "watch", "decisions": {"audit": ref}}]}],
            "modules": {name: manifest.digest(source) for name, source in modules.items()},
            "prelude": manifest.digest(prelude),
            "layers": sorted(layers),
        },
        layers,
    )
    directory = tmp_path / "bundles" / bundle.manifest_id.removeprefix("sha256:")
    manifest.write(bundle, directory)
    return bundle, directory, ref


def test_saved_graph_replays_exact_export_entry_and_receipts(tmp_path, monkeypatch, frozen_graph):
    bundle, directory, ref = frozen_graph
    revision = bundle.manifest_id
    pin = manifest.read_pin(tmp_path, revision)
    assert pin.manifest == bundle.manifest and pin.layers == bundle.layers
    original = {file: file.read_bytes() for file in directory.rglob("*") if file.is_file()}
    rules = PinnedRules(pin, revision)
    chart = rules.decision(ref)
    facts = {"phase": "before_review", "publication": False, "prior_attempt": None, "effects": {}}
    alternate = chart.decide(facts, start="finish")
    trace = chart.trace(alternate)
    assert trace.chart == "exported" and trace.path == ("finish",)
    assert chart.rule_graph.name == "old-display"
    assert (chart.initial, chart.entries) == ("inspect", ("inspect", "finish"))
    assert rules.decision({**ref, "name": "sibling"}).initial == "finish"
    assert alternate["reason"] == "snapshot: alternate"
    definition = json.loads(trace.definition)
    assert definition["source"] == pin.layers[pin.manifest["modules"][ref["label"]]]
    assert definition["prelude"] == pin.layers[pin.manifest["prelude"]]
    assert trace.digest == manifest.digest(trace.definition).removeprefix("sha256:")

    # The first read has an empty checkout; poison the same labels for the restart.
    monkeypatch.chdir(tmp_path)
    (tmp_path / "policy.star").write_text('fail("not the saved export")\n')
    (tmp_path / "helper.star").write_text('fail("not the saved helper")\n')
    (tmp_path / "Stormfile").write_text('fail("not an authoring run")\n')
    charts = (
        PinnedRules(manifest.read_pin(tmp_path, revision), revision).decision(ref),
        StateChart.from_definition(trace.definition, trace.chart),
    )
    path = {
        "initial": facts,
        "steps": [
            {"request": {"action": "observe_restack"}, "receipt": {"awaiting": False}},
            {"request": {"action": "observe_git"}, "receipt": {"clean": True}},
        ],
        "outcome": {"action": "continue"},
    }
    for replayed in charts:
        assert replayed.trace(replayed.decide(facts, start="finish")) == trace
        assert shadow_replay(replayed, path) == path["outcome"]
        failure = path | {"initial": facts | {"fail": True}}
        assert shadow_replay(replayed, failure) == {"action": "stop", "cause": "policy_refused"}
        with pytest.raises(MissingReplayEvidence, match="no next recorded observe_restack receipt"):
            shadow_replay(replayed, path | {"steps": path["steps"][::-1]})
        with pytest.raises(ValueError, match="entry"):
            replayed.decide(facts, start="observe_git")
    with pytest.raises(ValueError, match="must be a decision graph"):
        rules.decision({**ref, "name": "not_decision"})
    with pytest.raises(ValueError, match="must be a decision graph"):
        StateChart.from_definition(trace.definition, "not_decision")

    store = DispatchStore(tmp_path / "dispatch.sqlite3")
    with closing(store.db):
        store.watches.record_decision("watch", "item:1", "sha", trace, NOW, decision_slot="audit")
    report = replay_bundle(pin, tmp_path, since=SINCE)
    assert report["manifest_id"] == revision
    assert report["total"] == report["counts"]["unchanged"] == 1
    assert {file: file.read_bytes() for file in original} == original


@pytest.mark.parametrize("legacy_schema", [False, True])
def test_landing_replay_verifies_saved_graph_definition(tmp_path, frozen_graph, legacy_schema):
    bundle, _, ref = frozen_graph
    chart = PinnedRules(bundle).decision({**ref, "name": "sibling"})
    trace = chart.trace(chart.decide({}))
    path = tmp_path / "dispatch.sqlite3"
    store = DispatchStore(path)
    with closing(store.db):
        store.watches.record_decision("watch", "pr:1", "sha", trace, NOW, decision_slot="landing")

    def replay():
        [receipt] = replay_review_continuation(tmp_path, "watch", "pr:1")
        return receipt["matches"]

    with closing(sqlite3.connect(path)) as db:
        if legacy_schema:
            with db:
                db.execute("DROP INDEX decision_trace_last_seen")
                db.execute("ALTER TABLE decision_chart_trace DROP COLUMN last_seen_at")
        assert replay()
        with db:
            db.execute(
                "UPDATE decision_chart_definition SET definition_json = ? WHERE chart = ? AND digest = ?",
                (trace.definition + "\n", trace.chart, trace.digest),
            )
        with pytest.raises(ValueError, match="chart definition digest does not match trace"):
            replay()
        with db:
            db.execute("DELETE FROM decision_chart_definition WHERE chart = ? AND digest = ?", (trace.chart, trace.digest))
        with pytest.raises(ValueError, match="missing recorded definition"):
            replay()


@pytest.mark.parametrize("chart,phase", [(CONTINUATION, "route"), (PUBLICATION, "plan")])
def test_recorded_delivery_refuses_observation_only_policy_substitution(tmp_path, chart, phase):
    label = ":policy.star"
    source = """
def original(phase, facts):
    return "wait" if phase == "route" else {"action": "skip"}

def sibling(phase, facts):
    return original(phase, facts)
"""
    layer = manifest.digest(source)
    bundle = manifest.Bundle({"modules": {label: layer}, "layers": [layer]}, {layer: source})
    manifest.write(bundle, tmp_path / "bundles" / bundle.manifest_id.removeprefix("sha256:"))
    ref = {"kind": "function", "label": label, "name": "original"}
    sibling = {**ref, "name": "sibling"}
    facts = {"origin": "verdict"}
    rules = PinnedRules(bundle)
    outcome = rules.policy(ref)(phase, facts)
    assert rules.policy(sibling)(phase, facts) == outcome
    pin = {"manifest_id": bundle.manifest_id, "ref": ref, "layer": layer}
    definition = json.dumps(pin, sort_keys=True)
    observation = {"version": 2, "facts": facts, "outcome": outcome, "policy": pin}
    trace = DecisionTrace(
        chart, manifest.digest(definition), definition, (phase,), "function", phase, json.dumps(observation)
    )
    substituted = replace(trace, observation_json=json.dumps({**observation, "policy": {**pin, "ref": sibling}}))

    store = DispatchStore(tmp_path / "dispatch.sqlite3")
    with closing(store.db):
        store.watches.record_decision("watch", "warm", "sha", trace, NOW, phase=phase, decision_slot=chart)
        [receipt] = replay_review_continuation(tmp_path, "watch", "warm")
        assert receipt["matches"]
        # Cold binding and cache reuse must both refuse the substitution. Only
        # the observation's ref changes; the definition, digest and facts stay pinned.
        for entity in ("cold", "warm"):
            store.watches.record_decision(
                "watch", entity, "sha", substituted, NOW + timedelta(seconds=1), phase=phase, decision_slot=chart
            )
            with pytest.raises(ValueError, match="observation policy does not match recorded definition"):
                replay_review_continuation(tmp_path, "watch", entity)


@pytest.mark.parametrize("layer_key", ["module", "prelude"])
def test_saved_graph_refuses_missing_or_corrupt_layers(tmp_path, frozen_graph, layer_key):
    bundle, directory, ref = frozen_graph
    revision = bundle.manifest_id
    key = bundle.manifest["prelude"] if layer_key == "prelude" else bundle.manifest["modules"][ref["label"]]
    layer = directory / "layers" / key.removeprefix("sha256:")
    layer.unlink()
    with pytest.raises(FileNotFoundError):
        manifest.read_pin(tmp_path, revision)
    incomplete = manifest.read_pin(tmp_path, revision, inspection=True)
    with pytest.raises(RuleError, match="does not match its digest"):
        PinnedRules(incomplete, revision).decision(ref)
    layer.write_text("# not the pinned layer\n")
    with pytest.raises(manifest.BundleError, match="does not match its digest"):
        manifest.read_pin(tmp_path, revision)
    with pytest.raises(RuleError, match="does not match its digest"):
        PinnedRules(manifest.Bundle(bundle.manifest, bundle.layers | {key: layer.read_text()}), revision).decision(ref)
    manifest.write(manifest.Bundle(bundle.manifest | {"version": 2}, bundle.layers), directory)
    with pytest.raises(manifest.BundleError, match="does not match its recorded revision"):
        manifest.read_pin(tmp_path, revision)


def _candidate(root: Path, source: str = CANDIDATE) -> Path:
    root.mkdir(parents=True, exist_ok=True)
    (root / "policy.star").write_text(source)
    (root / "rules.star").write_text('''
def run(ctx):
    return ctx.actions.complete("never executed by replay")
rule = storm.rule(name = "policy-rule", attrs = {},
    implementation = storm.function(":rules.star", "run"),
    decisions = {"turn": storm.machine_ref(":policy.star", "policy")})
''')
    stormfile = root / "Stormfile"
    stormfile.write_text('''
load(":rules.star", "rule")
apply([flowset(name = "shadow", flows = [rule(name = "watch")])])
''')
    return stormfile


def _saved_candidate(stormfile):
    return manifest.write(build_saved_fixture(stormfile), stormfile.parent / "saved")


def _record(store, *, item="same", dispatch=False, now=NOW, chart=None, watch="watch", entity=None):
    chart = chart or StateChart.from_source(SOURCE, "policy")
    result = chart.decide({"item": item, "dispatch": dispatch}, {"reason": "recorded reason"})
    trace = chart.trace(result)
    store.watches.record_decision(watch, entity or f"item:{item}", "sha", trace, now)
    return trace


def _rows(store, since=SINCE):
    return store.watches.q.replay_decision_observations(since=since).fetchall()


def test_snapshot_is_exact_detached_and_does_not_change_result_fields(tmp_path):
    store = DispatchStore(tmp_path / "dispatch.sqlite3")
    chart = StateChart.from_source(SOURCE, "policy")
    facts = {"item": "same", "nested": {"values": [1, False, None, "λ"]}}
    prior = {"reason": "original"}
    result = chart.decide(facts, prior)
    assert "observation_json" not in result
    assert "_observation" not in result
    trace = chart.trace(result)
    facts["nested"]["values"].append("later mutation")
    prior["reason"] = "later mutation"
    result["reason"] = "later result mutation"
    store.watches.record_decision("watch", "item:1", "sha", trace, NOW)
    snapshot = json.loads(_rows(store)[0].observation_json)
    assert snapshot["facts"] == {"item": "same", "nested": {"values": [1, False, None, "λ"]}}
    assert snapshot["prior_state"] == {"reason": "original"}
    assert snapshot["outcome"]["reason"] == "original"
    assert snapshot["start"] is None
    assert snapshot["arity"] == 2
    assert snapshot["additional_args"] == []
    assert store.watches.q.oplog_decision_definitions().fetchone().digest == trace.digest
    store.db.close()
    reopened = DispatchStore(tmp_path / "dispatch.sqlite3")
    assert json.loads(_rows(reopened)[0].observation_json) == {**snapshot, "decision_slot": "turn", "target_scope": None}
    reopened.db.close()


@pytest.mark.parametrize("ordered_input", ["facts", "prior", "facts[\"nested\"]"])
def test_identical_policy_preserves_starlark_mapping_iteration_order(tmp_path, ordered_input):
    source = '''
def observe(facts, prior):
    if ORDERED_INPUT.keys()[0] == "z":
        return step.dispatch(turn = "worker", reason = str(facts["nested"]) + str(prior), action = "mend")
    return step.wait(turn = "waiting", reason = "wrong input order")
policy = storm.machine(name = "policy", entry = observe, args = [dict, dict], decision = True)
'''.replace("ORDERED_INPUT", ordered_input)
    chart = StateChart.from_source(source, "policy")
    facts = {"z": True, "a": False, "nested": {"z": 1, "a": 2}}
    prior = {"z": "first", "a": "second"}
    result = chart.decide(facts, prior)
    assert result["dispatch"] is True
    store = DispatchStore(tmp_path / "dispatch.sqlite3")
    try:
        store.watches.record_decision("watch", "ordered", "sha", chart.trace(result), NOW)
        report = replay_saved_fixture(_candidate(tmp_path / "candidate", source), tmp_path, since=SINCE)
        assert report["counts"] == {**dict.fromkeys(CATEGORIES, 0), "unchanged": 1}
        observation = json.loads(_rows(store)[0].observation_json)
        assert list(observation["facts"]) == ["z", "a", "nested"]
        assert list(observation["facts"]["nested"]) == ["z", "a"]
        assert list(observation["prior_state"]) == ["z", "a"]
    finally:
        store.db.close()


def test_legacy_sorted_snapshots_are_unavailable_not_behavioral_differences(tmp_path):
    store = DispatchStore(tmp_path / "dispatch.sqlite3")
    try:
        chart = StateChart.from_source(SOURCE, "policy")
        trace = chart.trace(chart.decide({"item": "legacy", "nested": {"z": True, "a": False}}, {"reason": "legacy"}))
        observation = json.loads(trace.observation_json)
        observation["version"] = 1
        legacy = replace(trace, observation_json=json.dumps(observation, sort_keys=True))
        store.watches.record_decision("watch", "legacy", "sha", legacy, NOW)
        report = replay_saved_fixture(_candidate(tmp_path / "candidate", SOURCE), tmp_path, since=SINCE)
        assert report["total"] == report["unavailable"] == 1
        assert report["replayed"] == 0
        assert report["counts"] == dict.fromkeys(CATEGORIES, 0)
        assert report["unavailable_samples"][0]["entity_key"] == "legacy"
        assert "mapping order" in report["unavailable_samples"][0]["reason"]
    finally:
        store.db.close()


def test_repeat_extends_replay_coverage_without_moving_the_event(tmp_path):
    store = DispatchStore(tmp_path / "dispatch.sqlite3")
    _record(store, item="same", entity="item:1")
    first = NOW + timedelta(seconds=1)
    last = NOW + timedelta(seconds=2)
    _record(store, item="wake", entity="item:1", now=first)
    _record(store, item="wake", entity="item:1", now=last)
    rows = _rows(store)
    assert [json.loads(row.observation_json)["facts"]["item"] for row in rows] == ["same", "wake"]
    assert len({json.loads(row.observation_json)["outcome"]["reason"] for row in rows}) == 1
    [anchor] = _rows(store, last.isoformat())
    assert (anchor.id, anchor.observed_at, anchor.last_seen_at) == (rows[1].id, first.isoformat(), last.isoformat())
    candidate = _candidate(tmp_path / "candidate", SOURCE)
    report = replay_saved_fixture(candidate, tmp_path, since=last.isoformat())
    assert report["total"] == report["replayed"] == 1
    assert report["unavailable"] == 0
    assert replay_saved_fixture(candidate, tmp_path, since=(last + timedelta(microseconds=1)).isoformat())["total"] == 0
    assert store.maintenance(now=last + timedelta(days=30)) == 1
    assert _rows(store, last.isoformat())[0].id == anchor.id
    assert store.maintenance(now=last + timedelta(days=30, microseconds=1)) == 1
    report = replay_saved_fixture(candidate, tmp_path, since=last.isoformat())
    assert (report["total"], report["replayed"], report["unavailable"]) == (1, 0, 1)
    store.db.close()


@pytest.mark.parametrize("chart,slot", [("review_publication", "review_publication"),
                                       ("review_continuation", "review_continuation"), ("custom", "landing")])
def test_equal_delivery_receipts_keep_individual_invocation_times(tmp_path, chart, slot):
    store = DispatchStore(tmp_path / "dispatch.sqlite3")
    trace = replace(_record(store), chart=chart)
    for now in (NOW, NOW + timedelta(seconds=1)):
        store.watches.record_decision("watch", "publication:one", "sha", trace, now,
                                      phase="plan", decision_slot=slot)
    rows = store.watches.q.review_continuation_receipts(watch_id="watch", entity_key="publication:one").fetchall()
    assert [row.observed_at for row in rows] == [NOW.isoformat(), (NOW + timedelta(seconds=1)).isoformat()]
    store.db.close()



def test_replay_reads_pre_run_schema_without_modifying_database(tmp_path):
    source = DispatchStore(tmp_path / "source.sqlite3")
    _record(source)
    [row] = _rows(source)
    source.db.close()
    state = tmp_path / "dispatch.sqlite3"
    with closing(sqlite3.connect(state)) as db, db:
        db.execute("""CREATE TABLE decision_chart_trace (
            id INTEGER PRIMARY KEY, watch_id TEXT, entity_key TEXT, revision TEXT,
            phase TEXT, chart TEXT, digest TEXT, observed_at TEXT, observation_json TEXT)""")
        db.execute("INSERT INTO decision_chart_trace VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)", (
            row.id, row.watch_id, row.entity_key, row.revision, row.phase, row.chart, row.digest,
            row.observed_at, row.observation_json,
        ))
    before = state.read_bytes()
    report = replay_saved_fixture(_candidate(tmp_path / "candidate", SOURCE), tmp_path, since=row.observed_at)
    assert report["total"] == report["replayed"] == report["counts"]["unchanged"] == 1
    assert state.read_bytes() == before


def test_legacy_traces_remain_readable_and_are_reported_unavailable(tmp_path):
    store = DispatchStore(tmp_path / "dispatch.sqlite3")
    trace = replace(_record(store), observation_json=None)
    last = NOW + timedelta(seconds=1)
    store.watches.record_decision("watch", "legacy", "sha", trace, NOW)
    store.watches.record_decision("watch", "legacy", "sha", trace, last)
    assert len(store.watches.q.oplog_decision_traces(since=SINCE).fetchall()) == 2
    report = replay_saved_fixture(_candidate(tmp_path / "source", SOURCE), tmp_path, since=SINCE)
    assert report["total"] == 2
    assert report["unavailable"] == 1
    assert report["replayed"] == 1
    assert store.watches.q.replay_observation_coverage(since=last.isoformat()).total == 1
    assert store.watches.q.replay_observation_coverage(since=last.isoformat()).replayable == 0
    store.db.close()


def test_dispatch_maintenance_prunes_only_snapshots_strictly_before_30_days(tmp_path):
    store = DispatchStore(tmp_path / "dispatch.sqlite3")
    boundary = NOW - timedelta(days=30)
    _record(store, item="expired", now=boundary - timedelta(microseconds=1))
    _record(store, item="boundary", now=boundary)
    _record(store, item="recent", now=NOW)
    assert store.maintenance(now=NOW) == 1
    assert store.maintenance(now=NOW) == 0
    assert len(store.watches.q.oplog_decision_traces(since="2020-01-01").fetchall()) == 3
    assert len(store.watches.q.oplog_decision_definitions().fetchall()) == 1
    assert [row.entity_key for row in _rows(store, "2020-01-01")] == ["item:boundary", "item:recent"]
    with pytest.raises(ValueError, match="positive"):
        store.watches.prune_observations(NOW, retention=timedelta(0))
    with pytest.raises(ValueError, match="timezone-aware"):
        store.maintenance(now=NOW.replace(tzinfo=None))
    store.db.close()


def test_dispatch_loop_runs_maintenance_without_any_watches(tmp_path, monkeypatch):
    from firestorm.driver import main as driver

    instance = tmp_path / "instance"
    instance.mkdir()
    config = tmp_path / "config.json"
    config.write_text(json.dumps({"instance_root": str(instance), "web_state": str(tmp_path / "web.sqlite3")}))
    calls = []
    monkeypatch.setattr(driver, "_config", lambda _: (instance, tmp_path / "web.sqlite3", None))
    monkeypatch.setattr(driver, "reconcile_projects", lambda *a, **kw: [])
    monkeypatch.setattr(driver.DispatchStore, "maintenance", lambda self: calls.append("maintenance"))
    assert asyncio.run(driver._run(SimpleNamespace(config=config, once=True, interval=1))) == 0
    assert calls == ["maintenance"]


def test_replay_classifies_all_four_outcomes_with_keys_and_reasons(tmp_path):
    store = DispatchStore(tmp_path / "dispatch.sqlite3")
    for item in ("same", "wake", "suppress", "reason"):
        _record(store, item=item, dispatch=item == "suppress")
    stormfile = _candidate(tmp_path / "candidate")
    first = replay_saved_fixture(stormfile, tmp_path, since=SINCE)
    assert first == replay_saved_fixture(stormfile, tmp_path, since=SINCE)
    assert first["counts"] == dict.fromkeys(CATEGORIES, 1)
    assert first["replayed"] == first["total"] == 4
    assert first["unavailable"] == first["unmatched"] == 0
    for category, item in zip(CATEGORIES, ("same", "wake", "suppress", "reason"), strict=True):
        [sample] = first["samples"][category]
        assert (sample["watch_id"], sample["entity_key"], sample["chart"], sample["phase"], sample["revision"]) == (
            "watch", f"item:{item}", "policy", "settled", "sha",
        )
        assert sample["before_reason"] == "recorded reason"
        assert sample["after_reason"] == ("candidate reason" if item == "reason" else "recorded reason")
    store.db.close()


def test_replay_is_read_only_and_never_installs_resolves_secrets_or_executes_effects(tmp_path, monkeypatch):
    store = DispatchStore(tmp_path / "dispatch.sqlite3")
    _record(store, item="wake")
    store.db.close()
    stormfile = _candidate(tmp_path / "candidate")
    # SQLite may create WAL coordination sidecars even for mode=ro; no application data changes.
    def contents():
        return {
            p.relative_to(tmp_path): p.read_bytes() for p in tmp_path.rglob("*")
            if p.is_file() and not p.name.endswith(("-shm", "-wal"))
        }
    before = contents()

    def forbidden(*a, **kw):
        pytest.fail("shadow replay attempted an effect")

    monkeypatch.setattr(manifest, "install", forbidden)
    monkeypatch.setattr(manifest, "op_read", forbidden)
    monkeypatch.setattr("subprocess.run", forbidden)
    monkeypatch.setattr("socket.socket.connect", forbidden)
    from firestorm.runtime.activation import ActivationManager
    monkeypatch.setattr(ActivationManager, "__init__", forbidden)
    report = replay_saved_fixture(stormfile, tmp_path, since=SINCE)
    assert report["counts"]["newly_dispatched"] == 1
    assert contents() == before
    with read_only((tmp_path / "dispatch.sqlite3").resolve(), database="dispatch") as db:
        with pytest.raises(sqlite3.OperationalError, match="readonly"):
            from firestorm._watch_queries import Queries
            Queries(db).prune_decision_observations(before=NOW.isoformat())


def test_since_is_inclusive_uses_timezone_order_and_samples_are_bounded(tmp_path):
    store = DispatchStore(tmp_path / "dispatch.sqlite3")
    _record(store, item="too-old", now=NOW - timedelta(days=2))
    for index in range(SAMPLE_LIMIT + 3):
        _record(store, item=f"same-{index}", now=NOW)
    report = replay_saved_fixture(_candidate(tmp_path / "candidate", SOURCE), tmp_path, since=NOW.isoformat())
    assert report["counts"]["unchanged"] == SAMPLE_LIMIT + 3
    assert len(report["samples"]["unchanged"]) == SAMPLE_LIMIT
    assert [s["entity_key"] for s in report["samples"]["unchanged"]] == [f"item:same-{i}" for i in range(SAMPLE_LIMIT)]
    # The equivalent timestamp has a different lexical date, but the same lower bound.
    assert replay_saved_fixture(tmp_path / "candidate" / "Stormfile", tmp_path, since="2026-12-16T02:00:00+14:00")["total"] == SAMPLE_LIMIT + 3
    store.db.close()


def test_missing_candidate_decision_slot_is_explicit_not_unchanged(tmp_path):
    store = DispatchStore(tmp_path / "dispatch.sqlite3")
    _record(store)
    stormfile = _candidate(tmp_path / "candidate", SOURCE.replace('name = "policy"', 'name = "different"').replace(
        "policy = storm.machine", "different = storm.machine",
    ))
    rules = stormfile.parent / "rules.star"
    rules.write_text(rules.read_text().replace('"turn":', '"other":').replace('":policy.star", "policy"', '":policy.star", "different"'))
    report = replay_saved_fixture(stormfile, tmp_path, since=SINCE)
    assert report["unmatched"] == 1
    assert report["replayed"] == 0
    assert not any(report["counts"].values())
    assert report["unmatched_samples"][0]["entity_key"] == "item:same"
    store.db.close()


def test_snapshot_and_replay_preserve_explicit_entry_and_all_argument_arities(tmp_path):
    for arity in range(4):
        root = tmp_path / str(arity)
        root.mkdir()
        params = ", ".join(f"arg{i}" for i in range(arity))
        source = f'''
def observe({params}):
    return step.wait(turn = "waiting", reason = "default entry")
def explicit({params}):
    return step.dispatch(turn = "worker", reason = "explicit entry")
policy = storm.machine(name = "policy", entry = observe, entries = [observe, explicit], decision = True)
'''
        chart = StateChart.from_source(source, "policy")
        args = [{"value": i} for i in range(arity)]
        result = chart.decide(*args, start="explicit")
        store = DispatchStore(root / "dispatch.sqlite3")
        store.watches.record_decision("watch", "item:1", "sha", chart.trace(result), NOW, phase="inspect")
        snapshot = json.loads(_rows(store)[0].observation_json)
        assert snapshot["arity"] == arity
        assert snapshot["start"] == "explicit"
        report = replay_saved_fixture(_candidate(root / "candidate", source), root, since=SINCE)
        assert report["counts"]["unchanged"] == 1
        assert report["samples"]["unchanged"][0]["after"]["dispatch"] is True
        assert report["samples"]["unchanged"][0]["phase"] == "inspect"
        store.db.close()


def test_internal_traversal_change_is_not_a_behavioral_difference(tmp_path):
    store = DispatchStore(tmp_path / "dispatch.sqlite3")
    _record(store)
    source = SOURCE.replace(
        'policy = storm.machine(name = "policy", entry = observe',
        'def preflight(facts, prior):\n    return observe\npolicy = storm.machine(name = "policy", entry = preflight',
    )
    report = replay_saved_fixture(_candidate(tmp_path / "candidate", source), tmp_path, since=SINCE)
    assert report["counts"]["unchanged"] == 1
    store.db.close()


def test_replay_uses_one_consistent_snapshot_while_dispatcher_writes(tmp_path, monkeypatch):
    from firestorm._watch_queries import Queries

    store = DispatchStore(tmp_path / "dispatch.sqlite3")
    _record(store)
    original = Queries.replay_observation_coverage

    def coverage_then_write(self, **kwargs):
        coverage = original(self, **kwargs)
        _record(store, item="wake")
        return coverage

    monkeypatch.setattr(Queries, "replay_observation_coverage", coverage_then_write)
    report = replay_saved_fixture(_candidate(tmp_path / "candidate"), tmp_path, since=SINCE)
    assert report["total"] == report["replayed"] == 1
    assert len(_rows(store)) == 2
    store.db.close()


def test_multiple_candidate_policies_are_disambiguated_by_exact_target(tmp_path):
    store = DispatchStore(tmp_path / "dispatch.sqlite3")
    _record(store, item="wake")
    stormfile = _candidate(tmp_path / "candidate")
    (stormfile.parent / "other.star").write_text(SOURCE)
    rules = stormfile.parent / "rules.star"
    rules.write_text(rules.read_text() + '''
other = storm.rule(name = "other-rule", attrs = {},
    implementation = storm.function(":rules.star", "run"),
    decisions = {"turn": storm.machine_ref(":other.star", "policy")})
''')
    stormfile.write_text('''
load(":rules.star", "rule", "other")
apply([flowset(name = "shadow", flows = [rule(name = "watch"), other(name = "other-watch")])])
''')
    report = replay_saved_fixture(stormfile, tmp_path, since=SINCE)
    assert report["counts"]["newly_dispatched"] == 1
    _record(store, watch="unbound-watch")
    report = replay_saved_fixture(stormfile, tmp_path, since=SINCE)
    assert report["unmatched"] == 1
    assert report["unmatched_samples"][0]["watch_id"] == "unbound-watch"
    assert report["counts"]["newly_dispatched"] == 1
    store.db.close()


def test_replay_binds_renamed_machine_by_target_and_slot_not_another_targets_symbol(tmp_path):
    store = DispatchStore(tmp_path / "dispatch.sqlite3")
    try:
        for target in ("watch", "other-watch", "missing-watch"):
            _record(store, watch=target, dispatch=True)
        source = SOURCE + '''
def suppress(facts, prior):
    return step.wait(turn = "waiting", reason = "replacement suppresses")
replacement = storm.machine(name = "replacement", entry = suppress, args = [Facts, Prior], decision = True)
'''
        stormfile = _candidate(tmp_path / "candidate", source)
        rules = stormfile.parent / "rules.star"
        rules.write_text(rules.read_text().replace('":policy.star", "policy"', '":policy.star", "replacement"') + '''
other = storm.rule(name = "other-rule", attrs = {},
    implementation = storm.function(":rules.star", "run"),
    decisions = {"turn": storm.machine_ref(":policy.star", "policy")})
''')
        stormfile.write_text('''
load(":rules.star", "rule", "other")
apply([flowset(name = "shadow", flows = [rule(name = "watch"), other(name = "other-watch")])])
''')
        report = replay_saved_fixture(stormfile, tmp_path, since=SINCE)
        assert report["counts"]["newly_suppressed"] == 1
        assert report["samples"]["newly_suppressed"][0]["watch_id"] == "watch"
        assert report["counts"]["unchanged"] == 1
        assert report["samples"]["unchanged"][0]["watch_id"] == "other-watch"
        assert report["unmatched"] == 1
        assert report["unmatched_samples"][0]["watch_id"] == "missing-watch"
    finally:
        store.db.close()


@pytest.mark.parametrize("candidate_kind", ["graph", "phased_machine", "legacy_machine"])
def test_replay_accounts_for_mixed_catch_up_protocols(tmp_path, candidate_kind):
    legacy_source = """
Topic = storm.record(
    job = "", pr = 0, head_sha = "", base_sha = "", merge_base = "",
    head_ref = "", base_ref = "", approved = False, ci = "",
)
def assess(topic):
    return step.classical(turn = "author", action = "rebase", reason = "Retry failing checks on the newer base")
catch_up = storm.machine(name = "catch_up", entry = assess, args = [Topic], decision = True)
"""
    store = DispatchStore(tmp_path / "dispatch.sqlite3")
    try:
        legacy = StateChart.from_source(legacy_source)
        phased_label = "@firestorm//defs:catch_up.star"
        stock_source = (DEFS / "catch_up.star").read_text()
        phased_source = stock_source.split("catch_up_v2 = storm.rule(", 1)[0] + (
            'catch_up_v2 = storm.machine(name = "catch_up_v2", entry = assess, args = [Topic], decision = True)\n'
        )
        modules = {"@firestorm//defs:review_turn.star": (DEFS / "review_turn.star").read_text()}
        phased = StateChart.from_source(phased_source, "catch_up_v2", filename=phased_label, modules=modules)
        graph = StateChart.from_source(stock_source, "catch_up_v2", filename=phased_label, modules=modules)
        topic = {
            "job": "sv-ktf", "pr": 31, "head_sha": "h", "base_sha": "b", "merge_base": "f",
            "head_ref": "arrdem/sv-ktf-1-task", "base_ref": "trunk",
        }
        store.watches.record_decision(
            "sv-ktf", "pr:31", "h", legacy.trace(legacy.decide(topic | {"approved": True, "ci": "failure"})), NOW,
            invoked_from="watch", decision_slot="catch_up",
        )
        phases = {"scope": "observe", "settled": "rebase", "publication": "publish", "result": "next_sweep"}
        for number, chart in [(32, phased), (33, graph)]:
            facts = topic | {
                "pr": number,
                "catch_up_jobs": ["sv-ktf"],
                "minions": ["mend", "rebase"],
                "automatic": True,
                "trusted_ref": "trunk",
                "branch_prefix": "arrdem/sv-ktf-",
                "state": "open",
                "mergeable": True,
                "tasks": [{"span": 1, "pr": number, "base": "trunk", "state": "no_change"}],
                "branch_task_span": 1,
            }
            for phase, action in phases.items():
                if phase == "settled":
                    facts |= {
                        "owner": {"job": "sv-ktf", "state": "open", "head": topic["head_ref"], "base": "trunk"},
                        "reviews": [{"user": "critic", "state": "APPROVED", "commit_id": "h", "dismissed": False}],
                        "checks": [{"context": "ci", "status": "failure"}],
                    }
                if phase == "result":
                    facts |= {"effect": {"outcome": "rebased", "head_sha": "new"}}
                trace = chart.trace(chart.decide(facts | {"phase": phase}))
                assert trace.action == action
                store.watches.record_decision(
                    "sv-ktf", f"pr:{number}", "h", trace, NOW,
                    invoked_from="watch", decision_slot="catch_up", phase=phase,
                )
        _record(store)
        history = [(row.id, row.observation_json) for row in _rows(store)]

        candidate = _candidate(tmp_path / "candidate", SOURCE)
        legacy_candidate = candidate_kind == "legacy_machine"
        if candidate_kind == "graph":
            ref = f'storm.graph_ref("{phased_label}", "catch_up_v2")'
        else:
            source, name = (legacy_source, "catch_up") if legacy_candidate else (phased_source, "catch_up_v2")
            (candidate.parent / "historical.star").write_text(source)
            ref = f'storm.machine_ref(":historical.star", "{name}")'
        rules = candidate.parent / "rules.star"
        rules.write_text(rules.read_text().replace('decisions = {"turn":', f'decisions = {{"catch_up": {ref}, "turn":'))
        report = replay_saved_fixture(candidate, tmp_path, since=SINCE)
        assert report["total"] == 10
        assert report["unmatched"] == 0
        assert report["replayed"] == report["counts"]["unchanged"] == (2 if legacy_candidate else 9)
        assert report["unavailable"] == (8 if legacy_candidate else 1)
        unavailable = report["unavailable_samples"]
        assert {sample["entity_key"] for sample in unavailable} == (
            {"pr:32", "pr:33"} if legacy_candidate else {"pr:31"}
        )
        assert all(
            sample["decision_slot"] == "catch_up" and "input protocol" in sample["reason"] for sample in unavailable
        )
        replayed = [s for s in report["samples"]["unchanged"] if s["decision_slot"] == "catch_up"]
        if legacy_candidate:
            assert [s["entity_key"] for s in replayed] == ["pr:31"]
        else:
            for number in (32, 33):
                actions = [(s["phase"], s["after"]["action"]) for s in replayed if s["entity_key"] == f"pr:{number}"]
                assert actions == list(phases.items())
        assert [(row.id, row.observation_json) for row in _rows(store)] == history
    finally:
        store.db.close()


def test_recorded_non_turn_slot_is_bound_explicitly_without_a_turn_contract(tmp_path):
    source = '''
def observe(facts, prior):
    return step.reject("not a turn decision")
policy = storm.machine(name = "policy", entry = observe, decision = True)
'''
    store = DispatchStore(tmp_path / "dispatch.sqlite3")
    try:
        chart = StateChart.from_source(source, "policy")
        store.watches.record_decision("watch", "gate", "sha", chart.trace(chart.decide({}, {})), NOW,
                                     decision_slot="gate")
        assert json.loads(_rows(store)[0].observation_json)["decision_slot"] == "gate"
        stormfile = _candidate(tmp_path / "candidate", source)
        rules = stormfile.parent / "rules.star"
        rules.write_text(rules.read_text().replace('"turn":', '"gate":'))
        report = replay_saved_fixture(stormfile, tmp_path, since=SINCE)
        assert report["counts"]["unchanged"] == 1
        assert report["samples"]["unchanged"][0]["decision_slot"] == "gate"
    finally:
        store.db.close()


@pytest.mark.parametrize("phase", ["settled", "inspect"])
def test_recorded_template_binding_takes_precedence_over_runtime_job_name(tmp_path, phase):
    store = DispatchStore(tmp_path / "dispatch.sqlite3")
    try:
        chart = StateChart.from_source(SOURCE, "policy")
        result = chart.decide({"item": "same", "dispatch": True}, {"reason": "recorded reason"})
        store.watches.record_decision(
            "sv-live", "span:1", "sha", chart.trace(result), NOW,
            phase=phase, invoked_from="watch",
        )
        observation = json.loads(_rows(store)[0].observation_json)
        assert observation["invoked_from"] == "watch" and observation["decision_slot"] == "turn"
        candidate = _candidate(tmp_path / "candidate", SOURCE)
        report = replay_saved_fixture(candidate, tmp_path, since=SINCE)
        assert report["counts"]["unchanged"] == 1
        sample = report["samples"]["unchanged"][0]
        assert (sample["watch_id"], sample["target"], sample["phase"]) == ("sv-live", "watch", phase)
        # Removing the template cannot redirect the observation to a target
        # coincidentally named after the runtime job, even with the same machine.
        candidate.write_text(candidate.read_text().replace('name = "watch"', 'name = "sv-live"'))
        report = replay_saved_fixture(candidate, tmp_path, since=SINCE)
        assert report["unmatched"] == 1 and report["replayed"] == 0
    finally:
        store.db.close()


@pytest.mark.parametrize("phase", ["settled", "inspect"])
def test_replay_matches_forge_and_repository_without_global_fallback(tmp_path, phase):
    store = DispatchStore(tmp_path / "dispatch.sqlite3")
    try:
        chart = StateChart.from_source(SOURCE, "policy")
        result = chart.decide({"item": "same", "dispatch": True}, {"reason": "recorded reason"})
        scopes = [("https://a.test/", "owner/a"), ("https://b.test", "owner/a"),
                  ("https://a.test", "owner/b"), None]
        for index, scope in enumerate(scopes):
            store.watches.record_decision(
                f"runtime-{index}", "span:1", "sha", chart.trace(result), NOW,
                phase=phase, invoked_from="watch", target_scope=scope,
            )
        candidate = _candidate(tmp_path / "candidate", SOURCE)
        rules = candidate.parent / "rules.star"
        rules.write_text(rules.read_text().replace('attrs = {}', 'attrs = {"repo": attr.repo(default = None)}'))
        candidate.write_text('''
load(":rules.star", "rule")
REPO = storm.repo(name = "a", forge = "https://a.test", repo = "owner/a", clone = "https://a.test/owner/a.git")
apply([flowset(name = "shadow", flows = [rule(name = "watch", repo = REPO)])])
''')
        report = replay_saved_fixture(candidate, tmp_path, since=SINCE)
        assert report["replayed"] == report["counts"]["unchanged"] == 1
        assert report["samples"]["unchanged"][0]["watch_id"] == "runtime-0"
        assert report["samples"]["unchanged"][0]["target_scope"] == ["https://a.test", "owner/a"]
        assert report["unmatched"] == 3 and report["unavailable"] == 0
        assert {sample["watch_id"] for sample in report["unmatched_samples"]} == {"runtime-1", "runtime-2", "runtime-3"}
        global_candidate = _candidate(tmp_path / "global-candidate", SOURCE)
        report = replay_saved_fixture(global_candidate, tmp_path, since=SINCE)
        assert report["replayed"] == report["counts"]["unchanged"] == 1
        assert report["samples"]["unchanged"][0]["watch_id"] == "runtime-3"
        assert report["unmatched"] == 3
    finally:
        store.db.close()


def test_legacy_observation_without_declared_scope_is_unavailable_not_guessed(tmp_path):
    store = DispatchStore(tmp_path / "dispatch.sqlite3")
    try:
        trace = _record(store)
        assert "target_scope" not in json.loads(trace.observation_json)
        with store.db:
            store.watches.q.insert_decision_trace(
                watch_id="watch", entity_key="legacy", revision="sha", phase="settled",
                chart=trace.chart, digest=trace.digest, path=json.dumps(trace.path),
                exit_kind=trace.exit, effect=trace.action, observed_at=NOW.isoformat(),
                observation_json=trace.observation_json, payload_id=None, latest_sweep=None,
            )
        candidate = _candidate(tmp_path / "candidate", SOURCE)
        report = replay_saved_fixture(candidate, tmp_path, since=SINCE)
        assert report["counts"]["unchanged"] == report["replayed"] == 1
        assert report["unavailable"] == 1 and report["unmatched"] == 0
        assert "declared repository scope" in report["unavailable_samples"][0]["reason"]
    finally:
        store.db.close()


def test_replay_resolves_prime_turn_through_its_minion_binding(tmp_path):
    store = DispatchStore(tmp_path / "dispatch.sqlite3")
    try:
        _record(store, dispatch=True)
        stormfile = _candidate(tmp_path / "candidate", SOURCE)
        rules = stormfile.parent / "rules.star"
        rules.write_text(rules.read_text() + '''
prime = storm.rule(name = "prime-rule", adapter = "prime",
    attrs = {"minion_ref": attr.ref(rule = "policy-rule", mandatory = True)})
''')
        stormfile.write_text('''
load(":rules.star", "rule", "prime")
tasks = rule(name = "tasks")
apply([flowset(name = "shadow", flows = [tasks, prime(name = "watch", minion_ref = tasks)])])
''')
        report = replay_saved_fixture(stormfile, tmp_path, since=SINCE)
        assert report["counts"]["unchanged"] == 1
        assert report["unmatched"] == 0
    finally:
        store.db.close()


@pytest.mark.parametrize("exit_expression", [
    'step.reject("unrecognized")',
    'step.wait(turn = 123, reason = "wrong turn type")',
    'step.wait(turn = "waiting", reason = 123)',
    'step.wait(turn = "waiting", reason = "wrong dispatch type", dispatch = "false")',
])
def test_invalid_candidate_turn_results_are_errors_not_successful_suppressions(tmp_path, capsys, exit_expression):
    store = DispatchStore(tmp_path / "dispatch.sqlite3")
    try:
        _record(store, dispatch=True)
        source = f'''
def observe(facts, prior):
    return {exit_expression}
policy = storm.machine(name = "policy", entry = observe, decision = True)
'''
        stormfile = _candidate(tmp_path / "candidate", source)
        assert main(["replay", str(_saved_candidate(stormfile)), "--instance", str(tmp_path), "--since", SINCE]) == 1
        captured = capsys.readouterr()
        assert captured.out == ""
        assert "cannot replay observation" in captured.err
        assert "invalid turn decision result" in captured.err
        # A real wait is valid, and a behavioral suppression remains successful data.
        _candidate(stormfile.parent, source.replace(exit_expression, 'step.wait(turn = "waiting", reason = "valid")'))
        assert main(["replay", str(_saved_candidate(stormfile)), "--instance", str(tmp_path), "--since", SINCE]) == 0
        assert json.loads(capsys.readouterr().out)["counts"]["newly_suppressed"] == 1
    finally:
        store.db.close()


def test_empty_history_is_a_successful_report(tmp_path):
    store = DispatchStore(tmp_path / "dispatch.sqlite3")
    report = replay_saved_fixture(_candidate(tmp_path / "candidate"), tmp_path, since=SINCE)
    assert report["total"] == report["replayed"] == 0
    assert report["counts"] == dict.fromkeys(CATEGORIES, 0)
    assert not any(report["samples"].values())
    store.db.close()


def test_candidate_with_builtin_function_decisions_and_recorded_defaulted_inputs(tmp_path):
    store = DispatchStore(tmp_path / "dispatch.sqlite3")
    chart = StateChart.from_defs("review_turn.star")
    result = chart.decide({"number": 1, "draft": True}, {})
    store.watches.record_decision("cl-review", "pr:1", "sha", chart.trace(result), NOW,
                                 target_scope=("https://git.tirefireind.us", "contact-light/source"))
    fixture = Path(__file__).parent / "fixtures" / "stormfile" / "contact_light" / "Stormfile"
    report = replay_stormfile(fixture, tmp_path, since=SINCE)
    assert report["counts"]["unchanged"] == 1
    store.db.close()


@pytest.mark.parametrize("window,seconds", [("24h", 86400), ("30d", 30 * 86400), ("1w", 604800), ("1.5m", 90), ("1s", 1)])
def test_parse_since_windows(window, seconds):
    assert parse_since(window, now=NOW) == NOW - timedelta(seconds=seconds)


@pytest.mark.parametrize("value", ["", "0h", "-1h", "24", "tomorrow", "1year", "2026-12-15", "2026-12-15T12:00:00", "9" * 400 + "d"])
def test_parse_since_rejects_invalid_windows(value):
    with pytest.raises(ValueError, match="--since"):
        parse_since(value, now=NOW)


def test_cli_differences_are_successful_json(tmp_path, capsys):
    store = DispatchStore(tmp_path / "dispatch.sqlite3")
    _record(store, item="wake")
    stormfile = _candidate(tmp_path / "candidate")
    assert main(["replay", str(_saved_candidate(stormfile)), "--instance", str(tmp_path), "--since", SINCE]) == 0
    captured = capsys.readouterr()
    assert captured.err == ""
    assert json.loads(captured.out)["counts"]["newly_dispatched"] == 1
    store.db.close()


def test_cli_default_window_and_explicit_window(tmp_path, monkeypatch, capsys):
    captured = []
    monkeypatch.setattr("firestorm.bundles.cli.replay_stormfile", lambda *a, **kw: captured.append(kw) or {})
    assert main(["replay", "Stormfile", "--instance", str(tmp_path)]) == 0
    assert main(["replay", "Stormfile", "--instance", str(tmp_path), "--since", "7d"]) == 0
    assert captured == [{"since": "24h"}, {"since": "7d"}]
    assert capsys.readouterr().err == ""


def test_cli_errors_are_nonzero_not_tracebacks_and_do_not_create_instance(tmp_path, capsys):
    stormfile = _candidate(tmp_path / "candidate")
    instance = tmp_path / "missing-instance"
    assert main(["replay", str(_saved_candidate(stormfile)), "--instance", str(instance), "--since", SINCE]) == 1
    captured = capsys.readouterr()
    assert captured.out == ""
    assert "Traceback" not in captured.err
    assert not instance.exists()
    assert main(["replay", str(_saved_candidate(stormfile)), "--instance", str(instance), "--since", "bad"]) == 1
    assert "--since" in capsys.readouterr().err
    stormfile.write_text("not a Stormfile!")
    assert main(["replay", str(stormfile), "--instance", str(instance)]) == 1
    assert capsys.readouterr().err


def test_corrupt_snapshot_is_a_contextual_replay_error(tmp_path, capsys):
    store = DispatchStore(tmp_path / "dispatch.sqlite3")
    trace = _record(store)
    store.watches.record_decision("watch", "corrupt", "sha", replace(trace, observation_json="{}"), NOW)
    stormfile = _candidate(tmp_path / "candidate")
    assert main(["replay", str(_saved_candidate(stormfile)), "--instance", str(tmp_path), "--since", SINCE]) == 1
    assert "cannot replay observation 2 (watch/corrupt)" in capsys.readouterr().err
    store.db.close()
