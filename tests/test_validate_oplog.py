"""Verify read-only historical oplog validation catches stalls, unauthenticated holds, and conforms to charts."""

from __future__ import annotations

import json
from dataclasses import replace
from datetime import timedelta
from pathlib import Path

from test_supervise import NOW, WORKING, Rig, sha

from firestorm.ops.validate_oplog import render_markdown, validate_instance
from firestorm.statechart import StateChart


def test_validate_oplog_conforms_and_flags_premature_victory_and_unauthenticated_holds(tmp_path: Path) -> None:
    rig = Rig(tmp_path)
    head = rig.start()
    rig.ask(head, "create_branch", branch=WORKING)
    rig.tick(10)
    with rig.dispatch.watches.db:
        rig.dispatch.watches.q.insert_ledger_sample(
            watch_id="sv-netauth",
            ref=WORKING,
            name="debt",
            sha=sha(1),
            definition_digest="d1",
            sampled_at=NOW.isoformat(),
            present=1,
            count=3,
            digest="s1",
            rows=json.dumps(["//pkg:a", "//pkg:b", "//pkg:c"]),
        )
    plan = tmp_path / "ledgers" / "sv-netauth" / "plan.jsonl"
    plan.parent.mkdir(parents=True, exist_ok=True)
    plan.write_text(
        json.dumps(
            {
                "v": 1,
                "ts": NOW.isoformat(),
                "by": "w1",
                "event": "blocked",
                "item": "x",
                "blocker": "steer",
                "awaits": "owner",
            }
        )
        + "\n"
    )
    with rig.web.db:
        rig.web.wq.insert_job_command(
            id="g1",
            job_id="sv-netauth",
            activation_id=head,
            action="grade_turn",
            payload=json.dumps({"grade": "verified_wait", "summary": "Waiting on packet access."}),
            payload_hash="h1",
        )
    report = validate_instance(tmp_path, since="2020-01-01T00:00:00+00:00")
    assert report["conformance"]["illegal_transitions"] == []
    assert report["leases"]["leaked"] == []
    assert len(report["defects"]["premature_victory_stalls_caught"]) == 1
    assert report["defects"]["unauthenticated_owner_blocks_caught"] == 1
    assert "StateChart Trace Conformance" in render_markdown(report)


def test_oplog_uses_the_recorded_definition_and_flags_an_unobserved_edge(tmp_path: Path) -> None:
    rig = Rig(tmp_path)
    chart = StateChart.from_source(
        """
def observe(facts):
    return ready

def ready(facts):
    return step.dispatch(turn = "worker")

demo = storm.machine(name = "demo", entry = observe, decision = True)
"""
    )
    trace = chart.trace(chart.decide({}))
    store = rig.dispatch.watches
    cutoff = NOW + timedelta(seconds=1)
    store.record_decision("test", "item:1", "head", trace, NOW)
    store.record_decision("test", "item:1", "head", trace, cutoff)

    report = validate_instance(tmp_path, since=cutoff.isoformat())
    # Oplog conformance audits paths on retained trace events, not repeat polls.
    assert report["conformance"]["observed_paths"] == 1
    assert report["conformance"]["observed_transitions"] == {"demo": 1}
    assert report["conformance"]["illegal_transitions"] == []

    store.record_decision("test", "item:1", "head", replace(trace, path=("observe", "invented")), NOW)
    report = validate_instance(tmp_path, since="2020-01-01T00:00:00+00:00")
    assert "transition 'observe' -> 'invented' is absent" in report["conformance"]["illegal_transitions"][0]


def test_decision_trace_migration_preserves_existing_telemetry(tmp_path: Path) -> None:
    rig = Rig(tmp_path)
    store = rig.dispatch.watches
    store.record_transition("test", "review_case", "pr:1", "posted", "settled", NOW)
    with store.db:
        store.db.execute("DROP TABLE decision_chart_trace")
        store.db.execute("DROP TABLE decision_chart_definition")
        store.db.execute(
            "DELETE FROM anosqlc_migration WHERE name IN (?, ?)",
            ("migration_0036_decision_traces", "migration_0037_decision_observations"),
        )
    report = validate_instance(tmp_path, since="2020-01-01T00:00:00+00:00")
    assert report["conformance"]["observed_paths"] == 0
    assert store.q.migrate() == ["migration_0036_decision_traces", "migration_0037_decision_observations"]
    assert store.q.migrate() == []
    assert store.q.state_transitions(watch_id="test", since=None).fetchone().to_state == "posted"
