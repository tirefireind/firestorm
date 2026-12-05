"""Trampolined Starlark machine completeness, AST abstract interpretation, and hotspot DOT tests."""

from __future__ import annotations

import pytest
import starlark

from firestorm.flows.graph import chart_summary
from firestorm.statechart import StateChart


def test_trampolined_machines_load_verify_complete_and_run() -> None:
    consult = StateChart("charts/consultation.star")
    consult.load()
    assert consult.name == "consultation" and consult.verify_completeness() == []
    assert consult.advance("awaiting_owner", "structured_option") == "resolved"
    assert consult.advance("resolved", "assignments_acknowledged") == "applied"
    with pytest.raises(ValueError, match="not allowed"):
        consult.advance("applied", "owner_reply")

    review = StateChart.from_defs("review_turn.star")
    mend = StateChart.from_defs("mend_turn.star")
    assert review.verify_completeness() == [] and mend.verify_completeness() == []

    held = review.decide({"draft": True})
    assert (held["turn"], held["path"]) == ("author", ["scope", "wait_hold"])
    assert review.decide({"head_age_seconds": 700})["path"] == ["scope", "wait_hold", "wait_quiet", "review"]

    pull = {
        "number": 7,
        "state": "open",
        "head_sha": "head",
        "verdicts": [{"state": "APPROVED", "commit_id": "head", "user": "critic"}],
        "labels": [],
        "active_hold": False,
        "changed_seconds_ago": 0,
        "head_age_seconds": 0,
        "claimed": True,
        "mergeable": True,
        "restack": "",
        "ci_state": "failure",
        "ci_logs": True,
        "ci": None,
    }
    pending = mend.decide({"pulls": [pull]})
    assert (pending["path"], pending["action"]) == (["scope", "open", "review", "ci_triage"], "inspect_ci")
    pull["ci"] = {"kind": "infra_transient", "retryable": True, "rerun": False, "failed_targets": []}
    assert mend.decide({"pulls": [pull]})["action"] == "rerun_ci"
    pull["ci"] = {"kind": "real_bazel_test_failure", "retryable": False, "rerun": False, "failed_targets": ["//a:b"]}
    follow_up = mend.decide({"pulls": [pull]})
    assert follow_up["path"] == ["scope", "open", "review", "follow_up"]
    assert follow_up["needs"] == ["ci_failing"]
    pull["restack"] = "pending"
    assert mend.decide({"pulls": [pull]})["path"] == ["scope", "open", "review", "rebase"]
    assert "mend_turn:" in chart_summary(mend)


@pytest.mark.parametrize(
    "source,expected",
    [
        (
            """
def start(x):
    return done

def orphan(x):
    return done

def done(x):
    return step.done()

m = storm.machine(name = "u", entry = start)
""",
            "unreachable",
        ),
        (
            """
def start(x):
    if x.go:
        return stuck
    return done

def stuck(x):
    return step.wait(turn = "mender", reason = "stuck forever")

def done(x):
    return step.done()

m = storm.machine(name = "s", entry = start)
""",
            "no outgoing transitions",
        ),
        (
            """
def start(x):
    if x.done:
        return done
    return ping

def ping(x):
    if x.hold:
        return step.wait(turn = "mender", reason = "ping")
    return pong

def pong(x):
    return ping

def done(x):
    return step.done()

m = storm.machine(name = "c", entry = start)
""",
            "cannot reach any terminal or escalated state",
        ),
        (
            """
def start(x):
    if x.ok:
        return step.done()

m = storm.machine(name = "f", entry = start)
""",
            "without returning a state function or step.*",
        ),
        (
            """
def start(x):
    return step.done()
    x = 1

m = storm.machine(name = "d", entry = start)
""",
            "unreachable code",
        ),
        (
            """
def a(x):
    return b

def b(x):
    if x.done:
        return done
    return a

def done(x):
    return step.done()

m = storm.machine(name = "spin", entry = a)
""",
            "",
        ),
    ],
)
def test_abstract_interpreter_catches_incomplete_machines(source: str, expected: str) -> None:
    problems = StateChart.from_source(source).verify_completeness()
    if expected:
        assert any(expected in p for p in problems), problems
    else:
        assert problems == []


def test_trampoline_bounds_runtime_cycles_and_record_rejects_typos() -> None:
    cyclic = StateChart.from_source(
        """
def a(x):
    return b

def b(x):
    if x.stop:
        return step.done()
    return a

m = storm.machine(name = "cyc", entry = a)
"""
    )
    with pytest.raises(starlark.StarlarkError, match="trampoline exceeded 64 steps"):
        cyclic.decide({"stop": False})

    mend = StateChart.from_defs("mend_turn.star")
    with pytest.raises(starlark.StarlarkError, match="unknown field"):
        mend.decide({"nonexistent_typo_field": 1})


def test_decision_chart_pins_imports_for_tracing_and_dot_renders_actual_states() -> None:
    source = """
load(":policy.star", "skip")

def start(facts):
    if skip(facts):
        return step.out_of_scope("filtered")
    return step.dispatch(turn = "mender", reason = "admitted")

choice = storm.machine(name = "choice", entry = start, decision = True)
"""
    chart = StateChart.from_source(
        source,
        modules={":policy.star": "def skip(facts):\n    return facts.skipped\n", ":unrelated.star": "unused"},
    )
    assert chart.verify_completeness() == []
    rebuilt = StateChart.from_definition(chart.definition, "choice")
    assert rebuilt.digest == chart.digest and ":unrelated.star" not in chart.definition
    assert chart.decide({"skipped": True})["turn"] == "out_of_scope"
    assert rebuilt.decide({"skipped": False})["dispatch"]

    mend = StateChart.from_defs("mend_turn.star")
    dot = mend.dot(occupied={"review": 4}, hotspots={"follow_up": {"visits": 12, "p90_s": 4200, "bounces": 4}})
    assert (
        dot.startswith('digraph "mend_turn" {')
        and "occupied=4" in dot
        and "visits=12" in dot
        and "p90=4200s" in dot
        and "bounces=4" in dot
        and 'fillcolor="#f8b4b4"' in dot
    )
