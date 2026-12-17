"""A prime's self-graph: the targets it is made of, by their Ref edges, and effect call sites of executable Starlark flows. ASCII for a prime to read in its context window, DOT for the console."""

from __future__ import annotations

from pathlib import Path

from firestorm.bundles.manifest import build_stormfile
from firestorm.flows.graph import effect_calls, render_ascii, render_dot

STORMFILE = Path(__file__).parent / "fixtures" / "stormfile" / "contact_light" / "Stormfile"


def test_native_adapters_do_not_render_unexecuted_reflexes() -> None:
    bundle = build_stormfile(STORMFILE)
    assert effect_calls(bundle) == {}
    assert "Flow effect calls:" not in render_ascii(bundle)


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
