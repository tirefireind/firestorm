"""Every action a prime can ask Firestorm for is declared once, in Starlark: its arguments, their
constraints and what it does. The pi tool's schema, the check a command passes before it is queued,
and what carrying it out does are all read from that one declaration."""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from firestorm.bundles.actions import BINDINGS, Actions, prime_actions

MANIFEST = Path(__file__).resolve().parents[1] / "pi" / "actions.json"


def test_the_pi_tool_reads_the_manifest_the_starlark_declares() -> None:
    rendered = json.dumps(prime_actions().manifest_document(), indent=1, sort_keys=True) + "\n"
    assert MANIFEST.read_bytes() == rendered.encode(), (
        "pi/actions.json is stale: bazel run //projects/firestorm:write_actions_manifest"
    )


def test_each_action_is_carried_out_through_the_harness_bindings() -> None:
    actions = prime_actions()
    assert set(actions.manifest) >= {
        "spawn_task",
        "stop_task",
        "close_pull",
        "open_pull",
        "edit_pull",
        "rebase_pull",
        "request_review",
        "create_branch",
        "adopt_branch",
        "track_ledger",
        "untrack_ledger",
        "grade_turn",
        "attach_minion",
        "invoke_minion",
        "steer_goal",
        "queue_plan_item",
        "spawn_supervisor",
        "stop_supervisor",
        "finish",
    }
    assert actions.manifest["spawn_supervisor"]["aliases"] == ["spawn_prime"]
    direct = {"pr": 3, "reason": "Subsumed."}
    consulted = {**direct, "consultation_id": "approved-close"}
    for payload in (direct, consulted):
        assert actions.effects("close_pull", actions.check("close_pull", payload)) == [("pulls.close", payload)]
    assert actions.effects("spawn_task", {"title": "t", "brief": "b", "base": "w"}) == [
        ("tasks.spawn", {"title": "t", "brief": "b", "base": "w"})
    ]
    # Every declared action reaches exactly one binding the host carries out.
    for name in actions.manifest:
        args = {field: 1 for field in actions.manifest[name]["args"]}
        [(binding, _)] = actions.effects(name, args)
        assert binding in BINDINGS


@pytest.mark.parametrize("task", ["55", " +055 "])
def test_stop_task_coerces_digit_strings(task: str) -> None:
    actions = prime_actions()
    payload = {"task": task, "reason": "superseded"}
    checked = actions.check("stop_task", payload)
    assert checked == {"task": 55, "reason": "superseded"}
    assert payload["task"] == task


@pytest.mark.parametrize("task", ["55.0", 55.0, "abc", "", True, False, "0", "-1", "5_5", "５５"])
def test_stop_task_rejects_invalid_integers(task: str | float | bool) -> None:
    with pytest.raises(ValueError, match="stop_task: task is not a valid number"):
        prime_actions().check("stop_task", {"task": task, "reason": "superseded"})


def test_negative_finding_action_has_no_caller_supplied_project_or_recipient() -> None:
    actions = prime_actions()
    payload = {"key": "cache-dead-end", "summary": "Cache off did not change the offsets."}
    assert actions.effects("record_negative_finding", actions.check("record_negative_finding", payload)) == [
        ("topics.negative_finding", payload)
    ]
    for field in ("project", "forge", "recipient"):
        with pytest.raises(ValueError, match="takes only"):
            actions.check("record_negative_finding", {**payload, field: "somewhere-else"})


def test_a_custom_action_composes_the_same_bindings() -> None:
    actions = Actions(
        extra="""
def _retire_pull_impl(ctx, pr, reason):
    ctx.pulls.edit(pr = pr, body = "Retired: " + reason)
    ctx.pulls.close(pr = pr, reason = reason)

CUSTOM = [_runtime_action("retire_pull", _retire_pull_impl, args = {"pr": attr.int(mandatory = True, min = 1, max = 10, doc = "the pull request"),
                                             "reason": attr.string(mandatory = True, doc = "why")},
                 doc = "close a pull request with a note")]
"""
    )
    assert actions.manifest["retire_pull"]["doc"] == "close a pull request with a note"
    assert actions.effects("retire_pull", {"pr": 9, "reason": "dup"}) == [
        ("pulls.edit", {"pr": 9, "body": "Retired: dup"}),
        ("pulls.close", {"pr": 9, "reason": "dup"}),
    ]
    for pr in (0, "11"):
        with pytest.raises(ValueError, match="retire_pull: pr is not a valid int"):
            actions.check("retire_pull", {"pr": pr, "reason": "dup"})


def test_an_action_can_reach_only_the_bindings_the_harness_has() -> None:
    with pytest.raises(ValueError, match="merge"):
        Actions(
            extra="""
def _merge_impl(ctx, pr):
    ctx.pulls.merge(pr = pr)

CUSTOM = [_runtime_action("merge", _merge_impl, args = {"pr": attr.int(mandatory = True)}, doc = "merge")]
"""
        ).effects("merge", {"pr": 1})
