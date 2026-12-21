"""Drive project-defined actions from a persisted Stormfile through the Python action harness."""

from __future__ import annotations

from copy import deepcopy
from pathlib import Path

import pytest
from saved_fixture import build_saved_fixture

from firestorm.bundles.actions import Actions, for_job
from firestorm.bundles.manifest import Bundle, digest, install

_ACTION = """storm.action(
    storm.function(":implementation.star", "record_disposition"),
    name = "record_disposition",
    aliases = ["dispose_pull"],
    doc = "Record a disposition on a pull request.",
    args = {
        "pr": attr.int(mandatory = True, min = 1),
        "disposition": attr.string(
            mandatory = True, values = ["retain", "close", "refuse"], strip = True, max_len = 6,
        ),
        "notes": attr.string_list(mandatory = True, min_len = 1, max_len = 2),
        "metadata": attr.object(mandatory = True),
    },
)"""


def _action_harness(tmp_path: Path, *, rule_action: bool = True, legacy_ref: bool = False) -> Actions:
    (tmp_path / "implementation.star").write_text(
        """
load(":render.star", "render")

def idle(ctx):
    ctx.actions.done("ready")

def record_disposition(ctx, pr, disposition, notes, metadata):
    detail = render(notes, metadata)
    ctx.pulls.edit(pr = pr, body = detail, title = metadata.get("title"))
    choice = disposition.strip()
    if choice == "refuse":
        fail("the disposition was refused")
    if choice == "close":
        ctx.pulls.close(pr = pr, reason = detail)
"""
    )
    render = tmp_path / "render.star"
    render.write_text(
        """
def render(notes, metadata):
    return "Pinned %s: %s" % (metadata["issue"], " / ".join(notes))
"""
    )
    action_placement = "    actions = [disposition],\n" if rule_action else ""
    (tmp_path / "rules.star").write_text(
        f"disposition = {_ACTION}\n"
        "fixture = storm.rule(\n"
        '    name = "fixture", implementation = storm.function(":implementation.star", "idle"), attrs = {},\n'
        f"{action_placement})\n"
    )
    target_arguments = "" if rule_action else ", actions = [disposition]"
    stormfile = tmp_path / "Stormfile"
    stormfile.write_text(
        'load(":rules.star", "disposition", "fixture")\n'
        f'target = fixture(name = "review-tool"{target_arguments})\n'
        'storm.apply([storm.flowset(name = "action-fixture", flows = [target])])\n'
    )
    bundle = build_saved_fixture(stormfile)
    if legacy_ref:
        bundle = Bundle(manifest=deepcopy(bundle.manifest), layers=bundle.layers.copy())
        manifest = bundle.manifest
        [deployment] = bundle.iter_deployments()
        [target] = deployment.targets
        target["actions"]["record_disposition"]["implementation"] = ":implementation.star.record_disposition"
        manifest.pop("prelude")
        # Before preludes were stored, libraries used function-valued constructors.
        # Force the saved action implementation to load one such original library.
        label = ":implementation.star"
        source = bundle.layers[manifest["modules"][label]]
        legacy_library = ":legacy.star"
        legacy_source = """
def dispose_impl(ctx):
    pass

old_action = action(dispose_impl)
old_rule = flow_rule(dispose_impl, attrs = {}, actions = [old_action])
old_target = old_rule(name = "legacy")
"""
        source = f'load("{legacy_library}", "old_target")\n' + source
        bundle.layers.update({digest(source): source, digest(legacy_source): legacy_source})
        manifest["modules"].update({label: digest(source), legacy_library: digest(legacy_source)})
        manifest["layers"] = sorted(bundle.layers)
    # Load the persisted implementation and its dependency after the checkout has changed.
    (tmp_path / "implementation.star").unlink()
    render.write_text('def render(notes, metadata):\n    return "checkout copy"\n')
    instance = tmp_path / "instance"
    install(bundle, instance, environ={})
    return for_job(instance, "review-tool")


@pytest.mark.parametrize(
    ("rule_action", "legacy_ref"),
    [(True, False), (False, False), (True, True)],
    ids=["rule-action", "target-action", "legacy-reference"],
)
def test_saved_action_implementation_returns_ordered_host_effects(
    tmp_path: Path, rule_action: bool, legacy_ref: bool
) -> None:
    actions = _action_harness(tmp_path, rule_action=rule_action, legacy_ref=legacy_ref)
    name = actions.aliases["dispose_pull"]
    assert name == "record_disposition"
    assert actions.manifest[name]["doc"] == "Record a disposition on a pull request."
    payload = {
        "pr": 7,
        "disposition": "  close  ",
        "notes": ["check Δ", "second\nline"],
        "metadata": {"issue": "X-9"},
    }
    detail = "Pinned X-9: check Δ / second\nline"
    assert actions.effects(name, actions.check(name, payload)) == [
        ("pulls.edit", {"pr": 7, "body": detail}),
        ("pulls.close", {"pr": 7, "reason": detail}),
    ]


def test_action_harness_rejects_bad_arguments_and_discards_effects_after_failure(tmp_path: Path) -> None:
    actions = _action_harness(tmp_path)
    name = "record_disposition"
    payload = {"pr": 7, "disposition": "retain", "notes": ["checked"], "metadata": {"issue": "X-9", "title": "Title"}}
    with pytest.raises(ValueError, match="notes is not a valid string_list"):
        actions.check(name, {**payload, "notes": "checked"})
    with pytest.raises(ValueError, match="disposition is not a valid string"):
        actions.check(name, {**payload, "disposition": "unrecognized"})
    with pytest.raises(ValueError, match="the disposition was refused"):
        actions.effects(name, actions.check(name, {**payload, "disposition": "refuse"}))
    assert actions.effects(name, actions.check(name, payload)) == [
        ("pulls.edit", {"pr": 7, "body": "Pinned X-9: checked", "title": "Title"}),
    ]
