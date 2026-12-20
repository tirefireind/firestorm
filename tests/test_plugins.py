"""The abstract catalog and the host authority boundary use the same plugin contracts."""

from importlib.resources import files
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from firestorm.bundles.personas import default_persona
from firestorm.bundles.stormfile import BUILTINS
from firestorm.plugins import agent
from firestorm.plugins.protocol import HostAccess, NativePlugin, PluginRegistry
from firestorm.plugins.registry import PLUGINS
from firestorm.plugins.saved import actor_paths, adapter, target_binding


@pytest.mark.parametrize(
    "grants, leased, filesystem, refusal",
    [
        (frozenset(), True, "host_workspace", "requires prepare_checkout"),
        (frozenset({"prepare_checkout"}), False, "host_workspace", "requires a live slot lease"),
        (frozenset({"prepare_checkout"}), True, "source_read_only", "filesystem sandbox"),
    ],
)
def test_checkout_refuses_before_touching_git(grants, leased, filesystem, refusal):
    checkout = Mock()
    access = HostAccess(grants, lambda kind: leased and kind == "slot", filesystem)
    effect = PLUGINS.effects["checkout_slot"]
    with pytest.raises(PermissionError, match=refusal):
        effect.run(access, checkout, 3, "object-id")
    checkout.prepare_slot.assert_not_called()


def test_checkout_dispatch_and_signature_share_the_same_registration():
    checkout = Mock()
    effect = PLUGINS.effects["checkout_slot"]
    signature = PLUGINS.signatures["checkout_slot"]
    assert signature.inputs == ("slot", "commit")
    assert signature.result == "workspace"
    assert PLUGINS.effect_plugins["checkout_slot"] == "git"
    access = HostAccess(frozenset({"prepare_checkout"}), lambda kind: kind == "slot", "host_workspace")
    assert effect.run(access, checkout, 3, "object-id") == checkout.prepare_slot.return_value
    checkout.prepare_slot.assert_called_once_with(3, "object-id")
    assert "checkout_slot" not in BUILTINS
    assert BUILTINS["checkout"](commit="object-id") == {"kind": "checkout", "commit": "object-id"}


def test_actor_start_requires_live_workspace_lease():
    launch = Mock()
    effect = PLUGINS.effects["spawn_actor"]
    denied = HostAccess(frozenset({"launch_session"}), lambda _kind: False)
    with pytest.raises(PermissionError, match="workspace lease"):
        effect.run(denied, SimpleNamespace(launch=launch), activation_id="run")
    launch.assert_not_called()


def test_registry_refuses_ambiguous_starlark_bindings():
    with pytest.raises(ValueError, match="duplicate plugin binding: fact"):
        PluginRegistry((NativePlugin("a", facts={"fact": str}), NativePlugin("b", facts={"fact": int})))


def test_saved_target_selection_does_not_rewrite_manifest():
    target = {"name": "reviews", "rule": "review_minion", "attr": {}}
    assert adapter(target) == "review"
    assert actor_paths(target) == {"critic": ["critic"]}
    assert target_binding(target).standing == ("forgejo_pulls",)
    assert "adapter" not in target and "roles" not in target
    assert adapter({**target, "roles": {}}) is None


@pytest.mark.parametrize(
    "role, prompt, model, budget",
    [
        ("critic", "critic", "gpt-6.2-sol", {"max_elapsed_seconds": 7200}),
        ("mender", "mender", "gpt-6.2-sol", {"max_elapsed_seconds": 21600}),
        ("implementer", "mender", "gpt-6.2-sol", {"max_elapsed_seconds": 21600}),
        ("supervisor", "prime", "gpt-6.3-astra", {}),
    ],
)
def test_packaged_actor_defaults_match_legacy_payload(role, prompt, model, budget):
    path = f"prompts/{prompt}.md.j2"
    assert default_persona(role) == (
        {
            "template": path,
            "provider": "openai",
            "model": model,
            "thinking": "high",
            "parameters": {},
            "budget": budget,
        },
        files("firestorm").joinpath("templates", path).read_text(),
    )


def test_packaged_actor_alias_and_prompt_override_do_not_change_policy():
    original, original_source = default_persona("mender")
    assert default_persona("implementer") == (original, original_source)
    assert agent.profile_for("mender").grants != agent.profile_for("implementer").grants

    path = "prompts/implementer.md.j2"
    overridden, source = default_persona("implementer", path)
    assert overridden == original | {"template": path}
    assert source == files("firestorm").joinpath("templates", path).read_text()
    overridden["budget"]["max_elapsed_seconds"] = 1
    overridden["parameters"]["temperature"] = 0.5
    assert default_persona("implementer") == default_persona("mender") == (original, original_source)


@pytest.mark.parametrize("role", ["watchdog", "search", "tank-reader", "worker"])
def test_packaged_actor_defaults_do_not_follow_profile_admission(role):
    with pytest.raises(ValueError, match="no packaged persona"):
        default_persona(role)


@pytest.mark.parametrize(
    "path, error",
    [("prompts/../critic.md.j2", "invalid persona template name"), ("prompts/not-installed.md.j2", "no packaged")],
)
def test_packaged_actor_prompt_override_is_confined_to_installed_prompts(path, error):
    with pytest.raises(ValueError, match=error):
        default_persona("critic", path)


@pytest.mark.parametrize(
    "role, change, error",
    [
        ("tank-reader", {}, "complete actor configuration"),
        ("critic", {"grants": []}, "complete actor configuration"),
        ("critic", {"parameters": {"max_prompt_chars": 10}}, "request parameters"),
        ("critic", {"budget": {"max_elapsed_seconds": True}}, "activation budget"),
        ("critic", {"template": "../critic.md.j2"}, "invalid persona template name"),
    ],
)
def test_invalid_installed_actor_config_is_rejected_even_with_an_override(monkeypatch, role, change, error):
    config, _ = default_persona("critic")
    monkeypatch.setitem(agent._HOST["fallback_actors"], role, config | change)
    with pytest.raises(ValueError, match=error):
        default_persona(role, "prompts/critic.md.j2")
