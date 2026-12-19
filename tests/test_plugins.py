"""The abstract catalog and the host authority boundary use the same plugin contracts."""

from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from firestorm.bundles.stormfile import BUILTINS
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
