"""The abstract catalog and the host authority boundary use the same plugin contracts."""

from dataclasses import replace
from importlib.resources import files
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from firestorm import mailbox_policy
from firestorm.bundles.personas import default_actor_profile
from firestorm.bundles.stormfile import BUILTINS
from firestorm.plugins import agent
from firestorm.plugins.protocol import HostAccess, NativePlugin, PluginRegistry
from firestorm.plugins.registry import PLUGINS
from firestorm.plugins.saved import actor_paths, adapter, target_binding
from firestorm.store import Store
from firestorm.watch import commands
from firestorm.watch.config import AssignmentAllocation, AssignmentOccupancy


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


@pytest.mark.parametrize(
    "tokens, finisher_limit, usage, reserved",
    [(1, 1, 0, False), (2, 0, 1, False), (2, 2, 1, True)],
)
def test_installed_assignment_bucket_defaults_and_last_token(tokens, finisher_limit, usage, reserved):
    policy = agent.ASSIGNMENT_POLICY
    limits = policy.default_limits(tokens)
    assert list(limits.items()) == [("implementer", tokens), ("finisher", tokens), ("supervisor", 1)]
    limits["finisher"] = finisher_limit
    allocation = AssignmentAllocation(tokens, limits)
    counted = AssignmentOccupancy(dict.fromkeys(limits, 0) | {"implementer": usage})
    assert allocation.reserves_last_token(counted) is reserved
    assert bool(allocation.hold_reason(policy.task_bucket(), counted)) is reserved
    if finisher_limit:
        assert allocation.hold_reason(policy.task_bucket(has_pr=True), counted) is None


def test_installed_interactive_session_policy_keeps_saved_class_ids_and_separate_predicates():
    policy = agent.INTERACTIVE_SESSION_POLICY
    assert agent.interactive_head_session_class() == "implementer"
    assert policy.checkout_history_class == "implementer"
    assert policy.matches_close("implementer")
    assert policy.matches_repair_receiver("implementer")
    for other in ("supervisor", "mender", "", "IMPLEMENTER"):
        assert not policy.matches_close(other)
        assert not policy.matches_repair_receiver(other)

    distinct = agent.InteractiveSessionPolicy.load(
        {
            "head_class": "implementer",
            "close_class": "old-close",
            "repair_receiver_class": "old-repair",
            "checkout_history_class": "old-checkout",
        }
    )
    assert distinct.matches_close("old-close") and not distinct.matches_close("implementer")
    assert distinct.matches_repair_receiver("old-repair") and not distinct.matches_repair_receiver("old-close")
    assert distinct.checkout_history_class == "old-checkout"


def test_interactive_guards_keep_class_job_and_task_boundaries(monkeypatch):
    policy = replace(agent.INTERACTIVE_SESSION_POLICY, close_class="closing", repair_receiver_class="receiving")
    monkeypatch.setattr(commands, "INTERACTIVE_SESSION_POLICY", policy)
    monkeypatch.setattr("firestorm.store.INTERACTIVE_SESSION_POLICY", policy)

    session = SimpleNamespace(job_id="job", session_class="receiving", task_ref="goal:job")
    assert Store._pr_repair_receiver(session, "job")
    assert not Store._pr_repair_receiver(replace_session(session, job_id="other"), "job")
    assert not Store._pr_repair_receiver(replace_session(session, session_class="closing"), "job")
    assert not Store._pr_repair_receiver(replace_session(session, task_ref="goal:other"), "job")

    store = Mock()
    store.console_session.return_value = {"job_id": "job", "session_class": "closing", "status": "archived"}
    commands.close_implementer(store, "job", "session")
    for wrong in ({"job_id": "other"}, {"session_class": "receiving"}):
        store.console_session.return_value = {"job_id": "job", "session_class": "closing", "status": "archived"} | wrong
        with pytest.raises(ValueError, match="no such interactive conversation"):
            commands.close_implementer(store, "job", "session")


def replace_session(session, **changes):
    return SimpleNamespace(**(vars(session) | changes))


@pytest.mark.parametrize("interactive, expected", [(True, "mender"), (False, "custom")])
def test_mailbox_resolution_uses_selected_head_or_noninteractive_role(monkeypatch, tmp_path, interactive, expected):
    monkeypatch.setattr(
        agent, "INTERACTIVE_SESSION_POLICY", replace(agent.INTERACTIVE_SESSION_POLICY, head_class="mender")
    )
    config = SimpleNamespace(
        interactive=interactive,
        role="custom",
        forgejo_url="https://forge",
        repo="owner/repo",
        roles=[],
        minions=[],
        kind="other",
        clone_url="clone",
        trusted_ref="trunk",
        template=None,
    )
    monkeypatch.setattr(commands, "job_settings", lambda *args, **kwargs: config)
    monkeypatch.setattr(mailbox_policy, "standing_target_for_job", lambda *args, **kwargs: None)
    roles = {name: SimpleNamespace(mailbox={"name": name}) for name in ("mender", "custom")}
    monkeypatch.setattr(mailbox_policy, "job_binding", lambda *args, **kwargs: {"roles": roles})
    store = Mock()
    store.job.return_value = {"title": "title"}
    store.conversation_for_job.return_value = None
    assert mailbox_policy.resolve_policy(store, tmp_path, "job") == {"primary_role": expected, "name": expected}


@pytest.mark.parametrize("field", ["head_class", "close_class", "repair_receiver_class", "checkout_history_class"])
def test_installed_interactive_session_policy_refuses_invalid_class(field):
    installed = agent._load_host_policy()["interactive_sessions"]
    with pytest.raises(ValueError):
        agent.InteractiveSessionPolicy.load(installed | {field: ""})
    if field == "head_class":
        with pytest.raises(ValueError, match="admitted source class"):
            agent.InteractiveSessionPolicy.load(installed | {field: "watchdog"})


def test_installed_assignment_policy_refuses_an_unknown_last_token_beneficiary():
    installed = agent._load_host_policy()["assignment"]
    with pytest.raises(ValueError, match="invalid installed last-token reservation"):
        agent.AssignmentPolicy.load(installed | {"last_token": "not_an_assignment"})


@pytest.mark.parametrize("field, name", [("task_action", "spawn_tasks"), ("child_action", "spawn_child")])
def test_install_refuses_assignment_action_ids_not_recognized_by_the_queue(field, name):
    installed = agent._load_host_policy()["assignment"]
    with pytest.raises(ValueError, match="must match the command queue protocol"):
        agent.AssignmentPolicy.load(installed | {field: name})


@pytest.mark.parametrize("mode", ["rename", "swap"])
def test_install_refuses_bucket_keys_that_would_drop_or_misapply_saved_caps(mode):
    installed = agent._load_host_policy()["assignment"]
    buckets = installed["buckets"]
    if mode == "rename":
        buckets["pull_takeover"]["key"] = "finishers"
    else:
        fresh, takeover = buckets["new_task"], buckets["pull_takeover"]
        fresh["key"], takeover["key"] = takeover["key"], fresh["key"]
    with pytest.raises(ValueError, match="must match the saved allocation protocol in order"):
        agent.AssignmentPolicy.load(installed)


def test_audit_activation_refuses_a_runner_admitted_coordinator():
    installed = agent._load_host_policy()["efficacy_audit"]
    coordinator = installed["fallback_class"]
    assert coordinator in agent.admitted_session_classes("runner")
    assert agent.profile_for(coordinator).allows("supervise")
    with pytest.raises(ValueError, match="must match the saved audit binding class"):
        agent.AuditActivation(**(installed | {"session_class": coordinator}))


@pytest.mark.parametrize("invalid", ["not_runner", "cannot_report", "can_supervise"])
def test_audit_activation_refuses_an_incompatible_profile(monkeypatch, invalid):
    installed = agent._load_host_policy()["efficacy_audit"]
    session_class = installed["session_class"]
    profile = agent.profile_for(session_class)
    if invalid == "not_runner":
        profile = replace(profile, admission=profile.admission - {"runner"})
        refusal = "needs an admitted runner class"
    elif invalid == "cannot_report":
        profile = replace(profile, grants=profile.grants - {agent.AUDIT_REPORT_GRANT})
        refusal = "needs audit reporting without ordinary command authority"
    else:
        profile = replace(profile, grants=profile.grants | {"supervise"})
        refusal = "needs audit reporting without ordinary command authority"
    monkeypatch.setattr(agent, "PROFILES", agent.PROFILES | {session_class: profile})
    with pytest.raises(ValueError, match=refusal):
        agent.AuditActivation(**installed)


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
def test_packaged_actor_defaults_match_legacy_settings(role, prompt, model, budget):
    path = f"prompts/{prompt}.md.j2"
    profile = default_actor_profile(role)
    assert profile.config == {
        "template": path,
        "provider": "openai",
        "model": model,
        "thinking": "high",
        "parameters": {},
        "budget": budget,
    }
    # The repair prompt contract is rendered bytes and replay (bundle binding and ledger tests),
    # not the layout of its stored source. The standalone prompts here still ship unchanged.
    if prompt in {"critic", "prime"}:
        assert profile.template_source == files("firestorm").joinpath("templates", path).read_text()


def test_packaged_actor_alias_and_prompt_override_do_not_change_policy():
    original = default_actor_profile("mender")
    assert default_actor_profile("implementer") == original
    assert agent.profile_for("mender").grants != agent.profile_for("implementer").grants

    path = "prompts/implementer.md.j2"
    overridden = default_actor_profile("implementer", path)
    assert overridden.config == original.config | {"template": path}
    overridden.config["budget"]["max_elapsed_seconds"] = 1
    overridden.config["parameters"]["temperature"] = 0.5
    assert default_actor_profile("implementer") == default_actor_profile("mender") == original


@pytest.mark.parametrize("role", ["watchdog", "search", "tank-reader", "worker"])
def test_packaged_actor_defaults_do_not_follow_profile_admission(role):
    with pytest.raises(ValueError, match="no packaged persona"):
        default_actor_profile(role)


@pytest.mark.parametrize(
    "path, error",
    [("prompts/../critic.md.j2", "invalid persona template name"), ("prompts/not-installed.md.j2", "no packaged")],
)
def test_packaged_actor_prompt_override_is_confined_to_installed_prompts(path, error):
    with pytest.raises(ValueError, match=error):
        default_actor_profile("critic", path)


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
    config = default_actor_profile("critic").config
    monkeypatch.setitem(agent._HOST["fallback_actors"], role, config | change)
    with pytest.raises(ValueError, match=error):
        default_actor_profile(role, "prompts/critic.md.j2")
