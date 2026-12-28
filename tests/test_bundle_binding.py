"""A job runs as the instance's applied bundle declares it. A standing minion job is the target of its own
name; a prime storm is invoked from the bundle's prime template, named, titled and branching as itself,
with the minions it has attached. Its agents take their model, limits, prompt and mounts from the bundle,
and a revision of an actor bundle reaches the next agent it starts."""

from __future__ import annotations

import asyncio
import json
import shutil
import subprocess
from dataclasses import replace
from datetime import timedelta
from pathlib import Path
from types import SimpleNamespace

import jinja2
import pytest
from job_fixtures import ledger_graph, mend_graph, review_graph, source_call, supervisor_graph
from saved_fixture import build_saved_fixture, replay_saved_fixture
from test_supervise import WORKING, Rig, _chat_journal, _opened, _saved_chat
from watch_rig import NOW, TRUNK, pull, sha

from firestorm import scoreboard
from firestorm.bundles import editing, prompt_fragments, stormfile
from firestorm.bundles.actions import for_job
from firestorm.bundles.binding import (
    actor_launch_settings,
    applied_job_settings,
    resolve,
    standing_job_settings,
    standing_targets,
)
from firestorm.bundles.cli import main as bundle_main
from firestorm.bundles.continuation_replay import replay_review_continuation
from firestorm.bundles.editing import revise_actor
from firestorm.bundles.manifest import Bundle, BundleError, activate, build_stormfile, digest, install, read, write
from firestorm.bundles.mirror import mirror, mirror_text, self_graph
from firestorm.bundles.personas import default_actor_profile
from firestorm.bundles.replay import replay_bundle
from firestorm.driver.main import _register_applied_jobs, _source_jobs
from firestorm.events_view import EventFilters, read_events
from firestorm.mailbox_policy import resolve_policy
from firestorm.plugins import agent
from firestorm.plugins.forgejo import Forgejo, ForgejoError, ForgejoMergeNeedsUpdate
from firestorm.plugins.git import CheckoutError, GitRebase
from firestorm.plugins.midden import Span
from firestorm.store import Store
from firestorm.watch import commands, review_retention
from firestorm.watch.config import validate_source
from firestorm.watch.rebase import AutoRebaseResult, TaskCatchUp
from firestorm.watch.review_repair import ReviewRepairDelivery, ReviewRepairs
from firestorm.watch.service import WatchService
from firestorm.watch.supervise import Records
from firestorm.workflow import SavedGraph

FIXTURE = Path(__file__).parent / "fixtures" / "stormfile" / "contact_light"
SECRETS = {
    "FIRESTORM_AUTHOR_TOKEN": "a",
    "FIRESTORM_REVIEWER_TOKEN": "r",
    "FIRESTORM_MIDDEN_TOKEN": "m",
    "FIRESTORM_TEST_ACTOR_SECRET": "test-only",
}


@pytest.mark.parametrize("options", ["", "prewalk = False", "prewalk_actor = custom"])
def test_v2_panel_pins_prewalk_actor_and_prompt(tmp_path, options):
    (tmp_path / "custom.md.j2").write_text("Recon #{{ pr }} ({{ patch.to_sha }}) via {{ rules }}")
    stormfile = tmp_path / "Stormfile"
    stormfile.write_text(f"""
load("@firestorm//defs:review_panel.star", "review_panel")
repo = storm.repo(name = "cl", forge = "https://git.tirefireind.us", repo = "contact-light/source",
                  clone = "ssh://forgejo@git.tirefireind.us/contact-light/source.git")
identity = storm.identity(login = "claude", token = storm.env_secret("FIRESTORM_AUTHOR_TOKEN"))
custom = storm.actor(name = "orient", role = "critic", model = storm.model("openai/gpt-6-luna"),
                     template = storm.prompt("custom.md.j2"))
review = review_panel(name = "panel", repo = repo, identity = identity, version = 2, {options})
trigger = storm.trigger(target = review, source = source.forgejo_pulls(repo, identity),
                        on = [storm.timer(every = duration.minutes(5))])
storm.apply([storm.flowset(name = "reviews", flows = [review], triggers = [trigger])])
""")
    bundle = build_stormfile(stormfile)
    [target] = bundle.named_targets("panel")
    prewalk = target["attr"]["panel"]["fields"]["prewalk_actor"]
    if options == "prewalk = False":
        assert prewalk is None
        return
    settings = actor_launch_settings(prewalk, bundle.layers)
    if options == "":
        assert prewalk["name"] == "prewalk"
        assert settings.template_source.startswith("PREWALK RECONNAISSANCE ONLY")
        assert settings.model == "gpt-6.2-sol"
        assert settings.max_elapsed_seconds == 480
    else:
        assert prewalk["name"] == "orient"
        assert settings.template_source == (tmp_path / "custom.md.j2").read_text()
        assert settings.model == "gpt-6-luna"


def test_actor_launch_settings_preserve_runner_and_mailbox_values() -> None:
    actor = {
        "name": "example",
        "model": {
            "provider": "openai",
            "model": "model",
            "thinking": "high",
            "tier": "fast",
            "parameters": {"temperature": 0.5},
        },
        "template": {"path": "prompt.j2", "digest": "pin"},
        "budget": {"elapsed": {"seconds": 42}},
        "timeouts": {"default": {"seconds": 9}, "bash": 3.9, "ignored": {}},
        "env": {"TOKEN": "<SECRET:env:TOKEN>"},
        "accepts": [],
        "send_to": ["other"],
        "max_queue_depth": 4,
        "max_outbound_parked": 2,
    }
    settings = actor_launch_settings(actor, {"pin": "pinned prompt"}, inputs=("pr",), skills=(Path("skill"),))
    assert settings.template_source == "pinned prompt"
    assert settings.inputs == ("pr",) and settings.skills == (Path("skill"),)
    assert settings.mailbox == {
        "name": "example",
        "accepts": [],
        "send_to": ["other"],
        "max_queue_depth": 4,
        "max_outbound_parked": 2,
    }
    assert settings.runner_options({"extra": 1, "tool_timeouts": {"default": 99}}) == {
        "extra": 1,
        "provider": "openai",
        "model": "model",
        "thinking": "high",
        "tier": "fast",
        "parameters": {"temperature": 0.5},
        "template": "prompt.j2",
        "budget": {"max_elapsed_seconds": 42},
        "secret_env": {"TOKEN": "<SECRET:env:TOKEN>"},
        "tool_timeouts": {"default": 9, "bash": 3},
    }
    minimal = actor_launch_settings({"model": {"provider": "p", "model": "m"}, "template": {"path": "x"}}, {})
    assert minimal.template_source is None
    assert minimal.runner_options({"tier": "legacy", "secret_env": {"S": "ref"}, "tool_timeouts": {"bash": 7}}) == {
        "provider": "p",
        "model": "m",
        "thinking": "off",
        "parameters": {},
        "template": "x",
        "budget": {},
        "tier": "legacy",
        "secret_env": {"S": "ref"},
        "tool_timeouts": {"bash": 7},
    }
    assert minimal.runner_options()["tool_timeouts"] == {}


def test_applied_mailbox_policy_matches_standing_launch(tmp_path: Path) -> None:
    rig = Rig(tmp_path)
    rig.start()
    apply(tmp_path, tmp_path)
    stormfile = tmp_path / "stormfile" / "Stormfile"
    text = stormfile.read_text().replace(
        '    name = "prime",\n    role = "prime",',
        '    name = "prime",\n    accepts = [],\n    send_to = [],\n'
        '    max_queue_depth = 3,\n    max_outbound_parked = 2,\n    role = "prime",',
    )
    stormfile.write_text(text)
    install(build_stormfile(stormfile), tmp_path, environ=SECRETS, read_1password=lambda _: True)
    result = rig.tick(10)
    assert not result.get("fault"), result
    declaration = resolve_policy(rig.web, tmp_path, "sv-netauth")
    assert declaration == {
        "primary_role": "supervisor",
        "name": "prime",
        "accepts": [],
        "send_to": [],
        "max_queue_depth": 3,
        "max_outbound_parked": 2,
    }
    policy = rig.dispatch.watches.mailbox.policy("sv-netauth")
    assert policy["name"] == declaration["name"] and policy["primary_role"] == declaration["primary_role"]
    assert json.loads(policy["accepts"]) == declaration["accepts"]
    assert json.loads(policy["send_to"]) == declaration["send_to"]
    assert policy["max_queue_depth"] == 3 and policy["max_outbound_parked"] == 2


def test_interactive_mailbox_policy_matches_standing_launch(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    rig = Rig(tmp_path)
    apply(tmp_path, tmp_path)
    stormfile = tmp_path / "stormfile" / "Stormfile"
    text = (
        stormfile.read_text()
        .replace(
            '    name = "prime",\n    role = "prime",',
            '    name = "prime",\n    accepts = [],\n    max_queue_depth = 3,\n    role = "prime",',
        )
        .replace(
            '    name = "implementer",\n    role = "mender",',
            '    name = "implementer",\n    accepts = [],\n    max_queue_depth = 7,\n    role = "mender",',
        )
    )
    stormfile.write_text(text)
    install(build_stormfile(stormfile), tmp_path, environ=SECRETS, read_1password=lambda _: True)
    # Both production paths must follow the selector, not a hardcoded class.
    monkeypatch.setattr(
        agent, "INTERACTIVE_SESSION_POLICY", replace(agent.INTERACTIVE_SESSION_POLICY, head_class="mender")
    )
    made = commands.create_supervisor(
        rig.web,
        name="chat",
        title="Chat",
        goal="Work",
        project=rig.web.projects()[0],
        mode="implementer",
        instance_root=tmp_path,
        template="cl-prime",
    )
    job = made["job_id"]
    service = rig.make(job)
    result = rig.tick(10, service)
    assert not result.get("fault"), result
    declaration = resolve_policy(rig.web, tmp_path, job)
    assert declaration["primary_role"] == "mender"
    assert declaration["name"] == "implementer"
    assert declaration["max_queue_depth"] == 7
    policy = rig.dispatch.watches.mailbox.policy(job)
    assert policy["primary_role"] == declaration["primary_role"]
    assert policy["name"] == declaration["name"]
    assert policy["max_queue_depth"] == declaration["max_queue_depth"]
    assert json.loads(policy["accepts"]) == declaration["accepts"]


def test_saved_review_targets_keep_consumer_specific_match_rules(tmp_path: Path) -> None:
    label = "//:pin.star"
    source = """
def retain(facts):
    return {"action": "retain", "reason": "from the recorded layer"}

def verdict(facts):
    return {"action": "ignore"}
"""
    layer = digest(source)
    retain = {"kind": "function", "label": label, "name": "retain"}
    verdict = {**retain, "name": "verdict"}
    project = {"forge": "https://forge.test/", "repo": "owner/repo"}
    first = {"name": "review", "attr": {"repo": project | {"forge": "https://other.test"}, "review_retention": retain}}
    scoped = {"name": "review", "attr": {"repo": project, "on_verdict": verdict}}
    deployments = [{"name": "first", "flows": [first]}, {"name": "second", "flows": [scoped]}]

    def save(groups: list[dict]) -> Bundle:
        bundle = Bundle({"flowsets": groups, "modules": {label: layer}, "layers": [layer]}, {layer: source})
        write(bundle, tmp_path / "bundles" / bundle.manifest_id.removeprefix("sha256:"))
        return bundle

    saved = save(deployments)
    replacement = save([{"name": "first", "flows": [scoped]}])
    activate(tmp_path, "first", replacement.manifest_id, NOW.isoformat())

    retention = review_retention.load(tmp_path, saved.manifest_id, "review")
    assert retention.target == first  # Admission replay is first by name, not an active or scoped lookup.
    assert retention.definition == {"manifest_id": saved.manifest_id, "ref": retain, "layer": layer}
    assert retention.evaluate({}) == {"action": "retain", "reason": "from the recorded layer"}

    watch = SimpleNamespace(
        service=SimpleNamespace(instance_root=tmp_path),
        config=SimpleNamespace(forgejo_url="https://forge.test", repo="owner/repo"),
    )
    repairs = ReviewRepairs(watch)
    row = SimpleNamespace(watch_id="review", policy_revision=saved.manifest_id)
    assert repairs._recover_verdict(row, {}) == (
        {"action": "ignore"},
        {"revision": saved.manifest_id, "function": verdict},
    )
    ambiguous = save([*deployments, {"name": "third", "flows": [scoped]}])
    with pytest.raises(ValueError, match="cannot identify the original on_verdict policy"):
        repairs._recover_verdict(SimpleNamespace(watch_id="review", policy_revision=ambiguous.manifest_id), {})
    with pytest.raises(ValueError, match="Expected exactly one candidate review target review"):
        replay_review_continuation(tmp_path, "review", "unused", candidate=saved)


#: A library of the project's own actions, which its prime template declares beside every prime's.
OWN_ACTIONS = """
def retire_pull_impl(ctx, pr, reason):
    ctx.pulls.edit(pr = pr, body = "Retired: " + reason)
    ctx.pulls.close(pr = pr, reason = reason)

def open_working_branch_impl(ctx, branch):
    ctx.branches.create(branch = branch)

OWN = [
    storm.action(storm.function(":actions.star", "retire_pull_impl"), name = "retire_pull", doc = "Close a pull request with a note saying why.",
           args = {"pr": attr.int(mandatory = True, min = 1, doc = "the pull request"),
                   "reason": attr.string(mandatory = True, max_len = 80, doc = "why it is retired")}),
    storm.action(storm.function(":actions.star", "open_working_branch_impl"), name = "open_working_branch", doc = "Cut the storm's working branch.",
           args = {"branch": attr.string(mandatory = True, doc = "the branch")}),
]
"""
PRIME_MOUNTS = "    mounts = [BOOK, CHIT],\n    allocation"


def applied_job(web: Store, instance: Path, job_id: str) -> str:
    """Register the applied standing targets as the dispatcher does; `job_id` must be one of them."""
    _register_applied_jobs(web, instance)
    assert web.job(job_id), f"{job_id} is not an applied standing target"
    return job_id


def apply(
    instance: Path,
    tmp_path: Path,
    implementer: str | None = None,
    actions: str | None = None,
    skills: str | None = None,
    review_settings: str = "",
    panel: bool = False,
    task_merge: str | None = None,
    mend_merge: str | None = None,
    landing_source: str | None = None,
    finisher: str | None = None,
    task_strategy: str | None = None,
    planner: str | None = None,
) -> None:
    """The Contact Light bundle applied to `instance`; with `implementer`, its tasks' prompt is the project's own;
    with `actions`, a library whose OWN actions its prime template declares."""
    project = tmp_path / "stormfile"
    shutil.copytree(FIXTURE, project, copy_function=shutil.copyfile, dirs_exist_ok=True)
    stormfile = project / "Stormfile"
    stormfile.write_text(
        stormfile.read_text().replace(
            'storm.onepassword("op://vault/item/field")',
            'storm.env_secret("FIRESTORM_TEST_ACTOR_SECRET")',
        )
    )
    if landing_source is not None:
        (project / "_landing.star").write_text(landing_source)
        review_settings += '\n    decisions = {"landing": storm.machine_ref(":_landing.star", "ktf_landing")},'
    if task_merge is not None:
        text = stormfile.read_text().replace('merge = "auto",', f'merge = "{task_merge}",')
        stormfile.write_text(text)
    if mend_merge is not None:
        text = stormfile.read_text().replace('merge = "director",', f'merge = "{mend_merge}",')
        stormfile.write_text(text)
    if review_settings:
        text = stormfile.read_text().replace('    name = "cl-review",', '    name = "cl-review",\n' + review_settings)
        stormfile.write_text(text)
    if panel:
        text = stormfile.read_text().replace("cl_review = review_minion(", "cl_review = review_panel(").replace(
            "    critic = critic_bundle,", '    lenses = [review_lens("logic", "Check logic", critic_bundle)],',
        )
        stormfile.write_text('load("//projects/firestorm/defs:review_panel.star", "review_panel", "review_lens")\n' + text)
    if implementer is not None:
        (project / "prompts").mkdir(exist_ok=True)
        (project / "prompts" / "implementer.md.j2").write_text(implementer)
    task_decl = 'cl_task_minion = mend_minion(\n    name = "cl-tasks",'
    if finisher is not None:
        (project / "prompts" / "finisher.md.j2").write_text(finisher)
        finisher_decl = """
finisher = storm.actor(
    name = "finisher",
    role = "mender",
    model = storm.model("openai/gpt-6.1-terra", thinking = "high", tier = "workhorse"),
    template = storm.prompt("prompts/finisher.md.j2"),
    skills = [storm.skill(REPO, "docs/finish.md")],
)
"""
        stormfile.write_text(
            stormfile.read_text().replace(task_decl, finisher_decl + task_decl + "\n    finisher = finisher,")
        )
    if task_strategy is not None:
        stormfile.write_text(stormfile.read_text().replace(task_decl, task_decl + f'\n    strategy = "{task_strategy}",'))
    if planner is not None:
        (project / "prompts" / "planner.md.j2").write_text(planner)
        planner_decl = """
planner = storm.actor(
    name = "planner",
    role = "mender",
    model = storm.model("openai/gpt-6-luna"),
    template = storm.prompt("prompts/planner.md.j2"),
)
"""
        stormfile.write_text(
            stormfile.read_text().replace(task_decl, planner_decl + task_decl + "\n    planner = planner,")
        )
    if skills is not None:
        stormfile = project / "Stormfile"
        template = '    template = PromptRef("prompts/implementer.md.j2"),'
        assert stormfile.read_text().count(template) == 1
        stormfile.write_text(stormfile.read_text().replace(template, f"{template}\n    skills = {skills},"))
    if actions is not None:
        (project / "actions.star").write_text(actions)
        text = (project / "Stormfile").read_text()
        assert text.count(PRIME_MOUNTS) == 1
        text = text.replace(PRIME_MOUNTS, "    mounts = [BOOK, CHIT],\n    actions = OWN,\n    allocation")
        (project / "Stormfile").write_text('load(":actions.star", "OWN")\n' + text)
    historical = actions is not None or landing_source is not None or "storm.function(" in review_settings
    install(
        (build_saved_fixture if historical else build_stormfile)(project / "Stormfile"),
        instance,
        environ=SECRETS,
        read_1password=lambda _: True,
    )


def test_saved_admission_matches_direct_through_applied_overlays(tmp_path: Path) -> None:
    # Use the installed standing targets and invocation template, not fabricated configurations.
    apply(tmp_path, tmp_path)
    installed = standing_targets(tmp_path)
    common = {
        "forge": "https://git.tirefireind.us",
        "repo": "contact-light/source",
        "clone": "ssh://saved/clone.git",
        "login": "saved-user",
        "credential": "env:SAVED_TOKEN",
        "enabled": False,
        "runner_secrets": {"mender": {"RUNNER_KEY": "saved-secret"}},
    }
    repairs = {
        **common,
        "role": "mender",
        "repair": {"branch_prefix": "saved/repair-"},
        "scope": {"labels": ["saved-*"], "only_spans": [7]},
        "retry": {"attempts": 5, "nudges": 0},
    }
    review = {
        **common,
        "role": "critic",
        "runner_secrets": {"critic": {"RUNNER_KEY": "saved-secret"}},
        "scope": {"only_pulls": [17], "exclude_labels": ["saved-exclude"]},
        "retry": {"attempts": 5, "nudges": 0},
    }
    for job, kind, options, graph in (
        ("cl-review", "forgejo_pull_requests", review, review_graph),
        (
            "cl-mend",
            "midden_flake_spans",
            {**repairs, "midden": "https://saved", "midden_credential": "env:SAVED_MIDDEN"},
            mend_graph,
        ),
        ("cl-isolated", "sinbin_ledger", {**repairs, "ledger": "saved/tests.sinbin"}, ledger_graph),
    ):
        text = graph(source_call("src", kind, "Source", options))
        workflow = SavedGraph()
        workflow.load(source=text)
        saved = workflow.sources["src"]
        direct = validate_source("src", kind, options)
        assert saved["options"] == options
        assert saved["settings"] == direct
        applied, _ = installed[job]
        merged = standing_job_settings(installed[job], saved)
        assert merged == standing_job_settings(installed[job], {"kind": kind, "options": options})
        assert (merged.forgejo_url, merged.clone_url, merged.credential) == (
            applied.forgejo_url,
            applied.clone_url,
            applied.credential,
        )
        assert merged.credential != direct.credential
        assert (merged.enabled, merged.max_nudges, merged.runner_secrets) == (False, 0, direct.runner_secrets)
        assert merged.slots == applied.slots
        assert merged.policy.max_attempts == 5
        if kind == "forgejo_pull_requests":
            assert merged.policy.only_pulls == (17,)
            assert merged.policy.exclude_labels == (*applied.policy.exclude_labels, "saved-exclude")
            assert merged.policy.hold_labels == applied.policy.hold_labels
        else:
            assert merged.policy.branch_prefix == applied.policy.branch_prefix != direct.policy.branch_prefix
            assert (merged.policy.labels, merged.policy.only_spans) == (("saved-*",), (7,))
            assert (merged.midden_url, merged.ledger_path) == (applied.midden_url, applied.ledger_path)
        assert standing_job_settings(installed[job], {"kind": "different", "options": {}}) == applied

    digest = "ab" * 32
    attachment = {"id": f"{digest}.png", "name": "screen.png", "mime_type": "image/png", "size": 9, "sha256": digest}
    for minions in (["mend", "rebase"], ["mend"]):
        options = {
            **common,
            "role": "supervisor",
            "goal": "Saved goal",
            "slots": 2,
            "minions": minions,
            "repair": {"branch_prefix": "saved/repair-"},
            "allocation": {"tokens": 2, "implementer": 1, "finisher": 1, "supervisor": 1},
            "attachments": [attachment],
            "template": "cl-prime",
        }
        text = supervisor_graph("sv-admit", options)
        workflow = SavedGraph()
        workflow.load(source=text)
        saved = workflow.sources["goal"]
        direct = validate_source("goal", "supervisor", options)
        assert saved["options"] == options
        assert saved["settings"] == direct
        from_saved = applied_job_settings(tmp_path, replace(saved["settings"], id="sv-admit"))
        from_direct = applied_job_settings(tmp_path, replace(direct, id="sv-admit"))
        assert from_saved == from_direct
        assert from_saved.policy.branch_prefix == "arrdem/sv-admit-"
        assert from_saved.slots == 6
        assert from_saved.allocation.tokens == 16 != direct.allocation.tokens
        assert from_saved.allocation.limits == {"implementer": 8, "finisher": 8, "supervisor": 1}
        assert from_saved.minions == tuple(minions)
        assert from_saved.attachments == direct.attachments == (attachment,)
        assert (from_saved.rebase is not None) == ("rebase" in minions)
        assert from_saved.credential == direct.credential == "env:SAVED_TOKEN"


def _repair_prompt_inputs(mode: str, *, populated: bool) -> dict:
    head, base, fork = "a" * 40, "b" * 40, "c" * 40
    return {
        "repo": "o/r",
        "span": 17,
        "label": "//pkg:test",
        "branch": "bot/repair-17",
        "trusted_ref": "trunk",
        "trusted_sha": base,
        "judged_sha": fork,
        "open_sha": fork,
        "opened_at": "2026-12-18T09:00:00+00:00",
        "opened_by": "ci",
        "reason": "CI failure",
        "absorbed": None,
        "signal": None,
        "midden_url": "https://midden/commits/17",
        "ledger_path": "tools/tests.sinbin",
        "item_url": "https://forge/o/r/src/branch/trunk/tools/tests.sinbin",
        "goal": "Keep CI green.",
        "brief": "Repair this test.",
        "wip": "",
        "attempts": [
            {"kind": "attempt", "attempt": 1, "state": "failed", "pr": None, "detail": "Checkout failed"},
            {"kind": "attempt", "attempt": 2, "state": "reported", "pr": 27, "detail": "Opened PR"},
        ]
        if populated
        else [],
        "skill": ".claude/skills/test-repair/SKILL.md",
        "login": "bot",
        "author_name": "Bot",
        "author_email": "bot@example.org",
        "push_url": "https://forge/o/r.git",
        "hold_label": "wip",
        "branch_sha": None,
        "resumed": mode == "resume",
        "follow_up": None
        if mode == "initial"
        else {
            "pr": 27,
            "url": "https://forge/o/r/pulls/27",
            "title": "Repair //pkg:test",
            "head_sha": head,
            "base_sha": base,
            "merge_base": fork,
            "needs": ["brief", "conflict", "changes_requested", "ci_failing"] if populated else ["conflict"],
            "rebase": {"detail": "One file conflicted."} if populated else None,
            "ci_state": "failure" if populated else "pending",
            "ci_contexts": [{"context": "ci/test", "status": "failure"}] if populated else [],
            "reviews": [
                {"user": "first", "state": "COMMENT", "commit_id": fork, "at_head": False, "body": "Earlier note."},
                {
                    "user": "second",
                    "state": "REQUEST_CHANGES",
                    "commit_id": head,
                    "at_head": True,
                    "body": "First line.\nSecond line.",
                },
            ]
            if populated
            else [],
            **({"visible_hold": True} if populated else {}),
        },
    }


def test_repair_prompt_bytes_on_current_and_pre_fragment_pins(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    # Exact stock actor layers from 490ce10b4, before they imported the shared fragment.
    baseline = FIXTURE.parent / "repair_prompt_baseline"
    shells = {name: (baseline / f"{name}.md.j2").read_text() for name in ("implementer", "isolated", "mender")}
    jinja = jinja2.Environment(undefined=jinja2.StrictUndefined, autoescape=False)
    historical = {name: jinja.from_string(source) for name, source in shells.items()}
    snapshots = {
        name: jinja.from_string(default_actor_profile("mender", f"prompts/{name}.md.j2").template_source)
        for name in shells
    }
    cases = [
        ("initial", False),
        ("resume", False),
        ("resume", True),
        ("takeover", False),
        ("takeover", True),
    ]

    rig = Rig(tmp_path)
    project = tmp_path / "stormfile"
    shutil.copytree(FIXTURE, project)
    stormfile_path = project / "Stormfile"
    current = build_stormfile(stormfile_path)
    shutil.copytree(baseline, project / "prompts")
    old = build_stormfile(stormfile_path)
    key = old.manifest["prompt_fragments"].pop("repair_follow_up")
    old.manifest["layers"].remove(key)
    del old.layers[key]

    # A host upgrade must not supply the shared macro text to either pin at render time.
    installed = prompt_fragments.packaged_fragments()
    monkeypatch.setattr(
        prompt_fragments,
        "packaged_fragments",
        lambda: {**installed, "repair_follow_up": "Unexpected installed fragment."},
    )
    for bundle in (old, current):
        install(bundle, tmp_path, environ=SECRETS, read_1password=lambda _: True)
        _register_applied_jobs(rig.web, tmp_path)
        for job, name in (("sv-netauth", "implementer"), ("cl-isolated", "isolated"), ("cl-mend", "mender")):
            watch = rig.make(job)
            watch.environ.update(SECRETS)
            watch.midden = lambda *_: None  # Binding only; no source observations are read.
            assert watch.refresh(NOW) is None
            bound = watch.bound
            assert bound.manifest_id == bundle.manifest_id
            if bundle is old:
                assert bound.template_sources["mender"] == shells[name]
            for mode, populated in cases:
                context = _repair_prompt_inputs(mode, populated=populated)
                expected = historical[name].render(**context)
                assert bound.render_prompt("mender", context) == expected, (name, mode, populated, bundle.manifest_id)
                if bundle is current:
                    assert snapshots[name].render(**context) == expected, (name, mode, populated)


def test_a_prime_storm_is_the_template_invoked_as_itself(tmp_path: Path) -> None:
    instance = tmp_path / "instance"
    apply(instance, tmp_path)
    repo = ("https://git.tirefireind.us", "contact-light/source")
    # Without an explicit matching repository, invoke=True must NOT wildcard-match another repo's bundle.
    assert mirror(instance, "sv-no-sim-godot", invoke=True) is None
    assert mirror(instance, "sv-no-sim-godot", repository=("https://git.tirefireind.us", "other/repo"), invoke=True) is None
    seen = mirror(instance, "sv-no-sim-godot", title="No simulation in Godot", minions=("mend", "rebase"), repository=repo, invoke=True)
    assert seen["ascii"].startswith("prime sv-no-sim-godot (from cl-prime): No simulation in Godot")
    [tasks, review, rebase] = seen["contracts"]
    assert "It owns the branches arrdem/sv-no-sim-godot-<item>-<slug>." in tasks
    assert rebase.startswith("cl-rebase (rebase_minion)")
    # Another storm from the same template is itself, and a storm without the rebase minion does not reach it.
    other = mirror(instance, "sv-procgen", title="Procgen content", minions=("mend",), repository=repo, invoke=True)
    assert other["ascii"].startswith("prime sv-procgen (from cl-prime): Procgen content")
    assert [line.split(" ")[0] for line in other["contracts"]] == ["cl-tasks", "cl-review"]
    assert "arrdem/sv-procgen-<item>-<slug>" in other["contracts"][0]
    # An omitted selection retains template references; an empty one keeps only the review watch.
    omitted = mirror(instance, "sv-default", repository=repo, invoke=True)
    bare = mirror(instance, "sv-bare", minions=(), repository=repo, invoke=True)
    assert [line.split(" ")[0] for line in omitted["contracts"]] == ["cl-tasks", "cl-review", "cl-rebase"]
    assert [line.split(" ")[0] for line in bare["contracts"]] == ["cl-review"]
    # A standing minion is its own target; a job no bundle declares has none.
    assert self_graph(instance, "cl-review")["rule"] == "review_minion"
    assert mirror(instance, "cl-review") is None and self_graph(instance, "cl-elsewhere") is None


INTEGRATION = "arrdem/firestorm-review"
PROJECT = "contact-light/source"


def _merge_watch(
    tmp_path: Path, *, dry_run: bool = False, auto_rebase: bool = False, panel: bool = False,
    task_merge: str | None = None, mend_merge: str | None = None, landing_source: str | None = None,
) -> tuple[Rig, WatchService]:
    rig = Rig(tmp_path)
    rebase = f'\n    auto_rebase_bases = ["{INTEGRATION}"],' if auto_rebase else ""
    apply(
        tmp_path,
        tmp_path,
        review_settings=f'    auto_merge_bases = ["{INTEGRATION}"],\n    dry_run = {dry_run},' + rebase,
        panel=panel,
        task_merge=task_merge,
        mend_merge=mend_merge,
        landing_source=landing_source,
    )
    if panel:
        rig.checkout.patch = lambda old, new: {"from_sha": old, "to_sha": new, "files": [], "text": ""}
    _register_applied_jobs(rig.web, tmp_path)
    rig.forgejo.login = "claude-reviewer"
    watch = rig.make("cl-review")
    watch.environ.update(SECRETS)
    return rig, watch


@pytest.mark.parametrize("status,expected", [("failure", True), ("pending", False), ("success", False)])
def test_prime_replays_only_approved_failed_topics_even_after_no_change(
    tmp_path: Path, monkeypatch, status: str, expected: bool,
) -> None:
    rig = Rig(tmp_path)
    apply(tmp_path, tmp_path)
    path = tmp_path / "stormfile" / "Stormfile"
    path.write_text(path.read_text().replace(
        "cl_prime = prime(", 'cl_prime = prime(catch_up_jobs = ["sv-netauth", "sv-new"],',
    ))
    install(build_stormfile(path), tmp_path, environ=SECRETS, read_1password=lambda _: True)
    _register_applied_jobs(rig.web, tmp_path)
    made = commands.create_supervisor(
        rig.web, name="new", title="New", goal="Catch up", project=rig.web.projects()[0], instance_root=tmp_path,
    )
    assert commands.job_settings(rig.web, made["job_id"], instance_root=tmp_path).rebase is not None
    job = rig.service.job_id
    assert commands.job_settings(rig.web, job, instance_root=tmp_path).rebase is None
    commands.attach_minion(rig.web, job, "rebase", note="Enable task catch-up", instance_root=tmp_path)
    rig.start()
    pr = _merge_pull(
        31, author="claude", head_ref="arrdem/sv-netauth-1-task", base_ref="trunk",
        base_sha="b" * 40, merge_base="a" * 40,
    )
    records = rig.service.work.records
    records.add_task(job, title="Task", brief="Test", base="trunk", now=NOW, pr=pr.number)
    records.close_task(job, 1, "no_change", "CI failed on the old base", NOW)
    rig.web.register_pr_ownership(rig.service.config.repo_key, pr, job)
    rig.forgejo.pulls[pr.number] = pr
    rig.forgejo.ci_states[pr.head_sha] = status
    attempts = []
    monkeypatch.setattr(TaskCatchUp, "_run", lambda self, p, *_: attempts.append(p) or AutoRebaseResult("noop", "test"))
    assert not rig.tick(1).get("fault")
    assert not attempts  # no approval
    rig.forgejo.review(pr.number, "claude-reviewer", "APPROVED", pr.head_sha)
    assert not rig.tick(2).get("fault")
    assert attempts == ([pr] if expected else [])
    assert not rig.forgejo.merged


@pytest.mark.parametrize(
    "case",
    [
        "granted",
        "ungranted",
        "custom_export",
        "pin_veto",
        "ci_changed",
        "late_ci",
        "late_review",
        "late_hold",
        "protected",
        "lease_lost",
        "phased_granted",
        "phased_late_ci",
        "phased_late_hold",
        "phased_late_draft",
        "phased_selector_veto",
        "final_pull_unavailable",
        "phased_final_pull_unavailable",
        "final_pull_forbidden",
        "phased_review_unavailable",
        "review_forbidden",
        "ci_unavailable",
        "base_ref_unavailable",
        "hold_lookup_unavailable",
        "phased_hold_lookup_unavailable",
        "hold_write_unavailable",
        "phased_hold_write_unavailable",
        "ambiguous_push",
        "phased_ambiguous_push",
        "cleanup_unavailable",
        "phased_cleanup_unavailable",
        "phased_deferred_cleanup_unavailable",
    ],
)
def test_supervisor_replays_topics_with_applied_catch_up_pin(tmp_path: Path, monkeypatch, case: str) -> None:
    phased = case.startswith("phased_")
    case = case.removeprefix("phased_")
    rig = Rig(tmp_path)
    apply(tmp_path, tmp_path)
    path = tmp_path / "stormfile" / "Stormfile"
    grants = "[]" if case == "ungranted" else '["sv-netauth"]'
    export = "catch_up_v2" if phased else "retry_red_topic" if case == "custom_export" else "catch_up"
    override = "" if phased else f'decisions = {{"catch_up": storm.machine_ref(":_pinned_catch_up.star", "{export}")}},'
    path.write_text(
        path.read_text().replace("cl_prime = prime(", f"cl_prime = prime(catch_up_jobs = {grants}, {override}")
    )
    # Use the stock graph for phased cases, a saved custom machine for legacy cases.
    pin = path.parent / "_pinned_catch_up.star"
    source = '''\
"""Refresh a reviewed topic when newer trusted code may fix its failing checks."""

Topic = storm.record(
    job = "", pr = 0, head_sha = "", base_sha = "", merge_base = "",
    head_ref = "", base_ref = "", approved = False, ci = "",
)

def assess(topic):
    if not topic.approved:
        return step.wait(turn = "reviewer", reason = "Waiting for approval at the topic head")
    if topic.ci not in ["failure", "error"]:
        return step.done(turn = "director", reason = "Keep green or pending heads unchanged")
    return step.classical(turn = "author", action = "rebase", reason = "Retry failing checks on the newer base")

catch_up = storm.machine(name = "catch_up", entry = assess, args = [Topic], decision = True)
'''
    if phased:
        source = (stormfile.DEFS / "catch_up.star").read_text()
    elif case == "custom_export":
        source = source.replace("catch_up", export)
    if case == "pin_veto":
        source = source.replace('action = "rebase"', 'action = "follow"')
    if not phased:
        pin.write_text(source)
    install((build_stormfile if phased else build_saved_fixture)(path), tmp_path, environ=SECRETS, read_1password=lambda _: True)
    if not phased:
        pin.unlink()
    _register_applied_jobs(rig.web, tmp_path)
    job = rig.service.job_id
    commands.attach_minion(rig.web, job, "rebase", note="Enable safe topic rewrites", instance_root=tmp_path)
    # A fresh supervisor uses the existing instance and applied bytes; no bundle is rebuilt on startup.
    rig.service = rig.make(job)
    rig.start()
    if case in {"custom_export", "late_review", "selector_veto"}:
        # Both protocols see the same exact-head approval. Only v2 uses the selector.
        rig.service.bound = replace(rig.service.bound, review_verdicts=lambda *_: {})

    repo = tmp_path / "remote"
    repo.mkdir()

    def git(*args):
        return subprocess.run(
            ["git", "-C", str(repo), "-c", "user.name=Writer", "-c", "user.email=writer@example.test", *args],
            check=True, capture_output=True, text=True,
        ).stdout.strip()

    topic = "arrdem/sv-netauth-1-task"
    git("init", "--initial-branch=trunk")
    git("commit", "--allow-empty", "-m", "Common ancestor")
    fork = git("rev-parse", "HEAD")
    git("switch", "-c", topic)
    (repo / "topic").write_text("feature\n")
    git("add", "topic")
    git("commit", "-m", "Topic change")
    head = git("rev-parse", "HEAD")
    git("switch", "trunk")
    git("commit", "--allow-empty", "-m", "Trusted base advance")
    base = git("rev-parse", "HEAD")
    pr = _merge_pull(31, author="claude", head_ref=topic, head_sha=head, base_ref="trunk", base_sha=base, merge_base=fork)
    records = rig.service.work.records
    records.add_task(job, title="Task", brief="Test", base="trunk", now=NOW, pr=pr.number)
    records.close_task(job, 1, "no_change", "CI failed on the old base", NOW)
    rig.web.register_pr_ownership(rig.service.config.repo_key, pr, job)
    rig.forgejo.pulls[pr.number] = pr
    rig.forgejo.ci_states[pr.head_sha] = "failure"
    rig.forgejo.review(pr.number, "claude-reviewer", "APPROVED", pr.head_sha)
    rig.checkout.repo = repo / ".git"
    rig.forgejo.branch_head = lambda name: git("rev-parse", f"refs/heads/{name}")
    run = GitRebase.run
    pushed = []
    first_sweep = True
    human_hold = "do not merge"
    catch_up_hold = "firestorm:catch-up"
    ci = rig.forgejo.ci
    read_pull = rig.forgejo.pull
    reviews = rig.forgejo.reviews
    branch_head = rig.forgejo.branch_head
    add_label = rig.forgejo.add_label
    injected = False
    held_reads = 0
    fetches = 0
    retryable_reads = {
        "final_pull_unavailable", "review_unavailable", "ci_unavailable", "base_ref_unavailable", "hold_lookup_unavailable",
    }
    label_calls = []
    no_second_attempt = {
        "ambiguous_push", "final_pull_forbidden", "review_forbidden", "hold_write_unavailable",
        "deferred_cleanup_unavailable",
    }
    terminal = no_second_attempt | {"protected", "lease_lost"}

    publication_step = ("publication", "publish" if phased else "rebase")

    def under_hold():
        return catch_up_hold in rig.forgejo.pulls[pr.number].labels

    def read_ci(revision):
        nonlocal injected
        if not injected and revision == head and under_hold():
            injected = True
            assert decisions[-1] == publication_step
            if case == "late_hold":
                add_label(pr.number, human_hold)
            elif case == "late_draft":
                rig.forgejo.pulls[pr.number] = replace(read_pull(pr.number), draft=True)
            elif case == "late_ci":
                rig.forgejo.ci_states[head] = "pending"
            else:
                raise ForgejoError("Cannot read CI", status=503)
        return ci(revision)

    def pull_at_fence(number):
        nonlocal injected, held_reads
        live = read_pull(number)
        if number == pr.number and under_hold():
            held_reads += 1
            if held_reads == 2 and first_sweep:
                assert decisions[-1] == publication_step and not pushed
                injected = True
                status = 403 if case == "final_pull_forbidden" else 503
                raise ForgejoError("Cannot read the pull at the final fence", status=status)
        return live

    def read_reviews(number):
        nonlocal injected
        if number == pr.number and under_hold() and first_sweep and not injected:
            injected = True
            assert decisions[-1] == publication_step and not pushed
            if case == "late_review":
                rig.forgejo.review(number, "claude-reviewer", "REQUEST_CHANGES", head)
            else:
                raise ForgejoError("Cannot read reviews", status=403 if case == "review_forbidden" else 503)
        return reviews(number)

    def read_branch(name):
        nonlocal injected
        if name == "trunk" and under_hold() and first_sweep:
            injected = True
            raise ForgejoError("Cannot read the base ref", status=503)
        return branch_head(name)

    uncertain_release = case in {"cleanup_unavailable", "deferred_cleanup_unavailable"}
    if case in {"hold_lookup_unavailable", "hold_write_unavailable"} or uncertain_release:
        # Exercise the production label adapter while the rest of the rig uses the local Git repository.
        label_id = rig.forgejo.label_id(catch_up_hold)
        label_api = Forgejo("https://forge.invalid", "test/repo", "test")
        issue_labels = f"/repos/test/repo/issues/{pr.number}/labels"

        def label_request(method, path, *, query=None, body=None):
            nonlocal injected
            label_calls.append(method)
            if method == "GET":
                assert path == "/repos/test/repo/labels"
                assert query == {"limit": 50, "page": 1}
                if case == "hold_lookup_unavailable" and first_sweep:
                    assert decisions[-1] == publication_step and not under_hold() and not pushed
                    injected = True
                    raise ForgejoError("Cannot resolve the catch-up label", status=503)
                return [{"name": catch_up_hold, "id": label_id}]
            if method == "POST":
                assert path == issue_labels and body == {"labels": [label_id]}
                live = read_pull(pr.number)
                rig.forgejo.pulls[pr.number] = replace(live, labels=(catch_up_hold,))
                if case == "hold_write_unavailable":
                    injected = True
                    raise ForgejoError("Hold acquisition was not acknowledged", status=503)
                return None
            assert method == "DELETE" and path == f"{issue_labels}/{label_id}"
            if uncertain_release:
                assert bool(pushed) == (case == "cleanup_unavailable")
                injected = True
                raise ForgejoError("Hold release was not acknowledged", status=503)
            live = read_pull(pr.number)
            rig.forgejo.pulls[pr.number] = replace(live, labels=())
            return None

        monkeypatch.setattr(label_api, "_call", label_request)
        monkeypatch.setattr(rig.forgejo, "label_id", label_api.label_id)
        monkeypatch.setattr(rig.forgejo, "add_label", label_api.add_label)
        monkeypatch.setattr(rig.forgejo, "remove_label", label_api.remove_label)

    if case in ("late_hold", "late_draft", "late_ci", "ci_unavailable", "deferred_cleanup_unavailable"):
        monkeypatch.setattr(rig.forgejo, "ci", read_ci)
    if case in ("final_pull_unavailable", "final_pull_forbidden"):
        monkeypatch.setattr(rig.forgejo, "pull", pull_at_fence)
    if case in ("review_unavailable", "review_forbidden", "late_review"):
        monkeypatch.setattr(rig.forgejo, "reviews", read_reviews)
    if case == "base_ref_unavailable":
        monkeypatch.setattr(rig.forgejo, "branch_head", read_branch)

    def writable_branch_head(name):
        if case == "protected" and under_hold():
            return None
        return rig.forgejo.branch_head(name)

    rig.forgejo.writable_branch_head = writable_branch_head

    def local_transport(self, *args, **kwargs):
        nonlocal fetches
        if args[0] == "fetch":
            fetches += 1
        if args[0] == "push":
            pushed.append(args)
            if case == "ambiguous_push":
                raise CheckoutError("Git push acknowledgement was lost")
            if case == "lease_lost":
                git("update-ref", f"refs/heads/{topic}", fork, head)
        if args[0] == "merge-tree" and case == "ci_changed" and first_sweep:
            rig.forgejo.ci_states[head] = "pending"
        if args[0] in ("fetch", "push"):
            args = tuple(repo.as_uri() if arg.startswith("https://") else arg for arg in args)
            kwargs["credentials"] = None
        return run(self, *args, **kwargs)

    monkeypatch.setattr(GitRebase, "run", local_transport)
    store = rig.service.store
    record = store.record_decision
    decisions = []

    def record_decision(watch, entity, revision, trace, now, **kwargs):
        if kwargs.get("decision_slot") == "catch_up":
            assert (entity, revision, trace.chart) == ("pr:31", head, export)
            assert json.loads(trace.definition)["source"] == source
            if not phased:
                assert json.loads(trace.observation_json)["facts"] == {
                    "job": job, "pr": 31, "head_sha": head, "base_sha": base, "merge_base": fork,
                    "head_ref": topic, "base_ref": "trunk", "approved": True, "ci": "failure",
                }
            decisions.append((kwargs["phase"], trace.action))
        record(watch, entity, revision, trace, now, **kwargs)

    monkeypatch.setattr(store, "record_decision", record_decision)
    ref = rig.service.bound.target["decisions"]["catch_up"]
    assert ref["name"] == export
    assert ref["kind"] == ("graph_ref" if phased else "machine_ref")
    sweep = rig.tick(1)
    assert not sweep.get("fault"), sweep
    expected = [] if case == "ungranted" else [("settled", "follow" if case == "pin_veto" else "rebase")]
    if case == "selector_veto":
        expected = [("scope", "observe"), ("settled", "follow")]
    elif phased:
        expected = [
            ("scope", "observe"),
            ("settled", "rebase"),
            publication_step,
            ("result", "next_sweep" if case in ("granted", "cleanup_unavailable") else "follow"),
        ]
    elif case not in ("ungranted", "pin_veto", "ci_changed"):
        expected.append(("publication", "rebase"))
    assert decisions == expected
    if case in retryable_reads | {
        "late_ci", "late_hold", "late_draft", "final_pull_forbidden", "review_forbidden", "hold_write_unavailable",
        "cleanup_unavailable", "deferred_cleanup_unavailable", "late_review",
    }:
        assert injected
    succeeded = case in ("granted", "custom_export", "cleanup_unavailable")
    assert len(pushed) == int(succeeded or case in ("lease_lost", "ambiguous_push"))
    if case == "hold_write_unavailable" or uncertain_release:
        assert rig.forgejo.pull(pr.number).labels == (catch_up_hold,)
    else:
        assert rig.forgejo.pull(pr.number).labels == ((human_hold,) if case == "late_hold" else ())
    if case == "hold_lookup_unavailable":
        assert label_calls == ["GET"]
    if case == "hold_write_unavailable":
        assert label_calls == ["GET", "POST"]

    def attempt():
        return store.q.exact_auto_rebase_attempt(
            repo=rig.service.config.repo_key, pr=pr.number, head_sha=head, base_sha=base,
        )

    if case == "late_review":
        assert attempt().outcome == "noop"  # The under-hold recheck saw a newer blocking review.
    if case in retryable_reads | {"ci_changed", "late_ci", "late_hold", "late_draft"}:
        assert rig.forgejo.ci_states[head] == ("pending" if case in ("ci_changed", "late_ci") else "failure")
        assert rig.forgejo.branch_head(topic) == head
        assert rig.forgejo.branch_head("trunk") == base
        assert attempt().outcome == "noop"
        assert pr.number in records.followed(job)
        first_sweep = False
        if case == "late_hold":
            rig.forgejo.remove_label(pr.number, human_hold)
        elif case == "late_draft":
            rig.forgejo.pulls[pr.number] = pr
        else:
            rig.forgejo.ci_states[head] = "failure"
        sweep = rig.tick(2)
        assert not sweep.get("fault"), sweep
        if phased:
            assert decisions == expected + [
                ("scope", "observe"),
                ("settled", "rebase"),
                ("publication", "publish"),
                ("result", "next_sweep"),
            ]
        else:
            assert decisions == expected + [("settled", "rebase"), ("publication", "rebase")]
        assert len(pushed) == 1
        assert attempt().outcome == "rebased"
        if case == "hold_lookup_unavailable":
            assert label_calls == ["GET", "GET", "POST", "DELETE"]
        succeeded = True

    if pushed:
        assert f"--force-with-lease=refs/heads/{topic}:{head}" in pushed[0]
    new_head = rig.forgejo.branch_head(topic)
    if succeeded:
        assert new_head != head
        assert git("rev-parse", f"{new_head}^") == base
        assert git("show", f"{new_head}:topic") == "feature"
        if first_sweep:
            assert pr.number not in records.followed(job)  # The old review and CI cannot drive follow-up.
    else:
        assert new_head == (fork if case == "lease_lost" else head)
        assert pr.number in records.followed(job)
        if case in terminal:
            assert attempt().outcome == "failed"  # These are not retryable evidence vetoes.
    if case in no_second_attempt | {"cleanup_unavailable"}:
        if case == "hold_write_unavailable" or uncertain_release:
            # Simulate external removal of the marker while the pull API still reports the old pins.
            rig.forgejo.pulls[pr.number] = replace(read_pull(pr.number), labels=())
        first_attempt = attempt()
        assert first_attempt.outcome == ("rebased" if succeeded else "failed")
        assert not rig.tick(2).get("fault")
        assert fetches == 1  # The old snapshot must not start a second Git replay.
        assert len(pushed) == int(case in {"ambiguous_push", "cleanup_unavailable"})
        assert attempt() == first_attempt
        assert rig.forgejo.branch_head(topic) == new_head
        if case == "hold_write_unavailable":
            assert label_calls == ["GET", "POST"]
        if uncertain_release:
            assert label_calls == ["GET", "POST", "DELETE"]
    assert rig.forgejo.branch_head("trunk") == base
    assert not rig.forgejo.pull(pr.number).labels
    assert not rig.forgejo.merged


@pytest.mark.parametrize(
    ("selection", "route", "scenario", "grant", "phases", "followed"),
    [
        ("follow", "follow", "conflict", True, ["scope", "settled"], True),
        ("rebase", "follow", "conflict", True, ["scope", "settled", "prepare", "result"], True),
        ("rebase", "follow", "conflict", False, ["scope", "settled", "result"], True),
        ("rebase", "next_sweep", "conflict", True, ["scope", "settled", "prepare", "result"], False),
        ("rebase", "next_sweep", "shared", True, ["scope", "settled", "result"], False),
        ("rebase", "follow", "late_ci", True, ["scope", "settled", "prepare", "publication", "result"], True),
        ("rebase", "follow", "rebased", True, ["scope", "settled", "prepare", "publication", "result"], False),
    ],
)
def test_prime_catch_up_pin_owns_selection_and_outcome_routing(
    tmp_path: Path,
    monkeypatch,
    selection,
    route,
    scenario,
    grant,
    phases,
    followed,
) -> None:
    rig = Rig(tmp_path)
    apply(tmp_path, tmp_path)
    path = tmp_path / "stormfile" / "Stormfile"
    grants = '["sv-netauth"]' if grant else "[]"
    path.write_text(
        path.read_text().replace(
            "cl_prime = prime(",
            f"cl_prime = prime(catch_up_jobs = {grants}, "
            'decisions = {"catch_up": storm.machine_ref(":_catch_up.star", "catch_up_v2")},',
        )
    )
    (path.parent / "_catch_up.star").write_text(f"""
def assess(topic):
    if topic.pr != 31:
        return step.done(action = "follow")
    if topic.phase == "scope":
        return step.classical(action = "observe")
    if topic.phase == "publication":
        return step.classical(action = "publish" if topic.checks[0].status == "success" else "follow")
    if topic.phase == "result":
        return step.done(action = "{route}", reason = topic.effect.outcome + ": " + topic.effect.detail)
    if topic.reviews or topic.checks[0].status != "success" or topic.tasks[0].state != "stopped":
        fail("missing the raw topic observations")
    return step.classical(action = "{selection}")

catch_up_v2 = storm.machine(name = "catch_up_v2", entry = assess, decision = True)
""")
    install(build_saved_fixture(path), tmp_path, environ=SECRETS, read_1password=lambda _: True)
    _register_applied_jobs(rig.web, tmp_path)
    job = rig.service.job_id
    commands.attach_minion(rig.web, job, "rebase", note="Allow safe topic rewrites", instance_root=tmp_path)
    rig.start()
    pr = _merge_pull(
        31,
        author="claude",
        head_ref="arrdem/sv-netauth-1-task",
        base_ref="trunk",
        base_sha="b" * 40,
        merge_base="a" * 40,
    )
    work = rig.service.work
    work.records.add_task(job, title="Task", brief="Test", base="trunk", now=NOW, pr=pr.number)
    work.records.close_task(job, 1, "stopped", "Stopped by the operator", NOW)
    rig.web.register_pr_ownership(rig.service.config.repo_key, pr, job)
    rig.forgejo.pulls[pr.number] = pr
    if scenario == "shared":
        rig.forgejo.pulls[32] = _merge_pull(32, head_ref="other-task", base_ref=pr.head_ref)
    rig.forgejo.pulls[40] = _merge_pull(40, head_ref="unrelated-topic")
    events, unrelated, effects = [], [], []
    record = rig.service.store.record_decision

    def record_phase(watch, entity, head, trace, now, **kwargs):
        if kwargs.get("decision_slot") == "catch_up":
            if entity == "pr:31":
                events.append(kwargs["phase"])
                if kwargs["phase"] == "result":
                    effects.append(json.loads(trace.observation_json)["facts"]["effect"])
            elif entity == "pr:40":
                unrelated.append(kwargs["phase"])
        record(watch, entity, head, trace, now, **kwargs)

    def prepare(self, topic, protected, _now):
        events.append("prepare")
        if scenario == "conflict":
            return AutoRebaseResult("conflict", "Git reported a conflict")
        if scenario == "late_ci":
            rig.forgejo.ci_states[pr.head_sha] = "pending"
            with self._publication(topic, protected):
                pytest.fail("the chart must veto the prepared replay using newly observed CI")
        assert self.authorize_publication(topic)
        return AutoRebaseResult("rebased", "Git updated the topic head", "c" * 40)

    monkeypatch.setattr(rig.service.store, "record_decision", record_phase)
    monkeypatch.setattr(TaskCatchUp, "_run", prepare)
    asyncio.run(work._follow_pulls(NOW))
    assert events == phases
    if not grant:
        assert effects == [
            {"outcome": "refused", "detail": "the job has no supervised catch-up grant", "head_sha": None}
        ]
    elif selection == "rebase":
        [effect] = effects
        assert effect["outcome"] == {"shared": "refused", "late_ci": "deferred"}.get(scenario, scenario)
    assert unrelated == ["scope"]  # This pull is not in the legacy follow set.
    assert not rig.forgejo.labelled
    assert (31 in work.records.followed(job)) == followed
    assert not rig.forgejo.merged


def test_review_watch_binds_auto_rebase_opt_in(tmp_path: Path) -> None:
    rig, watch = _merge_watch(tmp_path, auto_rebase=True)
    rig.tick(0, service=watch)
    assert watch.config.auto_rebase_bases == (INTEGRATION,)
    assert watch.bound.review.auto_rebase.chart.name == "auto_rebase_v1"


def _merge_pull(number: int, **changes):
    return pull(number, **({"head_repo": PROJECT, "base_repo": PROJECT, "base_ref": INTEGRATION} | changes))


@pytest.mark.parametrize("extra_record", [False, True])
def test_in_flight_follow_up_replays_with_an_old_turn_pin_and_a_replacement(tmp_path, extra_record):
    rig = Rig(tmp_path)
    apply(tmp_path, tmp_path)
    path = tmp_path / "stormfile" / "Stormfile"
    current = stormfile.DEFS.joinpath("mend_turn.star").read_text()
    # A pre-execution turn can request a follow-up, but has no effect continuation entries.
    legacy = current[:current.index("def after_ci_rerun")] + current[current.index("def burnin"):current.index("# The watch consumes handoffs")]
    extra_arg = ", Extra" if extra_record else ""
    if extra_record:
        legacy = legacy.replace("(item, policy):", "(item, policy, extra = None):").replace(
            "def scope(item, policy, extra = None):\n",
            'def scope(item, policy, extra = None):\n    if not extra.enabled:\n        fail("missing third record")\n',
        )
    (path.parent / "legacy-mend.star").write_text(legacy.replace("    execution = None,\n", "") + f"""
Extra = storm.record(enabled = True)
mend_turn = storm.machine(
    name = "mend_turn",
    entry = scope,
    args = [MendObservation, MendPolicy{extra_arg}],
    decision = True,
)
""")
    path.write_text(path.read_text().replace(
        '    name = "cl-mend",',
        '    name = "cl-mend",\n    decisions = {"turn": storm.machine_ref(":legacy-mend.star", "mend_turn")},',
    ))
    original = build_saved_fixture(path)
    install(original, tmp_path, environ=SECRETS, read_1password=lambda _: True)
    job = applied_job(rig.web, tmp_path, "cl-mend")
    watch = rig.make(job)
    watch.environ.update(SECRETS)
    span = Span(1, "//test:flake", TRUNK, NOW - timedelta(days=1), "ci", True, "Test failed.", {})
    watch.midden = lambda *_: SimpleNamespace(
        open_spans=lambda _: (TRUNK, [span]), signal=lambda *_: None, commit_url=lambda _: "https://midden/commit",
    )
    pr = _merge_pull(31, author="claude", head_ref="arrdem/flake-1-test-flake", base_ref="trunk", base_sha=TRUNK)
    rig.forgejo.pulls[pr.number] = pr
    rig.forgejo.review(pr.number, "claude-reviewer", "REQUEST_CHANGES", pr.head_sha)
    tick = rig.tick(1, service=watch)
    assert tick["sweep"]["error"] is None, tick
    [activation] = tick["sweep"]["dispatched"]
    assert watch.bound.manifest_id == original.manifest_id
    assert watch.bound.turn_chart.entries == ("scope",)
    assert watch.store.pull_held(watch.config.repo_key, pr.number)
    rig.web.record_repair(
        command_id=f"report:{activation}", activation_id=activation, span=span.id, outcome="pull_request",
        pr=pr.number, summary="Pushed the fix.", root_cause="An unstable test.", evidence=[],
    )
    rig.forgejo.pulls[pr.number] = replace(pr, head_sha=sha(32))
    assert rig.tick(2, service=watch)["collected"][0]["state"] == "updated"
    assert not watch.store.pull_held(watch.config.repo_key, pr.number)

    same = replay_bundle(original, tmp_path, since=NOW.isoformat())
    assert same["replayed"] == same["total"] == same["counts"]["unchanged"]
    assert {sample["phase"] for sample in same["samples"]["unchanged"]} >= {
        "execute_follow_up", "follow_up_result",
    }
    route = watch.store.q.latest_decision_trace(
        watch_id=job, chart="mend_turn", entity_key="span:1", phase="execute_follow_up",
    )
    assert json.loads(route.observation_json)["outcome"]["action"] == "start_follow_up"

    # The same legacy chart can request CI reruns even though it cannot settle one.
    rig.forgejo.review(pr.number, "claude-reviewer", "APPROVED", sha(32))
    reruns = []
    rig.forgejo.ci = lambda _: ("failure", [{
        "context": "ci/test", "status": "failure",
        "target_url": f"{watch.config.forgejo_url}/{watch.config.repo}/actions/runs/77",
    }])
    rig.forgejo.failed_job_logs = lambda *_: ("CI credential-service: upstream request timed out",)
    rig.forgejo.rerun_action_run = reruns.append
    rig.web.submit_watch_trigger(job, source="test")
    tick = rig.tick(3, service=watch)
    assert tick["sweep"]["error"] is None, tick
    assert reruns == [77] and not tick["sweep"]["dispatched"]
    ci_since = (NOW + timedelta(seconds=3)).isoformat()
    ci = replay_bundle(original, tmp_path, since=ci_since)
    assert ci["replayed"] == ci["total"] == ci["counts"]["unchanged"]
    assert "after_ci_rerun" in {sample["phase"] for sample in ci["samples"]["unchanged"]}

    # A replacement execution pin owns the routing decision; the old pin's `mend`
    # result must not override it. It can also choose to defer settlement.
    (path.parent / "replacement-mend.star").write_text(current.replace(
        '    restack = "rebase" in f.needs',
        '    if "changes_requested" in f.needs:\n'
        '        return step.wait(turn = "mender", reason = "wait for a second review")\n'
        '    restack = "rebase" in f.needs',
    ).replace(
        'return step.done(turn = "updated", reason = reason, action = "close_follow_up")',
        'return step.wait(turn = "running", reason = "wait for independent verification")',
    ))
    replacement_path = path.with_name("Replacement.Stormfile")
    replacement_path.write_text(path.read_text().replace(
        'storm.machine_ref(":legacy-mend.star"', 'storm.graph_ref(":replacement-mend.star"',
    ))
    changed = replay_bundle(build_stormfile(replacement_path), tmp_path, since=NOW.isoformat())
    # The interval report includes a run anchored in the earlier sweep when
    # the CI sweep observed it again; overlapping windows are not additive.
    earlier_ids = {sample["id"] for sample in same["samples"]["unchanged"]}
    ci_ids = {sample["id"] for sample in ci["samples"]["unchanged"]}
    assert len(earlier_ids & ci_ids) == 1
    assert changed["replayed"] == len(earlier_ids | ci_ids)
    [route] = [sample for sample in changed["samples"]["newly_suppressed"] if sample["phase"] == "execute_follow_up"]
    assert route["before"]["action"] == "start_follow_up" and not route["after"].get("action")
    [result] = [sample for sample in changed["samples"]["outcome_changed"] if sample["phase"] == "follow_up_result"]
    assert (result["before"]["turn"], result["after"]["turn"]) == ("updated", "running")
    assert watch.bound.manifest_id == original.manifest_id


@pytest.mark.parametrize("scenario", ["wait", "dispatch", "stale", "held", "foreign", "unbound", "incomplete"])
def test_post_rerun_dispatch_uses_the_observed_pull_and_head(tmp_path, scenario):
    rig = Rig(tmp_path)
    apply(tmp_path, tmp_path)
    path = tmp_path / "stormfile" / "Stormfile"
    stock = build_stormfile(path)
    job = applied_job(rig.web, tmp_path, "cl-mend")
    watch = rig.make(job)
    watch.environ.update(SECRETS)
    spans = []
    watch.midden = lambda *_: SimpleNamespace(
        open_spans=lambda _: (TRUNK, spans), signal=lambda *_: None, commit_url=lambda _: "https://midden/commit",
    )
    assert rig.tick(1, service=watch)["sweep"]["error"] is None
    assert watch.bound.manifest_id == stock.manifest_id
    assert watch.bound.turn_chart.rule_graph is not None

    pr = _merge_pull(31, author="claude", head_ref="arrdem/flake-1-test-flake", base_ref="trunk", base_sha=TRUNK)
    rig.forgejo.pulls[pr.number] = pr
    spans.append(Span(1, "//test:flake", TRUNK, NOW - timedelta(days=1), "ci", True, "Test failed.", {}))
    rig.forgejo.review(pr.number, "claude-reviewer", "APPROVED", pr.head_sha)
    rig.forgejo.ci = lambda _: ("failure", [{
        "context": "ci/test", "status": "failure",
        "target_url": f"{watch.config.forgejo_url}/{watch.config.repo}/actions/runs/77",
    }])
    rig.forgejo.failed_job_logs = lambda *_: ("CI credential-service: upstream request timed out",)
    reruns = []

    def unconfirmed_rerun(run):
        reruns.append(run)
        # Change the forge after the rerun's pre-write checks, before dispatch can start.
        if scenario == "stale":
            rig.forgejo.pulls[pr.number] = replace(pr, head_sha=sha(32))
        elif scenario == "held":
            rig.forgejo.pulls[pr.number] = replace(pr, labels=(watch.config.policy.hold_label,), updated_at=NOW)
        raise ForgejoError("rerun unavailable")

    rig.forgejo.rerun_action_run = unconfirmed_rerun
    if scenario == "foreign":
        rig.forgejo.pulls[32] = replace(pr, number=32, head_ref="different-repair")

    source = stormfile.DEFS.joinpath("mend_turn.star").read_text()
    target = "result.pr + 1" if scenario == "foreign" else "result.pr"
    if scenario == "incomplete":
        source = source.replace(', "execute_follow_up",', ',').replace(
            '        "execute_follow_up": storm.node(execute_follow_up, _Step, handoffs = {\n'
            '            "start_follow_up": "start_follow_up",\n'
            '            "start_restack": "start_restack",\n'
            '        }),\n', "",
        ).replace('        "start_follow_up": storm.effect("mend_start_follow_up"),\n', "").replace(
            '        "start_restack": storm.effect("mend_start_restack"),\n', "",
        )
    if scenario != "unbound":
        source = source.replace(
            'handoffs = {"reobserve_turn": "reobserve_turn"}',
            'handoffs = {"reobserve_turn": "reobserve_turn", "offer_follow_up": "offer_follow_up"}',
        )
    (path.parent / "post-rerun.star").write_text(source.replace(
        "    if result.outcome == ",
        '    if result.outcome == "attempted" and result.sent == 0:\n'
        f'        return step.dispatch(turn = "mender", reason = "rerun not confirmed", pr = {target}, needs = ["ci_failing"])\n'
        "    if result.outcome == ",
        1,
    ))
    path.write_text(path.read_text().replace(
        '    name = "cl-mend",',
        '    name = "cl-mend",\n    decisions = {"turn": storm.graph_ref(":post-rerun.star", "mend_turn")},',
    ))
    if scenario == "incomplete":
        with pytest.raises(BundleError, match="not a graph entry: execute_follow_up"):
            build_stormfile(path)
    candidate = (build_saved_fixture if scenario == "incomplete" else build_stormfile)(path)
    if scenario != "wait":
        install(candidate, tmp_path, environ=SECRETS, read_1password=lambda _: True)
    if scenario == "incomplete":
        expected = "missing execution entries: execute_follow_up"
        assert expected in watch.refresh(NOW + timedelta(seconds=2))
        assert watch.bound.manifest_id == stock.manifest_id
        with pytest.raises(ValueError, match=expected):
            replay_bundle(candidate, tmp_path, since=NOW.isoformat())
        assert not reruns and not rig.runners.launched and not rig.forgejo.labelled
        assert not watch.store.pull_held(watch.config.repo_key, pr.number)
        return
    if scenario in {"foreign", "unbound"}:
        expected = (
            "mend execution cannot change the observed pr" if scenario == "foreign"
            else "after_ci_rerun.offer_follow_up does not bind"
        )
        with pytest.raises(ValueError, match=expected):
            rig.tick(2, service=watch)
        assert watch.bound.manifest_id == candidate.manifest_id
        assert reruns == [77] and not rig.runners.launched and not rig.forgejo.labelled
        return

    sweep = rig.tick(2, service=watch)["sweep"]
    assert watch.bound.manifest_id == (stock if scenario == "wait" else candidate).manifest_id
    assert sweep["error"] is None, sweep
    assert reruns == [77]
    assert watch.store.q.dispatch_ci_rerun(watch_id=job, pr=pr.number, head_sha=pr.head_sha)
    receipt = watch.store.q.latest_decision_trace(
        watch_id=job, chart="mend_turn", entity_key="span:1", phase="after_ci_rerun",
    )
    observed = json.loads(receipt.observation_json)
    assert receipt.revision == pr.head_sha
    assert observed["facts"]["execution"] == {
        "pr": pr.number, "head_sha": pr.head_sha, "outcome": "attempted", "sent": 0, "runs": 1,
    }
    assert observed["outcome"]["dispatch"] is (scenario != "wait")

    status = rig.dispatch.watches.status(job)
    if scenario == "dispatch":
        [activation] = sweep["dispatched"]
        [repair] = status["repairs"]
        assert (repair["activation_id"], repair["kind"], repair["pr"], repair["head_sha"]) == (
            activation, "follow_up", pr.number, pr.head_sha,
        )
        assert watch.store.pull_held(watch.config.repo_key, pr.number)
    else:
        assert not sweep["dispatched"] and not status["repairs"] and not rig.runners.launched
        assert not watch.store.pull_held(watch.config.repo_key, pr.number)
        [span_state] = status["spans"]
        assert span_state["reason"] == {
            "wait": "requested CI rerun at head; forge confirmed 0 of 1 runs",
            "stale": "head moved during the sweep",
            "held": "pull request held in the forge",
        }[scenario]

    # Shadow replay compares the observed choice, not whether a later live preflight passes.
    since = (NOW + timedelta(seconds=2)).isoformat()
    category = "newly_dispatched" if scenario == "wait" else "unchanged"
    launched = list(rig.runners.launched)
    shadow = replay_bundle(candidate, tmp_path, since=since)
    if scenario == "wait":
        assert shadow["counts"]["newly_dispatched"] == 1
    [effect] = [sample for sample in shadow["samples"][category] if sample["phase"] == "after_ci_rerun"]
    assert effect["revision"] == pr.head_sha
    assert effect["after"]["dispatch"] and effect["after"]["pr"] == pr.number
    if scenario == "dispatch":
        baseline = replay_bundle(stock, tmp_path, since=since)
        assert baseline["counts"]["newly_suppressed"] == 1
        [wait] = [sample for sample in baseline["samples"]["newly_suppressed"] if sample["phase"] == "after_ci_rerun"]
        assert not wait["after"]["dispatch"]
    assert reruns == [77] and rig.runners.launched == launched and not rig.forgejo.labelled


STOCK_FOLLOW = "follow = follow_rule()\n"
REFUSE_INTAKE = """\
def intake(f):
    return dict(result = False, actions = []) if f.span == 1 else restack_intake(f)

follow = follow_rule(overrides = {"intake": intake})
"""


def _install_follow(path, source):
    if source is not None:
        template = path.read_text()
        if '"follow": storm.graph_ref(":_follow.star", "follow")' not in template:
            path.write_text(
                template.replace(
                    "cl_prime = prime(",
                    'cl_prime = prime(decisions = {"follow": storm.graph_ref(":_follow.star", "follow")},',
                    1,
                )
            )
        (path.parent / "_follow.star").write_text(
            'load("@firestorm//defs:supervision.star", "follow_notice", "follow_rule", "restack_intake")\n' + source
        )
    bundle = build_stormfile(path)
    if source is None:
        # Install the decision tables of a pre-follow bundle, including the attached rebase hook.
        flows = {target["name"]: target for deployment in bundle.iter_deployments() for target in deployment.targets}
        legacy = (stormfile.DEFS / "follow_decision.star").read_text()
        label, layer = "//projects/firestorm/defs:supervision_v1.star", digest(legacy)
        bundle.manifest["modules"][label] = layer
        bundle.layers[layer] = legacy
        bundle.manifest["layers"] = sorted(bundle.layers)
        flows["cl-prime"]["decisions"].pop("prime_event_ambient")
        ref = {"kind": "function", "label": label}
        flows["cl-prime"]["decisions"].update(
            merge_phase={**ref, "name": "merge_phase"}, release_orphan_hold={**ref, "name": "release_orphan_hold"}
        )
        flows["cl-rebase"]["decisions"]["conflict_phase"] = {**ref, "name": "rebase_conflict_phase"}
        for flow in flows.values():
            flow["decisions"].pop("follow", None)
    return install(bundle, path.parent.parent, environ=SECRETS, read_1password=lambda _: True)


@pytest.fixture
def recovery_topic(tmp_path):
    def make(source, *, assigned=True, base=WORKING, recovery=True):
        rig = Rig(tmp_path)
        apply(tmp_path, tmp_path)
        _install_follow(tmp_path / "stormfile" / "Stormfile", source)
        job = rig.service.job_id
        if recovery:
            commands.attach_minion(rig.web, job, "rebase", note="Enable owned restacks", instance_root=tmp_path)
        rig.start()
        records = rig.service.work.records
        records.add_branch(job, WORKING, "trunk", TRUNK, NOW)
        if base == "trunk":
            # Even an erroneous local ownership record cannot delegate the trusted ref.
            records.add_branch(job, base, WORKING, TRUNK, NOW)
        pr = _merge_pull(
            31, author="claude", head_ref="arrdem/sv-netauth-1-task", base_ref=base, base_sha=TRUNK, mergeable=False
        )
        rig.forgejo.pulls[pr.number] = pr
        rig.forgejo.branches[base] = pr.base_sha
        rig.checkout.merge_checks[pr.base_sha, pr.head_sha] = False
        if assigned:
            records.add_task(
                job, title="Recover topic", brief="Resolve the conflict.", base=base, now=NOW, pr=pr.number
            )
        return rig, job, pr

    return make


@pytest.mark.parametrize("mode", ["new", "refused", "legacy-auto", "legacy-explicit"])
def test_pinned_managed_intake_controls_actual_restack_dispatch(recovery_topic, monkeypatch, mode):
    source = {"new": STOCK_FOLLOW, "refused": REFUSE_INTAKE}.get(mode)
    rig, job, pr = recovery_topic(source)
    if source is None:
        assert "follow" not in rig.service.bound.target["decisions"]
        assert rig.service.bound.rebase_conflict_phase is not None
    if mode == "legacy-explicit":
        queued = asyncio.run(rig.service.work._carry_out("rebase_pull", {"pr": pr.number}, NOW))
        assert queued.endswith("is pending")
    rig.forgejo.review(pr.number, "claude-reviewer", "REQUEST_CHANGES", pr.head_sha, "Fix this review finding.")
    prepared = []

    def prepare(_git, fetched, _ledgers):
        prepared.append((fetched.head_sha, fetched.base_sha))
        return ["ordinary.txt"]

    monkeypatch.setattr(GitRebase, "prepare", prepare)
    monkeypatch.setattr(GitRebase, "run", lambda *_args, **_kw: pytest.fail("attempted a push"))
    tick = rig.tick(1)
    assert tick["sweep"]["error"] is None, tick
    status = rig.dispatch.watches.status(job)
    [case] = status["repairs"]
    if mode == "refused":
        assert not prepared and not status["rebases"]
        assert case["kind"] == "follow_up"
    else:
        assert prepared == [(pr.head_sha, pr.base_sha)]
        assert status["rebases"][0]["state"] == "running"
        assert case["kind"] == "rebase"


@pytest.mark.parametrize("lane", ["managed", "orphan"])
@pytest.mark.parametrize("pin_shape", ["legacy_exact", "declared_template"])
def test_applied_pin_cannot_restore_rebase_after_detachment(recovery_topic, tmp_path, lane, pin_shape):
    legacy = pin_shape == "legacy_exact"
    rig, job, pr = recovery_topic(None if legacy else STOCK_FOLLOW, assigned=lane == "managed")
    watch = rig.service
    bundle = read(tmp_path / "bundles" / watch.bound.manifest_id.removeprefix("sha256:"))
    target = next(
        target for deployment in bundle.iter_deployments() for target in deployment.targets
        if target["name"] == "cl-prime"
    )
    if legacy:
        # The exact-name legacy shape resolves without an invocation record.
        target["name"] = job
        for field in ("adapter", "roles", "template", "attachments"):
            target.pop(field, None)
    else:
        # The pin supplies implementations but cannot reclassify the host's slots.
        target["attachments"] = {"rebase_ref": "mend", "minion_ref": "rebase"}
    install(bundle, tmp_path, environ=SECRETS, read_1password=lambda _: True)
    at = NOW + timedelta(seconds=1)
    assert watch.refresh(at) is None
    assert watch.bound.manifest_id == bundle.manifest_id
    previous_base = sha(40)
    watch.work.tasks.rebases.observe(pr.base_ref, previous_base, at)
    rig.checkout.descends.add((previous_base, pr.head_sha))
    intake = {"lane": lane, "span": 1, "approved": True}
    assert watch.work.tasks.rebases.intake(pr, at, **intake)

    saved = rig.web.storm_configuration(job)
    rig.web.revise_storm_configuration(
        job, expected_revision=saved["revision"], options={**saved["options"], "minions": ["mend"]},
        note="Detach rebase without changing the applied pin or task attachment",
    )
    later = at + timedelta(seconds=1)
    assert watch.refresh(later) is None
    assert watch.bound.manifest_id == bundle.manifest_id
    assert not watch.work.tasks.rebases.intake(pr, later, **intake)
    assert watch.config.rebase is None
    assert not watch.bound.target["attr"]["rebase_ref"]
    assert watch.bound.target["attr"]["minion_ref"] == {"ref": "cl-tasks"}
    assert target["attr"]["rebase_ref"] == {"ref": "cl-rebase"}


@pytest.mark.parametrize("rewritten", [False, True])
def test_intake_distinguishes_conflicts_by_fork_ancestry(recovery_topic, monkeypatch, rewritten):
    rig, job, pr = recovery_topic(
        """\
def intake(f):
    if f.conflict and not f.requested and not f.rewritten:
        return dict(result = False, actions = [])
    return restack_intake(f)

follow = follow_rule(overrides = {"intake": intake})
"""
    )
    previous_base = sha(40)
    rig.service.work.tasks.rebases.observe(pr.base_ref, previous_base, NOW)
    rig.checkout.descends.add((previous_base, pr.head_sha))
    if not rewritten:
        rig.checkout.descends.add((previous_base, pr.base_sha))
    rig.forgejo.review(pr.number, "claude-reviewer", "REQUEST_CHANGES", pr.head_sha, "Fix this review finding.")
    preparations = []

    def prepare(_git, fetched, _ledgers):
        preparations.append((fetched.head_sha, fetched.base_sha, fetched.fork))
        return ["ordinary.txt"]

    monkeypatch.setattr(GitRebase, "prepare", prepare)
    tick = rig.tick(1)
    assert tick["sweep"]["error"] is None, tick
    status = rig.dispatch.watches.status(job)
    [repair] = status["repairs"]
    assert repair["kind"] == ("rebase" if rewritten else "follow_up")
    assert preparations == ([(pr.head_sha, pr.base_sha, previous_base)] if rewritten else [])
    assert [row["state"] for row in status["rebases"]] == (["running"] if rewritten else [])
    root = rig.runners.root
    bundle = read(root / "bundles" / rig.service.bound.manifest_id.removeprefix("sha256:"))
    since = (NOW + timedelta(seconds=1)).isoformat()
    report = replay_bundle(bundle, root, since=since)
    assert report["total"] == report["replayed"] == report["counts"]["unchanged"] > 0


@pytest.mark.parametrize("requested", [False, True])
def test_applying_refusal_retires_pending_restack_before_mend_priority(
    recovery_topic,
    tmp_path,
    monkeypatch,
    capsys,
    requested,
):
    rig, job, pr = recovery_topic(STOCK_FOLLOW)
    work = rig.service.work
    stock_id = rig.service.bound.manifest_id
    assert work.tasks.rebases.intake(pr, NOW, lane="managed", span=1, requested=requested)
    assert work.tasks.rebases.remember(1, pr, pr.base_sha, NOW, requested=requested).state == "pending"
    rig.forgejo.review(pr.number, "claude-reviewer", "REQUEST_CHANGES", pr.head_sha, "Fix this review finding.")
    refused = _install_follow(tmp_path / "stormfile" / "Stormfile", REFUSE_INTAKE)
    monkeypatch.setattr(GitRebase, "prepare", lambda *_: pytest.fail("prepared the refused restack"))

    for after in (1, 2):
        tick = rig.tick(after)
        assert tick["sweep"]["error"] is None, tick
        status = rig.dispatch.watches.status(job)
        [offer] = status["rebases"]
        assert offer["state"] == "stale"
        [repair] = status["repairs"]
        assert repair["kind"] == "follow_up"

    since = (NOW + timedelta(seconds=1)).isoformat()
    rows = rig.dispatch.watches.q.replay_decision_observations(since=since).fetchall()
    receipts = [json.loads(row.observation_json) for row in rows if row.phase == "intake"]
    receipt = next(item for item in receipts if item["facts"]["requested"] is requested)
    assert {k: receipt["facts"][k] for k in ("pr", "head_sha", "base_sha", "tracked")} == {
        "pr": pr.number,
        "head_sha": pr.head_sha,
        "base_sha": pr.base_sha,
        "tracked": "pending",
    }
    assert receipt["outcome"] == {"result": False, "effects": []}
    [call] = receipt["calls"]
    assert call["policy"]["manifest_id"] == rig.service.bound.manifest_id == "sha256:" + refused.name
    assert call["policy"]["ref"]["name"] == "follow"
    assert call["policy"]["ref"]["kind"] == "graph_ref"
    assert call["path"] == ["run", "intake"] and call["handoffs"] == []
    assert call["facts"] == {k: v for k, v in receipt["facts"].items() if k != "stage"}
    assert call["result"] == {"result": False, "actions": []}

    def no_effects(*_args, **_kwargs):
        pytest.fail("shadow replay attempted to construct a watch or push")

    monkeypatch.setattr(WatchService, "__init__", no_effects)
    monkeypatch.setattr(GitRebase, "run", no_effects)
    pointers = {path: path.read_bytes() for path in (tmp_path / "bundles/active").glob("*.json")}
    reports = []
    for pin in (refused, tmp_path / "bundles" / stock_id.removeprefix("sha256:")):
        assert bundle_main(["replay", str(pin), "--instance", str(tmp_path), "--since", since]) == 0
        report = json.loads(capsys.readouterr().out)
        assert report["replayed"] == len(rows) and report["unmatched"] == report["unavailable"] == 0
        reports.append(report)
    original, alternate = reports
    assert original["counts"]["unchanged"] == len(rows)
    assert any(
        item["phase"] == "intake"
        and item["entity_key"] == f"pr:{pr.number}"
        and item["before"] == {"result": False, "effects": []}
        and item["after"] == {"result": True, "effects": ["offer_restack"]}
        and item["before_handoffs"] == []
        and item["after_handoffs"] == ["follow_offer_restack"]
        and item["after_policy"][0]["manifest_id"] == stock_id
        for item in alternate["samples"]["outcome_changed"]
    )
    assert {path: path.read_bytes() for path in pointers} == pointers
    assert rig.dispatch.watches.q.replay_decision_observations(since=since).fetchall() == rows


def test_legacy_follow_survives_a_changed_host_default_until_policy_apply(
    recovery_topic, tmp_path, monkeypatch, capsys
):
    from firestorm.bundles import follow

    rig, job, pr = recovery_topic(None)
    old_pin = rig.service.bound.manifest_id
    assert "follow" not in rig.service.bound.target["decisions"]
    assert rig.service.work.tasks.rebases.intake(pr, NOW, lane="managed", span=1)

    # Simulate an upgraded host with a different default follow sequence. An existing
    # pin never reads that default, even when neither host has a cached compatibility interpreter.
    defs = tmp_path / "upgraded_defs"
    shutil.copytree(stormfile.DEFS, defs, copy_function=shutil.copyfile)
    current = defs / "supervision.star"
    current.write_text(current.read_text().replace("follow = follow_rule()", REFUSE_INTAKE))
    monkeypatch.setattr(stormfile, "DEFS", defs)
    monkeypatch.setattr(follow, "DEFS", defs)
    follow.legacy_follow.cache_clear()
    candidate = build_stormfile(tmp_path / "stormfile" / "Stormfile")
    assert candidate.manifest_id != old_pin
    watch = rig.make(job)
    after_upgrade = NOW + timedelta(seconds=1)
    assert watch.refresh(after_upgrade) is None
    assert watch.bound.manifest_id == old_pin and watch.config.rebase.automatic
    assert watch.work.tasks.rebases.intake(pr, after_upgrade, lane="managed", span=1)

    since = (NOW + timedelta(seconds=1)).isoformat()
    original = tmp_path / "bundles" / old_pin.removeprefix("sha256:")
    assert bundle_main(["replay", str(original), "--instance", str(tmp_path), "--since", since]) == 0
    report = json.loads(capsys.readouterr().out)
    assert report["counts"]["unchanged"] == report["total"] > 0
    intake = next(sample for sample in report["samples"]["unchanged"] if sample["phase"] == "intake")
    assert intake["after"]["effects"] == ["offer_restack"]
    assert intake["before_policy"]["applied_manifest_id"] == old_pin
    [compat] = intake["after_policy"]
    assert compat["manifest_id"] != old_pin and compat["ref"]["label"].endswith(":supervision_v1.star")

    shadow = write(candidate, tmp_path / "candidate")
    assert bundle_main(["replay", str(shadow), "--instance", str(tmp_path), "--since", since]) == 0
    alternate = json.loads(capsys.readouterr().out)
    assert any(
        sample["phase"] == "intake" and sample["after"]["effects"] == []
        for sample in alternate["samples"]["outcome_changed"]
    )

    # Only applying the newly built trusted pin changes the live decision; the grant stays the same.
    install(candidate, tmp_path, environ=SECRETS, read_1password=lambda _: True)
    after_apply = NOW + timedelta(seconds=2)
    assert watch.refresh(after_apply) is None
    assert watch.bound.manifest_id == candidate.manifest_id and watch.config.rebase.automatic
    assert not watch.work.tasks.rebases.intake(pr, after_apply, lane="managed", span=1)


@pytest.mark.parametrize("merged,recovery", [(False, True), (True, False), (True, True)])
def test_pinned_merge_effects_require_forge_evidence_and_retarget_grant(recovery_topic, merged, recovery):
    rig, job, parent = recovery_topic(
        """\
def observe(f):
    return dict(result = dict(inspect = f.selected), actions = ["record_merge", "retarget"] if f.selected else [])

def notice(f):
    request = follow_notice(f)
    if request["result"] != None and "close_tasks" not in request["actions"]:
        request["actions"].append("close_tasks")
    return request

follow = follow_rule(overrides = {"observe": observe, "notice": notice})
""",
        recovery=recovery,
    )
    work = rig.service.work
    asyncio.run(work._follow_pulls(NOW))  # Establish known parents through the bound follow loop.
    assert parent.number not in rig.web.topics.pending_pr_merges(work.config.forgejo_url, PROJECT)
    assert work.records.task(job, 1).state == "open"
    child = replace(parent, number=32, head_ref="arrdem/sv-netauth-2-child", base_ref=parent.head_ref)
    rig.forgejo.pulls[child.number] = child
    work.records.add_task(job, title="Child", brief="Stacked repair", base=parent.head_ref, now=NOW, pr=child.number)
    rig.forgejo.pulls[parent.number] = replace(parent, state="closed", merged=merged)
    asyncio.run(work._follow_pulls(NOW + timedelta(seconds=1)))
    assert (parent.number in rig.web.topics.pending_pr_merges(work.config.forgejo_url, PROJECT)) is merged
    assert work.records.task(job, 1).state == ("merged" if merged else "open")
    expected_base = WORKING if merged and recovery else parent.head_ref
    assert rig.forgejo.pulls[child.number].base_ref == expected_base
    assert work.records.task(job, 2).base == expected_base


@pytest.mark.parametrize("mode", ["orphan", "legacy-orphan", "managed-refusal"])
def test_known_rewritten_base_blocks_landing_without_an_admitted_restack(recovery_topic, monkeypatch, mode):
    source = {"orphan": STOCK_FOLLOW, "legacy-orphan": None, "managed-refusal": REFUSE_INTAKE}[mode]
    rig, job, pr = recovery_topic(source, assigned=mode == "managed-refusal")
    pr = replace(pr, mergeable=True)
    rig.forgejo.pulls[pr.number] = pr
    rig.forgejo.ci_states[pr.head_sha] = "success"
    rig.forgejo.review(pr.number, "claude-reviewer", "APPROVED", pr.head_sha)
    previous_base = sha(40)
    work = rig.service.work
    work.tasks.rebases.observe(pr.base_ref, previous_base, NOW)
    rig.checkout.descends.add((previous_base, pr.head_sha))
    attempts = []

    def prepare(_git, fetched, _ledgers):
        attempts.append(fetched.fork)
        return ["conflict.txt"]

    monkeypatch.setattr(GitRebase, "prepare", prepare)
    asyncio.run(work._follow_pulls(NOW + timedelta(seconds=1)))
    assert attempts == ([] if mode == "managed-refusal" else [previous_base])
    assert [row["state"] for row in rig.dispatch.watches.status(job)["rebases"]] == (
        [] if mode == "managed-refusal" else ["stale"]
    )
    # Reload the watch: the fork, not the failed operation or an in-memory veto, fences landing.
    tick = rig.tick(2, service=rig.make(job))
    assert tick["sweep"]["error"] is None, tick
    assert attempts == ([] if mode == "managed-refusal" else [previous_base])
    assert rig.forgejo.merged == []

    replacement = replace(pr, head_sha=sha(32))
    rig.forgejo.pulls[pr.number] = replacement
    rig.forgejo.ci_states[replacement.head_sha] = "success"
    rig.forgejo.review(pr.number, "claude-reviewer", "APPROVED", replacement.head_sha)
    tick = rig.tick(3, service=rig.make(job))
    assert tick["sweep"]["error"] is None, tick
    assert rig.forgejo.merged == [(pr.number, replacement.head_sha)]


@pytest.mark.parametrize("legacy", [False, True])
def test_cancelled_restack_requires_a_fresh_request_after_reassignment(recovery_topic, legacy):
    rig, job, pr = recovery_topic(None if legacy else STOCK_FOLLOW)
    work = rig.service.work
    rebases = work.tasks.rebases
    payload = {"pr": pr.number}

    def request(after):
        return asyncio.run(work._bound("rebase_pull", payload, NOW + timedelta(seconds=after)))

    assert request(1).endswith("is pending")
    rig.forgejo.pulls[pr.number] = replace(pr, state="closed")
    if legacy:
        # The old follow ABI doesn't reconcile an external close. Stopping an assignment
        # cancels the same pending operation through the explicit stop path instead.
        asyncio.run(work._bound("stop_task", {"task": 1, "reason": "Pull closed"}, NOW + timedelta(seconds=2)))
    else:
        asyncio.run(work._follow_pulls(NOW + timedelta(seconds=2)))
    assert work.records.task(job, 1).state == "stopped"
    assert rebases.tracked_state(pr) == "cancelled"

    rig.forgejo.pulls[pr.number] = pr
    with pytest.raises(ValueError, match="needs an existing assignment"):
        request(3)
    work.records.add_task(
        job, title="Take over", brief="Recover the reopened pull", base=pr.base_ref, now=NOW, pr=pr.number
    )
    asyncio.run(work._follow_pulls(NOW + timedelta(seconds=4)))
    assert not rebases.pending(pr.number)
    assert rebases.remember(2, pr, pr.base_sha, NOW).state == "cancelled"
    assert request(5).endswith("is pending")
    [row] = rebases.store.q.pending_rebases(watch_id=job).fetchall()
    assert (row.span, row.pr, row.head_sha, row.base_sha) == (2, pr.number, pr.head_sha, pr.base_sha)
    assert rebases.requested(row)


@pytest.mark.parametrize("legacy", [True, False], ids=["legacy", "stock"])
def test_confirmed_local_merge_reconciles_assignment_after_prior_close_notice(recovery_topic, legacy):
    rig, job, pr = recovery_topic(None if legacy else STOCK_FOLLOW)
    work = rig.service.work
    pr = replace(pr, mergeable=True)
    rig.forgejo.pulls[pr.number] = replace(pr, state="closed")
    asyncio.run(work._follow_pulls(NOW + timedelta(seconds=1)))
    closed_signature = work.records.signature(job, pr.number)
    assert json.loads(closed_signature)[0] == "closed"
    task = 1
    if not legacy:
        assert work.records.task(job, 1).state == "stopped"
        work.records.add_task(
            job, title="Take over", brief="Finish the reopened pull.", base=pr.base_ref, now=NOW, pr=pr.number
        )
        task = 2
    assert work.records.task(job, task).state == "open"

    rig.forgejo.pulls[pr.number] = pr
    rig.forgejo.review(pr.number, "claude-reviewer", "APPROVED", pr.head_sha)
    rig.forgejo.ci_states[pr.head_sha] = "success"
    asyncio.run(work._follow_pulls(NOW + timedelta(seconds=2)))

    assert rig.forgejo.merged == [(pr.number, pr.head_sha)]
    assert work.records.signature(job, pr.number) == closed_signature
    assert work.records.task(job, task).state == "merged"


@pytest.mark.parametrize("pending", [False, True])
def test_old_recovery_pin_can_land_a_clean_green_replacement(recovery_topic, monkeypatch, pending):
    rig, job, pr = recovery_topic(None, assigned=False)
    assert "follow" not in rig.service.bound.target["decisions"]
    assert rig.service.config.rebase.automatic
    # A pre-upgrade pending offer is not a veto on a different, clean snapshot.
    if pending:
        rig.service.work.tasks.rebases.remember(1, pr, pr.base_sha, NOW)
    replacement = replace(pr, head_sha=sha(32), mergeable=True)
    rig.forgejo.pulls[pr.number] = replacement
    rig.forgejo.ci_states[replacement.head_sha] = "success"
    rig.forgejo.review(pr.number, "claude-reviewer", "APPROVED", replacement.head_sha)
    monkeypatch.setattr(GitRebase, "prepare", lambda *_: pytest.fail("prepared a restack for a clean replacement"))
    tick = rig.tick(1, service=rig.make(job))
    assert tick["sweep"]["error"] is None, tick
    assert rig.forgejo.merged == [(pr.number, replacement.head_sha)]
    rows = rig.dispatch.watches.status(job)["rebases"]
    assert [(row["head_sha"], row["state"]) for row in rows] == ([(pr.head_sha, "stale")] if pending else [])


def _detached_owner(rig: Rig, *, mode: str = "implementer", apex: bool = False) -> tuple[str, str]:
    # Director-started implementers are Apex by default; PR owners in these tests are usually delegates.
    owner = commands.create_agent(
        rig.web, mode=mode, project=PROJECT, task="Implement a fix.",
        started_by=commands.CONTROL_MCP_OWNER if mode == "implementer" and not apex else None,
    )["conversation_id"]
    _tick_detached_owner(rig, rig.make(owner), 0)
    [sid] = rig.web.active_conversation_sessions(owner)
    rig.settle(sid)
    _chat_journal(rig, sid).append({"type": "command_result", "command_id": f"initial:{sid}", "status": "accepted"})
    return owner, sid


def _tick_detached_owner(rig: Rig, worker: WatchService, after: float, *, sweep: bool = True) -> None:
    worker.environ.update(SECRETS)
    login, rig.forgejo.login = rig.forgejo.login, "claude"
    try:
        tick = rig.tick(after, service=worker, sweep=sweep)
    finally:
        rig.forgejo.login = login
    assert not tick.get("fault") and not tick.get("admission_failed"), tick


def _auto_close_events(rig: Rig, owner: str) -> list[dict]:
    events = read_events(rig.web, rig.dispatch_path, EventFilters(job_id=owner, kind="lifecycle"))["events"]
    return [event for event in events if event["source"] == "conversation_auto_closed"]


def test_review_approval_squash_merges_and_closes_the_detached_owner(tmp_path: Path) -> None:
    rig, watch = _merge_watch(tmp_path)
    owner, sid = _detached_owner(rig)
    pr = _merge_pull(31, head_ref=f"arrdem/{owner}-work")
    rig.forgejo.pulls[pr.number] = pr
    Records(rig.dispatch.watches).add_branch(owner, pr.head_ref, pr.base_ref, pr.head_sha, NOW)
    # Let the first-seen window elapse before admitting a critic.
    rig.tick(0, service=watch)
    rig.tick(301, service=watch)
    assert watch.config.auto_merge_bases == (INTEGRATION,)
    assert watch.config.auto_rebase_bases == ()
    assert watch.config.auto_merge_method == "squash"
    [activation] = [row["activation_id"] for row in rig.runners.launched if row["role"] == "critic"]
    rig.web.record_pr_review(
        command_id="review", activation_id=activation, pr=pr.number, head_sha=pr.head_sha,
        verdict="approve", body="Looks good.", summary="Approved.", checks=[],
    )
    # The posted verdict triggers the merge without needing a later poll.
    rig.tick(302, service=watch, sweep=False)
    assert [p["event"] for p in rig.forgejo.posted] == ["APPROVED"]
    assert rig.forgejo.merged == [(pr.number, pr.head_sha)]
    assert rig.forgejo.merge_styles == ["squash"]
    assert rig.forgejo.deleted_merge_branches == [pr.head_ref]

    replayed = replay_review_continuation(tmp_path, watch.job_id, f"publication:{activation}")
    assert all(row["matches"] for row in replayed)
    [settle] = [row for row in replayed if row["phase"] == "settle"]
    statuses = [row for row in replayed if row["phase"] == "review_status"]
    [route] = [row for row in replayed if row["phase"] == "route"]
    [merge_receipt] = [row for row in replayed if row["phase"] == "receipt"]
    assert settle["replayed_intent"] == ["status", "repair", "answer"]
    assert statuses and all(
        row["facts"]["origin"] == "verdict" and row["replayed_intent"]["ready"] == "success" for row in statuses
    )
    assert route["facts"]["origin"] == "verdict" and route["replayed_intent"] == "integration"
    assert route["facts"]["status_attempted"] == route["facts"]["ready"] == "success"
    assert merge_receipt["facts"]["outcome"] == "merged" and merge_receipt["replayed_intent"] == "reconcile"

    # The merge itself schedules a sweep even if it happened outside a periodic poll.
    rig.tick(303, service=watch, sweep=False)
    assert rig.web.conversation(owner)["state"] == "done"
    [event] = _auto_close_events(rig, owner)
    assert event["session_id"] == sid
    assert event["detail"]["reason"] == "owned_prs_merged"
    assert event["detail"]["merged_prs"] == [pr.number]
    rig.tick(304, service=watch)
    assert _auto_close_events(rig, owner) == [event]
    [merge] = rig.dispatch.watches.status(watch.job_id)["merges"]
    assert (merge["pr"], merge["head_sha"], merge["base_ref"], merge["method"]) == (
        pr.number, pr.head_sha, INTEGRATION, "squash",
    )
    feed = read_events(rig.web, rig.dispatch_path, EventFilters(job_id=watch.job_id))["events"]
    [merged] = [event for event in feed if event["source"] == "pr_merged"]
    [review] = [event for event in feed if event["source"] == "review_result" and event["detail"]["state"] == "posted"]
    assert merged["pr_url"] and merged["id"] != review["id"]
    for event in (merged, review):
        detail = event["detail"]
        assert event["pr"] == pr.number
        assert (detail["repo"], detail["head_sha"], detail["base_ref"], detail["base_sha"]) == (
            PROJECT, pr.head_sha, pr.base_ref, pr.base_sha,
        )
    assert merged["detail"]["outcome"] == "merged"
    assert merged["detail"]["merge_commit_sha"] == sha(pr.number + 100_000) != pr.head_sha
    assert review["detail"]["verdict"] == "approve"
    assert review["detail"]["verdict_source"] == "firestorm_reviewer"
    assert "merge_commit_sha" not in review["detail"]


def test_post_verdict_failed_status_does_not_authorize_merge(tmp_path, monkeypatch):
    rig, watch = _merge_watch(tmp_path)
    pr = _merge_pull(31)
    rig.forgejo.pulls[pr.number] = pr
    rig.tick(0, service=watch)
    rig.tick(301, service=watch)
    [activation] = [row["activation_id"] for row in rig.runners.launched if row["role"] == "critic"]
    rig.web.record_pr_review(
        command_id="review",
        activation_id=activation,
        pr=pr.number,
        head_sha=pr.head_sha,
        verdict="approve",
        body="Looks good.",
        summary="Approved.",
        checks=[],
    )
    set_status = rig.forgejo.set_commit_status

    def refuse_ready(head, **fields):
        if fields["context"] == "firestorm/ready":
            raise ForgejoError("Lost publication acknowledgment", status=503)
        set_status(head, **fields)

    monkeypatch.setattr(rig.forgejo, "set_commit_status", refuse_ready)
    rig.tick(302, service=watch, sweep=False)
    assert [r.state for r in rig.forgejo.reviews(pr.number)] == ["APPROVED"]
    assert not rig.forgejo.merged
    receipts = replay_review_continuation(tmp_path, watch.job_id, f"publication:{activation}")
    [route] = [row for row in receipts if row["phase"] == "route"]
    assert route["facts"]["status_attempted"] == "success" and route["facts"]["ready"] is None
    assert route["replayed_intent"] == "wait"

    monkeypatch.setattr(rig.forgejo, "set_commit_status", set_status)
    rig.tick(303, service=watch)
    assert rig.forgejo.merged == [(pr.number, pr.head_sha)]


def test_integration_rejection_is_a_receipt_at_both_entry_points(tmp_path, monkeypatch):
    rig, watch = _merge_watch(tmp_path)
    pr = _merge_pull(31)
    rig.forgejo.pulls[pr.number] = pr
    rig.tick(0, service=watch)
    rig.tick(301, service=watch)
    [activation] = [row["activation_id"] for row in rig.runners.launched if row["role"] == "critic"]
    rig.web.record_pr_review(
        command_id="review",
        activation_id=activation,
        pr=pr.number,
        head_sha=pr.head_sha,
        verdict="approve",
        body="Looks good.",
        summary="Approved.",
        checks=[],
    )

    def needs_update(number, **options):
        assert number == pr.number and options["head_sha"] == pr.head_sha
        raise ForgejoMergeNeedsUpdate("Branch is behind", status=405)

    monkeypatch.setattr(rig.forgejo, "merge", needs_update)
    rig.tick(302, service=watch, sweep=False)
    rig.tick(303, service=watch)
    assert not rig.forgejo.merged
    assert [r.state for r in rig.forgejo.reviews(pr.number)] == ["APPROVED"]
    for entity, expected in ((f"publication:{activation}", "wait"), (f"pr:{pr.number}", "needs_update")):
        replayed = replay_review_continuation(tmp_path, watch.job_id, entity)
        [receipt] = [r for r in replayed if r["phase"] == "receipt" and r["facts"]["outcome"] == "needs_update"]
        assert receipt["matches"] and receipt["replayed_intent"] == expected


def test_merge_result_waits_for_forgejo_to_report_its_commit(tmp_path: Path, monkeypatch) -> None:
    rig, watch = _merge_watch(tmp_path)
    pr = _merge_pull(31)
    rig.forgejo.pulls[pr.number] = pr
    rig.forgejo.review(pr.number, rig.forgejo.login, "APPROVED", pr.head_sha)
    # An approval waiting on CI is neither a merge nor an operator action.
    rig.forgejo.ci_states[pr.head_sha] = "pending"
    rig.tick(0, service=watch)
    assert not rig.forgejo.merged

    original = rig.forgejo.pull

    def without_commit(number):
        return replace(original(number), merge_commit_sha=None)

    def outcomes():
        feed = read_events(rig.web, rig.dispatch_path, EventFilters(job_id=watch.job_id, kind="lifecycle"))["events"]
        return [event for event in feed if event["pr"] == pr.number]

    assert not outcomes()
    rig.forgejo.ci_states[pr.head_sha] = "success"
    monkeypatch.setattr(rig.forgejo, "pull", without_commit)
    rig.tick(1, service=watch)
    assert rig.forgejo.merged == [(pr.number, pr.head_sha)]
    assert not outcomes()
    assert rig.web.topics.pending_pr_merges(watch.config.forgejo_url, PROJECT) == {pr.number}

    monkeypatch.setattr(rig.forgejo, "pull", original)
    rig.tick(2, service=watch)
    [merged] = outcomes()
    assert merged["source"] == "pr_merged"
    assert merged["detail"]["merge_commit_sha"] == sha(pr.number + 100_000)
    assert merged["detail"]["base_sha"] == pr.base_sha
    rig.tick(3, service=watch)
    assert outcomes() == [merged]


@pytest.mark.parametrize("base_change", ["rewrite", "absorbed_commit"])
def test_base_incompatible_with_review_does_not_merge_or_restart_the_review(tmp_path: Path, base_change: str) -> None:
    rig, watch = _merge_watch(tmp_path)
    owner, _ = _detached_owner(rig)
    pr = _merge_pull(31, head_ref=f"arrdem/{owner}-work", base_sha="e" * 40)
    rig.forgejo.pulls[pr.number] = pr
    rig.forgejo.ci_states[pr.head_sha] = "pending"
    Records(rig.dispatch.watches).add_branch(owner, pr.head_ref, pr.base_ref, pr.head_sha, NOW)
    rig.tick(0, service=watch)
    rig.tick(301, service=watch)
    [launch] = [row for row in rig.runners.launched if row["role"] == "critic"]

    rig.web.record_pr_review(
        command_id="review", activation_id=launch["activation_id"], pr=pr.number, head_sha=pr.head_sha,
        verdict="approve", body="Looks good.", summary="Approved.", checks=[],
    )
    rig.tick(302, service=watch, sweep=False)
    assert [p["event"] for p in rig.forgejo.posted] == ["APPROVED"]
    assert not rig.forgejo.merged

    # A later base move cannot authorize a merge or undo a completed publication.
    current = replace(pr, base_sha="b" * 40)
    rig.forgejo.pulls[pr.number] = current
    if base_change == "absorbed_commit":
        rig.checkout.descends.update({(pr.base_sha, current.base_sha), (current.base_sha, pr.head_sha)})
    rig.forgejo.ci_states[pr.head_sha] = "success"
    rig.tick(303, service=watch)
    assert not rig.forgejo.merged
    assert [row for row in rig.runners.launched if row["role"] == "critic"] == [launch]


_PANEL_BLOCKER = {
    "severity": "P1", "file": "worker.py", "line": 14, "title": "Duplicate write",
    "claim": "Retry repeats a completed write.", "reproduction": "Fail acknowledgement after commit.",
}


def _record_panel_report(rig, pr, launch, *, findings=()):
    rig.web.record_pr_review(
        command_id="report", activation_id=launch["activation_id"], pr=pr.number, head_sha=pr.head_sha,
        verdict="no_verdict", body="Report.", summary="Report.", checks=[],
        report={"lens": "logic", "verdict_hint": "approve", "summary": "Reviewed.", "findings": list(findings)},
    )


@pytest.mark.parametrize("changed_patch", [False, True])
def test_review_base_advance_only_authorizes_repair_for_the_same_patch(
    tmp_path: Path,
    monkeypatch,
    changed_patch: bool,
) -> None:
    rig, watch = _merge_watch(tmp_path, panel=True)
    owner, _ = _detached_owner(rig)
    pr = _merge_pull(31, head_ref=f"arrdem/{owner}-work")
    rig.forgejo.pulls[pr.number] = pr
    rig.tick(0, service=watch)
    rig.web.register_pr_ownership(watch.config.repo_key, pr, owner)
    rig.tick(301, service=watch)
    [launch] = [row for row in rig.runners.launched if row["role"] == "critic"]

    current = replace(pr, base_sha="b" * 40)
    rig.checkout.descends.add((pr.base_sha, current.base_sha))
    if changed_patch:
        rig.checkout.descends.add((current.base_sha, current.head_sha))
    post = rig.forgejo.post_review

    def advance_during_post(*args, **kwargs):
        # Move after the last review check: repair must independently revalidate the posted verdict.
        result = post(*args, **kwargs)
        rig.forgejo.pulls[pr.number] = current
        return result

    monkeypatch.setattr(rig.forgejo, "post_review", advance_during_post)
    _record_panel_report(rig, pr, launch, findings=[_PANEL_BLOCKER])
    rig.tick(302, service=watch, sweep=False)
    assert [p["event"] for p in rig.forgejo.posted] == ["REQUEST_CHANGES"]
    [posted] = rig.forgejo.reviews(pr.number)
    route = rig.web.q.repair_decision(repo=watch.config.repo_key, publication=f"pr:{pr.number}:review:{posted.id}")
    assert json.loads(route.decision)["action"] == ("ignore" if changed_patch else "enqueue_repair"), route
    repairs = rig.web.q.outstanding_pr_repairs(repo=watch.config.repo_key).fetchall()
    if changed_patch:
        assert not repairs
    else:
        [repair] = repairs
        assert (repair.base_sha, repair.validated_base_sha) == (pr.base_sha, current.base_sha)


@pytest.mark.parametrize("moved", [False, True])
def test_panel_retries_repair_validation_without_reposting(tmp_path: Path, monkeypatch, moved: bool) -> None:
    rig, watch = _merge_watch(tmp_path, panel=True)
    owner, session = _detached_owner(rig)
    pr = _merge_pull(31, head_ref=f"arrdem/{owner}-work")
    rig.forgejo.pulls[pr.number] = pr
    rig.tick(0, service=watch)
    rig.web.register_pr_ownership(watch.config.repo_key, pr, owner)
    rig.tick(301, service=watch)
    [launch] = [row for row in rig.runners.launched if row["role"] == "critic"]
    pull_live, failures = rig.forgejo.pull, []

    def unavailable_once(number):
        if rig.forgejo.posted and not failures:
            failures.append(number)
            raise ForgejoError("GET pull -> 503", status=503)
        return pull_live(number)

    monkeypatch.setattr(rig.forgejo, "pull", unavailable_once)
    _record_panel_report(rig, pr, launch, findings=[_PANEL_BLOCKER])
    rig.tick(302, service=watch, sweep=False)
    assert failures == [pr.number]
    assert watch.work.workflows.run(pr).state == "posted"
    assert not rig.web.pending_session_messages(session)

    if moved:
        current = replace(pr, base_sha="b" * 40)
        rig.checkout.descends.update({(pr.base_sha, current.base_sha), (current.base_sha, pr.head_sha)})
        rig.forgejo.pulls[pr.number] = current
    # Reload the publisher and let its backstop recheck the durable route without a new trigger.
    watch = rig.make(watch.job_id)
    watch.environ.update(SECRETS)
    delivery = ReviewRepairDelivery(
        rig.web, watch.store, rig.runners.root, environ=SECRETS,
        forge=lambda *_: rig.forgejo, messenger=rig.runners.messenger,
    )
    for when in (320, 340):
        tick = rig.tick(when, service=watch, sweep=False)
        assert not tick["sweep"] or tick["sweep"]["error"] is None, tick
        asyncio.run(delivery.run_once(now=NOW + timedelta(seconds=when)))
    assert [post["event"] for post in rig.forgejo.posted] == ["REQUEST_CHANGES"]
    assert len(rig.runners.messages.get(session, ())) == (0 if moved else 1)
    [posted] = rig.forgejo.reviews(pr.number)
    route = rig.web.q.repair_decision(repo=watch.config.repo_key, publication=f"pr:{pr.number}:review:{posted.id}")
    assert json.loads(route.decision)["action"] == ("ignore" if moved else "enqueue_repair")


@pytest.mark.parametrize("panel", [False, True])
@pytest.mark.parametrize("base_change", ["rewrite", "absorbed_commit", "unchanged_patch"])
def test_supervisor_only_lands_a_firestorm_approval_for_a_compatible_snapshot(
    tmp_path: Path, panel: bool, base_change: str,
) -> None:
    rig, watch = _merge_watch(tmp_path, panel=panel)
    rig.forgejo.login = "claude"
    prime = rig.start()
    rig.ask(prime, "create_branch", branch=WORKING)
    rig.ask(prime, "spawn_task", title="Task", brief="b", base=WORKING)
    rig.tick(5)
    rig.forgejo.login = "claude-reviewer"
    pr = _merge_pull(31, head_ref="arrdem/sv-netauth-1-task", base_ref=WORKING, base_sha="e" * 40)
    rig.forgejo.pulls[pr.number] = pr
    rig.tick(10, service=watch)
    assert not [launch for launch in rig.runners.launched if launch["role"] == "critic"]
    assert rig.web.q.pr_owner(repo=watch.config.repo_key, pr_number=pr.number) is None

    # Complete the real mender outcome path before the review watch can use its assignment.
    [worker] = [launch for launch in rig.runners.launched if launch["role"] == "mender"]
    rig.web.record_repair(
        command_id="task-opened", activation_id=worker["activation_id"], span=1,
        outcome="pull_request", pr=pr.number, summary="Opened for review", root_cause="test", evidence=[],
    )
    rig.forgejo.login = "claude"
    assert rig.tick(11, sweep=False)["collected"][0]["state"] == "opened"
    claim = rig.web.q.pr_owner(repo=watch.config.repo_key, pr_number=pr.number)
    assert (claim.owner_job_id, claim.origin_task) == ("sv-netauth", 1)
    rig.forgejo.login = "claude-reviewer"
    rig.tick(311, service=watch)
    [launch] = [launch for launch in rig.runners.launched if launch["role"] == "critic"]

    if panel:
        _record_panel_report(rig, pr, launch)
    else:
        rig.web.record_pr_review(
            command_id="review", activation_id=launch["activation_id"], pr=pr.number, head_sha=pr.head_sha,
            verdict="approve", body="Looks good.", summary="Approved.", checks=[],
        )
    rig.tick(312, service=watch, sweep=False)
    assert [p["event"] for p in rig.forgejo.posted] == ["APPROVED"]
    assert not rig.forgejo.merged  # The review watch doesn't own this base.
    current = replace(pr, base_sha="b" * 40)
    rig.forgejo.pulls[pr.number] = current
    if base_change != "rewrite":
        rig.checkout.descends.add((pr.base_sha, current.base_sha))
    if base_change == "absorbed_commit":
        rig.checkout.descends.add((current.base_sha, current.head_sha))
    rig.tick(313)
    if base_change != "unchanged_patch":
        assert not rig.forgejo.merged
        # An independent approval for the current patch can still authorize the merge.
        rig.forgejo.review(pr.number, "human-reviewer", "APPROVED", pr.head_sha)
        rig.tick(314)
    assert rig.forgejo.merged == [(pr.number, pr.head_sha)]


@pytest.mark.parametrize(
    ("panel", "proof", "carries", "applied_before_upgrade"),
    [
        (True, "same_patch", True, False),
        (True, "different_fork", False, False),
        (True, "base_absorbed_commits", False, False),
        (True, "old_rebase", True, False),
        (False, "refreshed_working_branch", True, False),
        (False, "different_fork", False, False),
        (True, "same_patch", True, True),
        (True, "different_fork", False, True),
    ],
)
def test_supervisor_and_review_watch_agree_on_carried_approvals(
    tmp_path: Path, monkeypatch, panel: bool, proof: str, carries: bool, applied_before_upgrade: bool,
) -> None:
    # The turn chart from before the dispatcher upgrade (e17976d0). Only bundle construction
    # sees this source; all subsequent sweeps run the new dispatcher against the already-applied bundle.
    previous_turn = FIXTURE.parent / "review_upgrade" / "review_turn.star"
    resolve_label = stormfile.resolve_label

    def previous_label(label, *args, **kwargs):
        if label in {"@firestorm//defs:review_turn.star", "//projects/firestorm/defs:review_turn.star"}:
            return previous_turn
        source = resolve_label(label, *args, **kwargs)
        if label in {"@firestorm//defs:minions.star", "//projects/firestorm/defs:minions.star"}:
            # Model a bundle pinned before the intake and sweep policy slots existed, not a
            # newly built bundle mixing current policy modules with the historical turn source.
            later_slots = ('"review_status":', '"turn_compat":', '"review_sweep":')
            old = tmp_path / "minions.star"
            old.write_text("".join(
                line.replace('storm.graph_ref("@firestorm//defs:review_turn.star"',
                             'storm.machine_ref("@firestorm//defs:review_turn.star"')
                for line in source.read_text().splitlines(keepends=True)
                if not any(slot in line for slot in later_slots)
            ))
            return old
        return source

    with monkeypatch.context() as build:
        if applied_before_upgrade:
            build.setattr(stormfile, "resolve_label", previous_label)
            build.setattr(f"{__name__}.build_stormfile", build_saved_fixture)
        rig, watch = _merge_watch(tmp_path, panel=panel)
    rig.forgejo.login = "claude"
    prime = rig.start()
    rig.ask(prime, "create_branch", branch=WORKING)
    rig.tick(5)
    rig.forgejo.login = "claude-reviewer"
    reviewed_patch_base = "e" * 40  # FakeCheckout's common ancestor when the base tip is not on the PR head.
    original = _merge_pull(
        31, head_ref="arrdem/sv-netauth-1-task", base_ref=WORKING, base_sha=reviewed_patch_base if panel else "a" * 40,
    )
    rig.forgejo.pulls[original.number] = original
    rig.tick(10, service=watch)
    if applied_before_upgrade:
        assert json.loads(watch.bound.review.turns.scope_chart.definition)["source"] == previous_turn.read_text()
    rig.tick(311, service=watch)
    [launch] = [launch for launch in rig.runners.launched if launch["role"] == "critic"]
    if panel:
        _record_panel_report(rig, original, launch)
    else:
        rig.web.record_pr_review(
            command_id="review", activation_id=launch["activation_id"], pr=original.number, head_sha=original.head_sha,
            verdict="approve", body="Looks good.", summary="Approved.", checks=[],
        )
    rig.tick(312, service=watch, sweep=False)
    [posted] = rig.forgejo.reviews(original.number)
    assert posted.state == "APPROVED" and ("<!-- firestorm-workflow:" in posted.body) == panel
    if not panel:
        case = rig.dispatch.watches.q.watch_case(activation_id=launch["activation_id"])
        assert case.state == "posted" and case.review_id == posted.id and case.patch_base_sha == reviewed_patch_base

    rebased = replace(original, base_sha="b" * 40, head_sha="c" * 40)
    current = rebased if proof != "base_absorbed_commits" else replace(rebased, base_sha="d" * 40)
    rig.checkout.descends.add((current.base_sha, current.head_sha))
    if proof != "refreshed_working_branch":
        rig.checkout.descends.add((original.base_sha, rebased.base_sha))
    else:
        assert rig.checkout.merge_base(original.base_sha, current.base_sha) != original.base_sha
    rig.forgejo.pulls[current.number] = current
    rig.forgejo.ci_states[current.head_sha] = "success"
    config, q = rig.service.config, rig.dispatch.watches.q
    key = dict(watch_id=config.id, pr=current.number, head_sha=original.head_sha, base_sha=rebased.base_sha)
    q.remember_rebase(**key, span=1, updated_at=NOW.isoformat())
    if proof != "old_rebase":
        fork = "f" * 40 if proof == "different_fork" else reviewed_patch_base
        q.remember_rebase_fork(**key, fork_sha=fork)
    q.finish_rebase(**key, state="published", detail="pushed", updated_at=NOW.isoformat(), activation_id=None)
    q.record_rebase_publication(**key, repo_key=config.repo_key, new_head_sha=rebased.head_sha, patch_equivalent=1)

    fallback_checks = []

    def compare_patches(reviewed, live):
        fallback_checks.append((reviewed, live))
        return proof == "old_rebase"

    monkeypatch.setattr(rig.checkout, "review_patches_match", compare_patches, raising=False)

    def sweep_review():
        rig.tick(313, service=watch)
        rig.tick(614, service=watch)
        return [item["task_ref"] for item in rig.runners.launched if item["role"] == "critic"]

    original_ref = f"pr:{original.number}@{original.head_sha}"
    if carries:
        assert sweep_review() == [original_ref]
        rig.tick(615)
        assert rig.forgejo.merged == [(current.number, current.head_sha)]
    else:
        rig.tick(313)
        assert not rig.forgejo.merged
        assert sweep_review() == [original_ref, f"pr:{current.number}@{current.head_sha}"]
    if proof in {"same_patch", "refreshed_working_branch"}:
        assert not fallback_checks
    else:
        assert set(fallback_checks) == {((reviewed_patch_base, original.head_sha), (current.base_sha, current.head_sha))}


@pytest.mark.parametrize("compatible", [False, True])
def test_supervised_panel_change_request_requires_the_reviewed_patch(tmp_path: Path, compatible: bool) -> None:
    rig, watch = _merge_watch(tmp_path, panel=True)
    rig.forgejo.login = "claude"
    _opened(rig, rig.start())
    [original] = rig.forgejo.pulls.values()
    rig.forgejo.login = "claude-reviewer"
    rig.tick(100, service=watch)
    rig.tick(401, service=watch)
    [launch] = [launch for launch in rig.runners.launched if launch["role"] == "critic"]

    _record_panel_report(rig, original, launch, findings=[_PANEL_BLOCKER])
    rig.tick(402, service=watch, sweep=False)
    assert [post["event"] for post in rig.forgejo.posted] == ["REQUEST_CHANGES"]

    current = replace(original, base_sha="b" * 40)
    rig.checkout.descends.add((original.base_sha, current.base_sha))
    if not compatible:
        # The base brought in a prefix of the reviewed commits, leaving a smaller but clean patch.
        rig.checkout.descends.add((current.base_sha, current.head_sha))
    rig.forgejo.pulls[current.number] = current

    tasks = rig.service.work.tasks
    rig.tick(403)
    if compatible:
        [case] = tasks.running()
        assert case.kind == "follow_up" and case.needs == "changes_requested"
    else:
        assert not tasks.running()
        rig.forgejo.ci_states[current.head_sha] = "failure"
        rig.tick(404 + rig.service.config.policy.verdict_wait_seconds)
        [case] = tasks.running()
        assert case.kind == "follow_up" and case.needs == "ci_failing"
        assert _PANEL_BLOCKER["title"] not in rig.runners.prompts[case.activation_id]


def test_merge_sweep_requires_the_latest_exact_head_approval_and_an_eligible_pull(tmp_path: Path) -> None:
    rig, watch = _merge_watch(tmp_path)
    conflict = _merge_pull(10, mergeable=False)
    draft = _merge_pull(11, draft=True)
    wip = _merge_pull(12, title="WIP: not ready")
    trunk = _merge_pull(13, base_ref="trunk")
    not_allowed = _merge_pull(14, base_ref="arrdem/other")
    superseded = _merge_pull(15)
    foreign = _merge_pull(16)
    for pr in (conflict, draft, wip, trunk, not_allowed, superseded, foreign):
        rig.forgejo.pulls[pr.number] = pr
        login = "other-reviewer" if pr == foreign else rig.forgejo.login
        rig.forgejo.review(pr.number, login, "APPROVED", pr.head_sha)
    rig.forgejo.review(superseded.number, rig.forgejo.login, "REQUEST_CHANGES", superseded.head_sha)
    rig.tick(0, service=watch)
    assert not rig.forgejo.merge_styles

    rebased = replace(conflict, mergeable=True, head_sha="a" * 40)
    rig.forgejo.pulls[conflict.number] = rebased
    rig.tick(1, service=watch)
    assert not rig.forgejo.merge_styles

    rig.forgejo.review(rebased.number, rig.forgejo.login, "APPROVED", rebased.head_sha)
    rig.forgejo.refuse_merges = 1
    rig.tick(2, service=watch)
    assert not rig.forgejo.merged
    rig.tick(3, service=watch)
    assert rig.forgejo.merged == [(rebased.number, rebased.head_sha)]


def test_merge_rechecks_the_live_base_and_trusted_ref(tmp_path: Path, monkeypatch) -> None:
    rig, watch = _merge_watch(tmp_path)
    pr = _merge_pull(31)
    rig.forgejo.pulls[pr.number] = pr
    rig.forgejo.review(pr.number, rig.forgejo.login, "APPROVED", pr.head_sha)
    monkeypatch.setattr(rig.forgejo, "pull", lambda _number: replace(pr, base_ref="trunk"))
    rig.tick(0, service=watch)
    assert not rig.forgejo.merge_styles

    object.__setattr__(watch.config, "auto_merge_bases", ("trunk",))
    with pytest.raises(ValueError, match="auto_merge_bases.*trunk"):
        watch.work._maybe_auto_merge(pr, NOW)
    assert not rig.forgejo.merge_styles


def test_dry_run_does_not_merge_an_already_approved_pull(tmp_path: Path) -> None:
    rig, watch = _merge_watch(tmp_path, dry_run=True)
    pr = _merge_pull(31)
    rig.forgejo.pulls[pr.number] = pr
    rig.forgejo.review(pr.number, rig.forgejo.login, "APPROVED", pr.head_sha)
    rig.tick(0, service=watch)
    assert not rig.forgejo.merge_styles


@pytest.mark.parametrize("second_merged", [False, True])
def test_observed_terminal_pulls_close_each_owner_independently(tmp_path: Path, second_merged: bool) -> None:
    rig, watch = _merge_watch(tmp_path)
    owner, _ = _detached_owner(rig)
    other, _ = _detached_owner(rig)
    first = _merge_pull(31, base_ref="trunk", head_ref=f"arrdem/{owner}-work")
    second = _merge_pull(32, base_ref="trunk", head_ref="arrdem/custom-branch")
    unmerged = _merge_pull(33, base_ref="trunk", head_ref=f"arrdem/{other}-work")
    fork = _merge_pull(34, base_ref="trunk", head_ref=first.head_ref, head_repo="fork/source")
    repo = f"https://git.tirefireind.us/{PROJECT}"
    for pr, job in ((first, owner), (second, owner), (unmerged, other)):
        rig.web.register_pr_ownership(repo, pr, job)
    rig.forgejo.pulls.update({pr.number: pr for pr in (first, second, unmerged, fork)})
    rig.tick(0, service=watch)
    rig.forgejo.pulls[first.number] = replace(first, state="closed", merged=True)
    rig.forgejo.close_pull(unmerged.number)
    rig.tick(1, service=watch)
    assert rig.web.conversation(owner)["state"] == "running"
    assert rig.web.conversation(other)["state"] == "done"

    rig.forgejo.pulls[second.number] = replace(second, state="closed", merged=second_merged)
    Records(rig.dispatch.watches).event(owner, "Routine review update.", NOW, ambient=True)
    rig.tick(2, service=watch)
    assert rig.web.conversation(owner)["state"] == "done"
    assert rig.web.conversation(other)["state"] == "done"
    [other_event] = _auto_close_events(rig, other)
    assert other_event["detail"]["closed_prs"] == [unmerged.number]
    [event] = _auto_close_events(rig, owner)
    expected = [first.number, second.number] if second_merged else [first.number]
    assert event["detail"]["merged_prs"] == expected
    assert not rig.forgejo.merged
    merges = rig.dispatch.watches.status(watch.job_id)["merges"]
    assert [(merge["pr"], merge["method"]) for merge in merges] == [(number, None) for number in reversed(expected)]


@pytest.mark.parametrize("blocker", [None, "hibernating", "input", "pending_trigger", "recorded_wake"])
def test_last_owned_merge_closes_a_hibernated_implementer_without_waking_it(
    tmp_path: Path, blocker: str | None,
) -> None:
    rig, watch = _merge_watch(tmp_path)
    owner, sid = _detached_owner(rig)
    [launch] = rig.runners.launched
    pr = _merge_pull(31, head_ref=f"arrdem/{owner}-work")
    rig.web.register_pr_ownership(f"https://git.tirefireind.us/{PROJECT}", pr, owner)
    rig.forgejo.pulls[pr.number] = pr
    rig.tick(1, service=watch)

    transcript = _saved_chat(tmp_path, sid)
    rig.runners.summaries[sid]["phase"] = "running"
    worker = rig.make(owner)
    worker.idle_hibernate_seconds = 1
    _tick_detached_owner(rig, worker, 2, sweep=False)
    _tick_detached_owner(rig, worker, 3, sweep=False)
    assert rig.web.console_session(sid)["status"] == "hibernating"
    if blocker != "hibernating":
        _tick_detached_owner(rig, worker, 4, sweep=False)
        assert rig.web.console_session(sid)["status"] == "hibernated"

    if blocker == "input":
        rig.web.queue_director_message(owner, sid, "follow-up", "Check the results")
    elif blocker in {"pending_trigger", "recorded_wake"}:
        rig.web.submit_watch_trigger(owner, source="console", reason="wake")
        if blocker == "recorded_wake":
            rig.web.take_watch_triggers(owner)
            assert rig.web.conversation_wake_pending(owner)

    rig.forgejo.pulls[pr.number] = replace(pr, state="closed", merged=True)
    rig.tick(5, service=watch)
    if blocker:
        assert rig.web.conversation(owner)["state"] == "running"
        assert not _auto_close_events(rig, owner)
    else:
        assert rig.web.conversation(owner)["state"] == "done"
        [event] = _auto_close_events(rig, owner)
        assert event["session_id"] == sid
        assert event["detail"]["merged_prs"] == [pr.number]
        _tick_detached_owner(rig, worker, 6, sweep=False)
        assert launch["cwd"].is_dir() and transcript.is_file()
    assert [row for row in rig.runners.launched if row["campaign_id"] == owner] == [launch]


@pytest.mark.parametrize("branch", ["arrdem/custom-feature", "HEAD", "trunk"])
def test_hibernation_records_implementer_checkout_metadata_without_granting_ownership(tmp_path: Path, branch: str) -> None:
    rig, watch = _merge_watch(tmp_path)
    owner, sid = _detached_owner(rig)
    initial = rig.checkout.checked_out_branch
    assert initial == f"arrdem/{owner}-work"
    assert rig.web.q.collected_worktree_branch(job_id=owner).workspace_branch == initial
    rig.checkout.checked_out_branch = branch
    _saved_chat(tmp_path, sid)
    rig.runners.summaries[sid]["phase"] = "running"
    worker = rig.make(owner)
    worker.idle_hibernate_seconds = 1
    for at in (2, 3, 4):
        _tick_detached_owner(rig, worker, at, sweep=False)

    pr = _merge_pull(31, head_ref=branch)
    rig.forgejo.pulls[pr.number] = pr
    assert not rig.tick(5, service=watch).get("fault")
    repo = watch.config.repo_key
    assert rig.web.console_session(sid)["status"] == "hibernated"
    expected = initial if branch in {"HEAD", "trunk"} else branch
    assert rig.web.q.collected_worktree_branch(job_id=owner).workspace_branch == expected
    assert rig.web.q.pr_owner(repo=repo, pr_number=pr.number) is None
    assert rig.dispatch.watches.branch_owner(rig.web, repo, PROJECT, initial) == owner


@pytest.mark.parametrize("merged", [False, True])
def test_registered_pr_finishing_before_the_custom_branch_parks_still_closes_its_owner(tmp_path: Path, merged: bool) -> None:
    rig, watch = _merge_watch(tmp_path)
    owner, sid = _detached_owner(rig)
    _saved_chat(tmp_path, sid)
    summary = rig.runners.summaries[sid]
    summary.update(phase="running", is_streaming=True)
    rig.checkout.checked_out_branch = branch = "arrdem/custom-feature"
    pr = _merge_pull(31, head_ref=branch)
    unrelated = _merge_pull(30, head_ref=branch, state="closed")
    assert not rig.tick(0, service=watch).get("fault")
    repo = watch.config.repo_key
    rig.web.register_pr_ownership(repo, pr, owner)
    rig.forgejo.pulls.update({pr.number: pr, unrelated.number: unrelated})
    assert not rig.tick(1, service=watch).get("fault")
    assert rig.web.q.pr_owner(repo=repo, pr_number=pr.number).owner_job_id == owner
    assert rig.web.q.pr_owner(repo=repo, pr_number=unrelated.number) is None

    rig.forgejo.pulls[pr.number] = replace(pr, state="closed", merged=merged)
    assert not rig.tick(2, service=watch).get("fault")
    assert rig.web.conversation(owner)["state"] == "running"
    assert not _auto_close_events(rig, owner)

    summary["is_streaming"] = False
    worker = rig.make(owner)
    worker.idle_hibernate_seconds = 1
    for at in (3, 4, 5):
        _tick_detached_owner(rig, worker, at, sweep=False)
    assert rig.web.console_session(sid)["status"] == "hibernated"
    assert not rig.tick(6, service=watch).get("fault")
    assert rig.web.conversation(owner)["state"] == "done"
    [event] = _auto_close_events(rig, owner)
    assert event["session_id"] == sid
    assert event["detail"]["merged_prs" if merged else "closed_prs"] == [pr.number]


@pytest.mark.parametrize("stay_on_branch", [False, True])
def test_inspecting_an_unassigned_pull_does_not_claim_it_or_close_the_conversation(
    tmp_path: Path, stay_on_branch: bool,
) -> None:
    rig, watch = _merge_watch(tmp_path)
    pr = _merge_pull(31, author="human", head_ref="arrdem/another-feature")
    rig.forgejo.pulls[pr.number] = pr
    assert not rig.tick(0, service=watch).get("fault")
    owner, sid = _detached_owner(rig)
    initial = rig.checkout.checked_out_branch
    rig.checkout.checked_out_branch = pr.head_ref
    _saved_chat(tmp_path, sid)
    rig.runners.summaries[sid].update(phase="running", is_streaming=True)
    assert not rig.tick(1, service=watch).get("fault")

    if not stay_on_branch:
        rig.checkout.checked_out_branch = initial
    rig.runners.summaries[sid]["is_streaming"] = False
    worker = rig.make(owner)
    worker.idle_hibernate_seconds = 1
    for at in (2, 3, 4):
        _tick_detached_owner(rig, worker, at, sweep=False)

    assert rig.web.console_session(sid)["status"] == "hibernated"
    expected = pr.head_ref if stay_on_branch else initial
    assert rig.web.q.collected_worktree_branch(job_id=owner).workspace_branch == expected
    assert not rig.tick(5, service=watch).get("fault")
    rig.forgejo.pulls[pr.number] = replace(pr, state="closed", merged=True)
    assert not rig.tick(6, service=watch).get("fault")
    assert rig.web.q.pr_owner(repo=watch.config.repo_key, pr_number=pr.number) is None
    assert rig.web.conversation(owner)["state"] == "running"
    assert not _auto_close_events(rig, owner)


@pytest.mark.parametrize("conflict", ["conversation", "storm", "open-pr"])
def test_hibernation_does_not_take_another_jobs_branch(tmp_path: Path, conflict: str) -> None:
    rig, _ = _merge_watch(tmp_path)
    owner, sid = _detached_owner(rig)
    branch = "arrdem/other-work"
    forge = "https://git.tirefireind.us"
    repo = f"{forge}/{PROJECT}"
    other = "other-job"
    if conflict == "conversation":
        other = commands.create_agent(rig.web, mode="implementer", project=PROJECT, task="Other work.")["conversation_id"]
        Records(rig.dispatch.watches).add_branch(other, branch, "trunk", sha(1), NOW)
    else:
        rig.web.register_bundle_job(other, "Other work", f"goal:{PROJECT}", project=PROJECT, forge=forge)
        if conflict == "storm":
            Records(rig.dispatch.watches).add_branch(other, branch, "trunk", sha(1), NOW)
        else:
            rig.web.register_pr_ownership(repo, _merge_pull(31, head_ref=branch), other)

    rig.checkout.checked_out_branch = branch
    _saved_chat(tmp_path, sid)
    rig.runners.summaries[sid]["phase"] = "running"
    worker = rig.make(owner)
    worker.idle_hibernate_seconds = 1
    for at in (2, 3, 4):
        _tick_detached_owner(rig, worker, at, sweep=False)
    assert rig.web.console_session(sid)["status"] == "hibernated"
    assert rig.web.q.collected_worktree_branch(job_id=owner).workspace_branch == f"arrdem/{owner}-work"
    if conflict != "open-pr":
        assert rig.dispatch.watches.branch_owner(rig.web, repo, PROJECT, branch) == other


@pytest.mark.parametrize("merged", [False, True])
def test_direct_conversation_publication_is_tracked_before_review(tmp_path: Path, merged: bool) -> None:
    rig, watch = _merge_watch(tmp_path)
    owner, sid = _detached_owner(rig)
    worker = rig.make(owner)
    branch = "arrdem/custom-topic"
    rig.ask(sid, "create_branch", branch=branch)
    _tick_detached_owner(rig, worker, 1)

    # PRs created in Forgejo directly, not via a Firestorm open/register command.
    pr = _merge_pull(31, head_ref=branch, draft=True)
    other = _merge_pull(32, head_ref=branch, author="another-author", draft=True)
    rig.forgejo.pulls.update({pr.number: pr, other.number: other})
    rig.settle(sid)
    _tick_detached_owner(rig, worker, 2)
    repo = worker.config.repo_key
    assert rig.web.q.pr_owner(repo=repo, pr_number=pr.number).owner_job_id == owner

    rig.forgejo.pulls[pr.number] = replace(pr, state="closed", merged=merged)
    rig.settle(sid)
    rig.tick(3, service=watch)
    assert not rig.web.q.pr_owner(repo=repo, pr_number=other.number)
    assert rig.web.conversation(owner)["state"] == "done"
    [event] = _auto_close_events(rig, owner)
    assert event["detail"]["merged_prs"] == ([pr.number] if merged else [])
    if not merged:
        assert event["detail"]["closed_prs"] == [pr.number]


@pytest.mark.parametrize("second_pr", [False, True])
def test_closed_owned_pull_allows_auto_close_only_when_every_pull_is_terminal(tmp_path: Path, second_pr: bool) -> None:
    rig, watch = _merge_watch(tmp_path)
    owner, sid = _detached_owner(rig)
    pr = _merge_pull(31, head_ref=f"arrdem/{owner}-work")
    other = _merge_pull(32, head_ref=f"arrdem/{owner}-work")
    rig.forgejo.pulls[pr.number] = pr
    if second_pr:
        rig.forgejo.pulls[other.number] = other
    assert not rig.tick(1, service=watch).get("fault")
    rig.forgejo.pulls[pr.number] = replace(pr, state="closed")
    assert not rig.tick(2, service=watch).get("fault")
    if second_pr:
        assert rig.web.conversation(owner)["state"] == "running"
        assert not _auto_close_events(rig, owner)
        rig.forgejo.pulls[other.number] = replace(other, state="closed", merged=True)
        assert not rig.tick(3, service=watch).get("fault")
    assert rig.web.conversation(owner)["state"] == "done"
    [event] = _auto_close_events(rig, owner)
    assert event["session_id"] == sid
    assert event["detail"]["reason"] == "owned_prs_terminal"
    assert event["detail"]["closed_prs"] == [pr.number]
    assert event["detail"]["merged_prs"] == ([other.number] if second_pr else [])


@pytest.mark.parametrize("first_merged", [False, True])
def test_reopened_conversation_stays_open_until_a_new_owned_outcome(tmp_path: Path, first_merged: bool) -> None:
    rig, watch = _merge_watch(tmp_path)
    owner, previous = _detached_owner(rig)
    repo = f"https://git.tirefireind.us/{PROJECT}"
    first = _merge_pull(31, head_ref=f"arrdem/{owner}-work", state="closed", merged=first_merged)
    rig.web.register_pr_ownership(repo, first, owner)
    rig.forgejo.pulls[first.number] = first
    rig.tick(1, service=watch)
    assert rig.web.conversation(owner)["state"] == "done"

    worker = rig.make(owner)
    _tick_detached_owner(rig, worker, 2)
    rig.web.reopen_conversation(owner)
    _tick_detached_owner(rig, worker, 3)
    [resumed] = rig.web.active_conversation_sessions(owner)
    assert resumed != previous and rig.runners.summaries[resumed]["agent_phase"] == "idle"

    rig.tick(4, service=watch)
    assert rig.web.conversation(owner)["state"] == "running"
    assert len(_auto_close_events(rig, owner)) == 1

    second = _merge_pull(32, head_ref=first.head_ref)
    rig.web.register_pr_ownership(repo, second, owner)
    rig.forgejo.pulls[second.number] = replace(second, state="closed", merged=True)
    rig.tick(5, service=watch)
    assert rig.web.conversation(owner)["state"] == "done"
    assert len(_auto_close_events(rig, owner)) == 2


@pytest.mark.parametrize("blocker", ["turn", "tool", "input", "consultation", "supervisor_wake", "timer", "no_runner"])
def test_reconciliation_retries_merged_owner_only_once_it_is_idle(tmp_path: Path, blocker: str) -> None:
    rig, watch = _merge_watch(tmp_path)
    owner, sid = _detached_owner(rig)
    pr = _merge_pull(31, head_ref=f"arrdem/{owner}-work")
    rig.web.register_pr_ownership(f"https://git.tirefireind.us/{PROJECT}", pr, owner)
    # Merged before the first review sweep: only the ownership ledger knows to look for it.
    rig.forgejo.pulls[pr.number] = replace(pr, state="closed", merged=True)
    summary = rig.runners.summaries[sid]
    if blocker == "turn":
        summary.update(agent_phase="running", is_streaming=True)
    elif blocker == "tool":
        summary.update(active_tools=1)
    elif blocker == "input":
        rig.web.queue_director_message(owner, sid, "follow-up", "Check the results")
    elif blocker == "consultation":
        with rig.web.db:
            rig.web.q.open_consultation(
                id="consult",
                job_id=owner,
                session_id=sid,
                state="awaiting_owner",
                revision=1,
                title="Check results",
                question="Do the results match?",
                decision_needed="",
                understanding="",
                options="[]",
                unresolved_reason="",
                evidence_refs="[]",
                blocked_scope="",
                independent_work="[]",
                affected_assignments="[]",
            )
    elif blocker == "supervisor_wake":
        Records(rig.dispatch.watches).event(owner, "Report the review result.", NOW)
    elif blocker == "timer":
        rig.web.schedule_agent_wake(sid, "wake", 10, "Check the merged PR", "merge", now=NOW)
    else:
        del rig.runners.summaries[sid]
    rig.tick(1, service=watch)
    assert rig.web.conversation(owner)["state"] == "running"
    assert not _auto_close_events(rig, owner)

    if blocker == "turn":
        rig.settle(sid)
    elif blocker == "tool":
        summary.update(active_tools=0)
    elif blocker == "input":
        assert rig.web.claim_session_message("follow-up", session_id=sid)
        rig.web.finish_session_message_delivery("follow-up", "accepted")
        rig.settle(sid)
    elif blocker == "consultation":
        rig.web.answer_consultation_durable(
            job_id=owner, consultation_id="consult", expected_revision=1, key="ignore-consult", message="", ignore=True
        )
        with rig.web.db:
            rig.web.q.set_reply_status(status="accepted", idempotency_key="ignore:consult")
        rig.settle(sid)
    elif blocker == "supervisor_wake":
        _tick_detached_owner(rig, rig.make(owner), 1.5)
        assert "Report the review result." in rig.told(sid)
        rig.settle(sid)
    elif blocker == "timer":
        assert rig.web.cancel_agent_wake(sid, "cancel", "merge")["cancelled"]
    else:
        rig.runners.summaries[sid] = summary
    rig.tick(2, service=watch)
    assert rig.web.conversation(owner)["state"] == "done"
    assert len(_auto_close_events(rig, owner)) == 1


@pytest.mark.parametrize("apex_in_options", [True, False], ids=["options", "top-level"])
@pytest.mark.parametrize("merged", [True, False], ids=["merged", "closed"])
def test_idle_implementer_apex_survives_its_last_owned_pr(tmp_path: Path, apex_in_options: bool, merged: bool) -> None:
    rig, watch = _merge_watch(tmp_path)
    owner, sid = _detached_owner(rig, apex=True)
    assert commands.job_settings(rig.web, owner).apex
    if not apex_in_options:
        launch = rig.web.conversation_configuration(owner)
        launch["apex"] = launch["options"].pop("apex")
        with rig.web.q.transaction() as tx:
            tx.update_conversation_launch(id=owner, launch=json.dumps(launch))
    assert not rig.web.q.conversation_has_open_children(job_id=owner)

    pr = _merge_pull(31, head_ref=f"arrdem/{owner}-work")
    repo = f"https://git.tirefireind.us/{PROJECT}"
    rig.web.register_pr_ownership(repo, pr, owner)
    terminal = rig.forgejo.pulls[pr.number] = replace(pr, state="closed", merged=merged)
    rig.tick(1, service=watch)
    state = "merged" if merged else "closed"
    assert rig.web.q.pr_owner(repo=repo, pr_number=pr.number).state == state
    assert rig.web.has_pr_status_wake(repo, terminal, state)
    assert rig.web.conversation(owner)["state"] == "running"
    assert not rig.web.close_conversation(owner, idle_sessions=(sid,), auto_close_at=NOW)
    assert not _auto_close_events(rig, owner)
    assert rig.web.close_conversation(owner, idle_sessions=(sid,))  # Director close is unaffected.


def test_merged_implementer_waits_for_its_child_storm_before_auto_close(tmp_path: Path) -> None:
    rig, watch = _merge_watch(tmp_path)
    owner, sid = _detached_owner(rig)
    assert not commands.job_settings(rig.web, owner).apex
    child = commands.create_supervisor(
        rig.web, name="child", title="Child", goal="Finish follow-up work.",
        project=rig.web.project(PROJECT), parent_job_id=owner,
    )["job_id"]
    assert rig.web.job(child)["state"] == "running"
    pr = _merge_pull(31, head_ref=f"arrdem/{owner}-work")
    repo = f"https://git.tirefireind.us/{PROJECT}"
    rig.web.register_pr_ownership(repo, pr, owner)
    rig.forgejo.pulls[pr.number] = replace(pr, state="closed", merged=True)
    rig.tick(1, service=watch)
    assert rig.web.q.pr_owner(repo=repo, pr_number=pr.number).state == "merged"
    assert rig.web.conversation(owner)["state"] == "running"
    assert rig.web.job(child)["state"] == "running"
    assert not rig.web.close_conversation(owner, idle_sessions=(sid,), auto_close_at=NOW)
    assert not _auto_close_events(rig, owner)

    rig.web.set_job_state(child, "done")
    rig.tick(2, service=watch)
    assert rig.web.conversation(owner)["state"] == "done"
    [event] = _auto_close_events(rig, owner)
    assert event["session_id"] == sid
    assert event["detail"]["reason"] == "owned_prs_merged"
    assert event["detail"]["merged_prs"] == [pr.number]


def test_idle_apex_and_unowned_implementer_stay_open(tmp_path: Path) -> None:
    rig, watch = _merge_watch(tmp_path)
    apex, _ = _detached_owner(rig, mode="summit")
    implementer, _ = _detached_owner(rig)
    for number, owner in ((31, apex), (32, implementer)):
        pr = _merge_pull(number, state="closed", merged=True, head_ref=f"arrdem/{owner}-work")
        rig.forgejo.pulls[number] = pr
        if owner == apex:
            rig.web.register_pr_ownership(f"https://git.tirefireind.us/{PROJECT}", pr, owner)
    rig.tick(1, service=watch)
    for owner in (apex, implementer):
        assert rig.web.conversation(owner)["state"] == "running"
        assert not _auto_close_events(rig, owner)


def test_review_workflow_fans_out_resumes_and_routes_the_next_patch(tmp_path: Path) -> None:
    rig = Rig(tmp_path)
    project = tmp_path / "workflow_bundle"
    shutil.copytree(FIXTURE, project, copy_function=shutil.copyfile)
    stormfile = project / "Stormfile"
    text = (
        stormfile.read_text()
        .replace(
            "cl_review = review_minion(",
            """
integration = storm.actor(
    name = "integration-reviewer",
    role = "critic",
    model = storm.model("openai/gpt-6.1-sol", tier = "workhorse"),
    template = storm.prompt("prompts/review_report.md.j2"),
)
schema = storm.actor(
    name = "schema-reviewer",
    role = "schema-specialist",
    model = storm.model("openai/gpt-6.1-sol", tier = "workhorse"),
    template = storm.prompt("reviewers/schema.md.j2"),
)
cl_review = review_minion(
    workflow = storm.function("//projects/firestorm/defs:review.star", "review_workflow"),
    on_verdict = storm.function(":repair_route.star", "ignore_here"),
    max_repairs = 1,
    workflow_options = struct(
        reviewers = [
            struct(
                name = "integration", actor = integration, globs = ["src/**"],
                instructions = "Trace cross-component changes.",
            ),
            struct(
                name = "schema", actor = schema, globs = ["**/*.sql"],
                deadline = duration.minutes(2), retry = struct(attempts = 2, initial = duration.minutes(1)),
            ),
            struct(name = "frontend", actor = integration, globs = ["ui/**"]),
        ],
    ),
""",
        )
        .replace("quiet = duration.minutes(5)", "quiet = duration.minutes(0)")
    )
    stormfile.write_text(text)
    (project / "repair_route.star").write_text(
        'def ignore_here(facts):\n'
        '    if facts.pr != 31 or facts.max_repairs != 1 or facts.owner_job_id != None:\n'
        '        fail("unexpected facts")\n'
        '    return {"action": "ignore"}\n',
    )
    template = project / "reviewers" / "schema.md.j2"
    template.parent.mkdir()
    template.write_text("Review PR {{ pr }} at {{ head_sha }} for schema compatibility.")
    install(build_saved_fixture(stormfile), tmp_path, environ=SECRETS, read_1password=lambda _: True)
    template.write_text("This resource changed after the bundle was built.")
    job = applied_job(rig.web, tmp_path, "cl-review")
    candidate = pull(31, head_repo="contact-light/source", base_repo="contact-light/source")
    rig.forgejo.pulls[candidate.number] = candidate
    rig.forgejo.login = "claude-reviewer"
    original_head = candidate.head_sha
    incremental_head, uncovered_head, retry_head, invalid_head, replacement_head = [
        value * 40 for value in ("9", "8", "7", "6", "c")
    ]

    def patch(old, new):
        if (old, new) == (original_head, incremental_head):
            paths = ["src/fix.py"]
        elif new == uncovered_head:
            paths = ["docs/guide.md"]
        elif new in (retry_head, replacement_head):
            paths = ["schema.sql"]
        else:
            paths = ["schema.sql", "src/fix.py"]
        return {"from_sha": old, "to_sha": new, "files": [{"path": path, "status": "M"} for path in paths], "text": ""}

    rig.checkout.patch = patch

    def service():
        return WatchService(
            job,
            store=rig.dispatch.watches,
            web_store=rig.web,
            manager=rig.runners,
            instance_root=tmp_path,
            environ=SECRETS,
            forge=lambda _config, _token: rig.forgejo,
            checkout=lambda _config, _root: rig.checkout,
            driver=rig.runners.driver,
            messenger=rig.runners.messenger,
            runner_ready_timeout=1,
        )

    def tick(watch, seconds, *, trigger=True):
        if trigger:
            rig.web.submit_watch_trigger(job, source="test")
        snapshot = asyncio.run(watch.run_once(now=NOW + timedelta(seconds=seconds)))
        assert snapshot["sweep"]["error"] is None, snapshot
        if not trigger:
            assert snapshot["sweep"]["reason"] == "flow_replay"

    def report(activation, candidate, findings=None):
        rig.web.record_pr_review(
            command_id=f"report:{activation}",
            activation_id=activation,
            pr=candidate.number,
            head_sha=candidate.head_sha,
            verdict="no_verdict",
            body="Report.",
            summary="Report.",
            checks=[],
            report={"schema_version": 1, "findings": findings} if findings is not None else None,
        )

    watch = service()
    tick(watch, 0)
    launches = rig.runners.launched
    assert len(launches) == 2, rig.dispatch.watches.status(job)
    [first, second] = [launch["activation_id"] for launch in launches]
    prompts = [rig.runners.prompts[activation] for activation in (first, second)]
    assert any("Trace cross-component changes." in prompt for prompt in prompts)
    assert any("for schema compatibility." in prompt for prompt in prompts)
    assert all("This resource changed" not in prompt for prompt in prompts)
    assert all("firestorm_submit_review" in prompt for prompt in prompts)
    assert {launch["role"] for launch in launches} == {"critic"}
    original_run = watch.work.workflows.run(candidate)
    assert original_run.rule_key == f"31@{original_head}"
    assert original_run.supersession_group == "31"
    assert rig.forgejo.statuses[original_head, "firestorm/review"]["status"] == "pending"
    finding = {
        "severity": "P2",
        "path": "schema.sql",
        "start_line": 1,
        "end_line": 2,
        "title": "Missing validation",
        "evidence": "Old rows omit that value.",
    }
    report(first, candidate, [finding])
    old_base = candidate.base_sha
    candidate = replace(candidate, base_sha="b" * 40)
    rig.forgejo.pulls[candidate.number] = candidate
    rig.checkout.descends.add((old_base, candidate.base_sha))
    before_local = rig.checkout.local_pull
    base_checks = []

    def observe_base(head, base):
        base_checks.append((head, base))
        return before_local(head, base)

    rig.checkout.local_pull = observe_base
    tick(watch, 6, trigger=False)
    assert not rig.forgejo.posted
    assert watch.work.workflows.run(candidate).id == original_run.id
    assert len(launches) == 2
    assert base_checks == [(candidate.head_sha, candidate.base_sha)]  # Observe the new patch once, not per lens.
    rig.checkout.local_pull = before_local
    watch = service()
    report(second, candidate, [finding])
    post_review = rig.forgejo.post_review

    def lose_reply(*args, **kwargs):
        post_review(*args, **kwargs)
        raise ForgejoError("connection lost after the forge recorded the review")

    rig.forgejo.post_review = lose_reply
    tick(watch, 12, trigger=False)
    assert watch.work.workflows.run(candidate).state == "running"
    rig.forgejo.post_review = post_review
    watch = service()
    tick(watch, 18)
    assert watch.work.workflows.run(candidate).state == "posted"
    [published] = rig.forgejo.posted
    assert published["body"].count("Missing validation") == 1
    assert "(integration, schema)" in published["body"]
    assert rig.forgejo.statuses[original_head, "firestorm/review"]["status"] == "success"
    assert rig.forgejo.statuses[original_head, "firestorm/ready"]["status"] == "success"
    route = rig.web.q.repair_decision(repo=watch.config.repo_key, publication="pr:31:review:1")
    assert json.loads(route.decision) == {"action": "ignore"}
    assert json.loads(route.facts)["head_sha"] == original_head
    assert route.policy_revision == watch.bound.manifest_id
    assert len(launches) == 2

    candidate = replace(candidate, head_sha=incremental_head)
    rig.forgejo.pulls[candidate.number] = candidate
    rig.checkout.descends.add((original_head, candidate.head_sha))
    tick(watch, 30)
    assert len(launches) == 3
    newest = launches[-1]["activation_id"]
    assert "schema.sql" not in rig.runners.prompts[newest]
    report(newest, candidate, [])
    tick(watch, 36)
    assert len(rig.forgejo.posted) == 2
    assert rig.forgejo.posted[-1]["body"].count("Missing validation") == 1

    # Read the board after the two verdicts were published (one recovered after a lost reply).
    # The three reviewer cases are workflow reports, not three review rounds.
    merged_at = NOW + timedelta(seconds=40)
    rig.dispatch.watches.record_review_merge(job, replace(candidate, closed_at=merged_at), merged_at)
    board = scoreboard.read_scoreboard(
        rig.dispatch_path, rig.web, now=merged_at, reviews=[(job, watch.config.repo, watch.config.repo_key)]
    )
    assert [row["pr"] for row in board["landed"]] == [candidate.number]
    assert board["landed"][0]["facts"][-1] == "2 rounds"
    assert next(tile for tile in board["windowed"] if tile.label == "To first review, p50").value != "—"

    candidate = replace(candidate, head_sha=uncovered_head)
    rig.forgejo.pulls[candidate.number] = candidate
    rig.checkout.descends.add((incremental_head, uncovered_head))
    tick(watch, 42)
    uncovered = watch.work.workflows.run(candidate)
    assert uncovered.state == "no_verdict"
    assert rig.forgejo.statuses[uncovered_head, "firestorm/review"]["status"] == "error"
    assert "No reviewer matched the new changes" in json.loads(uncovered.result_json)["body"]
    assert len(launches) == 3 and len(rig.forgejo.posted) == 2

    candidate = replace(candidate, head_sha=retry_head)
    rig.forgejo.pulls[candidate.number] = candidate
    tick(watch, 60)
    assert len(launches) == 4
    stale_run = watch.work.workflows.run(candidate)
    stale_activation = launches[-1]["activation_id"]
    candidate = replace(candidate, head_sha=replacement_head)
    rig.forgejo.pulls[candidate.number] = candidate
    tick(watch, 66)
    assert rig.dispatch.watches.q.review_run_by_id(id=stale_run.id).state == "stale"
    assert rig.dispatch.watches.case(stale_activation).state == "stale"
    assert len(launches) == 5
    retry_run = watch.work.workflows.run(candidate)
    assert retry_run.id != stale_run.id

    report(launches[-1]["activation_id"], candidate)
    tick(watch, 71, trigger=False)
    tick(watch, 130, trigger=False)
    assert len(launches) == 5
    watch = service()
    tick(watch, 131, trigger=False)
    assert len(launches) == 6
    retried = launches[-1]
    assert retried["model_config"]["budget"]["max_elapsed_seconds"] == 55
    tick(watch, 186, trigger=False)
    assert rig.dispatch.watches.case(retried["activation_id"]).state == "expired"
    expired = watch.work.workflows.run(candidate)
    assert expired.state == "no_verdict"
    assert json.loads(expired.result_json)["coverage"] == [
        {"reviewer": "schema", "state": "expired", "limitations": []},
    ]
    assert len(launches) == 6 and len(rig.forgejo.posted) == 2

    candidate = replace(candidate, head_sha="a" * 40)
    rig.forgejo.pulls[candidate.number] = candidate
    tick(watch, 190)
    assert len(launches) == 8
    assert watch.work.workflows.run(candidate).state == "running"
    assert "schema.sql" in rig.runners.prompts[launches[-2]["activation_id"]]

    template.write_text("Review {{ pr }}.")
    (project / "invalid.star").write_text('def invalid(ctx): ctx.actions.await_all(["unknown-future"])\n')
    stormfile.write_text(
        text.replace('//projects/firestorm/defs:review.star", "review_workflow', ':invalid.star", "invalid')
    )
    install(build_saved_fixture(stormfile), tmp_path, environ=SECRETS, read_1password=lambda _: True)
    candidate = replace(candidate, head_sha=invalid_head)
    rig.forgejo.pulls[candidate.number] = candidate
    tick(watch, 192)
    failed = watch.work.workflows.run(candidate)
    assert failed.state == "failed"
    assert "await_all requires futures from spawn_actor" in json.loads(failed.result_json)["error"]
    tick(watch, 198)
    assert watch.work.workflows.run(candidate) == failed
    assert len(launches) == 8 and len(rig.forgejo.posted) == 2


    (project / "invalid.star").write_text("def invalid(ctx): ctx.actions.done(ctx.item.number)\n")
    corrected = build_saved_fixture(stormfile)
    install(corrected, tmp_path, environ=SECRETS, read_1password=lambda _: True)
    update = asyncio.run(watch.run_once(now=NOW + timedelta(seconds=199)))
    assert update["sweep"]["reason"] == "bundle_changed"
    recovered = watch.work.workflows.run(candidate)
    assert recovered.id != failed.id
    assert (recovered.state, recovered.manifest_id, recovered.head_sha) == (
        "done", corrected.manifest_id, failed.head_sha
    )
    prior = rig.dispatch.watches.q.review_run_by_id(id=failed.id)
    assert prior.state == "stale" and prior.result_json == failed.result_json


def test_a_conversation_model_reaches_the_project_bound_interactive_runner(tmp_path: Path, monkeypatch) -> None:
    rig = Rig(tmp_path)
    instance = rig.runners.root
    apply(instance, tmp_path)
    monkeypatch.setattr(
        rig.web,
        "projects",
        lambda: [
            {
                "name": "contact-light/source",
                "forge": "https://git.tirefireind.us",
                "clone": "ssh://forgejo@git.tirefireind.us/contact-light/source.git",
                "trusted_ref": "trunk",
            }
        ],
    )
    selected = {"provider": "openrouter", "model": "google/gemini-4-carbon", "thinking": "xhigh"}
    created = commands.create_agent(
        rig.web,
        task="Find the adapter owner.",
        mode="implementer",
        instance_root=instance,
        chat_model=selected,
    )
    assert created["kind"] == "conversation"
    assert rig.web.storm_configuration(created["job_id"]) is None
    rig.tick(0, service=rig.make(created["job_id"]))
    [launch] = rig.runners.launched
    assert {key: launch["model_config"][key] for key in selected} == selected
    assert launch["model_config"]["parameters"] == {}
    assert "max_elapsed_seconds" not in launch["model_config"]["budget"]
    assert launch["forge_file"]


def test_a_new_chat_launches_with_its_compaction_threshold_and_attachments(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    rig = Rig(tmp_path)
    instance = rig.runners.root
    apply(instance, tmp_path)
    monkeypatch.setattr(
        rig.web,
        "projects",
        lambda: [
            {
                "name": "contact-light/source",
                "forge": "https://git.tirefireind.us",
                "clone": "ssh://forgejo@git.tirefireind.us/contact-light/source.git",
                "trusted_ref": "trunk",
            }
        ],
    )
    digest = "ab" * 32
    shot = {
        "id": f"{digest}.png",
        "name": "screen.png",
        "mime_type": "image/png",
        "size": 9,
        "sha256": digest,
    }
    created = commands.create_agent(
        rig.web,
        task="What is wrong with this screen?",
        mode="implementer",
        instance_root=instance,
        compact_at_tokens=200_000,
        attachments=[shot],
    )
    rig.tick(0, service=rig.make(created["job_id"]))
    [launch] = rig.runners.launched
    assert launch["compact_at_tokens"] == 200_000
    assert rig.runners.attachments[launch["activation_id"]] == [shot]
    # Neither is anything but what Firestorm accepts.
    for bad in (
        {"compact_at_tokens": 99},
        {"attachments": [{**shot, "id": "elsewhere.png"}]},
    ):
        with pytest.raises(ValueError):
            commands.create_agent(rig.web, task="x", mode="implementer", instance_root=instance, **bad)


def test_a_live_storm_binds_its_agents_from_the_applied_bundle_and_its_revisions(tmp_path: Path) -> None:
    rig = Rig(tmp_path)
    head = rig.start()
    rig.ask(head, "create_branch", branch=WORKING)
    rig.tick(5)
    skill = Path("tools/ownership/SKILL.md")
    apply(
        rig.runners.root,
        tmp_path,
        implementer="The project's own implementer prompt.\n",
        skills=f'[SkillRef(REPO, "{skill}")]',
    )
    rig.ask(head, "spawn_task", title="Task", brief="b", base=WORKING)
    rebound = rig.tick(60)
    assert not rebound.get("fault"), rebound
    workers = [launch for launch in rig.runners.launched if launch["role"] == "mender"]
    assert len(workers) == 1, [row["reason"] for row in rebound.get("admission_failed", ())]
    [launch] = workers
    assert json.loads(launch["forge_file"].read_text())["secrets"] == {"EMB_TOKEN": "test-only"}
    actor_packet = rig.dispatch.watches.packet(launch["activation_id"])["actor"]
    assert actor_packet["secret_env"]["EMB_TOKEN"] == "<SECRET:env:FIRESTORM_TEST_ACTOR_SECRET>"

    assert rig.runners.prompts[launch["activation_id"]].endswith("The project's own implementer prompt.")
    assert launch["skill_paths"] == (skill,)
    assert (launch["model_config"]["provider"], launch["model_config"]["model"]) == ("openai", "gpt-6.1-sol")
    assert launch["model_config"]["budget"] == {"max_elapsed_seconds": 21600}
    assert {str(path) for path in launch["readable_paths"]} >= {"/home/user/Documents/hobby/contact-light/docs"}
    # A revision of the actor bundle reaches the next task the storm starts.
    revise_actor(
        rig.runners.root,
        group_name="contact-light",
        target="cl-tasks",
        note="Sharper.",
        template_source="A revised implementer prompt.\n",
    )
    rig.ask(head, "spawn_task", title="Another", brief="b", base=WORKING)
    rig.tick(120)
    second = [launch for launch in rig.runners.launched if launch["role"] == "mender"][-1]
    assert rig.runners.prompts[second["activation_id"]].endswith("A revised implementer prompt.")


def test_prime_takeover_uses_the_revised_finisher_bundle_but_fresh_work_does_not(tmp_path: Path) -> None:
    rig = Rig(tmp_path)
    head = rig.start()
    rig.ask(head, "create_branch", branch=WORKING)
    rig.tick(5)
    apply(tmp_path, tmp_path, implementer="First draft: {{ brief }}", finisher="Finish PR {{ follow_up.pr }}")
    summary = editing.applied(tmp_path)["contact-light"]
    assert {row["attr"] for row in summary["actors"] if row["target"] == "cl-tasks"} == {"mender", "finisher"}

    revision = dict(group_name="contact-light", target="cl-tasks", note="Clarify the follow-up prompt.")
    with pytest.raises(BundleError, match="name the one to revise with attr"):
        revise_actor(tmp_path, **revision, template_source="Ambiguous prompt")
    with pytest.raises(BundleError, match="has no actor_bundle attr"):
        revise_actor(tmp_path, **revision, attr="resolver", template_source="Not an actor on cl-tasks")
    with pytest.raises(BundleError, match="does not pass its finisher"):
        revise_actor(tmp_path, **revision, attr="finisher", template_source="{{ not_a_mend_input }}")
    assert editing.applied(tmp_path)["contact-light"]["manifest_id"] == summary["manifest_id"]
    revised = revise_actor(tmp_path, **revision, attr="finisher", template_source="Revised finish PR {{ follow_up.pr }}")
    for blank in ("", " \n\t"):
        with pytest.raises(BundleError, match="finisher's template .* is blank"):
            revise_actor(tmp_path, **revision, attr="finisher", template_source=blank)
    assert editing.applied(tmp_path)["contact-light"]["manifest_id"] == revised.manifest_id

    rig.ask(head, "spawn_task", title="Fresh change", brief="Initial implementation.", base=WORKING)
    [draft] = rig.tick(10)["sweep"]["dispatched"]
    assert rig.runners.launched[-1]["model_config"]["model"] == "gpt-6.1-sol"
    assert rig.runners.prompts[draft].endswith("First draft: Initial implementation.")

    repo = rig.service.config.repo
    rig.forgejo.pulls[1401] = pull(
        1401, head_ref="arrdem/existing-patch", base_ref=WORKING, head_repo=repo, base_repo=repo,
    )
    rig.forgejo.ci_states[sha(1401)] = "success"
    rig.ask(head, "spawn_task", title="Finish", brief="Update the examples.", base=WORKING, pr=1401)
    [follow_up] = rig.tick(20)["sweep"]["dispatched"]
    launch = rig.runners.launched[-1]
    settings = launch["model_config"]
    assert (launch["role"], settings["model"], settings["thinking"]) == ("mender", "gpt-6.1-terra", "high")
    assert launch["forge_file"].is_file()
    assert launch["skill_paths"] == (Path("docs/finish.md"),)
    assert rig.runners.prompts[follow_up].endswith("Revised finish PR 1401")


@pytest.mark.parametrize("has_planner", [False, True])
def test_prime_uses_the_current_planner_binding_for_plan_light(tmp_path: Path, has_planner: bool) -> None:
    rig = Rig(tmp_path)
    head = rig.start()
    rig.ask(head, "create_branch", branch=WORKING)
    rig.tick(5)
    apply(
        tmp_path,
        tmp_path,
        implementer="Draft {{ brief }}",
        finisher="Finish {{ brief }}",
        task_strategy="plan_light",
        planner="Plan {{ brief }}" if has_planner else None,
    )
    summary = editing.applied(tmp_path)["contact-light"]
    attrs = {row["attr"] for row in summary["actors"] if row["target"] == "cl-tasks"}
    assert attrs == ({"mender", "finisher", "planner"} if has_planner else {"mender", "finisher"})
    revision = dict(group_name="contact-light", target="cl-tasks", attr="planner", note="Clarify the plan.")
    if has_planner:
        revise_actor(tmp_path, **revision, model="openai/gpt-6.1-sol", template_source="Revised plan {{ brief }}")
    else:
        with pytest.raises(BundleError, match="has no actor_bundle attr 'planner'"):
            revise_actor(tmp_path, **revision, template_source="There is no planner.")
    rig.ask(head, "spawn_task", title="Fresh change", brief="Update the examples.", base=WORKING)
    [draft] = rig.tick(10)["sweep"]["dispatched"]
    launch = rig.runners.launched[-1]
    handoff = launch["phase_handoff"]
    assert handoff.mode == "plan"
    assert handoff.target_model == "gpt-6.1-terra"
    assert handoff.rewrite_opening_user.endswith(
        "Revised plan Update the examples." if has_planner else "Draft Update the examples."
    )
    assert rig.runners.prompts[draft].endswith(handoff.rewrite_opening_user)
    assert launch["model_config"]["model"] == "gpt-6.1-sol"


@pytest.mark.parametrize("initially_open", [True, False])
def test_live_review_scope_gate_is_recorded_and_replayed(tmp_path, initially_open):
    from firestorm.statechart import StateChart
    from firestorm.watch.review_turn import ReviewTurns, TurnPin

    source = """
def observe(facts, prior):
    if facts.get("scope_only", False):
        GATE
    return step.dispatch(turn = "reviewer", reason = "review", action = "review")
policy = storm.machine(name = "policy", entry = observe, args = [dict, dict], decision = True)
"""
    opened = 'return step.classical(action = "observe")'
    closed = 'return step.wait(turn = "author", reason = "candidate scope hold")'
    rig = Rig(tmp_path)
    apply(tmp_path, tmp_path)
    job = applied_job(rig.web, tmp_path, "cl-review")
    pr = pull(31, head_repo="contact-light/source", base_repo="contact-light/source")
    rig.forgejo.pulls[pr.number] = pr
    rig.forgejo.login = "claude-reviewer"
    watch = WatchService(
        job, store=rig.dispatch.watches, web_store=rig.web, manager=rig.runners, instance_root=tmp_path,
        environ=SECRETS, forge=lambda *_: rig.forgejo, checkout=lambda *_: rig.checkout,
        driver=rig.runners.driver, messenger=rig.runners.messenger, runner_ready_timeout=1,
    )
    assert watch.refresh(NOW) is None
    # This fixture injects a synthetic legacy chart, so its resolved turn pair
    # must be replaced alongside the chart used by the live review runner.
    turn = StateChart.from_source(source.replace("GATE", opened if initially_open else closed), "policy")
    ref = {"kind": "machine_ref", "label": ":policy.star", "name": "policy"}
    watch.bound = replace(watch.bound,
        target={**watch.bound.target, "invoked_from": "watch", "declared_scope": None},
        review=replace(watch.bound.review,
            turns=ReviewTurns(turn=TurnPin(ref, turn), compat=watch.bound.review.turns.compat),
            landing=None))
    result = rig.tick(0, watch)
    assert result["sweep"]["error"] is None, result
    rows = rig.dispatch.watches.q.replay_decision_observations(since=NOW.isoformat()).fetchall()
    [scope] = [row for row in rows if row.phase == "scope"]
    observation = json.loads(scope.observation_json)
    assert observation["decision_slot"] == "turn"
    assert observation["policy"]["ref"] == ref
    assert any(launch["role"] == "critic" for launch in rig.runners.launched) is initially_open
    candidate = tmp_path / "candidate"
    candidate.mkdir()
    (candidate / "policy.star").write_text(source.replace("GATE", closed if initially_open else opened))
    (candidate / "rules.star").write_text("""
def run(ctx):
    return ctx.actions.complete("not executed")
rule = storm.rule(name = "gate-rule", attrs = {}, implementation = storm.function(":rules.star", "run"),
                  decisions = {"turn": storm.machine_ref(":policy.star", "policy")})
""")
    stormfile = candidate / "Stormfile"
    stormfile.write_text('load(":rules.star", "rule")\napply([flowset(name = "shadow", flows = [rule(name = "watch")])])\n')
    report = replay_saved_fixture(stormfile, tmp_path, since=NOW.isoformat())
    if initially_open:
        assert report["counts"]["newly_suppressed"] == 2 and report["unavailable"] == 0
        assert [row["phase"] for row in report["samples"]["newly_suppressed"]] == ["scope", "review_grant"]
    else:
        assert report["counts"]["newly_dispatched"] == 0 and report["unavailable"] == 1
        assert "downstream" in report["unavailable_samples"][0]["reason"]
    (candidate / "policy.star").write_text(source.replace("GATE", opened if initially_open else closed))
    report = replay_saved_fixture(stormfile, tmp_path, since=NOW.isoformat())
    # A v1 candidate has only the original turn slot. Its strict input is
    # replayed; the host's supplemental v2 admissions are separate witnesses.
    slots = [json.loads(row.observation_json)["decision_slot"] for row in rows]
    assert report["counts"]["unchanged"] == slots.count("turn")
    assert report["unavailable"] == 0
    assert {sample["decision_slot"] for sample in report["unmatched_samples"]} == set(slots) - {"turn"}


@pytest.mark.parametrize("global_template", [False, True])
def test_replay_of_a_live_template_invocation_matches_its_declared_template(tmp_path: Path, global_template) -> None:
    from firestorm.bundles.replay import replay_stormfile

    rig = Rig(tmp_path)
    head = rig.start()
    rig.ask(head, "create_branch", branch=WORKING)
    rig.tick(5)
    apply(rig.runners.root, tmp_path)
    if global_template:
        stormfile = tmp_path / "stormfile/Stormfile"
        stormfile.write_text(stormfile.read_text()
                             .replace('name = "cl-prime",\n    repo = REPO,', 'name = "cl-prime",\n    repo = None,')
                             .replace('name = "cl-tasks",\n    repo = REPO,', 'name = "cl-tasks",\n    repo = None,'))
        install(build_stormfile(stormfile), tmp_path, environ=SECRETS, read_1password=lambda _: True)
        configuration = rig.web.storm_configuration("sv-netauth")
        rig.web.revise_storm_configuration(
            "sv-netauth", expected_revision=configuration["revision"],
            options={**configuration["options"], "template": "cl-prime"}, note="Invoke global template",
        )
    rig.ask(head, "spawn_task", title="Replay this invocation", brief="b", base=WORKING)
    snapshot = rig.tick(60)
    assert not snapshot.get("fault"), snapshot
    target = rig.service.bound.target
    assert target["name"] == "sv-netauth" and target["invoked_from"] == "cl-prime"
    since = (NOW + timedelta(seconds=60)).isoformat()
    rows = rig.dispatch.watches.q.replay_decision_observations(since=since).fetchall()
    assert rows and all(row.watch_id == "sv-netauth" for row in rows)
    report = replay_stormfile(tmp_path / "stormfile/Stormfile", rig.runners.root, since=since)
    assert report["replayed"] == len(rows)
    assert report["unmatched"] == report["unavailable"] == 0
    assert report["counts"]["unchanged"] == len(rows)
    for row in rows:
        observation = json.loads(row.observation_json)
        assert observation["invoked_from"] == "cl-prime"
        assert observation["decision_slot"] in {"turn", "follow"}
        assert observation["target_scope"] == (None if global_template else ["https://git.tirefireind.us", "contact-light/source"])


@pytest.mark.parametrize("other_forge,other_repo", [
    ("https://git.tirefireind.us", "other/source"),
    ("https://other.test", "other/source"),
])
def test_replay_separates_same_named_templates_in_two_active_repository_bundles(tmp_path, other_forge, other_repo):
    from test_supervise import register_test_project

    from firestorm.bundles.replay import replay_stormfile

    rig = Rig(tmp_path)
    apply(tmp_path, tmp_path)
    other = tmp_path / "other-bundle"
    shutil.copytree(tmp_path / "stormfile", other)
    stormfile_b = other / "Stormfile"
    stormfile_b.write_text(stormfile_b.read_text()
                          .replace('name = "contact-light"', 'name = "other-bundle"')
                          .replace("contact-light/source", other_repo)
                          .replace("https://git.tirefireind.us", other_forge))
    install(build_stormfile(stormfile_b), tmp_path, environ=SECRETS, read_1password=lambda _: True)
    project = {"name": other_repo, "forge": other_forge,
               "clone": other_forge + "/" + other_repo + ".git", "trusted_ref": "trunk"}
    register_test_project(rig.web, tmp_path / "other-checkout", project)
    commands.create_supervisor(rig.web, name="other", title="Other repo", goal="g", project=project,
                               instance_root=tmp_path, template="cl-prime")
    service_b = rig.make("sv-other")
    head_a = rig.start()
    started_b = rig.tick(0, service=service_b)
    assert not started_b.get("fault"), started_b
    head_b = service_b.work.records.heads("sv-other")[-1].activation_id
    for head, service, branch in ((head_a, rig.service, WORKING), (head_b, service_b, "arrdem/sv-other-working")):
        rig.ask(head, "create_branch", branch=branch)
        assert not rig.tick(5, service=service).get("fault")
        rig.ask(head, "spawn_task", title="Replay this scope", brief="b", base=branch)
        result = rig.tick(60, service=service)
        assert not result.get("fault"), result
        assert service.bound.target["invoked_from"] == "cl-prime"
    assert rig.service.bound.manifest_id != service_b.bound.manifest_id
    since = (NOW + timedelta(seconds=60)).isoformat()
    rows = rig.dispatch.watches.q.replay_decision_observations(since=since).fetchall()
    assert {row.watch_id for row in rows} == {"sv-netauth", "sv-other"}
    for candidate, job, foreign in ((tmp_path / "stormfile/Stormfile", "sv-netauth", "sv-other"),
                                     (stormfile_b, "sv-other", "sv-netauth")):
        report = replay_stormfile(candidate, tmp_path, since=since)
        assert report["replayed"] == report["counts"]["unchanged"] == sum(row.watch_id == job for row in rows)
        assert report["unmatched"] == sum(row.watch_id == foreign for row in rows)
        assert {sample["watch_id"] for sample in report["samples"]["unchanged"]} == {job}
        assert {sample["watch_id"] for sample in report["unmatched_samples"]} == {foreign}
        assert report["unavailable"] == 0


def test_capacity_for_the_dispatcher_and_admission_comes_from_the_applied_invocation(tmp_path: Path) -> None:

    rig = Rig(tmp_path)
    instance = rig.runners.root
    apply(instance, tmp_path)
    first = editing.applied(instance)["contact-light"]["manifest_id"]
    revised = editing.revise_capacity(
        instance,
        group_name="contact-light",
        target="sv-netauth",
        slots=20,
        max_open=20,
        allocation={"tokens": 21, "implementer": 20, "finisher": 20, "prime": 1},
        note="Move live capacity to the Stormfile",
        expected_manifest_id=first,
    )
    rig.start()
    config = rig.service.config
    assert config.slots == config.policy.max_open_pull_requests == 20
    assert config.allocation.tokens == 21
    assert config.allocation.limits == {"implementer": 20, "finisher": 20, "supervisor": 1}
    assert commands.job_settings(rig.web, "sv-netauth", instance_root=instance).allocation == config.allocation
    another = resolve(instance, "sv-other", repository=("https://git.tirefireind.us", "contact-light/source"), invoke=True)
    tasks = another.target["attr"]["minion_ref"]["ref"]
    assert another.targets[tasks]["attr"]["slots"] == 6
    assert another.target["attr"]["allocation"]["tokens"] == 16
    reviewed = editing.revise_capacity(
        instance,
        group_name="contact-light",
        target="cl-review",
        slots=20,
        note="Use the available review quota",
        expected_manifest_id=revised.manifest_id,
    )
    assert resolve(instance, "cl-review").target["attr"]["slots"] == 20
    assert editing.bundle(instance, reviewed.manifest_id).manifest["revisions"][-1]["target"] == "cl-review"
    with pytest.raises(BundleError, match="applied bundle changed"):
        editing.revise_capacity(
            instance, group_name="contact-light", target="cl-review", slots=1, note="Stale", expected_manifest_id=first
        )


def test_an_applied_storm_operates_without_reading_retired_graph_records(tmp_path: Path, monkeypatch) -> None:
    rig = Rig(tmp_path)
    apply(rig.runners.root, tmp_path)
    head = rig.start()

    def retired(*_args, **_kwargs):
        raise AssertionError("an active Stormfile job read a retired graph record")

    for name in ("graph_bundle", "current_graph_bundle", "add_graph_bundle"):
        monkeypatch.setattr(rig.web, name, retired)

    assert commands.set_job_subgoals(rig.web, "sv-netauth", ["Use the moving branch."], note="Director update")
    assert commands.job_settings(rig.web, "sv-netauth", instance_root=rig.runners.root).subgoals == (
        "Use the moving branch.",
    )
    rig.ask(head, "spawn_task", title="Make a change", brief="Move the relevant row.", base="trunk")
    result = rig.tick(60)
    assert not result["sweep"]["error"], result
    mender = next(launch["activation_id"] for launch in rig.runners.launched if launch["role"] == "mender")
    packet = rig.dispatch.watches.packet(mender)
    assert packet["actor"]["manifest_id"].startswith("sha256:")
    assert "Use the moving branch." in rig.runners.prompts[mender]


def test_new_applied_jobs_store_settings_without_creating_graph_bundles(tmp_path: Path) -> None:
    rig = Rig(tmp_path)
    apply(rig.runners.root, tmp_path)
    made = commands.create_supervisor(
        rig.web,
        name="new-goal",
        title="Use Stormfile",
        goal="Carry the plan.",
        project=rig.web.projects()[0],
        instance_root=rig.runners.root,
    )
    job_id = made["job_id"]
    assert rig.web.graph_bundle(job_id) is None
    assert commands.job_goal(rig.web, job_id) == "Carry the plan."
    service = rig.make(job_id)
    assert not rig.tick(60, service=service)["sweep"]["error"]
    reviewer = applied_job(rig.web, rig.runners.root, "cl-review")
    assert rig.web.graph_bundle(reviewer) is None
    assert commands.job_settings(rig.web, reviewer, instance_root=rig.runners.root).slots == 3


def test_a_storm_template_declares_its_own_actions_over_the_same_bindings(tmp_path: Path) -> None:
    instance = tmp_path / "instance"
    repo = ("https://git.tirefireind.us", "contact-light/source")
    apply(instance, tmp_path, actions=OWN_ACTIONS)
    actions = for_job(instance, "sv-procgen", repository=repo, invoke=True)
    assert {"retire_pull", "open_working_branch", "spawn_task", "close_pull"} <= set(actions.manifest)
    assert actions.manifest["retire_pull"]["args"]["reason"]["max_len"] == 80
    assert actions.effects("retire_pull", {"pr": 9, "reason": "dup"}) == [
        ("pulls.edit", {"pr": 9, "body": "Retired: dup"}),
        ("pulls.close", {"pr": 9, "reason": "dup"}),
    ]
    with pytest.raises(ValueError, match="retire_pull: pr is not a valid int"):
        actions.check("retire_pull", {"pr": 0, "reason": "dup"})
    # A standing minion is not the template, and a job no bundle declares has only every prime's.
    assert "retire_pull" not in for_job(instance, "cl-review").manifest
    assert "retire_pull" not in for_job(instance, "cl-elsewhere").manifest
    # The storm sees its own actions, and what each takes, in its mirror and on its graph.
    text = mirror_text(mirror(instance, "sv-procgen", title="Procgen", minions=("mend",), repository=repo, invoke=True))
    assert (
        "- retire_pull(pr: int >= 1, the pull request; reason: string <= 80 chars, why it is retired): "
        "Close a pull request with a note saying why."
    ) in text
    assert [entry["name"] for entry in self_graph(instance, "sv-procgen", repository=repo, invoke=True)["actions"]] == [
        "open_working_branch",
        "retire_pull",
    ]


def test_current_stormfile_cannot_declare_coroutine_actions(tmp_path: Path) -> None:
    # The saved harness can decode an action; current authoring has no constructor.
    path = tmp_path / "Stormfile"
    path.write_text("storm.action(None)\nstorm.apply([])\n")
    with pytest.raises(BundleError, match="has no attribute `action`"):
        build_stormfile(path)


def test_a_live_storm_carries_out_its_own_actions_and_its_head_is_given_them(tmp_path: Path) -> None:
    rig = Rig(tmp_path)
    apply(rig.runners.root, tmp_path, actions=OWN_ACTIONS)
    head = rig.start()
    [launch] = [launch for launch in rig.runners.launched if launch["role"] == "supervisor"]
    given = json.loads(Path(launch["actions_manifest"]).read_text())["actions"]
    assert {"retire_pull", "open_working_branch", "spawn_task"} <= set(given)
    rig.settle(head)
    rig.ask(head, "open_working_branch", branch=WORKING)
    rig.tick(60)
    assert WORKING in rig.forgejo.branches
    assert f"created {WORKING} from the forge's trunk" in rig.told(head)


def test_interactive_implementer_uses_the_project_actor_and_waits_for_the_director(tmp_path: Path, monkeypatch) -> None:
    rig = Rig(tmp_path)
    apply(rig.runners.root, tmp_path)
    monkeypatch.setattr(
        rig.web,
        "projects",
        lambda: [
            {
                "name": "contact-light/source",
                "forge": "https://git.tirefireind.us",
                "clone": "ssh://forgejo@git.tirefireind.us/contact-light/source.git",
                "trusted_ref": "trunk",
            }
        ],
    )
    job = commands.create_agent(rig.web, task="Implement the adapter with me.", mode="implementer")["job_id"]
    service = rig.make(job)
    tick = rig.tick(0, service=service)
    assert not tick["sweep"]["error"], tick
    assert len(rig.runners.launched) == 1, tick
    [launch] = rig.runners.launched
    assert launch["role"] == "implementer"
    assert launch["model_config"]["model"] == "gpt-6.2-sol"
    # Detached conversations do not silently bind to a project's prime storm mounts or storm graph.
    assert launch["readable_paths"] == ()
    assert launch["forge_file"].is_file()
    assert not launch.get("ship_when_green") and not launch.get("actions_manifest")
    head = launch["activation_id"]
    assert "Implement the adapter with me." in rig.runners.prompts[head]
    assert "arrdem/" + job + "-work" in rig.runners.prompts[head]
    rig.settle(head)
    rig.tick(600, service=service)
    assert len(rig.runners.launched) == 1 and not rig.told(head)
    assert not rig.web.continuation_commands(head)
    commands.close_implementer(rig.web, job, head)
    rig.tick(700, service=service)
    rig.tick(800, service=service)
    assert rig.web.job(job)["state"] == "done"
    assert rig.web.console_session(head)["status"] == "archived"
    assert head not in rig.runners.summaries and len(rig.runners.launched) == 1
    assert launch["cwd"].is_dir()


@pytest.mark.parametrize("mode", ["classical", "staged", "undeclared_actor"])
def test_primitive_pull_flow_starts_from_the_applied_trigger(tmp_path: Path, mode: str) -> None:
    rig = Rig(tmp_path)
    project = tmp_path / "primitive"
    project.mkdir()
    (project / "review.md.j2").write_text("Wave {{ wave }} for pull request {{ pr }}.")
    (project / "flow.star").write_text("""
def inspect_pull(ctx):
    states = []
    if ctx.attr.mode == "undeclared_actor":
        actor = dict(ctx.attr.worker, role = "undeclared_persona")
        unregistered = ctx.actions.spawn_actor("unknown", actor, deadline = duration.minutes(2))
        ctx.actions.await_all([unregistered])
    if ctx.attr.mode == "staged":
        first = ctx.actions.spawn_actor(
            "first", ctx.attr.worker, inputs = {"wave": 1}, deadline = duration.minutes(2),
        )
        [initial] = ctx.actions.await_all([first])
        second = ctx.actions.spawn_actor(
            "second", ctx.attr.worker, inputs = {"wave": 2}, deadline = duration.minutes(2),
        )
        [final] = ctx.actions.await_all([second])
        states = [initial["state"], final["state"]]
    ctx.actions.done({
        "item": ctx.item.number,
        "chart": ctx.attr.topic,
        "base": ctx.resources.snapshot["base"],
        "marker": ctx.attr.metadata.marker["fields"]["part"].label,
        "states": states,
    })

def pull_key(item):
    return "receipt/%s" % item.head

def group(item):
    return "pull/%s" % item.number

def snapshot(ctx):
    return {"base": ctx.item.base_sha}
""")
    stormfile = project / "Stormfile"
    stormfile.write_text(
        """
repo = storm.repo(name = "repo", forge = "https://git.tirefireind.us", repo = "contact-light/source",
                  clone = "ssh://git@git.tirefireind.us/contact-light/source.git")
identity = storm.identity(login = "claude", token = storm.env_secret("FIRESTORM_AUTHOR_TOKEN"))
worker = storm.actor(name = "worker", role = "specialist", model = storm.model("openai/gpt-6.1-sol"),
                     template = storm.prompt("review.md.j2"))
inspect = storm.rule(
    name = "inspect",
    implementation = storm.function(":flow.star", "inspect_pull"),
    attrs = {"repo": attr.repo(mandatory = True), "identity": attr.identity(mandatory = True),
             "topic": attr.string(mandatory = True), "mode": attr.string(mandatory = True),
             "worker": attr.actor_bundle(mandatory = True), "metadata": attr.object(mandatory = True)},
    inputs = {"worker": ["wave", "pr"]},
    resources = {"snapshot": storm.function(":flow.star", "snapshot")},
    key = storm.function(":flow.star", "pull_key"),
    supersedes = storm.function(":flow.star", "group"),
)
target = inspect(
    name = "pull-receipts", repo = repo, identity = identity, topic = "live", worker = worker, mode = "MODE",
    metadata = struct(marker = {"kind": "starlark_struct", "fields": {"part": struct(label = "dictionary")}}),
)
storm.apply([storm.flowset(name = "receipt-flows", flows = [target], triggers = [
    storm.trigger(target = target, source = source.forgejo_pulls(repo, identity = identity),
                  on = storm.webhook(repo, events = ["pull_request"])),
])])
""".replace("MODE", mode)
    )
    bundle = build_saved_fixture(stormfile)
    install(bundle, rig.runners.root, environ=SECRETS)
    _register_applied_jobs(rig.web, rig.runners.root)
    job = "pull-receipts"
    assert job in _source_jobs(rig.web)
    assert rig.web.job(job)["project"] == "contact-light/source"
    assert rig.web.graph_bundle(job) is None

    watch = rig.make(job)
    rig.tick(0, watch, sweep=False)
    pr = pull(72, head_repo="contact-light/source", base_repo="contact-light/source")
    rig.forgejo.pulls[pr.number] = pr
    rig.checkout.patch = lambda old, new: {"from_sha": old, "to_sha": new, "files": [], "text": ""}
    rig.web.submit_watch_trigger(job, source="webhook:push")
    assert rig.tick(301, watch, sweep=False)["sweep"] is None
    rig.web.submit_watch_trigger(job, source="webhook:pull_request")
    outcome = rig.tick(302, watch, sweep=False)
    assert outcome["sweep"] and outcome["sweep"]["error"] is None, outcome
    run = watch.work.workflows.run(pr)
    assert run.rule_key == f"receipt/{pr.head_sha}"
    assert run.supersession_group == f"pull/{pr.number}"
    launches = rig.runners.launched
    if mode == "undeclared_actor":
        assert run.state == "failed"
        assert "must select an actor bundle declared on the target" in json.loads(run.result_json)["error"]
        assert not launches
        return

    if mode == "staged":
        assert run.state == "running"
        for wave in (1, 2):
            assert len(launches) == wave
            launch = launches[-1]
            assert launch["role"] == "critic"
            activation = launch["activation_id"]
            assert f"Wave {wave} for pull request {pr.number}." in rig.runners.prompts[activation]
            rig.web.record_pr_review(
                command_id=f"report:{activation}",
                activation_id=activation,
                pr=pr.number,
                head_sha=pr.head_sha,
                verdict="no_verdict",
                body="Report.",
                summary="Report.",
                checks=[],
                report={"schema_version": 1, "findings": []},
            )
            watch = rig.make(job)
            outcome = rig.tick(302 + wave, watch, sweep=False)
            assert outcome["sweep"]["reason"] == "flow_replay"
            assert outcome["sweep"]["error"] is None
        run = watch.work.workflows.run(pr)
    else:
        assert not launches
    assert run.state == "done"
    assert json.loads(run.result_json) == {
        "item": pr.number,
        "chart": "live",
        "base": pr.base_sha,
        "marker": "dictionary",
        "states": ["reported", "reported"] if mode == "staged" else [],
    }


def test_applied_merge_mode_controls_landing_into_the_working_branch(tmp_path: Path) -> None:
    rig = Rig(tmp_path)
    apply(rig.runners.root, tmp_path)
    stormfile = tmp_path / "stormfile" / "Stormfile"
    original = stormfile.read_text()
    stormfile.write_text(original.replace('merge = "auto"', 'merge = "director"'))
    install(build_stormfile(stormfile), rig.runners.root, environ=SECRETS)
    commands.attach_minion(rig.web, "sv-netauth", "rebase", note="Exercise the bundled resolver")
    prime = rig.start()
    rig.ask(prime, "create_branch", branch=WORKING)
    rig.tick(10)
    config = rig.service.config
    candidate = pull(
        80,
        author=config.login,
        head_ref=f"{config.policy.branch_prefix}1-fix",
        base_ref=WORKING,
        head_repo=config.repo,
        base_repo=config.repo,
        base_sha=rig.forgejo.branches[WORKING],
    )
    rig.forgejo.pulls[candidate.number] = candidate
    rig.forgejo.review(candidate.number, "claude-reviewer", "APPROVED", candidate.head_sha)
    rig.forgejo.ci_states[candidate.head_sha] = "success"
    assert config.merge_mode == "director"
    assert config.policy.burnin_seconds == 3 * 86400
    assert config.rebase.resolve_seconds == 45 * 60
    assert config.watchdog_thresholds.max_item_events == 12
    rig.tick(20)
    assert not rig.forgejo.merged

    stormfile.write_text(original.replace('    merge = "auto",\n', ""))
    install(build_stormfile(stormfile), rig.runners.root, environ=SECRETS)
    rig.tick(30)
    assert rig.service.config.merge_mode == "auto"
    assert rig.forgejo.merged == [(candidate.number, candidate.head_sha)]
