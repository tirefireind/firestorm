"""Replay operational decisions from the shipped full Stormfile, without executing effects."""

import asyncio
import os
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace

import pytest
from firestorm.testing.scenario_log import assert_effects

from firestorm.bundles.binding import applied_chart, applied_config, credential_reference, job_binding, resolve
from firestorm.bundles.follow import SupervisorFollow, conflict_phase
from firestorm.bundles.manifest import activate, build_stormfile, write
from firestorm.bundles.runtime import RuleRuntime
from firestorm.plugins.forgejo import PullRequest
from firestorm.plugins.midden import Span
from firestorm.plugins.protocol import HostAccess
from firestorm.plugins.registry import PLUGINS
from firestorm.watch.config import SUPERVISE, WatchConfig
from firestorm.watch.efficacy import Activity, SamplingPolicy, scorecard
from firestorm.watch.mend_policy import MendPolicy, MendView, RepairPull, Verdict, branch, decide
from firestorm.watch.rebase import TaskCatchUp, supervisor_rebase_allowed
from firestorm.watch.watchdog import Watchdog

NOW = datetime(2026, 12, 1, tzinfo=UTC)
HEAD, BASE, ANCESTOR = "a" * 40, "b" * 40, "c" * 40
REPOSITORY = ("https://forge.example.com", "example/widget")
PR = 17


@pytest.fixture(scope="module")
def invocation(tmp_path_factory):
    root = Path(os.environ["TEST_SRCDIR"]) / os.environ["TEST_WORKSPACE"]
    instance = tmp_path_factory.mktemp("full-operations")
    built = build_stormfile(root / "projects/firestorm/storms/full.Stormfile")
    pin = built.manifest_id
    write(built, instance / "bundles" / pin.removeprefix("sha256:"))
    activate(instance, "widget", pin, NOW.isoformat())
    # Resolve through the same local pin lookup as an invoked job, including its
    # attached tasks, rebase resolver, and watchdog. No services are started.
    minions = ("mend", "rebase")
    found = resolve(instance, "replay", repository=REPOSITORY, template="widget-prime", minions=minions)
    assert found is not None and found.manifest_id == pin
    bound = job_binding(instance, "replay", ("resolver", "watchdog"), resolved=found, interactive=True)
    assert bound is not None
    repo = found.target["attr"]["repo"]
    identity = bound["identity"]
    config = applied_config(
        WatchConfig(
            id="replay",
            forgejo_url=repo["forge"],
            repo=repo["repo"],
            clone_url=repo["clone"],
            trusted_ref=repo["trusted_ref"],
            credential=credential_reference(identity["token"]),
            kind=SUPERVISE,
            minions=minions,
            policy=MendPolicy(author_login=identity["login"]),
        ),
        found,
    )
    return found, bound, config


def test_mend_follow_up_budget_and_hold(invocation):
    found, _, config = invocation
    tasks_ref = found.target["attr"]["minion_ref"]["ref"]
    assert tasks_ref == "widget-tasks"
    chart = applied_chart(found.bundle, found.targets[tasks_ref]["decisions"]["turn"])
    assert chart.rule_graph is not None
    policy = config.policy
    assert (config.slots, config.merge_mode, policy.max_open_pull_requests) == (2, "director", 3)
    span = Span(id=41, label="//widget:test", open_sha=HEAD, opened_at=NOW, opened_by="ci", active=True)
    pull = RepairPull(
        PR,
        "open",
        NOW,
        head_sha=HEAD,
        head_ref=branch(span, policy),
        ci_state="success",
        verdicts=(Verdict("widget-reviewer", "REQUEST_CHANGES", HEAD),),
    )
    prior_rounds = [
        MendView("follow_up", "updated", attempt, NOW, pr=PR, head_sha=f"{attempt:040x}") for attempt in range(1, 5)
    ]
    log = [(replace(pull, active_hold=True), []), (pull, prior_rounds[:3]), (pull, prior_rounds)]
    decisions = [decide(span, [snapshot], cases, now=NOW, policy=policy, chart=chart) for snapshot, cases in log]
    assert_effects(
        ([(result.pr, result.needs)] if result.dispatch else [] for result in decisions),
        [[], [(PR, ("changes_requested",))], []],
    )
    assert decisions[0].turn == "author"
    assert "not converging" in decisions[2].reason


def test_prime_follow_uses_linked_rebase_and_director_merge_mode(invocation):
    found, _, config = invocation
    follow = SupervisorFollow(
        found.bundle, found.target, conflict_phase(found.target, found.targets), found.manifest_id
    )
    intake = {
        "stage": "intake",
        "eligible": True,
        "enabled": config.enabled,
        "automatic": config.rebase.automatic,
        "requested": False,
        "conflict": True,
        "rewritten": False,
        "lane": "orphan",
        "tracked": None,
        "approved": True,
        "held": False,
        "busy": False,
    }
    landing = {
        "stage": "landing",
        "mode": config.merge_mode,
        "open": True,
        "owned_base": True,
        "mergeable": True,
        "held": False,
        "restacking": False,
        "approved": True,
        "ci": "success",
        "automatic": config.rebase.automatic,
        "mend": True,
    }

    def handoffs():
        for facts in (intake, intake | {"held": True}, landing):
            _, [receipt] = follow.decide(facts)
            ref = found.target["decisions"]["follow"]
            assert receipt["policy"] == {
                "manifest_id": found.manifest_id,
                "ref": ref,
                "layer": found.bundle.manifest["modules"][ref["label"]],
            }
            yield receipt["handoffs"]

    # Behind/conflicting work can be offered to restack, but even green,
    # approved work cannot request auto-landing with the shipped merge mode.
    assert_effects(handoffs(), [["follow_offer_restack"], [], ["follow_retarget"]])


def test_rebase_git_boundary_and_catch_up_refusal(invocation):
    found, bound, config = invocation
    rebase_name = found.target["attr"]["rebase_ref"]["ref"]
    assert rebase_name == "widget-rebase"
    rebase = found.targets[rebase_name]["attr"]
    assert rebase["repo"] == found.target["attr"]["repo"]
    assert rebase["identity"] == bound["identity"]
    assert {"head_sha", "base_sha", "conflicts"} <= set(bound["roles"]["resolver"]["inputs"])
    assert config.rebase.automatic and config.rebase.resolve_seconds == 45 * 60

    pull = PullRequest(
        number=PR,
        title="Widget work",
        body="",
        author=config.login,
        state="open",
        draft=False,
        merged=False,
        head_ref=f"{config.policy.branch_prefix}41-widget",
        head_sha=HEAD,
        head_repo=config.repo,
        base_ref=config.trusted_ref,
        base_sha=BASE,
        base_repo=config.repo,
        merge_base=ANCESTOR,
        created_at=NOW,
        updated_at=NOW,
        labels=(),
        html_url="",
    )
    assert supervisor_rebase_allowed(config, pull)
    assert not supervisor_rebase_allowed(config, replace(pull, head_repo="other/widget"))
    chart = applied_chart(found.bundle, found.target["decisions"]["catch_up"])
    assert chart.rule_graph is not None
    result = chart.decide(
        {
            "phase": "scope",
            "job": config.id,
            "catch_up_jobs": found.target["attr"]["catch_up_jobs"],
            "enabled": config.enabled,
            "dry_run": config.dry_run,
            "minions": list(config.minions),
            "automatic": config.rebase.automatic,
            "repo": config.repo,
            "login": config.login,
            "trusted_ref": config.trusted_ref,
            "branch_prefix": config.policy.branch_prefix,
            "pr": PR,
            "state": pull.state,
            "author": pull.author,
            "head_repo": pull.head_repo,
            "head_ref": pull.head_ref,
            "head_sha": HEAD,
            "base_repo": pull.base_repo,
            "base_ref": pull.base_ref,
            "base_sha": BASE,
            "merge_base": ANCESTOR,
            "mergeable": pull.mergeable,
            "tasks": [{"span": 41, "pr": PR, "base": pull.base_ref, "state": "open"}],
        }
    )
    assert (result["action"], result["reason"]) == (
        "follow",
        "This invocation has not opted into automatic topic catch-up",
    )
    # Attachment is not a catch-up grant. The real adapter refuses before using
    # its store, Forgejo client, or Git; the stub contains none of those.
    tasks = SimpleNamespace(config=config, service=SimpleNamespace(bound=SimpleNamespace(target=found.target)))
    refused = TaskCatchUp(tasks, lambda _: pytest.fail("unexpected publication")).replay_topic(pull, set(), [pull], NOW)
    assert (refused.outcome, refused.detail) == ("refused", "the job has no supervised catch-up grant")

    # Replay the *separate* managed restack lane through its shipped follow
    # slot. The clean candidate and conflicts below are observations, not Git IO.
    ref = found.target["decisions"]["follow"]
    follow = SupervisorFollow(found.bundle, found.target, None, found.manifest_id)
    fetched = {"stage": "fetched", "contains_base": False, "requested": False, "rewritten": False, "clean": False}
    prepared = {"stage": "prepared", "conflicts": [], "lane": "managed", "resolver_available": True}
    assert_effects(
        (
            follow.decide(facts)[1][0]["handoffs"]
            for facts in (
                fetched | {"clean": None},
                fetched,
                prepared | {"conflicts": ["widget.py"]},
                prepared,
            )
        ),
        [[], ["follow_prepare"], ["follow_resolve"], ["follow_publish"]],
    )
    graph = RuleRuntime(found.bundle).graph(ref)
    for node, action, grant, output in (
        ("fetched", "prepare", "prepare_checkout", "rebase_candidate"),
        ("prepared", "publish", "publish_owned_branch", "push_receipt"),
    ):
        name = f"follow_{action}"
        effect = graph.resolve_handoff(node, action, name)
        assert PLUGINS.effect_plugins[name] == "git"
        assert effect.signature.result == output
        with pytest.raises(PermissionError, match=grant):
            effect.signature.check_access(HostAccess(frozenset(), lambda _: True, "host_workspace"))
        grants = frozenset({grant})
        with pytest.raises(PermissionError, match="filesystem sandbox"):
            effect.signature.check_access(HostAccess(grants, lambda _: True))
        if action == "publish":
            with pytest.raises(PermissionError, match="pull_head"):
                effect.signature.check_access(HostAccess(grants, lambda _: False, "host_workspace"))
        effect.signature.check_access(HostAccess(grants, lambda lease: lease == "pull_head", "host_workspace"))


def test_watchdog_requests_one_leased_wake_per_fresh_alarm(invocation):
    found, bound, config = invocation
    watchdog = found.target["attr"]["watchdog_ref"]["ref"]
    assert watchdog == "widget-watchdog"
    decisions = bound["efficacy_decisions"]
    assert decisions == found.targets[watchdog]["decisions"]
    assert {"score", "wake", "cooldown_seconds"} <= decisions.keys()
    assert (config.watchdog_every_seconds, config.watchdog_authority) == (20 * 60, "steer")
    sampling = SamplingPolicy(found.bundle, decisions)
    warm = NOW - timedelta(minutes=20)
    dry = [Activity(task, "no_fix", warm, NOW) for task in range(1, 6)]
    assert config.allocation is not None

    def sample(activities):
        return scorecard(
            now=NOW,
            last_merge=warm,
            window_start=warm,
            activities=activities,
            held=[],
            tokens=config.allocation.tokens,
            plan=[],
            expired_consultations=0,
            on_branch=lambda _: False,
            branch_base=None,
            thresholds=config.watchdog_thresholds,
            decide=sampling.decide,
        ).as_dict()

    quiet, stalled = sample(dry[:-1]), sample(dry)
    fresh = sampling.wake(stalled, [], has_auditor=True)
    assert fresh["keys"] == ["dry_spin:1, 2, 3, 4, 5"]
    assert_effects(
        (
            [alarm["name"] for alarm in row["fresh"]]
            for row in (
                sampling.wake(quiet, [], has_auditor=True),
                fresh,
                sampling.wake(stalled, fresh["keys"], has_auditor=True),
            )
        ),
        [[], ["dry_spin"], []],
    )
    wake = RuleRuntime(found.bundle).graph(decisions["wake"])
    effect = wake.resolve_handoff("run", "audit", "spawn_actor")
    assert PLUGINS.effect_plugins["spawn_actor"] == "agent"
    with pytest.raises(PermissionError, match="launch_session"):
        effect.signature.check_access(HostAccess(frozenset(), lambda _: True))
    grants = frozenset({"launch_session"})
    with pytest.raises(PermissionError, match="workspace"):
        effect.signature.check_access(HostAccess(grants, lambda _: False))
    effect.signature.check_access(HostAccess(grants, lambda kind: kind == "workspace"))

    # A successful wake is not permission to re-drive the prime. Exercise the
    # host's action ceiling with a recorder in place of the task-stop executor.
    requested = []

    async def carry_out(action, payload, _now):
        requested.append((action, payload["task"]))
        return "stop requested"

    work = SimpleNamespace(
        service=SimpleNamespace(bound=SimpleNamespace(efficacy_policy=sampling)), _carry_out=carry_out
    )
    auditor = Watchdog(work, thresholds=config.watchdog_thresholds)
    asyncio.run(auditor.act(config.watchdog_authority, "prune_deadlock", {"stop_tasks": [41]}, NOW))
    with pytest.raises(ValueError, match="redrive_prime needs more than the steer authority"):
        asyncio.run(auditor.act(config.watchdog_authority, "redrive_prime", {}, NOW))
    assert requested == [("stop_task", 41)]
