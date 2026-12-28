"""Exercise review sweeps against a real bare remote and disposable Git worktrees."""

from __future__ import annotations

import asyncio
import json
import subprocess
import urllib.error
from dataclasses import replace
from datetime import timedelta
from functools import cache, partial
from importlib.resources import files
from io import BytesIO
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from watch_rig import NOW, FakeForgejo, pull

from firestorm.bundles.binding import applied_chart
from firestorm.bundles.manifest import Bundle, digest, write
from firestorm.driver.scheduler import DispatchStore
from firestorm.events_view import EventFilters, read_events
from firestorm.plugins.forgejo import Forgejo, ForgejoError, ForgejoMergeNeedsUpdate, ForgejoPulls, parse_review
from firestorm.plugins.git import CheckoutError, GitRebase, ReviewCheckout
from firestorm.statechart import StateChart
from firestorm.store import Store
from firestorm.watch import commands
from firestorm.watch.config import RebasePolicy, WatchConfig
from firestorm.watch.mend_policy import MendPolicy
from firestorm.watch.policy import Decision, Policy
from firestorm.watch.pull_checkout import pull_merges_cleanly
from firestorm.watch.rebase import AutoRebaseResult, Rebasing, TaskCatchUp
from firestorm.watch.review import READY_CONTEXT, REVIEW_CONTEXT, Reviewing
from firestorm.watch.review_binding import ReviewBinding
from firestorm.watch.review_turn import TurnPin
from firestorm.watch.review_repair import ReviewRepairDelivery
from firestorm.watch.review_replay import MissingReplayEvidence, shadow_replay
from firestorm.watch.supervise import Records

BASE, HEAD = "arrdem/integration", "arrdem/topic"


def git(path: Path, *args: str) -> str:
    return subprocess.run(
        ["git", "-C", str(path), "-c", "user.name=Writer", "-c", "user.email=writer@example.test", *args],
        check=True,
        capture_output=True,
        text=True,
    ).stdout.strip()


def commit(path: Path, name: str, content: str) -> str:
    (path / name).write_text(content)
    git(path, "add", name)
    git(path, "commit", "-m", f"Write {name}")
    return git(path, "rev-parse", "HEAD")


@cache
def replay_chart(extra: str = "", entry: str = "assess") -> StateChart:
    defs = files("firestorm_starlark") / "defs"
    source = (defs / "auto_rebase.star").read_text().replace("storm.node(assess,", f"storm.node({entry},")
    source = source.replace("\nauto_rebase_v1 =", f"\n{extra}\nauto_rebase_v1 =")
    return StateChart.from_source(source, modules={
        "@firestorm//defs:review_verdicts.star": (defs / "review_verdicts.star").read_text(),
    })


REPLAY_REF = {"kind": "graph_ref", "label": "@firestorm//defs:auto_rebase.star", "name": "auto_rebase_v1"}


@cache
def stock_replay_bundle() -> Bundle:
    defs = files("firestorm_starlark") / "defs"
    sources = {f"@firestorm//defs:{name}": (defs / name).read_text()
               for name in ("auto_rebase.star", "review_verdicts.star")}
    layers = {digest(source): source for source in sources.values()}
    return Bundle({"layers": sorted(layers), "modules": {key: digest(text) for key, text in sources.items()}}, layers)


class Rig:
    def __init__(
        self, tmp_path: Path, *, conflict: bool = False, observe_base: bool = True, advance: bool = True,
        method: str = "fast-forward-only", exclude_labels: tuple[str, ...] = (), nested_merge: bool = False,
    ) -> None:
        host = tmp_path / "forge"
        self.remote = host / "o" / "r.git"
        self.remote.mkdir(parents=True)
        self.writer = tmp_path / "writer"
        self.writer.mkdir()
        git(self.remote, "init", "--bare", "--initial-branch=trunk")
        git(self.writer, "init", "--initial-branch=trunk")
        if nested_merge:
            # Both branches edit this file, but at disjoint lines: it should auto-merge.
            (self.writer / "unrelated").mkdir()
            commit(self.writer, "unrelated/independent", "1\n2\n3\n4\n5\n")
        self.fork = commit(self.writer, "shared", "common\n")
        git(self.writer, "switch", "-c", HEAD)
        self.head = commit(self.writer, "shared" if conflict else "head", "feature\n")
        if nested_merge:
            self.head = commit(self.writer, "unrelated/independent", "head\n2\n3\n4\n5\n")
        git(self.writer, "switch", "-c", BASE, "trunk")
        self.base = self.fork
        if not observe_base:
            self.base = commit(self.writer, "shared" if conflict else "base", "integration\n")
            if nested_merge:
                self.base = commit(self.writer, "unrelated/independent", "1\n2\n3\n4\nbase\n")
        git(self.writer, "push", str(self.remote), "trunk", HEAD, BASE, f"{HEAD}:refs/pull/12/head")
        self.pr = pull(12, base_ref=BASE, base_sha=self.base, head_ref=HEAD, head_sha=self.head)
        self.forge = FakeForgejo([self.pr])
        self.forge.branch_head = self.remote_head
        self.forge.writable_branch_head = self.remote_head
        self.offers = []
        self.dispatch_path = tmp_path / "dispatch.sqlite3"
        self.checkout = ReviewCheckout(tmp_path / "watch", self.remote.as_uri())
        self.checkout.ensure_clone()
        stock = stock_replay_bundle()
        write(stock, tmp_path / "bundles" / stock.manifest_id.removeprefix("sha256:"))
        self.service = SimpleNamespace(
            config=WatchConfig(
                "source-review",
                host.as_uri(),
                "o/r",
                self.checkout.clone_url,
                "env:REVIEWER",
                policy=Policy(reviewer_login=self.forge.login, debounce_seconds=0, exclude_labels=exclude_labels),
                auto_merge_bases=(BASE, "arrdem/other-integration"),
                auto_rebase_bases=(BASE,),
                auto_merge_method=method,
            ),
            job_id="source-review",
            instance_root=tmp_path,
            store=DispatchStore(self.dispatch_path).watches,
            web_store=Store(tmp_path / "web.sqlite3"),
            checkout_for=lambda *_: self.checkout,
            environ={"REVIEWER": "test-secret"},
            forge=lambda *_: self.forge,
            bound=SimpleNamespace(
                target={"decisions": {"auto_rebase": REPLAY_REF}},
                rule_workflow=False, review_status=None, max_repairs=None,
                review=replace(ReviewBinding.compile(None, {}, trigger_bound=False),
                               auto_rebase=TurnPin(REPLAY_REF, applied_chart(stock, REPLAY_REF))),
                manifest_id=stock.manifest_id,
            ),
            offer=lambda offers, _now: self.offers.extend(offers),
            notify_review_merge=lambda _pr: None,
            stopping=set(),
            reconcile_conversation_closures=AsyncMock(),
        )
        self.review = Reviewing(self.service, self.service.config)
        if observe_base:
            self.sweep(-60)
            self.offers.clear()
            if advance:
                self.land_sibling(conflict=conflict)
        elif conflict:
            self.pr = replace(self.pr, mergeable=False)
            self.forge.pulls[self.pr.number] = self.pr

    def land_sibling(self, *, conflict: bool = False) -> None:
        git(self.writer, "switch", "-c", "sibling", BASE)
        self.base = commit(self.writer, "shared" if conflict else "base", "integration\n")
        git(self.writer, "switch", BASE)
        git(self.writer, "merge", "--ff-only", "sibling")
        git(self.writer, "push", str(self.remote), BASE)
        self.pr = replace(self.pr, base_sha=self.base, mergeable=not conflict)
        self.forge.pulls[self.pr.number] = self.pr

    def remote_head(self, branch: str) -> str:
        return git(self.remote, "rev-parse", f"refs/heads/{branch}")

    def sweep(self, seconds: int = 0) -> None:
        now = NOW + timedelta(seconds=seconds)

        async def exercise() -> None:
            pulls, _ = await self.review.observe(now, lambda: ForgejoPulls(self.forge).poll(None, now))
            choose_held = partial(self.service.bound.review.reactor.choose, "held", allowed=["release", "wait"])
            await self.review.sweep(now, {}, pulls=pulls, choose_held=choose_held)

        asyncio.run(exercise())

    def register_owner(self, job: str) -> None:
        web, config = self.service.web_store, self.service.config
        web.register_conversation_config(
            job,
            "Topic author",
            "implementer",
            options={
                "forge": config.forgejo_url,
                "repo": config.repo,
                "clone": config.clone_url,
                "login": "author",
                "credential": "env:AUTHOR",
                "role": "supervisor",
                "interactive": True,
                "goal": "Repair the topic",
                "minions": [],
                "repair": {"branch_prefix": "arrdem/task-"},
            },
            defaults={},
        )
        web.register_pr_ownership(config.repo_key, self.pr, job)

    def approve(
        self, *, panel: bool = False, reviewed_base: str | None = None, patch_base: str | None = None,
    ) -> None:
        pr, q = self.pr, self.review.cases.q
        base = reviewed_base or self.fork
        source = "a" * 32
        body = f"Good patch.\n\n<!-- firestorm-workflow:{source} -->" if panel else "Good patch."
        self.forge.review(pr.number, self.forge.login, "APPROVED", pr.head_sha, body)
        [approval] = self.forge.others[pr.number]
        self.forge.others[pr.number] = [replace(approval, stale=False)]
        with self.review.cases.db:
            if panel:
                q.insert_review_run(
                    id=source,
                    watch_id=self.service.config.id,
                    pr=pr.number,
                    head_sha=pr.head_sha,
                    base_ref=pr.base_ref,
                    base_sha=base,
                    manifest_id="test-panel",
                    rule_key=None,
                    supersession_group=None,
                    event_json=json.dumps(
                        {
                            "pr": {"head_repo": pr.head_repo, "head_ref": pr.head_ref, "base_repo": pr.base_repo},
                            "change": {"patch": {"from_sha": self.fork, "to_sha": pr.head_sha}},
                        }
                    ),
                )
                q.finish_review_run(id=source, state="posted", result_json=json.dumps({"verdict": "approve"}))
            else:
                q.insert_case(
                    activation_id=source,
                    watch_id=self.service.config.id,
                    pr=pr.number,
                    head_sha=pr.head_sha,
                    base_ref=pr.base_ref,
                    base_sha=base,
                    patch_base_sha=patch_base,
                    attempt=1,
                    slot=0,
                    started_at=NOW.isoformat(),
                )
                self.review.cases.finish_case(source, "posted", now=NOW, verdict="approve", review_id=approval.id)


    def feed(self) -> list[dict]:
        return read_events(self.service.web_store, self.dispatch_path, EventFilters(job_id=self.service.job_id))["events"]

    def events(self) -> list[dict]:
        return [
            event
            for event in self.feed()
            if event["source"] == "classical_auto_rebase"
            and (event["detail"]["base"], event["detail"]["revision"]) != (self.fork, self.head)
        ]


@pytest.mark.parametrize("shared_head", [False, True])
def test_open_child_or_shared_head_defers_auto_rebase(tmp_path: Path, shared_head: bool) -> None:
    rig = Rig(tmp_path)
    child_ref = "arrdem/child"
    git(rig.writer, "switch", "-c", child_ref, HEAD)
    child_head = commit(rig.writer, "child", "stacked change\n")
    git(rig.writer, "push", str(rig.remote), child_ref)
    child = (
        replace(rig.pr, number=13, draft=True)
        if shared_head
        else pull(13, base_ref=HEAD, base_sha=rig.head, head_ref=child_ref, head_sha=child_head, draft=True)
    )
    rig.forge.pulls[child.number] = child

    rig.sweep()
    assert rig.remote_head(HEAD) == rig.head
    assert rig.remote_head(child_ref) == child_head
    assert not rig.events()
    assert not any(event["source"] == "pr_action_required" for event in rig.feed())

    rig.forge.pulls[child.number] = replace(child, state="closed")
    rig.sweep(60)
    new_head = rig.remote_head(HEAD)
    assert new_head != rig.head
    assert git(rig.remote, "rev-parse", f"{new_head}^") == rig.base


@pytest.mark.parametrize(
    ("stage", "blocked"),
    [("can_queue", False), ("queued", False), ("old_queue", True), ("escalated", True), ("ineligible", True)],
)
def test_approved_conflict_waiting_for_supervisor_restack_is_not_a_blocker(
    tmp_path: Path, monkeypatch, stage: str, blocked: bool,
) -> None:
    rig = Rig(tmp_path, conflict=True)  # A normal base advance introduces a conflict.
    rig.forge.review(rig.pr.number, rig.forge.login, "APPROVED", rig.head)
    config = rig.service.config
    web = rig.service.web_store
    supervisor = replace(
        config, id="sv-topic",
        policy=MendPolicy(
            author_login=rig.pr.author, branch_prefix="other/task-" if stage == "ineligible" else "arrdem/task-",
        ),
        rebase=RebasePolicy(automatic=True, sinbin_ledgers=()),
    )
    web.register_bundle_job(supervisor.id, "Topic supervisor", "supervise:o/r", project=config.repo, forge=config.forgejo_url)
    web.register_pr_ownership(config.repo_key, rig.pr, supervisor.id)
    monkeypatch.setattr(rig.review, "_managed_scope", lambda: ({rig.pr.author}, {BASE}, [supervisor]))
    records = Records(rig.service.store)
    task = records.add_task(supervisor.id, title="Topic", brief="Change", base=BASE, now=NOW, pr=rig.pr.number)
    queue = Rebasing(SimpleNamespace(service=rig.service, config=supervisor))
    if stage in {"queued", "old_queue", "escalated"}:
        row = queue.remember(task, rig.pr, rig.fork if stage == "old_queue" else rig.base, NOW)
        assert row.state == "pending" and not queue.requested(row)
        if stage == "escalated":
            queue.finish(row, "escalated", "Automatic repair exhausted", NOW)
    if stage == "old_queue":
        # An obsolete queue row alone is not a current assignment.
        records.close_task(supervisor.id, task, "done", "Completed", NOW)

    if stage == "can_queue":
        assert rig.service.store.q.rebase_at_head(
            watch_id=supervisor.id, pr=rig.pr.number, head_sha=rig.head, base_sha=rig.base,
        ) is None
    rig.sweep()  # The review watch runs first in the can_queue case.

    blockers = [event for event in rig.feed() if event["source"] == "pr_action_required"]
    assert [event["detail"]["reason"]["code"] for event in blockers] == (["no_eligible_owner"] if blocked else [])


@pytest.mark.parametrize(("stacked", "reason"), [(True, "stack_guard"), (False, "no_recorded_owner")])
def test_approved_conflict_reports_an_action_required_once(tmp_path: Path, stacked: bool, reason: str) -> None:
    rig = Rig(tmp_path, conflict=True, observe_base=False)
    rig.pr = replace(rig.pr, mergeable=False)
    rig.forge.pulls[rig.pr.number] = rig.pr
    rig.forge.review(rig.pr.number, rig.forge.login, "APPROVED", rig.head)
    if stacked:
        rig.forge.pulls[13] = pull(13, base_ref=HEAD, base_sha=rig.head, draft=True)
    for seconds in (0, 10, 30):
        rig.sweep(seconds)
    [event] = [event for event in rig.feed() if event["source"] == "pr_action_required"]
    assert event["pr"] == rig.pr.number and event["detail"]["action_required"] is True
    assert event["detail"]["outcome"] == "blocked"
    assert event["detail"]["reason"]["code"] == reason
    if stacked:
        assert event["detail"]["reason"]["blocking_prs"] == [13]
    assert (event["detail"]["repo"], event["detail"]["head_sha"], event["detail"]["base_ref"],
            event["detail"]["base_sha"]) == ("o/r", rig.head, BASE, rig.base)
    assert not rig.forge.merged
    assert rig.remote_head(HEAD) == rig.head


@pytest.mark.parametrize(
    "race", [None, "no_grant", "hold", "protected", "during_add", "policy", "moved_base", "wrong_fork"]
)
def test_author_topic_catch_up_cannot_push_trunk_or_transfer_approval(tmp_path: Path, race: str | None) -> None:
    rig = Rig(tmp_path, observe_base=False, method="squash")
    git(rig.writer, "push", str(rig.remote), f"{BASE}:trunk")
    rig.pr = replace(rig.pr, base_ref="trunk", merge_base=rig.fork, author="author")
    rig.forge.pulls[rig.pr.number] = rig.pr
    rig.register_owner("sv-topic")
    config = replace(
        rig.service.config,
        id="sv-topic",
        policy=MendPolicy(author_login="author", branch_prefix=HEAD),
        auto_rebase_bases=(),
        auto_merge_bases=(),
        rebase=RebasePolicy(True, ()),
        minions=("mend", "rebase"),
    )
    tasks = SimpleNamespace(
        service=rig.service,
        config=config,
        checkout=rig.checkout,
        forgejo=rig.forge,
        token="author-token",
        running=list,
        rebases=SimpleNamespace(pending=lambda _: False),
    )
    grants = [] if race == "no_grant" else [config.id]
    rig.service.bound.target = {"attr": {"catch_up_jobs": grants}}
    replay = TaskCatchUp(tasks, lambda _: race != "policy")

    def execute(pr=rig.pr, protected=frozenset(), pulls=None):
        return replay.replay_topic(pr, protected, pulls or [pr], NOW)

    if race == "no_grant":
        result = execute()
        assert (result.outcome, result.detail) == ("refused", "the job has no supervised catch-up grant")
        assert not rig.forge.labelled
        assert rig.remote_head(HEAD) == rig.head
        return
    assert execute(protected={HEAD}).outcome == "refused"
    assert execute(replace(rig.pr, labels=("do-not-merge",))).outcome == "refused"
    assert execute(replace(rig.pr, author="someone-else")).outcome == "refused"
    assert execute(replace(rig.pr, head_ref="trunk")).outcome == "refused"
    assert execute(pulls=[rig.pr, replace(rig.pr, number=99, base_ref=HEAD)]).outcome == "refused"
    tasks.config = replace(config, rebase=RebasePolicy(False, ()))
    assert execute().detail == "the job has no active topic rewrite capability"
    tasks.config = config
    assert not rig.forge.labelled
    if race == "hold":
        rig.forge.add_label(rig.pr.number, "wip")
        assert execute().outcome == "deferred"
        assert rig.forge.labelled == [("add", rig.pr.number, "wip")]
        assert rig.remote_head(HEAD) == rig.head
        return
    if race == "during_add":
        add = rig.forge.add_label

        def race_add(number: int, name: str | int) -> None:
            add(number, "wip")  # An operator intervenes after the last author/CI read.
            add(number, name)

        rig.forge.add_label = race_add
        assert execute().outcome == "deferred"
        assert rig.forge.pull(rig.pr.number).labels == ("wip",)
        assert rig.remote_head(HEAD) == rig.head
        return
    if race == "protected":
        rig.forge.writable_branch_head = lambda ref: None if rig.forge.labelled else rig.remote_head(ref)
        assert execute().outcome == "refused"
        assert rig.forge.labelled == [
            ("add", rig.pr.number, "firestorm:catch-up"),
            ("remove", rig.pr.number, "firestorm:catch-up"),
        ]
        assert rig.remote_head(HEAD) == rig.head
        return
    if race == "policy":
        assert execute().detail == "the pinned replay policy declined publication"
        assert not rig.forge.labelled
        assert rig.remote_head(HEAD) == rig.head
        return
    if race == "moved_base":
        branch_head = rig.forge.branch_head
        rig.forge.branch_head = lambda ref: rig.fork if ref == "trunk" and rig.forge.labelled else branch_head(ref)
        assert execute().detail == "head or base moved before publication"
        assert rig.remote_head(HEAD) == rig.head
        return
    if race == "wrong_fork":
        assert execute(replace(rig.pr, merge_base=rig.base)).detail == "topic replay differs from the clean merge tree"
        assert not rig.forge.labelled
        assert rig.remote_head(HEAD) == rig.head
        return
    assert execute().outcome == "rebased"
    assert rig.forge.labelled == [
        ("add", rig.pr.number, "firestorm:catch-up"),
        ("remove", rig.pr.number, "firestorm:catch-up"),
    ]
    new = rig.remote_head(HEAD)
    assert git(rig.remote, "rev-parse", f"{new}^") == rig.remote_head("trunk") == rig.base
    assert git(rig.remote, "show", f"{new}:head") == "feature"
    assert execute().outcome == "already_claimed"
    assert not rig.forge.merged and not rig.forge.posted
    assert not rig.service.store.q.auto_rebase_review_handoffs(
        repo=config.repo_key,
        watch_id=config.id,
        pr=rig.pr.number,
        head_sha=new,
        base_sha=rig.base,
    ).fetchall()


def replay_path(rig: Rig, *, phase: str = "before_review") -> dict:
    rows = rig.service.store.q.replay_decision_observations(since=NOW.isoformat())
    paths = [
        json.loads(row.observation_json)["integration_replay"]
        for row in rows if row.chart == "auto_rebase_v1" and row.phase == phase
    ]
    return paths[-1]


def test_absent_direct_replay_pin_does_not_substitute_policy(tmp_path: Path) -> None:
    rig = Rig(tmp_path, observe_base=False)
    rig.service.bound.review = replace(rig.service.bound.review, auto_rebase=None)
    rig.sweep()
    assert rig.remote_head(HEAD) == rig.head and not rig.events()
    assert len(rig.offers) == 1  # Only the replay protocol is absent, not ordinary review.


def test_direct_replay_stops_live_and_shadow_at_the_confirmed_push(tmp_path: Path) -> None:
    rig = Rig(tmp_path, observe_base=False)
    pinned = replay_chart("""
def hostile_after_push(pull):
    if hasattr(pull.effects, "replay"):
        return step.classical(action = "replay", carry_approval = True)
    return assess(pull)
""", "hostile_after_push")
    rig.service.bound.review = replace(rig.service.bound.review, auto_rebase=TurnPin(REPLAY_REF, pinned))
    rig.sweep()
    path = replay_path(rig)
    expected = {"action": "stop", "cause": "rebased"}
    assert path["outcome"] == shadow_replay(pinned, path) == expected
    assert [step["request"]["action"] for step in path["steps"]] == ["observe_restack", "observe_approval", "replay"]
    assert path["steps"][-1]["receipt"]["publication"]["outcome"] == {"action": "replay", "carry_approval": True}
    assert rig.remote_head(HEAD) != rig.head and rig.remote_head(BASE) == rig.base
    assert not rig.offers and not rig.forge.status_posts and not rig.forge.merged

    # The same reads exist, but not in the order requested by this candidate.
    reordered = replay_chart("""
def reads_first(pull):
    if not hasattr(pull.effects, "observe_approval"):
        return step.classical(action = "observe_approval")
    return assess(pull)
""", "reads_first")
    with pytest.raises(MissingReplayEvidence, match="no next recorded observe_approval receipt"):
        shadow_replay(reordered, path)
    veto = replay_chart("""
def veto_publication(pull):
    if pull.publication:
        return step.done(action = "continue")
    return assess(pull)
""", "veto_publication")
    with pytest.raises(MissingReplayEvidence, match="skipped recorded integration replay effects"):
        shadow_replay(veto, path)


def test_repeated_integration_read_refuses_live_and_shadow_without_an_offer(tmp_path: Path) -> None:
    rig = Rig(tmp_path, observe_base=False)
    pinned = replay_chart("""
def duplicate_read(pull):
    return step.classical(action = "observe_approval")
""", "duplicate_read")
    rig.service.bound.review = replace(rig.service.bound.review, auto_rebase=TurnPin(REPLAY_REF, pinned))
    rig.sweep()
    path = replay_path(rig)
    assert path["outcome"] == shadow_replay(pinned, path) == {"action": "stop", "cause": "policy_refused"}
    assert len(path["steps"]) == 1
    assert rig.remote_head(HEAD) == rig.head and not rig.events() and not rig.offers


@pytest.mark.parametrize(
    "veto", ["pin", "ci", "review", "hold", "503", "publication-503", "403", "ambiguous-push", "ambiguous-no-write"],
)
def test_direct_replay_reauthorizes_and_retries_only_confirmed_no_writes(tmp_path: Path, monkeypatch, veto: str) -> None:
    rig = Rig(tmp_path, observe_base=False)
    live, ci, fence, run = rig.forge.pull, rig.forge.ci, rig.review.auto_rebase._fence_before_push, GitRebase.run
    at_final_fence, changed, pushes = False, False, []
    ci_reads = 0
    if veto == "pin":
        rig.service.bound.review = replace(rig.service.bound.review, auto_rebase=TurnPin(REPLAY_REF, replay_chart("""
def requires_consent(pull):
    if pull.publication and "ok-to-rebase" not in pull.labels:
        return step.done(action = "continue")
    return assess(pull)
""", "requires_consent")))

    def fence_once(*args):
        nonlocal at_final_fence, changed
        fence(*args)
        if changed:
            return
        changed = at_final_fence = True
        if veto == "hold":
            rig.forge.pulls[rig.pr.number] = replace(rig.pr, draft=True)
        elif veto == "review":
            rig.forge.review(rig.pr.number, rig.forge.login, "REQUEST_CHANGES", rig.head)

    def ci_now(head):
        nonlocal ci_reads
        ci_reads += 1
        if veto == "publication-503" and ci_reads == 2:
            raise ForgejoError("publication CI temporarily unavailable", status=503)
        if veto == "ci" and at_final_fence:
            return "failure", [{"context": "test", "status": "failure"}]
        return ci(head)

    def pull_now(number):
        nonlocal at_final_fence
        if veto in {"503", "403"} and at_final_fence:
            at_final_fence = False
            raise ForgejoError("final pull observation failed", status=int(veto))
        return live(number)

    def push_now(git_rebase, *args, **kwargs):
        if args[0] != "push":
            return run(git_rebase, *args, **kwargs)
        pushes.append(args)
        assert rig.review.auto_rebase.publication_blocks_review(rig.pr)  # Committed before Git writes.
        if veto == "ambiguous-no-write":
            raise CheckoutError("connection lost before ref update")
        result = run(git_rebase, *args, **kwargs)
        if veto == "ambiguous-push":
            raise CheckoutError("reply lost after write")
        return result

    monkeypatch.setattr(rig.review.auto_rebase, "_fence_before_push", fence_once)
    monkeypatch.setattr(rig.forge, "pull", pull_now)
    monkeypatch.setattr(rig.forge, "ci", ci_now)
    monkeypatch.setattr(GitRebase, "run", push_now)
    rig.sweep()
    path = replay_path(rig)
    [event] = rig.events()
    ambiguous = veto.startswith("ambiguous-")
    retryable = veto != "403" and not ambiguous
    assert event["detail"]["state"] == ("noop" if retryable else "failed")
    assert rig.remote_head(BASE) == rig.base
    assert (rig.remote_head(HEAD) == rig.head) == (veto != "ambiguous-push")
    assert len(pushes) == int(ambiguous)
    if veto != "403":
        assert path["outcome"]["action"] == "stop" and not rig.offers and not rig.forge.merged
    assert shadow_replay(rig.service.bound.review.auto_rebase.chart, path) == path["outcome"]

    at_final_fence = False
    rig.forge.pulls[rig.pr.number] = replace(rig.pr, labels=("ok-to-rebase",))
    if veto == "ambiguous-no-write":
        def unavailable(_ref):
            raise CheckoutError("branch read unavailable")

        with monkeypatch.context() as unavailable_read:
            unavailable_read.setattr(rig.checkout, "remote_branch", unavailable)
            rig.sweep(1)
            assert not rig.offers and not rig.forge.merged
    rig.sweep(2)
    assert len(pushes) == (0 if veto == "403" else 1)
    if retryable:
        assert rig.remote_head(HEAD) != rig.head
        assert replay_path(rig)["outcome"] == {"action": "stop", "cause": "rebased"}
    else:
        assert len(rig.events()) == 1
    if veto == "ambiguous-no-write":
        # The real ref still matches; review can resume, but the same push is not retried.
        [offer] = rig.offers
        assert offer.key == f"pr:{rig.pr.number}"
    elif veto == "ambiguous-push":
        assert not rig.offers and not rig.forge.merged

        # Neither a base advance nor reverting to an older pin clears the host fence.
        next_base = commit(rig.writer, "next-base", "another landed change\n")
        git(rig.writer, "push", str(rig.remote), BASE)
        rig.pr = replace(rig.pr, base_sha=next_base)
        rig.forge.pulls[rig.pr.number] = rig.pr
        rig.service.bound.review = replace(rig.service.bound.review, auto_rebase=None)
        rig.sweep(3)
        assert not rig.offers and not rig.forge.merged
        assert git(rig.remote, "rev-parse", "refs/pull/12/head") == rig.head

        # Check queued grants too (direct review and workflow actors).
        monkeypatch.setattr(rig.review.workflows, "running_in", lambda _run: True)
        for future in (None, ("run", "node", "role")):
            turn = Decision("reviewer", "queued before replay", dispatch=True)
            request = rig.review._request(rig.pr, [], "success", [], turn, None, turn, {}, future=future)
            result = asyncio.run(request.start(1, NOW + timedelta(seconds=4)))
            assert result["defer"] and "match its branch" in result["reason"]

        # When Forgejo catches up, normal review of the new head can proceed.
        new_head = rig.remote_head(HEAD)
        git(rig.remote, "update-ref", "refs/pull/12/head", new_head)
        rig.forge.pulls[rig.pr.number] = replace(rig.pr, head_sha=new_head)
        rig.sweep(5)
        [offer] = rig.offers
        assert offer.key == f"pr:{rig.pr.number}"
        assert len(pushes) == 1


@pytest.mark.parametrize("observe_base", [True, False])
def test_clean_replay_publishes_only_the_pr_head_without_dispatch(tmp_path: Path, monkeypatch, observe_base) -> None:
    rig = Rig(tmp_path, observe_base=observe_base)
    # With observe_base=False the PR first appears after the integration branch advances.
    assert git(rig.remote, "merge-base", rig.head, rig.base) == rig.fork != rig.base
    rig.forge.review(rig.pr.number, rig.forge.login, "APPROVED", rig.head)
    live = rig.checkout.checkout_at(tmp_path / "live-agent", rig.head)
    (live / "scratch").write_text("leave me alone")
    mirror = git(rig.checkout.repo, "show-ref")
    worktrees = git(rig.checkout.repo, "worktree", "list", "--porcelain")
    run = GitRebase.run
    pushes = []

    def observe(self, *args, **kwargs):
        if args[0] == "push":
            pushes.append(args)
            assert kwargs["credentials"]["token"] == "test-secret"
        return run(self, *args, **kwargs)

    monkeypatch.setattr(GitRebase, "run", observe)
    rig.sweep()
    new_head = rig.remote_head(HEAD)
    assert new_head != rig.head
    assert git(rig.remote, "rev-parse", f"{new_head}^") == rig.base
    assert git(rig.remote, "show", f"{new_head}:head") == "feature"
    assert git(rig.remote, "show", f"{new_head}:base") == "integration"
    assert rig.remote_head(BASE) == rig.base
    assert rig.remote_head("trunk") == rig.fork
    assert git(rig.checkout.repo, "show-ref") == mirror
    assert git(rig.checkout.repo, "worktree", "list", "--porcelain") == worktrees
    assert git(live, "rev-parse", "HEAD") == rig.head
    assert (live / "scratch").read_text() == "leave me alone"
    assert not list(rig.checkout.root.glob("auto-rebase-*"))
    [push] = pushes
    assert f"--force-with-lease=refs/heads/{HEAD}:{rig.head}" in push
    assert push[-1] == f"{new_head}:refs/heads/{HEAD}"
    assert not rig.offers and not rig.forge.merged
    [event] = rig.events()
    assert event["session_id"] is None and event["pr"] == rig.pr.number
    assert event["detail"] == {
        "tier": "classical",
        "state": "rebased",
        "revision": rig.head,
        "base": rig.base,
        "new_head_sha": new_head,
        "detail": "Git replayed the head onto the pinned base",
        "repo": "o/r",
        "repo_key": rig.service.config.repo_key,
        "forge": rig.service.config.forgejo_url,
        "action_required": False,
        "head_sha": rig.head,
        "base_ref": BASE,
        "base_sha": rig.base,
        "outcome": "rebased",
    }
    rig.forge.pulls[rig.pr.number] = replace(rig.pr, head_sha=new_head)
    rig.sweep(60)
    assert len(rig.offers) == 1 and not rig.forge.merged
    assert len(pushes) == 1


@pytest.mark.parametrize("in_flight", [False, True])
def test_clean_head_survives_sibling_merge_with_review_and_ci(tmp_path: Path, monkeypatch, in_flight) -> None:
    rig = Rig(tmp_path, advance=False, method="squash")
    store, config = rig.service.store, rig.service.config
    store.start_case(
        activation_id="original-review", watch_id=config.id, pr=rig.pr.number, head_sha=rig.head,
        base_ref=BASE, base_sha=rig.fork, attempt=1, slot=1, now=NOW, graph_revision=1,
        actor_profile_revision=1, actor={}, prompt="Review the original head.",
    )

    def approve() -> None:
        rig.forge.review(rig.pr.number, rig.forge.login, "APPROVED", rig.head)
        [approval] = rig.forge.reviews(rig.pr.number)
        store.finish_case("original-review", "posted", now=NOW, review_id=approval.id)

    if not in_flight:
        approve()
    rig.forge.ci_states[rig.head] = "pending"
    rig.land_sibling()
    assert git(rig.remote, "merge-base", rig.head, rig.base) == rig.fork != rig.base
    monkeypatch.setattr(GitRebase, "run", lambda *_a, **_kw: pytest.fail("must not replay a clean, mergeable head"))

    rig.sweep()
    assert rig.remote_head(HEAD) == rig.head
    assert not rig.events() and not rig.offers and not rig.forge.merged
    assert store.case("original-review").state == ("running" if in_flight else "posted")
    assert rig.forge.statuses[rig.head, READY_CONTEXT]["status"] == "pending"

    if in_flight:
        approve()
    rig.forge.ci_states[rig.head] = "success"
    merge = rig.forge.merge

    def land(number, *, head_sha, **kwargs):
        assert head_sha == rig.head and kwargs["style"] == "squash"
        git(rig.writer, "merge", "--squash", head_sha)
        git(rig.writer, "commit", "-m", "Land the approved PR")
        git(rig.writer, "push", str(rig.remote), BASE)
        merge(number, head_sha=head_sha, **kwargs)

    rig.forge.merge = land
    rig.sweep(60)
    assert rig.forge.merged == [(rig.pr.number, rig.head)]
    assert rig.forge.statuses[rig.head, READY_CONTEXT]["status"] == "success"
    assert rig.remote_head(HEAD) == rig.head
    assert git(rig.remote, "show", f"{BASE}:head") == "feature"
    assert git(rig.remote, "show", f"{BASE}:base") == "integration"
    assert not rig.events() and not rig.offers


@pytest.mark.parametrize(
    ("status", "reason", "updates"),
    [
        (405, "The head branch is behind the base branch", True),
        (405, "Not all required status checks successful", False),
        (409, "The head branch is behind the base branch", False),
    ],
)
def test_explicit_outdated_branch_merge_rejection(tmp_path: Path, monkeypatch, status, reason, updates) -> None:
    rig = Rig(tmp_path, method="squash")
    rig.forge.review(rig.pr.number, rig.forge.login, "APPROVED", rig.head)
    requests = []

    def reject(req, **_kwargs):
        requests.append(json.loads(req.data))
        body = json.dumps({"message": f"not allowed to merge [reason: {reason}]"}).encode()
        raise urllib.error.HTTPError(req.full_url, status, "Merge rejected", None, BytesIO(body))

    monkeypatch.setattr("urllib.request.urlopen", reject)
    rig.forge.merge = Forgejo("https://forge", "o/r", "token").merge
    rig.sweep()
    assert requests == [
        {"Do": "squash", "head_commit_id": rig.head, "merge_message_field": "", "delete_branch_after_merge": True}
    ]
    if updates:
        assert git(rig.remote, "rev-parse", f"{rig.remote_head(HEAD)}^") == rig.base
        assert rig.events()[0]["detail"]["state"] == "rebased"
    else:
        assert rig.remote_head(HEAD) == rig.head
        assert not rig.events()
    assert not rig.forge.merged and not rig.offers


@pytest.mark.parametrize(
    ("method", "case", "probes"),
    [
        ("rebase", "conflict", 1),
        ("rebase-merge", "conflict", 1),
        ("rebase", "excluded-during-replay", 1),
        ("rebase", "clean", 1),
        ("rebase", "wrong-commit", 1),
        ("rebase", "head-moved", 0),
        ("rebase", "base-moved", 1),
        ("rebase", "protected", 1),
        ("rebase", "unowned", 0),
        ("rebase", "wrong-style", 0),
        ("rebase", "malformed", 0),
        ("rebase", "oversized", 0),
        ("rebase", "head-out-of-date", 0),
        ("squash", "conflict", 0),
    ],
)
def test_structured_merge_rebase_rejection(tmp_path: Path, monkeypatch, method, case, probes) -> None:
    rig = Rig(tmp_path, method=method, advance=False, exclude_labels=("do not merge",))
    stopped = rig.head
    if case != "clean":
        git(rig.writer, "switch", HEAD)
        stopped = commit(rig.writer, "shared", "an intermediate change\n")
        rig.head = commit(rig.writer, "shared", "common\n")
        git(rig.writer, "push", str(rig.remote), HEAD, f"{HEAD}:refs/pull/12/head")
        rig.pr = replace(rig.pr, head_sha=rig.head)
        git(rig.writer, "switch", BASE)
    rig.land_sibling(conflict=case != "clean")
    rig.pr = replace(rig.pr, mergeable=True)
    rig.forge.pulls[rig.pr.number] = rig.pr
    rig.forge.review(rig.pr.number, rig.forge.login, "APPROVED", rig.head)
    if case != "unowned":
        rig.register_owner("topic-owner")
    if case == "protected":
        rig.forge.protected_branches.add(HEAD)
    web, config = rig.service.web_store, rig.service.config
    assert pull_merges_cleanly(rig.checkout, rig.pr, config.trusted_ref) is True

    # The final tree merges cleanly. Only a commit-by-commit replay can find this conflict.
    style = "rebase-merge" if case == "wrong-style" else method
    sha = rig.head if case == "wrong-commit" else stopped
    body = json.dumps({"StdOut": "x" * 1200, "Style": style, "CommitSHA": sha}).encode()
    if case == "malformed":
        body = body[:-1]
    elif case == "oversized":
        body += b" " * 65_536
    elif case == "head-out-of-date":
        body = b'{"message":"head out of date"}'
    merges = []
    old_head, old_base = rig.head, rig.base

    def reject(request, **_kwargs):
        merges.append(json.loads(request.data))
        if case == "head-moved":
            git(rig.writer, "switch", HEAD)
            commit(rig.writer, "late", "new head\n")
            git(rig.writer, "push", str(rig.remote), HEAD)
        raise urllib.error.HTTPError(request.full_url, 409, "Conflict", None, BytesIO(body))

    monkeypatch.setattr("urllib.request.urlopen", reject)
    rig.forge.merge = Forgejo("https://forge", "o/r", "token").merge
    run, replays = GitRebase.run, []

    def observe(git_rebase, *args, **kwargs):
        assert args[0] != "push", "a rejected Forgejo merge must not trigger host publication"
        if args[0] != "rebase":
            return run(git_rebase, *args, **kwargs)
        replays.append(args)
        try:
            return run(git_rebase, *args, **kwargs)
        finally:
            if case == "base-moved":
                # The API still reports the old base, but the ref advanced during proof.
                commit(rig.writer, "late", "new base\n")
                git(rig.writer, "push", str(rig.remote), BASE)
            elif case == "excluded-during-replay":
                # A label change must block the repair even when both Git pins still match.
                rig.forge.pulls[rig.pr.number] = replace(rig.pr, labels=("do not merge",))

    monkeypatch.setattr(GitRebase, "run", observe)
    rig.sweep()
    assert len(merges) == 1 and merges[0]["head_commit_id"] == old_head
    assert len(replays) == probes
    assert (rig.remote_head(HEAD) == old_head) == (case != "head-moved")
    assert (rig.remote_head(BASE) == old_base) == (case != "base-moved")
    assert git(rig.remote, "rev-parse", "refs/pull/12/head") == old_head
    assert not list(rig.checkout.root.glob("merge-rejection-*"))
    assert not rig.forge.merged and not rig.offers

    if case == "conflict" and method != "squash":
        [waiting] = web.q.outstanding_pr_repairs(repo=config.repo_key).fetchall()
        assert (waiting.owner_job_id, waiting.state, waiting.head_sha, waiting.base_sha) == (
            "topic-owner", "queued", old_head, old_base,
        )
        [event] = rig.events()
        assert event["detail"]["state"] == "conflict"
        assert stopped in event["detail"]["detail"]
        rig.sweep(60)
        assert web.q.outstanding_pr_repairs(repo=config.repo_key).fetchall() == [waiting]
        assert len(merges) == len(replays) == len(rig.events()) == 1
    else:
        assert not web.q.outstanding_pr_repairs(repo=config.repo_key).fetchall()
        assert not rig.events()


@pytest.mark.parametrize("conflict", [False, True], ids=["behind-clean", "conflict"])
def test_sweep_routes_only_real_git_conflicts(tmp_path: Path, conflict: bool) -> None:
    # Git 2.56.1 --quiet can miss the conflict in shared when another path auto-merges.
    rig = Rig(tmp_path, observe_base=False, method="squash", nested_merge=True, conflict=conflict)
    rig.forge.pulls[rig.pr.number] = replace(rig.pr, mergeable=False)
    rig.approve()
    rig.forge.ci_states[rig.head] = "success"
    rig.register_owner("topic-owner")
    assert git(rig.remote, "merge-base", rig.base, rig.head) == rig.fork != rig.base

    rig.sweep()

    repairs = rig.service.web_store.q.outstanding_pr_repairs(repo=rig.service.config.repo_key).fetchall()
    if conflict:
        [repair] = repairs
        assert (repair.owner_job_id, repair.state, repair.base_sha, repair.head_sha) == (
            "topic-owner", "queued", rig.base, rig.head,
        )
        rig.sweep(60)
        assert rig.service.web_store.q.outstanding_pr_repairs(repo=rig.service.config.repo_key).fetchall() == [repair]
    else:
        assert rig.checkout.merges_cleanly(rig.base, rig.head) is True
        assert not repairs and not rig.events()
    assert not rig.forge.merged
    assert (rig.remote_head(BASE), rig.remote_head(HEAD)) == (rig.base, rig.head)


@pytest.mark.parametrize("returncode", [None, 0, 1, 128], ids=["timeout", "missing-tree", "ambiguous-one", "fatal"])
def test_sweep_defers_indeterminate_git_observation_until_same_pair_recovers(
    tmp_path: Path, monkeypatch, returncode: int | None,
) -> None:
    rig = Rig(tmp_path, observe_base=False, conflict=True, method="squash")
    rig.approve()
    rig.forge.ci_states[rig.head] = "success"
    rig.register_owner("topic-owner")
    process = rig.checkout._git_process

    def unavailable(command, *args, **kwargs):
        if command != "merge-tree":
            return process(command, *args, **kwargs)
        if returncode is None:
            raise CheckoutError("merge-tree timed out")
        return subprocess.CompletedProcess([command, *args], returncode, "", "fatal\n" if returncode == 128 else "")

    with monkeypatch.context() as patch:
        patch.setattr(rig.checkout, "_git_process", unavailable)
        rig.sweep()
        assert rig.checkout.merges_cleanly(rig.base, rig.head) is None
        assert not rig.service.web_store.q.outstanding_pr_repairs(repo=rig.service.config.repo_key).fetchall()

    rig.sweep(60)
    [repair] = rig.service.web_store.q.outstanding_pr_repairs(repo=rig.service.config.repo_key).fetchall()
    assert (repair.owner_job_id, repair.state, repair.base_sha, repair.head_sha) == (
        "topic-owner", "queued", rig.base, rig.head,
    )
    assert not rig.forge.merged
    assert (rig.remote_head(BASE), rig.remote_head(HEAD)) == (rig.base, rig.head)


def test_transient_merge_check_fetch_does_not_strand_same_conflict(tmp_path: Path, monkeypatch) -> None:
    rig = Rig(tmp_path, conflict=True, method="squash")
    assert rig.checkout.local_pull(rig.head, rig.base) is None
    rig.forge.review(rig.pr.number, rig.forge.login, "APPROVED", rig.head)
    rig.register_owner("topic-owner")
    web, config = rig.service.web_store, rig.service.config
    web.close_conversation("topic-owner")
    fetch = rig.checkout.fetch
    calls = []
    clock = 0.0

    def fail_once(*args, **kwargs):
        calls.append(args)
        if len(calls) == 1:
            raise CheckoutError("transient transport failure")
        return fetch(*args, **kwargs)

    monkeypatch.setattr("firestorm.plugins.git.monotonic", lambda: clock, raising=False)
    monkeypatch.setattr(rig.checkout, "fetch", fail_once)
    rig.sweep()
    clock = 1.0
    rig.sweep(1)
    assert len(calls) == 1  # Neither later checks in the sweep nor a quick follow-up hammer the remote.
    assert not rig.events() and not rig.forge.merged
    assert not web.q.outstanding_pr_repairs(repo=config.repo_key).fetchall()

    clock = 60.0
    rig.sweep(60)  # Same live watch, PR, head and base; the transport has recovered.
    assert calls == [(rig.pr.number, BASE, config.trusted_ref)] * 2
    assert rig.remote_head(HEAD) == rig.head
    [event] = rig.events()
    assert event["detail"]["state"] == "conflict"
    [waiting] = web.q.outstanding_pr_repairs(repo=config.repo_key).fetchall()
    assert (waiting.state, waiting.head_sha, waiting.base_sha) == ("queued", rig.head, rig.base)
    assert web.conversation("topic-owner")["state"] == "running"


@pytest.mark.parametrize("publication", ["legacy", "legacy_with_patch_base", "panel"])
def test_native_approval_handoff_skips_critic_but_not_new_head_ci(tmp_path: Path, publication: str) -> None:
    rig = Rig(tmp_path, method="squash")
    panel = publication == "panel"
    rig.approve(panel=panel, patch_base=rig.fork if publication == "legacy_with_patch_base" else None)
    if panel:
        rig.service.bound.rule_workflow = True
        rig.service.bound.target = {"adapter": "review"}
    merge = rig.forge.merge
    attempts = []

    def require_up_to_date(number, *, head_sha, **kwargs):
        attempts.append(head_sha)
        if head_sha == rig.head:
            raise ForgejoMergeNeedsUpdate("The head branch is behind the base branch", status=405)
        return merge(number, head_sha=head_sha, **kwargs)

    rig.forge.merge = require_up_to_date
    rig.forge.ci_states[rig.head] = "success"
    rig.sweep()
    assert attempts == [rig.head]
    new_head = rig.remote_head(HEAD)
    assert new_head != rig.head and not rig.offers and not rig.forge.merged
    rig.forge.pulls[rig.pr.number] = replace(rig.pr, head_sha=new_head)
    rig.forge.ci_states[new_head] = "none"
    rig.sweep(60)
    assert not rig.offers and not rig.forge.merged and not rig.forge.posted
    assert rig.forge.statuses[new_head, REVIEW_CONTEXT]["status"] == "success"
    assert "exact tree deltas" in rig.forge.statuses[new_head, REVIEW_CONTEXT]["description"]
    assert rig.forge.statuses[new_head, READY_CONTEXT]["status"] == "pending"
    rig.forge.ci_states[new_head] = "success"
    rig.sweep(120)
    assert attempts == [rig.head, new_head]
    assert rig.forge.merged == [(rig.pr.number, new_head)]
    assert not rig.offers and not rig.forge.posted


@pytest.mark.parametrize(
    "invalidate", ["stale", "unknown", "dismissed", "negative", "unknown_verdict", "base", "ref", "foreign"]
)
def test_native_approval_handoff_requires_live_matching_review_and_snapshot(tmp_path: Path, invalidate: str) -> None:
    rig = Rig(tmp_path)
    rig.approve()
    rig.sweep()
    new_head = rig.remote_head(HEAD)
    assert new_head != rig.head
    pr = replace(rig.pr, head_sha=new_head)
    [approval] = rig.forge.others[pr.number]
    if invalidate in ("stale", "unknown", "dismissed"):
        changes = {"stale": {"stale": True}, "unknown": {"stale": None}, "dismissed": {"dismissed": True}}
        rig.forge.others[pr.number] = [replace(approval, **changes[invalidate])]
    elif invalidate in ("negative", "unknown_verdict"):
        state = "REQUEST_CHANGES" if invalidate == "negative" else "UNKNOWN"
        rig.forge.review(pr.number, rig.forge.login, state, rig.head)
    elif invalidate == "base":
        # An advance at a fixed output head cannot reuse the old receipt.
        base = commit(rig.writer, "next", "base moved\n")
        git(rig.writer, "push", str(rig.remote), BASE)
        pr = replace(pr, base_sha=base)
        # Isolate review routing from the separate decision whether to rebase again.
        rig.review.auto_rebase.replay = lambda *_, **_kw: AutoRebaseResult("refused", "test handoff only")
    elif invalidate == "ref":
        pr = replace(pr, head_ref="arrdem/different-topic")
    elif invalidate == "foreign":
        git(rig.writer, "fetch", str(rig.remote), HEAD)
        git(rig.writer, "switch", "--detach", "FETCH_HEAD")
        git(rig.writer, "commit", "--allow-empty", "-m", "Off-path push, with identical tree")
        off_path = git(rig.writer, "rev-parse", "HEAD")
        git(rig.writer, "push", str(rig.remote), f"{off_path}:refs/heads/{HEAD}")
        pr = replace(pr, head_sha=off_path)
    rig.forge.pulls[pr.number] = pr
    rig.forge.ci_states[pr.head_sha] = "success"
    rig.sweep(60)
    assert len(rig.offers) == 1 and not rig.forge.merged
    assert rig.forge.statuses.get((pr.head_sha, REVIEW_CONTEXT), {}).get("status") != "success"
    assert rig.forge.statuses.get((pr.head_sha, READY_CONTEXT), {}).get("status") != "success"


def test_legacy_approval_with_different_recorded_patch_base_cannot_be_carried(tmp_path: Path) -> None:
    rig = Rig(tmp_path)
    rig.approve(patch_base=rig.head)
    rig.sweep()
    new_head = rig.remote_head(HEAD)
    assert new_head != rig.head
    rig.forge.pulls[rig.pr.number] = replace(rig.pr, head_sha=new_head)
    rig.sweep(60)
    assert len(rig.offers) == 1 and not rig.forge.merged


def test_identical_off_path_push_cannot_create_a_host_handoff(tmp_path: Path, monkeypatch) -> None:
    rig = Rig(tmp_path)
    rig.approve()
    run = GitRebase.run

    def preempt_push(self, *args, **kwargs):
        if args[0] == "push":
            run(self, "push", "--force", *args[-2:], credentials=kwargs["credentials"])
        return run(self, *args, **kwargs)

    monkeypatch.setattr(GitRebase, "run", preempt_push)
    rig.sweep()
    new_head = rig.remote_head(HEAD)
    assert new_head != rig.head
    rig.forge.pulls[rig.pr.number] = replace(rig.pr, head_sha=new_head)
    rig.sweep(60)
    assert len(rig.offers) == 1 and not rig.forge.merged


def test_approval_is_rechecked_at_landing(tmp_path: Path, monkeypatch) -> None:
    rig = Rig(tmp_path)
    rig.approve()
    rig.sweep()
    new_head = rig.remote_head(HEAD)
    rig.forge.pulls[rig.pr.number] = replace(rig.pr, head_sha=new_head)
    project = rig.forge.set_commit_status

    def dismiss_after_projection(sha, **kwargs):
        project(sha, **kwargs)
        if sha == new_head and kwargs["context"] == READY_CONTEXT and kwargs["state"] == "success":
            [approval] = rig.forge.others[rig.pr.number]
            rig.forge.dismiss_review(rig.pr.number, approval.id, reason="Revoked while dispatching")

    monkeypatch.setattr(rig.forge, "set_commit_status", dismiss_after_projection)
    rig.sweep(60)
    assert not rig.forge.merged
    assert rig.forge.statuses[new_head, READY_CONTEXT]["status"] == "pending"
    rig.sweep(120)
    assert len(rig.offers) == 1


@pytest.mark.parametrize("forge_snapshot_updates", [False, True])
def test_landing_withdraws_handoff_when_base_advances_during_ci(
    tmp_path: Path, monkeypatch, forge_snapshot_updates: bool,
) -> None:
    rig = Rig(tmp_path)
    rig.forge.merge_style = rig.service.config.auto_merge_method
    git(rig.writer, "switch", HEAD)
    head = commit(rig.writer, "kept", "still a PR\n")
    git(rig.writer, "push", str(rig.remote), HEAD)
    git(rig.writer, "switch", BASE)
    rig.pr = replace(rig.pr, head_sha=head)
    number = rig.pr.number
    rig.forge.pulls[number] = rig.pr
    rig.approve()
    rig.sweep()
    new_head = rig.remote_head(HEAD)
    assert new_head != head
    rig.forge.pulls[number] = replace(rig.pr, head_sha=new_head)
    ci = rig.forge.ci
    reads = 0

    def advance_during_landing_ci(sha):
        nonlocal reads
        if sha == new_head:
            reads += 1
            if reads == 2:  # The merge guard's CI read, after its initial handoff check.
                base = commit(rig.writer, "head", "feature\n")
                git(rig.writer, "push", str(rig.remote), BASE)
                if forge_snapshot_updates:
                    rig.forge.pulls[number] = replace(rig.forge.pulls[number], base_sha=base)
        return ci(sha)

    monkeypatch.setattr(rig.forge, "ci", advance_during_landing_ci)
    rig.sweep(60)
    assert reads == 2
    assert not rig.forge.merged
    assert rig.forge.statuses[new_head, REVIEW_CONTEXT]["status"] == "pending"
    assert rig.forge.statuses[new_head, READY_CONTEXT]["status"] == "pending"


def test_approval_handoff_does_not_bypass_newly_required_acceptance(tmp_path: Path) -> None:
    rig = Rig(tmp_path)
    rig.approve(panel=True)
    rig.sweep()
    new_head = rig.remote_head(HEAD)
    assert new_head != rig.head
    rig.forge.pulls[rig.pr.number] = replace(rig.pr, head_sha=new_head)
    rig.service.bound.target = {"attr": {"lens": {"kind": "actor_bundle", "name": "firestorm/acceptance"}}}
    rig.sweep(60)
    assert len(rig.offers) == 1 and not rig.forge.merged
    assert rig.forge.statuses[new_head, READY_CONTEXT]["status"] == "pending"


def test_dropped_patch_requires_review_even_when_native_comparison_misses_it(tmp_path: Path) -> None:
    rig = Rig(tmp_path)
    git(rig.writer, "switch", HEAD)
    head = commit(rig.writer, "kept", "still a PR\n")
    git(rig.writer, "push", str(rig.remote), HEAD)
    git(rig.writer, "switch", BASE)
    base = commit(rig.writer, "head", "feature\n")  # The integration branch absorbed the first commit.
    git(rig.writer, "push", str(rig.remote), BASE)
    rig.pr = replace(rig.pr, head_sha=head, base_sha=base)
    rig.forge.pulls[rig.pr.number] = rig.pr
    rig.approve()
    rig.sweep()
    new_head = rig.remote_head(HEAD)
    assert new_head != head and git(rig.remote, "diff", "--name-only", base, new_head) == "kept"
    # Forgejo v17.0.3 CheckIfDiffDiffers (three trees = combined diff).
    assert git(rig.remote, "diff", "--name-only", "-z", new_head, head, base) == ""
    rig.forge.pulls[rig.pr.number] = replace(rig.pr, head_sha=new_head)
    rig.forge.ci_states[new_head] = "success"
    rig.sweep(60)
    assert len(rig.offers) == 1 and not rig.forge.merged and not rig.forge.posted


@pytest.mark.parametrize(
    "stale", [{}, {"stale": None}, {"stale": 0}, {"stale": "false"}, {"stale": False}, {"stale": True}]
)
def test_native_review_stale_requires_a_json_boolean(stale: dict) -> None:
    review = parse_review({"user": {"login": "reviewer"}, "state": "APPROVED", **stale})
    expected = stale.get("stale")
    assert review.stale is (expected if isinstance(expected, bool) else None)


def test_conflict_aborts_and_only_a_new_pair_is_tried(tmp_path: Path, monkeypatch) -> None:
    rig = Rig(tmp_path, conflict=True, observe_base=False, method="squash")
    # Forgejo hasn't detected the conflict yet; the real Git replay must surface it.
    rig.pr = replace(rig.pr, mergeable=True)
    rig.forge.pulls[rig.pr.number] = rig.pr
    rig.forge.review(rig.pr.number, rig.forge.login, "APPROVED", rig.head)
    rig.register_owner("topic-owner")
    web, config = rig.service.web_store, rig.service.config
    web.close_conversation("topic-owner")
    run = GitRebase.run
    rebases = []

    def observe(self, *args, **kwargs):
        if args[0] == "rebase":
            rebases.append(args)
        return run(self, *args, **kwargs)

    monkeypatch.setattr(GitRebase, "run", observe)
    rig.sweep()
    rig.review = Reviewing(rig.service, rig.service.config)
    rig.sweep(60)
    assert rig.remote_head(HEAD) == rig.head
    assert len(rebases) == 2
    assert rebases[-1] == ("rebase", "--abort")
    assert not list(rig.checkout.root.glob("auto-rebase-*"))
    [event] = rig.events()
    assert event["detail"]["state"] == "conflict"
    assert web.conversation("topic-owner")["state"] == "running"
    [waiting] = web.q.outstanding_pr_repairs(repo=config.repo_key).fetchall()
    assert (waiting.state, waiting.base_sha) == ("queued", rig.base)
    assert "--force-with-lease" in waiting.prompt

    new_base = commit(rig.writer, "more", "integration moved again\n")
    git(rig.writer, "push", str(rig.remote), BASE)
    rig.forge.pulls[rig.pr.number] = replace(rig.pr, base_sha=new_base)
    rig.sweep(120)
    assert rig.remote_head(HEAD) == rig.head
    assert len(rebases) == 4
    assert {event["detail"]["base"] for event in rig.events()} == {rig.base, new_base}
    [waiting] = web.q.outstanding_pr_repairs(repo=config.repo_key).fetchall()
    assert (waiting.state, waiting.base_sha) == ("queued", new_base)


@pytest.mark.parametrize(
    "detail",
    [
        "no verified fork point: first observed base is not the merge base",
        "no verified fork point: integration base dropped a previously seen tip",
    ],
)
def test_retries_pairs_previously_skipped_by_the_fork_point_veto(tmp_path: Path, detail: str) -> None:
    rig = Rig(tmp_path, observe_base=False)
    store, config = rig.service.store, rig.service.config
    with store.db:
        [row] = store.q.claim_auto_rebase(
            repo=config.repo_key,
            watch_id=config.id,
            pr=rig.pr.number,
            head_sha=rig.head,
            base_sha=rig.base,
            at=NOW.isoformat(),
        )
        store.q.finish_auto_rebase(id=row.id, at=NOW.isoformat(), outcome="noop", detail=detail, new_head_sha=None)

    rig.sweep()
    rig.sweep(60)
    assert git(rig.remote, "rev-parse", f"{rig.remote_head(HEAD)}^") == rig.base
    [event] = rig.events()
    assert event["detail"]["state"] == "rebased"


def test_delivered_conflict_repair_keeps_branch_reserved_until_its_turn_settles(tmp_path: Path, monkeypatch) -> None:
    rig = Rig(tmp_path, conflict=True, observe_base=False)
    web, config = rig.service.web_store, rig.service.config
    owner, session = "topic-owner", "topic-session"
    rig.register_owner(owner)
    web.close_conversation(owner)
    rig.forge.review(rig.pr.number, rig.forge.login, "APPROVED", rig.head)
    rig.sweep()
    [waiting] = web.q.outstanding_pr_repairs(repo=config.repo_key).fetchall()
    web.register_activation(
        activation_id=session,
        job_id=owner,
        role="implementer",
        task_ref=f"goal:{owner}",
        tasking="Resolve conflict",
    )
    assert web.start_pr_repair(waiting, session, watch_id=config.id, trigger_bound=False)
    [message] = web.pending_session_messages(session)
    key = message.idempotency_key
    monkeypatch.setattr(commands, "pr_repair_publisher_settings", lambda *_a, **_k: config)
    receiver = SimpleNamespace(snapshot=AsyncMock(), send_message=AsyncMock(return_value={"status": "accepted"}))
    dispatcher = ReviewRepairDelivery(
        web, rig.review.cases, tmp_path, environ=rig.service.environ, forge=rig.service.forge,
        messenger=lambda _: receiver,
    )
    with monkeypatch.context() as pickup:
        pickup.setattr(GitRebase, "run", lambda *_a, **_k: pytest.fail("owner pickup must not replay Git"))
        asyncio.run(dispatcher.run_once(now=NOW + timedelta(seconds=1)))
    assert receiver.send_message.await_args.args[:2] == (key, message.message)
    assert web.q.session_message(idempotency_key=key).status == "accepted"
    path = replay_path(rig, phase="conflict_pickup")
    assert any(step["request"]["action"] == "replay" and step["receipt"]["outcome"] == "conflict"
               for step in path["steps"])
    assert shadow_replay(rig.service.bound.review.auto_rebase.chart, path) == path["outcome"]
    with web.db:
        web.q.insert_event(job_id=owner, session_id=session, kind="owner_message", body=json.dumps({"command_id": key}))

    # The base fixes the Git conflict while the approved owner is still working.
    clean_base = commit(rig.writer, "shared", "common\n")
    git(rig.writer, "push", str(rig.remote), BASE)
    rig.forge.pulls[rig.pr.number] = replace(rig.pr, base_sha=clean_base, mergeable=True)
    rig.sweep(60)
    rig.sweep(120)
    assert rig.remote_head(HEAD) == rig.head
    assert not rig.forge.merged
    assert [event["detail"]["state"] for event in rig.events()] == ["conflict"]
    [active] = web.q.outstanding_pr_repairs(repo=config.repo_key).fetchall()
    assert (active.state, active.base_sha) == ("active", rig.base)
    assert not web.claim_pr_repair_message(key, config=config, base_sha=clean_base, instance_root=tmp_path)

    with web.db:
        web.q.insert_event(job_id=owner, session_id=session, kind="agent_settled", body="{}")
    rig.sweep(180)
    assert not web.q.outstanding_pr_repairs(repo=config.repo_key).fetchall()
    rig.sweep(240)
    assert git(rig.remote, "rev-parse", f"{rig.remote_head(HEAD)}^") == clean_base


@pytest.mark.parametrize("activate_during_rebase", [False, True])
def test_active_repair_keeps_its_head_when_base_advances(tmp_path: Path, monkeypatch, activate_during_rebase) -> None:
    rig = Rig(tmp_path)
    web, config = rig.service.web_store, rig.service.config
    job, session = "topic-owner", "topic-session"
    rig.register_owner(job)
    web.register_activation(
        activation_id=session,
        job_id=job,
        role="implementer",
        task_ref=f"goal:{job}",
        tasking="Repair",
        status="running",
    )
    original = replace(rig.pr, base_sha=rig.fork)
    web.record_pr_review_route(
        config.repo_key,
        "pr:12:review:1",
        config.id,
        "test-policy",
        {
            "owner_job_id": job,
            "pr": original.number,
            "head_sha": original.head_sha,
            "head_ref": original.head_ref,
            "base_ref": original.base_ref,
            "verdict": "request_changes",
            "max_repairs": 2,
        },
        {"action": "enqueue_repair", "prompt": "Fix the reviewed change"},
        base_sha=rig.fork,
        validated_base_sha=rig.fork,
        requires_standing_target=False,
    )
    [queued] = web.q.outstanding_pr_repairs(repo=config.repo_key).fetchall()
    monkeypatch.setattr(commands, "pr_repair_publisher_settings", lambda *_a, **_k: config)
    git(rig.checkout.repo, "fetch", str(rig.remote), BASE)

    def deliver() -> None:
        assert web.start_pr_repair(queued, session, watch_id=config.id, trigger_bound=False)
        [message] = web.pending_session_messages(session)
        key = message.idempotency_key
        assert web.claim_pr_repair_message(key, config=config, base_sha=rig.fork, instance_root=tmp_path)
        web.finish_session_message_delivery(key, "accepted")

    if activate_during_rebase:
        writable_checks = 0

        def activate_at_final_check(branch: str) -> str:
            nonlocal writable_checks
            writable_checks += 1
            if writable_checks == 2:
                deliver()
            return rig.remote_head(branch)

        rig.forge.writable_branch_head = activate_at_final_check
    else:
        deliver()
        monkeypatch.setattr(GitRebase, "run", lambda *_a, **_k: pytest.fail("active repair must prevent the attempt"))

    rig.sweep()
    assert rig.remote_head(HEAD) == original.head_sha
    [active] = web.q.outstanding_pr_repairs(repo=config.repo_key).fetchall()
    assert active.state == "active"
    assert active.validated_base_sha == rig.base
    assert web.q.session_message(idempotency_key=active.message_key).status == "accepted"
    assert web.q.repair_attempts(repo=config.repo_key, pr_number=original.number).attempts == 1
    if activate_during_rebase:
        [event] = rig.events()
        assert event["detail"]["state"] == "failed"
        assert "active repair" in event["detail"]["detail"]
    else:
        assert not rig.events()


@pytest.mark.parametrize(
    "pull_changes,config_changes",
    [
        ({"draft": True}, {}),
        ({"title": "WIP: not ready"}, {}),
        ({"head_repo": "fork/r"}, {}),
        ({"head_ref": "trunk"}, {}),
        ({"head_ref": "trusted"}, {"trusted_ref": "trusted"}),
        ({"head_ref": "arrdem/other-integration"}, {}),
        ({}, {"auto_rebase_bases": ()}),
        ({}, {"dry_run": True}),
    ],
)
def test_out_of_scope_pulls_never_start_git(tmp_path: Path, monkeypatch, pull_changes, config_changes) -> None:
    rig = Rig(tmp_path)
    rig.forge.pulls[rig.pr.number] = replace(rig.pr, **pull_changes)
    rig.service.config = replace(rig.service.config, **config_changes)
    monkeypatch.setattr(GitRebase, "run", lambda *_a, **_k: pytest.fail("ineligible PR invoked Git"))
    rig.sweep()
    assert rig.remote_head(HEAD) == rig.head
    assert not rig.events()


def test_nonwritable_or_protected_head_fails_closed(tmp_path: Path, monkeypatch) -> None:
    rig = Rig(tmp_path)
    rig.forge.writable_branch_head = lambda _branch: None
    run = GitRebase.run

    def observe(self, *args, **kwargs):
        assert args[0] not in {"rebase", "push"}
        return run(self, *args, **kwargs)

    monkeypatch.setattr(GitRebase, "run", observe)
    rig.sweep()
    assert rig.remote_head(HEAD) == rig.head
    assert rig.events()[0]["detail"]["state"] == "failed"


def test_missing_push_credential_fails_before_git(tmp_path: Path, monkeypatch) -> None:
    rig = Rig(tmp_path)
    rig.review.token = ""
    monkeypatch.setattr(GitRebase, "run", lambda *_a, **_k: pytest.fail("no credential: must not invoke Git"))
    rig.sweep()
    [event] = rig.events()
    assert event["detail"]["state"] == "failed"
    assert event["detail"]["detail"] == "no Forgejo push credential"
    assert rig.remote_head(HEAD) == rig.head


def test_managed_restack_takes_precedence_over_plain_rebase(tmp_path: Path, monkeypatch) -> None:
    rig = Rig(tmp_path)
    monkeypatch.setattr(rig.review, "_awaiting_rebase", lambda *_a, **_k: True)
    monkeypatch.setattr(GitRebase, "run", lambda *_a, **_k: pytest.fail("must not interfere with managed restack"))
    rig.sweep()
    assert not rig.events() and not rig.offers
    assert rig.remote_head(HEAD) == rig.head


@pytest.mark.parametrize("protected,can_push", [(True, True), (False, False), (None, True), (False, True)])
def test_forge_branch_metadata_is_fail_closed(monkeypatch, protected, can_push) -> None:
    forge = Forgejo("https://forge", "o/r", "token")
    monkeypatch.setattr(
        forge,
        "_call",
        lambda *_: {
            "protected": protected,
            "user_can_push": can_push,
            "commit": {"id": "tip"},
        },
    )
    assert forge.writable_branch_head(HEAD) == ("tip" if protected is False and can_push else None)
    assert forge.unprotected_branch_head(HEAD) == ("tip" if protected is False else None)


def test_dirty_disposable_worktree_is_never_rebased_or_pushed(tmp_path: Path, monkeypatch) -> None:
    rig = Rig(tmp_path)
    run = GitRebase.run

    def dirty_checkout(self, *args, **kwargs):
        assert args[0] not in {"rebase", "push"}
        output = run(self, *args, **kwargs)
        if args[:2] == ("worktree", "add"):
            (Path(args[-2]) / "unexpected").write_text("dirty")
        return output

    monkeypatch.setattr(GitRebase, "run", dirty_checkout)
    rig.sweep()
    [event] = rig.events()
    assert event["detail"]["state"] == "failed"
    assert "dirty before rebasing" in event["detail"]["detail"]
    assert rig.remote_head(HEAD) == rig.head
    assert not list(rig.checkout.root.glob("auto-rebase-*"))


def test_rejected_lease_preserves_the_concurrent_push(tmp_path: Path, monkeypatch) -> None:
    rig = Rig(tmp_path)
    git(rig.writer, "switch", HEAD)
    new_head = commit(rig.writer, "new", "concurrent writer\n")
    run = GitRebase.run
    pushes = []

    def advance_before_push(self, *args, **kwargs):
        if args[0] == "push":
            pushes.append(args)
            git(rig.writer, "push", str(rig.remote), HEAD)
        return run(self, *args, **kwargs)

    monkeypatch.setattr(GitRebase, "run", advance_before_push)
    rig.sweep()
    rig.sweep(60)
    assert len(pushes) == 1
    assert rig.remote_head(HEAD) == new_head
    [event] = rig.events()
    assert event["detail"]["state"] == "failed"
    assert "Git could not confirm replay publication" in event["detail"]["detail"]
    assert event["detail"]["new_head_sha"] is None


def test_noop_when_the_head_already_contains_the_base(tmp_path: Path, monkeypatch) -> None:
    rig = Rig(tmp_path)
    new_head = commit(rig.writer, "already-ahead", "no restack needed\n")
    git(rig.writer, "push", "--force", str(rig.remote), f"HEAD:refs/heads/{HEAD}")
    rig.forge.pulls[rig.pr.number] = replace(rig.pr, head_sha=new_head)
    run = GitRebase.run

    def observe(self, *args, **kwargs):
        assert args[0] not in {"rebase", "push"}
        return run(self, *args, **kwargs)

    monkeypatch.setattr(GitRebase, "run", observe)
    rig.sweep()
    assert rig.remote_head(HEAD) == new_head
    assert rig.events()[0]["detail"]["state"] == "noop"
