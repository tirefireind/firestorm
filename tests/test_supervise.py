"""A supervisor: a head the director talks to, which works through implementers and supervisors under it."""

from __future__ import annotations

import asyncio
import fcntl
import json
import shutil
from concurrent.futures import ThreadPoolExecutor
from copy import copy
from dataclasses import replace
from datetime import timedelta
from pathlib import Path
from types import SimpleNamespace

import pytest
from starlette.applications import Starlette
from starlette.testclient import TestClient
from watch_rig import NOW, TRUNK, FakeCheckout, FakeForgejo, Runners, pull, sha

from firestorm.bundles.manifest import build_stormfile, install
from firestorm.driver.scheduler import DispatchStore
from firestorm.runtime.activation import prime_harness_digests
from firestorm.store import Store
from firestorm.watch import commands
from firestorm.watch.checkout import ReviewCheckout
from firestorm.watch.forgejo import Forgejo, ForgejoError, parse_pull
from firestorm.watch.rebase import GitRebase
from firestorm.watch.service import WatchService
from firestorm.watch.supervise import approved_at_head
from firestorm.watch.web import watch_routes
from firestorm.workflow import OrchestrationWorkflow, packaged_chart, source_charts

GOAL = 'Build me a "working" branch.\nThe ledgers are the measure.\tFinish at zero.'
WORKING = "arrdem/sv-netauth-working"


def test_the_template_is_not_a_job_of_its_own_and_a_goal_fills_it_in(tmp_path: Path):
    assert "supervise" not in source_charts()
    source = commands.supervisor_source(
        packaged_chart("supervise"),
        job_id="sv-netauth",
        title="No sim in Godot",
        goal=GOAL,
        parent="sv-top",
        readable=["/docs/book"],
    )
    workflow = OrchestrationWorkflow()
    workflow.load(source=source)
    [(name, entry)] = workflow.sources.items()
    settings = entry["settings"]
    assert (workflow.name, settings.kind, settings.goal, settings.parent, settings.title) == (
        "sv-netauth",
        "supervisor",
        GOAL,
        "sv-top",
        "No sim in Godot",
    )
    assert settings.roles == ("supervisor", "mender") and workflow.roles == ("mender", "supervisor")
    assert settings.policy.branch_prefix == "arrdem/sv-netauth-"
    assert [str(path) for path in settings.readable_paths] == ["/docs/book"]
    assert workflow.persona_templates == {"mender": "prompts/implementer.md.j2"}


class Rig:
    def __init__(self, tmp_path: Path, *, apex: bool = False) -> None:
        self.web = Store(tmp_path / "web.sqlite3")
        self.dispatch_path = tmp_path / "dispatch.sqlite3"
        self.dispatch = DispatchStore(self.dispatch_path)
        self.forgejo = FakeForgejo([])
        self.forgejo.login = "claude"
        self.checkout = FakeCheckout(self.forgejo, tmp_path)
        self.runners = Runners(tmp_path)
        made = commands.create_supervisor(
            self.web, name="netauth", title="No simulation in Godot", goal=GOAL, readable=["/docs/book"], apex=apex
        )
        assert made == {"job_id": "sv-netauth", "graph_revision": 2}
        self.calls = 0
        self.service = self.make("sv-netauth")

    def make(self, job_id: str) -> WatchService:
        return WatchService(
            job_id,
            store=self.dispatch.watches,
            web_store=self.web,
            manager=self.runners,
            instance_root=self.runners.root,
            environ={
                "FIRESTORM_AUTHOR_TOKEN": "author-secret",
                "FIRESTORM_TEST_ACTOR_SECRET": "test-only",
            },
            forge=lambda _config, _token: self.forgejo,
            midden=lambda _config, _token: pytest.fail("a supervisor reads no midden"),
            checkout=lambda _config, _root: self.checkout,
            driver=self.runners.driver,
            messenger=self.runners.messenger,
            runner_ready_timeout=1,
        )

    def tick(self, after: float, service: WatchService | None = None, sweep: bool = True) -> dict:
        if sweep:
            self.web.submit_watch_trigger((service or self.service).job_id, source="test")
        return asyncio.run((service or self.service).run_once(now=NOW + timedelta(seconds=after)))

    def start(self) -> str:
        startup = self.tick(0)
        assert not startup.get("fault"), startup
        heads = [launch["activation_id"] for launch in self.runners.launched if launch["role"] == "supervisor"]
        assert len(heads) == 1, [row["reason"] for row in startup.get("admission_failed", ())]
        return heads[0]

    def settle(self, activation_id: str) -> None:
        """The agent ends its turn, as a runner reports it: the point at which a worker is nudged."""
        self.sequence = getattr(self, "sequence", 0) + 1
        self.web.append_runner_event(
            activation_id, {"activation_id": activation_id, "sequence": self.sequence, "type": "agent_settled"}
        )
        self.runners.summaries[activation_id].update(
            agent_phase="settled", is_streaming=False, last_sequence=self.sequence
        )

    def ask(self, head: str, action: str, **payload) -> None:
        self.calls += 1
        commands.submit(
            self.web,
            dispatch_path=self.dispatch_path,
            command_id=f"call-{self.calls}",
            activation_id=head,
            action=action,
            payload=payload,
        )

    def told(self, head: str) -> str:
        return "\n".join(text for _key, text in self.runners.messages.get(head, []))


def test_the_head_starts_on_its_goal_and_is_woken_never_nudged(tmp_path: Path):
    rig = Rig(tmp_path)
    head = rig.start()
    [launch] = rig.runners.launched
    assert (launch["role"], launch["task_ref"], launch["forge_file"]) == ("supervisor", "goal:sv-netauth", None)
    assert launch["cwd"] == tmp_path / "watch" / "sv-netauth" / "head"
    assert [str(path) for path in launch["readable_paths"]] == ["/docs/book"]
    prompt = rig.runners.prompts[head]
    assert GOAL in prompt and "You orchestrate. You do not implement" in prompt
    assert "Keep your plan in tattle ledgers" in prompt and "outlives every restart" in prompt
    assert "Run base-vs-candidate comparisons" in prompt and "one decision per consultation" in prompt
    assert "only when a tracked ledger reaches zero" in prompt
    assert "its implementer claims it in its own name" in prompt and "Do not claim items on their behalf" in prompt
    assert "Name yours under arrdem/sv-netauth-" in prompt
    assert prompt.index("strategic outcome") < prompt.index("tactical approach") < prompt.index("mechanical step")
    assert f"{tmp_path / 'watch' / 'sv-netauth' / 'head'} is a checkout of trunk at {TRUNK}" in prompt
    # Settled is waiting: it is never nudged with a continuation nor given up on, however long it waits.
    # Settled with nothing of its own in flight, it is told so once, and only once.
    rig.settle(head)
    for minutes in (5, 60, 600):
        rig.tick(minutes * 60, sweep=False)
    assert rig.web.continuation_commands(head) == [] and head in rig.runners.summaries
    [(_key, told)] = rig.runners.messages[head]
    assert "Nothing of yours is in flight" in told


@pytest.mark.parametrize("applied", [False, True])
def test_web_apex_dispatches_the_full_initial_message_on_its_first_tick(tmp_path: Path, monkeypatch, applied: bool):
    rig = Rig(tmp_path)
    if applied:
        _apply_bundle(tmp_path, tmp_path, "apex")
    routes = watch_routes(lambda: SimpleNamespace(store=rig.web, driver_path=rig.dispatch_path), None, None)
    register_conversation = rig.web.register_conversation
    launched = []

    def tick_dispatcher(job_id):
        dispatcher = copy(rig)
        dispatcher.web = Store(tmp_path / "web.sqlite3", migrate=False)
        dispatcher.dispatch = DispatchStore(rig.dispatch_path)
        try:
            assert dispatcher.web.conversation(job_id)["state"] == "running"
            assert dispatcher.web.storm_configuration(job_id) is None
            assert dispatcher.web.graph_bundle(job_id) is None
            assert commands.job_settings(dispatcher.web, job_id).apex
            dispatcher.tick(0, dispatcher.make(job_id))
        finally:
            dispatcher.dispatch.db.close()
            dispatcher.web.db.close()
        launched.extend(rig.runners.launched)

    def run_dispatcher_as_soon_as_the_conversation_is_registered(job_id, *args, **kwargs):
        result = register_conversation(job_id, *args, **kwargs)
        with ThreadPoolExecutor(max_workers=1) as worker:
            worker.submit(tick_dispatcher, job_id).result()
        return result

    monkeypatch.setattr(rig.web, "register_conversation", run_dispatcher_as_soon_as_the_conversation_is_registered)
    message = "Read the dispatch handoff and report what you would do next. " + "x" * 170
    message += '\n\nKeep "this quote", the \\ slash, and the second line.  \n'
    with TestClient(Starlette(routes=routes)) as client:
        response = client.post("/api/agents", json={"mode": "summit", "task": message})
    assert response.status_code == 200, response.text
    [launch] = launched
    assert rig.runners.prompts[launch["activation_id"]] == message
    assert "director's Apex session" in launch["system_prompt"]
    assert message not in launch["system_prompt"]


@pytest.mark.parametrize("mode", ["summit", "investigate"])
def test_loose_read_only_conversations_keep_their_runner_until_closed(tmp_path: Path, mode: str) -> None:
    rig = Rig(tmp_path)
    made = commands.create_agent(rig.web, mode=mode, task="Investigate the checkout.")
    owner = made["conversation_id"]
    service = rig.make(owner)
    assert rig.web.sessions(owner) == []
    assert rig.web.conversation(owner)["mode"] == mode
    rig.tick(0, service)
    [launch] = rig.runners.launched
    head = launch["activation_id"]
    assert launch["forge_file"] is None and "ledger_home" not in launch
    rig.settle(head)
    rig.tick(600, service)
    assert rig.web.continuation_commands(head) == []
    assert rig.runners.summaries[head]["agent_phase"] == "settled"
    with pytest.raises(ValueError, match="unavailable in this conversation"):
        rig.ask(head, "create_branch", branch="arrdem/unrelated")
    rig.web.queue_director_message(owner, head, "queued-before-close", "Follow up")
    commands.close_conversation(rig.web, owner)
    assert rig.web.q.session_message(idempotency_key="queued-before-close").status == "rejected"
    with pytest.raises(ValueError, match="this conversation is closed"):
        rig.web.queue_director_message(owner, head, "new-after-close", "Follow up")
    rig.tick(610, service)
    rig.tick(680, service)
    assert rig.web.conversation(owner)["state"] == "done"
    assert rig.web.session(head)["status"] == "archived"
    assert len(rig.runners.launched) == 1


def test_a_loose_apex_steers_a_storm_and_receives_the_result_in_chat(tmp_path: Path) -> None:
    rig = Rig(tmp_path)
    owner = commands.create_agent(rig.web, mode="summit", task="Survey the existing storms.")["conversation_id"]
    service = rig.make(owner)
    rig.tick(0, service)
    [launch] = rig.runners.launched
    head = launch["activation_id"]
    rig.ask(head, "steer_goal", job="sv-netauth", goal="Remove the legacy adapter.", reason="It has no callers.")
    rig.settle(head)
    rig.tick(10, service)
    assert commands.job_goal(rig.web, "sv-netauth") == "Remove the legacy adapter."
    assert "restated sv-netauth's goal" in rig.told(head)
    assert "What stands now" not in rig.told(head)


def test_supervisor_merges_a_green_patch_equivalent_head_with_the_existing_approval(tmp_path: Path) -> None:
    rig = Rig(tmp_path)
    head = rig.start()
    rig.ask(head, "create_branch", branch=WORKING)
    rig.tick(10)
    original, candidate = "c" * 40, "d" * 40
    config = rig.service.config
    pr = pull(
        1480,
        head_ref="arrdem/sv-netauth-1-task",
        base_ref=WORKING,
        head_repo=config.repo,
        base_repo=config.repo,
        head_sha=candidate,
        author=config.login,
    )
    rig.forgejo.pulls[pr.number] = pr
    rig.forgejo.review(pr.number, "claude-reviewer", "APPROVED", original)
    rig.forgejo.ci_states[candidate] = "success"
    store = rig.dispatch.watches
    key = dict(watch_id=config.id, pr=pr.number, head_sha=original, base_sha=TRUNK)
    store.q.remember_rebase(**key, span=1, updated_at=NOW.isoformat())
    store.q.finish_rebase(**key, state="published", detail="pushed", updated_at=NOW.isoformat(), activation_id=None)
    store.q.record_rebase_publication(**key, repo_key=config.repo_key, new_head_sha=candidate, patch_equivalent=1)
    rig.tick(20)
    assert rig.forgejo.merged == [(pr.number, candidate)]


def test_trusted_refresh_checks_ancestry_and_owned_target_before_assigning_work(tmp_path: Path):
    rig = Rig(tmp_path)
    head = rig.start()
    rig.ask(head, "create_branch", branch=WORKING)
    rig.tick(10)
    rig.ask(head, "refresh_trusted_ref", branch=WORKING)
    rig.ask(head, "refresh_trusted_ref", branch="trunk")
    rig.ask(head, "refresh_trusted_ref", branch="arrdem/someone-elses-branch")
    rig.settle(head)
    rig.tick(20)
    told = rig.told(head)
    assert f"{WORKING} already contains trunk" in told
    assert "needs an owned working branch" in told
    assert len(rig.runners.launched) == 1 and rig.forgejo.open_pulls() == []


def test_prime_keeps_one_external_incident_across_heads_and_routes_it_only_on_an_owned_branch(tmp_path: Path):
    rig = Rig(tmp_path)
    head = rig.start()
    work = rig.service.work
    incident = dict(
        incident_key="timing-marker-lookup",
        repair_repo=work.config.repo,
        repair_path="tools/forgejo/src/forgejo/client.py",
        summary="Read the complete comments response once.",
        pr=1582,
    )
    rig.ask(head, "create_branch", branch=WORKING)
    rig.ask(head, "record_external_incident", **incident, run=7320, head_sha="a" * 40)
    rig.ask(head, "record_external_incident", **incident, run=7434, head_sha="b" * 40)
    rig.ask(head, "record_external_incident", **incident, run=7497, head_sha="c" * 40, repair_base="trunk")
    rig.ask(head, "spawn_task", title="Independent work", brief="Retire the goal's other scope.", base=WORKING)
    rig.settle(head)
    rig.tick(10)
    assert [row.title for row in work.records.tasks(work.config.id)] == ["Independent work"]
    assert "Unassigned handoff" in rig.told(head) and "run 7497" in rig.told(head)
    assert not rig.web.has_open_consultation_for_session(head)
    assert rig.web.job(work.config.id)["state"] == "running"
    rig.ask(head, "record_external_incident", **incident, run=7536, head_sha="d" * 40, repair_base=WORKING)
    rig.tick(20)
    rig.ask(head, "record_external_incident", **incident, run=7320, head_sha="a" * 40, repair_base=WORKING)
    rig.tick(30, service=rig.make(work.config.id))
    [row] = rig.dispatch.watches.q.external_incidents(watch_id=work.config.id).fetchall()
    assert (row.run, row.head_sha, row.task) == (7536, "d" * 40, 2)
    independent, repair = work.records.tasks(work.config.id)
    assert independent.title == "Independent work"
    assert repair.base == WORKING and incident["repair_path"] in repair.brief and "7536" in repair.brief
    assert sum("routed to task 2" in event.text for event in work.records.events(work.config.id)) == 1


def _working_rebase_repo(rig: Rig, tmp_path: Path, monkeypatch, *, conflict=False):
    work = rig.service.work
    repo = tmp_path / "repo"
    repo.mkdir()
    git = GitRebase(repo, {"name": "Claude", "email": "claude@claude.ai"})
    git.run("init", "-b", "trunk")

    def commit(path: str, content: str, subject: str) -> str:
        (repo / path).write_text(content)
        git.run("add", "--", path)
        git.run("commit", "-m", subject)
        return git.run("rev-parse", "HEAD").strip()

    common = commit("owner.rs", "old owner\n", "Common root")
    git.run("checkout", "-b", WORKING)
    commit("owner.rs", "working owner\n", "Move first owner")
    old = commit("other.rs", "working sibling\n", "Move second owner")
    git.run("checkout", "trunk")
    trusted = commit("owner.rs" if conflict else "trunk.rs", "trusted callers\n", "Trusted upstream changes")
    checkout = ReviewCheckout(tmp_path / "mirror", str(repo))
    rig.checkout = work.checkout = work.tasks.checkout = work.refreshes.checkout = checkout
    work.ledgers.checkout = checkout
    monkeypatch.setattr(
        rig.forgejo,
        "branch_head",
        lambda name: git.run("rev-parse", "--verify", f"refs/heads/{name}", allow=(0, 128)).strip() or None,
    )
    work.records.add_branch(work.config.id, WORKING, "trunk", common, NOW)
    monkeypatch.setattr(rig.forgejo, "allows_fast_forward_only", lambda: False, raising=False)
    return git, old, trusted


def test_review_patch_keeps_renamed_and_changed_paths(tmp_path: Path) -> None:
    repo = tmp_path / "repo"
    repo.mkdir()
    git = GitRebase(repo, {"name": "Claude", "email": "claude@claude.ai"})
    git.run("init", "-b", "trunk")
    (repo / "old.sql").write_text("SELECT 1;\n")
    (repo / "app.py").write_text("one = 1\n")
    git.run("add", ".")
    git.run("commit", "-m", "Before")
    before = git.run("rev-parse", "HEAD").strip()
    git.run("mv", "old.sql", "renamed.sql")
    (repo / "app.py").write_text("two = 2\n")
    git.run("add", ".")
    git.run("commit", "-m", "After")
    after = git.run("rev-parse", "HEAD").strip()
    checkout = ReviewCheckout(tmp_path / "mirror", str(repo))
    checkout.ensure_clone()
    patch = checkout.patch(before, after)
    assert patch["files"] == [
        {"status": "M", "path": "app.py"},
        {"status": "R100", "old_path": "old.sql", "path": "renamed.sql"},
    ]
    assert "+two = 2" in patch["text"]
    assert not patch["truncated"]


def test_trusted_refresh_replays_working_commits_without_a_component_pr(tmp_path: Path, monkeypatch):
    rig = Rig(tmp_path)
    head = rig.start()
    work = rig.service.work
    git, old, trusted = _working_rebase_repo(rig, tmp_path, monkeypatch)
    pr = pull(1582, head_ref=WORKING, base_ref="trunk", head_sha=old, base_sha=trusted, author="arrdem")
    rig.forgejo.pulls[pr.number] = pr
    rig.forgejo.review(pr.number, "reviewer", "APPROVED", old)
    rig.forgejo.ci_states[old] = "success"
    git.run("checkout", "-b", "arrdem/sv-netauth-41-child", old)
    (git.path / "child.rs").write_text("child scope\n")
    git.run("add", "--", "child.rs")
    git.run("commit", "-m", "Independent child patch")
    child_sha = git.run("rev-parse", "HEAD").strip()
    git.run("checkout", "trunk")
    child = pull(
        1583,
        head_ref="arrdem/sv-netauth-41-child",
        head_sha=child_sha,
        base_ref=WORKING,
        base_sha=old,
        head_repo=work.config.repo,
        base_repo=work.config.repo,
        author=work.config.login,
    )
    rig.forgejo.pulls[child.number] = child

    def push(row):
        assert row.target == WORKING and row.base_sha == old and row.trusted_sha == trusted
        branch = f"refs/heads/{WORKING}"
        GitRebase(work.checkout.repo, {"name": "Claude", "email": "claude@claude.ai"}).run(
            "push", f"--force-with-lease={branch}:{old}", "origin", f"{row.candidate}:{branch}"
        )
        rig.forgejo.pulls[pr.number] = replace(pr, head_sha=row.candidate)
        rig.forgejo.ci_states[row.candidate] = "none"

    monkeypatch.setattr(work.refreshes, "_push", push, raising=False)
    rig.ask(head, "refresh_trusted_ref", branch=WORKING)
    rig.settle(head)
    rig.tick(10)

    new = rig.forgejo.branch_head(WORKING)
    assert new != old
    assert git.run("log", "--reverse", "--format=%s", f"{trusted}..{new}").splitlines() == [
        "Move first owner",
        "Move second owner",
    ]
    assert git.run("rev-list", "--merges", f"{trusted}..{new}") == ""
    assert rig.forgejo.open_pulls() == [replace(pr, head_sha=new), child]
    assert rig.forgejo.merged == [] and work.records.tasks(work.config.id) == []
    assert rig.forgejo.ci(new)[0] == "none"
    assert work.refreshes.waiting_for_base(child)
    updated_child = replace(child, base_sha=new)
    assert not work.refreshes.waiting_for_base(updated_child)
    assert work.tasks.rebases.rewritten(updated_child, NOW)
    assert "rebased" in rig.told(head)


def test_a_prime_rotates_between_turns_only_for_a_changed_bound_harness(tmp_path: Path, monkeypatch):
    rig = Rig(tmp_path)
    head = rig.start()
    job = rig.service.config.id
    work = rig.service.work
    rig.runners.summaries[head]["context_tokens"] = 500_000
    monkeypatch.setattr(rig.runners, "prime_harness", lambda _head: prime_harness_digests(), raising=False)
    rig.settle(head)
    rig.tick(10)
    assert work.records.head(head).state == "running"
    rig.runners.summaries[head]["agent_phase"] = "working"
    monkeypatch.setattr(rig.runners, "prime_harness", lambda _head: ("older-tool-code", None))
    rig.tick(20)
    assert work.records.head(head).state == "running"

    rig.settle(head)
    with monkeypatch.context() as patch:
        patch.setattr(rig.web, "tool_activity_snapshot", lambda _head: {"pending": [{"id": "ongoing"}]})
        rig.tick(30)
        assert work.records.head(head).state == "running"
    with (tmp_path / "release.lock").open("a") as release:
        fcntl.flock(release, fcntl.LOCK_EX | fcntl.LOCK_NB)
        rig.tick(35)
        assert work.records.head(head).state == "running"
    rig.tick(40)
    previous, current = work.records.heads(job)
    assert previous.state == "rotated" and previous.activation_id == head
    assert current.state == "running" and current.session_root == current.activation_id
    assert current.session_root != previous.session_root
    assert "Your branches" in rig.runners.prompts[current.activation_id]


def test_coordinator_rebases_an_assigned_pr_with_the_exact_head_lease(tmp_path: Path, monkeypatch):
    rig = Rig(tmp_path)
    graph = rig.web.graph_bundle("sv-netauth")
    rig.web.add_graph_bundle(
        "sv-netauth",
        expected_revision=graph["revision"],
        persona_refs=graph["persona_refs"],
        source=graph["source"].replace(
            "    follow_up =", "    rebase = rebase_workflow(automatic = False),\n    follow_up ="
        ),
        note="enable explicit rebases",
    )
    head = rig.start()
    branch = "arrdem/existing-task-branch"
    rig.forgejo.pulls[1501] = pull(
        1501,
        head_ref=branch,
        author="claude",
        base_sha=TRUNK,
        head_repo=rig.service.config.repo,
        base_repo=rig.service.config.repo,
    )
    original = rig.forgejo.pulls[1501].head_sha
    rig.service.work.records.add_task("sv-netauth", title="Finish PR", brief="Finish.", base="trunk", now=NOW, pr=1501)
    candidate = "b" * 40

    def clean_rebase(git, *_):
        git.clean_rebase = True
        return []

    monkeypatch.setattr(GitRebase, "prepare", clean_rebase)
    monkeypatch.setattr(GitRebase, "candidate", lambda *_: candidate)
    pushes = []

    def push(_git, *args, credentials):
        pushes.append(args)
        assert credentials["user"] == "claude"

    monkeypatch.setattr(GitRebase, "run", push)
    rig.ask(head, "rebase_pull", pr=1501)
    rig.tick(1)
    rig.ask(head, "rebase_pull", pr=1501)
    rig.tick(2)
    [rebase] = rig.dispatch.watches.status("sv-netauth")["rebases"]
    assert rebase["state"] == "published" and rebase["span"] == 1
    assert rebase["patch_equivalent"] == 1 and rebase["new_head_sha"] == candidate
    assert len(pushes) == 1
    assert f"--force-with-lease=refs/heads/{branch}:{original}" in pushes[0]
    assert pushes[0][-1] == f"{candidate}:refs/heads/{branch}"
    assert not rig.forgejo.merged


def test_supervisor_retargets_a_child_after_its_parent_merges_and_restacks_only_the_child(
    tmp_path: Path,
    monkeypatch,
):
    rig = Rig(tmp_path)
    graph = rig.web.graph_bundle("sv-netauth")
    rig.web.add_graph_bundle(
        "sv-netauth",
        expected_revision=graph["revision"],
        persona_refs=graph["persona_refs"],
        source=graph["source"].replace(
            "    follow_up =", "    rebase = rebase_workflow(automatic = True),\n    follow_up ="
        ),
        note="enable automatic restacks",
    )
    rig.start()
    config = rig.service.config
    work = rig.service.work
    rig.forgejo.branches[WORKING] = TRUNK
    work.records.add_branch(config.id, WORKING, "trunk", TRUNK, NOW)
    parent_branch = "arrdem/sv-netauth-1-parent"
    child_branch = "arrdem/sv-netauth-2-child"
    parent = pull(
        1501, head_ref=parent_branch, base_ref=WORKING, author="claude", head_repo=config.repo, base_repo=config.repo
    )
    child = pull(
        1502,
        head_ref=child_branch,
        base_ref=parent_branch,
        base_sha=parent.head_sha,
        author="claude",
        head_repo=config.repo,
        base_repo=config.repo,
    )
    rig.forgejo.pulls.update({1501: parent, 1502: child})
    work.records.add_task(config.id, title="Parent", brief="Parent", base=WORKING, now=NOW, pr=1501)
    work.records.add_task(config.id, title="Child", brief="Child", base=parent_branch, now=NOW, pr=1502)
    rig.checkout.descends.add((parent.head_sha, child.head_sha))
    rig.forgejo.review(1501, "claude-reviewer", "APPROVED", parent.head_sha)
    rig.forgejo.ci_states[parent.head_sha] = "success"
    rig.forgejo.review(1502, "claude-reviewer", "APPROVED", child.head_sha)
    rig.forgejo.ci_states[child.head_sha] = "success"
    prepared = []

    def prepare(git, fetched, _ledgers):
        prepared.append((fetched.head_sha, fetched.fork))
        return []

    monkeypatch.setattr(GitRebase, "prepare", prepare)
    monkeypatch.setattr(GitRebase, "candidate", lambda *_: None)
    rig.tick(20)
    assert rig.forgejo.merged == [(parent.number, parent.head_sha)]
    assert rig.forgejo.pulls[child.number].base_ref == WORKING
    assert work.records.task(config.id, 2).base == WORKING
    assert prepared == [(child.head_sha, parent.head_sha)]
    [restack] = rig.dispatch.watches.status(config.id)["rebases"]
    assert (restack["pr"], restack["state"], restack["detail"]) == (
        child.number,
        "contained",
        "all PR changes are already in base",
    )
    rig.tick(30)
    assert len(prepared) == 1 and rig.forgejo.merged == [(parent.number, parent.head_sha)]
    assert all(
        event.ambient
        for event in work.records.events(config.id)
        if "Retargeted #1502" in event.text or "Rebase of #1502" in event.text
    )


def _opened(rig: Rig, head: str) -> None:
    """Task 1's implementer opened #1401 into the working branch, and the head has heard."""
    rig.ask(head, "create_branch", branch=WORKING)
    rig.ask(head, "spawn_task", title="Task", brief="b", base=WORKING)
    rig.tick(60)
    [implementer] = [launch["activation_id"] for launch in rig.runners.launched if launch["role"] == "mender"]
    repo = rig.service.config.repo
    rig.forgejo.pulls[1401] = pull(
        1401, head_ref="arrdem/sv-netauth-1-task", base_ref=WORKING, author="claude", head_repo=repo, base_repo=repo
    )
    rig.web.record_repair(
        command_id="r1",
        activation_id=implementer,
        span=1,
        outcome="pull_request",
        pr=1401,
        summary="s",
        root_cause="c",
        evidence=[],
    )
    rig.tick(70, sweep=False)
    assert rig.service.work.records.task("sv-netauth", 1).pr == 1401
    rig.tick(80)
    rig.settle(head)
    rig.tick(90)


def test_every_wake_carries_the_present_and_only_what_needs_the_head_wakes_it(tmp_path: Path):
    """A wake says what stands now, not only what changed. A step a minion takes on its own, such as a
    follow-up starting or a push waiting on CI, is told with the next wake and does not wake the head."""
    rig = Rig(tmp_path)
    head = rig.start()
    _opened(rig, head)
    woken = rig.runners.messages[head][-1][1]
    assert "What stands now:" in woken
    assert "- task 1 (waiting, no token) #1401: review, #1401 waits for a review" in woken.split("What stands now:")[1]
    count = len(rig.runners.messages[head])
    # CI goes red with no verdict yet: the pull request is its minion's to work. Nothing for the head.
    rig.forgejo.ci_states[sha(1401)] = "failure"
    rig.tick(200)
    rig.settle(head)
    rig.tick(210)
    assert len(rig.runners.messages[head]) == count
    # A change request handled by its own mender is also routine.
    rig.forgejo.review(1401, "claude-reviewer", "REQUEST_CHANGES", sha(1401))
    rig.tick(220)
    rig.settle(head)
    rig.tick(230)
    assert len(rig.runners.messages[head]) == count
    # The mend minion starts a follow-up on its own: that does not wake the head either...
    rig.tick(240)
    rig.settle(head)
    rig.tick(250)
    assert len(rig.runners.messages[head]) == count
    # ...and is told with the next thing that does.
    rig.ask(head, "create_branch", branch="arrdem/sv-netauth-other")
    rig.tick(260)
    rig.settle(head)
    rig.tick(270)
    assert len(rig.runners.messages[head]) == count
    rig.ask(head, "create_branch", branch="trunk")
    rig.tick(280)
    told = rig.runners.messages[head][-1][1]
    assert (
        "Firestorm started a follow-up on task 1's pull request #1401" in told
        and "created arrdem/sv-netauth-other" in told
    )
    assert "REQUEST_CHANGES" in told and "refused" in told


def test_a_pull_request_waiting_on_review_holds_no_token_and_is_not_orphaned_for_one(tmp_path: Path):
    """A pull request waiting on CI or a review needs no token: its minion holds nothing for it. And a
    head cannot stop the task to free one, cutting the pull request off from its minion."""
    rig = Rig(tmp_path)
    head = rig.start()
    _opened(rig, head)
    usage = rig.service.store.supervisor_usage("sv-netauth")
    assert (usage["implementer"], usage["finisher"]) == (0, 0)
    rig.ask(head, "stop_task", task=1, reason="free a finisher token for #1594")
    rig.tick(300)
    rig.settle(head)
    rig.tick(310)
    assert rig.dispatch.watches.q.supervisor_task(watch_id="sv-netauth", task=1).state == "open"
    assert "refused: task 1's pull request #1401 is open and its minion is working it" in rig.told(head)
    assert "close it with close_pull" in rig.told(head)


@pytest.mark.parametrize("action", ["spawn_task", "stop_task"])
def test_the_directors_parked_task_frees_its_token_and_can_be_handed_off(tmp_path: Path, action):
    rig = Rig(tmp_path)
    head = rig.start()
    _opened(rig, head)
    work = rig.service.work
    job = work.config.id
    rig.dispatch.watches.mends.replace_observations(
        job, [{"span": 1, "label": "Task", "open_sha": sha(1401), "turn": "director", "reason": "ceiling hit"}], NOW
    )
    parked_usage = rig.dispatch.watches.supervisor_usage(job)["finisher"]
    if action == "spawn_task":
        pr = rig.forgejo.pulls[1401]
        work.tasks.rebases.remember(1, pr, pr.base_sha, NOW)
        payload = {"pr": 1401, "base": WORKING, "title": "Finish", "brief": "Address the remaining conflict"}
        asyncio.run(work._carry_out(action, payload, NOW))
        previous, adopted = work.records.tasks(job)
        assert (previous.state, previous.detail) == ("superseded", "superseded by task 2 on #1401")
        assert (adopted.task, adopted.state, adopted.pr) == (2, "open", 1401)
        assert not work.tasks.cases.for_span(job, adopted.task)
        assert rig.dispatch.watches.supervisor_usage(job)["finisher"] == 1
        [rebase] = rig.dispatch.watches.q.pending_rebases(watch_id=job).fetchall()
        assert rebase.span == adopted.task
    else:
        asyncio.run(work._carry_out(action, {"task": 1, "reason": "Parked"}, NOW))
        assert work.records.task(job, 1).state == "stopped"
    assert rig.forgejo.pulls[1401].state == "open"
    assert parked_usage == 0


def test_a_prime_closes_its_own_redundant_pull_request_and_the_task_on_it_frees_its_slot(tmp_path: Path):
    """A component pull request into the prime's branch that another has subsumed holds an open-pull-request
    slot until someone closes it. The prime closes its own, into its own branches, and nothing else."""
    rig = Rig(tmp_path)
    head = rig.start()
    _opened(rig, head)
    rig.forgejo.add_label(1401, "wip")
    rig.forgejo.pulls[1500] = pull(1500, base_ref="trunk", author="claude")
    rig.forgejo.pulls[1501] = pull(1501, base_ref=WORKING, author="arrdem")
    rig.ask(head, "close_pull", pr=1500, reason="Redundant.")
    rig.ask(head, "close_pull", pr=1501, reason="Redundant.")
    rig.ask(head, "close_pull", pr=1401, reason="Subsumed by #1402.")
    rig.tick(300)
    rig.settle(head)
    rig.tick(310)
    told = rig.told(head)
    assert "refused: #1500 is into trunk, not one of your branches" in told
    assert "refused: #1501 was opened by arrdem, not claude" in told
    assert (rig.forgejo.pulls[1500].state, rig.forgejo.pulls[1501].state) == ("open", "open")
    closed = rig.forgejo.pulls[1401]
    assert (closed.state, closed.merged) == ("closed", False)
    assert rig.forgejo.comments == [(1401, "Closed by supervisor sv-netauth: Subsumed by #1402.")]
    assert ("remove", 1401, "wip") in rig.forgejo.labelled
    assert rig.dispatch.watches.q.supervisor_task(watch_id="sv-netauth", task=1).state == "stopped"
    assert "closed #1401 and stopped task 1" in told


def test_a_pull_request_into_the_heads_branch_merges_when_approved_at_head_and_green(tmp_path: Path):
    rig = Rig(tmp_path)
    head = rig.start()
    rig.ask(head, "create_branch", branch=WORKING)
    rig.ask(head, "spawn_task", title="Task", brief="b", base=WORKING)
    rig.tick(60)
    branch = "arrdem/sv-netauth-1-task"
    rig.forgejo.pulls[1401] = pull(1401, head_ref=branch, base_ref=WORKING, base_repo=rig.service.config.repo, author="claude")
    # The same change into trunk, approved and green, is the director's: never merged here.
    rig.forgejo.pulls[1402] = pull(1402, head_ref=WORKING, base_ref="trunk", author="claude")
    rig.forgejo.review(1402, "claude-reviewer", "APPROVED", sha(1402))
    # Approved at an older head: not yet.
    rig.forgejo.review(1401, "claude-reviewer", "APPROVED", sha(9))
    rig.tick(120)
    assert rig.forgejo.merged == []
    # Approved at head, but CI failing: not yet. The author's own approval never counts.
    rig.forgejo.review(1401, "claude-reviewer", "APPROVED", sha(1401))
    rig.forgejo.ci_states[sha(1401)] = "failure"
    rig.tick(180)
    assert rig.forgejo.merged == []
    # Red CI sends the author back to it under a local pull hold lease (never mutating shared forge labels).
    # Nothing merges under a session still working on it: the follow-up pushes and finishes first.
    [follow_up] = [
        launch["activation_id"] for launch in rig.runners.launched if launch["task_ref"] == f"span:1@{sha(1401)}"
    ]
    assert rig.service.store.pull_held(rig.service.config.repo_key, 1401)
    assert rig.forgejo.pulls[1401].labels == ()
    rig.web.record_repair(
        command_id="f1",
        activation_id=follow_up,
        span=1,
        outcome="pull_request",
        pr=1401,
        summary="s",
        root_cause="c",
        evidence=[],
    )
    rig.tick(200, sweep=False)
    assert not rig.service.store.pull_held(rig.service.config.repo_key, 1401)
    rig.forgejo.ci_states[sha(1401)] = "warning"  # every failure forgiven: green
    rig.forgejo.refuse_merges = 1  # the forge says no once; nothing else about the pull request changes
    rig.tick(230)
    assert rig.forgejo.merged == []
    rig.tick(240)
    assert rig.forgejo.merged == [(1401, sha(1401))]
    assert set(rig.forgejo.merge_styles) == {"squash"}  # the repository's own style
    assert rig.dispatch.watches.q.supervisor_task(watch_id="sv-netauth", task=1).state == "merged"
    rig.settle(head)
    rig.tick(300)
    assert f"Merged #1401 into {WORKING}: approved at its head {sha(1401)[:10]} and CI warning." in rig.told(head)
    # It says where it landed: a squash merge makes a new commit the head never appears in.
    assert f"It landed on it as {rig.forgejo.branches[WORKING][:10]}." in rig.told(head)
    assert rig.forgejo.pulls[1402].state == "open"


def test_external_merge_reports_landed_commit_and_finishes_work_on_the_pr(tmp_path: Path):
    rig = Rig(tmp_path)
    graph = rig.web.graph_bundle("sv-netauth")
    rig.web.add_graph_bundle(
        "sv-netauth",
        expected_revision=graph["revision"],
        persona_refs=graph["persona_refs"],
        source=graph["source"].replace(
            "    follow_up =", "    rebase = rebase_workflow(automatic = False),\n    follow_up ="
        ),
        note="enable explicit rebases",
    )
    head = rig.start()
    rig.ask(head, "create_branch", branch=WORKING)
    rig.ask(head, "spawn_task", title="Task", brief="b", base=WORKING)
    rig.tick(60)
    [mender] = [launch["activation_id"] for launch in rig.runners.launched if launch["role"] == "mender"]
    pr = pull(1401, head_ref="arrdem/sv-netauth-1-task", base_ref=WORKING, head_sha="a" * 40)
    rig.forgejo.pulls[pr.number] = pr
    rig.tick(120)
    work = rig.service.work
    work.tasks.rebases.remember(1, pr, TRUNK, NOW)
    landed = "b" * 40
    observed = parse_pull({"number": 1401, "state": "closed", "merged": True, "merge_commit_sha": landed})
    rig.forgejo.pulls[pr.number] = replace(pr, state="closed", merged=True, merge_commit_sha=observed.merge_commit_sha)
    rig.settle(head)
    rig.tick(180)
    assert "is merged at bbbbbbbbbb (head aaaaaaaaaa)" in rig.told(head)
    assert work.records.task("sv-netauth", 1).state == "merged"
    assert mender not in rig.runners.summaries
    [rebase] = rig.dispatch.watches.status("sv-netauth")["rebases"]
    assert rebase["state"] == "cancelled"


def test_only_director_answered_consultations_can_unlock_p0_review_dismissal(tmp_path: Path):
    rig = Rig(tmp_path)
    head = rig.start()
    rig.ask(head, "create_branch", branch=WORKING)
    rig.tick(60)
    rig.forgejo.pulls[1401] = pull(1401, base_ref=WORKING)
    rig.forgejo.pulls[1402] = pull(1402, head_ref=WORKING, base_ref="trunk")
    rig.forgejo.review(1401, "p0-critic", "REQUEST_CHANGES", sha(1401), "P0: Data loss.")
    rig.forgejo.review(1401, "p1-critic", "REQUEST_CHANGES", sha(1401), "P1: Broken API.")
    rig.forgejo.review(1402, "critic", "REQUEST_CHANGES", sha(1402), "P1: Broken API.")

    rig.ask(head, "dismiss_review", pr=1401, reason="Superseded")
    rig.ask(head, "dismiss_review", pr=1402, reason="Superseded")
    rig.tick(120)
    assert not any(review.dismissed for pr in (1401, 1402) for review in rig.forgejo.reviews(pr))

    with rig.web.db:
        for identifier, job, state, role in (
            ("wrong-storm", "sv-other", "resolved", "owner"),
            ("expired", "sv-netauth", "expired", "owner"),
            ("ignored", "sv-netauth", "ignored", "owner"),
            ("agent", "sv-netauth", "resolved", "agent"),
            ("approved", "sv-netauth", "resolved", "owner"),
        ):
            rig.web.db.execute(
                "INSERT INTO consultation(id, job_id, session_id, title, question, state) "
                "VALUES (?, ?, ?, 'Review', 'May I dismiss P0 on #1401?', ?)",
                (identifier, job, head, state),
            )
            rig.web.db.execute(
                "INSERT INTO consultation_message(id, consultation_id, revision, role, kind, body) "
                "VALUES (?, ?, 1, ?, 'option', 'Approved')",
                (identifier, identifier, role),
            )
    for index, identifier in enumerate(("wrong-storm", "expired", "ignored", "agent")):
        rig.ask(head, "dismiss_review", pr=1401, reason="Superseded", review_id=1000, consultation_id=identifier)
        rig.tick(130 + index)
        assert not rig.forgejo.reviews(1401)[0].dismissed

    rig.ask(head, "dismiss_review", pr=1401, reason="Superseded", review_id=1001)
    rig.tick(160)
    assert [review.dismissed for review in rig.forgejo.reviews(1401)] == [False, True], [
        row.text for row in rig.service.work.records.events("sv-netauth") if "dismiss_review" in row.text
    ]
    rig.ask(head, "dismiss_review", pr=1401, reason="Director approved", consultation_id="approved")
    rig.tick(180)
    assert [review.dismissed for review in rig.forgejo.reviews(1401)] == [True, True]


JOB = "Bazel Test / Test (pull_request)"


@pytest.mark.parametrize(
    "statuses,state",
    [
        # #1627: the job still running beside sift's note of what it forgave. Forgejo combines
        # these to warning, which ranks above pending; the job had not said anything yet.
        ([(JOB, "pending"), ("ci/forgiven", "warning")], "pending"),
        # sift's note before the job's own check has reported at all.
        ([("ci/forgiven", "warning")], "pending"),
        ([(JOB, "failure"), ("ci/forgiven", "warning")], "failure"),
        ([(JOB, "success"), ("ci/forgiven", "warning")], "success"),
        ([(JOB, "warning")], "warning"),
        ([(JOB, "success"), ("other", "error")], "error"),
        ([], "none"),
    ],
)
def test_ci_is_the_checks_own_verdict_never_forgejos_combined_state(statuses, state):

    forgejo = Forgejo("https://forge.example", "o/r", "token")
    forgejo._call = lambda method, path, **_: {  # noqa: SLF001 -- the HTTP boundary
        "state": "warning" if statuses else "",
        "statuses": [{"context": c, "status": s} for c, s in statuses],
    }
    assert forgejo.ci("abc")[0] == state


def test_a_task_that_ends_without_a_pull_request_is_closed_and_a_run_of_them_is_called_out(tmp_path: Path):
    """A task exists to end in a pull request. One that ends without one is closed, so its token is free
    without the head having to stop it, and a run of them is said for what it is."""
    rig = Rig(tmp_path)
    head = rig.start()
    rig.ask(head, "create_branch", branch=WORKING)
    for number in (1, 2):
        rig.ask(head, "spawn_task", title=f"Task {number}", brief="b", base=WORKING)
        rig.tick(60 * number)
        [implementer] = [
            launch["activation_id"]
            for launch in rig.runners.launched
            if launch["role"] == "mender" and launch["task_ref"].startswith(f"span:{number}@")
        ]
        rig.web.record_repair(
            command_id=f"r{number}",
            activation_id=implementer,
            span=number,
            outcome="no_fix",
            summary="Pushed a private checkpoint for the next task.",
            root_cause="c",
            evidence=[],
        )
        rig.tick(60 * number + 30, sweep=False)
        assert rig.dispatch.watches.q.supervisor_task(watch_id="sv-netauth", task=number).state == "no_fix"
    assert rig.service.store.supervisor_usage("sv-netauth")["implementer"] == 0
    rig.settle(head)
    rig.tick(300)
    heard = rig.told(head)
    assert "Task 2 (Task 2): its implementer finished no_fix. The task is closed and its token is free." in heard
    assert "2 tasks in a row have ended without a pull request." in heard


def test_a_pull_request_held_with_the_hold_label_is_never_merged(tmp_path: Path):
    rig = Rig(tmp_path)
    head = rig.start()
    rig.ask(head, "create_branch", branch=WORKING)
    rig.ask(head, "spawn_task", title="Task", brief="b", base=WORKING)
    rig.tick(60)
    rig.forgejo.pulls[1401] = pull(
        1401, head_ref="arrdem/sv-netauth-1-task", base_ref=WORKING, base_repo=rig.service.config.repo, author="claude", labels=("wip",)
    )
    rig.forgejo.review(1401, "claude-reviewer", "APPROVED", sha(1401))
    rig.forgejo.ci_states[sha(1401)] = "success"
    rig.tick(120)
    assert rig.forgejo.merged == []  # approved and green, but someone is changing it
    rig.forgejo.remove_label(1401, "wip")
    rig.tick(180)
    assert rig.forgejo.merged == [(1401, sha(1401))]


@pytest.mark.parametrize(
    "reviews,approved",
    [
        ([("claude-reviewer", "APPROVED", 5)], True),
        ([("claude", "APPROVED", 5)], False),  # its author
        ([("claude-reviewer", "APPROVED", 4)], False),  # another head
        ([("claude-reviewer", "APPROVED", 5), ("arrdem", "REQUEST_CHANGES", 5)], False),
        ([("claude-reviewer", "REQUEST_CHANGES", 5), ("claude-reviewer", "APPROVED", 5)], True),  # latest counts
    ],
)
def test_approval_is_a_non_author_approval_at_head_and_no_change_request_there(reviews, approved):
    forgejo = FakeForgejo([])
    for user, state, at in reviews:
        forgejo.review(5, user, state, sha(at))
    assert approved_at_head(pull(5), forgejo.reviews(5)) is approved


def test_a_supervisor_under_a_supervisor_runs_on_its_own_and_its_finish_is_heard(tmp_path: Path):
    rig = Rig(tmp_path, apex=True)
    head = rig.start()
    rig.ask(head, "spawn_supervisor", name="ledgers", title="Build the ledgers", goal="Build every missing ledger.")
    rig.tick(60)
    child = rig.web.graph_bundle("sv-ledgers")
    assert child["revision"] == 2 and 'parent = "sv-netauth"' in child["source"]
    assert '"/docs/book"' in child["source"]  # it reads what its parent reads
    under = rig.make("sv-ledgers")
    rig.tick(70, service=under)
    [child_head] = [
        launch["activation_id"] for launch in rig.runners.launched if launch["task_ref"] == "goal:sv-ledgers"
    ]
    assert "You answer to the prime sv-netauth" in rig.runners.prompts[child_head]
    rig.ask(child_head, "finish", summary="All four ledgers exist.")
    rig.tick(80, service=under)
    assert child_head not in rig.runners.summaries  # its runner was stopped
    rig.tick(90, service=under)
    assert not any(
        launch["task_ref"] == "goal:sv-ledgers" and launch["activation_id"] != child_head
        for launch in rig.runners.launched
    )  # a finished head is not restarted
    rig.settle(head)
    rig.tick(100)
    assert "Prime sv-ledgers finished: All four ledgers exist." in rig.told(head)


def _save_session(tmp_path: Path, activation_id: str) -> None:
    saved = tmp_path / "activations" / activation_id / "pi-session"
    saved.mkdir(parents=True)
    (saved / "2026-11-27_abc123.jsonl").write_text("{}\n")


def test_a_changed_goal_redrives_the_head_on_a_fresh_session(tmp_path: Path):
    rig = Rig(tmp_path)
    head = rig.start()
    _save_session(tmp_path, head)
    graph = rig.web.graph_bundle("sv-netauth")
    goal = "Merge partial migrations into the working branch as soon as CI there is green."
    rig.web.add_graph_bundle(
        "sv-netauth",
        expected_revision=graph["revision"],
        persona_refs=graph["persona_refs"],
        source=graph["source"].replace(commands._literal(GOAL), commands._literal(goal)),
        note="the director restated the goal",
    )
    rig.tick(60)
    # The running head was given a goal that no longer stands: its runner is stopped.
    assert head in rig.runners.stopped
    rig.tick(600)
    [_, second] = [launch for launch in rig.runners.launched if launch["role"] == "supervisor"]
    # A fresh session, not the old one continued: nothing the old conversation decided carries over.
    assert not second.get("worker_session_root")
    prompt = rig.runners.prompts[second["activation_id"]]
    assert goal in prompt and GOAL not in prompt and not prompt.startswith("Firestorm restarted")
    # With the goal unchanged, a lost runner continues its session, and the resumed head re-reads the goal.
    _save_session(tmp_path, second["activation_id"])
    del rig.runners.summaries[second["activation_id"]]
    rig.tick(1200)
    third = [launch for launch in rig.runners.launched if launch["role"] == "supervisor"][-1]
    assert third["worker_session_root"] == second["activation_id"]
    resumed = rig.runners.prompts[third["activation_id"]]
    assert resumed.startswith("Firestorm restarted") and goal in resumed


def test_a_head_adopts_an_existing_branch_and_takes_over_the_pull_requests_into_it(tmp_path: Path):
    rig = Rig(tmp_path)
    head = rig.start()
    adopted = "arrdem/no-simulation-in-godot-01a21c2e"
    rig.forgejo.branches[adopted] = sha(77)
    # Older component pull requests into it, opened by the same account; one conflicted.
    rig.forgejo.pulls[1597] = pull(
        1597, head_ref="arrdem/ship-unused-tumble-01a21c2e", base_ref=adopted, base_repo=rig.service.config.repo, author="claude", mergeable=False
    )
    rig.forgejo.pulls[1608] = pull(
        1608, head_ref="arrdem/path-linked-handle-coverage-01a21c2e", base_ref=adopted, base_repo=rig.service.config.repo, author="claude"
    )
    rig.forgejo.pulls[1700] = pull(1700, head_ref="someone/else", base_ref=adopted, base_repo=rig.service.config.repo, author="arrdem")
    rig.ask(head, "adopt_branch", branch=adopted)
    rig.ask(head, "adopt_branch", branch="arrdem/absent")
    rig.ask(
        head,
        "spawn_task",
        title="Restack the tumble guard",
        brief="Apply the staged tree; keep the fixture.",
        base=adopted,
        pr=1597,
    )
    rig.ask(
        head,
        "spawn_task",
        title="Land path-linked coverage",
        brief="Restacked already; answer its review.",
        base=adopted,
        pr=1608,
    )
    rig.ask(head, "spawn_task", title="Not ours", brief="b", base=adopted, pr=1700)
    rig.tick(60)
    rig.settle(head)
    rig.tick(70)
    heard = rig.told(head)
    assert f"adopted {adopted} at {sha(77)[:10]}" in heard and "refused: there is no branch arrdem/absent" in heard
    assert "refused: #1700 was opened by arrdem, not claude" in heard
    # A taken-over pull request is worked once on its own branch, even with nothing for the forge to show.
    launched = {launch["task_ref"]: launch for launch in rig.runners.launched if launch["role"] == "mender"}
    assert set(launched) == {f"span:1@{sha(1597)}", f"span:2@{sha(1608)}"}
    prompt = rig.runners.prompts[launched[f"span:1@{sha(1597)}"]["activation_id"]]
    assert "Your pull request #1597" in prompt and "Apply the staged tree; keep the fixture." in prompt
    assert "Your prime handed you this pull request" in prompt and "It conflicts with" in prompt
    assert (
        "Your prime handed you this pull request"
        in rig.runners.prompts[launched[f"span:2@{sha(1608)}"]["activation_id"]]
    )
    # Approved at head and green, a pull request into the adopted branch merges once its finisher is
    # done with it, and its task closes.
    rig.web.record_repair(
        command_id="f2",
        activation_id=launched[f"span:2@{sha(1608)}"]["activation_id"],
        span=2,
        outcome="pull_request",
        pr=1608,
        summary="s",
        root_cause="c",
        evidence=[],
    )
    rig.tick(75, sweep=False)
    rig.forgejo.review(1608, "claude-reviewer", "APPROVED", sha(1608))
    rig.tick(80)
    assert (1608, sha(1608)) in rig.forgejo.merged
    assert rig.dispatch.watches.q.supervisor_task(watch_id="sv-netauth", task=2).state == "merged"
    assert (1700, sha(1700)) not in rig.forgejo.merged


def test_an_activations_worktree_and_scratch_go_when_it_ends_and_its_session_log_stays(tmp_path: Path):
    rig = Rig(tmp_path)
    head = rig.start()
    rig.ask(head, "create_branch", branch=WORKING)
    rig.ask(head, "spawn_task", title="First", brief="b", base=WORKING)
    rig.tick(60)
    [first] = [launch["activation_id"] for launch in rig.runners.launched if launch["role"] == "mender"]
    slot = tmp_path / "slots" / "0"
    session = tmp_path / "activations" / first / "pi-session"
    (session / "tool-logs").mkdir(parents=True)
    (session / "tool-logs" / "a.log").write_text("a bazel build's whole output\n")
    (session / "2026-11-28_abc.jsonl").write_text("{}\n")
    assert rig.checkout.removed == []
    (tmp_path / "ledgers" / "sv-netauth" / "plan.jsonl").write_text("{}\n")
    rig.forgejo.pulls[1401] = pull(1401, head_ref="arrdem/sv-netauth-1-first", base_ref=WORKING, author="claude")
    rig.web.record_repair(
        command_id="r1",
        activation_id=first,
        span=1,
        outcome="pull_request",
        pr=1401,
        summary="s",
        root_cause="c",
        evidence=[],
    )
    rig.tick(70, sweep=False)
    # Its runner stopped: its worktree and the session's scratch go; the session log is the record.
    assert rig.checkout.removed == [slot]
    assert not (session / "tool-logs").exists() and (session / "2026-11-28_abc.jsonl").is_file()
    # Another activation now works in the same slot. A dispatcher restart that reaps the first must
    # leave the slot to it.
    rig.ask(head, "spawn_task", title="Second", brief="b", base=WORKING)
    rig.tick(80)
    [second] = [
        launch["activation_id"]
        for launch in rig.runners.launched
        if launch["role"] == "mender" and launch["activation_id"] != first
    ]
    (tmp_path / "activations" / second / "pi-session" / "tool-logs").mkdir(parents=True)
    rig.service = rig.make("sv-netauth")
    rig.tick(90, sweep=False)
    assert rig.checkout.removed == [slot]
    assert (tmp_path / "activations" / second / "pi-session" / "tool-logs").is_dir()
    # A finished head's checkout goes the same way.
    rig.ask(head, "finish", summary="done")
    rig.tick(100)
    assert rig.checkout.removed == [slot, tmp_path / "watch" / "sv-netauth" / "head"]
    # The job's ledgers outlive every activation that wrote them, the head's included.
    home = tmp_path / "ledgers" / "sv-netauth"
    assert {launch["activation_id"]: launch["ledger_home"] for launch in rig.runners.launched} == {
        head: home,
        first: home,
        second: home,
    }
    assert (home / "plan.jsonl").read_text() == "{}\n"


def test_assignment_tokens_reserve_room_for_finishing_and_bound_child_supervisors(tmp_path: Path):
    rig = Rig(tmp_path, apex=True)
    head = rig.start()
    rig.settle(head)
    rig.ask(head, "create_branch", branch=WORKING)
    rig.tick(10)
    rig.forgejo.pulls[1620] = pull(1620, head_ref="arrdem/previous", base_ref=WORKING, author="claude")
    for title in ("First", "Second"):
        rig.ask(head, "spawn_task", title=title, brief="b", base=WORKING)
    rig.ask(head, "spawn_supervisor", name="child", title="Child", goal="Finish the handoff.")
    with pytest.raises(ValueError, match="no prime token available"):
        rig.ask(head, "spawn_supervisor", name="excess", title="Excess", goal="Finish the handoff.")
    with pytest.raises(ValueError, match="last free token is reserved for a finisher"):
        rig.ask(head, "spawn_task", title="Third", brief="b", base=WORKING)
    rig.ask(head, "spawn_task", title="Take over", brief="Finish this open pull request.", base=WORKING, pr=1620)
    rig.tick(20)

    assert rig.web.job("sv-child") and not rig.web.job("sv-excess")
    work = rig.service.work
    assert [row.title for row in work.records.tasks("sv-netauth")] == ["First", "Second", "Take over"]
    assert len(rig.web.wq.pending_supervisor_commands(job_id="sv-netauth").fetchall()) == 0
    assert "4/4 assignment tokens in use" in rig.told(head)
    assert "Finish existing work first" in rig.told(head)
    # The shared queue uses its first worker slot on the open PR despite earlier fresh requests.
    assert [launch["task_ref"] for launch in rig.runners.launched if launch["role"] == "mender"][0].startswith(
        "span:3@"
    )


def test_workflow_provisions_only_the_secrets_declared_for_a_role(tmp_path: Path):
    rig = Rig(tmp_path)
    credentials = tmp_path / "credentials"
    credentials.mkdir()
    (credentials / "runner-op-service-account").write_text("saved-op-token")
    (credentials / "runner-artifacts").write_text("saved-artifacts-token\n")
    (credentials / "forgejo-reviewer").write_text("unrelated-reviewer-token")
    rig.service.environ = {
        **rig.service.environ,
        "CREDENTIALS_DIRECTORY": str(credentials),
        "OP_SERVICE_ACCOUNT_TOKEN": "ambient-op-token",
    }
    bundle = rig.web.graph_bundle("sv-netauth")
    manifest = {"mender": {"OP_SERVICE_ACCOUNT_TOKEN": "op-service-account", "ARTIFACTS_TOKEN": "artifacts"}}
    source = bundle["source"].replace(
        '    role = "supervisor",', f'    role = "supervisor",\n    runner_secrets = {json.dumps(manifest)},', 1
    )
    rig.web.add_graph_bundle(
        "sv-netauth",
        expected_revision=bundle["revision"],
        source=source,
        persona_refs=bundle["persona_refs"],
        note="Provision worker secrets",
    )
    head = rig.start()
    rig.settle(head)
    rig.ask(head, "create_branch", branch=WORKING)
    rig.ask(head, "spawn_task", title="Check a credential", brief="Finish the task.", base=WORKING)
    rig.tick(10)
    supervisor, worker = rig.runners.launched
    assert supervisor["forge_file"] is None
    path = worker["forge_file"]
    assert path.stat().st_mode & 0o777 == 0o600
    payload = json.loads(path.read_text())
    assert payload["token"] == "author-secret"
    assert payload["secrets"] == {
        "OP_SERVICE_ACCOUNT_TOKEN": "saved-op-token",
        "ARTIFACTS_TOKEN": "saved-artifacts-token",
    }
    prompt = rig.runners.prompts[worker["activation_id"]]
    assert "saved-op-token" not in prompt
    assert prompt.index("strategic outcome") < prompt.index("tactical approach") < prompt.index("mechanical step")


def _plan(tmp_path: Path, *lines: dict) -> None:
    plan = tmp_path / "ledgers" / "sv-netauth" / "plan.jsonl"
    plan.parent.mkdir(parents=True, exist_ok=True)
    plan.write_text(
        "".join(
            json.dumps({"v": 1, "ts": "2026-11-22T11:00:00.000Z", "by": "head:sv-netauth", **line}) + "\n"
            for line in lines
        )
    )


def test_spare_capacity_searches_the_highest_uncovered_ready_item_with_a_worker_running(tmp_path: Path, monkeypatch):
    rig = Rig(tmp_path)
    head = rig.start()
    work = rig.service.work
    rig.forgejo.branches[WORKING] = TRUNK
    work.records.add_branch(work.config.id, WORKING, "trunk", TRUNK, NOW)
    rig.forgejo.pulls[1736] = pull(1736, base_ref=WORKING, author="claude")
    rig.ask(head, "spawn_task", title="Ship guidance owner", brief="Finish Ship guidance", base=WORKING)
    rig.tick(10)
    items = [
        {"id": "chart-biome", "status": "ready", "score": 60, "done": "Land #1736."},
        {"id": "dependencies", "status": "ready", "score": 42, "done": "Move the remaining dependency edges."},
        {"id": "test-scrub", "status": "ready", "score": -24, "done": "Reconcile the existing assertions."},
    ]
    monkeypatch.setattr(type(work), "_plan_items", lambda _: items)
    for elapsed in range(20, 620, 60):
        rig.tick(elapsed)
        assert not any(launch["role"] == "search" for launch in rig.runners.launched)
    rig.tick(620)
    [search] = [launch for launch in rig.runners.launched if launch["role"] == "search"]
    assert search["task_ref"].startswith("spare-search:dependencies@")
    assert search["forge_file"] is None and search["readable_paths"] == ()
    assert any(launch["role"] == "mender" for launch in rig.runners.launched)

    # The running search and its lease survive a dispatcher restart.
    rig.service = rig.make(work.config.id)
    rig.tick(650)
    assert [launch for launch in rig.runners.launched if launch["role"] == "search"] == [search]
    _search_result(rig, search, {"kind": "none"})
    rig.tick(660)
    work = rig.service.work
    assert work.searches.case(search["activation_id"]).outcome == "inspected_none"
    assert search["activation_id"] in rig.runners.stopped
    assert not any("Spare search" in event.text for event in work.records.events(work.config.id))
    assert not rig.web.continuation_commands(search["activation_id"])

    # With the same evidence, the empty lead stays quiet and the search rotates.
    for elapsed in range(720, 1261, 60):
        rig.tick(elapsed)
    latest = rig.runners.launched[-1]
    assert latest["role"] == "search" and latest["task_ref"].startswith("spare-search:test-scrub@")
    items[-1]["holder"] = "sv-netauth:task-52"
    _search_result(rig, latest, _SEARCH_SLICE)
    rig.tick(1270)
    assert work.searches.case(latest["activation_id"]).outcome == "excluded"
    assert not any("Spare search" in event.text for event in work.records.events(work.config.id))

    # Changed acceptance evidence is eligible before the empty result's hour elapses.
    items[1]["done"] = "Remove the newly identified independent dependency."
    for elapsed in range(1330, 1871, 60):
        rig.tick(elapsed)
    latest = rig.runners.launched[-1]
    assert latest["role"] == "search" and latest["task_ref"].startswith("spare-search:dependencies@")
    rig.checkout.files["src/owner.rs"] = "struct Owner;"
    _search_result(rig, latest, _SEARCH_SLICE)
    rig.settle(head)
    rig.tick(1880)
    receipt = f"Spare search {latest['activation_id']}"
    assert rig.told(head).count(receipt) == 1
    assert "Move the independent owner." in rig.told(head)
    rig.ask(head, "spawn_task", title="Move the owner", brief=receipt, base=WORKING)
    rig.tick(1890)
    record = work.searches.case(latest["activation_id"])
    assert (record.outcome, record.task) == ("finding", 2)


_SEARCH_SLICE = {
    "kind": "slice",
    "evidence": "The independent owner still lives at src/owner.rs.",
    "action": "Move the independent owner.",
    "paths": ["src/owner.rs"],
}


def _search_result(rig: Rig, launch: dict, result: dict) -> None:
    activation = launch["activation_id"]
    sequence = rig.web.session(activation)["runner_cursor"] + 1
    rig.web.append_runner_event(
        activation,
        {
            "activation_id": activation,
            "sequence": sequence,
            "type": "message_end",
            "message": {
                "role": "assistant",
                "stopReason": "stop",
                "content": [{"type": "text", "text": json.dumps(result)}],
            },
        },
    )
    rig.web.append_runner_event(
        activation, {"activation_id": activation, "sequence": sequence + 1, "type": "agent_settled"}
    )
    rig.runners.summaries[activation].update(agent_phase="settled", is_streaming=False, last_sequence=sequence + 1)


def test_a_plan_item_blocked_on_the_head_or_the_director_is_not_left_unattended(tmp_path: Path):
    """Nothing but the head moves an item its plan says waits on the orchestrator, and nothing but the
    head asks the director about one that waits on them: Firestorm shows the head both when it starts,
    tells it when one blocks, and tells it again while it stays blocked."""
    _plan(
        tmp_path,
        {"event": "queued", "item": "beltmount-consumers", "depends": [], "done": "Integrate the consumers."},
        {
            "event": "blocked",
            "item": "beltmount-consumers",
            "blocker": "The patch lacks its whole build.",
            "next": "Task 53 applies the patch and builds it.",
            "awaits": "orchestrator",
        },
        {"event": "queued", "item": "public-api", "depends": [], "done": "Settle the API."},
        {"event": "blocked", "item": "public-api", "blocker": "Whether the API may change.", "awaits": "owner"},
        {"event": "queued", "item": "moving", "depends": [], "done": "Keeps going."},
    )
    rig = Rig(tmp_path)
    head = rig.start()
    prompt = rig.runners.prompts[head]
    finish = prompt.split("Finish first:")[1].split("Start next:")[0]
    assert "- beltmount-consumers (waits on you): The patch lacks its whole build." in finish
    assert "- public-api (waits on the director): Whether the API may change." in finish
    assert "moving" not in finish and "- moving: Keeps going." in prompt.split("Start next:")[1]
    rig.settle(head)
    rig.tick(60)
    told = rig.told(head)
    assert "beltmount-consumers has been blocked on you" in told and "Task 53 applies the patch" in told
    assert "public-api is blocked on the director" in told and "firestorm_consult" in told
    rig.settle(head)
    rig.tick(120)
    assert rig.told(head).count("beltmount-consumers has been blocked on you") == 1  # Told once, not every sweep.
    rig.settle(head)
    rig.tick(60 + 4 * 3600)
    assert rig.told(head).count("beltmount-consumers has been blocked on you") == 2  # Still blocked hours later.


def _apply_bundle(instance: Path, tmp_path: Path, prime: str) -> None:
    """The Contact Light bundle applied to an instance: the job under test is a storm invoked from its prime."""

    project = tmp_path / f"stormfile-{prime}"
    shutil.copytree(
        Path(__file__).parent / "fixtures" / "stormfile" / "contact_light", project, copy_function=shutil.copyfile
    )
    stormfile = project / "Stormfile"
    install(
        build_stormfile(stormfile),
        instance,
        environ={"FIRESTORM_AUTHOR_TOKEN": "a", "FIRESTORM_REVIEWER_TOKEN": "r", "FIRESTORM_MIDDEN_TOKEN": "m"},
        read_1password=lambda _: True,
    )


def test_a_head_asks_for_a_review_and_the_review_watch_takes_it_up_now(tmp_path: Path):
    """A head names a pull request and what a reviewer should know; the review watch for its repository
    hears now, with that pull request's given-up attempts cleared, instead of on its next interval."""
    rig = Rig(tmp_path)
    head = rig.start()
    rig.web.register_job("cl-review", "Review", "forgejo:contact-light/source", chart="review")
    rig.forgejo.pulls[77] = pull(77)
    rig.ask(head, "request_review", pr=77, note="Retires the 38 Orrery rows; cohorts green at its head.")
    rig.tick(60)
    [asked] = rig.dispatch.watches.open_review_requests("cl-review")
    assert (asked.pr, asked.requester, asked.agent_id, asked.note) == (
        77,
        "sv-netauth",
        "head:sv-netauth",
        "Retires the 38 Orrery rows; cohorts green at its head.",
    )
    [trigger] = rig.web.take_watch_triggers("cl-review")
    assert (trigger["source"], trigger["retry"]) == ("supervisor:sv-netauth", [77])
    rig.settle(head)
    rig.tick(120)
    assert any(
        event.ambient and "review of #77 is queued with cl-review" in event.text
        for event in rig.service.work.records.events(rig.service.config.id)
    )


def test_forge_run_routes_take_the_run_number_from_status_links(monkeypatch):
    forge = Forgejo("https://forge.example", "o/r", "fixture-token")
    calls = []
    runs = {7265: 99001}

    def call(method, path, *, query=None, body=None):
        calls.append((method, path))
        if path == "/repos/o/r/actions/runs":
            found = runs.get(query["run_number"])
            return {"total_count": int(bool(found)), "workflow_runs": [{"id": found}] if found else []}
        return [{"id": 5, "status": "failure"}]

    monkeypatch.setattr(forge, "_call", call)
    assert forge.actions_jobs(7265) == [{"id": 5, "status": "failure"}]
    assert calls[-1] == ("GET", "/repos/o/r/actions/runs/99001/jobs")
    with pytest.raises(ForgejoError, match="no Actions run #4"):
        forge.actions_jobs(4)


@pytest.mark.parametrize("uncertain", [False, True])
def test_rerun_ci_is_bound_to_failed_forge_runs_and_one_attempt_per_head(tmp_path: Path, monkeypatch, uncertain: bool):
    rig = Rig(tmp_path)
    prime = rig.start()
    rig.ask(prime, "create_branch", branch=WORKING)
    rig.tick(10)
    config = rig.service.config
    owned = pull(1401, author="claude", base_ref=WORKING, base_repo=config.repo, head_repo=config.repo)
    foreign = replace(owned, number=1402, base_ref="trunk")
    rig.forgejo.pulls.update({1401: owned, 1402: foreign})
    rig.forgejo.review(1401, "independent", "APPROVED", owned.head_sha)
    host = config.forgejo_url.rstrip("/")
    correct = f"{host}/{config.repo}/actions/runs/7265"
    statuses = [
        {"status": "failure", "target_url": correct},
        {"status": "failure", "target_url": correct + "/jobs/17"},
        {"status": "success", "target_url": f"{host}/{config.repo}/actions/runs/42"},
        {"status": "failure", "target_url": f"{host}/other/repository/actions/runs/43"},
        {"status": "failure", "target_url": f"https://other-forge/{config.repo}/actions/runs/44"},
    ]
    monkeypatch.setattr(rig.forgejo, "ci", lambda _sha: ("failure", statuses))
    forge = Forgejo(host, config.repo, "fixture-token")
    requests = []

    def post(method, path, *, query=None, body=None):
        requests.append((method, path))
        if method == "GET":
            # Run number 7265 (from the status URL) is global run id 99001.
            assert query == {"run_number": 7265, "limit": 1}
            return {"total_count": 1, "workflow_runs": [{"id": 99001, "index_in_repo": 7265}]}
        if uncertain:
            raise ForgejoError("timed out waiting for CI")

    monkeypatch.setattr(forge, "_call", post)
    monkeypatch.setattr(rig.forgejo, "rerun_action_run", forge.rerun_action_run, raising=False)
    reason = "Mender confirmed no_fix after the dependency host timed out."
    rig.ask(prime, "rerun_ci", pr=foreign.number, reason=reason)
    rig.ask(prime, "rerun_ci", pr=owned.number, reason=reason)
    rig.tick(20)
    assert requests == [
        ("GET", f"/repos/{config.repo}/actions/runs"),
        ("POST", f"/repos/{config.repo}/actions/runs/99001/rerun"),
    ]
    assert rig.forgejo.pulls[owned.number].head_sha == owned.head_sha
    assert approved_at_head(owned, rig.forgejo.reviews(owned.number))
    row = rig.dispatch.watches.q.supervisor_ci_rerun(watch_id=config.id, pr=owned.number, head_sha=owned.head_sha)
    assert json.loads(row.run_ids) == [7265]
    rig.ask(prime, "rerun_ci", pr=owned.number, reason=reason)
    rig.tick(30)
    assert [r for r in requests if r[0] == "POST"] == [("POST", f"/repos/{config.repo}/actions/runs/99001/rerun")]
    first, allowed, repeat = [
        event for event in rig.service.work.records.events(config.id) if "You asked rerun_ci" in event.text
    ]
    assert "must be open into one of your working branches" in first.text and not first.ambient
    assert bool(allowed.ambient) is not uncertain
    assert "CI was already rerun once at" in repeat.text and not repeat.ambient


def test_a_follow_up_that_pushes_nothing_closes_its_task_and_frees_its_finisher_token(tmp_path: Path):
    """A follow-up that could not change a pull request leaves it on the director's turn with nothing
    running and nothing Firestorm will start at that head: the task holds a finisher token for nothing."""
    rig = Rig(tmp_path)
    head = rig.start()
    _opened(rig, head)
    rig.forgejo.review(1401, "claude-reviewer", "REQUEST_CHANGES", sha(1401))
    rig.tick(120)
    [follow_up] = [
        launch["activation_id"] for launch in rig.runners.launched if launch["task_ref"] == f"span:1@{sha(1401)}"
    ]
    rig.web.record_repair(
        command_id="f1",
        activation_id=follow_up,
        span=1,
        outcome="no_fix",
        summary="the failure is in trunk",
        root_cause="c",
        evidence=[],
    )
    rig.tick(140, sweep=False)
    rig.tick(150)
    assert rig.dispatch.watches.q.supervisor_task(watch_id="sv-netauth", task=1).state == "no_change"
    assert rig.forgejo.pulls[1401].state == "open"
    rig.settle(head)
    rig.tick(160)
    assert "The task is closed and its finisher token is free; #1401 stays open" in rig.told(head)
    assert "#1401 (unassigned, no token) stays open" in rig.told(head)

    def report():
        return [event for event in rig.service.work.records.events("sv-netauth") if event.text.startswith("#1401 ")][-1]

    rig.forgejo.ci_states[sha(1401)] = "pending"
    rig.tick(170)
    assert "CI pending" in report().text and report().ambient
    rig.forgejo.ci_states[sha(1401)] = "running"
    rig.tick(180)
    assert "CI running" in report().text and report().ambient
    rig.forgejo.ci_states[sha(1401)] = "failure"
    rig.tick(190)
    assert "CI failure" in report().text and not report().ambient
    rig.forgejo.pulls[1401] = replace(rig.forgejo.pulls[1401], mergeable=False)
    rig.tick(200)
    assert "conflicts with its base" in report().text and not report().ambient
    assert "spawn_task" in report().text and "close_pull" in report().text
    warning_seq = report().seq
    rig.tick(205)
    assert report().seq == warning_seq
    rig.forgejo.review(1401, "another-reviewer", "REQUEST_CHANGES", sha(1401))
    rig.tick(210)
    assert "another-reviewer REQUEST_CHANGES" in report().text and not report().ambient
    rig.forgejo.pulls[1401] = replace(rig.forgejo.pulls[1401], state="closed")
    rig.tick(220)
    assert "is closed" in report().text and not report().ambient


@pytest.mark.parametrize("reported", [{"activation_started": False}, {}], ids=["says-so", "older-runner"])
def test_a_runner_left_without_its_task_by_a_dispatcher_restart_is_handed_it_again(tmp_path: Path, reported):
    """A dispatcher restarted between launching a runner and starting its activation left the runner ready
    and idle with no task, while its case counted as running: task 123 sat 4400 seconds that way. Past the
    startup grace, the runner is handed the task it was launched for, once."""
    rig = Rig(tmp_path)
    head = rig.start()
    rig.ask(head, "create_branch", branch=WORKING)
    rig.ask(head, "spawn_task", title="Task", brief="b", base=WORKING)
    rig.tick(60)
    [implementer] = [launch["activation_id"] for launch in rig.runners.launched if launch["role"] == "mender"]
    prompt = rig.runners.prompts.pop(implementer)  # the dispatcher died before it was sent
    rig.runners.summaries[implementer] = {
        "agent_phase": "idle",
        "is_streaming": False,
        "last_sequence": 4,
        "budget": {"state": "within"},
        "role": "mender",
        "task_ref": rig.runners.launched[-1]["task_ref"],
        **reported,
    }
    rig.tick(90, sweep=False)
    assert implementer not in rig.runners.prompts  # still starting, as far as anyone can tell
    rig.tick(300, sweep=False)
    assert rig.runners.prompts[implementer] == prompt
    assert rig.dispatch.watches.q.supervisor_task(watch_id="sv-netauth", task=1).state == "open"


def test_implementer_launch_and_follow_up_receive_latest_director_overrides(tmp_path: Path):
    rig = Rig(tmp_path)
    head = rig.start()
    assert commands.set_job_subgoals(rig.web, "sv-netauth", ["Keep existing tests only."], note="Director")

    def direct(key: str, text: str) -> None:
        with rig.web.db:
            rig.web.q.insert_session_message(
                idempotency_key=key, session_id=head, message=text, status="accepted", attachments="[]"
            )

    direct("initial-direction", "Keep the explicit adapter exception.")
    rig.ask(head, "create_branch", branch=WORKING)
    rig.ask(head, "spawn_task", title="Adapter", brief="Keep the adapter exception.", base=WORKING)
    rig.tick(60)
    [first] = [launch["activation_id"] for launch in rig.runners.launched if launch["role"] == "mender"]
    assert "Keep existing tests only." in rig.runners.prompts[first]
    assert "Keep the explicit adapter exception." in rig.runners.prompts[first]
    pr = pull(1401, head_ref="arrdem/sv-netauth-1-adapter", base_ref=WORKING, author="claude")
    rig.forgejo.pulls[1401] = pr
    rig.web.record_repair(
        command_id="adapter-pr",
        activation_id=first,
        span=1,
        outcome="pull_request",
        pr=1401,
        summary="Adapter ready",
        root_cause="Port contracts",
        evidence=[],
    )
    rig.tick(90, sweep=False)
    direct("follow-up-direction", "For #1401, the exception still stands.")
    rig.forgejo.review(1401, "claude-reviewer", "REQUEST_CHANGES", pr.head_sha, "P1: Revert the exception.")
    rig.tick(120)
    [follow_up] = [
        launch["activation_id"] for launch in rig.runners.launched if launch["task_ref"] == f"span:1@{pr.head_sha}"
    ]
    prompt = rig.runners.prompts[follow_up]
    assert prompt.index("For #1401, the exception still stands.") < prompt.index("P1: Revert the exception.")
    assert "no_fix" in prompt and "dismiss_review" in prompt
