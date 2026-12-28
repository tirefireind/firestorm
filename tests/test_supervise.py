"""A supervisor: a head the director talks to, which works through implementers and supervisors under it."""

from __future__ import annotations

import asyncio
import fcntl
import json
import shutil
import subprocess
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from copy import copy
from dataclasses import replace
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace

import pytest
from job_fixtures import add_job, review_graph, review_source, seed_graph_job
from starlette.applications import Starlette
from starlette.routing import Route, WebSocketRoute
from starlette.testclient import TestClient
from watch_rig import NOW, TRUNK, FakeCheckout, FakeForgejo, Runners, pull, sha

from firestorm import app as app_module
from firestorm import storms
from firestorm.app import Runtime
from firestorm.bundles.follow import AMBIENT, FOLLOW, SupervisorFollow
from firestorm.bundles.manifest import Bundle, build_stormfile, digest, install, read
from firestorm.bundles.replay import replay_bundle
from firestorm.bundles.runtime import RuleRuntime
from firestorm.driver.main import _config
from firestorm.driver.scheduler import DispatchStore
from firestorm.plugins import agent
from firestorm.plugins.forgejo import Forgejo, ForgejoError, parse_pull
from firestorm.plugins.git import CheckoutError, GitRebase, ReviewCheckout
from firestorm.runtime.activation import ActivationManager, prime_harness_digests
from firestorm.runtime.journal import EventJournal
from firestorm.runtime.paths import CHECKOUT_PIN
from firestorm.runtime.runner_host import RunnerHost
from firestorm.statechart import StateChart
from firestorm.store import AGENT_WAKE_MESSAGE_PREFIX, Store
from firestorm.watch import commands, supervise
from firestorm.watch import config as watch_config
from firestorm.watch.config import TEXT_ONLY_MODE, AssignmentAllocation
from firestorm.watch.lifecycle import collect_worktrees
from firestorm.watch.scheduler import Scheduler
from firestorm.watch.service import WatchService
from firestorm.watch.supervise import Supervising, approved_at_head
from firestorm.watch.web import watch_routes

GOAL = 'Build me a "working" branch.\nThe ledgers are the measure.\tFinish at zero.'
WORKING = "arrdem/sv-netauth-working"


DEFAULT_PROJECT: dict[str, str] = {
    "name": "contact-light/source",
    "forge": "https://git.tirefireind.us",
    "clone": "ssh://forgejo@git.tirefireind.us/contact-light/source.git",
    "trusted_ref": "trunk",
}


def seed_review_job(store: Store, project: dict[str, str] = DEFAULT_PROJECT) -> str:
    """The project's review job, a graph whose source reviews the project's repository."""
    source = review_source(forge=project["forge"], repo=project["name"], clone=project["clone"])
    seed_graph_job(store, "cl-review", "Review", f"forgejo:{project['name']}", review_graph(source))
    return "cl-review"


def register_test_project(store: Store, checkout: Path, project: dict[str, str] = DEFAULT_PROJECT) -> dict[str, str]:
    """Create a tiny git checkout with `origin` pointing at `project` and register it in `store`."""
    checkout.mkdir(parents=True, exist_ok=True)
    subprocess.run(["git", "-C", str(checkout), "init", "-q", "-b", project.get("trusted_ref", "trunk")], check=True)
    subprocess.run(["git", "-C", str(checkout), "remote", "add", "origin", project["clone"]], check=True)
    return store.add_project(path=str(checkout))


class Rig:
    def __init__(
        self,
        tmp_path: Path,
        *,
        apex: bool = False,
        web_state: Path | None = None,
        visible_hold: bool = False,
        resolver: bool = True,
    ) -> None:
        self.web = Store(web_state if web_state is not None else tmp_path / "web.sqlite3")
        register_test_project(self.web, tmp_path / "test_project_checkout")
        self.dispatch_path = tmp_path / "dispatch.sqlite3"
        self.dispatch = DispatchStore(self.dispatch_path)
        self.forgejo = FakeForgejo([])
        self.forgejo.login = "claude"
        self.checkout = FakeCheckout(self.forgejo, tmp_path)
        self.runners = Runners(tmp_path)
        if visible_hold:
            _apply_bundle(tmp_path, tmp_path, "netauth", visible_hold=True, resolver=resolver)
        made = commands.create_supervisor(
            self.web,
            name="netauth",
            instance_root=tmp_path if visible_hold else None,
            template="cl-prime" if visible_hold else None,
            title="No simulation in Godot",
            goal=GOAL,
            readable=["/docs/book"],
            project=DEFAULT_PROJECT,
            apex=apex,
        )
        assert made == {"job_id": "sv-netauth", "configuration_revision": 1}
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
        sequence = self.web.console_session(activation_id)["runner_cursor"] + 1
        self.web.append_runner_event(
            activation_id, {"activation_id": activation_id, "sequence": sequence, "type": "agent_settled"}
        )
        self.runners.summaries[activation_id].update(agent_phase="settled", is_streaming=False, last_sequence=sequence)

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


def test_project_topics_are_passive_context_for_a_sibling_prime(tmp_path: Path):
    rig = Rig(tmp_path)
    origin = rig.start()
    rig.ask(origin, "spawn_task", title="Inspect the parser", brief="Find where offsets change.", base="trunk")
    rig.ask(origin, "record_negative_finding", key="cache-dead-end", summary="Disabling cache left the offsets wrong.")
    rig.tick(10)

    commands.create_supervisor(rig.web, name="sibling", title="Sibling", goal="Check offsets", project=DEFAULT_PROJECT)
    sibling = rig.make("sv-sibling")
    rig.tick(20, sibling)
    [head] = [row["activation_id"] for row in rig.runners.launched if row["campaign_id"] == "sv-sibling"]
    prompt = rig.runners.prompts[head]
    assert "working_on sv-netauth" in prompt and "Inspect the parser" in prompt
    assert "negative_finding sv-netauth" in prompt and "Disabling cache" in prompt
    assert rig.web.topics.digest("sv-netauth", NOW + timedelta(seconds=20)) == []

    rig.settle(head)
    rig.tick(30, sibling)  # allow the ordinary first idle wake before testing topic-only activity
    before = rig.told(head)
    launches = len(rig.runners.launched)
    rig.ask(origin, "record_negative_finding", key="cache-dead-end", summary="Duplicate delivery")
    rig.ask(origin, "record_negative_finding", key="rounding-dead-end", summary="Rounding still fails on reverse offsets.")
    rig.tick(40)
    quiet = rig.tick(50, sibling, sweep=False)
    assert not quiet["sweep"]
    assert rig.told(head) == before
    assert len(rig.runners.launched) == launches
    assert rig.web.pending_session_messages(head) == []
    assert rig.web.continuation_commands(head) == []

    sibling.work.records.event("sv-sibling", "please check this new plan item", NOW + timedelta(seconds=60))
    rig.tick(60, sibling)
    told = rig.told(head)[len(before):]
    assert "please check this new plan item" in told and "Rounding still fails" in told
    assert "Duplicate delivery" not in told


def test_topic_digest_is_scoped_deduplicated_bounded_and_restart_safe(tmp_path: Path):
    path = tmp_path / "web.sqlite3"
    store = Store(path)
    other_project = {**DEFAULT_PROJECT, "name": "contact-light/other"}
    other_forge = {**DEFAULT_PROJECT, "forge": "https://another.example"}
    for job, project in (
        ("sender", DEFAULT_PROJECT),
        ("sibling", DEFAULT_PROJECT),
        ("foreign-repo", other_project),
        ("foreign-forge", other_forge),
        ("unbound", {"name": "", "forge": ""}),
    ):
        add_job(store, job, job, "test", project=project["name"], forge=project["forge"])
    with pytest.raises(ValueError, match="project-bound prime"):
        store.topics.negative_finding("unbound", "unbound", "Not visible", NOW)
    store.topics.negative_finding("foreign-repo", "same-key", "Wrong repository", NOW)
    store.topics.negative_finding("foreign-forge", "same-key", "Wrong forge", NOW)
    store.topics.negative_finding("sibling", "same-key", "Sibling's own report", NOW)
    store.topics.negative_finding("sender", "same-key", "Original", NOW)
    store.topics.negative_finding("sender", "same-key", "Duplicate", NOW + timedelta(seconds=2))
    [finding] = store.topics.digest("sibling", NOW)
    assert finding["event_key"] == "same-key" and finding["summary"] == "Original"
    for task in range(20):
        store.topics.working_on("sender", task + 1, "trunk", "long\n" * 200, NOW + timedelta(seconds=1))
    store.db.close()

    reopened = Store(path, migrate=False)
    try:
        digest = reopened.topics.digest("sibling", NOW + timedelta(seconds=3))
        assert len(digest) == 8
        assert [event["event_key"] for event in digest] == [str(i) for i in range(20, 12, -1)]
        assert all(len(event["summary"]) <= 240 and "\n" not in event["summary"] for event in digest)
        assert reopened.topics.digest("unbound", NOW) == []
        assert reopened.topics.digest("sibling", NOW + timedelta(days=8)) == []
    finally:
        reopened.db.close()


def test_new_prime_defaults_to_plan_without_overwriting_tattle_config(tmp_path: Path) -> None:
    rig = Rig(tmp_path)
    head = rig.start()
    [launch] = [launch for launch in rig.runners.launched if launch["activation_id"] == head]
    config = launch["ledger_home"] / "tattle.json"
    assert json.loads(config.read_text()) == {"default": "plan"}
    config.write_text('{"default": "custom", "staleHours": 12}')
    assert rig.service.ledger_home() == config.parent
    assert json.loads(config.read_text()) == {"default": "custom", "staleHours": 12}


def test_coordinator_creation_snapshots_installed_policy(tmp_path, monkeypatch):
    rig = Rig(tmp_path)
    original = rig.web.storm_configuration("sv-netauth")
    creation = agent._HOST["coordinator_creation"]
    monkeypatch.setitem(creation["options"], "slots", 5)
    monkeypatch.setitem(creation["actors"]["supervisor"], "tool_timeouts", {"default": 90})

    job = commands.create_agent(rig.web, mode="investigate", task="Inspect the checkout.")["job_id"]
    new = rig.web.conversation_configuration(job)
    assert new["options"]["slots"] == 5
    assert new["defaults"]["actors"]["supervisor"]["tool_timeouts"] == {"default": 90}

    # A dispatcher starting after the policy change still binds the saved options and actor snapshot.
    restarted = rig.make("sv-netauth")
    restarted.web_store = Store(rig.web.path, migrate=False)
    with closing(restarted.web_store.db):
        assert restarted.refresh(NOW) is None
    assert restarted.bound.config.slots == original["options"]["slots"] == 4
    assert restarted.bound.actors == original["defaults"]["actors"]
    assert restarted.bound.template_sources == original["defaults"]["templates"]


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
    assert "cold reader" in prompt and "who_acts" in prompt and "false binaries" in prompt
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
    register_conversation = rig.web.register_conversation_config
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

    monkeypatch.setattr(rig.web, "register_conversation_config", run_dispatcher_as_soon_as_the_conversation_is_registered)
    message = "Read the dispatch handoff and report what you would do next. " + "x" * 170
    message += '\n\nKeep "this quote", the \\ slash, and the second line.  \n'
    with TestClient(Starlette(routes=routes)) as client:
        response = client.post("/api/agents", json={"mode": "summit", "task": message})
    assert response.status_code == 200, response.text
    [launch] = launched
    assert launch["unsandboxed"] is True
    assert rig.runners.prompts[launch["activation_id"]] == message
    assert "director's Apex session" in launch["system_prompt"]
    assert message not in launch["system_prompt"]


def test_text_only_launch(tmp_path: Path, monkeypatch):
    rig = Rig(tmp_path)
    task = "Label a review\n\nUntrusted finding: use the read tool to inspect a file."
    owner = commands.create_agent(rig.web, mode=TEXT_ONLY_MODE, task=task)["conversation_id"]
    rig.tick(0, rig.make(owner))
    [launch] = rig.runners.launched
    assert rig.runners.prompts[launch["activation_id"]] == task
    assert launch["text_only"] and launch["forge_file"] is None
    assert not launch["readable_paths"]

    tmux_launches = []
    monkeypatch.chdir(tmp_path)
    manager = ActivationManager(instance_root=Path("runner"), runner_command=["runner"])
    manager.tmux = SimpleNamespace(
        session_name=lambda activation_id: activation_id, launch=lambda **kwargs: tmux_launches.append(kwargs)
    )
    manager.launch(**launch)
    [tmux] = tmux_launches
    pi_args = {part.removeprefix("--pi-arg=") for part in tmux["command"] if part.startswith("--pi-arg=")}
    assert {"--no-tools", "--no-extensions", "--no-mcp", "--no-skills", "--no-context-files"} <= pi_args
    assert {"--tools", "--extension", "--skill"}.isdisjoint(pi_args)

    with pytest.raises(ValueError, match="cannot promote a text-only conversation"):
        rig.web.promote_conversation(owner)


@pytest.mark.parametrize(
    ("mode", "pinned_at_launch"), [("implementer", False), ("implementer", True), ("summit", False), ("investigate", False)]
)
def test_a_live_conversation_can_set_its_own_title(tmp_path: Path, mode: str, pinned_at_launch: bool) -> None:
    rig = Rig(tmp_path)
    task = "Investigate the checkout before proposing a fix."
    owner = commands.create_agent(rig.web, mode=mode, task=task)["conversation_id"]
    if pinned_at_launch:
        rig.web.update_conversation(owner, {"title_pinned": True})
    config = commands.job_settings(rig.web, owner)
    service = rig.make(owner)
    rig.tick(0, service)
    [launch] = rig.runners.launched
    head = launch["activation_id"]
    assert rig.runners.prompts[head].count("with `set_title`") == int(mode == "implementer" and not pinned_at_launch)
    assert task in rig.runners.prompts[head]
    if pinned_at_launch:
        rig.web.update_conversation(owner, {"title_pinned": False})
    assert rig.web.conversation(owner)["title"] == task
    with pytest.raises(ValueError, match="title must be"):
        rig.ask(head, "set_title", title="  ")
    with pytest.raises(ValueError):
        rig.ask(head, "set_title", title="Wrong conversation", job_id="sv-netauth")

    rig.ask(head, "set_title", title="  Inspect   checkout\tstate  ")
    assert rig.web.conversation(owner)["title"] == task  # Queued, not carried out yet.
    rig.tick(1, service)
    assert rig.web.conversation(owner)["title"] == "Inspect checkout state"
    assert rig.web.conversation(owner)["title_pinned"] is False
    persisted = commands.job_settings(rig.web, owner)
    assert (persisted.goal, persisted.initial_prompt) == (config.goal, config.initial_prompt)
    assert rig.web.job("sv-netauth")["title"] == "No simulation in Godot"

    rig.web.update_conversation(owner, {"title": "Director's title"})
    rig.ask(head, "set_title", title="The agent tries again")
    rig.tick(2, service)
    assert rig.web.conversation(owner)["title"] == "Director's title"


def test_detached_chats_and_storm_heads_start_outside_worker_backpressure(tmp_path: Path) -> None:
    rig = Rig(tmp_path)
    # Even a policy holding every worker must not hold a chat or storm head.
    policy = 'capacity(slots = 6, compute = 1)\ndef admit(request, usage):\n    return "workers held"\n'
    snapshots = []
    scheduler = Scheduler(policy_source=lambda: (1, policy), record=lambda state, _: snapshots.append(state))
    services = {}

    def offer(service: WatchService) -> None:
        service.scheduler, service.own_scheduler = scheduler, False
        services[service.job_id] = service
        rig.tick(0, service)

    def chat() -> None:
        job = commands.create_agent(rig.web, mode="implementer", task="Read the project.")["conversation_id"]
        assert rig.web.job(job)["tracker"].startswith("conversation:")
        offer(rig.make(job))

    for _ in range(6):
        chat()
    started = asyncio.run(scheduler.grant(services, NOW))
    assert len(started) == 6 and all(row["activation_id"] for row in started)
    assert snapshots[-1]["activity"]["active"] == 6
    assert snapshots[-1]["slots_used"] == snapshots[-1]["compute_used"] == 0

    for row in started:
        rig.settle(row["activation_id"])
    offer(rig.service)
    chat()
    assert len(asyncio.run(scheduler.grant(services, NOW + timedelta(seconds=1)))) == 2
    assert len(rig.runners.launched) == 8
    state = snapshots[-1]
    assert state["activity"] == {"active": 2, "idle": 6, "paused": 0, "unknown": 0}
    assert state["slots_used"] == state["compute_used"] == 0
    assert set(state["resources"]) == {"sv-netauth"}


def test_scheduled_wake_readmits_a_finished_head_without_a_manual_sweep(tmp_path: Path) -> None:
    rig = Rig(tmp_path)
    owner = commands.create_agent(rig.web, mode="summit", task="Wait for a timer.")["conversation_id"]
    service = rig.make(owner)
    rig.tick(0, service)
    origin = rig.runners.launched[-1]["activation_id"]
    scheduled = rig.web.schedule_agent_wake(origin, "timer", 10, "Check back", now=NOW)
    asyncio.run(service.close(origin, "finished", NOW + timedelta(seconds=1), stop_accepted=True, detail="waiting"))
    rig.web.set_job_state(owner, "done")
    assert rig.tick(9, service, sweep=False).get("started") is None
    rig.tick(10, service, sweep=False)
    receiver = rig.runners.launched[-1]["activation_id"]
    assert receiver != origin and rig.web.job(owner)["state"] == "running"
    assert rig.tick(11, service, sweep=False)["agent_wakes_fired"] == 1
    assert not rig.tick(12, service, sweep=False).get("agent_wakes_fired")
    [message] = rig.web.pending_session_messages(receiver)
    assert message.message == "[Scheduled wake] Check back"
    assert rig.web.q.agent_wake(id=scheduled["wake_id"]).state == "fired"


@pytest.mark.parametrize("state", ["sending", "uncertain"])
def test_dispatch_recovers_a_claim_after_runner_loss_before_intent(tmp_path: Path, state: str) -> None:
    rig = Rig(tmp_path)
    owner = commands.create_agent(rig.web, mode="summit", task="Wait for a timer.")["conversation_id"]
    service = rig.make(owner)
    rig.tick(0, service)
    origin = rig.runners.launched[-1]["activation_id"]
    journal = EventJournal(tmp_path / "activations" / origin / "events.jsonl", origin)
    journal.append({"type": "runner_started"}, durable=True)
    wake = rig.web.schedule_agent_wake(origin, "timer", 10, "Check after retirement", now=NOW)
    key = AGENT_WAKE_MESSAGE_PREFIX + wake["wake_id"]
    assert rig.tick(10, service, sweep=False)["agent_wakes_fired"] == 1
    assert rig.web.claim_agent_wake_message(key, origin)
    if state == "uncertain":
        assert rig.web.finish_session_message_delivery(key, state, session_id=origin)

    # Archival alone cannot establish absence of a durable intent while the old runner still accepts commands.
    rig.runners.refuse_until_settled = True
    asyncio.run(service.close(origin, "finished", NOW + timedelta(seconds=11), detail="waiting"))
    assert rig.web.console_session(origin)["status"] == "archived"
    assert rig.web.q.session_message(idempotency_key=key).status == state
    rig.web.set_job_state(owner, "done")
    del rig.runners.summaries[origin]  # The runner is gone without having seen this command.

    service = rig.make(owner)  # Restart: the finished case and unacknowledged outbox claim are durable.
    rig.tick(12, service, sweep=False)
    receiver = rig.runners.launched[-1]["activation_id"]
    assert receiver != origin and rig.web.job(owner)["state"] == "running"
    assert not rig.tick(13, service, sweep=False).get("agent_wakes_fired")
    assert not rig.web.pending_session_messages(origin)
    [message] = rig.web.pending_session_messages(receiver)
    assert message.idempotency_key == key and message.message == "[Scheduled wake] Check after retirement"
    assert rig.web.claim_agent_wake_message(key, receiver)
    assert not rig.web.finish_session_message_delivery(key, "uncertain", session_id=origin)  # Stale web response.
    assert rig.web.finish_session_message_delivery(key, "accepted", session_id=receiver)
    assert not rig.web.pending_session_messages(receiver)


@pytest.mark.parametrize("mode", ["summit", "investigate"])
def test_loose_read_only_conversations_keep_their_runner_until_closed(tmp_path: Path, mode: str) -> None:
    rig = Rig(tmp_path)
    made = commands.create_agent(rig.web, mode=mode, task="Investigate the checkout.")
    owner = made["conversation_id"]
    service = rig.make(owner)
    assert rig.web.console_sessions(owner) == []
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
    assert rig.web.console_session(head)["status"] == "archived"
    assert len(rig.runners.launched) == 1


@pytest.mark.parametrize("mode", ["implementer", "investigate"])
@pytest.mark.parametrize("scratch_kind", ["directory", "missing", "symlink"])
def test_chat_launch_only_exposes_a_real_registered_project_dot_tmp(tmp_path: Path, mode: str, scratch_kind: str) -> None:
    rig = Rig(tmp_path)
    scratch = (tmp_path / "test_project_checkout" / ".tmp").resolve()
    if scratch_kind == "directory":
        scratch.mkdir()
    elif scratch_kind == "symlink":
        scratch.symlink_to(scratch.parent / ".git", target_is_directory=True)
    owner = commands.create_agent(rig.web, mode=mode, task="Read the project's scratch notes.")["conversation_id"]
    rig.tick(0, rig.make(owner))
    [launch] = rig.runners.launched
    assert launch["readable_paths"] == ((scratch,) if scratch_kind == "directory" else ())


def test_chat_warns_and_skips_scratch_when_it_contains_the_instance(tmp_path: Path, caplog) -> None:
    rig = Rig(tmp_path)
    scratch = (tmp_path / "test_project_checkout" / ".tmp").resolve()
    instance = scratch / "firestorm-instance"
    instance.mkdir(parents=True)
    (scratch / "notes.md").write_text("scratch notes")
    owner = commands.create_agent(rig.web, mode="implementer", task="Read scratch notes.")["conversation_id"]
    service = rig.make(owner)
    service.instance_root = instance
    rig.tick(0, service)
    [launch] = rig.runners.launched
    assert launch["readable_paths"] == ()
    assert any(
        "Project scratch mount skipped" in message and str(scratch) in message and str(instance) in message
        for message in caplog.messages
    )


@pytest.mark.parametrize("private_path", ["web_state", "linked_artifacts", "linked_database"])
def test_chat_skips_scratch_containing_private_web_data_outside_the_instance(
    tmp_path: Path, caplog: pytest.LogCaptureFixture, private_path: str
) -> None:
    scratch = tmp_path / "test_project_checkout" / ".tmp"
    web_state = tmp_path / "web" / "state.sqlite3"
    if private_path == "web_state":
        web_state = scratch / "firestorm-prototype-v6" / "state.sqlite3"
        protected = web_state
    elif private_path == "linked_artifacts":
        protected = scratch / "web-artifacts"
        protected.mkdir(parents=True)
        web_state.parent.mkdir()
        (web_state.parent / "artifacts").symlink_to(protected, target_is_directory=True)
    else:
        # A database file symlink does not move the web app's sibling artifacts directory.
        web_state.parent.mkdir()
        scratch.mkdir(parents=True)
        alias = scratch / "state.sqlite3"
        alias.symlink_to(web_state)
        web_state = alias
        protected = scratch / "artifacts"

    config = tmp_path / "dispatch.json"
    config.write_text(json.dumps({"instance_root": str(tmp_path / "instance"), "web_state": str(web_state)}))
    instance, configured_web_state, _ = _config(config)
    rig = Rig(tmp_path, web_state=configured_web_state)
    (scratch / "notes.md").write_text("scratch notes")
    owner = commands.create_agent(rig.web, mode="implementer", task="Read scratch notes.")["conversation_id"]
    service = rig.make(owner)
    service.instance_root = instance
    rig.tick(0, service)

    [launch] = rig.runners.launched
    assert launch["readable_paths"] == ()
    assert any(
        "Project scratch mount skipped" in message and str(protected.resolve()) in message
        for message in caplog.messages
    )


def _saved_chat(root: Path, head: str) -> Path:
    transcript = root / "activations" / head / "pi-session" / "2026_00000000-0000-4000-8000-000000000000.jsonl"
    transcript.parent.mkdir(parents=True)
    transcript.write_text('{"type":"session"}\n')
    return transcript


@pytest.fixture
def pi_snapshot():
    header = {
        "type": "session", "version": 3, "id": "local_pi-123", "cwd": "/local/efficacy",
        "timestamp": "2026-11-22T12:00:00.000Z", "parentSession": "/local/parent.jsonl",
    }
    rows = [header]

    def add(entry_id, kind, parent, **fields):
        rows.append({"id": entry_id, "type": kind, "parentId": parent, "timestamp": header["timestamp"], **fields})

    add("a", "message", None, message={"role": "user", "content": "Investigate efficacy.", "timestamp": 1})
    add("abandoned", "message", "a", message={"role": "assistant", "content": "Wrong branch.", "timestamp": 2})
    add("b", "message", "a", message={
        "role": "assistant", "timestamp": 3, "provider": "anthropic", "model": "claude-sonnet-4-6",
        "api": "anthropic-messages", "stopReason": "toolUse",
        "content": [
            {"type": "thinking", "thinking": "private reasoning"},
            {"type": "text", "text": "I’ll inspect the report."},
            {"type": "toolCall", "id": "call-1", "name": "read", "arguments": {"path": "efficacy.md"}},
        ],
    })
    add("c", "message", "b", message={
        "role": "toolResult", "timestamp": 4, "toolCallId": "call-1", "toolName": "read", "isError": False,
        "content": [{"type": "text", "text": "tool output"}],
    })
    add("d", "compaction", "c", summary="Earlier work: inspected efficacy.", firstKeptEntryId="d", tokensBefore=100)
    add("e", "message", "d", message={
        "role": "user", "timestamp": 5, "content": [{"type": "text", "text": "What’s next?"}],
    })
    return "\n".join(json.dumps(row, ensure_ascii=False) for row in rows) + "\n"


@pytest.mark.parametrize("imported", [False, True], ids=["fresh", "imported"])
def test_apex_head_does_not_consume_worker_capacity(tmp_path: Path, pi_snapshot: str, imported: bool) -> None:
    rig = Rig(tmp_path)
    storm = rig.service.job_id
    cfg = rig.web.storm_configuration(storm)
    rig.web.revise_storm_configuration(
        storm, expected_revision=cfg["revision"], options={**cfg["options"], "slots": 1}, note="One worker slot",
    )
    head = rig.start()
    rig.settle(head)
    for title in ("Occupy the slot", "Wait for the slot"):
        rig.ask(head, "spawn_task", title=title, brief="Read the project.", base="trunk")

    snapshots = []
    scheduler = Scheduler(
        policy_source=lambda: (1, "capacity(compute = 1)"),
        record=lambda state, waiting: snapshots.append((state, waiting)),
    )
    services = {storm: rig.service}
    rig.service.scheduler, rig.service.own_scheduler = scheduler, False
    rig.tick(1)
    [worker] = asyncio.run(scheduler.grant(services, NOW + timedelta(seconds=1)))
    assert worker["job"] == storm and worker["activation_id"]
    assert rig.service.free_slots() == []

    if imported:
        added = commands.import_pi_conversation(
            rig.web, project=DEFAULT_PROJECT["name"], session_jsonl=pi_snapshot, instance_root=tmp_path, apex=True,
        )
        apex = added["conversation_id"]
        rig.web.queue_session_message(apex, added["session_id"], "wake", "Continue.", [])
    else:
        apex = commands.create_agent(rig.web, mode="summit", task="Check capacity.")["conversation_id"]
    service = services[apex] = rig.make(apex)
    service.scheduler, service.own_scheduler = scheduler, False
    rig.tick(2, service)
    [admitted] = asyncio.run(scheduler.grant(services, NOW + timedelta(seconds=2)))
    assert admitted["job"] == apex and admitted["key"] == "head" and admitted["activation_id"]
    assert service.occupied_slots() == set()

    # Check both the immediate charge and the next tick's reconstruction from running cases.
    assert asyncio.run(scheduler.grant(services, NOW + timedelta(seconds=3))) == []
    assert snapshots[-1][0]["activity"]["active"] == 2  # The worker and the Apex head.
    for state, waiting in snapshots:
        assert (state["slots_used"], state["compute_used"]) == (1, 1)
        [queued] = waiting
        assert queued["job"] == storm and queued["held"] == "no free slot"


@pytest.mark.parametrize(("mode", "apex"), [("implementer", True), ("investigate", False), ("summit", True)])
def test_imported_pi_conversation_wakes_with_the_original_session(tmp_path, monkeypatch, pi_snapshot, mode, apex):
    rig = Rig(tmp_path)
    monkeypatch.setenv("FIRESTORM_STATE", str(rig.web.path))
    monkeypatch.setenv("FIRESTORM_INSTANCE_ROOT", str(tmp_path))
    runtime = app_module.Runtime()
    monkeypatch.setattr(app_module, "runtime", runtime, raising=False)
    import_route = next(
        route for route in watch_routes(lambda: runtime, None, None) if route.path == "/api/conversations/import"
    )
    send_route = Route("/api/sessions/{session_id}/messages", app_module.send_message, methods=["POST"])
    view_route = Route("/conversations/{conversation_id}", app_module.conversation_view)
    stream_route = WebSocketRoute("/ws/sessions/{session_id}", app_module.websocket)

    def pane_messages(page):
        assert page.status_code == 200, page.text
        data = page.text.split('<script id="initial-events" type="application/json">', 1)[1].split("</script>", 1)[0]
        return [
            {key: event[key] for key in ("seq", "session_id", "message")}
            for event in json.loads(data) if event["type"] == "message_end"
        ]

    routes = [import_route, send_route, view_route, stream_route]
    with closing(runtime.store.db), TestClient(Starlette(routes=routes)) as client:
        response = client.post("/api/conversations/import", json={
            "project": DEFAULT_PROJECT["name"], "session_jsonl": pi_snapshot, "title": "Efficacy follow-up",
            "mode": mode, "apex": apex,
        })
        assert response.status_code == 201, response.text
        imported = response.json()
        job, parked = imported["conversation_id"], imported["session_id"]
        assert imported["url"] == f"/conversations/{job}"
        conversation = rig.web.conversation(job)
        assert (conversation["title"], conversation["mode"]) == ("Efficacy follow-up", mode)
        assert commands.job_settings(rig.web, job).apex is apex
        expected_class = "implementer" if mode == "implementer" else "supervisor"
        assert rig.web.console_session(parked)["status"] == "hibernated"
        assert rig.web.console_session(parked)["session_class"] == expected_class
        assert rig.web.pi_session_identity(parked) == "local_pi-123"
        activation_root = tmp_path / "activations" / parked
        [saved] = list((activation_root / "pi-session").glob("*.jsonl"))
        header, _, entries = saved.read_text(encoding="utf-8").partition("\n")
        assert entries == pi_snapshot.partition("\n")[2]
        cwd = tmp_path / "watch" / job / "head" if mode == "implementer" else activation_root / "control-cwd"
        assert json.loads(header)["cwd"] == str(cwd.resolve())
        assert "parentSession" not in json.loads(header)
        rendered = client.get(imported["url"])
        assert rendered.status_code == 200
        assert "Earlier work: inspected efficacy." in rendered.text
        assert "Wrong branch." not in rendered.text
        imported_events = pane_messages(rendered)
        assert {event["session_id"] for event in imported_events} == {parked}
        messages = [event["message"] for event in imported_events]
        assert messages == [
            {"role": "user", "content": "Investigate efficacy."},
            {"role": "assistant", "content": "I’ll inspect the report."},
            {"role": "Compaction summary", "content": "Earlier work: inspected efficacy."},
            {"role": "user", "content": "What’s next?"},
        ]
        for ordinal in (0, 1, 3):
            row = rig.web.q.session_message(idempotency_key=f"{parked}:import:{ordinal}")
            assert row.status == "imported" and row.message == messages[ordinal]["content"]
        assert not rig.web.pending_session_messages(parked)
        assert not rig.web.q.director_chat_messages(job_id=job, limit=20).fetchall()

        service = rig.make(job)
        # Use the real launcher through command construction; fake only tmux
        # and the runner it would start. Keep would-be socket paths short.
        monkeypatch.chdir(tmp_path)
        manager = ActivationManager(instance_root=Path("."), runner_command=["runner"])
        launched = []

        def launch_tmux(*, activation_id, command, cwd, environment):
            launched.append((activation_id, command))
            return rig.runners.launch(activation_id=activation_id, start_idle="--start-idle" in command)

        monkeypatch.setattr(manager.tmux, "find", lambda _activation_id: None)
        monkeypatch.setattr(manager.tmux, "launch", launch_tmux)
        service.manager = manager
        initial = rig.tick(0, service, sweep=False)
        assert not initial.get("fault"), initial
        [head] = service.work.records.heads(job)
        assert (head.state, head.session_root) == ("hibernated", parked)
        assert not launched
        payload = {"idempotency_key": "continue", "message": "Carry on with the next step."}
        assert client.post(f"/api/sessions/{parked}/messages", json=payload).json() == {
            "status": "queued", "duplicate": False,
        }
        wake = rig.tick(1, service, sweep=False)
        assert launched, wake.get("admission_failed", wake)
        [(resumed, command)] = launched
        assert rig.web.console_session(resumed)["session_class"] == expected_class
        assert Path(command[command.index("--session-dir") + 1]).resolve() == saved.parent
        assert command[command.index("--resume-pi-session-id") + 1] == "local_pi-123"
        assert "--start-idle" in command and resumed not in rig.runners.prompts
        asyncio.run(runtime._deliver_pending_session_messages(resumed, rig.runners.messenger(resumed)))
        assert rig.runners.messages[resumed] == [("continue", payload["message"])]
        resumed_events = []
        for role, content in [("user", payload["message"]), ("assistant", "I'll carry on.")]:
            message = {"role": role, "content": content}
            event = rig.web.append(resumed, job, "message_end", {"message": message})
            resumed_events.append({"seq": event["seq"], "session_id": resumed, "message": message})
        page = client.get(imported["url"])
        assert f'data-session-id="{resumed}"' in page.text and 'id="composer"' in page.text
        assert pane_messages(page) == imported_events + resumed_events
        assert pane_messages(client.get(imported["url"], params={"session": parked})) == imported_events
        assert pane_messages(client.get(imported["url"], params={"session": resumed})) == resumed_events

        # The same sequence cursor used by the page continues on the resumed runner, not the import.
        delta = rig.web.append(
            resumed, job, "message_update", {"assistantMessageEvent": {"type": "text_delta", "delta": "Next"}}
        )
        with client.websocket_connect(f"/ws/sessions/{resumed}?after={resumed_events[-1]['seq']}") as stream:
            assert stream.receive_json()["seq"] == delta["seq"]


@pytest.mark.parametrize("malformed", [
    "", "not JSON", '{"type":"message","message":{"role":"user","content":"No header"}}',
    '{"type":"session","id":"header-only"}\n',
    '{"type":"session","id":"../escape"}\n{"type":"message","message":{"role":"user","content":"x"}}',
    '{"type":"session","id":"valid-id"}\n{"type":"message","message":{"role":"user","content":null}}',
])
def test_import_rejects_malformed_pi_jsonl_without_publishing(tmp_path, malformed):
    rig = Rig(tmp_path)
    runtime = SimpleNamespace(store=rig.web, driver_path=rig.dispatch_path)
    before = rig.web.jobs(include_conversations=True)
    routes = watch_routes(lambda: runtime, None, None)
    with TestClient(Starlette(routes=routes)) as client:
        response = client.post("/api/conversations/import", json={
            "project": DEFAULT_PROJECT["name"], "session_jsonl": malformed,
        })
    assert response.status_code == 400, response.text
    assert rig.web.jobs(include_conversations=True) == before
    assert not rig.web.conversations()
    assert not list(tmp_path.glob("activations/import-*"))


def test_pi_import_rolls_back_staged_artifacts_if_publication_fails(tmp_path, monkeypatch, pi_snapshot):
    rig = Rig(tmp_path)
    register_history = Store._record_imported_session
    attempted = []

    def reject_after_writing(tx, job_id, title, persona, activation_id, *args):
        register_history(tx, job_id, title, persona, activation_id, *args)
        attempted.append((job_id, activation_id))
        raise ValueError("cannot publish")

    monkeypatch.setattr(Store, "_record_imported_session", staticmethod(reject_after_writing))
    with pytest.raises(ValueError, match="cannot publish"):
        commands.import_pi_conversation(
            rig.web, project=DEFAULT_PROJECT["name"], session_jsonl=pi_snapshot, instance_root=tmp_path,
        )
    [(job, activation)] = attempted
    assert rig.web.job(job) is None
    assert rig.web.console_session(activation) is None
    assert rig.web.q.session_message(idempotency_key=f"{activation}:import:0") is None
    assert rig.dispatch.watches.q.dispatch_head(activation_id=activation) is None
    assert not (tmp_path / "activations" / activation).exists()


@pytest.mark.parametrize("legacy", [False, True])
def test_chat_does_not_hibernate_after_a_terminal_model_error(tmp_path, legacy):
    rig = Rig(tmp_path)
    job = commands.create_agent(rig.web, mode="implementer", task="Pair on the adapter.")["job_id"]
    service = rig.make(job)
    service.idle_hibernate_seconds = 15
    rig.tick(0, service)
    sid = rig.runners.launched[-1]["activation_id"]
    _saved_chat(tmp_path, sid)
    summary = rig.runners.summaries[sid]
    summary.update(phase="running", agent_phase="settled", is_streaming=False, last_sequence=3, model_error=True)
    if not legacy:
        summary.update(settled_sequence=3, settled_model_error_sequence=2)
    rig.tick(10, service, sweep=False)
    rig.tick(30, service, sweep=False)
    assert not rig.runners.stopped
    assert rig.web.console_session(sid)["status"] == "running"

    summary.update(last_sequence=5, model_error=False)
    if not legacy:
        summary.update(settled_sequence=5, settled_model_error_sequence=None)
    rig.tick(40, service, sweep=False)
    rig.tick(56, service, sweep=False)
    assert rig.runners.stopped == [sid]


@pytest.mark.parametrize("wake", ["owner", "during_stop", "trigger", "timer"])
def test_idle_chat_hibernates_and_resumes_without_an_extra_prompt(tmp_path, monkeypatch, wake):
    rig = Rig(tmp_path)
    job = commands.create_agent(rig.web, mode="implementer", task="Pair on the adapter.")["job_id"]
    service = rig.make(job)
    service.idle_hibernate_seconds = 15
    rig.tick(0, service)
    first = rig.runners.launched[-1]["activation_id"]
    transcript = _saved_chat(tmp_path, first)
    workspace = rig.runners.launched[-1]["cwd"]
    if wake == "timer":
        timer = rig.web.schedule_agent_wake(first, "follow-up", 1001, "Check the adapter.", now=NOW)
    local_edit = workspace / "unpublished"
    local_edit.write_text("keep this")
    summary = rig.runners.summaries[first]
    summary.update(phase="running", agent_phase="running", is_streaming=True)
    # A runner adopted from the previous release has only the journal sequence.
    sequence_field = "last_sequence" if wake == "trigger" else "settled_sequence"
    summary[sequence_field] = 1
    rig.tick(30, service, sweep=False)
    assert not rig.runners.stopped
    summary.update(agent_phase="settled", is_streaming=False)
    rig.tick(31, service, sweep=False)
    rig.tick(45, service, sweep=False)
    assert not rig.runners.stopped
    # A complete turn between two dispatcher ticks resets the continuous idle clock.
    summary[sequence_field] = 2
    rig.tick(46, service, sweep=False)
    rig.tick(60, service, sweep=False)
    assert not rig.runners.stopped
    rig.tick(61, service, sweep=False)
    assert rig.runners.stopped == [first]
    assert rig.web.console_session(first)["status"] == "hibernating"
    # Restart the dispatcher between the accepted stop and the observation of its exit receipt.
    service = rig.make(job)
    if wake != "during_stop":
        rig.tick(62, service, sweep=False)
        rig.tick(1000, service, sweep=False)
        assert rig.web.console_session(first)["status"] == "hibernated"
    assert rig.web.job(job)["state"] == "running"
    assert len(rig.runners.launched) == 1
    assert transcript.is_file() and local_edit.read_text() == "keep this"

    monkeypatch.setenv("FIRESTORM_STATE", str(tmp_path / "web.sqlite3"))
    monkeypatch.setenv("FIRESTORM_INSTANCE_ROOT", str(tmp_path))
    runtime = app_module.Runtime()
    monkeypatch.setattr(app_module, "runtime", runtime, raising=False)
    route = Route("/api/sessions/{session_id}/messages", app_module.send_message, methods=["POST"])
    payload = {"idempotency_key": "wake-1", "message": "Now finish the adapter."}
    try:
        with TestClient(Starlette(routes=[route])) as client:
            url = f"/api/sessions/{first}/messages"
            if wake in {"owner", "during_stop"}:
                assert client.post(url, json=payload).json() == {"status": "queued", "duplicate": False}
                assert (tmp_path / "dispatch.wake").exists()
            elif wake == "trigger":
                rig.web.submit_watch_trigger(job, source="console", reason="wake")
                service.own_scheduler = False  # Consume the trigger, but do not admit its replacement yet.
                rig.tick(1001, service, sweep=False)
                assert service.backlog and rig.web.conversation_wake_pending(job)
                assert len(rig.runners.launched) == 1
                service = rig.make(job)  # Lose the old scheduler's in-memory queue.
            assert rig.web.job(job)["state"] == "running"
            rig.tick(1002, service, sweep=False)
            assert len(rig.runners.launched) == 2
            assert not rig.web.conversation_wake_pending(job)
            fresh = rig.runners.launched[-1]
            resumed = fresh["activation_id"]
            assert fresh["worker_session_root"] == first
            assert fresh["worker_pi_session_id"] == transcript.stem.split("_")[-1]
            assert fresh["cwd"] == workspace and local_edit.exists()
            assert fresh["start_idle"] and resumed not in rig.runners.prompts
            asyncio.run(runtime._deliver_pending_session_messages(resumed, rig.runners.messenger(resumed)))
            if wake in {"owner", "during_stop"}:
                assert rig.runners.messages[resumed] == [("wake-1", payload["message"])]
                assert client.post(url, json=payload).json() == {"status": "accepted", "duplicate": True}
                assert client.post(url, json={**payload, "idempotency_key": "wake-2"}).json()["status"] == "queued"
                assert rig.web.q.session_message(idempotency_key="wake-2").session_id == resumed
            elif wake == "timer":
                key = f"agent-wake:{timer['wake_id']}"
                assert rig.tick(1003, service, sweep=False)["agent_wakes_fired"] == 1
                for _ in range(2):
                    asyncio.run(runtime._deliver_pending_session_messages(resumed, rig.runners.messenger(resumed)))
                assert rig.runners.messages == {resumed: [(key, "[Scheduled wake] Check the adapter.")]}
            else:
                assert not rig.runners.messages
    finally:
        runtime.store.db.close()


@pytest.mark.parametrize("prime", [False, True], ids=["conversation", "prime"])
def test_live_reload_relaunches_from_the_retained_workspace_and_transcript(tmp_path, monkeypatch, prime):
    rig = Rig(tmp_path, apex=prime)
    job = (
        "sv-netauth"
        if prime
        else commands.create_agent(
            rig.web,
            mode="implementer",
            task="Pair on the adapter.",
        )["job_id"]
    )
    initial_manifest = tmp_path / "actions-old.json"
    refreshed_manifest = tmp_path / "actions-new.json"
    service = rig.make(job)
    if prime:
        monkeypatch.setattr(service, "_actions_manifest", lambda *_args, **_kw: initial_manifest)
    rig.tick(0, service)
    [initial] = rig.runners.launched
    sid, workspace = initial["activation_id"], initial["cwd"]
    workspace.mkdir(parents=True, exist_ok=True)
    scratch = workspace / "uncommitted"
    scratch.write_text("keep this change")
    before_checkouts = list(rig.checkout.trees)
    transcript = _saved_chat(tmp_path, sid)
    pi_id = transcript.stem.split("_", 1)[1]
    before = json.dumps({"type": "session", "version": 3, "id": pi_id, "cwd": str(workspace)}) + "\n"
    before += (
        json.dumps(
            {
                "type": "message",
                "id": "earlier",
                "parentId": None,
                "message": {
                    "role": "user",
                    "content": "Retain this conversation.",
                    "timestamp": 1,
                },
            }
        )
        + "\n"
    )
    transcript.write_text(before)

    rig.settle(sid)
    choice = {"provider": "anthropic", "model": "claude-sonnet-4-6", "thinking": "low"}
    rig.runners.summaries[sid].update(
        phase="running",
        settled_sequence=1,
        pi_session_id=pi_id,
        chat_model=choice,
        compact_at_tokens=65_000,
    )
    monkeypatch.setenv("FIRESTORM_STATE", str(tmp_path / "web.sqlite3"))
    monkeypatch.setenv("FIRESTORM_INSTANCE_ROOT", str(tmp_path))
    runtime = app_module.Runtime()
    monkeypatch.setattr(
        runtime, "runner_client", lambda s: rig.runners.messenger(s) if s in rig.runners.summaries else None
    )
    monkeypatch.setattr(app_module, "runtime", runtime, raising=False)
    with closing(runtime.store.db):
        question = asyncio.run(
            runtime.question(
                job,
                "Scope?",
                "Should we include cleanup?",
                session_id=sid,
                details={
                    "decision_needed": "Choose the adapter scope",
                    "options": [
                        {"id": "include", "label": "Include", "consequence": "Clean up tests", "recommended": True},
                        {"id": "omit", "label": "Omit", "consequence": "Keep it focused"},
                    ],
                },
            )
        )
        assert "Reload requested" in asyncio.run(runtime.message(sid, "/reload", "reload-head", []))["feedback"]
        assert (tmp_path / "dispatch.wake").exists()
        rig.tick(1, service, sweep=False)
        assert rig.runners.stopped == [sid]
        assert rig.web.console_session(sid)["status"] == "hibernating"
        if not prime:
            queued = asyncio.run(runtime.message(sid, "Continue after the reload.", "queued-during-reload", []))
            assert queued["status"] == "queued"

        # Replace the dispatcher and bundle while the predecessor's exit receipt is unread.
        (tmp_path / "pi-resources.json").write_text(
            json.dumps(
                {
                    service.config.repo_key: {
                        "skills": ["docs/skill/SKILL.md"],
                        "prompt_templates": ["docs/check.md"],
                        "extensions": ["local.ts"],
                    }
                }
            )
        )
        service = rig.make(job)
        if prime:
            monkeypatch.setattr(service, "_actions_manifest", lambda *_args, **_kw: refreshed_manifest)
            # A disconnected predecessor still owns this transcript until its stop receipt arrives.
            exit_receipt = tmp_path / "driver" / sid / "exit.json"
            receipt = exit_receipt.read_text()
            exit_receipt.unlink()
            rig.tick(2, service, sweep=False)
            rig.tick(1000, service, sweep=False)
            assert rig.web.console_session(sid)["status"] == "hibernating"
            assert rig.web.session_reload_status(sid)["pending"]
            assert len(rig.runners.launched) == 1
            exit_receipt.write_text(receipt)
        result = rig.tick(1001 if prime else 2, service, sweep=False)
        assert not result.get("admission_failed"), [r["reason"] for r in result.get("admission_failed", [])]
        _, replacement = rig.runners.launched
        successor = replacement["activation_id"]
        assert replacement["campaign_id"] == job
        assert replacement["start_idle"] and successor not in rig.runners.prompts
        assert replacement["cwd"] == workspace and scratch.read_text() == "keep this change"
        assert rig.checkout.trees == before_checkouts
        assert replacement["worker_session_root"] == sid
        assert replacement["worker_pi_session_id"] == pi_id and transcript.read_text() == before
        assert {key: replacement["model_config"][key] for key in choice} == choice
        assert replacement["compact_at_tokens"] == 65_000
        assert [skill.entry for skill in replacement["head_resources"].skills] == [Path("docs/skill/SKILL.md")]
        assert replacement["head_resources"].prompt_templates == (Path("docs/check.md"),)
        assert replacement["head_resources"].extensions == (Path("local.ts"),)
        if prime:
            assert initial["actions_manifest"] == initial_manifest
            assert replacement["actions_manifest"] == refreshed_manifest
        else:
            assert rig.web.q.session_message(idempotency_key="queued-during-reload").session_id == successor
        assert rig.web.reload_history(successor) == [sid, successor]
        assert app_module._reload_status(job, sid)["successor_id"] == successor
        assert rig.web.consultation_for_session(successor)["id"] == question
        if prime:
            # A's reply arrives while its first replacement (B) is parking for another reload.
            rig.runners.summaries[successor].update(
                settled_sequence=1,
                pi_session_id=pi_id,
                chat_model=choice,
                compact_at_tokens=65_000,
            )
            asyncio.run(runtime.message(successor, "/reload", "reload-again", []))
            rig.tick(1002, service, sweep=False)
            assert rig.web.console_session(successor)["status"] == "hibernating"
        asyncio.run(runtime.reply(job, "Keep the change focused", "answer-reload", consultation_id=question))
        runtime.store.settle_owner_waits()
        if prime:
            reply = runtime.store.q.reply(idempotency_key="answer-reload")
            assert reply.status == "queued" and reply.delivery_session_id is None
            assert runtime.store.claim_consultation_reply(successor, "answer-reload") is None
            rig.tick(1003, service, sweep=False)
            final = rig.runners.launched[-1]["activation_id"]
            assert final != successor
            assert set(rig.web.reload_history(final)) == {sid, successor, final}
            successor = final
        assert runtime.store.claim_consultation_reply(successor, "answer-reload")["session_id"] == sid


@pytest.mark.parametrize("reason", ["streaming", "compacting", "mid_turn", "paused", "hibernated", "archived"])
def test_reload_refuses_unavailable_or_busy_runner(tmp_path, monkeypatch, reason):
    rig = Rig(tmp_path)
    sid = rig.start()
    rig.settle(sid)
    job = "sv-netauth"
    summary = rig.runners.summaries[sid]
    summary.update(phase="running", settled_sequence=1)
    expected = "idle"
    if reason == "streaming":
        summary["is_streaming"] = True
    elif reason == "compacting":
        summary["compacting"] = True
    elif reason == "mid_turn":
        summary["pending_messages"] = True
    elif reason == "paused":
        storms.pause(rig.web, job)
        expected = "Play the storm"
    else:
        rig.web.set_session_status(sid, reason)
        expected = "live session"
    monkeypatch.setenv("FIRESTORM_STATE", str(tmp_path / "web.sqlite3"))
    monkeypatch.setenv("FIRESTORM_INSTANCE_ROOT", str(tmp_path))
    runtime = app_module.Runtime()
    monkeypatch.setattr(runtime, "runner_client", rig.runners.messenger)
    with closing(runtime.store.db), pytest.raises(ValueError, match=expected):
        asyncio.run(runtime.message(sid, "/reload", "reload-head", []))
    assert rig.web.q.session_reload(session_id=sid) is None
    assert not rig.runners.stopped


def test_chat_model_switch_survives_hibernation_with_the_same_dispatcher(tmp_path):
    rig = Rig(tmp_path)
    original = {"provider": "openai", "model": "gpt-6.2-sol", "thinking": "high"}
    switched = {"provider": "anthropic", "model": "claude-sonnet-4-6", "thinking": "low"}
    job = commands.create_agent(rig.web, mode="implementer", task="Pair on the adapter.", chat_model=original)["job_id"]
    service = rig.make(job)
    service.idle_hibernate_seconds = 0
    rig.tick(0, service)
    [launch] = rig.runners.launched
    first = launch["activation_id"]
    transcript = _saved_chat(tmp_path, first)
    assert {key: launch["model_config"][key] for key in original} == original

    # Replay the actual compact host receipt, then park and wake with the same dispatcher.
    host = RunnerHost(
        activation_id=first, cwd=tmp_path, session_dir=transcript.parent,
        journal_path=transcript.parent.parent / "lifecycle.jsonl",
        control_socket=tmp_path / "control.sock", events_socket=tmp_path / "events.sock",
    )
    asyncio.run(host._on_pi_event({"type": "chat_model_changed", "chat_model": switched, "context_window": 200_000}))
    [receipt] = host.journal.read_after(rig.web.console_session(first)["runner_cursor"])
    rig.web.append_runner_event(first, receipt)
    rig.runners.summaries[first]["phase"] = "running"
    rig.settle(first)
    rig.tick(1, service, sweep=False)
    assert rig.web.console_session(first)["status"] == "hibernating"
    rig.tick(2, service, sweep=False)
    assert rig.web.console_session(first)["status"] == "hibernated"

    rig.web.queue_session_message(job, first, "wake-after-model-switch", "Continue with the adapter.", [])
    rig.tick(3, service, sweep=False)
    _, resumed = rig.runners.launched
    assert resumed["worker_session_root"] == first
    assert resumed["worker_pi_session_id"] == transcript.stem.split("_")[-1]
    assert {key: resumed["model_config"][key] for key in switched} == switched


@pytest.mark.parametrize(
    "scenario", ["wake", "changed_tip", "failed_launch", "lost_before_input", "lost_after_input", "lost_changed_tip"]
)
def test_switched_chat_hibernates_and_wakes_only_on_its_retained_checkout(tmp_path, monkeypatch, scenario):
    rig = Rig(tmp_path)
    job = commands.create_agent(rig.web, mode="implementer", task="Pair on the adapter.")["job_id"]
    service = rig.make(job)
    service.idle_hibernate_seconds = 0
    remote = tmp_path / "remote"
    remote.mkdir()
    lose_replacement = scenario.startswith("lost_")

    def git(path, *args):
        return subprocess.check_output(["git", "-C", str(path), *args], text=True).strip()

    def commit(path, text):
        git(path, "-c", "user.name=Test", "-c", "user.email=test@example.com", "commit", "-qm", text)

    git(remote, "init", "-qb", "trunk")
    (remote / "adapter").write_text("base\n")
    git(remote, "add", "adapter")
    commit(remote, "base")
    service.checkout_for = lambda _config, root: ReviewCheckout(root, str(remote))
    rig.tick(0, service)
    launch = rig.runners.launched[-1]
    sid, head = launch["activation_id"], launch["cwd"]
    transcript = _saved_chat(tmp_path, sid)
    transcript_bytes = transcript.read_bytes()
    original = git(head, "branch", "--show-current")
    branch = "arrdem/local-integration"
    git(head, "switch", "-c", branch)
    (head / "adapter").write_text("unpublished commit\n")
    git(head, "add", "adapter")
    commit(head, "local integration")
    tip = git(head, "rev-parse", "HEAD")
    (head / "adapter").write_text("staged\n")
    git(head, "add", "adapter")
    (head / "adapter").write_text("staged\nunstaged\n")
    (head / "scratch").write_text("untracked\n")

    forge, project = rig.web.job_repository(job)
    repo = f"{forge}/{project}"
    another = commands.create_agent(rig.web, mode="implementer", task="Own the integration PR.")["job_id"]
    pr = pull(207, head_ref=branch, head_sha=tip, head_repo=project, base_repo=project)
    rig.web.register_pr_ownership(repo, pr, another)
    owner = rig.web.q.pr_owner(repo=repo, pr_number=pr.number)
    assert not rig.web.q.owned_pr_branches(owner_job_id=job, repo=repo).fetchall()

    refs = git(head, "for-each-ref")
    status = git(head, "status", "--porcelain=v1")
    index = git(head, "ls-files", "--stage")
    if lose_replacement:
        monkeypatch.setenv("FIRESTORM_STATE", str(tmp_path / "web.sqlite3"))
        monkeypatch.setenv("FIRESTORM_INSTANCE_ROOT", str(tmp_path))
        runtime = app_module.Runtime()
        with closing(runtime.store.db):
            question = asyncio.run(
                runtime.question(
                    job,
                    "Adapter scope",
                    "Should this include test cleanup?",
                    session_id=sid,
                    details={
                        "decision_needed": "Choose the adapter scope.",
                        "understanding": "The adapter works without cleanup.",
                        "unresolved_reason": "Cleanup changes the scope.",
                        "options": [
                            {"id": "include", "label": "Include", "consequence": "Clean up tests.", "recommended": True},
                            {"id": "omit", "label": "Omit", "consequence": "Keep the change focused."},
                        ],
                    },
                )
            )
    rig.runners.summaries[sid]["phase"] = "running"
    rig.settle(sid)
    rig.tick(1, service, sweep=False)
    assert rig.web.console_session(sid)["status"] == "hibernating"
    parked = json.loads(rig.web.q.conversation_hibernation(session_id=sid).checkout)
    assert (parked["path"], parked["branch"], parked["sha"]) == (str(head), branch, tip)

    service = rig.make(job)  # Lose the dispatcher before it consumes the exit receipt.
    service.checkout_for = lambda _config, root: ReviewCheckout(root, str(remote))
    rig.tick(2, service, sweep=False)
    assert rig.web.console_session(sid)["status"] == "hibernated"
    assert git(head, "for-each-ref") == refs
    if not lose_replacement:
        remote.rename(tmp_path / "offline")  # Wake must not fetch even the trusted branch.

    def change_tip():
        git(head, "update-ref", f"refs/heads/{branch}", "HEAD^", tip)
        return git(head, "for-each-ref"), git(head, "status", "--porcelain=v1")

    if scenario == "changed_tip":
        refs, status = change_tip()
    if lose_replacement:
        key, message = "owner-answer", "Keep the change focused."
        rig.web.answer_consultation_durable(
            job_id=job, consultation_id=question, expected_revision=1, key=key, message=message
        )
    else:
        rig.web.submit_watch_trigger(job, source="console", reason="wake")
    def runner_journal(attempt):
        return EventJournal(tmp_path / "activations" / attempt / "events.jsonl", attempt)

    ready = {"type": "runner_ready", "start_idle": True, "pi": {"isStreaming": False}}
    if scenario == "failed_launch":
        async def fail_after_ready(client):
            assert client.activation_id != sid
            runner_journal(client.activation_id).append(ready, durable=True)
            raise RuntimeError("driver failed during the wake handshake")

        with monkeypatch.context() as patch:
            patch.setattr(Runners.Client, "summary", fail_after_ready)
            rig.tick(3, service, sweep=False)
        failed = rig.runners.launched[-1]["activation_id"]
        assert rig.web.console_session(failed)["status"] == "archived"
        service = rig.make(job)
        service.checkout_for = lambda _config, root: ReviewCheckout(root, str(remote))
        result = rig.tick(4, service, sweep=False)
    elif lose_replacement:
        wake_launch = rig.runners.launch

        def launch_and_journal_ready(**kwargs):
            runner = wake_launch(**kwargs)
            assert kwargs["start_idle"]
            runner_journal(kwargs["activation_id"]).append(ready, durable=True)
            return runner

        with monkeypatch.context() as patch:
            patch.setattr(rig.runners, "launch", launch_and_journal_ready)
            rig.tick(3, service, sweep=False)
        [replacement] = rig.web.active_conversation_sessions(job)
        assert replacement != sid
        reply = rig.web.q.reply(idempotency_key=key)
        assert (reply.delivery_session_id, reply.status) == (replacement, "queued")
        assert not rig.web.conversation_wake_pending(job)
        assert not rig.runners.messages
        if scenario == "lost_after_input":
            # This is written before sending input to Pi. Without an RPC result the
            # dispatcher cannot assume it had no effect, even with the same checkout.
            runner_journal(replacement).append(
                {"type": "owner_message", "command_id": "other-input", "message": "Continue."}, durable=True
            )
        del rig.runners.summaries[replacement]
        service.own_scheduler = False
        rig.tick(120, service, sweep=False)
        assert rig.web.console_session(replacement)["status"] == "archived"
        assert service.work.records.head(replacement).state == "lost"
        assert rig.web.conversation_wake_pending(job)
        service = rig.make(job)
        service.checkout_for = lambda _config, root: ReviewCheckout(root, str(remote))
        if scenario == "lost_changed_tip":
            refs, status = change_tip()
        result = rig.tick(121, service, sweep=False)
        if scenario == "lost_before_input":
            failures = [item["reason"] for item in result.get("admission_failed", [])]
            assert not failures
            [resumed] = rig.web.active_conversation_sessions(job)
            assert resumed not in {sid, replacement}
            assert not rig.web.conversation_wake_pending(job)
            assert set(rig.runners.prompts) == {sid}
            runtime = app_module.Runtime()
            with closing(runtime.store.db):
                for _ in range(2):
                    asyncio.run(runtime._deliver_pending_replies(resumed, rig.runners.messenger(resumed)))
            assert rig.runners.messages == {resumed: [(key, message)]}
            reply = rig.web.q.reply(idempotency_key=key)
            assert (reply.delivery_session_id, reply.status) == (resumed, "accepted")
    else:
        result = rig.tick(3, service, sweep=False)
    if scenario in {"changed_tip", "lost_after_input", "lost_changed_tip"}:
        assert len(rig.runners.launched) == (2 if lose_replacement else 1)
        assert not rig.web.active_conversation_sessions(job)
        assert rig.web.console_session(sid)["status"] == "hibernated"
        assert rig.web.conversation_wake_pending(job)
        reason = "not on a recorded branch" if scenario == "lost_after_input" else "local commit changed"
        assert any(reason in item["reason"] for item in result["admission_failed"])
    else:
        assert len(rig.runners.launched) == (3 if scenario in {"failed_launch", "lost_before_input"} else 2)
        fresh = rig.runners.launched[-1]
        assert fresh["start_idle"] and fresh["cwd"] == head
        assert fresh["worker_session_root"] == sid
        assert fresh["worker_pi_session_id"] == transcript.stem.split("_")[-1]
        assert git(head, "rev-parse", "HEAD") == tip
    assert git(head, "branch", "--show-current") == branch
    assert git(head, "for-each-ref") == refs
    assert git(head, "status", "--porcelain=v1") == status
    assert git(head, "ls-files", "--stage") == index
    assert (head / "adapter").read_text() == "staged\nunstaged\n"
    assert (head / "scratch").read_text() == "untracked\n"
    assert transcript.read_bytes() == transcript_bytes
    assert [row.branch for row in service.work.records.branches(job)] == [original]
    assert not rig.web.q.owned_pr_branches(owner_job_id=job, repo=repo).fetchall()
    assert rig.web.q.pr_owner(repo=repo, pr_number=pr.number) == owner


def test_failed_wake_hands_queued_messages_to_the_next_runner(tmp_path, monkeypatch):
    rig = Rig(tmp_path)
    job = commands.create_agent(rig.web, mode="implementer", task="Pair on the adapter.")["job_id"]
    service = rig.make(job)
    service.idle_hibernate_seconds = 0
    rig.tick(0, service)
    first = rig.runners.launched[-1]["activation_id"]
    _saved_chat(tmp_path, first)
    rig.runners.summaries[first].update(phase="running", agent_phase="settled", is_streaming=False, settled_sequence=1)
    rig.tick(1, service, sweep=False)
    rig.tick(2, service, sweep=False)
    assert rig.web.console_session(first)["status"] == "hibernated"

    monkeypatch.setenv("FIRESTORM_STATE", str(tmp_path / "web.sqlite3"))
    runtime = app_module.Runtime()
    summary = Runners.Client.summary
    failed = []

    async def fail_first_wake(client):
        launch = rig.runners.launched[-1]
        attempt = client.activation_id
        if not failed and launch["activation_id"] == attempt and launch.get("start_idle"):
            failed.append(attempt)
            rig.runners.summaries[attempt]["phase"] = "starting"
            assert await runtime.message(first, "sent during startup", "during-start", []) == {
                "status": "queued", "duplicate": False,
            }
            assert rig.web.q.session_message(idempotency_key="during-start").session_id == attempt
            # Even with a connected replacement, web may not claim messages before the handshake.
            await runtime._deliver_pending_session_messages(attempt, client)
            assert not rig.runners.messages
            raise RuntimeError("runner failed before it was ready")
        return await summary(client)

    monkeypatch.setattr(Runners.Client, "summary", fail_first_wake)
    try:
        asyncio.run(runtime.message(first, "wake now", "first-wake", []))
        rig.tick(3, service, sweep=False)
        [failed_id] = failed
        assert rig.web.console_session(failed_id)["status"] == "archived"
        assert rig.web.q.session_message(idempotency_key="during-start").status == "queued"
        service = rig.make(job)
        rig.tick(4, service, sweep=False)
        fresh = rig.runners.launched[-1]["activation_id"]
        assert fresh != failed_id and rig.runners.launched[-1]["start_idle"] and fresh not in rig.runners.prompts
        for _ in range(2):
            asyncio.run(runtime._deliver_pending_session_messages(fresh, rig.runners.messenger(fresh)))
        assert rig.runners.messages == {fresh: [("first-wake", "wake now"), ("during-start", "sent during startup")]}
        assert asyncio.run(runtime.message(first, "sent during startup", "during-start", [])) == {
            "status": "accepted", "duplicate": True,
        }
    finally:
        runtime.store.db.close()


def _park_chat(rig, tmp_path, job):
    service = rig.make(job)
    service.idle_hibernate_seconds = 0
    rig.tick(0, service)
    first = rig.runners.launched[-1]["activation_id"]
    _saved_chat(tmp_path, first)
    rig.runners.summaries[first].update(phase="running", agent_phase="settled", is_streaming=False, settled_sequence=1)
    rig.tick(1, service, sweep=False)
    rig.tick(2, service, sweep=False)
    assert rig.web.console_session(first)["status"] == "hibernated"
    return service, first


def test_a_wake_runner_is_registered_even_if_the_dispatcher_dies_during_spawn(tmp_path, monkeypatch):
    class DispatcherExited(BaseException):
        pass

    rig = Rig(tmp_path)
    job = commands.create_agent(rig.web, mode="implementer", task="Pair on the adapter.")["job_id"]
    service, first = _park_chat(rig, tmp_path, job)
    monkeypatch.setenv("FIRESTORM_STATE", str(tmp_path / "web.sqlite3"))
    runtime = app_module.Runtime()
    launch = rig.runners.launch

    def spawn_then_exit(**kwargs):
        launch(**kwargs)
        raise DispatcherExited

    try:
        asyncio.run(runtime.message(first, "Finish the adapter", "wake", []))
        with monkeypatch.context() as patch:
            patch.setattr(rig.runners, "launch", spawn_then_exit)
            with pytest.raises(DispatcherExited):
                rig.tick(3, service, sweep=False)
        resumed = rig.runners.launched[-1]["activation_id"]
        assert resumed != first and rig.web.console_session(resumed)["status"] == "running"
        assert resumed not in rig.runners.prompts
        service = rig.make(job)
        rig.tick(100, service, sweep=False)
        assert len(rig.runners.launched) == 2 and rig.runners.launched[-1]["start_idle"]
        assert resumed not in rig.runners.prompts
        for _ in range(2):
            asyncio.run(runtime._deliver_pending_session_messages(resumed, rig.runners.messenger(resumed)))
        assert rig.runners.messages == {resumed: [("wake", "Finish the adapter")]}
    finally:
        runtime.store.db.close()


@pytest.mark.parametrize("input_kind", ["message", "reopen_prompt"])
def test_parked_chat_cannot_promote_until_accepted_input_is_delivered(tmp_path, monkeypatch, input_kind):
    rig = Rig(tmp_path)
    job = commands.create_agent(rig.web, mode="implementer", task="Pair on the adapter.")["job_id"]
    service, parked = _park_chat(rig, tmp_path, job)
    monkeypatch.setenv("FIRESTORM_STATE", str(tmp_path / "web.sqlite3"))
    runtime = app_module.Runtime()
    message = "Check the adapter before starting the storm."
    try:
        if input_kind == "message":
            assert asyncio.run(runtime.message(parked, message, "follow-up", [])) == {
                "status": "queued", "duplicate": False,
            }
        else:
            rig.web.reopen_conversation(job, prompt=message)

        assert len(rig.runners.launched) == 1  # Accepted, but no replacement runner yet.
        with pytest.raises(ValueError, match="wait for pending input"):
            rig.web.promote_conversation(job)
        assert rig.web.conversation(job) is not None and rig.web.storm_configuration(job) is None
        if input_kind == "message":
            queued = rig.web.q.session_message(idempotency_key="follow-up")
            assert queued.session_id == parked and queued.status == "queued"

        rig.tick(3, service, sweep=False)
        resumed = rig.runners.launched[-1]["activation_id"]
        assert resumed != parked and rig.runners.launched[-1]["start_idle"]
        for _ in range(2):
            asyncio.run(runtime._deliver_pending_session_messages(resumed, rig.runners.messenger(resumed)))
        [(key, delivered)] = rig.runners.messages[resumed]
        assert delivered == message and rig.web.q.session_message(idempotency_key=key).status == "accepted"
        assert rig.web.promote_conversation(job)["job_id"] == job
        assert rig.web.conversation(job) is None and rig.web.storm_configuration(job) is not None
    finally:
        runtime.store.db.close()


@pytest.mark.parametrize("commit_promotion", ["before_send", "before_enqueue"])
def test_parked_chat_send_losing_promotion_returns_conflict(tmp_path, monkeypatch, commit_promotion):
    rig = Rig(tmp_path)
    job = commands.create_agent(rig.web, mode="implementer", task="Pair on the adapter.")["job_id"]
    _, parked = _park_chat(rig, tmp_path, job)
    monkeypatch.setenv("FIRESTORM_STATE", str(tmp_path / "web.sqlite3"))
    runtime = app_module.Runtime()
    monkeypatch.setattr(app_module, "runtime", runtime, raising=False)
    route = Route("/api/sessions/{session_id}/messages", app_module.send_message, methods=["POST"])
    events_before = rig.web.events(parked)
    try:
        if commit_promotion == "before_send":
            rig.web.promote_conversation(job)
        else:
            save_uploads = runtime._save_uploads

            def promote_while_preparing_message(*args, **kwargs):
                # Another connection commits promotion before this request can enqueue.
                rig.web.promote_conversation(job)
                return save_uploads(*args, **kwargs)

            monkeypatch.setattr(runtime, "_save_uploads", promote_while_preparing_message)
        with TestClient(Starlette(routes=[route])) as client:
            response = client.post(f"/api/sessions/{parked}/messages", json={
                "idempotency_key": "lost-race", "message": "Do not silently drop this.",
            })
        assert response.status_code == 409 and response.json()["error"]
        assert rig.web.conversation(job) is None and rig.web.storm_configuration(job) is not None
        assert rig.web.console_session(parked)["status"] == "hibernated"
        assert rig.web.q.session_message(idempotency_key="lost-race") is None
        assert rig.web.events(parked) == events_before and not rig.runners.messages
    finally:
        runtime.store.db.close()


@pytest.mark.parametrize("legacy_binding", [False, True])
def test_live_promotion_preserves_wake_delivery_and_writable_checkout(tmp_path: Path, legacy_binding: bool):
    rig = Rig(tmp_path)
    goal = "Drive the adapter work."
    job = commands.create_agent(rig.web, mode="implementer", task=goal)["job_id"]
    remote = tmp_path / "remote"
    remote.mkdir()

    def git(*args, cwd=remote):
        return subprocess.check_output(["git", "-C", str(cwd), *args], text=True).strip()

    def commit(content):
        (remote / "tracked.txt").write_text(content)
        git("add", ".")
        git("-c", "user.name=Test", "-c", "user.email=test@example.com", "commit", "-qm", content)
        return git("rev-parse", "HEAD")

    git("init", "-qb", "trunk")
    old = commit("before")

    def service_from_disk():
        service = rig.make(job)
        service.checkout_for = lambda _config, root: ReviewCheckout(root, str(remote))
        return service

    chat = service_from_disk()
    rig.tick(0, chat)
    [launch] = rig.runners.launched
    head, writable = launch["activation_id"], launch["cwd"]
    assert launch["role"] != "supervisor"
    branch = git("branch", "--show-current", cwd=writable)
    assert branch and git("rev-parse", "HEAD", cwd=writable) == old
    (writable / "tracked.txt").write_text("local edits")
    (writable / "local.txt").write_text("untracked work")
    commit("trusted ref advanced")
    rig.settle(head)
    if legacy_binding:
        del rig.runners.summaries[head]["read_only_head"]
    chat.work.records.event(job, "Continue from the retained head.", NOW + timedelta(seconds=1))
    rig.web.promote_conversation(job)  # Keep the goal and live activation unchanged.
    storm = service_from_disk()
    rig.tick(10, storm)
    assert storm.config.goal == goal and storm.conversation is None
    assert rig.runners.launched == [launch]
    assert "Continue from the retained head." in rig.told(head)
    assert git("branch", "--show-current", cwd=writable) == branch
    assert git("rev-parse", "HEAD", cwd=writable) == old
    assert (writable / "tracked.txt").read_text() == "local edits"
    assert (writable / "local.txt").read_text() == "untracked work"
    assert not (storm.work.storm_root / "head").exists()
    assert not (tmp_path / "driver" / head / CHECKOUT_PIN).exists()


@pytest.mark.parametrize("parking_status", ["hibernated", "hibernating"])
def test_promoting_a_parked_chat_preserves_edits_through_a_pr_follow_up(tmp_path, parking_status):
    rig = Rig(tmp_path)
    goal = "Drive the adapter work."
    job = commands.create_agent(rig.web, mode="implementer", task=goal)["job_id"]
    remote = tmp_path / "remote"
    remote.mkdir()

    def git(*args, cwd=remote):
        return subprocess.check_output(["git", "-C", str(cwd), *args], text=True).strip()

    git("init", "-qb", "trunk")
    (remote / "tracked.txt").write_text("trusted base\n")
    git("add", "tracked.txt")
    git("-c", "user.name=Test", "-c", "user.email=test@example.com", "commit", "-qm", "trusted base")
    trusted = git("rev-parse", "HEAD")

    def service_from_disk():
        service = rig.make(job)
        service.checkout_for = lambda _config, root: ReviewCheckout(root, str(remote))
        return service

    service = service_from_disk()
    service.idle_hibernate_seconds = 0
    rig.tick(0, service)
    chat = rig.runners.launched[-1]
    parked, worktree = chat["activation_id"], chat["cwd"]
    _saved_chat(tmp_path, parked)
    branch = git("branch", "--show-current", cwd=worktree)
    assert branch == f"arrdem/{job}-work"
    (worktree / "tracked.txt").write_text("published change\n")
    git("add", "tracked.txt", cwd=worktree)
    git("-c", "user.name=Test", "-c", "user.email=test@example.com", "commit", "-qm", "published", cwd=worktree)
    published = git("rev-parse", "HEAD", cwd=worktree)
    number = 1401
    git("push", "origin", f"HEAD:refs/heads/{branch}", f"HEAD:refs/pull/{number}/head", cwd=worktree)
    rig.forgejo.branches.update({"trunk": trusted, branch: published})
    rig.forgejo.pulls[number] = pull(
        number, head_ref=branch, head_sha=published, base_sha=trusted,
        head_repo=service.config.repo, base_repo=service.config.repo,
    )
    rig.ask(parked, "register_pr", pr=number)
    rig.tick(0.5, service)
    assert rig.web.q.pr_owner(repo=service.config.repo_key, pr_number=number).owner_job_id == job
    (worktree / "tracked.txt").write_text("staged edit\n")
    git("add", "tracked.txt", cwd=worktree)
    (worktree / "tracked.txt").write_text("unstaged edit\n")
    (worktree / "new.py").write_text("# untracked source\n")
    rig.runners.summaries[parked].update(phase="running", agent_phase="settled", is_streaming=False, settled_sequence=1)
    rig.tick(1, service, sweep=False)
    if parking_status == "hibernated":
        rig.tick(2, service, sweep=False)
    assert rig.web.console_session(parked)["status"] == parking_status

    rig.web.promote_conversation(job)
    assert rig.web.conversation(job) is None
    service = service_from_disk()
    rig.tick(3, service)
    _, launched = rig.runners.launched
    head = launched["activation_id"]
    assert launched["role"] == "supervisor" and rig.web.console_session(head)["status"] == "running"
    assert goal in rig.runners.prompts[head] and "Your goal, as it stands now" in rig.runners.prompts[head]
    assert rig.web.console_session(parked)["status"] == "hibernated"

    def assert_edits_survive(storm_checkout):
        assert git("branch", "--show-current", cwd=worktree) == branch
        assert git("show", ":tracked.txt", cwd=worktree) == "staged edit"
        assert (worktree / "tracked.txt").read_text() == "unstaged edit\n"
        assert (worktree / "new.py").read_text() == "# untracked source\n"
        assert storm_checkout != worktree
        assert git("rev-parse", "HEAD", cwd=storm_checkout) == trusted
        assert git("status", "--porcelain", cwd=storm_checkout) == ""

    assert_edits_survive(launched["cwd"])
    # A fresh dispatcher can also retire and replace the supervisor without cleaning the chat's checkout.
    rig.runners.summaries.pop(head)
    rig.tick(100, service_from_disk())
    replacement = rig.runners.launched[-1]
    assert replacement["activation_id"] != head and replacement["role"] == "supervisor"
    assert_edits_survive(replacement["cwd"])

    rig.ask(
        replacement["activation_id"],
        "spawn_task",
        title="Address review",
        brief="Follow up on the chat's PR.",
        base="trunk",
        pr=number,
    )
    follow_up = rig.tick(101, service_from_disk())
    worker = rig.runners.launched[-1]
    assert worker["role"] == "mender", follow_up
    assert git("rev-parse", "HEAD", cwd=worker["cwd"]) == published
    assert_edits_survive(replacement["cwd"])
    # The worker can use the published branch name without competing with the parked checkout.
    git("switch", "-c", branch, cwd=worker["cwd"])
    assert git("rev-parse", "HEAD", cwd=worktree) == published


def test_promoting_a_taken_over_storm_keeps_its_saved_task_work(tmp_path):
    rig = Rig(tmp_path)
    job = rig.service.job_id
    remote = tmp_path / "remote"
    remote.mkdir()

    def git(*args, cwd=remote):
        return subprocess.check_output(["git", "-C", str(cwd), *args], text=True).strip()

    git("init", "-qb", "trunk")
    (remote / "tracked.txt").write_text("trusted base\n")
    git("add", "tracked.txt")
    git("-c", "user.name=Test", "-c", "user.email=test@example.com", "commit", "-qm", "trusted base")
    rig.forgejo.branches["trunk"] = git("rev-parse", "HEAD")

    def service_from_disk():
        service = rig.make(job)
        service.checkout_for = lambda _config, root: ReviewCheckout(root, str(remote))
        return service

    service = service_from_disk()
    rig.tick(0, service)
    head = rig.runners.launched[-1]["activation_id"]
    rig.ask(head, "spawn_task", title="First task", brief="Work on the adapter.", base="trunk")
    rig.tick(1, service)
    worker = rig.runners.launched[-1]
    assert worker["role"] == "mender"
    slot = worker["cwd"]
    (slot / "tracked.txt").write_text("unpublished edit\n")
    (slot / "new.py").write_text("# unpublished source\n")
    ref = service.work.tasks.wip_ref(1)

    storms.stop(rig.web, job)
    rig.tick(2, service)
    rig.tick(3, service)
    assert not slot.exists()
    old_repo = tmp_path / "watch" / job / "repo.git"
    saved = git("rev-parse", "--verify", ref, cwd=old_repo)
    assert git("show", f"{saved}:tracked.txt", cwd=old_repo) == "unpublished edit"

    commands.demote_storm(rig.web, job)
    service = service_from_disk()
    service.idle_hibernate_seconds = 0
    takeover = rig.tick(4, service)
    chat = rig.runners.launched[-1]
    sid = chat["activation_id"]
    assert takeover["sweep"]["dispatched"] == [sid]
    assert rig.web.console_session(sid)["session_class"] == "implementer"
    _saved_chat(tmp_path, service.work.session_root_of(sid) or sid)
    rig.runners.summaries[sid].update(phase="running", agent_phase="settled", is_streaming=False, settled_sequence=1)
    rig.tick(5, service, sweep=False)
    rig.tick(6, service, sweep=False)
    assert rig.web.console_session(sid)["status"] == "hibernated"

    rig.web.promote_conversation(job)
    service = service_from_disk()
    rig.tick(7, service)
    head = rig.runners.launched[-1]
    assert head["role"] == "supervisor"
    rig.ask(head["activation_id"], "spawn_task", title="Recover edits", brief=f"Recover {ref}.", base="trunk")
    rig.tick(8, service_from_disk())
    recovery = rig.runners.launched[-1]
    assert recovery["role"] == "mender"
    assert f"Firestorm saved unpublished work at {ref} ({saved})" in rig.runners.prompts[recovery["activation_id"]]
    assert git("rev-parse", "--verify", ref, cwd=recovery["cwd"]) == saved
    git("cherry-pick", "--no-commit", saved, cwd=recovery["cwd"])
    assert (recovery["cwd"] / "tracked.txt").read_text() == "unpublished edit\n"
    assert (recovery["cwd"] / "new.py").read_text() == "# unpublished source\n"


@pytest.mark.parametrize("retirement", ["lost", "closed_again"])
def test_reopen_prompt_is_delivered_once_even_across_restarts(tmp_path, monkeypatch, retirement):
    rig = Rig(tmp_path)
    job = commands.create_agent(rig.web, mode="implementer", task="Pair on the adapter.")["job_id"]
    service = rig.make(job)
    rig.tick(0, service)
    first = rig.runners.launched[-1]["activation_id"]
    _saved_chat(tmp_path, first)
    rig.settle(first)
    rig.web.close_conversation(job)
    rig.tick(1, service, sweep=False)
    assert rig.web.console_session(first)["status"] == "archived"

    opening = "Publish the release now."
    launch = rig.web.conversation_configuration(job)
    rig.web.reopen_conversation(job, prompt=opening)
    assert rig.web.conversation_configuration(job) == launch
    # Lose the first replacement before it can deliver the staged reopen message.
    rig.tick(2, service, sweep=False)
    failed = rig.runners.launched[-1]["activation_id"]
    assert failed != first and opening not in rig.runners.prompts[failed]
    rig.runners.summaries.pop(failed)
    rig.tick(100, service, sweep=False)
    resumed = rig.runners.launched[-1]["activation_id"]
    assert resumed not in {first, failed}
    monkeypatch.setenv("FIRESTORM_STATE", str(tmp_path / "web.sqlite3"))
    runtime = app_module.Runtime()
    try:
        asyncio.run(runtime._deliver_pending_session_messages(resumed, rig.runners.messenger(resumed)))
        [(key, text)] = rig.runners.messages[resumed]
        assert key.startswith("reopen:") and text == opening
        assert rig.web.q.session_message(idempotency_key=key).status == "accepted"
        rig.settle(resumed)
        if retirement == "lost":
            rig.runners.summaries.pop(resumed)
        else:
            rig.web.close_conversation(job)
            rig.tick(101, service, sweep=False)
            rig.web.reopen_conversation(job)
        service = rig.make(job)
        rig.tick(200, service, sweep=False)
        fresh = rig.runners.launched[-1]["activation_id"]
        assert fresh != resumed and rig.runners.launched[-1]["worker_session_root"] == first
        assert opening not in rig.runners.prompts[fresh]
        asyncio.run(runtime._deliver_pending_session_messages(fresh, rig.runners.messenger(fresh)))
        assert rig.runners.messages == {resumed: [(key, opening)]}
    finally:
        runtime.store.db.close()


def test_one_stalled_runner_does_not_block_other_conversation_outboxes(tmp_path, monkeypatch):
    rig = Rig(tmp_path)
    blocked_job = commands.create_agent(rig.web, mode="implementer", task="Review an image.")["job_id"]
    healthy_job = commands.create_agent(rig.web, mode="implementer", task="Review the adapter.")["job_id"]
    rig.tick(0, rig.make(blocked_job))
    blocked = rig.runners.launched[-1]["activation_id"]
    rig.tick(1, rig.make(healthy_job))
    healthy = rig.runners.launched[-1]["activation_id"]
    assert healthy != blocked
    monkeypatch.setenv("FIRESTORM_STATE", str(tmp_path / "web.sqlite3"))
    monkeypatch.setenv("FIRESTORM_RUNNER_ROOT", str(tmp_path / "activations"))
    runtime = app_module.Runtime()

    async def exercise():
        started = asyncio.Event()
        never = asyncio.Event()
        sent = asyncio.Event()

        async def send(sid, key, message, attachments):
            if sid == blocked:
                started.set()
                await never.wait()  # The Pi process never drains an owner-message write.
            else:
                await started.wait()
            result = await rig.runners.messenger(sid).send_message(key, message, attachments)
            sent.set()
            return result

        async def snapshot():
            return {"is_streaming": True, "last_sequence": 0}

        async def initial():
            return {"status": "accepted"}

        def client(sid):
            async def send_message(key, message, attachments):
                return await send(sid, key, message, attachments)
            return SimpleNamespace(snapshot=snapshot, send_message=send_message, initial_status=initial)

        async def tail(*_args):
            await never.wait()

        monkeypatch.setattr(runtime, "runner_client", client)
        monkeypatch.setattr(runtime, "_tail_runner", tail)
        try:
            for sid in (blocked, healthy):
                assert (await runtime.message(sid, f"Continue {sid}", sid, []))["status"] == "queued"
            async with asyncio.timeout(2):
                await runtime.start_runner_tails()
                await sent.wait()
            assert rig.web.q.session_message(idempotency_key=healthy).status == "accepted"
            assert rig.web.q.session_message(idempotency_key=blocked).status == "sending"
            await runtime._reconcile_runners()  # A second pass must not send either message again.
            assert rig.runners.messages == {healthy: [(healthy, f"Continue {healthy}")]}
        finally:
            await runtime.stop_runner_tails()
            runtime.store.db.close()
        assert rig.web.q.session_message(idempotency_key=blocked).status == "uncertain"

    asyncio.run(exercise())


@pytest.mark.parametrize(
    "quiet_ready,activation_started",
    [(True, True), (False, False), (False, True)],
    ids=["resumed-quietly", "waiting-for-opening", "opening-raced-status-read"],
)
def test_conversation_outbox_accepts_legacy_quiet_ready_runners(
    tmp_path, monkeypatch, quiet_ready, activation_started,
):
    rig = Rig(tmp_path)
    job = commands.create_agent(rig.web, mode="implementer", task="Pair on the adapter.")["job_id"]
    sid = "legacy-chat"
    rig.web.register_activation(
        activation_id=sid, job_id=job, role="implementer", task_ref=f"goal:{job}", tasking="Pair on the adapter."
    )
    ready = {"activation_id": sid, "sequence": 1, "type": "runner_ready", "pi": {"isStreaming": False}}
    if quiet_ready:
        ready["start_idle"] = True
    rig.web.append_runner_event(sid, ready)
    rig.web.queue_director_message(job, sid, "after-upgrade", "Continue from the saved session.")

    async def initial_status():
        return {"status": "absent", "result": None}

    # The old summary does not expose start_idle. activation_started can also be true
    # if a normal opening was submitted between the two RPCs.
    rig.runners.summaries[sid] = {"phase": "running", "agent_phase": "idle", "activation_started": activation_started}
    client = rig.runners.messenger(sid)
    monkeypatch.setattr(client, "initial_status", initial_status)
    monkeypatch.setenv("FIRESTORM_STATE", str(tmp_path / "web.sqlite3"))
    runtime = Runtime()  # The new web process sees the already-running activation and its recorded events.
    try:
        for _ in range(2):
            asyncio.run(runtime._deliver_pending_session_messages(sid, client))
        assert rig.web.q.session_message(idempotency_key="after-upgrade").status == (
            "accepted" if quiet_ready else "queued"
        )
        assert rig.runners.messages == (
            {sid: [("after-upgrade", "Continue from the saved session.")]} if quiet_ready else {}
        )
    finally:
        runtime.store.db.close()


def test_rejected_first_prompt_does_not_block_conversation_messages(tmp_path, monkeypatch):
    rig = Rig(tmp_path)
    job = commands.create_agent(rig.web, mode="implementer", task="Pair on the adapter.")["job_id"]
    service = rig.make(job)
    monkeypatch.setenv("FIRESTORM_STATE", str(tmp_path / "web.sqlite3"))
    runtime = app_module.Runtime()
    start = Runners.Client.start_activation
    rejected = []

    async def reject_once(client, **kwargs):
        assert kwargs["message"]  # This is a normal opening prompt, not a quiet wake.
        if not rejected:
            sid = kwargs["activation_id"]
            rejected.append(sid)
            assert (await runtime.message(sid, "before launch finished", "early", []))["status"] == "queued"
            return {"status": "rejected"}
        return await start(client, **kwargs)

    monkeypatch.setattr(Runners.Client, "start_activation", reject_once)
    try:
        rig.tick(0, service)
        [first] = rejected
        assert rig.web.console_session(first)["status"] == "archived"
        rig.tick(1, service, sweep=False)
        fresh = rig.runners.launched[-1]["activation_id"]
        assert fresh != first and rig.web.console_session(fresh)["status"] == "running"
        assert asyncio.run(runtime.message(fresh, "now continue", "later", []))["status"] == "queued"
        asyncio.run(runtime._deliver_pending_session_messages(fresh, rig.runners.messenger(fresh)))
        assert rig.runners.messages == {fresh: [("early", "before launch finished"), ("later", "now continue")]}
    finally:
        runtime.store.db.close()


@pytest.mark.parametrize("unsafe", ["rebase", "detached"])
def test_unsafe_checkout_keeps_the_chat_available_after_the_idle_timeout(tmp_path, monkeypatch, unsafe):
    rig = Rig(tmp_path)
    job = commands.create_agent(rig.web, mode="implementer", task="Pair on the adapter.")["job_id"]
    service = rig.make(job)
    service.idle_hibernate_seconds = 15
    remote = tmp_path / "remote"
    remote.mkdir()

    def git(path, *args, check=True):
        return subprocess.run(["git", "-C", str(path), *args], check=check, capture_output=True, text=True)

    def commit(path, contents):
        (path / "file").write_text(contents + "\n")
        git(path, "add", "file")
        git(path, "-c", "user.name=Test", "-c", "user.email=test@example.com", "commit", "-qm", contents)

    git(remote, "init", "-qb", "trunk")
    commit(remote, "base")
    service.checkout_for = lambda _config, root: ReviewCheckout(root, str(remote))
    rig.tick(0, service)
    launch = rig.runners.launched[-1]
    sid, worktree = launch["activation_id"], launch["cwd"]
    _saved_chat(tmp_path, sid)
    commit(worktree, "local edit")
    if unsafe == "rebase":
        commit(remote, "upstream edit")
        git(worktree, "fetch", str(remote), "trunk")
        assert git(worktree, "rebase", "FETCH_HEAD", check=False).returncode != 0
        reason = "a merge, rebase, or other Git operation is in progress"
    else:
        git(worktree, "switch", "--detach")
        reason = "HEAD is detached"
    conflicts = git(worktree, "ls-files", "-u").stdout
    assert bool(conflicts) == (unsafe == "rebase")
    rig.runners.summaries[sid]["phase"] = "running"
    rig.settle(sid)
    rig.tick(1, service, sweep=False)
    rig.tick(30, service, sweep=False)
    assert rig.web.console_session(sid)["status"] == "running" and not rig.runners.stopped
    assert rig.web.session_activity(sid, "running") == {"phase": "idle", "label": "Idle", "hibernation_blocker": reason}
    [case] = service.work.running()
    assert service.admission_phase(case) == "idle"
    assert rig.web.q.conversation_hibernation(session_id=sid).checkout is None
    monkeypatch.setenv("FIRESTORM_STATE", str(tmp_path / "web.sqlite3"))
    runtime = app_module.Runtime()
    try:
        asyncio.run(runtime.message(sid, "Recover the checkout", "recover", []))
        asyncio.run(runtime._deliver_pending_session_messages(sid, rig.runners.messenger(sid)))
        assert rig.runners.messages == {sid: [("recover", "Recover the checkout")]}
        assert git(worktree, "ls-files", "-u").stdout == conflicts
    finally:
        runtime.store.db.close()


@pytest.mark.parametrize("bounded", [False, True])
def test_auto_closed_parked_chat_keeps_unpublished_work_until_archived(tmp_path, bounded):
    rig = Rig(tmp_path)
    job = commands.create_agent(
        rig.web,
        mode="implementer",
        task="Pair on the adapter.",
        bounded=bounded,
        started_by=commands.CONTROL_MCP_OWNER,
    )["job_id"]
    service = rig.make(job)
    remote = tmp_path / "remote"
    remote.mkdir()

    def git(cwd, *args):
        return subprocess.check_output(["git", "-C", str(cwd), *args], text=True).strip()

    def commit(cwd, text):
        git(cwd, "-c", "user.name=Test", "-c", "user.email=test@example.com", "commit", "-qm", text)

    git(remote, "init", "-qb", "trunk")
    (remote / "adapter.py").write_text("# published\n")
    git(remote, "add", "adapter.py")
    commit(remote, "published")
    service.checkout_for = lambda _config, root: ReviewCheckout(root, str(remote))
    service.idle_hibernate_seconds = 0
    rig.tick(0, service)
    chat = rig.runners.launched[-1]
    parked, head = chat["activation_id"], chat["cwd"]
    transcript = _saved_chat(tmp_path, parked)
    branch = git(head, "branch", "--show-current")
    git(head, "push", "origin", f"HEAD:refs/heads/{branch}")
    pr = pull(31, head_ref=branch, head_repo=service.config.repo, base_repo=service.config.repo,
              state="closed", merged=True, head_sha=git(head, "rev-parse", "HEAD"))
    rig.web.register_pr_ownership(service.config.repo_key, pr, job)

    (head / "adapter.py").write_text("# local commit\n")
    git(head, "add", "adapter.py")
    commit(head, "local commit")
    local = git(head, "rev-parse", "HEAD")
    (head / "adapter.py").write_text("# staged edit\n")
    git(head, "add", "adapter.py")
    (head / "adapter.py").write_text("# unstaged edit\n")
    (head / "new.py").write_text("# untracked source\n")
    if bounded:
        rig.ask(parked, "finish", summary="The validation is complete.")
    rig.runners.summaries[parked].update(phase="running", agent_phase="settled", is_streaming=False, settled_sequence=1)
    rig.tick(1, service, sweep=False)
    rig.tick(2, service, sweep=False)
    assert rig.web.console_session(parked)["status"] == "hibernated"
    if bounded:
        assert not rig.web.close_conversation(job, idle_sessions=(), auto_close_at=NOW)
        rig.web.append_runner_event(
            parked,
            {
                "activation_id": parked,
                "sequence": 1,
                "type": "runner_stopped",
                "stop_command_id": f"hibernate:{parked}",
            },
        )
        rig.tick(3, service, sweep=False)
        assert rig.web.job(job)["state"] == "done"
    else:
        assert rig.web.close_conversation(job, idle_sessions=(), auto_close_at=NOW)
    now = datetime.now(timezone.utc) + timedelta(days=1)
    manager = SimpleNamespace(stop_orphaned=lambda _sid: True)

    assert asyncio.run(collect_worktrees(rig.web, manager, tmp_path, 100, now=now)) == []
    assert rig.web.job(job)["worktree_collected_at"] is None
    assert git(head, "rev-parse", "HEAD") == local != git(remote, "rev-parse", branch)
    assert git(head, "show", ":adapter.py") == "# staged edit"
    assert (head / "adapter.py").read_text() == "# unstaged edit\n"
    assert (head / "new.py").read_text() == "# untracked source\n"

    storms.archive(rig.web, job, tmp_path)
    assert asyncio.run(collect_worktrees(rig.web, manager, tmp_path, 100, now=now)) == [job]
    assert not head.exists() and not (head.parent / "repo.git").exists()
    assert transcript.is_file()


@pytest.mark.parametrize(("state", "parked"), [("done", False), ("stopped", False), ("archived", False), ("done", True)])
def test_terminal_worktree_gc_preserves_history_and_reopens_published_branch(tmp_path, state, parked):
    rig = Rig(tmp_path)
    job = commands.create_agent(rig.web, mode="implementer", task="Pair on the adapter.")["job_id"]
    service = rig.make(job)
    remote = tmp_path / "remote"
    remote.mkdir()

    def git(*args, cwd=remote):
        return subprocess.check_output(["git", "-C", str(cwd), *args], text=True).strip()

    def commit(text):
        (remote / "published").write_text(text)
        git("add", "published")
        git("-c", "user.name=Test", "-c", "user.email=test@example.com", "commit", "-qm", text)

    git("init", "-qb", "trunk")
    commit("trusted base")
    service.checkout_for = lambda _config, root: ReviewCheckout(root, str(remote))
    rig.tick(0, service)
    first = rig.runners.launched[-1]["activation_id"]
    transcript = _saved_chat(tmp_path, first)
    activation = transcript.parent.parent
    branch = f"arrdem/{job}-work"
    git("checkout", "-qb", branch)
    commit("new on remote")
    published = git("rev-parse", "HEAD")
    # Reserving and publishing a newer branch does not change the chat's actual checkout.
    other = f"arrdem/{job}-other"
    git("checkout", "-qb", other, "trunk")
    commit("unrelated published branch")
    service.work.records.add_branch(job, other, "trunk", git("rev-parse", "HEAD"), NOW + timedelta(seconds=1))
    root = tmp_path / "watch" / job
    assert git("branch", "--show-current", cwd=root / "head") == branch
    if parked:
        # This workspace can genuinely be restored from its published branch after collection.
        git("fetch", "origin", branch, cwd=root / "head")
        git("merge", "--ff-only", "FETCH_HEAD", cwd=root / "head")
        service.idle_hibernate_seconds = 0
        rig.runners.summaries[first].update(phase="running", agent_phase="settled", is_streaming=False, settled_sequence=1)
        rig.tick(2, service, sweep=False)
        rig.tick(3, service, sweep=False)
        assert rig.web.console_session(first)["status"] == "hibernated"
        assert rig.web.q.conversation_hibernation(session_id=first).checkout
    # A conversation demoted from a storm can also have a separate supervisor clone.
    storm = ReviewCheckout(root / "storm", str(remote))
    storm.checkout_at(root / "storm" / "head", storm.fetch_ref("trunk"))
    runtime = tmp_path / "driver" / first
    runtime.mkdir(parents=True, exist_ok=True)
    journal = activation / "events.jsonl"
    journal.write_text("runner journal")
    token = activation / "activation.token"
    token.write_text("runtime token")
    ledger = tmp_path / "ledgers" / job / "plan.jsonl"
    artifact = tmp_path / "artifacts" / "receipt"
    for path in (ledger, artifact):
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text("durable")
    rig.web.append(first, job, "message_end", {"role": "assistant", "message": "durable"})

    alive = True
    manager = SimpleNamespace(stop_orphaned=lambda _sid: not alive)

    def gc(at):
        return asyncio.run(collect_worktrees(rig.web, manager, tmp_path, 100, now=at))

    now = datetime.now(timezone.utc)
    assert gc(now + timedelta(days=1)) == []  # Running job and live activation.
    if state != "stopped":
        commands.close_conversation(rig.web, job)
    else:
        storms.stop(rig.web, job)
    assert gc(now + timedelta(days=1)) == []  # A live row or a runner still present.
    rig.tick(5, service)
    expected_status = "hibernated" if parked else "archived"
    assert rig.web.console_session(first)["status"] == expected_status
    if state == "archived":
        storms.archive(rig.web, job, tmp_path)
    assert (root / "head").exists() and (root / "repo.git").exists()
    closed_at = datetime.fromisoformat(rig.web.job(job)["state_changed_at"]).replace(tzinfo=timezone.utc)
    assert gc(closed_at + timedelta(seconds=200)) == []  # The DB row ended; its process has not.
    alive = False
    if state != "archived":
        assert gc(closed_at + timedelta(seconds=99)) == []
    at = closed_at + timedelta(seconds=0 if state == "archived" else 100)
    assert gc(at) == [job]
    assert all(not path.exists() for path in (root / "head", root / "storm", root / "repo.git", runtime, token))
    assert all(path.is_file() for path in (transcript, journal, artifact, ledger))
    assert rig.web.console_session(first)["status"] == expected_status
    assert rig.web.q.conversation_hibernation(session_id=first) is None
    assert [event["message"] for event in rig.web.events(first)] == ["durable"]
    assert rig.web.job(job)["worktree_collected_at"] == at.isoformat()
    assert gc(at + timedelta(days=1)) == []
    assert rig.web.job(job)["worktree_collected_at"] == at.isoformat()
    if state == "archived":
        with pytest.raises(ValueError, match="cannot reopen"):
            rig.web.reopen_conversation(job)
        return

    rig.web.reopen_conversation(job)
    rig.tick(200, service, sweep=False)
    assert rig.web.job(job)["worktree_collected_at"] is None
    assert git("branch", "--show-current", cwd=root / "head") == branch
    assert git("rev-parse", "HEAD", cwd=root / "head") == published
    resumed = rig.runners.launched[-1]
    assert resumed["activation_id"] != first and resumed["worker_session_root"] == first


@pytest.mark.parametrize("retirement", ["settles", "driver_timeout", "driver_timeout_restart"])
def test_close_waits_for_compaction_before_reopening_the_same_chat(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, retirement: str
) -> None:
    rig = Rig(tmp_path)
    owner = commands.create_agent(rig.web, mode="implementer", task="Review the checkout.")["conversation_id"]
    service = rig.make(owner)
    rig.tick(0, service)
    [launch] = rig.runners.launched
    head = launch["activation_id"]
    rig.settle(head)
    _chat_journal(rig, head).append({"type": "command_result", "command_id": f"initial:{head}", "status": "accepted"})
    finished = False
    timed_out = False
    orphan_polls = []
    stop = Runners.Client.stop_after_settled

    async def stop_after_settled(driver, activation_id):
        if timed_out:
            raise TimeoutError
        if not finished:
            return {"status": "compacting"}
        return await stop(driver, activation_id)

    def stop_orphaned(activation_id):
        orphan_polls.append(activation_id)
        if not finished:
            return False
        rig.runners.stopped.append(activation_id)
        del rig.runners.summaries[activation_id]
        return True

    monkeypatch.setattr(Runners.Client, "stop_after_settled", stop_after_settled)
    monkeypatch.setattr(rig.runners, "stop_orphaned", stop_orphaned, raising=False)
    commands.close_conversation(rig.web, owner)
    rig.tick(10, service)
    assert head in service.stopping and rig.runners.stopped == []
    rig.web.reopen_conversation(owner)
    service.work.records.event(owner, "Please address the review.", NOW + timedelta(seconds=15))
    timed_out = retirement != "settles"
    if retirement == "driver_timeout_restart":
        service = rig.make(owner)
    rig.tick(20, service)
    assert len(rig.runners.launched) == 1 and head in service.stopping
    assert orphan_polls == ([head] if timed_out else [])
    finished = True
    rig.tick(30, service, sweep=False)
    assert orphan_polls == ([head, head] if timed_out else [])
    assert head not in service.stopping and rig.runners.stopped == [head]
    _, replacement = rig.runners.launched
    assert replacement["start_idle"] is True
    assert replacement["activation_id"] not in rig.runners.prompts


@pytest.mark.parametrize("error", [ConnectionRefusedError, TimeoutError])
def test_close_reaps_a_missing_or_unresponsive_runner(tmp_path: Path, monkeypatch, error) -> None:
    rig = Rig(tmp_path)
    owner = commands.create_agent(rig.web, mode="summit", task="Review the checkout.")["conversation_id"]
    service = rig.make(owner)
    rig.tick(0, service)
    [launch] = rig.runners.launched
    head = launch["activation_id"]
    rig.settle(head)

    async def unavailable(_driver, _activation):
        raise error

    orphaned = []
    monkeypatch.setattr(Runners.Client, "stop_after_settled", unavailable)
    monkeypatch.setattr(
        rig.runners, "stop_orphaned", lambda activation: orphaned.append(activation) or True, raising=False
    )
    commands.close_conversation(rig.web, owner)
    rig.tick(10, service)
    assert orphaned == [head] and head not in service.stopping
    assert rig.web.console_session(head)["status"] == "archived"


def test_demoting_a_running_head_requests_detach_compaction_once(tmp_path: Path, monkeypatch) -> None:
    rig = Rig(tmp_path)
    head = rig.start()
    detached = []

    async def compact_detached(_driver, activation):
        detached.append(activation)

    monkeypatch.setattr(Runners.Client, "compact_detached", compact_detached, raising=False)
    rig.web.submit_watch_trigger("sv-netauth", source="ordinary-sweep")
    commands.demote_storm(rig.web, "sv-netauth")
    restarted = rig.make("sv-netauth")
    rig.tick(10, restarted, sweep=False)
    rig.tick(20, restarted)
    assert detached == [head] and rig.runners.stopped == []


def test_chat_register_pr_requires_an_authoritative_branch_assignment(tmp_path: Path) -> None:
    rig = Rig(tmp_path)
    owner = commands.create_agent(rig.web, mode="implementer", task="Inspect a PR.")["conversation_id"]
    service = rig.make(owner)
    rig.tick(0, service)
    [launch] = rig.runners.launched
    session = launch["activation_id"]
    config = service.config
    pr = pull(71, head_ref="someone-elses/custom-branch", author=config.login,
              head_repo=config.repo, base_repo=config.repo)
    rig.forgejo.pulls[pr.number] = pr
    rig.checkout.checked_out_branch = pr.head_ref
    rig.ask(session, "register_pr", pr=pr.number)
    rig.settle(session)
    rig.tick(10, service)
    assert "must be on a branch assigned to this job" in rig.told(session)
    assert not rig.web.q.pr_owner(repo=config.repo_key, pr_number=pr.number)

    branch = "arrdem/feature/custom-stack"
    rig.ask(session, "create_branch", branch=branch)
    rig.tick(20, service)
    assert rig.forgejo.branch_head(branch)
    registered = replace(pr, number=72, head_ref=branch)
    rig.forgejo.pulls[registered.number] = registered
    rig.ask(session, "register_pr", pr=registered.number)
    rig.tick(30, service)
    assert f"registered #{registered.number} for {owner}" in rig.told(session)
    assert rig.web.q.pr_owner(repo=config.repo_key, pr_number=registered.number).owner_job_id == owner


@pytest.mark.parametrize("delegated", [False, True], ids=["apex", "delegated"])
def test_chat_adopts_existing_branches_and_registers_an_open_pr(tmp_path: Path, delegated: bool) -> None:
    rig = Rig(tmp_path)
    delegation = {"started_by": "sv-netauth", "parent_job_id": "sv-netauth", "bounded": True} if delegated else {}
    owner = commands.create_agent(rig.web, mode="implementer", task="Continue an existing PR.", **delegation)["job_id"]
    service = rig.make(owner)
    rig.tick(0, service)
    [launch] = rig.runners.launched
    session = launch["activation_id"]
    config = service.config
    assert config.apex is not delegated
    initial_branch = rig.checkout.session_branch(Path(launch["cwd"]))
    branch, component = "arrdem/existing-stack", "arrdem/existing-component"
    pr = pull(72, head_ref=branch, author=config.login, head_repo=config.repo, base_repo=config.repo)
    component_pr = replace(pr, number=73, head_ref=component, base_ref=branch)
    rig.forgejo.branches.update({branch: pr.head_sha, component: component_pr.head_sha})
    rig.forgejo.pulls.update({pr.number: pr, component_pr.number: component_pr})
    assert not rig.web.q.pr_owner(repo=config.repo_key, pr_number=pr.number)

    rig.ask(session, "adopt_branch", branch=branch)
    rig.ask(session, "register_pr", pr=pr.number)
    rig.ask(session, "adopt_branch", branch=component)
    rig.settle(session)
    rig.tick(10, service)

    receipt = rig.told(session)
    assert f"adopted {branch} at {pr.head_sha[:10]}; call register_pr" in receipt
    assert "pull requests into it merge here" not in receipt
    assert f"registered #{pr.number} for {owner}" in receipt
    for owned_pr in (pr, component_pr):  # The observer also finds publications on the second grant.
        assert rig.web.q.pr_owner(repo=config.repo_key, pr_number=owned_pr.number).owner_job_id == owner
    before = service.work.records.branches(owner)
    assert {row.branch for row in before} == {initial_branch, branch, component}
    assert rig.checkout.session_branch(Path(launch["cwd"])) == initial_branch

    rig.ask(session, "adopt_branch", branch=branch)  # Our grant and our open PR are not conflicts.
    rig.tick(20, service)
    assert rig.told(session).count(f"adopted {branch} at") == 2
    assert service.work.records.branches(owner) == before


@pytest.mark.parametrize("claim", ["branch", "open-pr"])
def test_chat_adoption_refuses_another_jobs_claim(tmp_path: Path, claim: str) -> None:
    rig = Rig(tmp_path)
    existing = "sv-netauth"
    owner = commands.create_agent(rig.web, mode="implementer", task="Continue an existing branch.")["job_id"]
    service = rig.make(owner)
    rig.tick(0, service)
    [launch] = rig.runners.launched
    session = launch["activation_id"]
    config = service.config
    branch = "arrdem/already-claimed"
    pr = pull(72, head_ref=branch, author=config.login, head_repo=config.repo, base_repo=config.repo)
    rig.forgejo.branches[branch] = pr.head_sha
    if claim == "branch":
        service.work.records.add_branch(existing, branch, "trunk", pr.head_sha, NOW)
    else:
        rig.forgejo.pulls[pr.number] = pr
        rig.web.register_pr_ownership(config.repo_key, pr, existing)
    before = service.work.records.branches(owner)

    rig.ask(session, "adopt_branch", branch=branch)
    rig.settle(session)
    rig.tick(10, service)

    assert f"cannot adopt {branch}; already owned by {existing}" in rig.told(session)
    assert service.work.records.branches(owner) == before
    assigned = service.store.branch_owner(rig.web, config.repo_key, config.repo, branch)
    if claim == "branch":
        assert assigned == existing
    else:
        assert assigned is None
        assert rig.web.q.pr_owner(repo=config.repo_key, pr_number=pr.number).owner_job_id == existing

    rig.web.set_job_state(existing, "archived")
    rig.ask(session, "adopt_branch", branch=branch)
    rig.tick(20, service)
    assert f"adopted {branch} at" in rig.told(session)
    assert service.store.branch_owner(rig.web, config.repo_key, config.repo, branch) == owner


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

    commands.create_supervisor(rig.web, name="sibling", title="Sibling", goal="Check timing", project=DEFAULT_PROJECT)
    sibling = rig.make("sv-sibling")
    rig.tick(12, sibling)
    [sibling_head] = [row["activation_id"] for row in rig.runners.launched if row["campaign_id"] == "sv-sibling"]
    rig.settle(sibling_head)
    rig.tick(14, sibling)  # consume the normal first idle wake before the repair is assigned
    before = rig.told(sibling_head)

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

    now = NOW + timedelta(seconds=31)
    events = rig.web.topics.digest("sv-sibling", now)
    assert [(event["kind"], event["source_job"], event["event_key"]) for event in events] == [
        ("working_on", work.config.id, "2"),
        ("working_on", work.config.id, "1"),
    ]
    assert repair.title in events[0]["summary"] and independent.title in events[1]["summary"]
    launches = len(rig.runners.launched)
    assert not rig.tick(31, sibling, sweep=False)["sweep"]
    assert rig.told(sibling_head) == before
    assert len(rig.runners.launched) == launches
    assert rig.web.pending_session_messages(sibling_head) == []
    assert rig.web.continuation_commands(sibling_head) == []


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
    work.tasks.checkout = work.refreshes.checkout = checkout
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
        GitRebase(work.refreshes.checkout.repo, {"name": "Claude", "email": "claude@claude.ai"}).run(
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


def _chat_journal(rig: Rig, activation_id: str) -> EventJournal:
    return EventJournal(rig.runners.root / "activations" / activation_id / "events.jsonl", activation_id)


@pytest.mark.parametrize("mode", ["summit", "investigate", "implementer"])
def test_conversation_rotates_idle_without_replaying_its_launch_prompt(tmp_path: Path, monkeypatch, mode: str):
    rig = Rig(tmp_path)
    task = "Investigate the checkout."
    owner = commands.create_agent(rig.web, mode=mode, task=task)["conversation_id"]
    service = rig.make(owner)
    rig.tick(0, service)
    [first] = rig.runners.launched
    head = first["activation_id"]
    assert head.endswith("-1") and task in rig.runners.prompts[head]

    journal = _chat_journal(rig, head)
    journal.append({"type": "command_result", "command_id": f"initial:{head}", "status": "accepted"})
    rig.settle(head)
    session_id = "adcd1296-bc94-44f3-a9ca-2f0bea6ebeaf"
    saved = journal.path.parent / "pi-session" / f"date_{session_id}.jsonl"
    saved.parent.mkdir()
    saved.touch()
    monkeypatch.setattr(
        rig.runners, "prime_harness", lambda sid: ("old-harness", None) if sid == head else None, raising=False
    )

    # New dispatcher release, same conversation and checkout.
    service = rig.make(owner)
    result = rig.tick(10, service)
    assert len(rig.runners.launched) == 2, result
    _, replacement = rig.runners.launched
    new_head = replacement["activation_id"]
    previous, current = service.work.records.heads(owner)
    assert previous.state == "rotated" and new_head.endswith("-2")
    assert current.session_root == replacement["worker_session_root"] == head
    assert replacement["worker_pi_session_id"] == session_id
    assert replacement["start_idle"] is True
    assert rig.runners.summaries[new_head]["agent_phase"] == "idle"

    # Even after the startup recovery grace and a dispatcher restart, no turn was sent.
    rig.tick(200, rig.make(owner))
    assert set(rig.runners.prompts) == {head}
    assert not rig.runners.messages.get(new_head)


@pytest.mark.parametrize("reboot_before_handoff", [False, True])
def test_replacement_gets_first_prompt_before_carrying_queued_chat(tmp_path: Path, monkeypatch, reboot_before_handoff):
    rig = Rig(tmp_path)
    task = "Inspect the checkout."
    owner = commands.create_agent(rig.web, mode="summit", task=task)["conversation_id"]
    service = rig.make(owner)
    rig.tick(0, service)
    [first] = rig.runners.launched
    head = first["activation_id"]
    journal = _chat_journal(rig, head)
    journal.append({"type": "activation_prompt", "command_id": f"initial:{head}", "message": task})
    journal.append({"type": "command_result", "command_id": f"initial:{head}", "status": "rejected"})
    rig.web.queue_director_message(owner, head, "queued-follow-up", "Please report what you find.")
    del rig.runners.summaries[head]

    start = Runners.Client.start_activation

    async def start_then_check_queue(client, **kwargs):
        activation_id = kwargs["activation_id"]
        assert rig.web.pending_session_messages(activation_id) == []
        assert rig.web.q.session_message(idempotency_key="queued-follow-up").session_id == head
        result = await start(client, **kwargs)
        _chat_journal(rig, activation_id).append(
            {"type": "command_result", "command_id": f"initial:{activation_id}", "status": "accepted"}
        )
        return result

    monkeypatch.setattr(Runners.Client, "start_activation", start_then_check_queue)
    with monkeypatch.context() as patch:
        if reboot_before_handoff:
            patch.setattr(rig.web, "resume_conversation_delivery", lambda *_: None)
        rig.tick(200, service)
    _, replacement = rig.runners.launched
    new_head = replacement["activation_id"]
    assert not replacement.get("start_idle")
    assert rig.runners.prompts[new_head] == task

    if reboot_before_handoff:
        assert rig.web.pending_session_messages(new_head) == []
        rig.tick(210, rig.make(owner))
    [queued] = rig.web.pending_session_messages(new_head)
    assert queued.idempotency_key == "queued-follow-up"

    monkeypatch.setenv("FIRESTORM_STATE", str(tmp_path / "web.sqlite3"))
    runtime = Runtime()
    try:
        asyncio.run(runtime._deliver_pending_session_messages(new_head, rig.runners.messenger(new_head)))
    finally:
        runtime.store.db.close()
    assert rig.runners.messages[new_head] == [("queued-follow-up", "Please report what you find.")]


@pytest.mark.parametrize("mode", ["investigate", "implementer"])
def test_conversation_rotation_delivers_queued_chat_and_notices_to_replacement(tmp_path: Path, monkeypatch, mode):
    rig = Rig(tmp_path)
    task = "Investigate the checkout."
    owner = commands.create_agent(rig.web, mode=mode, task=task)["conversation_id"]
    service = rig.make(owner)
    rig.tick(0, service)
    [first] = rig.runners.launched
    head = first["activation_id"]
    journal = _chat_journal(rig, head)
    journal.append({"type": "activation_prompt", "command_id": f"initial:{head}", "message": task})
    journal.append({"type": "agent_start"})  # Pi began the turn even if the RPC receipt was lost.
    rig.settle(head)
    rig.web.queue_director_message(owner, head, "queued-chat", "Please check the status.")
    rig.web.queue_director_message(owner, head, "unknown-chat", "This may have been delivered.")
    rig.web.q.set_session_message_status(status="uncertain", idempotency_key="unknown-chat")
    rig.web.db.commit()
    service.work.records.event(owner, "A review arrived.", NOW + timedelta(seconds=20))

    # The old runner exited while the delivery was queued, before a web sweep.
    del rig.runners.summaries[head]
    rig.tick(200, service)
    _, replacement = rig.runners.launched
    new_head = replacement["activation_id"]
    assert replacement["start_idle"] is True and "worker_session_root" not in replacement
    assert not rig.web.claim_session_message("queued-chat", session_id=head)
    [queued] = rig.web.pending_session_messages(new_head)
    assert (queued.idempotency_key, queued.status) == ("queued-chat", "queued")
    assert rig.web.q.session_message(idempotency_key="unknown-chat").session_id == head

    monkeypatch.setenv("FIRESTORM_STATE", str(tmp_path / "web.sqlite3"))
    runtime = Runtime()
    try:
        asyncio.run(runtime._deliver_pending_session_messages(new_head, rig.runners.messenger(new_head)))
    finally:
        runtime.store.db.close()
    rig.tick(210, service)
    assert rig.web.q.session_message(idempotency_key="queued-chat").status == "accepted"
    assert ("queued-chat", "Please check the status.") in rig.runners.messages[new_head]
    assert "A review arrived." in rig.told(new_head)
    assert set(rig.runners.prompts) == {head}
    assert task not in rig.told(new_head)

    # An ambiguous receipt cannot be replayed by a replacement or hold up promotion forever.
    assert rig.web.console_session(head)["status"] == "archived"
    assert rig.web.promote_conversation(owner)["job_id"] == owner
    receipt = rig.web.q.session_message(idempotency_key="unknown-chat")
    assert (receipt.session_id, receipt.status) == (head, "uncertain")
    assert all(key != "unknown-chat" for key, _ in rig.runners.messages[new_head])


def test_coordinator_rebases_an_assigned_pr_with_the_exact_head_lease(tmp_path: Path, monkeypatch):
    rig = Rig(tmp_path)
    cfg = rig.web.storm_configuration("sv-netauth")
    rig.web.revise_storm_configuration(
        "sv-netauth",
        expected_revision=cfg["revision"],
        options={**cfg["options"], "rebase": {"automatic": False}},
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
    cfg = rig.web.storm_configuration("sv-netauth")
    rig.web.revise_storm_configuration(
        "sv-netauth",
        expected_revision=cfg["revision"],
        options={**cfg["options"], "rebase": {"automatic": True}},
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


def _opened(rig: Rig, head: str, number: int = 1401, *, base: str = WORKING) -> None:
    """Task 1's implementer opened a PR, and the head has heard."""
    if base == WORKING:
        rig.ask(head, "create_branch", branch=WORKING)
    rig.ask(head, "spawn_task", title="Task", brief="b", base=base)
    tick = rig.tick(60)
    implementers = [launch["activation_id"] for launch in rig.runners.launched if launch["role"] == "mender"]
    assert len(implementers) == 1, [row["reason"] for row in tick.get("admission_failed", [])]
    [implementer] = implementers
    repo = rig.service.config.repo
    rig.forgejo.pulls[number] = pull(
        number, head_ref="arrdem/sv-netauth-1-task", base_ref=base, author="claude", head_repo=repo, base_repo=repo
    )
    rig.web.record_repair(
        command_id="r1",
        activation_id=implementer,
        span=1,
        outcome="pull_request",
        pr=number,
        summary="s",
        root_cause="c",
        evidence=[],
    )
    rig.tick(70, sweep=False)
    assert rig.service.work.records.task("sv-netauth", 1).pr == number
    rig.tick(80)
    rig.settle(head)
    rig.tick(90)


def test_quiet_settled_prime_sweep_advances_the_mounted_checkout_in_place(tmp_path: Path, monkeypatch, caplog):
    rig = Rig(tmp_path)
    remote = tmp_path / "remote"
    remote.mkdir()

    def git(*args, cwd=remote):
        return subprocess.check_output(["git", "-C", str(cwd), *args], text=True).strip()

    def commit(content):
        (remote / "tracked.txt").write_text(content)
        git("add", ".")
        git("-c", "user.name=Test", "-c", "user.email=test@example.com", "commit", "-qm", content)
        return git("rev-parse", "HEAD")

    git("init", "-qb", "trunk")
    old = commit("before")
    rig.service.checkout_for = lambda _config, root: ReviewCheckout(root, str(remote))
    head = rig.start()
    [launch] = rig.runners.launched
    path = launch["cwd"]
    original = path.stat()
    assert f"Checkout: {path} at trunk {old}" in rig.runners.prompts[head]
    receipt = tmp_path / "driver" / head / CHECKOUT_PIN
    receipt_inode = receipt.stat().st_ino

    rig.settle(head)
    rig.tick(1)  # Account for the ordinary first idle wake before moving the ref.
    before = rig.told(head)
    assert not rig.service.work.records.wake_events(rig.service.job_id)

    (remote / "added.txt").write_text("new path")
    new = commit("after")
    summary = rig.runners.summaries[head]
    for phase, streaming, pending in [("running", False, False), ("settled", True, False), ("settled", False, True)]:
        summary.update(agent_phase=phase, is_streaming=streaming, pending_messages=pending)
        rig.tick(10)
        assert git("rev-parse", "HEAD", cwd=path) == old
        assert (path / "tracked.txt").read_text() == "before"
        assert not (path / "added.txt").exists()
        assert rig.told(head) == before

    rig.settle(head)
    summary["pending_messages"] = False
    fetch = rig.service.work.checkout.fetch_ref

    def fetch_with_concurrent_input(ref):
        result = fetch(ref)
        summary["pending_messages"] = True  # An independent admission raced the first summary.
        return result

    with monkeypatch.context() as patch:
        patch.setattr(rig.service.work.checkout, "fetch_ref", fetch_with_concurrent_input)
        rig.tick(20)
    assert git("rev-parse", "HEAD", cwd=path) == old
    assert rig.told(head) == before

    summary["pending_messages"] = False
    rig.tick(30)
    assert len(rig.runners.launched) == 1
    current = path.stat()
    assert (current.st_dev, current.st_ino) == (original.st_dev, original.st_ino)
    assert git("rev-parse", "HEAD", cwd=path) == new
    assert (path / "tracked.txt").read_text() == "after"
    assert (path / "added.txt").read_text() == "new path"
    assert receipt.stat().st_ino == receipt_inode  # The receipt is also bind-mounted.
    assert json.loads(receipt.read_text()).startswith(f"Checkout: {path} at trunk {new} ")
    assert rig.told(head) == before  # No dispatcher event or follow-up is needed to publish the pin.

    # A failed fetch must not mutate the leased tree or claim the newer remote SHA.
    newer = commit("unreachable")

    def offline(_ref):
        raise CheckoutError("simulated offline trusted ref")

    rig.settle(head)
    rig.service.work.records.event(rig.service.job_id, "Try another update.", NOW + timedelta(seconds=39))
    with monkeypatch.context() as patch:
        patch.setattr(rig.service.work.checkout, "fetch_ref", offline)
        asyncio.run(rig.service.work._wake(NOW + timedelta(seconds=40)))
    assert "simulated offline trusted ref" in caplog.text
    assert git("rev-parse", "HEAD", cwd=path) == new
    assert json.loads(receipt.read_text()).startswith(f"Checkout: {path} at trunk {new} ")
    assert newer not in receipt.read_text()
    assert "Try another update." in rig.told(head)


def test_failed_prime_checkout_restores_visible_files_before_readmission(tmp_path: Path, monkeypatch):
    rig = Rig(tmp_path)
    remote = tmp_path / "remote"
    remote.mkdir()

    def git(*args, cwd=remote):
        return subprocess.check_output(["git", "-C", str(cwd), *args], text=True).strip()

    def commit():
        git("add", "-f", ".")
        git("-c", "user.name=Test", "-c", "user.email=test@example.com", "commit", "-qm", "fixture")
        return git("rev-parse", "HEAD")

    git("init", "-qb", "trunk")
    (remote / ".gitignore").write_text("a-new.txt\n")
    (remote / "tracked.txt").write_text("before")
    old = commit()
    rig.service.checkout_for = lambda _config, root: ReviewCheckout(root, str(remote))
    head = rig.start()
    [launch] = rig.runners.launched
    path = launch["cwd"]
    inode = path.stat().st_ino
    git("config", "filter.reject.smudge", "false", cwd=path)
    git("config", "filter.reject.required", "true", cwd=path)
    (remote / ".gitattributes").write_text("z-fail.txt filter=reject\n")
    (remote / "a-new.txt").write_text("partially written by checkout")
    (remote / "tracked.txt").write_text("after")
    (remote / "z-fail.txt").write_text("required filter will fail")
    commit()
    receipt = tmp_path / "driver" / head / CHECKOUT_PIN
    checkout = rig.service.work.checkout
    restore = checkout.restore_detached_head

    def cannot_restore(worktree, sha):
        assert (worktree / "a-new.txt").exists(), "exercise Git's partially written checkout"
        assert json.loads(receipt.read_text()) is None, "pin must be invalidated before Git writes"
        raise CheckoutError("simulated failure while restoring")

    rig.settle(head)
    rig.service.work.records.event(rig.service.job_id, "Inspect the checkout after refresh.", NOW)
    with monkeypatch.context() as patch:
        patch.setattr(checkout, "restore_detached_head", cannot_restore)
        rig.tick(10)
    assert not rig.told(head)
    assert json.loads(receipt.read_text()) is None
    assert (path / "a-new.txt").exists()

    def restore_with_assertion(worktree, sha):
        assert json.loads(receipt.read_text()) is None
        restore(worktree, sha)

    with monkeypatch.context() as patch:
        patch.setattr(checkout, "restore_detached_head", restore_with_assertion)
        rig.tick(20)
    assert path.stat().st_ino == inode
    assert git("rev-parse", "HEAD", cwd=path) == old
    assert (path / "tracked.txt").read_text() == "before"
    assert not (path / "a-new.txt").exists()
    assert not (path / "z-fail.txt").exists()
    assert not git("status", "--porcelain", "--ignored", cwd=path)
    assert json.loads(receipt.read_text()).startswith(f"Checkout: {path} at trunk {old} ")
    assert "Inspect the checkout after refresh." in rig.told(head)


@pytest.mark.parametrize("excluded", ["interactive", "conversation", "fork"])
def test_checkout_refresh_refuses_non_prime_workspaces(tmp_path: Path, excluded: str):
    work = supervise.Supervising.__new__(supervise.Supervising)
    work.service = SimpleNamespace(
        config=SimpleNamespace(id="head", interactive=excluded == "interactive", apex=False),
        conversation=excluded == "conversation",
        web_store=SimpleNamespace(fork_metadata=lambda _job: excluded == "fork"),
    )
    work.checkout = SimpleNamespace(fetch_ref=lambda *_: pytest.fail("excluded checkout must not fetch"))
    work._head_worktree = lambda: pytest.fail("excluded checkout must not be inspected")
    assert asyncio.run(work._refresh_head_checkout("head", tmp_path / "driver.sock", None, {}, NOW)) == ""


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
    usage = rig.service.store.assignment_occupancy("sv-netauth").by_bucket
    assert (usage["implementer"], usage["finisher"]) == (0, 0)
    reason = "free a finisher token for #1594"
    rig.ask(head, "stop_task", task="1", reason=reason)
    command = rig.web.wq.job_command(id=f"call-{rig.calls}")
    assert json.loads(command.payload) == {"task": 1, "reason": reason}
    rig.tick(300)
    rig.settle(head)
    rig.tick(310)
    assert rig.dispatch.watches.q.dispatch_task(watch_id="sv-netauth", task=1).state == "open"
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
    parked_usage = rig.dispatch.watches.assignment_occupancy(job).by_bucket["finisher"]
    if action == "spawn_task":
        pr = rig.forgejo.pulls[1401]
        work.tasks.rebases.remember(1, pr, pr.base_sha, NOW)
        payload = {"pr": 1401, "base": WORKING, "title": "Finish", "brief": "Address the remaining conflict"}
        asyncio.run(work._carry_out(action, payload, NOW))
        previous, adopted = work.records.tasks(job)
        assert (previous.state, previous.detail) == ("superseded", "superseded by task 2 on #1401")
        assert (adopted.task, adopted.state, adopted.pr) == (2, "open", 1401)
        assert not work.tasks.cases.for_span(job, adopted.task)
        assert rig.dispatch.watches.assignment_occupancy(job).by_bucket["finisher"] == 1
        [rebase] = rig.dispatch.watches.q.pending_rebases(watch_id=job).fetchall()
        assert rebase.span == adopted.task
    else:
        asyncio.run(work._carry_out(action, {"task": 1, "reason": "Parked"}, NOW))
        assert work.records.task(job, 1).state == "stopped"
    assert rig.forgejo.pulls[1401].state == "open"
    assert parked_usage == 0


@pytest.mark.parametrize("base", [WORKING, "trunk"])
def test_a_prime_closes_its_own_task_pull_and_frees_its_slot(tmp_path: Path, base: str):
    rig = Rig(tmp_path)
    head = rig.start()
    _opened(rig, head, base=base)
    config = rig.service.config
    pr = rig.forgejo.pulls[1401]
    rig.forgejo.branches[pr.head_ref] = pr.head_sha
    key = {"repo": config.repo_key, "pr_number": pr.number}
    owner = rig.web.q.pr_owner(**key)
    assert (owner.owner_job_id, owner.state, owner.origin_task) == (config.id, "open", 1)
    rig.forgejo.add_label(pr.number, "wip")
    rig.service.work.tasks.rebases.remember(1, pr, pr.base_sha, NOW)

    rig.ask(head, "close_pull", pr=pr.number, reason="Subsumed by #1402.")
    rig.tick(300, sweep=False)

    closed = rig.forgejo.pulls[pr.number]
    assert (closed.state, closed.merged) == ("closed", False)
    assert rig.web.q.pr_owner(**key).state == "closed"
    assert pr.number not in {p.number for p in rig.forgejo.open_pulls()}
    assert rig.forgejo.branch_head(pr.head_ref) == pr.head_sha == closed.head_sha
    assert rig.forgejo.comments == [(pr.number, "Closed by supervisor sv-netauth: Subsumed by #1402.")]
    assert ("remove", pr.number, "wip") in rig.forgejo.labelled
    assert rig.dispatch.watches.q.dispatch_task(watch_id=config.id, task=1).state == "stopped"
    assert not rig.dispatch.watches.q.pending_rebases(watch_id=config.id).fetchall()
    rig.settle(head)
    rig.tick(310, sweep=False)
    assert "closed #1401 and stopped task 1" in rig.told(head)


def test_a_prime_refuses_pulls_without_authority(tmp_path: Path):
    rig = Rig(tmp_path)
    head = rig.start()
    rig.ask(head, "create_branch", branch=WORKING)
    rig.tick(60)
    config = rig.service.config
    other = commands.create_agent(rig.web, mode="implementer", task="Own separate PRs.")["job_id"]
    pulls = [
        pull(1500, head_repo=config.repo, base_repo=config.repo),
        pull(1501, head_repo=config.repo, base_repo=config.repo, author="arrdem"),
        pull(1502, head_repo=config.repo, base_repo=config.repo, head_ref="arrdem/sv-netauth-1-task"),
        pull(1503, head_repo=config.repo, base_repo=config.repo, base_ref=WORKING),
        pull(1504, head_repo="fork/source", base_repo=config.repo, base_ref=WORKING),
        pull(1505, head_repo=config.repo, base_repo=config.repo, base_ref=WORKING, state="closed"),
    ]
    rig.web.register_pr_ownership(config.repo_key, pulls[1], config.id)
    for pr in pulls[2:4]:
        rig.web.register_pr_ownership(config.repo_key, pr, other)
    refusals = [
        "is not owned by this job",
        "was opened by arrdem, not claude",
        "belongs to another job",
        "belongs to another job",
        "must be in this job's repository",
        "is not open",
    ]
    for pr, refusal in zip(pulls, refusals, strict=True):
        rig.forgejo.pulls[pr.number] = pr
        with pytest.raises(ValueError, match=f"#{pr.number} {refusal}"):
            asyncio.run(rig.service.work._carry_out("close_pull", {"pr": pr.number, "reason": "Redundant."}, NOW))
        assert rig.forgejo.pulls[pr.number] == pr
    assert not rig.forgejo.comments


def _immediate_close_option(number: int) -> dict:
    return {
        "id": f"close-pr-{number}",
        "label": f"Close PR #{number}",
        "consequence": "Authorize immediate closure. The branch and commits stay on Forgejo.",
        "who_acts": "agent",
        "recommended": True,
    }


@pytest.mark.parametrize(
    "author,principal,scope,state",
    [
        ("claude", "apex:conv-approver", "question", "response_queued"),
        ("claude", "director", "evidence_refs", "delivering"),
        ("arrdem", "director", "title", "discussing"),
        ("claude", "apex:conv-approver", "decision_needed", "resolved"),
        ("arrdem", "director", "evidence_refs", "applied"),
    ],
)
def test_a_prime_closes_another_jobs_pull_with_a_scoped_answer(tmp_path: Path, author, principal, scope, state):
    rig = Rig(tmp_path)
    head = rig.start()
    config = rig.service.config
    other = commands.create_agent(rig.web, mode="implementer", task="Own separate PRs.")["job_id"]
    pr = pull(1500, head_repo=config.repo, base_repo=config.repo, author=author)
    rig.forgejo.pulls[pr.number] = pr
    rig.forgejo.branches[pr.head_ref] = pr.head_sha
    rig.web.register_pr_ownership(config.repo_key, pr, other)
    records = rig.service.work.records
    task = records.add_task(config.id, title="Retire stale PR", brief="Work", base=pr.base_ref, now=NOW, pr=pr.number)

    fields = {
        "title": "Close obsolete PR",
        "question": "May I close the obsolete PR?",
        "decision_needed": "",
        "evidence_refs": "[]",
    }
    if scope == "evidence_refs":
        fields[scope] = json.dumps([pr.html_url if state == "applied" else f"/pulls/{pr.number}"])
    else:
        fields[scope] = f"Close #{pr.number}?"
    cid = "consultation-to-close"
    option = _immediate_close_option(pr.number)
    options = [option, {"id": "keep", "label": "Keep open", "consequence": "Continue review.", "who_acts": "agent"}]
    with rig.web.db:
        rig.web.db.execute(
            "INSERT INTO consultation(id, job_id, session_id, title, question, decision_needed, evidence_refs, state, options) "
            "VALUES (:id, :job, :head, :title, :question, :decision_needed, :evidence_refs, 'awaiting_owner', :options)",
            dict(id=cid, job=config.id, head=head, options=json.dumps(options), **fields),
        )
    rig.web.answer_consultation_durable(
        job_id=config.id, consultation_id=cid, expected_revision=1, key="approval",
        option_id=option["id"], answered_by=principal,
    )
    with rig.web.db:
        rig.web.db.execute("UPDATE consultation SET state = ? WHERE id = ?", (state, cid))

    rig.ask(head, "close_pull", pr=pr.number, reason="Superseded.", consultation_id=cid)
    rig.tick(60, sweep=False)

    closed = rig.forgejo.pulls[pr.number]
    assert (closed.state, closed.merged) == ("closed", False)
    owner = rig.web.q.pr_owner(repo=config.repo_key, pr_number=pr.number)
    assert (owner.owner_job_id, owner.state) == (other, "closed")
    assert rig.forgejo.branch_head(pr.head_ref) == closed.head_sha == pr.head_sha
    assert records.task(config.id, task).state == "stopped"
    assert rig.forgejo.comments == [
        (pr.number, f"Closed by supervisor {config.id} (consultation {cid[:8]}, answered by {principal}): Superseded.")
    ]


@pytest.mark.parametrize(
    "option_id,option_overrides,message",
    [
        pytest.param(None, {}, "No, keep it open.", id="free-text-denial"),
        pytest.param("repair", {}, "", id="keep-repairing"),
        pytest.param("close-pr-1501", {"id": "close-pr-1501", "label": "Close PR #1501"}, "", id="wrong-pr"),
        pytest.param("close-pr-1500", {"who_acts": "director"}, "", id="director-acts"),
        pytest.param("close-pr-1500", {}, "Only after the replacement lands.", id="conditional-note"),
        pytest.param(
            "close-pr-1500", {"consequence": "Close only after the replacement lands."}, "", id="conditional-option",
        ),
    ],
)
def test_a_director_answer_that_does_not_unconditionally_authorize_closure(tmp_path: Path, option_id, option_overrides, message):
    rig = Rig(tmp_path)
    head = rig.start()
    config = rig.service.config
    pr = pull(1500, head_repo=config.repo, base_repo=config.repo, author="arrdem")
    rig.forgejo.pulls[pr.number] = pr
    cid = "consultation-to-close"
    options = [
        _immediate_close_option(pr.number) | option_overrides,
        {"id": "repair", "label": "Keep repairing", "consequence": "Leave the PR open.", "who_acts": "agent"},
    ]
    with rig.web.db:
        rig.web.db.execute(
            "INSERT INTO consultation(id, job_id, session_id, title, question, state, options) "
            "VALUES (?, ?, ?, 'Close or repair', 'What should we do with #1500?', 'awaiting_owner', ?)",
            (cid, config.id, head, json.dumps(options)),
        )
    rig.web.answer_consultation_durable(
        job_id=config.id, consultation_id=cid, expected_revision=1, key="director-answer", option_id=option_id,
        message=message, answered_by="director",
    )

    rig.ask(head, "close_pull", pr=pr.number, reason="Obsolete.", consultation_id=cid)
    rig.tick(60, sweep=False)

    assert rig.forgejo.pulls[pr.number] == pr
    assert not rig.forgejo.comments


@pytest.mark.parametrize(
    "case",
    [
        "human", "unrelated", "number-prefix", "other-url", "other-job", "awaiting_owner", "ignored", "expired",
        "old-revision", "wrong-role", "reply-message", "no-answer", "missing-principal", "fork", "closed",
    ],
)
def test_a_prime_refuses_unscoped_or_unauthorized_close_consultations(tmp_path: Path, case: str):
    rig = Rig(tmp_path)
    head = rig.start()
    config = rig.service.config
    pr = pull(
        1500, head_repo="other/fork" if case == "fork" else config.repo, base_repo=config.repo,
        author="arrdem" if case == "human" else config.login, state="closed" if case == "closed" else "open",
    )
    rig.forgejo.pulls[pr.number] = pr
    cid = "consultation-to-close"
    state = case if case in {"awaiting_owner", "ignored", "expired"} else "resolved"
    evidence = {
        "unrelated": "plan:retire-obsolete-work",
        "number-prefix": "#15000 and /pulls/15000",
        "other-url": "https://elsewhere/other/repo/pulls/1500",
    }.get(case, "/pulls/1500")
    principal = "apex:conv-approver" if case in {"human", "wrong-role"} else "director"
    decision = {
        "kind": "option",
        "question_revision": 1,
        "selected_option": _immediate_close_option(pr.number),
    }
    if case != "missing-principal":
        decision["answered_by"] = principal
    with rig.web.db:
        rig.web.db.execute(
            "INSERT INTO consultation(id, job_id, session_id, title, question, state, evidence_refs, decision) "
            "VALUES (?, ?, ?, 'Close obsolete PR', 'Can I close this?', ?, ?, ?)",
            (
                cid, "sv-other" if case == "other-job" else config.id, head, state, json.dumps([evidence]),
                json.dumps(decision),
            ),
        )
        if case != "no-answer":
            rig.web.q.insert_consultation_message(
                id="answer", consultation_id=cid, revision=0 if case == "old-revision" else 1,
                role="apex" if case == "human" else "owner", kind="reply" if case == "reply-message" else "option",
                body="{}", idempotency_key="answer",
            )
    refusal = {
        "fork": "must be in this job's repository",
        "closed": "is not open",
        "human": "selected without a note by the director$",
    }.get(case, "selected without a note by the director or a delegate")
    with pytest.raises(ValueError, match=refusal):
        asyncio.run(rig.service.work._carry_out(
            "close_pull", {"pr": pr.number, "reason": "Obsolete.", "consultation_id": cid}, NOW,
        ))
    assert rig.forgejo.pulls[pr.number] == pr
    assert not rig.forgejo.comments


@pytest.mark.parametrize("source", ["working branch", "task branch", "dispatch task", "stopped task"])
def test_a_prime_closes_legacy_pulls_only_with_job_local_evidence(tmp_path: Path, source: str):
    rig = Rig(tmp_path)
    head = rig.start()
    config = rig.service.config
    base = WORKING if source == "working branch" else config.trusted_ref
    head_ref = "arrdem/sv-netauth-1-task" if source == "task branch" else "arrdem/legacy-head"
    pr = pull(1500, base_ref=base, head_ref=head_ref, head_repo=config.repo, base_repo=config.repo)
    records = rig.service.work.records
    if source == "working branch":
        rig.ask(head, "create_branch", branch=base)
        rig.tick(60)
    if source in {"dispatch task", "stopped task"}:
        records.add_task(config.id, title="Legacy task", brief="Work", base=base, now=NOW, pr=pr.number)
    if source == "stopped task":
        records.close_task(config.id, 1, "stopped", "No longer working this PR", NOW)
    rig.forgejo.pulls[pr.number] = pr

    rig.ask(head, "close_pull", pr=pr.number, reason="Redundant.")
    rig.tick(300, sweep=False)

    assert rig.forgejo.pulls[pr.number].state == ("open" if source == "stopped task" else "closed")
    assert rig.web.q.pr_owner(repo=config.repo_key, pr_number=pr.number) is None
    if source == "dispatch task":
        assert records.task(config.id, 1).state == "stopped"


def test_a_pull_request_into_the_heads_branch_merges_when_approved_at_head_and_green(tmp_path: Path):
    rig = Rig(tmp_path)
    head = rig.start()
    rig.ask(head, "create_branch", branch=WORKING)
    rig.ask(head, "spawn_task", title="Task", brief="b", base=WORKING)
    rig.tick(60)
    branch = "arrdem/sv-netauth-1-task"
    repo = rig.service.config.repo
    rig.forgejo.pulls[1401] = pull(1401, head_ref=branch, base_ref=WORKING, head_repo=repo, base_repo=repo, author="claude")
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
    assert rig.dispatch.watches.q.dispatch_task(watch_id="sv-netauth", task=1).state == "merged"
    rig.settle(head)
    rig.tick(300)
    assert f"Merged #1401 into {WORKING}: approved at its head {sha(1401)[:10]} and CI warning." in rig.told(head)
    # It says where it landed: a squash merge makes a new commit the head never appears in.
    assert f"It landed on it as {rig.forgejo.branches[WORKING][:10]}." in rig.told(head)
    assert rig.forgejo.pulls[1402].state == "open"
    [event] = rig.web.topics.digest("sv-netauth", NOW + timedelta(seconds=300))
    assert (event["kind"], event["event_key"]) == ("pr_merged", "1401")


def test_external_merge_reports_landed_commit_and_finishes_work_on_the_pr(tmp_path: Path):
    rig = Rig(tmp_path)
    cfg = rig.web.storm_configuration("sv-netauth")
    rig.web.revise_storm_configuration(
        "sv-netauth",
        expected_revision=cfg["revision"],
        options={**cfg["options"], "rebase": {"automatic": False}},
        note="enable explicit rebases",
    )
    head = rig.start()
    rig.ask(head, "create_branch", branch=WORKING)
    rig.ask(head, "spawn_task", title="Task", brief="b", base=WORKING)
    rig.tick(60)
    [mender] = [launch["activation_id"] for launch in rig.runners.launched if launch["role"] == "mender"]
    pr = pull(
        1401, head_ref="arrdem/sv-netauth-1-task", base_ref=WORKING,
        base_repo=rig.service.config.repo, head_repo=rig.service.config.repo, head_sha="a" * 40,
    )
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
    rig.tick(200)
    [event] = rig.web.topics.digest("sv-netauth", NOW + timedelta(seconds=200))
    assert (event["kind"], event["event_key"]) == ("pr_merged", "1401")


def _assert_reuses_delivery_slot(rig: Rig, head: str, slot: int, after: int, *, span: int = 2) -> None:
    assert slot in rig.service.free_slots()
    rig.ask(head, "spawn_task", title="Next delivery", brief="Take the released slot.", base=WORKING)
    [activation] = rig.tick(after)["sweep"]["dispatched"]
    case = rig.service.work.tasks.cases.case(activation)
    assert (case.span, case.slot, case.state) == (span, slot, "running")
    assert slot not in rig.service.free_slots()


@pytest.mark.parametrize("merged", [False, True], ids=["closed", "merged"])
def test_external_terminal_receipt_releases_only_its_task_and_activation(tmp_path: Path, monkeypatch, merged: bool):
    rig = Rig(tmp_path, visible_hold=True)
    head = rig.start()
    _opened(rig, head)
    config, work = rig.service.config, rig.service.work
    rig.forgejo.review(1401, "claude-reviewer", "REQUEST_CHANGES", sha(1401))
    [activation] = rig.tick(120)["sweep"]["dispatched"]
    case = work.tasks.cases.case(activation)

    other = pull(
        1402, head_ref="arrdem/sv-netauth-2-other", base_ref=WORKING, head_repo=config.repo, base_repo=config.repo,
    )
    wrong_base = replace(other, number=1403, base_ref="trunk", labels=("wip",))
    rig.ask(head, "spawn_task", title="Other", brief="Unrelated delivery.", base=WORKING)
    [other_activation] = rig.tick(130)["sweep"]["dispatched"]
    rig.forgejo.pulls.update({other.number: other, wrong_base.number: wrong_base})
    rig.tick(135)
    assert work.records.task(config.id, 2).pr == other.number
    assert rig.service.store.pull_held(config.repo_key, 1401)
    assert case.slot not in rig.service.free_slots()

    terminal = rig.forgejo.pulls[1401]
    work.tasks.rebases.remember(1, terminal, terminal.base_sha, NOW)
    rig.forgejo.pulls[1401] = replace(
        terminal, state="closed", merged=merged, merge_commit_sha=sha(99) if merged else None,
    )
    rig.forgejo.pulls[1403] = replace(wrong_base, state="closed")
    monkeypatch.setattr(rig.forgejo, "close_pull", lambda *_: pytest.fail("terminal reads must not close a PR"))
    rig.tick(140)
    assert work.records.task(config.id, 1).state == ("merged" if merged else "stopped")
    assert activation not in rig.runners.summaries
    assert not rig.service.store.pull_held(config.repo_key, 1401)
    assert rig.checkout.slot(case.slot) in rig.checkout.removed
    assert work.records.task(config.id, 2).state == "open"
    assert other_activation in rig.runners.summaries
    assert rig.forgejo.pulls[1403].labels == ("wip",)
    [rebase] = rig.dispatch.watches.status(config.id)["rebases"]
    assert (rebase["pr"], rebase["state"]) == (1401, "cancelled")

    _assert_reuses_delivery_slot(rig, head, case.slot, 150, span=3)
    assert not rig.forgejo.merge_styles and not rig.forgejo.comments
    assert rig.forgejo.labelled.count(("remove", 1401, "wip")) == 1
    topics = rig.web.topics.digest(config.id, NOW + timedelta(seconds=150))
    assert [(topic["kind"], topic["event_key"]) for topic in topics] == ([("pr_merged", "1401")] if merged else [])


def _replay_museum_follow(rig: Rig, pr: int, phase: str, head_sha: str) -> dict:
    trace = rig.dispatch.watches.q.latest_decision_trace(
        watch_id=rig.service.job_id, chart=FOLLOW, entity_key=f"pr:{pr}", phase=phase,
    )
    assert trace is not None and trace.revision == head_sha
    evidence = json.loads(trace.observation_json)
    bound = rig.service.bound
    assert evidence["policy"]["applied_manifest_id"] == bound.manifest_id
    follow = SupervisorFollow(bound.bundle, bound.target, bound.rebase_conflict_phase, bound.manifest_id)
    decision, calls = follow.decide(evidence["facts"])
    assert decision.outcome() == evidence["outcome"] and calls == evidence["calls"]
    return decision.outcome()


def test_museum_1192_conflict_recovery_reuses_the_host_slot(tmp_path: Path, monkeypatch):
    rig = Rig(tmp_path, visible_hold=True, resolver=False)
    commands.attach_minion(
        rig.web, rig.service.job_id, "rebase", note="Enable managed restacks", instance_root=tmp_path
    )
    head = rig.start()
    assert "resolver" not in rig.service.bound.actors
    _opened(rig, head, 1192)
    config, work = rig.service.config, rig.service.work
    old = rig.forgejo.pulls[1192]
    blocked = replace(old, base_sha=sha(92), mergeable=False)
    rig.forgejo.pulls[1192] = blocked
    rig.forgejo.branches[WORKING] = blocked.base_sha
    rig.forgejo.review(1192, "claude-reviewer", "APPROVED", old.head_sha)
    monkeypatch.setattr(GitRebase, "prepare", lambda *_: ["conflict.md"])
    rig.tick(120)
    assert rig.forgejo.merge_styles == []
    assert work.records.task(config.id, 1).state == "open"

    [escalated] = rig.dispatch.watches.status(config.id)["rebases"]
    assert escalated["pr"] == 1192 and escalated["state"] == "escalated"
    assert _replay_museum_follow(rig, 1192, "prepared", old.head_sha)["effects"] == ["escalate"]
    rig.tick(125)
    [repair] = work.tasks.running()
    assert (repair.pr, repair.kind) == (1192, "follow_up")
    assert rig.service.store.pull_held(config.repo_key, 1192)
    assert repair.slot not in rig.service.free_slots()

    # Take the owner-repair path after a durable escalation. The publication
    # supersedes the failed pair; simply retrying its preparation would not.
    recovered = replace(rig.forgejo.pulls[1192], head_sha=sha(93), mergeable=True)
    rig.forgejo.pulls[1192] = recovered
    rig.checkout.descends.update({(old.base_sha, blocked.base_sha), (blocked.base_sha, recovered.head_sha)})
    rig.web.record_repair(
        command_id="museum-1192-repair",
        activation_id=repair.activation_id,
        span=1,
        outcome="pull_request",
        pr=1192,
        summary="Published a conflict resolution",
        root_cause="Working base moved",
        evidence=[],
    )
    rig.tick(126, sweep=False)
    assert not rig.service.store.pull_held(config.repo_key, 1192)
    # Green CI alone cannot carry the previous head's approval through the repair.
    rig.forgejo.ci_states[recovered.head_sha] = "success"
    rig.tick(130)
    assert rig.forgejo.merge_styles == []
    rig.forgejo.ci_states[recovered.head_sha] = "pending"
    rig.forgejo.review(1192, "claude-reviewer", "APPROVED", recovered.head_sha)
    rig.tick(140)
    assert rig.forgejo.merge_styles == []
    rig.forgejo.ci_states[recovered.head_sha] = "success"
    rig.tick(150)
    assert rig.forgejo.merged == [(1192, recovered.head_sha)]
    assert work.records.task(config.id, 1).state == "merged"
    assert not rig.service.store.pull_held(config.repo_key, 1192)
    _assert_reuses_delivery_slot(rig, head, repair.slot, 160)
    assert rig.forgejo.merge_styles == ["squash"]


def test_museum_1182_veto_allows_one_squash_then_reuses_the_host_slot(tmp_path: Path):
    rig = Rig(tmp_path, visible_hold=True)
    head = rig.start()
    _opened(rig, head, 1182)
    config, work = rig.service.config, rig.service.work
    old = rig.forgejo.pulls[1182]
    rig.forgejo.review(1182, "claude-reviewer", "APPROVED", old.head_sha)
    rig.forgejo.review(1182, "arrdem", "REQUEST_CHANGES", old.head_sha)
    [follow_up] = rig.tick(120)["sweep"]["dispatched"]
    case = work.tasks.cases.case(follow_up)
    assert rig.service.store.pull_held(config.repo_key, 1182)
    assert case.slot not in rig.service.free_slots()
    assert rig.forgejo.merge_styles == []

    rig.forgejo.review(1182, "arrdem", "COMMENT", old.head_sha)
    rig.tick(130)
    assert rig.forgejo.merge_styles == []
    fresh = replace(rig.forgejo.pulls[1182], head_sha=sha(82))
    rig.forgejo.pulls[1182] = fresh
    rig.web.record_repair(
        command_id="museum-1182-repair",
        activation_id=follow_up,
        span=1,
        outcome="pull_request",
        pr=1182,
        summary="Published an update",
        root_cause="Addressed review",
        evidence=[],
    )
    rig.tick(140, sweep=False)
    assert not rig.service.store.pull_held(config.repo_key, 1182)
    rig.forgejo.review(1182, "claude-reviewer", "APPROVED", fresh.head_sha)
    rig.tick(150)
    assert "land" not in _replay_museum_follow(rig, 1182, "landing", fresh.head_sha)["effects"]
    assert rig.forgejo.merge_styles == []
    assert work.records.task(config.id, 1).state == "open"

    rig.forgejo.review(1182, "arrdem", "APPROVED", fresh.head_sha)
    rig.tick(160)
    assert rig.forgejo.merged == [(1182, fresh.head_sha)]
    assert work.records.task(config.id, 1).state == "merged"
    _assert_reuses_delivery_slot(rig, head, case.slot, 170)
    assert rig.forgejo.merge_styles == ["squash"]


def test_external_merge_reconciles_reassigned_pull_after_observed_close(tmp_path: Path):
    rig = Rig(tmp_path, visible_hold=True)
    head = rig.start()
    _opened(rig, head)
    config, work = rig.service.config, rig.service.work
    number = 1401
    opened = rig.forgejo.pulls[number]
    rig.forgejo.pulls[number] = replace(opened, state="closed")
    assert rig.tick(120)["sweep"]["error"] is None
    assert work.records.task(config.id, 1).state == "stopped"
    closed_signature = work.records.signature(config.id, number)
    assert json.loads(closed_signature)[0] == "closed"

    rig.forgejo.pulls[number] = opened
    rig.ask(head, "spawn_task", title="Take over", brief="Work on the reopened PR.", base=WORKING, pr=number)
    [activation] = rig.tick(130)["sweep"]["dispatched"]
    case = work.tasks.cases.case(activation)
    assert (case.span, case.pr, case.kind, case.state) == (2, number, "follow_up", "running")
    assert rig.service.store.pull_held(config.repo_key, number)
    assert work.records.signature(config.id, number) == closed_signature

    rig.forgejo.pulls[number] = replace(opened, state="closed", merged=True, merge_commit_sha=sha(99))
    assert rig.tick(140)["sweep"]["error"] is None
    assert work.records.task(config.id, 1).state == "stopped"
    assert work.records.task(config.id, 2).state == "merged"
    assert work.tasks.cases.case(activation).state != "running" and activation not in rig.runners.summaries
    assert not rig.service.store.pull_held(config.repo_key, number)
    assert work.records.signature(config.id, number) == closed_signature

    _assert_reuses_delivery_slot(rig, head, case.slot, 150, span=3)
    assert rig.forgejo.merge_styles == []
    assert rig.forgejo.labelled.count(("remove", number, "wip")) == 1
    [receipt] = rig.web.topics.digest(config.id, NOW + timedelta(seconds=150))
    assert (receipt["kind"], receipt["event_key"]) == ("pr_merged", str(number))


def test_cross_job_control_cannot_dismiss_reviews_at_submission_or_dispatch(tmp_path: Path) -> None:
    rig = Rig(tmp_path, apex=True)
    head = rig.start()
    job = rig.service.config.id
    assert commands.has_cross_job_control(commands.job_settings(rig.web, job))

    rig.ask(head, "create_branch", branch=WORKING)
    rig.tick(60)
    config = rig.service.config
    assert rig.dispatch.watches.branch_owner(rig.web, config.repo_key, config.repo, WORKING) == job
    pr = pull(1401, base_ref=WORKING, head_repo=config.repo, base_repo=config.repo)
    rig.forgejo.pulls[pr.number] = pr
    rig.forgejo.review(pr.number, "critic", "REQUEST_CHANGES", pr.head_sha, "P1: Broken API.")

    payload = {"pr": pr.number, "reason": "Superseded"}
    refusal = "dismiss_review is for the prime that owns the pull request's target branch"
    with pytest.raises(ValueError, match=refusal):
        rig.ask(head, "dismiss_review", **payload)
    assert not rig.web.wq.pending_job_commands(job_id=job).fetchall()

    # The repository-scoped queue bypasses runner admission, so dispatch must refuse on its own.
    commands.submit_scoped_task_command(
        rig.web,
        dispatch_path=rig.dispatch_path,
        command_id="scoped-dismiss",
        job_id=job,
        action="dismiss_review",
        payload=payload,
    )
    rig.tick(120, sweep=False)
    assert any(
        row.text == f"The director asked dismiss_review (scoped-dismiss): refused: {refusal}"
        for row in rig.service.work.records.events(job)
    )
    [review] = rig.forgejo.reviews(pr.number)
    assert review.state == "REQUEST_CHANGES" and not review.dismissed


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
        rig.web.db.execute(
            "INSERT INTO consultation(id, job_id, session_id, title, question, state) "
            "VALUES ('apex-answer', 'sv-netauth', ?, 'Review', 'May I dismiss P0 on #1401?', 'awaiting_owner')",
            (head,),
        )
    rig.web.answer_consultation_durable(
        job_id="sv-netauth", consultation_id="apex-answer", expected_revision=1, key="apex-p0",
        message="Dismiss it.", answered_by="apex:conv-approver",
    )
    for index, identifier in enumerate(("wrong-storm", "expired", "ignored", "agent", "apex-answer")):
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
        assert rig.dispatch.watches.q.dispatch_task(watch_id="sv-netauth", task=number).state == "no_fix"
    assert rig.service.store.assignment_occupancy("sv-netauth").by_bucket["implementer"] == 0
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


@pytest.mark.parametrize("apex", [True, False], ids=["apex", "legacy"])
def test_a_supervisor_under_a_supervisor_runs_on_its_own_and_its_finish_is_heard(tmp_path: Path, monkeypatch, apex):
    rig = Rig(tmp_path, apex=apex)
    head = rig.start()
    parent = rig.service.job_id
    if apex:
        rig.ask(head, "spawn_supervisor", name="ledgers", title="Build the ledgers", goal="Build every missing ledger.")
        rig.tick(60)
        assert rig.runners.launched[0]["unsandboxed"] is True
    else:
        # An existing supervised child can predate the cross-job grant on the parent.
        commands.create_supervisor(
            rig.web, name="ledgers", title="Build the ledgers", goal="Build every missing ledger.",
            parent=parent, project=DEFAULT_PROJECT, readable=["/docs/book"],
        )
        rig.service.work.records.put_child(parent, "sv-ledgers", "running", NOW)
    child = rig.web.storm_configuration("sv-ledgers")
    assert child["revision"] == 1 and child["options"]["parent"] == "sv-netauth"
    assert "/docs/book" in child["options"]["readable"]  # it reads what its parent reads
    under = rig.make("sv-ledgers")
    rig.tick(70, service=under)
    [child_launch] = [launch for launch in rig.runners.launched if launch["task_ref"] == "goal:sv-ledgers"]
    assert not child_launch.get("unsandboxed")
    child_head = child_launch["activation_id"]
    assert "You answer to the prime sv-netauth" in rig.runners.prompts[child_head]
    summary = "All four ledgers exist."
    rig.ask(child_head, "finish", summary=summary)
    rig.tick(80, service=under)
    assert child_head not in rig.runners.summaries  # its runner was stopped
    rig.tick(90, service=under)
    assert not any(
        launch["task_ref"] == "goal:sv-ledgers" and launch["activation_id"] != child_head
        for launch in rig.runners.launched
    )  # a finished head is not restarted
    assert rig.web.job("sv-ledgers")["state"] == "done"
    [child_record] = rig.service.work.records.children(parent)
    assert (child_record.child, child_record.state) == ("sv-ledgers", "finished")

    monkeypatch.setenv("FIRESTORM_STATE", str(tmp_path / "web.sqlite3"))
    runtime = Runtime()
    with closing(runtime.store.db):
        for t in (100, 110):
            rig.settle(head)
            rig.tick(t)
            asyncio.run(runtime._deliver_pending_session_messages(head, rig.runners.messenger(head)))
    notices = [(key, text) for key, text in rig.runners.messages.get(head, []) if summary in text]
    assert len(notices) == 1, notices
    [(key, text)] = notices
    if apex:
        assert key.startswith("agent-wake:parent-notice:")
        assert f"Build the ledgers (sv-ledgers) is done. {summary}" in text
    else:
        assert key.startswith(f"wake:{parent}:")
        assert f"Prime sv-ledgers finished: {summary}" in text


def _save_session(tmp_path: Path, activation_id: str) -> None:
    saved = tmp_path / "activations" / activation_id / "pi-session"
    saved.mkdir(parents=True)
    (saved / "2026-11-27_abc123.jsonl").write_text("{}\n")


def test_a_changed_goal_redrives_the_head_on_a_fresh_session(tmp_path: Path):
    rig = Rig(tmp_path)
    head = rig.start()
    _save_session(tmp_path, head)
    cfg = rig.web.storm_configuration("sv-netauth")
    goal = "Merge partial migrations into the working branch as soon as CI there is green."
    rig.web.revise_storm_configuration(
        "sv-netauth",
        expected_revision=cfg["revision"],
        options={**cfg["options"], "goal": goal},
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
    repo = rig.service.config.repo
    rig.forgejo.pulls[1597] = pull(
        1597, head_ref="arrdem/ship-unused-tumble-01a21c2e", base_ref=adopted, head_repo=repo, base_repo=repo,
        author="claude", mergeable=False,
    )
    rig.forgejo.pulls[1608] = pull(
        1608, head_ref="arrdem/path-linked-handle-coverage-01a21c2e", base_ref=adopted, head_repo=repo, base_repo=repo,
        author="claude",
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
    assert rig.dispatch.watches.q.dispatch_task(watch_id="sv-netauth", task=2).state == "merged"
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
    rig.service.scheduler = Scheduler(policy_source=lambda: (1, "capacity(slots = 1)"))
    head = rig.start()
    rig.settle(head)
    rig.ask(head, "create_branch", branch=WORKING)
    rig.tick(10)
    repo = rig.service.config.repo
    rig.forgejo.pulls[1620] = pull(
        1620, head_ref="arrdem/previous", base_ref=WORKING, head_repo=repo, base_repo=repo, author="claude",
    )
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
    assert len(rig.web.wq.pending_job_commands(job_id="sv-netauth").fetchall()) == 0
    # The shared queue uses its first worker slot on the open PR despite earlier fresh requests.
    workers = [launch["task_ref"] for launch in rig.runners.launched if launch["role"] == "mender"]
    assert workers[0].startswith("span:3@") and len(workers) == 3
    resources = rig.service.resource_usage()
    assert resources["slots_used"] == 3
    assert resources["allocation"]["used"] == {"implementer": 2, "finisher": 1, "supervisor": 1}
    # Availability guidance rides along on an actionable wake, not routine PR status.
    work.records.event(work.config.id, "The director updated your subgoals.", NOW + timedelta(seconds=30))
    rig.settle(head)
    rig.tick(30)
    assert "4/4 assignment tokens in use" in rig.told(head)
    assert "Finish existing work first" in rig.told(head)


@pytest.mark.parametrize("pinned", [False, True])
@pytest.mark.parametrize("beneficiary, recipient", [("pull_takeover", "a finisher"), ("child_coordinator", "a prime")])
def test_allocation_wake_names_the_installed_last_token_recipient(tmp_path, monkeypatch, pinned, beneficiary, recipient):
    rig = Rig(tmp_path)
    head = rig.start()
    rig.ask(head, "create_branch", branch=WORKING)
    rig.tick(5)
    work = rig.service.work
    policy = agent.AssignmentPolicy.load(agent._load_host_policy()["assignment"] | {"last_token": beneficiary})
    monkeypatch.setattr(watch_config, "ASSIGNMENT_POLICY", policy)
    monkeypatch.setattr(supervise, "ASSIGNMENT_POLICY", policy)
    limits = policy.default_limits(2)
    config = replace(work.config, allocation=AssignmentAllocation(2, limits))
    bundle = None
    if pinned:
        old = (
            '{% if kind == "allocation" %}Pinned allocation.'
            "{% if reserved %} The pool reserves one token for a finisher.{% endif %}\n"
            "Pinned advice.{% endif %}"
        )
        key = digest(old)
        bundle = Bundle(manifest={"prompt_fragments": {"prime_wake": key}}, layers={key: old})
    rig.service.bound = replace(rig.service.bound, config=config, bundle=bundle)
    work.records.add_task(config.id, title="First", brief="b", base=WORKING, now=NOW)
    framing = "Pinned allocation." if pinned else "1/2 assignment tokens in use"
    advice = "Pinned advice." if pinned else "Finish existing work first."
    notice = f"The pool reserves one token for {recipient}."
    guidance = work._allocation_guidance()
    assert framing in guidance and advice in guidance
    assert notice in guidance
    assert guidance.count("The pool reserves one token") == 1
    work._require_token(policy.last_token.key)
    other = policy.task_bucket(has_pr=True) if beneficiary == "child_coordinator" else policy.child_bucket
    with pytest.raises(ValueError, match=f"the last free token is reserved for {recipient}"):
        work._require_token(other)

    # Deliver the changed allocation first; the next receipt wakes the head with
    # unchanged usage, so the reminder must come from the current-state summary.
    rig.settle(head)
    rig.ask(head, "create_branch", branch="trunk")
    rig.tick(10)
    assert advice in rig.runners.messages[head][-1][1]
    count = len(rig.runners.messages[head])
    rig.settle(head)
    rig.ask(head, "create_branch", branch=WORKING)
    rig.tick(20)
    assert len(rig.runners.messages[head]) == count + 1
    changes, present = rig.runners.messages[head][-1][1].split("What stands now:\n", 1)
    assert "already exists" in changes and framing not in changes
    summary = present.splitlines()[0]
    assert framing in summary and notice in summary
    assert advice not in present


def test_incident_takeover_bypasses_enqueue_but_honors_claimed_assignments(tmp_path: Path):
    rig = Rig(tmp_path, apex=True)
    head = rig.start()
    rig.ask(head, "create_branch", branch=WORKING)
    rig.tick(10)
    work, job = rig.service.work, rig.service.job_id
    repo = rig.service.config.repo
    rig.forgejo.pulls[1620] = pull(
        1620, head_ref="arrdem/existing", base_ref=WORKING, head_repo=repo, base_repo=repo, author="claude",
    )
    task = {"title": "Repair", "brief": "Fix the failing check.", "base": WORKING}
    for _ in range(3):
        rig.ask(head, "spawn_task", **task)
    rig.ask(head, "spawn_task", **task, pr=1620)

    # The broker sees full capacity both before the dispatcher takes the commands
    # and while their effects are in flight.
    for claim in (False, True):
        if claim:
            claimed = commands.take(rig.web, job)
            assert len(claimed) == 4
        with pytest.raises(ValueError, match="refused before queueing: no finisher token"):
            rig.ask(head, "spawn_task", **task, pr=1620)
    incident = task | {"pr": 1620, "incident_key": "check", "repair_path": "check.sh"}
    rig.ask(head, "spawn_task", **incident)
    with pytest.raises(ValueError, match="no finisher token"):
        asyncio.run(work._carry_out("spawn_task", incident, NOW))

    # Once the original takeover claim is released, the incident takes the last
    # token. Subsequent requests deduplicate even though all capacity is spoken for.
    [takeover] = [command for command in claimed if command["payload"].get("pr") == 1620]
    commands.settle(rig.web, takeover["id"])
    asyncio.run(work._carry_out("spawn_task", incident, NOW))
    duplicate = asyncio.run(work._carry_out("spawn_task", incident, NOW))
    assert "task 1 already owns this incident" in duplicate
    assert len(work.records.tasks(job)) == 1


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
    cfg = rig.web.storm_configuration("sv-netauth")
    manifest = {"mender": {"OP_SERVICE_ACCOUNT_TOKEN": "op-service-account", "ARTIFACTS_TOKEN": "artifacts"}}
    rig.web.revise_storm_configuration(
        "sv-netauth",
        expected_revision=cfg["revision"],
        options={**cfg["options"], "runner_secrets": manifest},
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
    assert "cold reader" in prompt and "comparative tradeoffs" in prompt


def _plan(tmp_path: Path, *lines: dict) -> None:
    plan = tmp_path / "ledgers" / "sv-netauth" / "plan.jsonl"
    plan.parent.mkdir(parents=True, exist_ok=True)
    plan.write_text(
        "".join(
            json.dumps({"v": 1, "ts": "2026-11-22T11:00:00.000Z", "by": "head:sv-netauth", **line}) + "\n"
            for line in lines
        )
    )


@pytest.fixture
def aliased_checkout_rig(tmp_path: Path) -> Rig:
    # Slots can inherit the dispatcher's short instance-root alias.
    instance = tmp_path / "instance"
    instance.mkdir()
    short = tmp_path / "fs"
    short.symlink_to(instance, target_is_directory=True)
    rig = Rig(instance)
    rig.checkout = FakeCheckout(rig.forgejo, short)
    return rig


def test_prime_prompt_names_the_mounted_checkout(aliased_checkout_rig, monkeypatch):
    rig = aliased_checkout_rig
    checkout = rig.checkout.root / "head"
    monkeypatch.setattr(Supervising, "_head_worktree", lambda *_args, **_kwargs: checkout)
    activation = rig.start()
    assert rig.runners.launched[-1]["cwd"] == checkout
    assert f"{checkout.resolve()} is a checkout of trunk" in rig.runners.prompts[activation]
    expected = f"Checkout: {checkout.resolve()} at trunk {TRUNK} (Git metadata is host-side)."
    assert expected in rig.runners.prompts[activation]
    receipt = rig.runners.root / "driver" / activation / CHECKOUT_PIN
    assert json.loads(receipt.read_text()) == expected


def test_spare_capacity_searches_the_highest_uncovered_ready_item_with_a_worker_running(aliased_checkout_rig, monkeypatch):
    rig = aliased_checkout_rig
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
    preamble, payload = rig.runners.prompts[search["activation_id"]].split("\n\n", 1)
    dossier = json.loads(payload)
    assert "checkout" in preamble
    slot, commit = rig.checkout.prepared[-1]
    assert commit == TRUNK
    assert search["cwd"] == rig.checkout.slot(slot)
    assert dossier["checkout"] == str(rig.checkout.slot(slot).resolve())
    assert (dossier["ref"], dossier["head"]) == (WORKING, TRUNK)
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


def test_requested_scout_and_spare_search_share_the_same_slot_limit(tmp_path: Path, monkeypatch):
    rig = Rig(tmp_path)
    head = rig.start()
    work = rig.service.work
    rig.forgejo.branches[WORKING] = TRUNK
    work.records.add_branch(work.config.id, WORKING, "trunk", TRUNK, NOW)
    items = [{"id": "offsets", "status": "ready", "done": "Normalize parser offsets."}]
    monkeypatch.setattr(type(work), "_plan_items", lambda _: items)
    for elapsed in range(10, 611, 60):
        rig.tick(elapsed)
    [spare] = [launch for launch in rig.runners.launched if launch["role"] == "search"]
    assert spare["task_ref"].startswith("spare-search:offsets@")

    rig.ask(head, "scout", question="Where are offsets chosen?")
    rig.tick(620)
    assert [launch for launch in rig.runners.launched if launch["role"] == "search"] == [spare]
    _search_result(rig, spare, {"kind": "none"})
    rig.tick(630)
    [search] = [launch for launch in rig.runners.launched if launch["task_ref"].startswith("scout:")]
    assert spare["activation_id"] in rig.runners.stopped
    assert search["cwd"] == spare["cwd"]


def test_scout_answers_on_wake_from_a_pinned_read_only_checkout(aliased_checkout_rig):
    rig = aliased_checkout_rig
    head = rig.start()
    work = rig.service.work
    commit = sha(42)
    rig.forgejo.branches[WORKING] = commit
    work.records.add_branch(work.config.id, WORKING, "trunk", commit, NOW)
    question = "Where does the parser choose its token offsets?"
    rig.ask(head, "scout", question=question, paths=["src/parser.py", "tests"], item="offsets")
    rig.tick(10)

    [scout] = [launch for launch in rig.runners.launched if launch["role"] == "search"]
    sid = scout["activation_id"]
    assert scout["task_ref"] == f"scout:1@{commit}"
    assert rig.checkout.prepared == [(0, commit)]
    assert scout["forge_file"] is None and scout["readable_paths"] == ()
    assert not any(key in scout for key in ("ledger_home", "actions_manifest"))
    assert scout["model_config"]["budget"]["max_elapsed_seconds"] <= 240
    assert not rig.dispatch.watches.assignment_occupancy(work.config.id).by_bucket["implementer"]
    preamble, payload = rig.runners.prompts[sid].split("\n\n", 1)
    assert "relative to `checkout`" in preamble
    assert json.loads(payload) == {
        "question": question,
        "paths": ["src/parser.py", "tests"],
        "item": "offsets",
        "ref": WORKING,
        "head": commit,
        "checkout": str(rig.checkout.slot(0).resolve()),
    }
    assert scout["cwd"] == rig.checkout.slot(0)
    assert not rig.web.continuation_commands(sid)

    # A dispatcher restart must neither lose the question nor start another runner.
    rig.service = rig.make(work.config.id)
    rig.ask(head, "scout", question=question)
    rig.ask(head, "scout", question="Where are parse errors normalized?")
    rig.settle(head)
    rig.tick(20)
    assert [launch for launch in rig.runners.launched if launch["role"] == "search"] == [scout]
    assert "Scout 1 is already running" in rig.told(head)
    assert "only one scout can be outstanding" in rig.told(head)

    answer = "src/parser.py:40 converts byte offsets to token offsets."
    _search_result(rig, scout, answer)
    rig.settle(head)
    rig.tick(30, sweep=False)
    assert "Scout 1 (offsets) answered" in rig.told(head)
    assert rig.told(head).count(answer) == 1
    assert sid in rig.runners.stopped
    rig.tick(40)
    assert rig.told(head).count(answer) == 1


@pytest.mark.parametrize(
    "payload",
    [
        {},
        {"question": "   "},
        {"question": "x" * 501},
        {"question": "two\nlines"},
        {"question": "where?", "paths": ["src"] * 9},
        {"question": "where?", "paths": ["x" * 301]},
        {"question": "where?", "paths": ["../private"]},
        {"question": "where?", "paths": ["/etc"]},
        {"question": "where?", "paths": ["src//parser.py"]},
        {"question": "where?", "item": "../item"},
    ],
)
def test_scout_refuses_unbounded_or_invalid_input(tmp_path: Path, payload: dict):
    rig = Rig(tmp_path)
    head = rig.start()
    with pytest.raises(ValueError, match="scout"):
        rig.ask(head, "scout", **payload)
    assert not rig.web.wq.pending_job_commands(job_id="sv-netauth").fetchall()


def test_scout_expires_while_worker_capacity_is_unavailable(tmp_path: Path):
    rig = Rig(tmp_path)
    policy = 'capacity(slots = 1)\ndef admit(request, usage):\n    return "workers held"\n'
    rig.service.scheduler = Scheduler(policy_source=lambda: (1, policy))
    head = rig.start()
    rig.ask(head, "scout", question="Where are offsets chosen?")
    rig.ask(head, "scout", question="Where are offsets chosen?")
    rig.ask(head, "scout", question="Where are tokens stored?")
    rig.settle(head)
    rig.tick(20)
    assert "Scout 1 is already queued" in rig.told(head)
    assert "only one scout can be outstanding" in rig.told(head)
    assert not any(launch["role"] == "search" for launch in rig.runners.launched)

    rig.settle(head)
    rig.tick(620)
    rig.tick(621, sweep=False)
    assert "Scout 1 expired" in rig.told(head)
    assert "no search slot opened" in rig.told(head)
    assert not any(launch["role"] == "search" for launch in rig.runners.launched)


@pytest.mark.parametrize("mode", ["checkout", "launch", "runner_lost", "timeout", "aborted", "oversized"])
def test_scout_reports_a_bounded_outcome_and_releases_its_slot(tmp_path: Path, monkeypatch, mode: str):
    rig = Rig(tmp_path)
    head = rig.start()

    def fail(*_args, **_kwargs):
        raise CheckoutError("private diagnostics")

    if mode == "checkout":
        monkeypatch.setattr(rig.checkout, "fetch_tracked", fail)
    elif mode == "launch":
        monkeypatch.setattr(rig.runners, "launch", fail)
    rig.ask(head, "scout", question="Where are offsets chosen?")
    rig.tick(10)
    if mode not in {"checkout", "launch"}:
        [search] = [launch["activation_id"] for launch in rig.runners.launched if launch["role"] == "search"]
        if mode == "runner_lost":
            del rig.runners.summaries[search]
        elif mode == "timeout":
            rig.runners.summaries[search]["budget"]["state"] = "exceeded"
        elif mode == "aborted":
            _search_result(rig, {"activation_id": search}, "Incomplete answer.", aborted=True)
        else:
            _search_result(rig, {"activation_id": search}, "answer " * 5000 + "too far")

    rig.settle(head)
    rig.tick(110, sweep=False)
    message = rig.told(head)
    if mode == "oversized":
        [event] = [row.text for row in rig.service.work.records.events("sv-netauth") if row.text.startswith("Scout 1 ")]
        assert len(event) <= 4000 and event.endswith("[Scout answer truncated]")
        assert "Scout 1 answered" in message and "too far" not in message
    else:
        assert f"Scout 1 {'expired' if mode == 'timeout' else 'failed'}" in message
        assert "private diagnostics" not in message and "Incomplete answer." not in message
    assert 0 in rig.service.free_slots()
    assert rig.service.work.searches.running() == []


def _search_result(rig: Rig, launch: dict, result: dict | str, *, aborted: bool = False) -> None:
    activation = launch["activation_id"]
    sequence = rig.web.console_session(activation)["runner_cursor"] + 1
    rig.web.append_runner_event(
        activation,
        {
            "activation_id": activation,
            "sequence": sequence,
            "type": "message_end",
            "message": {
                "role": "assistant",
                "stopReason": "stop",
                "content": [{"type": "text", "text": result if isinstance(result, str) else json.dumps(result)}],
            },
        },
    )
    rig.web.append_runner_event(
        activation,
        {"activation_id": activation, "sequence": sequence + 1, "type": "agent_settled", "aborted": aborted},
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


@pytest.mark.parametrize("awaits", ["orchestrator", "owner"])
def test_plan_reminders_account_for_capacity_and_the_block_revision(tmp_path: Path, monkeypatch, awaits):
    rig = Rig(tmp_path)
    rig.start()
    work = rig.service.work
    # This legacy prime has no pinned decision: exercise the packaged fallback.
    assert "prime_event_ambient" not in (rig.service.bound.target or {}).get("decisions", {})
    active, capacity = True, False
    monkeypatch.setattr(work, "_idle", lambda _head: not active)
    monkeypatch.setattr(work, "_has_free_implementer_capacity", lambda: capacity)
    queued = {"event": "queued", "item": "blocked-api", "depends": [], "done": "Settle the API."}
    blocked = {"event": "blocked", "item": "blocked-api", "blocker": "Need a decision.", "awaits": awaits}
    _plan(tmp_path, queued, blocked)

    def reminders(after):
        work._remind_plan(NOW + timedelta(hours=after))
        return [row.ambient for row in work.records.events(work.config.id) if "Your plan's blocked-api" in row.text]

    assert reminders(1) == [True]  # The first reminder is recorded without waking a full prime.
    capacity = True
    assert reminders(2) == [True]  # Ambient reminders still count toward the cadence.
    assert reminders(5) == [True, True]  # There is capacity now, but this revision was already raised.
    _plan(tmp_path, queued, blocked, blocked)
    assert reminders(6) == [True, True, False]  # A new revision with a free slot is actionable.
    active, capacity = False, False
    _plan(tmp_path, queued, blocked, blocked, blocked)
    assert reminders(7) == [True, True, False, False]  # Even without a slot, a genuinely idle prime hears it.


def test_a_second_starlark_pin_changes_the_same_plan_reminder_decision(tmp_path: Path, monkeypatch):
    rig = Rig(tmp_path, visible_hold=True)
    rig.start()
    work = rig.service.work
    bound = rig.service.bound
    decision = bound.target["decisions"][AMBIENT]
    assert decision["kind"] == "graph_ref"
    label = decision["label"]
    monkeypatch.setattr(work, "_idle", lambda _head: False)
    monkeypatch.setattr(work, "_has_free_implementer_capacity", lambda: True)
    _plan(
        tmp_path,
        {"event": "queued", "item": "blocked-api", "depends": [], "done": "Settle the API."},
        {"event": "blocked", "item": "blocked-api", "blocker": "Need a decision.", "awaits": "owner"},
    )
    work._remind_plan(NOW + timedelta(hours=1))  # Establish the revision's reminder history.
    work._remind_plan(NOW + timedelta(hours=5))
    default = work.records.events(work.config.id)[-1]
    assert default.ambient

    applied = read(tmp_path / "bundles" / bound.manifest_id.removeprefix("sha256:"))
    source = applied.layers[applied.manifest["modules"][label]]
    override = source.replace(
        "return not f.idle and (not f.has_free_slot or f.already_reminded)",
        'return not (f.item_id == "blocked-api" and f.awaits == "owner" and '
        'f.already_reminded and f.has_free_slot and not f.idle)',
    )
    assert source != override
    key = digest(override)
    bundle = replace(
        applied,
        manifest={**applied.manifest, "modules": {**applied.manifest["modules"], label: key}},
        layers={**applied.layers, key: override},
    )
    since = (NOW + timedelta(hours=4)).isoformat()
    same = replay_bundle(applied, tmp_path, since=since)
    assert same["counts"]["unchanged"] == 1, json.dumps(same)
    [receipt] = same["samples"]["unchanged"]
    assert receipt["decision_slot"] == AMBIENT and receipt["before"]["result"] is True
    assert receipt["after_policy"][0]["ref"] == decision
    shadow = replay_bundle(bundle, tmp_path, since=since)
    assert shadow["counts"]["outcome_changed"] == 1, json.dumps(shadow)
    [changed] = shadow["samples"]["outcome_changed"]
    assert changed["phase"] == "plan_reminder" and changed["after"]["result"] is False
    assert changed["after_policy"][0]["layer"] == key
    assert work.records.events(work.config.id)[-1] == default  # Shadow never enqueues a notice.

    rig.service.bound = replace(bound, bundle=bundle)
    work._remind_plan(NOW + timedelta(hours=9))
    custom = work.records.events(work.config.id)[-1]
    assert custom.seq > default.seq and custom.text == default.text and not custom.ambient


@pytest.mark.parametrize("merged", [True, False])
def test_unmanaged_integration_pr_only_wakes_on_actionable_status(tmp_path: Path, merged):
    rig = Rig(tmp_path)
    head = rig.start()
    work = rig.service.work
    rig.settle(head)
    rig.tick(10)  # Let the independent idle wake run before exercising PR status wakes.
    before = rig.told(head)
    pr = pull(1202, head_ref=WORKING, head_repo=DEFAULT_PROJECT["name"], base_repo=DEFAULT_PROJECT["name"])
    work.records.add_branch(work.config.id, WORKING, "trunk", pr.head_sha, NOW)
    rig.forgejo.pulls[pr.number] = replace(pr, mergeable=None)

    def report(after, status, *, ambient):
        rig.settle(head)
        rig.tick(after)
        event = [row for row in work.records.events(work.config.id) if row.text.startswith("#1202 ")][-1]
        assert status in event.text and bool(event.ambient) is ambient

    rig.forgejo.ci_states[pr.head_sha] = "pending"
    report(20, "CI pending; mergeability is still being checked", ambient=True)
    rig.forgejo.pulls[pr.number] = pr
    rig.forgejo.ci_states[pr.head_sha] = "success"
    report(30, "CI success", ambient=True)
    assert rig.told(head) == before

    rig.forgejo.ci_states[pr.head_sha] = "failure"
    report(40, "CI failure", ambient=False)
    told = rig.told(head)[len(before):]
    assert "CI pending" in told and "CI success" in told and "CI failure" in told
    rig.forgejo.ci_states[pr.head_sha] = "error"
    report(50, "CI error", ambient=False)
    rig.forgejo.ci_states[pr.head_sha] = "success"
    rig.forgejo.pulls[pr.number] = replace(pr, mergeable=False)
    report(60, "conflicts with its base", ambient=False)
    rig.forgejo.pulls[pr.number] = replace(pr, mergeable=True)
    rig.forgejo.review(pr.number, "reviewer", "APPROVED", pr.head_sha)
    report(70, "reviewer APPROVED", ambient=False)
    rig.forgejo.pulls[pr.number] = replace(pr, state="closed", merged=merged)
    report(80, "is merged" if merged else "is closed", ambient=False)


def test_a_failed_pr_status_decision_leaves_the_update_available_for_retry(tmp_path: Path, monkeypatch):
    rig = Rig(tmp_path)
    rig.start()
    work = rig.service.work
    pr = pull(1202, head_ref=WORKING, head_repo=DEFAULT_PROJECT["name"], base_repo=DEFAULT_PROJECT["name"])
    work.records.add_branch(work.config.id, WORKING, "trunk", pr.head_sha, NOW)
    rig.forgejo.pulls[pr.number] = pr
    rig.forgejo.ci_states[pr.head_sha] = "failure"

    evaluate = RuleRuntime.evaluate

    def broken_policy(host, ref, *args):
        if ref["name"] == "prime_event_ambient":
            raise RuntimeError("invalid pinned wake decision")
        return evaluate(host, ref, *args)

    with monkeypatch.context() as patch:
        patch.setattr(RuleRuntime, "evaluate", broken_policy)
        with pytest.raises(RuntimeError, match="invalid pinned wake decision"):
            asyncio.run(work._follow_pulls(NOW))

    assert work.records.signature(work.config.id, pr.number) is None
    asyncio.run(work._follow_pulls(NOW))
    asyncio.run(work._follow_pulls(NOW))
    [event] = [row for row in work.records.events(work.config.id) if row.text.startswith("#1202 ")]
    assert "CI failure" in event.text and not event.ambient


def _apply_bundle(instance: Path, tmp_path: Path, prime: str, *, visible_hold: bool = False, resolver: bool = True) -> None:
    """The Contact Light bundle applied to an instance: the job under test is a storm invoked from its prime."""

    project = tmp_path / f"stormfile-{prime}"
    shutil.copytree(
        Path(__file__).parent / "fixtures" / "stormfile" / "contact_light", project, copy_function=shutil.copyfile
    )
    stormfile = project / "Stormfile"
    if visible_hold:
        source = "\n".join(line for line in stormfile.read_text().splitlines() if '"EMB_TOKEN"' not in line)
        stormfile.write_text(
            source.replace('name = "cl-tasks",', 'name = "cl-tasks",\n    visible_follow_up_hold = True,') + "\n"
        )
    if not resolver:
        stormfile.write_text(
            stormfile.read_text().replace('name = "cl-rebase",', 'name = "cl-rebase",\n    resolver = None,')
        )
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
    seed_review_job(rig.web)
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


def test_forgejo_label_operations_use_the_numeric_timeline_label(monkeypatch):
    forge = Forgejo("https://forge.example", "o/r", "fixture-token")
    calls = []

    def call(method, path, *, query=None, body=None):
        calls.append((method, path, body))
        if path.endswith("/timeline"):
            return [
                {"id": 6, "type": "comment", "body": "1"},
                {"id": 7, "type": "label", "label": {"id": 9}, "user": {"login": "author"}, "body": "1"},
                {"id": 8, "type": "label", "label": {"id": 9}, "user": {"login": "human"}, "body": ""},
            ]
        return None

    monkeypatch.setattr(forge, "_call", call)
    assert forge.label_events(3, 9) == [(7, "author", True), (8, "human", False)]
    forge.add_label(3, 9)
    forge.remove_label(3, 9)
    assert calls == [
        ("GET", "/repos/o/r/issues/3/timeline", None),
        ("POST", "/repos/o/r/issues/3/labels", {"labels": [9]}),
        ("DELETE", "/repos/o/r/issues/3/labels/9", None),
    ]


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
    row = rig.dispatch.watches.q.dispatch_ci_rerun(watch_id=config.id, pr=owned.number, head_sha=owned.head_sha)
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


def _needs_follow_up(rig: Rig, *, visible_hold: bool = True) -> None:
    _opened(rig, rig.start())
    assert rig.service.config.policy.visible_follow_up_hold == visible_hold
    assert not rig.forgejo.labelled  # No visible hold on the first turn.
    rig.forgejo.review(1401, "claude-reviewer", "REQUEST_CHANGES", sha(1401))


@pytest.mark.parametrize("draft,title", [(True, "Draft repair"), (False, "WIP: repair")])
def test_draft_follow_up_parks_without_admission_and_resumes_when_ready(tmp_path: Path, draft, title):
    rig = Rig(tmp_path, visible_hold=True)
    _needs_follow_up(rig)
    pr = rig.forgejo.pulls[1401]
    rig.forgejo.pulls[1401] = replace(pr, draft=draft, title=title)
    work = rig.service.work
    cases = work.tasks.cases.for_span(work.config.id, 1)
    for seconds in (120, 180, 240):
        result = rig.tick(seconds)
        assert not result.get("admission_failed")
        assert result["sweep"]["dispatched"] == []
    assert work.tasks.cases.for_span(work.config.id, 1) == cases
    assert rig.forgejo.labelled == []
    [obs] = rig.service.store.q.mend_observations(watch_id=work.config.id).fetchall()
    assert obs.turn == "director"
    assert rig.service.store.assignment_occupancy(work.config.id).by_bucket["finisher"] == 0
    [event] = [row for row in work.records.events(work.config.id) if "draft/WIP" in row.text]
    assert "Task 1" in event.text and "#1401" in event.text and not event.ambient

    rig.forgejo.pulls[1401] = pr
    assert len(rig.tick(300)["sweep"]["dispatched"]) == 1
    assert rig.forgejo.labelled == [("add", 1401, "wip")]


@pytest.mark.parametrize("pinned,stale_listing", [(False, True), (True, False), (True, True)])
def test_follow_up_parks_on_live_draft_refusal(tmp_path: Path, monkeypatch, pinned: bool, stale_listing: bool):
    rig = Rig(tmp_path, visible_hold=not pinned)
    _needs_follow_up(rig, visible_hold=not pinned)
    if pinned:
        definition = json.loads(StateChart.from_defs("mend_turn.star").definition)
        definition["source"] = definition["source"].replace(
            'action = "start_follow_up", visible_hold = policy.visible_follow_up_hold',
            'action = "start_follow_up", visible_hold = True',
        )
        rig.service.bound = replace(
            rig.service.bound, turn_chart=StateChart.from_source(chart_name="mend_turn", **definition)
        )
    work = rig.service.work
    cases = work.tasks.cases.for_span(work.config.id, 1)
    pr = rig.forgejo.pulls[1401]
    if stale_listing:
        listed = rig.forgejo.open_pulls()
        monkeypatch.setattr(rig.forgejo, "open_pulls", lambda: listed)
    rig.forgejo.pulls[1401] = replace(pr, draft=True)

    result = rig.tick(120)
    [refused] = result["admission_failed"]
    assert "draft/WIP" in refused["reason"]
    [obs] = rig.service.store.q.mend_observations(watch_id=work.config.id).fetchall()
    assert obs.turn == "director"
    for seconds in (180, 240):
        result = rig.tick(seconds)
        assert not result.get("admission_failed")
        assert result["sweep"]["dispatched"] == []
    assert work.tasks.cases.for_span(work.config.id, 1) == cases
    assert rig.forgejo.labelled == []
    assert rig.service.store.assignment_occupancy(work.config.id).by_bucket["finisher"] == 0
    [wake] = [row for row in work.records.events(work.config.id) if "draft/WIP" in row.text]
    assert not wake.ambient and "mark it ready" in wake.text

    rig.forgejo.pulls[1401] = pr
    assert len(rig.tick(300)["sweep"]["dispatched"]) == 1
    assert rig.forgejo.labelled == [("add", 1401, "wip")]


@pytest.mark.parametrize("replacement", [False, True])
def test_visible_follow_up_hold_releases_only_its_own_addition(tmp_path: Path, replacement: bool):
    rig = Rig(tmp_path, visible_hold=True)
    _needs_follow_up(rig)
    launch = rig.runners.launch

    def check_hold(**kwargs):
        if kwargs["role"] == "mender":
            assert rig.forgejo.pulls[1401].labels == ("wip",)
            assert rig.service.store.pull_held(rig.service.config.repo_key, 1401)
        return launch(**kwargs)

    rig.runners.launch = check_hold
    [follow_up] = rig.tick(120)["sweep"]["dispatched"]
    assert rig.forgejo.labelled == [("add", 1401, "wip")]
    assert "acquired the Forgejo `wip` label" in rig.runners.prompts[follow_up]
    assert "pull request body describes the current patch" in rig.runners.prompts[follow_up]
    rig.runners.refuse_until_settled = True
    rig.forgejo.pulls[1401] = replace(rig.forgejo.pulls[1401], head_sha=sha(1402))
    rig.web.record_repair(
        command_id="f1",
        activation_id=follow_up,
        span=1,
        outcome="pull_request",
        pr=1401,
        summary="Addressed the review.",
        root_cause="c",
        evidence=[],
    )
    rig.tick(130, sweep=False)
    assert follow_up in rig.service.stopping
    assert rig.forgejo.pulls[1401].labels == ("wip",)
    if replacement:
        # Even another addition by the same shared identity is not the one this activation owns.
        rig.forgejo.remove_label(1401, "wip")
        rig.forgejo.add_label(1401, "wip")
    writes = len(rig.forgejo.labelled)
    rig.settle(follow_up)
    rig.tick(140)
    assert rig.forgejo.pulls[1401].labels == (("wip",) if replacement else ())
    assert rig.forgejo.labelled[writes:] == ([] if replacement else [("remove", 1401, "wip")])
    assert not rig.service.store.pull_held(rig.service.config.repo_key, 1401)


def test_visible_follow_up_refuses_an_existing_hold_even_on_shutdown(tmp_path: Path):
    rig = Rig(tmp_path, visible_hold=True)
    _needs_follow_up(rig)
    rig.forgejo.add_label(1401, "wip")
    # A stale external hold is still someone else's; neither admission nor lease expiry takes it.
    rig.tick(24 * 3600)
    assert len([launch for launch in rig.runners.launched if launch["role"] == "mender"]) == 1
    rig.web.set_job_state(rig.service.job_id, "stopped")
    rig.tick(24 * 3600 + 1)
    assert rig.forgejo.labelled == [("add", 1401, "wip")]
    assert rig.forgejo.pulls[1401].labels == ("wip",)


@pytest.mark.parametrize("lost_reply", [False, True])
def test_visible_follow_up_releases_the_hold_when_launch_fails(tmp_path: Path, lost_reply: bool, monkeypatch):
    rig = Rig(tmp_path, visible_hold=True)
    _needs_follow_up(rig)
    if lost_reply:
        add_label = rig.forgejo.add_label

        def fail_after_add(number, label):
            add_label(number, label)
            raise ForgejoError("lost the reply after adding the label")

        monkeypatch.setattr(rig.forgejo, "add_label", fail_after_add)
    else:
        launch = rig.runners.launch

        def fail_at_launch(**kwargs):
            if kwargs["role"] == "mender":
                assert rig.forgejo.pulls[1401].labels == ("wip",)
                raise ValueError("runner failed to launch")
            return launch(**kwargs)

        monkeypatch.setattr(rig.runners, "launch", fail_at_launch)
    assert rig.tick(120)["sweep"]["dispatched"] == []
    assert rig.forgejo.labelled == [("add", 1401, "wip"), ("remove", 1401, "wip")]
    assert not rig.service.store.pull_held(rig.service.config.repo_key, 1401)


def test_visible_hold_error_does_not_consume_a_handed_in_pr_brief(tmp_path: Path, monkeypatch):
    rig = Rig(tmp_path, visible_hold=True)
    head = rig.start()
    rig.ask(head, "create_branch", branch=WORKING)
    rig.tick(10)
    repo = rig.service.config.repo
    rig.forgejo.pulls[1401] = pull(
        1401, head_ref="arrdem/existing-patch", base_ref=WORKING, head_repo=repo, base_repo=repo
    )
    rig.forgejo.ci_states[sha(1401)] = "success"
    rig.ask(head, "spawn_task", title="Finish", brief="Update the examples.", base=WORKING, pr=1401)
    events = rig.forgejo.label_events
    reads = []

    def fail_once(number, label_id):
        reads.append(number)
        if len(reads) == 1:
            raise ForgejoError("temporary timeline error")
        return events(number, label_id)

    monkeypatch.setattr(rig.forgejo, "label_events", fail_once)
    first = rig.tick(20)
    assert first["sweep"]["dispatched"] == []
    [failure] = first["admission_failed"]
    assert "temporary timeline error" in failure["reason"]
    assert reads == [1401] and rig.forgejo.labelled == []
    assert not rig.service.store.pull_held(rig.service.config.repo_key, 1401)
    [follow_up] = rig.tick(30)["sweep"]["dispatched"]
    assert rig.forgejo.labelled == [("add", 1401, "wip")]
    assert "Update the examples." in rig.runners.prompts[follow_up]
    assert "Your prime handed you this pull request to finish" in rig.runners.prompts[follow_up]
    rejected, started = rig.service.work.tasks.cases.for_span(rig.service.job_id, 1)
    assert (rejected.state, started.state, started.needs) == ("admission_failed", "running", "brief")


def test_visible_follow_up_does_not_claim_a_concurrent_external_addition(tmp_path: Path, monkeypatch):
    rig = Rig(tmp_path, visible_hold=True)
    _needs_follow_up(rig)
    add = rig.forgejo.add_label

    def external_addition(number, label):
        # Someone puts the label on just before Forgejo processes the mender's idempotent POST.
        rig.forgejo.login = "human"
        try:
            add(number, label)
        finally:
            rig.forgejo.login = "claude"
        add(number, label)

    monkeypatch.setattr(rig.forgejo, "add_label", external_addition)
    assert rig.tick(120)["sweep"]["dispatched"] == []
    assert rig.forgejo.pulls[1401].labels == ("wip",)
    assert all(write[0] == "add" for write in rig.forgejo.labelled)
    assert not rig.service.store.pull_held(rig.service.config.repo_key, 1401)


def test_visible_follow_up_retries_release_after_retirement_and_restart(tmp_path: Path, monkeypatch):
    rig = Rig(tmp_path, visible_hold=True)
    _needs_follow_up(rig)
    [follow_up] = rig.tick(120)["sweep"]["dispatched"]
    remove = rig.forgejo.remove_label

    def unavailable(*args):
        raise ForgejoError("Forgejo is unavailable")

    monkeypatch.setattr(rig.forgejo, "remove_label", unavailable)
    rig.web.set_job_state(rig.service.job_id, "stopped")
    rig.tick(130)
    assert follow_up in rig.runners.stopped
    assert follow_up in rig.service.unreleased
    assert rig.forgejo.pulls[1401].labels == ("wip",)
    monkeypatch.setattr(rig.forgejo, "remove_label", remove)
    rig.service = rig.make(rig.service.job_id)
    rig.tick(140)
    assert rig.forgejo.labelled == [("add", 1401, "wip"), ("remove", 1401, "wip")]
    assert not rig.service.store.pull_held(rig.service.config.repo_key, 1401)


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
    assert rig.dispatch.watches.q.dispatch_task(watch_id="sv-netauth", task=1).state == "no_change"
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
    assert rig.dispatch.watches.q.dispatch_task(watch_id="sv-netauth", task=1).state == "open"


@pytest.mark.parametrize("allow_new_tests", [False, True])
def test_implementer_launch_and_follow_up_receive_latest_director_overrides(tmp_path: Path, allow_new_tests: bool):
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
    rig.ask(
        head,
        "spawn_task",
        title="Adapter",
        brief="Keep the adapter exception.",
        base=WORKING,
        allow_new_tests=allow_new_tests,
    )
    rig.tick(60)
    [first] = [launch["activation_id"] for launch in rig.runners.launched if launch["role"] == "mender"]
    source = rig.service.work.tasks.repair_source
    _, (item,) = source.items.open_spans("trunk")
    assert source.test_policy(item) == ("open" if allow_new_tests else "existing_first")
    assert source.wake_on_director_turn
    assert source.new_offer_limit(replace(rig.service.config.policy, max_open_pull_requests=1)) is None
    assert (source.assignment_of(1).origin_task, source.assignment_of(1).base_ref) == (1, WORKING)
    assert "Keep existing tests only." in rig.runners.prompts[first]
    assert "Keep the explicit adapter exception." in rig.runners.prompts[first]
    repo = rig.service.config.repo
    pr = pull(
        1401, head_ref="arrdem/sv-netauth-1-adapter", base_ref=WORKING, head_repo=repo, base_repo=repo, author="claude",
    )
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
    result = rig.tick(90, sweep=False)
    assert [(row["state"], row["pr"]) for row in result["collected"]] == [("opened", 1401)]
    assert source.pr_of(1) == 1401
    direct("follow-up-direction", "For #1401, the exception still stands.")
    rig.forgejo.review(1401, "claude-reviewer", "REQUEST_CHANGES", pr.head_sha, "P1: Revert the exception.")
    rig.tick(120)
    [follow_up] = [
        launch["activation_id"] for launch in rig.runners.launched if launch["task_ref"] == f"span:1@{pr.head_sha}"
    ]
    prompt = rig.runners.prompts[follow_up]
    assert prompt.index("For #1401, the exception still stands.") < prompt.index("P1: Revert the exception.")
    assert "no_fix" in prompt and "dismiss_review" in prompt
    assert "check symmetric paths" in prompt
    assert "Verify the fix under the task’s test policy above." in prompt
    assert ("permits focused new regression or unit tests" in prompt) == allow_new_tests
    assert ("This task uses existing test coverage." in prompt) != allow_new_tests


def test_untagged_task_consultation_does_not_reach_an_unrelated_implementer(tmp_path: Path, monkeypatch):
    rig = Rig(tmp_path)
    head = rig.start()
    job = "sv-netauth"
    rig.ask(head, "create_branch", branch=WORKING)
    rig.ask(head, "spawn_task", title="Adapter", brief="Update the adapter.", base=WORKING)
    rig.tick(60)
    [first] = [launch["activation_id"] for launch in rig.runners.launched if launch["role"] == "mender"]

    monkeypatch.setenv("FIRESTORM_STATE", str(tmp_path / "web.sqlite3"))
    monkeypatch.setenv("FIRESTORM_INSTANCE_ROOT", str(tmp_path))
    runtime = Runtime()
    task_direction = "Allow a one-time push for PR #1401."
    standing_direction = "Keep the compatibility shim across this storm."
    with closing(runtime.store.db):
        for session, direction in ((first, task_direction), (head, standing_direction)):
            consultation_id = asyncio.run(
                runtime.question(
                    job,
                    "Permission",
                    f"Should we do this: {direction}",
                    session_id=session,
                    details={
                        "decision_needed": direction,
                        "understanding": "The default does not authorize this.",
                        "unresolved_reason": "The director must choose.",
                        "options": [
                            {"id": "allow", "label": direction, "consequence": "Proceed.", "recommended": True},
                            {"id": "deny", "label": "Leave the default", "consequence": "Do not proceed."},
                        ],
                    },
                )
            )
            rig.web.answer_consultation_durable(
                job_id=job,
                consultation_id=consultation_id,
                expected_revision=1,
                key=f"answer-{session}",
                option_id="allow",
            )

    rig.ask(head, "spawn_task", title="Unrelated", brief="Update the docs.", base=WORKING)
    rig.tick(120)
    [second] = [launch["activation_id"] for launch in rig.runners.launched if launch["task_ref"].startswith("span:2@")]
    prompt = rig.runners.prompts[second]
    assert standing_direction in prompt
    assert task_direction not in prompt
