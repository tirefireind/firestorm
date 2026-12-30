"""Dispatcher registry and admission across watch I/O and terminal transitions."""

from __future__ import annotations

import argparse
import asyncio
import json
import subprocess
from contextlib import ExitStack, closing
from dataclasses import replace
from datetime import timedelta
from functools import partial
from pathlib import Path
from threading import Event
from types import SimpleNamespace
from typing import Any

import pytest
from job_fixtures import review_graph, review_source, seed_graph_job
from watch_rig import NOW, FakeCheckout, FakeForgejo, Runners, pull, sha

from firestorm.driver import main
from firestorm.driver.scheduler import DispatchStore
from firestorm.driver.watches import WatchDispatch
from firestorm.plugins.forgejo import ForgejoError
from firestorm.runtime.runner_client import DriverClient
from firestorm.runtime.runner_host import RunnerHost
from firestorm.store import Store
from firestorm.watch import commands
from firestorm.watch.audit import SLOT, ResourceAudit
from firestorm.watch.review import Reviewing
from firestorm.watch.scheduler import Request, Scheduler
from firestorm.watch.service import WatchService
from firestorm.watch.spare_search import SpareSearches


def test_file_wake_during_tick_skips_the_dispatcher_sleep(tmp_path: Path) -> None:
    wake = tmp_path / "dispatch.wake"
    before = main._wake_version(wake)
    commands.wake_dispatcher(tmp_path)

    class NoWait(asyncio.Event):
        async def wait(self) -> bool:
            pytest.fail("dispatcher slept through a pending file signal")

    asyncio.run(main._sleep_or_wake(wake, 5, before, NoWait()))


def test_in_process_wake_interrupts_dispatcher_sleep(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    # Make the file poll too slow to satisfy the test either.
    monkeypatch.setattr(main, "_WAKE_FILE_POLL_INTERVAL", 300)

    async def exercise() -> None:
        waiting = asyncio.Event()

        class ObservedEvent(asyncio.Event):
            async def wait(self) -> bool:
                waiting.set()
                return await super().wait()

        ready = ObservedEvent()
        wake = tmp_path / "dispatch.wake"
        sleeping = asyncio.create_task(main._sleep_or_wake(wake, 300, 0, ready))
        await asyncio.wait_for(waiting.wait(), timeout=2)
        ready.set()
        await asyncio.wait_for(sleeping, timeout=2)
        # A completion during a tick is sticky until the next tick starts.
        await asyncio.wait_for(main._sleep_or_wake(wake, 300, 0, ready), timeout=2)
        assert not wake.exists()

    asyncio.run(exercise())


class Rig:
    def __init__(self, root: Path, stack: ExitStack) -> None:
        self.root = root
        self.web_path = root / "web.sqlite3"
        self.dispatch_path = root / "dispatch.sqlite3"
        self.web = Store(self.web_path)
        stack.callback(self.web.db.close)
        self.store = DispatchStore(self.dispatch_path)
        stack.callback(self.store.db.close)
        project = root / "project"
        subprocess.run(["git", "init", "-q", "-b", "trunk", str(project)], check=True)
        subprocess.run(
            ["git", "-C", str(project), "remote", "add", "origin", "https://forge.example/o/r.git"], check=True
        )
        self.web.add_project(path=str(project))
        self.runners = Runners(root)
        self.forge = FakeForgejo([])
        self.forge.login = "claude"
        self.review_forges: dict[str, FakeForgejo] = {}
        self.checkout = FakeCheckout(self.forge, root)
        self.scheduler = Scheduler()
        # Review admission checks age again at grant time; use the same clock as the fake pulls and sweeps.
        self.scheduler.grant = partial(self.scheduler.grant, now=NOW)
        self.calls: list[str] = []
        self.stall: str | None = None
        self.stall_start: str | None = None
        self.fail_start = False
        self.entered = Event()
        self.release = Event()
        self.dispatch = WatchDispatch(self.web, self.store, self.scheduler, self.service)

    def service(self, job_id: str, scheduler: Scheduler, stack: ExitStack) -> WatchService:
        web = Store(self.web_path, migrate=False)
        stack.enter_context(closing(web.db))
        dispatch = DispatchStore(self.dispatch_path, migrate=False)
        stack.enter_context(closing(dispatch.db))
        rig = self

        class ObservedWatch(WatchService):
            async def run_once(self, **kwargs: Any) -> dict[str, Any]:
                rig.calls.append(self.job_id)
                if self.job_id == rig.stall:
                    rig.entered.set()
                    rig.release.wait()  # Deliberately synchronous, like a Git subprocess.
                    return {"collected": [], "sweep": None}
                return await super().run_once(now=NOW, **kwargs)

        class ObservedCheckout(FakeCheckout):
            def fetch(self, *args: Any, **kwargs: Any):
                if job_id == rig.stall_start:
                    rig.entered.set()
                    rig.release.wait()
                    if rig.fail_start:
                        raise RuntimeError("test checkout failed")
                return super().fetch(*args, **kwargs)

        forge = self.review_forges.get(job_id, self.forge)
        checkout = ObservedCheckout(forge, self.root) if job_id in self.review_forges else self.checkout
        return ObservedWatch(
            job_id,
            store=dispatch.watches,
            web_store=web,
            manager=self.runners,
            instance_root=self.root,
            scheduler=scheduler,
            environ={"FIRESTORM_AUTHOR_TOKEN": "test-only", "FIRESTORM_REVIEWER_TOKEN": "test-only"},
            forge=lambda _config, _token: forge,
            checkout=lambda _config, _root: checkout,
            driver=self.runners.driver,
            messenger=self.runners.messenger,
        )

    def conversation(self) -> str:
        return commands.create_agent(self.web, mode="investigate", task="Inspect the checkout.")["job_id"]

    def review(self, job_id: str, number: int) -> str:
        # The reviewed pull and the watch must agree on the repository at publication.
        seed_graph_job(self.web, job_id, job_id, "forgejo:o/r", review_graph(review_source(), name=job_id))
        self.review_forges[job_id] = FakeForgejo([pull(number)])
        return job_id

    async def finish_pass(self, job_id: str) -> None:
        pending = self.dispatch.workers[job_id].pending
        if pending is not None:  # Another watch's refresh might already have harvested this pass.
            await asyncio.wrap_future(pending)
            self.dispatch.refresh()

    async def admit(self, job_id: str) -> dict[str, Any]:
        assert await self.dispatch.grant() == []  # The worker callback was queued, not awaited.
        assert self.dispatch.workers[job_id].pending is not None, self.scheduler.waiting
        await self.finish_pass(job_id)
        [started] = await self.dispatch.grant()
        assert started["job"] == job_id and started["activation_id"] is not None, started
        return started


def test_auth_file_change_interrupts_dispatcher_sleep(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("PI_CODING_AGENT_DIR", str(tmp_path))
    monkeypatch.setattr(main, "_WAKE_FILE_POLL_INTERVAL", 0.01)
    with ExitStack() as stack:
        dispatch = Rig(tmp_path, stack).dispatch

        async def exercise() -> None:
            dispatch.refresh()
            waiting = asyncio.Event()

            class ObservedEvent(asyncio.Event):
                async def wait(self) -> bool:
                    waiting.set()
                    return await super().wait()

            sleeper = asyncio.create_task(
                main._sleep_or_wake(tmp_path / "dispatch.wake", 300, 0, ObservedEvent(), dispatch.credentials_changed)
            )
            await asyncio.wait_for(waiting.wait(), timeout=2)
            (tmp_path / "auth.json").write_text("{}")
            await asyncio.wait_for(sleeper, timeout=2)
            dispatch.refresh()
            assert not dispatch.credentials_changed()

        asyncio.run(exercise())


@pytest.mark.parametrize("head", ["conversation", "prime"])
def test_resident_auth_retry(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, head: str) -> None:
    credentials = tmp_path / "auth.json"
    credentials.write_text('{"openai":{"key":"old"},"openrouter":{"key":"other"}}')
    with ExitStack() as stack:
        rig = Rig(tmp_path, stack)
        job = rig.conversation() if head == "conversation" else commands.create_supervisor(
            rig.web, name="auth", title="Auth retry", goal="Test retry",
            project={"name": "o/r", "forge": "https://forge.example", "clone": str(tmp_path / "project")},
        )["job_id"]
        clients = {}
        fake_driver = rig.runners.driver

        def driver(path: Path):
            return clients.get(path.parent.name) or fake_driver(path)

        monkeypatch.setattr(rig.runners, "driver", driver)

        async def sweep() -> None:
            rig.dispatch.refresh()
            rig.dispatch.kick(NOW)
            await rig.finish_pass(job)

        async def exercise() -> None:
            try:
                await sweep()
                sid = (await rig.admit(job))["activation_id"]
                host_args = {
                    "activation_id": sid, "cwd": tmp_path, "session_dir": tmp_path / "pi-session",
                    "journal_path": tmp_path / "lifecycle.jsonl", "control_socket": tmp_path / "control.sock",
                    "events_socket": tmp_path / "events.sock", "start_idle": True, "credentials_path": credentials,
                }
                prompts = []

                async def settle(error: str | None) -> None:
                    await host._on_pi_event({"type": "agent_start"})
                    await host._on_pi_event({
                        "type": "message_end",
                        "message": {"role": "assistant", "provider": "openai",
                                    "stopReason": "error" if error else "stop", "errorMessage": error},
                    })
                    await host._on_pi_event({"type": "agent_settled"})

                async def prompt(kind: str, **fields):
                    assert kind == "prompt"
                    prompts.append(fields["request_id"])
                    if len(prompts) == 1:
                        credentials.write_text('{"openai":')  # Corrupt at the retry's settlement.
                    await settle("invalid_api_key")
                    return {"success": True}

                def open_runner() -> RunnerHost:
                    runner = RunnerHost(**host_args)
                    runner._phase = "running"
                    runner.rpc = SimpleNamespace(process=SimpleNamespace(returncode=None), command=prompt)
                    return runner

                host = open_runner()
                reload_sequence = None
                owner_loop = asyncio.get_running_loop()

                async def respond(request):
                    nonlocal reload_sequence
                    if reload_sequence is not None and request["operation"] == "summary":
                        # Land an operator action while the watch awaits the driver's summary.
                        rig.web.request_session_reload(job, sid, "test-reload", reload_sequence, {})
                        reload_sequence = None
                    reader = asyncio.StreamReader()
                    reader.feed_data(json.dumps(request).encode() + b"\n")
                    reader.feed_eof()
                    data = bytearray()

                    async def noop() -> None:
                        pass

                    writer = SimpleNamespace(write=data.extend, drain=noop, close=lambda: None, wait_closed=noop)
                    await host._driver_client(reader, writer)
                    return json.loads(data)

                class InProcessDriver(DriverClient):
                    async def _request(self, _path, request, **_kwargs):
                        if asyncio.get_running_loop() is owner_loop:
                            return await respond(request)
                        return await asyncio.wrap_future(asyncio.run_coroutine_threadsafe(respond(request), owner_loop))

                client = clients[sid] = InProcessDriver(tmp_path / "unused-driver.sock")
                await settle("invalid_api_key")
                await sweep()
                credentials.write_text('{"openai":{"key":"old"},"openrouter":{"key":"changed"}}')
                await sweep()
                assert prompts == []

                credentials.write_text('{"openai":')  # A mid-write file is not a rotation.
                await sweep()
                assert prompts == []
                rig.web.set_job_state(job, "paused")
                credentials.write_text('{"openai":{"key":"new"}}')
                original = host.driver_summary()
                await sweep()
                assert prompts == []
                rig.web.set_job_state(job, "running")
                await sweep()
                assert len(prompts) == 1
                # A lost ACK can be replayed from the journal; restoring the same
                # credential after a bad read must not retry the next failure.
                host = open_runner()
                credentials.write_text('{"openai":{"key":"new"}}')
                assert await client.retry_model_auth(
                    original["settled_sequence"], original["auth_retry_fingerprint"],
                ) == "accepted"
                await sweep()
                assert len(prompts) == 1

                credentials.write_text('{"openai":{"key":"newer"}}')
                reload_sequence = original["settled_sequence"]  # Stale after the first retry.
                await sweep()
                assert len(prompts) == 1  # The operator's request gets the sweep, even if stale.
                assert "Another turn" in rig.web.q.session_reload(session_id=sid).error
                await sweep()
                assert len(prompts) == 2
                for error in ("HTTP 503", None):
                    await settle(error)
                    credentials.write_text(json.dumps({"openai": {"key": str(error)}}))
                    await sweep()
                    assert len(prompts) == 2
                if host._idle_timer:
                    host._idle_timer.cancel()
                credentials.unlink()
                host = open_runner()
                await settle("No API key found for openai")
                await sweep()
                assert len(prompts) == 2
                credentials.write_text('{"openai":{"key":"created-after-failure"}}')
                await sweep()
                await sweep()
                assert len(prompts) == 3
            finally:
                await rig.dispatch.close()

        asyncio.run(exercise())


@pytest.mark.parametrize("state", ["done", "stopped", "archived"])
def test_terminal_watch_drains_evicts_and_is_not_swept_again(tmp_path: Path, state: str) -> None:
    with ExitStack() as stack:
        rig = Rig(tmp_path, stack)
        job = rig.conversation()

        async def run() -> None:
            try:
                rig.dispatch.refresh()
                rig.dispatch.kick(NOW)
                await rig.finish_pass(job)
                old = rig.dispatch.workers[job]
                if state == "archived":
                    # Archive normally rejects an active session; exercise its idle shutdown path.
                    rig.web.set_job_state(job, state)
                else:
                    started = await rig.admit(job)
                    sid = started["activation_id"]
                    if state == "done":
                        rig.web.close_conversation(job)
                    else:
                        rig.web.set_job_state(job, state)
                    assert rig.web.console_session(sid)["status"] != "archived"
                rig.dispatch.refresh()
                assert rig.dispatch.workers[job] is old  # Cleanup has not run yet.
                for tick in range(1, 4):
                    if job not in rig.dispatch.workers:
                        break
                    rig.dispatch.kick(NOW + timedelta(seconds=tick))
                    await rig.finish_pass(job)
                assert job not in rig.dispatch.workers
                assert (job, "head") not in rig.scheduler.waiting
                if state != "archived":
                    assert rig.web.console_session(sid)["status"] == "archived"
                count = len(rig.calls)
                rig.dispatch.refresh()
                rig.dispatch.kick(NOW)
                assert job not in rig.dispatch.workers
                assert len(rig.calls) == count
                if state == "done":
                    assert main._source_jobs(rig.web) == []
                    rig.web.reopen_conversation(job)
                    rig.dispatch.refresh()
                    assert rig.dispatch.workers[job] is not old  # The very next tick.
                    rig.dispatch.kick(NOW)
                    await rig.finish_pass(job)
                    reopened = await rig.admit(job)
                    assert reopened["job"] == job and reopened["activation_id"] != sid
            finally:
                await rig.dispatch.close()

        asyncio.run(run())


@pytest.mark.parametrize("deferred", [False, True])
def test_spare_search_does_not_starve_a_storm_finish(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, deferred: bool
) -> None:
    with ExitStack() as stack:
        rig = Rig(tmp_path, stack)
        job = commands.create_supervisor(
            rig.web,
            name="spare",
            title="Spare capacity",
            goal="Test finish",
            project={"name": "o/r", "forge": "https://forge.example", "clone": str(tmp_path / "project")},
        )["job_id"]
        starts = []

        async def defer(_slot, _now):
            starts.append(job)
            return {"defer": True, "reason": "waiting for sustained spare capacity"}

        def offer(search, _now):
            if search.work._heads_running():
                return Request(job, "spare-search", "new", "search", "look for work", defer, background=True)
            return None

        monkeypatch.setattr(SpareSearches, "request", offer)

        async def run() -> None:
            try:
                rig.dispatch.refresh()
                rig.dispatch.kick(NOW)
                await rig.finish_pass(job)
                sid = (await rig.admit(job))["activation_id"]
                rig.web.submit_watch_trigger(job, source="test")
                rig.dispatch.kick(NOW)
                await rig.finish_pass(job)
                assert (job, "spare-search") in rig.scheduler.waiting
                if deferred:
                    await rig.dispatch.grant()
                    await rig.finish_pass(job)
                    assert starts == [job]
                    # No trigger yet: harvest must still give the watch its next sweep.
                    assert await rig.dispatch.grant() == []
                    assert rig.dispatch.workers[job].pending is None

                commands.submit(
                    rig.web,
                    dispatch_path=rig.dispatch_path,
                    command_id="finish-prime",
                    activation_id=sid,
                    action="finish",
                    payload={"summary": "All done"},
                )
                assert [t["reason"] for t in rig.web.watch_triggers(job)] == ["finish"]
                # The production tick grants before kicking. Neither a fresh nor a
                # deferred background offer should get in front of the finish sweep.
                rig.dispatch.refresh()
                assert await rig.dispatch.grant() == []
                assert rig.dispatch.workers[job].pending is None
                rig.dispatch.kick(NOW)
                await rig.finish_pass(job)
                assert rig.web.job(job)["state"] == "done"
                assert not rig.web.watch_triggers(job)
                assert not rig.web.wq.pending_job_commands(job_id=job).fetchone()
                assert starts == ([job] if deferred else [])
            finally:
                await rig.dispatch.close()

        asyncio.run(run())


def test_a_trigger_left_pending_by_a_review_sweep_does_not_block_admission(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    with ExitStack() as stack:
        rig = Rig(tmp_path, stack)
        job = rig.review("review", 10)
        # Model a reactor that leaves the trigger pending but still offers a review.
        monkeypatch.setattr(WatchService, "_take_review_triggers", lambda *args, **kwargs: (frozenset(), ()))

        async def run() -> None:
            try:
                rig.dispatch.refresh()
                rig.dispatch.kick(NOW)
                await rig.finish_pass(job)
                assert rig.scheduler.waiting

                # A trigger arrives after refresh (for example, from this tick's ingress).
                trigger = rig.web.submit_watch_trigger(job, source="api")["trigger_id"]
                assert await rig.dispatch.grant() == []
                assert rig.dispatch.workers[job].pending is None

                rig.dispatch.kick(NOW)
                await rig.finish_pass(job)
                assert [t["id"] for t in rig.web.watch_triggers(job)] == [trigger]
                assert (await rig.admit(job))["activation_id"]
            finally:
                await rig.dispatch.close()

        asyncio.run(run())


@pytest.mark.parametrize("native_trigger, late_source", [
    (False, "ingress:pull_request_rejected"),
    (True, "ingress:pull_request_rejected"),
    (True, "api"),
])
def test_freed_review_slot_admits_before_a_prepared_sweep(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, native_trigger: bool, late_source: str,
) -> None:
    sweeps = []
    original = Reviewing.sweep

    async def observe_sweep(self, now, summary, **kwargs):
        sweeps.append(summary["reason"])
        return await original(self, now, summary, **kwargs)

    monkeypatch.setattr(Reviewing, "sweep", observe_sweep)
    with ExitStack() as stack:
        rig = Rig(tmp_path, stack)
        job = rig.review("review", 10)
        forge = rig.review_forges[job]
        forge.pulls.update({number: pull(number) for number in (11, 12, 13)})
        rig.scheduler.record = partial(main.record_queue, rig.store.watches)

        async def run() -> None:
            try:
                rig.dispatch.refresh()
                rig.dispatch.kick(NOW)
                await rig.finish_pass(job)
                for _ in range(3):
                    await rig.dispatch.grant()
                    await rig.finish_pass(job)
                await rig.dispatch.grant()
                [queued] = rig.store.watches.q.scheduler_requests().fetchall()
                assert queued.item == "pr:13" and queued.held == "no free slot"
                case = next(case for case in rig.store.watches.running(job) if case.pr == 10)
                rig.web.record_pr_review(
                    command_id="reject", activation_id=case.activation_id, pr=10, head_sha=case.head_sha,
                    verdict="request_changes", body="A blocking finding.", summary="Needs changes.", checks=[],
                )
                initial_ids = []
                if native_trigger:
                    # Already pending when the worker enters collection, not
                    # merely a webhook arriving after the slow sweep finished.
                    trigger = rig.web.submit_watch_trigger(job, source="ingress:pull_request_rejected", retry=[10])
                    initial_ids.append(trigger["trigger_id"])
                assert await rig.dispatch.grant() == []
                rig.dispatch.kick(NOW)
                await rig.finish_pass(job)
                assert rig.store.watches.case(case.activation_id).state == "posted"
                assert sweeps == ["startup"]  # The slot is visible before the selected sweep starts.
                assert [t["id"] for t in rig.web.watch_triggers(job)] == initial_ids

                # A late native hint can wait; an operator trigger must get
                # its own pass before any old offer is allowed to launch.
                late = rig.web.submit_watch_trigger(job, source=late_source, retry=[11])
                if late_source == "api":
                    assert await rig.dispatch.grant() == []
                    assert rig.dispatch.workers[job].pending is None
                else:
                    started = await rig.admit(job)
                    assert rig.store.watches.case(started["activation_id"]).pr == 13
                assert sweeps == ["startup"]
                rig.dispatch.kick(NOW)
                await rig.finish_pass(job)
                assert sweeps == ["startup", "trigger:ingress:pull_request_rejected" if native_trigger else "slot_freed"]
                assert [t["id"] for t in rig.web.watch_triggers(job)] == [late["trigger_id"]]
                if late_source == "api":
                    assert await rig.dispatch.grant() == []
                    assert rig.dispatch.workers[job].pending is None
                rig.dispatch.kick(NOW)
                await rig.finish_pass(job)
                assert not rig.web.watch_triggers(job)  # Late hints were not swallowed by resumption.
            finally:
                await rig.dispatch.close()

        asyncio.run(run())


def test_prepared_sweep_skips_a_stale_offer_and_fills_two_freed_slots(tmp_path: Path) -> None:
    with ExitStack() as stack:
        rig = Rig(tmp_path, stack)
        job = rig.review("review", 10)
        forge = rig.review_forges[job]
        forge.pulls.update({number: pull(number) for number in range(11, 16)})

        async def run() -> None:
            try:
                rig.dispatch.refresh()
                rig.dispatch.kick(NOW)
                await rig.finish_pass(job)
                for _ in range(3):
                    await rig.dispatch.grant()
                    await rig.finish_pass(job)
                await rig.dispatch.grant()
                for case in rig.store.watches.running(job):
                    if case.pr in {10, 11}:
                        rig.web.record_pr_review(
                            command_id=f"reject:{case.pr}", activation_id=case.activation_id, pr=case.pr,
                            head_sha=case.head_sha, verdict="request_changes", body="A blocking finding.",
                            summary="Needs changes.", checks=[],
                        )
                hint = rig.web.submit_watch_trigger(job, source="ingress:pull_request_rejected", retry=[10, 11])
                rig.dispatch.kick(NOW)
                await rig.finish_pass(job)
                assert rig.dispatch.workers[job].sweep_prepared
                forge.pulls[13] = replace(forge.pulls[13], head_sha=sha(313))

                assert await rig.dispatch.grant() == []
                await rig.finish_pass(job)
                [stale] = await rig.dispatch.grant()
                assert stale["key"] == "pr:13" and stale["activation_id"] is None
                for number in (14, 15):
                    # Just as in the main loop, a submitted grant owns the worker;
                    # kick cannot start its selected sweep while that grant is pending.
                    rig.dispatch.kick(NOW)
                    await rig.finish_pass(job)
                    [started] = await rig.dispatch.grant()
                    assert started["key"] == f"pr:{number}" and started["activation_id"]
                    assert [row["id"] for row in rig.web.watch_triggers(job)] == [hint["trigger_id"]]
                assert len(rig.store.watches.running(job)) == 3
                rig.dispatch.kick(NOW)
                await rig.finish_pass(job)
                assert not rig.web.watch_triggers(job)
            finally:
                await rig.dispatch.close()

        asyncio.run(run())


def test_checkpoint_rebind_withdraws_dispatch_offers_even_if_resumed_sweep_fails(tmp_path: Path) -> None:
    with ExitStack() as stack:
        rig = Rig(tmp_path, stack)
        job = rig.review("review", 10)
        forge = rig.review_forges[job]
        forge.pulls.update({number: pull(number) for number in (11, 12, 13, 14)})

        async def run() -> None:
            try:
                rig.dispatch.refresh()
                rig.dispatch.kick(NOW)
                await rig.finish_pass(job)
                for _ in range(3):
                    await rig.dispatch.grant()
                    await rig.finish_pass(job)
                await rig.dispatch.grant()
                case = next(case for case in rig.store.watches.running(job) if case.pr == 10)
                rig.web.record_pr_review(
                    command_id="reject", activation_id=case.activation_id, pr=case.pr, head_sha=case.head_sha,
                    verdict="request_changes", body="A blocking finding.", summary="Needs changes.", checks=[],
                )
                rig.web.submit_watch_trigger(job, source="ingress:pull_request_rejected", retry=[10])
                rig.dispatch.kick(NOW)
                await rig.finish_pass(job)
                worker = rig.dispatch.workers[job]
                assert worker.sweep_prepared
                assert set(rig.scheduler.waiting) == {(job, "pr:13"), (job, "pr:14")}
                current = rig.web.graph_bundle(job)
                rig.web.add_graph_bundle(
                    job, expected_revision=current.revision, actor_refs=current.actor_refs,
                    source=review_graph(review_source(slots=4), name=job), note="new binding",
                )

                assert await rig.dispatch.grant() == []
                await rig.finish_pass(job)
                assert worker.config.slots == 4
                assert not rig.scheduler.waiting

                def unavailable():
                    raise ForgejoError("temporarily unavailable", status=503)

                forge.open_pulls = unavailable
                rig.dispatch.kick(NOW)
                await rig.finish_pass(job)
                assert worker.free_slots()
                assert await rig.dispatch.grant() == []
                assert worker.pending is None and not rig.scheduler.waiting
                assert len(rig.runners.launched) == 3
            finally:
                await rig.dispatch.close()

        asyncio.run(run())


def test_deferred_review_grant_requires_a_sweep_not_another_checkpoint(tmp_path: Path) -> None:
    with ExitStack() as stack:
        rig = Rig(tmp_path, stack)
        job = rig.review("review", 10)
        forge = rig.review_forges[job]
        original_pull = forge.pull

        def unavailable(_number):
            raise ForgejoError("temporarily unavailable", status=503)

        async def run() -> None:
            try:
                rig.dispatch.refresh()
                rig.dispatch.kick(NOW)
                await rig.finish_pass(job)
                forge.pull = unavailable
                assert await rig.dispatch.grant() == []
                await rig.finish_pass(job)
                assert rig.dispatch.workers[job].sweep_before_grant
                forge.pull = original_pull
                rig.web.submit_watch_trigger(job, source="ingress:pull_request", retry=[10])

                rig.dispatch.kick(NOW)
                await rig.finish_pass(job)
                assert not rig.dispatch.workers[job].sweep_prepared
                assert not rig.web.watch_triggers(job)
                assert (await rig.admit(job))["activation_id"]
            finally:
                await rig.dispatch.close()

        asyncio.run(run())


@pytest.mark.parametrize("remaining", ["none", "lease", "session", "case"])
def test_restart_only_recovers_done_conversations_that_are_not_drained(tmp_path: Path, remaining: str) -> None:
    with ExitStack() as stack:
        rig = Rig(tmp_path, stack)
        job = rig.conversation()

        async def run() -> None:
            try:
                rig.dispatch.refresh()
                rig.dispatch.kick(NOW)
                await rig.finish_pass(job)
                sid = (await rig.admit(job))["activation_id"]
            finally:
                await rig.dispatch.close()

            rig.web.close_conversation(job)
            rig.web.take_watch_triggers(job)  # The close trigger was already handled before the crash.
            # Simulate a dispatcher crash at different points in retirement.
            if remaining != "case":
                with rig.store.db:
                    rig.store.watches.q.finish_dispatch_head(
                        activation_id=sid, state="finished", detail="", finished_at=NOW.isoformat()
                    )
            audit = ResourceAudit(rig.store.watches, job)
            if remaining == "lease":
                audit.record(sid, SLOT, "1", "acquire", NOW)
            else:
                audit.release_all(sid, NOW)
            if remaining != "session":
                rig.web.set_session_status(sid, "archived", ended_at=NOW.isoformat())
            rig.calls.clear()
            rig.dispatch = WatchDispatch(rig.web, rig.store, Scheduler(), rig.service)
            try:
                rig.dispatch.refresh()
                rig.dispatch.kick(NOW)
                if remaining == "none":
                    assert job not in rig.dispatch.workers
                    assert not rig.calls
                else:
                    assert job in rig.dispatch.workers
                    await rig.finish_pass(job)
                    assert rig.calls == [job]
                    assert sid in rig.runners.stopped
                    assert not rig.store.watches.q.held_resources(activation_id=sid).fetchall()
            finally:
                await rig.dispatch.close()

        asyncio.run(run())


def test_blocked_sweep_does_not_block_later_conversation_or_grant(tmp_path: Path) -> None:
    with ExitStack() as stack:
        rig = Rig(tmp_path, stack)
        rig.stall = "cl-review"
        seed_graph_job(rig.web, rig.stall, "Review", "forgejo:o/r", review_graph(review_source()))

        async def run() -> None:
            try:
                rig.dispatch.refresh()
                rig.dispatch.kick(NOW)
                await asyncio.to_thread(rig.entered.wait)
                pending = rig.dispatch.workers[rig.stall].pending
                job = rig.conversation()
                rig.dispatch.refresh()
                rig.dispatch.kick(NOW)
                await rig.finish_pass(job)
                await rig.admit(job)
                assert pending is rig.dispatch.workers[rig.stall].pending and not pending.done()
                assert rig.calls.count(rig.stall) == 1
            finally:
                rig.release.set()
                await rig.dispatch.close()

        asyncio.run(run())


@pytest.mark.parametrize("initial,change", [("agent_start", "agent_settled"), ("agent_settled", "agent_start")])
def test_worker_admission_reads_current_activity_during_a_blocked_sweep(
    tmp_path: Path, initial: str, change: str
) -> None:
    with ExitStack() as stack:
        rig = Rig(tmp_path, stack)
        rig.scheduler.policy_source = lambda: (1, "capacity(slots = 1, compute = 1)")
        first = rig.review("first-review", 10)

        async def run() -> None:
            try:
                rig.dispatch.refresh()
                rig.dispatch.kick(NOW)
                await rig.finish_pass(first)
                sid = (await rig.admit(first))["activation_id"]
                assert rig.web.append_runner_event(sid, {"activation_id": sid, "sequence": 1, "type": initial})
                rig.dispatch.kick(NOW)
                await rig.finish_pass(first)  # Publish the initial phase before blocking this watch again.
                rig.stall = first
                second = rig.review("second-review", 11)
                rig.dispatch.refresh()
                rig.dispatch.kick(NOW)
                await asyncio.to_thread(rig.entered.wait)
                await rig.finish_pass(second)
                assert rig.web.append_runner_event(sid, {"activation_id": sid, "sequence": 2, "type": change})

                if change == "agent_settled":
                    await rig.admit(second)
                else:
                    assert await rig.dispatch.grant() == []
                    [waiting] = rig.scheduler.waiting.values()
                    assert waiting.job_id == second and "compute free" in waiting.held
            finally:
                rig.release.set()
                await rig.dispatch.close()

        asyncio.run(run())


@pytest.mark.parametrize("fail_start", [False, True])
def test_blocked_review_start_reserves_compute_without_blocking_new_conversations(
    tmp_path: Path, fail_start: bool
) -> None:
    with ExitStack() as stack:
        rig = Rig(tmp_path, stack)
        rig.fail_start = fail_start
        rig.scheduler.policy_source = lambda: (1, "capacity(slots = 1, compute = 1)")
        first = rig.review("first-review", 10)

        async def run() -> None:
            rig.dispatch.refresh()
            rig.dispatch.kick(NOW)
            await rig.finish_pass(first)
            rig.stall_start = first
            granting = asyncio.create_task(rig.dispatch.grant())
            try:
                await asyncio.to_thread(rig.entered.wait)
                assert granting.done(), "the dispatcher is still awaiting a remote fetch in the start callback"
                assert granting.result() == []
                pending = rig.dispatch.workers[first].pending
                conversation = rig.conversation()
                second = rig.review("second-review", 11)
                rig.dispatch.refresh()
                rig.dispatch.kick(NOW)
                await rig.finish_pass(conversation)
                await rig.finish_pass(second)
                await rig.admit(conversation)
                waiting = next(request for request in rig.scheduler.waiting.values() if request.job_id == second)
                assert "compute free" in waiting.held
                assert pending is rig.dispatch.workers[first].pending and not pending.done()
                assert rig.calls.count(first) == 1

                rig.release.set()
                await rig.finish_pass(first)
                [started] = await rig.dispatch.grant()
                sid = started["activation_id"]
                if fail_start:
                    assert sid is None and "test checkout failed" in started["reason"]
                    assert rig.dispatch.workers[second].pending is not None
                    await rig.finish_pass(second)
                    [next_started] = await rig.dispatch.grant()
                    assert next_started["job"] == second and next_started["activation_id"] is not None
                else:
                    assert sid is not None and "compute free" in waiting.held
                    assert rig.dispatch.workers[second].pending is None
                    assert rig.web.append_runner_event(
                        sid, {"activation_id": sid, "sequence": 1, "type": "agent_settled"}
                    )
                    await rig.admit(second)
            finally:
                rig.release.set()
                await granting
                await rig.dispatch.close()

        asyncio.run(run())


def test_reaped_reviewer_does_not_charge_compute_during_a_blocked_poll(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    with ExitStack() as stack:
        rig = Rig(tmp_path, stack)
        rig.runners.refuse_until_settled = True
        rig.scheduler.policy_source = lambda: (1, "capacity(slots = 1, compute = 1)")
        first = rig.review("first-review", 10)
        second = rig.review("second-review", 11)
        forge = rig.review_forges[first]
        open_pulls = forge.open_pulls

        def blocked_poll():
            rig.entered.set()
            rig.release.wait()
            return open_pulls()

        async def run() -> None:
            try:
                rig.dispatch.refresh()
                rig.dispatch.kick(NOW)
                await rig.finish_pass(first)
                await rig.finish_pass(second)
                sid = (await rig.admit(first))["activation_id"]
                assert rig.web.append_runner_event(sid, {"activation_id": sid, "sequence": 1, "type": "agent_settled"})
                rig.web.record_pr_review(
                    command_id=f"test-{sid}",
                    activation_id=sid,
                    pr=10,
                    head_sha=forge.pulls[10].head_sha,
                    verdict="approve",
                    body="Reviewed.",
                    summary="Clean.",
                    checks=[],
                )
                rig.dispatch.kick(NOW)
                await rig.finish_pass(first)
                await rig.finish_pass(second)
                assert sid in rig.runners.refused
                assert rig.dispatch.workers[first].snapshot.fences[sid] == "starting"
                assert await rig.dispatch.grant() == []
                [waiting] = rig.scheduler.waiting.values()
                assert waiting.job_id == second and "compute free" in waiting.held

                rig.runners.summaries[sid].update(agent_phase="settled", is_streaming=False)
                rig.web.submit_watch_trigger(first, source="api")
                monkeypatch.setattr(forge, "open_pulls", blocked_poll)
                rig.dispatch.kick(NOW)
                await asyncio.to_thread(rig.entered.wait)
                assert sid in rig.runners.stopped
                assert not rig.store.watches.q.held_resources(activation_id=sid).fetchall()
                await rig.finish_pass(second)
                await rig.admit(second)
                assert not rig.dispatch.workers[first].pending.done()
            finally:
                rig.release.set()
                await rig.dispatch.close()

        asyncio.run(run())


def test_worker_offer_and_start_wake_the_dispatcher(tmp_path: Path) -> None:
    with ExitStack() as stack:
        rig = Rig(tmp_path, stack)
        job = rig.conversation()

        async def exercise() -> None:
            loop = asyncio.get_running_loop()
            ready = asyncio.Event()
            wake = tmp_path / "dispatch.wake"
            rig.dispatch.wake = partial(loop.call_soon_threadsafe, ready.set)
            try:
                rig.dispatch.refresh()
                assert await rig.dispatch.grant() == []
                rig.dispatch.kick(NOW)
                await asyncio.wait_for(main._sleep_or_wake(wake, 300, 0, ready), timeout=2)
                assert rig.dispatch.workers[job].pending.done()

                ready.clear()
                rig.dispatch.refresh()
                assert (job, "head") in rig.scheduler.waiting
                assert await rig.dispatch.grant() == []
                await asyncio.wait_for(main._sleep_or_wake(wake, 300, 0, ready), timeout=2)
                assert rig.dispatch.workers[job].pending.done()
                rig.dispatch.refresh()
                [started] = await rig.dispatch.grant()
                assert started["job"] == job and started["activation_id"]
                assert not wake.exists()

                rig.dispatch.kick(NOW)
                await rig.finish_pass(job)
                ready.clear()
                rig.dispatch.kick(NOW)
                await rig.finish_pass(job)
            finally:
                await rig.dispatch.close()
            assert not ready.is_set(), "an unchanged sweep must not drive another dispatch tick"

        asyncio.run(exercise())


def test_continuous_gc_cadence_while_project_fetch_is_blocked(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    web_state = tmp_path / "web.sqlite3"
    config = tmp_path / "dispatch.json"
    config.write_text(json.dumps({"instance_root": str(tmp_path), "web_state": str(web_state)}))
    monkeypatch.setattr(main, "_maintain_directions", lambda *_args, **_kwargs: None)

    async def exercise() -> None:
        loop = asyncio.get_running_loop()
        started = asyncio.Event()
        release = Event()
        fetch_finished = Event()
        released_by_dispatch = False
        times = iter([1.0, 59.0, 60.0, 61.0, 120.0, None])
        now = 0.0
        gc_at = []

        def reconcile(store: Store, root: Path, *, fetch: bool) -> list:
            nonlocal released_by_dispatch
            try:
                assert root == tmp_path and fetch
                assert store.projects() == []  # This SQLite connection must belong to the worker thread.
                loop.call_soon_threadsafe(started.set)
                released_by_dispatch = release.wait(timeout=5)
                return []
            finally:
                fetch_finished.set()

        async def collect(*_args: Any, **_kwargs: Any) -> list:
            gc_at.append(now)
            return []

        async def tick(*_args: Any) -> None:
            nonlocal now
            # Prove dispatch keeps ticking before the simulated network call returns.
            await asyncio.wait_for(started.wait(), timeout=2)
            assert not fetch_finished.is_set(), f"fetch returned before dispatch reached {now=}"
            next_time = next(times)
            if next_time is None:
                release.set()
                raise asyncio.CancelledError
            now = next_time

        monkeypatch.setattr(main, "reconcile_projects", reconcile)
        monkeypatch.setattr(main, "collect_worktrees", collect)
        monkeypatch.setattr(main, "_sleep_or_wake", tick)
        monkeypatch.setattr(main, "monotonic", lambda: now)
        with pytest.raises(asyncio.CancelledError):
            await main._run(argparse.Namespace(config=config, once=False, interval=5))
        assert fetch_finished.is_set() and released_by_dispatch, "fetch did not wait for dispatch to release it"
        assert gc_at == [0.0, 60.0, 120.0]

    asyncio.run(exercise())


def test_once_awaits_one_sorted_pass_before_ingress(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    with ExitStack() as stack:
        rig = Rig(tmp_path, stack)
        jobs = sorted([rig.conversation(), rig.conversation()])
        config = tmp_path / "dispatch.json"
        config.write_text(json.dumps({"instance_root": str(tmp_path), "web_state": str(rig.web_path)}))
        order = []

        def reconcile(store: Store, root: Path, *, fetch: bool) -> list:
            assert root == tmp_path and fetch
            store.projects()
            order.append("reconcile")
            return []

        async def collect(*_args: Any, **_kwargs: Any) -> list:
            order.append("gc")
            return []

        monkeypatch.setattr(main, "reconcile_projects", reconcile)
        monkeypatch.setattr(main, "collect_worktrees", collect)
        monkeypatch.setattr(main, "_maintain_directions", lambda *_args, **_kwargs: None)

        async def fake_sweep(service: WatchService) -> dict[str, Any]:
            order.append((service.job_id, "started"))
            # A turn of the same loop, without a timing dependency or a real runner.
            loop = asyncio.get_running_loop()
            resumed = loop.create_future()
            loop.call_soon(resumed.set_result, None)
            await resumed
            order.append((service.job_id, "finished"))
            return {"collected": [], "sweep": None}

        def ingress(_service: Any) -> list:
            order.append("ingress")
            return []

        monkeypatch.setattr(WatchService, "run_once", fake_sweep)
        monkeypatch.setattr(main.WebhookService, "run_once", ingress)
        assert asyncio.run(main._run(argparse.Namespace(config=config, once=True, interval=5))) == 0
        assert order == [
            "reconcile",
            *((job, event) for job in jobs for event in ("started", "finished")),
            "ingress",
            "gc",
        ]
