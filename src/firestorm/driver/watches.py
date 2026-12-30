"""Isolate blocking watch I/O without moving instance admission off the dispatcher."""

from __future__ import annotations

import asyncio
import json
import sys
from collections.abc import Awaitable, Callable, Coroutine
from concurrent.futures import Future
from contextlib import ExitStack
from dataclasses import dataclass, field, replace
from datetime import datetime
from functools import partial
from pathlib import Path
from threading import Thread
from typing import Any

from firestorm.driver.scheduler import DispatchStore
from firestorm.runtime.pi_credentials import Stamp, auth_path, credential_stamp
from firestorm.store import Store, dispatched
from firestorm.storms import ARCHIVED, DONE, HELD, STOPPED
from firestorm.watch.audit import SLOT
from firestorm.watch.config import INGRESS_TRIGGER_PREFIX, REVIEW, WatchConfig
from firestorm.watch.scheduler import Request, Scheduler
from firestorm.watch.service import SweepContinuation, WatchService

_TERMINAL = (DONE, STOPPED, ARCHIVED)
_TERMINAL_RECOVERY_PER_TICK = 8


def source_jobs(web: Store) -> dict[str, Any]:
    """Source membership and durable blockers, without counting historical sessions."""
    return {row.id: row for row in web.q.dispatch_jobs().fetchall() if dispatched(row.tracker)}


def needs_watch(job: Any, triggered: set[str]) -> bool:
    # A done storm still follows its sources: new forge or ledger work can resurrect it.
    # An idle, closed conversation need not poll. A trigger can still require a final
    # conversation sweep (for example, to close its head) or an explicit retry.
    return (
        job.state not in _TERMINAL
        or job.live_session
        or job.state == DONE
        and (not job.conversation or job.pending_wake or job.id in triggered)
    )


async def sweep(
    service: WatchService, *, run: Callable[[], Awaitable[dict[str, Any]]] | None = None,
) -> dict[str, Any] | None:
    """The same logging and error containment in continuous and single-pass mode."""
    try:
        result = await (run or service.run_once)()
        if result["collected"] or result["sweep"]:
            print(json.dumps({"watch": service.job_id, **result}), flush=True)
    except Exception as exc:  # noqa: BLE001 -- source failures must not stop other watches
        print(json.dumps({"watch": service.job_id, "error": str(exc)}), file=sys.stderr, flush=True)
        return None
    return result


@dataclass(frozen=True)
class _Binding:
    config: WatchConfig
    manifest_id: str | None
    advisory_slots: tuple[str, int, int] | None
    overrides: dict[str, Any]


@dataclass(frozen=True)
class _Snapshot:
    """Only admission facts cross threads, never a live source, policy or SQLite handle."""

    bound: _Binding | None = None
    work: bool | None = None
    conversation: bool | None = None
    fault: str | None = None
    cases: tuple[Any, ...] = ()
    fences: dict[str, str] = field(default_factory=dict)
    roles: dict[str, str | None] = field(default_factory=dict)
    classes: dict[str, str] = field(default_factory=dict)
    slots: tuple[int, ...] = ()
    resources: dict[str, Any] = field(default_factory=dict)

    @classmethod
    def read(cls, service: WatchService) -> _Snapshot:
        bound = service.bound
        if bound is None or service.work is None:
            return cls(fault=service.fault)
        cases = tuple(service.admission_cases())
        return cls(
            _Binding(bound.config, bound.manifest_id, bound.advisory_slots, dict(bound.overrides)),
            True,
            True if service.conversation is not None else None,
            service.fault,
            cases,
            {case.activation_id: phase for case in cases if (phase := service.admission_fence(case)) is not None},
            {case.activation_id: service.role_of(case) for case in cases},
            {case.activation_id: service.request_class(case) for case in cases},
            tuple(service.free_slots()),
            service.resource_usage(),
        )

    @property
    def config(self) -> WatchConfig:
        assert self.bound is not None
        return self.bound.config

    def role_of(self, case: Any) -> str | None:
        return self.roles[case.activation_id]

    def request_class(self, case: Any) -> str:
        return self.classes[case.activation_id]

    def free_slots(self) -> tuple[int, ...]:
        return self.slots

    def resource_usage(self) -> dict[str, Any]:
        return self.resources


@dataclass(frozen=True)
class _Update:
    snapshot: _Snapshot
    offers: tuple[Request, ...] | None
    observed_at: datetime
    cleaned: tuple[str, str | None] | None
    wake: bool
    sweep_prepared: bool


@dataclass(frozen=True)
class _Admission:
    snapshot: _Snapshot
    result: dict[str, Any] | bool
    withdraw_offers: bool
    sweep_prepared: bool


class _Worker:
    """One persistent loop per live watch, including its background async work.

    The dispatcher submits at most one sweep, start or search yield at a time.
    While any callback is running, the last published cases still count using
    current durable runner activity, and the scheduler reserves pending starts.
    """

    def __init__(
        self,
        job_id: str,
        make_service: Callable[[str, Scheduler, ExitStack], WatchService],
        web: Store,
        dispatch: DispatchStore,
        wake: Callable[[], None] | None,
    ) -> None:
        self.job_id = job_id
        self.make_service = make_service
        self.wake = wake
        self.admission_web, self.admission_store = web, dispatch.watches  # Dispatcher-owned connections.
        self.snapshot = _Snapshot()
        self.state: str | None = None
        self.pending: Future[_Update | _Admission] | None = None
        self.starting: Request | None = None
        self.sweep_before_grant = False
        self.sweep_prepared = False
        self.sweep_triggers: set[str] = set()
        self.yielding: str | None = None
        self.failed_yields: set[str] = set()
        self.feedback: list[Callable[[], None]] = []
        self.cleaned: tuple[str, str | None] | None = None
        self.loop = asyncio.new_event_loop()
        self.stop = self.loop.create_future()
        self.thread = Thread(target=self._serve, name=f"watch:{job_id}")
        self.thread.start()

    def _serve(self) -> None:
        with ExitStack() as resources, asyncio.Runner(loop_factory=lambda: self.loop) as runner:
            self.resources = resources
            self.service: WatchService | None = None
            self.resume_sweep: SweepContinuation | None = None
            self.local = Scheduler()

            async def serve() -> None:
                await self.stop

            runner.run(serve())

    async def close(self) -> None:
        if self.pending is not None:
            # The dispatch lock must not be released while a callback can still write.
            await asyncio.gather(asyncio.wrap_future(self.pending), return_exceptions=True)
        self.loop.call_soon_threadsafe(self.stop.set_result, None)
        await asyncio.to_thread(self.thread.join)

    def kick(self, keys: set[str], now: datetime, triggers: set[str]) -> None:
        assert self.pending is None
        if not self.sweep_prepared:
            self.sweep_triggers = triggers  # Resuming a prepared sweep doesn't observe newly arrived triggers.
        self.failed_yields.clear()
        feedback, self.feedback = self.feedback, []
        self._queue(self._sweep(
            keys, feedback, now, self.snapshot, self.cleaned, allow_checkpoint=not self.sweep_before_grant,
        ))

    async def _sweep(
        self,
        keys: set[str],
        feedback: list[Callable[[], None]],
        now: datetime,
        previous: _Snapshot,
        previous_cleaned: tuple[str, str | None] | None,
        *,
        allow_checkpoint: bool,
    ) -> _Update:
        if self.service is None:
            with ExitStack() as opening:
                self.service = self.make_service(self.job_id, self.local, opening)
                self.resources.enter_context(opening.pop_all())
        service = self.service
        for notify in feedback:
            notify()
        self.local.waiting = {key: req for key, req in self.local.waiting.items() if req.key in keys}
        before = tuple(self.local.waiting.values())
        job = service.web_store.job(self.job_id) or {}
        resume, self.resume_sweep = self.resume_sweep, None
        if resume is not None:
            result = await sweep(service, run=partial(resume, now))
        elif allow_checkpoint and previous.bound is not None and previous.config.kind == REVIEW and keys:
            def checkpoint(continuation: SweepContinuation) -> None:
                self.resume_sweep = continuation

            result = await sweep(service, run=partial(service.run_once, checkpoint=checkpoint))
        else:
            result = await sweep(service)
        ok = result is not None
        snapshot = _Snapshot.read(service)
        after = tuple(self.local.waiting.values())
        state = job.get("state")
        cleaned = None
        if ok and state in _TERMINAL and service.drained(state):
            cleaned = (state, job["state_changed_at"])
        # A failed sweep may have rebound the source. Do not grant its old callbacks.
        changed = len(before) != len(after) or any(a is not b for a, b in zip(before, after, strict=False))
        offers = (after if changed else None) if ok else ()
        # Replacing a still-queued offer with a fresh callback isn't new demand.
        # Waking for every refresh (or failure) would turn polling into a hot loop.
        wake = (
            offers is not None
            and {request.key for request in offers} != keys
            or snapshot != previous
            or cleaned != previous_cleaned
            or bool(result and result.get("agent_wakes_fired"))
            or self.resume_sweep is not None
        )
        return _Update(snapshot, offers, now, cleaned, wake, self.resume_sweep is not None)

    def _queue(self, call: Coroutine[Any, Any, _Update | _Admission]) -> None:
        self.pending = asyncio.run_coroutine_threadsafe(call, self.loop)
        if self.wake is not None:
            self.pending.add_done_callback(self._wake_on_progress)

    def _wake_on_progress(self, pending: Future[_Update | _Admission]) -> None:
        # Future callbacks run only after the result is harvestable, and can run
        # on either thread. Failures and deferred starts retry on the normal poll.
        if pending.cancelled() or pending.exception() is not None:
            return
        update = pending.result()
        if isinstance(update, _Update):
            ready = update.wake
        else:
            ready = (
                update.sweep_prepared or update.withdraw_offers or update.result is True
                or isinstance(update.result, dict) and update.result.get("activation_id")
            )
        if ready and self.wake is not None:
            self.wake()

    def harvest(self, scheduler: Scheduler) -> dict[str, Any] | None:
        if self.pending is None or not self.pending.done():
            return None
        pending, self.pending = self.pending, None
        starting, self.starting = self.starting, None
        yielding, self.yielding = self.yielding, None
        try:
            update = pending.result()
        except Exception as exc:  # noqa: BLE001 -- includes connection and source initialization errors
            print(json.dumps({"watch": self.job_id, "error": str(exc)}), file=sys.stderr, flush=True)
            scheduler.withdraw(self.job_id)
            self.cleaned = None
            return None
        self.snapshot = update.snapshot
        if isinstance(update, _Admission):
            self.cleaned = None
            outcome = None
            if starting is not None:
                assert isinstance(update.result, dict)
                # An offer that deferred must give its source a sweep before any
                # more admission callbacks can take over this worker.
                self.sweep_before_grant |= bool(update.result.get("defer"))
                outcome = scheduler.finish_start(scheduler.waiting[(self.job_id, starting.key)], update.result)
            if update.withdraw_offers:
                scheduler.withdraw(self.job_id)
                self.sweep_before_grant = True
            if yielding is not None and update.result is not True:
                self.failed_yields.add(yielding)
            return outcome
        else:
            self.sweep_before_grant = False
            self.sweep_prepared = update.sweep_prepared
            self.cleaned = update.cleaned
            if update.offers is not None:
                scheduler.offer(self.job_id, [self._proxy(request) for request in update.offers], update.observed_at)
        return None

    def _submit(self, call: Callable[[], Awaitable[dict[str, Any] | bool]]) -> None:
        assert self.pending is None

        async def invoke() -> _Admission:
            assert self.service is not None
            binding = self.service.bound
            try:
                result = await call()
            except Exception as exc:  # noqa: BLE001 -- publish ownership even after a partial start.
                result = {"activation_id": None, "reason": f"could not run admission callback: {exc}"[:300]}
            rebound = self.service.bound is not binding
            if rebound:
                # A grant cannot authorize replacement offers. Invalidate both
                # queues now, even if the next sweep doesn't produce any.
                self.local.withdraw(self.job_id)
            return _Admission(_Snapshot.read(self.service), result, rebound, self.resume_sweep is not None)

        self._queue(invoke())

    def _proxy(self, request: Request) -> Request:
        async def start(slot: int, now: datetime) -> None:
            async def start_if_live() -> dict[str, Any]:
                assert self.service is not None
                state = (self.service.web_store.job(self.job_id) or {}).get("state")
                if state is None or state in HELD or (state == DONE and self.service.conversation is not None):
                    return {"activation_id": None, "reason": "its job is not running"}
                if self.resume_sweep is not None:
                    bound = self.service.bound
                    if self.service.refresh(now) or self.service.bound is not bound:
                        return {"defer": True, "reason": "review binding changed before grant"}
                result = await request.start(slot, now)
                assert result is not None  # Only the dispatcher proxy defers to a watch thread.
                return result

            self._submit(start_if_live)
            self.starting = request

        def note(text: str) -> None:
            self.feedback.append(partial(request.note, text))

        def capacity_lost() -> None:
            self.feedback.append(request.capacity_lost)

        return replace(
            request,
            start=start,
            note=note if request.note is not None else None,
            capacity_lost=capacity_lost if request.capacity_lost is not None else None,
        )

    async def yield_search(self, case: Any, now: datetime) -> bool | None:
        if self.pending is not None or case.activation_id in self.failed_yields:
            return False

        async def do_yield() -> bool:
            assert self.service is not None
            return await self.service.yield_search(case, now)

        self._submit(do_yield)
        self.yielding = case.activation_id
        return None

    def admission_cases(self) -> tuple[Any, ...]:
        # Reaping a reviewer can release its lease before a slow forge poll.
        # Keep the stop fence only as long as the slot lease still exists.
        return tuple(
            case
            for case in self.snapshot.cases
            if self.snapshot.fences.get(case.activation_id) != "starting"
            or any(row.kind == SLOT for row in self.admission_store.q.held_resources(activation_id=case.activation_id))
        )

    def admission_phase(self, case: Any) -> str:
        phase = self.snapshot.fences.get(case.activation_id)
        if phase is not None:
            # A requested resume can take effect during the next sweep. Account for
            # that capacity before admitting new workers from a stale paused fence.
            return "starting" if phase == "paused" and self.state not in HELD else phase
        return self.admission_web.session_activity(case.activation_id, "running", include_since=False)["phase"]

    def __getattr__(self, name: str) -> Any:
        return getattr(self.snapshot, name)


class WatchDispatch:
    """The dispatcher's per-watch registry. No worker can call the instance Scheduler."""

    def __init__(
        self,
        web: Store,
        dispatch: DispatchStore,
        scheduler: Scheduler,
        make_service: Callable[[str, Scheduler, ExitStack], WatchService],
        *,
        wake: Callable[[], None] | None = None,
        credentials_path: Path | None = None,
    ) -> None:
        self.web, self.dispatch, self.scheduler = web, dispatch, scheduler
        self.make_service = make_service
        # May be called from a worker thread; the caller owns the dispatch loop.
        self.wake = wake
        self.workers: dict[str, _Worker] = {}
        self.cleaned: dict[str, tuple[str, str | None]] = {}
        self.retiring: dict[asyncio.Task[None], str] = {}
        self.jobs: dict[str, Any] = {}
        self.admitted: list[dict[str, Any]] = []
        self.auth_file = auth_path(credentials_path)
        self._auth_stamp: Stamp = None
        # A finished case may still hold resources if dispatch crashed before
        # reaping it. Live console sessions are handled by needs_watch().
        self.recovering = {row.watch_id for row in dispatch.watches.q.watches_needing_recovery().fetchall()}

    def credentials_changed(self) -> bool:
        """Wake the normal watch sweep without treating auth changes as source work."""
        return credential_stamp(self.auth_file) != self._auth_stamp

    def refresh(self) -> None:
        self._auth_stamp = credential_stamp(self.auth_file)
        for task in list(self.retiring):
            if task.done():
                task.result()
                del self.retiring[task]
        for worker in self.workers.values():
            if (outcome := worker.harvest(self.scheduler)) is not None:
                self.admitted.append(outcome)
        self.jobs = source_jobs(self.web)
        triggered = {row.watch_id for row in self.web.wq.watch_jobs_with_pending_triggers().fetchall()}
        recovery_budget = _TERMINAL_RECOVERY_PER_TICK
        for job_id, job in self.jobs.items():
            terminal = (job.state, job.state_changed_at)
            worker = self.workers.get(job_id)
            if needs_watch(job, triggered):
                self.cleaned.pop(job_id, None)
            elif worker is not None and worker.pending is None and worker.cleaned == terminal:
                self.cleaned[job_id] = terminal
                self.recovering.discard(job_id)
                self.scheduler.withdraw(job_id)
                del self.workers[job_id]
                self.retiring[asyncio.create_task(worker.close())] = job_id
                continue
            elif worker is None and (
                self.cleaned.get(job_id) == terminal or job.state == DONE and job_id not in self.recovering
            ):
                continue
            elif worker is None:
                # Don't let a large historical backlog open all its connections
                # at once after restart. Live and triggered jobs bypass this limit.
                if not recovery_budget:
                    continue
                recovery_budget -= 1
            if worker is None:
                worker = self.workers[job_id] = _Worker(job_id, self.make_service, self.web, self.dispatch, self.wake)
            worker.state = job.state

    def _pending_triggers(self) -> dict[str, dict[str, bool]]:
        """Map each pending trigger ID to whether it is a native observation hint."""
        pending: dict[str, dict[str, bool]] = {}
        for row in self.web.wq.pending_watch_trigger_sources():
            pending.setdefault(row.watch_id, {})[row.id] = row.source.startswith(INGRESS_TRIGGER_PREFIX)
        return pending

    def kick(self, now: datetime) -> None:
        triggers = self._pending_triggers()
        pending: dict[str, set[str]] = {}
        for job_id, key in self.scheduler.waiting:
            pending.setdefault(job_id, set()).add(key)
        for job_id, worker in self.workers.items():
            if worker.pending is None:
                worker.kick(pending.get(job_id, set()), now, set(triggers.get(job_id, {})))

    async def grant(self) -> list[dict[str, Any]]:
        triggers = self._pending_triggers()
        busy = set()
        for job_id, worker in self.workers.items():
            fresh = [native for tid, native in triggers.get(job_id, {}).items() if tid not in worker.sweep_triggers]
            if (
                worker.pending is not None or worker.sweep_before_grant
                or fresh and (not worker.sweep_prepared or not all(fresh))
            ):
                busy.add(job_id)
        held = {
            job_id for job_id, job in self.jobs.items() if job.state in HELD or job.state == DONE and job.conversation
        }
        recovering_slots = sum(
            len(self.dispatch.watches.q.held_watch_slots(watch_id=job_id).fetchall())
            for job_id, worker in self.workers.items()
            if worker.snapshot.bound is None
        )
        await self.scheduler.grant(
            self.workers,
            unavailable=busy | held,
            recovering_slots=recovering_slots,
            starting=[worker.starting for worker in self.workers.values() if worker.starting is not None],
        )
        # Before resumption, each non-deferred callback consumes one offer from
        # a finite queue that this worker cannot replenish. A later grant can
        # fill another free slot or skip a stale refusal. kick() resumes the
        # sweep as soon as no callback was submitted (capacity, defer or fence).
        admitted, self.admitted = self.admitted, []
        return admitted

    def owned_jobs(self) -> set[str]:
        """Jobs whose worktrees are not yet safe for the dispatcher's collector."""
        return (
            set(self.retiring.values())
            | {job_id for job_id, worker in self.workers.items() if worker.pending is not None}
            | {
                job_id
                for job_id, job in self.jobs.items()
                if job.state in (STOPPED, ARCHIVED)
                and self.cleaned.get(job_id) != (job.state, job.state_changed_at)
                or job.state == DONE
                and job.conversation
                and (job_id in self.workers or job_id in self.recovering)
            }
        )

    async def close(self) -> None:
        await asyncio.gather(*self.retiring, *(worker.close() for worker in self.workers.values()))


def make_worker_service(
    job_id: str,
    scheduler: Scheduler,
    resources: ExitStack,
    *,
    instance_root: Path,
    web_state: Path,
    make_manager: Callable[[], Any],
) -> WatchService:
    web = Store(web_state, migrate=False)
    resources.callback(web.db.close)
    dispatch = DispatchStore(instance_root / "dispatch.sqlite3", migrate=False)
    resources.callback(dispatch.db.close)
    return WatchService(
        job_id,
        store=dispatch.watches,
        web_store=web,
        manager=make_manager(),
        instance_root=instance_root,
        scheduler=scheduler,
    )
