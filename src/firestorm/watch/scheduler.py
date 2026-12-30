"""Admission: which of the work every source found starts now.

A source's sweep no longer starts what it finds. It offers each item as a request,
classed by how near it is to trunk. Worker requests need one of their own job's
checkout slots, and may be held by instance-wide active worker compute pressure
or the policy's `admit()` hook. Heads have their own checkout and start outside
that policy; detached human conversations go first.

A job's requests are replaced by its next sweep, so a request is at most one sweep
old when it starts, and its `start` re-checks what it needs (a head that moved, a
session still held) before launching. Admission runs every tick, so a slot freed
by a finished activation is filled from the queue without waiting for a sweep.
"""

from __future__ import annotations

from collections.abc import Awaitable, Callable, Collection
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from typing import Any

from firestorm.activity import WORKING_PHASES
from firestorm.instance import CLASSES, UNBOUNDED, InstancePolicy, load_policy
from firestorm.plugins.agent import SCHEDULER_RECOVERY_COMPUTE_FLOOR
from firestorm.plugins.saved import SEARCH


@dataclass
class Request:
    job_id: str
    #: Stable within the job across sweeps: "pr:1306", "span:14".
    key: str
    request_class: str
    role: str
    #: What the source said about the item, for the queue page.
    reason: str
    #: Start in the given slot (or 0 for a head). None means queued on a watch thread.
    #: Return {"activation_id", "reason"}, or {"defer": True, "reason"} to keep the offer without taking the slot.
    start: Callable[[int, datetime], Awaitable[dict[str, Any] | None]]
    #: Tells the source's turn table why the item has not started.
    note: Callable[[str], None] | None = None
    #: Another flow asked for this item (a review a supervisor requested): it goes first in its class.
    requested: bool = False
    first_offered: datetime | None = None
    held: str = ""
    noted: str = ""
    #: Lower values go sooner within the request's class and explicit-request tier.
    priority: int = 0
    background: bool = False
    capacity_lost: Callable[[], None] | None = None
    #: A head uses its own checkout and is not subject to worker backpressure.
    worker: bool = True
    #: Observation only: another checkout would suffice at the latest admission check.
    slots_only_wait: bool = False
    defer_for: timedelta = timedelta(0)
    retry_at: datetime | None = None
    #: Within the same class and request tier, finish admitted workflows before opening more.
    continuing: bool = False
    #: A direct review can revalidate its offer before a prepared source sweep.
    revalidates_review: bool = False

    def waiting_reason(self) -> str:
        """What the turn table says while it waits: a job's own slots, or the instance's say."""
        why = "waiting for a free slot" if self.held == "no free slot" else f"waiting: {self.held}"
        return f"{self.reason}; {why}"

    def view(self, now: datetime, compute: int) -> dict[str, Any]:
        waited = (now - self.first_offered).total_seconds() if self.first_offered else 0.0
        return {
            "job": self.job_id,
            "key": self.key,
            "class": self.request_class,
            "role": self.role,
            "compute": compute,
            "priority": self.priority,
            "waited_seconds": int(waited),
        }


@dataclass(frozen=True)
class _WorkerCharge:
    """One active worker slot, its configured compute, and its admission bucket."""

    request_class: str
    compute: int


@dataclass
class Scheduler:
    """One per dispatcher. `policy_source` reads the instance policy's current revision
    as (revision, Starlark); a WatchService run on its own makes its own, unbounded."""

    policy_source: Callable[[], tuple[int, str] | None] | None = None
    record: Callable[[dict[str, Any], list[dict[str, Any]]], None] | None = None
    waiting: dict[tuple[str, str], Request] = field(default_factory=dict)
    policy: InstancePolicy = UNBOUNDED
    revision: int = 0
    fault: str | None = None

    def offer(self, job_id: str, requests: list[Request], now: datetime) -> None:
        """Replace what `job_id` is waiting for with this sweep's findings."""
        earlier = {key: request for key, request in self.waiting.items() if key[0] == job_id}
        for key in earlier:
            del self.waiting[key]
        for request in requests:
            if request.request_class not in CLASSES:
                raise ValueError(f"unknown request class {request.request_class!r}")
            before = earlier.get((job_id, request.key))
            request.first_offered = before.first_offered if before else now
            if before and before.retry_at is not None and now < before.retry_at:
                request.retry_at, request.held = before.retry_at, before.held
            self.waiting[(job_id, request.key)] = request

    def withdraw(self, job_id: str) -> None:
        for key in [key for key in self.waiting if key[0] == job_id]:
            del self.waiting[key]

    def refresh(self) -> None:
        """Load the instance policy's current revision; keep the last good one on a fault."""
        if self.policy_source is None:
            return
        current = self.policy_source()
        if current is None or current[0] == self.revision:
            return
        try:
            self.policy, self.revision, self.fault = load_policy(current[1]), current[0], None
        except ValueError as exc:
            self.fault = f"instance policy revision {current[0]} cannot run: {exc}"[:300]

    async def grant(
        self,
        services: dict[str, Any],
        now: datetime | None = None,
        *,
        unavailable: Collection[str] = (),
        recovering_slots: int = 0,
        starting: Collection[Request] = (),
    ) -> list[dict[str, Any]]:
        """Start what fits, best first. Busy watches and pending starts still count toward load."""
        unavailable = set(unavailable)
        now = now or datetime.now(UTC)
        self.refresh()
        policy = self.policy
        # At startup an unbound watch can have durable leases before it publishes
        # case roles/classes. Reserve their load pessimistically, not the entire queue.
        slots_used = recovering_slots
        compute_used = recovering_slots * max((SCHEDULER_RECOVERY_COMPUTE_FLOOR, *policy.costs.values()))
        by_class = dict.fromkeys(CLASSES, recovering_slots) if recovering_slots else {}
        activity = dict.fromkeys(("active", "idle", "paused", "unknown"), 0)
        activity["unknown"] = recovering_slots

        def apply_charge(charge: _WorkerCharge, change: int) -> None:
            nonlocal slots_used, compute_used
            slots_used += change
            compute_used += change * charge.compute
            cls = charge.request_class
            by_class[cls] = by_class.get(cls, 0) + change

        running = []
        for service in services.values():
            if service.work is None:
                continue
            for case in service.admission_cases():
                phase = service.admission_phase(case)
                active = phase in WORKING_PHASES
                bucket = "active" if active else phase if phase in {"idle", "paused"} else "unknown"
                activity[bucket] += 1
                charge = None
                if case.slot >= 0 and active:
                    charge = _WorkerCharge(service.request_class(case), policy.cost(service.role_of(case)))
                    apply_charge(charge, 1)
                running.append((service, case, bucket, charge))
        started = []

        def request_compute(request: Request) -> int:
            return policy.cost(request.role) if request.worker else 0

        def charge_start(request: Request) -> None:
            activity["active"] += 1
            if request.worker:
                apply_charge(_WorkerCharge(request.request_class, request_compute(request)), 1)

        # A dispatched start might still be fetching, before any lease or runner exists.
        for request in starting:
            charge_start(request)

        def order(request: Request) -> tuple[bool, bool, int, bool, bool, int, datetime, str, str]:
            service = services.get(request.job_id)
            chat = not request.worker and service is not None and service.conversation is not None
            return (
                not chat,
                request.background,
                policy.rank(request.request_class),
                not request.requested,
                not request.continuing,
                request.priority,
                request.first_offered or now,
                request.job_id,
                request.key,
            )

        def load_without(released: _WorkerCharge | None = None) -> dict[str, Any]:
            classes = dict(by_class)
            if released is not None:
                classes[released.request_class] -= 1
            return {
                "slots": policy.slots,
                "compute": policy.compute,
                "slots_used": slots_used - (released is not None),
                "compute_used": compute_used - (released.compute if released is not None else 0),
                "running": classes,
            }

        def held(request: Request, load: dict[str, Any]) -> str:
            if not request.worker:
                return ""
            compute = request_compute(request)
            if policy.compute is not None and load["compute_used"] + compute > policy.compute:
                return (
                    f"the instance has {policy.compute - load['compute_used']} of {policy.compute} compute "
                    f"free; this needs {compute}"
                )
            return policy.admit(request.view(now, compute), load) or ""

        for request in sorted(self.waiting.values(), key=order):
            if request.job_id in unavailable:
                continue  # Its sweep owns the source and may replace these requests.
            request.slots_only_wait = False
            service = services.get(request.job_id)
            if service is None or service.bound is None or not service.config.enabled:
                request.held = "its job is not running"
                if request.capacity_lost:
                    request.capacity_lost()
                continue
            if request.background and any(
                not r.background and r.job_id == request.job_id for r in self.waiting.values()
            ):
                request.held = "ordinary work is queued for this job"
                if request.capacity_lost:
                    request.capacity_lost()
                continue
            free = service.free_slots() if request.worker else [0]  # The head has a dedicated checkout.
            hold = held(request, load_without())
            if (not free or hold) and not request.background and request.role != SEARCH:
                for owner, case, bucket, charge in running.copy():
                    if (
                        getattr(case, "kind", "") != SEARCH
                        or (unavailable and owner.job_id in unavailable)
                        or (not free and owner is not service)
                    ):
                        continue
                    if (free and charge is None) or held(request, load_without(charge)):
                        continue
                    yielded = await owner.yield_search(case, now)
                    if yielded is None:
                        unavailable.add(owner.job_id)
                        break  # Don't release its charge until the watch confirms the yield.
                    if not yielded:
                        continue
                    running.remove((owner, case, bucket, charge))
                    activity[bucket] -= 1
                    if charge is not None:
                        apply_charge(charge, -1)
                    free, hold = service.free_slots(), held(request, load_without())
                    break
            if not free or hold:
                request.slots_only_wait = not free and not hold
                request.held = hold if free else "no free slot"
                if request.capacity_lost:
                    request.capacity_lost()
                continue
            if request.retry_at is not None and now < request.retry_at:
                continue  # Still check capacity so background work can reset its idle clock.
            try:
                result = await request.start(free[0], now)
            except Exception as exc:  # noqa: BLE001 -- leave the rest of the queue running.
                result = {"activation_id": None, "reason": f"could not start: {exc}"[:300]}
            if result is None:
                unavailable.add(request.job_id)
                request.held = "starting"
                charge_start(request)
                continue  # The watch will deliver the result and a new snapshot together.
            if (outcome := self.finish_start(request, result, now=now)) is not None:
                if result.get("activation_id"):
                    charge_start(request)
                started.append(outcome)
        for request in self.waiting.values():
            if request.job_id in unavailable:
                continue
            said = request.waiting_reason()
            if request.note is not None and said != request.noted:
                request.note(said)
                request.noted = said
        if self.record is not None:
            self.record(
                {
                    "policy_revision": self.revision,
                    "fault": self.fault,
                    "slots": policy.slots,
                    "compute": policy.compute,
                    "slots_used": slots_used,
                    "compute_used": compute_used,
                    "activity": activity,
                    "resources": {
                        job_id: service.resource_usage()
                        for job_id, service in sorted(services.items())
                        if service.bound is not None and service.work is not None and service.conversation is None
                    },
                    "at": now.isoformat(),
                },
                [
                    {
                        **request.view(now, request_compute(request)),
                        "reason": request.reason,
                        "held": request.held,
                        "waiting_since": (request.first_offered or now).isoformat(),
                    }
                    for request in sorted(self.waiting.values(), key=order)
                ],
            )
        return started

    def finish_start(
        self, request: Request, result: dict[str, Any], *, now: datetime | None = None
    ) -> dict[str, Any] | None:
        if result.get("defer"):
            request.held = result["reason"]
            if request.defer_for:
                request.retry_at = (now or datetime.now(UTC)) + request.defer_for
            return None
        del self.waiting[(request.job_id, request.key)]
        return {"job": request.job_id, "key": request.key, "class": request.request_class, **result}
