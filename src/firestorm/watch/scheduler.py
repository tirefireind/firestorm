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

from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any, Awaitable, Callable

from firestorm.activity import WORKING_PHASES
from firestorm.bundles.personas import SEARCH
from firestorm.instance import CLASSES, UNBOUNDED, InstancePolicy, load_policy


@dataclass
class Request:
    job_id: str
    #: Stable within the job across sweeps: "pr:1306", "span:14".
    key: str
    request_class: str
    role: str
    #: What the source said about the item, for the queue page.
    reason: str
    #: Given a worker's free slot (or 0 for a head), starts the work and returns {"activation_id", "reason"}.
    start: Callable[[int, datetime], Awaitable[dict[str, Any]]]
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

    async def grant(self, services: dict[str, Any], now: datetime | None = None) -> list[dict[str, Any]]:
        """Start what fits, best first. `services` maps job id to its WatchService."""
        now = now or datetime.now(timezone.utc)
        self.refresh()
        policy = self.policy
        running = [
            (service, case, service.admission_phase(case))
            for service in services.values()
            if service.work is not None
            for case in service.admission_cases()
        ]
        active_workers = [
            (service, case) for service, case, phase in running if case.slot >= 0 and phase in WORKING_PHASES
        ]
        used = {
            "slots": len(active_workers),
            "compute": sum(policy.cost(service.role_of(case)) for service, case in active_workers),
        }
        activity = dict.fromkeys(("active", "idle", "paused", "unknown"), 0)

        def activity_bucket(phase: str) -> str:
            if phase in WORKING_PHASES:
                return "active"
            return phase if phase in {"idle", "paused"} else "unknown"

        for _, _, phase in running:
            activity[activity_bucket(phase)] += 1
        by_class: dict[str, int] = {}
        for service, case in active_workers:
            cls = service.request_class(case)
            by_class[cls] = by_class.get(cls, 0) + 1
        started = []

        def order(request: Request) -> tuple[bool, bool, int, bool, int, datetime, str, str]:
            service = services.get(request.job_id)
            chat = not request.worker and service is not None and service.conversation is not None
            return (
                not chat,
                request.background,
                policy.rank(request.request_class),
                not request.requested,
                request.priority,
                request.first_offered or now,
                request.job_id,
                request.key,
            )

        def load_without_search(*, yielding_active: bool = False) -> dict[str, Any]:
            load = {
                "slots": policy.slots,
                "compute": policy.compute,
                "slots_used": used["slots"],
                "compute_used": used["compute"],
                "running": dict(by_class),
            }
            if yielding_active:
                load["slots_used"] -= 1
                load["compute_used"] -= policy.cost(SEARCH)
                load["running"]["new"] -= 1
            return load

        def held(request: Request, load: dict[str, Any]) -> str:
            if not request.worker:
                return ""
            compute = policy.cost(request.role)
            if policy.compute is not None and load["compute_used"] + compute > policy.compute:
                return (
                    f"the instance has {policy.compute - load['compute_used']} of {policy.compute} compute "
                    f"free; this needs {compute}"
                )
            return policy.admit(request.view(now, compute), load) or ""

        for request in sorted(self.waiting.values(), key=order):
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
            compute = policy.cost(request.role)
            free = service.free_slots() if request.worker else [0]  # The head has a dedicated checkout.
            hold = held(request, load_without_search())
            if (not free or hold) and not request.background and request.role != SEARCH:
                for owner, case, phase in running.copy():
                    if getattr(case, "kind", "") != SEARCH or (not free and owner is not service):
                        continue
                    active = phase in WORKING_PHASES
                    if (free and not active) or held(request, load_without_search(yielding_active=active)):
                        continue
                    if not await owner.yield_search(case, now):
                        continue
                    running.remove((owner, case, phase))
                    activity[activity_bucket(phase)] -= 1
                    if active:
                        used["slots"] -= 1
                        used["compute"] -= policy.cost(SEARCH)
                        by_class["new"] -= 1
                    free, hold = service.free_slots(), held(request, load_without_search())
                    break
            if not free or hold:
                request.slots_only_wait = not free and not hold
                request.held = hold if free else "no free slot"
                if request.capacity_lost:
                    request.capacity_lost()
                continue
            try:
                result = await request.start(free[0], now)
            except Exception as exc:  # A start that fails leaves the rest of the queue to run.
                result = {"activation_id": None, "reason": f"could not start: {exc}"[:300]}
            if request.background and result.get("defer"):
                request.held = result["reason"]
                continue
            del self.waiting[(request.job_id, request.key)]
            if result.get("activation_id"):
                activity["active"] += 1
                if request.worker:
                    used["slots"] += 1
                    used["compute"] += compute
                    by_class[request.request_class] = by_class.get(request.request_class, 0) + 1
            started.append({"job": request.job_id, "key": request.key, "class": request.request_class, **result})
        for request in self.waiting.values():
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
                    "slots_used": used["slots"],
                    "compute_used": used["compute"],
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
                        **request.view(now, policy.cost(request.role) if request.worker else 0),
                        "reason": request.reason,
                        "held": request.held,
                        "waiting_since": (request.first_offered or now).isoformat(),
                    }
                    for request in sorted(self.waiting.values(), key=order)
                ],
            )
        return started
