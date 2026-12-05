"""Admission: which of the work every source found starts now.

A source's sweep no longer starts what it finds. It offers each item as a request,
classed by how near it is to trunk, and the scheduler admits requests from every
job against one instance policy: highest class first, then priority and age,
while the instance has slots and compute to spare, the job has a free slot of its
own, and the policy's `admit()` hook does not hold it.

A job's requests are replaced by its next sweep, so a request is at most one sweep
old when it starts, and its `start` re-checks what it needs (a head that moved, a
session still held) before launching. Admission runs every tick, so a slot freed
by a finished activation is filled from the queue without waiting for a sweep.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any, Awaitable, Callable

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
    #: Given the job's free slot, starts the work and returns {"activation_id", "reason"}.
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
            (service, case)
            for service in services.values()
            if service.work is not None
            for case in getattr(service, "admission_cases", service.work.running)()
        ]
        used = {"slots": len(running), "compute": sum(policy.cost(service.role_of(case)) for service, case in running)}
        by_class: dict[str, int] = {}
        for service, case in running:
            by_class[service.request_class(case)] = by_class.get(service.request_class(case), 0) + 1
        started = []

        def order(request: Request) -> tuple[bool, int, bool, int, datetime, str, str]:
            return (
                request.background,
                policy.rank(request.request_class),
                not request.requested,
                request.priority,
                request.first_offered or now,
                request.job_id,
                request.key,
            )

        def load_without(other: Any = None) -> dict[str, Any]:
            load = {
                "slots": policy.slots,
                "compute": policy.compute,
                "slots_used": used["slots"],
                "compute_used": used["compute"],
                "running": dict(by_class),
            }
            if other:
                load["slots_used"] -= 1
                load["compute_used"] -= policy.cost(SEARCH)
                load["running"]["new"] -= 1
            return load

        def held(request: Request, load: dict[str, Any]) -> str:
            compute = policy.cost(request.role)
            if load["slots_used"] >= policy.slots:
                return f"the instance is running {load['slots_used']} of {policy.slots} agents"
            if load["compute_used"] + compute > policy.compute:
                return (
                    f"the instance has {policy.compute - load['compute_used']} of {policy.compute} compute "
                    f"free; this needs {compute}"
                )
            return policy.admit(request.view(now, compute), load) or ""

        for request in sorted(self.waiting.values(), key=order):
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
            free = service.free_slots()
            hold = held(request, load_without())
            if (not free or hold) and not request.background:
                for owner, case in running.copy():
                    if getattr(case, "kind", "") != SEARCH or (not free and owner is not service):
                        continue
                    if held(request, load_without(case)) or not await owner.yield_search(case, now):
                        continue
                    running.remove((owner, case))
                    used["slots"] -= 1
                    used["compute"] -= policy.cost(SEARCH)
                    by_class["new"] -= 1
                    free, hold = service.free_slots(), held(request, load_without())
                    break
            if not free or hold:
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
                    "at": now.isoformat(),
                },
                [
                    {
                        **request.view(now, policy.cost(request.role)),
                        "reason": request.reason,
                        "held": request.held,
                        "waiting_since": (request.first_offered or now).isoformat(),
                    }
                    for request in sorted(self.waiting.values(), key=order)
                ],
            )
        return started
