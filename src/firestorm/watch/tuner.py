"""Sample local dispatcher telemetry for the $0 instance policy advisor."""

from __future__ import annotations

import json
import math
from collections import defaultdict
from collections.abc import Callable, Iterable
from dataclasses import asdict, dataclass
from datetime import datetime, timedelta
from typing import TYPE_CHECKING, Any

from firestorm.activity import WORKING_PHASES
from firestorm.bundles.personas import SEARCH
from firestorm.bundles.reconcile import read_reconcile_state
from firestorm.instance import CLASSES, InstancePolicy
from firestorm.storms import DONE, HELD

if TYPE_CHECKING:
    from pathlib import Path

    from firestorm.store import Store
    from firestorm.watch.scheduler import Scheduler
    from firestorm.watch.service import WatchService


_PERIOD = 60
_COOLDOWN = 10 * _PERIOD
_ROLLBACK_WINDOW = 30 * _PERIOD
_USAGE_WINDOW = timedelta(minutes=5)


@dataclass(frozen=True)
class Observation:
    target_id: str
    param_name: str
    # Immutable authority for this domain. Do not compare samples over a change of bounds or binding.
    binding: str
    current: int
    minimum: int
    maximum: int
    # The actual operator change, if any; a suggested value is never assumed to be live.
    changed_at: int | None
    signals: dict[str, Any]


class Advisor:
    """A dispatcher-local cadence gate with durable samples and append-only proposals."""

    def __init__(self, store: Store) -> None:
        self.store = store
        self._last_attempt: datetime | None = None

    def run(
        self,
        policy: InstancePolicy,
        revision: int,
        now: datetime,
        observe: Callable[[], Iterable[Observation]],
    ) -> None:
        if not policy.advises or (
            self._last_attempt is not None and now - self._last_attempt < timedelta(seconds=_PERIOD)
        ):
            return
        at = int(now.timestamp())
        last_cycle = self.store.q.last_tuner_cycle()
        if last_cycle and at - last_cycle.sampled_at < _PERIOD:
            return
        self._last_attempt = now
        previous = (
            json.loads(last_cycle.observations)
            if last_cycle and last_cycle.policy_revision == revision and at - last_cycle.sampled_at < 2 * _PERIOD
            else {}
        )
        samples: dict[str, Any] = {}
        proposals = []
        for item in observe():
            sample = asdict(item)
            samples[item.target_id] = sample
            before = previous.get(item.target_id)
            if not before or any(before[key] != sample[key] for key in sample if key != "signals"):
                continue  # Require two fresh cycles of the same live configuration.
            latest = self.store.q.last_tuner_proposal(target_id=item.target_id, param_name=item.param_name)
            cooling = latest is not None and at - latest.sampled_at < _COOLDOWN
            last_basis = (
                json.loads(latest.evidence)["current"]
                if latest is not None and latest.policy_revision == revision
                else None
            )
            same_binding = last_basis is not None and last_basis["binding"] == item.binding
            rollback_value = None
            if (
                latest is not None
                and latest.rollback_of is None
                and same_binding
                and item.changed_at is not None
                and latest.sampled_at < item.changed_at <= at <= latest.sampled_at + _ROLLBACK_WINDOW
                and item.current == latest.proposed_value
            ):
                rollback_value = latest.before_value
            if cooling and rollback_value is None:
                continue
            snapshot = {
                "sampled_at": at,
                "previous_at": last_cycle.sampled_at,
                "current": sample,
                "previous": before,
                "rollback_value": rollback_value,
            }
            try:
                proposal = _proposal(policy.tune(snapshot), item, rollback_value)
            except ValueError as exc:
                sample["fault"] = str(exc)[:300]
                continue
            if proposal is None:
                continue
            value, reason, rollback = proposal
            if cooling and not rollback:
                continue
            if (
                latest is not None
                and last_basis is not None
                and same_binding
                and last_basis["changed_at"] == item.changed_at
                and latest.before_value == item.current
                and latest.proposed_value == value
                and (latest.rollback_of is not None) == rollback
            ):
                continue  # Don't keep reissuing the same advice for an unchanged setting.
            proposals.append(
                {
                    "target_id": item.target_id,
                    "param_name": item.param_name,
                    "sampled_at": at,
                    "policy_revision": revision,
                    "before_value": item.current,
                    "proposed_value": value,
                    "rollback_of": latest.id if rollback and latest else None,
                    "reason": reason,
                    "evidence": json.dumps(snapshot, allow_nan=False),
                }
            )
        with self.store.q.transaction(mode="IMMEDIATE") as tx:
            tx.put_tuner_cycle(
                sampled_at=at, policy_revision=revision, observations=json.dumps(samples, allow_nan=False)
            )
            for proposal in proposals:
                tx.insert_tuner_proposal(**proposal)


def _proposal(result: Any, item: Observation, rollback_value: int | None) -> tuple[int, str, bool] | None:
    if result is None:
        return None
    if not isinstance(result, dict) or set(result) != {"value", "reason", "rollback"}:
        raise ValueError("tune() must return None or a dict with value, reason and rollback")
    value, reason, rollback = result["value"], result["reason"], result["rollback"]
    if type(value) is not int or not item.minimum <= value <= item.maximum or abs(value - item.current) != 1:
        raise ValueError("tune() value must be a one-step change within the declared bounds")
    if type(rollback) is not bool or (rollback and value != rollback_value):
        raise ValueError("tune() rollback must name the eligible prior value")
    if not isinstance(reason, str) or not 1 <= len(reason.strip()) <= 300:
        raise ValueError("tune() reason must be 1 to 300 characters")
    return value, reason.strip(), rollback


def observe_slots(
    instance_root: Path, store: Store, services: dict[str, WatchService], scheduler: Scheduler, now: datetime
) -> Iterable[Observation]:
    """Read the scheduler's latest cycle and the actual bound Stormfile, never one from a work branch."""
    reconciled = read_reconcile_state(instance_root)
    telemetry = None
    for job_id, service in sorted(services.items()):
        bound = service.bound
        if (
            bound is None
            or bound.advisory_slots is None
            or bound.manifest_id is None
            or not bound.config.enabled
            or service.work is None
            or service.fault
            or service.conversation is not None
        ):
            continue
        trusted = reconciled.get(bound.config.repo, {})
        if not trusted.get("stormfile_path") or trusted.get("error") or trusted.get("manifest_id") != bound.manifest_id:
            continue
        job = store.job(job_id)
        if job is None or job["state"] in (*HELD, DONE):
            continue
        name, low, high = bound.advisory_slots
        slots = bound.config.slots
        if not low <= slots <= high:
            continue
        override = bound.overrides.get(name)
        if store.tunable_overrides(job_id, now=now).get(name) != override:
            continue  # An owner edit or expiry has not been picked up by the worker binding yet.
        if override and (override["expires_at"] or override["value"] != slots):
            continue  # Leave temporary and clamped overrides to the owner.
        if telemetry is None:
            telemetry = _usage(store, now), _queues(scheduler)
        usage, queues = telemetry
        yield Observation(
            job_id,
            name,
            bound.manifest_id,
            slots,
            low,
            high,
            int(datetime.fromisoformat(override["updated_at"]).timestamp()) if override else None,
            {**usage[job_id], **queues[job_id], **_activity(service)},
        )


def _usage(store: Store, now: datetime) -> dict[str, dict[str, Any]]:
    """Use the persisted usage projections, not provider calls or transcript contents."""
    by_job: dict[str, dict[str, Any]] = defaultdict(
        lambda: {"credits": 0.0, "calls": 0, "unpriced_calls": 0, "retries": 0, "backoff_ms": 0}
    )
    since = (now - _USAGE_WINDOW).isoformat()
    for row in store.usage_credits(since):
        signals = by_job[row["job_id"]]
        signals["calls"] += row["calls"]
        credits = row["credits"]
        if credits is None or not math.isfinite(credits):
            signals["unpriced_calls"] += row["calls"]
        else:
            signals["credits"] += credits
    for row in store.backpressure(since):
        signals = by_job[row["job_id"]]
        signals["retries"] += row["retries"]
        signals["backoff_ms"] += row["backoff_ms"]
    return by_job


def _queues(scheduler: Scheduler) -> dict[str, dict[str, dict[str, int]]]:
    by_job = defaultdict(lambda: {kind: dict.fromkeys(CLASSES, 0) for kind in ("depth", "slot_wait")})
    for request in scheduler.waiting.values():
        if not request.worker or request.background or request.held == "its job is not running":
            continue
        queue = by_job[request.job_id]
        queue["depth"][request.request_class] += 1
        if request.slots_only_wait:
            queue["slot_wait"][request.request_class] += 1
    return by_job


def _activity(service: WatchService) -> dict[str, Any]:
    phases = [
        service.admission_phase(case)
        for case in service.admission_cases()
        if case.slot >= 0 and getattr(case, "kind", None) != SEARCH
    ]
    active = sum(phase in WORKING_PHASES for phase in phases)
    return {
        "active_workers": active,
        "unknown_workers": sum(phase == "unknown" for phase in phases),
        "active_cycle_ratio": min(active / service.config.slots, 1.0),
    }
