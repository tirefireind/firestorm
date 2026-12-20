"""A prime's Efficacy Scorecard: whether its run is landing work, from what Firestorm already records.

Deterministic and free: no model is asked anything. A watchdog samples it on a schedule and wakes
its bounded auditor only when an alarm trips. Each alarm is a failure seen in a real run:

- dry_spin: tasks ending without a pull request, or hours passing, with nothing merged and no
  tracked ledger row retired since the last merge.
- token_starvation: tokens held by tasks nothing is running for and nothing is pending on, or most
  tokens held while few sessions run, for longer than a lapse.
- plan_thrash: a plan item churned through many events without being integrated, or the plan as a
  whole churning since the last merge.
- fake_closure: an item integrated at a commit that is not on the working branch, or at the base it
  was cut from: administrative closure, not landed work.
- escalation_churn: questions to the director left to expire, or pull requests parked on the
  director's turn.
- zero_delta_drift: merges in a row onto the working branch that retired no row of any tracked
  debt ledger: work landing beside the burndown list instead of on it.
"""

from __future__ import annotations

from collections.abc import Callable, Mapping, Sequence
from dataclasses import asdict, dataclass, field
from datetime import datetime
from functools import cached_property, lru_cache
from typing import Any

from firestorm.bundles.execution import PinnedRules
from firestorm.bundles.manifest import Bundle, digest
from firestorm.bundles.runtime import record
from firestorm.bundles.stormfile import DEFS

_RULES = "@firestorm//defs:watchdog.star"


class SamplingPolicy:
    """One immutable sampling binding, with slot-local defaults for older manifests."""

    def __init__(self, bundle: Bundle | None = None, decisions: Mapping[str, dict[str, str]] | None = None) -> None:
        self._bundle = bundle
        self._decisions = dict(decisions or {})

    @cached_property
    def _rules(self) -> PinnedRules:
        assert self._bundle is not None
        return PinnedRules(self._bundle)

    def _binding(self, name: str) -> tuple[SamplingPolicy, dict[str, str]]:
        if ref := self._decisions.get(name):
            return self, ref
        return _installed_policy(), {"kind": "graph_ref", "label": _RULES, "name": name}

    def decide(self, name: str, *facts: Any) -> Any:
        policy, ref = self._binding(name)
        return policy._rules.policy(ref)(*facts)

    def wake(self, card: dict[str, Any], recent: list[str], *, has_auditor: bool) -> dict[str, Any]:
        policy, ref = self._binding("wake")
        result, path = policy._rules.traced_policy(ref)(card, recent)
        if has_auditor and result["fresh"] and path:
            # Resolve the requested handoff before persisting a woke receipt. A graph
            # cannot launch a session; the host still queues and admits the auditor.
            policy._rules.native.graph(ref).resolve_handoff(path[-1], "audit", "spawn_actor")
        return result


@lru_cache(maxsize=1)
def _installed_policy() -> SamplingPolicy:
    source = DEFS.joinpath("watchdog.star").read_text()
    key = digest(source)
    return SamplingPolicy(Bundle({"modules": {_RULES: key}}, {key: source}))


#: Task outcomes that land nothing.
DRY = ("no_fix", "no_change")


@dataclass(frozen=True)
class Thresholds:
    dry_spin_tasks: int = 5
    dry_spin_hours: float = 3.0
    max_idle_token_hours: float = 2.0
    starvation_minutes: int = 45
    max_item_events: int = 12
    max_plan_events: int = 35
    expired_consultations: int = 2
    director_parked: int = 2
    #: Merges in a row onto the working branch that retired no tracked debt row.
    zero_delta_merges: int = 3


@dataclass(frozen=True)
class Activity:
    """One activation on a task: its implementer, a follow-up, a rebase."""

    task: int
    state: str
    started_at: datetime
    finished_at: datetime | None = None
    pr: int | None = None
    detail: str = ""

    @property
    def dry(self) -> bool:
        return self.finished_at is not None and self.pr is None and self.state in DRY


@dataclass(frozen=True)
class Held:
    """A token a task holds, with Firestorm's turn for it."""

    task: int
    turn: str
    reason: str
    since: datetime
    running: bool
    pr: int | None = None


@dataclass(frozen=True)
class PlanEvent:
    item: str
    event: str
    ts: datetime
    sha: str | None = None
    #: A queued item's done and note, as the prime wrote them.
    text: str = ""
    #: Who wrote it: the prime as `head:<job>`, a worker under its own name.
    by: str = ""


@dataclass
class Scorecard:
    since: str
    #: When the run last landed work, if it ever did: what a run's alarms are about.
    last_merge: str | None
    dry_tasks: list[int]
    dry_hours: float
    ledger_reduction: int
    tokens: int
    held: int
    running: int
    starved: bool
    idle: list[dict[str, Any]]
    thrash: list[dict[str, Any]]
    plan_events: int
    fake_closures: list[dict[str, Any]]
    expired_consultations: int
    director_parked: list[int]
    #: The latest merges in a row onto the working branch that retired no tracked debt row.
    zero_delta_merges: int = 0
    alarms: list[dict[str, str]] = field(default_factory=list)
    ledger_reduction_since_last_merge: int = 0
    parked_tasks: list[dict[str, Any]] = field(default_factory=list)
    unaccounted_rows: int = 0
    last_grade: str = ""

    def as_dict(self) -> dict[str, Any]:
        return asdict(self)


def scorecard(
    *,
    now: datetime,
    last_merge: datetime | None,
    window_start: datetime,
    activities: Sequence[Activity],
    held: Sequence[Held],
    tokens: int,
    plan: Sequence[PlanEvent],
    expired_consultations: int,
    on_branch: Callable[[str], bool],
    branch_base: str | None,
    ledger_reduction: int = 0,
    starved_since: datetime | None = None,
    thresholds: Thresholds = Thresholds(),
    zero_delta_merges: int = 0,
    slots: int | None = None,
    used_tokens: int | None = None,
    child_tokens: int = 0,
    ledger_reduction_since_last_merge: int | None = None,
    unaccounted_rows: int = 0,
    unaccounted_ledgers: dict[str, int] | None = None,
    last_grade: str = "",
    decide: Callable[..., dict[str, Any]] | None = None,
) -> Scorecard:
    """The scorecard since the last merge (or the window's start), and the alarms it trips. A
    starvation already seen at `starved_since` alarms once it has lasted past the lapse."""
    since = max(last_merge or window_start, window_start)
    after = [activity for activity in activities if (activity.finished_at or now) > since]
    dry = sorted({activity.task for activity in after if activity.dry and activity.finished_at > since})
    worked = [activity.started_at for activity in after]
    dry_hours = round((now - max(since, min(worked))).total_seconds() / 3600, 2) if worked else 0.0

    # Only what happened since the last merge alarms: an item that churned, or was closed falsely,
    # before it is history. The same working-branch merge can close several rows.
    fake, counts, live = [], {}, set()
    for event in sorted(plan, key=lambda event: event.ts):
        # An item's churn counts only since the last merge: its history before that is history.
        # Landing or discarding an item ends its churn: a discard is pruning, never a closure to check.
        counts[event.item] = (
            0 if event.event in ("integrated", "discarded") else counts.get(event.item, 0) + (event.ts > since)
        )
        if event.ts > since:
            live.add(event.item)
        if event.event == "discarded":
            # A discard retracts a mistaken closure of the same item.
            fake = [entry for entry in fake if entry["item"] != event.item]
            continue
        if event.event != "integrated":
            continue
        if event.ts > since and (
            not event.sha or (branch_base or "").startswith(event.sha.lower()) or not on_branch(event.sha)
        ):
            fake.append({"item": event.item, "sha": event.sha, "at": event.ts.isoformat()})
    # The plan churns when the prime re-plans: workers claiming, checkpointing and releasing their items in
    # parallel, and items landing or being dropped, are the plan working.
    plan_events = sum(
        1
        for event in plan
        if event.ts > since
        and (
            event.event in ("queued", "discovered")
            or (event.by.startswith("head:") and event.event not in ("integrated", "discarded", "checkpoint"))
        )
    )
    card = {
        "since": since.isoformat(),
        "last_merge": last_merge.isoformat() if last_merge else None,
        "dry_tasks": dry,
        "dry_hours": dry_hours,
        "ledger_reduction": ledger_reduction,
        "ledger_reduction_since_last_merge": (
            ledger_reduction if ledger_reduction_since_last_merge is None else ledger_reduction_since_last_merge
        ),
        "tokens": tokens,
        "plan_events": plan_events,
        "fake_closures": fake,
        "expired_consultations": expired_consultations,
        "zero_delta_merges": zero_delta_merges,
        "unaccounted_rows": unaccounted_rows,
        "last_grade": last_grade,
    }
    evidence = record(
        card=card,
        held=[
            {
                **asdict(token),
                "since": token.since.isoformat(),
                "age_seconds": (now - token.since).total_seconds(),
            }
            for token in held
        ],
        used_tokens=used_tokens,
        slots=slots,
        child_tokens=child_tokens,
        counts=counts,
        live=sorted(live),
        thresholds=asdict(thresholds),
        unaccounted_ledgers=unaccounted_ledgers or {},
        since_display=f"{since:%Y-%m-%d %H:%M}",
        starved_seconds=(now - starved_since).total_seconds() if starved_since is not None else -1,
        starved_display=f"{starved_since:%H:%M}" if starved_since is not None else "",
    )
    return Scorecard(**(decide or _installed_policy().decide)("score", evidence))
