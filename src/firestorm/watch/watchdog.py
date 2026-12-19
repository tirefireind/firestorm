"""A prime's efficacy watchdog: its scorecard gathered from what Firestorm records, sampled on a
schedule at no model cost, a forensic dossier when an alarm trips, and the bounded actions the
watchdog's auditor may take, by the authority it was given.

The auditor is woken once per distinct alarm. It acts only through `act`:

- report_finding (advise and up): a durable finding on the job, and the director notified when
  it needs their judgment;
- prune_deadlock (steer and up): stop dead tasks and stuck child primes to free their tokens, and
  release thrashing plan items with a note;
- redrive_prime (redrive): append a compensating direction to the prime's goal, which re-drives
  it on a fresh session with its branches, pull requests, ledgers and plan intact.
"""

from __future__ import annotations

import json
import re
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from typing import Any, Callable

from firestorm.bundles.mirror import mirror, mirror_text
from firestorm.bundles.runtime import FlowHost
from firestorm.plugins.forgejo import GREEN
from firestorm.trackers.tattle import packaged_tracker
from firestorm.watch.efficacy import Activity, Held, PlanEvent, Scorecard, Thresholds, packaged_decision, scorecard
from firestorm.watch.mend_policy import MENDER

AUTHORITY = {
    "advise": ("report_finding",),
    "steer": ("report_finding", "prune_deadlock"),
    "redrive": ("report_finding", "prune_deadlock", "redrive_prime"),
}
SEVERITIES = ("info", "warning", "needs_director")
#: How far back a scorecard looks when nothing has merged.
WINDOW = timedelta(hours=24)
REDUCTION_WINDOW = timedelta(hours=6)
PRIORITY_LAPSE = timedelta(hours=2)


def _when(text: str | None) -> datetime | None:
    return datetime.fromisoformat(text) if text else None


#: How the prime is told of a merge: Firestorm's own, and one it saw on a pull request it follows.
MERGED = re.compile(r"Merged #\d+ into |#\d+ .* is merged at ")
LANDED = re.compile(r"(?: is merged at | It landed on it as |^Merged #\d+ into \S+ at )([0-9a-f]{7,40})")


@dataclass
class Sample:
    card: Scorecard
    #: An alarm this watchdog has not yet woken its auditor for.
    wake: bool
    #: The canonical causes for this wake.
    key: str = ""
    fresh: list[dict[str, str]] = field(default_factory=list)


class Watchdog:
    """The watchdog over one prime: `work` is the prime's supervising service."""

    def __init__(
        self, work: Any, *, thresholds: Thresholds = Thresholds(), on_branch: Callable[[str], bool] | None = None
    ) -> None:
        self.work, self.thresholds, self._on_branch = work, thresholds, on_branch
        self._decision_host: FlowHost | None = None
        self._decisions: dict[str, Any] = {}

    def _decide(self, name: str, *facts: Any) -> Any:
        if self._decision_host is None:
            bound = self.work.service.bound
            attributes = (bound.target or {}).get("attr", {})
            watchdog = (attributes.get("watchdog_ref") or {}).get("ref")
            if watchdog and bound.bundle:
                self._decision_host = FlowHost(bound.bundle)
                for flowset in bound.bundle.manifest["flowsets"]:
                    for flow in flowset["flows"]:
                        if flow["name"] == watchdog:
                            self._decisions = flow.get("decisions", {})
        if name in self._decisions:
            assert self._decision_host is not None
            return self._decision_host.call(self._decisions[name], *facts)
        return packaged_decision(name, *facts)

    @property
    def job(self) -> str:
        return self.work.config.id

    # -- the scorecard ---------------------------------------------------------------------------

    def _plan(self) -> list[PlanEvent]:
        plan = self.work.service.instance_root / "ledgers" / self.job / "plan.jsonl"
        if not plan.is_file():
            return []
        events = []
        for line in plan.read_text().splitlines():
            try:
                event = json.loads(line)
                events.append(
                    PlanEvent(
                        item=event["item"],
                        event=event["event"],
                        ts=_when(event["ts"].replace("Z", "+00:00")),
                        sha=event.get("sha"),
                        by=str(event.get("by") or ""),
                        text="\n\n".join(str(event[key]) for key in ("done", "note") if event.get(key)),
                    )
                )
            except (ValueError, KeyError, TypeError, AttributeError):
                continue
        return events

    def _branch_check(self) -> Callable[[str], bool]:
        """Whether a commit has landed on one of the prime's branches, and is not where one was cut."""
        if self._on_branch:
            return self._on_branch
        rows = self.work.records.branches(self.job)
        bases = {row.sha for row in rows}
        heads: list[str] = []
        # What Firestorm saw merge: a squash rewrites a pull request's head into a new commit, so the head
        # a plan names is credited by the merge Firestorm recorded, not by the branch's history.
        recorded_merges = (row.text for row in self.work.records.events(self.job) if MERGED.match(row.text))
        merged = {
            sha
            for text in recorded_merges
            for evidence in [text.rsplit(" is merged at ", 1)[-1] if text.startswith("#") else text]
            for sha in re.findall(r"\b[0-9a-f]{7,40}\b", evidence)
        }
        merged |= {
            case.head_sha
            for row in self.work.records.tasks(self.job)
            if row.state == "merged"
            for case in self.work.tasks.cases.for_span(self.job, row.task)
            if case.head_sha
        }

        def on_branch(sha: str) -> bool:
            # The branches are fetched into the watch's clone, whose history the check reads, and only
            # when an integration needs checking. The forge's head alone may not be in the clone yet.
            if not heads:
                heads.extend(head for head in (self.work.checkout.fetch_ref(row.branch) for row in rows) if head)
            # A plan names a commit as the forge shows it, often abbreviated; git names the merge base in full.
            sha = sha.lower()
            if len(sha) < 7 or any(base.startswith(sha) for base in bases):
                return False
            if any(landed.startswith(sha) or sha.startswith(landed) for landed in merged):
                return True
            return any((self.work.checkout.merge_base(sha, head) or "").startswith(sha) for head in heads)

        return on_branch

    def _ledger_retirements(
        self, refs: set[str], merge_times: dict[str, datetime]
    ) -> dict[tuple[str, str], tuple[datetime, int]]:
        """Count sampled debt retired at each first-parent commit, once across tracked working refs."""
        reduced = {}
        for ref in sorted(refs):
            history = self.work.ledgers.burndown(self.job, ref)
            commits = history["commits"]
            for series in history["series"]:
                if series.get("state", "tracked") != "tracked":
                    continue
                counts = {index: count for index, count, _share in series["points"]}
                for index, count in counts.items():
                    parent = counts.get(index + 1)
                    if parent is None or count >= parent:
                        continue
                    commit = commits[index]
                    sha = commit["sha"]
                    at = merge_times.get(sha) or merge_times.get(sha[:10]) or _when(commit["committed_at"])
                    if at is not None:
                        reduced[(series["name"], sha)] = (at, parent - count)
        return reduced

    def _priority_stall(
        self,
        now: datetime,
        tasks: list[Any],
        held: list[Held],
        activities: list[Activity],
        retirements: dict[tuple[str, str], tuple[datetime, int]],
        refs: set[str],
    ) -> dict[str, str] | None:
        work = self.work
        debt = work._debt_rows()
        name = work.smallest_debt_ledger(debt)
        if name is None or not any(_when(row.created_at) > now - PRIORITY_LAPSE for row in tasks):
            return None
        mapped = work.task_ledgers(tasks, {name})
        scoped = [row for row in tasks if name in mapped[row.task]]
        scoped_ids = {row.task for row in scoped}
        if any(token.task in scoped_ids and (token.running or token.turn == MENDER) for token in held):
            return None
        stranded = None
        for row in reversed(scoped):
            signature = work.records.signature(self.job, row.pr) if row.pr else None
            if signature:
                state, _head, mergeable, _reviews, ci = json.loads(signature)[:5]
                if state == "open":
                    if mergeable is True and ci in (*GREEN, "pending", "running"):
                        return None
                    stranded = stranded or row.pr
        starts = [
            _when(item["tracked_at"])
            for item in work.ledgers.status(self.job)
            if item["name"] == name and item["state"] == "tracked" and item["ref"] in refs
        ]
        observed = [min(starts, default=now - WINDOW)]
        observed.extend(at for (ledger, _sha), (at, _count) in retirements.items() if ledger == name)
        observed.extend(_when(row.closed_at or row.created_at) for row in scoped)
        observed.extend(
            activity.finished_at or activity.started_at for activity in activities if activity.task in scoped_ids
        )
        since = max(observed)
        if now - since < PRIORITY_LAPSE or not any(
            row.task not in scoped_ids and _when(row.created_at) > since for row in tasks
        ):
            return None
        return {
            "name": "priority_stall",
            "target": f"{name}, #{stranded}" if stranded else name,
            "detail": (
                f"{name} has {len(debt[name])} rows and has gone {(now - since).total_seconds() / 3600:.1f} h "
                "without a row reduction, a pending task, or a mergeable PR in CI while other work started."
            ),
            "recommendation": (
                f"Assign a restack or CI attribution task for #{stranded} on {name}, or close it if obsolete."
                if stranded
                else f"Assign a task to retire the next row in {name}."
            ),
        }

    def gather(self, now: datetime, *, starved_since: datetime | None = None) -> Scorecard:
        work, job = self.work, self.job
        tasks = work.records.tasks(job)
        merged = [_when(row.closed_at) for row in tasks if row.state == "merged" and row.closed_at]
        # A merge the prime was told of counts whatever became of its task: one may merge after its task stopped.
        merge_events = [row for row in work.records.events(job) if MERGED.match(row.text)]
        merged += [_when(row.at) for row in merge_events]
        last_merge = max(merged) if merged else None
        cases = {row.task: work.tasks.cases.for_span(job, row.task) for row in tasks}
        activities = [
            Activity(
                task=task,
                state=case.state,
                started_at=_when(case.started_at),
                finished_at=_when(case.finished_at),
                pr=case.pr,
                detail=case.detail or "",
            )
            for task, rows in cases.items()
            for case in rows
            if case.state != "retired"
        ]
        seen = {row.span: row for row in work.service.store.q.mend_observations(watch_id=job).fetchall()}
        held = []
        for row in tasks:
            if row.state != "open":
                continue
            running = any(case.state == "running" for case in cases[row.task])
            prs = [case.pr for case in cases[row.task] if case.pr]
            observed = seen.get(row.task)
            held.append(
                Held(
                    task=row.task,
                    turn=observed.turn if observed else MENDER,
                    reason=observed.reason if observed else "not yet observed",
                    since=_when(observed.since) if observed else _when(row.created_at),
                    running=running,
                    pr=row.pr or (prs[-1] if prs else None),
                )
            )
        window_start = now - WINDOW
        since = max(last_merge or window_start, window_start)
        refs = work._own_branches() - {work.config.trusted_ref}
        retirements = self._ledger_retirements(
            refs, {match[1]: _when(row.at) for row in merge_events if (match := LANDED.search(row.text))}
        )
        usage = work.service.store.supervisor_usage(job)
        unaccounted = work.unaccounted_debt()
        unaccounted_ledgers = {name: len(rows) for name, rows in unaccounted.items()}
        goal_row = work.records.goal_loop(job)
        card = scorecard(
            now=now,
            last_merge=last_merge,
            window_start=window_start,
            activities=activities,
            held=held,
            tokens=work.allocation.tokens,
            plan=self._plan(),
            expired_consultations=work.service.web_store.unanswered_questions_since(job, since),
            on_branch=self._branch_check(),
            branch_base=None,
            ledger_reduction=sum(count for at, count in retirements.values() if now - REDUCTION_WINDOW <= at <= now),
            ledger_reduction_since_last_merge=sum(count for at, count in retirements.values() if since < at <= now),
            starved_since=starved_since,
            thresholds=self.thresholds,
            zero_delta_merges=len(work.zero_delta_run()),
            slots=work.config.slots,
            used_tokens=sum(usage.values()),
            child_tokens=usage["supervisor"],
            unaccounted_rows=sum(unaccounted_ledgers.values()),
            unaccounted_ledgers=unaccounted_ledgers,
            last_grade=goal_row.grade if goal_row else "",
            decide=self._decide,
        )
        if alarm := self._priority_stall(now, tasks, held, activities, retirements, refs):
            card.alarms.append(alarm)
        return card

    def sample(self, now: datetime) -> Sample:
        """Score the run, keep the sample, and say whether its alarms are new since the auditor last woke."""
        q = self.work.service.store.q
        last = q.latest_efficacy_sample(watch_id=self.job)
        starved_since = (
            (_when(last.starved_since) or _when(last.at)) if last and json.loads(last.card)["starved"] else None
        )
        card = self.gather(now, starved_since=starved_since)
        seconds = self._decide("cooldown_seconds")
        if type(seconds) is not int or not 0 <= seconds <= 86400:
            raise ValueError("watchdog cooldown must return seconds between zero and one day")
        recent = set()
        after = (now - timedelta(seconds=seconds)).isoformat()
        for row in q.recent_woken_efficacy_keys(watch_id=self.job, after=after).fetchall():
            if row.alarm_key.startswith("["):  # Samples before cause-based deduplication used a different key.
                recent.update(json.loads(row.alarm_key))
        decided = self._decide("wake", card.as_dict(), sorted(recent))
        card.alarms = decided["alarms"]
        key = json.dumps(decided["keys"], separators=(",", ":")) if decided["keys"] else ""
        fresh = decided["fresh"]
        wake = bool(fresh)
        with self.work.service.store.db:
            q.insert_efficacy_sample(
                watch_id=self.job,
                at=now.isoformat(),
                card=json.dumps(card.as_dict()),
                starved_since=(starved_since or now).isoformat() if card.starved else None,
                alarm_key=key,
                woke=int(wake),
            )
        return Sample(card=card, wake=wake, key=key, fresh=fresh)

    def initial_severity(self, alarms: list[dict[str, str]], has_auditor: bool) -> str:
        return self._decide("initial_severity", alarms, has_auditor)

    # -- the dossier ---------------------------------------------------------------------------

    def dossier(self, card: Scorecard) -> str:
        """What the auditor is handed when an alarm trips: the scorecard and its alarms, the prime's
        mirror and goal, its recent tasks, the tokens it holds, and its thrashing plan items."""
        work, job = self.work, self.job
        seen = mirror(
            work.service.instance_root,
            job,
            title=(work.service.web_store.job(job) or {}).get("title"),
            minions=work.config.minions or None,
            invoke=True,
            repository=(self.work.config.forgejo_url.rstrip("/"), self.work.config.repo),
        )
        tasks = sorted(work.records.tasks(job), key=lambda row: row.task)[-20:]
        thrashing = {entry["item"] for entry in card.thrash}
        plan = [event for event in self._plan() if event.item in thrashing]
        idle = [
            f"- task {token['task']}: {token['turn']}, {token['reason']} since {token['since']}" for token in card.idle
        ] or ["- none idle"]
        churn = [
            f"- {item}: "
            + "; ".join([f"{event.event} at {event.ts:%H:%M}" for event in plan if event.item == item][-5:])
            for item in sorted(thrashing)
        ] or ["- none"]
        sections = [
            f"# Efficacy dossier: {job}",
            "## Alarms",
            *(f"- {alarm['name']}: {alarm['detail']}" for alarm in card.alarms),
            "## Recommendations",
            *(f"- {alarm['recommendation']}" for alarm in card.alarms if "recommendation" in alarm),
            "## Scorecard",
            "```json",
            json.dumps(
                {key: value for key, value in card.as_dict().items() if key != "alarms"}, indent=1, sort_keys=True
            ),
            "```",
            "## The prime's goal",
            work.config.goal.strip(),
            "## The prime in the mirror",
            mirror_text(seen) if seen else "No applied bundle names this prime.",
            "## Its last tasks",
            "| task | state | pr | title | detail |",
            "| --- | --- | --- | --- | --- |",
            *(
                f"| {row.task} | {row.state} | {row.pr or ''} | {row.title[:60]} | {(row.detail or '')[:80]} |"
                for row in tasks
            ),
            "## Tokens held idle",
            *idle,
            "## Thrashing plan items",
            *churn,
        ]
        return "\n".join(sections) + "\n"

    # -- what the auditor may do ---------------------------------------------------------------

    async def act(self, authority: str, action: str, payload: dict[str, Any], now: datetime) -> str:
        if action not in AUTHORITY.get(authority, ()):
            raise ValueError(f"refused: {action} needs more than the {authority} authority this watchdog has")
        return await getattr(self, f"_{action}")(payload, now)

    async def _report_finding(self, payload: dict[str, Any], now: datetime) -> str:
        severity = payload.get("severity")
        if severity not in SEVERITIES:
            raise ValueError(f"severity is one of {', '.join(SEVERITIES)}")
        q = self.work.service.store.q
        with self.work.service.store.db:
            q.insert_efficacy_finding(
                watch_id=self.job,
                at=now.isoformat(),
                severity=severity,
                summary=str(payload["summary"])[:600],
                evidence=str(payload.get("evidence", ""))[:4000],
                recommendation=str(payload.get("recommendation", ""))[:2000],
            )
            finding = q.efficacy_findings(watch_id=self.job, limit=1).fetchone().id
        if severity == "needs_director":
            heads = self.work.records.heads(self.job)
            if heads:
                self.work.service.web_store.record_efficacy_incident(heads[-1].activation_id, finding)
        return f"recorded finding {finding} ({severity})"

    async def _prune_deadlock(self, payload: dict[str, Any], now: datetime) -> str:
        note, said = str(payload.get("note") or "pruned by the efficacy watchdog"), []
        for task in payload.get("stop_tasks", []):
            said.append(await self.work._carry_out("stop_task", {"task": int(task), "reason": note}, now))
        for prime in payload.get("stop_primes", []):
            said.append(await self.work._carry_out("stop_supervisor", {"name": str(prime), "reason": note}, now))
        items = payload.get("release_plan_items", [])
        if items:
            plan = self.work.service.instance_root / "ledgers" / self.job / "plan.jsonl"
            tracker = packaged_tracker(plan, writes=True)
            for item in items:
                revision = len(plan.read_text().splitlines())
                tracker.apply_operation(
                    f"watchdog-release-{item}-{revision}"[:128],
                    revision,
                    {"event": "released", "item": str(item), "note": note[:400]},
                    actor="firestorm-watchdog",
                )
                said.append(f"released plan item {item}")
        return "; ".join(said) or "nothing to prune"

    async def _redrive_prime(self, payload: dict[str, Any], now: datetime) -> str:
        """Append the amendment to the prime's goal: the changed goal re-drives it on a fresh session."""
        from firestorm.watch.commands import (  # noqa: PLC0415 -- commands imports this package's peers
            job_goal,
            set_job_goal,
        )

        web, job = self.work.service.web_store, self.job
        goal = job_goal(web, job)
        if goal is None:
            raise ValueError("the prime's workflow has no goal to amend")
        amended = (
            f"{goal.rstrip()}\n\n**Watchdog amendment ({now:%Y-%m-%d %H:%M} UTC).** "
            f"{str(payload['amendment']).strip()}\n"
        )
        set_job_goal(web, job, amended, note=f"efficacy watchdog: {str(payload.get('reason') or 'redrive')[:180]}")
        return "amended the goal; the prime re-drives on a fresh session at its next sweep"
