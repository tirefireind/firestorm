"""Bounded read-only searches: requested scouts and opportunistic residual work."""

from __future__ import annotations

import asyncio
import hashlib
import json
import logging
import re
from dataclasses import dataclass, replace
from datetime import datetime, timedelta
from pathlib import PurePosixPath
from typing import Any

from firestorm import storms
from firestorm.plugins.agent import ASSIGNMENT_POLICY
from firestorm.plugins.attachment_policy import ATTACHMENT_POLICY
from firestorm.plugins.forgejo import ForgejoError
from firestorm.plugins.git import CheckoutError
from firestorm.plugins.saved import SEARCH
from firestorm.runtime.suspension import suspension_clock
from firestorm.session_transcript import native_slices
from firestorm.trackers.tattle import TattleError
from firestorm.watch.commands import scout_input
from firestorm.watch.scheduler import Request
from firestorm.watch.worklist import WorklistItem, row_covered, uncovered_rows

IDLE_FOR, RETRY_AFTER, STALE_FOR, BUDGET_SECONDS = timedelta(minutes=10), timedelta(hours=1), timedelta(hours=4), 240
SCOUT_WAIT, SCOUT_WAKE_LIMIT = timedelta(minutes=10), 4000
_TOKEN, _PULL, _RECEIPT = (
    re.compile(r"[a-z0-9][a-z0-9_-]*"),
    re.compile(r"(?:#|/pulls/|\bPR\s+)(\d+)", re.I),
    re.compile(r"\bSpare search (sr[a-z0-9-]+)\b", re.I),
)
_LOG = logging.getLogger(__name__)
_PINNED_CHECKOUT = (
    "The host-pinned read-only checkout for `ref` at `head` is at `checkout`. "
    "Use that directory, not the starting cwd; interpret relative `paths` relative to `checkout`. "
    "To verify the pinned commit, read HEAD in the private Git directory named by `checkout/.git`. "
)


@dataclass(frozen=True)
class Case:
    activation_id: str
    started_at: str
    slot: int
    kind: str = SEARCH


@dataclass(frozen=True)
class Lead:
    item: WorklistItem
    ref: str
    evidence: str
    uncovered: tuple[str, ...]
    rows: dict[str, list[str]]


def _valid_path(value: Any) -> bool:
    if not isinstance(value, str) or not 1 <= len(value) <= 300 or any(ord(c) < 32 for c in value):
        return False
    p = PurePosixPath(value)
    return bool(p.parts) and not p.is_absolute() and ".." not in p.parts and p.as_posix() == value


def _text_answer(message: dict[str, Any] | None) -> str:
    if not message or message.get("stopReason") != "stop":
        return ""
    return "\n".join(
        b["text"] for b in (message.get("content") or []) if b.get("type") == "text" and isinstance(b.get("text"), str)
    ).strip()


def _answer(message: dict[str, Any]) -> dict[str, Any] | None:
    raw = _text_answer(message)
    if len(raw) > 2400:
        return None
    raw = raw[8:-4] if raw.startswith("```json\n") and raw.endswith("\n```") else raw
    try:
        found = json.loads(raw)
    except ValueError:
        return None
    if not isinstance(found, dict):
        return None
    kind = found.get("kind")
    if kind == "none":
        return {"kind": "none"}
    if kind not in ("slice", "closeout", "blocker"):
        return None
    detail, action, paths = found.get("evidence"), found.get("action"), found.get("paths")
    if not all(isinstance(v, str) and 10 <= len(v.strip()) <= 700 for v in (detail, action)):
        return None
    if (
        not isinstance(paths, list)
        or len(paths) > 8
        or not all(map(_valid_path, paths))
        or (kind == "slice" and not paths)
    ):
        return None
    return {"kind": kind, "evidence": detail.strip(), "action": action.strip(), "paths": paths}


class SpareSearches:
    def __init__(self, work: Any) -> None:
        self.work, self.service = work, work.service
        self.store, self.q = work.service.store, work.service.store.q
        self._since = self._last = self._rescan_at = None
        self.funnel: dict[str, int] = {"excluded": 0, "inspected_none": 0, "finding": 0}

    @property
    def job(self) -> str:
        return self.work.config.id

    def reset(self) -> None:
        self._since = self._last = None

    def case(self, activation_id: str) -> Any:
        return self.q.spare_search(activation_id=activation_id) or self.q.scout_activation(activation_id=activation_id)

    def history(self) -> list[Any]:
        return self.q.spare_searches(watch_id=self.job).fetchall()

    def running(self) -> list[Case]:
        return [
            Case(r.activation_id, r.started_at, r.slot)
            for r in (self.q.running_spare_search(watch_id=self.job), self.q.outstanding_scout(watch_id=self.job))
            if r and r.outcome == "running"
        ]

    def stopping(self) -> list[Case]:
        return [
            Case(r.activation_id, r.started_at, r.slot)
            for a in self.service.stopping | self.service.unreleased
            if a.startswith(("sr", "sc")) and (r := self.case(a))
        ]

    def on_pull_merged(self, ref: str) -> None:
        with self.store.db:
            self.q.reset_spare_searches_for_ref(watch_id=self.job, ref=ref)
        self._rescan_at = None

    def _can_borrow(self) -> bool:
        try:
            self.work._require_token(ASSIGNMENT_POLICY.task_bucket(), after_reservations=True)
            return True
        except ValueError:
            return False

    async def yield_if_reserved(self, now: datetime) -> None:
        if (row := self.q.running_spare_search(watch_id=self.job)) and not self._can_borrow():
            await self.yield_slot(
                Case(row.activation_id, row.started_at, row.slot), now, "assignment capacity was claimed"
            )

    def queue_scout(self, payload: dict[str, Any], now: datetime, root_id: str | None) -> str:
        question, paths, item = scout_input(payload)
        with self.q.transaction(mode="IMMEDIATE") as tx:
            if pending := tx.outstanding_scout(watch_id=self.job):
                if question == pending.question:
                    return f"Scout {pending.id} is already {pending.outcome} for that question"
                raise ValueError(f"Scout {pending.id} is {pending.outcome}; only one scout can be outstanding")
            working = {ref for ref in self.work._own_branches() if self.work._task_of(ref) is None}
            ref = next(iter(working)) if len(working) == 1 else self.work.config.trusted_ref
            scout_id = tx.insert_scout_request(
                watch_id=self.job,
                question=question,
                paths=json.dumps(paths),
                item=item,
                ref=ref,
                plan_root_id=root_id,
                queued_at=now.isoformat(),
            )
        return f"queued Scout {scout_id} on {ref}; its answer will wake you"

    def request(self, now: datetime) -> Request | None:
        if scout := self.q.outstanding_scout(watch_id=self.job):
            self.reset()
            if scout.outcome != "queued":
                return None
            if self._scout_wait_expired(scout, now):
                return None
            if self.running() or self.stopping() or not self.work._heads_running():
                return None
            return Request(
                self.job,
                f"scout:{scout.id}",
                "new",
                SEARCH,
                "answer the prime's codebase question",
                lambda slot, at: self._start_scout(scout.id, slot, at),
            )
        try:
            if (
                not ATTACHMENT_POLICY.allows("task_dispatch", self.work.config.minions)
                or not self.work._heads_running()
                or self.running()
                or self.stopping()
                or not (self.work._own_branches() - {self.work.config.trusted_ref})
                or not self.work._worklist_items()
            ):
                self.reset()
                return None
            return Request(
                self.job,
                "spare-search",
                "new",
                SEARCH,
                "look for uncovered work on the worklist",
                self.start,
                background=True,
                capacity_lost=self.reset,
                # Keep sampling spare capacity without re-running the callback on every wake.
                # The interval cap preserves the continuity check in start().
                defer_for=timedelta(seconds=max(1, min(5, self.work.config.interval_seconds))),
            )
        except (OSError, TattleError, ValueError) as exc:
            self.reset()
            _LOG.info("Could not read spare-search worklist for %s: %s", self.job, exc)
            return None

    def _scout_wait_expired(self, scout: Any, now: datetime) -> bool:
        if now - datetime.fromisoformat(scout.queued_at) < SCOUT_WAIT:
            return False
        self._finish_scout(scout, "expired", "no search slot opened before the queue deadline", now)
        return True

    async def _start_scout(self, scout_id: int, slot: int, now: datetime) -> dict[str, Any]:
        scout = self.q.outstanding_scout(watch_id=self.job)
        if not scout or scout.id != scout_id or scout.outcome != "queued" or self.running() or self.stopping():
            return {"reason": "the scout is no longer eligible"}
        if self._scout_wait_expired(scout, now):
            return {"reason": "the scout queue deadline expired"}
        job = self.service.web_store.job(self.job)
        if not job or job["state"] in (*storms.HELD, storms.DONE):
            return {"reason": "storm is held"}
        try:
            if scout.ref != self.work.config.trusted_ref and scout.ref not in self.work._own_branches():
                raise CheckoutError("scout ref is no longer owned")
            head = self.work.checkout.fetch_tracked(scout.ref)
            path = self.work.checkout.prepare_slot(slot, head)
        except (CheckoutError, OSError, ValueError) as exc:
            _LOG.warning("Scout %s could not prepare a checkout: %s", scout.id, exc)
            why = "could not prepare the pinned checkout"
            self._finish_scout(scout, "failed", why, now)
            return {"reason": why}

        activation = self.service.activation_id("sc", 0, head, scout.id)
        dossier = (
            "Read-only codebase scout. "
            + _PINNED_CHECKOUT
            + "Answer the question from the pinned tree. Give a concise plain-text answer "
            "with file and line references where useful; distinguish evidence from inference and say what you "
            "could not verify. Keep it under 3500 characters. Do not return raw tool dumps.\n\n"
            + json.dumps(
                {
                    "question": scout.question,
                    "paths": json.loads(scout.paths),
                    "item": scout.item,
                    "ref": scout.ref,
                    "head": head,
                    "checkout": str(path.resolve()),
                },
                indent=2,
            )
        )

        def record(**packet: Any) -> None:
            with self.store.db:
                self.q.start_scout(
                    id=scout.id, activation_id=activation, head_sha=head, slot=slot, started_at=now.isoformat()
                )
                self._record_packet(activation, packet)

        reason = await self.service.launch(
            activation_id=activation,
            task_ref=f"scout:{scout.id}@{head}",
            tasking=f"Scout {scout.id}: {scout.question}",
            worktree=path,
            context={},
            forge=None,
            now=now,
            role=SEARCH,
            actor_override=self._actor(),
            prompt_override=dossier,
            record=record,
            root_id=scout.plan_root_id,
        )
        return {"activation_id": activation if not reason else None, "reason": reason or "scout started"}

    def _actor(self) -> dict[str, Any]:
        actor = self.service.bound.actors["supervisor"]
        budget = actor.get("budget", {})
        return {
            **actor,
            "budget": {
                **budget,
                "max_elapsed_seconds": min(budget.get("max_elapsed_seconds", BUDGET_SECONDS), BUDGET_SECONDS),
            },
        }

    def _reserved(self, lead: Lead, paths: set[str] | None = None) -> bool:
        for row in self.service.web_store.wq.job_assignment_reservations(job_id=self.job).fetchall():
            if row.action != "spawn_task" or (p := json.loads(row.payload)).get("base") != lead.ref:
                continue
            if p.get("item") == lead.item.id and (not p.get("rows") or set(p["rows"]) & set(lead.uncovered)):
                return True
            text = f"{p.get('title', '')}\n{p.get('brief', '')}"
            if lead.item.id in _TOKEN.findall(text.lower()) or (paths and any(path in text for path in paths)):
                return True
        return False

    def _stalled(self, item: WorklistItem, now: datetime) -> bool:
        return (
            item.status in {"blocked", "waiting"}
            and not self.work.is_authenticated_hold(item.id)
            and bool(item.updated)
            and now - datetime.fromisoformat(item.updated.replace("Z", "+00:00")) >= STALE_FOR
        )

    def _leads(self, pulls: list[Any], tasks: list[Any], now: datetime) -> list[Lead]:
        items, open_prs = self.work._worklist_items(), {pr.number for pr in pulls}
        refs = {r for r in self.work._own_branches() - {self.work.config.trusted_ref} if self.work._task_of(r) is None}
        debt = {ref: self.work.ledgers.debt_rows(self.job, {ref}) for ref in refs}
        open_slices = [
            s for s in self.q.open_task_slices(watch_id=self.job).fetchall() if not self.work._parked_task(s.task)
        ]
        excluded, leads = 0, []
        for item in sorted(items, key=lambda i: (i.status not in {"ready", "review"}, -i.score, i.id)):
            if (
                item.status in {"integrated", "discarded"}
                or self.work.is_authenticated_hold(item.id)
                or (item.status == "review" and not item.units)
                or (item.status not in {"ready", "review"} and not self._stalled(item, now))
                or (item.holder and item.status not in {"review", "blocked"})
            ):
                excluded += 1
                continue
            names = {row.partition(":")[0] for row in item.units}
            possible = {item.base} if item.base in refs else ({r for r in refs if names & debt[r].keys()} or refs)
            if len(possible) != 1:
                excluded += 1
                continue
            ref = next(iter(possible))
            ref_slices = [s for s in open_slices if s.base_ref == ref]
            if any(s.item == item.id and not s.row_label for s in ref_slices):
                excluded += 1
                continue
            exempted = self.work.exempted_rows(ref)
            covered = (
                {s.row_label for s in ref_slices if s.row_label}
                | set(item.closed_units)
                | {u for o in items if o.id != item.id and o.holder for u in o.units}
            )
            if item.units:
                residual = tuple(sorted(uncovered_rows(item.units, covered, exempted)))
                if not residual:
                    excluded += 1
                    continue
            else:
                own_prs = {int(n) for n in _PULL.findall(f"{item.done}\n{item.note}\n{item.blocker}")}
                if (len(own_prs) == 1 and own_prs <= open_prs) or any(
                    t.state == "open"
                    and (item.id in _TOKEN.findall(f"{t.title}\n{t.brief}".lower()) or t.pr in own_prs)
                    for t in tasks
                ):
                    excluded += 1
                    continue
                residual = ()
            remaining = {
                n: sorted(
                    r
                    for r in debt[ref][n]
                    if not row_covered(n, r, covered | exempted) and (not residual or row_covered(n, r, residual))
                )
                for n in sorted(names & debt[ref].keys())
            }
            ev = hashlib.sha256(
                json.dumps(
                    [self.work._goal_digest(), ref, item.id, item.status, item.done, residual, remaining, item.sha],
                    sort_keys=True,
                ).encode()
            ).hexdigest()
            leads.append(Lead(item, ref, ev, residual, remaining))
        self.funnel["excluded"] = excluded
        return leads

    @staticmethod
    def _due(lead: Lead, previous: list[Any], now: datetime) -> bool:
        last = next((r for r in previous if r.item == lead.item.id and r.evidence == lead.evidence), None)
        if not last or last.outcome == "stale":
            return True
        if last.outcome in {"running", "slice", "closeout", "blocker", "finding"}:
            return False
        return now - datetime.fromisoformat(last.finished_at) >= (
            IDLE_FOR if last.outcome in {"yielded", "excluded"} else RETRY_AFTER
        )

    async def start(self, slot: int, now: datetime) -> dict[str, Any]:
        job = self.service.web_store.job(self.job)
        if not job or job["state"] in (*storms.HELD, storms.DONE):
            self.reset()
            return {"reason": "storm is held"}
        if not self._can_borrow():
            self.reset()
            return {"defer": True, "reason": "assignment capacity is reserved"}
        if self._last is None or now - self._last > timedelta(seconds=2 * self.work.config.interval_seconds):
            self._since = now
        self._last = now
        if now - self._since < IDLE_FOR:
            return {"defer": True, "reason": "waiting for sustained spare capacity"}
        if self._rescan_at is not None and now < self._rescan_at:
            return {"defer": True, "reason": "waiting to recheck covered leads"}
        previous = self.history()
        if self.running() or self.q.outstanding_scout(watch_id=self.job):
            return {"reason": "a search is already in flight"}
        lead = next(
            (
                ld
                for ld in self._leads(self.work.forgejo.open_pulls(), self.work.records.tasks(self.job), now)
                if self._due(ld, previous, now) and not self._reserved(ld)
            ),
            None,
        )
        if lead is None:
            self._rescan_at = now + timedelta(seconds=max(60, self.work.config.interval_seconds))
            return {"defer": True, "reason": "no new uncovered leads"}
        self._rescan_at = None
        head = self.work.checkout.fetch_tracked(lead.ref)
        if self.work.forgejo.branch_head(lead.ref) != head or not self._can_borrow():
            self.reset()
            return {"reason": "the working head or assignment reservations changed"}
        activation, path = (
            self.service.activation_id("sr", 0, head, len(previous) + 1),
            self.work.checkout.prepare_slot(slot, head),
        )
        if (
            not self._can_borrow()
            or self._reserved(lead)
            or self.service.web_store.job(self.job)["state"] in (*storms.HELD, storms.DONE)
        ):
            self.work.checkout.remove_worktree(path)
            self.reset()
            return {"reason": "the storm or its assignments changed while preparing"}
        self.reset()
        dossier = (
            "Read-only residual search. "
            + _PINNED_CHECKOUT
            + 'Inspect the pinned tree for one independent uncovered slice, closeout, or blocker. If nothing actionable remains, return {"kind":"none"}. Answer with one JSON object {kind, evidence, action, paths}.\n\n'
            + json.dumps(
                {
                    "objective": self.work.config.goal,
                    "ref": lead.ref,
                    "head": head,
                    "checkout": str(path.resolve()),
                    "item": {
                        "id": lead.item.id,
                        "status": lead.item.status,
                        "done": lead.item.done,
                        "uncovered_units": list(lead.uncovered)[:40],
                    },
                    "remaining_rows": {k: {"count": len(v), "examples": v[:20]} for k, v in lead.rows.items()},
                },
                indent=2,
            )
        )
        reason = await self.service.launch(
            activation_id=activation,
            task_ref=f"spare-search:{lead.item.id}@{head}",
            tasking=f"Investigate uncovered residual of {lead.item.id} on {lead.ref}",
            worktree=path,
            context={},
            forge=None,
            now=now,
            role=SEARCH,
            actor_override=self._actor(),
            prompt_override=dossier,
            record=lambda **pkt: self._record(activation, lead, head, slot, now, pkt),
        )
        return {"activation_id": activation if not reason else None, "reason": reason or "search started"}

    def _record(self, activation: str, lead: Lead, head: str, slot: int, now: datetime, packet: dict[str, Any]) -> None:
        with self.store.db:
            self.q.insert_spare_search(
                activation_id=activation,
                watch_id=self.job,
                item=lead.item.id,
                ref=lead.ref,
                head_sha=head,
                evidence=lead.evidence,
                slot=slot,
                started_at=now.isoformat(),
            )
            self._record_packet(activation, packet)

    def _record_packet(self, activation: str, packet: dict[str, Any]) -> None:
        self.q.insert_packet(
            activation_id=activation,
            graph_revision=packet["graph_revision"],
            actor_profile_revision=packet["actor_profile_revision"],
            actor=json.dumps(packet["actor"], sort_keys=True),
            prompt=packet["prompt"],
        )

    async def yield_slot(self, case: Case, now: datetime, why: str, *, outcome: str = "yielded") -> bool:
        row = self.case(case.activation_id)
        if row is None or row.outcome != "running":
            return False
        scout = self.q.scout_activation(activation_id=case.activation_id)
        task = f"scout:{scout.id}" if scout else f"spare-search:{row.item}"
        driver = self.service.driver(self.service.instance_root / "driver" / case.activation_id / "driver.sock")
        try:
            await asyncio.wait_for(
                driver.interrupt_activation(
                    activation_id=case.activation_id,
                    outcome="cancelled",
                    role=SEARCH,
                    task_revision=None,
                    task_ref=f"{task}@{row.head_sha}",
                ),
                timeout=5,
            )
        except (OSError, RuntimeError, ValueError, TimeoutError):
            pass
        await self.service.close(case.activation_id, outcome, now, detail=why)
        return case.activation_id not in self.service.stopping | self.service.unreleased

    def _finish_scout(self, scout: Any, state: str, detail: str, now: datetime) -> None:
        with self.q.transaction(mode="IMMEDIATE") as tx:
            active = tx.outstanding_scout(watch_id=self.job)
            if not active or active.id != scout.id:
                return
            tx.finish_scout(id=scout.id, outcome=state, finished_at=now.isoformat())
            at = f" at {scout.ref}@{scout.head_sha[:10]}" if scout.head_sha else ""
            item = f" ({scout.item})" if scout.item else ""
            text = f"Scout {scout.id}{item} {state}{at}. Question: {scout.question}\n{detail}"
            if len(text) > SCOUT_WAKE_LIMIT:
                marker = "\n[Scout answer truncated]"
                text = text[: SCOUT_WAKE_LIMIT - len(marker)].rstrip() + marker
            tx.insert_dispatch_event(
                watch_id=self.job, at=now.isoformat(), text=text, ambient=0, plan_root_id=scout.plan_root_id
            )
        self.service.web_store.submit_watch_trigger(self.job, source="scout", reason=f"scout {scout.id} {state}")

    def finish(self, activation: str, state: str, detail: str, now: datetime) -> None:
        if scout := self.q.scout_activation(activation_id=activation):
            if detail.startswith("launch failed:"):
                detail = "could not launch the search runner"
            self._finish_scout(scout, state, detail or "the search ended without an answer", now)
            return
        with self.store.db:
            self.q.finish_spare_search(
                activation_id=activation, outcome=state, finding=detail[:1600], finished_at=now.isoformat()
            )

    async def collect(self, case: Case, summary: dict[str, Any], now: datetime) -> dict[str, Any] | None:
        _, suspended = suspension_clock(self.service.instance_root / "activations" / case.activation_id)
        if (
            summary["budget"]["state"] != "within"
            or (now - datetime.fromisoformat(case.started_at)).total_seconds() - suspended > BUDGET_SECONDS + 30
        ):
            await self.yield_slot(case, now, "the search exhausted its read-only budget", outcome="expired")
            return {"activation_id": case.activation_id, "state": "expired"}
        if summary.get("agent_phase") != "settled" or summary.get("is_streaming"):
            return None
        session, through = self.service.web_store.console_session(case.activation_id), summary.get("last_sequence", 0)
        if not session or session["runner_cursor"] < through:
            return None
        message = self._final_message(case.activation_id, through)
        if self.q.scout_activation(activation_id=case.activation_id):
            if summary.get("activation_started") is False:
                return None  # Let the service replay a start interrupted by a dispatcher restart.
            answer = _text_answer(message)
            return await self.service.close(
                case.activation_id,
                "answered" if answer else "failed",
                now,
                detail=answer or "the scout did not return a complete text answer",
            )
        result, row, outcome, detail = (
            _answer(message) if message else None,
            self.case(case.activation_id),
            "inspected_none",
            "",
        )
        if result and result["kind"] != "none":
            try:
                if self._still_available(row, result, now):
                    paths = ", ".join(result["paths"])
                    outcome = "finding"
                    detail = (
                        f"Spare search {row.activation_id} on {row.item} at {row.head_sha[:10]} found a {result['kind']}. Evidence: {result['evidence']} Proposed action: {result['action']}"
                        + (f" Files: {paths}." if paths else "")
                    )
                else:
                    outcome = "excluded"
            except (OSError, ForgejoError, CheckoutError, TattleError, ValueError):
                outcome = "excluded"
        self.funnel[outcome] = self.funnel.get(outcome, 0) + 1
        with self.q.transaction(mode="IMMEDIATE") as tx:
            if tx.spare_search(activation_id=case.activation_id).outcome != "running":
                return None
            tx.finish_spare_search(
                activation_id=case.activation_id, outcome=outcome, finding=detail, finished_at=now.isoformat()
            )
            if detail:
                tx.insert_dispatch_event(
                    watch_id=self.job, at=now.isoformat(), text=detail, ambient=0, plan_root_id=None
                )
        return await self.service.close(case.activation_id, outcome, now, detail=detail)

    def _final_message(self, activation: str, through: int) -> dict[str, Any] | None:
        store = self.service.web_store
        store.recover_native_slice(activation)
        if store.q.native_transcript_summary_cursors(activation_id=activation).fetchone():
            fence = store.q.native_settled_fence(session_id=activation, through=through)
            if fence is None or fence.aborted or type(fence.end_offset) is not int:
                return None
            slices = native_slices(store, [activation])
            if not slices:
                return None
            try:
                with replace(slices[0], end_offset=fence.end_offset).snapshot() as view:
                    before = view.entry_count
                    while rows := view.page(32, before=before):
                        for row in reversed(rows):
                            message = row.raw.get("message")
                            if isinstance(message, dict) and message.get("role") == "assistant":
                                return message
                        before = rows[0].seq
            except (OSError, ValueError):
                pass
            return None
        for ev in reversed(store.events(activation)):
            if ev.get("runner_sequence", ev.get("sequence", 0)) > through:
                continue
            if ev["type"] == "agent_settled" and ev.get("aborted"):
                return None
            if ev["type"] == "message_end" and (msg := ev.get("message") or {}).get("role") == "assistant":
                return msg
        return None

    def _still_available(self, row: Any, result: dict[str, Any], now: datetime) -> bool:
        job = self.service.web_store.job(self.job)
        if not job or job["state"] in (*storms.HELD, storms.DONE):
            return False
        pulls, paths = self.work.forgejo.open_pulls(), set(result["paths"])
        if result["kind"] == "slice":
            children = {pr.number: pr.head_sha for pr in pulls if pr.base_ref == row.ref}
            if any(paths & self.work.forgejo.pull_paths(pr) for pr in pulls if pr.base_ref == row.ref):
                return False
            for path in paths:
                self.work.checkout.show(row.head_sha, path)
            pulls = self.work.forgejo.open_pulls()
            if children != {pr.number: pr.head_sha for pr in pulls if pr.base_ref == row.ref}:
                return False
        if self.work.forgejo.branch_head(row.ref) != row.head_sha:
            return False
        tasks = self.work.records.tasks(self.job)
        if paths and any(
            any(p in f"{t.title}\n{t.brief}" for p in paths) for t in tasks if t.state == "open" and t.base == row.ref
        ):
            return False
        return any(
            ld.item.id == row.item
            and ld.ref == row.ref
            and ld.evidence == row.evidence
            and not self._reserved(ld, paths)
            for ld in self._leads(pulls, tasks, now)
        )

    def converted(self, task: int, base: str, brief: str, title: str) -> None:
        if (
            (receipt := _RECEIPT.search(f"{title}\n{brief}"))
            and (row := self.case(receipt[1]))
            and row.watch_id == self.job
            and row.ref == base
        ):
            with self.store.db:
                self.q.convert_spare_search_finding(activation_id=row.activation_id, watch_id=self.job, task=task)
