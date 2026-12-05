"""A watch's durable memory: sweeps, first-seen heads, review activations, and whose turn."""

from __future__ import annotations

import json
import sqlite3
from contextlib import closing
from dataclasses import asdict
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

from firestorm._watch_queries import MendCase, Queries, WatchCase

from firestorm.connections import read_only
from firestorm.flows.ledgers import delta
from firestorm.statechart import DecisionTrace
from firestorm.watch.audit import ResourceAudit, pull_resource
from firestorm.watch.config import SUPERVISOR_BUCKETS
from firestorm.watch.ledger_tracking import LedgerTracking
from firestorm.watch.mend_policy import MendView
from firestorm.watch.policy import REVIEWER, SETTLING, CaseView


def _model_ref(actor: dict[str, Any] | None) -> str:
    if not actor:
        return ""
    return "/".join(part for part in (str(actor.get("provider") or ""), str(actor.get("model") or "")) if part)


def _model_tier(actor: dict[str, Any] | None) -> str:
    ref = _model_ref(actor).lower()
    if not ref:
        return "classical"
    for tier in ("terra", "neon", "sol", "carbon"):
        if tier in ref:
            return tier
    return "model"


def _stamp(now: datetime) -> str:
    if now.tzinfo is None:
        raise ValueError("watch clock must be timezone-aware")
    return now.astimezone(timezone.utc).isoformat()


def _when(value: str | None) -> datetime | None:
    return datetime.fromisoformat(value) if value else None


class WatchStore:
    def __init__(self, db: sqlite3.Connection, *, migrate: bool = True) -> None:
        db.row_factory = sqlite3.Row
        self.db = db
        self.q = Queries(db)
        if migrate:
            self.q.migrate()
        self.mends = MendCases(self)

    def pull_held(self, repo_key: str, number: int, *, except_activation: str | None = None) -> bool:
        return self.q.active_pull_hold(resource=pull_resource(repo_key, number), holder=except_activation) is not None

    def _close_transition(self, watch_id: str, chart: str, entity_key: str, stamp: str) -> None:
        open_row = self.q.open_state_transition(watch_id=watch_id, chart=chart, entity_key=entity_key)
        if open_row is not None:
            self.q.close_state_transition(id=open_row.id, ended_at=stamp)

    def _record_transition(
        self,
        watch_id: str,
        chart: str,
        entity_key: str,
        to_state: str,
        event: str,
        stamp: str,
        *,
        tier: str = "classical",
        model_ref: str = "",
        terminal: bool = False,
        force: bool = False,
    ) -> int | None:
        open_row = self.q.open_state_transition(watch_id=watch_id, chart=chart, entity_key=entity_key)
        if open_row is not None:
            if open_row.to_state == to_state and not force:
                return None
            self.q.close_state_transition(id=open_row.id, ended_at=stamp)
        return self.q.insert_state_transition(
            watch_id=watch_id,
            chart=chart,
            entity_key=entity_key,
            from_state=open_row.to_state if open_row is not None else None,
            event=event[:200],
            to_state=to_state,
            tier=tier,
            model_ref=model_ref[:120],
            started_at=stamp,
            ended_at=stamp if terminal else None,
            duration_s=0.0 if terminal else None,
        )

    def record_transition(
        self, watch_id: str, chart: str, entity_key: str, to_state: str, event: str, now: datetime, **opts: Any
    ) -> int | None:
        with self.db:
            return self._record_transition(watch_id, chart, entity_key, to_state, event, _stamp(now), **opts)

    def record_decision(
        self,
        watch_id: str,
        entity_key: str,
        revision: str,
        trace: DecisionTrace | None,
        now: datetime,
        *,
        phase: str = "settled",
    ) -> None:
        with self.db:
            self._record_decision(watch_id, entity_key, revision, trace, _stamp(now), phase=phase)

    def _record_decision(
        self,
        watch_id: str,
        entity_key: str,
        revision: str,
        trace: DecisionTrace | None,
        stamp: str,
        *,
        phase: str = "settled",
    ) -> None:
        if trace is None:
            return
        path = json.dumps(trace.path, separators=(",", ":"))
        key = {"watch_id": watch_id, "chart": trace.chart, "entity_key": entity_key, "phase": phase}
        before = self.q.latest_decision_trace(**key)
        new = (revision, trace.digest, path, trace.exit, trace.action)
        if before and (before.revision, before.digest, before.path, before.exit_kind, before.effect) == new:
            return
        self.q.insert_decision_definition(chart=trace.chart, digest=trace.digest, definition_json=trace.definition)
        self.q.insert_decision_trace(
            **key,
            revision=revision,
            digest=trace.digest,
            path=path,
            exit_kind=trace.exit,
            effect=trace.action,
            observed_at=stamp,
        )

    def ensure(self, watch_id: str) -> None:
        with self.db:
            self.q.upsert_watch(watch_id=watch_id)

    def last_sweep(self, watch_id: str) -> datetime | None:
        row = self.q.watch_row(watch_id=watch_id)
        return _when(row.last_sweep_at) if row else None

    def record_sweep(self, watch_id: str, *, reason: str, error: str | None, now: datetime) -> None:
        with self.db:
            self.q.record_sweep(watch_id=watch_id, at=_stamp(now), reason=reason, error=error)

    def observe_head(self, watch_id: str, pr: int, head_sha: str, now: datetime) -> datetime:
        with self.db:
            self.q.insert_head(watch_id=watch_id, pr=pr, head_sha=head_sha, first_seen_at=_stamp(now))
            return _when(self.q.head_first_seen(watch_id=watch_id, pr=pr, head_sha=head_sha).first_seen_at)

    def equivalent_heads(self, repo_key: str, pr: int, head_sha: str) -> set[str]:
        return {row.sha for row in self.q.equivalent_heads(repo_key=repo_key, pr=pr, head_sha=head_sha).fetchall()}

    def running(self, watch_id: str) -> list[WatchCase]:
        return self.q.running_cases(watch_id=watch_id).fetchall()

    def case(self, activation_id: str) -> WatchCase | None:
        return self.q.watch_case(activation_id=activation_id)

    def views(self, watch_id: str, pr: int, head_sha: str) -> list[CaseView]:
        return [
            CaseView(state=case.state, attempt=case.attempt, finished_at=_when(case.finished_at), detail=case.detail)
            for case in self.q.ordinary_review_cases(watch_id=watch_id, pr=pr, head_sha=head_sha).fetchall()
        ]

    def next_attempt(self, watch_id: str, pr: int, head_sha: str) -> int:
        """Retired attempts no longer count against the head but still own their number."""
        return len(self.q.cases_for_head(watch_id=watch_id, pr=pr, head_sha=head_sha).fetchall()) + 1

    def retire(self, watch_id: str, pr: int) -> int:
        with self.db:
            runs = self.q.retry_workflow_run(watch_id=watch_id, pr=pr)
            return self.q.retire_cases(watch_id=watch_id, pr=pr) + runs

    def start_case(
        self,
        *,
        activation_id: str,
        watch_id: str,
        pr: int,
        head_sha: str,
        base_ref: str,
        base_sha: str,
        attempt: int,
        slot: int,
        now: datetime,
        graph_revision: int,
        persona_revision: int,
        actor: dict[str, Any],
        prompt: str,
        future: tuple[str, str, str] | None = None,
    ) -> None:
        stamp = _stamp(now)
        with self.db:
            self._pipeline_wait(watch_id, f"pr:{pr}", None, stamp)
            self.q.insert_case(
                activation_id=activation_id,
                watch_id=watch_id,
                pr=pr,
                head_sha=head_sha,
                base_ref=base_ref,
                base_sha=base_sha,
                attempt=attempt,
                slot=slot,
                started_at=stamp,
            )
            if future is not None:
                run_id, future_key, request_hash = future
                self.q.insert_workflow_future(
                    run_id=run_id, future_key=future_key, request_hash=request_hash, activation_id=activation_id
                )
            self.q.insert_packet(
                activation_id=activation_id,
                graph_revision=graph_revision,
                persona_revision=persona_revision,
                actor=json.dumps(actor, sort_keys=True),
                prompt=prompt,
            )
            self._record_transition(
                watch_id,
                "review_case",
                f"pr:{pr}",
                "running",
                "dispatch",
                stamp,
                tier=_model_tier(actor),
                model_ref=_model_ref(actor),
                force=True,
            )

    def packet(self, activation_id: str) -> dict[str, Any] | None:
        row = self.q.packet(activation_id=activation_id)
        return {**asdict(row), "actor": json.loads(row.actor)} if row else None

    def finished(self, watch_id: str) -> dict[str, str | None]:
        return {row.activation_id: row.finished_at for row in self.q.finished_activations(watch_id=watch_id).fetchall()}

    def record_error(self, watch_id: str, error: str | None) -> None:
        with self.db:
            self.q.record_watch_error(watch_id=watch_id, error=error)

    def finish_case(
        self,
        activation_id: str,
        state: str,
        *,
        now: datetime,
        verdict: str | None = None,
        review_id: int | None = None,
        review_url: str | None = None,
        detail: str = "",
    ) -> bool:
        if state not in {"posted", "reported", "held", "awaiting_ci", "stale", "no_verdict", "failed", "expired"}:
            raise ValueError("invalid terminal case state")
        stamp = _stamp(now)
        with self.db:
            case = self.q.watch_case(activation_id=activation_id)
            changed = bool(
                self.q.finish_case(
                    activation_id=activation_id,
                    state=state,
                    verdict=verdict,
                    review_id=review_id,
                    review_url=review_url,
                    detail=detail[:600],
                    finished_at=stamp,
                )
            )
            if changed and case is not None:
                self._record_transition(
                    case.watch_id,
                    "review_case",
                    f"pr:{case.pr}",
                    state,
                    f"finish:{state}",
                    stamp,
                    terminal=state not in {"held", "awaiting_ci"},
                    force=True,
                )
            return changed

    def held(self, watch_id: str) -> list[WatchCase]:
        return self.q.held_cases(watch_id=watch_id).fetchall()

    def release_held(
        self,
        activation_id: str,
        state: str,
        *,
        now: datetime,
        review_id: int | None = None,
        review_url: str | None = None,
        detail: str = "",
    ) -> bool:
        if state not in {"posted", "stale", "failed", "held", "awaiting_ci"}:
            raise ValueError("invalid state for a held verdict")
        stamp = _stamp(now)
        with self.db:
            case = self.q.watch_case(activation_id=activation_id)
            changed = bool(
                self.q.release_held(
                    activation_id=activation_id,
                    state=state,
                    review_id=review_id,
                    review_url=review_url,
                    detail=detail[:600],
                    finished_at=stamp,
                )
            )
            if changed and case is not None:
                self._record_transition(
                    case.watch_id,
                    "review_case",
                    f"pr:{case.pr}",
                    state,
                    f"release:{state}",
                    stamp,
                    terminal=state not in {"held", "awaiting_ci"},
                )
            return changed

    def request_review(
        self, review_watch: str, pr: int, *, requester: str, agent_id: str | None, note: str, now: datetime
    ) -> None:
        """Another flow asks this review watch to review a pull request; a newer ask replaces the open one."""
        with self.db:
            self.q.request_review(
                review_watch=review_watch,
                pr=pr,
                requester=requester,
                agent_id=agent_id,
                note=note,
                requested_at=_stamp(now),
            )

    def open_review_requests(self, review_watch: str) -> list[Any]:
        return self.q.open_review_requests(review_watch=review_watch).fetchall()

    def tell_requester(
        self, request: Any, state: str, text: str, now: datetime, *, close: bool = False, ambient: bool = False
    ) -> None:
        """Tell whoever asked for a review what became of it, once for each thing there is to say."""
        with self.db:
            if text != request.told:
                self.q.insert_supervisor_event(
                    watch_id=request.requester, at=_stamp(now), text=text[:4000], ambient=int(ambient)
                )
            if close:
                self.q.close_review_request(id=request.id, state=state, told=text, closed_at=_stamp(now))
            else:
                self.q.set_review_request_told(id=request.id, state=state, told=text)

    def note(self, watch_id: str, pr: int, reason: str) -> None:
        """Say why a pull request in the reviewer's turn has, or has not, started."""
        with self.db:
            self.q.set_observation_reason(watch_id=watch_id, pr=pr, reason=reason[:300])

    def _pipeline_wait(self, watch_id: str, item: str, phase: str | None, stamp: str) -> None:
        self.q.finish_pipeline_wait(watch_id=watch_id, item=item, phase=phase, at=stamp)
        if phase is not None:
            self.q.add_pipeline_phase(watch_id=watch_id, item=item, phase=phase, started_at=stamp, finished_at=None)

    def record_pipeline_wait(self, watch_id: str, item: str, phase: str | None, now: datetime) -> None:
        """Keep the beginning of the current wait and close it when its cause changes."""
        with self.db:
            self._pipeline_wait(watch_id, item, phase, _stamp(now))

    def record_pipeline_interval(self, watch_id: str, item: str, phase: str, began: datetime, ended: datetime) -> None:
        with self.db:
            self.q.add_pipeline_phase(
                watch_id=watch_id, item=item, phase=phase, started_at=_stamp(began), finished_at=_stamp(ended)
            )

    def replace_observations(self, watch_id: str, rows: list[dict[str, Any]], now: datetime) -> None:
        """Keep `since` while a pull request's turn is unchanged, so a stall has an age."""
        stamp = _stamp(now)
        with self.db:
            prior = {row.pr: row for row in self.q.observations(watch_id=watch_id).fetchall()}
            self.q.clear_observations(watch_id=watch_id)
            for number in prior.keys() - {row["pr"] for row in rows}:
                self._pipeline_wait(watch_id, f"pr:{number}", None, stamp)
                self._close_transition(watch_id, "review_turn", f"pr:{number}", stamp)
            for row in rows:
                phase = (
                    "settle_wait"
                    if row["turn"] == SETTLING
                    else "review_wait"
                    if row["turn"] == REVIEWER and row["reason"] != "review in flight"
                    else None
                )
                self._pipeline_wait(watch_id, f"pr:{row['pr']}", phase, stamp)
                self._record_transition(
                    watch_id, "review_turn", f"pr:{row['pr']}", row["turn"], row["reason"][:80] or "sweep", stamp
                )
                self._record_decision(watch_id, f"pr:{row['pr']}", row["head_sha"], row.get("trace"), stamp)
                before = prior.get(row["pr"])
                since = (
                    before.since
                    if before and (before.turn, before.head_sha) == (row["turn"], row["head_sha"])
                    else stamp
                )
                self.q.insert_observation(
                    watch_id=watch_id,
                    pr=row["pr"],
                    title=row["title"][:200],
                    head_sha=row["head_sha"],
                    turn=row["turn"],
                    reason=row["reason"][:300],
                    since=since,
                    observed_at=stamp,
                )

    def replace_tickets(self, watch_id: str, tickets: list[Any], tree_sha: str, now: datetime) -> None:
        """Keep `since` while a ticket's turn and status are unchanged, so a stall has an age."""
        stamp = _stamp(now)
        with self.db:
            prior = {row.ticket: row for row in self.q.ticket_observations(watch_id=watch_id).fetchall()}
            self.q.clear_ticket_observations(watch_id=watch_id)
            for rank, ticket in enumerate(tickets):
                before = prior.get(ticket.id)
                self.q.insert_ticket_observation(
                    watch_id=watch_id,
                    ticket=ticket.id,
                    rank=rank,
                    title=ticket.title[:300],
                    milestone=ticket.milestone,
                    kind=ticket.kind,
                    status=ticket.status,
                    turn=ticket.turn,
                    reason=ticket.reason[:300],
                    unblocks=ticket.unblocks,
                    tree_sha=tree_sha,
                    observed_at=stamp,
                    since=(
                        before.since
                        if before and (before.turn, before.status) == (ticket.turn, ticket.status)
                        else stamp
                    ),
                )

    def supervisor_usage(self, watch_id: str) -> dict[str, int]:
        usage = dict.fromkeys(SUPERVISOR_BUCKETS, 0)
        usage.update((row.bucket, row.used) for row in self.q.supervisor_allocation_usage(watch_id=watch_id).fetchall())
        return usage

    def status(self, watch_id: str, *, limit: int = 50) -> dict[str, Any]:
        """A watch is of one kind, so the lists of the others are always empty."""
        row = self.q.watch_row(watch_id=watch_id)
        return {
            "watch": asdict(row) if row else None,
            "pulls": [asdict(item) for item in self.q.observations(watch_id=watch_id).fetchall()],
            "cases": [asdict(item) for item in self.q.recent_cases(watch_id=watch_id, limit=limit).fetchall()],
            "spans": [asdict(item) for item in self.q.mend_observations(watch_id=watch_id).fetchall()],
            "repairs": [asdict(item) for item in self.q.recent_mend_cases(watch_id=watch_id, limit=limit).fetchall()],
            "rebases": [asdict(item) for item in self.q.recent_rebases(watch_id=watch_id, limit=limit).fetchall()],
            # The ledgers a goal tracks, each on a ref, and every sample of each.
            "ledgers": LedgerTracking(self, None, None).status(watch_id),
            "ledger_timeline": LedgerTracking(self, None, None).timeline(watch_id),
            # Who has worked this job, under the id Firestorm gave each, and the names they took.
            "agents": ResourceAudit(self, watch_id).agents(),
            "tickets": [asdict(item) for item in self.q.ticket_observations(watch_id=watch_id).fetchall()],
            # A supervisor's own: its heads, branches, the supervisors under it, and what it was told.
            "heads": [asdict(item) for item in self.q.supervisor_heads(watch_id=watch_id).fetchall()],
            "branches": [asdict(item) for item in self.q.supervisor_branches(watch_id=watch_id).fetchall()],
            "children": [asdict(item) for item in self.q.supervisor_children(watch_id=watch_id).fetchall()],
            "events": [asdict(item) for item in self.q.supervisor_events(watch_id=watch_id).fetchall()][-limit:],
        }


class MendCases:
    """A mending watch's repair activations and its reading of each span, beside the
    sweeps, errors and launch records every watch keeps in `WatchStore`."""

    def __init__(self, store: WatchStore) -> None:
        self.store, self.db, self.q = store, store.db, store.q

    def running(self, watch_id: str) -> list[MendCase]:
        return self.q.running_mend_cases(watch_id=watch_id).fetchall()

    def case(self, activation_id: str) -> MendCase | None:
        return self.q.mend_case(activation_id=activation_id)

    def for_span(self, watch_id: str, span: int) -> list[MendCase]:
        return self.q.mend_cases_for_span(watch_id=watch_id, span=span).fetchall()

    def views(self, watch_id: str, span: int) -> list[MendView]:
        return [
            MendView(
                kind="follow_up" if case.kind == "rebase" else case.kind,
                state=case.state,
                attempt=case.attempt,
                finished_at=_when(case.finished_at),
                detail=case.detail,
                pr=case.pr,
                head_sha=case.head_sha,
                needs=tuple(need for need in (case.needs or "").split(",") if need),
            )
            for case in self.for_span(watch_id, span)
            if case.state != "retired" and (case.kind != "rebase" or case.state == "running")
        ]

    def retire(self, watch_id: str, span: int) -> int:
        with self.db:
            return self.q.retire_mend_cases(watch_id=watch_id, span=span)

    def start_case(
        self,
        *,
        activation_id: str,
        watch_id: str,
        span: int,
        label: str,
        branch: str,
        trunk_sha: str,
        attempt: int,
        slot: int,
        now: datetime,
        graph_revision: int,
        persona_revision: int,
        actor: dict[str, Any],
        prompt: str,
        kind: str = "repair",
        pr: int | None = None,
        head_sha: str = "",
        needs: tuple[str, ...] = (),
        session_root: str = "",
    ) -> None:
        if kind not in {"repair", "follow_up", "rebase"} or (kind != "repair") != (pr is not None):
            raise ValueError("a follow-up or rebase starts on a pull request")
        stamp = _stamp(now)
        with self.db:
            self.q.insert_mend_case(
                activation_id=activation_id,
                watch_id=watch_id,
                span=span,
                label=label,
                branch=branch,
                trunk_sha=trunk_sha,
                attempt=attempt,
                slot=slot,
                started_at=stamp,
                kind=kind,
                pr=pr,
                head_sha=head_sha,
                needs=",".join(needs),
                session_root=session_root or activation_id,
            )
            self.q.insert_packet(
                activation_id=activation_id,
                graph_revision=graph_revision,
                persona_revision=persona_revision,
                actor=json.dumps(actor, sort_keys=True),
                prompt=prompt,
            )
            self.store._record_transition(
                watch_id,
                "mend_case",
                f"span:{span}",
                "running",
                f"dispatch:{kind}",
                stamp,
                tier=_model_tier(actor),
                model_ref=_model_ref(actor),
                force=True,
            )

    def finish_case(
        self,
        activation_id: str,
        state: str,
        *,
        now: datetime,
        pr: int | None = None,
        pr_url: str | None = None,
        detail: str = "",
    ) -> bool:
        if state not in {"opened", "no_fix", "failed", "updated", "no_change"}:
            raise ValueError("invalid terminal repair state")
        stamp = _stamp(now)
        with self.db:
            case = self.q.mend_case(activation_id=activation_id)
            changed = bool(
                self.q.finish_mend_case(
                    activation_id=activation_id,
                    state=state,
                    pr=pr,
                    pr_url=pr_url,
                    detail=detail[:600],
                    finished_at=stamp,
                )
            )
            if changed and case is not None:
                self.store._record_transition(
                    case.watch_id,
                    "mend_case",
                    f"span:{case.span}",
                    state,
                    f"finish:{state}",
                    stamp,
                    terminal=True,
                    force=True,
                )
            return changed

    def latest_session(self, watch_id: str, span: int, pr: int) -> str | None:
        """The session a follow-up on this pull request continues: the one its repair opened it in."""
        for case in reversed(self.for_span(watch_id, span)):
            if case.kind != "rebase" and case.pr == pr and case.state in {"opened", "updated", "no_change", "failed"}:
                return case.session_root
        return None

    def note(self, watch_id: str, span: int, reason: str) -> None:
        with self.db:
            self.q.set_mend_observation_reason(watch_id=watch_id, span=span, reason=reason[:300])

    def replace_observations(self, watch_id: str, rows: list[dict[str, Any]], now: datetime) -> None:
        """Keep `since` while a span's turn is unchanged, so a stall has an age."""
        stamp = _stamp(now)
        with self.db:
            prior = {row.span: row for row in self.q.mend_observations(watch_id=watch_id).fetchall()}
            self.q.clear_mend_observations(watch_id=watch_id)
            for span_id in prior.keys() - {row["span"] for row in rows}:
                self.store._close_transition(watch_id, "mend_turn", f"span:{span_id}", stamp)
            for row in rows:
                before = prior.get(row["span"])
                self.store._record_transition(
                    watch_id, "mend_turn", f"span:{row['span']}", row["turn"], row["reason"][:80] or "sweep", stamp
                )
                self.store._record_decision(
                    watch_id,
                    f"span:{row['span']}",
                    row.get("decision_revision", row["open_sha"]),
                    row.get("trace"),
                    stamp,
                )
                self.q.insert_mend_observation(
                    watch_id=watch_id,
                    span=row["span"],
                    label=row["label"][:300],
                    open_sha=row["open_sha"],
                    turn=row["turn"],
                    reason=row["reason"][:300],
                    observed_at=stamp,
                    since=before.since if before and before.turn == row["turn"] else stamp,
                )


def _read_db(path: Path | None, fn: Any) -> Any:
    if path is None or not path.is_file():
        return None
    with closing(read_only(path)) as db:
        try:
            return fn(WatchStore(db, migrate=False))
        except sqlite3.OperationalError:
            return None


def read_packet(path: Path, activation_id: str) -> dict[str, Any] | None:
    return _read_db(path, lambda store: store.packet(activation_id))


def read_supervisor_usage(path: Path | None, watch_id: str) -> dict[str, int]:
    usage = _read_db(path, lambda store: store.supervisor_usage(watch_id))
    if usage is None:
        raise ValueError("assignment capacity is temporarily unavailable")
    return usage


def read_watch_status(path: Path, watch_id: str, *, limit: int = 50) -> dict[str, Any] | None:
    status = _read_db(path, lambda store: store.status(watch_id, limit=limit))
    return status if status and status["watch"] else None


def read_efficacy(path: Path, watch_id: str, *, limit: int = 20) -> dict[str, Any] | None:
    def _load(store: WatchStore) -> dict[str, Any]:
        sample = store.q.latest_efficacy_sample(watch_id=watch_id)
        findings = [asdict(row) for row in store.q.efficacy_findings(watch_id=watch_id, limit=limit).fetchall()]
        now = datetime.now(timezone.utc)
        searches = [
            asdict(row)
            for row in store.q.spare_search_efficacy(
                watch_id=watch_id, since=(now - timedelta(hours=24)).isoformat(), now=now.isoformat()
            ).fetchall()
        ]
        return {
            "sample": {**asdict(sample), "card": json.loads(sample.card)} if sample else None,
            "findings": findings,
            "spare_searches_24h": searches,
        }

    return _read_db(path, _load)


def read_ledgers(path: Path, watch_id: str) -> dict[str, Any] | None:
    return _read_db(
        path,
        lambda store: (lambda t: {"ledgers": t.status(watch_id), "timeline": t.timeline(watch_id)})(
            LedgerTracking(store, None, None)
        ),
    )


def read_debt_rows(path: Path, watch_id: str, refs: set[str]) -> dict[str, list[str]] | None:
    return _read_db(path, lambda store: LedgerTracking(store, None, None).debt_rows(watch_id, refs))


def read_goal_loop(path: Path | None, watch_id: str) -> dict[str, Any] | None:
    row = _read_db(path, lambda store: store.q.goal_loop(watch_id=watch_id))
    return (
        None
        if row is None
        else {
            "grade": row.grade,
            "summary": row.summary,
            "graded_at": row.graded_at,
            "focus_ledgers": json.loads(row.focus_ledgers),
            "focus_items": json.loads(row.focus_items),
        }
    )


def read_burndown(path: Path, watch_id: str, ref: str) -> dict[str, Any] | None:
    return _read_db(path, lambda store: LedgerTracking(store, None, None).burndown(watch_id, ref))


def read_ledger_rows(path: Path, watch_id: str, ref: str, name: str) -> dict[str, Any] | None:
    samples = _read_db(
        path, lambda store: store.q.latest_ledger_samples(watch_id=watch_id, ref=ref, name=name).fetchall()
    )
    if not samples:
        return None
    latest, previous = samples[0], samples[1] if len(samples) > 1 else None
    rows = json.loads(latest.rows)
    change = delta(json.loads(previous.rows), rows) if previous else {"removed": {}, "added": {}}
    return {
        "ref": ref,
        "name": name,
        "sha": latest.sha,
        "sampled_at": latest.sampled_at,
        "present": bool(latest.present),
        "count": latest.count,
        "rows": rows,
        "previous_sha": previous.sha if previous else None,
        **change,
    }


def read_agent_audit(path: Path, watch_id: str, agent: str) -> dict[str, Any] | None:
    return _read_db(
        path, lambda store: ResourceAudit(store, watch_id).agent_audit(agent, path.parent / "ledgers" / watch_id)
    )


def record_queue(store: WatchStore, state: dict[str, Any], waiting: list[dict[str, Any]]) -> None:
    """Keep the admission queue's latest picture, for the console and MCP."""
    with store.db:
        store.q.put_scheduler_state(
            **{
                key: state[key]
                for key in ("policy_revision", "fault", "slots", "compute", "slots_used", "compute_used", "at")
            }
        )
        still_waiting = {(row["job"], row["key"]) for row in waiting if row["held"] != "its job is not running"}
        for before in store.q.scheduler_requests().fetchall():
            if (
                before.item.startswith("span:")
                and before.held != "its job is not running"
                and (before.job_id, before.item) not in still_waiting
            ):
                store.q.add_pipeline_phase(
                    watch_id=before.job_id,
                    item=before.item,
                    phase="queue_wait",
                    started_at=before.waiting_since,
                    finished_at=state["at"],
                )
        store.q.clear_scheduler_requests()
        for position, row in enumerate(waiting):
            store.q.insert_scheduler_request(
                position=position,
                job_id=row["job"],
                item=row["key"],
                request_class=row["class"],
                role=row["role"],
                compute=row["compute"],
                reason=row["reason"][:300],
                held=row["held"][:300],
                waiting_since=row["waiting_since"],
            )


def read_queue(path: Path) -> dict[str, Any] | None:
    def _load(store: WatchStore) -> dict[str, Any] | None:
        state = store.q.scheduler_state()
        return (
            None
            if state is None
            else {**asdict(state), "waiting": [asdict(r) for r in store.q.scheduler_requests().fetchall()]}
        )

    return _read_db(path, _load)
