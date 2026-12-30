"""A watch's durable memory: sweeps, first-seen heads, review activations, and whose turn."""

from __future__ import annotations

import json
import sqlite3
from collections.abc import Iterable
from contextlib import closing, contextmanager
from contextvars import ContextVar
from dataclasses import asdict
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any
from uuid import uuid4

from firestorm._watch_queries import MendCase, PrStatusProjection, Queries, WatchCase
from firestorm._watch_web_queries import JobAssignmentReservationsRow

from firestorm.connections import read_only
from firestorm.flows.ledgers import delta
from firestorm.mailbox import Mailbox
from firestorm.plugins.agent import ASSIGNMENT_POLICY, worktree_conversation_modes
from firestorm.plugins.forgejo import PullRequest
from firestorm.pr_events import exact_sha, location, revision
from firestorm.statechart import DecisionTrace
from firestorm.watch.audit import ResourceAudit, pull_resource
from firestorm.watch.config import AssignmentOccupancy
from firestorm.watch.decision_history import (
    OBSERVATION_RETENTION,
    intern_trace_payload,
    is_delivery_receipt,
    pack_trace_payload,
)
from firestorm.watch.finding_similarity import Finding, FindingMatch, PriorFinding
from firestorm.watch.ledger_tracking import LedgerTracking
from firestorm.watch.mend_policy import MendView
from firestorm.watch.policy import REVIEWER, SETTLING, CaseView
from firestorm.watch.review_publication import CRITIC_SETTLEMENT_STATES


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


def _forge_stamp(value: datetime | None) -> str | None:
    """A time the forge reported, if it reported one. Forge times are UTC, aware or not."""
    if not isinstance(value, datetime):
        return None
    return (value if value.tzinfo else value.replace(tzinfo=timezone.utc)).astimezone(timezone.utc).isoformat()


def _when(value: str | None) -> datetime | None:
    return datetime.fromisoformat(value) if value else None


_FEED_SWEEP: ContextVar[tuple[str, str] | None] = ContextVar("feed_sweep", default=None)


def _sweep_token(watch_id: str) -> str | None:
    active = _FEED_SWEEP.get()
    return active[1] if active and active[0] == watch_id else None


class WatchStore:
    def __init__(self, db: sqlite3.Connection, *, migrate: bool = True) -> None:
        db.row_factory = sqlite3.Row
        self.db = db
        self.q = Queries(db)
        if migrate:
            with db:
                self.q.migrate()
        self.mailbox = Mailbox(db, migrate=migrate)
        self.mends = MendCases(self)

    def _branch_owners(self, web: Any, repo_key: str, project: str, branch: str) -> set[str]:
        candidates = set()
        for row in self.q.dispatch_branch_owners(branch=branch):
            job = web.job(row.watch_id)
            if job and job["state"] != "archived" and web.job_repository(row.watch_id) == (
                repo_key.removesuffix(f"/{project}"), project,
            ):
                candidates.add(row.watch_id)
        return candidates

    def branch_owner(self, web: Any, repo_key: str, project: str, branch: str) -> str | None:
        """Resolve one authoritative branch assignment; a shared login cannot disambiguate two."""
        candidates = self._branch_owners(web, repo_key, project, branch)
        return candidates.pop() if len(candidates) == 1 else None

    def refresh_conversation_branch(
        self, web: Any, repo_key: str, project: str, job_id: str, branch: str, trusted_ref: str,
    ) -> None:
        """Remember checkout metadata, not a branch grant or evidence of PR ownership."""
        if not branch or branch in {"HEAD", trusted_ref.removeprefix("refs/heads/")}:
            return
        with web.q.transaction(mode="IMMEDIATE") as tx:
            owners = self._branch_owners(web, repo_key, project, branch)
            owners.update(row.owner_job_id for row in tx.open_pr_head_owners(repo=repo_key, branch=branch))
            if not owners - {job_id}:
                tx.refresh_conversation_worktree_branch(
                    job_id=job_id, branch=branch, worktree_modes=json.dumps(worktree_conversation_modes())
                )

    def observe_pr_owner(
        self, web: Any, repo_key: str, project: str, pr: PullRequest, *, discover: bool = True,
    ) -> str | None:
        if (pr.head_repo, pr.base_repo) != (project, project):
            return None
        known = web.q.pr_owner(repo=repo_key, pr_number=pr.number)
        if known:
            web.observe_owned_pr(repo_key, pr)
            return known.owner_job_id
        if not discover:
            return None
        owner = self.branch_owner(web, repo_key, project, pr.head_ref)
        if not owner:
            return None
        if web.conversation_for_job(owner):
            # The conversation owns the branch because Firestorm assigned or created it,
            # not because the latest worktree checkpoint happens to point to it.
            launch = web.conversation_configuration(owner) or {}
            if pr.state != "open" or pr.merged or pr.author != launch.get("options", {}).get("login"):
                return None
        return web.register_pr_ownership(repo_key, pr, owner)

    def pull_held(self, repo_key: str, number: int, *, except_activation: str | None = None) -> bool:
        return self.q.active_pull_hold(resource=pull_resource(repo_key, number), holder=except_activation) is not None

    def prior_review_findings(self, repo: str, pr: int, head_sha: str, space: str) -> list[PriorFinding]:
        return [
            PriorFinding(
                Finding(row.headline, row.body_text, tuple(json.loads(row.files_json))),
                row.review_id, row.head_sha, tuple(json.loads(row.embedding_json)),
            )
            for row in self.q.prior_review_findings(repo=repo, pr_number=pr, head_sha=head_sha, embedding_space=space)
        ]

    def record_review_findings(
        self,
        repo: str,
        pr: int,
        head_sha: str,
        review_id: int,
        findings: list[Finding],
        vectors: list[tuple[float, ...]] | None,
        space: str | None,
        now: datetime,
    ) -> None:
        with self.db:
            for index, finding in enumerate(findings):
                self.q.insert_review_finding(
                    repo=repo, pr_number=pr, head_sha=head_sha, review_id=review_id,
                    finding_index=index, headline=finding.headline, body_text=finding.body_text,
                    files_json=json.dumps(finding.files), embedding_json=json.dumps(vectors[index]) if vectors else None,
                    embedding_space=space if vectors else None, recorded_at=_stamp(now),
                )

    def record_review_finding_rejection(
        self, watch_id: str, repo: str, case: Any, match: FindingMatch, now: datetime
    ) -> dict[str, Any]:
        with self.db:
            self.q.insert_review_finding_rejection(
                activation_id=case.activation_id, watch_id=watch_id, repo=repo, pr_number=case.pr, head_sha=case.head_sha,
                detail_json=json.dumps({"head_sha": case.head_sha, **asdict(match)}), recorded_at=_stamp(now),
            )
        return self.review_finding_rejection(case.activation_id)

    def review_finding_rejection(self, activation_id: str) -> dict[str, Any] | None:
        record = self.q.review_finding_rejection(activation_id=activation_id)
        return json.loads(record.detail_json) if record else None

    def projected_status(self, watch_id: str, repo: str, pr: PullRequest, context: str) -> PrStatusProjection | None:
        return self.q.pr_status_projection(
            watch_id=watch_id, repo=repo, pr=pr.number, head_sha=pr.head_sha, context=context
        )

    def record_projected_status(
        self,
        watch_id: str,
        repo: str,
        pr: PullRequest,
        context: str,
        *,
        state: str,
        description: str,
        target_url: str | None,
        now: datetime,
    ) -> None:
        with self.db:
            self.q.put_pr_status_projection(
                watch_id=watch_id,
                repo=repo,
                pr=pr.number,
                head_sha=pr.head_sha,
                context=context,
                state=state,
                description=description,
                target_url=target_url,
                updated_at=_stamp(now),
            )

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
        decision_slot: str = "turn",
        invoked_from: str | None = None,
        target_scope: tuple[str, str] | None = None,
    ) -> None:
        with self.db:
            self._record_decision(
                watch_id, entity_key, revision, trace, _stamp(now), phase=phase,
                decision_slot=decision_slot, invoked_from=invoked_from, target_scope=target_scope,
            )

    def _record_decision(
        self,
        watch_id: str,
        entity_key: str,
        revision: str,
        trace: DecisionTrace | None,
        stamp: str,
        *,
        phase: str = "settled",
        decision_slot: str = "turn",
        invoked_from: str | None = None,
        target_scope: tuple[str, str] | None = None,
    ) -> None:
        if trace is None:
            return
        observation_json = trace.observation_json
        if observation_json is not None:
            observation = json.loads(observation_json)
            observation["decision_slot"] = decision_slot
            observation["target_scope"] = target_scope
            if invoked_from is not None:
                observation["invoked_from"] = invoked_from
            observation_json = json.dumps(observation, separators=(",", ":"))
        path = json.dumps(trace.path, separators=(",", ":"))
        key = {"watch_id": watch_id, "chart": trace.chart, "entity_key": entity_key, "phase": phase}
        sweep_token = (_sweep_token(watch_id) or "") if phase == "settled" else None
        if not is_delivery_receipt(trace.chart, decision_slot):
            before = self.q.latest_decision_trace(**key)
            if before and (
                before.revision, before.digest, before.path, before.exit_kind, before.effect, before.observation_json
            ) == (revision, trace.digest, path, trace.exit, trace.action, observation_json):
                self.q.extend_decision_trace(id=before.id, stamp=stamp, sweep_token=sweep_token)
                return
        payload_id = None
        if observation_json is not None:
            packed = pack_trace_payload(trace.chart, entity_key, observation_json)
            if packed is not None:
                template, observation_json = packed
                payload_id = intern_trace_payload(self.q, template)
        self.q.insert_decision_definition(chart=trace.chart, digest=trace.digest, definition_json=trace.definition)
        self.q.insert_decision_trace(
            **key,
            revision=revision,
            digest=trace.digest,
            path=path,
            exit_kind=trace.exit,
            effect=trace.action,
            observed_at=stamp,
            observation_json=observation_json, payload_id=payload_id, latest_sweep=sweep_token,
        )

    def prune_observations(self, now: datetime, *, retention: timedelta = OBSERVATION_RETENTION) -> int:
        """Expire replay inputs, not the existing path/exit telemetry or its definitions."""
        if retention <= timedelta(0):
            raise ValueError("observation retention must be positive")
        with self.db:
            removed = self.q.prune_decision_observations(before=_stamp(now - retention))
            self.q.prune_unreferenced_decision_payloads()
            return removed

    def ensure(self, watch_id: str) -> None:
        with self.db:
            self.q.upsert_watch(watch_id=watch_id)

    def last_sweep(self, watch_id: str) -> datetime | None:
        row = self.q.watch_row(watch_id=watch_id)
        return _when(row.last_sweep_at) if row else None

    def sweep_watermark(self) -> tuple[int, int]:
        row = self.q.feed_watermark()
        return row.trace_id, row.transition_id

    @contextmanager
    def feed_sweep(self, watch_id: str):
        """Share an exact identity between observations and their enclosing sweep."""
        context = _FEED_SWEEP.set((watch_id, uuid4().hex))
        try:
            yield
        finally:
            _FEED_SWEEP.reset(context)

    def record_sweep(
        self,
        watch_id: str,
        *,
        reason: str,
        error: str | None,
        now: datetime,
        watermark: tuple[int, int] | None = None,
        triggers: tuple[str, ...] = (),
        released: bool = False,
    ) -> None:
        with self.db:
            at = _stamp(now)
            self.q.record_sweep(watch_id=watch_id, at=at, reason=reason, error=error)
            trace_id, transition_id = watermark if watermark is not None else self.sweep_watermark()
            traces = self.q.feed_sweep_traces(watch_id=watch_id, trace_id=trace_id)
            changed = bool(traces.has_activity) or self.q.feed_sweep_changed(
                watch_id=watch_id, transition_id=transition_id
            ) is not None
            self.q.insert_watch_sweep_event(
                watch_id=watch_id,
                at=at,
                reason=reason,
                error=error,
                noop=int(reason in {"interval", "flow_replay"} and not (error or changed or released or triggers)),
                triggers=json.dumps(triggers),
                first_trace=traces.first_trace,
                last_trace=traces.last_trace,
                sweep_token=_sweep_token(watch_id),
            )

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

    def review_run_for_activation(self, activation_id: str) -> Any:
        future = self.q.review_run_future(activation_id=activation_id)
        return self.q.review_run_by_id(id=future.run_id) if future else None

    def views(self, watch_id: str, pr: int, head_sha: str, *, obsolete: frozenset[str] = frozenset()) -> list[CaseView]:
        # Present non-publishing outcomes to existing pinned charts as escalations,
        # not retryable failures. Only the actual held state enters release replay.
        states = {
            "duplicate_finding": "no_verdict",
            "publication_unresolved": "no_verdict",
            "withheld": "no_verdict",
            "dry_run": "held",
        }
        return [
            CaseView(
                state="stale" if case.activation_id in obsolete else states.get(case.state, case.state), attempt=case.attempt,
                finished_at=_when(case.finished_at), detail=case.detail,
            )
            for case in self.q.ordinary_review_cases(watch_id=watch_id, pr=pr, head_sha=head_sha).fetchall()
        ]

    def next_attempt(self, watch_id: str, pr: int, head_sha: str) -> int:
        """Retired attempts no longer count against the head but still own their number."""
        return len(self.q.cases_for_head(watch_id=watch_id, pr=pr, head_sha=head_sha).fetchall()) + 1

    def retire(self, watch_id: str, pr: int) -> int:
        with self.db:
            runs = self.q.retry_review_run(watch_id=watch_id, pr=pr)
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
        actor_profile_revision: int,
        actor: dict[str, Any],
        prompt: str,
        future: tuple[str, str, str] | None = None,
        patch_base_sha: str | None = None,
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
                patch_base_sha=patch_base_sha,
                attempt=attempt,
                slot=slot,
                started_at=stamp,
            )
            self.q.record_dispatch_decision_cause(
                activation_id=activation_id, watch_id=watch_id, entity_key=f"pr:{pr}", revision=head_sha, at=stamp,
            )
            if future is not None:
                run_id, future_key, request_hash = future
                self.q.insert_review_run_future(
                    run_id=run_id, future_key=future_key, request_hash=request_hash, activation_id=activation_id
                )
            self.q.insert_packet(
                activation_id=activation_id,
                graph_revision=graph_revision,
                actor_profile_revision=actor_profile_revision,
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

    def record_error(self, watch_id: str, error: str | None, now: datetime) -> None:
        with self.db:
            self.q.record_watch_error(watch_id=watch_id, error=error)
            if error:
                self.q.insert_watch_sweep_event(
                    watch_id=watch_id, at=_stamp(now), reason="workflow_binding", error=error,
                    noop=0, triggers="[]", first_trace=None, last_trace=None, sweep_token=None,
                )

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
        cancellation_reason: str | None = None,
        pr_detail: dict[str, Any] | None = None,
        superseded_verdict: bool = False,
    ) -> bool:
        if state not in CRITIC_SETTLEMENT_STATES | {"reported", "awaiting_ci", "expired", "completed"}:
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
                    pr_detail=json.dumps(pr_detail) if pr_detail else None,
                    finished_at=stamp,
                )
            )
            if changed and case is not None:
                self._record_transition(
                    case.watch_id,
                    "review_case",
                    f"pr:{case.pr}",
                    state,
                    f"finish:{state}:{cancellation_reason}" if cancellation_reason else f"finish:{state}",
                    stamp,
                    terminal=state not in {"held", "awaiting_ci"},
                    force=True,
                )
                if not self.q.review_run_future(activation_id=activation_id):
                    self._settle_observation(
                        case.watch_id, case.pr, case.head_sha, state, verdict, detail, stamp,
                        superseded_verdict=superseded_verdict,
                    )
            return changed

    def settle_review_run(
        self, run_id: str, state: str, result: Any, *, now: datetime, verdict: str | None = None,
        detail: str = "", superseded_verdict: bool = False,
    ) -> None:
        """Settle the enclosing run and live turn in the caller's dispatch transaction."""
        run = self.q.review_run_by_id(id=run_id)
        if run and self.q.finish_review_run(id=run_id, state=state, result_json=json.dumps(result)):
            self._settle_observation(
                run.watch_id, run.pr, run.head_sha, state, verdict, detail, _stamp(now),
                superseded_verdict=superseded_verdict,
            )

    def _settle_observation(
        self, watch_id: str, pr: int, head_sha: str, state: str, verdict: str | None, detail: str, stamp: str,
        *, superseded_verdict: bool,
    ) -> None:
        # A settlement is a host fact, not a policy observation or an offer. The
        # next sweep still evaluates policy, owner routing and landing live.
        if state == "posted" and superseded_verdict:
            turn, reason = "director", "review posted; current verdict needs verification"
        elif state == "posted" and verdict == "approve":
            turn, reason = "director", "approved at head"
        elif state == "posted" and verdict == "request_changes":
            turn, reason = "author", "changes requested at head"
        elif state == "needs_decision":
            turn, reason = "director", "owner decision required"
        elif state in {"held", "duplicate_finding", "dry_run", "withheld", "no_verdict", "publication_unresolved"}:
            turn, reason = "director", detail or state.replace("_", " ")
        elif state in {"failed", "expired", "stale"}:
            turn, reason = REVIEWER, f"review {state}; awaiting a fresh review decision"
        elif state == "done":
            turn, reason = "director", "review workflow completed without a verdict"
        else:
            return
        if self.q.settle_review_observation(
            watch_id=watch_id, pr=pr, head_sha=head_sha, turn=turn, reason=reason[:300], at=stamp,
        ):
            self._pipeline_wait(watch_id, f"pr:{pr}", "review_wait" if turn == REVIEWER else None, stamp)
            # Don't advance review_turn's policy transition here. In particular,
            # a director projection is not a receipt that the owner was woken.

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
        pr_detail: dict[str, Any] | None = None,
        superseded_verdict: bool = False,
    ) -> bool:
        if state not in CRITIC_SETTLEMENT_STATES | {"awaiting_ci"}:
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
                    pr_detail=json.dumps(pr_detail) if pr_detail else None,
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
                if not self.q.review_run_future(activation_id=activation_id):
                    self._settle_observation(
                        case.watch_id, case.pr, case.head_sha, state, case.verdict, detail, stamp,
                        superseded_verdict=superseded_verdict,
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
        self,
        request: Any,
        state: str,
        text: str,
        now: datetime,
        *,
        close: bool = False,
        ambient: bool = False,
        root_id: str | None = None,
    ) -> None:
        """Tell whoever asked for a review what became of it, once for each thing there is to say."""
        with self.db:
            if text != request.told:
                self.q.insert_dispatch_event(
                    watch_id=request.requester,
                    at=_stamp(now),
                    text=text[:4000],
                    ambient=int(ambient),
                    plan_root_id=root_id,
                )
            if close:
                self.q.close_review_request(id=request.id, state=state, told=text, closed_at=_stamp(now))
            else:
                self.q.set_review_request_told(id=request.id, state=state, told=text)

    def note(self, watch_id: str, pr: int, reason: str) -> None:
        """Say why a pull request in the reviewer's turn has, or has not, started."""
        with self.db:
            self.q.set_observation_reason(watch_id=watch_id, pr=pr, reason=reason[:300])

    def observe_pr_heads(self, watch_id: str, forge: str, repo: str, pulls: list[PullRequest], now: datetime) -> None:
        """Compare complete Forgejo observations, independently of review and rebase results."""
        repo_key = f"{forge.rstrip('/')}/{repo}"
        with self.q.transaction(mode="IMMEDIATE") as tx:
            for pr in pulls:
                if (
                    pr.base_repo != repo
                    or pr.state != "open"
                    or pr.merged
                    or not exact_sha(pr.head_sha)
                    or not all((pr.head_repo, pr.head_ref, pr.base_ref))
                ):
                    continue
                head = pr.head_sha.lower()
                prior = tx.briefing_observed_head(repo_key=repo_key, pr=pr.number)
                same_refs = prior and (prior.head_repo, prior.head_ref, prior.base_ref) == (
                    pr.head_repo,
                    pr.head_ref,
                    pr.base_ref,
                )
                if same_refs and prior.head_sha == head:
                    continue
                generation = prior.generation + 1 if prior else 0
                tx.set_briefing_observed_head(
                    repo_key=repo_key,
                    pr=pr.number,
                    head_sha=head,
                    head_repo=pr.head_repo,
                    head_ref=pr.head_ref,
                    base_ref=pr.base_ref,
                    generation=generation,
                )
                if same_refs:
                    tx.record_pr_feed_fact(
                        watch_id=watch_id,
                        pr=pr.number,
                        at=_stamp(now),
                        source="pr_head_changed",
                        dedupe_key=json.dumps((repo_key, pr.number, generation)),
                        session_id=None,
                        detail=json.dumps(
                            {
                                **location(forge, repo, pr.number),
                                **revision(pr),
                                "head_sha": head,
                                "previous_head_sha": prior.head_sha,
                                "new_head_sha": head,
                                "outcome": "head_changed",
                                "action_required": False,
                                "summary": f"Change pushed · PR #{pr.number}",
                            }
                        ),
                    )

    def record_pr_feed_fact(
        self, watch_id: str, pr: int, now: datetime, source: str, key: Any, detail: dict[str, Any],
        *, session_id: str | None = None,
    ) -> None:
        self.q.record_pr_feed_fact(
            watch_id=watch_id, pr=pr, at=_stamp(now), source=source, detail=json.dumps(detail),
            dedupe_key=json.dumps(key), session_id=session_id,
        )

    def record_review_merge(self, watch_id: str, pr: Any, now: datetime, *, method: str | None = None) -> None:
        with self.db:
            self.q.record_review_merge(
                watch_id=watch_id,
                pr=pr.number,
                head_sha=pr.head_sha,
                base_ref=pr.base_ref,
                observed_at=_stamp(now),
                method=method,
                title=getattr(pr, "title", None),
                opened_at=_forge_stamp(getattr(pr, "created_at", None)),
                merged_at=_forge_stamp(getattr(pr, "closed_at", None)),
            )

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
        """Keep the age of an unchanged turn and queue any new handoff in the same transaction."""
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
                item = f"pr:{row['pr']}"
                self._pipeline_wait(watch_id, item, phase, stamp)
                transition = self._record_transition(
                    watch_id, "review_turn", item, row["turn"], row["reason"][:80] or "sweep", stamp
                )
                self._record_decision(
                    watch_id, f"pr:{row['pr']}", row["head_sha"], row.get("trace"), stamp,
                    decision_slot=row.get("decision_slot", "turn"),
                    invoked_from=row.get("invoked_from"), target_scope=row.get("target_scope"),
                )
                before = prior.get(row["pr"])
                same_turn = before and (before.turn, before.head_sha) == (row["turn"], row["head_sha"])
                # An interim settlement may project this same-head turn before
                # the policy transition that actually requests an owner wake.
                if (not same_turn or transition is not None) and (wake := row.get("owner_wake")):
                    self.q.insert_dispatch_event(at=stamp, ambient=0, **wake)
                self.q.insert_observation(
                    watch_id=watch_id,
                    pr=row["pr"],
                    title=row["title"][:200],
                    head_sha=row["head_sha"],
                    turn=row["turn"],
                    reason=row["reason"][:300],
                    since=before.since if same_turn else stamp,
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

    def assignment_occupancy(self, watch_id: str) -> AssignmentOccupancy:
        """Count committed assignments only, including zeroes for idle buckets."""
        usage = dict.fromkeys(ASSIGNMENT_POLICY.keys, 0)
        rows = self.q.dispatch_allocation_usage(
            watch_id=watch_id,
            new_task_bucket=ASSIGNMENT_POLICY.task_bucket(),
            pull_takeover_bucket=ASSIGNMENT_POLICY.task_bucket(has_pr=True),
            child_bucket=ASSIGNMENT_POLICY.child_bucket,
        )
        usage.update((row.bucket, row.used) for row in rows.fetchall())
        return AssignmentOccupancy(usage)

    def status(self, watch_id: str, *, limit: int = 50) -> dict[str, Any]:
        """A watch is of one kind, so the lists of the others are always empty."""
        row = self.q.watch_row(watch_id=watch_id)
        return {
            "watch": asdict(row) if row else None,
            "pulls": [asdict(item) for item in self.q.observations(watch_id=watch_id).fetchall()],
            "merges": [asdict(item) for item in self.q.review_merges(watch_id=watch_id, limit=limit).fetchall()],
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
            "heads": [asdict(item) for item in self.q.dispatch_heads(watch_id=watch_id).fetchall()],
            "branches": [asdict(item) for item in self.q.dispatch_branches(watch_id=watch_id).fetchall()],
            "children": [asdict(item) for item in self.q.dispatch_children(watch_id=watch_id).fetchall()],
            "events": [asdict(item) for item in self.q.dispatch_events(watch_id=watch_id).fetchall()][-limit:],
        }


# A dispatch case is durable before admission effects run, but a rejected admission
# is not a mender turn and must not consume a handed-in brief or a retry.
ADMISSION_FAILED = "admission_failed"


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
            if case.state not in {"retired", ADMISSION_FAILED} and (case.kind != "rebase" or case.state == "running")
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
        actor_profile_revision: int,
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
            if kind == "follow_up" and head_sha:
                self.q.record_dispatch_decision_cause(
                    activation_id=activation_id, watch_id=watch_id, entity_key=f"span:{span}", revision=head_sha, at=stamp,
                )
            self.q.insert_packet(
                activation_id=activation_id,
                graph_revision=graph_revision,
                actor_profile_revision=actor_profile_revision,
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
        if state not in {"opened", "no_fix", "failed", "updated", "no_change", ADMISSION_FAILED}:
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

    def _wake_director_turn(self, watch_id: str, span: int, reason: str, stamp: str) -> None:
        self.q.insert_dispatch_event(
            watch_id=watch_id, at=stamp, text=f"Task {span} needs your attention: {reason[:300]}",
            ambient=0, plan_root_id=None,
        )

    def park_draft(
        self, watch_id: str, span: int, pr: int, reason: str, now: datetime, *, wake: bool,
    ) -> None:
        """Remember the live refusal before the next sweep can offer the same task."""
        stamp = _stamp(now)
        with self.db:
            before = self.q.mend_observation_turn(watch_id=watch_id, span=span)
            if before is None:
                return
            self.q.park_mend_observation_for_draft(watch_id=watch_id, span=span, pr=pr, reason=reason, at=stamp)
            self.store._record_transition(watch_id, "mend_turn", f"span:{span}", "director", "draft/WIP", stamp)
            if wake and before.turn != "director":
                self._wake_director_turn(watch_id, span, reason, stamp)

    def replace_observations(
        self,
        watch_id: str,
        rows: list[dict[str, Any]],
        now: datetime,
        *,
        wake_on_director_turn: bool = False,
    ) -> None:
        """Record turns and any actionable handoff atomically, not once per sweep."""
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
                    invoked_from=row.get("invoked_from"), target_scope=row.get("target_scope"),
                )
                if wake_on_director_turn and row["turn"] == "director" and (not before or before.turn != "director"):
                    self._wake_director_turn(watch_id, row["span"], row["reason"], stamp)
                self.q.insert_mend_observation(
                    watch_id=watch_id,
                    span=row["span"],
                    label=row["label"][:300],
                    open_sha=row["open_sha"],
                    turn=row["turn"],
                    reason=row["reason"][:300],
                    observed_at=stamp,
                    since=before.since if before and before.turn == row["turn"] else stamp,
                    draft_pr=row.get("draft_pr"),
                )


def _read_db(path: Path | None, fn: Any) -> Any:
    if path is None or not path.is_file():
        return None
    with closing(read_only(path, database="dispatch")) as db:
        try:
            return fn(WatchStore(db, migrate=False))
        except sqlite3.OperationalError:
            return None


def review_report_contract(path: Path | None, activation_id: str) -> str | None:
    """Read the contract from the run that owns the future, never the report being submitted."""
    if path is None:
        return None
    # When dispatch is configured, an unreadable database is not evidence of a standalone review.
    with closing(read_only(path, database="dispatch")) as db:
        queries = Queries(db)
        future = queries.review_run_future(activation_id=activation_id)
        if future is None:
            return None
        run = queries.review_run_by_id(id=future.run_id)
        if run is None:
            return "legacy"  # An old future without a run cannot opt into a new contract.
        return json.loads(run.event_json).get("report_contracts", {}).get(future.future_key, "legacy")


def read_packet(path: Path, activation_id: str) -> dict[str, Any] | None:
    return _read_db(path, lambda store: store.packet(activation_id))


def read_assignment_occupancy(path: Path | None, watch_id: str) -> AssignmentOccupancy:
    occupancy = _read_db(path, lambda store: store.assignment_occupancy(watch_id))
    if occupancy is None:
        raise ValueError("assignment capacity is temporarily unavailable")
    return occupancy


def with_assignment_reservations(
    occupancy: AssignmentOccupancy, reservations: Iterable[JobAssignmentReservationsRow]
) -> AssignmentOccupancy:
    """Overlay previously read reservations for admission, never for status."""
    counts = dict(occupancy.by_bucket)
    for row in reservations:
        if bucket := ASSIGNMENT_POLICY.reservation_bucket(row.action, json.loads(row.payload)):
            counts[bucket] += 1
    return AssignmentOccupancy(counts)


def read_watch_status(path: Path, watch_id: str, *, limit: int = 50) -> dict[str, Any] | None:
    status = _read_db(path, lambda store: store.status(watch_id, limit=limit))
    return status if status and status["watch"] else None


def read_project_watches(path: Path | None, job_ids: list[str]) -> dict[str, dict[str, Any]]:
    """A compact snapshot of a project's watches, without reading their cases or ledger history."""
    jobs = json.dumps(job_ids)

    def load(store: WatchStore) -> dict[str, dict[str, Any]]:
        watches = {
            row.watch_id: {**asdict(row), "turns": []} for row in store.q.project_watch_sweeps(jobs=jobs).fetchall()
        }
        for row in store.q.project_watch_turns(jobs=jobs).fetchall():
            if row.watch_id in watches:
                watches[row.watch_id]["turns"].append(asdict(row))
        return watches

    return (_read_db(path, load) or {}) if job_ids else {}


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


def holds_workspace(path: Path | None, activation_id: str, workspace: str) -> bool:
    """Whether the driver's resource ledger shows this activation holding the workspace now: it acquired it last
    and has not released it. A reused review slot is released before the next review checks it out."""
    row = _read_db(path, lambda store: store.q.workspace_holder(resource=workspace))
    return bool(row) and row.activation_id == activation_id and row.action != "release"


def read_agent_audit(path: Path, watch_id: str, agent: str) -> dict[str, Any] | None:
    return _read_db(
        path, lambda store: ResourceAudit(store, watch_id).agent_audit(agent, path.parent / "ledgers" / watch_id)
    )


def record_queue(store: WatchStore, state: dict[str, Any], waiting: list[dict[str, Any]]) -> None:
    """Keep the admission queue's latest picture, for the console and MCP."""
    with store.db:
        store.q.put_scheduler_state(
            policy_revision=state["policy_revision"],
            fault=state["fault"],
            # Existing NOT NULL columns use zero for unset; valid limits are positive.
            slots=state["slots"] or 0,
            compute=state["compute"] or 0,
            slots_used=state["slots_used"],
            compute_used=state["compute_used"],
            at=state["at"],
            usage=json.dumps({key: state[key] for key in ("activity", "resources") if key in state}),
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
        if state is None:
            return None
        result = asdict(state)
        usage = json.loads(result.pop("usage"))
        return {
            **result,
            "slots": state.slots or None,
            "compute": state.compute or None,
            **usage,
            "waiting": [asdict(r) for r in store.q.scheduler_requests().fetchall()],
        }

    return _read_db(path, _load)
