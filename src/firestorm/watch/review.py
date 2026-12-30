"""A `forgejo_pull_requests` source: review every pull request that is the reviewer's turn.

A sweep reads the forge, decides whose turn every open pull request is, and starts
one critic per free slot. The agent judges; this posts.
"""

from __future__ import annotations

import asyncio
import json
import logging
from collections.abc import Callable
from concurrent.futures import Executor, ThreadPoolExecutor
from dataclasses import replace
from datetime import datetime, timezone
from functools import partial
from time import monotonic
from typing import Any

from firestorm import storms
from firestorm.bundles.binding import target_scope
from firestorm.bundles.manifest import digest
from firestorm.bundles.prompt_fragments import director_context
from firestorm.bundles.runtime import RuleError
from firestorm.envelopes import pull_cause
from firestorm.plugins.attachment_policy import ATTACHMENT_POLICY
from firestorm.plugins.forgejo import (
    ANNOTATIONS,
    STATUS_DESCRIPTION_LIMIT,
    ForgejoError,
    ForgejoMergeNeedsUpdate,
    ForgejoMergeRebaseConflict,
    PullRequest,
    Review,
    ci_verdict,
    failed_action_runs,
)
from firestorm.plugins.git import CheckoutError, Fetched
from firestorm.plugins.protocol import HostAccess
from firestorm.plugins.registry import PLUGINS
from firestorm.runtime.activation import SessionFork
from firestorm.runtime.runner_client import settled_model_failure
from firestorm.pr_events import location, revision
from firestorm.pr_events import reason as event_reason
from firestorm.statechart import DecisionTrace
from firestorm.watch import commands
from firestorm.watch.config import (
    SUPERVISE,
    TRACKER_BY_KIND,
    WatchConfig,
    human_gated_ref,
    resolve_credential,
    validate_auto_merge_bases,
)
from firestorm.watch.finding_similarity import FindingEmbeddings, extract_findings
from firestorm.watch.landing import ProtectedLanding
from firestorm.watch.owner_ci_wake import OWNER_CI_WAKE
from firestorm.watch.policy import (
    Decision,
    TurnObserver,
    admit_offer,
    decide,
    hold,
    observe_review,
    scope,
    unavailable_offer_trace,
)
from firestorm.watch.pr_outcomes import record_host_merge
from firestorm.watch.pull_checkout import fetch_pull
from firestorm.watch.rebase import HostAutoRebase
from firestorm.watch.review_continuation import (
    Continuation,
    MergeOutcome,
    MergeReceipt,
    Readiness,
    checked_ci,
)
from firestorm.watch.review_continuation import compatibility_policy as compatibility_continuation
from firestorm.watch.review_publication import (
    FINISH_STATES,
    OWNER_ATTENTION_STATES,
    PUBLICATION,
    PublicationPolicy,
    compatibility_policy,
    settlement_fault,
)
from firestorm.watch.review_publication import load as load_publication
from firestorm.watch.review_refinement import refinement_pin
from firestorm.watch.review_repair import REVIEW_CONTEXT, ReviewRepairs
from firestorm.watch.review_replay import ReplayObservations, ReplaySweep
from firestorm.watch.review_retention import CIRCUIT, RETENTION
from firestorm.watch.review_retention import load as load_retention
from firestorm.watch.review_snapshot import (
    authoritative_assignment,
    excerpt,
    incremental_review_diff,
    legacy_base_matches,
    patch_endpoint_matches,
    review_base_matches,
    reviewed_patch_changed,
)
from firestorm.watch.review_sweep import REVIEW_SWEEP_RECEIPT_VERSION, SELECT, SWEEP, review_sweep_observation
from firestorm.watch.review_turn import TurnSlot
from firestorm.watch.review_workflow import ReviewWorkflow, render_actor
from firestorm.watch.scheduler import Request
from firestorm.watch.sources import SnapshotPoll, read_snapshot

EVENTS = {"approve": "APPROVED", "request_changes": "REQUEST_CHANGES"}
READY_CONTEXT = "firestorm/ready"
_REPLAY_PUBLICATION_PENDING = "Waiting for the pull head to match its branch after replay"
CIRCUIT_PAUSE_DETAIL = "review-repair circuit open"
ACCEPTANCE_CONTEXT = "firestorm/acceptance"
REVIEW_STATES = {"approve": "success", "request_changes": "failure", "no_verdict": "error"}
REVIEW_DESCRIPTIONS = {
    "pending": "Waiting for a technical review verdict",
    "success": "Technical review approved",
    "failure": "Technical review requested changes",
    "error": "Technical review returned no verdict",
}
log = logging.getLogger(__name__)


class Reviewing(ReplayObservations):
    owed = "a verdict"

    def __init__(self, service: Any, config: WatchConfig) -> None:
        self.service = service
        self.token = resolve_credential(config.credential, service.environ)
        self.forgejo = service.forge(config, self.token)
        # A review under another login is one neither this job nor a merge queue will ever see.
        login = self.forgejo.whoami()
        if login != config.login:
            raise ValueError(f"the credential authenticates as {login!r}, not {config.login!r}")
        self.checkout = service.checkout_for(config, service.instance_root / "watch" / service.job_id)
        self.cases = service.store
        self.workflows = ReviewWorkflow(self)
        self.repairs = ReviewRepairs(self)
        self.finding_embeddings = FindingEmbeddings.from_env(service.environ)
        self.auto_rebase = HostAutoRebase(self)
        self.landing = ProtectedLanding(self)
        self._restack_cache: dict[int, tuple[tuple[str, str, str, frozenset[str]], bool]] = {}
        self._host_merges: dict[int, PullRequest] = {}
        self._observed_pulls: dict[int, PullRequest] = {}
        self._log_tails: dict[tuple[str, tuple[int, ...]], tuple[float, list[dict[str, Any]]]] = {}

    def running(self) -> list[Any]:
        return self.cases.running(self.config.id)

    def result(self, activation_id: str) -> dict[str, Any] | None:
        return self.service.web_store.pr_review_for_activation(activation_id)

    def retire(self, pr: int) -> None:
        self.workflows.retry_answered_decisions(pr)
        self.cases.retire(self.config.id, pr)

    def finish(self, activation_id: str, state: str, *, now: datetime, **fields: Any) -> None:
        if case := self.cases.case(activation_id):
            detail = self.pr_location(case.pr) | {"outcome": state} | (fields.pop("pr_detail", None) or {})
            if state == "stale" and "reason" not in detail:
                detail.update(self.stale_detail(case, None))
            self.cases.finish_case(activation_id, state, now=now, pr_detail=detail, **fields)

    def pr_location(self, pr: int) -> dict[str, Any]:
        return location(self.config.forgejo_url, self.config.repo, pr)

    def stale_detail(self, previous: Any, current: PullRequest | None) -> dict[str, Any]:
        old, new = revision(previous), revision(current) if current is not None else None
        reason = event_reason("unknown", "No cause for the supersession could be verified")
        if current is not None:
            if current.state != "open" or current.merged:
                reason = event_reason("pr_closed", "The pull request is no longer open")
            elif old["base_ref"] and old["base_ref"] != current.base_ref:
                reason = event_reason("base_retargeted", "The pull request targets a different base branch")
            elif old["head_sha"] and current.head_sha and old["head_sha"] != current.head_sha:
                ancestor = self.checkout.merge_base(old["head_sha"], current.head_sha)
                if ancestor is not None and ancestor != old["head_sha"]:
                    reason = event_reason("head_rewritten", "The previous head is not an ancestor of the current head")
            elif old["base_sha"] and current.base_sha and old["base_sha"] != current.base_sha:
                if self.checkout.merge_base(old["base_sha"], current.base_sha) == old["base_sha"]:
                    reason = event_reason("base_advanced", "The current base descends from the previous base")
        if reason["code"] in ("unknown", "base_advanced") and new and old != new and self._local_patch_changed(old, new):
            reason = event_reason("patch_changed", "The patches for the two pinned revisions differ")
        return {"previous_revision": old, "current_revision": new, "reason": reason}

    def _local_patch_changed(self, old: dict[str, Any], new: dict[str, Any]) -> bool:
        if not all(snapshot[key] for snapshot in (old, new) for key in ("head_sha", "base_sha")):
            return False
        try:
            before = self.checkout.local_pull(old["head_sha"], old["base_sha"])
            after = self.checkout.local_pull(new["head_sha"], new["base_sha"])
            if before is not None and after is not None:
                return not self.checkout.review_patches_match(
                    (before.merge_base, before.head_sha), (after.merge_base, after.head_sha)
                )
        except CheckoutError:
            pass
        return False

    async def abandoned(self, case: Any, now: datetime, detail: str) -> dict[str, Any]:
        return await self.service.close(case.activation_id, "failed", now, detail=detail)

    async def settle_prewalk(self, case: Any, summary: dict[str, Any], now: datetime) -> dict[str, Any]:
        if self.workflows.expired(case.activation_id, now):
            return await self.expire(case, now)
        if summary.get("settled_aborted") or summary.get("interrupt") or settled_model_failure(summary):
            return await self.abandoned(case, now, "prewalk did not complete cleanly")
        return await self.service.close(case.activation_id, "completed", now, detail="prewalk completed")

    async def expire(self, case: Any, now: datetime) -> dict[str, Any]:
        return await self._preempt(case, now, reason="flow actor deadline elapsed", state="expired")

    # -- sweeping -----------------------------------------------------------

    def _carried_approval_applies(self, pr: PullRequest, equivalent_heads: set[str], review: Review) -> bool:
        config = self.config
        try:
            return review_base_matches(
                pr, review, self.cases, self.checkout, config.trusted_ref,
                repo_key=config.repo_key, equivalent_heads=equivalent_heads,
            )
        except (CheckoutError, ForgejoError):
            return False  # Without proof, this head still needs review.

    async def observe(
        self, now: datetime, poll: SnapshotPoll[PullRequest], *, hinted_pulls: frozenset[int] = frozenset(),
    ) -> tuple[list[PullRequest], list[dict[str, Any]]]:
        _, pulls = read_snapshot(poll)
        self.cases.observe_pr_heads(self.config.id, self.config.forgejo_url, self.config.repo, pulls, now)
        opened = {pr.number: pr for pr in pulls}
        closed = self._observe_closed_pulls(opened, now, hinted_pulls=hinted_pulls)
        return pulls, await self._reconcile_reviews(opened, now, closed=closed)

    async def _reconcile_reviews(
        self, opened: dict[int, PullRequest], now: datetime, *, closed: dict[int, PullRequest] | None = None,
    ) -> list[dict[str, Any]]:
        self._observed_pulls = opened
        closed = closed or {}
        paused = {pr.number for pr in opened.values() if self.repairs.pauses_review(pr)}
        self.workflows.reconcile(opened, paused, now, closed=closed)
        # A lens may have reported while its Pi turn was still winding down.
        # Its result is now fenced too, but its runner is tracked by the reaper, not running().
        stopping = {sid for sid in self.service.stopping if self.service.superseded_review_child(sid)}
        requests = {request.pr: request for request in self.cases.open_review_requests(self.config.id)}
        retire = []
        for case in self.running():
            pr = opened.get(case.pr)
            reason = self.snapshot_change(pr, case)
            future = self.cases.q.review_run_future(activation_id=case.activation_id)
            if reason is None and future:
                reason = self.workflows.inactive_reason(case.activation_id)
            if reason is None and pr and not future and self.patch_changed(pr, case):
                reason = "patch_changed"
            if reason is not None:
                if reason == CIRCUIT and case.pr in paused:
                    retire.append(self._preempt(case, now, reason=CIRCUIT_PAUSE_DETAIL, state="held"))
                else:
                    retire.append(self._preempt(
                        case, now, requests.pop(case.pr, None), reason=reason, current=pr or closed.get(case.pr),
                    ))
                continue
            if pr is None:
                continue
            reason = self.retention_reason(
                pr, now, kind="lens" if future else "critic", circuit_paused=case.pr in paused,
                run_id=case.activation_id,
            )
            if reason == CIRCUIT:
                retire.append(self._preempt(case, now, reason=CIRCUIT_PAUSE_DETAIL, state="held"))
            elif reason is not None:
                retire.append(self._preempt(case, now, reason=reason, current=pr))
        outcomes = await asyncio.gather(*retire)
        if stopping:
            for activation_id in await self.service.reap(only=stopping):
                if activation_id in self.service.unreleased:
                    self.service.release_resources(activation_id)
        return outcomes

    def retention_reason(
        self,
        pr: PullRequest,
        now: datetime,
        *,
        kind: str,
        circuit_paused: bool,
        run_id: str,
        manifest_id: str | None = None,
    ) -> str | None:
        """Return a discretionary retirement reason, never a publication grant."""
        facts = {
            "kind": kind,
            "circuit_paused": circuit_paused,
            "human_hold": bool(hold(pr, now=now, policy=self.config.policy)[1]),
            "wip": pr.wip,
        }
        if not (facts["circuit_paused"] or facts["human_hold"] or facts["wip"]):
            return None
        if kind != "panel":
            actor = (self.cases.packet(run_id) or {}).get("actor", {})
            manifest_id = actor.get("manifest_id")
        try:
            policy = load_retention(self.service.instance_root, manifest_id, self.config.id)
        except RuleError as exc:
            target, definition = {}, {"manifest_id": manifest_id}
            outcome = {"action": "refused", "reason": str(exc)}
        else:
            target, definition = policy.target, policy.definition
            outcome = policy.evaluate(facts)
        serialized = json.dumps(definition, sort_keys=True)
        self.cases.record_decision(
            self.config.id,
            f"retention:{run_id}",
            manifest_id or pr.head_sha,
            DecisionTrace(
                RETENTION, digest(serialized), serialized, (RETENTION,), "function", outcome["action"],
                json.dumps({"version": 1, "facts": facts, "outcome": outcome, "policy": definition}),
            ),
            now,
            phase=RETENTION,
            decision_slot=RETENTION,
            invoked_from=target.get("invoked_from") or target.get("name"),
            target_scope=target_scope(target),
        )
        return outcome["reason"] if outcome["action"] == "retire" else None

    def _turn_slot(self, phase: str) -> str:
        return self.service.bound.review.turns.slot_for(phase)

    def _turn_evidence(self, trace: DecisionTrace, slot: str) -> DecisionTrace:
        bound = self.service.bound
        reference = bound.review.turns.reference(TurnSlot(slot)) if slot in TurnSlot else None
        policy = {"manifest_id": bound.manifest_id, "chart_digest": trace.digest}
        if reference is not None:
            policy["ref"] = reference
        return trace.with_evidence(policy=policy)

    @staticmethod
    def _capture_selection_turn(
        receipts: list[dict], phase: str, trace: DecisionTrace, _slot: str | None = None, /,
    ) -> None:
        if trace.observation_json is not None:
            receipts.append({"phase": phase, "decision": json.loads(trace.observation_json)})

    def _turn_trace(
        self,
        pr: PullRequest | None,
        now: datetime,
        phase: str,
        *,
        selection_turns: list[dict] | None = None,
    ) -> TurnObserver:
        target = self.service.bound.target or {}

        def record(trace: DecisionTrace, slot: str | None = None, /) -> None:
            if selection_turns is not None:
                self._capture_selection_turn(selection_turns, phase, trace)
            slot = slot or (
                SWEEP if phase in {"review_sweep", "review_sweep_grant", "review_select"} else self._turn_slot(phase)
            )
            self.cases.record_decision(
                self.config.id,
                f"pr:{pr.number}" if pr else "review:queue",
                pr.head_sha if pr else "",
                self._turn_evidence(trace, slot),
                now,
                phase=phase,
                decision_slot=slot,
                invoked_from=target.get("invoked_from"),
                target_scope=target_scope(target),
            )

        return record

    def _review_scope(
        self,
        pr: PullRequest,
        now: datetime,
        *,
        phase: str,
        selection_turns: list[dict] | None = None,
    ) -> Decision | None:
        return scope(
            pr,
            now=now,
            policy=self.config.policy,
            chart=self.service.bound.review.turns.scope_chart,
            active_hold=self.cases.pull_held(self.config.repo_key, pr.number),
            intake={"circuit_paused": self.repairs.pauses_review(pr)},
            compat=self.service.bound.review.turns.compat_chart,
            observe=self._turn_trace(pr, now, phase, selection_turns=selection_turns),
        )

    def _admit_review_offer(
        self,
        pr: PullRequest,
        now: datetime,
        intake: dict[str, Any],
        decision: Decision,
        *,
        phase: str,
        recovering: bool = False,
    ) -> Decision:
        bound = self.service.bound
        return admit_offer(
            pr,
            now=now,
            policy=self.config.policy,
            chart=bound.review.turns.offer_chart,
            intake=intake,
            decision=decision,
            recovering=recovering,
            compat=bound.review.turns.compat_chart,
            observe=self._turn_trace(pr, now, phase),
        )

    def _review_evidence(
        self,
        replay: ReplaySweep,
        authors: set[str],
        gate: Decision | None,
        *,
        grant: bool = False,
        read: Callable[..., Any] | None = None,
        sweep_paths: dict[int, dict] | None = None,
        selection_turns: list[dict] | None = None,
    ) -> tuple[Decision, list[Review] | None, dict[str, Any]]:
        """Run the pinned read effects on one immutable head/base observation."""
        pr, now = replay.pr, replay.now
        bound, policy = self.service.bound, self.config.policy
        chart = bound.review.turns.scope_chart
        compat = bound.review.turns.compat_chart
        sweep_policy = bound.review.sweep
        target = bound.target or {}
        intake = {
            "custom_flow": bool(bound.rule_workflow and target.get("implementation") and not target.get("adapter"))
        }
        if gate is not None:
            return gate, None, intake
        # Check both sweep and grant before creating a review with unknown task provenance.
        if self._awaits_task_binding(pr):
            replay.stopped = True
            return Decision("author", "waiting for Firestorm to bind the task to this pull request"), None, intake
        # Host write fence: even a pin with no before_review effect must not use a stale PR ref.
        if self.auto_rebase.publication_blocks_review(pr):
            replay.stopped = True
            return Decision("author", _REPLAY_PUBLICATION_PENDING), None, intake
        if sweep_policy is None and not grant:
            # Compatibility for applied bundles predating the sweep effect protocol.
            if gate := replay.run("before_review"):
                return gate, None, intake

        if sweep_policy is None:
            continuation = {
                "restack_pending": self._awaiting_rebase(pr, replay.restacks, managed=False),
                "checks": replay.checks,
            }
            if replay.git_probed:
                continuation.update(git_probed=True, git_clean=replay.git_clean)
        else:
            queued, tips = self._restack_facts(pr, replay.restacks)
            facts = {
                "grant": grant,
                "pull": {
                    "number": pr.number,
                    "head_sha": pr.head_sha,
                    "base_sha": pr.base_sha,
                    "base_ref": pr.base_ref,
                    "author": pr.author,
                    "mergeable": pr.mergeable,
                    "owner": replay.owner,
                },
                "restack_queued": queued,
                "restack_tips": sorted(tips),
            }
            probes: dict[str, dict | None] = {}

            def perform(action: str) -> dict | None:
                nonlocal gate
                receipt: dict | None = None
                if action == "before_review":
                    gate = replay.run("before_review")
                    if gate is None:
                        receipt = {action: {"approval_observed": replay.reviews is not None}}
                        if replay.before_review_git_requested:
                            receipt["probe_git"] = replay.git_clean
                elif action == "probe_restack":
                    receipt = {action: self._probe_restack(pr, tips)}
                elif action == "probe_git":
                    receipt = {action: replay.probe_git()}
                else:
                    raise AssertionError(f"unhandled validated sweep effect: {action}")
                probes[action] = receipt
                return receipt

            record = self._turn_trace(pr, now, "review_sweep_grant" if grant else "review_sweep")
            result, effects = sweep_policy.run(facts, perform, record)
            observed = result is not None and result.get("action") == "observe_turn"
            continuation = review_sweep_observation(facts, effects, observed_checks=replay.checks) if observed else None
            if sweep_paths is not None:
                sweep_paths[pr.number] = {
                    "initial": facts, "probes": probes, "continuation": continuation,
                    "integration_replay": replay.path,
                }
            if result is None:
                assert gate is not None
                return gate, None, intake
            if continuation is None:
                return Decision(result["turn"], result["reason"], last_reviewed_sha=result.get("sha")), None, intake

        intake.update(
            same_base_repo=pr.base_repo == self.config.repo,
            same_head_repo=pr.head_repo == self.config.repo,
            base_managed=pr.base_ref in replay.protected,
            author_managed=pr.author in authors,
            forge_mergeable=pr.mergeable,
            owner_can_repair=bool(replay.owner and self.service.web_store.is_pr_repair_owner(replay.owner)),
            **continuation,
        )
        record = self._turn_trace(
            pr,
            now,
            "review_observe_grant" if grant else "review_observe",
            selection_turns=selection_turns,
        )
        while True:
            action, gate, managed = observe_review(
                pr,
                now=now,
                policy=policy,
                chart=chart,
                intake=intake,
                observe=record,
                compat=compat,
            )
            if action != "probe_git":
                break
            intake.update(git_probed=True, git_clean=replay.probe_git())
        if gate is not None:
            return gate, None, intake

        if replay.reviews is None:
            if read is None:
                replay.read_forge_evidence()
            else:
                replay.reviews = read("live_reviews", self.forgejo.reviews, pr.number)
                replay.ci_state, replay.checks = read("live_ci", self.forgejo.ci, pr.head_sha)
        reviews, obsolete = self._current_reviews(pr, replay.reviews)
        equivalents = self.cases.equivalent_heads(self.config.repo_key, pr.number, pr.head_sha)
        intake["checks"] = replay.checks
        integration_branch = self._integration_branch(pr, replay.protected)
        open_children = sum(
            child.number != pr.number and child.base_ref == pr.head_ref
            and child.head_repo == child.base_repo == self.config.repo
            for child in replay.pulls
        ) if integration_branch else 0
        requested = any(row.pr == pr.number for row in self.cases.open_review_requests(self.config.id))
        observe_turn = self._turn_trace(pr, now, "review_turn_grant") if grant else None
        if selection_turns is not None:
            observe_turn = partial(self._capture_selection_turn, selection_turns, "turn")
        decision = decide(
            pr,
            reviews,
            now=now,
            policy=policy,
            first_seen=self.cases.observe_head(self.config.id, pr.number, pr.head_sha, now),
            cases=self.cases.views(self.config.id, pr.number, pr.head_sha, obsolete=obsolete),
            equivalent_heads=equivalents,
            approval_applies=partial(self._carried_approval_applies, pr, equivalents),
            managed=managed,
            awaiting_rebase=continuation["restack_pending"],
            integration_branch=integration_branch,
            open_children=open_children,
            requested=requested,
            chart=chart,
            intake=intake,
            compat=compat,
            observe=observe_turn,
        )
        return decision, reviews, intake

    def _integration_branch(self, pr: PullRequest, protected: set[str]) -> bool:
        return pr.head_repo == pr.base_repo == self.config.repo and (
            pr.head_ref in protected or pr.head_ref in self.config.auto_merge_bases
        )

    def _select_review_offers(
        self,
        offers: list[Request],
        now: datetime,
        *,
        sweep_paths: dict,
        offer_pulls: dict,
        admissions: dict,
        selection_turns: dict,
    ) -> list[Request]:
        sweep_policy = self.service.bound.review.sweep
        if sweep_policy is None or not (offers or sweep_paths):
            return offers
        candidates = {item.key: item for item in offers}
        record = self._turn_trace(None, now, "review_select")
        try:
            result = sweep_policy.evaluate(
                SELECT,
                {"candidates": [{"key": item.key, "requested": item.requested} for item in offers]},
                lambda trace: record(
                    trace.with_evidence(
                        sweep_receipt_version=REVIEW_SWEEP_RECEIPT_VERSION,
                        sweep_paths=sweep_paths,
                        offer_pulls=offer_pulls,
                        admissions=admissions,
                        selection_turns=selection_turns,
                    )
                ),
            )
        except Exception:
            # A same-head offer from the previous sweep is no longer authorized.
            self.service.scheduler.withdraw(self.config.id)
            raise
        return [replace(candidates[item["key"]], priority=item["priority"]) for item in result["offers"]]

    async def sweep(
        self,
        now: datetime,
        summary: dict[str, Any],
        *,
        pulls: list[PullRequest],
        choose_held: Callable[[dict[str, Any]], str | None],
    ) -> None:
        # Only the two independent GETs for one PR overlap. Scope, policy,
        # Git, traces and writes stay ordered on the watch thread; later PRs
        # must see any earlier projection on a shared commit.
        with ThreadPoolExecutor(max_workers=1, thread_name_prefix="review-ci") as ci_reader:
            await self._sweep(now, summary, pulls=pulls, choose_held=choose_held, ci_reader=ci_reader)

    async def _sweep(
        self,
        now: datetime,
        summary: dict[str, Any],
        *,
        pulls: list[PullRequest],
        choose_held: Callable[[dict[str, Any]], str | None],
        ci_reader: Executor,
    ) -> None:
        watch_id = self.config.id
        self.workflows.begin_sweep(now)
        authors, branches, restacks = self._managed_scope()
        opened = {pr.number: pr for pr in pulls}
        self._restack_cache = {number: cached for number, cached in self._restack_cache.items() if number in opened}
        self.workflows.reconcile_acceptance_questions(opened)
        summary["open"] = len(pulls)
        observations, ready = [], []
        # A verdict collected before this policy pass may have merged into another PR.
        changed = self._apply_host_merges(opened)
        if changed:
            await self._reconcile_reviews(opened, now)
        deferred, approved_conflicts = set(), set()
        conflicted_owners: list[tuple[PullRequest, str]] = []
        acceptance_required = self.workflows.requires_acceptance()
        sweep_paths: dict[int, dict] = {}
        admissions: dict[int, dict] = {}
        selection_turns: dict[int, list[dict]] = {}
        capture_turns = self.service.bound.review.sweep is not None
        for pr in pulls:
            upstream = selection_turns.setdefault(pr.number, []) if capture_turns else None
            gate = self._review_scope(pr, now, phase="scope", selection_turns=upstream)
            # Review scope still governs discovery and replay. Already registered
            # owners get status for observed pulls even when review intake declines.
            owner = self.repairs.observe_owner(pr, discover=gate is None)
            replay = ReplaySweep(self, pr, pulls, branches, restacks, owner, now, ci_reader=ci_reader)
            decision, current_reviews, intake = self._review_evidence(
                replay,
                authors,
                gate,
                sweep_paths=sweep_paths,
                selection_turns=upstream,
            )
            observed = current_reviews is not None
            reviews, ci_state, contexts = current_reviews or [], replay.ci_state, replay.checks or []
            if replay.repair_queued:
                approved_conflicts.add(pr.number)
            if replay.stopped:
                observations.append({"pr": pr.number, "title": pr.title, "head_sha": pr.head_sha,
                                     "turn": decision.turn, "reason": decision.reason, "trace": None})
                if not replay.repair_queued:
                    deferred.add(pr.number)  # Do not reconcile existing repairs against a suspect snapshot.
                continue
            run = self.workflows.run(pr)
            offer_inputs: dict[str, Any] = {"steps": []}
            continuation = self._continuation(pr, now, "sweep", offer_inputs=offer_inputs if capture_turns else None)
            state = self._observed_review_state(continuation, reviews, run, stage="sweep") if observed else None
            if observed and state is None and not run and decision.dispatch:
                adopted = replay.run("review_handoff")
                offer_inputs["handoff_replay"] = replay.path
                if replay.stopped:
                    observations.append({"pr": pr.number, "title": pr.title, "head_sha": pr.head_sha,
                                         "turn": adopted.turn, "reason": adopted.reason, "trace": None})
                    deferred.add(pr.number)
                    continue
                if adopted:
                    state, decision = "success", adopted
            handoff = replay.handoff
            acceptance_turn = continuation.decide(
                "acceptance_turn",
                required=acceptance_required,
                review=state,
                turn=decision.turn,
                run=run.state if run else None,
            )
            if acceptance_turn == "offer_acceptance":
                decision = Decision("reviewer", "technical approval is awaiting acceptance", dispatch=True)
            slot = decision.slot or self._turn_slot("turn")
            trace = decision.trace if gate is None else None
            observations.append(
                {
                    "pr": pr.number,
                    "title": pr.title,
                    "head_sha": pr.head_sha,
                    "turn": decision.turn,
                    "reason": decision.reason,
                    "trace": self._turn_evidence(trace, slot) if trace is not None else None,
                    "decision_slot": slot,
                    "invoked_from": (getattr(self.service.bound, "target", None) or {}).get("invoked_from"),
                    "target_scope": target_scope(getattr(self.service.bound, "target", None)),
                }
            )
            recovering = run and run.state == "running" and self.workflows.publication(run, reviews)
            entry = continuation.decide(
                "entry",
                observed=observed,
                recovering=bool(recovering),
                rebased=False,
                has_review_evidence=bool(
                    state or reviews or acceptance_required or self._projected(pr, REVIEW_CONTEXT)
                ),
                previous_ready=bool(self._projected(pr, READY_CONTEXT)),
            )
            if pr.number not in changed:
                self._observe_owner_ci(pr, now, replay.checks)
            readiness = Readiness()
            if entry == "project" and observed and not recovering:
                readiness = self._project_readiness(
                    pr,
                    now,
                    state or "pending",
                    contexts,
                    handoff=handoff,
                    reviews=reviews,
                    continuation=continuation,
                )
            elif entry == "revoke" and not recovering:
                readiness = self._project_readiness(pr, now, "pending", None, continuation=continuation)
            merged, rejection_phase, rejection = self._continue_landing(
                continuation,
                readiness,
                handoff=handoff,
                recovering=bool(recovering),
                opened=pulls,
            )
            if rejection_phase and gate is None:
                routed = replay.run(rejection_phase, rejection=rejection)
                offer_inputs["rejection_replay"] = replay.path
                if replay.stopped:
                    if replay.repair_queued:
                        approved_conflicts.add(pr.number)
                    else:
                        deferred.add(pr.number)
                    observations[-1].update(turn=routed.turn, reason=routed.reason, trace=None)
                    continue
                if rejection is not None:
                    log.warning("%s could not auto-merge #%s into %s: %s", watch_id, pr.number, pr.base_ref, rejection)
            if not merged and owner and pr.mergeable is False:
                # Replay gets first refusal, including any follow-up after a failed landing.
                conflicted_owners.append((pr, owner))
            if merged:
                # Use the confirmed landing immediately, not the stale poll that started this sweep.
                changed.update(self._apply_host_merges(opened))
                await self._reconcile_reviews(opened, now)
                observations[-1].update(turn="merged", reason=f"Auto-merged into {pr.base_ref}", trace=None)
            elif observed or recovering:
                offered = self._admit_review_offer(
                    pr, now, intake, decision, phase="review_offer", recovering=bool(recovering)
                )
                if offered.trace is not None:
                    admissions[pr.number] = {
                        "decision": json.loads(offered.trace.observation_json),
                        "direct": False,
                        "continuation": offer_inputs,
                    }
                if not offered.dispatch:
                    observations[-1].update(turn=offered.turn, reason=offered.reason)
                # An existing run can consume settled futures and publish even when
                # this snapshot does not admit new actor requests.
                if offered.dispatch or (run and run.state in ("running", "held")):
                    ready.append((pr, reviews, ci_state, contexts, offered, decision, intake))
                elif (
                    owner and not self.config.dry_run and observed and run is None and state is None
                    and decision.turn == offered.turn == "director"
                    and decision.trace is not None and decision.trace.exit == "escalated"
                ):
                    # Admission can turn an escalation into a wait with the same turn.
                    # Use the chart's original exit; ordinary approval is terminal, not escalated.
                    latest = self.cases.q.latest_review_case_at_head(watch_id=watch_id, pr=pr.number, head_sha=pr.head_sha)
                    settled = latest and latest.base_ref == pr.base_ref and latest.state in OWNER_ATTENTION_STATES
                    if not settled and (recipient := self._review_wake_owner(owner)):
                        observations[-1]["owner_wake"] = {
                            "watch_id": recipient,
                            "text": f"Review of #{pr.number} at {pr.head_sha[:10]} needs owner attention: {decision.reason}",
                            "plan_root_id": self.service.web_store.envelopes.cause(
                                pull_cause(self.config.repo_key, pr.number)
                            ),
                        }
        # The merge-triggered full snapshot, not these branch tips alone, admits work.
        ready = [item for item in ready if item[0].number not in changed]
        self.cases.replace_observations(watch_id, observations, now)
        requests = {request.pr: request for request in self.cases.open_review_requests(watch_id)}
        turns = {row["pr"]: row for row in observations}
        for number, request in requests.items():
            row = turns.get(number)
            if row is None:
                self.cases.tell_requester(
                    request,
                    "closed",
                    f"Review of #{number} will not happen: the pull request is no longer open.",
                    now,
                    close=True,
                    ambient=True,
                )
            elif row["turn"] != "reviewer":
                self.cases.tell_requester(
                    request,
                    "held",
                    f"Review of #{number} is not the reviewer's turn: "
                    f"{row['turn']}, {row['reason']}. It starts when it is.",
                    now,
                    ambient=True,
                )
        # Retry previous publications before replay can create new pending routes.
        self.repairs.retry_validations(frozenset(deferred))
        offers, on_selected, offer_pulls = [], {}, {}
        for item in ready:
            pr, reviews, ci_state, contexts, offered, decision, intake = item
            args = (pr, reviews, ci_state, contexts, offered, requests.get(pr.number), decision, intake)
            if self.service.bound.rule_workflow or self.workflows.run(pr):
                try:
                    for proposal in self.workflows.requests(
                        pr, reviews, args, now, admit_new=offered.dispatch, choose_held=choose_held,
                    ):
                        request = proposal.request
                        offers.append(request)
                        offer_pulls[request.key] = pr.number
                        if proposal.on_selected:
                            on_selected[request.key] = proposal.on_selected
                except (CheckoutError, ForgejoError, ValueError) as exc:
                    self.cases.note(watch_id, pr.number, str(exc)[:300])
            elif offered.dispatch:
                request = self._request(*args)
                if pr.number in admissions:
                    admissions[pr.number]["direct"] = True
                offers.append(request)
                offer_pulls[request.key] = pr.number
        offers = self._select_review_offers(
            offers,
            now,
            sweep_paths=sweep_paths,
            offer_pulls=offer_pulls,
            admissions=admissions,
            selection_turns=selection_turns,
        )
        selected = {request.key for request in offers}
        pending_reviews = {case.pr for case in self.running()}
        for pr, *_ in ready:
            run = self.workflows.run(pr)
            if (not run and f"pr:{pr.number}" in selected) or (run and run.state == "running"):
                pending_reviews.add(pr.number)
        await self.repairs.reconcile(
            opened,
            pending_reviews,
            now,
            deferred=frozenset(deferred | changed),
            approved_conflicts=frozenset(approved_conflicts),
        )
        for pr, owner in conflicted_owners:
            if pr.number not in changed:
                self._observe_owner_conflict(pr, now, owner)
        await self.service.reconcile_conversation_closures(now)
        for request in offers:
            if start_clock := on_selected.get(request.key):
                start_clock()
        self.service.offer(offers, now)

    def _record_rebase_blocker(
        self, pr: PullRequest, *, shared: list[int], owner: str | None, now: datetime
    ) -> None:
        if shared:
            reason = event_reason("stack_guard", "The head needs an update but is shared by other open PRs; coordinate the restack",
                                  blocking_prs=shared)
        elif owner:
            reason = event_reason("no_eligible_owner", "The recorded owner cannot receive automated conflict repair",
                                  owner_job_id=owner)
        else:
            reason = event_reason("no_recorded_owner", "No recorded owner can receive automated conflict repair")
        summary = f"PR #{pr.number} needs intervention: {reason['message']}"
        with self.cases.db:
            self.cases.record_pr_feed_fact(
                self.config.id, pr.number, now, "pr_action_required",
                [pr.number, *revision(pr).values(), reason],
                {**self.pr_location(pr.number), **revision(pr), "reason": reason, "summary": summary,
                 "outcome": "blocked", "action_required": True},
            )

    def request_class(self, _case: Any) -> str:
        return "review"

    def _request(
        self,
        pr: PullRequest,
        reviews: list[Review],
        _ci_state: str,
        _contexts: list[dict[str, str]],
        decision: Decision,
        asked: Any,
        prior: Decision,
        intake: dict[str, Any],
        *,
        future: tuple[str, str, str] | None = None,
        template: str | None = None,
        report_protocol: str = "",
        review_report_contract: str | None = None,
        canonical_workspace: bool = False,
        fork_from_session: SessionFork | None = None,
        pinned_directions: str = "",
        pinned_context: dict[str, Any] | None = None,
        expires_at: datetime | None = None,
        inputs: dict[str, Any] | None = None,
        actor: dict[str, Any] | None = None,
    ) -> Request:
        async def start(slot: int, now: datetime) -> dict[str, Any]:
            if future and not self.workflows.running_in(future[0]):
                return {"activation_id": None, "reason": "flow was superseded while queued"}
            current = self._observed_pulls.get(pr.number)
            if self.snapshot_change(current, pr) or (not future and current and current.base_sha != pr.base_sha):
                # A policy error after a successful poll may leave an offer from the previous sweep.
                return {"activation_id": None, "reason": "review snapshot was superseded while queued"}
            # Collection can free capacity without this watch sweeping. Recheck live
            # scope and exact-head offer admission before reserving a new actor.
            missing = "live_pull"
            def read(fact: str, observe: Callable[..., Any], *keys: Any) -> Any:
                nonlocal missing
                missing = fact
                return observe(*keys)

            fresh_reviews, fresh_intake, fresh_turn = reviews, intake, prior
            try:
                current = self.forgejo.pull(pr.number)
                if (
                    self.snapshot_change(current, pr)
                    or not current.head_sha
                    or (current.head_repo, current.head_ref, current.base_repo) != (pr.head_repo, pr.head_ref, pr.base_repo)
                    or (not future and current.base_sha != pr.base_sha)
                ):
                    return {"activation_id": None, "reason": "review snapshot was superseded while queued"}
                if current.wip:
                    return {"activation_id": None, "reason": "WIP"}
                gate = self._review_scope(current, now, phase="review_grant")
                if gate is not None:
                    return {"activation_id": None, "reason": gate.reason}
                remaining = int((expires_at - now).total_seconds()) if expires_at is not None else None
                if remaining is not None and remaining < 1:
                    return {"activation_id": None, "reason": "flow actor deadline elapsed in queue"}
                if future is None:
                    missing = "live_turn"
                    authors, branches, restacks = self._managed_scope()
                    owner = self.repairs.observe_owner(current)
                    pulls = list(self._observed_pulls.values())
                    if self._integration_branch(current, branches):
                        # A child can open on this head without moving the PR's
                        # own revision or changing its CI. Re-observe topology
                        # before evaluating the pinned open-children gate.
                        pulls = read("live_topology", self.forgejo.open_pulls)
                        observed = next((pull for pull in pulls if pull.number == current.number), None)
                        if (
                            observed is None or self.snapshot_change(observed, current)
                            or (observed.head_repo, observed.head_ref, observed.head_sha, observed.base_repo, observed.base_sha)
                            != (current.head_repo, current.head_ref, current.head_sha, current.base_repo, current.base_sha)
                        ):
                            return {"defer": True, "reason": "review topology changed during grant"}
                    missing = "live_turn"
                    replay = ReplaySweep(self, current, pulls, branches, restacks, owner, now)
                    fresh_turn, evidence, fresh_intake = self._review_evidence(replay, authors, None, grant=True, read=read)
                    if evidence is None:
                        return {"defer": True, "reason": fresh_turn.reason}
                    fresh_reviews, live_ci, live_checks = evidence, replay.ci_state, replay.checks
                else:
                    if self.auto_rebase.publication_blocks_review(current):
                        return {"defer": True, "reason": _REPLAY_PUBLICATION_PENDING}
                    live_ci, live_checks = read("live_ci", self.forgejo.ci, current.head_sha)
            except ForgejoError as exc:
                status = exc.status
                if status is None or status in (408, 429) or 500 <= status < 600:
                    bound = self.service.bound
                    self._turn_trace(current or pr, now, "review_offer_grant")(
                        *unavailable_offer_trace(
                            bound.review.turns.offer_chart,
                            missing, bound.review.turns.compat_chart,
                        )
                    )
                    return {"defer": True, "reason": f"live review evidence unavailable: {exc}"[:300]}
                raise
            if self.repairs.pauses_review(current):
                return {"activation_id": None, "reason": "review-repair circuit open"}
            admitted = self._admit_review_offer(
                current, now, fresh_intake | {"checks": live_checks}, fresh_turn, phase="review_offer_grant"
            )
            if not admitted.dispatch:
                return {"defer": True, "reason": admitted.reason}
            limits = actor
            if actor is not None and remaining is not None:
                budget = actor["budget"]
                limits = {
                    **actor,
                    "budget": {
                        **budget,
                        "max_elapsed_seconds": min(remaining, budget.get("max_elapsed_seconds", remaining)),
                    },
                }
            try:
                started = await self._dispatch(
                    current,
                    fresh_reviews,
                    live_ci,
                    live_checks,
                    admitted,
                    slot,
                    now,
                    asked,
                    future=future,
                    template=template,
                    report_protocol=report_protocol,
                    review_report_contract=review_report_contract,
                    canonical_workspace=canonical_workspace,
                    fork_from_session=fork_from_session,
                    pinned_directions=pinned_directions,
                    pinned_context=pinned_context,
                    inputs=inputs,
                    actor=limits,
                )
            except RuleError as exc:
                if future is None:
                    raise
                self.workflows.fail(future[0], exc, now)
                return {"activation_id": None, "reason": str(exc)[:300]}
            except (CheckoutError, ValueError) as exc:
                started = {"activation_id": None, "reason": f"checkout failed: {exc}"[:300]}
            self.cases.note(self.config.id, pr.number, started["reason"])
            if asked is not None and future is None:
                self.cases.tell_requester(
                    asked,
                    "started" if started["activation_id"] else "failed",
                    f"Review of #{pr.number} at {pr.head_sha[:10]} started ({started['activation_id']}); you hear "
                    "its verdict."
                    if started["activation_id"]
                    else f"Review of #{pr.number} could not start: {started['reason']}. It is tried again.",
                    now,
                    ambient=True,
                )
            return started

        def note(said: str) -> None:
            self.cases.note(self.config.id, pr.number, said)
            if asked is not None:
                self.cases.tell_requester(
                    asked,
                    "waiting",
                    f"Review of #{pr.number} is queued: {said}.",
                    datetime.now(timezone.utc),
                    ambient=True,
                )

        return Request(
            job_id=self.config.id,
            key=f"pr:{pr.number}:{future[1]}" if future else f"pr:{pr.number}",
            request_class="review",
            role=self.config.role,
            reason=decision.reason,
            start=start,
            note=note,
            requested=asked is not None,
            revalidates_review=future is None,
        )

    def _storm_instructions(self, pr: PullRequest, *, bundle=None) -> str:
        """Use recorded branch ownership and the current director-authored workflow, never PR claims."""
        web = self.service.web_store
        candidates = [
            (job["id"], {row.branch for row in self.cases.q.dispatch_branches(watch_id=job["id"])})
            for job in web.jobs()
            if job["tracker"] == f"goal:{self.config.repo}"
        ]
        for ref, repo in ((pr.base_ref, pr.base_repo), (pr.head_ref, pr.head_repo)):
            if repo != self.config.repo or ref == self.config.trusted_ref:
                continue
            owners = []
            for job, branches in candidates:
                if ref not in branches:
                    continue
                try:
                    settings = commands.job_settings(web, job)
                except ValueError:
                    continue
                if settings.forgejo_url.rstrip("/") == self.config.forgejo_url.rstrip("/") and settings.goal:
                    owners.append((job, settings))
            if len(owners) == 1:
                job, settings = owners[0]
                return director_context(
                    bundle if bundle is not None else self.service.bound.bundle,
                    web.director_directives(job),
                    settings.subgoals,
                    storm=job,
                    goal=settings.goal,
                )
        return ""

    def _instruction_hints(self, trusted_sha: str) -> dict[str, Any]:
        skill = self.config.skill
        return {
            "skill": skill if skill and self.checkout.has_blob(trusted_sha, skill) else "",
            "instruction_files": [
                path for path in ("CLAUDE.md", ".claude/CLAUDE.md") if self.checkout.has_blob(trusted_sha, path)
            ],
        }

    def actor_context(
        self,
        pr: PullRequest,
        reviews: list[Review],
        ci_state: str,
        contexts: list[dict[str, str]],
        decision: Decision,
        asked: Any,
        fetched: Fetched,
        *,
        forge_access: bool,
    ) -> dict[str, Any]:
        config = self.config
        return {
            "repo": config.repo,
            "pr": pr.number,
            "title": pr.title,
            "author": pr.author,
            "head_ref": pr.head_ref,
            "head_sha": pr.head_sha,
            "base_ref": pr.base_ref,
            "base_sha": fetched.base_sha,
            "merge_base": fetched.merge_base,
            "trusted_ref": config.trusted_ref,
            "trusted_sha": fetched.trusted_sha,
            "labels": list(pr.labels),
            "ci_state": ci_state,
            "ci_contexts": contexts[:24],
            "last_reviewed_sha": decision.last_reviewed_sha,
            "authoritative_assignment": self._assignment(pr.number),
            **self._instruction_hints(fetched.trusted_sha),
            "forge_access": forge_access,
            "body": pr.body[:16000],
            "reviews": [
                {"user": review.user, "state": review.state, "commit_id": review.commit_id, "body": review.body[:3000]}
                for review in reviews[-8:]
            ],
            "requested_by": asked.requester if asked is not None else "",
            "request_note": asked.note[:6000] if asked is not None else "",
        }

    def _awaits_task_binding(self, pr: PullRequest) -> bool:
        # The generated case branch is a hold hint only. It must never establish PR
        # ownership or select an assignment: those are written by verified outcome collection.
        config = self.config
        if (pr.head_repo, pr.base_repo) != (config.repo, config.repo):
            return False
        web = self.service.web_store
        if web.q.pr_owner(repo=config.repo_key, pr_number=pr.number) is not None:
            return False  # Ownership and the assignment pointer are published atomically.
        project = (config.forgejo_url.rstrip("/"), config.repo)
        return any(
            web.job_repository(row.watch_id) == project
            for row in self.cases.q.running_dispatch_task_on_pull_head(head_ref=pr.head_ref, base_ref=pr.base_ref)
        )

    def _assignment(self, number: int) -> dict[str, Any] | None:
        return authoritative_assignment(self.service.web_store, self.cases, self.config.repo_key, number)

    async def _ci_failure_tails(self, context: dict[str, Any]) -> list[dict[str, Any]]:
        if not self.token:
            return []
        run_numbers = tuple(
            failed_action_runs(
                self.config.forgejo_url, self.config.repo, context["ci_contexts"], states=("failure", "error")
            )
        )
        if not run_numbers:
            return []
        head = context["head_sha"]
        key = (head, run_numbers)
        cached = self._log_tails.get(key)
        if cached and cached[0] > monotonic():
            return cached[1]
        try:
            tails = await asyncio.wait_for(
                asyncio.to_thread(self.forgejo.failed_job_log_tails, head, run_numbers), timeout=3
            )
        except (TimeoutError, ForgejoError, OSError):
            tails = []
        # A run can be retried at the same head, or its logs can become available later.
        self._log_tails.pop(key, None)
        self._log_tails[key] = (monotonic() + 60, tails)
        if len(self._log_tails) > 128:
            self._log_tails.pop(next(iter(self._log_tails)))
        return tails

    async def _review_snapshot(self, context: dict[str, Any]) -> dict[str, Any]:
        # Use the actor's pins: a resumed review flow may still be reviewing its original
        # merge base and trusted SHA even if the mutable refs have advanced since then.
        old, new = context["merge_base"], context["head_sha"]
        diff_stat = ""
        diff_patch = ""
        diff_patch_omitted = ""
        diff_check = {"status": "unavailable", "output": ""}
        for option in ("stat", "check", "patch"):
            try:
                result = self.checkout.review_diff(old, new, option)
            except (CheckoutError, UnicodeError):
                continue
            if option == "stat" and result.returncode == 0:
                diff_stat = excerpt(result.stdout, max_bytes=16 * 1024, max_lines=120)
            if option == "check" and result.returncode in (0, 2):
                diff_check = {
                    "status": "pass" if result.returncode == 0 else "fail",
                    "output": excerpt(result.stdout, max_bytes=8 * 1024, max_lines=40),
                }
            if option == "patch" and result.returncode == 0:
                raw_patch = result.stdout.rstrip()
                patch_lines = raw_patch.count("\n") + 1 if raw_patch else 0
                if raw_patch and patch_lines <= 300 and len(raw_patch.encode("utf-8")) <= 24 * 1024:
                    diff_patch = raw_patch
                elif raw_patch:
                    diff_patch_omitted = f"{patch_lines} lines"

        trusted_docs = []
        paths = dict.fromkeys([context["skill"], *context["instruction_files"]])
        for path in filter(None, paths):
            try:
                text = self.checkout.review_doc(context["trusted_sha"], path)
            except (CheckoutError, UnicodeError):
                continue
            trusted_docs.append({"path": path, "text": excerpt(text, max_bytes=24 * 1024)})
        previous = context.get("last_reviewed_sha")
        return {
            "diff_stat": diff_stat,
            "diff_patch": diff_patch,
            "diff_patch_omitted": diff_patch_omitted,
            "diff_check": diff_check,
            "incremental_diff": incremental_review_diff(self.checkout, previous, new) if previous else None,
            "trusted_docs": trusted_docs,
            "trusted_docs_in_system": False,
            "ci_failure_tails": await self._ci_failure_tails(context),
        }

    @staticmethod
    def _trusted_docs_system_prompt(context: dict[str, Any]) -> str | None:
        docs = context.get("trusted_docs") or []
        if not docs:
            return None
        trusted_sha = context.get("trusted_sha", "")
        skill = context.get("skill")
        parts = [f"Trusted repository instructions pinned at {trusted_sha} (not the reviewed worktree):"]
        for doc in docs:
            note = (
                " — follow this review skill as if invoked as `/pr-review <pr> --dry-run`, "
                "using the pre-computed snapshot for its mechanical preflight"
                if doc["path"] == skill
                else ""
            )
            parts.append(f"## {doc['path']}{note}\n\n{doc['text']}")
        parts.append(
            f"Read any linked instructions or truncated passages via `git show {trusted_sha}:<path from the repository root>`."
        )
        return "\n\n".join(parts)

    async def _dispatch(
        self,
        pr: PullRequest,
        reviews: list[Review],
        ci_state: str,
        contexts: list[dict[str, str]],
        decision: Decision,
        slot: int,
        now: datetime,
        asked: Any = None,
        *,
        future: tuple[str, str, str] | None = None,
        template: str | None = None,
        report_protocol: str = "",
        review_report_contract: str | None = None,
        canonical_workspace: bool = False,
        fork_from_session: SessionFork | None = None,
        pinned_directions: str = "",
        pinned_context: dict[str, Any] | None = None,
        inputs: dict[str, Any] | None = None,
        actor: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        config = self.config
        if self.cases.pull_held(config.repo_key, pr.number):
            return {"activation_id": None, "reason": "pull request held by a Firestorm activation"}
        fetched = fetch_pull(self.checkout, pr, config.trusted_ref)
        # A workflow future already has a pinned patch; only its head needs to be checked out.
        if fetched.head_sha != pr.head_sha:
            return {"activation_id": None, "reason": "head moved during the sweep"}
        if future is None and fetched.base_sha != pr.base_sha:
            return {"activation_id": None, "reason": "base moved during review grant"}
        attempt = self.cases.next_attempt(config.id, pr.number, pr.head_sha)
        activation_id = self.service.activation_id("cr", pr.number, pr.head_sha, attempt)
        context = pinned_context or self.actor_context(
            pr,
            reviews,
            ci_state,
            contexts,
            decision,
            asked,
            fetched,
            forge_access=config.agent_token and future is None,
        )
        if "instruction_files" not in context:  # A flow may have been pinned by an older dispatcher.
            context = {**context, **self._instruction_hints(context["trusted_sha"])}
        if "authoritative_assignment" not in context:
            context = {**context, "authoritative_assignment": self._assignment(pr.number)}
        if canonical_workspace and review_report_contract is None:  # Reportless prewalk.
            context = {**context, "rules": context["instruction_files"]}
        else:
            context = {**context, **await self._review_snapshot(context)}
        if self.repairs.pauses_review(replace(pr, base_sha=fetched.base_sha)):
            return {"activation_id": None, "reason": "review-repair circuit open"}
        # Older bound templates render trusted docs inline and cannot opt out of that copy.
        system_prompt = None
        if template is None and "trusted_docs_in_system" in self.service.bound.inputs.get(config.role, ()):
            system_prompt = self._trusted_docs_system_prompt(context)
        if system_prompt:
            context = {**context, "trusted_docs_in_system": True}
        prompt = unforked_prompt = None
        if template is not None:
            render_inputs = {**(inputs or {}), "prewalk_forked": fork_from_session is not None}
            prompt = render_actor(template, context, render_inputs, report_protocol)
            if fork_from_session is not None:
                unforked_prompt = render_actor(template, context, {**render_inputs, "prewalk_forked": False}, report_protocol)
        workspace = self.service.workspace(slot, pr.head_sha)
        worktree = PLUGINS.effects["checkout_slot"].run(
            HostAccess(
                frozenset({"prepare_checkout"}),
                lambda lease: lease == "slot" and workspace["slot"] == slot and workspace["commit"] == pr.head_sha,
                "host_workspace",
            ),
            self.checkout,
            slot,
            pr.head_sha,
        )
        reason = await self.service.launch(
            activation_id=activation_id,
            task_ref=f"pr:{pr.number}@{pr.head_sha}",
            root_id=self.service.web_store.envelopes.pull_root(config.repo_key, config.repo, pr),
            causes=(pull_cause(config.repo_key, pr.number),),
            tasking=(
                f"Acceptance review of #{pr.number}"
                if "original_assignment" in context
                else f"Review #{pr.number} ({future[1]}): {pr.title}"
                if future
                else f"Review #{pr.number}: {pr.title}"
            ),
            worktree=worktree,
            context=context,
            now=now,
            prompt_prefix=self._storm_instructions(pr) if future is None else pinned_directions,
            prompt_override=prompt,
            system_prompt=system_prompt,
            actor_override=actor,
            review_report_contract=review_report_contract,
            **({"canonical_workspace": True} if canonical_workspace else {}),
            **({
                "fork_from_session": fork_from_session,
                "unforked_prompt_override": unforked_prompt,
            } if fork_from_session is not None else {}),
            record=lambda actor, **packet: self.cases.start_case(
                activation_id=activation_id,
                watch_id=config.id,
                pr=pr.number,
                head_sha=pr.head_sha,
                base_ref=pr.base_ref,
                base_sha=fetched.base_sha,
                patch_base_sha=fetched.merge_base,
                attempt=attempt,
                slot=slot,
                now=now,
                future=future,
                actor=actor if future else {
                    **actor,
                    "publication_pins": {
                        "head_ref": pr.head_ref, "head_repo": pr.head_repo, "base_repo": pr.base_repo,
                    },
                    **refinement_pin(self.service.bound.target or {}, worktree, self.checkout.repo),
                },
                **packet,
            ),
            forge=(
                {"token": self.token, "host": config.forgejo_url, "repo": config.repo}
                if config.agent_token and future is None
                else None
            ),
        )
        if reason:
            return {"activation_id": None, "reason": reason}
        self._project_readiness(pr, now, "pending", contexts, detail=pr)
        return {"activation_id": activation_id, "reason": f"review started in slot {slot}"}

    # -- commit statuses ----------------------------------------------------

    def _projected(self, pr: PullRequest, context: str) -> Any:
        return self.cases.projected_status(self.config.id, self.config.repo_key, pr, context)

    def _project(
        self,
        pr: PullRequest,
        now: datetime,
        context: str,
        state: str,
        description: str,
        *,
        contexts: list[dict[str, str]] | None = None,
        evidence_url: str | None = None,
    ) -> bool:
        description = description[:STATUS_DESCRIPTION_LIMIT]
        target_url = evidence_url or pr.html_url or None
        prior = self._projected(pr, context)
        if prior and (prior.state, prior.description, prior.target_url) == (state, description, target_url):
            live = next((row for row in contexts or () if row["context"] == context), {})
            # A timed-out write may have reached Forgejo without updating our ack.
            # Only non-green updates can use the ack without a live observation.
            if (contexts is None and state != "success") or (
                live.get("status"), live.get("description"), live.get("target_url") or None
            ) == (state, description, target_url):
                return True
        try:
            self.forgejo.set_commit_status(
                pr.head_sha, context=context, state=state, description=description, target_url=target_url
            )
        except ForgejoError as exc:
            log.warning(
                "%s could not publish %s on #%s at %s: %s", self.config.id, context, pr.number, pr.head_sha, exc
            )
            return False
        self.cases.record_projected_status(
            self.config.id,
            self.config.repo_key,
            pr,
            context,
            state=state,
            description=description,
            target_url=target_url,
            now=now,
        )
        return True

    def _review_case_state(self, pr: PullRequest, run: Any) -> str | None:
        # Reconcile using the current snapshot, not a possibly stale projection. Native
        # reviews are independent evidence; no-verdict outcomes are durable locally.
        result = json.loads(run.result_json or "{}") if run else {}
        if (
            run
            and run.state in ("no_verdict", "posted")
            and result.get("verdict") == "no_verdict"
            and not result.get("acceptance")
        ):
            return "error"
        latest = self.cases.q.latest_review_case_at_head(watch_id=self.config.id, pr=pr.number, head_sha=pr.head_sha)
        if not run and latest and latest.state == "no_verdict" and pr.base_ref == latest.base_ref:
            return "error"
        if latest and latest.state == "running" and pr.base_ref == latest.base_ref:
            return "pending"
        return None

    def _observed_review_state(
        self,
        continuation: Continuation,
        reviews: list[Review],
        run: Any,
        *,
        stage: str,
    ) -> str | None:
        state = self._review_case_state(continuation.pr, run)
        if state != "error" and reviews:
            verdict = continuation.select_verdict(reviews, self.config.login, stage=stage)
            if verdict:
                return "success" if verdict.state == "APPROVED" else "failure"
        return state

    def _continuation(
        self,
        pr: PullRequest,
        now: datetime,
        origin: str,
        *,
        entity: str | None = None,
        publication: PublicationPolicy | None = None,
        acceptance_required: bool = False,
        offer_inputs: dict[str, Any] | None = None,
    ) -> Continuation:
        if publication is None:
            pin = self.service.bound.review.continuation
            target = getattr(self.service.bound, "target", None)
        else:
            pin, target = publication.continuation, publication.target
        return Continuation(
            self,
            pin or compatibility_continuation(),
            pr,
            now,
            origin,
            entity or f"pr:{pr.number}",
            acceptance_required,
            target=target,
            offer_inputs=offer_inputs,
        )

    def _project_readiness(
        self,
        pr: PullRequest,
        now: datetime,
        review: str,
        contexts: list[dict[str, str]] | None,
        *,
        handoff: str | None = None,
        reviews: list[Review] | None = None,
        continuation: Continuation | None = None,
        detail: PullRequest | None = None,
    ) -> Readiness:
        if self.config.dry_run or not pr.head_sha or pr.base_repo != self.config.repo:
            return Readiness()
        try:
            live = detail if detail is not None else self.forgejo.pull(pr.number)
        except ForgejoError:
            # The technical verdict can still be projected, but not green readiness.
            live = replace(pr, mergeable=None)
        if (live.head_sha, live.base_ref, live.base_repo) != (pr.head_sha, pr.base_ref, pr.base_repo):
            return Readiness()
        pr = live
        continuation = replace(continuation, pr=pr) if continuation else self._continuation(pr, now, "dispatch")
        if reviews is None:
            try:
                reviews = self.forgejo.reviews(pr.number)
            except ForgejoError:
                reviews = []
                review, handoff = "pending", None
        checks = tuple(continuation.checks(contexts))
        ci = checked_ci(contexts or [], ci_verdict(contexts or []), checks)
        acceptance = next((row["status"] for row in contexts or () if row["context"] == ACCEPTANCE_CONTEXT), None)
        required = continuation.acceptance_required or self.workflows.requires_acceptance()
        verdict = self.workflows.acceptance_verdict(pr) if required else None
        intent = continuation.decide("acceptance", required=required, verdict=verdict, projected=acceptance)
        acceptance_ack = True
        if required:
            acceptance, description = intent
            acceptance_ack = self._project(pr, now, ACCEPTANCE_CONTEXT, acceptance, description, contexts=contexts)
        review_description = handoff or REVIEW_DESCRIPTIONS[review]
        projection = continuation.project_review(
            reviews,
            pr.author,
            self.config.login,
            review,
            review_description,
            ci,
            acceptance,
            pr.state == "open" and not pr.merged and not pr.wip,
        )
        index = projection.get("index")
        link = reviews[index].html_url if index is not None else None
        review_ack = self._project(
            pr,
            now,
            REVIEW_CONTEXT,
            projection["review"],
            projection["description"],
            contexts=contexts,
            evidence_url=link,
        )
        intent = continuation.decide(
            "ready",
            projection=projection,
            mergeable=pr.mergeable,
            review_ack=review_ack,
            acceptance_ack=acceptance_ack,
            ci=ci,
        )
        state, reason = intent
        acknowledged = self._project(pr, now, READY_CONTEXT, state, reason, contexts=contexts, evidence_url=link)
        return Readiness(
            state=state if acknowledged else None,
            attempted=state,
            base_sha=pr.base_sha,
            checks=checks,
            ci=ci,
        )

    def _status_after_verdict(self, continuation: Continuation, verdict: str) -> Readiness:
        pr = continuation.pr
        if self.config.dry_run or not pr.head_sha:
            return Readiness()
        try:
            _, contexts = self.forgejo.ci(pr.head_sha)
        except ForgejoError as exc:
            log.warning("%s could not read CI for #%s at %s: %s", self.config.id, pr.number, pr.head_sha, exc)
            contexts = None  # Keep publishing the technical verdict; unobserved CI cannot authorize a merge.
        state = REVIEW_STATES[verdict]
        reviews = None
        if verdict == "approve":
            try:
                reviews = self.forgejo.reviews(pr.number)
            except ForgejoError:
                reviews = []  # A successful POST alone does not establish the selected live verdict.
            current, _ = self._current_reviews(pr, reviews)
            selected = continuation.select_verdict(current, self.config.login, stage="verdict")
            if selected is None or selected.stale is True:
                state = "pending"
            else:
                state = "success" if selected.state == "APPROVED" else "failure"
        return self._project_readiness(
            pr,
            continuation.now,
            state,
            contexts,
            reviews=reviews,
            continuation=continuation,
            # Publication already read this snapshot. Only green can require
            # another mergeability observation before a status publication.
            detail=pr if verdict != "approve" else None,
        )

    def _continue_landing(
        self,
        continuation: Continuation,
        readiness: Readiness,
        *,
        legacy_case: Any = None,
        handoff: str | None = None,
        recovering: bool = False,
        opened: list[PullRequest] | None = None,
    ) -> tuple[bool, str | None, ForgejoMergeRebaseConflict | None]:
        pr, now = continuation.pr, continuation.now
        landing = self.service.bound.review.landing if self.config.trigger_bound else None
        protected_base = pr.base_ref in ("trunk", self.config.trusted_ref)
        protected = protected_base and landing is not None
        if protected_base and self.config.trigger_bound and continuation.offer_inputs is not None:
            continuation.offer_inputs["landing_policy"] = landing.digest if landing else None
        route = continuation.decide(
            "route",
            protected=protected,
            integration=pr.base_ref in self.config.auto_merge_bases,
            ready=readiness.state,
            status_attempted=readiness.attempted,
            recovering=recovering,
        )
        receipt = MergeReceipt(MergeOutcome.WAIT)
        if (
            route == "protected"
            and protected
            and (
                continuation.origin != "verdict"
                or continuation.policy.definition["manifest_id"] == self.service.bound.manifest_id
            )
        ):
            receipt = self.landing.consider(
                pr,
                landing,
                now,
                handoff=handoff is not None or recovering,
                readiness=readiness,
                entity=continuation.entity,
                opened=opened,
            )
        elif route == "integration" and not protected and not recovering:
            receipt = self._maybe_auto_merge(
                pr, now, ready=readiness.state, legacy_case=legacy_case, handoff=handoff, continuation=continuation
            )
        elif route != "wait":
            receipt = MergeReceipt(MergeOutcome.REFUSED, reason="Landing route exceeds the bound authority")
        action = continuation.decide(
            "receipt",
            route=route,
            outcome=receipt.outcome,
            reason=receipt.reason,
            conflict_commit=receipt.conflict.commit_sha if receipt.conflict else None,
        )
        if action == "reconcile" and receipt.outcome == MergeOutcome.MERGED and receipt.pull:
            self._record_auto_merge(receipt.pull, now, method="squash" if protected else self.config.auto_merge_method)
            return True, None, None
        if (
            route == "integration"
            and continuation.origin == "sweep"
            and (action, receipt.outcome)
            in (("needs_update", MergeOutcome.NEEDS_UPDATE), ("merge_conflict", MergeOutcome.REBASE_CONFLICT))
        ):
            return False, action, receipt.conflict
        return False, None, None

    # -- merges and detached conversation ownership --------------------------

    def _merge_candidate(self, pr: PullRequest, now: datetime) -> bool:
        config = self.config
        return (
            not config.dry_run
            and pr.base_repo == config.repo
            and pr.author.casefold() != config.login.casefold()
            and pr.base_ref in config.auto_merge_bases
            and not human_gated_ref(pr.base_ref, config.trusted_ref)
            and pr.state == "open"
            and not pr.merged
            and pr.mergeable is True
            and not pr.wip
            and bool(pr.head_sha)
            and not self.cases.pull_held(config.repo_key, pr.number)
            and not hold(pr, now=now, policy=config.policy)[1]
            # Forgejo's automatic merge can also delete the repair's branch.
            and not self.service.web_store.q.active_repair_on_branch(repo=config.repo_key, branch=pr.head_ref)
        )

    def _maybe_auto_merge(
        self,
        pr: PullRequest,
        now: datetime,
        *,
        ready: str | None = None,
        legacy_case: Any = None,
        handoff: str | None = None,
        continuation: Continuation | None = None,
    ) -> MergeReceipt:
        config = self.config
        validate_auto_merge_bases(config.auto_merge_bases, config.trusted_ref)
        continuation = continuation or self._continuation(pr, now, "sweep")
        if ready != "success" or not self._merge_candidate(pr, now):
            return MergeReceipt(MergeOutcome.REFUSED, reason="Integration write lacks ready status or base authority")

        def pins(pull: PullRequest) -> tuple:
            return (
                pull.number,
                pull.author,
                pull.head_repo,
                pull.head_ref,
                pull.head_sha,
                pull.base_repo,
                pull.base_ref,
                pull.base_sha,
            )

        try:
            live = self.forgejo.pull(pr.number)
            exact = pins(pr) == pins(live)
            admitted = self._merge_candidate(live, now)
            legacy_matches = legacy_case is None or self.legacy_base_matches(live, legacy_case)
            fresh, approval = Readiness(), False
            protected = self._managed_scope()[1] if handoff else set()
            if exact and admitted and legacy_matches:
                reviews, _ = self._current_reviews(live, self.forgejo.reviews(live.number), for_merge=True)
                run = self.workflows.run(live)
                continuation = replace(continuation, pr=live)
                review = self._observed_review_state(continuation, reviews, run, stage="integration")
                if handoff and review is None and not run:
                    if self.auto_rebase.carried_approval(live, protected, now) == handoff:
                        review = "success"
                elif review == "success":
                    handoff = None  # A direct approval supersedes the handoff.
                _, contexts = self.forgejo.ci(live.head_sha)
                fresh = self._project_readiness(
                    live,
                    now,
                    review or "pending",
                    contexts,
                    handoff=handoff if review == "success" else None,
                    reviews=reviews,
                    continuation=continuation,
                    detail=live,
                )
                approval = review == "success"
            elif live.head_sha == pr.head_sha:
                self._project_readiness(pr, now, "pending", None, continuation=continuation, detail=live)
            intent = continuation.decide(
                "integration",
                exact=exact,
                admitted=admitted and legacy_matches,
                approval=approval,
                ci=fresh.ci,
                ready=fresh.state,
                observed_base=live.base_sha,
            )
            if intent == "wait":
                return MergeReceipt(MergeOutcome.WAIT)
            if not (exact and admitted and legacy_matches and approval and fresh.state == fresh.ci == "success"):
                return MergeReceipt(
                    MergeOutcome.REFUSED, reason="Integration approval, CI or readiness was not verified"
                )
            if handoff and self.auto_rebase.carried_approval(live, protected, now, landing=True) != handoff:
                self._project_readiness(pr, now, "pending", None, continuation=continuation)
                return MergeReceipt(MergeOutcome.REFUSED, reason="Approval handoff changed")
            final = self.forgejo.pull(pr.number)
            if pins(final) != pins(live) or not self._merge_candidate(final, now):
                self._project_readiness(pr, now, "pending", None, continuation=continuation, detail=final)
                return MergeReceipt(MergeOutcome.REFUSED, reason="Integration pull changed before write")
        except (CheckoutError, ForgejoError) as exc:
            log.warning("%s could not observe integration PR #%s: %s", config.id, pr.number, exc)
            return MergeReceipt(MergeOutcome.REFUSED, reason="Integration preflight could not observe live evidence")
        try:
            # Forgejo checks its own merge permission/protection; never force or queue.
            self.forgejo.merge(
                live.number,
                head_sha=live.head_sha,
                message="",
                style=config.auto_merge_method,
                delete_branch_after_merge=True,
            )
        except ForgejoMergeNeedsUpdate:
            return MergeReceipt(MergeOutcome.NEEDS_UPDATE)
        except ForgejoMergeRebaseConflict as exc:
            return MergeReceipt(MergeOutcome.REBASE_CONFLICT, conflict=exc)
        except ForgejoError as exc:
            log.warning("%s could not confirm integration merge for #%s: %s", config.id, pr.number, exc)
            return MergeReceipt(MergeOutcome.UNCONFIRMED, reason="Forgejo did not acknowledge the merge")
        return MergeReceipt(MergeOutcome.MERGED, pull=live)

    def _observe_owner_conflict(self, pr: PullRequest, now: datetime, owner: str) -> None:
        config, web = self.config, self.service.web_store
        if (
            config.dry_run
            or pr.wip
            or (pr.base_repo, pr.head_repo) != (config.repo, config.repo)
            or self.cases.pull_held(config.repo_key, pr.number)
            or hold(pr, now=now, policy=config.policy)[1]
            or not web.conversation_for_job(owner)
            or web.has_pr_status_wake(config.repo_key, pr, "merge_conflict")
        ):
            return
        try:
            live = self.forgejo.pull(pr.number)
        except ForgejoError:
            log.warning("%s could not verify conflict for owned PR #%s", config.id, pr.number)
            return
        if (
            live.number != pr.number
            or (live.head_repo, live.base_repo) != (pr.head_repo, pr.base_repo)
            or live.head_ref != pr.head_ref
            or revision(live) != revision(pr)
            or hold(live, now=now, policy=config.policy)[1]
        ):
            return
        if web.queue_pr_status_wake(
            config.repo_key,
            live,
            f"{config.repo} PR #{live.number} has a merge conflict at {live.head_sha[:12]} into {live.base_ref}.",
            owner_job_id=owner,
            watch_id=config.id,
            now=now,
            event_kind="merge_conflict",
        ):
            commands.wake_dispatcher(self.service.instance_root)

    def _observe_owner_ci(
        self,
        pr: PullRequest,
        now: datetime,
        contexts: list[dict[str, str]] | None,
    ) -> None:
        config, web = self.config, self.service.web_store
        if (
            config.dry_run
            or not pr.head_sha
            or pr.state != "open"
            or pr.merged
            or (pr.base_repo, pr.head_repo) != (config.repo, config.repo)
        ):
            return
        owner = web.q.pr_owner(repo=config.repo_key, pr_number=pr.number)
        if not owner:
            return
        conversation = web.conversation_for_job(owner.owner_job_id)
        if not conversation or conversation["state"] not in ("running", storms.PAUSED, "needs_owner"):
            return
        if web.has_pr_status_wake(config.repo_key, pr, "ci_failure"):
            return
        try:
            if contexts is None:
                _, contexts = self.forgejo.ci(pr.head_sha)
        except ForgejoError:
            log.warning("%s could not verify CI for owned PR #%s", config.id, pr.number)
            return

        facts = {
            "pr": pr.number,
            "head_sha": pr.head_sha,
            "checks": [{"id": i, "context": row["context"], "status": row["status"]} for i, row in enumerate(contexts)],
            "annotations": list(ANNOTATIONS),
        }
        bound = self.service.bound
        policy = bound.review.owner_ci_wake
        outcome = policy.evaluate(facts)
        intent = outcome["intent"]
        if intent is None:
            receipt = "policy_refused"
        elif intent["action"] == "skip":
            receipt = "not_requested"
        else:
            selected = [contexts[i] for i in intent["check_ids"]]
            receipt = self._queue_owner_ci(pr, now, owner.owner_job_id, selected)

        definition = json.dumps(policy.definition, sort_keys=True)
        observation = {
            "version": 2,
            "facts": facts,
            "outcome": outcome,
            "policy": policy.definition,
            "receipt": receipt,
        }
        target = getattr(bound, "target", None) or {}
        self.cases.record_decision(
            config.id,
            f"pr:{pr.number}",
            pr.head_sha,
            DecisionTrace(
                OWNER_CI_WAKE,
                digest(definition),
                definition,
                (OWNER_CI_WAKE,),
                "function",
                intent["action"] if intent else "refused",
                json.dumps(observation, allow_nan=False),
            ),
            now,
            phase=OWNER_CI_WAKE,
            decision_slot=OWNER_CI_WAKE,
            invoked_from=target.get("invoked_from"),
            target_scope=target_scope(target),
        )
        if receipt == "queued":
            commands.wake_dispatcher(self.service.instance_root)

    def _queue_owner_ci(
        self,
        pr: PullRequest,
        now: datetime,
        owner_job_id: str,
        selected: list[dict[str, str]],
    ) -> str:
        # A failure notice both asserts failure and consumes the once-per-head failure key.
        if not selected or any(row["status"] not in ("failure", "error") for row in selected):
            return "non_failing_selection"
        config, web = self.config, self.service.web_store
        try:
            # A delayed hook or an in-flight sweep must not wake someone for a replaced head.
            live = self.forgejo.pull(pr.number)
        except ForgejoError:
            log.warning("%s could not verify live head for owned PR #%s", config.id, pr.number)
            return "pull_unavailable"
        if (
            live.number != pr.number
            or live.state != "open"
            or live.merged
            or live.head_sha != pr.head_sha
            or (live.base_repo, live.head_repo) != (config.repo, config.repo)
        ):
            return "pull_changed"
        self.repairs.observe_owner(live)
        checks = ", ".join(
            f"{' '.join(row['context'].split())[:120] or '(unnamed check)'} ({row['status']})" for row in selected[:5]
        )
        if len(selected) > 5:
            checks += f", +{len(selected) - 5} more"
        runs = failed_action_runs(config.forgejo_url, config.repo, selected, states=("failure", "error"))
        if runs:
            checks += "; Forgejo Actions runs: " + ", ".join(f"#{run}" for run in runs[:5])
        summary = f"CI failed on {config.repo} PR #{pr.number} at {pr.head_sha[:12]}: {checks}."
        queued = web.queue_pr_status_wake(
            config.repo_key,
            live,
            summary,
            owner_job_id=owner_job_id,
            watch_id=config.id,
            now=now,
            event_kind="ci_failure",
        )
        return "queued" if queued else "not_queued"

    def _record_auto_merge(self, pr: PullRequest, now: datetime, *, method: str) -> None:
        config = self.config
        record_host_merge(self.service.web_store.topics, config, self.forgejo, pr, now, method=method)
        self.cases.record_review_merge(config.id, pr, now, method=method)
        self._host_merges[pr.number] = pr
        self.service.notify_review_merge(pr)
        self.repairs.observe_owner(replace(pr, state="closed", merged=True), now=now)

    def _apply_host_merges(self, opened: dict[int, PullRequest]) -> set[int]:
        """Overlay confirmed local landings only; don't use them to admit actors."""
        merged, self._host_merges = self._host_merges, {}
        changed = set(merged)
        branches = {(pr.base_repo, pr.base_ref) for pr in merged.values()}
        for number in merged:
            if (pr := opened.get(number)) and pr.head_sha == merged[number].head_sha:
                opened.pop(number)
        for repo, branch in branches:
            affected = [
                pr
                for pr in opened.values()
                if (repo, branch)
                in {
                    (pr.head_repo, pr.head_ref),
                    (pr.base_repo, pr.base_ref),
                }
            ]
            if not affected:
                continue
            try:
                tip = self.forgejo.branch_head(branch)
            except ForgejoError:
                continue  # The normal merge-triggered sweep will retry the full PR snapshot.
            if not tip:
                continue
            for pr in affected:
                head = tip if (repo, branch) == (pr.head_repo, pr.head_ref) else pr.head_sha
                base = tip if (repo, branch) == (pr.base_repo, pr.base_ref) else pr.base_sha
                if (head, base) != (pr.head_sha, pr.base_sha):
                    opened[pr.number] = replace(pr, head_sha=head, base_sha=base)
                    changed.add(pr.number)
        return changed

    def _observe_closed_pulls(
        self, opened: dict[int, PullRequest], now: datetime, *, hinted_pulls: frozenset[int],
    ) -> dict[int, PullRequest]:
        config = self.config
        watch_id, topics = config.id, self.service.web_store.topics
        previous = {row.pr for row in self.cases.q.observations(watch_id=watch_id)}
        pending = topics.pending_pr_merges(config.forgejo_url, config.repo)
        closed = {}
        owned = {row.pr_number for row in self.service.web_store.q.open_owned_prs(repo=config.repo_key)}
        circuits = {
            row.pr_number for row in self.service.web_store.q.open_pr_repair_circuit_numbers(repo=config.repo_key)
        }
        for number in sorted((previous | pending | owned | circuits | hinted_pulls) - opened.keys()):
            try:
                pr = self.forgejo.pull(number)
            except ForgejoError as exc:
                if exc.status != 404:
                    raise  # Keep the previous observation so the next sweep can retry.
                continue
            if pr.state != "open" or pr.merged:
                closed[number] = pr
            self.repairs.observe_owner(pr, now=now)
            if pr.merged:
                topics.pr_merged(config.forgejo_url, config.repo, pr, now, watch_id=watch_id)
                self.cases.record_review_merge(watch_id, pr, now)
            elif pr.state != "open" and not self.config.dry_run and self._projected(pr, READY_CONTEXT):
                self._project(pr, now, READY_CONTEXT, "pending", "Pull request is not open")
        return closed

    # -- what becomes of a verdict -------------------------------------------

    def acceptance_assignment(self, pr: PullRequest) -> dict[str, str] | None:
        if (pr.head_repo, pr.base_repo) != (self.config.repo, self.config.repo):
            return None
        return self.service.web_store.pr_original_assignment(self.config.repo_key, pr.number)

    def route_acceptance_decision(
        self, pr: PullRequest, owner_job_id: str, report: dict[str, Any], *, base_sha: str,
        prior_consultation_id: str | None = None,
    ) -> str | None:
        """Hand the ambiguity to the recorded owner, never to the repair policy."""
        if self.config.dry_run or not (assignment := self.acceptance_assignment(pr)):
            return None
        if assignment["owner_job_id"] != owner_job_id:
            return None
        return self.service.web_store.open_acceptance_consultation(
            self.config.repo_key, pr, owner_job_id, base_sha=base_sha,
            summary=report["summary"], decision_needed=report["decision_needed"],
            prior_consultation_id=prior_consultation_id,
        )

    def _current_reviews(
        self, pr: PullRequest, reviews: list[Review], *, for_merge: bool = False,
    ) -> tuple[list[Review], frozenset[str]]:
        """Keep reviews at this head on the same target; merging needs stronger evidence."""
        stale = {
            case.review_id: case.activation_id
            for case in self.cases.q.published_review_cases_at_head(
                watch_id=self.config.id, pr=pr.number, head_sha=pr.head_sha,
            )
            if pr.base_ref != case.base_ref or (for_merge and not self.legacy_base_matches(pr, case))
        }
        current = self.workflows.current_reviews(pr, reviews, for_merge=for_merge)
        return [
            review for review in current if review.user != self.config.login or review.id not in stale
        ], frozenset(stale.values())

    def direct_merge_approval(self, pr: PullRequest, approval: Review, reviews: list[Review]) -> bool:
        current, _ = self._current_reviews(pr, reviews, for_merge=True)
        # Protected landing has already selected the latest native verdict, independently of policy.
        return (
            approval in current
            and approval.state == "APPROVED"
            and not approval.dismissed
            and approval.commit_id == pr.head_sha
            and self._review_case_state(pr, self.workflows.run(pr)) != "error"
        )

    def legacy_base_matches(self, pr: PullRequest, case: Any) -> bool:
        return legacy_base_matches(pr, case, self.checkout, self.config.trusted_ref)

    @staticmethod
    def snapshot_change(pr: PullRequest | None, pinned: Any) -> str | None:
        # These are cancellation triggers, not PR event evidence classifiers.
        if pr is None:
            return "pr_no_longer_observed"
        if pr.state != "open" or pr.merged:
            return "pr_closed"
        if pr.base_ref != pinned.base_ref:
            return "base_retargeted"
        if pr.head_sha and pr.head_sha != pinned.head_sha:
            return "head_moved"
        return None

    def patch_changed(self, pr: PullRequest, case: Any) -> bool:
        return bool(
            pr.head_sha
            and self.snapshot_change(pr, case) is None
            and reviewed_patch_changed(
                pr, case.base_sha, case.patch_base_sha, self.checkout, self.config.trusted_ref,
            )
        )

    def _superseded(self, pr: PullRequest, case: Any, now: datetime) -> bool:
        return bool(
            self.snapshot_change(pr, case)
            or not pr.head_sha
            or pr.wip
            or hold(pr, now=now, policy=self.config.policy)[1]
        )

    async def retire_inactive(self, case: Any, now: datetime, reason: str) -> dict[str, Any]:
        return await self._preempt(case, now, reason=reason)

    async def _preempt(
        self,
        case: Any,
        now: datetime,
        asked: Any = None,
        *,
        reason: str,
        state: str = "stale",
        current: PullRequest | None = None,
    ) -> dict[str, Any]:
        """Fence the answer durably before interrupting the runner."""
        detail = f"superseded during review: {reason}" if state == "stale" else reason
        metadata = {"pr_detail": self.stale_detail(case, current)} if state == "stale" else {}
        outcome = await self.service.close(
            case.activation_id,
            state,
            now,
            detail=detail,
            cancellation_reason=reason if state == "stale" else None,
            **metadata,
        )
        if asked is not None:
            self.cases.tell_requester(
                asked,
                "stale",
                f"Review of #{case.pr} at {case.head_sha[:10]}: not posted: the pinned revision is no longer current.",
                now,
                ambient=True,
            )
        return outcome

    def _consult_on_repeat_finding(
        self,
        case: Any,
        pr: PullRequest,
        match: dict[str, Any],
        body: str,
        choose: Callable[[str, dict[str, Any]], Any],
    ) -> None:
        web, watch_id = self.service.web_store, self.config.id
        owner = self.repairs.observe_owner(pr)
        owner_session = next(iter(web.console_sessions(owner)), None) if owner else None
        recipients = [("owner", owner, owner_session["id"])] if owner_session else []
        if web.console_session(case.activation_id):
            recipients.append(("critic", watch_id, case.activation_id))
        for future in self.cases.q.workflow_futures(run_id=case.activation_id):
            if web.console_session(future.activation_id):
                recipients.append(("critic", watch_id, future.activation_id))
        recipients.append(("watch", watch_id, case.activation_id))
        index = choose("recipient", {"roles": [role for role, _, _ in recipients]})
        if type(index) is not int or not 0 <= index < len(recipients):
            raise RuleError("repeat consultation must select a verified recipient")
        _, job_id, session_id = recipients[index]
        web.consult_on_repeat_review_finding(
            repo=self.config.repo_key,
            pr=pr.number,
            job_id=job_id,
            session_id=session_id,
            match=match,
            withheld_body=body,
        )

    def recover_review_findings(self, pr: int, posted: Review, now: datetime) -> None:
        """Backfill the effect if the process stopped after Forgejo accepted the post."""
        repo = self.config.repo_key
        if self.cases.q.recorded_review_findings(repo=repo, pr_number=pr, review_id=posted.id):
            return
        findings = extract_findings(posted.body)
        if findings:
            client = self.finding_embeddings
            vectors = client.embed(findings) if client else None
            self.cases.record_review_findings(
                repo,
                pr,
                posted.commit_id,
                posted.id,
                findings,
                vectors,
                client.space if client else None,
                now,
            )

    def _publication_policy(self, case: Any) -> PublicationPolicy:
        actor = (self.cases.packet(case.activation_id) or {}).get("actor", {})
        if revision := actor.get("manifest_id"):
            return load_publication(self.service.instance_root, revision, self.config.id)
        return compatibility_policy()

    def _post(
        self,
        case: Any,
        review: dict[str, Any],
        now: datetime,
        *,
        policy: PublicationPolicy | None = None,
        publish: bool | None = None,
        sign: bool | None = None,
        manifest_id: str | None = None,
        dry_run: bool = False,
        require_exact_base: bool = False,
        pins: dict[str, Any] | None = None,
        consult: Callable[[PullRequest], str | None] | None = None,
        identity_matches: Callable[[PullRequest], bool] | None = None,
        structured_findings: bool = False,
    ) -> tuple[PullRequest, dict[str, Any], bool]:
        """Deliver one pinned report; a transport failure leaves it available for replay."""
        config = self.config
        policy = policy or self._publication_policy(case)
        entity = f"publication:{case.activation_id}"

        def journal(trace: DecisionTrace, phase: str) -> None:
            self.cases.record_decision(
                config.id,
                entity,
                policy.revision,
                trace,
                now,
                phase=phase,
                decision_slot=PUBLICATION,
                invoked_from=policy.target.get("invoked_from") or policy.target.get("name"),
                target_scope=target_scope(policy.target),
            )

        def choose(phase: str, facts: dict[str, Any]) -> Any:
            result, trace = policy.decide(phase, facts)
            journal(trace, phase)
            return result

        packet = self.cases.packet(case.activation_id)
        if pins is None:
            # Pre-pin critic packets only have the case's head and target branch to check.
            pins = (packet or {}).get("actor", {}).get("publication_pins", {})
        body, verdict = review["body"], review["verdict"]
        event = EVENTS.get(verdict)
        marker = f"<!-- firestorm-{'workflow' if manifest_id else 'critic'}:{case.activation_id} -->"
        prior_write = self.cases.q.latest_decision_trace(
            watch_id=config.id,
            chart=PUBLICATION,
            entity_key=entity,
            phase="write",
        )
        refused = prior_write is not None and prior_write.effect == "rejected"
        write_attempted = prior_write is not None and not refused
        # The journal timestamp survives restart and observation pruning. A refusal
        # is not an unresolved intent; a later real attempt starts its own clock.
        write_intent_age = None
        if prior_write and write_attempted:
            write_intent_age = max(0, int((now - datetime.fromisoformat(prior_write.observed_at)).total_seconds()))
        refusal = None
        if prior_write and refused and prior_write.observation_json:
            refusal = json.loads(prior_write.observation_json).get("write_refusal")
        # V2 workflows reconcile their own structured findings. Do not parse or
        # re-embed their Markdown for the standalone review repeat guard.
        client = None if structured_findings else self.finding_embeddings
        rejected = None if structured_findings else self.cases.review_finding_rejection(case.activation_id)
        findings, vectors = [], None
        findings_observed = False
        matches = []
        acceptance = (review.get("acceptance") or {}).get("acceptance_verdict")
        # Fetch again after similarity I/O, including on a replay. Dispatch's sweep snapshot
        # does not authorize publication (or recovery of its downstream effects).
        for _ in range(2):
            pr = self.forgejo.pull(case.pr)
            snapshot = self._publication_snapshot(case, pr, pins, require_exact_base)
            flow_identity_matches = None
            if identity_matches is not None and snapshot in ("exact", "equivalent"):
                flow_identity_matches = identity_matches(pr)
            if flow_identity_matches is False:
                # Older policy pins already understand stale snapshots. A custom policy
                # cannot authorize writing or recovering a superseded run either.
                snapshot = "stale"
            wip, human_hold = pr.wip, bool(hold(pr, now=now, policy=config.policy)[1])
            activation_hold = self.cases.pull_held(config.repo_key, pr.number)
            circuit = self.repairs.pauses_review(pr)
            dry = dry_run or config.dry_run
            writable = snapshot in ("exact", "equivalent") and not (
                wip or human_hold or activation_hold or circuit or dry
            )
            reviews, complete = [], False
            if event and publish is not False:
                try:
                    reviews, complete = self.forgejo.reviews(pr.number), True
                except ForgejoError:
                    pass  # Missing evidence is not an empty list of prior writes.
            receipts = {i: r for i, r in enumerate(reviews) if marker in r.body.splitlines()}
            candidates = {
                i: r
                for i, r in receipts.items()
                if r.id > 0 and (r.user, r.commit_id, r.state) == (config.login, case.head_sha, event)
            }
            facts = {
                "snapshot": snapshot,
                "flow_identity_matches": flow_identity_matches,
                "wip": wip,
                "human_hold": human_hold,
                "activation_hold": activation_hold,
                "circuit_open": circuit,
                "dry_run": dry,
                "acceptance": acceptance,
                "verdict": verdict,
                "publish": publish,
                "reviewer": config.login,
                "head": case.head_sha,
                "event": event,
                "reviews_complete": complete,
                "reviews": [
                    {
                        "index": i,
                        "id": r.id,
                        "reviewer": r.user,
                        "head": r.commit_id,
                        "event": r.state,
                        "dismissed": r.dismissed,
                        "stale": r.stale,
                        "marker": i in receipts,
                    }
                    for i, r in enumerate(reviews)
                ],
                "write_attempted": write_attempted,
                "write_intent_age_seconds": write_intent_age,
                "write_refusal": refusal,
                "repeat_rejection": rejected is not None,
                "embeddings_available": client is not None,
                "findings_observed": findings_observed,
                "threshold": client.threshold if matches else None,
                "shared_file_threshold": client.shared_file_threshold if matches else None,
                "matches": [
                    {
                        "index": i,
                        "score": m.similarity,
                        "shared_files": list(m.shared_files),
                        "prior_review": m.prior_review_id,
                        "prior_head": m.prior_head_sha,
                    }
                    for i, m in enumerate(matches)
                ],
            }
            plan, trace = policy.decide("plan", facts)
            if not isinstance(plan, dict) or not isinstance(action := plan.get("action"), str):
                raise RuleError("review publication must select a named effect")
            journal(trace, "plan")
            if action == "observe_findings" and not findings_observed and client:
                findings = extract_findings(body)
                vectors = client.embed(findings) if findings else None
                if vectors:
                    prior = self.cases.prior_review_findings(config.repo_key, pr.number, case.head_sha, client.space)
                    matches = list(client.compare(findings, vectors, prior))
                findings_observed = True
                continue
            break
        else:
            raise RuleError("review publication exceeded its observation budget")

        # Policy chooses the disposition. It cannot enlarge the host's write authority.
        if action in ("post", "recover", "consult_repeat", "consult_acceptance") and writable:
            # Evidence gathered after the first pull read cannot authorize a write on a moved target.
            if self.forgejo.pull(case.pr) != pr:
                raise ForgejoError("pull request changed during review publication preflight")
            if self.cases.pull_held(config.repo_key, pr.number) or self.repairs.pauses_review(pr):
                raise ForgejoError("pull request held during review publication preflight")
        posted = None
        outcome = {"detail": review["summary"]}
        if action == "wait":
            raise ForgejoError("review publication is waiting for complete snapshot or forge receipt evidence")
        state = plan.get("state")
        if action == "finish" and isinstance(state, str) and state in FINISH_STATES:
            outcome["state"] = state
            if state == "publication_unresolved":
                if not write_attempted:
                    raise RuleError("unresolved review publication requires an attempted write")
                outcome["detail"] = (
                    "Forgejo review write could not be confirmed. Check the pull request; Firestorm did not repost."
                )
            elif state == "withheld":
                outcome["detail"] = f"Review publication withheld by pinned policy. {review['summary']}"
            elif state == "stale":
                outcome.update(
                    detail=(
                        "pinned workflow identity changed before publication settlement"
                        if flow_identity_matches is False
                        else "pull request moved or was held before publication"
                    ),
                    pr_detail=self.stale_detail(case, pr),
                )
        elif action == "consult_acceptance" and writable and consult and acceptance == "needs_decision":
            outcome.update(state="needs_decision", consultation_id=consult(pr))
        elif action == "consult_repeat" and writable and event == "REQUEST_CHANGES":
            index = plan.get("match")
            if rejected is None and type(index) is int and 0 <= index < len(matches):
                rejected = self.cases.record_review_finding_rejection(
                    config.id, config.repo_key, case, matches[index], now
                )
            if rejected is None:
                raise RuleError("repeat consultation must reference observed or recorded evidence")
            self._consult_on_repeat_finding(case, pr, rejected, body, choose)
            outcome.update(state="duplicate_finding", detail="repeat blocking finding withheld for owner decision")
        elif action == "recover" and writable and type(plan.get("review")) is int and plan["review"] in candidates:
            posted = candidates[plan["review"]]
        elif (
            action == "post"
            and writable
            and event
            and publish is not False
            and complete
            and not write_attempted
            and not any(r.user == config.login for r in receipts.values())
        ):
            body = f"{body}\n\n{marker}"
            if sign if sign is not None else config.sign_reviews:
                launched = f" · bundle {manifest_id[:19]}" if manifest_id else ""
                if packet:
                    actor = packet["actor"]
                    source = actor.get("manifest_id")
                    revision = f"bundle {source[:19]}" if source else f"workflow r{packet['graph_revision']}"
                    launched = f" · {actor['provider']}/{actor['model']} · {revision}"
                body += f"\n\n<sub>firestorm {config.id} · {case.activation_id}{launched}</sub>"
            post = policy.bind_post(
                trace, self.forgejo, number=case.pr, event=event, commit_id=case.head_sha, body=body
            )
            journal(trace, "write")
            try:
                posted = post(
                    HostAccess(frozenset({"publish_review"}), lambda lease: lease == "review_head" and writable)
                )
            except ForgejoError as exc:
                # Forgejo authorization and rate-limit responses reject the request before a write.
                # A timeout, 5xx, or unrecognized response leaves the intent ambiguous.
                if exc.status in (401, 403, 429):
                    rejection = replace(trace, exit="receipt", action="rejected")
                    journal(rejection.with_evidence(write_refusal={"status": exc.status}), "write")
                raise
            if posted.id <= 0 or (posted.user, posted.commit_id, posted.state) != (config.login, case.head_sha, event):
                raise ForgejoError("forge did not confirm the review identity, event and head")
        else:
            raise RuleError(f"review publication effect {action!r} exceeds the observed authority")

        if posted:
            outcome.update(
                state="posted", review_id=posted.id, review_url=posted.html_url, published_at=posted.submitted_at
            )
        receipt_live = bool(
            posted
            and not posted.dismissed
            and posted.stale is not True
            and not any(
                r.user == posted.user
                and r.commit_id == posted.commit_id
                and r.state in EVENTS.values()
                and not r.dismissed
                and r.stale is not True
                and (r.submitted_at, r.id) > (posted.submitted_at, posted.id)
                for r in reviews
            )
        )
        if posted and not receipt_live:
            outcome["superseded_verdict"] = True
        settlement = {
            "outcome": outcome["state"],
            "verdict": verdict,
            "acceptance": acceptance,
            "writable": writable,
            "receipt_live": receipt_live,
            "review_id": posted.id if posted else None,
        }
        effects, trace = policy.decide("settle", settlement)
        fault = settlement_fault(settlement, effects)
        journal(trace.with_evidence(host_refused=bool(fault)), "settle")
        if fault:
            raise RuleError(fault)
        continuation = self._continuation(
            pr,
            now,
            "verdict",
            entity=entity,
            publication=policy,
            acceptance_required=require_exact_base,
        )
        readiness = Readiness()
        for effect in effects:
            if effect == "findings":
                if structured_findings:
                    continue  # The workflow already persisted the structured snapshot.
                if action == "post" and findings_observed:
                    self.cases.record_review_findings(
                        config.repo_key,
                        pr.number,
                        case.head_sha,
                        posted.id,
                        findings,
                        vectors,
                        client.space if vectors else None,
                        now,
                    )
                else:
                    self.recover_review_findings(pr.number, posted, now)
            elif effect == "status":
                entry = continuation.decide("entry", recovering=False, rebased=False)
                readiness = self._status_after_verdict(continuation, verdict) if entry == "project" else Readiness()
            elif effect == "repair":
                self.repairs.route(
                    pr,
                    review,
                    outcome,
                    base_sha=case.base_sha,
                    patch_base_sha=case.patch_base_sha,
                    require_exact_base=require_exact_base,
                )
        if "status" in effects:
            self._continue_landing(continuation, readiness, legacy_case=case if posted and not manifest_id else None)
        if structured_findings:
            # Only a current, authorized post or recovery can promote the staged
            # finding history. A held verdict is not a publication receipt.
            outcome["findings_live"] = writable and receipt_live
        if manifest_id and acceptance:
            outcome["acceptance_live"] = writable and (
                receipt_live or outcome["state"] in ("no_verdict", "needs_decision")
            )
        return pr, outcome, "answer" in effects or outcome["state"] in OWNER_ATTENTION_STATES

    def _publication_snapshot(
        self,
        case: Any,
        pr: PullRequest,
        pins: dict[str, Any],
        require_exact_base: bool,
    ) -> str:
        if pr.number != case.pr or pr.base_repo != self.config.repo or self.snapshot_change(pr, case):
            return "stale"
        if any(pins.get(field) not in (None, getattr(pr, field)) for field in ("head_ref", "head_repo", "base_repo")):
            return "stale"
        if not pr.head_sha or not pr.base_sha:
            return "unknown"
        if pr.base_sha == case.base_sha:
            return "exact"
        if require_exact_base:
            return "stale"
        matches = patch_endpoint_matches(pr, case.base_sha, case.patch_base_sha, self.checkout, self.config.trusted_ref)
        return {True: "equivalent", False: "stale", None: "unknown"}[matches]

    async def deliver(self, case: Any, review: dict[str, Any], now: datetime) -> dict[str, Any]:
        if future := self.cases.q.review_run_future(activation_id=case.activation_id):
            if self.workflows.expired(case.activation_id, now, received_at=review.get("created_at")):
                return await self.service.close(
                    case.activation_id, "expired", now, detail="flow actor deadline elapsed"
                )
            if self.workflows.is_prewalk(case.activation_id):
                return await self.abandoned(case, now, "prewalk cannot submit a review report")
            report = review["report"]
            if report is not None and report.get("lens", future.future_key) != future.future_key:
                return await self.service.close(
                    case.activation_id, "failed", now, detail="report named a different lens"
                )
            state = "reported" if report is not None else "failed"
            return await self.service.close(case.activation_id, state, now, detail=review["summary"])
        try:
            pr, outcome, answer = self._post(case, review, now)
        except ForgejoError as exc:
            # The report is durable, independent of whether another actor could be offered.
            return {"activation_id": case.activation_id, "state": "running", "detail": str(exc)[:300]}
        except RuleError as exc:
            return await self.service.close(case.activation_id, "failed", now, detail=str(exc)[:300])
        if answer:
            self._answer(case, review, outcome["state"], outcome.get("review_url"), now, pr=pr, detail=outcome["detail"])
        outcome.pop("published_at", None)
        return await self.service.close(
            case.activation_id, outcome.pop("state"), now, verdict=review["verdict"], **outcome
        )

    def _requester_assignment(self, requester: str, pr: PullRequest) -> tuple[bool, bool]:
        """Observe an active mender assignment and whether it owns the integration base."""
        web = self.service.web_store
        job = web.job(requester)
        if (
            job is None
            or job["state"] in (*storms.HELD, storms.DONE)
            or job["tracker"] != f"{TRACKER_BY_KIND[SUPERVISE]}:{self.config.repo}"
        ):
            return False, False
        try:
            config = commands.job_settings(web, requester, instance_root=self.service.instance_root)
        except ValueError:
            return False, False
        if (
            config.kind != SUPERVISE
            or not config.enabled
            or config.repo_key != self.config.repo_key
            or pr.head_repo != config.repo
            or pr.base_repo != config.repo
            or pr.author != config.login
            or not ATTACHMENT_POLICY.allows("managed_pull", config.minions)
            or not self.cases.q.assigned_dispatch_pull(watch_id=requester, pr=pr.number, base=pr.base_ref)
        ):
            return False, False
        return True, pr.base_ref != config.trusted_ref and any(
            row.branch == pr.base_ref for row in self.cases.q.dispatch_branches(watch_id=requester)
        )

    def _review_wake_owner(self, candidate: str | None) -> str | None:
        job = self.service.web_store.job(candidate) if candidate else None
        return candidate if job and job["tracker"] == f"{TRACKER_BY_KIND[SUPERVISE]}:{self.config.repo}" else None

    def _answer(
        self,
        case: Any,
        review: dict[str, Any],
        state: str,
        url: str | None,
        now: datetime,
        *,
        pr: PullRequest | None = None,
        detail: str | None = None,
        include_body: bool = False,
        policy: PublicationPolicy | None = None,
    ) -> None:
        """Tell the observed requester what happened, with the pinned notification disposition."""
        asked = next(
            (request for request in self.cases.open_review_requests(self.config.id) if request.pr == case.pr), None
        )
        # These settlements require owner action without a confirmed Forgejo review to
        # surface the handoff through ordinary PR following.
        owner = None
        if state in OWNER_ATTENTION_STATES and pr is not None and not self.config.dry_run:
            owner = self._review_wake_owner(self.repairs.observe_owner(pr))
        if asked is None and owner is None:
            return
        posted = {
            "posted": "posted",
            "held": "held, not posted",
            "stale": "not posted: the pull request moved",
            "failed": "not posted: the forge refused it",
            "publication_unresolved": "publication unconfirmed; check the pull request",
            "no_verdict": "no verdict",
            "needs_decision": "not posted: owner decision required",
            "withheld": "not posted by policy",
            "dry_run": "dry run, not posted",
            "duplicate_finding": "repeat blocking finding withheld for owner decision",
        }.get(state, state)
        text = (
            f"Review of #{case.pr} at {case.head_sha[:10]}: "
            f"{review['verdict']} ({posted}{', ' + url if url else ''}). "
            + (f"{detail} " if state == "publication_unresolved" and detail else "")
            + review["summary"]
            + ("\n\n" + review["body"][:6000] if include_body else "")
        )
        root = self.service.web_store.envelopes.cause(pull_cause(self.config.repo_key, case.pr))
        if owner and (asked is None or asked.requester != owner):
            with self.cases.db:
                self.cases.q.insert_dispatch_event(
                    watch_id=owner, at=now.isoformat(), text=text[:4000], ambient=0, plan_root_id=root
                )
        if asked is None:
            return
        assigned, integration = self._requester_assignment(asked.requester, pr) if pr else (False, False)
        try:
            policy = policy or self._publication_policy(case)
            reply, trace = policy.decide(
                "answer",
                {
                    "state": state,
                    "verdict": review["verdict"],
                    "assigned": assigned,
                    "integration": integration,
                },
            )
            if (
                not isinstance(reply, dict)
                or reply.get("mode") not in ("ambient", "wake", "skip")
                or type(reply.get("close")) is not bool
            ):
                raise RuleError("invalid review requester disposition")
        except RuleError as exc:
            log.warning("%s could not route review request for #%s: %s", self.config.id, case.pr, exc)
            if asked.requester == owner:
                self.cases.tell_requester(asked, "answered", text, now, close=True, ambient=False, root_id=root)
            return
        self.cases.record_decision(
            self.config.id,
            f"publication:{case.activation_id}",
            policy.revision,
            trace,
            now,
            phase="answer",
            decision_slot=PUBLICATION,
            invoked_from=policy.target.get("invoked_from") or policy.target.get("name"),
            target_scope=target_scope(policy.target),
        )
        wakes_owner = asked.requester == owner
        if reply["mode"] == "skip" and not wakes_owner:
            return
        self.cases.tell_requester(
            asked,
            "answered",
            text,
            now,
            close=reply["close"] or wakes_owner,
            ambient=reply["mode"] == "ambient" and not wakes_owner,
            root_id=root,
        )

    def free(self, activation_id: str) -> None:
        """Remove a stopped review's worktree, unless another review now works in its slot."""
        case = self.service.store.case(activation_id)
        if case is not None and not any(other.slot == case.slot for other in self.running()):
            self.checkout.remove_worktree(self.checkout.slot(case.slot))

    def release(self, now: datetime, choose: Callable[[dict[str, Any]], str | None]) -> list[dict[str, Any]]:
        """Fence provably stale verdicts before asking whether to attempt publication."""
        released = []
        for case in self.cases.held(self.config.id):
            # Circuit retirement records a held activation, not a held verdict.
            # A raced submission must not revive it, or publish a lens as a critic.
            review = self.result(case.activation_id)
            if review and (
                case.detail == CIRCUIT_PAUSE_DETAIL or self.cases.q.review_run_future(activation_id=case.activation_id)
            ):
                review = None
            pr = self._observed_pulls.get(case.pr)
            change = self.snapshot_change(pr, case) if pr is not None else None
            if pr is not None and not change and self.patch_changed(pr, case):
                change = "patch_changed"
            answer = False
            if change:
                answer = True
                outcome = {
                    "state": "stale",
                    "detail": f"superseded during review: {change}",
                    "pr_detail": self.stale_detail(case, pr),
                }
            else:
                action = choose(
                    {
                        "activation_id": case.activation_id,
                        "workflow_run_id": None,
                        "pr": case.pr,
                        "head_sha": case.head_sha,
                        "state": case.state,
                        "reported": review is not None,
                        "verdict": review["verdict"] if review else None,
                        "dry_run": self.config.dry_run,
                    }
                )
                if action != "release":
                    continue
                try:
                    if review:
                        pr, outcome, answer = self._post(case, review, now)
                    else:
                        outcome = {"state": "failed", "detail": "held verdict is no longer on record"}
                except ForgejoError:
                    continue
                except RuleError as exc:
                    outcome = {"state": "failed", "detail": str(exc)[:300]}
            outcome.pop("published_at", None)
            state = outcome.pop("state")
            if (state, outcome.get("detail")) == (case.state, case.detail):
                continue
            detail = self.pr_location(case.pr) | {"outcome": state} | (outcome.pop("pr_detail", None) or {})
            self.cases.release_held(case.activation_id, state, now=now, pr_detail=detail, **outcome)
            if review and answer and state != case.state:
                self._answer(case, review, state, outcome.get("review_url"), now, pr=pr, detail=outcome.get("detail"))
            if state != case.state:
                released.append({"activation_id": case.activation_id, "state": state, **outcome})
        return released
