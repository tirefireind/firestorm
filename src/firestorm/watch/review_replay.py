"""Ordered, pinned integration replay. Only the live adapter can execute effects."""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from types import SimpleNamespace
from typing import TYPE_CHECKING, Any

from starlark import StarlarkError

from firestorm import storms
from firestorm.bundles.binding import applied_chart, review_turn_slot, target_scope
from firestorm.bundles.repair import pinned_bundle
from firestorm.bundles.runtime import RuleError
from firestorm.plugins.attachment_policy import ATTACHMENT_POLICY
from firestorm.plugins.forgejo import ForgejoError, ForgejoMergeRebaseConflict, PullRequest, Review
from firestorm.plugins.git import CheckoutError, ReviewCheckout
from firestorm.statechart import StateChart
from firestorm.watch import commands
from firestorm.watch.config import LEDGER, MEND, SUPERVISE, TRACKER_BY_KIND, WatchConfig
from firestorm.watch.merge_rejection import verify_merge_conflict
from firestorm.watch.policy import Decision, scope
from firestorm.watch.pull_checkout import fetch_pull, pull_merges_cleanly
from firestorm.watch.rebase import (
    SHA,
    HostAutoRebase,
    ReplayPublicationDeferred,
    _pins,
    shares_open_branch,
    supervisor_rebase_allowed,
)
from firestorm.watch.review_repair import CONFLICT_SELECTING_CHART, conflict_approval
from firestorm.watch.review_turn import TurnSlot

if TYPE_CHECKING:
    from firestorm.store import Store
    from firestorm.watch.cases import WatchStore
    from firestorm.watch.review import Reviewing

SLOT = "auto_rebase"
PICKUP = "conflict_pickup"
CONFLICT_WITNESSES = {"observe_git", "verify_merge_conflict", "replay"}
READS = {"observe_restack", "observe_restack_queue", "observe_git", "observe_approval", "verify_merge_conflict"}
PHASE_EFFECTS = {
    "before_review": READS - {"verify_merge_conflict"} | {"replay", "route_conflict", "notify"},
    "needs_update": {"observe_restack", "observe_restack_queue", "observe_approval", "replay", "notify"},
    "merge_conflict": {"observe_restack", "verify_merge_conflict", "observe_approval", "route_conflict"},
    "review_handoff": {"observe_handoff"},
}


class MissingReplayEvidence(ValueError):
    """A candidate requested an effect without the next matching live receipt."""


def _path(
    chart: StateChart,
    facts: dict,
    perform: Callable[[dict], dict],
    steps: list[dict],
    *,
    pickup: bool = False,
) -> dict:
    """No effect can repeat. Publication and pickup cannot execute writes."""
    effects: dict[str, dict] = {}
    phase, publication = facts["phase"], facts["publication"]
    prior = facts["prior_attempt"]
    if (
        not publication
        and phase != "review_handoff"
        and prior
        and (not prior["finished"] or prior["outcome"] == "rebased")
    ):
        return {"action": "stop", "cause": "fenced"}
    try:
        while True:
            result = chart.decide({**facts, "effects": effects})
            action = result.get("action")
            if action == "continue":
                return {"action": "continue"}
            if (
                phase == "review_handoff"
                and action == "adopt_handoff"
                and effects.get("observe_handoff", {}).get("proof")
            ):
                return {"action": "adopt_handoff", "reason": result["reason"]}
            if pickup and action == "route_conflict" and action in PHASE_EFFECTS[phase]:
                # Terminal intent, not a route or a claim. The live host checks
                # exact approval, the route's authority, and the pickup lease.
                return {
                    "action": action,
                    "approval": result.get("approval"),
                    "valid": result.get("_exit") == "active" and result.get("dispatch") is False,
                }
            if (
                not isinstance(action, str)
                or action not in PHASE_EFFECTS[phase]
                or action in effects
                or result.get("_exit") != "active"
                or result.get("dispatch") is not False
            ):
                raise RuleError("invalid or repeated integration replay effect")
            request = {"action": action}
            if action == "replay":
                request["carry_approval"] = result.get("carry_approval") is True
                if publication:
                    return request
            if publication and action not in READS:
                raise RuleError(f"integration replay publication cannot perform {action!r}")
            if action == "route_conflict":
                request["approval"] = result.get("approval")
            if action == "notify":
                if pickup:
                    return {"action": "stop", "cause": "pickup_cannot_notify"}
                request["code"] = result.get("code")
            try:
                receipt = perform(request)
            except RuleError:
                receipt = {"outcome": "invalid"}
            steps.append(
                {"request": request, "receipt": receipt, "reason": result.get("reason"), "path": result["path"]}
            )
            if receipt.get("outcome") == "invalid":
                return {"action": "stop", "cause": "policy_refused"}
            if pickup and receipt.get("outcome") == "witness_unavailable":
                return {"action": "stop", "cause": "witness_unavailable"}
            effects[action] = {key: value for key, value in receipt.items() if key != "publication"}
            # These are host stops, not another chance for policy to act on a
            # replaced, unconfirmed, or handed-off snapshot.
            if action == "replay" and receipt["outcome"] in {
                "rebased",
                "push_unconfirmed",
                "snapshot_changed",
                "deferred",
                "already_claimed",
            }:
                return {"action": "stop", "cause": receipt["outcome"]}
            if action == "observe_approval" and receipt.get("read_failed"):
                return {"action": "stop", "cause": "read_failed"}
            if action == "route_conflict" and receipt["outcome"] == "queued":
                return {"action": "stop", "cause": "repair_queued"}
    except MissingReplayEvidence:
        raise
    except (RuleError, StarlarkError, ValueError):
        return {"action": "stop", "cause": "policy_refused"}


def shadow_replay(chart: StateChart, path: dict, *, require_complete: bool = False) -> dict:
    """Replay only ordered receipts reached by the candidate; never run an effect."""
    recorded = iter(path["steps"])

    def perform(request: dict) -> dict:
        step = next(recorded, None)
        if step is None or step["request"] != request:
            raise MissingReplayEvidence(f"no next recorded {request['action']} receipt")
        receipt = step["receipt"]
        if publication := receipt.get("publication"):
            if shadow_replay(chart, publication, require_complete=True) != publication["outcome"]:
                raise MissingReplayEvidence("candidate changed prepared replay reauthorization")
        return receipt

    after = _path(chart, path["initial"], perform, [], pickup=path.get("pickup", False))
    if (require_complete or after == path["outcome"]) and next(recorded, None) is not None:
        raise MissingReplayEvidence("candidate skipped recorded integration replay effects")
    return after


class ReplayObservations:
    """Read-side scope and restack observations shared by sweep and pickup."""

    @property
    def config(self) -> WatchConfig:
        return self.service.config

    def _managed_scope(self) -> tuple[set[str], set[str], list[WatchConfig]]:
        authors, branches, restacks = set(), set(), []
        managed = {f"{TRACKER_BY_KIND[kind]}:{self.config.repo}" for kind in (LEDGER, MEND, SUPERVISE)}
        web = self.service.web_store
        for job in web.jobs():
            if job["tracker"] not in managed:
                continue
            try:
                settings = commands.job_settings(web, job["id"], instance_root=self.service.instance_root)
            except ValueError:
                continue
            if settings.repo_key != self.config.repo_key or not settings.enabled:
                continue
            authors.add(settings.login)
            if settings.kind == SUPERVISE:
                branches.update(row.branch for row in self.cases.q.dispatch_branches(watch_id=job["id"]))
                if (
                    settings.rebase
                    and ATTACHMENT_POLICY.allows("managed_pull", settings.minions)
                    and job["state"] not in (*storms.HELD, storms.DONE)
                ):
                    restacks.append(settings)
        branches.discard(self.config.trusted_ref)
        return authors, branches, restacks

    def _awaiting_rebase(self, pr: PullRequest, restacks: list[WatchConfig], *, managed: bool) -> bool:
        if managed and not pr.mergeable and pull_merges_cleanly(self.checkout, pr, self.config.trusted_ref) is False:
            return True
        queued, tips = self._restack_facts(pr, restacks)
        return queued or self._probe_restack(pr, tips)

    def _restack_facts(self, pr: PullRequest, restacks: list[WatchConfig]) -> tuple[bool, set[str]]:
        if (
            pr.head_repo != self.config.repo
            or pr.base_repo != self.config.repo
            or not SHA.fullmatch(pr.head_sha)
            or not SHA.fullmatch(pr.base_sha)
        ):
            return False, set()
        tips = set()
        for storm in restacks:
            if storm.login != pr.author:
                continue
            key = dict(watch_id=storm.id, pr=pr.number, head_sha=pr.head_sha, base_sha=pr.base_sha)
            row = self.cases.q.rebase_at_head(**key)
            if row and (row.state == "running" or (row.state == "pending" and self.cases.q.rebase_requested(**key))):
                return True, set()
            if not storm.rebase.automatic or not self.cases.q.assigned_dispatch_pull(
                watch_id=storm.id, pr=pr.number, base=pr.base_ref
            ):
                continue
            tips.update(
                row.sha
                for row in self.cases.q.known_branch_tips(
                    repo_key=storm.repo_key, watch_id=storm.id, branch=pr.base_ref, pr=pr.number
                ).fetchall()
                if SHA.fullmatch(row.sha) and row.sha != pr.base_sha
            )
        return False, tips

    def _probe_restack(self, pr: PullRequest, tips: set[str], *, local_only: bool = False) -> bool:
        if not tips:
            return False
        key = (pr.head_sha, pr.base_ref, pr.base_sha, frozenset(tips))
        cached = self._restack_cache.get(pr.number)
        if cached and cached[0] == key:
            return cached[1]
        try:
            fetched = self.checkout.local_pull(pr.head_sha, pr.base_sha)
            if fetched is None:
                if local_only:
                    raise CheckoutError("restack evidence is not available locally at pickup")
                fetched = fetch_pull(self.checkout, pr, self.config.trusted_ref)
            if (fetched.head_sha, fetched.base_sha) != (pr.head_sha, pr.base_sha):
                return False
            fork = self.checkout.fork_point(fetched, tips)
            rewritten = fork != fetched.merge_base and self.checkout.merge_base(fork, fetched.base_sha) != fork
        except CheckoutError:
            if local_only:
                raise
            return False
        self._restack_cache[pr.number] = (key, rewritten)
        return rewritten

    def _restack_queues(self, pr: PullRequest, restacks: list[WatchConfig]) -> list[dict]:
        """Read pending rows and assignments for supervisors authorized on these refs."""
        queues = []
        for storm in restacks:
            if not storm.rebase.automatic or not supervisor_rebase_allowed(storm, pr):
                continue
            row = self.cases.q.rebase_at_head(watch_id=storm.id, pr=pr.number, head_sha=pr.head_sha, base_sha=pr.base_sha)
            queues.append({
                "state": row.state if row else None,
                "same_base": bool(row and row.base_ref == pr.base_ref),
                "legacy": bool(row and row.base_ref is None),
                "assigned": bool(self.cases.q.assigned_dispatch_pull(watch_id=storm.id, pr=pr.number, base=pr.base_ref)),
            })
        return queues

@dataclass
class ReplaySweep:
    watch: Reviewing
    pr: PullRequest
    pulls: list[PullRequest]
    protected: set[str]
    restacks: list[WatchConfig]
    owner: str | None
    now: datetime
    reviews: list[Review] | None = None
    ci_state: str = "none"
    checks: list[dict[str, Any]] | None = None
    stopped: bool = False
    repair_queued: bool = False
    handoff: str | None = None
    path: dict | None = None
    before_review_git_requested: bool = False
    git_probed: bool = False
    git_clean: bool | None = None

    def probe_git(self) -> bool | None:
        if not self.git_probed:
            self.git_clean = pull_merges_cleanly(self.watch.checkout, self.pr, self.watch.config.trusted_ref)
            self.git_probed = True
        return self.git_clean

    def probe_before_review_git(self) -> bool | None:
        self.before_review_git_requested = True
        return self.probe_git()

    def _facts(self, phase: str, *, prior: dict | None, publication: bool) -> dict:
        watch, pr = self.watch, self.pr
        return {
            "phase": phase,
            "publication": publication,
            "pr": pr.number,
            "head_sha": pr.head_sha,
            "base_sha": pr.base_sha,
            "head_ref": pr.head_ref,
            "base_ref": pr.base_ref,
            "labels": list(pr.labels),
            "authority_refusal": None
            if watch.auto_rebase.eligible(pr, self.protected, self.now)
            else "Host authority does not admit integration replay",
            "method": watch.config.auto_merge_method,
            "mergeable": pr.mergeable,
            "branch_users": sorted(other.number for other in self.pulls if shares_open_branch(pr, [other])),
            "owner": self.owner,
            "owner_can_repair": bool(self.owner and watch.service.web_store.is_pr_repair_owner(self.owner)),
            "prior_attempt": prior,
            "login": watch.config.login,
            "url": pr.html_url,
        }

    def run(self, phase: str, *, rejection: ForgejoMergeRebaseConflict | None = None) -> Decision | None:
        watch, pr = self.watch, self.pr
        bound = watch.service.bound
        chart = getattr(bound, "auto_rebase_chart", None)
        if chart is None:
            return None  # No host fallback or implicit application of today's policy.
        attempt = watch.cases.q.exact_auto_rebase_attempt(
            repo=watch.config.repo_key,
            pr=pr.number,
            head_sha=pr.head_sha,
            base_sha=pr.base_sha,
        )
        prior = (
            {"outcome": attempt.outcome, "detail": attempt.detail, "finished": bool(attempt.finished_at)}
            if attempt
            else None
        )
        self.path = self._run(chart, phase, prior, rejection)
        outcome = self.path["outcome"]
        # Record one receipt per invocation, not independent decisions on later facts.
        trace = chart.trace_attempt(self.path["initial"], disposition=outcome["action"]).with_evidence(
            integration_replay=self.path,
            outcome=outcome,
        )
        watch.cases.record_decision(
            watch.config.id,
            f"pr:{pr.number}",
            pr.head_sha,
            trace,
            self.now,
            phase=phase,
            decision_slot=SLOT,
            invoked_from=(bound.target or {}).get("invoked_from"),
            target_scope=target_scope(bound.target),
        )
        if outcome["action"] == "adopt_handoff":
            return Decision("director", outcome["reason"])
        if outcome["action"] != "stop":
            self.handoff = None
            return None
        self.repair_queued = outcome["cause"] == "repair_queued"
        self.stopped = True
        return Decision(
            "author",
            {
                "fenced": "Replay already claimed this snapshot; waiting for fresh observations",
                "already_claimed": "Replay already claimed this snapshot; waiting for fresh observations",
                "snapshot_changed": "Pull changed during replay; waiting for fresh observations",
                "rebased": "Host auto-rebased; waiting for Forgejo to report the new head",
                "push_unconfirmed": "Replay push was not confirmed; waiting for a fresh pull snapshot",
                "deferred": "Replay publication deferred; waiting for fresh observations",
                "repair_queued": "Approved pull request conflicts with its integration base; needs rebase",
                "policy_refused": "The host refused the integration replay policy result",
            }[outcome["cause"]],
        )

    def _run(
        self,
        chart: StateChart,
        phase: str,
        prior: dict | None,
        rejection: ForgejoMergeRebaseConflict | None,
        *,
        publication: bool = False,
        on_read_failure: Callable[[ForgejoError], None] | None = None,
    ) -> dict:
        watch, pr = self.watch, self.pr
        facts = self._facts(phase, prior=prior, publication=publication)
        steps: list[dict] = []
        effects: dict[str, dict] = {}

        def perform(request: dict) -> dict:
            action = request["action"]
            match action:
                case "observe_restack":
                    receipt = {"awaiting": watch._awaiting_rebase(pr, self.restacks, managed=False)}
                case "observe_restack_queue":
                    receipt = {"queues": watch._restack_queues(pr, self.restacks)}
                case "observe_git":
                    receipt = {"clean": self.probe_before_review_git()}
                case "observe_approval":
                    try:
                        receipt = self._observe_approval()
                    except ForgejoError as exc:
                        if on_read_failure is not None:
                            on_read_failure(exc)
                        receipt = {"outcome": "unavailable", "read_failed": publication}
                case "observe_handoff":
                    self.handoff = watch.auto_rebase.carried_approval(pr, self.protected, self.now)
                    receipt = {"proof": self.handoff}
                case "verify_merge_conflict":
                    receipt = {"verified": bool(rejection and verify_merge_conflict(watch, pr, rejection))}
                case "replay":
                    receipt = replay(request)
                case "route_conflict":
                    proof = effects.get("verify_merge_conflict", {}).get("verified") if rejection else got_conflict()
                    queued = (
                        proof
                        and request.get("approval") == selected_approval()
                        and self._route(
                            request.get("approval"),
                            rejection,
                            phase=phase,
                            prior=prior,
                            witnesses=[
                                {
                                    "request": step["request"],
                                    "receipt": {k: v for k, v in step["receipt"].items() if k != "publication"},
                                }
                                for step in steps if step["request"]["action"] in CONFLICT_WITNESSES
                            ],
                        )
                    )
                    receipt = {"outcome": "queued" if queued else "refused"}
                case "notify":
                    shared = facts["branch_users"]
                    expected = "stack_guard" if shared else "no_eligible_owner" if self.owner else "no_recorded_owner"
                    if (
                        not watch.auto_rebase.eligible(pr, self.protected, self.now)
                        or request["code"] != expected
                        or not (phase == "needs_update" and shared or got_conflict() and selected_approval())
                    ):
                        raise RuleError("blocker does not match observed branch or owner evidence")
                    watch._record_rebase_blocker(pr, shared=shared, owner=self.owner, now=self.now)
                    receipt = {"outcome": "recorded"}
                case _:
                    raise AssertionError(action)
            effects[action] = receipt
            return receipt

        def got_conflict() -> bool:
            return (
                (prior or {}).get("outcome") == "conflict"
                or effects.get("replay", {}).get("outcome") == "conflict"
                or (pr.mergeable is False and effects.get("observe_git", {}).get("clean") is False)
            )

        def selected_approval() -> str | None:
            if (
                effects.get("observe_approval", {}).get("outcome") != "observed"
                or self.reviews is None
                or self.checks is None
            ):
                return None
            return conflict_approval(pr, watch.config.login, self.reviews, self.checks)

        def replay(request: dict) -> dict:
            if facts["branch_users"] or watch._awaiting_rebase(pr, self.restacks, managed=False):
                return {"outcome": "refused", "detail": "shared head or managed restack"}
            selected = effects.get("observe_approval")
            if selected is None or selected["outcome"] != "observed":
                raise RuleError("integration replay requires CI and review evidence at the selecting head")
            receipt = {}

            def reauthorize(live: PullRequest, opened: list[PullRequest]) -> Callable[[], None]:
                _, protected, restacks = watch._managed_scope()
                owner = watch.service.web_store.q.pr_owner(repo=watch.config.repo_key, pr_number=live.number)
                fresh = ReplaySweep(
                    watch, live, opened, protected, restacks, owner.owner_job_id if owner else None, self.now
                )
                failed_reads: list[ForgejoError] = []
                path = fresh._run(chart, phase, prior, rejection, publication=True, on_read_failure=failed_reads.append)
                receipt["publication"] = path
                if failed_reads:
                    raise failed_reads[0]  # Host alone classifies retryable read failures.
                if path["outcome"] != request:
                    raise ReplayPublicationDeferred("the pinned replay policy declined publication")
                if watch._awaiting_rebase(live, restacks, managed=False):
                    raise ReplayPublicationDeferred("the pinned replay policy declined publication")
                observed = next(
                    (step["receipt"] for step in path["steps"] if step["request"]["action"] == "observe_approval"), None
                )
                if selected != observed or (observed is not None and observed["outcome"] != "observed"):
                    raise ReplayPublicationDeferred("CI or review evidence changed or became unavailable during replay")

                def verify_evidence() -> None:
                    if fresh._observe_approval() != observed:
                        raise ReplayPublicationDeferred(
                            "CI or review evidence changed or became unavailable during replay"
                        )

                return verify_evidence

            result = watch.auto_rebase.replay(
                pr,
                self.protected,
                self.now,
                carry_approval=request["carry_approval"],
                reauthorize=reauthorize,
            )
            return {**receipt, "outcome": result.outcome, "detail": result.detail, "head_sha": result.head_sha}

        outcome = _path(chart, facts, perform, steps)
        return {"initial": facts, "steps": steps, "outcome": outcome}

    def _observe_approval(self) -> dict:
        forge, pr = self.watch.forgejo, self.pr
        reviews = forge.reviews(pr.number)
        ci_state, checks = forge.ci(pr.head_sha)
        self.reviews, self.ci_state, self.checks = reviews, ci_state, checks
        return approval_evidence(reviews, ci_state, checks)

    def _route(
        self, approval: str | None, rejection: ForgejoMergeRebaseConflict | None, *,
        phase: str, prior: dict | None, witnesses: list[dict],
    ) -> bool:
        watch, pr, now = self.watch, self.pr, self.now
        config, forge, web = watch.config, watch.forgejo, watch.service.web_store
        bound = watch.service.bound
        target = bound.target or {}
        decisions = target.get("decisions", {})
        if not (bound.manifest_id and decisions.get(SLOT)):
            return False  # Never queue consent that dispatch cannot reconstruct.
        pair = getattr(bound, "review_turns", None)
        scope_reference = (
            pair.reference(pair.scope_slot) if pair is not None
            else decisions.get(review_turn_slot("scope", bound.turn_chart, bound.turn_baseline_chart))
        )
        compat_reference = pair.reference(TurnSlot.COMPAT) if pair is not None else decisions.get("turn_compat")
        selection = {
            "kind": CONFLICT_SELECTING_CHART,
            "revision": bound.manifest_id,
            "reference": decisions[SLOT],
            "scope_reference": scope_reference,
            "compat_reference": compat_reference,
            "phase": phase,
            "prior_attempt": prior,
            "invoked_from": target.get("invoked_from"),
            "target_scope": target_scope(target),
            "witnesses": witnesses,
        }
        if not self.owner or approval not in ("review", "status") or not web.is_pr_repair_owner(self.owner):
            return False
        try:
            live = forge.pull(pr.number)
            _, protected, restacks = watch._managed_scope()
            if (
                _pins(live) != _pins(pr)
                or watch._review_scope(live, now, phase="replay_route_scope") is not None
                or not watch.auto_rebase.eligible(live, protected, now)
                or (rejection is not None and watch.repairs.circuit_open(live))
                or watch._awaiting_rebase(live, restacks, managed=False)
                or shares_open_branch(live, forge.open_pulls())
                or (rejection is not None and watch.auto_rebase._active_repair(live.head_ref))
            ):
                return False
            reviews = forge.reviews(live.number)
            _, checks = forge.ci(live.head_sha)
            if (
                conflict_approval(live, config.login, reviews, checks) != approval
                or forge.branch_head(live.base_ref) != live.base_sha
                or forge.unprotected_branch_head(live.head_ref) != live.head_sha
                or forge.pull(pr.number) != live
                or not watch.auto_rebase.eligible(live, protected, now)
                or watch.repairs.observe_owner(live) != self.owner
            ):
                return False
        except ForgejoError:
            return False
        if rejection is not None:
            with watch.cases.db:
                if not watch.cases.q.record_merge_replay_conflict(
                    repo=config.repo_key,
                    watch_id=config.id,
                    pr=live.number,
                    head_sha=live.head_sha,
                    base_sha=live.base_sha,
                    at=now.isoformat(),
                    detail=f"Git confirmed the Forgejo merge rebase conflict at {rejection.commit_sha}",
                ):
                    return False
        return watch.repairs.route_conflict(live, self.owner, approval, selection)


def conflict_pickup_refusal(
    instance: Path, web: Store, cases: WatchStore, config: WatchConfig, pr: PullRequest, pulls: list[PullRequest],
    owner: str, approval: str | None, observed: dict, selection: dict, now: datetime, *, delivery_id: str,
) -> str | None:
    """Re-run the selecting chart with fresh observations and no write adapters."""
    bundle = pinned_bundle(instance, selection["revision"])
    chart = applied_chart(bundle, selection["reference"])
    turn = applied_chart(bundle, ref) if (ref := selection["scope_reference"]) else None
    compat = applied_chart(bundle, ref) if (ref := selection["compat_reference"]) else None
    adapter = ReplayObservations()
    adapter.service = SimpleNamespace(config=config, web_store=web, instance_root=instance)
    adapter.cases = cases
    adapter.checkout = ReviewCheckout(instance / "watch" / config.id, config.clone_url, timeout=3)
    adapter._restack_cache = {}
    adapter.auto_rebase = HostAutoRebase(adapter)
    _, protected, restacks = adapter._managed_scope()
    sweep = ReplaySweep(adapter, pr, pulls, protected, restacks, owner, now)
    facts = sweep._facts(selection["phase"], prior=selection["prior_attempt"], publication=False)
    # Scope is the pinned intake gate. The repair circuit is checked separately
    # under the claim lock, which also reconciles an unclaimed lease.
    if scope(
        pr, now=now, policy=config.policy, chart=turn, compat=compat, intake={"circuit_paused": False},
        active_hold=cases.pull_held(config.repo_key, pr.number),
    ) is not None:
        facts["authority_refusal"] = "The pull is outside the selecting review scope"

    def perform(request: dict) -> dict:
        match request["action"]:
            case "observe_approval":
                return observed
            case "observe_restack":
                try:
                    queued, tips = adapter._restack_facts(pr, restacks)
                    return {"awaiting": queued or adapter._probe_restack(pr, tips, local_only=True)}
                except CheckoutError:
                    return {"outcome": "witness_unavailable"}
            case "observe_restack_queue":
                return {"queues": adapter._restack_queues(pr, restacks)}
            case action if action in CONFLICT_WITNESSES:
                # Same PR/head/base as the selecting turn. In particular, a
                # request to replay consumes its recorded result, never a push.
                return next(
                    (step["receipt"] for step in selection["witnesses"] if step["request"] == request),
                    {"outcome": "witness_unavailable"},
                )
            case _:
                raise RuleError("effect is not available at owner pickup")

    steps: list[dict] = []
    outcome = _path(chart, facts, perform, steps, pickup=True)
    refusal = "conflict_not_reauthorized"
    if approval is None:
        refusal = "conflict_approval_changed"
    elif (
        outcome == {"action": "route_conflict", "approval": approval, "valid": True}
        and facts["authority_refusal"] is None
        and not facts["branch_users"]
        and facts["owner_can_repair"]
        and any(step["request"]["action"] == "observe_approval" for step in steps)
        # The host also checks restack when a custom chart skips that read.
        and perform({"action": "observe_restack"}) == {"awaiting": False}
    ):
        refusal = None
    trace = chart.trace_attempt(facts, disposition=refusal or "reauthorized").with_evidence(
        integration_replay={"initial": facts, "steps": steps, "outcome": outcome, "pickup": True},
        outcome=outcome,
        policy={"manifest_id": selection["revision"], "ref": selection["reference"]},
        delivery_id=delivery_id,
        required_approval=approval,
        host_disposition=refusal or "reauthorized",
    )
    declared = selection["target_scope"]
    cases.record_decision(
        config.id, f"pr:{pr.number}", pr.head_sha, trace, now, phase=PICKUP, decision_slot=SLOT,
        invoked_from=selection["invoked_from"], target_scope=tuple(declared) if declared is not None else None,
    )
    return refusal


def approval_evidence(reviews: list[Review], ci_state: str, checks: list[dict[str, Any]]) -> dict:
    return {
        "outcome": "observed",
        "ci": ci_state,
        "reviews": [
            {
                "id": r.id,
                "user": r.user,
                "state": r.state,
                "commit_id": r.commit_id,
                "dismissed": r.dismissed,
                "stale": r.stale,
            }
            for r in sorted(reviews, key=lambda r: (r.submitted_at, r.id))
        ],
        "checks": [
            {
                "id": c.get("id"),
                "context": c["context"],
                "status": c["status"],
                "target_url": c.get("target_url"),
                "handoff_projection": (c.get("description") or "").startswith("Approval #"),
            }
            for c in sorted(checks, key=lambda c: c["context"])
        ],
    }
