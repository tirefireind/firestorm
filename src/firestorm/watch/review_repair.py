"""Host effects for classical review routing; eligibility and prompts are Starlark policy."""

from __future__ import annotations

import asyncio
import json
import logging
import os
from collections.abc import Callable, Mapping
from datetime import UTC, datetime
from pathlib import Path
from types import SimpleNamespace
from typing import Any

from firestorm._queries import PendingPrRepairMessagesRow
from starlark import StarlarkError

from firestorm import storms
from firestorm.bundles.binding import target_scope
from firestorm.bundles.manifest import Bundle
from firestorm.bundles.repair import (
    DEFAULT_ARBITRATOR,
    DEFAULT_STEP,
    DEFAULT_VERDICT,
    LEGACY_VERDICT_REVISION,
    RepairPolicy,
    bind_step,
    installed_policy,
    offer_identity,
    pin_fallback,
    pinned_bundle,
    step,
)
from firestorm.bundles.runtime import FlowError, FlowHost, record
from firestorm.pr_events import location, revision
from firestorm.runtime.runner_client import RunnerClient, RunnerRejected, RunnerSuspended
from firestorm.runtime.suspension import suspension_clock
from firestorm.store import CONFLICT_REBASE_PREFIX, Store
from firestorm.watch import commands
from firestorm.watch.cases import WatchStore
from firestorm.watch.checkout import CheckoutError
from firestorm.watch.config import WatchConfig, resolve_credential
from firestorm.watch.forgejo import Forgejo, ForgejoError, PullRequest, Review
from firestorm.watch.policy import hold, verdicts_at_head
from firestorm.watch.rebase import shares_open_branch
from firestorm.watch.review_snapshot import base_advance_matches

log = logging.getLogger(__name__)

REVIEW_CONTEXT = "firestorm/review"
CONFLICT_SELECTING_CHART = "auto_rebase_v1"


def decide_repair(facts: dict[str, Any], policy: Any = None) -> dict[str, Any]:
    """Evaluate the effect and fence it to the exact owner, PR and head in the input."""
    args = record(**facts)
    result = policy(args) if policy else installed_policy()[0].call(DEFAULT_VERDICT, args)
    if not isinstance(result, dict):
        raise FlowError("on_verdict must return a repair decision map")
    action = result.get("action")
    if action == "ignore" and result.keys() == {"action"}:
        return result
    if not facts["owner_job_id"] or result.get("job_id") != facts["owner_job_id"] or result.get("pr") != facts["pr"]:
        raise FlowError("on_verdict may only act on the reviewed PR and its recorded owner")
    if action == "enqueue_repair":
        prompt = result.get("prompt")
        if (
            result.keys() == {"action", "job_id", "pr", "branch", "prompt"}
            and result["branch"] == facts["head_ref"]
            and isinstance(prompt, str) and prompt.strip() and len(prompt) <= 32768
        ):
            return result
    if action == "escalate_consultation":
        reason = result.get("reason")
        if (
            result.keys() == {"action", "job_id", "pr", "reason"}
            and isinstance(reason, str) and reason.strip() and len(reason) <= 4000
        ):
            return result
    raise FlowError("on_verdict returned an invalid repair effect")


def recorded_rebase_conflict(cases: WatchStore, repo: str, pr: PullRequest) -> bool:
    return bool(cases.q.auto_rebase_conflict(repo=repo, pr=pr.number, head_sha=pr.head_sha, base_sha=pr.base_sha))


def has_rebase_conflict(cases: WatchStore, repo: str, pr: PullRequest) -> bool:
    # Reconciliation also sees prompts queued by older dispatchers. New routes
    # require Git evidence in the sweep, not just a negative forge verdict.
    return pr.mergeable is False or recorded_rebase_conflict(cases, repo, pr)


def conflict_approval(
    pr: PullRequest, login: str, reviews: list[Review], contexts: list[dict[str, str]],
) -> str | None:
    """Find approval for this PR and head, not for another PR sharing the commit."""
    verdict = verdicts_at_head(reviews, pr.head_sha, frozenset()).get(login)
    if verdict:
        return "review" if verdict.state == "APPROVED" and verdict.stale is not True else None
    # A projection can outlive a dismissal. Never use it to override native evidence.
    if any(
        entry.user == login and entry.commit_id == pr.head_sha and entry.dismissed
        and entry.state in ("APPROVED", "REQUEST_CHANGES")
        for entry in reviews
    ):
        return None
    if pr.html_url and any(
        row["context"] == REVIEW_CONTEXT and row["status"] == "success" and row.get("target_url") == pr.html_url
        and not (row.get("description") or "").startswith("Approval #")
        for row in contexts
    ):
        return "status"
    return None


def _approval_matches_route(route: Any, approval: str | None) -> bool:
    # If a native approval authorized the route, a cached green status is not
    # an acceptable substitute when that review has disappeared by pickup.
    return approval == "review" or (approval == "status" and json.loads(route.facts).get("approval_source") == "status")


def _policy_ref(route: Any, policy_pin: str | None) -> tuple[str, dict[str, str] | None]:
    if policy_pin is not None:
        pin = json.loads(policy_pin)
        return pin["revision"], pin["reference"]
    facts = json.loads(route.facts)
    return facts.get("repair_revision", route.policy_revision), facts.get("repair_step")


def _pinned_policy(instance_root: Path, pin: tuple[str, dict[str, str] | None]) -> RepairPolicy:
    """Use the recorded policy, not the watch or dispatcher that picks up the row."""
    revision, reference = pin
    if reference is None:
        revision, reference = pin_fallback(instance_root), DEFAULT_STEP
    return RepairPolicy(revision, reference, bind_step(pinned_bundle(instance_root, revision), reference))


class ReviewRepairDelivery:
    """Dispatch's pickup loop for repair prompts, including rows left by older releases."""

    def __init__(
        self,
        web: Store,
        cases: WatchStore,
        instance_root: Path,
        *,
        environ: Mapping[str, str] | None = None,
        forge: Callable[[WatchConfig, str], Forgejo] | None = None,
        messenger: Callable[[str], RunnerClient] | None = None,
    ) -> None:
        self.web, self.cases, self.instance_root = web, cases, instance_root
        self.environ = os.environ if environ is None else environ
        self.forge = forge or (lambda config, token: Forgejo(config.forgejo_url, config.repo, token, timeout=3))
        self.messenger = messenger or (
            lambda sid: RunnerClient(
                instance_root / "activations" / sid / "control.sock",
                instance_root / "activations" / sid / "events.sock",
                instance_root / "driver" / sid / "driver.sock",
            )
        )

    async def run_once(self, *, now: datetime | None = None) -> None:
        for item in self.web.q.pending_pr_repair_messages().fetchall():
            await self._deliver(item, now)

    async def _deliver(self, item: PendingPrRepairMessagesRow, now: datetime | None) -> None:
        policy = None

        def refuse(outcome: str) -> None:
            self.web.record_repair_observation(item.message_key, outcome, policy=policy)

        try:
            route = self.web.q.repair_decision(repo=item.repo, publication=item.publication)
            if route is None:
                refuse("publication_missing")
                return
            policy = _pinned_policy(self.instance_root, _policy_ref(route, item.policy_pin))
            config = commands.pr_repair_publisher_settings(
                self.web, item.watch_id, item.repo, instance_root=self.instance_root,
                requires_standing_target=item.requires_standing_target,
            )
        except (OSError, ValueError, KeyError):
            refuse("publisher_or_policy_unavailable")
            log.warning("Cannot read publisher settings for PR repair %s#%s (%s)", item.repo, item.pr_number, item.watch_id)
            return
        effect = step(policy, "publisher", enabled=config is not None)
        if effect == "defer":
            self.web.defer_undelivered_pr_repair(item.message_key)
        if config is None or effect != "inspect":
            refuse("publisher_blocked")
            return

        session_id = item.session_id
        runner_root = self.instance_root / "activations" / session_id
        if suspension_clock(runner_root)[0]:
            refuse("runner_suspended")
            return
        client = self.messenger(session_id)
        try:
            await asyncio.wait_for(client.snapshot(), timeout=3)
        except (OSError, RuntimeError):
            refuse("runner_unavailable")
            return  # A missing runner should not cost a repair attempt.
        try:
            token = await asyncio.to_thread(resolve_credential, config.credential, self.environ)
        except (OSError, ValueError, KeyError):
            refuse("credential_unavailable")
            log.warning(
                "Cannot resolve the dispatcher Forgejo credential for PR repair %s#%s (%s); will retry",
                item.repo, item.pr_number, item.watch_id,
            )
            return
        try:
            forge = self.forge(config, token)
            pr = await asyncio.to_thread(forge.pull, item.pr_number)
        except (ForgejoError, OSError, ValueError, KeyError):
            refuse("pull_unavailable")
            log.warning("Cannot verify live PR repair snapshot for %s#%s (%s)", item.repo, item.pr_number, item.watch_id)
            return
        if not self.web.pr_repair_matches(item, pr):
            refuse("pull_changed")
            self.web.reconcile_pr_repair(item, pr)
            return
        conflict_ineligible = False
        if item.publication.startswith(CONFLICT_REBASE_PREFIX):
            if (
                pr.base_sha != item.base_sha
                or pr.base_ref not in config.auto_rebase_bases
                or not has_rebase_conflict(self.cases, item.repo, pr)
            ):
                refuse("conflict_obsolete")
                self.web.reconcile_pr_repair(item, None)
                return
            try:
                refusal = await self._conflict_pickup_refusal(forge, config, route, item, pr, now or datetime.now(UTC))
            except StarlarkError:
                # A broken selecting pin must not claim this lease or block later outbox rows.
                refuse("conflict_policy_error")
                log.warning(
                    "Cannot evaluate pinned conflict pickup policy for %s#%s", item.repo, item.pr_number, exc_info=True,
                )
                return
            except (CheckoutError, ForgejoError, OSError, ValueError, KeyError):
                refuse("conflict_observation_unavailable")
                log.warning("Cannot verify conflict approval or branch eligibility for %s#%s", item.repo, item.pr_number)
                return
            if refusal:
                refuse(refusal)
                conflict_ineligible = True
        # Only the publishing watch's sweep may validate a moved base using Git.
        blockers = {
            "base_unvalidated": pr.base_sha != item.validated_base_sha,
            "conflict_ineligible": conflict_ineligible,
            "draft": pr.wip,
            "held": hold(pr, now=now or datetime.now(UTC), policy=config.policy)[1] or self.cases.pull_held(item.repo, pr.number),
            "suspended": suspension_clock(runner_root)[0],
            "budget_exhausted": False,  # Dispatch verifies this at claim under the database lock.
        }
        if not self.web.claim_pr_repair_message(
            item.message_key, config=config, base_sha=pr.base_sha, instance_root=self.instance_root, policy=policy,
            expected_status=item.status, pickup_blockers=blockers,
        ):
            return
        try:
            result = await asyncio.wait_for(
                client.send_message(item.message_key, item.message, json.loads(item.attachments)), timeout=10,
            )
            status = result.get("status", "uncertain")
        except RunnerSuspended:
            status = "queued" if item.status == "queued" else "uncertain"
        except RunnerRejected:
            # A refusal of a replay (for example, a stopped runner) isn't proof
            # that the original RPC did not admit the command.
            status = "rejected" if item.status == "queued" else "uncertain"
        except (OSError, RuntimeError):
            status = "uncertain"
        recorded = self.web.finish_pr_owner_wake(
            item.message_key, status, session_id=session_id, job_id=item.owner_job_id,
            policy=policy, detail={
                **location(config.forgejo_url, config.repo, pr.number), **revision(pr),
                "watch_id": item.watch_id, "owner_job_id": item.owner_job_id,
                "task_ref": item.publication, "delivery_id": item.message_key,
                "reviewed_base_sha": item.base_sha,
            },
        )
        if recorded and status != item.status:
            self.web.append(session_id, item.owner_job_id, "delivery", {
                "status": status, "detail": "Pi RPC command result recorded by the activation runner",
            })


    async def _conflict_pickup_refusal(
        self, forge: Forgejo, config: WatchConfig, route: Any, item: PendingPrRepairMessagesRow,
        pr: PullRequest, now: datetime,
    ) -> str | None:
        from firestorm.watch.review_replay import approval_evidence, conflict_pickup_refusal  # noqa: PLC0415

        selection = json.loads(route.facts).get("conflict_selection") or {}
        pinned = selection.get("kind") == CONFLICT_SELECTING_CHART
        if not pinned:
            # An unsent legacy prompt needs a new selection. Preserve only the
            # old idempotent delivery protocol for commands already claimed.
            claimed = self.web.q.repair_at_pickup(message_key=item.message_key)
            if selection.get("kind") != "review_repair_v1" or not claimed or not claimed.dispatched:
                return "conflict_selection_missing"
        pulls = await asyncio.to_thread(forge.open_pulls)
        live = next((pull for pull in pulls if pull.number == pr.number), None)
        if (
            live != pr or pr.wip or shares_open_branch(pr, pulls)
            or hold(pr, now=now, policy=config.policy)[1]
            or self.cases.pull_held(item.repo, pr.number)
        ):
            return "conflict_live_pull_ineligible"
        reviews = await asyncio.to_thread(forge.reviews, pr.number)
        ci, contexts = await asyncio.to_thread(forge.ci, live.head_sha)
        approval = conflict_approval(live, config.login, reviews, contexts)
        if not _approval_matches_route(route, approval):
            approval = None
        owner = self.web.q.pr_owner(repo=item.repo, pr_number=live.number)
        if not owner or owner.state != "open" or owner.owner_job_id != item.owner_job_id:
            return "conflict_owner_changed"
        if pinned:
            observed = approval_evidence(reviews, ci, contexts)
            refusal = conflict_pickup_refusal(
                self.instance_root, self.web, self.cases, config, live, pulls, owner.owner_job_id,
                approval, observed, selection, now, delivery_id=item.message_key,
            )
            if refusal:
                return refusal
            fresh_reviews = await asyncio.to_thread(forge.reviews, live.number)
            fresh_ci, fresh_contexts = await asyncio.to_thread(forge.ci, live.head_sha)
            if approval_evidence(fresh_reviews, fresh_ci, fresh_contexts) != observed:
                return "conflict_evidence_changed"
        elif approval is None:
            return "conflict_approval_changed"
        if (
            await asyncio.to_thread(forge.branch_head, live.base_ref) != live.base_sha
            or await asyncio.to_thread(forge.unprotected_branch_head, live.head_ref) != live.head_sha
            or await asyncio.to_thread(forge.pull, live.number) != live
        ):
            return "conflict_refs_unverified"
        return None


class ReviewRepairs:
    def __init__(self, watch: Any) -> None:
        self.watch = watch

    @property
    def service(self) -> Any:
        return self.watch.service

    def _repair_ref(self) -> tuple[str, dict[str, str]]:
        bound = self.service.bound
        if bound.repair_step is not None:
            return bound.manifest_id, bound.repair_step
        return pin_fallback(self.service.instance_root), DEFAULT_STEP

    def _repair_policy(self) -> RepairPolicy:
        revision, reference = self._repair_ref()
        if self.service.bound.repair_step is not None:
            return RepairPolicy(revision, reference, self.service.bound.repair_policy)
        return RepairPolicy(revision, reference, bind_step(installed_policy()[1], reference))

    def _arbitrator(self) -> tuple[Bundle, dict[str, str]]:
        """Bind one arbitrator per applied revision, independent of the repairs' pins."""
        bound, instance = self.service.bound, self.service.instance_root
        if reference := (bound.target or {}).get("attr", {}).get("repair_arbitrator"):
            return bound.bundle, reference
        q = self.service.web_store.q
        key = {"watch_id": self.watch.config.id, "binding_revision": bound.manifest_id or ""}
        if not (pin := q.legacy_repair_arbitrator(**key)):
            revision = pin_fallback(instance)
            with q.transaction(mode="IMMEDIATE") as tx:
                tx.pin_legacy_repair_arbitrator(**key, policy_revision=revision, reference=json.dumps(DEFAULT_ARBITRATOR))
                pin = tx.legacy_repair_arbitrator(**key)
        return pinned_bundle(instance, pin.policy_revision), json.loads(pin.reference)

    def route(
        self, pr: PullRequest, review: dict[str, Any], outcome: dict[str, Any], *,
        base_sha: str | None = None, patch_base_sha: str | None = None, require_exact_base: bool = False,
    ) -> None:
        if outcome["state"] != "posted":
            return
        config, web = self.watch.config, self.service.web_store
        publication = f"pr:{pr.number}:review:{outcome['review_id']}"
        if web.q.repair_decision(repo=config.repo_key, publication=publication):
            return
        owner = self.observe_owner(pr)
        facts = {
            "repo": config.repo, "pr": pr.number, "verdict": review["verdict"], "head_sha": pr.head_sha,
            "head_ref": pr.head_ref, "base_ref": pr.base_ref, "owner_job_id": owner,
            "review_url": outcome.get("review_url"), "summary": review["summary"], "body": review["body"],
        }
        if require_exact_base:
            facts["require_exact_base"] = True
        facts, decision, revision = self._evaluate(facts)
        policy = self._repair_policy()
        reviewed_base = base_sha if base_sha is not None else pr.base_sha
        validated_base: str | None = reviewed_base
        pending = False
        if owner:
            snapshot = SimpleNamespace(
                repo=config.repo_key, pr_number=pr.number, head_sha=pr.head_sha, branch=pr.head_ref,
                base_ref=pr.base_ref, base_sha=reviewed_base, patch_base_sha=patch_base_sha, publication=publication,
            )
            validated_base, pending = self._publication_validation(snapshot, require_exact_base, policy)
            if validated_base is None and not pending:
                decision = {"action": "ignore", "error": "reviewed snapshot is no longer compatible"}
        web.record_pr_review_route(
            config.repo_key, publication, config.id, revision, facts, decision,
            base_sha=reviewed_base, validated_base_sha=validated_base, validation_pending=pending,
            patch_base_sha=patch_base_sha, requires_standing_target=config.trigger_bound,
            policy=policy,
        )

    def _publication_validation(
        self, snapshot: Any, require_exact_base: bool, policy: Any,
    ) -> tuple[str | None, bool]:
        validated_base, inconclusive = self._validate_route(snapshot, require_exact_base)
        effect = step(
            policy, "validation_result", pr=snapshot.pr_number,
            inconclusive=inconclusive, validated_base=validated_base,
        )
        return validated_base, effect != "finish"

    def _validate_route(self, snapshot: Any, require_exact_base: bool) -> tuple[str | None, bool]:
        """Observe a verified base or distinguish inconclusive evidence from a mismatch."""
        # The original observation may predate a slow finding check or the forge write.
        try:
            live = self.watch.forgejo.pull(snapshot.pr_number)
            if not self.service.web_store.pr_repair_matches(snapshot, live):
                return None, False
            if live.base_sha == snapshot.base_sha:
                return live.base_sha, False
            if require_exact_base:
                return None, False
            config = self.watch.config
            matches = base_advance_matches(
                live, snapshot.base_sha, snapshot.patch_base_sha, self.watch.checkout, config.trusted_ref,
            )
            return (live.base_sha if matches else None), matches is None
        except (CheckoutError, ForgejoError):
            log.warning("Cannot validate published review %s#%s; validation is inconclusive", snapshot.repo, snapshot.pr_number)
            return None, True

    def route_conflict(self, pr: PullRequest, owner: str, approval: str, selection: dict[str, Any]) -> bool:
        config, web = self.watch.config, self.service.web_store
        # The owner uses a different identity, but even a push-capable owner
        # should not be told to rewrite a protected or unverified branch.
        try:
            if self.watch.forgejo.unprotected_branch_head(pr.head_ref) != pr.head_sha:
                return False
        except ForgejoError:
            log.warning("Cannot verify branch protection for conflict rebase of %s#%s", config.repo_key, pr.number)
            return False
        publication = f"{CONFLICT_REBASE_PREFIX}{pr.number}:{pr.head_sha}:{pr.base_sha}"
        route = web.q.repair_decision(repo=config.repo_key, publication=publication)
        if route and (json.loads(route.facts).get("conflict_selection") or {}).get("kind") == CONFLICT_SELECTING_CHART:
            return _approval_matches_route(route, approval)
        prompt = step(self._repair_policy(), "conflict", pr=pr.number, head_ref=pr.head_ref, base_ref=pr.base_ref)
        if not isinstance(prompt, str) or not prompt.strip() or len(prompt) > 32768:
            return False
        revision, reference = self._repair_ref()
        return web.record_pr_review_route(
            config.repo_key, publication, config.id, revision,
            {
                "pr": pr.number,
                "verdict": "approve",
                "approval_source": approval,
                "conflict_selection": selection,
                "repair_step": reference,
                "head_sha": pr.head_sha,
                "head_ref": pr.head_ref,
                "base_ref": pr.base_ref,
                "owner_job_id": owner,
            },
            {"action": "enqueue_repair", "prompt": prompt},
            base_sha=pr.base_sha, validated_base_sha=pr.base_sha, requires_standing_target=config.trigger_bound,
        )

    def _evaluate(self, facts: dict[str, Any]) -> tuple[dict[str, Any], dict[str, Any], str]:
        config, web = self.watch.config, self.service.web_store
        base_limit = config.review_repair_limit
        key = {"repo": config.repo_key, "pr_number": facts["pr"]}
        owner = facts["owner_job_id"]
        attempts = web.q.repair_attempts(**key).attempts if owner else 0
        circuit = web.q.pr_repair_circuit(**key) if owner else None
        # Older policies expect these facts to reflect the current budget, not the budget
        # under which a reviewer originally published the blocked verdict.
        facts = {**facts, "repair_attempts": attempts, "max_repairs": base_limit + (circuit.extra_rounds if circuit else 0)}
        for key in ("base_max_repairs", "repair_step", "repair_revision"):
            facts.pop(key, None)
        bound = self.service.bound
        repair_revision, reference = self._repair_ref()
        revision = bound.manifest_id if bound.on_review_verdict else pin_fallback(self.service.instance_root)
        try:
            # The exact-base fence is a host concern, not part of the applied policy schema.
            decision = decide_repair(
                {key: value for key, value in facts.items() if key != "require_exact_base"}, bound.on_review_verdict,
            )
        except FlowError as exc:
            # A bad override must neither duplicate a published review nor wake an actor.
            decision = {"action": "ignore", "error": str(exc)[:1200]}
            self.watch.cases.note(config.id, facts["pr"], f"repair policy refused: {str(exc)[:250]}")
        return {
            **facts, "base_max_repairs": base_limit, "repair_step": reference, "repair_revision": repair_revision,
        }, decision, revision

    def circuit_open(self, pr: PullRequest) -> bool:
        config = self.watch.config
        return (pr.head_repo, pr.base_repo) == (config.repo, config.repo) and self.service.web_store.review_repair_circuit_open(
            config.repo_key, pr.number,
        )

    def pauses_review(self, pr: PullRequest) -> bool:
        """Ask the current review policy; the circuit independently fences repair delivery."""
        if not self.circuit_open(pr):
            return False
        return step(
            self._repair_policy(), "review_circuit", repo=self.watch.config.repo_key,
            pr=pr.number, head_sha=pr.head_sha, base_sha=pr.base_sha, circuit_open=True,
        ) != "review"

    def has_pending_work(self) -> bool:
        config = self.watch.config
        outstanding = self.service.web_store.q.outstanding_pr_repairs_for_watch(
            repo=config.repo_key, watch_id=config.id, trigger_bound=config.trigger_bound,
        )
        return bool(outstanding.fetchone() or self._pending_validations().fetchone() or self._resumptions())

    def _pending_validations(self) -> Any:
        config = self.watch.config
        return self.service.web_store.q.pending_review_routes(
            repo=config.repo_key, watch_id=config.id, trigger_bound=config.trigger_bound,
        )

    def retry_validations(self, deferred: frozenset[int]) -> None:
        if self.watch.config.dry_run:
            return
        web = self.service.web_store
        for row in self._pending_validations().fetchall():
            publication = json.loads(row.decision)
            snapshot = publication["snapshot"]
            pr = snapshot["pr_number"]
            if pr in deferred:
                continue
            try:
                policy = _pinned_policy(self.service.instance_root, _policy_ref(row, None))
            except (OSError, ValueError, KeyError):
                log.warning("Cannot load publication policy for %s#%s", row.repo, pr)
                continue
            facts = json.loads(row.facts)
            validated_base, pending = self._publication_validation(
                SimpleNamespace(**snapshot), facts.get("require_exact_base", False), policy,
            )
            if pending:
                continue
            recovered_facts = None
            if validated_base is None:
                decision = {"action": "ignore", "error": "reviewed snapshot is no longer compatible"}
            elif "effect" in publication:
                decision = publication["effect"]
            else:
                try:
                    decision, verdict_pin = self._recover_verdict(row, facts)
                except (OSError, ValueError, KeyError) as exc:
                    # A published verdict cannot be replaced by the currently applied policy.
                    self.watch.cases.note(row.watch_id, pr, f"Legacy repair validation pending: {str(exc)[:250]}")
                    continue
                facts = recovered_facts = {
                    **facts, "repair_revision": policy.revision, "repair_step": policy.reference,
                    "recovered_verdict_policy": verdict_pin,
                }
            web.finish_pending_review_route(
                {**snapshot, "validated_base_sha": validated_base}, row.decision, facts, decision,
                policy=policy, recovered_facts=recovered_facts,
            )

    def _recover_verdict(self, row: Any, facts: dict[str, Any]) -> tuple[dict[str, Any], dict[str, Any]]:
        """Recover trunk's lost effect from publication inputs, never the live binding."""
        instance = self.service.instance_root
        if row.policy_revision == LEGACY_VERDICT_REVISION:
            revision, reference = pin_fallback(instance), DEFAULT_VERDICT
            bundle = pinned_bundle(instance, revision)
        else:
            revision = row.policy_revision
            bundle = pinned_bundle(instance, revision)
            config = self.watch.config
            targets = [
                target for flowset in bundle.manifest["flowsets"] for target in flowset["flows"]
                if target["name"] == row.watch_id and target_scope(target) == (config.forgejo_url, config.repo)
            ]
            if len(targets) != 1 or not (reference := targets[0]["attr"].get("on_verdict")):
                raise FlowError("cannot identify the original on_verdict function in the recorded bundle")
        # The dispatch transaction rechecks owner and current budget after validation.
        inputs = {key: value for key, value in facts.items() if key not in ("base_max_repairs", "require_exact_base")}
        effect = decide_repair(inputs, lambda args: FlowHost(bundle).call(reference, args))
        return effect, {"revision": revision, "function": reference}

    def _resumptions(self) -> list[Any]:
        config = self.watch.config
        return self.service.web_store.q.pr_repair_resumptions(
            repo=config.repo_key, watch_id=config.id, trigger_bound=config.trigger_bound,
        ).fetchall()

    def _resume(self, observed: dict[int, PullRequest], deferred: frozenset[int]) -> None:
        web, repo = self.service.web_store, self.watch.config.repo_key
        for row in self._resumptions():
            if row.pr_number in deferred:
                continue
            snapshot = SimpleNamespace(**json.loads(row.repair)["snapshot"])
            pr = observed.get(row.pr_number)
            compatible = pr is not None and web.pr_repair_matches(snapshot, pr) and self._compatible_base(snapshot, pr)
            policy = self._repair_policy()
            effect = step(policy, "resume", pr=row.pr_number, current=compatible)
            if effect != "discard" and not (effect == "route" and compatible):
                continue
            facts = json.loads(row.facts)
            decision, validated_base = None, None
            if effect == "route":
                facts, decision, _ = self._evaluate(facts)
                validated_base = pr.base_sha
            web.resume_pr_review_route(
                repo, row.pr_number, row.repair, facts=facts, decision=decision, validated_base_sha=validated_base,
                policy=policy,
            )

    def observe_owner(self, pr: PullRequest, *, now: datetime | None = None) -> str | None:
        config, web = self.watch.config, self.service.web_store
        if now is not None and (pr.merged or pr.state != "open") and pr.base_repo == config.repo:
            if owner := web.q.pr_owner(repo=config.repo_key, pr_number=pr.number):
                if web.observe_owned_pr(config.repo_key, pr, watch_id=None if config.dry_run else config.id, now=now):
                    commands.wake_dispatcher(self.service.instance_root)
                return owner.owner_job_id
        return self.watch.cases.observe_pr_owner(web, config.repo_key, config.repo, pr)

    def _reconcile_snapshot(self, row: Any, pr: PullRequest | None) -> bool:
        web, config = self.service.web_store, self.watch.config
        if pr is not None and row.publication.startswith(CONFLICT_REBASE_PREFIX) and (
            pr.base_ref not in config.auto_rebase_bases or not has_rebase_conflict(self.watch.cases, config.repo_key, pr)
        ):
            pr = None
        compatible = pr is not None and web.pr_repair_matches(row, pr) and self._compatible_base(row, pr)
        return web.reconcile_pr_repair(row, pr, compatible_base=compatible)

    def _compatible_base(self, row: Any, pr: PullRequest) -> bool:
        if pr.base_sha == row.base_sha:
            return True
        route = self.service.web_store.q.repair_decision(repo=row.repo, publication=row.publication)
        if route and json.loads(route.facts).get("require_exact_base"):
            return False
        if pr.base_sha == row.validated_base_sha:
            return True
        if row.patch_base_sha is not None:
            return self.watch.workflows.base_matches(pr, row.base_sha, row.patch_base_sha)
        return self.watch.legacy_base_matches(pr, row)

    async def reconcile(
        self,
        opened: dict[int, PullRequest],
        pending_reviews: set[int],
        now: datetime,
        *,
        deferred: frozenset[int] = frozenset(),
        approved_conflicts: frozenset[int] = frozenset(),
    ) -> None:
        """Use a complete forge snapshot before offering any queued repair to a worktree."""
        web, config = self.service.web_store, self.watch.config
        observed = dict(opened)
        parent_attempts = {}
        for pr in opened.values():
            owner = self.observe_owner(pr)
            if pr.number in deferred:
                continue
            if owner and pr.number in pending_reviews:
                parent_attempts[owner, pr.head_ref] = web.q.repair_attempts(
                    repo=config.repo_key, pr_number=pr.number,
                ).attempts
        for owned in web.q.open_owned_prs(repo=config.repo_key).fetchall():
            if owned.pr_number not in observed:
                pr = self.watch.forgejo.pull(owned.pr_number)
                self.observe_owner(pr, now=now)
                observed[owned.pr_number] = pr
        if not config.dry_run:
            self._resume(observed, deferred)
        publisher_can_deliver: dict[tuple[str, bool], bool] = {}
        for row in web.q.outstanding_pr_repairs(repo=config.repo_key).fetchall():
            if row.pr_number in deferred:
                continue
            publishing_watch = row.watch_id == config.id and (config.trigger_bound or not row.requires_standing_target)
            if config.dry_run and not publishing_watch:
                continue
            pr = observed.get(row.pr_number)
            conversation = web.conversation_for_job(row.owner_job_id)
            if (
                not conversation or conversation["mode"] != "implementer" or conversation["state"] == storms.ARCHIVED
                or (pr and (pr.head_repo, pr.base_repo) != (config.repo, config.repo))
            ):
                pr = None
            if publishing_watch:
                self._reconcile_snapshot(row, pr)
            else:
                # The owner's slot and stack dependencies outlive any single
                # watch. Handle pushes/settlement here, but leave base-specific
                # validation and all dispatch to the verdict's publisher.
                current = web.reconcile_pr_repair(row, pr, check_base=False)
                if not current or not row.message_key or row.state != "active":
                    continue
                publisher_key = (row.watch_id, row.requires_standing_target)
                if publisher_key not in publisher_can_deliver:
                    try:
                        publisher = commands.pr_repair_publisher_settings(
                            web, row.watch_id, row.repo, instance_root=self.service.instance_root,
                            requires_standing_target=row.requires_standing_target,
                        )
                        publisher_can_deliver[publisher_key] = publisher is not None
                    except (OSError, ValueError, KeyError):
                        # A config read failure is not a known disablement.
                        publisher_can_deliver[publisher_key] = True
                if not publisher_can_deliver[publisher_key]:
                    try:
                        route = web.q.repair_decision(repo=row.repo, publication=row.publication)
                        if route is None:
                            continue
                        policy = _pinned_policy(self.service.instance_root, _policy_ref(route, row.policy_pin))
                    except (OSError, ValueError, KeyError):
                        log.warning("Cannot load publisher policy for %s#%s", row.repo, row.pr_number)
                        continue
                    if step(policy, "publisher", enabled=False) == "defer":
                        web.defer_undelivered_pr_repair(row.message_key)
        if config.dry_run:
            return
        queued = {}
        for row in web.q.next_pr_repairs(repo=config.repo_key, watch_id=config.id, trigger_bound=config.trigger_bound):
            queued.setdefault(row.owner_job_id, []).append(row)
        if not queued:
            return
        try:
            arbitration_bundle, arbitrator = self._arbitrator()
            arbitrate = bind_step(arbitration_bundle, arbitrator)
        except (OSError, ValueError, KeyError):
            log.exception("Cannot load repair arbitrator for %s", config.id)
            return
        for job_id, rows in queued.items():
            conversation = web.conversation_for_job(job_id)
            if not conversation or conversation["mode"] != "implementer" or conversation["state"] == storms.ARCHIVED:
                continue
            state = conversation["state"]
            session = web.pr_repair_session(job_id) if state == "running" else None
            summary = {}
            parked = None
            if session:
                try:
                    driver = self.service.driver(self.service.instance_root / "driver" / session["id"] / "driver.sock")
                    summary = await driver.summary()
                except (OSError, RuntimeError):
                    # No readiness evidence, but a recorded refusal remains actionable.
                    pass
            elif state == "running":
                parked = web.q.conversation_message_session(job_id=job_id)
                parked = parked and web.session(parked.id)["status"] in {"hibernating", "hibernated"}
            cohorts, policies = {}, {}
            for queue_index, row in enumerate(rows):
                route = web.q.repair_decision(repo=row.repo, publication=row.publication)
                if route is None:
                    continue
                try:
                    revision, reference = _policy_ref(route, row.policy_pin)
                    key = json.dumps((revision, reference) if reference is not None else None, sort_keys=True)
                    if key not in policies:
                        pinned = installed_policy()[1] if reference is None else pinned_bundle(self.service.instance_root, revision)
                        reference = DEFAULT_STEP if reference is None else reference
                        policies[key] = offer_identity(pinned, reference), bind_step(pinned, reference)
                    identity, policy = policies[key]
                except (OSError, ValueError, KeyError):
                    log.warning("Cannot load publisher policy for %s#%s", row.repo, row.pr_number)
                    continue
                pr = observed.get(row.pr_number)
                receiver_blocked = bool(
                    session and row.retry_of and web.q.pr_repair_attempted_receiver(
                        repo=row.repo, pr_number=row.pr_number, publication=row.publication,
                        retry_of=row.retry_of, session_id=session["id"],
                    )
                )
                cohorts.setdefault(identity, []).append((queue_index, row, policy, {
                    "pr": row.pr_number,
                    "deferred": row.pr_number in deferred,
                    "conflict_unapproved": (
                        row.publication.startswith(CONFLICT_REBASE_PREFIX) and row.pr_number not in approved_conflicts
                    ),
                    "held": pr is None or self._held(pr, now),
                    "queued_parents": json.loads(row.queued_parents),
                    "parent_review_attempts": parent_attempts.get((job_id, row.base_ref)),
                    "receiver_blocked": receiver_blocked,
                }))
            phase = summary.get("agent_phase")
            streaming, started = summary.get("is_streaming"), summary.get("activation_started") is True
            ready = not streaming and (phase == "settled" or (phase == "idle" and started))
            # Gather independently authorized offers before making any mutation.
            offers = {}
            for cohort in cohorts.values():
                effect = step(
                    cohort[0][2], "offer", candidates=[entry[3] for entry in cohort], state=state, parked=bool(parked),
                    phase=phase, streaming=streaming, started=started, ready=ready,
                )
                if not isinstance(effect, dict) or not {"index", "action"} <= effect.keys():
                    continue
                index, action = effect["index"], effect["action"]
                if type(index) is not int or not 0 <= index < len(cohort):
                    continue
                queue_index, row, policy, facts = cohort[index]
                allowed = (
                    (action == "reopen" and state in (storms.STOPPED, storms.DONE))
                    or (action == "wake" and parked)
                    or (action == "start" and session and ready and not facts["receiver_blocked"])
                    or (action == "escalate" and session and facts["receiver_blocked"])
                )
                keys = {"index", "action", "reason"} if action == "escalate" else {"index", "action"}
                if allowed and effect.keys() == keys and not facts["deferred"] and not facts["conflict_unapproved"]:
                    offers[queue_index] = (row, policy, effect)
            if not offers:
                continue
            facts = {"offers": [
                {"queue_index": index, "pr": row.pr_number, "action": effect["action"]}
                for index, (row, _, effect) in offers.items()
            ]}
            try:
                chosen = arbitrate(record(**facts))
            except FlowError:
                log.exception("Repair arbitrator refused offers for %s", job_id)
                continue
            if type(chosen) is not int or chosen not in offers:
                continue
            row, policy, effect = offers[chosen]
            action = effect["action"]
            arbitration = json.dumps({
                "revision": arbitration_bundle.manifest_id, "function": arbitrator, "facts": facts, "choice": chosen,
            })
            if action in ("reopen", "wake"):
                if web.trigger_pr_repair_owner(row, action, watch_id=config.id, arbitration=arbitration):
                    commands.wake_dispatcher(self.service.instance_root)
                continue
            pr = self.watch.forgejo.pull(row.pr_number)
            if (pr.head_repo, pr.base_repo) == (config.repo, config.repo):
                self.observe_owner(pr, now=now)
            if not self._reconcile_snapshot(row, pr) or self._held(pr, now):
                continue
            if action == "escalate":
                web.escalate_blocked_pr_repair(
                    row, session["id"], pr.base_sha, effect["reason"], watch_id=config.id,
                    trigger_bound=config.trigger_bound, arbitration=arbitration,
                )
            else:
                web.start_pr_repair(
                    row, session["id"], watch_id=config.id, trigger_bound=config.trigger_bound,
                    base_limit=config.review_repair_limit, policy=policy, validated_base_sha=pr.base_sha,
                    arbitration=arbitration,
                )

    def _held(self, pr: PullRequest, now: datetime) -> bool:
        config = self.watch.config
        return (
            pr.wip or hold(pr, now=now, policy=config.policy)[1]
            or self.watch.cases.pull_held(config.repo_key, pr.number)
        )
