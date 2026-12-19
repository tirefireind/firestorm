"""Host effects for classical review routing; eligibility and prompts are Starlark policy."""

from __future__ import annotations

import asyncio
import json
import logging
import os
from collections.abc import Callable, Mapping
from datetime import UTC, datetime, timedelta
from functools import cache, partial
from pathlib import Path
from types import SimpleNamespace
from typing import Any

from firestorm import storms
from firestorm._queries import PendingPrRepairMessagesRow
from firestorm.bundles.manifest import Bundle, digest
from firestorm.bundles.runtime import FlowError, FlowHost, record
from firestorm.bundles.stormfile import DEFS, DEFS_LABEL
from firestorm.runtime.runner_client import RunnerClient, RunnerRejected, RunnerSuspended
from firestorm.runtime.suspension import suspension_clock
from firestorm.pr_events import location, revision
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

DEFAULT_REPAIR_POLICY = {"kind": "function", "label": f"{DEFS_LABEL}:review_repair.star", "name": "on_verdict"}
REVIEW_CONTEXT = "firestorm/review"


@cache
def _packaged_policy() -> tuple[Any, str]:
    label = DEFAULT_REPAIR_POLICY["label"]
    source = DEFS.joinpath(label.rsplit(":", 1)[1]).read_text()
    revision = digest(source)
    host = FlowHost(Bundle({"modules": {label: revision}}, {revision: source}))
    return partial(host.call, DEFAULT_REPAIR_POLICY), revision


def decide_repair(facts: dict[str, Any], policy: Any = None) -> dict[str, Any]:
    """Evaluate the effect and fence it to the exact owner, PR and head in the input."""
    result = (policy or _packaged_policy()[0])(record(**facts))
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
        return "review" if verdict.state == "APPROVED" else None
    # A projection can outlive a dismissal. Never use it to override native evidence.
    if any(
        entry.user == login and entry.commit_id == pr.head_sha and entry.dismissed
        and entry.state in ("APPROVED", "REQUEST_CHANGES")
        for entry in reviews
    ):
        return None
    if pr.html_url and any(
        row["context"] == REVIEW_CONTEXT and row["status"] == "success" and row.get("target_url") == pr.html_url
        for row in contexts
    ):
        return "status"
    return None


def _approval_matches_route(route: Any, approval: str | None) -> bool:
    # If a native approval authorized the route, a cached green status is not
    # an acceptable substitute when that review has disappeared by pickup.
    return approval == "review" or (approval == "status" and json.loads(route.facts).get("approval_source") == "status")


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
        try:
            config = commands.pr_repair_publisher_settings(
                self.web, item.watch_id, item.repo, instance_root=self.instance_root,
                requires_standing_target=item.requires_standing_target,
            )
        except (OSError, ValueError, KeyError):
            log.warning("Cannot read publisher settings for PR repair %s#%s (%s)", item.repo, item.pr_number, item.watch_id)
            return
        if config is None:
            self.web.defer_undelivered_pr_repair(item.message_key)
            return

        session_id = item.session_id
        runner_root = self.instance_root / "activations" / session_id
        if suspension_clock(runner_root)[0]:
            return
        client = self.messenger(session_id)
        try:
            await asyncio.wait_for(client.snapshot(), timeout=3)
        except (OSError, RuntimeError):
            return  # A missing runner should not cost a repair attempt.
        try:
            token = await asyncio.to_thread(resolve_credential, config.credential, self.environ)
        except (OSError, ValueError, KeyError):
            log.warning(
                "Cannot resolve the dispatcher Forgejo credential for PR repair %s#%s (%s); will retry",
                item.repo, item.pr_number, item.watch_id,
            )
            return
        try:
            forge = self.forge(config, token)
            pr = await asyncio.to_thread(forge.pull, item.pr_number)
        except (ForgejoError, OSError, ValueError, KeyError):
            log.warning("Cannot verify live PR repair snapshot for %s#%s (%s)", item.repo, item.pr_number, item.watch_id)
            return
        if not self.web.pr_repair_matches(item, pr):
            self.web.reconcile_pr_repair(item, pr)
            return
        if item.publication.startswith(CONFLICT_REBASE_PREFIX):
            if pr.base_ref not in config.auto_rebase_bases or not has_rebase_conflict(self.cases, item.repo, pr):
                self.web.reconcile_pr_repair(item, None)
                return
            try:
                route = self.web.q.repair_decision(repo=item.repo, publication=item.publication)
                eligible = route is not None and await self._verify_conflict_pickup(forge, config.login, route, item, pr)
            except (ForgejoError, OSError, ValueError, KeyError):
                log.warning("Cannot verify conflict approval or branch eligibility for %s#%s", item.repo, item.pr_number)
                return
            if not eligible:
                self.web.defer_undelivered_pr_repair(item.message_key)
                return
        # Only the publishing watch's sweep may validate a moved base using Git.
        if (
            pr.base_sha != item.validated_base_sha
            or pr.wip
            or hold(pr, now=now or datetime.now(UTC), policy=config.policy)[1]
            or self.cases.pull_held(item.repo, pr.number)
            or suspension_clock(runner_root)[0]
        ):
            return
        if not self.web.claim_pr_repair_message(
            item.message_key, config=config, base_sha=pr.base_sha, instance_root=self.instance_root,
        ):
            return
        try:
            result = await asyncio.wait_for(
                client.send_message(item.message_key, item.message, json.loads(item.attachments)), timeout=10,
            )
            status = result.get("status", "uncertain")
        except RunnerSuspended:
            status = "queued"
        except RunnerRejected:
            status = "rejected"
        except (OSError, RuntimeError):
            status = "uncertain"
        self.web.finish_pr_owner_wake(
            item.message_key, status, session_id=session_id, job_id=item.owner_job_id,
            detail={
                **location(config.forgejo_url, config.repo, pr.number), **revision(pr),
                "watch_id": item.watch_id, "owner_job_id": item.owner_job_id,
                "task_ref": item.publication, "delivery_id": item.message_key,
                "reviewed_base_sha": item.base_sha,
            },
        )
        if status != item.status:
            self.web.append(session_id, item.owner_job_id, "delivery", {
                "status": status, "detail": "Pi RPC command result recorded by the activation runner",
            })


    async def _verify_conflict_pickup(
        self, forge: Forgejo, login: str, route: Any, item: PendingPrRepairMessagesRow, pr: PullRequest,
    ) -> bool:
        pulls = await asyncio.to_thread(forge.open_pulls)
        live = next((pull for pull in pulls if pull.number == pr.number), None)
        if live is None or not self.web.pr_repair_matches(item, live) or live.wip or shares_open_branch(live, pulls):
            return False
        reviews = await asyncio.to_thread(forge.reviews, pr.number)
        contexts = []
        if json.loads(route.facts).get("approval_source") == "status":
            _, contexts = await asyncio.to_thread(forge.ci, pr.head_sha)
        if not _approval_matches_route(route, conflict_approval(pr, login, reviews, contexts)):
            return False
        return await asyncio.to_thread(forge.unprotected_branch_head, pr.head_ref) == pr.head_sha


class ReviewRepairs:
    def __init__(self, watch: Any) -> None:
        self.watch = watch

    @property
    def service(self) -> Any:
        return self.watch.service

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
        facts = dict(
            repo=config.repo, pr=pr.number, verdict=review["verdict"], head_sha=pr.head_sha,
            head_ref=pr.head_ref, base_ref=pr.base_ref, owner_job_id=owner,
            review_url=outcome.get("review_url"), summary=review["summary"], body=review["body"],
        )
        if require_exact_base:
            facts["require_exact_base"] = True
        facts, decision, revision = self._evaluate(facts)
        reviewed_base = base_sha if base_sha is not None else pr.base_sha
        validated_base: str | None = reviewed_base
        pending = False
        if review["verdict"] == "request_changes" and owner:
            snapshot = SimpleNamespace(
                repo=config.repo_key, pr_number=pr.number, head_sha=pr.head_sha, branch=pr.head_ref,
                base_ref=pr.base_ref, base_sha=reviewed_base, patch_base_sha=patch_base_sha, publication=publication,
            )
            validated_base, pending = self._validate_route(snapshot, require_exact_base)
            if validated_base is None and not pending:
                decision = {"action": "ignore", "error": "reviewed snapshot is no longer compatible"}
        web.record_pr_review_route(
            config.repo_key, publication, config.id, revision, facts, decision,
            base_sha=reviewed_base, validated_base_sha=validated_base, validation_pending=pending,
            patch_base_sha=patch_base_sha, requires_standing_target=config.trigger_bound,
        )

    def _validate_route(self, snapshot: Any, require_exact_base: bool) -> tuple[str | None, bool]:
        """Return a verified base and whether inconclusive validation should be retried."""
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
            log.warning("Cannot validate published review %s#%s; will retry", snapshot.repo, snapshot.pr_number)
            return None, True

    def route_conflict(self, pr: PullRequest, owner: str, approval: str) -> bool:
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
        if route:
            return _approval_matches_route(route, approval)
        prompt = (
            f"Approved PR #{pr.number} now conflicts with `{pr.base_ref}`. "
            f"Rebase `{pr.head_ref}` onto the latest `{pr.base_ref}`, resolve the conflicts, "
            "run focused tests, and push the rebased PR branch with `--force-with-lease`."
        )
        web.record_pr_review_route(
            config.repo_key, publication, config.id, "host-conflict-rebase-v1",
            {
                "pr": pr.number,
                "verdict": "approve",
                "approval_source": approval,
                "head_sha": pr.head_sha,
                "head_ref": pr.head_ref,
                "base_ref": pr.base_ref,
                "owner_job_id": owner,
            },
            {"action": "enqueue_repair", "prompt": prompt},
            base_sha=pr.base_sha, validated_base_sha=pr.base_sha, requires_standing_target=config.trigger_bound,
        )
        return True

    def _base_limit(self) -> int:
        limit = self.service.bound.max_repairs
        return limit if limit is not None else self.watch.config.policy.max_change_requests

    def _evaluate(self, facts: dict[str, Any]) -> tuple[dict[str, Any], dict[str, Any], str]:
        config, web = self.watch.config, self.service.web_store
        base_limit = self._base_limit()
        key = {"repo": config.repo_key, "pr_number": facts["pr"]}
        owner = facts["owner_job_id"]
        attempts = web.q.repair_attempts(**key).attempts if owner else 0
        circuit = web.q.pr_repair_circuit(**key) if owner else None
        # Older policies expect these facts to reflect the current budget, not the budget
        # under which a reviewer originally published the blocked verdict.
        facts = {**facts, "repair_attempts": attempts, "max_repairs": base_limit + (circuit.extra_rounds if circuit else 0)}
        facts.pop("base_max_repairs", None)
        policy = self.service.bound.on_review_verdict
        revision = self.service.bound.manifest_id if policy else _packaged_policy()[1]
        try:
            # The exact-base fence is a host concern, not part of the applied policy schema.
            decision = decide_repair({key: value for key, value in facts.items() if key != "require_exact_base"}, policy)
        except FlowError as exc:
            # A bad override must neither duplicate a published review nor wake an actor.
            decision = {"action": "ignore", "error": str(exc)[:1200]}
            self.watch.cases.note(config.id, facts["pr"], f"repair policy refused: {str(exc)[:250]}")
        return {**facts, "base_max_repairs": base_limit}, decision, revision

    def circuit_open(self, pr: PullRequest) -> bool:
        config = self.watch.config
        return (pr.head_repo, pr.base_repo) == (config.repo, config.repo) and self.service.web_store.review_repair_circuit_open(
            config.repo_key, pr.number,
        )

    def wants_replay(self, now: datetime) -> bool:
        config = self.watch.config
        last = self.watch.cases.last_sweep(config.id)
        if config.dry_run or (last is not None and now - last < timedelta(seconds=15)):
            return False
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
            snapshot = json.loads(row.decision)["snapshot"]
            if snapshot["pr_number"] in deferred:
                continue
            facts = json.loads(row.facts)
            validated_base, pending = self._validate_route(
                SimpleNamespace(**snapshot), facts.get("require_exact_base", False),
            )
            if pending:
                continue
            if validated_base is None:
                decision = {"action": "ignore", "error": "reviewed snapshot is no longer compatible"}
                revision = row.policy_revision
            else:
                facts, decision, revision = self._evaluate(facts)
            web.finish_pending_review_route({**snapshot, "validated_base_sha": validated_base}, revision, facts, decision)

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
            facts = json.loads(row.facts)
            decision = None
            validated_base = None
            if pr is not None and web.pr_repair_matches(snapshot, pr) and self._compatible_base(snapshot, pr):
                facts, decision, _ = self._evaluate(facts)
                validated_base = pr.base_sha
            web.resume_pr_review_route(
                repo, row.pr_number, row.repair, facts=facts, decision=decision, validated_base_sha=validated_base,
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
        pending_bases = set()
        for pr in opened.values():
            owner = self.observe_owner(pr)
            if pr.number in deferred:
                continue
            if owner and pr.number in pending_reviews and not web.q.repair_attempts(
                repo=config.repo_key, pr_number=pr.number,
            ).attempts:
                # A parent's first verdict can arrive a tick after its child's. Once
                # the parent's repair has completed, don't block on its next review.
                pending_bases.add((owner, pr.head_ref))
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
                    web.defer_undelivered_pr_repair(row.message_key)
        if config.dry_run:
            return
        visited = set()
        for row in web.q.next_pr_repairs(repo=config.repo_key, watch_id=config.id, trigger_bound=config.trigger_bound):
            job_id = row.owner_job_id
            if row.pr_number in deferred or job_id in visited or (job_id, row.base_ref) in pending_bases:
                continue
            if row.publication.startswith(CONFLICT_REBASE_PREFIX) and row.pr_number not in approved_conflicts:
                continue
            visited.add(job_id)
            conversation = web.conversation_for_job(job_id)
            if not conversation or conversation["mode"] != "implementer" or conversation["state"] == storms.ARCHIVED:
                continue
            if conversation["state"] in (storms.STOPPED, storms.DONE):
                # Leave the row queued until a live receiver exists and a fresh sweep validates it.
                web.reopen_conversation(conversation["id"])
                commands.wake_dispatcher(self.service.instance_root)
                continue
            if conversation["state"] != "running":
                continue
            session = web.pr_repair_session(job_id)
            if not session:
                parked = web.q.conversation_message_session(job_id=job_id)
                if parked and web.session(parked.id)["status"] in {"hibernating", "hibernated"}:
                    web.submit_watch_trigger(job_id, source="review-repair", reason="queued repair needs its owner")
                    commands.wake_dispatcher(self.service.instance_root)
                continue  # The repair stays queued until a live, settled receiver can claim it.
            try:
                driver = self.service.driver(self.service.instance_root / "driver" / session["id"] / "driver.sock")
                summary = await driver.summary()
            except (OSError, RuntimeError):
                continue
            phase = summary.get("agent_phase")
            ready = phase == "idle" and summary.get("activation_started") is True
            if summary.get("is_streaming") or (phase != "settled" and not ready):
                continue
            pr = self.watch.forgejo.pull(row.pr_number)
            if (pr.head_repo, pr.base_repo) == (config.repo, config.repo):
                self.observe_owner(pr, now=now)
            if self._reconcile_snapshot(row, pr) and (
                not pr.wip and not hold(pr, now=now, policy=config.policy)[1]
                and not self.watch.cases.pull_held(config.repo_key, pr.number)
            ):
                web.start_pr_repair(
                    row, session["id"], watch_id=config.id, trigger_bound=config.trigger_bound, base_limit=self._base_limit(),
                )
