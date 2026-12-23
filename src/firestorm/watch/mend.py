"""A `midden_flake_spans` / `sinbin_ledger` repair and follow-up source."""

from __future__ import annotations

import json
import re
from collections.abc import Callable
from dataclasses import dataclass, replace
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, Protocol

from firestorm.bundles.binding import target_scope
from firestorm.bundles.prompt_fragments import director_context, fragment
from firestorm.envelopes import branch_cause, pull_cause
from firestorm.plugins.agent import profile_for
from firestorm.plugins.forgejo import ANNOTATIONS, ForgejoError, PullRequest, Review, failed_action_runs
from firestorm.plugins.git import CheckoutError
from firestorm.plugins.ledger import LedgerItems
from firestorm.plugins.midden import Midden, MiddenError, Span, SpanReader
from firestorm.runtime.handoff import PhaseHandoff
from firestorm.watch.ci_triage import (
    TriageResult,
    attribute_targets,
    build_file_candidates,
    classify_ci_failure,
    compare_ci_samples,
)
from firestorm.watch.config import MEND, SUPERVISE, WatchConfig, resolve_credential
from firestorm.watch.mend_policy import (
    DIRECTOR,
    FAILING,
    REBASE,
    MendDecision,
    MendView,
    PendingRebase,
    RepairPull,
    Verdict,
    branch,
    claims,
    decide,
    execution_decision,
    holds_pull,
    scope,
)
from firestorm.watch.policy import verdicts_at_head
from firestorm.watch.pull_checkout import fetch_pull
from firestorm.watch.rebase import Rebasing
from firestorm.watch.review_snapshot import review_base_matches
from firestorm.watch.scheduler import Request
from firestorm.watch.sources import SnapshotPoll, read_snapshot

PREWALK_CONTINUATION_PROMPT = """\
Your initial exploration and first edit above are in place on this worktree. Continue implementing and verifying the rest of the task cleanly from your edits above:
- Keep the diff tight and minimal: honor existing seams and mirrors, and do not invent unrequested flags, speculative defensive branches, or out-of-scope churn.
- Match implementation complexity to call frequency: avoid premature caches or indirection on cold paths, and avoid avoidable I/O or quadratic work on hot paths (respecting any repository-specific performance rules).
- Run focused verification for the touched behavior, then open the pull request and call the completion tool as instructed above."""

PLAN_PHASE_PREFIX = """\
PLANNING PHASE ONLY (read-only workspace): Do NOT edit files, push, or call completion tools yet.
Explore the codebase and produce a concise, concrete Implementation Plan covering:
1. Exact files to touch (including tests, schemas, Starlark/TypeScript/config mirrors, and docs) and the existing seams/contracts to reuse.
2. Exact changes per file and edge cases/invariants to preserve.
3. Scope & performance check: confirm no unrequested flags, speculative guards, or out-of-scope churn are included, and that complexity matches call frequency (avoiding premature abstractions on cold paths and avoidable overhead on hot paths, respecting any repository-specific performance rules).
4. Focused verification commands to run after editing.
Once your plan is complete, stop cleanly so the execution phase can begin.

---

"""

PLAN_CONTINUATION_PROMPT = """\
Your Implementation Plan above is approved and the workspace is now writable. Execute the plan cleanly and thoroughly:
- Follow the planned edits closely without inventing unrequested flags, speculative defensive branches, or out-of-scope churn.
- Run the focused verification commands, fix any failures cleanly, then open the pull request and call the completion tool as instructed above."""

_NEW_TEST = re.compile(
    r"\b(?:add|write|create|include|introduce)\s+(?:(?:a|an|one|new|focused|targeted)\s+)*"
    r"(?:regression|unit)\s+tests?\b",
    re.IGNORECASE,
)
_RESTRICT_TEST = re.compile(r"\b(?:no|not|never|avoid|without|don['’]t)\b", re.IGNORECASE)


def _requests_new_test(brief: str) -> bool:
    for sentence in re.split(r"[.;!?\n]", brief):
        if (request := _NEW_TEST.search(sentence)) and not _RESTRICT_TEST.search(sentence[: request.start()]):
            return True
    return False


@dataclass(frozen=True)
class RepairAssignment:
    """Durable launch and collection facts supplied by an assigned repair's item source."""

    root_id: str | None
    origin_task: int | None
    base_ref: str | None


class AssignedRepairItems(SpanReader, Protocol):
    def assignment_of(self, span: int, /) -> RepairAssignment: ...

    def signal(self, sha: str, label: str, /) -> dict[str, Any] | None: ...

    def commit_url(self, sha: str, /) -> str: ...


class Mending:
    owed = "an outcome"

    def __init__(
        self,
        service: Any,
        config: WatchConfig,
        *,
        items: AssignedRepairItems | None = None,
        role: str | None = None,
        checkout_root: Path | None = None,
        ci_midden: Callable[[], Midden] | None = None,
    ) -> None:
        self.service = service
        #: The role repairs are activations of: the source's first unless it starts several.
        self.role = role or config.role
        #: Where a sweep's requests go: the scheduler, unless an owning source gathers them first.
        self.offer = service.offer
        self.token = resolve_credential(config.credential, service.environ)
        self.forgejo = service.forge(config, self.token)
        # A pull request from another account is one this source will never find again.
        login = self.forgejo.whoami()
        if login != config.login:
            raise ValueError(f"the credential authenticates as {login!r}, not {config.login!r}")
        root = checkout_root or service.instance_root / "watch" / service.job_id
        self.checkout = service.checkout_for(config, root)
        # Where the items come from: midden's flake spans, a sinbin ledger in the repository,
        # or what the source that owns this machinery hands it.
        self.items = (
            items
            if items is not None
            else service.midden(config, resolve_credential(config.midden_credential, service.environ))
            if config.kind == MEND
            else LedgerItems(self.checkout, config.ledger_path, config.forgejo_url, config.repo)
        )
        self._read_assignment = items.assignment_of if items is not None else None
        self.ci_midden = ci_midden
        self.cases = service.store.mends
        self.rebases = Rebasing(self)
        self._failed_ci: dict[tuple[int, str], tuple[PullRequest, list[dict[str, str]], list[int]]] = {}
        self._ci_triage: dict[tuple[int, str], TriageResult] = {}

    @property
    def config(self) -> WatchConfig:
        return self.service.config

    def running(self) -> list[Any]:
        return self.cases.running(self.config.id)

    def result(self, activation_id: str) -> dict[str, Any] | None:
        return self.service.web_store.repair_for_activation(activation_id)

    def retire(self, span: int) -> None:
        self.cases.retire(self.config.id, span)

    def finish(self, activation_id: str, state: str, *, now: datetime, **fields: Any) -> None:
        case = self.cases.case(activation_id)
        self.cases.finish_case(activation_id, state, now=now, **fields)
        if case is not None and case.kind == REBASE:
            row = self.service.store.q.rebase_for_activation(activation_id=activation_id)
            if row is not None and row.state == "running":
                self.rebases.finish(row, "escalated", fields.get("detail") or "rebase activation stopped", now)

    def release(self, _now: datetime) -> list[dict[str, Any]]:
        return []

    def wip_ref(self, span: int) -> str:
        return f"refs/firestorm/wip/{self.config.id}/span-{span}"

    def wip_sha(self, span: int) -> str | None:
        return self.checkout.wip_sha(self.wip_ref(span))

    def clear_wip(self, span: int) -> None:
        self.checkout.clear_wip(self.wip_ref(span))

    def _wip_spans(self, span: Span) -> list[int]:
        prefix = re.escape(f"refs/firestorm/wip/{self.config.id}/span-")
        # A prime can name an earlier task's saved ref explicitly in a new brief.
        referenced = (int(number) for number in re.findall(prefix + r"([1-9][0-9]{0,18})\b", span.reason))
        return list(dict.fromkeys([span.id, *referenced]))

    def free(self, activation_id: str) -> None:
        """Preserve a stopped repair's unpublished work before letting its slot go."""
        case = self.cases.case(activation_id)
        if case is None or any(other.slot == case.slot for other in self.running()):
            return
        slot = self.checkout.slot(case.slot)
        if case.kind == "repair":
            published = case.pr or getattr(self.items, "pr_of", lambda _span: None)(case.span)
            if published:
                self.clear_wip(case.span)
            else:
                self.checkout.save_wip(slot, case.trunk_sha, self.wip_ref(case.span))
        self.checkout.remove_worktree(slot)

    def session_root_of(self, activation_id: str) -> str | None:
        """The activation whose Pi session a follow-up continued, where it continued one."""
        case = self.cases.case(activation_id)
        return case.session_root if case is not None and case.session_root else None

    # -- sweeping -----------------------------------------------------------

    def _assignment_of(self, span: int) -> RepairAssignment:
        if self._read_assignment is not None:
            return self._read_assignment(span)
        return RepairAssignment(root_id=None, origin_task=None, base_ref=None)

    def _is_managed(self, span: int) -> bool:
        # Origin survives a missing task row; its root and base need not be available.
        return self._assignment_of(span).origin_task is not None

    def base(self, span: Span) -> str:
        """The branch this item's repair is cut from and opened against."""
        return span.base or self.config.trusted_ref

    def _is_repair(self, pr: PullRequest, bases: set[str] | None = None) -> bool:
        return pr.author == self.config.login and pr.base_ref in (bases or {self.config.trusted_ref})

    def _review_applies(self, pr: PullRequest, review: Review) -> bool:
        if review.state != "REQUEST_CHANGES" or review.commit_id != pr.head_sha:
            return True  # Other verdicts and historical reviews do not request work on this patch.
        config = self.config
        try:
            return review_base_matches(
                pr, review, self.service.store, self.checkout, config.trusted_ref, repo_key=config.repo_key,
            )
        except (CheckoutError, ForgejoError):
            return False  # An unverified review must not prevent independent CI or conflict work.

    def _verdicts(self, pr: PullRequest, reviews: list[Review]) -> list[Review]:
        equivalents = self.service.store.equivalent_heads(self.config.repo_key, pr.number, pr.head_sha)
        selected = verdicts_at_head(reviews, pr.head_sha, equivalents, select=self.service.bound.review_verdicts)
        # Don't revive a reviewer's older verdict by dropping a checked snapshot before selection.
        return [review for review in selected.values() if self._review_applies(pr, review)]

    def _repair_pulls(
        self, span: Span, opened: list[PullRequest], now: datetime,
    ) -> tuple[list[RepairPull], PendingRebase | None]:
        """Every pull request that set out to repair this span: the open ones the forge
        shows on the span's branch, and the ones earlier menders reported, as they are now.
        An open one is read in full: its reviews, its CI and whether it merges cleanly."""
        policy = self.config.policy
        found = {pr.number: pr for pr in opened if claims(pr.head_ref, span, policy)}
        if span.pr and span.pr not in found:
            found[span.pr] = self.forgejo.pull(span.pr)
        for case in self.cases.for_span(self.config.id, span.id):
            if case.pr and case.pr not in found:
                found[case.pr] = self.forgejo.pull(case.pr)
        pending = self.rebases.queued(span.id, found, now)
        pulls = []
        for pr in sorted(found.values(), key=lambda pr: pr.number):
            state = "merged" if pr.merged else "open" if pr.state == "open" else "closed"
            if state == "merged":
                self.service.web_store.topics.pr_merged(
                    self.config.forgejo_url, self.config.repo, pr, now, watch_id=self.config.id
                )
            if state in {"open", "merged"} and self._is_repair(pr, {self.base(span)}):
                self.clear_wip(span.id)
            seen = {}
            if state == "open":
                verdicts = self._verdicts(pr, self.forgejo.reviews(pr.number))
                ci_state, contexts = self.forgejo.ci(pr.head_sha)
                if ci_state in FAILING and callable(getattr(self.forgejo, "failed_job_logs", None)):
                    checks = [
                        ctx for ctx in contexts
                        if ctx.get("context") not in ANNOTATIONS and not ctx.get("context", "").startswith("firestorm/")
                    ]
                    run_ids = failed_action_runs(self.config.forgejo_url, self.config.repo, checks, states=FAILING)
                    if run_ids:
                        self._failed_ci[(pr.number, pr.head_sha)] = (pr, checks, run_ids)
                seen = dict(
                    head_sha=pr.head_sha,
                    mergeable=not self.rebases.has_conflict(pr),
                    labels=pr.labels,
                    verdicts=tuple(Verdict(item.user, item.state, pr.head_sha) for item in verdicts),
                    ci_state=ci_state,
                    ci_logs=(pr.number, pr.head_sha) in self._failed_ci,
                    active_hold=self.service.store.pull_held(self.config.repo_key, pr.number),
                    head_seen_at=self.service.store.observe_head(self.config.id, pr.number, pr.head_sha, now),
                )
                if self.config.rebase and self._is_repair(pr, {self.base(span)}) and self._is_managed(span.id):
                    admitted = self.rebases.intake(pr, now, lane="managed", span=span.id, clean=seen["mergeable"])
                    tracked = self.rebases.tracked_state(pr)
                    restack = self.rebases.follow("managed", now, pr, tracked=tracked, admitted=admitted).value
                    if admitted and restack == "pending":
                        self.rebases.remember(span.id, pr, pr.base_sha, now)
                    if restack in ("contained", "escalated") or (admitted and restack == "pending"):
                        seen["restack"] = restack
            pulls.append(
                RepairPull(
                    number=pr.number,
                    state=state,
                    head_ref=pr.head_ref,
                    changed_at=pr.closed_at or pr.updated_at,
                    wip=pr.wip,
                    **seen,
                )
            )
        return pulls, pending

    def _attribute_ci(self, pr: PullRequest, triage: TriageResult) -> TriageResult:
        if not triage.failed_targets:
            return triage
        reported = self.service.web_store.pr_ci_unrelated_at_head(
            self.config.forgejo_url, self.config.repo, pr.number, pr.head_sha,
        )
        triage = replace(triage, ci_unrelated=tuple(sorted(set(reported) & set(triage.failed_targets))))
        if not triage.target_failures_only:
            return triage
        try:
            try:
                bases = self.checkout.merge_bases(pr.base_sha, pr.head_sha)
            except CheckoutError:
                bases = None
            if bases is None:
                fetch_pull(self.checkout, pr, self.config.trusted_ref)
                bases = self.checkout.merge_bases(pr.base_sha, pr.head_sha)
            if not bases or len(bases) != 1 or (pr.merge_base and pr.merge_base != bases[0]):
                return triage
            base = bases[0]
            paths = self.checkout.changed_paths(base, pr.head_sha)
            candidates = build_file_candidates(paths, triage.failed_targets)
            triage = replace(triage, diff_merge_base=base, touched_files=paths)
            triage = attribute_targets(
                triage, paths,
                self.checkout.existing_tree_paths(base, candidates),
                self.checkout.existing_tree_paths(pr.head_sha, candidates),
            )
        except (CheckoutError, UnicodeError):
            return triage  # Partial or unavailable Git evidence cannot exclude a regression.
        labels = triage.outside_touched_packages
        if not labels or not any(run for _, _, run in triage.failed_invocations):
            return triage
        try:
            client = self.ci_midden() if self.ci_midden else self.items
            samples = getattr(client, "ci_samples", None)
            if samples is None:
                return triage
            head_samples = samples(pr.head_sha, labels)
            return compare_ci_samples(triage, samples(base, labels), head_samples) if head_samples else triage
        except (MiddenError, ValueError):
            return triage  # An absent resource or missing measurement supplies no evidence.

    def _record_effect(self, span: int, head: str, phase: str, decision: MendDecision, now: datetime) -> None:
        target = getattr(self.service.bound, "target", None)
        self.service.store.record_decision(
            self.config.id, f"span:{span}", head, decision.trace, now, phase=phase,
            invoked_from=(target or {}).get("invoked_from"), target_scope=target_scope(target),
        )

    def _execute(self, entry: str, span: int, now: datetime, **facts: Any) -> MendDecision:
        decision = execution_decision(entry, facts, policy=self.config.policy, chart=self.service.bound.turn_chart)
        self._record_effect(span, decision.head_sha, entry, decision, now)
        return decision

    @staticmethod
    def _draft_reason(pr: int) -> str:
        return f"#{pr} is draft/WIP; mark it ready before a follow-up can take a hold"

    def _draft_blocked(self, pr: RepairPull, *, parked: bool) -> bool:
        if pr.wip:
            return parked or self.config.policy.visible_follow_up_hold
        if parked:
            # The list can lag a live refusal. Require the same live source to clear it.
            try:
                live = self.forgejo.pull(pr.number)
            except ForgejoError:
                return True
            return live.state == "open" and live.wip
        return False

    def _turn(
        self, span: Span, pulls: list[RepairPull], pending: PendingRebase | None, cases: list[MendView], now: datetime,
    ) -> MendDecision:
        config = self.config
        chart = self.service.bound.turn_chart
        applied = set()
        while True:
            decision = decide(span, pulls, cases, now=now, policy=config.policy, pending_rebase=pending, chart=chart)
            if decision.action not in {"inspect_ci", "rerun_ci"}:
                return decision
            for i, pr in enumerate(pulls):
                if pr.number == decision.pr and pr.state == "open":
                    break
            else:
                raise ValueError("mend decision requested CI for a pull that is not open")
            key = (pr.number, pr.head_sha)
            if not pr.ci_logs or key not in self._failed_ci or (decision.action, key) in applied:
                raise ValueError("mend decision requested unavailable or repeated CI effects")
            applied.add((decision.action, key))
            self._record_effect(span.id, pr.head_sha, "inspect" if decision.action == "inspect_ci" else "rerun", decision, now)
            snapshot, contexts, run_ids = self._failed_ci[key]
            if decision.action == "inspect_ci":
                triage = classify_ci_failure(contexts, self.forgejo.failed_job_logs(pr.head_sha, run_ids))
                # A failing check without its own repo-local Actions link is not explained by the other logs.
                if any(
                    ctx.get("status") in FAILING
                    and not failed_action_runs(config.forgejo_url, config.repo, [ctx], states=FAILING)
                    for ctx in contexts
                ):
                    triage = replace(triage, target_failures_only=False)
                triage = self._attribute_ci(snapshot, triage)
                self._ci_triage[key] = triage
                reran = self.service.store.q.dispatch_ci_rerun(
                    watch_id=config.id, pr=pr.number, head_sha=pr.head_sha,
                ) is not None
                pulls[i] = replace(pr, ci=triage, ci_rerun=reran)
                continue

            outcome, sent = self._rerun_ci(pr, run_ids, decision.reason, now)
            continuation = self._execute(
                "after_ci_rerun", span.id, now,
                pr=pr.number, head_sha=pr.head_sha, outcome=outcome, sent=sent, runs=len(run_ids),
            )
            if outcome == "attempted":
                self.service.store.record_transition(
                    config.id, "mend_turn", f"span:{span.id}", continuation.turn, "ci_triage_rerun", now, tier="classical",
                )
            if continuation.action != "reobserve_turn":
                # _execute already recorded this decision; the sweep only needs its status and intent.
                return replace(continuation, trace=None)
            pulls[i] = replace(pr, ci_rerun=outcome in {"already_reserved", "attempted"})

    def _rerun_ci(
        self, pr: RepairPull, run_ids: list[int], reason: str, now: datetime,
    ) -> tuple[str, int]:
        config = self.config
        try:
            live = self.forgejo.pull(pr.number)
        except ForgejoError:
            return "forge_unavailable", 0
        if (
            self.service.store.pull_held(config.repo_key, pr.number)
            or live.number != pr.number
            or live.state != "open"
            or live.merged
            or live.head_sha != pr.head_sha
            or live.author != config.login
            or live.head_repo != config.repo
            or live.base_repo != config.repo
            or holds_pull(live, now=now, policy=config.policy)
        ):
            return "stale_or_held", 0
        with self.service.store.db:
            reserved = self.service.store.q.reserve_dispatch_ci_rerun(
                watch_id=config.id,
                pr=pr.number,
                head_sha=pr.head_sha,
                run_ids=json.dumps(run_ids),
                reason=(pr.ci.summary if pr.ci else reason)[:300],
                created_at=now.astimezone(UTC).isoformat(),
            )
        if not reserved:
            return "already_reserved", 0
        sent = 0
        for run_id in run_ids:
            try:
                self.forgejo.rerun_action_run(run_id)
            except ForgejoError:
                continue
            sent += 1
        return "attempted", sent

    async def sweep(
        self, now: datetime, summary: dict[str, Any], *, poll: SnapshotPoll[Span] | None = None
    ) -> None:
        config, policy = self.config, self.config.policy
        self._failed_ci.clear()
        self._ci_triage.clear()
        # Supervising still reads its own task list in-process.
        trunk_sha, spans = self.items.open_spans(config.trusted_ref) if poll is None else read_snapshot(poll)
        summary["open"] = len(spans)
        bases = {self.base(span) for span in spans} | {config.trusted_ref}
        opened = [
            pr
            for pr in self.forgejo.open_pulls()
            if self._is_repair(pr, bases) and pr.head_ref.startswith(policy.branch_prefix)
        ]
        parked = {row.span: row.draft_pr for row in self.cases.q.mend_draft_parks(watch_id=config.id)}
        observations, ready = [], []
        for span in spans:
            pulls = []
            draft_pr = None
            decision = scope(
                span, policy=policy, chart=self.service.bound.turn_chart,
                observe=lambda trace: self.service.store.record_decision(
                    config.id, f"span:{span.id}", span.open_sha, trace, now, phase="scope",
                    invoked_from=(getattr(self.service.bound, "target", None) or {}).get("invoked_from"),
                    target_scope=target_scope(getattr(self.service.bound, "target", None)),
                ),
            )
            scope_gate = decision is not None
            if decision is None:
                pulls, pending = self._repair_pulls(span, opened, now)
                cases = self.cases.views(config.id, span.id)
                decision = self._turn(span, pulls, pending, cases, now)
                if decision.dispatch and decision.pr is not None:
                    pr = next((pr for pr in pulls if pr.number == decision.pr and pr.state == "open"), None)
                    if pr and self._draft_blocked(pr, parked=parked.get(span.id) == pr.number):
                        draft_pr = pr.number
                        decision = MendDecision(DIRECTOR, self._draft_reason(pr.number), pr=pr.number, head_sha=pr.head_sha)
            observations.append(
                {
                    "span": span.id,
                    "label": span.label,
                    "open_sha": span.open_sha,
                    "turn": decision.turn,
                    "reason": decision.reason,
                    "draft_pr": draft_pr,
                    "trace": None if scope_gate else decision.trace,
                    "invoked_from": (getattr(self.service.bound, "target", None) or {}).get("invoked_from"),
                    "target_scope": target_scope(getattr(self.service.bound, "target", None)),
                    "decision_revision": decision.head_sha or next(
                        (pr.head_sha for pr in reversed(pulls) if pr.state == "open"), span.open_sha
                    ),
                }
            )
            if decision.dispatch:
                ready.append((span, decision, observations[-1]))
        # Autonomous repair sources cap open pull requests. AssignmentAllocation
        # admits supervisor tasks before this sweep, using its own assignment tokens.
        limit = policy.max_open_pull_requests
        if config.kind != SUPERVISE and limit is not None and len(opened) >= limit:
            for _span, decision, observation in ready:
                if decision.pr is None:
                    observation["reason"] = (
                        f"{decision.reason}; held: {len(opened)} repair pull requests are "
                        f"open, and new repairs wait below {limit}"
                    )
            ready = [item for item in ready if item[1].pr is not None]
        self.cases.replace_observations(config.id, observations, now, wake_on_director_turn=config.kind == SUPERVISE)
        self.offer([self._request(span, decision, trunk_sha) for span, decision, _ in ready], now)

    def request_class(self, case: Any) -> str:
        """A reviewer waiting on an answer is nearest to trunk; then a conflict or red CI; then new work."""
        if case.kind not in ("follow_up", REBASE):
            return "new"
        return "unblock" if "changes_requested" in case.needs.split(",") else "follow_up"

    def _request(self, span: Span, decision: MendDecision, judged_sha: str) -> Request:
        async def start(slot: int, now: datetime) -> dict[str, Any]:
            try:
                if decision.pr is None:
                    started = await self._repair(span, judged_sha, slot, now)
                else:
                    started = await self._follow_up(span, decision, slot, now)
            except CheckoutError as exc:
                started = {"activation_id": None, "reason": f"checkout failed: {exc}"[:300]}
            self.cases.note(self.config.id, span.id, started["reason"])
            return started

        request_class = (
            "new" if decision.pr is None else "unblock" if "changes_requested" in decision.needs else "follow_up"
        )
        return Request(
            job_id=self.config.id,
            key=f"span:{span.id}",
            request_class=request_class,
            role=self.role,
            reason=decision.reason,
            start=start,
            note=lambda said: self.cases.note(self.config.id, span.id, said),
        )

    def _signal(self, sha: str, label: str) -> dict[str, Any] | None:
        """What the detector measured about how this test fails. Evidence for the mender,
        so its absence is no reason not to start."""
        try:
            return self.items.signal(sha, label)
        except MiddenError:
            return None

    def _context(self, span: Span, name: str, trunk_sha: str, judged_sha: str, **mode: Any) -> dict[str, Any]:
        config = self.config
        earlier = self.cases.for_span(config.id, span.id)
        wip_ref, wip_sha = "", None
        if not mode.get("follow_up"):
            for task in self._wip_spans(span):
                wip_ref = self.wip_ref(task)
                wip_sha = self.checkout.wip_sha(wip_ref)
                if wip_sha:
                    break
        wip = (
            f"Firestorm saved unpublished work at {wip_ref} ({wip_sha}). Inspect it with "
            f"`git log {trunk_sha}..{wip_sha}` and inspect the patches before applying relevant "
            "commits in order with `git cherry-pick -n`. Keep your changes based on the current base.\n\n"
            if wip_sha
            else ""
        )
        test_policy = (
            "open"
            if config.kind == MEND or span.allow_new_tests or _requests_new_test(span.reason)
            else "existing_first"
        )
        return dict(
            test_policy=test_policy,
            repo=config.repo,
            span=span.id,
            label=span.label,
            branch=name,
            trusted_ref=self.base(span),
            trusted_sha=trunk_sha,
            judged_sha=judged_sha,
            brief=span.reason,
            wip_sha=wip_sha,
            wip=wip,
            goal=config.goal,
            subgoals=config.subgoals,
            director_directives=self.service.web_store.director_directives(config.id)
            if config.kind == SUPERVISE
            else [],
            open_sha=span.open_sha,
            opened_at=span.opened_at.isoformat() if span.opened_at else "",
            opened_by=span.opened_by,
            reason=span.reason,
            absorbed=span.absorbed,
            signal=self._signal(judged_sha, span.label),
            midden_url=self.items.commit_url(judged_sha),
            item_url=self.items.commit_url(judged_sha),
            ledger_path=config.ledger_path,
            attempts=[
                {"attempt": case.attempt, "kind": case.kind, "state": case.state, "pr": case.pr, "detail": case.detail}
                for case in earlier
                if case.state != "retired"
            ],
            skill=config.skill,
            login=config.login,
            author_name=config.author_name,
            author_email=config.author_email,
            push_url=f"{config.forgejo_url.rstrip('/')}/{config.repo}.git",
            hold_label=config.policy.hold_label,
            **{"branch_sha": None, "follow_up": None, "resumed": False, **mode},
        )

    def _implementation_instructions(self, context: dict[str, Any]) -> str:
        if self.config.kind != SUPERVISE:
            return ""
        bundle = self.service.bound.bundle
        return director_context(bundle, context["director_directives"], context["subgoals"]) + fragment(
            "implementer", bundle, test_policy=context["test_policy"]
        )

    def _forge_account(self) -> dict[str, str]:
        config = self.config
        return {
            "token": self.token,
            "host": config.forgejo_url,
            "repo": config.repo,
            "user": config.login,
            "name": config.author_name,
            "email": config.author_email,
        }

    async def _repair(self, span: Span, judged_sha: str, slot: int, now: datetime) -> dict[str, Any]:
        config, policy = self.config, self.config.policy
        pending = self.service.stopping | self.service.unreleased
        if any(
            case.activation_id in pending
            for task in self._wip_spans(span)
            for case in self.cases.for_span(config.id, task)
        ):
            return {"activation_id": None, "reason": "waiting for the earlier repair's workspace to be saved"}
        bound = self.service.bound
        strategy = bound.mend_strategy
        actor_binding = self.role
        phase_handoff = None
        phase1_prompt_prefix = ""
        if strategy != "heavy":
            finisher = bound.actors.get("finisher")
            if finisher is None:
                return {"activation_id": None, "reason": f"strategy {strategy} requires a bound finisher"}
            planning = strategy == "plan_light"
            if planning:
                if "planner" in bound.actors:
                    actor_binding = "planner"
                phase1_prompt_prefix = PLAN_PHASE_PREFIX
            phase_handoff = PhaseHandoff(
                mode="plan" if planning else "first_write",
                target_provider=finisher["provider"],
                target_model=finisher["model"],
                target_thinking=finisher["thinking"],
                continuation_prompt=PLAN_CONTINUATION_PROMPT if planning else PREWALK_CONTINUATION_PROMPT,
                phase1_tools=(
                    tuple(tool for tool in profile_for(self.role).tools if tool not in {"edit", "write"})
                    if planning else None
                ),
                phase1_readonly_workspace=planning,
            )
        # The head the mender starts from is the forge's, which may be ahead of the one midden judged.
        trunk_sha = self.checkout.fetch_ref(self.base(span))
        name = branch(span, policy)
        self.service.workspace(slot, trunk_sha, role=self.role, branch=name)
        worktree = self.checkout.prepare_slot(slot, trunk_sha)
        # A branch left by an attempt that opened no pull request: this one starts from the head,
        # and is told where the forge's copy is so its push can replace it knowingly.
        self.checkout.drop_branch(name)
        context = self._context(span, name, trunk_sha, judged_sha, branch_sha=self.checkout.remote_branch(name))
        attempt = len(self.cases.for_span(config.id, span.id)) + 1
        activation_id = self.service.activation_id("mn", span.id, trunk_sha, attempt)
        reason = await self.service.launch(
            activation_id=activation_id,
            task_ref=f"span:{span.id}@{trunk_sha}",
            tasking=f"Repair {span.label} (flake span {span.id})",
            root_id=self._assignment_of(span.id).root_id,
            causes=(branch_cause(config.repo_key, name),),
            worktree=worktree,
            context=context,
            now=now,
            record=lambda **packet: self.cases.start_case(
                activation_id=activation_id,
                watch_id=config.id,
                span=span.id,
                label=span.label,
                branch=name,
                trunk_sha=trunk_sha,
                attempt=attempt,
                slot=slot,
                now=now,
                **packet,
            ),
            forge=self._forge_account(),
            role=self.role,
            test_policy=context["test_policy"],
            test_base=trunk_sha,
            actor_binding=actor_binding,
            phase_handoff=phase_handoff,
            phase1_prompt_prefix=phase1_prompt_prefix,
            prompt_prefix=self._implementation_instructions(context)
            + ("" if "wip" in bound.inputs[actor_binding] else context["wip"]),
        )
        if reason:
            return {"activation_id": None, "reason": reason}
        return {"activation_id": activation_id, "reason": f"repair started in slot {slot}"}

    def plan_pull_root(self, span: Span, pr: PullRequest) -> str | None:
        config = self.config
        root = self.service.web_store.envelopes.pull_root(config.repo_key, config.repo, pr)
        return root if root is not None else self._assignment_of(span.id).root_id

    async def _follow_up(self, span: Span, decision: MendDecision, slot: int, now: datetime) -> dict[str, Any]:
        config = self.config
        if self.service.store.pull_held(config.repo_key, decision.pr):
            return {"activation_id": None, "reason": "pull request held by another activation"}
        pr = self.forgejo.pull(decision.pr)
        if pr.state != "open" or pr.merged:
            return {"activation_id": None, "reason": "pull request closed during the sweep"}
        if pr.number != decision.pr or pr.head_sha != decision.head_sha:
            return {"activation_id": None, "reason": "head moved during the sweep"}
        if (
            not self._is_repair(pr, {self.base(span)})
            or pr.head_repo != config.repo
            or pr.base_repo != config.repo
            or pr.head_ref in {pr.base_ref, config.trusted_ref}
        ):
            return {"activation_id": None, "reason": "pull request is outside this mender's write scope"}
        if holds_pull(pr, now=now, policy=config.policy):
            return {"activation_id": None, "reason": "pull request held in the forge"}
        reviews = self.forgejo.reviews(pr.number)
        review_triggered = "changes_requested" in decision.needs
        if review_triggered and not any(
            review.state == "REQUEST_CHANGES" and review.user != config.policy.author_login
            for review in self._verdicts(pr, reviews)
        ):
            return {"activation_id": None, "reason": "no applicable change request remains on the live patch"}
        root = self.cases.latest_session(config.id, span.id, decision.pr)
        if root and await self.service.alive(root):
            if not await self.service.stop(root):
                self.service.stopping.add(root)
            return {"activation_id": None, "reason": f"{decision.reason}; waiting for its repair session to stop"}
        fetched = fetch_pull(self.checkout, pr, config.trusted_ref)
        if fetched.head_sha != pr.head_sha or (review_triggered and fetched.base_sha != pr.base_sha):
            return {"activation_id": None, "reason": "head or reviewed base moved during the sweep"}
        # An execution pin can decline a restack, not create the authority to do one.
        automatic = bool(config.rebase and config.rebase.automatic)
        admitted = (
            config.rebase is not None
            and (automatic or decision.requested_rebase)
            and fetched.base_sha == pr.base_sha
            and self.rebases.intake(pr, now, lane="managed", span=span.id, requested=decision.requested_rebase)
        )

        def route(*, restack_unavailable: bool = False) -> MendDecision:
            return self._execute(
                "execute_follow_up", span.id, now,
                needs=list(decision.needs), requested=decision.requested_rebase,
                admitted=admitted, automatic=automatic, restack_unavailable=restack_unavailable,
                pr=pr.number, head_sha=pr.head_sha, base_sha=fetched.base_sha, reason=decision.reason,
            )

        effect = route()
        if self.service.store.pull_held(config.repo_key, pr.number):
            return {"activation_id": None, "reason": "pull request held by another activation"}
        if effect.action == "start_restack":
            if not admitted:
                return {"activation_id": None, "reason": "rebase request is stale, deferred, or already handled"}
            if self._is_managed(span.id):
                fetched = self.rebases.with_fork(pr, fetched, now)
            result = await self.rebases.start(span, pr, fetched, slot, now, explicit=decision.requested_rebase)
            if result is not None:
                return result
            effect = route(restack_unavailable=True)
        if effect.action != "start_follow_up":
            return {"activation_id": None, "reason": effect.reason}
        if effect.visible_hold and pr.wip:
            # The execution pin, not the config default, owns the actual hold intent.
            reason = self._draft_reason(pr.number)
            self.cases.park_draft(config.id, span.id, pr.number, reason, now, wake=config.kind == SUPERVISE)
            return {"activation_id": None, "reason": reason}
        if self.service.store.pull_held(config.repo_key, pr.number):
            return {"activation_id": None, "reason": "pull request held by another activation"}
        self.service.workspace(slot, pr.head_sha, role=self.role, branch=pr.head_ref)
        worktree = self.checkout.prepare_slot(slot, pr.head_sha)
        self.checkout.drop_branch(pr.head_ref)
        reviews = [review for review in reviews if review.user != config.login and self._review_applies(pr, review)]
        ci_state, contexts = self.forgejo.ci(pr.head_sha)
        saved = self.service.saved_session(root)
        triage = self._ci_triage.get((pr.number, pr.head_sha))
        context = self._context(
            span,
            pr.head_ref,
            fetched.trusted_sha,
            span.open_sha,
            resumed=bool(saved),
            follow_up={
                "pr": pr.number,
                "visible_hold": effect.visible_hold,
                "url": pr.html_url,
                "title": pr.title,
                "head_sha": pr.head_sha,
                "base_sha": fetched.base_sha,
                "merge_base": fetched.merge_base,
                "needs": list(decision.needs),
                "mergeable": not self.rebases.has_conflict(pr),
                "ci_state": ci_state,
                "ci_contexts": contexts[:24],
                **(
                    {"failed_targets": list(triage.failed_targets), "ci_triage": triage.summary}
                    if triage and triage.failed_targets
                    else {}
                ),
                "rebase": self.rebases.escalation(pr, fetched.base_sha),
                "reviews": [
                    {
                        "user": r.user,
                        "state": r.state,
                        "commit_id": r.commit_id,
                        "at_head": r.commit_id == pr.head_sha,
                        "body": r.body[:6000],
                    }
                    for r in reviews[-6:]
                ],
            },
        )
        attempt = len(self.cases.for_span(config.id, span.id)) + 1
        activation_id = self.service.activation_id("mn", span.id, pr.head_sha, attempt)
        reason = await self.service.launch(
            activation_id=activation_id,
            task_ref=f"span:{span.id}@{pr.head_sha}",
            tasking=f"Follow up #{pr.number}: {span.label} (flake span {span.id})",
            root_id=self.plan_pull_root(span, pr),
            causes=(pull_cause(config.repo_key, pr.number),),
            worktree=worktree,
            context=context,
            now=now,
            resume=(root, saved) if saved else None,
            hold_pull=pr.number,
            visible_hold=pr if effect.visible_hold else None,
            record=lambda **packet: self.cases.start_case(
                activation_id=activation_id,
                watch_id=config.id,
                span=span.id,
                label=span.label,
                branch=pr.head_ref,
                trunk_sha=fetched.trusted_sha,
                attempt=attempt,
                slot=slot,
                now=now,
                kind="follow_up",
                pr=pr.number,
                head_sha=pr.head_sha,
                needs=decision.needs,
                session_root=root if saved else "",
                **packet,
            ),
            forge=self._forge_account(),
            role=self.role,
            actor_binding="finisher" if "finisher" in self.service.bound.actors else None,
            prompt_prefix=self._implementation_instructions(context)
            + (
                f"CI triage failed targets: {', '.join(triage.failed_targets[:8])}.\n\n"
                if triage and triage.failed_targets
                else ""
            ),
            test_policy=context["test_policy"],
            test_base=fetched.head_sha,
            test_target=fetched.base_sha,
        )
        if reason:
            return {"activation_id": None, "reason": reason}
        how = "continuing its repair session" if saved else "in a fresh session"
        return {"activation_id": activation_id, "reason": f"follow-up on #{pr.number} started in slot {slot}, {how}"}

    # -- what becomes of an outcome ------------------------------------------

    async def deliver(self, case: Any, repair: dict[str, Any], now: datetime) -> dict[str, Any]:
        if case.kind == REBASE:
            return await self.rebases.collect(case, repair, repair["summary"], now)
        if case.kind == "follow_up":
            return await self._collect_follow_up(case, repair, repair["summary"], now)
        if repair["outcome"] == "no_fix":
            return await self.service.close(case.activation_id, "no_fix", now, detail=repair["summary"])
        try:
            pr = self.forgejo.pull(repair["pr"])
        except ForgejoError as exc:
            # Left running: the outcome is durable and the next tick asks the forge again.
            return {"activation_id": case.activation_id, "state": "running", "detail": str(exc)[:300]}
        wrong = (
            "it was opened by " + pr.author
            if pr.author != self.config.login
            else "it targets " + pr.base_ref
            if pr.base_ref != self._base_of(case)
            else "it is closed"
            if pr.state != "open" and not pr.merged
            else ""
        )
        if wrong:
            return await self.service.close(
                case.activation_id, "failed", now, detail=f"#{pr.number} is not this repair: {wrong}"
            )
        if pr.head_ref == case.branch:
            self._register_repair_pr(case, pr)
        return await self.service.close(
            case.activation_id, "opened", now, pr=pr.number, pr_url=pr.html_url, detail=repair["summary"]
        )

    def _register_repair_pr(self, case: Any, pr: PullRequest) -> None:
        web, config = self.service.web_store, self.config
        if pr.head_repo != config.repo or pr.base_repo != config.repo:
            return
        if web.q.pr_owner(repo=config.repo_key, pr_number=pr.number) is None:
            # Publish ownership and its original assignment in one claim. The task's
            # mutable PR field is for workflow bookkeeping, not assignment provenance.
            origin_task = self._assignment_of(case.span).origin_task
            web.register_pr_ownership(config.repo_key, pr, config.id, origin_task=origin_task)

    def _base_of(self, case: Any) -> str:
        """The base a case's repair was to be opened against. An item source whose items name
        their own bases says which, durably: a case may be collected before any sweep has run."""
        return self._assignment_of(case.span).base_ref or self.config.trusted_ref

    async def _collect_follow_up(
        self, case: Any, repair: dict[str, Any] | None, detail: str, now: datetime,
    ) -> dict[str, Any]:
        outcome = repair["outcome"] if repair is not None else None
        # A follow-up has no authority to report a different pull request.
        if outcome == "pull_request" and repair["pr"] != case.pr:
            return await self.service.close(
                case.activation_id, "failed", now, detail=f"a follow-up on #{case.pr} reported #{repair['pr']}"
            )
        pr, forge_error = None, ""
        try:
            pr = self.forgejo.pull(case.pr)
        except ForgejoError as exc:
            forge_error = str(exc)[:300]
        effect = self._execute(
            "follow_up_result", case.span, now,
            pr=case.pr, head_sha=case.head_sha, outcome=outcome, abandoned=repair is None, summary=detail,
            forge_error=forge_error,
            pull={"state": pr.state, "merged": pr.merged, "head_sha": pr.head_sha} if pr is not None else None,
        )
        if not effect.action:
            return {"activation_id": case.activation_id, "state": "running", "detail": effect.reason}
        return await self.service.close(case.activation_id, effect.turn, now, detail=effect.reason)

    async def abandoned(self, case: Any, now: datetime, detail: str) -> dict[str, Any]:
        """A mender that stopped without an outcome may still have done the work: the
        forge says whether a pull request stands on its branch, or moved."""
        if case.kind == REBASE:
            return await self.rebases.collect(case, None, detail, now)
        if case.kind == "follow_up":
            return await self._collect_follow_up(case, None, detail, now)
        try:
            found = [
                pr
                for pr in self.forgejo.open_pulls()
                if self._is_repair(pr, {self._base_of(case)}) and pr.head_ref == case.branch
            ]
        except ForgejoError:
            found = []
        if found:
            pr = found[-1]
            self._register_repair_pr(case, pr)
            return await self.service.close(
                case.activation_id,
                "opened",
                now,
                pr=pr.number,
                pr_url=pr.html_url,
                detail=f"pull request found on the forge; {detail}",
            )
        return await self.service.close(case.activation_id, "failed", now, detail=detail)
