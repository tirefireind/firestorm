"""Rebase an owned working ref onto the current trusted head."""

from __future__ import annotations

import hashlib
from dataclasses import dataclass
from datetime import datetime
from functools import cached_property
from pathlib import Path
from typing import Any

from firestorm import storms
from firestorm.bundles.rule_graph import RuleGraph
from firestorm.bundles.runtime import RuleRuntime
from firestorm.plugins.forgejo import ForgejoError, PullRequest
from firestorm.plugins.git import CheckoutError, GitRebase, legacy_refresh_branch

PENDING = frozenset({"queued", "prepared"})
LEGACY_PENDING = frozenset({"prepare", "publish", "review", "policy"})
_HANDOFFS = {
    "request": {"queue": "refresh_queue"},
    "observe": {"missing": "refresh_settle", "landed": "refresh_landed"},
    "repinned": {
        "landed": "refresh_landed",
        "current": "refresh_settle",
        "unrelated": "refresh_settle",
        "queue": "refresh_queue",
    },
    "advance": {"prepare": "refresh_prepare", "publish": "refresh_publish"},
}


@dataclass(frozen=True)
class RetiringResolver:
    activation_id: str
    started_at: str
    slot: int
    kind: str = "trusted_refresh"


class TrustedRefreshes:
    def __init__(self, work: Any) -> None:
        self.work = work
        self.service = work.service
        self.store = self.service.store
        self.q = self.store.q
        self.checkout = work.checkout
        self.forge = work.forgejo

    @property
    def job(self) -> str:
        return self.work.config.id

    @cached_property
    def _policy(self) -> RuleGraph | None:
        bound = getattr(self.service, "bound", None)
        target = getattr(bound, "target", None) or {}
        ref = target.get("attr", {}).get("trusted_ref_refresh")
        return RuleRuntime(bound.bundle).graph(ref) if ref is not None else None

    def _choose(self, phase: str, facts: dict[str, Any], **safe: bool) -> str:
        """Accept a policy request only with host evidence; a handoff is not write authority."""
        if self._policy is None:
            # Older pins had no refresh slot. Keep their original transition order without repinning.
            return next((action for action, allowed in safe.items() if allowed), "wait")
        action, path = self._policy.evaluate([phase, facts], [])
        if action == "wait":
            return action
        if not safe.get(action):
            raise ValueError(f"trusted-ref refresh requested {action!r} without proof at {phase}")
        if effect := _HANDOFFS.get(phase, {}).get(action):
            self._policy.resolve_handoff(path[-1], action, effect)
        return action

    def _rows(self) -> list[Any]:
        return self.q.working_ref_rebases(watch_id=self.job).fetchall()

    def _legacy(self) -> list[Any]:
        return self.q.trusted_refreshes(watch_id=self.job).fetchall()

    def case(self, activation_id: str) -> Any:
        return self.q.trusted_refresh_for_activation(activation_id=activation_id)

    def running(self) -> list[RetiringResolver]:
        return [
            RetiringResolver(row.activation_id, row.started_at, row.slot)
            for row in self._legacy()
            if row.state == "resolving"
        ]

    def _eligible_target(self, target: str) -> bool:
        return (
            target != self.work.config.trusted_ref
            and target in self.work._own_branches()
            and not legacy_refresh_branch(target)
            and self.work._task_of(target) is None
        )

    def _pin(self, target: str, trusted_ref: str) -> tuple[str, str]:
        # Fetch both live refs under their own names before preparing a candidate.
        trusted = self.checkout.fetch_ref(trusted_ref)
        base = self.checkout.fetch_tracked(target)
        return base, trusted

    def _ancestry(self, base: str, trusted: str) -> str:
        common = self.checkout.merge_base(base, trusted)
        if common is None:
            return "unrelated"
        return "current" if common == trusted else "diverged"

    def request(self, target: str) -> str:
        config = self.work.config
        if not self._eligible_target(target):
            raise ValueError("a trusted-ref refresh needs an owned working branch")
        current = self.q.working_ref_rebase(watch_id=self.job, target=target)
        pending = bool(current and current.state in PENDING)
        action = self._choose("admit", {"pending": pending}, pending=pending, inspect=not pending)
        if action == "pending":
            return f"{target} already has a working-branch rebase in flight"
        if action == "inspect":
            base, trusted = self._pin(target, config.trusted_ref)
            ancestry = self._ancestry(base, trusted)
            action = self._choose(
                "request",
                {"ancestry": ancestry},
                current=ancestry == "current",
                unrelated=ancestry == "unrelated",
                queue=ancestry == "diverged",
            )
            if action == "current":
                return f"{target} already contains {config.trusted_ref} at {trusted[:10]}"
            if action == "unrelated":
                raise ValueError(f"{target} has no common history with {config.trusted_ref}")
            if action == "queue":
                self._queue(target, config.trusted_ref, base, trusted)
                return f"queued rebase of {target} at {base[:10]} onto {config.trusted_ref} at {trusted[:10]}"
        return f"trusted-ref refresh deferred for {target}"

    def _queue(self, target: str, trusted_ref: str, base: str, trusted: str) -> Any:
        with self.store.db:
            self.q.queue_working_ref_rebase(
                watch_id=self.job, target=target, trusted_ref=trusted_ref, base_sha=base, trusted_sha=trusted
            )
        return self.q.working_ref_rebase(watch_id=self.job, target=target)

    def pending(self) -> list[str]:
        return [
            f"Working-branch rebase of {row.target} onto {row.trusted_ref} at {row.trusted_sha[:10]}: {row.state}"
            for row in self._rows()
            if row.state in PENDING
        ]

    def _finish(self, row: Any, state: str, detail: str, now: datetime) -> None:
        with self.q.transaction(mode="IMMEDIATE") as tx:
            tx.finish_working_ref_rebase(watch_id=self.job, target=row.target, state=state, detail=detail)
            tx.insert_dispatch_event(watch_id=self.job, at=now.isoformat(), text=detail, ambient=0, plan_root_id=None)

    def _git(self, path: Path) -> GitRebase:
        return GitRebase(path, self.work.tasks._forge_account(), skip_lfs=True)

    def _ref(self, row: Any) -> str:
        key = hashlib.sha256(f"{self.job}\0{row.target}\0{row.base_sha}\0{row.trusted_sha}".encode()).hexdigest()[:24]
        return f"refs/firestorm/working-rebase/{key}"

    def _prepare(self, row: Any, now: datetime) -> Any:
        ref = self._ref(row)
        git = self._git(self.checkout.repo)
        git.run("update-ref", f"{ref}/original", row.base_sha)
        git.run("update-ref", f"{ref}/trusted", row.trusted_sha)
        path = self.work.root / "working-rebase" / ref.rsplit("/", 1)[1]
        # A crash during Git or before the prepared receipt only leaves this detached checkout.
        self.checkout.remove_worktree(path)
        try:
            path = self.checkout.checkout_at(path, row.base_sha, skip_lfs=True)
            replay = self._git(path)
            try:
                candidate = replay.linear_candidate(row.trusted_sha)
            except CheckoutError as exc:
                conflicts = replay.paths("--diff-filter=U")
                detail = f"conflicts in {', '.join(sorted(conflicts))}" if conflicts else str(exc)
                self._finish(row, "blocked", f"Rebase of {row.target} stopped at {detail[:430]}.", now)
                return None
            original = f"{row.trusted_sha}..{row.base_sha}"
            if git.run("rev-list", "--merges", "--max-count=1", original).strip():
                # A prior merge may contain manual resolutions that default rebase drops.
                # Check the combined tree before letting that history become linear.
                expected, conflicts = self.checkout.combined_tree(row.base_sha, row.trusted_sha)
                if conflicts or git.run("rev-parse", f"{candidate}^{{tree}}").strip() != expected:
                    self._finish(
                        row,
                        "blocked",
                        f"Rebase of {row.target} needs its earlier merge resolutions reconciled before publication.",
                        now,
                    )
                    return None
            git.run("update-ref", f"{ref}/candidate", candidate)
            with self.store.db:
                self.q.prepare_working_ref_rebase(watch_id=self.job, target=row.target, candidate=candidate)
            return self.q.working_ref_rebase(watch_id=self.job, target=row.target)
        finally:
            self.checkout.remove_worktree(path)

    def _push(self, row: Any) -> None:
        account = self.work.tasks._forge_account()
        branch = f"refs/heads/{row.target}"
        self._git(self.checkout.repo).run(
            "push",
            "--no-verify",
            f"--force-with-lease={branch}:{row.base_sha}",
            f"{account['host'].rstrip('/')}/{account['repo']}.git",
            f"{row.candidate}:{branch}",
            credentials=account,
        )

    def _observed_new_head(self, row: Any, actual: str, now: datetime) -> None:
        rebases = self.work.tasks.rebases
        rebases.observe(row.target, row.base_sha, now)
        rebases.observe(row.target, actual, now)
        self._finish(
            row,
            "landed",
            f"Firestorm rebased {row.target} from {row.base_sha[:10]} onto {row.trusted_ref} "
            f"at {row.trusted_sha[:10]}. New head {actual[:10]}. "
            "The existing integration pull request follows this branch. Apply its normal review and CI to the new head.",
            now,
        )

    def _advance(self, row: Any, now: datetime) -> bool:
        # True means the working ref changed and this sweep's child PR bases can be stale.
        if not self._eligible_target(row.target) or row.trusted_ref != self.work.config.trusted_ref:
            self._finish(
                row, "blocked", f"Trusted-ref refresh no longer owns {row.target} or its trusted ref changed.", now
            )
            return False
        base = self.forge.branch_head(row.target)
        trusted = self.forge.branch_head(row.trusted_ref)
        refs_present = bool(base and trusted)
        candidate_is_head = refs_present and row.state == "prepared" and base == row.candidate
        pins_match = (base, trusted) == (row.base_sha, row.trusted_sha)
        action = self._choose(
            "observe",
            {"refs_present": refs_present, "candidate_is_head": candidate_is_head, "pins_match": pins_match},
            missing=not refs_present,
            landed=candidate_is_head,
            repin=refs_present and not candidate_is_head and not pins_match,
            pinned=refs_present and not candidate_is_head and pins_match,
        )
        if action == "missing":
            self._finish(row, "blocked", f"Rebase of {row.target} needs both working and trusted refs to exist.", now)
            return False
        if action == "landed":
            # The exact pinned update may have succeeded before the dispatcher heard the response.
            self._observed_new_head(row, base, now)
            return True
        if action == "wait":
            return False
        if action == "repin":
            base, trusted = self._pin(row.target, row.trusted_ref)
            candidate_in_head = (
                row.state == "prepared"
                and bool(row.candidate)
                and self.checkout.merge_base(row.candidate, base) == row.candidate
            )
            ancestry = None if candidate_in_head else self._ancestry(base, trusted)
            action = self._choose(
                "repinned",
                {"candidate_in_head": candidate_in_head, "ancestry": ancestry},
                landed=candidate_in_head,
                current=ancestry == "current",
                unrelated=ancestry == "unrelated",
                queue=ancestry == "diverged",
            )
            if action == "landed":
                self._observed_new_head(row, base, now)
                return True
            if action == "current":
                self._finish(
                    row, "contained", f"{row.target} already contains {row.trusted_ref} at {trusted[:10]}", now
                )
                return True
            if action == "unrelated":
                self._finish(row, "blocked", f"{row.target} has no common history with {row.trusted_ref}.", now)
                return False
            if action == "wait":
                return False
            row = self._queue(row.target, row.trusted_ref, base, trusted)
        action = self._advance_action(row)
        if action == "prepare":
            row = self._prepare(row, now)
            if row is None:
                return False
            action = self._advance_action(row)
        if action != "publish":
            return False
        if (
            self.forge.branch_head(row.target) != row.base_sha
            or self.forge.branch_head(row.trusted_ref) != row.trusted_sha
        ):
            return True  # A later sweep will fetch the new heads and prepare again.
        job = self.service.web_store.job(self.job)
        if not job or job["state"] in (*storms.HELD, storms.DONE):
            return False
        # Keep the original base available to the lineage-aware restacker across lost acknowledgements.
        self.work.tasks.rebases.observe(row.target, row.base_sha, now)
        self._push(row)
        if self.forge.branch_head(row.target) == row.candidate:
            self._observed_new_head(row, row.candidate, now)
        return True

    def _advance_action(self, row: Any) -> str:
        queued = row.state == "queued"
        return self._choose(
            "advance", {"queued": queued}, prepare=queued, publish=row.state == "prepared" and bool(row.candidate)
        )

    def waiting_for_base(self, pull: PullRequest) -> bool:
        row = self.q.working_ref_rebase(watch_id=self.job, target=pull.base_ref)
        return bool(
            row
            and row.state == "landed"
            and pull.base_sha == row.base_sha
            and self.forge.branch_head(pull.base_ref) != pull.base_sha
        )

    async def sweep(self, pulls: dict[int, PullRequest], now: datetime) -> set[str]:
        await self._retire_legacy(pulls, now)
        changed = set()
        for row in self._rows():
            if row.state not in PENDING:
                continue
            try:
                if self._advance(row, now):
                    changed.add(row.target)
            except (CheckoutError, ForgejoError, OSError) as exc:
                # If compare-and-swap or its response raced, keep the prepared receipt.
                # The next sweep reads the live ref before deciding whether to push.
                changed.add(row.target)
                detail = f"Rebase of {row.target} is waiting for a verified publication: {exc}"[:600]
                if not any(event.text == detail for event in self.work.records.events(self.job)):
                    self.work.records.event(self.job, detail, now)
        return changed

    async def _retire_legacy(self, pulls: dict[int, PullRequest], now: datetime) -> None:
        by_ref = {pr.head_ref: pr for pr in pulls.values() if pr.state == "open"}
        for row in self._legacy():
            if row.state not in LEGACY_PENDING:
                continue
            pr = pulls.get(row.pr) if row.pr else by_ref.get(row.branch)
            if self._legacy_duplicate(row, pr):
                detail = f"Firestorm retired its generated merge refresh #{pr.number} from automatic landing."
            elif pr and pr.state == "open":
                detail = f"Firestorm retired the legacy refresh record for #{pr.number}. Its pull request has separate edits."
            else:
                detail = "the retired merge refresh can no longer publish"
            if row.activation_id and self.q.held_resources(activation_id=row.activation_id).fetchall():
                await self.service.close(row.activation_id, "retired", now, detail=detail)
            else:
                self.finish_resolver(row, detail, now)

    def _legacy_duplicate(self, row: Any, pr: PullRequest | None) -> bool:
        config = self.work.config
        return bool(
            pr
            and pr.state == "open"
            and not pr.merged
            and legacy_refresh_branch(row.branch)
            and pr.head_ref == row.branch
            and pr.base_ref == row.target
            and pr.head_repo == pr.base_repo == config.repo
            and pr.author == config.login
            and pr.head_sha == (row.published or row.candidate)
            and pr.title == f"Merge {row.trusted_ref} into {row.target}"
            and pr.body.startswith(
                f"Review the pinned merge of working parent `{row.base_sha}` and trusted parent `{row.trusted_sha}`."
            )
        )

    def finish_resolver(self, row: Any, detail: str, now: datetime) -> None:
        with self.store.db:
            self.q.retire_trusted_refresh(id=row.id, detail=detail[:600], retired_at=now.isoformat())

    async def collect(self, case: RetiringResolver, _answer: dict[str, Any], now: datetime) -> dict[str, Any]:
        return await self.service.close(
            case.activation_id, "retired", now, detail="the retired merge refresh can no longer publish"
        )
