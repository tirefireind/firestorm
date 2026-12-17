"""Verify a Forgejo commit-by-commit merge rejection without publishing a rebase."""

from __future__ import annotations

import logging
from datetime import datetime
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import TYPE_CHECKING

from firestorm.watch.checkout import CheckoutError
from firestorm.watch.forgejo import ForgejoError, ForgejoMergeRebaseConflict, PullRequest
from firestorm.watch.policy import scope
from firestorm.watch.rebase import GitRebase, _pins, shares_open_branch
from firestorm.watch.review_repair import conflict_approval, recorded_rebase_conflict

if TYPE_CHECKING:
    from firestorm.watch.review import Reviewing

log = logging.getLogger(__name__)


def _replay_stops_at(watch: Reviewing, pr: PullRequest, commit_sha: str) -> bool:
    config, checkout = watch.config, watch.checkout
    if not watch.token:
        return False
    account = {
        "token": watch.token, "host": config.forgejo_url, "repo": config.repo, "user": config.login,
        "name": config.login, "email": f"{config.login}@users.noreply",
    }
    url = f"{config.forgejo_url.rstrip('/')}/{config.repo}.git"
    head, base = f"refs/heads/{pr.head_ref}", f"refs/heads/{pr.base_ref}"
    checkout.root.mkdir(parents=True, exist_ok=True, mode=0o700)
    with TemporaryDirectory(prefix="merge-rejection-", dir=checkout.root) as scratch:
        root = Path(scratch)
        git = GitRebase(root, account, isolated=True)
        git.run("init", "--template=", "--initial-branch=unused")
        git.run("check-ref-format", head)
        git.run("check-ref-format", base)
        objects = checkout.repo.resolve() / "objects"
        if objects.is_dir():
            (root / ".git/objects/info/alternates").write_text(f"{objects}\n")
        git.run(
            "fetch", "--no-tags", "--no-recurse-submodules", "--no-auto-maintenance", url,
            f"{head}:refs/heads/pr-head", f"{base}:refs/heads/pr-base", credentials=account,
        )
        if git.run("rev-parse", "pr-head", "pr-base").splitlines() != [pr.head_sha, pr.base_sha]:
            return False
        git.run("checkout", "--detach", pr.head_sha)
        # Model Forgejo's plain rebase, not merge-tree or the repairer's net-tree fallback.
        try:
            git.run(
                "rebase", "--merge", "--no-fork-point", "--no-rebase-merges", "--no-autostash", "--no-update-refs",
                pr.base_sha,
            )
        except CheckoutError:
            return bool(
                git.run("ls-files", "--unmerged", "-z")
                and git.run("rev-parse", "--verify", "REBASE_HEAD").strip() == commit_sha
            )
        return False  # Scratch is discarded even when replay succeeds.


def route_verified_merge_conflict(
    watch: Reviewing, pr: PullRequest, rejection: ForgejoMergeRebaseConflict, owner: str,
    protected: set[str], now: datetime,
) -> bool:
    """Run only after the sweep's scope checks and fenced merge attempt."""
    config, cases, forge, web = watch.config, watch.cases, watch.forgejo, watch.service.web_store
    if not web.is_pr_repair_owner(owner) or recorded_rebase_conflict(cases, config.repo_key, pr):
        return False
    try:
        if not _replay_stops_at(watch, pr, rejection.commit_sha):
            return False
        live = forge.pull(pr.number)
        if _pins(live) != _pins(pr):
            return False
        # Scope can change without either Git pin moving. Reapply the sweep's
        # entry chart before recording ownership or the conflict, or routing repair.
        if scope(
            live,
            now=now,
            policy=config.policy,
            active_hold=cases.pull_held(config.repo_key, live.number),
            chart=watch.service.bound.turn_chart,
        ) is not None:
            return False
        if (
            not watch.auto_rebase.eligible(live, protected, now)
            or watch.repairs.circuit_open(live) or watch.repairs.observe_owner(live) != owner
            or shares_open_branch(live, forge.open_pulls())
            or web.q.active_repair_on_branch(repo=config.repo_key, branch=live.head_ref)
        ):
            return False
        reviews = forge.reviews(live.number)
        _, contexts = forge.ci(live.head_sha)
        approval = conflict_approval(live, config.login, reviews, contexts)
        if (
            not approval or forge.branch_head(live.base_ref) != live.base_sha
            or forge.unprotected_branch_head(live.head_ref) != live.head_sha
        ):
            return False
    except (CheckoutError, ForgejoError, OSError, ValueError):
        return False  # Unavailable evidence is not a conflict.

    # Delivery and later sweeps use the existing repo-wide, exact-pair conflict evidence.
    with cases.db:
        recorded = cases.q.record_merge_replay_conflict(
            repo=config.repo_key, watch_id=config.id, pr=live.number, head_sha=live.head_sha,
            base_sha=live.base_sha, at=now.isoformat(),
            detail=f"Git confirmed the Forgejo merge rebase conflict at {rejection.commit_sha}",
        )
    return bool(recorded) and watch.repairs.route_conflict(live, owner, approval)
