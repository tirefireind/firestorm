"""Verify a Forgejo commit-by-commit merge rejection without publishing a rebase."""

from __future__ import annotations

from pathlib import Path
from tempfile import TemporaryDirectory
from typing import TYPE_CHECKING

from firestorm.watch.checkout import CheckoutError
from firestorm.watch.forgejo import ForgejoError, ForgejoMergeRebaseConflict, PullRequest
from firestorm.watch.rebase import GitRebase

if TYPE_CHECKING:
    from firestorm.watch.review import Reviewing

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


def verify_merge_conflict(watch: Reviewing, pr: PullRequest, rejection: ForgejoMergeRebaseConflict) -> bool:
    """Require the exact rejected commit to stop on unmerged paths in scratch Git."""
    try:
        return _replay_stops_at(watch, pr, rejection.commit_sha)
    except (CheckoutError, ForgejoError, OSError, ValueError):
        return False  # Unavailable evidence is not a conflict.
