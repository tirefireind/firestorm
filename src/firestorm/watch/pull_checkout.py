"""Authorize Git head fallback only when the forge identifies the head as an origin branch."""

from __future__ import annotations

from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from firestorm.plugins.forgejo import PullRequest
    from firestorm.plugins.git import Fetched, ReviewCheckout


def _origin_head(pr: PullRequest) -> str | None:
    return pr.head_ref if pr.head_repo and pr.head_repo == pr.base_repo else None


def fetch_pull(checkout: ReviewCheckout, pr: PullRequest, trusted_ref: str) -> Fetched:
    return checkout.fetch(pr.number, pr.base_ref, trusted_ref, head_ref=_origin_head(pr), expected_head_sha=pr.head_sha)


def fetch_pull_head(checkout: ReviewCheckout, pr: PullRequest) -> str:
    return checkout.fetch_pull_head(pr.number, head_ref=_origin_head(pr), expected_head_sha=pr.head_sha)


def pull_merges_cleanly(checkout: ReviewCheckout, pr: PullRequest, trusted_ref: str) -> bool | None:
    return checkout.pull_merges_cleanly(
        pr.number, pr.base_ref, trusted_ref,
        base_sha=pr.base_sha, expected_head_sha=pr.head_sha, head_ref=_origin_head(pr),
    )
