"""Check reviewed snapshots before acting on a published review."""

from __future__ import annotations

import json
import re
from typing import Any

from firestorm.watch.checkout import CheckoutError
from firestorm.watch.forgejo import ForgejoError, PullRequest, Review

_PUBLICATION = re.compile(r"^<!-- firestorm-workflow:([a-f0-9]{32}|[a-f0-9]{64}) -->$", re.MULTILINE)


def workflow_publication_id(review: Review) -> str | None:
    # Firestorm appends its marker after the generated review body.
    markers = _PUBLICATION.findall(review.body)
    return markers[-1] if markers else None


def legacy_base_matches(pr: PullRequest, case: Any, checkout: Any, trusted_ref: str) -> bool:
    if (pr.base_ref, pr.head_sha) != (case.base_ref, case.head_sha):
        return False
    if pr.base_sha == case.base_sha:
        return True
    try:
        return base_advance_matches(pr, case.base_sha, case.patch_base_sha, checkout, trusted_ref) is True
    except (CheckoutError, ForgejoError):
        return False


def _patch_base(pr: PullRequest, checkout: Any, trusted_ref: str) -> str:
    fetched = checkout.local_pull(pr.head_sha, pr.base_sha) or checkout.fetch(pr.number, pr.base_ref, trusted_ref)
    if (fetched.head_sha, fetched.base_sha) != (pr.head_sha, pr.base_sha):
        raise CheckoutError("pull request moved while checking the review snapshot")
    return fetched.merge_base


def reviewed_patch_changed(
    pr: PullRequest,
    base_sha: str,
    patch_base_sha: str | None,
    checkout: Any,
    trusted_ref: str,
) -> bool:
    """At the same head, only cancel for a verified change of the pinned patch endpoint."""
    if not pr.base_sha or pr.base_sha == base_sha:
        return False
    return patch_endpoint_matches(pr, base_sha, patch_base_sha, checkout, trusted_ref) is False


def patch_endpoint_matches(
    pr: PullRequest,
    base_sha: str,
    patch_base_sha: str | None,
    checkout: Any,
    trusted_ref: str,
) -> bool | None:
    """Separate proof of the same reviewed patch from a failed observation.

    This authorizes at most a technical review, not repair, acceptance or integration.
    Those paths separately require stronger base compatibility.
    """
    try:
        old_fork = patch_base_sha or checkout.merge_base(base_sha, pr.head_sha)
        return _patch_base(pr, checkout, trusted_ref) == old_fork if old_fork else None
    except (CheckoutError, ForgejoError):
        return None


def base_advance_matches(
    pr: PullRequest,
    reviewed_base_sha: str,
    patch_base_sha: str | None,
    checkout: Any,
    trusted_ref: str,
) -> bool | None:
    """At the same head, prove that the base advanced without changing the reviewed patch."""
    live_patch_base = _patch_base(pr, checkout, trusted_ref)
    # Older legacy cases only pinned the target tip. Reconstruct the old patch from its immutable commits.
    reviewed_patch_base = patch_base_sha or checkout.merge_base(reviewed_base_sha, pr.head_sha)
    if (
        live_patch_base != reviewed_patch_base
        or checkout.merge_base(reviewed_base_sha, pr.base_sha) != reviewed_base_sha
    ):
        return False
    return True if pr.mergeable else checkout.pull_merges_cleanly(pr, trusted_ref)


def _carried_approval_matches(
    pr: PullRequest, review: Review, reviewed_patch_base: str | None, cases: Any, checkout: Any, trusted_ref: str,
    *, repo_key: str, equivalent_heads: set[str] | frozenset[str],
) -> bool:
    if review.state != "APPROVED" or review.commit_id not in equivalent_heads or not reviewed_patch_base:
        return False
    # A rebase can preserve its input patch without preserving the patch the reviewer saw.
    # Prove the endpoints without assuming the old target tip is an ancestor of the new one.
    live_patch_base = _patch_base(pr, checkout, trusted_ref)
    if cases.q.equivalent_review_patch(
        repo_key=repo_key, pr=pr.number, head_sha=pr.head_sha, patch_base_sha=live_patch_base,
        reviewed_head_sha=review.commit_id, reviewed_patch_base_sha=reviewed_patch_base,
    ):
        return True
    # Old publications may have head-only proof. Require full Git patch equality in that case.
    return checkout.review_patches_match((reviewed_patch_base, review.commit_id), (live_patch_base, pr.head_sha))


def review_base_matches(
    pr: PullRequest, review: Review, cases: Any, checkout: Any, trusted_ref: str,
    *, repo_key: str, equivalent_heads: set[str] | frozenset[str] = frozenset(),
) -> bool:
    """Native verdicts have no Firestorm snapshot; known publications must still apply."""
    if (run_id := workflow_publication_id(review)) and (run := cases.q.workflow_run_by_id(id=run_id)):
        if (run.pr, run.head_sha) == (pr.number, review.commit_id):
            event = json.loads(run.event_json)
            if event.get("pr", {}).get("base_repo") in (None, pr.base_repo):
                if run.base_ref != pr.base_ref or run.state == "stale":
                    return False
                if event.get("acceptance_required"):
                    return (run.head_sha, run.base_sha) == (pr.head_sha, pr.base_sha)
                patch = event.get("change", {}).get("patch") or {}
                reviewed_patch_base = patch.get("from_sha")
                if run.head_sha == pr.head_sha:
                    return run.base_sha == pr.base_sha or (
                        bool(reviewed_patch_base)
                        and base_advance_matches(pr, run.base_sha, reviewed_patch_base, checkout, trusted_ref) is True
                    )
                return _carried_approval_matches(
                    pr, review, reviewed_patch_base, cases, checkout, trusted_ref,
                    repo_key=repo_key, equivalent_heads=equivalent_heads,
                )
    for case in cases.q.review_cases_for_publication(
        pr=pr.number, head_sha=review.commit_id, review_id=review.id, review_url=review.html_url,
    ):
        if pr.head_sha == case.head_sha:
            if not legacy_base_matches(pr, case, checkout, trusted_ref):
                return False
        else:
            if pr.base_ref != case.base_ref:
                return False
            # Older cases only recorded the target tip. Reconstruct the original patch if its commits remain local.
            patch_base_sha = case.patch_base_sha or checkout.merge_base(case.base_sha, case.head_sha)
            if not _carried_approval_matches(
                pr, review, patch_base_sha, cases, checkout, trusted_ref,
                repo_key=repo_key, equivalent_heads=equivalent_heads,
            ):
                return False
    return True
