"""Gather pinned review evidence and check snapshots before acting on published reviews."""

from __future__ import annotations

import json
import os
import re
import stat
from pathlib import Path
from typing import Any

from firestorm.plugins.forgejo import ForgejoError, PullRequest, Review
from firestorm.plugins.git import CheckoutError
from firestorm.watch.pull_checkout import fetch_pull, pull_merges_cleanly

_PUBLICATION = re.compile(r"^<!-- firestorm-workflow:([a-f0-9]{32}|[a-f0-9]{64}) -->$", re.MULTILINE)
_MAX_SLICE_ROWS = 32


def excerpt(text: str, *, max_bytes: int, max_lines: int | None = None) -> str:
    encoded = text.encode()
    prefix = encoded[:max_bytes].decode(errors="ignore")
    lines = prefix.splitlines(keepends=True)
    if len(encoded) > max_bytes or (max_lines is not None and len(lines) > max_lines):
        return "".join(lines[:max_lines]).rstrip("\n") + "\n[Output truncated]"
    return prefix.rstrip("\n")


def _plan_specs(plan: Path, refs: set[str]) -> dict[str, dict[str, str]]:
    """Read only the named queue specs, not item status, activity, or the rows inventory."""
    if not refs:
        return {}
    specs: dict[str, dict[str, str]] = {}
    try:
        # The job's writable plan home must not redirect the host to another job's data.
        def open_plan(path: str, flags: int) -> int:
            return os.open(path, flags | os.O_NOFOLLOW | os.O_NONBLOCK)

        with open(plan, "rb", opener=open_plan) as stream:
            if not stat.S_ISREG(os.fstat(stream.fileno()).st_mode):
                return {}
            limit = 1024 * 1024
            while line := stream.readline(limit):
                if not line.endswith(b"\n"):
                    # Ignore an oversized event or an incomplete append. Do not parse its tail.
                    while line and not line.endswith(b"\n"):
                        line = stream.readline(limit)
                    continue
                try:
                    event = json.loads(line)
                    if not isinstance(event, dict) or event.get("event") != "queued":
                        continue
                    item = event.get("item", event.get("id"))
                    if not isinstance(item, str) or item not in refs:
                        continue
                except ValueError:
                    continue
                spec = specs.setdefault(item, {"item": excerpt(item, max_bytes=256), "note": "", "done": ""})
                note, done = event.get("note"), event.get("done", event.get("done-criteria"))
                for field, value in (("note", note), ("done", done)):
                    if isinstance(value, str):
                        spec[field] = excerpt(value, max_bytes=1500)
    except OSError:
        return {}
    return specs


def capture_task_plan(plan: Path, item: str, root_id: str | None, brief: str) -> dict[str, Any]:
    """Freeze the assigner's plan selection at task creation, before handing it to a worker.

    The live plan home is shared with the worker. The reviewer may read the resulting
    dispatcher-owned task record, never the live plan or timestamps written into it.
    """
    root_ref = (root_id or "").removeprefix("plan:")
    # Prefer explicit slice, then causal root, then deliberate references in the brief.
    # Ordinary words can collide with a plan ID; do not guess among multiple bare matches.
    brief = excerpt(brief, max_bytes=2400)
    mentioned = set(re.findall(r"`([^`\s]+)`", brief))
    mentioned.update(re.findall(r"\bplan:([a-zA-Z0-9][a-zA-Z0-9_:/-]*)", brief))
    words = set(re.findall(r"[a-zA-Z0-9][a-zA-Z0-9_-]*", brief))
    refs = {item} if item else ({root_ref} | mentioned | words) - {""}
    matched = _plan_specs(plan, refs)
    selected = set(matched)
    if not item:
        selected = (selected & {root_ref}) or (selected & mentioned) or (selected if len(selected) == 1 else set())
    return {"plan_items": [matched[item] for item in sorted(selected)[:4]], "more_plan_items": len(selected) > 4}


def authoritative_assignment(web: Any, watch: Any, repo: str, pr: int) -> dict[str, Any] | None:
    # Use durable ownership, not an observed branch name, the PR narrative, or current job settings.
    owner = web.q.pr_owner(repo=repo, pr_number=pr)
    if owner is None:
        return None
    job = owner.owner_job_id
    if job.startswith("sv-") and owner.origin_task is None:
        # Older claims cannot distinguish direct storm PRs from task deliveries.
        return {"kind": "unavailable"}
    if owner.origin_task:
        task = watch.q.dispatch_task(watch_id=job, task=owner.origin_task)
        if task is None:
            # A missing origin record does not turn a task assignment into the broader goal.
            return {"kind": "unavailable"}
        # The dispatcher inserts the reservation with the original task. Unlike the
        # live plan or open leases, this record still describes a superseded task.
        bindings = watch.q.assigned_task_slice(
            watch_id=job, task=owner.origin_task, row_limit=_MAX_SLICE_ROWS + 1,
        ).fetchall()
        rows = [binding.row_label for binding in bindings if binding.row_label]
        return {
            "kind": "task",
            "title": excerpt(task.title, max_bytes=512),
            "brief": excerpt(task.brief, max_bytes=2400),
            "slice_item": excerpt(bindings[0].item, max_bytes=240) if bindings else "",
            "slice_rows": [excerpt(row, max_bytes=240) for row in rows[:_MAX_SLICE_ROWS]],
            "more_slice_rows": len(rows) > _MAX_SLICE_ROWS,
            "legacy_plan": task.plan_assignment_json is None,
            "plan_items": [],
            "more_plan_items": False,
            **json.loads(task.plan_assignment_json or "{}"),
        }
    # Known direct storm claims and conversation claims use the immutable job opening.
    # A task later attached to the PR does not provide evidence that it originated it.
    original = web.original_assignment(job)
    return {
        "kind": "job" if original else "unavailable",
        "prompt": excerpt(original, max_bytes=8000) if original else "",
    }


def incremental_review_diff(checkout: Any, old: str, new: str) -> dict[str, str | None] | None:
    """Compare the two pinned commits if Git still has the old object, even after a rewrite."""
    try:
        result = checkout.review_diff(old, new, "stat")
    except (CheckoutError, UnicodeError):
        return None
    if result.returncode != 0:
        return None
    stat = excerpt(result.stdout, max_bytes=16 * 1024, max_lines=120)
    patch = None
    try:
        result = checkout.review_diff(old, new, "patch")
        output = result.stdout
        if result.returncode == 0 and len(output) <= 48 * 1024:
            lines = output.count("\n") + bool(output and not output.endswith("\n"))
            if lines <= 250 and len(output.encode()) <= 48 * 1024:
                patch = output.rstrip("\n")
    except (CheckoutError, UnicodeError):
        pass  # The stat and a command are still useful when a patch cannot be captured inline.
    return {"stat": stat, "patch": patch}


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
    fetched = checkout.local_pull(pr.head_sha, pr.base_sha) or fetch_pull(checkout, pr, trusted_ref)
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
    return True if pr.mergeable else pull_merges_cleanly(checkout, pr, trusted_ref)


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
    if (run_id := workflow_publication_id(review)) and (run := cases.q.review_run_by_id(id=run_id)):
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
