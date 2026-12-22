"""Dispatcher-owned recycling of terminal conversation workspaces."""

from __future__ import annotations

import asyncio
import json
import logging
import math
import os
import shutil
import stat
import tempfile
from collections.abc import Collection, Mapping
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from firestorm.plugins.agent import worktree_conversation_modes
from firestorm.plugins.git import CheckoutError, ReviewCheckout

log = logging.getLogger(__name__)


def seconds(environ: Mapping[str, str], name: str, default: float) -> float:
    try:
        value = float(environ.get(name, str(default)))
        if math.isfinite(value) and value >= 0:
            return value
    except ValueError:
        pass
    raise ValueError(f"{name} must be a finite, nonnegative number of seconds")


def _safe_id(value: str) -> str:
    if not value or Path(value).name != value or value in {".", ".."}:
        raise ValueError("invalid workspace ID")
    return value


def remove_scratch_tree(path: Path) -> None:
    """Remove disposable output, including Bazel's read-only directories."""
    def writable(function: Any, name: str, exc: BaseException) -> None:
        entry = Path(name)
        parent = entry.parent
        if not isinstance(exc, PermissionError) or function not in (os.unlink, os.rmdir) or not parent.is_relative_to(path):
            raise exc
        # Permission to unlink is on the containing directory. Do not chmod files
        # (which may be hard-linked) or anything outside the scratch tree.
        fd = os.open(parent, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
        try:
            os.fchmod(fd, os.fstat(fd).st_mode | stat.S_IWUSR)
            function(entry.name, dir_fd=fd)
        finally:
            os.close(fd)

    shutil.rmtree(path, onexc=writable)


def _detach(root: Path, trash: Path, job_id: str, sessions: list[str]) -> None:
    watch = root / "watch" / _safe_id(job_id)
    paths = [watch / name for name in ("head", "storm", "slots", "repo.git", "bazel-cache")]
    for sid in sessions:
        sid = _safe_id(sid)
        paths.append(root / "driver" / sid)
        activation = root / "activations" / sid
        paths.extend(
            activation / name
            for name in (
                "control.sock",
                "events.sock",
                "driver.sock",
                "activation.token",
                "forge.json",
            )
        )
    # Do not traverse replaced or symlinked parents. The final entries themselves can safely be renamed.
    physical_root = root.resolve()
    for path in paths:
        if path.parent.resolve() != physical_root / path.parent.relative_to(root):
            raise ValueError(f"symlinked workspace parent: {path.parent}")
    for index, path in enumerate(paths):
        try:
            path.rename(trash / str(index))
        except FileNotFoundError:
            pass


async def collect_worktrees(
    store: Any,
    manager: Any,
    instance_root: Path,
    ttl_seconds: float,
    *,
    now: datetime | None = None,
    exclude: Collection[str] = (),
) -> list[str]:
    """Detach only ephemeral paths while serialized against reopen. Delete the trash off the event loop.

    A dispatcher crash can leave a trash directory, but never requires deleting from a live workspace
    on retry. The candidate query excludes auto-closed conversations until archive: their Git
    workspaces can hold unpublished work even after all owned PRs merge. Journals, session roots,
    artifacts and ledgers aren't part of the allowlist.
    """
    now = now or datetime.now(UTC)
    cutoff = now.timestamp() - ttl_seconds
    trash_root = instance_root / "worktree-gc"
    if trash_root.is_symlink():
        raise ValueError("worktree GC trash cannot be a symlink")
    worktree_modes = json.dumps(worktree_conversation_modes())
    collected = []
    for row in store.q.worktree_gc_candidates(cutoff=cutoff, worktree_modes=worktree_modes, job_id=None).fetchall():
        job_id = row.id
        if job_id in exclude:
            continue  # A dispatch worker still owns this job's runtime and checkout.
        if store.fork_metadata(job_id):
            # A fork's sole Git store/checkout cannot be reconstructed by a host
            # fetch; neither inspect its actor-controlled Git nor collect it.
            continue
        try:
            _safe_id(job_id)
            sessions = [_safe_id(s["id"]) for s in store.console_sessions(job_id)]
            # An ended DB row doesn't prove that the runner (or its children) exited.
            exited = True
            for sid in sessions:
                if not await asyncio.to_thread(manager.stop_orphaned, sid):
                    exited = False
                    break
            if not exited:
                continue
            # Commit the checked-out branch before renaming the worktree. A crash after
            # rename but before the collection marker must not lose the restoration ref.
            with store.q.transaction(mode="IMMEDIATE") as tx:
                candidate = tx.worktree_gc_candidates(
                    cutoff=cutoff, worktree_modes=worktree_modes, job_id=job_id
                ).fetchone()
                if not candidate:
                    continue
                watch = instance_root / "watch" / job_id
                head = watch / "head"
                if candidate.state != "archived" and (head / ".git").exists():
                    if head.resolve() != instance_root.resolve() / "watch" / job_id / "head":
                        raise ValueError(f"symlinked workspace: {head}")
                    branch = ReviewCheckout(watch, "", timeout=2).session_branch(head)
                    tx.remember_worktree_branch(job_id=job_id, branch=branch)
            with store.q.transaction(mode="IMMEDIATE") as tx:
                if not tx.worktree_gc_candidates(cutoff=cutoff, worktree_modes=worktree_modes, job_id=job_id).fetchone():
                    continue
                trash_root.mkdir(mode=0o700, exist_ok=True)
                trash = Path(tempfile.mkdtemp(prefix="terminal-", dir=trash_root))
                _detach(instance_root, trash, job_id, sessions)
                # An explicit collection ends the retained-checkout contract. Reopen uses
                # the recorded restoration branch, not the identity of the removed workspace.
                tx.forget_collected_checkouts(job_id=job_id)
                tx.mark_worktree_collected(job_id=job_id, collected_at=now.isoformat())
            collected.append(job_id)
        except (CheckoutError, OSError, RuntimeError, ValueError) as exc:
            log.warning("worktree GC for %s will retry: %s", job_id, exc)
    for trash in trash_root.glob("terminal-*"):
        try:
            await asyncio.to_thread(remove_scratch_tree, trash)
        except OSError as exc:
            log.warning("could not empty worktree GC trash %s: %s", trash, exc)
    return collected
