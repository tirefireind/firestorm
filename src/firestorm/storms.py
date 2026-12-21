"""Lifecycle of a storm and the sessions it owns.

Pause retains active sessions and their resources so Play can resume them. Stop ends the
sessions. A finished goal can start again when new work arrives. Archive requires inactive
sessions and removes ephemeral checkouts while retaining ledgers and history.
"""

from __future__ import annotations

import shutil
from pathlib import Path
from typing import Any

PAUSED, STOPPED, DONE, ARCHIVED = "paused", "stopped", "done", "archived"
DETACH_CONVERSATION_TRIGGER = "conversation_detach"
#: States in which a storm admits nothing.
HELD = (PAUSED, STOPPED, ARCHIVED)
#: Sessions that are still someone's.
_LIVE = ("running", "unknown", "hibernating")


def _job(store: Any, job_id: str) -> dict[str, Any]:
    job = store.job(job_id)
    if not job:
        raise ValueError(f"there is no storm {job_id}")
    return job


def live_sessions(store: Any, job_id: str) -> int:
    return sum(1 for session in store.console_sessions(job_id) if session["status"] in _LIVE)


def pause(store: Any, job_id: str) -> str:
    if _job(store, job_id)["state"] == ARCHIVED:
        raise ValueError(f"{job_id} is archived")
    store.set_job_state(job_id, PAUSED)
    return f"paused {job_id}: active sessions keep their workspaces and assignments"


def resume(store: Any, job_id: str) -> str:
    if _job(store, job_id)["state"] == ARCHIVED:
        raise ValueError(f"{job_id} is archived")
    store.set_job_state(job_id, "running")
    return f"{job_id} is running"


def stop(store: Any, job_id: str, *, summary: str = "") -> str:
    if _job(store, job_id)["state"] == ARCHIVED:
        raise ValueError(f"{job_id} is archived")
    store.set_job_state(job_id, STOPPED, summary=summary)
    return f"stopped {job_id}: every agent it runs is stopped on its next tick"


def finish(store: Any, job_id: str, *, summary: str = "") -> str | None:
    return store.set_job_state(job_id, DONE, summary=summary)


def archive(store: Any, job_id: str, instance_root: Path | None) -> str:
    _job(store, job_id)
    live = live_sessions(store, job_id)
    if live:
        raise ValueError(f"{job_id} has {live} agents running: stop it, or let it finish, first")
    store.set_job_state(job_id, ARCHIVED)
    if instance_root is not None and not store.conversation_for_job(job_id):
        # The dispatcher collects archived conversations on its next tick.
        # Only its ephemeral checkouts: its ledgers and its history stay.
        for part in ("head", "storm", "slots"):
            shutil.rmtree(instance_root / "watch" / job_id / part, ignore_errors=True)
    return f"archived {job_id}"
