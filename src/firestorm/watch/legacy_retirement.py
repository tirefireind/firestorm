"""Explicit, evidence-backed retirement for helpers predating bounded finish receipts."""

from __future__ import annotations

import asyncio
import json
import uuid
from contextlib import closing
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from firestorm.driver.scheduler import DispatchStore
from firestorm.runtime.paths import driver_directory
from firestorm.runtime.runner_client import DriverClient
from firestorm.store import Store
from firestorm.storms import DETACH_CONVERSATION_TRIGGER, DONE
from firestorm.watch.commands import wake_dispatcher


async def legacy_retirement(
    web_path: Path,
    dispatch_path: Path,
    conversation_id: str,
    *,
    caller: str,
    expected_head: str | None = None,
    expected_event: int | None = None,
    evidence: str | None = None,
    driver=DriverClient,
) -> dict[str, Any]:
    """Inspect one helper by default; retire only with a reviewed head, cursor and evidence."""
    evidence = evidence.strip() if evidence is not None else None
    apply = any(arg is not None for arg in (expected_head, expected_event, evidence))
    if apply and (not expected_head or type(expected_event) is not int or expected_event <= 0 or not evidence):
        raise ValueError("retirement requires expected_head, expected_event and independent completion evidence")
    if evidence and len(evidence) > 4000:
        raise ValueError("completion evidence must be at most 4000 characters")

    # Use private connections off the caller's event loop. The final probe runs
    # inside both admission fences: otherwise input could be admitted, delivered
    # and marked accepted between the probe and the commit. DriverClient.summary
    # is a bounded socket read of runner-local state; it must not need either DB.
    return await asyncio.to_thread(
        _check_or_retire,
        web_path,
        dispatch_path,
        conversation_id,
        caller,
        expected_head,
        expected_event,
        evidence,
        driver,
    )


def _check_or_retire(web_path, dispatch_path, conversation_id, caller, expected_head, expected_event, evidence, driver):
    if not web_path.is_file() or not dispatch_path.is_file():
        raise ValueError("retirement requires existing console and dispatch state")
    apply = evidence is not None
    store = Store(web_path, migrate=False)
    with closing(store.db):
        dispatch = DispatchStore(dispatch_path, migrate=False)
        with closing(dispatch.db):
            watches = dispatch.watches
            # Match actor admission's dispatch -> console lock order. In dry-run
            # both transactions are read snapshots, without writes or reservations.
            mode = "IMMEDIATE" if apply else "DEFERRED"
            with watches.mailbox.transaction(immediate=apply), store.q.transaction(mode=mode) as tx:
                conversation = tx.conversation(id=conversation_id)
                if not conversation:
                    raise ValueError(f"there is no conversation {conversation_id}")
                job = conversation.job_id
                launch = store.conversation_configuration(job) or {}
                if job == caller or launch.get("started_by") != caller:
                    raise ValueError("an Apex can only retire a helper it started")
                if launch.get("bounded"):
                    raise ValueError("bounded helpers must use their explicit finish receipt")
                head = tx.legacy_retirement_head(job_id=job)
                cursor = tx.fork_cutoff(job_id=job).seq
                blockers = _blockers(store, watches, conversation, head, cursor)
                result = {
                    "conversation_id": conversation_id,
                    "parent_job_id": conversation.parent_job_id,
                    "assignment": store.original_assignment(job),
                    "head": head.id if head else None,
                    "head_status": head.status if head else None,
                    "event": cursor,
                    "state": conversation.state,
                    "blockers": blockers,
                }
                if apply and (result["head"] != expected_head or cursor != expected_event):
                    raise ValueError("the head or transcript changed; review a fresh dry-run")
                if (
                    not blockers
                    and head.status == "running"
                    and (block := asyncio.run(_live_blocker(dispatch_path.parent, head, driver, store)))
                ):
                    blockers.append(block)
                if not apply:
                    return result
                if blockers:
                    raise ValueError("helper retirement blocked: " + "; ".join(blockers))
                kind = "conversation_legacy_retired"
                tx.insert_event(
                    job_id=job,
                    session_id=head.id,
                    kind=kind,
                    body=json.dumps(
                        {
                            "type": kind,
                            "conversation_id": conversation_id,
                            "reviewed_through": cursor,
                            "verified_by": caller,
                            "evidence": evidence,
                            "workspace_retained": True,
                            "recorded_at": datetime.now(UTC).isoformat(),
                        }
                    ),
                )
                store.finish_job(tx, job)
                store.wq.insert_watch_trigger(
                    id=str(uuid.uuid4()), watch_id=job, source="console", reason="retire legacy helper", retry="[]"
                )
    wake_dispatcher(dispatch_path.parent)
    return {**result, "state": DONE, "workspace_retained": True}


def _blockers(store, watches, conversation, head, cursor) -> list[str]:
    q, wq, job = store.q, store.wq, conversation.job_id
    blockers = []
    if conversation.state != "running":
        blockers.append("conversation is not open and running")
    if not head or not cursor:
        blockers.append("no current head transcript")
    elif head.other_active or head.status not in {"running", "hibernated"}:
        blockers.append("head is transitioning, unknown, or not the only active session")
    elif head.status == "hibernated" and not head.parked_and_replayed:
        blockers.append("hibernation exit has not been replayed")
    pending_consultation = q.conversation_has_pending_consultation(job_id=job, include_discussing=True)
    for label, blocked in (
        ("pending input", q.conversation_has_pending_input(job_id=job)),
        ("pending continuation", head and q.pending_continuations(session_id=head.id).fetchone()),
        ("pending consultation", pending_consultation),
        (
            "pending consultation reply",
            q.conversation_has_pending_reply(job_id=job)
            or (
                not pending_consultation
                and head
                and q.open_session_consultation(session_id=head.id)
            ),
        ),
        (
            "pending timer or reopen/wake",
            q.has_pending_agent_wakes(job_id=job) or q.conversation_wake_pending(job_id=job).pending,
        ),
        (
            "pending watch trigger",
            any(t.source != DETACH_CONVERSATION_TRIGGER for t in wq.pending_watch_triggers(watch_id=job).fetchall()),
        ),
        (
            "pending actor mailbox message",
            watches.mailbox.has_pending(job) or watches.mailbox.has_pending_outbound(job),
        ),
        ("pending supervisor wake", watches.q.pending_dispatch_wake(watch_id=job)),
        ("pending supervisor command", wq.pending_job_commands(job_id=job).fetchone()),
        ("claimed supervisor command", wq.has_claimed_job_command(job_id=job)),
        ("open child", q.active_agent_child_jobs(job_id=job).fetchone()),
        ("pending repair", q.conversation_has_pending_repair(job_id=job)),
        ("unfinished owned pull request", q.conversation_has_unfinished_pulls(job_id=job)),
    ):
        if blocked:
            blockers.append(label)
    return blockers


async def _live_blocker(instance: Path, head: Any, driver: Any, store: Store) -> str | None:
    try:
        socket = driver_directory(instance / "activations", head.id) / "driver.sock"
        summary = await asyncio.wait_for(driver(socket).summary(), timeout=1)
    except (OSError, RuntimeError, TimeoutError, ValueError):
        return "live runner could not confirm idleness"
    phase = summary.get("agent_phase")
    if (
        summary.get("phase") != "running"
        or not (phase == "settled" or (phase == "idle" and summary.get("activation_started")))
        or summary.get("is_streaming") is not False
        or summary.get("active_tools") != 0
        or summary.get("pending_messages") is not False
        or summary.get("execution_suspended")
        or summary.get("interrupt")
    ):
        return "live runner is not verified idle"
    if not head.runner_cursor or summary.get("last_sequence") != head.runner_cursor:
        return "live runner lifecycle is not fully replayed"
    if (offset := summary.get("native_committed_offset")) is not None:
        cursors = store.q.native_transcript_summary_cursors(activation_id=head.id).fetchall()
        if not cursors or any(row.next_offset < offset for row in cursors if row.end_offset is None):
            return "live runner native transcript is not fully summarized"
    return None
