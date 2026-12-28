"""Three-level execution-console prototype with a simulated runner."""

from __future__ import annotations

import asyncio
import base64
import binascii
import difflib
import functools
import hashlib
import hmac
import inspect
import json
import logging
import os
import random
import re
import sqlite3
import time
import uuid
from collections import Counter
from collections.abc import Awaitable, Callable
from contextlib import asynccontextmanager
from dataclasses import asdict, replace
from datetime import UTC, datetime, timedelta, timezone
from importlib.resources import files
from pathlib import Path
from typing import Any, TypeVar
from urllib.parse import parse_qs, quote, urlencode

import anyio
import jinja2
import uvicorn
from starlette.applications import Starlette
from starlette.middleware import Middleware
from starlette.requests import Request
from starlette.responses import FileResponse, HTMLResponse, JSONResponse, RedirectResponse, Response
from starlette.routing import WebSocketRoute
from starlette.staticfiles import StaticFiles
from starlette.websockets import WebSocket, WebSocketDisconnect

from firestorm import project_home, session_files, session_transcript, storms
from firestorm.activity import activity_for_event, display_activity, sidebar_activity
from firestorm.archive import archived_work
from firestorm.bundles import editing, params
from firestorm.bundles.binding import applied_job_settings, available_templates, resolve
from firestorm.bundles.manifest import BundleError
from firestorm.bundles.mirror import mirror
from firestorm.bundles.reconcile import read_reconcile_state, reconcile_projects
from firestorm.chat_models import DEFAULT_CHAT_MODEL, EFFORT_LEVELS, PiModelCatalog, validate_chat_model
from firestorm.commands_catalog import Command, console_commands, slash_command
from firestorm.consultation import OwnerDecisionScope, advance_consultation, consultation_graph
from firestorm.events_view import KINDS as EVENT_KINDS
from firestorm.events_view import EventFilters, read_events
from firestorm.fishtank import Floor, doing
from firestorm.flow_page import flow_summary, working_refs
from firestorm.goal_loop import goal_loop_ledgers, tracked_rows
from firestorm.http_metrics import MeteredMount as Mount
from firestorm.http_metrics import MeteredRoute as Route
from firestorm.http_metrics import RequestMetrics, metrics_listener
from firestorm.instance import load_policy
from firestorm.labels import FINDING_QUALITY_NAMESPACE, LABEL_FILTERS, QUALITY_LABELS
from firestorm.lookout import Lookout
from firestorm.mailbox_view import snapshot as mailbox_snapshot
from firestorm.navigation import CONVERSATION_END_STATES, navigation, project_home_url
from firestorm.overview import render_task_graph, sparkline
from firestorm.overview import task_queue as build_task_queue
from firestorm.plugins.agent import (
    ASSIGNMENT_POLICY,
    DEFAULT_CONVERSATION_MODE,
    admitted_session_classes,
    conversation_display,
    conversation_modes,
    conversation_policy,
    delegated_answer_attribution,
    session_allows,
    session_display,
)
from firestorm.public_board import public_board
from firestorm.runtime.attachments import (
    BATCH_SIZE_ERROR,
    IMAGE_SIZE_ERROR,
    IMAGE_SUFFIXES,
    INLINE_TEXT_BYTES,
    MAX_ATTACHMENTS,
    MAX_BATCH_BYTES,
    MAX_IMAGE_BYTES,
    MAX_IMAGE_TOTAL_BYTES,
    MAX_REQUEST_BYTES,
    MAX_TEXT_BYTES,
    TEXT_SIZE_ERROR,
    TEXT_SUFFIXES,
    UNREADABLE_TEXT_ERROR,
    decode_text,
)
from firestorm.runtime.boot_identity import current_boot_id, read_birth_marker, runner_pid_absent
from firestorm.runtime.journal import LIVE_ONLY_EVENTS, last_complete_line, runner_journal_path
from firestorm.runtime.maintenance import owner_lock, web_owner_path
from firestorm.runtime.paths import driver_directory
from firestorm.runtime.runner_client import RunnerClient, RunnerRejected, RunnerSuspended, reload_idle_sequence
from firestorm.runtime.suspension import suspension_clock
from firestorm.scoreboard import DEFAULT_WINDOW, WINDOWS, read_scoreboard, review_watches, waited
from firestorm.store import (
    AGENT_WAKE_MESSAGE_PREFIX,
    PR_REPAIR_MESSAGE_PREFIX,
    Store,
    TankBusy,
    legacy_session_fields,
    watched,
)
from firestorm.trackers.tattle import TattleError, packaged_tracker
from firestorm.version import SERVER_VERSION
from firestorm.watch.briefings import BriefingQuery, read_briefing
from firestorm.watch.cases import (
    holds_workspace,
    read_assignment_occupancy,
    read_burndown,
    read_efficacy,
    read_goal_loop,
    read_ledger_rows,
    read_ledgers,
    read_packet,
    read_project_watches,
    read_queue,
    read_watch_status,
)
from firestorm.watch.ci_diagnostics import RunnerDiagnostics
from firestorm.watch.commands import (
    attach_minion,
    job_goal,
    job_resources,
    job_settings,
    job_subgoals,
    job_template,
    minion_catalog,
    set_job_goal,
    set_job_subgoals,
    wake_dispatcher,
)
from firestorm.watch.config import AssignmentOccupancy
from firestorm.watch.duty_records import read as read_prime_duty
from firestorm.watch.review_subjects import review_subjects
from firestorm.watch.telemetry import read_telemetry
from firestorm.watch.web import watch_routes
from firestorm.workflow import SavedGraph
from tfi_livery.statics import app as livery_statics

_LOG = logging.getLogger(__name__)


def _web_state_path() -> Path:
    workspace = Path(os.environ.get("BUILD_WORKSPACE_DIRECTORY", Path.cwd()))
    return workspace / Path(os.environ.get("FIRESTORM_STATE", ".tmp/firestorm-prototype-v6/state.sqlite3"))


class Runtime:
    """Simulated agent producer; PiRpcProcess is the real RPC adapter module."""

    def __init__(self) -> None:
        self.pi_models = PiModelCatalog(os.environ.get("FIRESTORM_PI", "pi"))
        consultation_graph()
        self.owner_question_ttl = int(os.environ.get("FIRESTORM_OWNER_QUESTION_TTL_SECONDS", "3600"))
        if self.owner_question_ttl < 1:
            raise ValueError("FIRESTORM_OWNER_QUESTION_TTL_SECONDS must be positive")
        self.ci_diagnostics = RunnerDiagnostics.from_environment(os.environ)
        self.workflow = SavedGraph()
        self.workflow.load()
        workspace_root = Path(os.environ.get("BUILD_WORKSPACE_DIRECTORY", Path.cwd()))
        self.store = Store(
            _web_state_path(),
            migrate=os.environ.get("FIRESTORM_SCHEMA_MANAGED") != "1",
        )
        instance_root = (
            Path(os.environ["FIRESTORM_INSTANCE_ROOT"]) if os.environ.get("FIRESTORM_INSTANCE_ROOT") else None
        )
        if instance_root and not instance_root.is_absolute():
            instance_root = workspace_root / instance_root
        self.driver_path = instance_root / "dispatch.sqlite3" if instance_root else None
        runner_root = Path(os.environ["FIRESTORM_RUNNER_ROOT"]) if os.environ.get("FIRESTORM_RUNNER_ROOT") else None
        self.runner_root = (
            workspace_root / runner_root if runner_root and not runner_root.is_absolute() else runner_root
        )
        self.runner_tasks: dict[str, asyncio.Task[None]] = {}
        self.runner_polls: dict[str, asyncio.Task[None]] = {}
        self.runner_discovery: asyncio.Task[None] | None = None
        self.journal_stamps: dict[str, tuple[int, int, int]] = {}
        self._running_runners: set[str] = set()
        self._retiring_runners: set[str] = set()
        self.reply_locks: dict[str, asyncio.Lock] = {}
        self.notification_wakes: set[asyncio.Event] = set()
        self._tracker_snapshots: dict[str, tuple[tuple[str, int, int], dict[str, Any]]] = {}

    def runner_client(self, session_id: str) -> RunnerClient | None:
        if not self.runner_root:
            return None
        session_root = self.runner_root / session_id
        control, events = session_root / "control.sock", session_root / "events.sock"
        if not control.exists() or not events.exists():
            return None
        return RunnerClient(control, events, driver_directory(self.runner_root, session_id) / "driver.sock")

    def session_paused(self, session_id: str, *, job_state: str | None = None) -> bool:
        if job_state is None:
            session = self.store.console_session(session_id)
            job_state = (self.store.job(session["job_id"]) or {}).get("state") if session else None
        return job_state == "paused" or bool(self.runner_root and suspension_clock(self.runner_root / session_id)[0])

    def delivery_blocked(self, session_id: str) -> bool:
        session = self.store.console_session(session_id)
        return bool(session and self.store.conversation_closed(session["job_id"])) or self.session_paused(session_id)

    def ledger_panel(self, job_id: str) -> dict[str, Any] | None:
        """A job's ledgers as part of its state: every ledger it tracks on a ref, with its count now
        and when tracking began, and every tattle ledger in its ledger home, by state."""
        if not self.driver_path:
            return None
        found = read_ledgers(self.driver_path, job_id) or {"ledgers": [], "timeline": []}
        tracked = [{**row, "sparkline": sparkline(row["history"])} for row in tracked_rows(found)]
        tattle = []
        home = self.driver_path.parent / "ledgers" / job_id
        for ledger in sorted(home.glob("*.jsonl")) if home.is_dir() else []:
            try:
                counts = dict(self.tracker_snapshot(job_id, ledger)["counts"])
            except (OSError, ValueError, KeyError, RuntimeError, TattleError) as exc:
                tattle.append({"name": ledger.stem, "error": str(exc)[:200]})
                continue
            counts = {state: count for state, count in counts.items() if count}
            tattle.append(
                {
                    "name": ledger.stem,
                    "counts": counts,
                    "open": sum(count for state, count in counts.items() if state not in ("integrated", "discarded")),
                }
            )
        if not tracked and not tattle:
            return None
        return {"tracked": tracked, "tattle": tattle}

    def plan_ledger(self, job_id: str) -> Path | None:
        """The job's Tattle plan in its ledger home; None until it has one."""
        if not self.driver_path:
            return None
        plan = self.driver_path.parent / "ledgers" / job_id / "plan.jsonl"
        return plan if plan.is_file() else None

    def tracker_snapshot(self, job_id: str, ledger: Path) -> dict[str, Any]:
        """Read a validated Tattle state.v1 snapshot for the given ledger."""
        stat = ledger.stat()
        stamp = (str(ledger), stat.st_mtime_ns, stat.st_size)
        key = f"{job_id}:{ledger}"
        cached = self._tracker_snapshots.get(key)
        if cached and cached[0] == stamp:
            return cached[1]
        snapshot = packaged_tracker(ledger).snapshot()
        self._tracker_snapshots[key] = (stamp, snapshot)
        return snapshot

    def task_queue(self, job_id: str, sessions: list[dict[str, Any]]) -> dict[str, Any] | None:
        """Render the validated Tattle queue for the job's plan ledger when it changes."""
        plan = self.plan_ledger(job_id)
        if plan is None:
            return None
        try:
            snapshot = self.tracker_snapshot(job_id, plan)
            queue = build_task_queue(snapshot, sessions=sessions)
            queue["svg"] = render_task_graph(queue)
            queue["ledger"] = plan.stem
            return queue
        except (OSError, ValueError, KeyError, StopIteration, RuntimeError, TattleError) as exc:
            return {"error": str(exc)[:200], "items": [], "total": 0}

    async def start_runner_tails(self) -> None:
        if not self.runner_root:
            return
        await self._reconcile_runners()
        self.runner_discovery = asyncio.create_task(self._discover_runners())

    async def stop_runner_tails(self) -> None:
        tasks = [*self.runner_tasks.values(), *self.runner_polls.values()]
        if self.runner_discovery:
            tasks.append(self.runner_discovery)
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        self.runner_tasks.clear()
        self.runner_polls.clear()
        self.runner_discovery = None

    async def _discover_runners(self) -> None:
        while True:
            await asyncio.sleep(2)
            await self._reconcile_runners()

    async def _reconcile_runners(self) -> None:
        running = {row.id for row in self.store.q.running_runner_sessions()}
        for sid in self._running_runners - running:
            if task := self.runner_tasks.pop(sid, None):
                task.cancel()
            if poll := self.runner_polls.get(sid):
                poll.cancel()
            self._retiring_runners.add(sid)
        self._running_runners = running
        self._retiring_runners.difference_update(running)
        # Archiving shuts off delivery, not journal writes. Only revisit IDs this
        # web process saw running; do not discover archived sessions at startup.
        exited = [sid for sid in self._retiring_runners if self._replay_runner_journal(sid, retiring=True)]
        if exited:
            # Dispatch can resume and prompt a successor without waiting for web.
            # Replay its durable ready receipt before accounting for any abandoned tail.
            self.prepare_transcript(list(running))
        for sid in exited:
            try:
                if not self.store.summarize_exited_transcript(sid):
                    continue
            except (OSError, ValueError) as exc:
                _LOG.warning("Could not summarize exited runner %s: %s", sid, exc)
                continue
            self._retiring_runners.remove(sid)
            self.journal_stamps.pop(sid, None)
            await self._index_runner_transcript(sid)
        for sid in running:
            if client := self.runner_client(sid):
                if sid not in self.runner_polls:
                    task = asyncio.create_task(self._poll_runner(sid, client))
                    self.runner_polls[sid] = task
                    task.add_done_callback(lambda poll, sid=sid: self._runner_poll_done(sid, poll))
            elif not exited:
                self.prepare_transcript([sid])

    def prepare_transcript(self, session_ids: list[str]) -> None:
        """Drain only requested journals, including runners that retired while web was down."""
        for sid in session_ids:
            try:
                self.store.recover_native_slice(sid)
            except (OSError, ValueError) as exc:
                _LOG.warning("Could not recover runner transcript %s: %s", sid, exc)
            self._replay_runner_journal(sid)

    async def _index_runner_transcript(self, sid: str) -> None:
        for slice_ in session_transcript.native_slices(self.store, [sid]):
            try:
                tail = await asyncio.to_thread(session_transcript.indexed_tail, slice_)
                if tail and tail != (slice_.committed_bytes, slice_.entry_count):
                    with self.store.db:
                        self.store.q.advance_transcript_segment(
                            segment_id=slice_.segment_id, committed_bytes=tail[0], entry_count=tail[1]
                        )
            except (OSError, ValueError) as exc:
                _LOG.warning("Could not index runner transcript for %s: %s", sid, exc)

    async def _poll_runner(self, sid: str, client: RunnerClient) -> None:
        # Never await socket I/O from the discovery loop, or poll the same outbox concurrently.
        try:
            # Recover disk receipts and handoffs even if the successor's socket is stale.
            self.prepare_transcript([sid])
            await asyncio.wait_for(client.snapshot(), timeout=5)
            task = self.runner_tasks.get(sid)
            if task is None or task.done():
                self.runner_tasks[sid] = asyncio.create_task(self._tail_runner(sid, client))
            await self._deliver_pending_replies(sid, client)
            await self._deliver_pending_session_messages(sid, client)
            await self._deliver_pending_continuations(sid, client)
            await self._index_runner_transcript(sid)
            snapshot = await asyncio.wait_for(client.snapshot(), timeout=5)
            if not snapshot["is_streaming"] and not self.session_paused(sid):
                for command_id in self.store.accepted_inputs_without_turn(sid, snapshot["last_sequence"]):
                    self.store.record_accepted_input_stalled(sid, command_id)
        except (OSError, RuntimeError):
            pass  # The next pass will reconnect.

    def _runner_poll_done(self, sid: str, poll: asyncio.Task[None]) -> None:
        if self.runner_polls.get(sid) is poll:
            self.runner_polls.pop(sid)
        if not poll.cancelled() and (error := poll.exception()) is not None:
            _LOG.error("Runner poll failed for %s", sid, exc_info=error)

    def _replay_runner_journal(self, session_id: str, *, retiring: bool = False) -> bool:
        """Drain records from disk; return true once a retiring runner is finished and drained."""
        if self.runner_root is None:
            return False
        marker = None
        exited = False
        if retiring:
            # Check identity before sampling the journal. Closing the sockets is
            # not exit: the host may still be draining Pi's RPC output.
            try:
                marker = read_birth_marker(driver_directory(self.runner_root, session_id) / "birth.json", session_id)
                if marker is not None:
                    exited = marker["boot_id"] != current_boot_id() or runner_pid_absent(marker["runner_pid"])
            except (OSError, RuntimeError, ValueError):
                pass  # Still drain; without exit evidence we will check again.
        path = runner_journal_path(self.runner_root / session_id)
        try:
            stat = path.stat()
            cursor = int(self.store.console_session(session_id)["runner_cursor"])
            stamp = (cursor, stat.st_size, stat.st_mtime_ns)
            if not retiring and self.journal_stamps.get(session_id) == stamp:
                return False
            with path.open("rb") as stream:
                tail = last_complete_line(stream, stat.st_size)
                if tail is None:
                    self.journal_stamps[session_id] = stamp
                    return exited
                try:
                    event = json.loads(tail)
                    tail_sequence = int(event["sequence"])
                    # Hosts without a birth marker can still certify a graceful
                    # stop. Require the stop to be the tail, not an earlier run's.
                    if retiring and marker is None:
                        exited = event.get("type") == "runner_stopped" and event.get("activation_id") == session_id
                except (KeyError, TypeError, ValueError):
                    # Retain forward recovery of valid records preceding a corrupt tail.
                    tail_sequence = None
                if tail_sequence is not None and tail_sequence <= cursor:
                    self.journal_stamps[session_id] = stamp
                    return exited
                stream.seek(0)
                for line in stream:
                    if not line.endswith(b"\n"):
                        break  # An active runner may still be appending this record.
                    event = json.loads(line)
                    if not isinstance(event, dict):
                        break
                    if int(event.get("sequence", 0)) > cursor:
                        self.store.append_runner_event(session_id, event)
            cursor = int(self.store.console_session(session_id)["runner_cursor"])
            self.journal_stamps[session_id] = (cursor, stat.st_size, stat.st_mtime_ns)
            return exited and tail_sequence is not None and tail_sequence <= cursor
        except FileNotFoundError:
            return exited
        except (OSError, ValueError, TypeError):
            # A partial or corrupt journal must not stop discovery of other sessions.
            return False

    async def _deliver_pending_replies(self, session_id: str, client: RunnerClient) -> None:
        async with self.reply_locks.setdefault(session_id, asyncio.Lock()):
            pending = [asdict(row) for row in self.store.q.deliverable_replies(session_id=session_id).fetchall()]
            for item in pending:
                if self.delivery_blocked(session_id):
                    return
                c = self.store.claim_consultation_reply(session_id, item["idempotency_key"])
                if c is None:
                    continue
                state = c["state"]
                decision = json.loads(c["decision"] or "{}")
                selected = decision.get("selected_option") if state in {"resolved", "applied"} else None
                message = item["message"]
                attribution = delegated_answer_attribution(decision.get("answered_by", "director"))
                if selected:
                    speaker = attribution or "Owner"
                    message = f"{speaker} answered your question: {selected['label']}.\n{selected['consequence']}" + (
                        f"\n{speaker} note: {message}" if message.strip() else ""
                    )
                elif decision.get("kind") == "reply" and attribution:
                    message = f"{attribution} replied to your question:\n{message}"
                if self.store.acceptance_question(c):
                    message = f"Acceptance question: {c['decision_needed']}\n\n{message}"
                try:
                    result = await client.send_message(
                        item["idempotency_key"], message, json.loads(item["attachments"])
                    )
                    status = result.get("status", "uncertain")
                except RunnerSuspended:
                    status = "queued"
                except RunnerRejected:
                    status = "rejected"
                except (OSError, ConnectionError, RuntimeError):
                    status = "uncertain"
                if not self.store.finish_consultation_reply(session_id, item["idempotency_key"], status):
                    continue  # The receiver or claim may have been retired during the RPC.
                if status in {"rejected", "uncertain"}:
                    self.store.record_reply_delivery_incident(session_id, item["idempotency_key"])
                elif status == "accepted":
                    self.store.retire_delivery_incident(session_id, "reply_delivery_failed", item["idempotency_key"])
                if status != item["status"]:
                    await self.emit(
                        session_id, "delivery", status=status, detail="Pi RPC result recorded by the activation runner"
                    )

    async def _deliver_pending_session_messages(self, session_id: str, client: RunnerClient) -> None:
        pending = self.store.pending_session_messages(session_id)
        job_id = self.store.console_session(session_id)["job_id"]
        if self.store.conversation_for_job(job_id) and (
            pending or self.store.conversation_wake_pending(job_id)
        ):
            initial = (await asyncio.wait_for(client.initial_status(), timeout=5))["status"]
            if initial == "absent":
                summary = await asyncio.wait_for(client.summary(), timeout=5)
                if summary.get("phase") != "running":
                    return
                if not summary.get("start_idle"):
                    if "start_idle" in summary or summary.get("activation_started") is not True:
                        return
                    # A resident runner from before the upgrade does not include start_idle
                    # in its summary. Only the journal can distinguish a quiet resume from
                    # an opening submitted between the initial-status and summary reads.
                    ready = self.store.q.runner_ready_mode(session_id=session_id)
                    if ready is None or not ready.start_idle:
                        return
            elif initial not in {"accepted", "uncertain"}:
                return  # An in-flight or rejected opening must not race a queued message.
            # An uncertain opening is never replayed; it does not fence subsequent input.
            self.store.resume_conversation_delivery(job_id, session_id)
            pending = self.store.pending_session_messages(session_id)
        for item in pending:
            if self.delivery_blocked(session_id):
                return
            key = item.idempotency_key
            if key.startswith(PR_REPAIR_MESSAGE_PREFIX):
                continue  # Dispatch owns repair pickup and its live Forgejo check.
            if key.startswith(AGENT_WAKE_MESSAGE_PREFIX):
                claimed = self.store.claim_agent_wake_message(key, session_id)
            else:
                claimed = self.store.claim_session_message(key, session_id=session_id)
            if not claimed:
                continue
            try:
                send = (
                    client.send_notice(key, item.message)
                    if key.startswith(AGENT_WAKE_MESSAGE_PREFIX)
                    else client.send_message(key, item.message, json.loads(item.attachments))
                )
                result = await asyncio.wait_for(send, timeout=60)
                status = result.get("status", "uncertain")
            except asyncio.CancelledError:
                self.store.finish_session_message_delivery(key, "uncertain", session_id=session_id)
                raise
            except RunnerSuspended:
                status = "queued"
            except RunnerRejected:
                status = "rejected"
            except (OSError, ConnectionError, RuntimeError):
                status = "uncertain"
            updated = self.store.finish_session_message_delivery(key, status, session_id=session_id)
            if updated and status != item.status:
                # The send's own key, so the page's ghost of a queued message shows what became of it.
                await self.emit(
                    session_id,
                    "delivery",
                    status=status,
                    detail="Pi RPC command result recorded by the activation runner",
                    command_id=key,
                )

    async def _deliver_pending_continuations(self, session_id: str, client: RunnerClient) -> None:
        for item in self.store.pending_continuations(session_id):
            if self.store.awaiting_owner_input_for_session(session_id):
                continue
            snapshot = await client.snapshot()
            self._replay_runner_journal(session_id)
            current = self.store.continuation_current(session_id, item["settled_sequence"], snapshot["last_sequence"])
            if current == "wait" or snapshot["is_streaming"]:
                continue
            if current == "superseded":
                self.store.q.set_continuation_status(status="superseded", command_id=item["command_id"])
                self.store.db.commit()
                continue
            if self.store.awaiting_owner_input_for_session(session_id):
                continue
            if self.delivery_blocked(session_id):
                return
            self.store.q.set_continuation_status(status="sending", command_id=item["command_id"])
            self.store.db.commit()
            try:
                result = await client.send_message(item["command_id"], item["message"])
                status = result.get("status", "uncertain")
            except RunnerSuspended:
                status = "queued"
            except RunnerRejected:
                status = "rejected"
            except (OSError, ConnectionError, RuntimeError):
                status = "uncertain"
            self.store.q.set_continuation_status(status=status, command_id=item["command_id"])
            self.store.db.commit()
            if status == "accepted":
                self.store.retire_delivery_incident(session_id, "drive_delivery_failed", item["command_id"])
            if status != item["status"]:
                await self.emit(
                    session_id,
                    "delivery",
                    status=status,
                    detail="Firestorm continuation command recorded by the activation runner",
                )

    async def _tail_runner(self, session_id: str, client: RunnerClient) -> None:
        while True:
            row = self.store.console_session(session_id)
            cursor = int(row["runner_cursor"])
            try:
                # Replay the last record too: an older host may have journaled
                # the current activity and another consumer advanced our cursor.
                async for event in client.tail(max(0, cursor - 1), activity=True):
                    kind = event.get("type")
                    if kind == "heartbeat":
                        continue
                    if kind == "runner_activity":
                        self.store.set_live_activity(session_id, event["after_sequence"], event["activity"])
                        continue
                    self.store.append_runner_event(session_id, event)
                    if kind in LIVE_ONLY_EVENTS and (activity := activity_for_event(event)) is not None:
                        self.store.set_live_activity(session_id, event["sequence"], activity)
                delay = 0.25
            except asyncio.CancelledError:
                raise
            except Exception:
                delay = 1
            finally:
                self.store.clear_live_activity(session_id)
            await asyncio.sleep(delay)

    async def emit(self, session_id: str, kind: str, **payload: Any) -> None:
        session = self.store.console_session(session_id)
        self.store.append(session_id, session["job_id"], kind, payload)

    async def question(
        self,
        job_id: str,
        title: str,
        question: str,
        *,
        details: dict[str, Any] | None = None,
        session_id: str | None = None,
        idempotency_key: str | None = None,
        consultation_id: str | None = None,
        expected_revision: int | None = None,
    ) -> str:
        details = details or {}
        idempotency_key = idempotency_key or str(uuid.uuid4())
        if not isinstance(idempotency_key, str) or not idempotency_key or len(idempotency_key) > 128:
            raise ValueError("question idempotency key must be 1–128 characters")
        prior = self.store.q.consultation_for_message(idempotency_key=idempotency_key)
        if prior:
            return prior.consultation_id
        text_fields = {
            "decision_needed": ("decision needed", 1000),
            "understanding": ("current understanding", 2000),
            "unresolved_reason": ("why this needs an owner", 1500),
            "blocked_scope": ("blocked scope", 2000),
        }
        normalized = {}
        for key, (label, maximum) in text_fields.items():
            value = details.get(key, "")
            if not isinstance(value, str) or len(value) > maximum:
                raise ValueError(f"{label} must be text up to {maximum} characters")
            normalized[key] = value.strip()
        if not normalized["decision_needed"]:
            raise ValueError("decision needed is required")
        if not title.strip() or len(title) > 160 or not question.strip() or len(question) > 4000:
            raise ValueError("title and question are required and must fit their length limits")
        options = details.get("options", [])
        if not isinstance(options, list) or not 2 <= len(options) <= 8:
            raise ValueError("provide two to eight stable options")
        option_ids = set()
        normalized_options = []
        for option in options:
            if not isinstance(option, dict):
                raise ValueError("each option must be an object")
            option_id, label = option.get("id"), option.get("label")
            consequence = option.get("consequence", "")
            if (
                not isinstance(option_id, str)
                or not re.fullmatch(r"[a-z0-9][a-z0-9_-]{0,63}", option_id)
                or option_id in option_ids
            ):
                raise ValueError("option IDs must be unique stable lowercase identifiers")
            if (
                not isinstance(label, str)
                or not label.strip()
                or len(label) > 160
                or not isinstance(consequence, str)
                or not consequence.strip()
                or len(consequence) > 1000
            ):
                raise ValueError("option labels and consequences are required and bounded")
            option_ids.add(option_id)
            normalized_option = {
                "id": option_id,
                "label": label.strip(),
                "consequence": consequence.strip(),
                "recommended": bool(option.get("recommended", False)),
            }
            if "who_acts" in option:
                who_acts = option["who_acts"]
                if who_acts not in ("agent", "director"):
                    raise ValueError("option who_acts must be 'agent' or 'director'")
                normalized_option["who_acts"] = who_acts
            normalized_options.append(normalized_option)
        if normalized_options and sum(bool(option["recommended"]) for option in normalized_options) != 1:
            raise ValueError("exactly one option must be recommended")
        list_fields = {"evidence_refs": 12, "independent_work": 10, "affected_assignments": 20}
        for key, max_items in list_fields.items():
            value = details.get(key, [])
            if (
                not isinstance(value, list)
                or len(value) > max_items
                or any(not isinstance(item, str) or not item.strip() or len(item) > 500 for item in value)
            ):
                raise ValueError(f"{key} must be a list of at most {max_items} bounded strings")
            normalized[key] = [item.strip() for item in value]
        if any(
            len(set(normalized[key])) != len(normalized[key])
            for key in ("evidence_refs", "independent_work", "affected_assignments")
        ):
            raise ValueError("list values must be unique")
        job = self.store.job(job_id)
        if not job:
            raise ValueError("job instance does not exist")
        if self.store.conversation_closed(job_id):
            raise ValueError("this conversation is closed")
        if session_id:
            session = self.store.console_session(session_id)
            if (
                not session
                or session["job_id"] != job_id
                or session["session_class"] not in admitted_session_classes("owner_question")
                or session["status"] not in {"running", "unknown"}
            ):
                raise ValueError("question session must be an active agent in this job")
        else:
            session = self.store.first_running_session(job_id)
        if not session:
            raise ValueError("this job has no live agent session")
        decision_scope = OwnerDecisionScope.for_question(
            session["session_class"],
            normalized["decision_needed"],
            normalized["blocked_scope"],
            normalized["evidence_refs"],
        )
        self.expire_owner_questions()
        self._replay_runner_journal(session["id"])
        content = dict(
            title=title.strip(),
            question=question.strip(),
            decision_needed=normalized["decision_needed"],
            understanding=normalized["understanding"],
            options=json.dumps(normalized_options),
            unresolved_reason=normalized["unresolved_reason"],
            evidence_refs=json.dumps(normalized["evidence_refs"]),
            blocked_scope=normalized["blocked_scope"],
            independent_work=json.dumps(normalized["independent_work"]),
            affected_assignments=json.dumps(normalized["affected_assignments"]),
        )
        with self.store.q.transaction(mode="IMMEDIATE"):
            if prior := self.store.q.consultation_for_message(idempotency_key=idempotency_key):
                return prior.consultation_id
            if self.store.conversation_closed(job_id) or self.store.console_session(session["id"])["status"] not in {
                "running",
                "unknown",
            }:
                raise ValueError("question session must be an active agent in this job")
            open_item = None
            explicit = None
            if consultation_id is not None or expected_revision is not None:
                if not isinstance(consultation_id, str) or type(expected_revision) is not int or expected_revision < 1:
                    raise ValueError("revising a consultation needs its ID and observed revision")
                explicit = self.store.consultation_by_id(consultation_id)
                if (
                    not explicit
                    or explicit["revision"] != expected_revision
                    or not self.store.owns_agent_question(explicit, session["id"])
                ):
                    raise ValueError("the revision must name this agent's current consultation")
            if decision_scope is not None:
                if explicit:
                    if not decision_scope.matches_stored(
                        explicit["decision_needed"], explicit["blocked_scope"], explicit["evidence_refs"]
                    ):
                        raise ValueError("the revision must name the current consultation for this same decision")
                    open_item = explicit
                elif matches := [
                    row
                    for row in self.store.q.active_session_consultations(session_id=session["id"])
                    if decision_scope.matches_stored(row.decision_needed, row.blocked_scope, row.evidence_refs)
                ]:
                    row = matches[0]
                    self.store.q.insert_consultation_message(
                        id=str(uuid.uuid4()),
                        consultation_id=row.id,
                        revision=row.revision,
                        role="agent",
                        kind="question_retry",
                        body="{}",
                        idempotency_key=idempotency_key,
                    )
                    return row.id
            else:
                open_item = explicit or self.store.consultation_for_session(session["id"], agent_only=True)
            if open_item:
                if open_item["state"] not in {"awaiting_lead", "awaiting_orchestrator", "awaiting_owner", "discussing"}:
                    raise ValueError("this agent's owner question is being delivered or has already settled")
                cid = open_item["id"]
                revision = open_item["revision"] + 1
                state = (
                    advance_consultation(open_item["state"], "agent_followup_owner")
                    if open_item["state"] in {"awaiting_owner", "discussing"}
                    else "awaiting_owner"
                )
                self.store.retire_question_notification(cid, open_item["revision"])
                self.store.q.revise_consultation(id=cid, state=state, revision=revision, **content)
            else:
                cid = str(uuid.uuid4())
                revision = 1
                state = "awaiting_owner"
                self.store.q.open_consultation(
                    id=cid, job_id=job_id, session_id=session["id"], state=state, revision=revision, **content
                )
            message_body = {
                "title": title.strip(),
                "question": question.strip(),
                **normalized,
                "options": normalized_options,
            }
            self.store.q.insert_consultation_message(
                id=str(uuid.uuid4()),
                consultation_id=cid,
                revision=revision,
                role="agent",
                kind="question",
                body=json.dumps(message_body),
                idempotency_key=idempotency_key,
            )
            if root := self.store.envelopes.active_root(session["id"]):
                self.store.envelopes.link(f"consultation:{cid}", root)
            self.store.q.notify_owner_of_question(id=str(uuid.uuid4()), consultation_id=cid, revision=revision)
            self.store.q.job_needs_owner(job_id=job_id)
            self.store.wake_parent_consultation(
                self.store.q, job_id, cid, revision, title.strip(), normalized["decision_needed"], normalized_options,
            )
        await self.emit(
            session["id"],
            "consultation",
            consultation_id=cid,
            title=title.strip(),
            question=question.strip(),
            state=state,
            revision=revision,
            **normalized,
            options=normalized_options,
        )
        return cid

    def mark_notification_read(self, notification_id: str) -> None:
        self.store.mark_notification_read(notification_id)
        for wake in self.notification_wakes:
            wake.set()

    async def ignore_question(self, consultation_id: str, expected_revision: int, note: str = "") -> dict[str, Any]:
        """Dismiss a question without choosing an option. A note the owner wrote goes to the agent as their reply."""
        self.expire_owner_questions()
        c = self.store.consultation_by_id(consultation_id)
        if not c or type(expected_revision) is not int or expected_revision != c["revision"]:
            raise ValueError("question revision is stale or unavailable")
        if not isinstance(note, str) or len(note) > 60000:
            raise ValueError("a note is text of at most 60000 characters")
        note = note.strip()
        host_owned = self.store.mailbox_question(c) or self.store.q.pr_repair_circuit_for_consultation(
            consultation_id=consultation_id
        )
        if not host_owned:
            self._replay_runner_journal(c["session_id"])
        result = self.store.answer_consultation_durable(
            job_id=c["job_id"],
            consultation_id=consultation_id,
            expected_revision=expected_revision,
            key=f"ignore:{consultation_id}",
            answered_by="director",
            ignore=True,
            message=note,
        )
        if not host_owned:
            if self.store.conversation_wake_pending(c["job_id"]):
                wake_dispatcher(self.driver_path.parent if self.driver_path else None)
            if runner := self.runner_client(c["session_id"]):
                await self._deliver_pending_replies(c["session_id"], runner)
        return {"ok": True, "question_state": result["state"]}

    def expire_owner_questions(self, *, now: datetime | None = None) -> int:
        """Retire overdue owner questions subject to the timeout, including ones already read."""
        now = (now or datetime.now(UTC)).astimezone(UTC)
        cutoff = now - timedelta(seconds=self.owner_question_ttl)
        questions = [
            asdict(row)
            for row in self.store.q.overdue_owner_questions(cutoff=cutoff.strftime("%Y-%m-%d %H:%M:%S")).fetchall()
        ]
        expired, queued_wake = 0, False
        with self.store.db:
            for question in questions:
                state = advance_consultation("awaiting_owner", "timeout")
                changed = self.store.q.expire_owner_question(
                    state=state, id=question["id"], revision=question["revision"]
                )
                if not changed:
                    continue
                self.store.retire_question_notification(question["id"], question["revision"])
                event = {
                    "type": "consultation",
                    "consultation_id": question["id"],
                    "revision": question["revision"],
                    "state": state,
                }
                self.store.q.record_consultation_event(
                    job_id=question["job_id"], session_id=question["session_id"], body=json.dumps(event)
                )
                job_id, session_id = question["job_id"], question["session_id"]
                session = self.store.console_session(session_id)
                if (
                    session
                    and session["task_ref"] == f"goal:{job_id}"
                    and self.store.job(job_id)["state"] not in {storms.ARCHIVED, storms.DONE, storms.STOPPED}
                ):
                    # Reuse the durable wake outbox so the notice follows a replaced head.
                    key = f"consultation-expired:{question['id']}:{question['revision']}"
                    self.store.q.insert_agent_wake(
                        id=key,
                        job_id=job_id,
                        conversation_id=None,
                        session_id=session_id,
                        wake_key=key,
                        wake_at=now.isoformat(),
                        reason=f"Consultation {question['id']} ({question['title']}) expired without an owner response.",
                    )
                    queued_wake = True
                self.store.q.resume_job_from_owner(job_id=job_id)
                expired += 1
        if queued_wake:
            wake_dispatcher(self.driver_path.parent if self.driver_path else None)
        return expired

    async def sweep_owner_questions(self) -> None:
        while True:
            try:
                self.expire_owner_questions()
                self.store.settle_owner_waits()
            except sqlite3.OperationalError:
                _LOG.exception("Could not reconcile owner questions")
            await asyncio.sleep(15)

    async def reply(
        self,
        job_id: str,
        message: str,
        key: str,
        attachments: list[dict[str, Any]] | None = None,
        *,
        consultation_id: str | None = None,
        expected_revision: int | None = None,
        option_id: str | None = None,
        source: str = "owner",
    ) -> dict[str, Any]:
        attachments = attachments or []
        if not isinstance(key, str) or not key or len(key) > 128:
            raise ValueError("reply idempotency key must be 1–128 characters")
        if expected_revision is not None and (
            isinstance(expected_revision, bool) or not isinstance(expected_revision, int) or expected_revision < 1
        ):
            raise ValueError("expected consultation revision must be a positive integer")
        existing = self.store.q.reply(idempotency_key=key)
        existing = asdict(existing) if existing else None
        if existing:
            if (
                existing["consultation_id"] != (consultation_id or existing["consultation_id"])
                or existing["message"] != message
                or json.loads(existing["attachments"]) != attachments
            ):
                raise ValueError("idempotency key was reused with a different consultation reply")
            return {"status": existing["status"], "duplicate": True}
        self.expire_owner_questions()
        c = self.store.consultation_by_id(consultation_id) if consultation_id else self.store.consultation(job_id)
        if not c or c["job_id"] != job_id:
            raise ValueError("consultation does not exist for this job")
        if expected_revision is not None and expected_revision != c["revision"]:
            raise ValueError(f"stale consultation revision; current revision is {c['revision']}")
        if source != "owner":
            raise ValueError("this consultation is not accepting an owner response")
        result = self.store.answer_consultation_durable(
            job_id=job_id,
            consultation_id=c["id"],
            expected_revision=c["revision"],
            key=key,
            answered_by="director",
            option_id=option_id,
            message=message,
            attachments=attachments,
        )
        state = result["state"]
        if self.store.mailbox_question(c):
            return {"status": state, "duplicate": result["duplicate"]}
        if result["duplicate"]:
            return {"status": result["status"], "duplicate": True}
        if self.store.conversation_wake_pending(job_id):
            wake_dispatcher(self.driver_path.parent if self.driver_path else None)
        if self.store.acceptance_question(c):
            return {"status": state if option_id else "queued", "duplicate": False}
        if result["host_owned"]:
            return {"status": state, "duplicate": False, "decision_revision": result["decision_revision"]}
        if option_id:
            if runner := self.runner_client(c["session_id"]):
                await self._deliver_pending_replies(c["session_id"], runner)
            return {"status": state, "duplicate": False, "decision_revision": result["decision_revision"]}
        await self.emit(
            c["session_id"], "delivery", status="saved", detail="owner reply persisted in the consultation outbox"
        )
        if self.runner_root is None and not self.store.conversation_for_job(job_id):
            if not self.store.claim_consultation_reply(c["session_id"], key) or not self.store.finish_consultation_reply(
                c["session_id"], key, "accepted"
            ):
                return {"status": self.store.q.reply(idempotency_key=key).status, "duplicate": False}
            await self.emit(c["session_id"], "message_end", role="user", message=message, attachments=attachments)
            await self.emit(
                c["session_id"], "delivery", status="accepted", detail="simulated runner accepted owner reply"
            )
            return {"status": "accepted", "duplicate": False}
        runner = self.runner_client(c["session_id"])
        if not runner:
            return {"status": "queued", "duplicate": False}
        await self._deliver_pending_replies(c["session_id"], runner)
        status = self.store.q.reply(idempotency_key=key).status
        return {"status": status, "duplicate": False}

    def _goal_commands_available(self, session: dict[str, Any]) -> bool:
        return (
            session_allows(session["session_class"], session["status"], "tune")
            and job_goal(self.store, session["job_id"]) is not None
        )

    def _reload_available(self, session: dict[str, Any]) -> bool:
        return session.get("task_ref") == f"goal:{session['job_id']}" and session_allows(
            session["session_class"], session["status"], "continue_session"
        )

    async def commands(self, session: dict[str, Any]) -> list[Command]:
        live = session["status"] == "running"
        reported = None
        if live and (runner := self.runner_client(session["id"])):
            try:
                reported = await asyncio.wait_for(runner.commands(), timeout=1.5)
            except (OSError, RuntimeError, ValueError):
                pass  # Don't advertise a command this runner can't confirm it supports.
        commands = console_commands(runner=reported is not None, prime=self._goal_commands_available(session))
        if not self._reload_available(session):
            commands = [command for command in commands if command["name"] != "/reload"]
        # A resident from before /reload became reserved might report an extension of the same name.
        commands.extend(command for command in reported or [] if command["name"] != "/reload")
        return sorted(commands, key=lambda command: (command["kind"], command["name"].casefold()))

    async def _run_slash(
        self, session: dict[str, Any], name: str, arguments: str, message: str, key: str
    ) -> dict[str, Any]:
        sid, job = session["id"], session["job_id"]
        if name == "/reload":
            if arguments:
                raise ValueError("Usage: /reload")
            if session["status"] != "running":
                raise ValueError("/reload needs a live session")
            if not self._reload_available(session):
                raise ValueError("/reload is only available on a conversation or storm head")
            if self.session_paused(sid):
                raise ValueError("Play the storm before running /reload")
            if not self.driver_path or not (runner := self.runner_client(sid)):
                raise ValueError("The session's runner or dispatcher is unavailable")
            try:
                summary = await asyncio.wait_for(runner.summary(), timeout=2)
                sequence = reload_idle_sequence(summary)
                snapshot = await asyncio.wait_for(runner.snapshot(), timeout=2)
            except (OSError, RuntimeError, TimeoutError) as exc:
                raise ValueError("/reload could not reach the live Pi runner") from exc
            settings = {
                "pi_id": snapshot.get("pi_session_id"),
                "model": validate_chat_model(snapshot.get("chat_model")),
                "compact_at_tokens": snapshot.get("compact_at_tokens"),
                "sequence": snapshot["last_sequence"],
            }
            self.store.request_session_reload(job, sid, key, sequence, settings)
            wake_dispatcher(self.driver_path.parent)
            return {
                "feedback": "Reload requested. Firestorm will reopen this session with refreshed tools and resources."
            }
        if name == "/help":
            if arguments:
                raise ValueError("Usage: /help")
            commands = await self.commands(session)
            return {
                "feedback": "Available commands: " + ", ".join(command["name"] for command in commands) + ".",
                "commands": commands,
            }
        if name == "/status":
            if arguments:
                raise ValueError("Usage: /status")
            activity = self.store.session_activity(sid, session["status"])
            label = "Paused" if self.session_paused(sid) else activity["label"]
            return {"feedback": f"Session {sid}: {label}."}
        if name == "/clear":
            raise ValueError(
                "/clear is not supported in a Firestorm session. Start a separate conversation for a clean context."
            )
        if session["status"] != "running":
            raise ValueError("This command needs a live session. Send a message to wake the conversation first.")
        if name in {"/goal", "/subgoal"}:
            if not self._goal_commands_available(session):
                raise ValueError(f"{name} is only available on a prime with a goal")
            if name == "/goal":
                _change_job_goal(self.store, job, arguments)
                return {"feedback": "Goal restated; the prime will start a fresh session with it."}
            words = arguments.split()
            if not words or words == ["list"]:
                body = {"list": True}
            elif words == ["clear"]:
                body = {"clear": True}
            elif words[0] == "remove" and len(words) == 2 and words[1].isdecimal():
                body = {"remove": int(words[1])}
            elif words[0] in {"list", "clear", "remove"}:
                raise ValueError("Usage: /subgoal [list | clear | remove <n> | <new subgoal>]")
            else:
                body = {"add": arguments}
            subgoals = _change_job_subgoals(self.store, job, body)
            listing = " ".join(f"{index}. {subgoal}" for index, subgoal in enumerate(subgoals, 1))
            return {"feedback": f"Subgoals: {listing or 'none'}", "subgoals": subgoals}
        if self.session_paused(sid) and (name != "/model" or arguments):
            raise ValueError("Play the storm before running this command")
        runner = self.runner_client(sid)
        if not runner:
            raise ValueError("The session's Pi runner is unavailable")
        try:
            result = await runner.run_slash(key, message)
            if (sequence := result.pop("model_sequence", None)) and self.store.console_session(sid)["runner_cursor"] < sequence:
                # A successful change is already durable in the runner journal. Project it before replying
                # so an immediate restart uses the new launch configuration, even if the tail is behind.
                self._replay_runner_journal(sid)
                if self.store.console_session(sid)["runner_cursor"] < sequence:
                    result["error"] = (
                        result.get("error") or result.pop("feedback")
                    ) + " Firestorm could not confirm persistence."
            return result
        except (OSError, RuntimeError) as exc:
            raise ValueError(str(exc) or "The runner did not confirm the command outcome") from exc

    async def message(self, session_id: str, message: str, key: str, uploads: list[dict[str, Any]]) -> dict[str, Any]:
        session = self.store.console_session(session_id)
        command = slash_command(message)
        if command and command[0] == "/reload":
            if command[1]:
                raise ValueError("Usage: /reload")
            if not session or session["status"] != "running":
                raise ValueError("/reload needs a live session")
        if not session or session["status"] not in {"running", "hibernating", "hibernated"}:
            raise ValueError("messages can only be sent to a live or hibernated agent session")
        conversation = self.store.conversation_for_job(session["job_id"])
        if conversation and conversation["state"] in CONVERSATION_END_STATES:
            raise ValueError("this conversation is closed")
        if command:
            if uploads:
                raise ValueError("Remove attachments before running a session command")
            result = await self._run_slash(session, *command, message, key)
            return {"status": "rejected" if "error" in result else "handled", **result}
        if not conversation and session["status"] != "running":
            if self.store.session_reload_status(session_id):
                raise ValueError("This runner is reloading or has been replaced; send to the refreshed session")
            raise ValueError("this parked session no longer belongs to a conversation; send to a live session")
        if not message.strip() and not uploads:
            raise ValueError("message or attachment is required")
        # A text-only chat has no tool to read a file: text too large for the prompt is refused here, not queued.
        text_only = bool(conversation) and job_settings(self.store, session["job_id"]).text_only
        attachments = self._save_uploads(session_id, uploads, reads_files=not text_only)
        if conversation:
            result = self.store.queue_session_message(session["job_id"], session_id, key, message, attachments)
            if result["status"] == "queued":
                wake_dispatcher(self.driver_path.parent if self.driver_path else None)
            return result
        existing = self.store.q.session_message(idempotency_key=key)
        existing = asdict(existing) if existing else None
        if existing:
            if (
                existing["session_id"] != session_id
                or existing["message"] != message
                or json.loads(existing["attachments"]) != attachments
            ):
                raise ValueError("idempotency key was reused with a different message")
            return {
                "status": existing["status"],
                "duplicate": True,
                **({"error": "runner previously rejected this message"} if existing["status"] == "rejected" else {}),
            }
        paused = self.session_paused(session_id)
        with self.store.q.transaction(mode="IMMEDIATE") as tx:
            # An owner send may race the dispatcher's reload fence on another connection.
            if tx.session(id=session_id).status != "running":
                raise ValueError("The runner is no longer live; wait for the refreshed session")
            tx.insert_session_message(
                idempotency_key=key,
                session_id=session_id,
                message=message,
                status="queued" if paused else "sending",
                attachments=json.dumps(attachments),
            )
        if paused:
            await self.emit(
                session_id,
                "delivery",
                status="queued",
                detail="Message queued until the storm resumes",
            )
            return {"status": "queued", "duplicate": False}
        runner = self.runner_client(session_id)
        if runner:
            try:
                result = await runner.send_message(key, message, attachments)
                status = result.get("status", "uncertain")
            except RunnerSuspended:
                status = "queued"
            except RunnerRejected as exc:
                status = "rejected"
                error = str(exc)
                await self.emit(session_id, "delivery", status=status, detail=error, command_id=key)
            except (OSError, ConnectionError, RuntimeError) as exc:
                status = "uncertain"
                await self.emit(
                    session_id,
                    "delivery",
                    status=status,
                    detail=f"runner outcome could not be confirmed: {exc}",
                    command_id=key,
                )
            self.store.q.set_session_message_status(status=status, idempotency_key=key)
            self.store.db.commit()
            if status not in {"uncertain", "rejected"}:
                await self.emit(
                    session_id,
                    "delivery",
                    status=status,
                    detail="Pi RPC command result recorded by the activation runner",
                )
            return {"status": status, "duplicate": False, **({"error": error} if status == "rejected" else {})}
        await self.emit(
            session_id, "delivery", status="sending", detail="dispatching message to this activation's runner"
        )
        await self.emit(session_id, "message_end", role="user", message=message, attachments=attachments)
        self.store.q.set_session_message_status(status="observed", idempotency_key=key)
        self.store.db.commit()
        await self.emit(session_id, "delivery", status="observed", detail="runner journal observed the owner message")
        return {"status": "observed", "duplicate": False}

    def _save_uploads(
        self, session_id: str | None, uploads: list[dict[str, Any]], *, reads_files: bool = True
    ) -> list[dict[str, Any]]:
        """Check and keep uploads as content-addressed artifacts; with no session yet, keep only the files.

        What the batch as a whole may hold is checked before any file is kept: its total, and, for a session with no
        tool to read a file (`reads_files` false: text-only), text too large to go in the prompt."""
        if not isinstance(uploads, list) or len(uploads) > MAX_ATTACHMENTS:
            raise ValueError("attach up to four files per message")
        sizes = []
        for upload in uploads:
            encoded = upload.get("data", "") if isinstance(upload, dict) else ""
            encoded = encoded if isinstance(encoded, str) else ""
            sizes.append(len(encoded) * 3 // 4 - (len(encoded) - len(encoded.rstrip("="))))  # base64's decoded size
            name = str(upload.get("name", "")) if isinstance(upload, dict) else ""
            is_text = Path(name).suffix.lower() in TEXT_SUFFIXES
            if not reads_files and is_text and sizes[-1] > INLINE_TEXT_BYTES:
                raise ValueError(UNREADABLE_TEXT_ERROR)
        if sum(sizes) > MAX_BATCH_BYTES:
            raise ValueError(BATCH_SIZE_ERROR)
        result = []
        image_total = batch_total = 0
        for upload in uploads:
            if not isinstance(upload, dict):
                raise ValueError("invalid attachment")
            filename = Path(str(upload.get("name", "attachment"))).name
            name = filename[:180] or "attachment"
            suffix = Path(filename).suffix.lower()
            # The browser MIME is often empty, generic, or platform-dependent for source files.
            # Normalize recognized text extensions to inert types regardless of what it sent.
            text_mime = TEXT_SUFFIXES.get(suffix)
            mime_type = text_mime or str(upload.get("mime_type", "")).lower()
            if not text_mime and mime_type not in IMAGE_SUFFIXES:
                raise ValueError("attach a supported UTF-8 text file or a PNG, JPEG, WebP, or GIF image")
            encoded = upload.get("data", "")
            limit = MAX_TEXT_BYTES if text_mime else MAX_IMAGE_BYTES
            if isinstance(encoded, str) and len(encoded) > 4 * ((limit + 2) // 3):
                raise ValueError(TEXT_SIZE_ERROR if text_mime else IMAGE_SIZE_ERROR)
            try:
                data = base64.b64decode(encoded, validate=True)
            except (binascii.Error, ValueError, TypeError) as exc:
                raise ValueError("invalid attachment data") from exc
            batch_total += len(data)
            if batch_total > MAX_BATCH_BYTES:
                raise ValueError(BATCH_SIZE_ERROR)
            if text_mime:
                decode_text(data)
            else:
                suffix = IMAGE_SUFFIXES[mime_type]
                image_total += len(data)
                if not data or len(data) > MAX_IMAGE_BYTES or image_total > MAX_IMAGE_TOTAL_BYTES:
                    raise ValueError(IMAGE_SIZE_ERROR)
                signatures = {
                    "image/png": (b"\x89PNG\r\n\x1a\n",),
                    "image/jpeg": (b"\xff\xd8\xff",),
                    "image/gif": (b"GIF87a", b"GIF89a"),
                    "image/webp": (b"RIFF",),
                }
                if not data.startswith(signatures[mime_type]) or (mime_type == "image/webp" and data[8:12] != b"WEBP"):
                    raise ValueError("image content does not match its file type")
            digest = hashlib.sha256(data).hexdigest()
            artifact_id = f"{digest}{suffix}"
            path = self.store.artifact_root / artifact_id
            if not path.exists():
                temp = path.with_suffix(path.suffix + f".{uuid.uuid4().hex}.tmp")
                temp.write_bytes(data)
                os.chmod(temp, 0o600)
                os.replace(temp, path)
            if session_id is not None:
                self.store.q.record_artifact(
                    id=artifact_id,
                    session_id=session_id,
                    name=name,
                    mime_type=mime_type,
                    size=len(data),
                    sha256=digest,
                    path=str(path),
                )
                self.store.q.record_artifact_delivery(artifact_id=artifact_id, recipient=session_id)
            result.append(
                {
                    "id": artifact_id,
                    "name": name,
                    "mime_type": mime_type,
                    "size": len(data),
                    "sha256": digest,
                    "url": f"/api/artifacts/{artifact_id}",
                }
            )
        return result


runtime: Runtime

#: Templates load by name, so a page can extend the console's shell.
_TEMPLATES = jinja2.Environment(
    autoescape=True,
    loader=jinja2.FunctionLoader(lambda name: files("firestorm").joinpath(f"templates/{name}").read_text()),
)
_TEMPLATES.globals.update(upload_images=tuple(IMAGE_SUFFIXES), upload_text_suffixes=tuple(TEXT_SUFFIXES))
_TEMPLATES.globals["shell_css_version"] = hashlib.sha256(
    files("firestorm").joinpath("static/shell.css").read_bytes()
).hexdigest()[:12]
# Scripts and stylesheets under /app change with the console; stamp them so a phone that has
# visited before doesn't keep yesterday's (the sheet, the bell, the dark palette) until its cache
# gives up.
_TEMPLATES.globals["app_asset_version"] = hashlib.sha256(
    b"".join(
        path.read_bytes()
        for path in sorted(files("firestorm").joinpath("static").iterdir(), key=str)
        if path.name.endswith((".js", ".css"))
    )
).hexdigest()[:12]
# What this console is made from: an open page compares it with the version its feed reports, and reloads when the
# console has changed under it (static/version.js).
_TEMPLATES.globals["server_version"] = SERVER_VERSION
_TEMPLATES.globals["delegated_answer_attribution"] = delegated_answer_attribution
# The livery's stylesheet is served unversioned at /static/tfi.css; without this a browser keeps
# yesterday's kit (and, say, an unstyled menu button) until its cache gives up.
_TEMPLATES.globals["livery_css_version"] = hashlib.sha256(
    files("tfi_livery").joinpath("static/tfi.css").read_bytes()
).hexdigest()[:12]


def render(name: str, **context: Any) -> HTMLResponse:
    return HTMLResponse(_TEMPLATES.get_template(name).render(**context))


async def sidebar_fragment(request: Request) -> HTMLResponse:
    """Render just the project navigation using the caller's current page selection."""
    query = request.query_params
    job_id = query.get("job")
    nav = navigation(
        runtime.store,
        job_id=job_id,
        project=query.get("project"),
        conversation_id=query.get("conversation"),
        project_home=query.get("project_home"),
    )
    response = render("sidebar_projects.html", nav=nav)
    response.headers["Cache-Control"] = "no-store"
    return response


#: The new-session page asks one of these, in its own words; `{}` is the project.
ASKS = (
    "What's on fire in {}?",
    "What should the agents take on in {}?",
    "Point Firestorm at something in {}.",
    "What's the next thing to land in {}?",
    "What needs doing in {}?",
    "Where should we dig in {}?",
)


_ReadResult = TypeVar("_ReadResult")


async def _read_in_worker(read: Callable[[Store, Path | None], _ReadResult]) -> _ReadResult:
    state_path, driver_path = runtime.store.path, runtime.driver_path

    def run() -> _ReadResult:
        store = Store.open_read_only(state_path)
        try:
            return read(store, driver_path)
        finally:
            store.db.close()

    return await anyio.to_thread.run_sync(run)


async def events_api(request: Request) -> JSONResponse:
    try:
        filters = EventFilters.parse(request.query_params)
    except ValueError as exc:
        return JSONResponse({"error": str(exc)}, status_code=400)
    health = request.query_params.get("graph") == "1"
    graph = _self_graph(filters.job_id, draw=False) if filters.job_id and (filters.node or health) else None
    return JSONResponse(
        await _read_in_worker(lambda store, path: read_events(store, path, filters, graph=graph, health=health)),
        headers={"Cache-Control": "no-store"},
    )


async def scoreboard_view(request: Request) -> HTMLResponse:
    """How changes are landing: open pull requests by whose turn it is, and the window's landed figures."""
    window = request.query_params.get("window", DEFAULT_WINDOW)
    board = await _read_in_worker(lambda store, path: read_scoreboard(path, store, window=window))
    return render("scoreboard.html", nav=navigation(runtime.store), board=board)


class _Shared:
    """One answer for everyone who asks within `seconds`: a public page costs the same for one reader or a thousand."""

    def __init__(self, seconds: float) -> None:
        self.seconds = seconds
        self._kept: dict[str, tuple[float, Any]] = {}
        self._locks: dict[str, asyncio.Lock] = {}

    async def get(self, key: str, load: Callable[[], Awaitable[Any]]) -> Any:
        async with self._locks.setdefault(key, asyncio.Lock()):
            kept = self._kept.get(key)
            if kept is None or time.monotonic() - kept[0] >= self.seconds:
                kept = self._kept[key] = (time.monotonic(), await load())
            return kept[1]

    def clear(self) -> None:
        self._kept.clear()
        self._locks.clear()


_public_boards = _Shared(30)
_public_floors = _Shared(2)
_floor = Floor()


def _public(response: Response, seconds: int) -> Response:
    """Headers for a page anyone may load: it may be cached briefly, runs only its own files, and is not framed."""
    response.headers["Cache-Control"] = f"public, max-age={seconds}"
    response.headers["Content-Security-Policy"] = (
        "default-src 'none'; script-src 'self'; style-src 'self' 'unsafe-inline'; img-src 'self' data:; "
        "font-src 'self' data:; connect-src 'self'; base-uri 'none'; form-action 'none'; frame-ancestors 'none'"
    )
    response.headers["Referrer-Policy"] = "no-referrer"
    response.headers["X-Content-Type-Options"] = "nosniff"
    return response


class _PublicFiles(StaticFiles):
    """The public pages' own scripts. A module imports its neighbours by plain name, so a browser asks each time."""

    def file_response(self, *args: Any, **kwargs: Any) -> Response:
        response = super().file_response(*args, **kwargs)
        response.headers["Cache-Control"] = "no-cache"
        response.headers["X-Content-Type-Options"] = "nosniff"
        return response


async def public_scoreboard_view(request: Request) -> Response:
    """The scoreboard's counts and timings for anyone: no titles, questions, links or money."""
    window = request.query_params.get("window", DEFAULT_WINDOW)
    window = window if window in WINDOWS else DEFAULT_WINDOW

    def read(store: Store, path: Path | None) -> dict[str, Any]:
        reviews = review_watches(store, path)
        storms: dict[str, str] = {}
        for storm_id, _repo, url in reviews:
            storms.setdefault(url.rstrip("/"), storm_id)
        return public_board(read_scoreboard(path, store, window=window, reviews=reviews), storms)

    board = await _public_boards.get(window, lambda: _read_in_worker(read))
    return _public(render("public_scoreboard.html", board=board), 30)


async def fishtank_view(_request: Request) -> Response:
    """The agents at work, live, for anyone. The page itself holds no data: it asks for the feed below."""
    return _public(render("fishtank.html"), 60)


async def fishtank_feed(_request: Request) -> Response:
    async def load() -> bytes:
        floor, live = await _read_in_worker(
            lambda store, path: _floor.read(store, path, invocation=lambda s, job_id: _invocation(job_id, s))
        )
        for row, session_id in live:
            row["doing"] = doing(runtime.store, session_id)
        return json.dumps(floor, separators=(",", ":")).encode()

    return _public(Response(await _public_floors.get("floor", load), media_type="application/json"), 2)


async def archive_view(request: Request) -> HTMLResponse:
    """Storms and chats that have ended, which the sidebar leaves out, found by searching their names."""
    query = request.query_params.get("q", "")[:300]
    return render("archive.html", nav=navigation(runtime.store), archive=archived_work(runtime.store, query))


async def scoreboard_json(request: Request) -> JSONResponse:
    """The scoreboard's figures and rows, for agents and scripts."""
    window = request.query_params.get("window", DEFAULT_WINDOW)
    board = await _read_in_worker(lambda store, path: read_scoreboard(path, store, window=window))
    return JSONResponse(
        {**board, "live": [asdict(tile) for tile in board["live"]], "windowed": [asdict(t) for t in board["windowed"]]}
    )


async def watch_briefings_api(request: Request) -> JSONResponse:
    try:
        query = BriefingQuery.parse(request.query_params)
    except ValueError as exc:
        return JSONResponse({"error": str(exc)}, status_code=400)
    return JSONResponse(
        read_briefing(runtime.store, runtime.driver_path, query),
        headers={"Cache-Control": "no-store"},
    )


async def events_page(request: Request) -> HTMLResponse:
    error = None
    try:
        filters = EventFilters.parse(request.query_params)
    except ValueError as exc:
        error, filters = str(exc), EventFilters()
    graph = _self_graph(filters.job_id, draw=False) if filters.job_id and filters.node else None
    feed = (
        await _read_in_worker(lambda store, path: read_events(store, path, filters, graph=graph))
        if error is None
        else {"events": []}
    )
    query = {k: v for k, v in asdict(filters).items() if v and k not in {"kind", "include_noop"}}
    if filters.include_noop:
        query["include_noop"] = "1"
    chips = [
        {"kind": kind, "href": "/events?" + urlencode({**query, **({"kind": kind} if kind else {})})}
        for kind in (None, *EVENT_KINDS)
    ]
    job = runtime.store.job(filters.job_id) if filters.job_id else None
    project = filters.project or (job or {}).get("project")
    storm = job if job and not _standalone_url(job["id"]) else None
    sidebar = (
        _storm_sidebar(storm["id"])
        if storm
        else {
            "nav": navigation(runtime.store, project=project),
            "sidebar_context": {"project": project} if project else {},
        }
    )
    response = render(
        "events.html", job=storm, filters=filters, events=feed["events"], chips=chips, error=error, **sidebar
    )
    if error:
        response.status_code = 400
    response.headers["Cache-Control"] = "no-store"
    return response


def _waiting_questions() -> list[dict[str, Any]]:
    """Questions awaiting the owner, each with how long it has waited."""
    now = datetime.now(timezone.utc)
    return [
        {
            **row,
            "actor_label": session_display(row["session_class"]).label if row["session_class"] else None,
            "waited": waited(row.get("asked_at"), now),
        }
        for row in runtime.store.console_pending_questions()
    ]


async def index(request: Request) -> HTMLResponse:
    """A new session: detached chat by default, or cold-boot onboarding when no projects exist."""
    projects = runtime.store.projects()
    valid = [item for item in projects if not item.get("error")]
    names = [item["name"] for item in valid]
    asked = request.query_params.get("project")
    project = asked if asked in names else (names[0] if names else None)
    selected_project = next((item for item in valid if item["name"] == project), None)
    nav = navigation(runtime.store, project=project, registered_projects=projects)
    instance = _instance()
    templates = (
        available_templates(instance, repository=(selected_project["forge"].rstrip("/"), selected_project["name"]))
        if instance and selected_project
        else []
    )
    return render(
        "home.html",
        nav=nav,
        sidebar_context={"project": project} if project else {},
        project=project,
        selected_project=selected_project,
        modes={mode: conversation_policy(mode) for mode in conversation_modes("console_menu")},
        default_mode=DEFAULT_CONVERSATION_MODE,
        templates=templates,
        projects=projects,
        ask=random.choice(ASKS),
        pending_questions=_waiting_questions(),
        storms=_storm_cards(nav, project) if project else [],
        default_chat_model=DEFAULT_CHAT_MODEL,
        effort_levels=EFFORT_LEVELS,
    )


async def commands_api(request: Request) -> JSONResponse:
    project_name = request.query_params.get("project")
    session_id = request.query_params.get("session_id")
    if session_id is not None and project_name is not None:
        return JSONResponse({"error": "specify project or session_id, not both"}, status_code=400)

    if session_id is None:
        if project_name is not None and (not (project := runtime.store.project(project_name)) or project.get("error")):
            return JSONResponse({"error": "project not found"}, status_code=404)
        return JSONResponse([], headers={"Cache-Control": "no-store"})
    session = runtime.store.console_session(session_id)
    if not session:
        return JSONResponse({"error": "session not found"}, status_code=404)
    return JSONResponse(await runtime.commands(session), headers={"Cache-Control": "no-store"})


def _storm_cards(nav: dict[str, Any], project: str) -> list[dict[str, Any]]:
    """The project's storms that are not archived, live ones first: each one's activity, its latest goal-loop
    grade and how far its active burndown ledgers have moved since tracking began."""
    flows = next((entry["flows"] for entry in nav["projects"] if entry["name"] == project), [])
    cards = []
    for flow in flows:
        if flow["family"] != "Goals" or flow["state"] == "archived":
            continue
        loop = read_goal_loop(runtime.driver_path, flow["id"]) if runtime.driver_path else None
        found = (read_ledgers(runtime.driver_path, flow["id"]) if runtime.driver_path else None) or {}
        active = goal_loop_ledgers(tracked_rows(found), ["trunk"], (loop or {}).get("focus_ledgers", []))["active"]
        deltas = [ledger["delta"] for ledger in active if ledger["delta"] is not None]
        cards.append(
            {
                "id": flow["id"],
                "title": flow["title"],
                "activity": flow["activity"],
                "live": flow["live"],
                "grade": (loop or {}).get("grade"),
                "summary": (loop or {}).get("summary"),
                "delta": sum(deltas) if deltas else None,
            }
        )
    return sorted(cards, key=lambda card: -card["live"])


async def job_mirror(request: Request) -> JSONResponse:
    """A prime's mirror, as the instance's applied bundle declares it: its self-graph as ASCII and DOT,
    and its minions' contracts."""
    job_id = request.path_params["job_id"]
    seen = mirror(runtime.driver_path.parent, job_id, **_invocation(job_id)) if runtime.driver_path else None
    if seen is None:
        return JSONResponse({"error": "no applied bundle names this job as a prime"}, status_code=404)
    return JSONResponse(seen)


async def job_efficacy(request: Request) -> JSONResponse:
    """A prime's latest Efficacy Scorecard and its watchdog's findings."""
    job_id = request.path_params["job_id"]
    found = read_efficacy(runtime.driver_path, job_id) if runtime.driver_path else None
    if found is None or found["sample"] is None:
        return JSONResponse({"error": "no efficacy sample for this job"}, status_code=404)
    if telemetry := read_telemetry(runtime.driver_path, runtime.store, job_id):
        found["telemetry"] = telemetry["summary"]
    try:
        found["prime_duty"] = _prime_duty(request, job_id, datetime.now(timezone.utc))
    except ValueError as exc:
        return JSONResponse({"error": str(exc)}, status_code=400)
    return JSONResponse(found)


async def job_mailbox(request: Request) -> JSONResponse:
    """Read-only directed queue pressure, actor cycles and causal critical paths."""
    job_id = request.path_params["job_id"]
    if not runtime.store.job(job_id):
        return JSONResponse({"error": "no such job"}, status_code=404)
    return JSONResponse(mailbox_snapshot(runtime.driver_path, job_id))


async def job_telemetry(request: Request) -> JSONResponse:
    """A storm's task lifecycle timings and rolling summary."""
    found = read_telemetry(runtime.driver_path, runtime.store, request.path_params["job_id"])
    return JSONResponse(found) if found else JSONResponse({"error": "no such prime storm"}, status_code=404)


def _instance() -> Path | None:
    return runtime.driver_path.parent if runtime.driver_path else None


async def bundles_json(_: Request) -> JSONResponse:
    """List applied bundles and their actor prompts."""
    instance = _instance()
    return JSONResponse(editing.applied_payload(editing.applied(instance) if instance else {}))


async def bundle_json(request: Request) -> JSONResponse:
    instance, bundle_id = _instance(), request.path_params["bundle_id"]
    try:
        found = editing.bundle(instance, bundle_id) if instance else None
    except (BundleError, OSError, KeyError):
        found = None
    if found is None:
        return JSONResponse({"error": f"no bundle {bundle_id}"}, status_code=404)
    return JSONResponse({"manifest_id": found.manifest_id, **found.manifest})


async def revise_bundle_actor(request: Request) -> JSONResponse:
    """Revise an applied actor bundle's prompt, model, budget or timeouts, as a new bundle."""
    body = await request.json()
    try:
        revised = editing.revise_actor(
            _instance(),
            group_name=body["flowset"],
            target=body["target"],
            note=str(body.get("note") or ""),
            attr=body.get("attr"),
            template_source=body.get("template_source"),
            model=body.get("model"),
            thinking=body.get("thinking"),
            parameters=body.get("parameters"),
            budget_seconds=body.get("budget_seconds"),
            timeouts=body.get("timeouts"),
        )
    except (BundleError, KeyError, TypeError, ValueError) as exc:
        return JSONResponse({"error": str(exc)}, status_code=409)
    return JSONResponse({"ok": True, "manifest_id": revised.manifest_id})


async def revise_bundle_capacity(request: Request) -> JSONResponse:
    instance = _instance()
    if instance is None:
        return JSONResponse({"error": "no applied Stormfile instance"}, status_code=404)
    try:
        body = await request.json()
        target = body["target"]
        if not isinstance(target, str) or not runtime.store.job(target):
            raise ValueError("capacity needs a registered storm or minion")
        revised = editing.revise_capacity(
            instance,
            group_name=body["flowset"],
            target=target,
            slots=body.get("slots"),
            note=body["note"],
            expected_manifest_id=body["expected_manifest_id"],
            max_open=body.get("max_open"),
            allocation=body.get("allocation"),
        )
    except (ValueError, KeyError, TypeError) as exc:
        return JSONResponse({"error": str(exc)}, status_code=409)
    return JSONResponse({"ok": True, "manifest_id": revised.manifest_id})


async def storm_lifecycle(request: Request) -> JSONResponse:
    """The director plays, pauses, stops or archives a storm from the console: any storm, not only a campaign."""

    job_id = request.path_params["job_id"]
    if not runtime.store.job(job_id) or runtime.store.conversation_for_job(job_id):
        return JSONResponse({"error": "no such storm"}, status_code=404)
    try:
        action = str((await request.json()).get("action") or "")
        if action == "archive":
            said = storms.archive(runtime.store, job_id, runtime.driver_path.parent if runtime.driver_path else None)
        elif action in ("play", "pause", "stop"):
            said = {"play": storms.resume, "pause": storms.pause, "stop": storms.stop}[action](runtime.store, job_id)
        else:
            raise ValueError("action is play, pause, stop or archive")
    except ValueError as exc:
        return JSONResponse({"error": str(exc)}, status_code=409)
    return JSONResponse({"ok": True, "said": said, "state": (runtime.store.job(job_id) or {}).get("state")})


async def minion_catalog_json(request: Request) -> JSONResponse:
    """What a prime can bring online: every minion it can name and the applied bundles' minion targets."""
    job_id = request.query_params.get("job", "")
    if not runtime.store.job(job_id):
        return JSONResponse({"error": f"there is no job {job_id}"}, status_code=404)
    try:
        return JSONResponse({"job": job_id, "minions": minion_catalog(runtime.store, job_id, _instance())})
    except ValueError as exc:
        return JSONResponse({"error": str(exc)}, status_code=409)


async def attach_job_minion(request: Request) -> JSONResponse:
    """Attach a minion to a prime by reference; its head keeps its session."""
    job_id = request.path_params["job_id"]
    try:
        body = await request.json()
        kind, attached = attach_minion(
            runtime.store,
            job_id,
            str(body.get("minion") or ""),
            note=f"the director attached the {body.get('minion')} minion",
            instance_root=_instance(),
        )
    except (TypeError, ValueError, KeyError) as exc:
        return JSONResponse({"error": str(exc)}, status_code=409)
    return JSONResponse({"ok": True, "kind": kind, "minions": attached})


async def rename_job(request: Request) -> JSONResponse:
    """The director renames a storm or conversation from its gear; the name sticks over automatic retitles."""
    job_id = request.path_params["job_id"]
    try:
        title = (await request.json()).get("title")
    except (TypeError, ValueError, AttributeError):
        title = None
    try:
        title = runtime.store.rename_job(job_id, title)
    except LookupError as exc:
        return JSONResponse({"error": str(exc)}, status_code=404)
    except ValueError as exc:
        return JSONResponse({"error": str(exc)}, status_code=400)
    for wake in runtime.notification_wakes:
        wake.set()  # Every open tab's sidebar shows the new name now.
    return JSONResponse({"ok": True, "title": title})


async def star_job(request: Request) -> JSONResponse:
    """The director stars a storm or conversation to keep it in the sidebar's Starred section, or unstars it."""
    job_id = request.path_params["job_id"]
    try:
        starred = (await request.json()).get("starred")
    except (TypeError, ValueError, AttributeError):
        starred = None
    if type(starred) is not bool:
        return JSONResponse({"error": "starred is true or false"}, status_code=400)
    if not runtime.store.job(job_id) or not runtime.store.set_job_starred(job_id, starred):
        return JSONResponse({"error": "no such storm or conversation"}, status_code=404)
    for wake in runtime.notification_wakes:
        wake.set()  # Every open tab's sidebar picks the star up now, not at the next poll.
    return JSONResponse({"ok": True, "starred": starred})


async def restate_job_goal(request: Request) -> JSONResponse:
    """The director restates a prime's goal; its head is re-driven on a fresh session with it."""
    job_id = request.path_params["job_id"]
    try:
        goal = str((await request.json()).get("goal") or "").strip()
    except (TypeError, ValueError, AttributeError):
        goal = ""
    try:
        _change_job_goal(runtime.store, job_id, goal)
    except ValueError as exc:
        return JSONResponse({"error": str(exc)}, status_code=409)
    return JSONResponse({"ok": True, "goal": goal})


def _change_job_goal(store: Store, job_id: str, goal: str) -> None:
    if not goal:
        raise ValueError("A goal says what to achieve. Usage: /goal <new goal>")
    if not set_job_goal(store, job_id, goal, note="the director restated the goal"):
        raise ValueError(f"{job_id} is not a prime with a goal")


def _change_job_subgoals(store: Store, job_id: str, body: dict[str, Any]) -> list[str]:
    subgoals = job_subgoals(store, job_id)
    if "subgoals" in body:
        subgoals = list(body["subgoals"])
    elif "add" in body:
        subgoals.append(str(body["add"]))
    elif "remove" in body:
        index = int(body["remove"])
        if not 1 <= index <= len(subgoals):
            raise ValueError(f"there is no subgoal {index}; there are {len(subgoals)}")
        subgoals.pop(index - 1)
    elif body.get("clear"):
        subgoals = []
    elif body.get("list"):
        return subgoals
    else:
        raise ValueError("give subgoals, add, remove, clear or list")
    if not set_job_subgoals(store, job_id, subgoals, note="the director restated the subgoals"):
        raise ValueError(f"{job_id} is not a prime with a goal")
    return subgoals


async def restate_job_subgoals(request: Request) -> JSONResponse:
    """The director adds, removes, clears or restates a prime's numbered subgoals; its head keeps its
    session and hears the new list on its next wake."""
    job_id = request.path_params["job_id"]
    try:
        subgoals = _change_job_subgoals(runtime.store, job_id, await request.json())
    except (TypeError, ValueError, KeyError, AttributeError) as exc:
        return JSONResponse({"error": str(exc)}, status_code=409)
    return JSONResponse({"ok": True, "subgoals": subgoals})


#: A ledger the drawer reads and writes is a file in the job's ledger home, named plainly.
LEDGER_NAME = re.compile(r"[a-z][a-z0-9_-]{0,40}")
PLAN_ITEM = re.compile(r"[a-z0-9][a-z0-9-]{0,80}")


def _ledger_home(job_id: str) -> Path | None:
    instance = _instance()
    return instance / "ledgers" / job_id if instance else None


def _ledger(path: Path) -> dict[str, Any]:
    """A ledger's live items, most actionable first as tattle ranks them, and how many landed or were dropped."""
    from firestorm.trackers.tattle import packaged_tracker  # noqa: PLC0415 -- the tracker needs Node

    items = packaged_tracker(path).state()["items"]
    live = sorted(
        (item for item in items if item["status"] not in ("integrated", "discarded")), key=lambda item: -item["score"]
    )
    return {
        "name": path.stem,
        "integrated": sum(1 for item in items if item["status"] == "integrated"),
        "discarded": sum(1 for item in items if item["status"] == "discarded"),
        "items": [
            {
                "id": item["id"],
                "status": item["status"],
                "holder": item.get("holder"),
                "unmet": item.get("unmet", []),
                "done": (item.get("done") or "")[:300],
                "sha": item.get("sha"),
                "resumable": item["resumable"],
                "score": item["score"],
            }
            for item in live
        ],
    }


def _activation_packet_and_result(session: dict[str, Any]) -> tuple[dict[str, Any] | None, dict[str, Any] | None]:
    activation_id = session["id"]
    packet = read_packet(runtime.driver_path, activation_id) if runtime.driver_path else None
    try:
        result = runtime.store.activation_result(activation_id, session["session_class"])
    except ValueError:
        result = None
    return packet, result


async def job_drawer(request: Request) -> JSONResponse:
    """The selected session's assignment, beside its job's resources, goals and live ledgers."""
    return _job_drawer(request, console=False)


async def console_job_drawer(request: Request) -> JSONResponse:
    """The console's live drawer, with presentation metadata on the same snapshot."""
    return _job_drawer(request, console=True)


def _allocation_display(resources: dict[str, Any], occupancy: AssignmentOccupancy | None) -> dict[str, Any] | None:
    if (tokens := resources.get("tokens")) is None:
        return None
    limits = resources["limits"]
    return {
        "limit": tokens,
        "used": occupancy.total if occupancy is not None else None,
        "buckets": [
            {
                "label": bucket.label,
                "limit": limits[bucket.key],
                "used": occupancy.by_bucket.get(bucket.key) if occupancy is not None else None,
            }
            for bucket in ASSIGNMENT_POLICY.buckets.values()
            if bucket.key in limits
        ],
    }


def _job_drawer(request: Request, *, console: bool) -> JSONResponse:
    job_id = request.path_params["job_id"]
    if not runtime.store.job(job_id):
        return JSONResponse({"error": f"there is no job {job_id}"}, status_code=404)
    assignment = actor_label = None
    if session_id := request.query_params.get("session"):
        session = runtime.store.console_session(session_id)
        if not session or session["job_id"] != job_id:
            return JSONResponse({"error": "Activation not found"}, status_code=404)
        packet, result = _activation_packet_and_result(session)
        if console:
            actor_label = session_display(session["session_class"]).label
        assignment = {
            "session_id": session_id,
            "task_ref": session.get("task_ref"),
            "actor_config": packet.get("actor") if packet else None,
            "prompt": packet.get("prompt") if packet else None,
            "result": result,
            "usage": runtime.store.activation_usage(session_id),
        }
    try:
        resources = job_resources(runtime.store, job_id, instance_root=_instance())
        goal, subgoals = job_goal(runtime.store, job_id), job_subgoals(runtime.store, job_id)
    except ValueError:
        resources, goal, subgoals = {}, None, []
    try:
        occupancy = read_assignment_occupancy(runtime.driver_path, job_id)
    except ValueError:
        occupancy = None
    resources["usage"] = dict(occupancy.by_bucket) if occupancy is not None else None
    home = _ledger_home(job_id)
    ledgers = [_ledger(path) for path in sorted(home.glob("*.jsonl"))] if home and home.is_dir() else []
    loop = read_goal_loop(runtime.driver_path, job_id)
    found = (read_ledgers(runtime.driver_path, job_id) if runtime.driver_path else None) or {}
    focus = goal_loop_ledgers(
        tracked_rows(found), [resources.get("trusted_ref") or "trunk"], (loop or {}).get("focus_ledgers", [])
    )["active"]
    snapshot = {
        "job": job_id,
        "assignment": assignment,
        "resources": resources,
        "goal": goal,
        "subgoals": subgoals,
        "ledgers": ledgers,
        "goal_loop": loop,
        "focus_ledgers": [
            {key: ledger[key] for key in ("name", "kind", "count", "baseline", "delta", "trunk_count")}
            for ledger in focus
        ],
    }
    if console:
        snapshot["display"] = {"actor_label": actor_label, "allocation": _allocation_display(resources, occupancy)}
    return JSONResponse(snapshot)


async def slip_ledger_item(request: Request) -> JSONResponse:
    """The director queues an item on one of a job's ledgers, from beside its conversation."""
    from firestorm.trackers.tattle import packaged_tracker  # noqa: PLC0415 -- the tracker needs Node

    job_id, ledger = request.path_params["job_id"], request.path_params["ledger"]
    home = _ledger_home(job_id)
    if not runtime.store.job(job_id) or home is None:
        return JSONResponse({"error": f"there is no job {job_id} with a ledger home"}, status_code=404)
    try:
        body = await request.json()
        item, done = str(body.get("item") or ""), str(body.get("done") or "").strip()
        depends = [str(name) for name in body.get("depends") or []]
        if not LEDGER_NAME.fullmatch(ledger):
            raise ValueError("a ledger is named in lower case: letters, digits, - and _")
        if not PLAN_ITEM.fullmatch(item) or not all(PLAN_ITEM.fullmatch(name) for name in depends):
            raise ValueError("an item and what it depends on are slugs: lower case letters, digits and -")
        if not done or len(done) > 2000:
            raise ValueError("say what makes the item done, in at most 2000 characters")
    except (TypeError, ValueError, AttributeError) as exc:
        return JSONResponse({"error": str(exc)}, status_code=409)
    event = {"event": "queued", "item": item, "depends": depends, "done": done}
    for field in ("lane", "note"):
        if str(body.get(field) or "").strip():
            event[field] = str(body[field]).strip()[:2000]
    path = home / f"{ledger}.jsonl"
    path.parent.mkdir(parents=True, exist_ok=True)
    path.touch(exist_ok=True)
    revision = len(path.read_text().splitlines())
    packaged_tracker(path, writes=True).apply_operation(
        f"director-{ledger}-{item}-{revision}"[:128], revision, event, actor="director"
    )
    return JSONResponse({"ok": True, "ledger": _ledger(path)})


async def projects_view(_: Request) -> HTMLResponse:
    """Mount, configure, reconcile, or remove host Git checkouts as Firestorm projects."""
    instance = _instance()
    statuses = read_reconcile_state(instance) if instance else {}
    return render(
        "projects.html",
        nav=navigation(runtime.store),
        projects=runtime.store.projects(),
        reconcile=statuses,
    )


async def project_home_view(request: Request) -> HTMLResponse:
    name = f"{request.path_params['owner']}/{request.path_params['repo']}"
    store = runtime.store
    projects = store.projects()
    mounted = next((item for item in projects if item["name"] == name and not item.get("error")), None)
    if not mounted:
        return HTMLResponse("Project not mounted", status_code=404)

    nav = navigation(store, project_home=name, registered_projects=projects)
    section = next(group for group in nav["projects"] if group["name"] == name)
    flows, chats = project_home.project_scope(section, mounted)
    owners = {**{flow["id"]: flow for flow in flows}, **{chat["job_id"]: chat for chat in chats}}
    active = [flow for flow in flows if flow["state"] not in CONVERSATION_END_STATES]
    watches = read_project_watches(runtime.driver_path, [flow["id"] for flow in active])
    instance = _instance()
    reconcile = read_reconcile_state(instance).get(name, {}) if instance else {}
    current_filter = request.query_params.get("filter", "all")
    if current_filter not in project_home.EVENT_FILTERS:
        current_filter = "all"
    filters = project_home.event_filters(name, current_filter)
    feed = await _read_in_worker(lambda reader, path: read_events(reader, path, filters, job_ids=owners.keys()))
    event_query = {"project": name}
    if filters.kind:
        event_query["kind"] = filters.kind
    if filters.node:
        event_query["node"] = filters.node
    return render(
        "project_home.html",
        default_mode=DEFAULT_CONVERSATION_MODE,
        nav=nav,
        sidebar_context={"project_home": name},
        project=name,
        project_url=project_home_url(name),
        events_url=f"/events?{urlencode(event_query)}",
        event_filters=project_home.EVENT_FILTERS,
        current_filter=current_filter,
        events=project_home.event_rows(feed["events"], owners),
        selected_project=mounted,
        reconcile=reconcile,
        reconcile_time=project_home.timestamp(reconcile.get("reconciled_at")),
        flows=[
            {
                **flow,
                "turns": watches.get(flow["id"], {}).get("turns", []),
                "last_sweep": project_home.timestamp(watches.get(flow["id"], {}).get("last_sweep_at")),
            }
            for flow in sorted(active, key=lambda flow: -flow["live"])
        ],
        chats=project_home.active_chats(chats),
        questions=[
            {**row, "owner": owners[row["job_id"]]["title"]}
            for row in store.console_pending_questions()
            if row["job_id"] in owners
        ],
        default_chat_model=DEFAULT_CHAT_MODEL,
        effort_levels=EFFORT_LEVELS,
    )


async def reconcile_projects_api(request: Request) -> JSONResponse:
    """Trigger immediate trunk Stormfile reconciliation for one or all mounted projects."""
    instance = _instance()
    if instance is None:
        return JSONResponse({"error": "this instance keeps no bundles"}, status_code=404)
    try:
        raw = await request.body()
        body = json.loads(raw) if raw else {}
        project_name = body.get("project") if isinstance(body, dict) else None
    except ValueError:
        return JSONResponse({"error": "invalid JSON body"}, status_code=400)
    results = await asyncio.to_thread(
        reconcile_projects, runtime.store, instance, fetch=True, project_name=project_name
    )
    return JSONResponse({"ok": True, "results": results})


async def projects_api(request: Request) -> JSONResponse:
    """List, mount, update, or remove host checkouts as Firestorm projects."""
    if request.method == "GET":
        return JSONResponse({"projects": runtime.store.projects()})
    try:
        body = await request.json()
        if request.method == "POST":
            project = runtime.store.add_project(
                path=str(body.get("path") or ""),
                stormfile_path=str(body.get("stormfile_path") or ""),
            )
            return JSONResponse({"ok": True, "project": project})
        if request.method == "PATCH":
            project = runtime.store.update_project_stormfile(
                path=str(body.get("path") or ""),
                stormfile_path=str(body.get("stormfile_path") or ""),
            )
            return JSONResponse({"ok": True, "project": project})
        if request.method == "DELETE":
            runtime.store.remove_project(path=str(body.get("path") or ""))
            return JSONResponse({"ok": True})
    except (TypeError, ValueError) as exc:
        return JSONResponse({"error": str(exc)}, status_code=409)
    return JSONResponse({"error": "method not allowed"}, status_code=405)


async def jobs_view(_: Request) -> HTMLResponse:
    """Every job in one list, and the packaged workflows that could become one."""

    jobs = []
    for row in runtime.store.jobs():
        job = {**dict(row), "watched": watched(row["tracker"])}
        # A storm's lifecycle (paused, stopped, done, archived) lives on its row; otherwise it is
        # running while any of its sessions is.
        if job["dispatch_managed"] and job["state"] not in ("needs_owner", *storms.HELD, storms.DONE):
            job["state"] = "running" if storms.live_sessions(runtime.store, job["id"]) else "idle"
        jobs.append(job)
    return render("jobs.html", jobs=jobs, nav=navigation(runtime.store), sidebar_context={})


def _standalone_url(job_id: str) -> str | None:
    conversation = runtime.store.conversation_for_job(job_id)
    return f"/conversations/{quote(conversation['id'], safe='')}" if conversation else None


def _coordinator_tab(sessions: list[dict[str, Any]]) -> dict[str, str] | None:
    """Link the newest coordinator by its agent (stable across restarts), or else by its session."""
    newest = max(
        (s for s in sessions if session_display(s["session_class"]).coordinates),
        key=lambda s: str(s["started_at"] or ""),
        default=None,
    )
    if newest is None:
        return None
    return {
        "ref": newest["agent_id"] or newest["agent_name"] or newest["id"],
        "label": session_display(newest["session_class"]).label.capitalize(),
    }


def _storm_sidebar(job_id: str) -> dict[str, Any]:
    # Every storm's agents are the sidebar's own rows, refreshed when their badges change.
    return {
        "nav": navigation(runtime.store, job_id=job_id),
        "sidebar_context": {"job": job_id},
        "prime": _coordinator_tab(runtime.store.console_sessions(job_id)),
    }


def _sidebar_job_sessions(job_id: str, job_state: str | None) -> list[dict[str, Any]]:
    rows = runtime.store.console_sessions_with_activity(job_id)
    for row in rows:
        display = session_display(row["session_class"])
        row["summary_label"] = display.summary_label
        row["interactive"] = display.interactive
        if row["status"] == "running" and runtime.session_paused(row["id"], job_state=job_state):
            row["activity"] = {**row["activity"], "phase": "paused", "label": "Paused", "since": None}
        row["sidebar_badge"] = sidebar_activity(row["activity"]) if row["status"] != "archived" else None
    return rows


async def job_view(request: Request) -> HTMLResponse:
    job_id = request.path_params["job_id"]
    job = runtime.store.job(job_id)
    if not job:
        return HTMLResponse("Job not found", status_code=404)
    focus_event = _focus_event(request)
    linked = runtime.store.resolve_session(
        job_id, request.query_params.get("session"), focus_event if isinstance(focus_event, int) else None
    )
    if url := _standalone_url(job_id):
        params = _conversation_query(request, linked)
        return RedirectResponse(f"{url}?{urlencode(params)}" if params else url, status_code=303)
    sessions = _sidebar_job_sessions(job_id, job["state"])
    selected_session = next((s for s in sessions if s["id"] == linked), None)
    pane = None
    if selected_session:
        question = request.query_params.get("question")
        if not question and focus_event is None:
            question = selected_session["attention_question_id"]
        pane = await _session_pane(job, selected_session, question=question, focus_event=focus_event)
    queue = runtime.task_queue(job_id, sessions)
    ledgers = runtime.ledger_panel(job_id)
    flow = flow_summary(runtime.store, job_id, sessions, instance_root=_instance())
    working, mirrors = working_refs(ledgers, flow["trusted_refs"])
    # What the prime is driving: its latest grade and focus, and its ledgers, the active few first.
    loop = read_goal_loop(runtime.driver_path, job_id)
    split = goal_loop_ledgers(
        (ledgers or {}).get("tracked", []), flow["trusted_refs"], (loop or {}).get("focus_ledgers", [])
    )
    try:
        subgoals = job_subgoals(runtime.store, job_id)
    except ValueError:
        subgoals = []
    telemetry = read_telemetry(runtime.driver_path, runtime.store, job_id)
    return render(
        "job.html",
        mailbox=mailbox_snapshot(runtime.driver_path, job_id),
        job=job,
        fork=runtime.store.fork_metadata(job_id),
        sessions=[legacy_session_fields(row) for row in sessions],
        pipeline=telemetry["summary"] if telemetry and telemetry["tasks"] else None,
        self_graph=_self_graph(job_id),
        storm_live=sum(
            1 for session in runtime.store.console_sessions(job_id) if session["status"] in ("running", "unknown")
        ),
        flow=flow,
        working=working,
        mirrors=mirrors,
        goal_loop=loop,
        subgoals=subgoals,
        active_ledgers=split["active"],
        dormant_ledgers=split["dormant"],
        completed_ledgers=split["completed"],
        session_pane=pane,
        ledgers=ledgers,
        task_queue=queue,
        consultation=runtime.store.consultation(job_id),
        **_storm_sidebar(job_id),
    )


async def usage_json(request: Request) -> JSONResponse:
    """Model usage since a time (24 hours by default): each job's calls by model with their tokens
    and credits, the provider's latest quota reading from response headers, and each provider's
    latest sampled plan quota and balance."""
    since = request.query_params.get("since") or (datetime.now(timezone.utc) - timedelta(hours=24)).isoformat()
    credits = runtime.store.usage_credits(since)
    return JSONResponse(
        {
            "since": since,
            "credits": credits,
            "credits_total": sum(row["credits"] or 0 for row in credits),
            "backpressure": runtime.store.backpressure(since),
            "quota": runtime.store.latest_quota(),
            "plans": runtime.store.latest_quota_samples(),
        }
    )


async def watch_ledger_burndown(request: Request) -> JSONResponse:
    """A tracked ref's ledgers over its first-parent commits, newest first: the burndown."""
    ref = request.query_params.get("ref", "")
    found = (
        read_burndown(runtime.driver_path, request.path_params["watch_id"], ref)
        if runtime.driver_path and ref
        else None
    )
    # The goal loop's chart names its active and completed ledgers.
    names = {name for name in request.query_params.get("names", "").split(",") if name}
    if found and names:
        found = {**found, "series": [series for series in found["series"] if series["name"] in names]}
    return JSONResponse(found) if found else JSONResponse({"error": "no such tracked ref"}, status_code=404)


async def watch_ledger_rows(request: Request) -> JSONResponse:
    """One tracked ledger's rows at its latest sample, with what that sample added and removed."""
    ref, name = request.query_params.get("ref", ""), request.query_params.get("name", "")
    found = (
        read_ledger_rows(runtime.driver_path, request.path_params["watch_id"], ref, name)
        if runtime.driver_path and ref and name
        else None
    )
    return JSONResponse(found) if found else JSONResponse({"error": "no such tracked ledger"}, status_code=404)


def _prime_duty(request: Request, job_id: str, now: datetime) -> dict[str, Any]:
    params = request.query_params
    end = datetime.fromisoformat(params["duty_until"]) if "duty_until" in params else now
    start = datetime.fromisoformat(params["duty_since"]) if "duty_since" in params else end - timedelta(days=1)
    if start.tzinfo is None or end.tzinfo is None or not start < end or end - start > timedelta(days=1) or end > now:
        raise ValueError("Prime duty requires a timezone-aware range of up to 24 hours ending in the past")
    return read_prime_duty(runtime.driver_path, runtime.store, job_id, start, end)


def _effectiveness_report(request: Request) -> tuple[Any, dict[str, Any], str] | None:
    job_id = request.path_params["job_id"]
    job = runtime.store.job(job_id)
    if not job:
        return None
    window = request.query_params.get("window", "24h")
    if window not in {"24h", "7d", "30d"}:
        raise ValueError("window must be 24h, 7d, or 30d")
    now = datetime.now(timezone.utc)
    since = now - {"24h": timedelta(days=1), "7d": timedelta(days=7), "30d": timedelta(days=30)}[window]
    report = runtime.store.effectiveness_report(
        job_id,
        since=since.isoformat(),
        since_minute=int(since.timestamp()) // 60,
        until_minute=int(now.timestamp()) // 60,
    )
    if job["tracker"].partition(":")[0] == "goal":
        report["prime_duty"] = _prime_duty(request, job_id, now)
    return job, report, window


async def effectiveness_view(request: Request) -> HTMLResponse:
    if url := _standalone_url(request.path_params["job_id"]):
        return RedirectResponse(url, status_code=303)
    try:
        result = _effectiveness_report(request)
    except ValueError as exc:
        return HTMLResponse(str(exc), status_code=400)
    if result is None:
        return HTMLResponse("Job not found", status_code=404)
    job, report, window = result
    return render("effectiveness.html", job=job, report=report, window=window, **_storm_sidebar(job["id"]))


async def effectiveness_json(request: Request) -> JSONResponse:
    try:
        result = _effectiveness_report(request)
    except ValueError as exc:
        return JSONResponse({"error": str(exc)}, status_code=400)
    if result is None:
        return JSONResponse({"error": "job not found"}, status_code=404)
    _job, report, _window = result
    return JSONResponse(report)


def _workflow_metrics(workflow: SavedGraph, job_id: str) -> dict[str, Any]:
    status = read_watch_status(runtime.driver_path, job_id) if runtime.driver_path else None
    running = sum(case["state"] == "running" for case in status["cases"] + status["repairs"]) if status else 0
    return {
        "slots": sum(entry["settings"].slots for entry in workflow.sources.values()),
        "occupied": running,
        "running": running,
        "unknown": 0,
    }


def _job_params(job_id: str) -> dict[str, Any]:
    overrides = runtime.store.tunable_overrides(job_id)
    instance = _instance()
    found = resolve(instance, job_id, **_invocation(job_id)) if instance and not _standalone_url(job_id) else None
    return found.param_states(overrides) if found else params.states({}, overrides)


async def job_params_api(request: Request) -> JSONResponse:
    job_id = request.path_params["job_id"]
    if not runtime.store.job(job_id):
        return JSONResponse({"error": "job not found"}, status_code=404)
    if request.method == "PATCH":
        try:
            body = await request.json()
            if not isinstance(body, dict) or body.keys() - {"values", "reason", "expires_at"}:
                raise ValueError("PATCH takes values, optional reason and optional expires_at")
            schemas = {name: state["schema"] for name, state in _job_params(job_id).items() if state["schema"]}
            runtime.store.set_tunable_overrides(
                job_id,
                schemas,
                body.get("values"),
                updated_by="director",
                reason=body.get("reason", "Director tuned this job"),
                expires_at=body.get("expires_at"),
            )
        except (ValueError, TypeError) as exc:
            return JSONResponse({"error": str(exc)}, status_code=422)
        wake_dispatcher(_instance())
    elif request.method == "DELETE":
        name = request.path_params["param_name"]
        if name not in _job_params(job_id):
            return JSONResponse({"error": f"no declared parameter or active override: {name}"}, status_code=404)
        runtime.store.reset_tunable_override(job_id, name)
        wake_dispatcher(_instance())
    return JSONResponse({"job_id": job_id, "params": _job_params(job_id)})


async def job_settings_view(request: Request) -> HTMLResponse:
    job_id = request.path_params["job_id"]
    if url := _standalone_url(job_id):
        return RedirectResponse(url, status_code=303)
    job = runtime.store.job(job_id)
    if not job:
        return HTMLResponse("Job not found", status_code=404)
    consultation = runtime.store.consultation(job_id)
    drawn = _self_graph(job_id)
    objective, sources = job["title"], {}
    graph_svg = drawn["svg"] if drawn else None
    graph_svg_tall = drawn.get("svg_tall") if drawn else None
    row = runtime.store.storm_configuration(job_id)
    if row and drawn:
        config = job_settings(runtime.store, job_id, instance_root=_instance())
        objective = config.goal or job["title"]
        sources = {row["source_name"]: {"kind": config.kind, "settings": config}}
    elif graph_bundle := runtime.store.current_graph_bundle(job_id):
        workflow = SavedGraph.from_bundle(graph_bundle)
        overrides = runtime.store.tunable_overrides(job_id)
        for entry in workflow.sources.values():
            entry["settings"] = applied_job_settings(
                _instance(), replace(entry["settings"], id=job_id), overrides=overrides
            )
        objective, sources = workflow.objective, workflow.sources
        if not drawn:
            graph_svg = workflow.render_svg(_workflow_metrics(workflow, job_id))
    dynamic = _job_params(job_id)
    unrestricted_model = any(
        state["schema"] and state["schema"]["kind"] == "model" and state["schema"]["allowed"] is None
        for state in dynamic.values()
    )
    return render(
        "job_settings.html",
        job=job,
        objective=objective,
        sources=sources,
        self_graph=drawn,
        consultation=consultation,
        consultation_url=runtime.store.session_url(job_id, consultation["session_id"], consultation["id"])
        if consultation
        else None,
        graph_svg=graph_svg,
        graph_svg_tall=graph_svg_tall,
        dynamic_params=dynamic,
        effort_levels=params.EFFORTS,
        model_catalog=await runtime.pi_models.available() if unrestricted_model else [],
        **_storm_sidebar(job_id),
    )


def _revision_diff(before: str, after: str, prior: int, current: int) -> str:
    return "".join(
        difflib.unified_diff(
            before.splitlines(keepends=True),
            after.splitlines(keepends=True),
            fromfile=f"revision {prior}",
            tofile=f"revision {current}",
        )
    )


def _invocation(job_id: str, store: Store | None = None) -> dict[str, Any]:
    """What a storm brings to the template it is invoked from: its title, and the minions it has attached."""
    store = store or runtime.store
    job = store.job(job_id) or {}
    try:
        minions = tuple(job_resources(store, job_id).get("minions") or ()) or None
    except ValueError:
        minions = None
    return {
        "title": job.get("title"),
        "minions": minions,
        "template": job_template(store, job_id),
        "invoke": job.get("tracker", "").startswith("goal:"),
        "repository": (job["project_forge"], job["project"]) if job.get("project_forge") else None,
    }


def _self_graph(job_id: str, *, draw: bool = True) -> dict[str, Any] | None:
    """The job as the instance's applied bundle draws it, if one declares it."""
    from firestorm.bundles.mirror import self_graph  # noqa: PLC0415 -- bundles are optional to the console

    return (
        self_graph(runtime.driver_path.parent, job_id, draw=draw, **_invocation(job_id))
        if runtime.driver_path
        else None
    )


async def workflow_view(request: Request) -> HTMLResponse:
    job_id = request.path_params["job_id"]
    if url := _standalone_url(job_id):
        return RedirectResponse(url, status_code=303)
    job = runtime.store.job(job_id)
    if not job:
        return HTMLResponse("Job not found", status_code=404)
    drawn = _self_graph(job_id)
    graph_svg = None
    if drawn is None:
        current = runtime.store.current_graph_bundle(job_id)
        if current is not None:
            workflow = SavedGraph.from_bundle(current)
            graph_svg = workflow.render_svg(_workflow_metrics(workflow, job_id))
    return render("workflow.html", job=job, self_graph=drawn, graph_svg=graph_svg, **_storm_sidebar(job_id))


def _instance_status() -> dict[str, Any]:
    current = runtime.store.instance_bundle()
    try:
        policy = load_policy(current["source"])
        summary = {
            "slots": policy.slots,
            "compute": policy.compute,
            "scope": "active_workers",
            "costs": policy.costs,
            "priority": list(policy.order),
            "admit_hook": policy._module is not None,
        }
    except ValueError as exc:  # Saved revisions load; this only guards an older database.
        summary = {"error": str(exc)}
    queue = read_queue(runtime.driver_path) if runtime.driver_path else None
    return {
        "revision": current["revision"],
        "note": current["note"],
        "policy": summary,
        "queue": queue,
        "worktree_gc": asdict(runtime.store.q.worktree_gc_summary()),
    }


async def instance_view(request: Request) -> HTMLResponse:
    try:
        before = int(request.query_params["before"]) if "before" in request.query_params else None
        history = runtime.store.instance_bundle_history(before=before)
    except ValueError:
        return HTMLResponse("Invalid history cursor", status_code=400)
    revisions = [
        {
            **item,
            "diff": _revision_diff(
                runtime.store.instance_bundle(item["revision"] - 1)["source"] if item["revision"] > 1 else "",
                item["source"],
                item["revision"] - 1,
                item["revision"],
            ),
        }
        for item in history
    ]
    return render(
        "instance.html",
        nav=navigation(runtime.store),
        sidebar_context={},
        status=_instance_status(),
        conversations={row["job_id"]: row for row in runtime.store.conversations()},
        current=runtime.store.instance_bundle(),
        revisions=revisions,
        before=before,
        older_before=history[-1]["revision"] if history and history[-1]["revision"] > 1 else None,
    )


async def instance_json(_request: Request) -> JSONResponse:
    return JSONResponse(_instance_status())


async def save_instance_bundle(request: Request) -> JSONResponse:
    try:
        body = await request.json()
        result = runtime.store.add_instance_bundle(
            expected_revision=body["expected_revision"], source=body["source"], note=body["note"]
        )
    except Exception as exc:
        return JSONResponse({"error": str(exc)[:500]}, status_code=409)
    return JSONResponse({"ok": True, **result})


async def activation_view(request: Request) -> HTMLResponse:
    job_id, activation_id = request.path_params["job_id"], request.path_params["activation_id"]
    job = runtime.store.job(job_id)
    session = runtime.store.console_session(activation_id) if job else None
    if not job or not session or session["job_id"] != job_id:
        return HTMLResponse("Activation not found", status_code=404)
    packet, result = _activation_packet_and_result(session)
    activation = {
        "id": activation_id,
        "role": session["session_class"],
        "actor_label": session_display(session["session_class"]).label,
        "state": session["status"],
        "trigger": session.get("tasking") or "",
        "created_at": session["started_at"],
        "updated_at": session.get("ended_at") or session["started_at"],
        "policy_revision": packet.get("graph_revision") if packet else None,
        "actor_profile_revision": packet.get("actor_profile_revision") if packet else None,
        "task_ref": session.get("task_ref") or "",
        "task_revision": None,
        "worktree": None,
        "prompt_hash": None,
        "actor_config": packet.get("actor") if packet else None,
        "prompt": packet.get("prompt") if packet else None,
    }
    detail = {
        "started_at": session["started_at"],
        "ended_at": session.get("ended_at"),
        "candidate": None,
        "qualification": None,
        "transitions": [],
    }
    return render(
        "activation.html",
        job=job,
        session=session,
        activation=activation,
        detail=detail,
        packet=packet,
        result=result,
        activity=runtime.store.activation_activity(activation_id),
        show_prompt=request.query_params.get("show_prompt") == "1",
    )


def _focus_event(request: Request) -> int | str | None:
    raw = request.query_params.get("event", "")
    if re.fullmatch(r"pi:[0-9a-f]{32}:[0-9]{1,19}", raw):
        return raw
    try:
        event = int(raw)
    except ValueError:
        return None
    return event if 0 < event <= (1 << 63) - 1 else None


def _conversation_query(request: Request, session_id: str | None) -> dict[str, str]:
    query = {"session": session_id} if session_id else {}
    if question := request.query_params.get("question"):
        query["question"] = question
    if event := _focus_event(request):
        query["event"] = str(event)
    return query


def _conversation_session(conversation: dict[str, Any], sessions: list[dict[str, Any]]) -> dict[str, Any] | None:
    """Pick the present runner, or the latest transcript after a conversation ends."""
    session_class = conversation_display(conversation["mode"]).session_class
    primary = [s for s in sessions if s["session_class"] == session_class]
    return max(
        primary or sessions,
        key=lambda s: (s["status"] in ("running", "unknown"), s["started_at"], s["id"]),
        default=None,
    )


def _conversation_history_sessions(session: dict[str, Any], sessions: list[dict[str, Any]]) -> list[str]:
    """Only the conversation's own goal runners share a transcript, not its other agents."""
    goal = f"goal:{session['job_id']}"
    if session["task_ref"] != goal:
        return [session["id"]]
    return [s["id"] for s in sessions if s["task_ref"] == goal]


async def conversation_view(request: Request) -> HTMLResponse:
    conversation = runtime.store.conversation(request.path_params["conversation_id"])
    if not conversation:
        return HTMLResponse("Conversation not found", status_code=404)
    owner = conversation["job_id"]
    text_only = (runtime.store.conversation_configuration(owner) or {}).get("options", {}).get("text_only", False)
    focus_event = _focus_event(request)
    question_id = request.query_params.get("question")
    focus = runtime.store.resolve_session(
        owner, request.query_params.get("session"), focus_event if isinstance(focus_event, int) else None
    )
    if not focus and question_id:
        question = runtime.store.consultation_by_id(question_id)
        if question and question["job_id"] == owner:
            focus = question["session_id"]
    sessions = runtime.store.console_sessions(owner)
    focused_session = next((s for s in sessions if s["id"] == focus), None)
    session = focused_session or _conversation_session(conversation, sessions)
    job = runtime.store.job(owner)
    pane = None
    if job and session:
        history = None
        if not focused_session and not focus_event:
            scope = _conversation_history_sessions(session, sessions)
            if len(scope) > 1:
                history = (f"/api/conversations/{quote(conversation['id'], safe='')}/events", scope)
        pane = await _session_pane(job, session, question=question_id, focus_event=focus_event, history_scope=history)
    nav = navigation(runtime.store, conversation_id=conversation["id"])
    instance = _instance()
    templates = (
        available_templates(instance, repository=(conversation["forge"].rstrip("/"), conversation["project"]))
        if instance
        else []
    )
    return render(
        "conversation.html",
        nav=nav,
        sidebar_context={"conversation": conversation["id"]},
        conversation=conversation,
        text_only=text_only,
        waits=runtime.store.conversation_wakes(conversation),
        fork=runtime.store.fork_metadata(owner),
        session=session,
        history=sorted(
            (s for s in sessions if not session or s["id"] != session["id"]),
            key=lambda s: (s["started_at"], s["id"]),
            reverse=True,
        ),
        session_pane=pane,
        focused_session=focus if focused_session else None,
        closed=conversation["state"] in CONVERSATION_END_STATES,
        templates=templates,
    )


async def conversation_wakes(request: Request) -> JSONResponse:
    conversation = runtime.store.conversation(request.path_params["conversation_id"])
    if not conversation:
        return JSONResponse({"error": "Conversation not found"}, status_code=404)
    return JSONResponse(runtime.store.conversation_wakes(conversation))


async def session_view(request: Request) -> HTMLResponse:
    session_id = request.path_params["session_id"]
    session = runtime.store.console_session(session_id)
    if not session:
        return HTMLResponse("Session not found", status_code=404)
    job = runtime.store.job(session["job_id"])
    if not job:
        return HTMLResponse("Session owner not found", status_code=404)
    focus_event = _focus_event(request)
    if request.query_params.get("embed") != "1":
        return RedirectResponse(
            runtime.store.session_url(job["id"], session_id, request.query_params.get("question"), focus_event),
            status_code=303,
        )
    # Old embed URLs can still open the transcript without a frame.
    pane = await _session_pane(job, session, question=request.query_params.get("question"), focus_event=focus_event)
    return render("session.html", job=job, session_pane=pane)


async def _session_pane(
    job: dict[str, Any],
    session: dict[str, Any],
    *,
    question: str | None,
    focus_event: int | str | None,
    history_scope: tuple[str, list[str]] | None = None,
) -> dict[str, Any]:
    """Load the transcript, composer and live status for one inline session pane."""
    session_id = session["id"]
    # A linked message is a point read: the page ends at it, and the live feed brings what came after.
    focused = runtime.store.consultation_by_id(question) if question else None
    focused = (
        {
            key: focused[key]
            for key in (
                "id",
                "revision",
                "title",
                "question",
                "state",
                "decision_needed",
                "understanding",
                "unresolved_reason",
            )
        }
        | {"evidence_refs": json.loads(focused["evidence_refs"])}
        if focused and focused["session_id"] == session_id
        else None
    )
    # A question is a message like any other: its link opens the log where it was asked.
    if focused and focus_event is None:
        focus_event = runtime.store.consultation_event_seq(session_id, focused["id"], focused["revision"])
    history_url, session_ids = history_scope or (
        f"/api/sessions/{quote(session_id, safe='')}/events",
        runtime.store.reload_history(session_id),
    )
    runtime.prepare_transcript(session_ids)
    through = focus_event + 1 if isinstance(focus_event, int) else None
    history = await _read_in_worker(
        lambda store, _: session_transcript.history(store, session_ids, before=through, focus=focus_event)
    )
    if focus_event and not any(item["seq"] == focus_event for item in history["items"]):
        focus_event = None
        history = await _read_in_worker(lambda store, _: session_transcript.history(store, session_ids))
    pending_question = runtime.store.consultation_for_session(session_id)
    question_state = pending_question["state"] if pending_question else None
    pending_question = (
        {
            **dict(pending_question),
            "options": json.loads(pending_question["options"]),
            "evidence_refs": json.loads(pending_question["evidence_refs"]),
            "attention_unread": runtime.store.unread_question_notification(
                pending_question["id"], pending_question["revision"]
            ),
        }
        if pending_question and question_state != "discussing"
        else None
    )
    activity = display_activity(
        runtime.store.session_activity(session_id, session["status"]), question_state=question_state
    )
    paused = session["status"] == "running" and runtime.session_paused(session_id, job_state=job["state"])
    if paused:
        activity = {**activity, "phase": "paused", "label": "Paused", "since": None}
    tool_cancel_available = None  # unknown until the runner says: the pane offers it unless it is known missing
    tool_timeouts = {}
    chat_model = runtime.store.latest_chat_model(session_id)
    configured = (
        runtime.store.conversation_configuration(job["id"]) or runtime.store.storm_configuration(job["id"])
        if session["task_ref"] == f"goal:{job['id']}"
        else None
    )
    compact_at_tokens = (configured or {}).get("options", {}).get("compact_at_tokens")
    held: list[dict[str, Any]] = []  # sent and accepted, held by Pi for the agent's next turn: not logged yet
    # Where the transcript ends as the queue is read: only a user message logged after this can be a held one's echo.
    # Read before the queue, so a message Pi takes up in between is neither held nor missed.
    held_after = transcript_boundary(runtime.store, session_id)
    if session["status"] == "running" and (runner := runtime.runner_client(session_id)):
        try:
            # Optional metadata must not hold up the stored transcript or console controls.
            snapshot = await asyncio.wait_for(runner.snapshot(), timeout=0.25)
            tool_cancel_available = "cancel_tool_call" in snapshot.get("capabilities", [])
            tool_timeouts = snapshot.get("tool_timeouts", {})
            chat_model = snapshot.get("chat_model") or chat_model
            compact_at_tokens = snapshot.get("compact_at_tokens")
            held = held_previews(snapshot.get("queued_prompts", ()))
            # The runner's own sequence as it reported the queue: only a queue change journaled after it is newer.
            if type(snapshot.get("last_sequence")) is int:
                held_after["runner_sequence"] = snapshot["last_sequence"]
        except (OSError, RuntimeError, ValueError):  # ValueError: a reply past the client's line limit
            pass
    label_subjects = [{"kind": "session", "ref": session_id, "title": "Session"}]
    display = session_display(session["session_class"])
    if display.review_labels and (review := runtime.store.pr_review_for_activation(session_id)):
        label_subjects.extend(review_subjects(review))
    return {
        "session": session,
        "coordinates": display.coordinates,
        "review_labels": display.review_labels,
        "job_id": job["id"],
        "label_subjects": label_subjects,
        "label_namespace": FINDING_QUALITY_NAMESPACE,
        "quality_labels": QUALITY_LABELS,
        "permalink": runtime.store.session_url(
            job["id"],
            session_id if runtime.store.conversation_for_job(job["id"]) else session["agent_name"] or session_id,
        ),
        "events": history["items"],
        "history_url": history_url,
        "next_before": history["next_before"],
        "has_earlier": history["has_earlier"],
        "latest_seq": history["latest_seq"],
        "latest_native": history.get("latest_native", {}).get(session_id, 0),
        "native_transcript": session_id in history.get("native_sessions", ()),
        "tool_activity": runtime.store.tool_activity_snapshot(session_id),
        "tool_cancel_available": tool_cancel_available,
        "tool_timeouts": tool_timeouts,
        "chat_model": chat_model,
        "compact_at_tokens": compact_at_tokens,
        "chat_settings_live": session["status"] == "running",
        "activity": activity,
        "reload": _reload_status(job["id"], session_id),
        "live": session["status"] == "running",
        "parked": session["status"] in {"hibernating", "hibernated"},
        "messageable": session["status"] == "running"
        or (session["status"] in {"hibernating", "hibernated"} and not runtime.store.conversation_closed(job["id"])),
        "focus_event": focus_event,
        "queued_sends": pending_sends(runtime.store.pending_session_messages(session_id), held),
        "held_after": held_after,
        "focused_consultation": focused,
        "consultation": pending_question,
    }


def held_previews(queued: Any) -> list[dict[str, Any]]:
    """Pi's held prompts from a runner snapshot: previews with their send keys from this runner, bare strings from an older one."""
    previews = []
    for item in queued if isinstance(queued, list) else ():
        if isinstance(item, str):
            item = {"key": None, "text": item, "truncated": False}
        if isinstance(item, dict) and isinstance(item.get("text"), str):
            key = item.get("key") if isinstance(item.get("key"), str) else None
            previews.append({"key": key, "text": item["text"], "truncated": bool(item.get("truncated"))})
    return previews


def transcript_boundary(store: Store, session_id: str) -> dict[str, Any]:
    """The newest operational event, and the native transcript's segment and entry count, for this session now."""
    cursor = store.q.latest_event_seq(session_id=session_id)
    boundary: dict[str, Any] = {
        "seq": cursor.cursor if cursor else 0,
        "segment": None,
        "count": 0,
        "runner_sequence": None,
    }
    if slices := session_transcript.native_slices(store, [session_id]):
        tail = session_transcript.indexed_tail(slices[0])
        boundary.update(
            segment=slices[0].segment_id,
            count=tail[1] if tail else 0,
            preceding_segments=[slice_.segment_id for slice_ in slices[1:]],
        )
    return boundary


def pending_sends(outbox: list[Any], held: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """The director's messages not yet in the log, for a page opened now to draw as it drew them when sent.

    Those still queued in Firestorm's outbox (for a paused storm or a parked chat), then those Pi holds for the agent's
    next turn: delivered while the agent worked, they are logged only when it takes them up. Each is its own send,
    though two may say the same thing.
    """
    queued = [{"key": m.idempotency_key, "text": m.message, "status": "queued"} for m in outbox if m.status == "queued"]
    return queued + [
        {"key": item["key"], "text": item["text"], "status": "accepted", "held": True, "truncated": item["truncated"]}
        for item in held
    ]


async def session_labels(request: Request) -> JSONResponse:
    try:
        if request.method == "GET":
            query = request.query_params
            if len(query.multi_items()) != len(query):
                raise ValueError("label filters cannot be repeated")
            return JSONResponse({"labels": runtime.store.list_labels(**dict(query))})
        if request.headers.get("content-type", "").split(";", 1)[0].strip().lower() != "application/json":
            return JSONResponse({"error": "expected application/json"}, status_code=415)
        body = await request.json()
        if not isinstance(body, dict):
            raise ValueError("expected a JSON label object")  # noqa: TRY004 -- request validation
        if body.keys() - set(LABEL_FILTERS) - {"note", "metadata", "labeled_by"}:
            raise ValueError("unexpected label fields")
        if set(LABEL_FILTERS[2:]) - body.keys():
            raise ValueError("subject_kind, subject_ref, namespace, and label are required")
        return JSONResponse(runtime.store.add_label(**body), status_code=201)
    except (ValueError, RecursionError) as exc:
        return JSONResponse({"error": str(exc)}, status_code=400)


async def delete_session_label(request: Request) -> JSONResponse:
    try:
        removed = runtime.store.delete_label(request.path_params["label_id"])
    except ValueError as exc:
        return JSONResponse({"error": str(exc)}, status_code=400)
    if not removed:
        return JSONResponse({"error": "label not found"}, status_code=404)
    return JSONResponse({"ok": True})


async def conversation_events(request: Request) -> JSONResponse:
    conversation = runtime.store.conversation(request.path_params["conversation_id"])
    if not conversation:
        return JSONResponse({"error": "conversation not found"}, status_code=404)
    try:
        before = session_transcript.parse_before(request.query_params.get("before"))
    except ValueError:
        return JSONResponse({"error": "invalid history cursor"}, status_code=400)
    sessions = runtime.store.console_sessions(conversation["job_id"])
    session = _conversation_session(conversation, sessions)
    scope = _conversation_history_sessions(session, sessions) if session else []
    runtime.prepare_transcript(scope)
    return JSONResponse(await _read_in_worker(lambda store, _: session_transcript.history(store, scope, before=before)))


async def session_events(request: Request) -> JSONResponse:
    session_id = request.path_params["session_id"]
    if not runtime.store.console_session(session_id):
        return JSONResponse({"error": "session not found"}, status_code=404)
    raw_before = request.query_params.get("before")
    raw_after = request.query_params.get("after")
    raw_native = request.query_params.get("native_after")
    if raw_after is not None:
        if raw_before is not None:
            return JSONResponse({"error": "use either before or after, not both"}, status_code=400)
        try:
            after = int(raw_after)
            native_after = session_transcript.parse_native_after(raw_native) if raw_native is not None else None
            if not 0 <= after < 2**63:
                raise ValueError("after must be a nonnegative event sequence")
            runtime.prepare_transcript([session_id])
            segmented = request.query_params.get("native_cursor") == "segment"
            page = await _read_in_worker(
                lambda store, _: session_transcript.forward(store, session_id, after, native_after, segmented=segmented)
            )
        except ValueError as exc:
            return JSONResponse({"error": str(exc)}, status_code=400)
        return JSONResponse(page)
    try:
        before = session_transcript.parse_before(raw_before)
    except ValueError:
        return JSONResponse({"error": "invalid history cursor"}, status_code=400)
    scope = runtime.store.reload_history(session_id)
    runtime.prepare_transcript(scope)
    return JSONResponse(await _read_in_worker(lambda store, _: session_transcript.history(store, scope, before=before)))


async def session_context_usage(request: Request) -> JSONResponse:
    session_id = request.path_params["session_id"]
    session = runtime.store.console_session(session_id)
    if not session:
        return JSONResponse({"error": "session not found"}, status_code=404)
    runner = runtime.runner_client(session_id) if session["status"] == "running" else None
    chat_model = runtime.store.latest_chat_model(session_id)
    if runtime.session_paused(session_id):
        return JSONResponse({"context_usage": runtime.store.context_estimate(session_id), "chat_model": chat_model})
    if not runner:
        return JSONResponse({"context_usage": None, "chat_model": chat_model}, status_code=503)
    try:
        details = await asyncio.wait_for(runner.context_details(), timeout=8)
        context = details.get("context_usage")
        chat_model = details.get("chat_model") or chat_model
    except (OSError, ConnectionError, RuntimeError, TimeoutError):
        context = runtime.store.context_estimate(session_id)
        if context is None:
            return JSONResponse({"context_usage": None, "chat_model": chat_model}, status_code=503)
    return JSONResponse({"context_usage": context, "chat_model": chat_model})


async def session_event_detail(request: Request) -> JSONResponse:
    session_id, key = request.path_params["session_id"], str(request.path_params["seq"])
    runtime.prepare_transcript([session_id])
    if key.startswith("pi:"):
        item = await _read_in_worker(
            lambda store, _: session_transcript.native_point(session_transcript.native_slices(store, [session_id]), key)
        )
    elif key.isascii() and key.isdigit() and len(key) <= 19 and int(key) < 2**63:
        item = runtime.store.console_event_detail(session_id, int(key))
    else:
        item = None
    return JSONResponse(item) if item else JSONResponse({"error": "event not found"}, status_code=404)


def _session_file(request: Request) -> tuple[Path, str]:
    """The file a viewer request names for its session: a path the agent named, or an attachment sent to it."""
    session_id = request.path_params["session_id"]
    if not runtime.store.console_session(session_id):
        raise session_files.FileRefused("no such session")
    artifact_id = request.query_params.get("artifact")
    if artifact_id is not None:
        row = runtime.store.artifact(artifact_id)
        job_id = runtime.store.console_session(session_id)["job_id"]
        if not row or not runtime.store.q.session_received_attachment(
            artifact_id=artifact_id, session_id=session_id, job_id=job_id
        ):
            raise session_files.FileRefused("no such attachment in this session")
        return Path(row["path"]), row["name"]
    path = request.query_params.get("path", "")
    holds = functools.partial(holds_workspace, runtime.driver_path)
    return session_files.resolve(runtime.store, session_id, path, holds), path


async def session_file(request: Request) -> JSONResponse:
    """A file the agent named, or an attachment, as the console's viewer draws it: kind, size, and text's start."""
    try:
        path, shown = _session_file(request)
        view = session_files.describe(path, shown)
    except (session_files.FileRefused, OSError) as exc:
        return JSONResponse({"error": str(exc)}, status_code=404)
    query = urlencode({key: value for key, value in request.query_params.items() if key in {"path", "artifact"}})
    view["url"] = f"/api/sessions/{quote(request.path_params['session_id'], safe='')}/files/raw?{query}"
    return JSONResponse(view)


async def session_file_raw(request: Request):
    """The file itself: images drawn inline, anything else downloaded. Never run as a page of the console."""
    try:
        path, _shown = _session_file(request)
        if not path.is_file():
            raise session_files.FileRefused("not a file")
    except (session_files.FileRefused, OSError) as exc:
        return JSONResponse({"error": str(exc)}, status_code=404)
    image = session_files.IMAGE_TYPES.get(path.suffix.lower())
    headers = {
        "X-Content-Type-Options": "nosniff",
        "Content-Security-Policy": "sandbox; default-src 'none'",
        "Cache-Control": "private, no-store",
        "Content-Disposition": "inline" if image else "attachment",
    }
    return FileResponse(path, media_type=image or "application/octet-stream", headers=headers, filename=None)


async def consultation_view(request: Request) -> HTMLResponse:
    consultation = runtime.store.consultation_by_id(request.path_params["consultation_id"])
    if not consultation:
        return HTMLResponse("Consultation not found", status_code=404)
    if runtime.store.acceptance_question(consultation):
        return render(
            "acceptance_consultation.html",
            consultation=consultation,
            decision=runtime.store.consultation_decision(consultation["decision"]),
            clarification=runtime.store.acceptance_clarification(consultation["id"], consultation["job_id"]),
            nav=navigation(runtime.store, job_id=consultation["job_id"]),
        )
    if runtime.store.mailbox_question(consultation):
        return render(
            "mailbox_consultation.html",
            consultation=consultation,
            decision=runtime.store.consultation_decision(consultation["decision"]),
            nav=navigation(runtime.store, job_id=consultation["job_id"]),
        )
    return RedirectResponse(
        runtime.store.session_url(consultation["job_id"], consultation["session_id"], consultation["id"]),
        status_code=303,
    )


async def consultation_status(request: Request) -> JSONResponse:
    consultation = runtime.store.consultation_by_id(request.path_params["consultation_id"])
    if not consultation:
        return JSONResponse({"error": "consultation not found"}, status_code=404)
    applications = runtime.store.consultation_applications(consultation["id"], consultation["decision_revision"])
    return JSONResponse(
        {
            "id": consultation["id"],
            "revision": consultation["revision"],
            "state": consultation["state"],
            "decision_revision": consultation["decision_revision"],
            "pending_applications": sum(row["state"] == "pending" for row in applications),
        }
    )


async def ask(request: Request) -> JSONResponse:
    body = await request.json()
    try:
        details = {
            key: body.get(key, default)
            for key, default in {
                "decision_needed": "",
                "understanding": "",
                "options": [],
                "unresolved_reason": "",
                "evidence_refs": [],
                "blocked_scope": "",
                "independent_work": [],
                "affected_assignments": [],
            }.items()
        }
        consultation_id = await runtime.question(
            str(body["job_id"]),
            str(body["title"]),
            str(body["question"]),
            details=details,
            session_id=body.get("session_id"),
            idempotency_key=body.get("idempotency_key"),
            consultation_id=body.get("consultation_id"),
            expected_revision=body.get("expected_revision"),
        )
    except (KeyError, ValueError) as exc:
        return JSONResponse({"error": str(exc)}, status_code=409)
    item = runtime.store.consultation_by_id(consultation_id)
    return JSONResponse(
        {
            "ok": True,
            "consultation_id": consultation_id,
            "url": runtime.store.session_url(item["job_id"], item["session_id"], consultation_id),
        }
    )


def _agent_session(
    request: Request, activation_id: Any, grant: str
) -> tuple[dict[str, Any] | None, JSONResponse | None]:
    """Resolve an activation-scoped Pi bridge token to its live registered session."""
    auth = request.headers.get("authorization", "")
    supplied = auth[7:] if auth.startswith("Bearer ") else ""
    if not isinstance(activation_id, str) or not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,119}", activation_id):
        return None, JSONResponse({"error": "invalid activation identity"}, status_code=400)
    if runtime.runner_root is None:
        return None, JSONResponse({"error": "activation bridge is not configured"}, status_code=503)
    try:
        expected = (runtime.runner_root / activation_id / "activation.token").read_text().strip()
    except OSError:
        expected = ""
    if not expected or not supplied or not hmac.compare_digest(supplied, expected):
        return None, JSONResponse({"error": "activation credentials rejected"}, status_code=401)
    session = runtime.store.console_session(activation_id)
    if not session or not session_allows(session["session_class"], session["status"], grant):
        return None, JSONResponse({"error": "activation is not a live permitted agent session"}, status_code=409)
    return session, None


async def agent_consult(request: Request) -> JSONResponse:
    """Accept a consultation only from the Pi process owned by its activation."""
    body = await request.json()
    activation_id = body.get("activation_id")
    key = body.get("idempotency_key")
    if not isinstance(key, str) or not key or len(key) > 128:
        return JSONResponse(
            {"error": "idempotency_key is required and must be at most 128 characters"}, status_code=400
        )
    session, error = _agent_session(request, activation_id, "consult")
    if error:
        return error
    try:
        details = {
            key: body.get(key, default)
            for key, default in {
                "decision_needed": "",
                "understanding": "",
                "options": [],
                "unresolved_reason": "",
                "evidence_refs": [],
                "blocked_scope": "",
                "independent_work": [],
                "affected_assignments": [],
            }.items()
        }
        consultation_id = await runtime.question(
            session["job_id"],
            str(body["title"]),
            str(body["question"]),
            details=details,
            session_id=activation_id,
            idempotency_key=key,
            consultation_id=body.get("consultation_id"),
            expected_revision=body.get("expected_revision"),
        )
    except (KeyError, ValueError) as exc:
        return JSONResponse({"error": str(exc)}, status_code=409)
    current = runtime.store.consultation_by_id(consultation_id)
    return JSONResponse(
        {
            "ok": True,
            "consultation_id": consultation_id,
            "state": current["state"],
            "revision": current["revision"],
            "owner_question_ttl_seconds": runtime.owner_question_ttl,
            "url": runtime.store.session_url(session["job_id"], activation_id, consultation_id),
        }
    )


async def agent_signal(request: Request) -> JSONResponse:
    """Activation-scoped timers and notifications; no owner decision or scheduler round trip."""
    operation = request.path_params["operation"]
    grant = {
        "wake-in": "wake",
        "cancel-wake": "wake",
        "notify": "notify",
        "withdraw-consultation": "withdraw_consultation",
    }.get(operation)
    if grant is None:
        return JSONResponse({"error": "Unknown agent signal"}, status_code=404)
    try:
        body = await request.json()
    except ValueError:
        body = None
    if not isinstance(body, dict):
        return JSONResponse({"error": "Expected a JSON object"}, status_code=400)
    activation_id = body.get("activation_id")
    _, error = _agent_session(request, activation_id, grant)
    if error:
        return error
    key = body.get("idempotency_key")
    if not isinstance(key, str) or not key or len(key) > 128:
        return JSONResponse({"error": "idempotency_key is required (up to 128 characters)"}, status_code=400)
    try:
        if operation == "wake-in":
            result = runtime.store.schedule_agent_wake(
                activation_id, key, body["seconds"], body["reason"], body.get("key")
            )
        elif operation == "cancel-wake":
            result = runtime.store.cancel_agent_wake(activation_id, key, body["key"])
        elif operation == "withdraw-consultation":
            result = runtime.store.supersede_agent_question(
                body["consultation_id"], body["expected_revision"], body["reason"], source_session=activation_id
            )
        else:
            result = runtime.store.post_agent_notification(
                activation_id,
                key,
                body["title"],
                body["body"],
                body.get("severity", "info"),
                action_needed=body.get("action_needed", ""),
                dedupe_key=body.get("dedupe_key"),
            )
    except (KeyError, ValueError) as exc:
        return JSONResponse({"error": str(exc)}, status_code=400)
    return JSONResponse(result)


async def answer(request: Request) -> JSONResponse:
    body = await request.json()
    try:
        if "consultation_id" not in body or type(body.get("expected_revision")) is not int:
            raise ValueError("consultation_id and expected_revision are required")
        result = await runtime.reply(
            str(body["job_id"]),
            str(body.get("message", "")),
            str(body["idempotency_key"]),
            consultation_id=body["consultation_id"],
            expected_revision=body["expected_revision"],
            option_id=body.get("option_id"),
        )
    except (KeyError, ValueError) as exc:
        return JSONResponse({"error": str(exc)}, status_code=409)
    return JSONResponse(result)


async def consultation_reply(request: Request) -> JSONResponse:
    try:
        body = await request.json()
        if type(body.get("expected_revision")) is not int:
            raise ValueError("expected_revision is required")
        consultation = runtime.store.consultation_by_id(request.path_params["consultation_id"])
        if not consultation:
            return JSONResponse({"error": "consultation not found"}, status_code=404)
        message = body.get("message", "")
        if not isinstance(message, str):
            raise ValueError("message must be text")
        result = await runtime.reply(
            consultation["job_id"],
            message,
            str(body["idempotency_key"]),
            consultation_id=consultation["id"],
            expected_revision=body["expected_revision"],
            option_id=body.get("option_id"),
        )
    except (KeyError, ValueError) as exc:
        consultation = runtime.store.consultation_by_id(request.path_params["consultation_id"])
        payload = {"error": str(exc)}
        if consultation and "stale consultation revision" in str(exc):
            payload["current_revision"] = consultation["revision"]
            payload["url"] = runtime.store.session_url(
                consultation["job_id"], consultation["session_id"], consultation["id"]
            )
        return JSONResponse(payload, status_code=409)
    return JSONResponse(result)


async def consultation_ignore(request: Request) -> JSONResponse:
    try:
        body = await request.json()
        result = await runtime.ignore_question(
            request.path_params["consultation_id"], body["expected_revision"], note=body.get("note", "")
        )
    except (KeyError, ValueError, json.JSONDecodeError) as exc:
        return JSONResponse({"error": str(exc)}, status_code=409)
    return JSONResponse(result)


async def consultation_withdraw(request: Request) -> JSONResponse:
    try:
        body = await request.json()
        result = runtime.store.supersede_agent_question(
            request.path_params["consultation_id"], body["expected_revision"], body["reason"]
        )
    except (KeyError, TypeError, ValueError) as exc:
        return JSONResponse({"error": str(exc)}, status_code=409)
    return JSONResponse(result)


async def notification_read(request: Request) -> JSONResponse:
    runtime.mark_notification_read(request.path_params["notification_id"])
    return JSONResponse({"ok": True})


async def send_message(request: Request) -> JSONResponse:
    raw = await request.body()
    if len(raw) > MAX_REQUEST_BYTES:
        return JSONResponse({"error": "message payload is too large"}, status_code=413)
    try:
        body = json.loads(raw)
        result = await runtime.message(
            str(request.path_params["session_id"]),
            str(body["message"]),
            str(body["idempotency_key"]),
            body.get("attachments", []),
        )
    except (KeyError, ValueError, json.JSONDecodeError) as exc:
        return JSONResponse({"error": str(exc)}, status_code=409)
    except sqlite3.Error as exc:
        # A busy store (a locked database) is transient: say so, in JSON, so the composer can show it.
        _LOG.warning("could not record a message for session %s: %s", request.path_params["session_id"], exc)
        return JSONResponse({"error": f"Could not record the message, try again: {exc}"}, status_code=503)
    except Exception as exc:  # noqa: BLE001 -- the composer must hear why, not get a bare text 500
        _LOG.exception("sending a message to session %s failed", request.path_params["session_id"])
        return JSONResponse({"error": f"Sending failed: {type(exc).__name__}: {exc}"}, status_code=500)
    return JSONResponse(result, status_code=409 if result.get("status") == "rejected" else 200)


async def session_chat_settings(request: Request) -> JSONResponse:
    """The director changes a live session's model, effort or compaction threshold. Pi and Firestorm's Pi
    extension apply them, and a head's settings keep them, so the session resumes with them too."""
    session_id = request.path_params["session_id"]
    session = runtime.store.console_session(session_id)
    if not session or session["status"] != "running":
        return JSONResponse({"error": "Send a message to wake the session first."}, status_code=409)
    runner = runtime.runner_client(session_id)
    if not runner:
        return JSONResponse({"error": "runner is unavailable"}, status_code=409)
    try:
        body = await request.json()
        if not isinstance(body, dict) or not body or set(body) - {"model", "thinking", "compact_at_tokens"}:
            raise ValueError("change the model, the effort or the compaction threshold")
        if "model" in body:
            model = body["model"]
            selected = {key: model.get(key) for key in ("provider", "model")} if isinstance(model, dict) else None
            if selected not in await runtime.pi_models.available():
                raise ValueError("The selected model is unavailable in Pi")
            body["model"] = selected
        result = await runner.chat_settings(body)
    except (ValueError, TypeError, RunnerRejected, OSError, ConnectionError, RuntimeError) as exc:
        return JSONResponse({"error": str(exc)}, status_code=409)
    applied = {"chat_model": result.get("chat_model"), "compact_at_tokens": result.get("compact_at_tokens")}
    # A model change is kept by the store from its chat_model_changed event (as for /model); the
    # threshold, Firestorm's own, is kept here for a head that resumes.
    job_id = session["job_id"]
    if "compact_at_tokens" in body and session["task_ref"] == f"goal:{job_id}":
        try:
            runtime.store.keep_chat_settings(job_id, {"compact_at_tokens": applied["compact_at_tokens"]})
        except (ValueError, sqlite3.Error) as exc:
            return JSONResponse({**applied, "warning": f"applied, but not kept for a resume: {exc}"})
    return JSONResponse(applied)


async def cancel_tool_call(request: Request) -> JSONResponse:
    session_id = request.path_params["session_id"]
    session = runtime.store.console_session(session_id)
    if not session or session["status"] != "running":
        return JSONResponse({"error": "session is not live"}, status_code=409)
    if runtime.session_paused(session_id):
        return JSONResponse({"error": "Play the storm to cancel a tool call."}, status_code=409)
    runner = runtime.runner_client(session_id)
    if not runner:
        return JSONResponse({"error": "runner is unavailable"}, status_code=409)
    try:
        body = await request.json()
        snapshot = await runner.snapshot()
        if "cancel_tool_call" not in snapshot.get("capabilities", []):
            return JSONResponse({"error": "this runner predates tool cancellation"}, status_code=409)
        result = await runner.cancel_tool_call(str(body["idempotency_key"]), str(body["tool_call_id"]))
    except (KeyError, ValueError, RunnerRejected, OSError, ConnectionError, RuntimeError) as exc:
        return JSONResponse({"error": str(exc)}, status_code=409)
    return JSONResponse(result)


async def artifact(request: Request):
    row = runtime.store.artifact(request.path_params["artifact_id"])
    if not row:
        return JSONResponse({"error": "artifact not found"}, status_code=404)
    headers = {"X-Content-Type-Options": "nosniff", "Cache-Control": "private, max-age=3600"}
    if row["mime_type"] in TEXT_SUFFIXES.values():
        headers["Content-Disposition"] = "attachment"
    return FileResponse(row["path"], media_type=row["mime_type"], headers=headers)


#: A feed with nothing to say still speaks this often, so a browser that hears nothing at all knows the
#: connection is dead (a sleeping laptop, a changed network) rather than quiet, and reconnects.
HEARTBEAT_SECONDS = 15.0
FEED_POLL_SECONDS = 0.5


async def _wait_for_feed_activity(ws: WebSocket, wake: asyncio.Event) -> None:
    receive = asyncio.create_task(ws.receive_text())
    changed = asyncio.create_task(wake.wait())
    tasks = (receive, changed)
    try:
        done, _ = await asyncio.wait(tasks, timeout=FEED_POLL_SECONDS, return_when=asyncio.FIRST_COMPLETED)
        if receive in done:
            receive.result()  # Propagate disconnects.
    finally:
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)


async def _serve_feed(
    ws: WebSocket,
    poll: Callable[[], tuple[list[dict[str, Any]], bool] | Awaitable[tuple[list[dict[str, Any]], bool]]],
    *,
    wake: asyncio.Event | None = None,
) -> None:
    """Send what `poll` finds until the client goes. Poll after a local wake or on a timer for changes
    from other processes. A heartbeat goes out when nothing else has for HEARTBEAT_SECONDS."""
    spoke = time.monotonic()
    try:
        while True:
            if wake is not None:
                wake.clear()  # Clear before reading so a change during a send is not lost.
            batch = poll()
            frames, more = await batch if inspect.isawaitable(batch) else batch
            for frame in frames:
                await ws.send_json(frame)
            if frames:
                spoke = time.monotonic()
            elif time.monotonic() - spoke >= HEARTBEAT_SECONDS:
                await ws.send_json({"type": "heartbeat"})
                spoke = time.monotonic()
            if more:
                continue
            if wake is not None:
                await _wait_for_feed_activity(ws, wake)
            else:
                try:
                    await asyncio.wait_for(ws.receive_text(), timeout=FEED_POLL_SECONDS)
                except TimeoutError:
                    pass
    except (WebSocketDisconnect, OSError):
        pass


async def websocket(ws: WebSocket) -> None:
    session_id = ws.path_params["session_id"]
    session = runtime.store.console_session(session_id)
    if not session or session["status"] not in {"running", "unknown"}:
        await ws.close(code=4404)
        return
    query = parse_qs(ws.scope["query_string"].decode())
    try:
        after = int(query.get("after", ["0"])[0])
        raw_native = query.get("native_after", [None])[0]
        native_after = session_transcript.parse_native_after(raw_native) if raw_native is not None else 0
        if not 0 <= after < 2**63:
            raise ValueError
    except ValueError:
        await ws.close(code=4400)
        return
    await ws.accept()

    journal_only = raw_native is None
    segmented = query.get("native_cursor") == ["segment"]
    if not journal_only:
        runtime.prepare_transcript([session_id])
    live_state: list[dict[str, Any]] = []
    committed_offset = 0

    async def poll() -> tuple[list[dict[str, Any]], bool]:
        nonlocal after, native_after, live_state, committed_offset
        if journal_only:
            # Pre-native clients and the online restart probe speak the journal-only protocol.
            batch = runtime.store.console_events_after(session_id, after)
            if batch:
                after = batch[-1]["seq"]
            return batch, len(batch) == 80

        # Pull one bounded snapshot, then read committed history. This order handles a
        # commit racing the ring request, and a blocked WS never queues more runner data.
        packet = {}
        if session_transcript.native_slices(runtime.store, [session_id]) and (
            client := runtime.runner_client(session_id)
        ):
            try:
                packet = await asyncio.wait_for(client.live_transcript(), timeout=1)
            except (OSError, RuntimeError, TimeoutError):
                pass
        page = await _read_in_worker(
            lambda store, _: session_transcript.forward(
                store, session_id, after, native_after, live_packet=packet, segmented=segmented
            )
        )
        frames = page["items"]
        next_after = page.get("native_after", native_after)
        next_offset = page.get("committed_offset", committed_offset)
        after = max((e["seq"] for e in frames if isinstance(e["seq"], int)), default=after)
        if next_after != native_after or next_offset != committed_offset:
            native_after, committed_offset = next_after, next_offset
            frames.append(
                {"type": "transcript_cursor", "native_after": native_after, "committed_offset": committed_offset}
            )
        if not page["has_more"]:
            live = page.get("live_frames", [])
            if live != live_state:
                live_state = live
                frames.append({"type": "live_transcript", "frames": live})
        return frames, page["has_more"]

    try:
        await _serve_feed(ws, poll)
    except ValueError:
        await ws.close(code=4400)


def _reload_status(job_id: str, session_id: str) -> dict[str, Any] | None:
    status = runtime.store.session_reload_status(session_id)
    if status and (successor := status.get("successor_id")):
        status["url"] = runtime.store.session_url(job_id, successor)
    return status


async def job_sessions_websocket(ws: WebSocket) -> None:
    """Stream persisted session status/activity across dispatcher and web processes."""
    job_id = ws.path_params["job_id"]
    job = runtime.store.job(job_id)
    if not job:
        await ws.close(code=4404)
        return
    conversation = runtime.store.conversation_for_job(job_id)
    include_wakes = bool(conversation and ws.query_params.get("wakes") == "1")
    await ws.accept()
    previous = None

    def poll() -> tuple[list[dict[str, Any]], bool]:
        nonlocal previous
        job_state = (runtime.store.job(job_id) or {}).get("state")
        rows = _sidebar_job_sessions(job_id, job_state)
        reloads = {
            row.session_id: _reload_status(job_id, row.session_id)
            for row in runtime.store.q.job_session_reload_ids(job_id=job_id)
        }
        for row in rows:
            row["reload"] = reloads.get(row["id"])
        sessions = [
            {
                key: row[key]
                for key in (
                    "id",
                    "daemon",
                    "display_name",
                    "agent_name",
                    "agent_id",
                    "started_at",
                    "persona",
                    "summary_label",
                    "interactive",
                    "tasking",
                    "task_ref",
                    "status",
                    "started_epoch",
                    "ended_epoch",
                    "last_update_epoch",
                    "last_event_seq",
                    "activity",
                    "sidebar_badge",
                    "attention_count",
                    "attention_question_id",
                    "question_wait_state",
                    "reload",
                )
            }
            for row in map(legacy_session_fields, rows)
        ]
        fingerprint = [
            (
                row["id"],
                row["agent_name"],
                row["summary_label"],
                row["interactive"],
                row["status"],
                row["ended_epoch"],
                row["last_event_seq"],
                row["attention_count"],
                row["attention_question_id"],
                row["question_wait_state"],
                row["activity"]["phase"],
                row["activity"]["label"],
                row["reload"],
            )
            for row in rows
        ]
        tab = _coordinator_tab(rows) if not conversation else None
        fingerprint.append(("coordinator_tab", tab))
        queue = runtime.task_queue(job_id, rows) if not conversation else None
        if queue:
            fingerprint.append(
                (
                    "queue",
                    queue.get("cursor"),
                    queue.get("total"),
                    tuple(item["id"] for item in queue["items"]),
                    queue.get("error"),
                )
            )
        loop = read_goal_loop(runtime.driver_path, job_id) if not conversation else None
        if loop:
            fingerprint.append(
                (
                    "goal_loop",
                    loop["grade"],
                    loop["summary"],
                    loop["graded_at"],
                    tuple(loop["focus_ledgers"]),
                    tuple(loop["focus_items"]),
                )
            )
        current = _conversation_session(conversation, rows) if conversation else None
        fingerprint.append(("job_state", job_state))
        waits = (
            runtime.store.conversation_wakes({**conversation, "state": job_state}) if include_wakes else None
        )
        if include_wakes:
            fingerprint.append(("wakes", waits))
        if fingerprint == previous:
            return [], False
        previous = fingerprint
        return [
            {
                "type": "sessions",
                "job_id": job_id,
                "job_state": job_state,
                "current_session_id": current["id"] if current else None,
                "server_epoch": time.time(),
                "sessions": sessions,
                "coordinator_tab": tab,
                "task_queue": queue,
                "goal_loop": loop,
                **({"wakes": waits} if include_wakes else {}),
            }
        ], False

    await _serve_feed(ws, poll)


async def notifications_websocket(ws: WebSocket) -> None:
    """Push the owner inbox and, for shell pages, invalidate stale project navigation."""
    await ws.accept()
    sidebar = ws.query_params.get("sidebar") == "1"
    previous = previous_sidebar = None

    def poll() -> tuple[list[dict[str, Any]], bool]:
        nonlocal previous, previous_sidebar
        items = [
            {
                key: row[key]
                for key in (
                    "id",
                    "consultation_id",
                    "job_id",
                    "session_id",
                    "title",
                    "question",
                    "revision",
                    "state",
                    "url",
                )
            }
            | ({"severity": row["severity"]} if "severity" in row else {})
            | ({"action_needed": row["action_needed"]} if row.get("action_needed") else {})
            for row in runtime.store.needs_attention()
        ]
        fingerprint = [(item["id"], item["revision"], item["state"]) for item in items]
        frames = []
        if fingerprint != previous:
            previous = fingerprint
            # The inbox is the first frame on every connect, and every page with the bell holds this feed: the
            # console's version rides along, so a page reconnecting after a deploy learns it is stale.
            frames.append({"type": "notifications", "items": items, "version": SERVER_VERSION})
        if sidebar:
            # By agent, not only by storm: each agent's row carries its own count.
            attention = Counter((item["job_id"], item["session_id"]) for item in items)
            entries = runtime.store.sidebar_entries(), attention
            if entries != previous_sidebar:
                previous_sidebar = entries
                # Also send on connect: the page may predate the first poll or have missed changes.
                frames.append({"type": "sidebar_changed"})
        return frames, False

    wake = asyncio.Event()
    listeners = runtime.notification_wakes
    listeners.add(wake)
    try:
        await _serve_feed(ws, poll, wake=wake)
    finally:
        listeners.remove(wake)


@asynccontextmanager
async def lifespan(_: Starlette):
    global runtime
    _public_boards.clear()
    _public_floors.clear()
    state = _web_state_path()
    state.parent.mkdir(parents=True, exist_ok=True)
    with owner_lock(web_owner_path(state), shared=True):
        runtime = Runtime()
        try:
            runtime.expire_owner_questions()
            runtime.store.settle_owner_waits()
            await runtime.start_runner_tails()
            expiration = asyncio.create_task(runtime.sweep_owner_questions())
            try:
                async with lookout.running():
                    yield
            finally:
                expiration.cancel()
                await asyncio.gather(expiration, return_exceptions=True)
                await runtime.stop_runner_tails()
        finally:
            runtime.store.db.close()


# Firestorm over MCP, for other agents (firestorm.lookout). An ASGI endpoint, so it
# takes every method the transport uses.
lookout = Lookout(lambda: runtime)


def _tank_cursor(params: Any) -> int:
    after = int(params.get("after", "0"))
    if not 0 <= after < 2**63:
        raise ValueError("Invalid room cursor")
    return after


async def _tank_payload(request: Request) -> dict[str, Any]:
    data = bytearray()
    async for chunk in request.stream():
        if len(data) + len(chunk) > 64 * 1024:
            raise ValueError("Room request is too large")
        data.extend(chunk)
    try:
        payload = json.loads(data)
    except ValueError as exc:
        raise ValueError("Expected a JSON object") from exc
    if not isinstance(payload, dict):
        raise ValueError("Expected a JSON object")
    return payload


async def tanks_view(_: Request) -> HTMLResponse:
    return render(
        "tanks.html",
        nav=navigation(runtime.store),
        sidebar_page="Rooms",
        tanks=runtime.store.tanks(),
        mounts=[project for project in runtime.store.projects() if not project.get("error")],
        effort_levels=EFFORT_LEVELS,
    )


async def tank_view(request: Request) -> HTMLResponse:
    tank = runtime.store.tank(request.path_params["tank_id"])
    if not tank:
        return HTMLResponse("Tank not found", status_code=404)
    return render("tank.html", nav=navigation(runtime.store), sidebar_page="Rooms", tank=tank)


async def tanks_api(request: Request) -> JSONResponse:
    if request.method == "GET":
        return JSONResponse({"tanks": runtime.store.tanks()})
    try:
        payload = await _tank_payload(request)
        tank = runtime.store.create_tank(
            project=payload.get("project"),
            title=payload.get("title"),
            members=payload.get("members"),
            read_only=payload.get("read_only", True),
            max_rounds_per_prompt=payload.get("max_rounds_per_prompt", 2),
        )
    except ValueError as exc:
        return JSONResponse({"error": str(exc)}, status_code=400)
    return JSONResponse(tank, status_code=201, headers={"Location": f"/tanks/{tank['id']}"})


async def tank_api(request: Request) -> JSONResponse:
    try:
        after = _tank_cursor(request.query_params)
    except ValueError:
        return JSONResponse({"error": "Invalid room cursor"}, status_code=400)
    tank = runtime.store.tank(request.path_params["tank_id"], after=after)
    return JSONResponse(tank) if tank else JSONResponse({"error": "Tank not found"}, status_code=404)


async def tank_control(request: Request) -> JSONResponse:
    tank_id = request.path_params["tank_id"]
    action = request.url.path.rsplit("/", 1)[-1]
    result = {"ok": True}
    try:
        if action == "messages":
            payload = await _tank_payload(request)
            result["seq"] = runtime.store.post_tank_message(tank_id, payload.get("body"))
        elif action == "round":
            runtime.store.add_tank_round(tank_id)
        else:
            result["state"] = runtime.store.stop_tank(tank_id)
    except KeyError:
        return JSONResponse({"error": "Tank not found"}, status_code=404)
    except ValueError as exc:
        return JSONResponse({"error": str(exc)}, status_code=409 if isinstance(exc, TankBusy) else 400)
    wake_dispatcher(runtime.driver_path.parent if runtime.driver_path else None)
    return JSONResponse(result, status_code=202)


async def tank_websocket(ws: WebSocket) -> None:
    tank_id = ws.path_params["tank_id"]
    await ws.accept()
    try:
        after = _tank_cursor(ws.query_params)
    except ValueError:
        await ws.close(code=4400)
        return
    if runtime.store.tank_work(tank_id)[0] is None:
        await ws.close(code=4404)
        return
    previous = None

    def poll() -> tuple[list[dict[str, Any]], bool]:
        nonlocal after, previous
        tank = runtime.store.tank(tank_id, after=after)
        if tank is None:
            return [], False
        messages = tank.pop("messages")
        if not messages and tank == previous:
            return [], False
        previous = tank
        if messages:
            after = messages[-1]["seq"]
        return [{"type": "tank", **tank, "messages": messages}], len(messages) == 100

    await _serve_feed(ws, poll)


app = Starlette(
    middleware=[Middleware(RequestMetrics)],
    routes=[
        Route("/", index),
        Route("/projects", projects_view),
        Route("/projects/{owner}/{repo}", project_home_view),
        Route("/tanks", tanks_view),
        Route("/tanks/{tank_id}", tank_view),
        Route("/api/tanks", tanks_api, methods=["GET", "POST"]),
        Route("/api/tanks/{tank_id}", tank_api),
        Route("/api/tanks/{tank_id}/messages", tank_control, methods=["POST"]),
        Route("/api/tanks/{tank_id}/round", tank_control, methods=["POST"]),
        Route("/api/tanks/{tank_id}/stop", tank_control, methods=["POST"]),
        WebSocketRoute("/ws/tanks/{tank_id}", tank_websocket),
        Route("/jobs", jobs_view),
        Route("/scoreboard", scoreboard_view),
        Route("/archive", archive_view),
        Route("/api/scoreboard", scoreboard_json),
        Route("/events", events_page),
        Route("/api/events", events_api),
        Route("/api/watch-briefings", watch_briefings_api),
        Route("/api/commands", commands_api),
        Route("/api/projects", projects_api, methods=["GET", "POST", "PATCH", "DELETE"]),
        Route("/api/projects/reconcile", reconcile_projects_api, methods=["POST"]),
        Route("/mcp", lookout),
        Route("/jobs/{job_id}", job_view),
        Route("/api/usage", usage_json),
        Route("/api/sidebar", sidebar_fragment),
        Route("/api/watches/{watch_id}/ledgers/burndown", watch_ledger_burndown),
        Route("/api/watches/{watch_id}/ledgers", watch_ledger_rows),
        Route("/jobs/{job_id}/settings", job_settings_view),
        Route("/api/jobs/{job_id}/params", job_params_api, methods=["GET", "PATCH"]),
        Route("/api/jobs/{job_id}/params/{param_name}", job_params_api, methods=["DELETE"]),
        Route("/jobs/{job_id}/effectiveness", effectiveness_view),
        Route("/jobs/{job_id}/workflow", workflow_view),
        Route("/jobs/{job_id}/activations/{activation_id}", activation_view),
        Route("/conversations/{conversation_id}", conversation_view),
        Route("/api/conversations/{conversation_id}/events", conversation_events),
        Route("/api/conversations/{conversation_id}/wakes", conversation_wakes),
        Route("/sessions/{session_id}", session_view),
        Route("/api/sessions/{session_id}/context-usage", session_context_usage),
        Route("/api/sessions/{session_id}/events", session_events),
        Route("/api/sessions/{session_id}/events/{seq}", session_event_detail),
        Route("/api/sessions/{session_id}/files", session_file),
        Route("/api/sessions/{session_id}/files/raw", session_file_raw),
        Route("/api/labels", session_labels, methods=["GET", "POST"]),
        Route("/api/labels/{label_id:int}", delete_session_label, methods=["DELETE"]),
        # ASGI decodes escaped slashes before routing; old mailbox incidents
        # stored raw message IDs and must remain accessible at their existing URLs.
        Route("/consultations/{consultation_id:path}", consultation_view),
        Route("/api/consultations/{consultation_id:path}", consultation_status),
        Route("/api/jobs/{job_id}/effectiveness", effectiveness_json),
        Route("/api/jobs/{job_id}/lifecycle", storm_lifecycle, methods=["POST"]),
        Route("/api/jobs/{job_id}/mirror", job_mirror),
        Route("/api/jobs/{job_id}/efficacy", job_efficacy),
        Route("/api/jobs/{job_id}/telemetry", job_telemetry),
        Route("/api/jobs/{job_id}/mailbox", job_mailbox),
        Route("/api/bundles", bundles_json),
        Route("/api/minions/catalog", minion_catalog_json),
        Route("/api/jobs/{job_id}/minions", attach_job_minion, methods=["POST"]),
        Route("/api/jobs/{job_id}/goal", restate_job_goal, methods=["POST"]),
        Route("/api/jobs/{job_id}/star", star_job, methods=["POST"]),
        Route("/api/jobs/{job_id}/title", rename_job, methods=["POST"]),
        Route("/api/jobs/{job_id}/drawer", job_drawer),
        Route("/jobs/{job_id}/drawer", console_job_drawer),
        Route("/api/jobs/{job_id}/ledgers/{ledger}/items", slip_ledger_item, methods=["POST"]),
        Route("/api/jobs/{job_id}/subgoals", restate_job_subgoals, methods=["POST"]),
        Route("/api/bundles/actor", revise_bundle_actor, methods=["POST"]),
        Route("/api/bundles/capacity", revise_bundle_capacity, methods=["POST"]),
        Route("/api/bundles/{bundle_id}", bundle_json),
        Route("/instance", instance_view),
        Route("/api/instance", instance_json),
        Route("/api/instance/bundles", save_instance_bundle, methods=["POST"]),
        Route("/api/question", ask, methods=["POST"]),
        Route("/api/agent/consult", agent_consult, methods=["POST"]),
        Route("/api/agent/signals/{operation}", agent_signal, methods=["POST"]),
        Route("/api/reply", answer, methods=["POST"]),
        Route("/api/consultations/{consultation_id:path}/reply", consultation_reply, methods=["POST"]),
        Route("/api/consultations/{consultation_id:path}/ignore", consultation_ignore, methods=["POST"]),
        Route("/api/consultations/{consultation_id:path}/withdraw", consultation_withdraw, methods=["POST"]),
        Route("/api/notifications/{notification_id}/read", notification_read, methods=["POST"]),
        Route("/api/sessions/{session_id}/messages", send_message, methods=["POST"]),
        Route("/api/sessions/{session_id}/tools/cancel", cancel_tool_call, methods=["POST"]),
        Route("/api/sessions/{session_id}/chat-settings", session_chat_settings, methods=["POST"]),
        Route("/api/artifacts/{artifact_id}", artifact),
        WebSocketRoute("/ws/sessions/{session_id}", websocket),
        WebSocketRoute("/ws/jobs/{job_id}/sessions", job_sessions_websocket),
        WebSocketRoute("/ws/notifications", notifications_websocket),
        # The proxy serves everything under /public/ without a session. Nothing there may depend on a route outside it.
        Route("/public/scoreboard", public_scoreboard_view),
        Route("/public/fishtank", fishtank_view),
        Route("/public/fishtank.json", fishtank_feed),
        Mount("/public/livery", livery_statics, name="public-livery"),
        Mount(
            "/public/app",
            _PublicFiles(directory=Path(__file__).parent / "static/world", follow_symlink=True),
            name="public-static",
        ),
        Mount("/static", livery_statics, name="static"),
        *watch_routes(lambda: runtime, _agent_session, render),
        Mount("/app", StaticFiles(directory=Path(__file__).parent / "static", follow_symlink=True), name="app-static"),
    ],
    lifespan=lifespan,
)


def main() -> None:
    with metrics_listener(os.environ.get("FIRESTORM_METRICS_PORT")):
        uvicorn.run(
            "firestorm.app:app",
            host=os.environ.get("FIRESTORM_HOST", "127.0.0.1"),
            port=int(os.environ.get("PORT", "8765")),
        )


if __name__ == "__main__":
    main()
