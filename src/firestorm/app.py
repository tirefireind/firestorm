"""Three-level execution-console prototype with a simulated runner."""

from __future__ import annotations

import asyncio
import base64
import binascii
import difflib
import hashlib
import hmac
import json
import logging
import os
import random
import re
import sqlite3
import time
import uuid
from contextlib import asynccontextmanager
from dataclasses import asdict, replace
from datetime import datetime, timedelta, timezone
from importlib.resources import files
from pathlib import Path
from typing import Any, Callable
from urllib.parse import parse_qs, quote, urlencode

import jinja2
import uvicorn
from starlette.applications import Starlette
from starlette.requests import Request
from starlette.responses import FileResponse, HTMLResponse, JSONResponse, RedirectResponse
from starlette.routing import Mount, Route, WebSocketRoute
from starlette.staticfiles import StaticFiles
from starlette.websockets import WebSocket, WebSocketDisconnect

from firestorm.activity import display_activity
from firestorm.bundles import editing
from firestorm.bundles.personas import ALL_ROLES
from firestorm.bundles.binding import applied_job_settings, job_binding
from firestorm.bundles.manifest import BundleError
from firestorm.bundles.mirror import mirror
from firestorm.chat_models import DEFAULT_CHAT_MODEL, EFFORT_LEVELS, PiModelCatalog
from firestorm.flow_page import flow_summary, working_refs
from firestorm.goal_loop import goal_loop_ledgers, tracked_rows
from firestorm.instance import load_policy
from firestorm.lookout import Lookout
from firestorm.navigation import CONVERSATION_END_STATES, CONVERSATION_NAMES, navigation
from firestorm.overview import render_task_graph, sparkline
from firestorm.overview import task_queue as build_task_queue
from firestorm.runtime.paths import driver_directory
from firestorm.runtime.runner_client import RunnerClient, RunnerRejected, RunnerSuspended
from firestorm.runtime.suspension import suspension_clock
from firestorm.statechart import StateChart
from firestorm.store import Store, watched
from firestorm.trackers.tattle import TattleError, packaged_tracker
from firestorm.watch.cases import (
    read_burndown,
    read_efficacy,
    read_goal_loop,
    read_ledger_rows,
    read_ledgers,
    read_packet,
    read_queue,
    read_supervisor_usage,
    read_watch_status,
)
from firestorm.watch.ci_diagnostics import RunnerDiagnostics
from firestorm.watch.commands import (
    AGENT_MODES,
    attach_minion,
    job_goal,
    job_resources,
    job_settings,
    job_subgoals,
    job_template,
    minion_catalog,
    set_job_goal,
    set_job_subgoals,
    supervisor_repo,
)
from firestorm.watch.duty_records import read as read_prime_duty
from firestorm.watch.telemetry import read_telemetry
from firestorm.watch.web import watch_routes
from firestorm.workflow import OrchestrationWorkflow, source_charts
from tfi_livery.statics import app as livery_statics

_LOG = logging.getLogger(__name__)


class Runtime:
    """Simulated agent producer; PiRpcProcess is the real RPC adapter module."""

    def __init__(self) -> None:
        self.pi_models = PiModelCatalog(os.environ.get("FIRESTORM_PI", "pi"))
        self.chart = StateChart("charts/consultation.star")
        self.chart.load()
        self.owner_question_ttl = int(os.environ.get("FIRESTORM_OWNER_QUESTION_TTL_SECONDS", "3600"))
        if self.owner_question_ttl < 1:
            raise ValueError("FIRESTORM_OWNER_QUESTION_TTL_SECONDS must be positive")
        self.ci_diagnostics = RunnerDiagnostics.from_environment(os.environ)
        self.workflow = OrchestrationWorkflow()
        self.workflow.load()
        workspace_root = Path(os.environ.get("BUILD_WORKSPACE_DIRECTORY", Path.cwd()))
        state_path = Path(os.environ.get("FIRESTORM_STATE", ".tmp/firestorm-prototype-v6/state.sqlite3"))
        if not state_path.is_absolute():
            state_path = workspace_root / state_path
        self.store = Store(
            state_path,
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
        self.runner_discovery: asyncio.Task[None] | None = None
        self.journal_stamps: dict[str, tuple[int, int, int]] = {}
        self.reply_locks: dict[str, asyncio.Lock] = {}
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
            session = self.store.session(session_id)
            job_state = (self.store.job(session["job_id"]) or {}).get("state") if session else None
        return job_state == "paused" or bool(self.runner_root and suspension_clock(self.runner_root / session_id)[0])

    def delivery_blocked(self, session_id: str) -> bool:
        session = self.store.session(session_id)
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
        """A supervisor job's tattle plan, in the job's ledger home; None until it has one."""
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
        """Render the validated Tattle queue for a supervisor job's plan ledger when it changes."""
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
        tasks = [*self.runner_tasks.values()]
        if self.runner_discovery:
            tasks.append(self.runner_discovery)
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        self.runner_tasks.clear()
        self.runner_discovery = None

    async def _discover_runners(self) -> None:
        while True:
            await asyncio.sleep(2)
            await self._reconcile_runners()

    async def _reconcile_runners(self) -> None:
        for session in map(asdict, self.store.q.all_sessions().fetchall()):
            if session["status"] == "archived":
                self._replay_runner_journal(session["id"])
                continue
            client = self.runner_client(session["id"])
            if client:
                try:
                    snapshot = await client.snapshot()
                    await self._deliver_pending_replies(session["id"], client)
                    await self._deliver_pending_session_messages(session["id"], client)
                    await self._deliver_pending_continuations(session["id"], client)
                    self._replay_runner_journal(session["id"])
                    snapshot = await client.snapshot()
                    if not snapshot["is_streaming"] and not self.session_paused(session["id"]):
                        for command_id in self.store.accepted_inputs_without_turn(
                            session["id"], snapshot["last_sequence"]
                        ):
                            self.store.record_accepted_input_stalled(session["id"], command_id)
                except (OSError, ConnectionError, RuntimeError):
                    continue
                task = self.runner_tasks.get(session["id"])
                if task is None or task.done():
                    self.runner_tasks[session["id"]] = asyncio.create_task(self._tail_runner(session["id"], client))
            else:
                self._replay_runner_journal(session["id"])

    def _replay_runner_journal(self, session_id: str) -> None:
        """Drain records left after the runner socket vanished during a web restart."""
        if self.runner_root is None:
            return
        path = self.runner_root / session_id / "events.jsonl"
        try:
            stat = path.stat()
            cursor = int(self.store.session(session_id)["runner_cursor"])
            stamp = (cursor, stat.st_size, stat.st_mtime_ns)
            if self.journal_stamps.get(session_id) == stamp:
                return
            with path.open("rb") as stream:
                for line in stream:
                    if not line.endswith(b"\n"):
                        break  # An active runner may still be appending this record.
                    event = json.loads(line)
                    if int(event.get("sequence", 0)) > cursor:
                        self.store.append_runner_event(session_id, event)
            self.journal_stamps[session_id] = (
                int(self.store.session(session_id)["runner_cursor"]),
                stat.st_size,
                stat.st_mtime_ns,
            )
        except (OSError, ValueError, TypeError, json.JSONDecodeError):
            # A partial or corrupt journal must not stop discovery of other sessions.
            return

    async def _deliver_pending_replies(self, session_id: str, client: RunnerClient) -> None:
        async with self.reply_locks.setdefault(session_id, asyncio.Lock()):
            pending = [asdict(row) for row in self.store.q.deliverable_replies(session_id=session_id).fetchall()]
            for item in pending:
                if self.delivery_blocked(session_id):
                    return
                c = self.store.consultation_by_id(item["consultation_id"])
                state = c["state"]
                decision = json.loads(c["decision"] or "{}")
                selected = decision.get("selected_option") if state in {"resolved", "applied"} else None
                message = item["message"]
                if selected:
                    message = f"Owner answered your question: {selected['label']}.\n{selected['consequence']}" + (
                        f"\nOwner note: {message}" if message.strip() else ""
                    )
                if state == "response_queued":
                    state = self.chart.advance(state, "delivery_started")
                    self.store.q.move_consultation(state=state, id=c["id"])
                    self.store.q.set_reply_status(status="sending", idempotency_key=item["idempotency_key"])
                    self.store.db.commit()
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
                if status == "accepted" and state == "delivering":
                    state = self.chart.advance(state, "delivery_accepted")
                    self.store.q.move_consultation(state=state, id=c["id"])
                    self._resume_job_if_consultations_clear(c["job_id"])
                self.store.q.set_reply_status(status=status, idempotency_key=item["idempotency_key"])
                self.store.db.commit()
                if status in {"rejected", "uncertain"}:
                    self.store.record_reply_delivery_incident(session_id, item["idempotency_key"])
                elif status == "accepted":
                    self.store.retire_delivery_incident(session_id, "reply_delivery_failed", item["idempotency_key"])
                if status != item["status"]:
                    await self.emit(
                        session_id, "delivery", status=status, detail="Pi RPC result recorded by the activation runner"
                    )

    async def _deliver_pending_session_messages(self, session_id: str, client: RunnerClient) -> None:
        for item in self.store.pending_session_messages(session_id):
            if self.delivery_blocked(session_id):
                return
            self.store.set_session_message_status(item.idempotency_key, "sending")
            try:
                result = await client.send_message(item.idempotency_key, item.message, json.loads(item.attachments))
                status = result.get("status", "uncertain")
            except RunnerSuspended:
                status = "queued"
            except RunnerRejected:
                status = "rejected"
            except (OSError, ConnectionError, RuntimeError):
                status = "uncertain"
            self.store.set_session_message_status(item.idempotency_key, status)
            if status != item.status:
                await self.emit(
                    session_id,
                    "delivery",
                    status=status,
                    detail="Pi RPC command result recorded by the activation runner",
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
            row = self.store.session(session_id)
            cursor = int(row["runner_cursor"])
            try:
                async for event in client.tail(cursor):
                    if event.get("type") == "heartbeat":
                        continue
                    self.store.append_runner_event(session_id, event)
                await asyncio.sleep(0.25)
            except asyncio.CancelledError:
                raise
            except Exception:
                await asyncio.sleep(1)

    async def emit(self, session_id: str, kind: str, **payload: Any) -> None:
        session = self.store.session(session_id)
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
        for key in ("decision_needed", "understanding", "unresolved_reason"):
            if not normalized[key]:
                raise ValueError(f"{text_fields[key][0]} is required")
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
            normalized_options.append(
                {
                    "id": option_id,
                    "label": label.strip(),
                    "consequence": consequence.strip(),
                    "recommended": bool(option.get("recommended", False)),
                }
            )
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
            session = self.store.session(session_id)
            if (
                not session
                or session["job_id"] != job_id
                or session["persona"] not in ALL_ROLES
                or session["status"] not in {"running", "unknown"}
            ):
                raise ValueError("question session must be an active agent in this job")
        else:
            session = self.store.q.first_running_session(job_id=job_id)
            session = asdict(session) if session else None
        if not session:
            raise ValueError("this job has no live agent session")
        if (
            session["persona"] == "supervisor"
            and sum(ref.startswith("plan:") for ref in normalized["evidence_refs"]) > 1
        ):
            raise ValueError("Ask for one decision per consultation with at most one plan item reference.")
        self.expire_owner_questions()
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
        open_item = None
        if session["persona"] == "supervisor":
            plan = {ref for ref in normalized["evidence_refs"] if ref.startswith("plan:")}
            same_decision = [
                row
                for row in self.store.q.active_session_consultations(session_id=session["id"]).fetchall()
                if row.decision_needed == content["decision_needed"]
                and row.blocked_scope == content["blocked_scope"]
                and {ref for ref in json.loads(row.evidence_refs) if ref.startswith("plan:")} == plan
            ]
            if consultation_id is not None or expected_revision is not None:
                if not isinstance(consultation_id, str) or type(expected_revision) is not int or expected_revision < 1:
                    raise ValueError("revising a prime's consultation needs its ID and observed revision")
                row = next((row for row in same_decision if row.id == consultation_id), None)
                if row is None or row.revision != expected_revision:
                    raise ValueError("the revision must name the current consultation for this same decision")
                open_item = asdict(row)
            elif same_decision:
                row = same_decision[0]
                self.store.q.insert_consultation_message(
                    id=str(uuid.uuid4()),
                    consultation_id=row.id,
                    revision=row.revision,
                    role="agent",
                    kind="question_retry",
                    body="{}",
                    idempotency_key=idempotency_key,
                )
                self.store.db.commit()
                return row.id
        else:
            open_item = self.store.consultation_for_session(session["id"])
        if open_item:
            if open_item["state"] not in {"awaiting_lead", "awaiting_orchestrator", "awaiting_owner", "discussing"}:
                raise ValueError("this agent's owner question is being delivered")
            cid = open_item["id"]
            revision = open_item["revision"] + 1
            state = (
                self.chart.advance(open_item["state"], "agent_followup_owner")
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
        self.store.q.notify_owner_of_question(id=str(uuid.uuid4()), consultation_id=cid, revision=revision)
        self.store.q.job_needs_owner(job_id=job_id)
        self.store.db.commit()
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

    async def ignore_question(self, consultation_id: str, expected_revision: int, note: str = "") -> dict[str, Any]:
        """Dismiss a question without choosing an option. A note the owner wrote goes to the agent as their reply."""
        self.expire_owner_questions()
        c = self.store.consultation_by_id(consultation_id)
        if not c or type(expected_revision) is not int or expected_revision != c["revision"]:
            raise ValueError("question revision is stale or unavailable")
        if not isinstance(note, str) or len(note) > 60000:
            raise ValueError("a note is text of at most 60000 characters")
        note = note.strip()
        if c["state"] == "ignored":
            return {"ok": True, "question_state": "ignored"}
        if c["state"] not in {"awaiting_lead", "awaiting_orchestrator", "awaiting_owner", "discussing"}:
            raise ValueError("this question is not awaiting an owner response")
        self._replay_runner_journal(c["session_id"])
        state = self.chart.advance(c["state"], "owner_ignore")
        self.store.q.move_consultation(state=state, id=consultation_id)
        self.store.q.queue_reply_once(
            idempotency_key=f"ignore:{consultation_id}",
            consultation_id=consultation_id,
            message=f"Owner replied to your question without choosing an option:\n{note}"
            if note
            else "Owner dismissed this question without selecting an answer. Continue independently; "
            "ask a narrower question if you still need a decision.",
        )
        self.store.retire_question_notification(consultation_id, c["revision"])
        self._resume_job_if_consultations_clear(c["job_id"])
        self.store.db.commit()
        await self.emit(
            c["session_id"],
            "consultation",
            consultation_id=consultation_id,
            state=state,
            revision=c["revision"],
            ignored=True,
        )
        runner = self.runner_client(c["session_id"])
        if runner:
            await self._deliver_pending_replies(c["session_id"], runner)
        return {"ok": True, "question_state": state}

    def expire_owner_questions(self, *, now: datetime | None = None) -> int:
        """Retire unanswered owner-facing revisions, including ones already read."""
        cutoff = (now or datetime.now(timezone.utc)) - timedelta(seconds=self.owner_question_ttl)
        questions = [
            asdict(row)
            for row in self.store.q.overdue_owner_questions(cutoff=cutoff.strftime("%Y-%m-%d %H:%M:%S")).fetchall()
        ]
        expired = 0
        with self.store.db:
            for question in questions:
                state = self.chart.advance("awaiting_owner", "timeout")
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
                self._resume_job_if_consultations_clear(question["job_id"])
                expired += 1
        return expired

    def settle_owner_waits(self) -> None:
        """Return every job held for its owner to running once nothing it holds waits on the owner."""
        with self.store.db:
            for row in self.store.q.owner_held_jobs().fetchall():
                self._resume_job_if_consultations_clear(row.id)

    async def sweep_owner_questions(self) -> None:
        while True:
            try:
                self.expire_owner_questions()
                self.settle_owner_waits()
            except sqlite3.OperationalError:
                _LOG.exception("Could not expire owner questions")
            await asyncio.sleep(15)

    def _resume_job_if_consultations_clear(self, job_id: str) -> None:
        if not self.store.q.job_owes_owner(job_id=job_id):
            self.store.q.resume_job_from_owner(job_id=job_id)

    async def resolve_consultation_after_result(self, session_id: str) -> None:
        """A validated role result retires the question that preceded it."""
        question = self.store.consultation_for_session(session_id)
        if not question or question["state"] not in {
            "awaiting_lead",
            "awaiting_orchestrator",
            "awaiting_owner",
            "discussing",
        }:
            return
        if question["state"] in {"awaiting_lead", "awaiting_orchestrator", "awaiting_owner"}:
            state = self.chart.advance(question["state"], "question_superseded")
        else:
            state = self.chart.advance(question["state"], "decision_resolved")
            state = self.chart.advance(state, "assignments_acknowledged")
        self.store.q.move_consultation(state=state, id=question["id"])
        self.store.retire_question_notification(question["id"], question["revision"])
        self._resume_job_if_consultations_clear(question["job_id"])
        self.store.db.commit()
        await self.emit(
            session_id, "consultation", consultation_id=question["id"], state=state, revision=question["revision"]
        )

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
        if self.store.conversation_closed(job_id):
            raise ValueError("this conversation is closed")
        self.expire_owner_questions()
        c = self.store.consultation_by_id(consultation_id) if consultation_id else self.store.consultation(job_id)
        if not c or c["job_id"] != job_id:
            raise ValueError("consultation does not exist for this job")
        if expected_revision is not None and expected_revision != c["revision"]:
            raise ValueError(f"stale consultation revision; current revision is {c['revision']}")
        if c["state"] == "expired":
            raise ValueError("this question expired while awaiting an owner response")
        if source != "owner" or c["state"] not in {
            "awaiting_lead",
            "awaiting_orchestrator",
            "awaiting_owner",
            "discussing",
        }:
            raise ValueError("this consultation is not accepting an owner response")
        if option_id:
            options = json.loads(c["options"])
            option = next((item for item in options if item["id"] == option_id), None)
            if not option:
                raise ValueError("option is not part of the current consultation revision")
            state = self.chart.advance(c["state"], "structured_option")
            decision_revision = c["decision_revision"] + 1
            decision = {
                "revision": decision_revision,
                "kind": "option",
                "option_id": option_id,
                "question_revision": c["revision"],
                "owner_message": message,
                "selected_option": option,
                "authorized_action": option["label"],
                "superseded_assumption": c["understanding"],
                "remaining_constraints": c["blocked_scope"],
                "affected_assignments": json.loads(c["affected_assignments"]),
            }
            self.store.q.queue_reply(
                idempotency_key=key, consultation_id=c["id"], message=message, attachments=json.dumps(attachments)
            )
            self.store.q.insert_consultation_message(
                id=str(uuid.uuid4()),
                consultation_id=c["id"],
                revision=c["revision"],
                role="owner",
                kind="option",
                body=json.dumps({"message": message, "option": option}),
                idempotency_key=key,
            )
            self.store.q.decide_consultation(
                state=state, decision=json.dumps(decision), decision_revision=decision_revision, id=c["id"]
            )
            self.store.retire_question_notification(c["id"], c["revision"])
            # The decision applies now. The assignments it names travel in it to the asking agent; no
            # agent acknowledges them back, so the job must not wait on that.
            state = self.chart.advance(state, "assignments_acknowledged")
            self.store.q.move_consultation(state=state, id=c["id"])
            self._resume_job_if_consultations_clear(job_id)
            self.store.db.commit()
            await self.emit(
                c["session_id"],
                "consultation",
                consultation_id=c["id"],
                state=state,
                decision=decision,
                decision_revision=decision_revision,
                revision=c["revision"],
            )
            runner = self.runner_client(c["session_id"])
            if runner:
                await self._deliver_pending_replies(c["session_id"], runner)
            return {"status": state, "duplicate": False, "decision_revision": decision_revision}
        if not message.strip():
            raise ValueError("free-text reply must not be empty")
        state = self.chart.advance(c["state"], "owner_reply")
        self.store.q.queue_reply(
            idempotency_key=key,
            consultation_id=c["id"],
            message=message,
            attachments=json.dumps(attachments),
        )
        self.store.q.insert_consultation_message(
            id=str(uuid.uuid4()),
            consultation_id=c["id"],
            revision=c["revision"],
            role="owner",
            kind="reply",
            body=json.dumps({"message": message, "attachments": attachments}),
            idempotency_key=key,
        )
        self.store.q.move_consultation(state=state, id=c["id"])
        self.store.retire_question_notification(c["id"], c["revision"])
        self.store.db.commit()
        await self.emit(c["session_id"], "consultation", consultation_id=c["id"], state=state, revision=c["revision"])
        await self.emit(
            c["session_id"], "delivery", status="saved", detail="owner reply persisted in the consultation outbox"
        )
        if self.runner_root is None:
            state = self.chart.advance(state, "delivery_started")
            state = self.chart.advance(state, "delivery_accepted")
            self.store.q.move_consultation(state=state, id=c["id"])
            self.store.q.set_reply_status(status="accepted", idempotency_key=key)
            self._resume_job_if_consultations_clear(job_id)
            self.store.db.commit()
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

    async def message(self, session_id: str, message: str, key: str, uploads: list[dict[str, Any]]) -> dict[str, Any]:
        session = self.store.session(session_id)
        if not session or session["status"] != "running":
            raise ValueError("messages can only be sent to a live agent session")
        if self.store.conversation_closed(session["job_id"]):
            raise ValueError("this conversation is closed")
        if not message.strip() and not uploads:
            raise ValueError("message or image attachment is required")
        attachments = self._save_uploads(session_id, uploads)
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
        self.store.q.insert_session_message(
            idempotency_key=key,
            session_id=session_id,
            message=message,
            status="queued" if paused else "sending",
            attachments=json.dumps(attachments),
        )
        self.store.db.commit()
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
                await self.emit(session_id, "delivery", status=status, detail=error)
            except (OSError, ConnectionError, RuntimeError) as exc:
                status = "uncertain"
                await self.emit(
                    session_id, "delivery", status=status, detail=f"runner outcome could not be confirmed: {exc}"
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

    def _save_uploads(self, session_id: str, uploads: list[dict[str, Any]]) -> list[dict[str, Any]]:
        if not isinstance(uploads, list) or len(uploads) > 4:
            raise ValueError("attach up to four images per message")
        result = []
        allowed = {"image/png": ".png", "image/jpeg": ".jpg", "image/webp": ".webp", "image/gif": ".gif"}
        total = 0
        for upload in uploads:
            if not isinstance(upload, dict):
                raise ValueError("invalid image attachment")
            name = Path(str(upload.get("name", "image"))).name[:180] or "image"
            mime_type = str(upload.get("mime_type", "")).lower()
            if mime_type not in allowed:
                raise ValueError("images must be PNG, JPEG, WebP, or GIF")
            try:
                data = base64.b64decode(upload.get("data", ""), validate=True)
            except (binascii.Error, ValueError, TypeError) as exc:
                raise ValueError("invalid image data") from exc
            total += len(data)
            if not data or len(data) > 8 * 1024 * 1024 or total > 16 * 1024 * 1024:
                raise ValueError("images must be under 8 MiB each and 16 MiB total")
            signatures = {
                "image/png": b"\x89PNG\r\n\x1a\n",
                "image/jpeg": b"\xff\xd8\xff",
                "image/gif": (b"GIF87a", b"GIF89a"),
                "image/webp": b"RIFF",
            }
            signature = signatures[mime_type]
            valid = (
                data.startswith(signature)
                if isinstance(signature, bytes)
                else any(data.startswith(item) for item in signature)
            )
            if mime_type == "image/webp":
                valid = valid and data[8:12] == b"WEBP"
            if not valid:
                raise ValueError("image content does not match its file type")
            digest = hashlib.sha256(data).hexdigest()
            artifact_id = f"{digest}{allowed[mime_type]}"
            path = self.store.artifact_root / artifact_id
            if not path.exists():
                temp = path.with_suffix(path.suffix + f".{uuid.uuid4().hex}.tmp")
                temp.write_bytes(data)
                os.chmod(temp, 0o600)
                os.replace(temp, path)
            self.store.q.record_artifact(
                id=artifact_id,
                session_id=session_id,
                name=name,
                mime_type=mime_type,
                size=len(data),
                sha256=digest,
                path=str(path),
            )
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
_TEMPLATES.globals["shell_css_version"] = hashlib.sha256(
    files("firestorm").joinpath("static/shell.css").read_bytes()
).hexdigest()[:12]


def render(name: str, **context: Any) -> HTMLResponse:
    return HTMLResponse(_TEMPLATES.get_template(name).render(**context))


#: The new-session page asks one of these, in its own words; `{}` is the project.
ASKS = (
    "What's on fire in {}?",
    "What should the agents take on in {}?",
    "Point Firestorm at something in {}.",
    "What's the next thing to land in {}?",
    "What needs doing in {}?",
    "Where should we dig in {}?",
)


async def index(request: Request) -> HTMLResponse:
    """A new session: a task for an agent, in a project picked from every project it can start in."""
    projects = runtime.store.projects()
    names = [project["name"] for project in projects if not project.get("error")]
    asked = request.query_params.get("project")
    project = asked if asked in names else supervisor_repo() if supervisor_repo() in names else names[0]
    nav = navigation(runtime.store, project=project)
    return render(
        "home.html",
        nav=nav,
        project=project,
        modes=AGENT_MODES,
        projects=projects,
        ask=random.choice(ASKS),
        storms=_storm_cards(nav, project),
        default_chat_model=DEFAULT_CHAT_MODEL,
        effort_levels=EFFORT_LEVELS,
    )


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


async def job_telemetry(request: Request) -> JSONResponse:
    """A storm's task lifecycle timings and rolling summary."""
    found = read_telemetry(runtime.driver_path, runtime.store, request.path_params["job_id"])
    return JSONResponse(found) if found else JSONResponse({"error": "no such prime storm"}, status_code=404)


def _instance() -> Path | None:
    return runtime.driver_path.parent if runtime.driver_path else None


async def bundles_json(_: Request) -> JSONResponse:
    """Every applied flowset: its bundle, its actor bundles with their prompts, and its goals."""
    instance = _instance()
    return JSONResponse({"flowsets": editing.applied(instance) if instance else []})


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
            flowset=body["flowset"],
            target=body["target"],
            note=str(body.get("note") or ""),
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
            flowset=body["flowset"],
            target=target,
            slots=body["slots"],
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
    from firestorm import storms  # noqa: PLC0415

    job_id = request.path_params["job_id"]
    if runtime.store.conversation_for_job(job_id):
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


async def restate_job_goal(request: Request) -> JSONResponse:
    """The director restates a prime's goal; its head is re-driven on a fresh session with it."""
    job_id = request.path_params["job_id"]
    try:
        goal = str((await request.json()).get("goal") or "").strip()
    except (TypeError, ValueError, AttributeError):
        goal = ""
    if not goal:
        return JSONResponse({"error": "a goal says what to achieve"}, status_code=409)
    try:
        if not set_job_goal(runtime.store, job_id, goal, note="the director restated the goal"):
            return JSONResponse({"error": f"{job_id} is not a prime with a goal"}, status_code=409)
    except ValueError as exc:
        return JSONResponse({"error": str(exc)}, status_code=409)
    return JSONResponse({"ok": True, "goal": goal})


async def restate_job_subgoals(request: Request) -> JSONResponse:
    """The director adds, removes, clears or restates a prime's numbered subgoals; its head keeps its
    session and hears the new list on its next wake."""
    job_id = request.path_params["job_id"]
    try:
        body = await request.json()
        subgoals = job_subgoals(runtime.store, job_id)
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
            return JSONResponse({"ok": True, "subgoals": subgoals})
        else:
            raise ValueError("give subgoals, add, remove, clear or list")
        if not set_job_subgoals(runtime.store, job_id, subgoals, note="the director restated the subgoals"):
            raise ValueError(f"{job_id} is not a prime with a goal")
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


async def job_drawer(request: Request) -> JSONResponse:
    """Beside a conversation: what its job's agents work with, its goal and subgoals, and its live ledgers."""
    job_id = request.path_params["job_id"]
    if not runtime.store.job(job_id):
        return JSONResponse({"error": f"there is no job {job_id}"}, status_code=404)
    try:
        resources = job_resources(runtime.store, job_id, instance_root=_instance())
        goal, subgoals = job_goal(runtime.store, job_id), job_subgoals(runtime.store, job_id)
    except ValueError:
        resources, goal, subgoals = {}, None, []
    try:
        resources["usage"] = read_supervisor_usage(runtime.driver_path, job_id)
    except ValueError:
        resources["usage"] = None
    home = _ledger_home(job_id)
    ledgers = [_ledger(path) for path in sorted(home.glob("*.jsonl"))] if home and home.is_dir() else []
    loop = read_goal_loop(runtime.driver_path, job_id)
    found = (read_ledgers(runtime.driver_path, job_id) if runtime.driver_path else None) or {}
    focus = goal_loop_ledgers(
        tracked_rows(found), [resources.get("trusted_ref") or "trunk"], (loop or {}).get("focus_ledgers", [])
    )["active"]
    return JSONResponse(
        {
            "job": job_id,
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
    )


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


async def add_project(request: Request) -> JSONResponse:
    """Add a checkout on this host as a project agents can start in."""
    try:
        body = await request.json()
        project = runtime.store.add_project(path=str(body.get("path") or ""))
    except (TypeError, ValueError) as exc:
        return JSONResponse({"error": str(exc)}, status_code=409)
    return JSONResponse({"ok": True, "project": project})


async def jobs_view(_: Request) -> HTMLResponse:
    """Every job in one list, and the packaged workflows that could become one."""
    jobs = []
    for row in runtime.store.jobs():
        job = {**dict(row), "watched": watched(row["tracker"])}
        if job["dispatch_managed"] and job["state"] != "needs_owner":
            history = runtime.driver_history(job["id"], limit=1)
            campaign = history["campaign"] if history else None
            if campaign is None:
                job["state"] = "unavailable"
            elif not campaign["enabled"]:
                job["state"] = "paused"
            elif any(session["status"] == "running" for session in runtime.store.sessions(job["id"])):
                job["state"] = "running"
            else:
                job["state"] = "idle"
        jobs.append(job)
    offered = {chart: workflow for chart, workflow in source_charts().items() if not runtime.store.job(workflow.name)}
    return render("jobs.html", jobs=jobs, offered=offered)


async def create_job(request: Request) -> JSONResponse:
    """Make a packaged source workflow into a job. Its dispatcher starts driving it by itself."""
    try:
        body = await request.json()
        result = runtime.store.create_source_job(body["chart"], instance_root=_instance())
    except Exception as exc:
        return JSONResponse({"error": str(exc)[:500]}, status_code=409)
    return JSONResponse({"ok": True, **result})


def _standalone_url(job_id: str) -> str | None:
    conversation = runtime.store.conversation_for_job(job_id)
    return f"/conversations/{quote(conversation['id'], safe='')}" if conversation else None


async def job_view(request: Request) -> HTMLResponse:
    job_id = request.path_params["job_id"]
    job = runtime.store.job(job_id)
    if not job:
        return HTMLResponse("Job not found", status_code=404)
    focus_event = _focus_event(request)
    linked = runtime.store.resolve_session(job_id, request.query_params.get("session"), focus_event)
    if url := _standalone_url(job_id):
        params = _conversation_query(request, linked)
        return RedirectResponse(f"{url}?{urlencode(params)}" if params else url, status_code=303)
    sessions = [dict(row) for row in runtime.store.sessions_with_activity(job_id)]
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
        job=job,
        sessions=sessions,
        pipeline=telemetry["summary"] if telemetry and telemetry["tasks"] else None,
        self_graph=_self_graph(job_id),
        storm_live=sum(1 for session in runtime.store.sessions(job_id) if session["status"] in ("running", "unknown")),
        nav=navigation(runtime.store, job_id=job_id, session_id=linked),
        flow=flow,
        working=working,
        mirrors=mirrors,
        goal_loop=loop,
        subgoals=subgoals,
        active_ledgers=split["active"],
        dormant_ledgers=split["dormant"],
        completed_ledgers=split["completed"],
        linked_session=linked,
        ledgers=ledgers,
        task_queue=queue,
        consultation=runtime.store.consultation(job_id),
    )


async def usage_json(request: Request) -> JSONResponse:
    """Model usage since a time (24 hours by default): each job's calls by model with their tokens
    and credits, and the provider's latest quota reading."""
    since = request.query_params.get("since") or (datetime.now(timezone.utc) - timedelta(hours=24)).isoformat()
    credits = runtime.store.usage_credits(since)
    return JSONResponse(
        {
            "since": since,
            "credits": credits,
            "credits_total": sum(row["credits"] or 0 for row in credits),
            "backpressure": runtime.store.backpressure(since),
            "quota": runtime.store.latest_quota(),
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
    return render("effectiveness.html", job=job, report=report, window=window)


async def effectiveness_json(request: Request) -> JSONResponse:
    try:
        result = _effectiveness_report(request)
    except ValueError as exc:
        return JSONResponse({"error": str(exc)}, status_code=400)
    if result is None:
        return JSONResponse({"error": "job not found"}, status_code=404)
    _job, report, _window = result
    return JSONResponse(report)


def _workflow_metrics(workflow: OrchestrationWorkflow, job_id: str) -> dict[str, Any]:
    status = read_watch_status(runtime.driver_path, job_id) if runtime.driver_path else None
    running = sum(case["state"] == "running" for case in status["cases"] + status["repairs"]) if status else 0
    return {
        "slots": sum(entry["settings"].slots for entry in workflow.sources.values()),
        "occupied": running,
        "running": running,
        "unknown": 0,
    }


async def job_settings_view(request: Request) -> HTMLResponse:
    job_id = request.path_params["job_id"]
    if url := _standalone_url(job_id):
        return RedirectResponse(url, status_code=303)
    job = runtime.store.job(job_id)
    if not job:
        return HTMLResponse("Job not found", status_code=404)
    consultation = runtime.store.consultation(job_id)
    drawn = _self_graph(job_id)
    graph_bundle = None
    row = runtime.store.storm_configuration(job_id)
    if row and drawn:
        config = job_settings(runtime.store, job_id, instance_root=_instance())
        objective = config.goal or job["title"]
        sources = {row["source_name"]: {"kind": config.kind, "settings": config}}
        workflow_svg = drawn["svg"]
    else:
        graph_bundle = runtime.store.current_graph_bundle(job_id)
        workflow = OrchestrationWorkflow()
        workflow.load(source=graph_bundle["source"], personas=graph_bundle["personas"])
        for entry in workflow.sources.values():
            entry["settings"] = applied_job_settings(_instance(), replace(entry["settings"], id=job_id))
        objective, sources = workflow.objective, workflow.sources
        workflow_svg = drawn["svg"] if drawn else workflow.render_svg(_workflow_metrics(workflow, job_id))
    return render(
        "job_settings.html",
        job=job,
        graph_bundle=graph_bundle,
        objective=objective,
        sources=sources,
        self_graph=drawn,
        consultation=consultation,
        workflow_svg=workflow_svg,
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


def _persona_bundle_text(bundle: dict[str, Any]) -> str:
    return (
        json.dumps(bundle["config"], indent=2, sort_keys=True)
        + "\n\n--- Jinja2 template ---\n"
        + bundle["template_source"]
    )


def _applied_actor(job_id: str, role: str) -> dict[str, Any] | None:
    instance = _instance()
    binding = job_binding(instance, job_id, (role,), **_invocation(job_id)) if instance else None
    return binding["roles"].get(role) if binding else None


async def persona_bundle_view(request: Request) -> HTMLResponse:
    job_id, role = request.path_params["job_id"], request.path_params["role"]
    job = runtime.store.job(job_id)
    if job and _applied_actor(job_id, role):
        return RedirectResponse(f"/jobs/{quote(job_id, safe='')}/workflow", status_code=303)
    graph = runtime.store.graph_bundle(job_id) if job else None
    if not job or not graph or role not in graph["persona_refs"]:
        return HTMLResponse("Persona not found", status_code=404)
    try:
        before = int(request.query_params["before"]) if "before" in request.query_params else None
        history = runtime.store.persona_bundle_history(job_id, role, before=before)
    except ValueError:
        return HTMLResponse("Invalid history cursor", status_code=400)
    graph = runtime.store.current_graph_bundle(job_id)
    revisions = [
        {
            **item,
            "diff": _revision_diff(
                _persona_bundle_text(runtime.store.persona_bundle(job_id, role, item["revision"] - 1))
                if item["revision"] > 1
                else "",
                _persona_bundle_text(item),
                item["revision"] - 1,
                item["revision"],
            ),
        }
        for item in history
    ]
    current = runtime.store.persona_bundle(job_id, role)
    return render(
        "persona_bundle.html",
        job=job,
        role=role,
        current=current,
        selected_revision=graph["persona_refs"][role],
        revisions=revisions,
        older_before=history[-1]["revision"] if history and history[-1]["revision"] > 1 else None,
        before=before,
        config_json=json.dumps(current["config"], indent=2, sort_keys=True),
    )


def _invocation(job_id: str) -> dict[str, Any]:
    """What a storm brings to the template it is invoked from: its title, and the minions it has attached."""
    job = runtime.store.job(job_id) or {}
    try:
        minions = tuple(job_resources(runtime.store, job_id).get("minions") or ()) or None
    except ValueError:
        minions = None
    return {
        "title": job.get("title"),
        "minions": minions,
        "template": job_template(runtime.store, job_id),
        "invoke": job.get("tracker", "").startswith("goal:"),
        "repository": (job["project_forge"], job["project"]) if job.get("project_forge") else None,
    }


def _self_graph(job_id: str) -> dict[str, Any] | None:
    """The job as the instance's applied bundle draws it, if one declares it."""
    from firestorm.bundles.mirror import self_graph  # noqa: PLC0415 -- bundles are optional to the console

    return self_graph(runtime.driver_path.parent, job_id, **_invocation(job_id)) if runtime.driver_path else None


async def workflow_view(request: Request) -> HTMLResponse:
    job_id = request.path_params["job_id"]
    if url := _standalone_url(job_id):
        return RedirectResponse(url, status_code=303)
    job = runtime.store.job(job_id)
    if not job:
        return HTMLResponse("Job not found", status_code=404)
    drawn = _self_graph(job_id)
    workflow_svg = None
    if drawn is None:
        current = runtime.store.current_graph_bundle(job_id)
        workflow = OrchestrationWorkflow()
        workflow.load(source=current["source"], personas=current["personas"])
        workflow_svg = workflow.render_svg(_workflow_metrics(workflow, job_id))
    return render("workflow.html", job=job, self_graph=drawn, workflow_svg=workflow_svg)


def _instance_status() -> dict[str, Any]:
    current = runtime.store.instance_bundle()
    try:
        policy = load_policy(current["source"])
        summary = {
            "slots": policy.slots,
            "compute": policy.compute,
            "costs": policy.costs,
            "priority": list(policy.order),
            "admit_hook": policy._module is not None,
        }
    except ValueError as exc:  # Saved revisions load; this only guards an older database.
        summary = {"error": str(exc)}
    queue = read_queue(runtime.driver_path) if runtime.driver_path else None
    return {"revision": current["revision"], "note": current["note"], "policy": summary, "queue": queue}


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


async def save_persona_bundle(request: Request) -> JSONResponse:
    job_id, role = request.path_params["job_id"], request.path_params["role"]
    if _applied_actor(job_id, role):
        return JSONResponse({"error": "Revise this actor in the applied Stormfile bundle."}, status_code=409)
    try:
        body = await request.json()
        result = runtime.store.add_persona_bundle(
            job_id,
            role,
            expected_revision=body["expected_revision"],
            config=body["config"],
            template_source=body["template_source"],
            note=body["note"],
            select_in_graph=body.get("select_in_graph", True),
        )
    except Exception as exc:
        return JSONResponse({"error": str(exc)[:500]}, status_code=409)
    return JSONResponse({"ok": True, **result})


async def activation_view(request: Request) -> HTMLResponse:
    job_id, activation_id = request.path_params["job_id"], request.path_params["activation_id"]
    job = runtime.store.job(job_id)
    session = runtime.store.session(activation_id) if job else None
    if not job or not session or session["job_id"] != job_id:
        return HTMLResponse("Activation not found", status_code=404)
    packet = read_packet(runtime.driver_path, activation_id) if runtime.driver_path else None
    try:
        result = runtime.store.activation_result(activation_id, session["persona"])
    except ValueError:
        result = None
    return render(
        "activation.html",
        job=job,
        session=session,
        packet=packet,
        result=result,
        activity=runtime.store.activation_activity(activation_id),
        show_prompt=request.query_params.get("show_prompt") == "1",
    )


def _focus_event(request: Request) -> int | None:
    try:
        event = int(request.query_params.get("event", ""))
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
    role = "implementer" if conversation["mode"] == "implementer" else "supervisor"
    primary = [s for s in sessions if s["persona"] == role]
    return max(
        primary or sessions,
        key=lambda s: (s["status"] in ("running", "unknown"), s["started_at"], s["id"]),
        default=None,
    )


async def conversation_view(request: Request) -> HTMLResponse:
    conversation = runtime.store.conversation(request.path_params["conversation_id"])
    if not conversation:
        return HTMLResponse("Conversation not found", status_code=404)
    owner = conversation["job_id"]
    params = _conversation_query(
        request, runtime.store.resolve_session(owner, request.query_params.get("session"), _focus_event(request))
    )
    if not params.get("session") and params.get("question"):
        question = runtime.store.consultation_by_id(params["question"])
        if question and question["job_id"] == owner:
            params["session"] = question["session_id"]
    focus = params.pop("session", None)
    sessions = runtime.store.sessions(owner)
    focused_session = next((s for s in sessions if s["id"] == focus), None)
    session = focused_session or _conversation_session(conversation, sessions)
    transcript_url = (
        f"/sessions/{quote(session['id'], safe='')}?{urlencode({'embed': '1', **params})}" if session else None
    )
    nav = navigation(runtime.store, conversation_id=conversation["id"])
    project = next(section for section in nav["projects"] if section["name"] == conversation["project"])
    storm_id = conversation["storm_id"]
    return render(
        "conversation.html",
        nav=nav,
        conversation=conversation,
        role=CONVERSATION_NAMES[conversation["mode"]],
        session=session,
        history=sorted(
            (s for s in sessions if not session or s["id"] != session["id"]),
            key=lambda s: (s["started_at"], s["id"]),
            reverse=True,
        ),
        transcript_url=transcript_url,
        focused_session=focus if focused_session else None,
        closed=conversation["state"] in CONVERSATION_END_STATES,
        storms=[
            flow
            for flow in project["flows"]
            if flow["forge"] in (None, conversation["forge"])
            and (flow["state"] != "archived" or flow["id"] == storm_id)
        ],
    )


async def session_view(request: Request) -> HTMLResponse:
    session_id = request.path_params["session_id"]
    session = runtime.store.session(session_id)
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
    # A linked message is a point read: the page ends at it, and the live feed brings what came after.
    requested_question = request.query_params.get("question")
    focused = runtime.store.consultation_by_id(requested_question) if requested_question else None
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
        if focused and focused["session_id"] == session_id
        else None
    )
    # A question is a message like any other: its link opens the log where it was asked.
    if focused and focus_event is None:
        focus_event = runtime.store.consultation_event_seq(session_id, focused["id"], focused["revision"])
    history = runtime.store.console_events_page(session_id, before=focus_event + 1 if focus_event else None)
    if focus_event and not any(item["seq"] == focus_event for item in history["items"]):
        focus_event, history = None, runtime.store.console_events_page(session_id)
    unstarted_prompt = session["status"] == "unknown" and runtime.store.has_initial_prompt_incident(session_id)
    pending_question = runtime.store.consultation_for_session(session_id)
    question_state = pending_question["state"] if pending_question else None
    pending_question = (
        {
            **dict(pending_question),
            "options": json.loads(pending_question["options"]),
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
    work_label = activity["label"] if paused or activity["phase"].startswith("waiting_") else session["status"]
    tool_cancel_available = False
    tool_timeouts = {}
    chat_model = runtime.store.latest_chat_model(session_id)
    if session["status"] == "running" and (runner := runtime.runner_client(session_id)):
        try:
            snapshot = await runner.snapshot()
            tool_cancel_available = "cancel_tool_call" in snapshot.get("capabilities", [])
            tool_timeouts = snapshot.get("tool_timeouts", {})
            chat_model = snapshot.get("chat_model") or chat_model
        except (OSError, ConnectionError, RuntimeError):
            pass
    return render(
        "session.html",
        session=session,
        job=job,
        permalink=runtime.store.session_url(
            job["id"],
            session_id if runtime.store.conversation_for_job(job["id"]) else session["agent_name"] or session_id,
        ),
        events=history["items"],
        has_earlier=history["has_earlier"],
        tool_activity=runtime.store.tool_activity_snapshot(session_id),
        tool_cancel_available=tool_cancel_available,
        tool_timeouts=tool_timeouts,
        chat_model=chat_model,
        activity=activity,
        work_label=work_label,
        live=session["status"] == "running",
        embed=request.query_params.get("embed") == "1",
        focus_question=bool(focused),
        focus_event=focus_event,
        focused_consultation=focused,
        unstarted_prompt=unstarted_prompt,
        consultation=pending_question,
    )


async def session_events(request: Request) -> JSONResponse:
    session_id = request.path_params["session_id"]
    if not runtime.store.session(session_id):
        return JSONResponse({"error": "session not found"}, status_code=404)
    raw_before = request.query_params.get("before")
    try:
        before = int(raw_before) if raw_before is not None else None
        if before is not None and before < 1:
            raise ValueError
    except ValueError:
        return JSONResponse({"error": "before must be a positive event sequence"}, status_code=400)
    return JSONResponse(runtime.store.console_events_page(session_id, before=before))


async def session_context_usage(request: Request) -> JSONResponse:
    session_id = request.path_params["session_id"]
    session = runtime.store.session(session_id)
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
    item = runtime.store.console_event_detail(request.path_params["session_id"], request.path_params["seq"])
    return JSONResponse(item) if item else JSONResponse({"error": "event not found"}, status_code=404)


async def consultation_view(request: Request) -> HTMLResponse:
    consultation = runtime.store.consultation_by_id(request.path_params["consultation_id"])
    if not consultation:
        return HTMLResponse("Consultation not found", status_code=404)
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
    request: Request, activation_id: Any, roles: set[str]
) -> tuple[sqlite3.Row | None, JSONResponse | None]:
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
    session = runtime.store.session(activation_id)
    if not session or session["status"] != "running" or session["persona"] not in roles:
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
    # A supervisor's head asks the director the same way, for a decision or at a stop condition.
    session, error = _agent_session(request, activation_id, set(ALL_ROLES))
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
        result = await runtime.reply(
            consultation["job_id"],
            str(body.get("message", "")),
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


async def notification_read(request: Request) -> JSONResponse:
    runtime.mark_notification_read(request.path_params["notification_id"])
    return JSONResponse({"ok": True})


async def send_message(request: Request) -> JSONResponse:
    raw = await request.body()
    if len(raw) > 24 * 1024 * 1024:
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
    return JSONResponse(result, status_code=409 if result.get("status") == "rejected" else 200)


async def cancel_tool_call(request: Request) -> JSONResponse:
    session_id = request.path_params["session_id"]
    session = runtime.store.session(session_id)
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
    return FileResponse(
        row["path"],
        media_type=row["mime_type"],
        headers={"X-Content-Type-Options": "nosniff", "Cache-Control": "private, max-age=3600"},
    )


#: A feed with nothing to say still speaks this often, so a browser that hears nothing at all knows the
#: connection is dead (a sleeping laptop, a changed network) rather than quiet, and reconnects.
HEARTBEAT_SECONDS = 15.0


async def _serve_feed(ws: WebSocket, poll: Callable[[], tuple[list[dict[str, Any]], bool]]) -> None:
    """Send what `poll` finds, about twice a second, until the client goes. `poll` returns the frames to
    send and whether more are waiting at once. A heartbeat goes out when nothing else has for
    HEARTBEAT_SECONDS. However the connection ends, the feed ends with it, quietly."""
    spoke = time.monotonic()
    try:
        while True:
            frames, more = poll()
            for frame in frames:
                await ws.send_json(frame)
            if frames:
                spoke = time.monotonic()
            elif time.monotonic() - spoke >= HEARTBEAT_SECONDS:
                await ws.send_json({"type": "heartbeat"})
                spoke = time.monotonic()
            if more:
                continue
            try:
                await asyncio.wait_for(ws.receive_text(), timeout=0.5)
            except asyncio.TimeoutError:
                pass
    except (WebSocketDisconnect, OSError):
        pass


async def websocket(ws: WebSocket) -> None:
    session_id = ws.path_params["session_id"]
    session = runtime.store.session(session_id)
    if not session or session["status"] not in {"running", "unknown"}:
        await ws.close(code=4404)
        return
    query = parse_qs(ws.scope["query_string"].decode())
    try:
        after = int(query.get("after", ["0"])[0])
        if after < 0:
            raise ValueError
    except ValueError:
        await ws.close(code=4400)
        return
    await ws.accept()

    def poll() -> tuple[list[dict[str, Any]], bool]:
        nonlocal after
        batch = runtime.store.console_events_after(session_id, after)
        if batch:
            after = batch[-1]["seq"]
        return batch, len(batch) == 80

    await _serve_feed(ws, poll)


async def job_sessions_websocket(ws: WebSocket) -> None:
    """Stream persisted session status/activity across dispatcher and web processes."""
    job_id = ws.path_params["job_id"]
    job = runtime.store.job(job_id)
    if not job:
        await ws.close(code=4404)
        return
    conversation = runtime.store.conversation_for_job(job_id)
    await ws.accept()
    previous = None

    def poll() -> tuple[list[dict[str, Any]], bool]:
        nonlocal previous
        job_state = (runtime.store.job(job_id) or {}).get("state")
        rows = runtime.store.sessions_with_activity(job_id)
        for row in rows:
            if row["status"] == "running" and runtime.session_paused(row["id"], job_state=job_state):
                row["activity"] = {**row["activity"], "phase": "paused", "label": "Paused", "since": None}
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
                    "tasking",
                    "task_ref",
                    "status",
                    "started_epoch",
                    "ended_epoch",
                    "last_update_epoch",
                    "last_event_seq",
                    "activity",
                    "attention_count",
                    "attention_question_id",
                    "question_wait_state",
                )
            }
            for row in rows
        ]
        fingerprint = [
            (
                row["id"],
                row["agent_name"],
                row["status"],
                row["ended_epoch"],
                row["last_event_seq"],
                row["attention_count"],
                row["attention_question_id"],
                row["question_wait_state"],
                row["activity"]["phase"],
            )
            for row in rows
        ]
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
                "task_queue": queue,
                "goal_loop": loop,
            }
        ], False

    await _serve_feed(ws, poll)


async def notifications_websocket(ws: WebSocket) -> None:
    """Push the durable owner inbox to every open console page."""
    await ws.accept()
    previous = None

    def poll() -> tuple[list[dict[str, Any]], bool]:
        nonlocal previous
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
            for row in runtime.store.needs_attention()
        ]
        fingerprint = [(item["id"], item["revision"], item["state"]) for item in items]
        if fingerprint == previous:
            return [], False
        previous = fingerprint
        return [{"type": "notifications", "items": items}], False

    await _serve_feed(ws, poll)


@asynccontextmanager
async def lifespan(_: Starlette):
    global runtime
    runtime = Runtime()
    runtime.expire_owner_questions()
    runtime.settle_owner_waits()
    await runtime.start_runner_tails()
    expiration = asyncio.create_task(runtime.sweep_owner_questions())
    try:
        async with lookout.running():
            yield
    finally:
        expiration.cancel()
        await asyncio.gather(expiration, return_exceptions=True)
        await runtime.stop_runner_tails()
        runtime.store.db.close()


# Firestorm over MCP, for other agents (firestorm.lookout). An ASGI endpoint, so it
# takes every method the transport uses.
lookout = Lookout(lambda: runtime)

app = Starlette(
    routes=[
        Route("/", index),
        Route("/jobs", jobs_view),
        Route("/api/projects", add_project, methods=["POST"]),
        Route("/mcp", lookout),
        Route("/jobs/{job_id}", job_view),
        Route("/api/usage", usage_json),
        Route("/api/watches/{watch_id}/ledgers/burndown", watch_ledger_burndown),
        Route("/api/watches/{watch_id}/ledgers", watch_ledger_rows),
        Route("/jobs/{job_id}/settings", job_settings_view),
        Route("/jobs/{job_id}/effectiveness", effectiveness_view),
        Route("/jobs/{job_id}/workflow", workflow_view),
        Route("/jobs/{job_id}/personas/{role}/bundle", persona_bundle_view),
        Route("/jobs/{job_id}/activations/{activation_id}", activation_view),
        Route("/conversations/{conversation_id}", conversation_view),
        Route("/sessions/{session_id}", session_view),
        Route("/api/sessions/{session_id}/context-usage", session_context_usage),
        Route("/api/sessions/{session_id}/events", session_events),
        Route("/api/sessions/{session_id}/events/{seq:int}", session_event_detail),
        Route("/consultations/{consultation_id}", consultation_view),
        Route("/api/consultations/{consultation_id}", consultation_status),
        Route("/api/jobs/{job_id}/effectiveness", effectiveness_json),
        Route("/api/jobs/{job_id}/lifecycle", storm_lifecycle, methods=["POST"]),
        Route("/api/jobs/{job_id}/mirror", job_mirror),
        Route("/api/jobs/{job_id}/efficacy", job_efficacy),
        Route("/api/jobs/{job_id}/telemetry", job_telemetry),
        Route("/api/bundles", bundles_json),
        Route("/api/minions/catalog", minion_catalog_json),
        Route("/api/jobs/{job_id}/minions", attach_job_minion, methods=["POST"]),
        Route("/api/jobs/{job_id}/goal", restate_job_goal, methods=["POST"]),
        Route("/api/jobs/{job_id}/drawer", job_drawer),
        Route("/api/jobs/{job_id}/ledgers/{ledger}/items", slip_ledger_item, methods=["POST"]),
        Route("/api/jobs/{job_id}/subgoals", restate_job_subgoals, methods=["POST"]),
        Route("/api/bundles/actor", revise_bundle_actor, methods=["POST"]),
        Route("/api/bundles/capacity", revise_bundle_capacity, methods=["POST"]),
        Route("/api/bundles/{bundle_id}", bundle_json),
        Route("/api/jobs", create_job, methods=["POST"]),
        Route("/instance", instance_view),
        Route("/api/instance", instance_json),
        Route("/api/instance/bundles", save_instance_bundle, methods=["POST"]),
        Route("/api/jobs/{job_id}/personas/{role}/bundles", save_persona_bundle, methods=["POST"]),
        Route("/api/question", ask, methods=["POST"]),
        Route("/api/agent/consult", agent_consult, methods=["POST"]),
        Route("/api/reply", answer, methods=["POST"]),
        Route("/api/consultations/{consultation_id}/reply", consultation_reply, methods=["POST"]),
        Route("/api/consultations/{consultation_id}/ignore", consultation_ignore, methods=["POST"]),
        Route("/api/notifications/{notification_id}/read", notification_read, methods=["POST"]),
        Route("/api/sessions/{session_id}/messages", send_message, methods=["POST"]),
        Route("/api/sessions/{session_id}/tools/cancel", cancel_tool_call, methods=["POST"]),
        Route("/api/artifacts/{artifact_id}", artifact),
        WebSocketRoute("/ws/sessions/{session_id}", websocket),
        WebSocketRoute("/ws/jobs/{job_id}/sessions", job_sessions_websocket),
        WebSocketRoute("/ws/notifications", notifications_websocket),
        Mount("/static", livery_statics, name="static"),
        *watch_routes(lambda: runtime, _agent_session, render),
        Mount("/app", StaticFiles(directory=Path(__file__).parent / "static", follow_symlink=True), name="app-static"),
    ],
    lifespan=lifespan,
)


def main() -> None:
    uvicorn.run(
        "firestorm.app:app",
        host=os.environ.get("FIRESTORM_HOST", "127.0.0.1"),
        port=int(os.environ.get("PORT", "8765")),
    )


if __name__ == "__main__":
    main()
