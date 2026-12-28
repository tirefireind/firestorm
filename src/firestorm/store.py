"""SQLite state shared by the web console and dispatch registration."""

from __future__ import annotations

import hashlib
import json
import logging
import math
import re
import sqlite3
import uuid
from collections.abc import Callable, Sequence
from dataclasses import asdict
from datetime import UTC, datetime, timedelta, timezone
from pathlib import Path
from typing import Any
from urllib.parse import quote, urlencode

from firestorm._queries import SCHEMA as CONSOLE_SCHEMA
from firestorm._queries import JobSessionsRow, Queries, SessionRow, Tank, TankMembersRow
from firestorm._usage_queries import Queries as UsageQueries
from firestorm._watch_web_queries import SCHEMA as WATCH_WEB_SCHEMA
from firestorm._watch_web_queries import Queries as WatchWebQueries

from firestorm.activity import ACTIVITY_EVENTS, activity_for_event, display_activity, sidebar_activity
from firestorm.bundles import params
from firestorm.bundles.personas import (
    ActorRefs,
    ActorRevision,
    GraphRevision,
    SavedGraphBundle,
    validate_actor_profile,
)
from firestorm.bundles.repair import RepairPolicy, delivery_intent, pickup_intent
from firestorm.bundles.repair import step as repair_step
from firestorm.bundles.review_report import FRAGMENT_REPORT_VERSION, validate_report
from firestorm.chat_models import validate_chat_model
from firestorm.connections import read_only, writable
from firestorm.consultation import advance_consultation
from firestorm.directions import DirectionStore
from firestorm.envelopes import PlanEnvelopes, activation_dispatch, input_cause, job_cause, pull_cause, timestamp
from firestorm.instance import load_policy, packaged_policy
from firestorm.labels import BINARY_FINDING_LABELS, encode_metadata, label_field, label_filters, label_record
from firestorm.landing_groups import LandingGroups
from firestorm.names import daemon_for
from firestorm.pi_session_import import PiSessionImport
from firestorm.plugins.agent import (
    DELEGATED_ANSWER_NAMESPACE,
    INTERACTIVE_SESSION_POLICY,
    admitted_session_classes,
    conversation_policy,
    delegated_answer_attribution,
    delegated_answer_job,
    goal_session_routing,
    interactive_head_session_class,
    session_allows,
)
from firestorm.plugins.forgejo import PullRequest
from firestorm.plugins.saved import session_result_kind
from firestorm.pr_events import location, revision
from firestorm.pr_events import reason as event_reason
from firestorm.projects import describe
from firestorm.runtime.journal import (
    CLEAR_FIRST_OUTPUT_EVENTS,
    durable_runner_event,
    is_assistant_delta,
    retired_command_outcomes,
)
from firestorm.runtime.paths import valid_pi_session_id
from firestorm.schema import (
    prepare,
    prepare_goal_session_routing,
    prepare_saved_revisions,
    prepare_session_classes,
    upgrade_repair_dispatch,
)
from firestorm.storms import ARCHIVED, DETACH_CONVERSATION_TRIGGER, DONE, PAUSED, STOPPED
from firestorm.titles import compaction_title, normalize_job_title
from firestorm.topics import TopicStore
from firestorm.transcript import TranscriptStore
from firestorm.watch.config import DIRECTOR_MCP_OWNER, SUPERVISE, TRACKER_BY_KIND, WatchConfig, validate_source
from firestorm.watch.review_refinement import Refinement, blocking_coverage
from firestorm.watch.review_subjects import review_subjects
from firestorm.workflow import SavedGraph


def conversation_url(job_id: str, session_id: str, question_id: str | None = None, event: int | None = None) -> str:
    """Where a session's conversation opens: in its job's two-pane view, agents on the left and
    the conversation, with the question or the linked message in focus, on the right."""
    query = {
        "session": session_id,
        **({"question": question_id} if question_id else {}),
        **({"event": str(event)} if event else {}),
    }
    return f"/jobs/{quote(job_id, safe='')}?{urlencode(query)}"


CONVERSATION_TRACKER = "conversation"
# Persisted launch key for director control. Normally under options, also read at the launch boundary.
_CONVERSATION_CONTROL_OPTION = "apex"
PR_REPAIR_MESSAGE_PREFIX = "review-repair:"
AGENT_WAKE_MESSAGE_PREFIX = "agent-wake:"
PARENT_NOTICE_WAKE_PREFIX = "parent-notice:"
TERMINATED_JOBS = {DONE, STOPPED, "cancelled"}
CONSULTATION_WAITING_STATES = {"awaiting_lead", "awaiting_orchestrator", "awaiting_owner", "discussing"}
log = logging.getLogger(__name__)
CONFLICT_REBASE_PREFIX = "conflict-rebase:"
MAILBOX_SCOPE_PREFIX = "mailbox:"
MAILBOX_CONSULTATION_PREFIX = "mailbox-incident-"

HISTORY_CHUNK_SIZE = 1_000
HISTORY_MAX_CHUNK_SIZE = 5_000
HISTORY_SCAN_CAP = 20_000
HISTORY_MIN_DISPLAYABLE = 25


# A message's progress to Pi is a passing note by the composer, not a row in the log; failures stay rows.
DELIVERY_PROGRESS = frozenset({"queued", "sending", "saved", "accepted", "observed"})


def _shows_thought(part: dict[str, Any]) -> bool:
    """A thinking block with narration: not blank, and not redacted (Pi gives those a placeholder in its place)."""
    text = part.get("thinking")
    return part.get("type") == "thinking" and not part.get("redacted") and isinstance(text, str) and bool(text.strip())


def _history_event_is_displayable(event: dict[str, Any]) -> bool:
    """Match the no-entry cases in session.html's appendEvent for historical events."""
    kind = event["type"]
    if kind == "delivery" and event.get("status") in DELIVERY_PROGRESS:
        return False
    message = event.get("message")
    payload = message if isinstance(message, dict) else {}
    role = event.get("role") or payload.get("role")
    if kind in {"message_update", "tool_execution_update", "firestorm_notice_echo", "pi_queue"} or (
        role == "custom" and payload.get("customType") == "firestorm_notice"
    ):
        return False
    if role != "assistant":
        return True
    if kind == "message_start":
        return False
    if kind != "message_end" or payload.get("stopReason") == "error":
        return True
    content = message if isinstance(message, str) else payload.get("content")
    if isinstance(content, str):
        return bool(content)
    return isinstance(content, list) and any(
        isinstance(part, dict)
        and (
            part.get("type") in {"image", "toolCall"}
            or (part.get("type") == "text" and part.get("text"))
            or _shows_thought(part)
        )
        for part in content
    )


CONSOLE_EVENT_BYTES = 65536
_CONSOLE_PARTS = frozenset({"thinking", "text", "image", "toolCall"})


def _text_or_none(value: Any) -> str | None:
    return value if isinstance(value, str) and value else None


def _console_size(payload: dict[str, Any]) -> int:
    """The bytes the console is sent: UTF-8 JSON, not ASCII escapes, which triple the size of CJK text."""
    return len(json.dumps(payload, ensure_ascii=False).encode())


def console_message_event(payload: dict[str, Any]) -> dict[str, Any] | None:
    """A ``message_end`` as the console shows it, from SQLite or a native Pi transcript; None if it cannot fit.

    The thinking keeps its narration but not the provider's signature (OpenAI's encrypted reasoning, Anthropic's
    verification blob): often many kilobytes, it is only for sending the turn back to the model, and the console never
    reads it. A message still too large to send keeps only the parts the console draws, and then thinking long enough
    to bury the reply gives way to it: the reply and the calls are what the turn did. The full event keeps everything.
    """
    message = payload.get("message")
    content = message.get("content") if isinstance(message, dict) else None
    if not isinstance(content, list):
        return payload if _console_size(payload) <= CONSOLE_EVENT_BYTES else None
    parts = [
        {key: value for key, value in part.items() if key != "thinkingSignature"} if isinstance(part, dict) else part
        for part in content
    ]
    for keep in (
        lambda part: True,
        lambda part: isinstance(part, dict) and part.get("type") in _CONSOLE_PARTS,
        lambda part: isinstance(part, dict) and part.get("type") in _CONSOLE_PARTS - {"thinking"},
    ):
        shown = {**payload, "message": {**message, "content": [part for part in parts if keep(part)]}}
        if _console_size(shown) <= CONSOLE_EVENT_BYTES:
            return shown
    return None


TANK_TRACKER = "tank"
TANK_MESSAGE_CHARS = 8_000
_TANK_MEMBER_PROMPT_FIELD = "persona"
_TANK_NAME = re.compile(r"[a-zA-Z][a-zA-Z0-9_-]{0,23}")
_TANK_MENTION = re.compile(r"(?<![\w@-])@([a-zA-Z][a-zA-Z0-9_-]{0,23})(?![\w-])")


class TankBusy(ValueError):
    """The director action conflicts with the room's current floor."""


def _tank_text(value: Any, label: str, limit: int, *, multiline: bool = False) -> str:
    if (
        not isinstance(value, str)
        or not 1 <= len(value.strip()) <= limit
        or "\0" in value
        or any(0xD800 <= ord(char) <= 0xDFFF for char in value)
        or (not multiline and len(value.strip().splitlines()) != 1)
    ):
        raise ValueError(f"{label} must be {'text' if multiline else 'one line'} (1–{limit} characters)")
    return value.strip()


def _tank_member_payload(row: TankMembersRow) -> dict[str, Any]:
    return {_TANK_MEMBER_PROMPT_FIELD if key == "member_prompt" else key: value for key, value in asdict(row).items()}


def _tank_message(row: Any) -> dict[str, Any]:
    message = asdict(row)
    message["mentions"] = json.loads(message.pop("mentions_json"))
    return message


def watched(tracker: str) -> bool:
    """Whether a job's tracker says a workflow source drives it."""
    return tracker.partition(":")[0] in TRACKER_BY_KIND.values()


def dispatched(tracker: str) -> bool:
    return watched(tracker) or tracker.partition(":")[0] == CONVERSATION_TRACKER


def _session_record(row: Any) -> dict[str, Any]:
    session = asdict(row)
    # A stored daemon that just repeats the class is not an agent name.
    stored = session["daemon"] or ""
    session_class = session.pop("session_class")  # Keep the existing output field order at the Store boundary.
    name = (
        stored
        if stored and stored.lower() != str(session_class).lower()
        else daemon_for(session["agent_id"] or session["id"])
    )
    return {**session, "session_class": session_class, "display_name": name}


def legacy_session_fields(row: dict[str, Any]) -> dict[str, Any]:
    """Serialize the class under the existing HTML and WebSocket payload key."""
    return {"persona" if key == "session_class" else key: value for key, value in row.items()}


def _actor_revision(row: Any) -> ActorRevision:
    return ActorRevision(
        job_id=row.job_id,
        session_class=row.role,
        revision=row.revision,
        config=json.loads(row.config),
        template_source=row.template_source,
        note=row.note,
        created_at=row.created_at,
    )


class Store:
    def __init__(self, path: Path, *, seed_demo: bool = False, migrate: bool = True) -> None:
        del seed_demo
        path.parent.mkdir(parents=True, exist_ok=True)
        db = writable(path, database="web", check_same_thread=False)
        # The store is written for sqlite3's implicit transactions (`with self.db:` and commit).
        db.isolation_level = ""
        db.row_factory = sqlite3.Row
        self._bind(path, db)
        self.artifact_root.mkdir(parents=True, exist_ok=True, mode=0o700)
        try:
            if migrate:
                upgrade_repair_dispatch(self.q)
                # Existing tables need the column, backfill and trigger in one transaction.
                existing_sessions = prepare_session_classes(self.q, migrate=True)
                prepare_goal_session_routing(self.q, migrate=True)
                prepare(self.db, CONSOLE_SCHEMA, migrate=True, store="web")
                if not existing_sessions:
                    prepare_session_classes(self.q, migrate=True)
                self.uq.migrate()
                self.wq.migrate()
            else:
                prepare(self.db, CONSOLE_SCHEMA + "\n" + WATCH_WEB_SCHEMA, migrate=False, store="web")
            prepare_saved_revisions(self.q, migrate=migrate)
            if not migrate:
                prepare_session_classes(self.q, migrate=False)
                prepare_goal_session_routing(self.q, migrate=False)
        except Exception:
            self.db.close()
            raise
        if migrate:
            # Older delegated primes recorded their parent only in the workflow options.
            parents = self.wq.legacy_storm_parents().fetchall()
            if parents:
                with self.q.transaction(mode="IMMEDIATE") as tx:
                    for row in parents:
                        tx.set_job_parent(job_id=row.job_id, parent_job_id=row.parent_job_id)

    @classmethod
    def open_read_only(cls, path: Path) -> Store:
        """Open a thread-local reader without migrations or other filesystem writes."""
        store = cls.__new__(cls)
        store._bind(path, read_only(path.resolve(), database="web"))
        try:
            prepare_saved_revisions(store.q, migrate=False)
            prepare_session_classes(store.q, migrate=False)
            prepare_goal_session_routing(store.q, migrate=False)
        except Exception:
            store.db.close()
            raise
        return store

    def _bind(self, path: Path, db: sqlite3.Connection) -> None:
        self.path = self.state_path = path.resolve()
        self.db = db
        self.q = Queries(db)
        self.directions = DirectionStore(self.q)
        self.topics = TopicStore(self.q)
        self.uq = UsageQueries(db)
        self.envelopes = PlanEnvelopes(self.uq)
        self._live_activity: dict[str, tuple[int, dict[str, str]]] = {}
        self.wq = WatchWebQueries(db)
        self.landing_groups = LandingGroups(self.q)
        self.artifact_root = path.parent / "artifacts"

    def record_ingress_event(
        self, *, project: str, forge: str, source: str, manifest_id: str, payload: bytes,
        headers: dict[str, str] | None = None,
    ) -> int:
        """Commit an authenticated request before returning its durable event cursor."""
        with self.db:
            return self.q.record_ingress_event(
                project=project,
                forge=forge,
                source=source,
                manifest_id=manifest_id,
                received_at=datetime.now(UTC).isoformat(),
                payload=payload,
                headers_json=json.dumps(headers or {}),
            )
    def add_label(
        self,
        *,
        subject_kind: str,
        subject_ref: str,
        namespace: str,
        label: str,
        session_id: str | None = None,
        job_id: str | None = None,
        note: str = "",
        metadata: dict[str, Any] | None = None,
        labeled_by: str = "operator",
    ) -> dict[str, Any]:
        """Annotate a stable reference, optionally scoped to a local session and its job."""
        subject_kind = label_field("subject_kind", subject_kind)
        subject_ref = label_field("subject_ref", subject_ref)
        namespace = label_field("namespace", namespace)
        label = label_field("label", label)
        session_id = label_field("session_id", session_id) if session_id is not None else None
        job_id = label_field("job_id", job_id) if job_id is not None else None
        note = label_field("note", note, 4000, blank=True)
        labeled_by = label_field("labeled_by", labeled_by, 128)
        metadata = {} if metadata is None else metadata
        metadata_json = encode_metadata(metadata)
        if subject_kind == "session":
            if session_id is not None and session_id != subject_ref:
                raise ValueError("session subject_ref must match session_id")
            session_id = subject_ref
        with self.q.transaction(mode="IMMEDIATE") as tx:
            if subject_kind == "review_finding":
                command_id, separator, _ = subject_ref.rpartition("#finding-")
                if separator and (review := self.pr_review_by_command(command_id)):
                    if session_id is not None and session_id != review["activation_id"]:
                        raise ValueError("review finding does not belong to session_id")
                    session_id = review["activation_id"]
                    finding = next(
                        (s for s in review_subjects(review) if s["kind"] == subject_kind and s["ref"] == subject_ref),
                        None,
                    )
                    if finding is None:
                        raise ValueError("unknown blocking finding in local review")
                    metadata = {**metadata, "text": finding["text"]}
                    metadata_json = encode_metadata(metadata)
                text = metadata.get("text", "")
                if not isinstance(text, str):
                    raise ValueError("review finding metadata.text must be a string")
                if label in BINARY_FINDING_LABELS and not text.strip():
                    raise ValueError("binary review finding label requires nonblank metadata.text")
            if session_id is not None:
                session = tx.session(id=session_id)
                if session is None:
                    raise ValueError("unknown session_id")
                if job_id is not None and session.job_id != job_id:
                    raise ValueError("session does not belong to job_id")
                job_id = session.job_id
            elif job_id is not None and self.job(job_id) is None:
                raise ValueError("unknown job_id")
            row_id = tx.insert_label(
                session_id=session_id,
                job_id=job_id,
                subject_kind=subject_kind,
                subject_ref=subject_ref,
                namespace=namespace,
                label=label,
                note=note,
                metadata_json=metadata_json,
                labeled_by=labeled_by,
            )
            return label_record(tx.label_by_id(id=row_id))

    def list_labels(self, **filters: str | None) -> list[dict[str, Any]]:
        return [label_record(row) for row in self.q.list_labels(**label_filters(**filters))]

    def delete_label(self, label_id: int) -> bool:
        if type(label_id) is not int or not 1 <= label_id <= 2**63 - 1:
            raise ValueError("label ID must be a positive SQLite integer")
        with self.q.transaction(mode="IMMEDIATE") as tx:
            return bool(tx.delete_label(id=label_id))

    def tunable_overrides(self, target_id: str, *, now: datetime | None = None) -> dict[str, Any]:
        at = (now or datetime.now(UTC)).astimezone(UTC).isoformat()
        result = {}
        for row in self.q.active_tunable_overrides(target_id=target_id, at=at):
            override = asdict(row)
            name = override.pop("param_name")
            override["value"] = json.loads(override.pop("value_json"))
            result[name] = override
        return result

    def set_tunable_overrides(
        self,
        target_id: str,
        schemas: dict[str, Any],
        values: dict[str, Any],
        *,
        updated_by: str,
        reason: str,
        expires_at: str | None = None,
    ) -> None:
        """Validate the whole patch against the caller's active manifest before writing any row."""
        if not isinstance(values, dict) or not values:
            raise ValueError("values must be a nonempty object keyed by parameter name")
        now = datetime.now(UTC)
        if expires_at is not None:
            try:
                expiry = datetime.fromisoformat(expires_at)
                if expiry.tzinfo is None or expiry <= now:
                    raise ValueError
                expires_at = expiry.astimezone(UTC).isoformat()
            except (ValueError, TypeError, OverflowError) as exc:
                raise ValueError("expires_at must be a future ISO 8601 timestamp with a time zone") from exc
        if not isinstance(reason, str) or not reason.strip() or len(reason) > 1000:
            raise ValueError("reason must be 1 to 1000 characters")
        checked = {}
        for name, value in values.items():
            if name not in schemas:
                raise ValueError(f"undeclared parameter: {name}")
            try:
                checked[name] = json.dumps(params.validate(schemas[name], value), allow_nan=False)
            except ValueError as exc:
                raise ValueError(f"{name}: {exc}") from exc
        with self.q.transaction(mode="IMMEDIATE") as tx:
            for name, value_json in checked.items():
                tx.upsert_tunable_override(
                    target_id=target_id,
                    param_name=name,
                    value_json=value_json,
                    updated_by=updated_by,
                    reason=reason.strip(),
                    updated_at=now.isoformat(),
                    expires_at=expires_at,
                )

    def reset_tunable_override(self, target_id: str, param_name: str) -> None:
        with self.q.transaction(mode="IMMEDIATE") as tx:
            tx.delete_tunable_override(target_id=target_id, param_name=param_name)

    def register_bundle_job(self, job_id: str, title: str, tracker: str, *, project: str, forge: str) -> None:
        """Register an applied standing target without generating a legacy graph or persona."""
        with self.q.transaction(mode="IMMEDIATE") as tx:
            if self.job(job_id):
                return
            tx.upsert_job(id=job_id, title=title, tracker=tracker, dispatch_managed=1)
            tx.set_job_project(job_id=job_id, project=project, forge=forge.rstrip("/"))

    def set_job_state(self, job_id: str, state: str, *, summary: str = "") -> str | None:
        """Set the state and return the parent job ID if a terminal notice was queued."""
        with self.q.transaction(mode="IMMEDIATE") as tx:
            if state == DONE:
                return self.finish_job(tx, job_id, summary=summary)
            notified_parent = self._transition_job(tx, job_id, state, summary=summary)
            if state in {ARCHIVED, STOPPED, "cancelled", "failed"}:
                tx.cancel_job_agent_wakes(job_id=job_id)
                tx.reject_job_agent_wake_messages(job_id=job_id)
            return notified_parent

    def _transition_job(self, tx: Queries, job_id: str, state: str, *, summary: str) -> str | None:
        previous = tx.job(id=job_id)
        tx.set_job_state(job_id=job_id, state=state)
        if state in TERMINATED_JOBS:
            # Fence pending or in-flight replies before a late receipt can open a discussion.
            for row in tx.unsettled_job_discussions(job_id=job_id).fetchall():
                self._retire_consultation_delivery(asdict(row), "The asking job ended.")
        if state in TERMINATED_JOBS | {"failed", ARCHIVED}:
            tx.discard_parent_notices(job_id=job_id)
            tx.cancel_parent_wakes(job_id=job_id)
            tx.reject_parent_wake_messages(job_id=job_id)
        if state in TERMINATED_JOBS | {"failed"} and previous and previous.state not in TERMINATED_JOBS | {"failed", ARCHIVED}:
            outcome = "cancelled" if state == STOPPED else state
            return self._notify_parent(
                tx, job_id, f"terminal:{uuid.uuid4()}",
                f"{previous.title} ({job_id}) is {outcome}." + (f" {summary}" if summary else ""),
            )
        return None

    def finish_job(self, tx: Queries, job_id: str, *, summary: str = "") -> str | None:
        """Mark the job done and clear unread signals; return the terminal notice recipient, if any."""
        notified_parent = self._transition_job(tx, job_id, DONE, summary=summary)
        tx.retire_job_agent_notifications(job_id=job_id)
        tx.retire_job_owner_incidents(job_id=job_id)
        return notified_parent

    def activation_result(self, activation_id: str, session_class: str | None) -> dict[str, Any] | None:
        kind = session_result_kind(session_class)
        if kind == "review":
            review = self.pr_review_for_activation(activation_id)
            return (
                {
                    "state": review["verdict"],
                    "summary": review["summary"],
                    "detail": {"pr": review["pr"], "head_sha": review["head_sha"]},
                }
                if review
                else None
            )
        if kind == "repair":
            repair = self.repair_for_activation(activation_id)
            return (
                {
                    "state": repair["outcome"],
                    "summary": repair["summary"],
                    "detail": {"span": repair["span"], "pr": repair["pr"]},
                }
                if repair
                else None
            )
        raise ValueError("unknown persona role")

    def activation_usage(self, activation_id: str) -> dict[str, int | float]:
        """Summarize persisted model usage without loading transcript text."""
        usage: dict[str, int | float] = {
            "input": 0,
            "cache_read": 0,
            "cache_write": 0,
            "output": 0,
            "reasoning": 0,
            "total_tokens": 0,
            "cost_usd": 0.0,
        }
        if self.q.native_transcript_summary_cursors(activation_id=activation_id).fetchone():
            for call in self.uq.model_calls_for_activation(activation_id=activation_id):
                for field in ("input", "cache_read", "cache_write", "output", "reasoning"):
                    usage[field] += getattr(call, f"{field}_tokens")
                usage["total_tokens"] += call.total_tokens
                usage["cost_usd"] += max(0, call.cost_usd or 0)
            return usage
        seen: set[str] = set()
        for row in self.q.activation_model_usage(session_id=activation_id).fetchall():
            response_id = row.response_id
            if response_id and response_id in seen:
                continue
            if response_id:
                seen.add(response_id)
            values = json.loads(row.usage) if row.usage else {}
            for source, target in (
                ("input", "input"),
                ("cacheRead", "cache_read"),
                ("cacheWrite", "cache_write"),
                ("output", "output"),
                ("reasoning", "reasoning"),
                ("totalTokens", "total_tokens"),
            ):
                value = values.get(source)
                if type(value) in (int, float) and value >= 0:
                    usage[target] += value
            cost = values.get("cost")
            if isinstance(cost, dict) and type(cost.get("total")) in (int, float) and cost["total"] > 0:
                usage["cost_usd"] += cost["total"]
        return usage

    def activation_activity(self, activation_id: str) -> dict[str, Any]:
        """Summarize persisted runner use and commands without loading transcript text."""
        command_rows = self.q.activation_command_events(session_id=activation_id).limit(24).fetchall()
        artifacts = self.q.activation_artifacts(session_id=activation_id).limit(24).fetchall()
        return {
            "usage": self.activation_usage(activation_id),
            "commands": [asdict(row) for row in command_rows],
            "artifacts": [asdict(row) for row in artifacts],
        }

    def register_activation(
        self,
        *,
        activation_id: str,
        job_id: str,
        role: str,
        task_ref: str,
        tasking: str,
        status: str = "running",
        root_id: str | None = None,
        causes: tuple[str, ...] = (),
        now: datetime | None = None,
    ) -> None:
        if role not in admitted_session_classes("console") or status not in {"running", "unknown", "archived"}:
            raise ValueError("invalid session role or status")
        # Read and write under the write lock: upgrading a read snapshot another process has written
        # past since fails at once, whatever the busy timeout.
        with self.q.transaction(mode="IMMEDIATE"):
            row = self.q.session(id=activation_id)
            if row and (row.job_id, row.session_class, row.task_ref) != (job_id, role, task_ref):
                raise ValueError("activation ID belongs to a different session")
            self.q.register_session(
                id=activation_id,
                job_id=job_id,
                session_class=role,
                daemon=role.title(),
                tasking=tasking,
                task_ref=task_ref,
                status=status,
            )
            at = (now or datetime.now(UTC)).timestamp()
            dispatch_id = activation_dispatch(activation_id)
            root_id = next((root for cause in causes if (root := self.envelopes.cause(cause))), root_id)
            root = self.envelopes.begin(dispatch_id, "activation", at, root_id=root_id, activation_id=activation_id)
            for cause in causes:
                self.envelopes.link(cause, root)
            if status == "archived":
                self.envelopes.finish(dispatch_id, at)

    def set_session_status(self, activation_id: str, status: str, *, ended_at: str | None = None) -> None:
        if status not in {"running", "unknown", "archived", "hibernating", "hibernated"}:
            raise ValueError("invalid session status")
        with self.q.transaction(mode="IMMEDIATE"):
            self.q.set_session_status(status=status, id=activation_id, ended_at=ended_at)
            if status in {"archived", "hibernated"}:
                self.uq.finish_plan_activation(activation_id=activation_id, ended_at=timestamp(ended_at))
                self.q.read_archived_session_incidents(session_id=activation_id)
            elif status == "running":
                self.q.read_runner_loss_incidents(session_id=activation_id)

    def review_refinement_cursor(self, activation_id: str, command_id: str) -> int | None:
        """Skip optional policy work for retries; the write transaction rechecks these facts."""
        if (
            self.wq.pr_review_for_activation(activation_id=activation_id)
            or self.wq.pr_review_by_command(command_id=command_id)
            or self.wq.review_refinement_by_command(command_id=command_id)
        ):
            return None
        return len(self.wq.review_refinements_for_activation(activation_id=activation_id).fetchall())

    def record_pr_review(
        self,
        *,
        command_id: str,
        activation_id: str,
        pr: int,
        head_sha: str,
        verdict: str,
        body: str,
        summary: str,
        checks: list[str],
        ci_unrelated: list[str] | None = None,
        max_severity: str | None = None,
        report: dict[str, Any] | None = None,
        expected_passes: int | None = None,
        refinement: Refinement | None = None,
        expected_report_version: int | None = None,
        expected_recheck: bool = False,
    ) -> dict[str, Any]:
        """Keep one result for its assigned head. Only the host can select a versioned report contract."""
        if not isinstance(command_id, str) or not 1 <= len(command_id) <= 128:
            raise ValueError("review needs a bounded command ID")
        if verdict not in {"approve", "request_changes", "no_verdict"}:
            raise ValueError("invalid review verdict")
        if max_severity is not None and max_severity not in {"none", "P2", "P1", "P0"}:
            raise ValueError("max_severity must be none, P2, P1, or P0")
        if not isinstance(body, str) or not body.strip() or len(body) > 60000:
            raise ValueError("review needs a body of at most 60000 characters")
        if not isinstance(summary, str) or not summary.strip() or len(summary) > 600:
            raise ValueError("review needs a one-sentence summary")
        if (
            not isinstance(checks, list)
            or len(checks) > 24
            or any(not isinstance(check, str) or not 1 <= len(check) <= 600 for check in checks)
        ):
            raise ValueError("review checks are invalid")
        ci_unrelated = ci_unrelated or []
        if (
            not isinstance(ci_unrelated, list)
            or len(ci_unrelated) > 24
            or any(not isinstance(label, str) or not 1 <= len(label) <= 300 for label in ci_unrelated)
        ):
            raise ValueError("unrelated CI failures are invalid")
        payload = {
            "activation_id": activation_id,
            "pr": pr,
            "head_sha": head_sha,
            "verdict": verdict,
            "body": body,
            "summary": summary,
            "checks": checks,
            "ci_unrelated": ci_unrelated,
        }
        if report is not None:
            report = validate_report(report)
            if "acceptance_verdict" in report and verdict != "no_verdict":
                raise ValueError("acceptance reports must use the panel's neutral transport verdict (no_verdict)")
            payload["report"] = report

        # The dispatcher selects the contract from the pinned future, not the request body.
        fragments = report is not None and report.get("schema_version") == FRAGMENT_REPORT_VERSION
        if expected_report_version is None:
            if fragments:
                raise ValueError("v2 review reports are not enabled for this assignment")
        elif expected_report_version != FRAGMENT_REPORT_VERSION:
            raise ValueError("unknown assigned review report version")
        elif not fragments or verdict != "no_verdict":
            raise ValueError("this assignment requires a v2 observation report with no verdict")
        elif ("rechecks" in report) != expected_recheck:
            raise ValueError("v2 recheck reports belong only to the assigned recheck actor")

        def payload_hash(fields: dict[str, Any]) -> str:
            return hashlib.sha256(json.dumps(fields, sort_keys=True, separators=(",", ":")).encode()).hexdigest()

        digest = payload_hash({**payload, "max_severity": max_severity})
        with self.q.transaction(mode="IMMEDIATE") as tx:
            prior = self.wq.pr_review_by_command(command_id=command_id)
            if prior:
                if prior.payload_hash not in (digest, payload_hash(payload)):
                    raise ValueError("review command ID reused with different content")
                return {"command_id": command_id, "verdict": prior.verdict, "duplicate": True}
            draft = self.wq.review_refinement_by_command(command_id=command_id)
            if draft:
                if draft.draft_payload_hash != digest:
                    raise ValueError("review command ID reused with different content")
                requested = Refinement(draft.mode, json.loads(draft.uncovered_files_json), draft.instruction)
                return {
                    "status": "refinement_requested",
                    "command_id": command_id,
                    "duplicate": True,
                    "refinement": requested.response(draft.pass_index),
                }
            session = tx.session(id=activation_id)
            if not session or not session_allows(session.session_class, session.status, "review_result"):
                raise ValueError("critic activation is not live")
            if session.task_ref != f"pr:{pr}@{head_sha}":
                raise ValueError("verdict does not match the assigned pull request head")
            if self.wq.pr_review_for_activation(activation_id=activation_id):
                raise ValueError("critic activation already submitted a verdict")
            if verdict == "request_changes" and (
                max_severity in {"none", "P2"}
                or (max_severity is None and re.search(r"\bP[23]\b", body) and not re.search(r"\bP[01]\b", body))
            ):
                raise ValueError(
                    "Refused request_changes: only P0 and P1 defects are blocking. "
                    "P2 and P3 findings are non-blocking; submit approve (with non-blocking notes) instead."
                )
            passes = self.wq.review_refinements_for_activation(activation_id=activation_id).fetchall()
            if expected_passes is not None and expected_passes != len(passes):
                raise ValueError("review advanced while evaluating the draft; retry after reading the previous result")
            if passes and report is not None:
                raise ValueError("a standalone review draft requires a standalone final verdict")
            job_id = session.job_id
            if refinement is not None:
                if report is not None or verdict == "no_verdict" or not 0 <= len(passes) < 2:
                    raise ValueError("ineligible review refinement")
                count, _ = blocking_coverage(body)
                pass_index = len(passes)
                self.wq.insert_review_refinement(
                    activation_id=activation_id,
                    pass_index=pass_index,
                    job_id=job_id,
                    pr=pr,
                    head_sha=head_sha,
                    mode=refinement.mode,
                    uncovered_files_json=json.dumps(refinement.files),
                    instruction=refinement.instruction,
                    draft_command_id=command_id,
                    draft_payload_hash=digest,
                    draft_verdict=verdict,
                    draft_blocking_count=count,
                    draft_body=body,
                )
                kind = "review_refinement_requested"
                tx.insert_event(
                    job_id=job_id,
                    session_id=activation_id,
                    kind=kind,
                    body=json.dumps(
                        {
                            "type": kind,
                            "pr": pr,
                            "head_sha": head_sha,
                            "pass_index": pass_index,
                            "command_id": command_id,
                            "mode": refinement.mode,
                            "uncovered_files": refinement.files,
                            "draft_verdict": verdict,
                            "draft_blocking_count": count,
                        }
                    ),
                )
                return {
                    "status": "refinement_requested",
                    "command_id": command_id,
                    "duplicate": False,
                    "refinement": refinement.response(pass_index),
                }
            self.wq.insert_pr_review(
                command_id=command_id,
                activation_id=activation_id,
                job_id=session.job_id,
                pr=pr,
                head_sha=head_sha,
                verdict=verdict,
                body=body,
                summary=summary,
                checks=json.dumps(checks),
                ci_unrelated=json.dumps(ci_unrelated),
                payload_hash=digest,
                report=json.dumps(report, sort_keys=True) if report is not None else None,
            )
            if passes:
                final_count, _ = blocking_coverage(body)
                for draft in passes:
                    changed = draft.draft_verdict != verdict
                    self.wq.complete_review_refinement(
                        activation_id=activation_id,
                        pass_index=draft.pass_index,
                        final_verdict=verdict,
                        final_blocking_count=final_count,
                        verdict_changed=int(changed),
                    )
                    kind = "review_refinement_completed"
                    tx.insert_event(
                        job_id=job_id,
                        session_id=activation_id,
                        kind=kind,
                        body=json.dumps(
                            {
                                "type": kind,
                                "pr": pr,
                                "head_sha": head_sha,
                                "pass_index": draft.pass_index,
                                "command_id": command_id,
                                "draft_command_id": draft.draft_command_id,
                                "mode": draft.mode,
                                "draft_verdict": draft.draft_verdict,
                                "draft_blocking_count": draft.draft_blocking_count,
                                "final_verdict": verdict,
                                "final_blocking_count": final_count,
                                "verdict_changed": changed,
                            }
                        ),
                    )
            return {"command_id": command_id, "verdict": verdict, "duplicate": False}

    def pr_review_for_activation(self, activation_id: str) -> dict[str, Any] | None:
        return self._pr_review_record(self.wq.pr_review_for_activation(activation_id=activation_id))

    def pr_review_by_command(self, command_id: str) -> dict[str, Any] | None:
        return self._pr_review_record(self.wq.pr_review_by_command(command_id=command_id))

    def pr_ci_unrelated_at_head(self, forge: str, project: str, pr: int, head_sha: str) -> tuple[str, ...]:
        """Critic-reported labels, never inherited from an equivalent or superseded head."""
        labels = set()
        for row in self.wq.pr_ci_unrelated_at_head(pr=pr, head_sha=head_sha):
            job = self.q.job(id=row.job_id)
            if job and (job.project_forge, job.project) == (forge.rstrip("/"), project):
                labels.update(json.loads(row.ci_unrelated))
        return tuple(sorted(labels))

    @staticmethod
    def _pr_review_record(row: Any) -> dict[str, Any] | None:
        return (
            {
                **asdict(row),
                "checks": json.loads(row.checks),
                "ci_unrelated": json.loads(row.ci_unrelated),
                "report": json.loads(row.report) if row.report else None,
            }
            if row
            else None
        )

    def record_repair(
        self,
        *,
        command_id: str,
        activation_id: str,
        span: int,
        outcome: str,
        summary: str,
        root_cause: str,
        evidence: list[str],
        pr: int | None = None,
    ) -> dict[str, Any]:
        """Keep a mender's one account of the span it was given. A pull request it names
        is a claim: the watch reads the forge before it counts the span as repaired."""
        if not isinstance(command_id, str) or not 1 <= len(command_id) <= 128:
            raise ValueError("repair needs a bounded command ID")
        if outcome not in {"pull_request", "no_fix", "local_candidate"}:
            raise ValueError("invalid repair outcome")
        if outcome == "local_candidate" and pr is not None:
            raise ValueError("a local candidate has no pull request yet")
        if (outcome == "pull_request") != (type(pr) is int and pr > 0) or (outcome == "no_fix" and pr is not None):
            raise ValueError("a pull_request outcome names its pull request, and no_fix names none")
        if not isinstance(summary, str) or not summary.strip() or len(summary) > 600:
            raise ValueError("repair needs a one-sentence summary")
        if not isinstance(root_cause, str) or not root_cause.strip() or len(root_cause) > 8000:
            raise ValueError("repair needs the root cause, or why none was found, in at most 8000 characters")
        if (
            not isinstance(evidence, list)
            or len(evidence) > 24
            or any(not isinstance(item, str) or not 1 <= len(item) <= 600 for item in evidence)
        ):
            raise ValueError("repair evidence is invalid")
        payload = {
            "activation_id": activation_id,
            "span": span,
            "outcome": outcome,
            "pr": pr,
            "summary": summary,
            "root_cause": root_cause,
            "evidence": evidence,
        }
        digest = hashlib.sha256(json.dumps(payload, sort_keys=True, separators=(",", ":")).encode()).hexdigest()
        with self.q.transaction(mode="IMMEDIATE") as tx:
            prior = self.wq.repair_by_command(command_id=command_id)
            if prior:
                if prior.payload_hash != digest:
                    raise ValueError("repair command ID reused with different content")
                return {"command_id": command_id, "outcome": prior.outcome, "duplicate": True}
            session = tx.session(id=activation_id)
            if not session or not session_allows(session.session_class, session.status, "repair_result"):
                raise ValueError("mender activation is not live")
            task = session.task_ref or ""
            refresh = task.startswith(f"trusted-refresh:{span}@")
            if type(span) is not int or not (refresh or task.startswith(f"span:{span}@")):
                raise ValueError("repair does not match the assigned flake span")
            if (refresh and outcome == "pull_request") or (not refresh and outcome == "local_candidate"):
                raise ValueError("a local candidate is only for a trusted-ref refresh resolver")
            if self.wq.repair_for_activation(activation_id=activation_id):
                raise ValueError("mender activation already submitted an outcome")
            self.wq.insert_repair(
                command_id=command_id,
                activation_id=activation_id,
                job_id=session.job_id,
                span=span,
                outcome=outcome,
                pr=pr,
                summary=summary,
                root_cause=root_cause,
                evidence=json.dumps(evidence),
                payload_hash=digest,
            )
            return {"command_id": command_id, "outcome": outcome, "duplicate": False}

    def repair_for_activation(self, activation_id: str) -> dict[str, Any] | None:
        row = self.wq.repair_for_activation(activation_id=activation_id)
        return {**asdict(row), "evidence": json.loads(row.evidence)} if row else None

    def submit_watch_trigger(
        self, watch_id: str, *, source: str, reason: str = "", retry: list[int] | None = None, coalesce: bool = True
    ) -> dict[str, Any]:
        """Ask a watch to sweep now, optionally retrying specific PRs or flake spans.

        The reactor can distinguish trigger sources and retries. Only coalesce
        ordinary requests of the same source; always keep explicit retries.
        Set `coalesce=False` to keep a separate record even if one is pending."""
        job = self.job(watch_id)
        if not job or not dispatched(job["tracker"]):
            raise ValueError("unknown watch")
        retry = retry or []
        if (
            not isinstance(source, str)
            or not 1 <= len(source) <= 64
            or not isinstance(reason, str)
            or len(reason) > 300
            or not isinstance(retry, list)
            or len(retry) > 64
            or not all(type(number) is int and number > 0 for number in retry)
        ):
            raise ValueError("invalid watch trigger")
        with self.db:
            if not retry and coalesce:
                pending = self.wq.pending_watch_triggers(watch_id=watch_id)
                match = next((row for row in pending if row.source == source and row.retry == "[]"), None)
                if match is not None:
                    return {"trigger_id": match.id, "coalesced": True}
            trigger_id = self._insert_watch_trigger(watch_id, source, reason, retry)
        return {"trigger_id": trigger_id, "coalesced": False}

    def _insert_watch_trigger(self, watch_id: str, source: str, reason: str, retry: Sequence[int] = ()) -> str:
        """Insert on the caller's transaction, without coalescing or committing."""
        trigger_id = str(uuid.uuid4())
        self.wq.insert_watch_trigger(
            id=trigger_id, watch_id=watch_id, source=source, reason=reason, retry=json.dumps(sorted(set(retry)))
        )
        return trigger_id

    def record_project_reconcile(self, outcome: dict[str, Any], *, seed: bool = False) -> None:
        detail = {
            key: outcome[key]
            for key in ("status", "commit", "manifest_id", "source", "stormfile_path", "error", "reason")
            if outcome.get(key) is not None
        }
        with self.q.transaction(mode="IMMEDIATE"):
            self.q.record_project_reconcile(
                project=outcome["project"],
                status=outcome["status"],
                at=outcome.get("reconciled_at") or datetime.now(UTC).isoformat(),
                detail=json.dumps(detail, sort_keys=True),
                seed=int(seed),
            )

    def take_job_commands(self, job_id: str) -> list[dict[str, Any]]:
        """Claim every pending command for this job."""
        from firestorm.watch.commands import take  # noqa: PLC0415 -- commands reads this store

        return take(self, job_id)

    def watch_triggers(self, watch_id: str) -> list[dict[str, Any]]:
        pending = self.wq.pending_watch_triggers(watch_id=watch_id).fetchall()
        return [{**asdict(trigger), "retry": json.loads(trigger.retry)} for trigger in pending]

    def consume_watch_triggers(
        self, watch_id: str, selected: list[dict[str, Any]], *, dropped: tuple[str, ...] = ()
    ) -> None:
        from firestorm.watch.commands import JOB_COMMAND_TRIGGER  # noqa: PLC0415 -- commands uses this store

        with self.db:
            for trigger_id in [t["id"] for t in selected] + list(dropped):
                self.wq.consume_watch_trigger(id=trigger_id)
            sources = {trigger["source"] for trigger in selected} - {DETACH_CONVERSATION_TRIGGER}
            # Draining a runner's commands and acknowledging them is not new work
            # for a finishing head. Never clear a wake already requested by real input.
            if sources and (sources != {JOB_COMMAND_TRIGGER} or not self._finishing_conversation(self.q, watch_id)):
                self.q.request_parked_wake(job_id=watch_id)

    def take_watch_triggers(self, watch_id: str) -> list[dict[str, Any]]:
        """Consume every pending request; the caller sweeps once for all of them."""
        pending = self.watch_triggers(watch_id)
        self.consume_watch_triggers(watch_id, pending)
        return pending

    def pi_session_identity(self, activation_id: str) -> str | None:
        row = self.uq.pi_session_identity(activation_id=activation_id)
        if not row or not row.session_id or not row.session_file:
            return None
        path = Path(row.session_file)
        return row.session_id if path.is_file() and path.name.endswith(f"_{row.session_id}.jsonl") else None

    def context_estimate(self, activation_id: str) -> dict[str, Any] | None:
        """Bounded last-response estimate for runners predating context RPC support."""
        row = self.uq.latest_context_estimate(activation_id=activation_id)
        if not row or (row.compaction_seq is not None and row.compaction_seq > row.event_seq):
            return None
        tokens, window = row.tokens, row.context_window
        if type(tokens) is not int or type(window) is not int or tokens < 0 or window <= 0:
            return None
        return {"tokens": tokens, "context_window": window, "percent": tokens * 100 / window, "source": "last_response"}

    def _persist_head_chat_model(self, session: SessionRow, choice: Any) -> None:
        """Apply a verified model change in journal order, in the same transaction as its replay cursor."""
        route = goal_session_routing(session.session_class)
        if not route.receiver:
            return  # A worker's model must not become the head's launch override.
        try:
            choice = validate_chat_model(choice)
        except ValueError:
            return
        job_id = session.job_id
        if any(
            goal_session_routing(row.session_class).lane == route.lane
            and row.task_ref == session.task_ref
            and (row.started_at, row.id) > (session.started_at, session.id)
            for row in self.q.job_sessions(job_id=job_id).fetchall()
        ):
            return  # A late replay from a replaced head is historical evidence only.
        self.note_chat_model_choice(choice)  # in the caller's transaction, with the change itself
        if launch := self.conversation_configuration(job_id):
            if launch["options"].get("chat_model") != choice:
                conversation = self.conversation_for_job(job_id)
                launch["options"]["chat_model"] = choice
                # The live dispatcher rebinds launch settings by revision, including on hibernation wake.
                launch["revision"] += 1
                self.q.update_conversation_launch(id=conversation["id"], launch=json.dumps(launch))
        elif route.storm_authority and (config := self.storm_configuration(job_id)):
            if config["options"].get("chat_model") != choice:
                self.wq.revise_storm_configuration(
                    job_id=job_id,
                    expected_revision=config["revision"],
                    options=json.dumps({**config["options"], "chat_model": choice}),
                    note=f"Director switched the live head model via /model ({session.id})",
                )

    def latest_chat_model(self, activation_id: str) -> dict[str, str | None] | None:
        row = self.uq.latest_chat_model(activation_id=activation_id)
        return asdict(row) if row else None

    def effectiveness_report(
        self, job_id: str, *, since: str, since_minute: int = 0, until_minute: int = 0
    ) -> dict[str, Any]:
        """Read-only spend and owner interruption survey from persisted model_call usage."""
        del since_minute, until_minute
        calls = self.uq.model_calls_since(job_id=job_id, since=since).fetchall()
        by_role: dict[str, dict[str, Any]] = {}
        by_task: dict[str, dict[str, Any]] = {}
        by_model: dict[str, dict[str, Any]] = {}

        def add(bucket: dict[str, dict[str, Any]], key: str, call: Any) -> None:
            row = bucket.setdefault(
                key,
                {"calls": 0, "input": 0, "cache_read": 0, "cache_write": 0, "output": 0, "context": 0, "cost_usd": 0.0},
            )
            row["calls"] += 1
            for source, target in (
                ("input_tokens", "input"),
                ("cache_read_tokens", "cache_read"),
                ("cache_write_tokens", "cache_write"),
                ("output_tokens", "output"),
                ("context_tokens", "context"),
            ):
                row[target] += getattr(call, source)
            row["cost_usd"] += call.cost_usd or 0.0

        for call in calls:
            add(by_role, call.role, call)
            add(by_task, call.task_ref, call)
            add(by_model, f"{call.provider or '?'}:{call.model or '?'}", call)
        total_cost = sum(call.cost_usd or 0.0 for call in calls)
        owner_questions = self.q.owner_question_count(job_id=job_id, since=since)
        return {
            "since": since,
            "cost_usd": total_cost,
            "by_role": by_role,
            "by_task": by_task,
            "by_model": by_model,
            "owner_interruptions": owner_questions.count if owner_questions else 0,
        }

    def append(self, session_id: str, job_id: str, kind: str, body: dict[str, Any]) -> dict[str, Any]:
        payload = {"type": kind, **body}
        seq = self.q.insert_event(job_id=job_id, session_id=session_id, kind=kind, body=json.dumps(payload))
        self.db.commit()
        return {"seq": seq, "job_id": job_id, "session_id": session_id, **payload}

    def _register_native_slice(self, tx: Queries, session_id: str, metadata: Any, *, summaries: bool = False) -> None:
        if not isinstance(metadata, dict):
            return  # An old host did not record a trustworthy slice boundary.
        path = metadata.get("path")
        native_id = metadata.get("native_session_id")
        start = metadata.get("start_offset")
        if (
            not isinstance(path, str)
            or not Path(path).is_absolute()
            or not valid_pi_session_id(native_id)
            or Path(path).name.partition("_")[2] != f"{native_id}.jsonl"
            or type(start) is not int
            or not 0 <= start < 2**63
        ):
            return
        segment = tx.transcript_segment_by_path(path=path)
        if segment is None:
            segment_id = uuid.uuid4().hex
            tx.insert_transcript_segment(
                segment_id=segment_id, session_id=session_id, harness="pi", native_session_id=native_id, path=path
            )
        elif segment.native_session_id == native_id:
            segment_id = segment.segment_id
        else:
            return
        if not any(row.segment_id == segment_id for row in tx.activation_transcript_slices(activation_id=session_id)):
            tx.insert_activation_transcript_slice(
                activation_id=session_id, segment_id=segment_id, start_offset=start, end_offset=None
            )
        tx.close_previous_transcript_slices(segment_id=segment_id, activation_id=session_id, start_offset=start)
        self._recover_native_predecessor(tx, session_id, segment_id, start)
        tx.reopen_transcript_slice(segment_id=segment_id, activation_id=session_id)
        if summaries:
            tx.enable_native_transcript_summaries(activation_id=session_id, segment_id=segment_id)

    def _recover_native_predecessor(self, tx: Queries, session_id: str, segment_id: str, start: int) -> None:
        if prior := tx.native_summary_predecessor(segment_id=segment_id, activation_id=session_id, start_offset=start):
            if session := tx.session(id=prior.activation_id):
                self._recover_native_slice(tx, session)
                self._summarize_native_tail(
                    tx,
                    session,
                    through=start,
                    final=True,
                    segment_id=segment_id,
                    root_id=self.envelopes.active_root(prior.activation_id),
                )

    def recover_native_slice(self, session_id: str) -> None:
        """Repair acknowledged receipts even when there is no new journal work."""
        slices = self.q.activation_transcript_slices(activation_id=session_id).fetchall()
        ready = self.q.native_transcript_ready(session_id=session_id)
        recover_self = ready is not None and (
            not slices
            or (
                json.loads(ready.body).get("native_summaries") is True
                and (
                    not self.q.native_transcript_summary_cursors(activation_id=session_id).fetchone()
                    or self.q.native_fences_to_recover(session_id=session_id).fetchone() is not None
                )
            )
        )
        if not recover_self and not any(
            self.q.native_summary_predecessor(
                segment_id=slice_.segment_id, activation_id=session_id, start_offset=slice_.start_offset
            )
            for slice_ in slices
        ):
            return
        with self.q.transaction(mode="IMMEDIATE") as tx:
            if session := tx.session(id=session_id):
                # Phase 2 may have registered both sides of the handoff. The
                # successor (even a legacy one) makes only its adjacent slices
                # reachable; do not walk the archived activation chain.
                for slice_ in tx.activation_transcript_slices(activation_id=session_id).fetchall():
                    self._recover_native_predecessor(tx, session_id, slice_.segment_id, slice_.start_offset)
                self._recover_native_slice(tx, session)

    def _recover_native_slice(self, tx: Queries, session: SessionRow) -> None:
        sid = session.id
        if not (row := tx.native_transcript_ready(session_id=sid)):
            return
        ready = json.loads(row.body)
        compact = ready.get("native_summaries") is True
        metadata = ready["transcript"]
        slices = tx.activation_transcript_slices(activation_id=sid).fetchall()
        if not slices:
            self._register_native_slice(tx, sid, metadata, summaries=compact)
            last = tx.native_transcript_last_lifecycle(session_id=sid)
            if last and last.kind == "runner_stopped":
                self._finish_native_slice(tx, sid, json.loads(last.body))
        elif compact and not tx.native_transcript_summary_cursors(activation_id=sid).fetchone():
            # Phase 2 already registered and possibly closed this slice. Repair
            # only its accounting cursor; never reopen it or change its bounds.
            path = metadata.get("path")
            segment = tx.transcript_segment_by_path(path=path) if isinstance(path, str) else None
            if segment and segment.native_session_id == metadata.get("native_session_id"):
                tx.enable_native_transcript_summaries(activation_id=sid, segment_id=segment.segment_id)
        if compact:
            for receipt in tx.native_fences_to_recover(session_id=sid).fetchall():
                event = json.loads(receipt.body)
                turn = json.loads(receipt.turn_body) if receipt.turn_body else None
                event = self._apply_native_fence(tx, session, event, root_id=self.envelopes.historical_root(sid, turn))
                tx.update_recovered_native_fence(seq=receipt.seq, body=json.dumps(event))

    def _apply_native_fence(
        self, tx: Queries, session: SessionRow, event: dict[str, Any], *, root_id: str | None
    ) -> dict[str, Any]:
        through = event.get("native_through", event.get("transcript_end_offset"))
        if type(through) is not int or not 0 <= through < 2**63:
            return event
        committed = self._summarize_native_tail(
            tx,
            session,
            through=through,
            anchor=event.get("native_anchor"),
            native_session_id=event.get("native_session_id"),
            # A recovering host certifies the previous Pi has exited
            # before synthesizing its abandoned turn's settlement.
            final=event["type"] in {"runner_stopped", "phase_handoff_started"}
            or (event["type"] == "agent_settled" and event.get("source") == "runner_recovery"),
            root_id=root_id,
        )
        if "native_through" in event:
            # Keep only the checked prefix for historical forks/replies. The
            # marker distinguishes this from a raw sample acknowledged by Phase 2.
            return {**event, "native_through": committed, "native_fence_checked": True}
        return event

    @staticmethod
    def _finish_native_slice(tx: Queries, session_id: str, event: dict[str, Any]) -> None:
        end = event.get("transcript_end_offset")
        if type(end) is int and 0 <= end < 2**63:
            tx.finish_native_transcript_slice(activation_id=session_id, end_offset=end)

    def append_runner_event(self, session_id: str, event: dict[str, Any]) -> bool:
        """Consume a journal record and commit its replay cursor and durable effects together."""
        sequence = event.get("sequence")
        if (
            event.get("activation_id") != session_id
            or type(sequence) is not int
            or sequence < 1
            or not isinstance(event.get("type"), str)
        ):
            raise ValueError("invalid runner journal event")
        with self.q.transaction(mode="IMMEDIATE") as tx:
            session = tx.session(id=session_id)
            if session is None:
                raise ValueError("runner session is not registered")
            cursor = int(session.runner_cursor)
            if sequence <= cursor:
                return False
            if sequence != cursor + 1:
                raise ValueError("runner journal sequence has a gap")
            projected = durable_runner_event(event)
            if projected is None:
                # Keep only the legacy call's first delta timestamp, in the same
                # transaction as its cursor so a restart cannot lose that evidence.
                at = event.get("recorded_at")
                tx.advance_runner_cursor(
                    runner_cursor=sequence,
                    first_output_at=at if isinstance(at, str) and is_assistant_delta(event) else None,
                    clear_first_output=False,
                    id=session_id,
                )
                return True
            event = projected
            if "native_through" in event or event["type"] in {"runner_ready", "runner_stopped"}:
                self._recover_native_slice(tx, session)
            if event["type"] == "runner_ready":
                self._register_native_slice(
                    tx, session_id, event.get("transcript"), summaries=event.get("native_summaries") is True
                )
            elif event["type"] in {"runner_stopped", "phase_handoff_started"}:
                self._finish_native_slice(tx, session_id, event)
            # Run before settle/stop closes the attributed turn. The journal
            # sequence, byte checkpoint, and compact effects commit together.
            if "native_through" in event or "transcript_end_offset" in event:
                event = self._apply_native_fence(tx, session, event, root_id=self.envelopes.active_root(session_id))
            assistant_end = (
                event["type"] == "message_end"
                and isinstance(event.get("message"), dict)
                and event["message"].get("role") == "assistant"
            )
            if assistant_end and "first_output_at" not in event:
                pending = tx.runner_first_output(id=session_id)
                if pending and pending.runner_first_output_at is not None:
                    event = {**event, "first_output_at": pending.runner_first_output_at}
            payload = {
                "type": event["type"],
                "runner_sequence": sequence,
                **{key: value for key, value in event.items() if key not in {"type", "sequence", "activation_id"}},
            }
            inserted_seq = tx.insert_event(
                job_id=session.job_id, session_id=session_id, kind=event["type"], body=json.dumps(payload)
            )
            self.envelopes.observe(
                session_id, event, resident=goal_session_routing(session.session_class).lane is not None
            )
            if event["type"] == "chat_model_changed":
                self._persist_head_chat_model(session, event.get("chat_model"))
            if event["type"] == "agent_start" and session.ended_at:
                # Late journal replay must not re-open a dead actor's envelope.
                self.uq.finish_plan_activation(activation_id=session_id, ended_at=timestamp(session.ended_at))
            if event["type"] == "agent_named" and isinstance(event.get("name"), str):
                agent = event.get("agent_id") if isinstance(event.get("agent_id"), str) else None
                previous = tx.session_agent_id(session_id=session_id)
                self.uq.record_agent_identity(
                    session_id=session_id,
                    agent_id=agent or (previous.agent_id if previous else None),
                    agent_name=event["name"][:200],
                    source=str(event.get("source") or "pi"),
                    named_at=event.get("recorded_at") or session.started_at,
                )
            if (
                event["type"] == "entry_appended"
                and isinstance(event.get("entry"), dict)
                and event["entry"].get("customType") == "firestorm_rate_limit"
            ):
                self._record_rate_limit(inserted_seq, session, session_id, event)
            if event["type"] == "compaction_end" and not event.get("aborted") and not event.get("errorMessage"):
                result = event.get("result")
                if isinstance(result, dict) and (title := compaction_title(result.get("summary"))):
                    tx.title_conversation_from_compaction(job_id=session.job_id, session_id=session_id, title=title)
            if event["type"] == "auto_retry_start":
                self._record_retry(inserted_seq, session, session_id, event)
            if event["type"] == "auto_retry_end":
                self.uq.close_provider_retries(
                    ended_at=event.get("recorded_at") or session.started_at,
                    success=int(bool(event.get("success"))),
                    activation_id=session_id,
                )
            if assistant_end and isinstance(event["message"].get("usage"), dict):
                self._record_model_call(
                    inserted_seq,
                    session,
                    event.get("recorded_at") or session.started_at,
                    event["message"],
                    root_id=self.envelopes.active_root(session_id),
                )
            tx.advance_runner_cursor(
                runner_cursor=sequence,
                first_output_at=None,
                clear_first_output=assistant_end or event["type"] in CLEAR_FIRST_OUTPUT_EVENTS,
                id=session_id,
            )
            if event["type"] == "agent_settled" and not event.get("aborted"):
                failed_at = event.get("model_error_sequence")
                tx.read_earlier_model_errors(session_id=session_id, sequence=sequence)
                if type(failed_at) is int and 0 < failed_at < sequence:
                    # Commit the notice with the settlement and replay cursor, not
                    # from a polling snapshot that could miss a short-lived failure.
                    self._insert_owner_incident(tx, session.job_id, session_id, "model_error", str(failed_at))
            elif event["type"] == "owner_message":
                tx.read_earlier_model_errors(session_id=session_id, sequence=sequence)
            if event["type"] == "agent_start":
                tx.read_prompt_not_started_incidents(session_id=session_id)
            if event["type"] in {"agent_start", "agent_settled"}:
                tx.read_stalled_input_incidents(session_id=session_id)
            return True

    def _record_model_call(
        self, event_seq: int, session: SessionRow, recorded_at: str, message: dict[str, Any], *, root_id: str | None
    ) -> None:
        usage = message["usage"]

        def metric(key: str) -> int:
            value = usage.get(key)
            return value if type(value) is int and value >= 0 else 0

        cost = usage.get("cost") or {}
        input_tokens, cache_read, cache_write = (metric("input"), metric("cacheRead"), metric("cacheWrite"))
        self.uq.record_model_call(
            event_seq=event_seq,
            job_id=session.job_id,
            activation_id=session.id,
            role=session.session_class,
            task_ref=session.task_ref,
            response_id=message.get("responseId"),
            recorded_at=recorded_at,
            provider=message.get("provider"),
            model=message.get("model"),
            input_tokens=input_tokens,
            cache_read_tokens=cache_read,
            cache_write_tokens=cache_write,
            output_tokens=metric("output"),
            reasoning_tokens=metric("reasoning"),
            total_tokens=metric("totalTokens"),
            context_tokens=input_tokens + cache_read + cache_write,
            cost_usd=(
                cost.get("total") if isinstance(cost, dict) and type(cost.get("total")) in (int, float) else None
            ),
        )

        def priced(key: str) -> float | None:
            value = cost.get(key) if isinstance(cost, dict) else None
            return value if type(value) in (int, float) else None

        def text(key: str) -> str | None:
            value = message.get(key)
            return value[:100] if isinstance(value, str) else None

        duration = message.get("durationMs")
        from_provider = cost.get("totalFromProvider") if isinstance(cost, dict) else None
        if root_id:
            self.envelopes.charge(event_seq, root_id)
        self.uq.record_model_call_detail(
            event_seq=event_seq,
            duration_ms=duration if type(duration) is int else None,
            stop_reason=text("stopReason"),
            thinking_level=text("thinkingLevel"),
            api=text("api"),
            cost_input_usd=priced("input"),
            cost_output_usd=priced("output"),
            cost_cache_read_usd=priced("cacheRead"),
            cost_cache_write_usd=priced("cacheWrite"),
            cost_from_provider=int(from_provider) if isinstance(from_provider, bool) else None,
        )

    def _compaction_call(
        self, activation_id: str, segment_id: str, offset: int, entry: dict[str, Any]
    ) -> dict[str, Any]:
        # Pi's native compaction entry usually has usage but no model. Use the
        # session's chat model at ingestion if the entry doesn't name its own.
        provider, model = (
            value if isinstance(value, str) and value else None for value in (entry.get("provider"), entry.get("model"))
        )
        if (provider is None or model is None) and (latest := self.latest_chat_model(activation_id)):
            # Don't join a model to a different provider (or vice versa).
            if provider in (None, latest["provider"]) and model in (None, latest["model"]):
                provider, model = latest["provider"], latest["model"]
        entry_id = entry.get("id")
        identity = entry_id if isinstance(entry_id, str) and entry_id else f"offset:{offset}"
        return {
            "responseId": f"compaction:{segment_id}:{identity}",
            "stopReason": "compaction",
            "provider": provider,
            "model": model,
            "usage": entry["usage"],
        }

    def summarize_exited_transcript(self, session_id: str) -> bool:
        """Drain an exited runner's native tail; return false if ownership is still unknown."""
        with self.q.transaction(mode="IMMEDIATE") as tx:
            if session := tx.session(id=session_id):
                self._recover_native_slice(tx, session)
                # Dispatch registers the new activation before it can open the file.
                # Check under the same write lock as the drain, not against discovery's
                # earlier snapshot of running sessions. A closed slice is already safe.
                if any(
                    cursor.end_offset is None
                    for cursor in tx.native_transcript_summary_cursors(activation_id=session_id)
                ) and tx.pending_native_handoff(session_id=session_id):
                    return False
                self._summarize_native_tail(tx, session, final=True, root_id=self.envelopes.active_root(session_id))
        return True

    @staticmethod
    def _is_native_anchor(raw: dict[str, Any], anchor: dict[str, Any]) -> bool:
        if "entry_id" in anchor:
            return raw.get("id") == anchor["entry_id"]
        if raw["type"] != "message" or not isinstance(message := raw.get("message"), dict):
            return False
        if message.get("role") == "toolResult":
            return "tool_call_id" in anchor and message.get("toolCallId") == anchor["tool_call_id"]
        if message.get("role") == "assistant":
            if "response_id" in anchor:
                return message.get("responseId") == anchor["response_id"]
            return "message_timestamp" in anchor and message.get("timestamp") == anchor["message_timestamp"]
        return False

    def _summarize_native_tail(
        self,
        tx: Queries,
        session: SessionRow,
        *,
        root_id: str | None,
        through: int | None = None,
        anchor: object = None,
        final: bool = False,
        segment_id: str | None = None,
        native_session_id: str | None = None,
    ) -> int | None:
        sid = session.id
        committed = None
        for cursor in tx.native_transcript_summary_cursors(activation_id=sid).fetchall():
            # For a two-phase runner the byte fence is local to one Pi file.
            if (segment_id is not None and cursor.segment_id != segment_id) or (
                native_session_id is not None and cursor.native_session_id != native_session_id
            ):
                continue
            end = cursor.end_offset
            if end is not None and end < cursor.next_offset:
                continue
            committed = cursor.next_offset
            if through is not None:
                end = through if end is None else min(end, through)
            if end is not None and end <= cursor.next_offset:
                continue
            source = TranscriptStore(
                Path(cursor.path), pi_session_id=cursor.native_session_id, storage_tier=cursor.storage_tier
            )
            try:
                with source.snapshot(start_offset=cursor.next_offset, end_offset=end) as view:
                    stop = view.committed_bytes
                    if isinstance(anchor, dict):
                        stop = next(
                            (
                                entry.record.end_offset
                                for entry in view.entries_from(cursor.next_offset)
                                if self._is_native_anchor(entry.raw, anchor)
                            ),
                            cursor.next_offset,
                        )
                    for entry in view.entries_from(cursor.next_offset):
                        raw, offset = entry.raw, entry.record.byte_offset
                        if offset >= stop:
                            break
                        # Pi may append a later turn before the host handles
                        # earlier stdout. Only an exact anchor (or process exit)
                        # permits consuming model output across that boundary.
                        if not final and anchor is None and raw["type"] == "message":
                            break
                        committed = entry.record.end_offset
                        at = (
                            datetime.fromtimestamp(entry.record.ts_ms / 1000, UTC).isoformat(timespec="milliseconds")
                            if entry.record.ts_ms
                            else session.started_at
                        )
                        message = raw.get("message")
                        title = None
                        body = {"recorded_at": at}
                        if raw["type"] == "message" and isinstance(message, dict):
                            role = message.get("role")
                            if role == "assistant" and isinstance(message.get("usage"), dict):
                                kind = "model_call_summary"
                            elif role == "user":
                                kind = "native_user_input"
                            elif role == "toolResult":
                                kind = "tool_call_summary"
                                for key in ("toolCallId", "toolName"):
                                    if isinstance(value := message.get(key), str):
                                        body[key] = value[:500]
                                body["isError"] = message.get("isError") is True
                            else:
                                continue
                        elif raw["type"] == "custom" and raw.get("customType") == "firestorm_rate_limit":
                            kind = "rate_limit_summary"
                        elif raw["type"] == "compaction":
                            title = compaction_title(raw.get("summary"))
                            if isinstance(raw.get("usage"), dict):
                                kind = "model_call_summary"
                            elif title:
                                kind = "compaction_title"
                            else:
                                continue
                            if title:
                                body["title"] = title
                        else:
                            continue
                        if tx.native_transcript_summarized(segment_id=cursor.segment_id, byte_offset=offset):
                            continue
                        seq = tx.insert_event(
                            job_id=session.job_id,
                            session_id=sid,
                            kind=kind,
                            body=json.dumps({"type": kind, **body}),
                        )
                        tx.link_native_transcript_summary(
                            segment_id=cursor.segment_id, byte_offset=offset, event_seq=seq
                        )
                        if kind == "model_call_summary":
                            if raw["type"] == "compaction":
                                message = self._compaction_call(sid, cursor.segment_id, offset, raw)
                            self._record_model_call(seq, session, at, message, root_id=root_id)
                        elif kind == "rate_limit_summary":
                            self._record_rate_limit(seq, session, sid, {"entry": raw, "recorded_at": at})
                        if title:
                            tx.title_conversation_from_compaction(job_id=session.job_id, session_id=sid, title=title)
                    if committed > cursor.next_offset:
                        tx.advance_native_transcript_summary(
                            activation_id=sid, segment_id=cursor.segment_id, next_offset=committed
                        )
                        tx.advance_transcript_segment(
                            segment_id=cursor.segment_id,
                            committed_bytes=view.committed_bytes,
                            entry_count=view.entry_count,
                        )
            except FileNotFoundError:
                continue  # Pi may defer opening its log until the first assistant entry.
        return committed

    def recent_transcript_cursor(self, session_id: str, limit: int, *, operations_only: bool = False) -> int:
        row = self.q.transcript_recent_cursor(session_id=session_id, limit=limit, operations_only=int(operations_only))
        return int(row.after) if row else 0

    def events(self, session_id: str, after: int = 0) -> list[dict[str, Any]]:
        rows = self.q.events_after(session_id=session_id, after=after).fetchall()
        return [{"seq": r.seq, "job_id": r.job_id, "session_id": r.session_id, **json.loads(r.body)} for r in rows]

    def _legacy_supervisor_notice(self, event: dict[str, Any]) -> None:
        """Display updates from older runners using the recorded dispatcher command."""
        prefix = "Firestorm, since you last heard:\n"
        if event["type"] == "owner_message":
            text = event.get("message")
            if (
                (event.get("command_id") or "").startswith("wake:")
                and isinstance(text, str)
                and text.startswith(prefix)
            ):
                event.update(type="firestorm_notice", role="notice")
            return
        message = event.get("message")
        if event["type"] != "message_end" or not isinstance(message, dict) or message.get("role") != "user":
            return
        content = message.get("content")
        if (
            isinstance(content, list)
            and len(content) == 1
            and isinstance(content[0], dict)
            and content[0].get("type") == "text"
        ):
            content = content[0].get("text")
        if not isinstance(content, str) or not content.startswith(prefix):
            return
        original = self.q.notice_origin(session_id=event["session_id"], seq=event["seq"], message=content)
        if original and original.kind == "owner_message" and (original.command_id or "").startswith("wake:"):
            event["type"] = "firestorm_notice_echo"

    def _large_assistant_preview(self, sequence: int) -> dict[str, Any] | None:
        row = self.q.assistant_event_body(seq=sequence)
        return console_message_event(json.loads(row.body)) if row is not None else None

    def _console_event(self, row: dict[str, Any], *, include_clock: bool = False) -> dict[str, Any]:
        if row["body_bytes"] <= CONSOLE_EVENT_BYTES:
            payload = json.loads(row["body_preview"])
        elif row["kind"] == "message_end":
            payload = self._large_assistant_preview(row["seq"])
        else:
            payload = None
        if payload is None:
            large = {
                "seq": row["seq"],
                "job_id": row["job_id"],
                "session_id": row["session_id"],
                "type": "large_event",
                "original_type": row["kind"],
                "body_bytes": row["body_bytes"],
                "preview": row["body_preview"],
                "url": f"/api/sessions/{quote(row['session_id'], safe='')}/events/{row['seq']}",
            }
            # A tool call's end is often its result, and often large: the feed still says which call
            # it ended, or a page that saw the call start would wait on it for ever.
            if row["tool_call_id"]:
                large.update(toolCallId=row["tool_call_id"], toolName=row["tool_name"])
            if include_clock:
                large["recorded_at"] = row["created_at"]
            return large
        if row["kind"] == "message_end":
            payload = console_message_event(payload) or payload  # it fit whole, so it fits without its signatures
        event = {"seq": row["seq"], "job_id": row["job_id"], "session_id": row["session_id"], **payload}
        self._legacy_supervisor_notice(event)
        if include_clock:
            event.setdefault("recorded_at", row["created_at"])
        if event.get("type") == "consultation" and event.get("question") and event.get("consultation_id"):
            current = self.consultation_by_id(event["consultation_id"])
            if current:
                event["current_state"] = current["state"]
                if (decision := self.consultation_decision(current["decision"])) and (
                    decision.get("question_revision") == event.get("revision")
                ):
                    event["answered_by"] = decision["answered_by"]
        if event.get("type") == "consultation" and event.get("answered_by"):
            event["answer_attribution"] = delegated_answer_attribution(event["answered_by"])
        activity = activity_for_event(event)
        if activity is not None:
            event["activity"] = activity
        return event

    def consultation_event_seq(self, session_id: str, consultation_id: str, revision: int) -> int | None:
        """The event in its session's log that asked a question: where a link to it opens the log."""
        row = self.q.consultation_event_seq(session_id=session_id, consultation_id=consultation_id, revision=revision)
        return row.seq if row else None

    def console_events_page(
        self,
        session_id: str,
        *,
        before: int | None = None,
        limit: int = HISTORY_CHUNK_SIZE,
        min_displayable: int = HISTORY_MIN_DISPLAYABLE,
    ) -> dict[str, Any]:
        return self.console_history_page([session_id], before=before, limit=limit, min_displayable=min_displayable)

    def console_history_page(
        self,
        session_ids: list[str],
        *,
        before: int | None = None,
        limit: int = HISTORY_CHUNK_SIZE,
        min_displayable: int = HISTORY_MIN_DISPLAYABLE,
        native_sessions: tuple[str, ...] = (),
    ) -> dict[str, Any]:
        """Read a bounded window of displayable history ordered by the global event sequence.

        The exclusive backfill cursor can cross suppressed rows but never a renderable event.
        The forward cursor covers the newest raw row even if it wasn't sent to the console.
        """
        if not (1 <= limit <= HISTORY_MAX_CHUNK_SIZE and 1 <= min_displayable <= HISTORY_MAX_CHUNK_SIZE) or (
            before is not None and before < 1
        ):
            raise ValueError("invalid session history cursor or page size")
        through = min(before - 1, 2**63 - 1) if before is not None else 2**63 - 1
        scope = json.dumps(session_ids)
        remaining = HISTORY_SCAN_CAP
        items: list[dict[str, Any]] = []
        latest_seq = 0
        next_before = None

        while remaining:
            chunk_size = min(limit, remaining)
            window = self.q.console_history_window(session_ids=scope, through=through, chunk_size=chunk_size)
            if not window.scanned:
                break
            latest_seq = latest_seq or window.newest
            rows = self.q.console_events_page(
                session_ids=scope,
                oldest=window.oldest,
                newest=window.newest,
                native_sessions=json.dumps(native_sessions),
            )
            for row in rows:
                event = self._console_event(asdict(row), include_clock=bool(native_sessions))
                if not _history_event_is_displayable(event):
                    continue
                if len(items) == min_displayable:
                    # We've found an earlier entry but haven't returned it. Include it next time.
                    next_before = row.seq + 1
                    break
                items.append(event)
            if next_before is not None or window.scanned < chunk_size:
                break
            remaining -= chunk_size
            through = window.oldest - 1
        else:
            # At the cap, only test whether any raw history remains, without reading its bodies.
            if self.q.console_history_window(session_ids=scope, through=through, chunk_size=1).scanned:
                next_before = through + 1

        items.reverse()
        return {
            "items": items,
            "next_before": next_before,
            "has_earlier": next_before is not None,
            "latest_seq": latest_seq,
        }

    def tool_activity_snapshot(self, session_id: str) -> dict[str, Any]:
        """Count tool calls since the latest user message and find calls still running."""
        cursor = self.q.latest_event_seq(session_id=session_id)
        marker = self.q.latest_user_message_seq(session_id=session_id, cursor=cursor.cursor)
        count = self.q.count_tool_calls(session_id=session_id, since_seq=marker.marker, cursor=cursor.cursor)
        session = self.q.session(id=session_id)
        pending = (
            self.q.pending_tool_calls(session_id=session_id, cursor=cursor.cursor).fetchall()
            if session and session.status != "archived"
            else []
        )
        return {
            "count": count.calls,
            "cursor": cursor.cursor,
            "pending": [
                {"id": item.id, "name": item.name, "started_epoch": item.started_epoch, "seq": item.seq}
                for item in pending
            ],
        }

    def console_events_after(
        self, session_id: str, after: int, *, limit: int = 80, native: bool = False
    ) -> list[dict[str, Any]]:
        if after < 0 or not 1 <= limit <= 100:
            raise ValueError("invalid session event cursor or page size")
        rows = (
            self.q.console_events_after(
                session_id=session_id, after=after, native_sessions=json.dumps([session_id] if native else [])
            )
            .limit(limit)
            .fetchall()
        )
        # A native session's feed is merged with its transcript by time (session_transcript.interleave): every event
        # carries its clock, as in history.
        return [self._console_event(asdict(row), include_clock=native) for row in rows]

    def console_event_detail(self, session_id: str, sequence: int) -> dict[str, Any] | None:
        row = self.q.console_event_detail(session_id=session_id, seq=sequence)
        return (
            {"seq": row.seq, "job_id": row.job_id, "session_id": row.session_id, **json.loads(row.body)}
            if row
            else None
        )

    def jobs(self, *, include_conversations: bool = False) -> list[dict[str, Any]]:
        return [asdict(row) for row in self.q.jobs(include_conversations=int(include_conversations)).fetchall()]

    def job(self, job_id: str) -> dict[str, Any] | None:
        row = self.q.job(id=job_id)
        # A room's durable identity is not an entry point into storm or chat controls.
        return {**asdict(row), **self.fork_metadata(job_id)} if row and not row.tracker.startswith(f"{TANK_TRACKER}:") else None

    def sidebar_entries(self) -> tuple[tuple[str, dict[str, str] | None], ...]:
        """Fingerprint navigation and live badges, not transcript events or their cursors."""
        return tuple(
            (
                row.entry,
                sidebar_activity(
                    self.session_activity(row.activity_session_id, row.activity_session_status, include_since=False)
                )
                if row.activity_session_id is not None
                else None,
            )
            for row in self.q.sidebar_entries().fetchall()
        )

    def conversations(self) -> list[dict[str, Any]]:
        return [{**asdict(row), "title_pinned": bool(row.title_pinned)} for row in self.q.conversations().fetchall()]

    def conversation(self, conversation_id: str) -> dict[str, Any] | None:
        row = self.q.conversation(id=conversation_id)
        return {**asdict(row), "title_pinned": bool(row.title_pinned), **self.fork_metadata(row.job_id)} if row else None

    def conversation_for_job(self, job_id: str) -> dict[str, Any] | None:
        row = self.q.conversation_for_job(job_id=job_id)
        return {**asdict(row), "title_pinned": bool(row.title_pinned), **self.fork_metadata(job_id)} if row else None

    def create_tank(
        self, *, project: str, title: str, members: Any, read_only: bool = True, max_rounds_per_prompt: int = 2
    ) -> dict[str, Any]:
        title = _tank_text(title, "Title", 120)
        if (
            type(read_only) is not bool
            or type(max_rounds_per_prompt) is not int
            or not 1 <= max_rounds_per_prompt <= 10
        ):
            raise ValueError("Choose a sandbox mode and a round limit from 1 to 10")
        if not isinstance(members, list) or not 2 <= len(members) <= 5:
            raise ValueError("A tank needs 2 to 5 members")
        roster, seen = [], {"director", "room"}
        for fish in members:
            if (
                not isinstance(fish, dict)
                or not isinstance(name := fish.get("name"), str)
                or not _TANK_NAME.fullmatch(name)
            ):
                raise ValueError(
                    "Names must start with a letter and use at most 24 letters, digits, underscores or hyphens"
                )
            if name.lower() in seen:
                raise ValueError("Tank names must be unique and cannot be Director or Room")
            seen.add(name.lower())
            model = validate_chat_model({key: fish.get(key) for key in ("provider", "model", "thinking")})
            member_prompt = _tank_text(fish.get(_TANK_MEMBER_PROMPT_FIELD), "Persona", 200)
            roster.append({"name": name, "member_prompt": member_prompt, **model})
        if not isinstance(project, str) or not (mounted := self.project(project)) or mounted.get("error"):
            raise ValueError("Choose a mounted project")
        tank_id = f"tank-{uuid.uuid4().hex[:16]}"
        forge = mounted["forge"]
        with self.q.transaction(mode="IMMEDIATE") as tx:
            tx.upsert_job(id=tank_id, title=title, tracker=f"{TANK_TRACKER}:{project}", dispatch_managed=0)
            tx.set_job_project(job_id=tank_id, project=project, forge=forge)
            tx.insert_tank(
                id=tank_id,
                job_id=tank_id,
                project=project,
                forge=forge,
                title=title,
                read_only=int(read_only),
                max_rounds_per_prompt=max_rounds_per_prompt,
            )
            for position, fish in enumerate(roster):
                tx.insert_tank_member(tank_id=tank_id, position=position, **fish)
        return self.tank(tank_id)

    def tanks(self) -> list[dict[str, Any]]:
        return [asdict(row) for row in self.q.tanks().fetchall()]

    def active_tanks(self) -> list[str]:
        return [row.id for row in self.q.active_tanks().fetchall()]

    def tank(self, tank_id: str, *, after: int = 0) -> dict[str, Any] | None:
        """A consistent room/roster snapshot plus a page of messages for cursor-based clients."""
        with self.q.transaction() as tx:
            room = tx.tank(id=tank_id)
            if room is None:
                return None
            return {
                **asdict(room),
                "members": [
                    _tank_member_payload(fish) for fish in tx.tank_members(tank_id=tank_id, floor_only=0).fetchall()
                ],
                "messages": [
                    _tank_message(row)
                    for row in tx.tank_messages(
                        tank_id=tank_id,
                        after=after,
                        through=2**63 - 1,
                        page_size=100,
                    ).fetchall()
                ],
            }

    def tank_messages(self, tank_id: str, *, after: int, through: int, page_size: int) -> list[dict[str, Any]]:
        return [
            _tank_message(row)
            for row in self.q.tank_messages(
                tank_id=tank_id,
                after=after,
                through=through,
                page_size=page_size,
            ).fetchall()
        ]

    def tank_prompt(self, tank_id: str, seq: int) -> dict[str, Any]:
        return _tank_message(self.q.tank_prompt(tank_id=tank_id, seq=seq))

    @staticmethod
    def _begin_tank_round(tx: Queries, tank_id: str, prompt_seq: int, round_num: int, rounds_left: int) -> None:
        prompt = tx.tank_prompt(tank_id=tank_id, seq=prompt_seq)
        tx.start_tank_round(id=tank_id, prompt_seq=prompt_seq, round_num=round_num, rounds_left=rounds_left)
        tx.queue_tank_members(tank_id=tank_id, mentions_json=prompt.mentions_json)

    def post_tank_message(self, tank_id: str, body: Any) -> int:
        with self.q.transaction(mode="IMMEDIATE") as tx:
            room = tx.tank(id=tank_id)
            if not room:
                raise KeyError(tank_id)
            body = _tank_text(body, "Message", TANK_MESSAGE_CHARS, multiline=True)
            if room.state != "idle":
                raise TankBusy("Wait for the room to settle or stop the active round before posting")
            roster = {fish.name.lower(): fish.name for fish in tx.tank_members(tank_id=tank_id, floor_only=0).fetchall()}
            mentions = []
            for name in _TANK_MENTION.findall(body):
                if name.lower() not in roster:
                    raise ValueError(f"No fish named @{name}")
                if roster[name.lower()] not in mentions:
                    mentions.append(roster[name.lower()])
            tx.append_tank_message(
                tank_id=tank_id,
                sender="Director",
                sender_role="director",
                body=body,
                mentions_json=json.dumps(mentions),
                round_num=0,
            )
            seq = tx.tank_last_seq(tank_id=tank_id).seq
            self._begin_tank_round(tx, tank_id, seq, 1, room.max_rounds_per_prompt - 1)
            return seq

    def add_tank_round(self, tank_id: str) -> None:
        with self.q.transaction(mode="IMMEDIATE") as tx:
            room = tx.tank(id=tank_id)
            if not room:
                raise KeyError(tank_id)
            if room.state != "idle" or not room.prompt_seq:
                raise TankBusy("+1 round requires a settled director prompt")
            self._begin_tank_round(tx, tank_id, room.prompt_seq, room.round_num + 1, 0)

    def stop_tank(self, tank_id: str) -> str:
        with self.q.transaction(mode="IMMEDIATE") as tx:
            if not tx.tank(id=tank_id):
                raise KeyError(tank_id)
            state = "stopping" if tx.tank_members(tank_id=tank_id, floor_only=1).fetchone() else "idle"
            tx.clear_tank_queue(tank_id=tank_id)
            tx.settle_tank(id=tank_id, state=state)
            return state

    def tank_work(self, tank_id: str) -> tuple[Tank | None, TankMembersRow | None]:
        return self.q.tank(id=tank_id), self.q.tank_members(tank_id=tank_id, floor_only=1).fetchone()

    def claim_tank_turn(self, tank_id: str, session_id: str, *, started_at: int) -> TankMembersRow | None:
        """Record ownership and a fixed context high-water mark before starting the runner."""
        with self.q.transaction(mode="IMMEDIATE") as tx:
            room = tx.tank(id=tank_id)
            if not room or room.state != "running" or tx.tank_members(tank_id=tank_id, floor_only=1).fetchone():
                return None
            fish = tx.tank_next_member(tank_id=tank_id)
            if fish is None:
                return None
            tx.claim_tank_member(
                tank_id=tank_id,
                name=fish.name,
                session_id=session_id,
                delivery_seq=tx.tank_last_seq(tank_id=tank_id).seq,
                started_at=started_at,
            )
            return tx.tank_members(tank_id=tank_id, floor_only=1).fetchone()

    def finish_tank_turn(self, tank_id: str, session_id: str, *, body: str = "", error: str = "") -> None:
        """Fence stale/late replies and advance the floor atomically with the publication."""
        with self.q.transaction(mode="IMMEDIATE") as tx:
            room = tx.tank(id=tank_id)
            fish = tx.tank_members(tank_id=tank_id, floor_only=1).fetchone()
            if not room or not fish or fish.session_id != session_id:
                return
            state, delivered, spoke = "idle", False, False
            if room.state == "running":
                body = body.strip()[:TANK_MESSAGE_CHARS]
                passed = body.lower() in {"[pass]", "pass"}
                state = "failed" if error or not body else "passed" if passed else "idle"
                delivered = state != "failed"
                mentions = list(dict.fromkeys(_TANK_MENTION.findall(body))) if delivered else []
                tx.append_tank_message(
                    tank_id=tank_id,
                    sender=fish.name if delivered else "Room",
                    sender_role="member" if delivered else "system",
                    body=("[PASS]" if passed else body) if delivered else f"{fish.name}: {error or 'No room reply'}",
                    mentions_json=json.dumps(mentions),
                    round_num=room.round_num,
                )
                spoke = delivered and not passed
                if spoke:
                    tx.note_tank_speech(id=tank_id)
            tx.release_tank_member(tank_id=tank_id, session_id=session_id, state=state, delivered=int(delivered))
            if tx.tank_next_member(tank_id=tank_id):
                return
            if room.state == "running" and room.rounds_left and (room.round_spoke or spoke):
                self._begin_tank_round(tx, tank_id, room.prompt_seq, room.round_num + 1, room.rounds_left - 1)
            else:
                tx.settle_tank(id=tank_id, state="idle")

    def fail_tank_setup(self, tank_id: str, prompt_seq: int, round_num: int) -> None:
        """Report a checkout failure only to the round that requested it, not a later prompt."""
        with self.q.transaction(mode="IMMEDIATE") as tx:
            room = tx.tank(id=tank_id)
            if not room or (room.state, room.prompt_seq, room.round_num) != ("running", prompt_seq, round_num):
                return
            tx.append_tank_message(
                tank_id=tank_id,
                sender="Room",
                sender_role="system",
                body="Could not prepare the shared checkout. Check the mounted project and try again.",
                mentions_json="[]",
                round_num=round_num,
            )
            tx.clear_tank_queue(tank_id=tank_id)
            tx.settle_tank(id=tank_id, state="idle")

    def conversation_closed(self, job_id: str) -> bool:
        conversation = self.conversation_for_job(job_id)
        return bool(conversation and conversation["state"] in (ARCHIVED, STOPPED, DONE))

    def _standalone_question_url(self, question_id: str) -> str | None:
        question = self.consultation_by_id(question_id)
        if question and (self.mailbox_question(question) or self.acceptance_question(question)):
            return f"/consultations/{quote(question_id, safe='')}"
        return None

    def session_url(
        self, job_id: str, session_id: str, question_id: str | None = None, event: int | None = None
    ) -> str:
        if question_id and (url := self._standalone_question_url(question_id)):
            return url
        conversation = self.conversation_for_job(job_id)
        if conversation is None:
            return conversation_url(job_id, session_id, question_id, event)
        query = {"session": session_id}
        if question_id:
            query["question"] = question_id
        if event:
            query["event"] = str(event)
        return f"/conversations/{quote(conversation['id'], safe='')}?{urlencode(query)}"

    def active_conversation_sessions(self, job_id: str) -> tuple[str, ...]:
        return tuple(row.id for row in self.q.active_conversation_sessions(job_id=job_id))

    @staticmethod
    def _conversation_allows_auto_close(mode: str, launch: dict[str, Any], *, runner_finish: bool) -> bool:
        # A director-controlled conversation cannot be retired by its runner or a PR outcome.
        if launch.get(_CONVERSATION_CONTROL_OPTION) or launch.get("options", {}).get(_CONVERSATION_CONTROL_OPTION):
            return False
        policy = conversation_policy(mode)
        bounded = bool(launch.get("bounded"))
        if runner_finish:
            return bounded or policy.standalone_finish
        return not bounded and policy.owns_worktree

    def conversation_allows_auto_close(self, job_id: str, mode: str, *, runner_finish: bool = False) -> bool:
        return self._conversation_allows_auto_close(
            mode, self.conversation_configuration(job_id) or {}, runner_finish=runner_finish,
        )

    def conversation_finish_request(self, job_id: str, session_id: str, *, parked: bool) -> dict[str, Any] | None:
        """Read a current finish receipt only if the conversation is still eligible to self-finish."""
        conversation = self.q.conversation_for_job(job_id=job_id)
        if conversation and self.conversation_allows_auto_close(job_id, conversation.mode, runner_finish=True):
            receipt = self.q.conversation_finish_request(session_id=session_id, parked=parked)
            return json.loads(receipt.body) if receipt else None
        return None

    def close_conversation(
        self,
        conversation_id: str,
        *,
        idle_sessions: tuple[str, ...] | None = None,
        auto_close_at: datetime | None = None,
        finished_head: str | None = None,
        summary: str = "",
        has_pending_mail: Callable[[str], bool] | None = None,
    ) -> bool:
        """Close once, rechecking durable blockers after the caller probes the runner(s)."""
        with self.q.transaction(mode="IMMEDIATE") as tx:
            conversation = tx.conversation(id=conversation_id)
            if conversation is None:
                raise ValueError(f"there is no conversation {conversation_id}")
            job_id = conversation.job_id
            if conversation.state in (ARCHIVED, STOPPED, DONE):
                if idle_sessions is None and auto_close_at is None:
                    tx.cancel_job_agent_wakes(job_id=job_id)
                    tx.reject_job_agent_wake_messages(job_id=job_id)
                return False
            if idle_sessions is not None and (
                idle_sessions != tuple(row.id for row in tx.active_conversation_sessions(job_id=job_id))
                or tx.conversation_has_pending_input(job_id=job_id)
                or tx.conversation_has_pending_reply(job_id=job_id)
                or self.wq.pending_job_commands(job_id=job_id).fetchone()
                or (has_pending_mail is not None and has_pending_mail(job_id))
            ):
                return False
            if auto_close_at is not None:
                launch = self.conversation_configuration(job_id) or {}
                runner_finish = finished_head is not None
                if not self._conversation_allows_auto_close(conversation.mode, launch, runner_finish=runner_finish):
                    return False
                if runner_finish and (idle_sessions or conversation.state != "running"):
                    return False
                self_finish = runner_finish and not launch.get("bounded")
                # Standalone finish may retire timers. Explicit finish may retire a
                # discussion via finish_job, but the pending-reply fence above still applies.
                if (
                    idle_sessions is None
                    or (not self_finish and tx.has_pending_agent_wakes(job_id=job_id))
                    or tx.conversation_wake_pending(job_id=job_id).pending
                    or tx.conversation_has_pending_consultation(
                        job_id=job_id, include_discussing=finished_head is None
                    )
                    or tx.conversation_has_pending_repair(job_id=job_id)
                    or tx.conversation_has_unfinished_pulls(job_id=job_id)
                    or tx.conversation_has_open_children(job_id=job_id)
                ):
                    return False
                if idle_sessions:
                    close_session = idle_sessions[0]
                else:
                    # No live runner to probe. Only a head whose hibernation finished is known idle.
                    parked = tx.hibernated_conversation_head(job_id=job_id)
                    if parked is None or any(
                        trigger.source != DETACH_CONVERSATION_TRIGGER
                        for trigger in self.wq.pending_watch_triggers(watch_id=job_id).fetchall()
                    ):
                        return False
                    close_session = parked.id
                if finished_head is not None:
                    if close_session != finished_head or has_pending_mail is None:
                        return False
                    receipt = tx.conversation_finish_request(session_id=finished_head, parked=True)
                    if receipt is None:
                        return False
                    request = json.loads(receipt.body)
                    outcome = {
                        "reason": "implementer_finished" if self_finish else "helper_finished",
                        "command_id": request["command_id"],
                        "summary": request["summary"],
                    }
                else:
                    terminal = tx.terminal_owned_prs(job_id=job_id).fetchall()
                    if not any(not pr.acknowledged for pr in terminal):
                        return False
                    closed = [pr.pr_number for pr in terminal if pr.state == "closed"]
                    outcome = {
                        "reason": "owned_prs_terminal" if closed else "owned_prs_merged",
                        "merged_prs": [pr.pr_number for pr in terminal if pr.state == "merged"],
                    }
                    if closed:
                        outcome["closed_prs"] = closed
                tx.insert_event(
                    job_id=job_id,
                    session_id=close_session,
                    kind="conversation_auto_closed",
                    body=json.dumps(
                        {
                            "type": "conversation_auto_closed",
                            "conversation_id": conversation_id,
                            **outcome,
                            "recorded_at": auto_close_at.isoformat(),
                        }
                    ),
                )
            tx.cancel_job_agent_wakes(job_id=job_id)
            tx.reject_job_agent_wake_messages(job_id=job_id)
            self.finish_job(tx, job_id, summary=summary)
            tx.clear_conversation_wake(job_id=job_id)
            tx.set_conversation_reopen_prompt(job_id=job_id, prompt=None)
            tx.requeue_undelivered_conversation_repairs(job_id=job_id)
            tx.reject_queued_conversation_messages(job_id=job_id)
            tx.reject_queued_conversation_replies(job_id=job_id)
        self.submit_watch_trigger(job_id, source="console", reason="close conversation")
        return True

    def reopen_conversation(self, conversation_id: str, *, prompt: str | None = None) -> dict[str, Any]:
        """Reopen a conversation and optionally queue a one-off message for its next ready runner."""
        with self.q.transaction(mode="IMMEDIATE") as tx:
            conversation = self.conversation(conversation_id)
            if conversation is None:
                raise ValueError(f"there is no conversation {conversation_id}")
            self._reopen_conversation(tx, conversation, prompt)
            self._insert_watch_trigger(conversation["job_id"], "console", "reopen conversation")
        return self.conversation(conversation_id) or conversation

    @staticmethod
    def _reopen_conversation(tx: Queries, conversation: dict[str, Any], prompt: str | None = None) -> None:
        if conversation["state"] == ARCHIVED:
            raise ValueError("cannot reopen an archived conversation")
        job_id = conversation["job_id"]
        if conversation["state"] in (STOPPED, DONE):
            # Old PR outcomes must not close the conversation again after it has been reopened.
            tx.acknowledge_terminal_owned_prs(job_id=job_id)
        if prompt:
            tx.set_conversation_reopen_prompt(job_id=job_id, prompt=prompt)
        tx.set_job_state(job_id=job_id, state="running")

    def set_job_title(self, job_id: str, title: str) -> bool:
        title = normalize_job_title(title)
        with self.q.transaction(mode="IMMEDIATE") as tx:
            return bool(tx.set_job_title(job_id=job_id, title=title))

    def rename_job(self, job_id: str, title: object) -> str:
        """The director names a storm or conversation; the name is pinned so no automatic retitle replaces it."""
        title = normalize_job_title(title)
        if not self.job(job_id):
            raise LookupError(f"there is no storm or conversation {job_id}")
        with self.q.transaction(mode="IMMEDIATE") as tx:
            tx.set_owner_job_title(job_id=job_id, title=title, pinned=1)
        return title

    def set_job_starred(self, job_id: str, starred: bool) -> bool:
        """Star or unstar a storm or conversation for the sidebar; False when there is no such job."""
        with self.q.transaction(mode="IMMEDIATE") as tx:
            return bool(tx.set_job_starred(job_id=job_id, starred=int(starred)))

    def attach_conversation(self, conversation_id: str, storm_id: str | None) -> dict[str, Any]:
        return self.update_conversation(conversation_id, {"storm_id": storm_id})

    def update_conversation(self, conversation_id: str, patch: Any) -> dict[str, Any]:
        """Apply a display title and/or storm attachment atomically."""
        from firestorm.watch.commands import job_settings  # noqa: PLC0415 -- commands imports store peers

        if not isinstance(patch, dict) or not patch or patch.keys() - {"storm_id", "title", "title_pinned"}:
            raise ValueError("set title, title_pinned, or storm_id")
        title = normalize_job_title(patch["title"]) if "title" in patch else None
        pinned = patch.get("title_pinned", title is not None)
        if not isinstance(pinned, bool):
            raise ValueError("title_pinned must be true or false")
        storm_id = patch.get("storm_id")
        if storm_id is not None and (not isinstance(storm_id, str) or not storm_id.strip()):
            raise ValueError("set storm_id to a storm ID or null")
        with self.q.transaction(mode="IMMEDIATE") as tx:
            conversation = self.conversation(conversation_id)
            if conversation is None:
                raise ValueError(f"there is no conversation {conversation_id}")
            if storm_id is not None:
                storm = self.job(storm_id)
                if storm is None or self.conversation_for_job(storm_id) is not None or storm["state"] == ARCHIVED:
                    raise ValueError(f"there is no active storm {storm_id}")
                owner = (storm["project_forge"], storm["project"])
                if None in owner:
                    config = job_settings(self, storm_id)
                    owner = (config.forgejo_url.rstrip("/"), config.repo)
                if owner != (conversation["forge"], conversation["project"]):
                    raise ValueError("a conversation and its storm must belong to the same project")
            if "storm_id" in patch:
                tx.attach_conversation(id=conversation_id, storm_id=storm_id)
            if title is not None or "title_pinned" in patch:
                tx.set_owner_job_title(job_id=conversation["job_id"], title=title, pinned=int(pinned))
        if (
            "storm_id" in patch
            and storm_id is None
            and conversation["storm_id"]
            and not self.conversation_closed(conversation["job_id"])
        ):
            self.submit_watch_trigger(
                conversation["job_id"], source=DETACH_CONVERSATION_TRIGGER, reason="detached from storm"
            )
        return self.conversation(conversation_id)

    def console_sessions(self, job_id: str) -> list[dict[str, Any]]:
        return [_session_record(row) for row in self.q.job_sessions(job_id=job_id).fetchall()]

    def _record_retry(self, event_seq: int, session: SessionRow, session_id: str, event: dict[str, Any]) -> None:
        """One retry Pi started after a failed provider request, with the status and code that caused it."""
        message = str(event.get("errorMessage") or "")
        status = re.search(r"error \((\d{3})\)", message)
        code = None
        if "{" in message:
            try:
                body = json.loads(message[message.index("{") :])
                code = str(body["code"])[:120] if isinstance(body, dict) and body.get("code") is not None else None
            except ValueError:
                code = None

        def whole(key: str) -> int | None:
            return event[key] if type(event.get(key)) is int else None

        identity = self.q.session_agent_id(session_id=session_id)
        self.uq.record_provider_retry(
            event_seq=event_seq,
            job_id=session.job_id,
            activation_id=session_id,
            agent_id=identity.agent_id if identity else None,
            started_at=event.get("recorded_at") or session.started_at,
            attempt=whole("attempt"),
            max_attempts=whole("maxAttempts"),
            delay_ms=whole("delayMs"),
            status=int(status.group(1)) if status else None,
            code=code,
            message=message[:500],
        )

    def projects(self) -> list[dict[str, Any]]:
        """Every project agents can start in: each checkout added in the console, read as it is now.
        A checkout that can no longer be read is listed with why. Having zero projects or zero storms
        bound to a project is a valid state."""
        listed: dict[str, dict[str, Any]] = {}
        for row in self.q.project_checkouts().fetchall():
            stormfile_path = getattr(row, "stormfile_path", "") or ""
            try:
                project = describe(row.path, stormfile_path=stormfile_path)
            except ValueError as exc:
                project = {
                    "path": row.path,
                    "name": row.path,
                    "stormfile_path": stormfile_path,
                    "error": str(exc),
                }
            listed.setdefault(project["name"], project)
        return [listed[name] for name in sorted(listed)]

    def project(self, name: str) -> dict[str, Any] | None:
        return next((project for project in self.projects() if project["name"] == name), None)

    def add_project(self, *, path: str, stormfile_path: str = "") -> dict[str, Any]:
        """Add the checkout at `path` on this host as a project agents can start in."""
        project = describe(path, stormfile_path=stormfile_path)
        known = {row.path for row in self.q.project_checkouts().fetchall()}
        same = next(
            (other for other in self.projects() if other.get("path") in known and other["name"] == project["name"]),
            None,
        )
        if same is not None:
            raise ValueError(f"{project['name']} is already a project, from the checkout at {same['path']}")
        with self.db:
            self.q.add_project_checkout(path=project["path"], stormfile_path=project["stormfile_path"])
        return project

    def update_project_stormfile(self, *, path: str, stormfile_path: str) -> dict[str, Any]:
        """Update the repository-relative Stormfile path for a registered project checkout."""
        known = {row.path for row in self.q.project_checkouts().fetchall()}
        project = describe(path, stormfile_path=stormfile_path)
        if project["path"] not in known:
            raise ValueError(f"there is no registered project at {path}")
        with self.db:
            self.q.update_project_stormfile(path=project["path"], stormfile_path=project["stormfile_path"])
        return project

    def remove_project(self, *, path: str) -> None:
        """Unregister a project checkout by its stored host path."""
        raw = str(path or "").strip()
        known = {row.path for row in self.q.project_checkouts().fetchall()}
        if raw not in known:
            raise ValueError(f"there is no registered project at {raw}")
        with self.db:
            self.q.remove_project_checkout(path=raw)

    def backpressure(self, since: str) -> list[dict[str, Any]]:
        """Each job's provider backpressure since a time, by the status and code that caused it."""
        return [asdict(row) for row in self.uq.backpressure(since=since).fetchall()]

    def _record_rate_limit(self, event_seq: int, session: SessionRow, session_id: str, event: dict[str, Any]) -> None:
        """The provider's quota headers from one response, as Firestorm's Pi extension passed them on."""
        data = event["entry"].get("data") if isinstance(event["entry"].get("data"), dict) else {}
        raw_headers = data.get("headers")
        headers = (
            {key.lower(): str(value)[:200] for key, value in raw_headers.items()}
            if isinstance(raw_headers, dict)
            else {}
        )

        def number(name: str, kind: type) -> Any:
            try:
                return kind(float(headers[name])) if name in headers else None
            except (OverflowError, ValueError):
                return None

        def flag(name: str) -> int | None:
            return {"true": 1, "false": 0}.get(headers.get(name, "").lower())

        def reset(window: str) -> str | None:
            at = number(f"x-codex-{window}-reset-at", int)
            try:
                if at is not None:
                    return datetime.fromtimestamp(at, timezone.utc).isoformat(timespec="seconds")
                if (after := number(f"x-codex-{window}-reset-after-seconds", int)) is not None:
                    recorded = datetime.fromisoformat(event.get("recorded_at") or session.started_at)
                    return (recorded + timedelta(seconds=after)).astimezone(timezone.utc).isoformat(timespec="seconds")
            except (OSError, OverflowError, ValueError):
                pass  # Malformed provider headers must not pin the durable cursor.
            return None

        identity = self.q.session_agent_id(session_id=session_id)
        self.uq.record_rate_limit_sample(
            event_seq=event_seq,
            job_id=session.job_id,
            activation_id=session_id,
            agent_id=identity.agent_id if identity else None,
            recorded_at=event.get("recorded_at") or session.started_at,
            status=data.get("status") if type(data.get("status")) is int else None,
            primary_used_percent=number("x-codex-primary-used-percent", float),
            primary_window_minutes=number("x-codex-primary-window-minutes", int),
            primary_resets_at=reset("primary"),
            secondary_used_percent=number("x-codex-secondary-used-percent", float),
            secondary_window_minutes=number("x-codex-secondary-window-minutes", int),
            secondary_resets_at=reset("secondary"),
            credits_has=flag("x-codex-credits-has-credits"),
            credits_unlimited=flag("x-codex-credits-unlimited"),
            credits_balance=number("x-codex-credits-balance", float),
            headers=json.dumps(headers, sort_keys=True),
        )

    def latest_quota(self) -> dict[str, Any] | None:
        """The provider's most recent quota reading, as a response's headers gave it."""
        row = self.uq.latest_rate_limit_sample()
        return asdict(row) if row else None

    def record_quota_samples(self, sampled_at: str, providers: list[dict[str, Any]]) -> int:
        """Keep one pi-usage reading of every provider; returns how many providers it recorded."""
        recorded = 0
        with self.db:
            for provider in providers:
                sample_id = self.uq.record_quota_sample(
                    sampled_at=sampled_at,
                    provider=str(provider["provider"]),
                    family=str(provider.get("family") or provider["provider"]),
                    account=_text_or_none(provider.get("account")),
                    plan=_text_or_none(provider.get("plan")),
                    error=_text_or_none(provider.get("error")),
                    details=json.dumps(provider.get("details") or []),
                )
                for window in provider.get("windows") or []:
                    self.uq.record_quota_window(
                        sample_id=sample_id,
                        window_id=_text_or_none(window.get("id")),
                        label=str(window["label"]),
                        window_group=_text_or_none(window.get("group")),
                        used_percent=float(window["used_percent"]),
                        resets_at=_text_or_none(window.get("resets_at")),
                    )
                for balance in provider.get("balances") or []:
                    self.uq.record_quota_balance(
                        sample_id=sample_id,
                        label=str(balance["label"]),
                        amount=float(balance["amount"]),
                        currency=str(balance["currency"]),
                    )
                recorded += 1
        return recorded

    def latest_quota_samples(self) -> list[dict[str, Any]]:
        """Each provider's most recent pi-usage reading: its windows, balances, plan or error."""
        return [
            {
                **asdict(row),
                "details": json.loads(row.details),
                "windows": json.loads(row.windows),
                "balances": json.loads(row.balances),
            }
            for row in self.uq.latest_quota_samples().fetchall()
        ]

    def usage_credits(self, since: str) -> list[dict[str, Any]]:
        """Each job's model calls by model since a time, with their tokens and their credits."""
        return [asdict(row) for row in self.uq.usage_credits(since=since).fetchall()]

    def set_live_activity(self, session_id: str, after_sequence: int, activity: dict[str, str]) -> None:
        self._live_activity[session_id] = (after_sequence, activity)

    def clear_live_activity(self, session_id: str) -> None:
        self._live_activity.pop(session_id, None)

    def _latest_event_activity(self, session_id: str, *, live: bool) -> dict[str, str] | None:
        if live and (snapshot := self._live_activity.get(session_id)):
            row = self.q.session(id=session_id)
            # A late frame cannot overtake a newer milestone (including one
            # ingested by another process), or get ahead of journal catchup.
            if row and row.runner_cursor == snapshot[0]:
                return snapshot[1]
        rows = self.q.recent_activity_events(session_id=session_id, kinds=json.dumps(list(ACTIVITY_EVENTS))).limit(32)
        for row in rows.fetchall():
            event = {
                "type": row.kind,
                "message": {"role": row.role},
                "assistantMessageEvent": {"type": row.delta_type},
                "toolName": row.tool_name,
                "willRetry": row.will_retry,
                "model_error_sequence": row.model_error_sequence,
            }
            if (activity := activity_for_event(event)) is not None:
                return activity
        return None

    def session_activity(self, session_id: str, status: str, *, include_since: bool = True) -> dict[str, str]:
        """Project recent activity without exposing request or transcript contents."""
        if status in {"hibernating", "hibernated"}:
            return {"phase": status, "label": status.title()}
        if status == "unknown":
            return {"phase": "unknown", "label": "Runner state unknown"}
        activity = self._latest_event_activity(session_id, live=status == "running")
        if activity is not None:
            if status == "archived" and activity["phase"] != "failed":
                return {"phase": "archived", "label": "Archived"}
            if status == "running" and activity["phase"] == "idle":
                hibernation = self.q.conversation_hibernation(session_id=session_id)
                if hibernation and hibernation.blocked_reason:
                    # Clients use the semantic idle phase to detect a completed turn.
                    activity = {**activity, "hibernation_blocker": hibernation.blocked_reason}
            if (
                include_since
                and activity["phase"] not in {"idle", "failed"}
                and (since := self._working_since(session_id))
            ):
                activity = {**activity, "since": since}
            return activity
        return (
            {"phase": "archived", "label": "Archived"}
            if status == "archived"
            else {"phase": "starting", "label": "Starting runner"}
        )

    def _working_since(self, session_id: str) -> str | None:
        """When the agent's current stretch of work began: the first `agent_start` since it last
        settled, through retries and tool calls. None while it is settled."""
        row = self.q.working_since(session_id=session_id)
        if not row or not row.at:
            return None
        at = row.at
        # created_at is SQLite's UTC "YYYY-MM-DD HH:MM:SS"; recorded_at is already ISO 8601.
        return at if "T" in at else at.replace(" ", "T") + "Z"

    def console_sessions_with_activity(self, job_id: str) -> list[dict[str, Any]]:
        """Return live session state and the timestamp of each last durable event."""
        sessions = []
        for source in self.q.job_sessions_with_activity(job_id=job_id).fetchall():
            row = _session_record(source)
            activity = (
                self.session_activity(row["id"], row["status"])
                if row["status"] == "running"
                else {"phase": row["status"], "label": row["status"].title()}
            )
            question = self.consultation_for_session(row["id"])
            question_state = question["state"] if question else None
            activity = display_activity(activity, question_state=question_state)
            sessions.append({**row, "activity": activity, "question_wait_state": question_state})
        return sessions

    def console_session(self, session_id: str) -> dict[str, Any] | None:
        row = self.q.session(id=session_id)
        return _session_record(row) if row else None

    def first_running_session(self, job_id: str) -> dict[str, Any] | None:
        row = self.q.first_running_session(job_id=job_id)
        return asdict(row) if row else None

    def resolve_session(self, job_id: str, ref: str | None, event: int | None = None) -> str | None:
        """The session a link names: by its id, or by its agent's name or id. A name covers every
        activation of the agent: a linked message picks the one that holds it, otherwise the newest."""
        if not ref:
            return None
        row = self.q.session_in_job(id=ref, job_id=job_id)
        if row:
            return row.id
        if event:
            row = self.q.agent_session_holding_event(job_id=job_id, agent=ref, seq=event)
            if row:
                return row.id
        row = self.q.newest_agent_session(job_id=job_id, agent=ref)
        return row.id if row else None

    def artifact(self, artifact_id: str) -> dict[str, Any] | None:
        row = self.q.artifact(id=artifact_id)
        return asdict(row) if row else None

    def last_asked_owner(self, job_id: str, item: str) -> datetime | None:
        """When the job last asked the director about this plan item, even if the question expired."""
        row = self.q.plan_item_last_asked(job_id=job_id, plan_ref=f"plan:{item}")
        if row is None or not row.asked_at:
            return None
        return datetime.fromisoformat(row.asked_at).replace(tzinfo=timezone.utc)

    def consultation(self, job_id: str) -> dict[str, Any] | None:
        row = self.q.active_job_consultation(job_id=job_id)
        return asdict(row) if row else None

    def consultation_for_session(self, session_id: str, *, agent_only: bool = False) -> dict[str, Any] | None:
        row = self.q.active_session_consultation(session_id=session_id, agent_only=agent_only)
        return asdict(row) if row else None

    def recent_owner_consultation_decisions(self, job_id: str, *, limit: int = 8) -> list[dict[str, Any]]:
        """Bounded owner decisions for planning, without transcript access."""
        decisions = []
        for row in self.q.recent_owner_consultation_decisions(job_id=job_id, limit=limit).fetchall():
            record = asdict(row)
            decisions.append(
                {
                    "consultation_id": record["consultation_id"],
                    "task_ref": record["task_ref"],
                    "state": record["state"],
                    "kind": record["kind"],
                    "question_revision": record["question_revision"],
                    "option": record["option"] or "",
                    "message": record["message"] or "",
                    "decided_at": record["created_at"],
                }
            )
        return decisions

    def director_directives(self, job_id: str, limit: int = 12) -> list[dict[str, str]]:
        """Recent director chat and applied owner responses for this storm, oldest first."""
        if limit <= 0:
            return []
        limit = min(limit, 50)
        directives = [
            {"kind": "chat", "text": row.message, "at": row.spoken_at or "", "session_id": row.session_id}
            for row in self.q.director_chat_messages(job_id=job_id, limit=limit).fetchall()
        ]
        decisions = self.q.director_consultation_directions(job_id=job_id, limit=limit).fetchall()
        for row in reversed(decisions):
            text = "\n".join(part for part in (row.option_label, row.message) if isinstance(part, str) and part.strip())
            if text:
                directives.append(
                    {"kind": "consultation", "text": text, "at": row.created_at, "session_id": row.session_id}
                )
        return sorted(directives, key=lambda directive: directive["at"])[-limit:]

    def mailbox_consultation(self, message: dict[str, Any]) -> str:
        """Idempotent host fallback when an actor cannot receive its failure notice.

        Unlike actor-authored questions this must work after its runner has disappeared.
        The job remains the owner of the incident; an empty session names a job-only question.
        """
        message_id = message["id"]
        # Reuse questions already committed by an older host, even if dispatch
        # did not commit the corresponding failure-handled marker before restart.
        legacy_id = MAILBOX_SCOPE_PREFIX + message_id
        if self.consultation_by_id(legacy_id):
            return legacy_id
        # Message IDs are opaque and can include URL delimiters. Keep the question
        # in a separate namespace so a legacy raw ID cannot shadow a new one.
        cid = MAILBOX_CONSULTATION_PREFIX + hashlib.sha256(message_id.encode()).hexdigest()
        if self.consultation_by_id(cid):
            return cid
        job_id = message["from_actor"]
        if not self.job(job_id):
            job_id = message["to_actor"]
        sessions = self.q.job_sessions(job_id=job_id).fetchall()
        session_id = sessions[0].id if sessions else ""
        title = "Actor mailbox delivery failed"
        question = f"Message {message_id} from {message['from_actor']} to {message['to_actor']} failed: {message['dead_letter_reason']}. The sender is absent or failed."
        content = {
            "title": title,
            "question": question,
            "decision_needed": "Acknowledge the failed delivery and release this incident's owner hold.",
            "understanding": "The host tried sender-first recovery before asking a human. No failed input is resent.",
            "options": json.dumps(
                [
                    {
                        "id": "acknowledge",
                        "label": "Acknowledge the failed delivery",
                        "consequence": "Record this incident as handled and release its owner hold, without resending the message.",
                        "recommended": True,
                    }
                ]
            ),
            "unresolved_reason": "The sender cannot handle its delivery failure.",
            "evidence_refs": json.dumps([f"actor_message:{message_id}"]),
            "blocked_scope": MAILBOX_SCOPE_PREFIX + message["correlation_id"],
            "independent_work": "[]",
            "affected_assignments": "[]",
        }
        with self.q.transaction(mode="IMMEDIATE"):
            self.q.open_consultation(
                id=cid, job_id=job_id, session_id=session_id, state="awaiting_owner", revision=1, **content
            )
            self.q.insert_consultation_message(
                id=cid,
                consultation_id=cid,
                revision=1,
                role="host",
                kind="question",
                body=json.dumps(content),
                idempotency_key=cid,
            )
            self.q.notify_owner_of_question(id=cid, consultation_id=cid, revision=1)
            self.q.job_needs_owner(job_id=job_id)
            self.wake_parent_consultation(
                self.q, job_id, cid, 1, title, content["decision_needed"], json.loads(content["options"]),
            )
        return cid

    @staticmethod
    def mailbox_question(c: dict[str, Any]) -> bool:
        return c["blocked_scope"].startswith(MAILBOX_SCOPE_PREFIX) and c["id"].startswith(
            (MAILBOX_CONSULTATION_PREFIX, MAILBOX_SCOPE_PREFIX)
        )

    def _answer_mailbox(
        self, c: dict[str, Any], *, key: str, message: str, option_id: str | None, ignore: bool, answered_by: str
    ) -> dict[str, Any]:
        """Host-owned acknowledgement: record a decision, never queue a runner reply."""
        body = {"message": message, "option_id": option_id, "ignore": ignore, "answered_by": answered_by}
        role = "owner" if answered_by == "director" else DELEGATED_ANSWER_NAMESPACE
        prior = next((r for r in self.consultation_messages(c["id"]) if r["idempotency_key"] == key), None)
        if prior:
            saved = json.loads(prior["body"])
            saved.setdefault("answered_by", "director")
            if prior["role"] != role or saved != body:
                raise ValueError("idempotency key reused with a different mailbox answer")
            return {"consultation_id": c["id"], "state": c["state"], "duplicate": True}
        if c["state"] not in CONSULTATION_WAITING_STATES:
            raise ValueError(f"consultation is {c['state']}, not awaiting a response")
        if option_id and option_id not in {o["id"] for o in json.loads(c["options"])}:
            raise ValueError("option is not part of the current consultation revision")
        if not (ignore or option_id or message):
            raise ValueError("reply requires option_id, message, or ignore=True")
        state = (
            advance_consultation(c["state"], "owner_ignore")
            if ignore
            else advance_consultation(advance_consultation(c["state"], "structured_option"), "assignments_acknowledged")
        )
        self.q.insert_consultation_message(
            id=str(uuid.uuid4()),
            consultation_id=c["id"],
            revision=c["revision"],
            role=role,
            kind="ignored" if ignore else "option" if option_id else "reply",
            body=json.dumps(body, sort_keys=True),
            idempotency_key=key,
        )
        self.q.decide_consultation(
            id=c["id"],
            state=state,
            decision_revision=c["decision_revision"] + 1,
            decision=json.dumps(
                {
                    "kind": "mailbox_acknowledgement",
                    "answered_by": answered_by,
                    "message": message,
                    "option_id": option_id,
                    "ignored": ignore,
                    "revision": c["decision_revision"] + 1,
                }
            ),
        )
        self.q.record_consultation_event(
            job_id=c["job_id"],
            session_id=c["session_id"],
            body=json.dumps(
                {
                    "type": "consultation",
                    "consultation_id": c["id"],
                    "state": state,
                    "revision": c["revision"],
                }
            ),
        )
        self._record_consultation_answer(c, state, option_id, answered_by)
        self.retire_question_notification(c["id"], c["revision"])
        self.q.resume_job_from_owner(job_id=c["job_id"])
        return {"consultation_id": c["id"], "state": state, "duplicate": False}

    def consultation_by_id(self, consultation_id: str) -> dict[str, Any] | None:
        row = self.q.consultation(id=consultation_id)
        return asdict(row) if row else None

    @staticmethod
    def consultation_decision(raw: str | None) -> dict[str, Any] | None:
        decision = json.loads(raw or "{}")
        return {"answered_by": "director", **decision} if decision else None

    def list_consultations(
        self, *, job_id: str | None = None, state: str | None = None, limit: int = 20,
        parent_job_id: str | None = None, subtree: bool = False, include_discussing: bool = False,
        allowed_jobs: set[str] | None = None,
    ) -> list[dict[str, Any]]:
        if subtree and parent_job_id is None:
            raise ValueError("subtree requires parent_job_id")
        if parent_job_id is not None and self.job(parent_job_id) is None:
            raise ValueError(f"no such parent job: {parent_job_id}")
        if (include_discussing or parent_job_id is not None) and state is None:
            state = "awaiting_owner"
        rows = self.q.list_consultations(
            job_id=job_id, state=state, limit=max(1, min(limit, 100)), parent_job_id=parent_job_id,
            subtree=subtree, include_discussing=include_discussing,
            allowed_jobs=json.dumps(sorted(allowed_jobs)) if allowed_jobs is not None else None,
        ).fetchall()
        return [
            {
                "id": r.id,
                "job_id": r.job_id,
                "session_id": r.session_id,
                "state": r.state,
                "revision": r.revision,
                "title": r.title,
                "question": r.question,
                "decision_needed": r.decision_needed,
                "blocked_scope": r.blocked_scope,
                "evidence_refs": json.loads(r.evidence_refs),
                "options": json.loads(r.options),
                "decision": self.consultation_decision(r.decision),
                "decision_revision": r.decision_revision,
            }
            for r in rows
        ]

    def consultation_detail(self, consultation_id: str) -> dict[str, Any] | None:
        row = self.consultation_by_id(consultation_id)
        if row is None:
            return None
        return {
            **row,
            "options": json.loads(row["options"]),
            "evidence_refs": json.loads(row["evidence_refs"]),
            "independent_work": json.loads(row["independent_work"]),
            "affected_assignments": json.loads(row["affected_assignments"]),
            "decision": self.consultation_decision(row["decision"]),
            "messages": self.consultation_messages(consultation_id),
        }

    def answer_consultation_durable(
        self,
        *,
        job_id: str,
        consultation_id: str,
        expected_revision: int,
        key: str,
        option_id: str | None = None,
        message: str = "",
        ignore: bool = False,
        attachments: list[dict[str, Any]] | None = None,
        answered_by: str = "director",
    ) -> dict[str, Any]:
        """Record an Apex/owner consultation option, free-text reply, or dismissal for outbox delivery."""
        delegated = delegated_answer_job(answered_by) is not None
        if answered_by != "director" and not delegated:
            raise ValueError("invalid consultation answer provenance")
        role = DELEGATED_ANSWER_NAMESPACE if delegated else "owner"
        msg = message.strip()
        attachments = attachments or []
        with self.q.transaction(mode="IMMEDIATE"):
            c = self.consultation_by_id(consultation_id)
            if not c or c["job_id"] != job_id:
                raise ValueError("consultation does not exist for this job")
            if expected_revision != c["revision"]:
                raise ValueError(f"stale consultation revision; current revision is {c['revision']}")
            terminal_dismissal = ignore and self.job(job_id)["state"] in TERMINATED_JOBS
            if delegated and c["state"] == "discussing" and not terminal_dismissal and any(
                m["role"] == "owner" and m["kind"] in {"reply", "option"} and m["revision"] == c["revision"]
                for m in self.consultation_messages(consultation_id)
            ):
                raise ValueError("this revision is in active discussion with the director")
            if self.mailbox_question(c):
                if attachments:
                    raise ValueError("mailbox incidents take owner decisions without attachments")
                return self._answer_mailbox(
                    c, key=key, message=msg, option_id=option_id, ignore=ignore, answered_by=answered_by,
                )
            circuit = self.q.pr_repair_circuit_for_consultation(consultation_id=consultation_id)
            acceptance = self.acceptance_question(c)
            if attachments and (circuit or acceptance):
                raise ValueError("system consultations do not take attachments")
            if ignore and c["state"] == "ignored":
                return {"consultation_id": consultation_id, "state": "ignored", "duplicate": True}
            if not ignore and (prior := self.q.reply(idempotency_key=key)):
                if (
                    prior.consultation_id != consultation_id
                    or prior.message != message
                    or json.loads(prior.attachments) != attachments
                ):
                    raise ValueError("idempotency key was reused with a different consultation reply")
                return {
                    "consultation_id": consultation_id,
                    "state": c["state"],
                    "status": prior.status,
                    "duplicate": True,
                }
            if c["state"] == "expired":
                raise ValueError("this question expired while awaiting an owner response")
            if c["state"] not in CONSULTATION_WAITING_STATES:
                raise ValueError(f"consultation is {c['state']}, not awaiting a response")
            if not (circuit or acceptance or terminal_dismissal) and self.conversation_closed(job_id):
                raise ValueError("this conversation is closed")
            dec_rev = c["decision_revision"]
            decision = {"answered_by": answered_by, "question_revision": c["revision"]}
            if ignore:
                decision.update(kind="ignored", owner_message=msg)
                state = advance_consultation(c["state"], "owner_ignore")
                self.q.insert_consultation_message(
                    id=str(uuid.uuid4()), consultation_id=c["id"], revision=c["revision"], role=role,
                    kind="ignored", body=json.dumps({"message": msg, "answered_by": answered_by}),
                    idempotency_key=key,
                )
                speaker = delegated_answer_attribution(answered_by) or "Owner"
                if not circuit and not terminal_dismissal:
                    self.q.queue_reply_once(
                        idempotency_key=f"ignore:{consultation_id}",
                        consultation_id=consultation_id,
                        message=f"{speaker} replied without choosing an option:\n{msg}"
                        if msg
                        else f"{speaker} dismissed this question without selecting an answer.",
                    )
            elif option_id:
                options = json.loads(c["options"])
                option = next((o for o in options if o["id"] == option_id), None)
                if not option:
                    raise ValueError("option is not part of the current consultation revision")
                if acceptance and option_id == "clarify" and not msg:
                    raise ValueError("A nonblank owner note is required to save a clarification.")
                state = advance_consultation(
                    advance_consultation(c["state"], "structured_option"), "assignments_acknowledged"
                )
                dec_rev = c["decision_revision"] + 1
                decision.update({
                    "revision": dec_rev,
                    "kind": "option",
                    "option_id": option_id,
                    "question_revision": c["revision"],
                    "owner_message": msg,
                    "selected_option": option,
                    "authorized_action": option["label"],
                    "superseded_assumption": c["understanding"],
                    "remaining_constraints": c["blocked_scope"],
                    "affected_assignments": json.loads(c["affected_assignments"]),
                })
                self.q.queue_reply(
                    idempotency_key=key,
                    consultation_id=c["id"],
                    message=message,
                    attachments=json.dumps(attachments),
                )
                self.q.insert_consultation_message(
                    id=str(uuid.uuid4()),
                    consultation_id=c["id"],
                    revision=c["revision"],
                    role=role,
                    kind="option",
                    body=json.dumps({"message": msg, "option": option, "answered_by": answered_by}),
                    idempotency_key=key,
                )
            else:
                if circuit:
                    raise ValueError("choose a structured option for a review-repair circuit")
                if not msg:
                    raise ValueError("reply requires option_id, message, or ignore=True")
                state = advance_consultation(c["state"], "owner_reply")
                self.q.queue_reply(
                    idempotency_key=key,
                    consultation_id=c["id"],
                    message=message,
                    attachments=json.dumps(attachments),
                )
                self.q.insert_consultation_message(
                    id=str(uuid.uuid4()),
                    consultation_id=c["id"],
                    revision=c["revision"],
                    role=role,
                    kind="reply",
                    body=json.dumps({"message": message, "attachments": attachments, "answered_by": answered_by}),
                    idempotency_key=key,
                )
                decision.update(kind="reply", owner_message=msg)
            self.q.decide_consultation(
                state=state, decision=json.dumps(decision), decision_revision=dec_rev, id=c["id"]
            )
            if circuit and option_id and not ignore:
                self._apply_review_repair_option(circuit, option_id)
                self.q.set_reply_status(status="accepted", idempotency_key=key)
            self._record_consultation_answer(c, state, option_id, answered_by)
            self.retire_question_notification(c["id"], c["revision"])
            self.q.resume_job_from_owner(job_id=job_id)
        return {
            "consultation_id": consultation_id,
            "state": state,
            "decision_revision": dec_rev,
            "duplicate": False,
            "host_owned": bool(circuit),  # Applying a circuit decision can clear its association.
        }

    def _record_consultation_answer(
        self, c: dict[str, Any], state: str, option_id: str | None, answered_by: str,
    ) -> None:
        updated = self.consultation_by_id(c["id"])
        self.q.record_consultation_event(
            job_id=c["job_id"], session_id=c["session_id"],
            body=json.dumps({
                "type": "consultation", "consultation_id": c["id"], "revision": c["revision"],
                "state": state, "option_id": option_id, "answered_by": answered_by,
                "decision": self.consultation_decision(updated["decision"]),
                "decision_revision": updated["decision_revision"],
            }),
        )

    def claim_consultation_reply(self, session_id: str, key: str) -> dict[str, Any] | None:
        """Serialize the send claim against parking, withdrawal and outbox handoff."""
        with self.q.transaction(mode="IMMEDIATE") as tx:
            session = tx.session(id=session_id)
            if not session or session.status != "running" or self.conversation_closed(session.job_id):
                return None
            reply = next((r for r in tx.deliverable_replies(session_id=session_id) if r.idempotency_key == key), None)
            if not reply:
                return None
            c = self.consultation_by_id(reply.consultation_id)
            if c["state"] in {"response_queued", "delivering"} and tx.job(id=c["job_id"]).state in TERMINATED_JOBS:
                return None
            if c["state"] == "response_queued":
                c["state"] = advance_consultation(c["state"], "delivery_started")
                tx.move_consultation(id=c["id"], state=c["state"])
            tx.bind_reply_delivery(idempotency_key=key, session_id=session_id)
            if root := self.envelopes.cause(f"consultation:{c['id']}"):
                self.envelopes.link(input_cause(session_id, key), root)
            return c

    def finish_consultation_reply(self, session_id: str, key: str, status: str) -> bool:
        """Apply a runner receipt only if its send claim survived the outbox sweep."""
        with self.q.transaction(mode="IMMEDIATE") as tx:
            if not tx.finish_consultation_reply_delivery(idempotency_key=key, session_id=session_id, status=status):
                return False
            reply = tx.reply(idempotency_key=key)
            c = self.consultation_by_id(reply.consultation_id)
            if c["state"] == "delivering":
                if status == "accepted":
                    tx.move_consultation(id=c["id"], state=advance_consultation(c["state"], "delivery_accepted"))
                elif status == "rejected":
                    self._retire_consultation_delivery(c, "The receiving runner rejected the reply.")
            tx.resume_job_from_owner(job_id=c["job_id"])
            return True

    def _retire_consultation_delivery(self, c: dict[str, Any], reason: str) -> None:
        """Retain the owner's answer and original routing history without replaying it."""
        state = advance_consultation(c["state"], "question_superseded")
        self.q.move_consultation(id=c["id"], state=state)
        self.q.cancel_orphaned_consultation_replies(consultation_id=c["id"])
        self.retire_question_notification(c["id"], c["revision"])
        self.q.record_consultation_event(
            job_id=c["job_id"],
            session_id=c["session_id"],
            body=json.dumps(
                {
                    "type": "consultation",
                    "consultation_id": c["id"],
                    "revision": c["revision"],
                    "state": state,
                    "reason": reason,
                }
            ),
        )

    def settle_owner_waits(self) -> None:
        """Retire replies with no remaining route, then recover jobs with no owner work."""
        # Keep selection and retirement atomic against reply claims and queued chat handoffs.
        with self.q.transaction(mode="IMMEDIATE") as tx:
            for row in tx.orphaned_consultation_deliveries().fetchall():
                self._retire_consultation_delivery(asdict(row), "The saved reply has no remaining delivery route.")
            for row in tx.owner_held_jobs().fetchall():
                tx.resume_job_from_owner(job_id=row.id)

    def supersede_agent_question(
        self, consultation_id: str, expected_revision: int, reason: str, *, source_session: str | None = None
    ) -> dict[str, Any]:
        """Withdraw an obsolete question without sending another turn to the agent."""
        if type(expected_revision) is not int or not isinstance(reason, str) or not 1 <= len(reason.strip()) <= 2000:
            raise ValueError("withdrawal requires the observed revision and a reason")
        with self.q.transaction(mode="IMMEDIATE") as tx:
            c = self.consultation_by_id(consultation_id)
            if not c or c["revision"] != expected_revision:
                raise ValueError("question revision is stale or unavailable")
            sid, job_id = c["session_id"], c["job_id"]
            if source_session is not None and not self.owns_agent_question(c, source_session):
                raise ValueError("consultation does not belong to this agent")
            if (
                self.acceptance_question(c)
                or self.mailbox_question(c)
                or tx.pr_repair_circuit_for_consultation(consultation_id=consultation_id)
            ):
                raise ValueError("only agent questions can be withdrawn here")
            if c["state"] == "superseded":
                return {"ok": True, "question_state": "superseded"}
            if c["state"] not in {
                "awaiting_lead",
                "awaiting_orchestrator",
                "awaiting_owner",
                "response_queued",
                "delivering",
                "discussing",
            }:
                raise ValueError(f"consultation is already {c['state']}")
            if tx.consultation_has_in_flight_reply(consultation_id=consultation_id):
                raise ValueError("consultation has a reply in flight; wait for its receipt")
            state = advance_consultation(c["state"], "question_superseded")
            tx.move_consultation(state=state, id=consultation_id)
            tx.cancel_queued_consultation_replies(consultation_id=consultation_id)
            self.retire_question_notification(consultation_id, expected_revision)
            tx.record_consultation_event(
                job_id=job_id,
                session_id=sid,
                body=json.dumps(
                    {
                        "type": "consultation",
                        "consultation_id": consultation_id,
                        "state": state,
                        "revision": expected_revision,
                        "reason": reason.strip(),
                        "withdrawn_by": source_session or "owner",
                    }
                ),
            )
            tx.resume_job_from_owner(job_id=job_id)
        return {"ok": True, "question_state": state}

    def owns_agent_question(self, c: dict[str, Any], session_id: str) -> bool:
        if (
            self.acceptance_question(c)
            or self.mailbox_question(c)
            or self.q.pr_repair_circuit_for_consultation(consultation_id=c["id"])
        ):
            return False
        if c["session_id"] == session_id:
            return True
        job_id = c["job_id"]
        successor = self.q.reload_successor(session_id=c["session_id"])
        if successor and successor.id == session_id:
            return True
        if not self.conversation_for_job(job_id):
            return False
        head = self.q.conversation_message_session(job_id=job_id)
        if not head or head.id != session_id:
            return False
        return self.q.parked_asker_handoff(job_id=job_id, asker_id=c["session_id"], session_id=session_id) is not None

    def unread_question_notification(self, consultation_id: str, revision: int) -> bool:
        return self.q.unread_question_notification(consultation_id=consultation_id, revision=revision) is not None

    def retire_question_notification(self, consultation_id: str, revision: int) -> None:
        self.q.retire_question_notification(consultation_id=consultation_id, revision=revision)

    def has_open_consultation_for_session(self, session_id: str) -> bool:
        return self.q.open_session_consultation(session_id=session_id) is not None

    def awaiting_owner_input_for_session(self, session_id: str) -> bool:
        return self.q.session_awaiting_owner_input(session_id=session_id) is not None

    def undriven_settled_sequence(self, session_id: str, runner_last_sequence: int) -> int | None:
        """Use event metadata only; never expose a transcript to dispatch."""
        session = self.q.session(id=session_id)
        if not session or session.runner_cursor < runner_last_sequence:
            return None
        row = self.q.last_settled_sequence(session_id=session_id)
        if not row or not row.sequence or row.model_error_sequence is not None:
            return None
        sequence = row.sequence
        input_after = self.q.input_after_sequence(session_id=session_id, sequence=sequence)
        return None if input_after else sequence

    def queue_continuation(self, session_id: str, settled_sequence: int) -> str:
        session = self.q.session(id=session_id)
        if not session or session.status != "running" or settled_sequence < 1:
            raise ValueError("continuation requires a live settled session")
        command_id = f"continue:{session_id}:{settled_sequence}"
        if len(command_id) > 128:
            raise ValueError("continuation command ID is too long")
        message = (
            f"Your {session.session_class} session for {session.task_ref} settled without submitting its result. "
            "Submit it now or report why it cannot finish."
        )
        with self.q.transaction(mode="IMMEDIATE"):
            self.q.queue_continuation(
                command_id=command_id, session_id=session_id, settled_sequence=settled_sequence, message=message
            )
            if root := self.envelopes.active_root(session_id):
                self.envelopes.link(input_cause(session_id, command_id), root)
        return command_id

    def continuation_commands(self, session_id: str) -> list[str]:
        """Every continuation ever queued for a session, so a caller can bound its nudges."""
        return [row.command_id for row in self.q.continuation_commands(session_id=session_id)]

    def pending_continuations(self, session_id: str) -> list[dict[str, Any]]:
        return [asdict(row) for row in self.q.pending_continuations(session_id=session_id).fetchall()]

    def job_repository(self, job_id: str) -> tuple[str, str] | None:
        """Resolve the registered (forge, project), including older detached conversations."""
        if conversation := self.conversation_for_job(job_id):
            return conversation["forge"].rstrip("/"), conversation["project"]
        if (job := self.job(job_id)) and job["project_forge"] and job["project"]:
            return job["project_forge"].rstrip("/"), job["project"]
        return None

    def original_assignment(self, job_id: str) -> str | None:
        row = self.q.original_assignment(job_id=job_id)
        return row.original_assignment if row else None

    def pr_original_assignment(self, repo: str, pr: int) -> dict[str, str] | None:
        row = self.q.pr_original_assignment(repo=repo, pr_number=pr)
        return asdict(row) if row else None

    def register_pr_ownership(
        self, repo: str, pr: PullRequest, owner_job_id: str, *, origin_task: int | None = None,
    ) -> str:
        """Claim a same-repository PR for a known job. `repo` includes the forge URL.

        The first claim fixes both the owner and the originating dispatch task, if any.
        The caller must prove the job created the PR or controls the head branch. Only
        verified collection of a task's new PR supplies `origin_task`, never a handoff.
        """
        job = self.job(owner_job_id)
        project = self.job_repository(owner_job_id)
        if (
            not job
            or not project
            or f"{project[0]}/{project[1]}" != repo
            or job["state"] == ARCHIVED
            or (pr.head_repo, pr.base_repo) != (project[1], project[1])
        ):
            raise ValueError("PR ownership needs a job and a head in the same registered repository")
        state = self._pr_state(pr)
        with self.q.transaction(mode="IMMEDIATE") as tx:
            tx.record_pr_owner(
                repo=repo,
                pr_number=pr.number,
                owner_job_id=owner_job_id,
                head_ref=pr.head_ref,
                base_ref=pr.base_ref,
                state=state,
                origin_task=0 if origin_task is None else origin_task,
            )
            owner = tx.pr_owner(repo=repo, pr_number=pr.number)
            if owner.owner_job_id != owner_job_id:
                raise ValueError(f"PR #{pr.number} is already owned by {owner.owner_job_id}")
            tx.update_owned_pr(
                repo=repo,
                pr_number=pr.number,
                head_ref=pr.head_ref,
                base_ref=pr.base_ref,
                head_sha=pr.head_sha,
                state=state,
            )
            if state != "open":
                self._clear_closed_pr_circuit(tx, repo, pr.number, state)
        return owner_job_id

    @staticmethod
    def _pr_state(pr: PullRequest) -> str:
        return "merged" if pr.merged else "open" if pr.state == "open" else "closed"

    def observe_owned_pr(
        self,
        repo: str,
        pr: PullRequest,
        *,
        watch_id: str | None = None,
        now: datetime | None = None,
    ) -> bool:
        """Persist ownership state and a terminal notice together, before auto-close can run."""
        state = self._pr_state(pr)
        with self.q.transaction(mode="IMMEDIATE") as tx:
            if state != "open":
                self._clear_closed_pr_circuit(tx, repo, pr.number, state)
            owner = tx.pr_owner(repo=repo, pr_number=pr.number)
            if not owner:
                return False
            tx.update_owned_pr(
                repo=repo,
                pr_number=pr.number,
                head_ref=pr.head_ref,
                base_ref=pr.base_ref,
                head_sha=pr.head_sha,
                state=state,
            )
            terminal = watch_id is not None and now is not None and state != "open"
            conversation = tx.conversation_for_job(job_id=owner.owner_job_id) if terminal else None
            # A closure receipt subsumes notices for a passive-close owner, or for a
            # bounded helper that has already handed back. Apex keeps the outcome as a notice.
            auto_close = False
            if conversation and not tx.conversation_has_unfinished_pulls(job_id=owner.owner_job_id):
                launch = self.conversation_configuration(owner.owner_job_id) or {}
                if launch.get("bounded"):
                    parked = tx.hibernated_conversation_head(job_id=owner.owner_job_id)
                    auto_close = bool(
                        parked and self.conversation_finish_request(owner.owner_job_id, parked.id, parked=True)
                    )
                else:
                    auto_close = self._conversation_allows_auto_close(conversation.mode, launch, runner_finish=False)
            if auto_close or (owner.state, owner.head_sha) != (state, pr.head_sha):
                for wake in tx.superseded_pr_wakes(
                    job_id=owner.owner_job_id,
                    repo=repo,
                    pr=pr.number,
                    state=state,
                    head_sha=pr.head_sha,
                    auto_close=int(auto_close),
                ).fetchall():
                    tx.cancel_retired_agent_wake(id=wake.id)
                    tx.retire_pr_wake_delivery(idempotency_key=AGENT_WAKE_MESSAGE_PREFIX + wake.id)
            if (
                conversation
                and not auto_close
                and watch_id is not None
                and now is not None
                and (not owner.merge_acknowledged or owner.state != state)
            ):
                verb = f"merged into {pr.base_ref}" if state == "merged" else "closed without merging"
                return self._insert_pr_status_wake(
                    tx,
                    repo,
                    pr,
                    owner.owner_job_id,
                    state,
                    f"{repo} PR #{pr.number} was {verb}.",
                    watch_id,
                    now,
                )
        return False

    def _clear_closed_pr_circuit(self, tx: Queries, repo: str, pr: int, state: str) -> None:
        circuit = tx.pr_repair_circuit(repo=repo, pr_number=pr)
        if circuit is None:
            return
        if circuit.consultation_id and (question := self.consultation_by_id(circuit.consultation_id)):
            if question["state"] in CONSULTATION_WAITING_STATES | {"response_queued", "delivering"}:
                self._retire_consultation_delivery(question, f"PR #{pr} was {state}.")
                tx.resume_job_from_owner(job_id=question["job_id"])
        tx.clear_pr_repair_circuit(repo=repo, pr_number=pr)

    @staticmethod
    def _pr_status_wake_id(repo: str, pr: PullRequest, event_kind: str) -> str:
        identity = json.dumps([repo, pr.number, pr.head_sha, event_kind])
        return "pr-status:" + str(uuid.uuid5(uuid.NAMESPACE_URL, identity))

    def has_pr_status_wake(self, repo: str, pr: PullRequest, event_kind: str) -> bool:
        return self.q.agent_wake(id=self._pr_status_wake_id(repo, pr, event_kind)) is not None

    def queue_pr_status_wake(
        self,
        repo: str,
        pr: PullRequest,
        summary: str,
        *,
        owner_job_id: str,
        watch_id: str,
        now: datetime,
        event_kind: str,
    ) -> bool:
        if event_kind not in {"ci_failure", "merge_conflict"}:
            raise ValueError("not an open PR status wake")
        with self.q.transaction(mode="IMMEDIATE") as tx:
            owner = tx.pr_owner(repo=repo, pr_number=pr.number)
            if (
                not owner
                or owner.owner_job_id != owner_job_id
                or owner.state != "open"
                or owner.head_sha != pr.head_sha
                or self._pr_state(pr) != "open"
            ):
                return False
            conversation = tx.conversation_for_job(job_id=owner_job_id)
            if not conversation or conversation.state not in ("running", PAUSED, "needs_owner"):
                return False
            if event_kind == "merge_conflict" and (
                pr.mergeable is not False or pr.wip
                or tx.outstanding_repair_on_head(repo=repo, pr=pr.number, head_sha=pr.head_sha)
            ):
                return False
            return self._insert_pr_status_wake(
                tx,
                repo,
                pr,
                owner.owner_job_id,
                event_kind,
                summary,
                watch_id,
                now,
            )

    def _insert_pr_status_wake(
        self,
        tx: Queries,
        repo: str,
        pr: PullRequest,
        job_id: str,
        event_kind: str,
        reason: str,
        watch_id: str,
        now: datetime,
    ) -> bool:
        forge = repo.removesuffix(f"/{pr.base_repo}")
        if not pr.head_sha or pr.head_repo != pr.base_repo or forge == repo:
            return False
        detail = {
            **location(forge, pr.base_repo, pr.number),
            **revision(pr),
            "watch_id": watch_id,
            "owner_job_id": job_id,
            "event_kind": event_kind,
        }
        return bool(
            tx.insert_pr_status_wake(
                id=self._pr_status_wake_id(repo, pr, event_kind),
                job_id=job_id,
                wake_at=now.astimezone(UTC).isoformat(),
                reason=reason,
                pr_status=json.dumps(detail),
            )
        )

    def record_pr_review_route(
        self,
        repo: str,
        publication: str,
        watch_id: str,
        revision: str,
        facts: dict[str, Any],
        decision: dict[str, Any],
        *,
        base_sha: str,
        validated_base_sha: str | None,
        requires_standing_target: bool,
        patch_base_sha: str | None = None,
        validation_pending: bool = False,
        policy: Any = None,
    ) -> bool:
        """Record a pending route, or record the final route and apply it atomically."""
        snapshot = {
            "owner_job_id": facts["owner_job_id"],
            "repo": repo,
            "pr_number": facts["pr"],
            "head_sha": facts["head_sha"],
            "branch": facts["head_ref"],
            "base_ref": facts["base_ref"],
            "base_sha": base_sha,
            "patch_base_sha": patch_base_sha,
            "validated_base_sha": validated_base_sha,
            "publication": publication,
        }
        if validation_pending:
            decision = {"action": "pending_validation", "snapshot": snapshot, "effect": decision}
        record = {
            "repo": repo, "publication": publication, "watch_id": watch_id, "policy_revision": revision,
            "requires_standing_target": requires_standing_target, "facts": json.dumps(facts, sort_keys=True),
            "decision": json.dumps(decision, sort_keys=True),
        }
        with self.q.transaction(mode="IMMEDIATE") as tx:
            conflict = publication.startswith(CONFLICT_REBASE_PREFIX)
            if conflict and (existing := tx.repair_decision(repo=repo, publication=publication)):
                if (
                    not facts.get("conflict_selection")
                    or (json.loads(existing.facts).get("conflict_selection") or {}).get("kind") not in (
                        None, "review_repair_v1",
                    )
                    or decision["action"] != "enqueue_repair" or validated_base_sha != base_sha
                    or not self._replace_unsent_legacy_conflict(tx, snapshot, record)
                ):
                    return False
            else:
                if conflict and tx.active_repair_on_branch(repo=repo, branch=facts["head_ref"]):
                    return False  # Do not consume this pair while an existing repair owns the branch.
                if not tx.record_repair_decision(**record):
                    return False
            # An unverified or incompatible publication cannot trip the repair circuit.
            if not validation_pending and validated_base_sha is not None:
                self._apply_pr_review_route(tx, snapshot, facts, decision, policy)
        return True

    def _replace_unsent_legacy_conflict(self, tx: Queries, snapshot: dict[str, Any], record: dict[str, Any]) -> bool:
        """Retire the old command under the pickup lock before applying a fresh selection."""
        owner = tx.pr_owner(repo=snapshot["repo"], pr_number=snapshot["pr_number"])
        if (
            not owner or owner.state != "open" or owner.owner_job_id != snapshot["owner_job_id"]
            or not self.is_pr_repair_owner(owner.owner_job_id)
        ):
            return False
        repair = tx.unsent_legacy_conflict_repair(**{
            key: value for key, value in snapshot.items() if key not in ("patch_base_sha", "validated_base_sha")
        })
        if repair is None or not tx.replace_legacy_conflict_decision(**record):
            return False
        if repair.message_key is not None:
            if not self._requeue_undelivered_pr_repair(tx, repair.message_key):
                raise RuntimeError("legacy conflict command changed under the pickup lock")
            self._record_repair_delivery(tx, repair.message_key, "observation", None, {}, None, "legacy_conflict_replaced")
        return True

    def finish_pending_review_route(
        self, snapshot: dict[str, Any], pending: str, facts: dict[str, Any], decision: dict[str, Any], *, policy: Any,
        recovered_facts: dict[str, Any] | None = None,
    ) -> None:
        """Replace a pending decision and apply its effect at most once."""
        with self.q.transaction(mode="IMMEDIATE") as tx:
            if not tx.finish_pending_review_route(
                repo=snapshot["repo"], publication=snapshot["publication"], pending=pending,
                recovered_facts=json.dumps(recovered_facts, sort_keys=True) if recovered_facts is not None else None,
                decision=json.dumps(decision, sort_keys=True),
            ):
                return
            if snapshot["validated_base_sha"] is not None:
                self._apply_pr_review_route(tx, snapshot, facts, decision, policy)

    def resume_pr_review_route(
        self,
        repo: str,
        pr: int,
        pending: str,
        *,
        facts: dict[str, Any],
        decision: dict[str, Any] | None,
        validated_base_sha: str | None,
        policy: Any,
    ) -> None:
        """Consume exactly the operator-authorized review; stale snapshots have no effect."""
        with self.q.transaction(mode="IMMEDIATE") as tx:
            if not tx.consume_pr_repair_resumption(repo=repo, pr_number=pr, repair=pending):
                return
            if decision is not None and validated_base_sha is not None:
                snapshot = json.loads(pending)["snapshot"]
                # Bind the resumed effect, not the immutable original verdict, to the new policy.
                pin = json.dumps({
                    "revision": facts["repair_revision"], "reference": facts["repair_step"],
                    "base_max_repairs": facts["base_max_repairs"],
                }, sort_keys=True)
                self._apply_pr_review_route(
                    tx, {**snapshot, "validated_base_sha": validated_base_sha}, facts, decision, policy, policy_pin=pin,
                )

    def _apply_pr_review_route(
        self,
        tx: Queries,
        snapshot: dict[str, Any],
        facts: dict[str, Any],
        decision: dict[str, Any],
        policy: Any,
        *,
        policy_pin: str | None = None,
    ) -> None:
        job_id, pr, repo = snapshot["owner_job_id"], snapshot["pr_number"], snapshot["repo"]
        owner = tx.pr_owner(repo=repo, pr_number=pr)
        if not owner or owner.owner_job_id != job_id or owner.state != "open" or not self.is_pr_repair_owner(job_id):
            return
        if decision["action"] == "enqueue_repair":
            if snapshot["publication"].startswith(CONFLICT_REBASE_PREFIX) or not self._review_repair_blocked(
                tx, facts, snapshot, policy,
            ):
                tx.enqueue_pr_repair(**snapshot, prompt=decision["prompt"], policy_pin=policy_pin)
        elif decision["action"] == "escalate_consultation":
            session = self._pr_repair_session(job_id, running=False)
            cid = str(uuid.uuid5(uuid.NAMESPACE_URL, f"firestorm:repair-limit:{repo}:{pr}:{facts['head_sha']}"))
            if session and not tx.consultation(id=cid):
                self._escalate_pr_repair(tx, cid, facts, decision["reason"], session.id)

    def is_pr_repair_owner(self, job_id: str) -> bool:
        # Supervised PRs have a separate task/minion lifecycle, not a conversation worktree.
        conversation = self.conversation_for_job(job_id)
        return bool(conversation and conversation_policy(conversation["mode"]).owns_worktree and conversation["state"] != ARCHIVED)

    def review_repair_circuit_open(self, repo: str, pr: int) -> bool:
        circuit = self.q.pr_repair_circuit(repo=repo, pr_number=pr)
        return bool(circuit and circuit.consultation_id)

    def _review_repair_blocked(
        self,
        tx: Queries,
        facts: dict[str, Any],
        snapshot: dict[str, Any],
        policy: Any,
    ) -> bool:
        """Offer fresh budget facts inside the transaction; never exceed the operator ceiling."""
        repo, pr = snapshot["repo"], snapshot["pr_number"]
        circuit = tx.pr_repair_circuit(repo=repo, pr_number=pr)
        if circuit and circuit.consultation_id:
            return True
        extra_rounds = circuit.extra_rounds if circuit else 0
        limit = facts.get("base_max_repairs", facts["max_repairs"]) + extra_rounds
        attempts = tx.repair_attempts(repo=repo, pr_number=pr).attempts
        return self._apply_review_repair_budget(tx, facts, snapshot, policy, attempts, limit, extra_rounds)

    def _apply_review_repair_budget(
        self, tx: Queries, facts: dict[str, Any], snapshot: dict[str, Any], policy: Any,
        attempts: int, limit: int, extra_rounds: int,
    ) -> bool:
        effect = repair_step(
            policy, "budget", repo=snapshot["repo"], pr=snapshot["pr_number"], attempts=attempts, limit=limit,
            extra_rounds=extra_rounds, summary=facts.get("summary", ""), body=facts.get("body", ""),
        )
        if effect == "allow":
            return attempts >= limit
        self._trip_repair_circuit(tx, facts, snapshot, effect, attempts, limit)
        return True

    def _trip_repair_circuit(
        self, tx: Queries, facts: dict[str, Any], snapshot: dict[str, Any], effect: Any, attempts: int, limit: int,
    ) -> bool:
        if not isinstance(effect, dict) or effect.keys() != {"reason", "extension"}:
            return False
        reason, extension = effect["reason"], effect["extension"]
        if (
            not isinstance(reason, str) or not reason.strip() or len(reason) > 32768
            or type(extension) is not int or not 1 <= extension <= max(0, attempts - limit) + 2
        ):
            return False
        repo, pr, job_id = snapshot["repo"], snapshot["pr_number"], snapshot["owner_job_id"]
        cid = str(uuid.uuid4())
        tx.trip_pr_repair_circuit(
            repo=repo,
            pr_number=pr,
            consultation_id=cid,
            repair=json.dumps({"circuit_id": cid, "snapshot": snapshot, "extension": extension}),
        )
        tx.cancel_circuit_repair_messages(repo=repo, pr_number=pr)
        tx.supersede_circuit_repairs(repo=repo, pr_number=pr)
        session = self._pr_repair_session(job_id, running=False)
        # A zero-round policy can trip before the owner has a receiver. The question
        # is still available to the director from the job and consultation lists.
        session_id = session.id if session else ""
        self._escalate_pr_repair(tx, cid, facts, reason, session_id, extension=extension)
        kind = "review_repair_circuit_open"
        forge, namespace, name = repo.rsplit("/", 2)
        pr_location = location(forge, f"{namespace}/{name}", pr)
        tx.insert_event(
            job_id=job_id,
            session_id=session_id,
            kind=kind,
            body=json.dumps(
                {
                    **pr_location,
                    "type": kind,
                    "repo": repo,  # Preserve the legacy, forge-qualified repair scope.
                    "project": pr_location["repo"],
                    "base_ref": snapshot["base_ref"],
                    "base_sha": snapshot["base_sha"],
                    "outcome": "blocked",
                    "action_required": True,
                    "reason": event_reason(
                        "circuit_open", "Automated repair budget exhausted" if attempts >= limit else "Paused by repair policy",
                    ),
                    "rounds_spent": attempts,
                    "round_limit": limit,
                    "head_sha": facts["head_sha"],
                    "review_url": facts["review_url"],
                    "consultation_id": cid,
                }
            ),
        )
        return True

    def _apply_review_repair_option(self, circuit: Any, option_id: str) -> None:
        """Apply a host-owned consultation option inside the transaction recording the answer."""
        if option_id == "extend":
            record = json.loads(circuit.repair)
            # Leave the snapshot for the publisher to validate and run its current policy
            # against, now that the effective limit includes the operator's extension.
            self.q.extend_pr_repair_circuit(consultation_id=circuit.consultation_id, extra_rounds=record["extension"])

    def consult_on_repeat_review_finding(
        self, *, repo: str, pr: int, job_id: str, session_id: str, match: dict[str, Any], withheld_body: str
    ) -> None:
        """Show the owner what matched and the complete verdict that was not posted."""
        head = match["head_sha"]
        cid = str(uuid.uuid5(uuid.NAMESPACE_URL, f"firestorm:review-oscillation:{repo}:{pr}:{head}"))
        with self.q.transaction(mode="IMMEDIATE") as tx:
            if tx.consultation(id=cid):
                return
            candidate, prior = match["candidate"], match["prior"]
            shared = ", ".join(match["shared_files"]) or "none"
            pr_url = f"{repo}/pulls/{pr}"
            review_id = match["prior_review_id"]
            details = {
                "title": f"Repeat review finding withheld on PR #{pr}",
                "question": (
                    f"The review watch withheld a change request ({match['similarity']:.2f} cosine; "
                    f"shared files: {shared[:500]}).\n\n"
                    f"Prior finding (review {review_id}, head {match['prior_head_sha'][:12]}):\n"
                    f"{prior['headline'][:500]}\n{prior['body_text'][:2400]}\n\n"
                    f"Candidate finding (head {head[:12]}):\n"
                    f"{candidate['headline'][:500]}\n{candidate['body_text'][:2400]}\n\n"
                    f"### Full withheld review\n\n{withheld_body}"
                ),
                "decision_needed": f"After reading the full review, are any findings still blockers on PR #{pr}?",
                "understanding": "A new head follows the prior finding; similarity cannot prove that the issue was fixed.",
                "unresolved_reason": "Posting the same finding could restart an unnecessary repair round.",
                "options": json.dumps([
                    {
                        "id": "approve",
                        "label": "Approve or merge in Forgejo only if all blockers are resolved and merge policy is met",
                        "consequence": "The candidate stays unpublished and no automatic repair starts.",
                        "recommended": False,
                    },
                    {
                        "id": "steer",
                        "label": "Leave the candidate withheld and direct the author or storm with fresh evidence",
                        "consequence": "No automatic repair starts; the director decides the next step.",
                        "recommended": True,
                    },
                    {
                        "id": "allow",
                        "label": "Verify the current head and post the still-valid finding yourself in Forgejo",
                        "consequence": "Firestorm records your decision without replaying the withheld verdict.",
                        "recommended": False,
                    },
                ]),
                "evidence_refs": json.dumps([pr_url]),
                "blocked_scope": f"pr:{pr}",
                "independent_work": "[]",
                "affected_assignments": "[]",
            }
            self._open_system_consultation(tx, cid, job_id, session_id, details)

    def pr_repair_session(self, job_id: str, *, running: bool = True) -> dict[str, Any] | None:
        row = self._pr_repair_session(job_id, running=running)
        return _session_record(row) if row else None

    def _pr_repair_session(self, job_id: str, *, running: bool = True) -> JobSessionsRow | None:
        return next(
            (
                session
                for session in self.q.job_sessions(job_id=job_id).fetchall()
                if self._pr_repair_receiver(session, job_id) and (not running or session.status == "running")
            ),
            None,
        )

    @staticmethod
    def _pr_repair_receiver(session: SessionRow | JobSessionsRow, job_id: str) -> bool:
        return (
            session.job_id == job_id
            and INTERACTIVE_SESSION_POLICY.matches_repair_receiver(session.session_class)
            and session.task_ref == f"goal:{job_id}"
        )

    def _escalate_pr_repair(
        self,
        tx: Queries,
        cid: str,
        facts: dict[str, Any],
        reason: str,
        session_id: str,
        *,
        extension: int | None = None,
    ) -> None:
        job_id, pr = facts["owner_job_id"], facts["pr"]
        options = [
            {
                "id": "manual",
                "label": "Take over manually",
                "consequence": f"Open PR #{pr} in Forgejo. Fix it, or approve and merge it yourself if acceptable.",
                "recommended": True,
            }
        ]
        if extension is not None:
            options.extend(
                [
                    {
                        "id": "extend",
                        "label": f"Raise the automated repair limit by {extension} rounds",
                        "consequence": "Resume automated review and repair, starting with the blocked verdict if still current.",
                        "recommended": False,
                    },
                    {
                        "id": "close",
                        "label": "Close the PR manually",
                        "consequence": f"Close PR #{pr} in Forgejo. Firestorm will not review or repair it again.",
                        "recommended": False,
                    },
                ]
            )
        else:
            options.append(
                {
                    "id": "leave",
                    "label": "Leave the PR unchanged",
                    "consequence": "No additional automated repair is started.",
                    "recommended": False,
                }
            )
        details = dict(
            title=f"{'Automated repair paused' if extension is not None else 'Automated repair escalated'} for PR #{pr}",
            question=reason,
            decision_needed=f"How should PR #{pr} proceed?",
            understanding="The review watch needs an owner decision before further automated repair.",
            options=json.dumps(options),
            unresolved_reason="An owner must decide whether further repair is worth doing.",
            evidence_refs=json.dumps([facts["review_url"] or f"pr:{pr}"]),
            blocked_scope=f"pr:{pr}",
            independent_work="[]",
            affected_assignments="[]",
        )
        self._open_system_consultation(tx, cid, job_id, session_id, details)

    def open_acceptance_consultation(
        self, repo: str, pr: PullRequest, owner_job_id: str, *, base_sha: str, summary: str, decision_needed: str,
        prior_consultation_id: str | None = None,
    ) -> str | None:
        """Open once per reviewed snapshot and clarification, including across workflow replay."""
        snapshot = json.dumps([repo, pr.number, pr.head_sha, pr.base_ref, base_sha, prior_consultation_id])
        cid = str(uuid.uuid5(uuid.NAMESPACE_URL, f"firestorm:acceptance:{snapshot}"))
        with self.q.transaction(mode="IMMEDIATE") as tx:
            owner = tx.pr_original_assignment(repo=repo, pr_number=pr.number)
            if not owner or owner.owner_job_id != owner_job_id:
                return None
            while previous := self.consultation_by_id(cid):
                if previous["state"] != "superseded" or self.acceptance_clarification(cid, owner_job_id):
                    return cid
                # A re-opened PR can return to this exact snapshot. Keep the old question and
                # its notification retired, and deterministically deduplicate the new one.
                cid = str(uuid.uuid5(uuid.NAMESPACE_URL, f"firestorm:acceptance:reopened:{cid}"))
            session = tx.active_consultation_owner_session(job_id=owner_job_id)
            scope = f"pr:{pr.number}@{pr.head_sha}"
            options = [
                {"id": "clarify", "label": "Record the intended requirement in an owner note",
                 "consequence": "Send your interpretation to the PR owner. This does not approve the PR or start a repair.",
                 "recommended": True},
                {"id": "hold", "label": "Leave acceptance blocked",
                 "consequence": "No automated repair or approval is issued for this review.", "recommended": False},
            ]
            details = dict(
                title=f"Acceptance needs an owner decision for PR #{pr.number}",
                question=f"Acceptance of {repo}#{pr.number} at {pr.head_sha[:12]} is blocked.\n\n{summary}",
                decision_needed=decision_needed,
                understanding="The independent reviewer found that the original assignment does not resolve this choice.",
                unresolved_reason="Choosing an interpretation would change what counts as an acceptable delivery.",
                options=json.dumps(options), evidence_refs=json.dumps([pr.html_url or scope, scope, "firestorm/acceptance"]),
                blocked_scope=scope, independent_work="[]", affected_assignments="[]",
            )
            self._open_system_consultation(tx, cid, owner_job_id, session.id if session else "", details)
        return cid

    def supersede_acceptance_question(self, consultation_id: str) -> None:
        """Retire only an unanswered question, preserving any recorded owner answer."""
        with self.q.transaction(mode="IMMEDIATE") as tx:
            c = self.consultation_by_id(consultation_id)
            if not c or c["state"] != "awaiting_owner" or not self.acceptance_question(c):
                return
            tx.move_consultation(id=consultation_id, state="superseded")
            tx.retire_question_notification(consultation_id=consultation_id, revision=c["revision"])
            tx.record_consultation_event(
                job_id=c["job_id"], session_id=c["session_id"],
                body=json.dumps({
                    "type": "consultation", "consultation_id": consultation_id,
                    "revision": c["revision"], "state": "superseded",
                }),
            )

    @staticmethod
    def acceptance_question(c: dict[str, Any]) -> bool:
        # This is also the discriminator used by deliverable-replies in consultations.sql.
        evidence = json.loads(c["evidence_refs"])
        return isinstance(evidence, list) and evidence[2:3] == ["firestorm/acceptance"]

    def acceptance_clarification(self, consultation_id: str, owner_job_id: str) -> dict[str, str] | None:
        c = self.consultation_by_id(consultation_id)
        if not c or c["job_id"] != owner_job_id or not self.acceptance_question(c):
            return None
        if c["state"] in {"ignored", "expired"}:
            return None
        decision = json.loads(c["decision"] or "{}")
        answer = None
        if decision and decision.get("question_revision", c["revision"]) == c["revision"]:
            if decision.get("option_id") == "clarify" or decision.get("kind") == "reply":
                answer = decision.get("owner_message")
        elif not decision:
            # The review consumes the saved answer, not its delivery receipt. Even a superseded
            # consultation may have a current answer if only its runner delivery was retired.
            for item in reversed(self.consultation_messages(consultation_id)):
                if item["role"] == "owner" and item["kind"] == "reply" and item["revision"] == c["revision"]:
                    answer = json.loads(item["body"]).get("message")
                    break
        return {"id": consultation_id, "question": c["decision_needed"], "answer": answer} if answer else None

    def _open_system_consultation(self, tx: Queries, cid: str, job_id: str, session_id: str, details: dict[str, str]) -> None:
        tx.open_consultation(id=cid, job_id=job_id, session_id=session_id, state="awaiting_owner", revision=1, **details)
        tx.notify_owner_of_question(id=cid, consultation_id=cid, revision=1)
        event = {**details, "type": "consultation", "consultation_id": cid, "state": "awaiting_owner", "revision": 1}
        for key in ("options", "evidence_refs", "independent_work", "affected_assignments"):
            event[key] = json.loads(details[key])
        tx.record_consultation_event(job_id=job_id, session_id=session_id, body=json.dumps(event))
        self.wake_parent_consultation(tx, job_id, cid, 1, details["title"], details["decision_needed"], event["options"])

    def _notify_parent(self, tx: Queries, job_id: str, key: str, message: str) -> str | None:
        """Best-effort parallel signal; return the recipient only if a notice was queued."""
        try:
            child = tx.job(id=job_id)
            parent = child.parent_job_id if child else None
            if not parent or parent == job_id or parent not in self.cross_job_authorities():
                return None
            identity = json.dumps([parent, job_id, key])
            if tx.insert_parent_notice(
                id=PARENT_NOTICE_WAKE_PREFIX + str(uuid.uuid5(uuid.NAMESPACE_URL, identity)),
                parent_job_id=parent, message=message,
            ):
                return parent
        except sqlite3.Error:
            log.warning("could not queue parent notice for %s (%s)", job_id, key, exc_info=True)
        return None

    def wake_parent_consultation(
        self, tx: Queries, job_id: str, cid: str, revision: int, title: str, decision_needed: str,
        options: list[dict[str, Any]],
    ) -> None:
        choices = "\n".join(
            f"- {o['id']}: {o['label']} — {o['consequence']}" for o in options
        )
        self._notify_parent(
            tx, job_id, f"consultation:{cid}:{revision}",
            f"Child {job_id} opened consultation {cid} (revision {revision}): {title}\n"
            f"{decision_needed}\n{choices}",
        )

    @staticmethod
    def _repair_key(row: Any) -> dict[str, Any]:
        return dict(
            owner_job_id=row.owner_job_id,
            repo=row.repo,
            pr_number=row.pr_number,
            head_sha=row.head_sha,
            branch=row.branch,
            base_ref=row.base_ref,
            base_sha=row.base_sha,
            publication=row.publication,
        )

    @classmethod
    def pr_repair_matches(cls, row: Any, pr: PullRequest | None) -> bool:
        project = "/".join(row.repo.rsplit("/", 2)[-2:])
        return (
            pr is not None
            and cls._pr_state(pr) == "open"
            and (pr.head_repo, pr.base_repo) == (project, project)
            and (pr.number, pr.head_sha, pr.head_ref, pr.base_ref)
            == (row.pr_number, row.head_sha, row.branch, row.base_ref)
            # Unlike a blocking review, a rebase request is about this exact pair.
            and (not row.publication.startswith(CONFLICT_REBASE_PREFIX) or pr.base_sha == row.base_sha)
        )

    @staticmethod
    def _requeue_undelivered_pr_repair(tx: Any, message_key: str) -> bool:
        if not tx.requeue_undelivered_pr_repair(message_key=message_key):
            return False
        tx.reject_undelivered_pr_repair(message_key=message_key)
        return True

    def defer_undelivered_pr_repair(self, message_key: str) -> None:
        """Free the slot without charging an attempt if pickup has not claimed the prompt."""
        with self.q.transaction(mode="IMMEDIATE") as tx:
            self._requeue_undelivered_pr_repair(tx, message_key)

    def reconcile_pr_repair(
        self,
        row: Any,
        pr: PullRequest | None,
        *,
        compatible_base: bool = False,
        check_base: bool = True,
    ) -> bool:
        """Retire obsolete/completed repairs. Only the publishing watch reconciles base movement."""
        current = (
            pr is not None
            and self.pr_repair_matches(row, pr)
            and (not check_base or pr.base_sha in (row.base_sha, row.validated_base_sha) or compatible_base)
        )
        with self.q.transaction(mode="IMMEDIATE") as tx:
            key = dict(self._repair_key(row), message_key=row.message_key)
            message = tx.session_message(idempotency_key=row.message_key) if row.message_key else None
            session = tx.session(id=message.session_id) if message else None
            receiver_gone = message and (session is None or session.status == "archived")
            turn_settled = message and tx.repair_message_turn_settled(
                session_id=message.session_id, message_key=row.message_key,
            )
            if not current:
                conflict = row.publication.startswith(CONFLICT_REBASE_PREFIX)
                claimed = row.state == "active" and message and message.status in {"sending", "accepted", "uncertain"}
                if conflict and row.state == "active" and message and message.status == "queued":
                    pickup = tx.repair_at_pickup(message_key=row.message_key)
                    claimed = bool(pickup and pickup.dispatched)
                if conflict and claimed and not receiver_gone and not turn_settled:
                    # This prompt can no longer be picked up, but the receiver
                    # may already be rebasing. Keep the branch reserved until
                    # that turn settles (or the receiver is archived).
                    return False
                state = "settled" if claimed else "superseded"
            else:
                assert pr is not None  # A current snapshot always has an open PR.
                if (
                    row.state == "active" and message and message.status == "queued"
                    and (receiver_gone or self.review_repair_circuit_open(row.repo, row.pr_number))
                    and self._requeue_undelivered_pr_repair(tx, row.message_key)
                ):
                    # Release a stale, unclaimed lease even if the publisher or runner is unavailable.
                    return False
                if message and (receiver_gone or message.status == "rejected" or turn_settled):
                    state = "settled"
                elif check_base and pr.base_sha != row.validated_base_sha:
                    return bool(tx.validate_pr_repair_base(**key, validated_base_sha=pr.base_sha))
                else:
                    return True
            retired = tx.retire_pr_repair(**key, state=state)
            if retired and row.message_key:
                tx.reject_undelivered_pr_repair(message_key=row.message_key)
            return False

    @staticmethod
    def _record_pr_repair_arbitration(
        tx: Queries, row: Any, watch_id: str, effect_key: str, decision: str, outcome: str,
    ) -> None:
        tx.record_pr_repair_arbitration(
            effect_key=effect_key, watch_id=watch_id, owner_job_id=row.owner_job_id,
            repo=row.repo, pr_number=row.pr_number, publication=row.publication, decision=decision, outcome=outcome,
        )

    def trigger_pr_repair_owner(self, row: Any, action: str, *, watch_id: str, arbitration: str) -> bool:
        """Commit a receiver lifecycle effect with its replay receipt on the same trigger."""
        job_id = row.owner_job_id
        with self.q.transaction(mode="IMMEDIATE") as tx:
            if self.review_repair_circuit_open(row.repo, row.pr_number):
                return False
            conversation = self.conversation_for_job(job_id)
            if not conversation or not conversation_policy(conversation["mode"]).owns_worktree:
                return False
            if action == "reopen" and conversation["state"] in (STOPPED, DONE):
                self._reopen_conversation(tx, conversation)
                key = self._insert_watch_trigger(job_id, "console", "reopen conversation")
            elif action == "wake" and conversation["state"] == "running":
                parked = tx.conversation_message_session(job_id=job_id)
                session = tx.session(id=parked.id) if parked else None
                if not session or session.status not in {"hibernating", "hibernated"}:
                    return False
                if any(t.source == "review-repair" for t in self.wq.pending_watch_triggers(watch_id=job_id)):
                    return False  # An existing trigger already has its own decision; don't overwrite it.
                key = self._insert_watch_trigger(job_id, "review-repair", "queued repair needs its owner")
            else:
                return False
            self._record_pr_repair_arbitration(tx, row, watch_id, key, arbitration, action)
        return True

    def escalate_blocked_pr_repair(
        self, row: Any, session_id: str, base_sha: str, reason: Any,
        *, watch_id: str, trigger_bound: bool, arbitration: str,
    ) -> bool:
        """Settle this queued retry and consult the owner without interrupting the live runner."""
        if not isinstance(reason, str) or not reason.strip() or len(reason) > 4000 or not row.retry_of:
            return False
        repo, pr, job_id = row.repo, row.pr_number, row.owner_job_id
        with self.q.transaction(mode="IMMEDIATE") as tx:
            session = self._pr_repair_session(job_id)
            route = tx.repair_decision(repo=repo, publication=row.publication)
            owner = tx.pr_owner(repo=repo, pr_number=pr)
            if (
                not session or session.id != session_id or (self.job(job_id) or {}).get("state") != "running"
                or not self.is_pr_repair_owner(job_id)
                or not route or route.watch_id != watch_id or (route.requires_standing_target and not trigger_bound)
                or not owner or owner.owner_job_id != job_id or owner.state != "open"
                or (owner.head_ref, owner.base_ref) != (row.branch, row.base_ref)
                or not tx.pr_repair_attempted_receiver(
                    repo=repo, pr_number=pr, publication=row.publication, retry_of=row.retry_of, session_id=session_id,
                )
                or not tx.settle_blocked_pr_repair(
                    **self._repair_key(row), policy_pin=row.policy_pin, retry_of=row.retry_of, validated_base_sha=base_sha,
                )
            ):
                return False
            cid = str(uuid.uuid5(uuid.NAMESPACE_URL, f"firestorm:repair-refused:{row.retry_of}"))
            self._escalate_pr_repair(tx, cid, json.loads(route.facts), reason, session_id)
            self._record_pr_repair_arbitration(tx, row, watch_id, cid, arbitration, "escalated")
        return True

    @staticmethod
    def _pr_repair_base_limit(row: Any, facts: dict[str, Any]) -> int:
        limit = facts.get("base_max_repairs", facts.get("max_repairs", 0))
        return json.loads(row.policy_pin).get("base_max_repairs", limit) if row.policy_pin else limit

    def start_pr_repair(
        self,
        row: Any,
        session_id: str,
        *,
        watch_id: str,
        trigger_bound: bool,
        base_limit: int | None = None,
        policy: Any = None,
        validated_base_sha: str | None = None,
        arbitration: str | None = None,
    ) -> bool:
        """Acquire the owner's one repair slot and enqueue the exact prompt atomically."""
        job_id = row.owner_job_id
        # A replacement receiver needs its own outbox key; the old delivery remains audited.
        key = PR_REPAIR_MESSAGE_PREFIX + uuid.uuid4().hex
        with self.q.transaction(mode="IMMEDIATE") as tx:
            session, conversation = tx.session(id=session_id), self.conversation_for_job(job_id)
            if (
                not session
                or not self._pr_repair_receiver(session, job_id)
                or session.status != "running"
                or not conversation
                or not conversation_policy(conversation["mode"]).owns_worktree
                or conversation["state"] != "running"
                or self.pending_session_messages(session_id)
                or self.awaiting_owner_input_for_session(session_id)
                or tx.pr_repair_attempted_receiver(
                    repo=row.repo, pr_number=row.pr_number, publication=row.publication,
                    retry_of=row.retry_of, session_id=session_id,
                )
            ):
                return False
            route = tx.repair_decision(repo=row.repo, publication=row.publication)
            if not route or route.watch_id != watch_id or (route.requires_standing_target and not trigger_bound):
                return False
            conflict_rebase = row.publication.startswith(CONFLICT_REBASE_PREFIX)
            if conflict_rebase and tx.active_repair_on_branch(repo=row.repo, branch=row.branch):
                return False
            validated_base_sha = validated_base_sha or row.validated_base_sha
            if not tx.activate_pr_repair(
                **self._repair_key(row), message_key=key, watch_id=watch_id, trigger_bound=trigger_bound,
                policy_pin=row.policy_pin, validated_base_sha=validated_base_sha, retry_of=row.retry_of, prompt=row.prompt,
            ):
                return False
            # A conflict rebase uses the same slot and verified delivery, but does
            # not spend a change-request round or open the review repair circuit.
            if not conflict_rebase:
                snapshot = dict(
                    self._repair_key(row), validated_base_sha=validated_base_sha, patch_base_sha=row.patch_base_sha
                )
                facts = json.loads(route.facts)
                pinned_limit = self._pr_repair_base_limit(row, facts)
                # A new policy cannot raise the queued repair's budget. Current
                # operator limits may still lower the ceiling.
                facts["base_max_repairs"] = min(base_limit, pinned_limit) if base_limit is not None else pinned_limit
                if self._review_repair_blocked(tx, facts, snapshot, policy):
                    tx.retire_pr_repair(**self._repair_key(row), message_key=key, state="superseded")
                    if arbitration is not None:
                        self._record_pr_repair_arbitration(tx, row, watch_id, key, arbitration, "budget_blocked")
                    return False
            tx.insert_session_message(
                idempotency_key=key,
                session_id=session_id,
                message=row.prompt,
                status="queued",
                attachments="[]",
            )
            if arbitration is not None:
                self._record_pr_repair_arbitration(tx, row, watch_id, key, arbitration, "activated")
        return True

    @staticmethod
    def _agent_text(value: Any, label: str, limit: int) -> str:
        if not isinstance(value, str) or not value.strip() or len(value) > limit:
            raise ValueError(f"{label} needs 1 to {limit} characters")
        return value.strip()

    def _signal_owner(self, session_id: str) -> SessionRow:
        session = self.q.session(id=session_id)
        if not session or session.status != "running":
            raise ValueError("this activation is no longer running")
        return session

    def schedule_agent_wake(
        self, session_id: str, request_id: str, seconds: float, reason: str, key: str | None = None,
        *, now: datetime | None = None,
    ) -> dict[str, str]:
        if type(seconds) not in (int, float) or (isinstance(seconds, float) and not math.isfinite(seconds)):
            raise ValueError("seconds must be a finite number")
        reason = self._agent_text(reason, "reason", 1000)
        wake_id = str(uuid.uuid5(uuid.NAMESPACE_URL, f"firestorm:wake:{session_id}:{request_id}"))
        key = self._agent_text(key, "key", 128) if key is not None else wake_id
        now = now or datetime.now(UTC)
        wake_at = (now + timedelta(seconds=max(10, min(86400, seconds)))).astimezone(UTC).isoformat()
        with self.q.transaction(mode="IMMEDIATE") as tx:
            session = self._signal_owner(session_id)
            job_id = session.job_id
            prior = tx.agent_wake(id=wake_id)
            if prior:
                if (prior.reason, prior.wake_key) != (reason, key):
                    raise ValueError("idempotency key was reused with a different timer")
                wake_at = prior.wake_at  # A retried HTTP call must not replace a newer timer.
            else:
                if self.job(job_id)["state"] in {ARCHIVED, STOPPED, DONE}:
                    raise ValueError("this job is closed")
                conversation = self.conversation_for_job(job_id)
                tx.replace_pending_agent_wake(job_id=job_id, wake_key=key)
                tx.insert_agent_wake(
                    id=wake_id, job_id=job_id, conversation_id=conversation["id"] if conversation else None,
                    session_id=session_id, wake_key=key, wake_at=wake_at, reason=reason,
                )
        return {"wake_id": wake_id, "wake_at": wake_at, "key": key}

    def cancel_agent_wake(self, session_id: str, request_id: str, key: str) -> dict[str, Any]:
        key = self._agent_text(key, "key", 128)
        cancel_id = str(uuid.uuid5(uuid.NAMESPACE_URL, f"firestorm:cancel-wake:{session_id}:{request_id}"))
        with self.q.transaction(mode="IMMEDIATE") as tx:
            session = self._signal_owner(session_id)
            prior = tx.agent_wake_cancellation(id=cancel_id)
            if prior:
                if prior.wake_key != key:
                    raise ValueError("idempotency key was reused with a different wake key")
                cancelled = prior.cancelled
            else:
                cancelled = tx.cancel_agent_wake(job_id=session.job_id, key=key)
                tx.record_agent_wake_cancellation(id=cancel_id, wake_key=key, cancelled=int(bool(cancelled)))
            return {"key": key, "cancelled": bool(cancelled)}

    def has_due_head_wake(self, job_id: str, now: datetime) -> bool:
        return any(wake.is_head for wake in self.q.due_agent_wakes(job_id=job_id, now=now.astimezone(UTC).isoformat()))

    def _finishing_conversation(self, tx: Queries, job_id: str) -> bool:
        head = tx.conversation_message_session(job_id=job_id)
        return bool(head and self.conversation_finish_request(job_id, head.id, parked=False))

    def _discard_stale_finish_wakes(self, tx: Queries, job_id: str) -> None:
        if self._finishing_conversation(tx, job_id):
            for wake in tx.stale_finishing_pr_wakes(job_id=job_id).fetchall():
                tx.cancel_retired_agent_wake(id=wake.id)
                tx.retire_pr_wake_delivery(idempotency_key=AGENT_WAKE_MESSAGE_PREFIX + wake.id)

    def fire_due_agent_wakes(self, job_id: str, now: datetime) -> tuple[int, bool]:
        """Atomically publish into the durable runner outbox, or request admission of a missing head.

        The outbox's stable command ID is also the runner's idempotency key. A due wake stays
        pending until a receiver exists; no dispatcher restart can publish it twice.
        """
        stamp = now.astimezone(UTC).isoformat()
        if not (
            self.q.pending_parent_notice(job_id=job_id)
            or self.q.due_agent_wakes(job_id=job_id, now=stamp).fetchone()
            or (
                self._finishing_conversation(self.q, job_id)
                and self.q.stale_finishing_pr_wakes(job_id=job_id).fetchone()
            )
        ):
            return 0, False
        fired = 0
        needs_head = False
        with self.q.transaction(mode="IMMEDIATE") as tx:
            state = self.job(job_id)["state"]
            if state in {ARCHIVED, STOPPED, PAUSED, "failed", "cancelled"}:
                return 0, False
            self._discard_stale_finish_wakes(tx, job_id)
            if state == "running" and tx.pending_parent_notice(job_id=job_id):
                if job_id in self.cross_job_authorities():
                    tx.materialize_parent_notices(job_id=job_id, wake_at=stamp)
                    tx.clear_materialized_parent_notices(job_id=job_id)
                else:
                    tx.discard_parent_notices(job_id=job_id)
            for wake in tx.due_agent_wakes(job_id=job_id, now=stamp).fetchall():
                message_key = AGENT_WAKE_MESSAGE_PREFIX + wake.id
                parent_notice = wake.id.startswith(PARENT_NOTICE_WAKE_PREFIX)
                if parent_notice and state != "running":
                    continue
                if not wake.receiver or state == DONE:
                    needs_head |= bool(wake.is_head)
                    if not wake.is_head and wake.origin_status == "archived":
                        # A completed assignment isn't a head; its timer cannot resurrect it.
                        if wake.state == "pending":
                            tx.cancel_retired_agent_wake(id=wake.id)
                        else:
                            # This fired row was selected only because its outbox was still queued.
                            tx.set_session_message_status(idempotency_key=message_key, status="rejected")
                    continue
                if wake.state == "fired":
                    tx.move_queued_agent_wake_message(idempotency_key=message_key, session_id=wake.receiver)
                    continue
                label = "Child update" if parent_notice else "Forgejo PR update" if wake.pr_status else "Scheduled wake"
                tx.insert_session_message(
                    idempotency_key=message_key, session_id=wake.receiver,
                    message=f"[{label}] {wake.reason}",
                    status="queued",
                    attachments="[]",
                )
                tx.mark_agent_wake_fired(id=wake.id, now=stamp)
                if wake.pr_status is None:
                    tx.insert_event(
                        job_id=job_id,
                        session_id=wake.receiver,
                        kind="agent_wake_fired",
                        body=json.dumps(
                            {
                                "type": "agent_wake_fired",
                                "wake_id": wake.id,
                                "key": wake.wake_key,
                                "wake_at": wake.wake_at,
                                "fired_at": stamp,
                                "reason": wake.reason,
                                "conversation_id": wake.conversation_id,
                            }
                        ),
                    )
                fired += 1
            if needs_head and state == DONE:
                tx.set_job_state(job_id=job_id, state="running")
        return fired, needs_head

    def recover_retired_agent_wakes(self, session_id: str, journal: Path) -> None:
        """Reconcile claims only after the dispatcher has fenced this runner against new commands."""
        claims = self.q.retired_agent_wake_claims(session_id=session_id).fetchall()
        if not claims:
            return
        outcomes = retired_command_outcomes(journal, session_id, {row.idempotency_key for row in claims})
        with self.q.transaction(mode="IMMEDIATE") as tx:
            for row in claims:
                status = outcomes.get(row.idempotency_key, "queued") if outcomes is not None else "unconfirmed"
                if not tx.reconcile_retired_agent_wake_claim(
                    idempotency_key=row.idempotency_key, session_id=session_id, outcome=status,
                ):
                    continue
                if status == "accepted" and row.pr_status:
                    self._record_pr_owner_wake(
                        tx, row.job_id, session_id, {**json.loads(row.pr_status), "delivery_id": row.idempotency_key},
                    )
                if status in ("unconfirmed", "rejected"):
                    title, explanation = (
                        ("Scheduled wake delivery unconfirmed", "The retired runner's journal cannot prove whether Pi received the wake. Firestorm did not replay it.")
                        if status == "unconfirmed"
                        else ("Scheduled wake rejected", "The retired runner recorded that Pi rejected the wake.")
                    )
                    self._write_agent_notification(
                        tx, str(uuid.uuid5(uuid.NAMESPACE_URL, f"firestorm:wake-delivery:{row.wake_id}")),
                        row.job_id, session_id, row.conversation_id, title, f"{explanation}\n\nWake: {row.reason}",
                        "warning", wake_id=row.wake_id, delivery_status=status,
                    )

    @staticmethod
    def _write_agent_notification(
        tx: Queries, nid: str, job_id: str, session_id: str, conversation_id: str | None,
        title: str, body: str, severity: str, *, action_needed: str = "", dedupe_key: str | None = None,
        **detail: Any,
    ) -> bool:
        fields = {
            "conversation_id": conversation_id,
            "title": title,
            "body": body,
            "severity": severity,
            "action_needed": action_needed,
            "dedupe_key": dedupe_key,
        }
        if tx.insert_agent_notification(id=nid, job_id=job_id, session_id=session_id, **fields):
            event_detail = {k: v for k, v in fields.items() if k != "dedupe_key" or v is not None}
            tx.insert_event(job_id=job_id, session_id=session_id, kind="agent_notification", body=json.dumps({
                "type": "agent_notification", "notification_id": nid, **event_detail, **detail,
            }))
            return True
        return False

    def post_agent_notification(
        self, session_id: str, request_id: str, title: str, body: str, severity: str = "info",
        *, action_needed: str = "", dedupe_key: str | None = None,
    ) -> dict[str, Any]:
        title = self._agent_text(title, "title", 160)
        body = self._agent_text(body, "body", 4000)
        if not isinstance(action_needed, str) or len(action_needed.strip()) > 500:
            raise ValueError("action_needed must be text up to 500 characters")
        action_needed = action_needed.strip()
        if dedupe_key is not None:
            if not isinstance(dedupe_key, str) or not re.fullmatch(r"[a-z0-9][a-z0-9_.:/-]{0,127}", dedupe_key.strip()):
                raise ValueError("dedupe_key must be a stable lowercase key up to 128 characters")
            dedupe_key = dedupe_key.strip()
        if severity not in ("info", "warning", "error"):
            raise ValueError("severity must be info, warning, or error")
        nid = str(uuid.uuid5(uuid.NAMESPACE_URL, f"firestorm:notification:{session_id}:{request_id}"))
        with self.q.transaction(mode="IMMEDIATE") as tx:
            session = self._signal_owner(session_id)
            if dedupe_key is not None:
                existing = tx.unread_agent_notification_by_dedupe(dedupe_key=dedupe_key).fetchone()
                if existing is not None and existing.id != nid:
                    return {"notification_id": existing.id, "deduped": True}
            job_id = session.job_id
            conversation = self.conversation_for_job(job_id)
            if self._write_agent_notification(
                tx, nid, job_id, session_id, conversation["id"] if conversation else None,
                title, body, severity, action_needed=action_needed, dedupe_key=dedupe_key,
            ):
                self._notify_parent(
                    tx, job_id, f"notification:{nid}",
                    f"Child {job_id} posted alert {nid} ({severity}): {title}\n{body}"
                    + (f"\nAction needed: {action_needed}" if action_needed else ""),
                )
        return {"notification_id": nid}

    def conversation_wakes(self, conversation: dict[str, Any]) -> dict[str, list[dict[str, Any]]]:
        job_id = conversation["job_id"]
        waits: dict[str, list[dict[str, Any]]] = {
            "running_children": [], "pending_timers": [], "pending_consultations": [], "auto_wakes": [],
        }
        if conversation["state"] in {ARCHIVED, STOPPED}:
            return waits
        waits["pending_timers"] = [asdict(row) for row in self.q.pending_agent_wakes(job_id=job_id).fetchall()]
        if conversation["state"] == DONE:
            return waits
        children = waits["running_children"]
        for row in self.q.active_agent_child_jobs(job_id=job_id).fetchall():
            url = (
                f"/conversations/{quote(row.conversation_id, safe='')}"
                if row.conversation_id
                else f"/jobs/{quote(row.id, safe='')}"
            )
            phase = row.state
            if row.session_id and phase != "paused":
                phase = self.session_activity(row.session_id, "running", include_since=False)["phase"]
            children.append({"id": row.id, "title": row.title, "url": url, "phase": phase})
        for row in self.q.active_agent_child_sessions(job_id=job_id).fetchall():
            phase = "paused" if conversation["state"] == "paused" else self.session_activity(
                row.id, row.status, include_since=False,
            )["phase"]
            children.append({"id": row.id, "title": row.title, "url": self.session_url(job_id, row.id), "phase": phase})
        waits["pending_consultations"] = [
            {"id": row.id, "title": row.title, "revision": row.revision,
             "url": self.session_url(job_id, row.session_id, row.id)}
            for row in self.q.pending_agent_consultations(job_id=job_id).fetchall()
        ]
        if self.is_pr_repair_owner(job_id):
            waits["auto_wakes"] = [
                {"id": f"{row.repo}#{row.pr_number}", "kind": "review_repair", "phase": row.phase,
                 "title": f"Review repair · PR #{row.pr_number}",
                 "url": f"{conversation['forge'].rstrip('/')}/{row.repo}/pulls/{row.pr_number}"}
                for row in self.q.agent_repair_subscriptions(job_id=job_id).fetchall()
            ]
        waits["auto_wakes"].extend(
            {"id": row.id, "kind": "watch_trigger", "phase": "queued", "title": row.reason or row.source}
            for row in self.wq.pending_watch_triggers(watch_id=job_id).fetchall()
        )
        return waits

    def queue_director_message(self, job_id: str, session_id: str, key: str, message: str) -> dict[str, Any]:
        if not isinstance(message, str) or not message.strip() or len(message) > 32768:
            raise ValueError("a director message needs 1 to 32768 characters")
        return self.queue_session_message(job_id, session_id, key, message, [])

    def queue_session_message(
        self, job_id: str, session_id: str, key: str, message: str, attachments: list[dict[str, Any]]
    ) -> dict[str, Any]:
        """Queue for a live or parked conversation, including messages sent to an old parked link."""
        with self.q.transaction(mode="IMMEDIATE") as tx:
            session = tx.session(id=session_id)
            if not session or session.job_id != job_id:
                raise ValueError("messages need a session from this storm")
            conversation = self.conversation_for_job(job_id)
            prior = tx.session_message(idempotency_key=key)
            if prior is not None:
                owner = tx.session(id=prior.session_id)
                same_target = prior.session_id == session_id or (conversation and owner and owner.job_id == job_id)
                if not same_target or prior.message != message or json.loads(prior.attachments) != attachments:
                    raise ValueError("idempotency key was reused with a different message")
                return {"status": prior.status, "duplicate": True}
            if conversation and conversation["state"] in (ARCHIVED, STOPPED, DONE):
                raise ValueError("this conversation is closed")
            if session.status in {"hibernating", "hibernated"} and conversation:
                target = tx.conversation_message_session(job_id=job_id)
                if target:
                    session_id = target.id
            elif session.status != "running":
                raise ValueError("messages need a live session from this storm")
            tx.insert_session_message(
                idempotency_key=key,
                session_id=session_id,
                message=message,
                status="queued",
                attachments=json.dumps(attachments),
            )
        return {"status": "queued", "duplicate": False}

    def record_hibernation(self, session_id: str, *, checkout: str | None = None, reason: str | None = None) -> None:
        current = self.q.conversation_hibernation(session_id=session_id)
        before = (current.checkout, current.blocked_reason) if current else (None, None)
        if before != (checkout, reason):
            with self.db:
                self.q.set_conversation_hibernation(session_id=session_id, checkout=checkout, blocked_reason=reason)

    def session_reload_status(self, session_id: str) -> dict[str, Any] | None:
        reload = self.q.session_reload(session_id=session_id)
        if reload is None:
            return None
        if reload.successor_id:
            successor = self.q.reload_successor(session_id=session_id)
            return {"successor_id": successor.id} if successor else None
        return {
            **({"pending": True} if reload.checkpoint or not reload.error else {}),
            **({"error": reload.error} if reload.error else {}),
        }

    def reload_history(self, session_id: str) -> list[str]:
        return [*(row.source_id for row in self.q.reload_predecessors(session_id=session_id)), session_id]

    def request_session_reload(
        self,
        job_id: str,
        session_id: str,
        key: str,
        sequence: int,
        settings: dict[str, Any],
    ) -> None:
        with self.q.transaction(mode="IMMEDIATE") as tx:
            session = tx.session(id=session_id)
            if not session or session.job_id != job_id or session.status != "running":
                raise ValueError("/reload needs a live session")
            state = tx.job(id=job_id).state
            if state == "paused":
                raise ValueError("Play the storm before running /reload")
            if state not in {"running", "needs_owner"}:
                raise ValueError("/reload needs an open job")
            if (
                tx.pending_session_messages(session_id=session_id).fetchone()
                or tx.deliverable_replies(session_id=session_id).fetchone()
            ):
                raise ValueError("Wait for pending input to settle before reloading")
            tx.request_session_reload(
                session_id=session_id,
                request_id=key,
                settled_sequence=sequence,
                settings=json.dumps(settings),
            )

    def reject_session_reload(self, session_id: str, error: str, *, unpark: bool = False) -> None:
        with self.q.transaction(mode="IMMEDIATE") as tx:
            tx.reject_session_reload(session_id=session_id, error=error[:300])
            if unpark and tx.session(id=session_id).status == "hibernating":
                tx.set_session_status(id=session_id, status="running", ended_at=None)

    def begin_hibernation(
        self,
        job_id: str,
        session_id: str,
        *,
        finish_sequence: int | None = None,
        reload_request: str | None = None,
        checkpoint: str | None = None,
    ) -> bool:
        """Fence outbox delivery before asking the runner to stop, without moving in-flight commands."""
        with self.q.transaction(mode="IMMEDIATE") as tx:
            session = tx.session(id=session_id)
            if (
                (reload_request is None and not self.conversation_for_job(job_id))
                or self.job(job_id)["state"] not in {"running", "needs_owner"}
                or not session
                or session.job_id != job_id
                or session.status != "running"
            ):
                return False
            if finish_sequence is not None and (
                session.runner_cursor < finish_sequence
                or not self.conversation_finish_request(job_id, session_id, parked=False)
            ):
                return False
            # Questions are durable. Only input addressed to this runner can hold its slot.
            if (
                tx.pending_session_messages(session_id=session_id).fetchone()
                or tx.deliverable_replies(session_id=session_id).fetchone()
            ):
                return False
            reload = tx.session_reload(session_id=session_id)
            if reload_request is None and reload and not reload.error and not reload.successor_id:
                return False  # The explicit request owns this park, not the idle timer.
            if reload_request is not None:
                if not reload or reload.request_id != reload_request or reload.error or checkpoint is None:
                    return False
                tx.checkpoint_session_reload(session_id=session_id, request_id=reload_request, checkpoint=checkpoint)
            tx.set_session_status(id=session_id, status="hibernating", ended_at=None)
            return True

    def conversation_wake_pending(self, job_id: str) -> bool:
        return bool(self.q.conversation_wake_pending(job_id=job_id).pending)

    def resume_conversation_delivery(self, job_id: str, session_id: str) -> None:
        """Complete a wake after the replacement runner has acknowledged its activation."""
        if not self.conversation_wake_pending(job_id):
            return
        with self.q.transaction(mode="IMMEDIATE") as tx:
            target = tx.conversation_message_session(job_id=job_id)
            session = tx.session(id=session_id) if target and target.id == session_id else None
            if session and session.status == "running" and not self.conversation_closed(job_id):
                tx.carry_queued_conversation_messages(session_id=session_id)
                tx.carry_queued_conversation_replies(session_id=session_id)
                row = tx.conversation_reopen_prompt(job_id=job_id)
                if row and row.reopen_prompt is not None:
                    tx.insert_session_message(
                        idempotency_key=f"reopen:{uuid.uuid4()}",
                        session_id=session_id,
                        message=row.reopen_prompt,
                        status="queued",
                        attachments="[]",
                    )
                    tx.set_conversation_reopen_prompt(job_id=job_id, prompt=None)
                tx.clear_conversation_wake(job_id=job_id)

    def pending_session_messages(self, session_id: str) -> list[Any]:
        return self.q.pending_session_messages(session_id=session_id).fetchall()

    def claim_session_message(self, idempotency_key: str, *, session_id: str) -> bool:
        if idempotency_key.startswith((PR_REPAIR_MESSAGE_PREFIX, AGENT_WAKE_MESSAGE_PREFIX)):
            return False  # Repairs and wakes have specialized claims below.
        with self.db:
            return bool(self.q.claim_session_message(idempotency_key=idempotency_key, session_id=session_id))

    def claim_agent_wake_message(self, idempotency_key: str, session_id: str) -> bool:
        with self.q.transaction(mode="IMMEDIATE") as tx:
            if idempotency_key.startswith(AGENT_WAKE_MESSAGE_PREFIX + "pr-status:"):
                session = tx.session(id=session_id)
                if session:
                    self._discard_stale_finish_wakes(tx, session.job_id)
            return bool(tx.claim_agent_wake_message(idempotency_key=idempotency_key, session_id=session_id))

    @staticmethod
    def _record_repair_delivery(
        tx: Queries, message_key: str, phase: str, policy: Any, facts: dict[str, Any],
        intent: Any, outcome: str,
    ) -> None:
        pin = {"revision": policy.revision, "function": policy.reference} if isinstance(policy, RepairPolicy) else {}
        tx.record_pr_repair_delivery(message_key=message_key, phase=phase, receipt=json.dumps({
            **pin, "facts": facts, "intent": intent, "outcome": outcome,
        }))

    def record_repair_observation(self, message_key: str, outcome: str, *, policy: Any = None) -> None:
        with self.db:
            self._record_repair_delivery(self.q, message_key, "observation", policy, {}, None, outcome)

    def claim_pr_repair_message(
        self,
        message_key: str,
        *,
        config: WatchConfig,
        base_sha: str,
        instance_root: Path | None,
        expected_status: str = "queued",
        policy: Any = None,
        pickup_blockers: dict[str, bool] | None = None,
    ) -> bool:
        """Claim only if the settings and base used by pickup are still current."""
        from firestorm.watch.commands import (  # noqa: PLC0415 -- commands imports store peers
            pr_repair_publisher_settings,
        )

        with self.q.transaction(mode="IMMEDIATE") as tx:
            inputs = None if pickup_blockers is None else {"status": expected_status, "blockers": pickup_blockers}

            def journal(outcome: str, intent: str | None = None) -> bool:
                if inputs is not None:
                    self._record_repair_delivery(tx, message_key, "pickup", policy, inputs, intent, outcome)
                return outcome == "claimed"

            repair = tx.repair_at_pickup(message_key=message_key)
            if not repair or repair.state != "active":
                return journal("inactive_repair")
            if inputs is not None:
                inputs["pr"] = repair.pr_number
            owner = tx.pr_owner(repo=repair.repo, pr_number=repair.pr_number)
            if (
                not owner or owner.state != "open" or owner.owner_job_id != repair.owner_job_id
                or (owner.head_ref, owner.base_ref) != (repair.branch, repair.base_ref)
            ):
                return journal("owner_changed")
            scope = {"repo": repair.repo, "pr_number": repair.pr_number}
            circuit = tx.pr_repair_circuit(**scope)
            if circuit and circuit.consultation_id:
                self._requeue_undelivered_pr_repair(tx, message_key)
                return journal("circuit_open")
            # The network read happened outside this lock. Recheck both the
            # operator controls and lifecycle state before claiming the prompt.
            try:
                publisher = pr_repair_publisher_settings(
                    self,
                    repair.watch_id,
                    repair.repo,
                    instance_root=instance_root,
                    requires_standing_target=repair.requires_standing_target,
                )
            except (OSError, ValueError, KeyError):
                return journal("publisher_unavailable")
            if publisher is None:
                if repair_step(policy, "publisher", enabled=False) == "defer":
                    self._requeue_undelivered_pr_repair(tx, message_key)
                return journal("publisher_disabled")
            if publisher != config or repair.validated_base_sha != base_sha:
                return journal("settings_or_base_changed")
            message = tx.session_message(idempotency_key=message_key)
            session = tx.session(id=message.session_id) if message else None
            if (
                not session
                or message.status != expected_status
                or session.status != "running"
                or not self._pr_repair_receiver(session, repair.owner_job_id)
                or self.conversation_closed(repair.owner_job_id)
                or (self.job(repair.owner_job_id) or {}).get("state") == PAUSED
            ):
                return journal("receiver_changed")
            # A new round must fit both the pinned budget and the current ceiling.
            # Sending/uncertain commands (including legacy rows) and ledgered rounds
            # have already been charged. Conflict rebases never spend a review round.
            if (
                not any((pickup_blockers or {}).values()) and message.status == "queued" and not repair.dispatched
                and not repair.publication.startswith(CONFLICT_REBASE_PREFIX)
            ):
                facts = json.loads(repair.facts)
                extra_rounds = circuit.extra_rounds if circuit else 0
                limit = min(publisher.review_repair_limit, self._pr_repair_base_limit(repair, facts)) + extra_rounds
                attempts = tx.repair_attempts(**scope).attempts
                if attempts >= limit:
                    # Offer the denial before claiming. Pickup can release the unsent
                    # lease; otherwise budget can resolve it through the normal circuit.
                    denied = {
                        "pr": repair.pr_number, "status": message.status,
                        "blockers": {**(pickup_blockers or {}), "budget_exhausted": True},
                    }
                    intent = pickup_intent(policy, denied)
                    if inputs is not None:
                        inputs.update(denied)
                    if intent == "defer":
                        self._requeue_undelivered_pr_repair(tx, message_key)
                    else:
                        snapshot = dict(
                            self._repair_key(repair), validated_base_sha=base_sha, patch_base_sha=repair.patch_base_sha,
                        )
                        self._apply_review_repair_budget(tx, facts, snapshot, policy, attempts, limit, extra_rounds)
                    return journal("budget_exhausted", intent)
            intent = None
            if inputs is not None:
                intent = pickup_intent(policy, inputs)
                blocked = any(pickup_blockers.values())
                if intent == "defer":
                    deferred = self._requeue_undelivered_pr_repair(tx, message_key)
                    return journal("deferred" if deferred else "defer_refused", intent)
                if blocked:
                    return journal("blocked", intent)
                if intent != "send":
                    return journal("withheld", intent)
            if not tx.claim_session_message(idempotency_key=message_key, session_id=message.session_id):
                return journal("claim_refused", intent)
            tx.record_pr_repair_dispatch(**scope, publication=repair.publication, retry_of=repair.retry_of)
            if root := self.envelopes.cause(pull_cause(repair.repo, repair.pr_number)):
                message = tx.session_message(idempotency_key=message_key)
                self.envelopes.link(input_cause(message.session_id, message_key), root)
            return journal("claimed", intent)

    def finish_session_message_delivery(self, idempotency_key: str, status: str, *, session_id: str | None = None) -> bool:
        if status not in {"queued", "accepted", "uncertain", "rejected"}:
            raise ValueError("invalid session message status")
        if idempotency_key.startswith(AGENT_WAKE_MESSAGE_PREFIX) and session_id is None:
            raise ValueError("wake delivery must identify the receiving session")
        if status == "accepted" and idempotency_key.startswith(AGENT_WAKE_MESSAGE_PREFIX):
            wake = self.q.agent_wake(id=idempotency_key.removeprefix(AGENT_WAKE_MESSAGE_PREFIX))
            if wake and wake.pr_status is not None:
                return self.finish_pr_owner_wake(
                    idempotency_key,
                    status,
                    session_id=session_id,
                    job_id=wake.job_id,
                    detail={**json.loads(wake.pr_status), "delivery_id": idempotency_key},
                )
        with self.db:
            return bool(self.q.finish_session_message_delivery(
                idempotency_key=idempotency_key, session_id=session_id, status=status,
            ))

    def finish_pr_owner_wake(
        self, message_key: str, status: str, *, session_id: str, job_id: str, detail: dict[str, Any],
        policy: RepairPolicy | None = None,
    ) -> bool:
        """Record the receipt and its pinned follow-up in the same transaction."""
        if status not in {"queued", "accepted", "uncertain", "rejected"}:
            raise ValueError("invalid session message status")
        with self.q.transaction(mode="IMMEDIATE") as tx:
            recorded = tx.finish_session_message_delivery(idempotency_key=message_key, session_id=session_id, status=status)
            if policy is not None:
                self._record_repair_delivery(tx, message_key, "transport", policy, {"status": status}, None,
                                             status if recorded else "receipt_refused")
            if not recorded:
                return False
            if status == "accepted":
                self._record_pr_owner_wake(tx, job_id, session_id, detail)
            elif status == "rejected":
                self._apply_repair_refusal(tx, message_key, policy)
            return True

    @staticmethod
    def _record_pr_owner_wake(tx: Queries, job_id: str, session_id: str, detail: dict[str, Any]) -> None:
        kind = "pr_owner_wake"
        tx.insert_event(
            job_id=job_id, session_id=session_id, kind=kind,
            body=json.dumps({**detail, "type": kind, "outcome": "owner_woken", "action_required": False}),
        )

    def _apply_repair_refusal(self, tx: Queries, message_key: str, policy: RepairPolicy | None) -> None:
        # The receipt belongs to the exact active command. During the RPC the
        # publisher can validate a new base for the same reviewed patch, but an
        # incompatible snapshot retires the command. Use that durable validation,
        # not the base observed before the send.
        row = tx.repair_at_pickup(message_key=message_key)
        if not row or row.state != "active":
            return
        repo, pr = row.repo, row.pr_number
        owner = tx.pr_owner(repo=repo, pr_number=pr)
        if (
            not owner or owner.owner_job_id != row.owner_job_id or owner.state != "open"
            or (owner.head_ref, owner.base_ref) != (row.branch, row.base_ref)
            or not self.is_pr_repair_owner(row.owner_job_id)
        ):
            return
        route = tx.repair_decision(repo=repo, publication=row.publication)
        facts = json.loads(route.facts)
        conflict = row.publication.startswith(CONFLICT_REBASE_PREFIX)
        circuit = tx.pr_repair_circuit(repo=repo, pr_number=pr)
        extra = circuit.extra_rounds if circuit else 0
        limit = self._pr_repair_base_limit(row, facts) + extra
        attempts = tx.repair_attempts(repo=repo, pr_number=pr).attempts
        blocked = conflict or bool(circuit and circuit.consultation_id)
        inputs = {
            "pr": pr, "status": "rejected", "attempts": attempts, "limit": limit,
            "can_retry": not blocked and attempts < limit, "validated_base": row.validated_base_sha,
        }
        effect = delivery_intent(policy, inputs)
        if effect == "retry" and not blocked and attempts < limit:
            tx.retry_refused_pr_repair(message_key=message_key)
            outcome = "retried"
        elif isinstance(effect, dict) and not blocked and self._trip_repair_circuit(
            tx, facts, dict(
                self._repair_key(row), validated_base_sha=row.validated_base_sha, patch_base_sha=row.patch_base_sha,
            ), effect, attempts, limit,
        ):
            # Resumption must still use a fresh receiver and charge the next attempt.
            tx.remember_pr_repair_refusal(message_key=message_key)
            outcome = "escalated"
        elif effect == "settle" or policy is None or not policy.requires_handoff:
            # Historical callbacks fell back to settlement for invalid or blocked effects.
            tx.retire_pr_repair(**self._repair_key(row), message_key=message_key, state="settled")
            outcome = "settled"
        else:
            # Keep the definitive transport receipt. An invalid or blocked typed
            # decision must not stand in for a settlement handoff; normal host
            # reconciliation can still retire the refused command.
            outcome = "withheld"
        self._record_repair_delivery(tx, message_key, "delivery_result", policy, inputs, effect, outcome)

    def continuation_current(self, session_id: str, settled_sequence: int, runner_last_sequence: int) -> str:
        session = self.q.session(id=session_id)
        if not session or session.runner_cursor < runner_last_sequence:
            return "wait"
        row = self.q.last_settled_sequence(session_id=session_id)
        if not row or row.sequence != settled_sequence:
            return "superseded"
        return (
            "current"
            if self.undriven_settled_sequence(session_id, runner_last_sequence) == settled_sequence
            else "superseded"
        )

    def accepted_inputs_without_turn(self, session_id: str, runner_last_sequence: int) -> list[str]:
        """Find acknowledged owner/drive input with no later Pi activity after one minute."""
        session = self.q.session(id=session_id)
        if not session or session.runner_cursor < runner_last_sequence:
            return []
        stalled = []
        for row in self.q.settled_owner_messages(session_id=session_id).limit(32).fetchall():
            accepted = self.q.command_accepted(session_id=session_id, command_id=row.command_id)
            driven = self.q.turn_after(session_id=session_id, seq=row.seq)
            if accepted and not driven:
                stalled.append(row.command_id)
        return stalled

    def consultation_messages(self, consultation_id: str) -> list[dict[str, Any]]:
        return [asdict(row) for row in self.q.consultation_messages(consultation_id=consultation_id).fetchall()]

    def consultation_applications(self, consultation_id: str, decision_revision: int) -> list[dict[str, Any]]:
        return [
            asdict(row)
            for row in self.q.consultation_applications(
                consultation_id=consultation_id, decision_revision=decision_revision
            ).fetchall()
        ]

    def console_pending_questions(self) -> list[dict[str, Any]]:
        """Questions still awaiting the owner, regardless of notification read state."""
        questions = [asdict(row) for row in self.q.pending_owner_questions().fetchall()]
        for row in questions:
            row["url"] = self.session_url(row["job_id"], row["session_id"], row["consultation_id"])
        return questions

    def needs_attention(self):
        questions = [asdict(row) for row in self.q.unread_owner_questions().fetchall()]
        for row in questions:
            row["url"] = self.session_url(row["job_id"], row["session_id"], row["consultation_id"])
        incidents = [asdict(row) for row in self.q.unread_owner_incidents().fetchall()]
        for row in incidents:
            model_error = row["kind"] == "model_error"
            prompt_not_started = row["kind"] == "initial_prompt_not_started"
            delivery_failed = row["kind"] in {"reply_delivery_failed", "drive_delivery_failed"}
            launch_deferred = row["kind"] == "launch_deferred"
            accepted_stalled = row["kind"] == "accepted_input_stalled"
            activation_unknown = row["kind"] == "activation_unknown"
            efficacy = row["kind"] == "efficacy_finding"
            row.update(
                consultation_id=None,
                title=(
                    "Efficacy watchdog finding"
                    if efficacy
                    else "Agent model turn failed"
                    if model_error
                    else "Agent prompt did not start"
                    if prompt_not_started
                    else "Agent message delivery needs attention"
                    if delivery_failed
                    else "Agent launch is deferred"
                    if launch_deferred
                    else "Pi acknowledged input but did not run"
                    if accepted_stalled
                    else "Agent drive needs reconciliation"
                    if activation_unknown
                    else "Agent runner disappeared"
                ),
                question=(
                    "The watchdog found a run that is not landing work and needs your judgment. Open the "
                    "flow for its finding and evidence."
                    if efficacy
                    else "Open the session to inspect the error and send a follow-up."
                    if model_error
                    else "Pi did not confirm a model run for the assignment. Inspect the session before recovery."
                    if prompt_not_started
                    else "Firestorm could not confirm that Pi accepted its next message. Inspect the session and runner before sending another."
                    if delivery_failed
                    else "Firestorm is retrying this launch. Open the activation details for the current reason."
                    if launch_deferred
                    else "Pi accepted a message but no later model turn was observed. Inspect this session before replaying input."
                    if accepted_stalled
                    else "Firestorm cannot prove the runner or command state. Inspect the activation before recovery."
                    if activation_unknown
                    else "The session is read-only. Inspect its history before recovering this activation."
                ),
                revision=0,
                state="incident",
                url=(
                    self.session_url(row["job_id"], row["session_id"])
                    if self.conversation_for_job(row["job_id"])
                    else f"/jobs/{row['job_id']}"
                    if efficacy
                    else f"/sessions/{row['session_id']}"
                ),
            )
        notifications = [
            {**asdict(row), "state": "notification", "revision": 0, "consultation_id": None,
             "url": self.session_url(row.job_id, row.session_id)}
            for row in self.q.unread_agent_notifications().fetchall()
        ]
        return sorted(questions + incidents + notifications, key=lambda row: row["created_at"], reverse=True)

    def record_model_incident(self, session_id: str, runner_sequence: int) -> None:
        if type(runner_sequence) is not int or runner_sequence < 1:
            raise ValueError("model incident requires a positive runner sequence")
        self._record_owner_incident(session_id, "model_error", str(runner_sequence))

    def record_runner_loss(self, session_id: str, transition_id: int) -> None:
        if type(transition_id) is not int or transition_id < 1:
            raise ValueError("runner loss requires a positive transition ID")
        self._record_owner_incident(session_id, "runner_loss", str(transition_id))

    def record_initial_prompt_incident(self, session_id: str) -> None:
        self._record_owner_incident(session_id, "initial_prompt_not_started", "initial")

    def record_reply_delivery_incident(self, session_id: str, command_id: str) -> None:
        self._record_owner_incident(session_id, "reply_delivery_failed", command_id)

    def record_drive_delivery_incident(self, session_id: str, command_id: str) -> None:
        self._record_owner_incident(session_id, "drive_delivery_failed", command_id)

    def record_efficacy_incident(self, session_id: str, finding: int) -> None:
        """The efficacy watchdog needs the director's judgment on a finding about this session's job."""
        self._record_owner_incident(session_id, "efficacy_finding", str(finding))

    def unanswered_questions_since(self, job_id: str, since: datetime) -> int:
        """How many of the job's questions to the director, asked since `since`, expired or were ignored."""
        row = self.q.job_unanswered_since(
            job_id=job_id, since=since.astimezone(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
        )
        return row.unanswered if row else 0

    def record_launch_deferred_incident(self, session_id: str) -> None:
        self._record_owner_incident(session_id, "launch_deferred", "launch")

    def retire_launch_deferred_incident(self, session_id: str) -> None:
        self.retire_delivery_incident(session_id, "launch_deferred", "launch")

    def record_accepted_input_stalled(self, session_id: str, command_id: str) -> None:
        self._record_owner_incident(session_id, "accepted_input_stalled", command_id)

    def retire_accepted_input_stalled(self, session_id: str, command_id: str) -> None:
        self.retire_delivery_incident(session_id, "accepted_input_stalled", command_id)

    def record_unknown_activation_incident(self, session_id: str) -> None:
        """Surface an agent whose drive state is unknown, unless a more specific open incident
        for the same session already says what is wrong with it."""
        if self.q.other_unread_incident(session_id=session_id):
            return
        self._record_owner_incident(session_id, "activation_unknown", "drive")

    def retire_unknown_activation_incident(self, session_id: str) -> None:
        self.retire_delivery_incident(session_id, "activation_unknown", "drive")

    def retire_delivery_incident(self, session_id: str, kind: str, command_id: str) -> None:
        if kind not in {
            "reply_delivery_failed",
            "drive_delivery_failed",
            "launch_deferred",
            "accepted_input_stalled",
            "activation_unknown",
        }:
            raise ValueError("unknown delivery incident kind")
        incident_id = str(uuid.uuid5(uuid.NAMESPACE_URL, f"firestorm:{kind}:{session_id}:{command_id}"))
        self.q.read_incident(id=incident_id)
        self.db.commit()

    def has_initial_prompt_incident(self, session_id: str) -> bool:
        return self.q.initial_prompt_incident(session_id=session_id) is not None

    def _record_owner_incident(self, session_id: str, kind: str, dedupe_key: str) -> None:
        session = self.q.session(id=session_id)
        if not session:
            raise ValueError("owner incident requires a registered session")
        self._insert_owner_incident(self.q, session.job_id, session_id, kind, dedupe_key)
        self.db.commit()

    @staticmethod
    def _insert_owner_incident(tx: Queries, job_id: str, session_id: str, kind: str, dedupe_key: str) -> None:
        incident_id = str(uuid.uuid5(uuid.NAMESPACE_URL, f"firestorm:{kind}:{session_id}:{dedupe_key}"))
        tx.record_owner_incident(id=incident_id, job_id=job_id, session_id=session_id, kind=kind, dedupe_key=dedupe_key)
        if kind != "activation_unknown":
            # The specific incident says what the generic "needs reconciliation" one could not.
            tx.read_unknown_activation_incidents(session_id=session_id)

    def mark_notification_read(self, notification_id: str) -> None:
        self.q.read_in_app_notification(id=notification_id)
        self.q.read_incident(id=notification_id)
        self.q.read_agent_notification(id=notification_id)
        self.db.commit()

    def enqueue_external_questions(self, *, channel: str, console_url: str, job_ids: tuple[str, ...]) -> int:
        """Freeze one delivery payload per current owner question and destination."""
        if not channel.startswith("webhook:"):
            raise ValueError("external notification channel must identify a webhook destination")
        if not job_ids:
            return 0
        rows = [asdict(row) for row in self.q.owner_questions_for_jobs(job_ids=json.dumps(list(job_ids))).fetchall()]
        inserted = 0
        for row in rows:
            notification_id = str(
                uuid.uuid5(uuid.NAMESPACE_URL, f"firestorm:{channel}:{row['consultation_id']}:{row['revision']}")
            )
            payload = {
                "type": "agent_question",
                "notification_id": notification_id,
                "consultation_id": row["consultation_id"],
                "revision": row["revision"],
                "job_id": row["job_id"],
                "title": row["title"],
                "question": row["question"],
                "url": console_url
                + (
                    self.session_url(row["job_id"], row["session_id"], row["consultation_id"])
                    if self.conversation_for_job(row["job_id"])
                    else self._standalone_question_url(row["consultation_id"])
                    or f"/sessions/{row['session_id']}?question={row['consultation_id']}"
                ),
            }
            inserted += self.q.queue_external_notification(
                id=notification_id,
                consultation_id=row["consultation_id"],
                revision=row["revision"],
                channel=channel,
                payload=json.dumps(payload, sort_keys=True, separators=(",", ":")),
            )
        self.db.commit()
        return inserted

    def enqueue_external_incidents(self, *, channel: str, console_url: str, job_ids: tuple[str, ...]) -> int:
        """Freeze a bounded owner escalation payload without exposing runner text."""
        if not channel.startswith("webhook:"):
            raise ValueError("external notification channel must identify a webhook destination")
        if not job_ids:
            return 0
        rows = [asdict(row) for row in self.q.owner_incidents_for_jobs(job_ids=json.dumps(list(job_ids))).fetchall()]
        titles = {
            "model_error": "Agent model turn failed",
            "runner_loss": "Agent runner disappeared",
            "initial_prompt_not_started": "Agent prompt did not start",
        }
        inserted = 0
        for row in rows:
            notification_id = str(uuid.uuid5(uuid.NAMESPACE_URL, f"firestorm:{channel}:incident:{row['id']}"))
            payload = {
                "type": "agent_incident",
                "notification_id": notification_id,
                "incident_id": row["id"],
                "kind": row["kind"],
                "job_id": row["job_id"],
                "session_id": row["session_id"],
                "title": titles.get(row["kind"], "Agent needs attention"),
                "url": console_url
                + (
                    self.session_url(row["job_id"], row["session_id"])
                    if self.conversation_for_job(row["job_id"])
                    else f"/sessions/{row['session_id']}"
                ),
            }
            # The existing notification table has no foreign key. External incident
            # rows use a prefixed subject in its legacy consultation_id column.
            inserted += self.q.queue_external_notification(
                id=notification_id,
                consultation_id=f"incident:{row['id']}",
                revision=0,
                channel=channel,
                payload=json.dumps(payload, sort_keys=True, separators=(",", ":")),
            )
        self.db.commit()
        return inserted

    def pending_external_notifications(
        self, *, channel: str, job_ids: tuple[str, ...], now: int, limit: int = 20
    ) -> list[dict[str, Any]]:
        if not job_ids:
            return []
        self.q.supersede_stale_external_notifications(channel=channel)
        self.db.commit()
        return [
            asdict(row)
            for row in self.q.due_external_notifications(channel=channel, now=now, job_ids=json.dumps(list(job_ids)))
            .limit(limit)
            .fetchall()
        ]

    def record_external_notification_attempt(
        self, notification_id: str, *, delivered: bool, next_attempt_at: int = 0, error: str = ""
    ) -> None:
        self.q.record_external_notification_attempt(
            delivery_state="delivered" if delivered else "retry",
            next_attempt_at=next_attempt_at,
            last_error=error[:160],
            delivered=int(delivered),
            id=notification_id,
        )
        self.db.commit()

    def actor_revision(self, job_id: str, session_class: str, revision: int | None = None) -> ActorRevision | None:
        if session_class not in admitted_session_classes("persona"):
            raise ValueError("unknown persona role")
        row = (
            self.q.latest_actor_bundle(job_id=job_id, role=session_class)
            if revision is None
            else self.q.actor_bundle(job_id=job_id, role=session_class, revision=revision)
        )
        return _actor_revision(row) if row else None

    def actor_revision_history(
        self, job_id: str, session_class: str, *, limit: int = 30, before: int | None = None
    ) -> list[ActorRevision]:
        if (
            session_class not in admitted_session_classes("persona")
            or not 1 <= limit <= 100
            or (before is not None and before < 1)
        ):
            raise ValueError("invalid persona history request")
        rows = self.q.actor_bundle_history(job_id=job_id, role=session_class, before=before).limit(limit).fetchall()
        return [_actor_revision(row) for row in rows]

    def graph_bundle(self, job_id: str, revision: int | None = None) -> GraphRevision | None:
        row = (
            self.q.latest_graph_revision(job_id=job_id)
            if revision is None
            else self.q.graph_revision(job_id=job_id, revision=revision)
        )
        if row is None:
            return None
        return GraphRevision(**{**asdict(row), "actor_refs": json.loads(row.actor_refs)})

    def instance_bundle(self, revision: int | None = None) -> dict[str, Any]:
        """The instance policy at `revision`, or its current one. The packaged policy is
        revision 1 the first time anything asks."""
        if revision is not None:
            row = self.wq.instance_bundle_at(revision=revision)
            return asdict(row) if row else None
        row = self.wq.instance_bundle()
        if row is None:
            with self.db:
                self.wq.insert_instance_bundle(revision=1, source=packaged_policy(), note="Packaged baseline")
            row = self.wq.instance_bundle()
        return asdict(row)

    def instance_bundle_history(self, *, limit: int = 30, before: int | None = None) -> list[dict[str, Any]]:
        if not 1 <= limit <= 100 or (before is not None and before < 1):
            raise ValueError("invalid instance policy history request")
        self.instance_bundle()
        return [asdict(row) for row in self.wq.instance_bundle_history(before=before, limit=limit).fetchall()]

    def add_instance_bundle(self, *, expected_revision: int, source: str, note: str) -> dict[str, int]:
        """Save a new instance policy revision; one that does not load is refused."""
        if type(expected_revision) is not int or expected_revision < 1:
            raise ValueError("expected instance policy revision is required")
        if not isinstance(note, str) or not 1 <= len(note.strip()) <= 500:
            raise ValueError("revision note must contain 1 to 500 characters")
        load_policy(source)
        with self.q.transaction(mode="IMMEDIATE"):
            current = self.wq.instance_bundle()
            if current is None or current.revision != expected_revision:
                raise ValueError("instance policy changed; reload before saving")
            self.wq.insert_instance_bundle(revision=expected_revision + 1, source=source, note=note.strip())
        return {"revision": expected_revision + 1}

    def cross_job_authorities(self) -> set[str]:
        """Return the jobs designated by the instance for cross-job coordination."""
        storms = self.wq.apex_storms().fetchall()
        chats = self.q.apex_conversations(mcp_owner=DIRECTOR_MCP_OWNER).fetchall()
        return {row.job_id for row in storms} | {row.job_id for row in chats}

    def storm_configuration(self, job_id: str) -> dict[str, Any] | None:
        row = self.wq.storm_configuration(job_id=job_id)
        if row is None:
            return None
        return {**asdict(row), "options": json.loads(row.options), "defaults": json.loads(row.defaults)}

    def note_chat_model_choice(self, choice: Any) -> None:
        """Remember that a model was chosen for a chat or a storm's head, for the picker's recently used models.

        Writes in the caller's transaction; a caller outside one commits it."""
        try:
            choice = validate_chat_model(choice)
        except ValueError:
            return
        self.q.note_chat_model_choice(provider=choice["provider"], model=choice["model"])

    def recent_chat_models(
        self, *, limit: int = 5, scan: int = 80, offered: list[dict[str, str]] | None = None
    ) -> list[dict[str, str]]:
        """The models most recently chosen for a chat or a storm's head, newest first, each once, at most `limit`.

        The choices noted as they are made come first. Before any were noted (an instance older than the noting),
        the most recently updated jobs' settings fill in: a chat's or storm's settings hold a model only when one
        was picked for it. Given `offered` (Pi's catalog), only those models count, and older choices fill the
        places of any it no longer offers."""

        def wanted(model: dict[str, str]) -> bool:
            return model not in recent and (offered is None or model in offered)

        recent: list[dict[str, str]] = []
        for row in self.q.recent_chat_model_choices(limit=scan).fetchall():
            model = {"provider": row.provider, "model": row.model}
            if wanted(model):
                recent.append(model)
                if len(recent) == limit:
                    return recent
        for job in self.jobs(include_conversations=True)[:scan]:
            settings = self.conversation_configuration(job["id"]) or self.storm_configuration(job["id"])
            try:
                choice = validate_chat_model((settings or {}).get("options", {}).get("chat_model"))
            except ValueError:
                continue
            model = {"provider": choice["provider"], "model": choice["model"]}
            if wanted(model):
                recent.append(model)
                if len(recent) == limit:
                    break
        return recent

    def keep_chat_settings(self, job_id: str, settings: dict[str, Any]) -> bool:
        """Keep a head's compaction threshold (or other launch option) in its chat or storm settings, as a new
        revision with the same goal: the head keeps its session, and resumes with it. A model change is
        kept from its chat_model_changed event (_persist_head_chat_model). False if it has no settings."""
        with self.q.transaction(mode="IMMEDIATE") as tx:
            if launch := self.conversation_configuration(job_id):
                current = launch["options"]
            elif storm := self.storm_configuration(job_id):
                current = storm["options"]
            else:
                return False
            options = {**current, **{key: value for key, value in settings.items() if value is not None}}
            for key, value in settings.items():
                if value is None:
                    options.pop(key, None)
            if launch:
                launch = {**launch, "options": options}
                self._scope_conversation_options(launch, tx.job(id=job_id).parent_job_id)
            if options == current:
                return True
            if launch:
                validate_source(job_id, launch["kind"], options)
                tx.update_conversation_launch(
                    id=self.conversation_for_job(job_id)["id"],
                    launch=json.dumps({**launch, "revision": launch["revision"] + 1}),
                )
                return True
        self.revise_storm_configuration(
            job_id, expected_revision=storm["revision"], options=options, note="Director changed the chat settings"
        )
        return True

    @staticmethod
    def _scope_conversation_options(launch: dict[str, Any], parent_job_id: str | None) -> None:
        if launch.get("started_by") or launch.get("bounded") or parent_job_id:
            # A delegated conversation does not inherit the director's control setting in either location.
            launch.pop(_CONVERSATION_CONTROL_OPTION, None)
            options = launch["options"]
            options[_CONVERSATION_CONTROL_OPTION] = False
            # An older delegated read-only chat keeps its task but no longer gets the director's prompt.
            if (initial_prompt := options.pop("initial_prompt", None)) is not None:
                options["goal"] = initial_prompt

    def conversation_configuration(self, job_id: str) -> dict[str, Any] | None:
        row = self.q.conversation_launch(job_id=job_id)
        if row is None:
            return None
        launch = json.loads(row.launch)
        if (
            launch["options"].get(_CONVERSATION_CONTROL_OPTION) is True
            and launch.get("started_by") == DIRECTOR_MCP_OWNER
            and launch.get("created_by") is None
            and not (launch.get("bounded") or row.parent_job_id)
        ):
            # The old direct MCP launch used the delegation field to record who could close it.
            # This actor ID is reserved for the authenticated director tool, never an in-agent caller.
            launch["created_by"] = launch.pop("started_by")
        # Enforce the boundary for already-persisted helpers as well as new ones.
        self._scope_conversation_options(launch, row.parent_job_id)
        return launch

    def fork_metadata(self, job_id: str) -> dict[str, Any]:
        """Durable fork provenance, retained even when a conversation is promoted."""
        row = self.q.execution_fork(job_id=job_id)
        return asdict(row) if row else {}

    def fork_snapshot(self, job_id: str, at_seq: int | None) -> dict[str, Any]:
        """Pin an inclusive console-event cutoff; sequence numbers are not JSONL line numbers."""
        if at_seq is not None and (type(at_seq) is not int or at_seq < 0):
            raise ValueError("at_seq must be a nonnegative integer")
        with self.q.transaction(mode="IMMEDIATE"):
            latest = self.q.fork_cutoff(job_id=job_id)
            seq = at_seq if at_seq is not None else (latest.seq or 0)
            if seq and not self.q.fork_event(job_id=job_id, seq=seq):
                raise ValueError("at_seq is unavailable for this execution owner")
            session = self.q.fork_session(job_id=job_id, seq=seq, task_ref=f"goal:{job_id}")
            if session is None:
                raise ValueError("this execution owner has no recorded head transcript at the cutoff")
            if source := self.q.session(id=session.id):
                self._recover_native_slice(self.q, source)
            history = self.q.fork_history(job_id=job_id, seq=seq, task_ref=f"goal:{job_id}").fetchall()
            return {
                "seq": seq,
                "session_id": session.id,
                "events": [{**asdict(row), "body": json.loads(row.body)} for row in history],
            }

    def discard_unpublished_fork(self, job_id: str) -> None:
        """Roll back failed staging; never remove an admitted conversation."""
        with self.q.transaction(mode="IMMEDIATE") as tx:
            job = self.job(job_id)
            if job is None:
                return
            if job["state"] != "paused" or not self.fork_metadata(job_id):
                raise ValueError("cannot discard a published fork")
            tx.delete_fork_events(job_id=job_id)
            tx.delete_fork_transcript_slices(job_id=job_id)
            tx.delete_fork_transcript_segments(job_id=job_id)
            tx.delete_fork_sessions(job_id=job_id)
            tx.delete_conversation(id=job_id)
            tx.delete_execution_fork(job_id=job_id)
            tx.delete_fork_job(job_id=job_id)

    def register_fork(
        self,
        conversation_id: str,
        title: str,
        *,
        options: dict[str, Any],
        defaults: dict[str, Any],
        provenance: dict[str, Any],
        activation_id: str,
        transcript_path: Path,
        native_session_id: str,
        end_offset: int,
    ) -> None:
        """Publish a fully staged fork atomically, without replaying historical side effects."""
        config = validate_source(conversation_id, SUPERVISE, options)
        launch = {"kind": SUPERVISE, "revision": 1, "options": options, "defaults": defaults}
        with self.q.transaction(mode="IMMEDIATE") as tx:
            if self.job(conversation_id):
                raise ValueError(f"there is already an execution owner {conversation_id}")
            tx.upsert_job(id=conversation_id, title=title, tracker=f"conversation:{config.repo}", dispatch_managed=0)
            # Until dispatch records commit, even a concurrently ticking dispatcher must not
            # admit this owner. A crash between databases leaves a safely paused snapshot.
            tx.set_job_state(job_id=conversation_id, state="paused")
            tx.insert_conversation(
                id=conversation_id,
                job_id=conversation_id,
                project=config.repo,
                forge=config.forgejo_url.rstrip("/"),
                mode="implementer",
                launch=json.dumps(launch),
            )
            tx.insert_execution_fork(job_id=conversation_id, **provenance)
            tx.register_session(
                id=activation_id,
                job_id=conversation_id,
                session_class="supervisor",
                daemon="Fork",
                tasking=title,
                task_ref=f"goal:{conversation_id}",
                status="archived",
            )
            # Pin only the copied prefix. A resumed runner shares this segment but
            # starts its own slice at the end of the prefix; no summary cursor is
            # created for the bootstrap, so none of the inherited work is billed.
            segment_id = uuid.uuid4().hex
            tx.insert_transcript_segment(
                segment_id=segment_id, session_id=activation_id, harness="pi",
                native_session_id=native_session_id, path=str(transcript_path),
            )
            tx.insert_activation_transcript_slice(
                activation_id=activation_id, segment_id=segment_id, start_offset=0, end_offset=end_offset,
            )

    @staticmethod
    def _record_imported_session(
        tx: Queries, job_id: str, title: str, session_class: str, activation_id: str, session_file: Path,
        imported: PiSessionImport,
    ) -> None:
        tx.register_session(
            id=activation_id, job_id=job_id, session_class=session_class, task_ref=f"goal:{job_id}", tasking=title,
            daemon="Imported Pi session", status="hibernated",
        )
        tx.set_session_status(id=activation_id, status="hibernated", ended_at=None)
        kind = "pi_session_imported"
        tx.insert_event(job_id=job_id, session_id=activation_id, kind=kind, body=json.dumps({
            "type": kind, "pi": {"sessionId": imported.id, "sessionFile": str(session_file)},
        }))
        for ordinal, message in enumerate(imported.messages):
            if message.role in {"user", "assistant"}:
                # Provenance only, not a queued prompt or a message from the Firestorm director.
                tx.insert_session_message(
                    idempotency_key=f"{activation_id}:import:{ordinal}", session_id=activation_id,
                    message=message.text, status="imported", attachments="[]",
                )
            # The console reads events, not the message delivery outbox. Record only
            # inert text and never re-ingest historical runner/usage/extension events.
            tx.insert_event(job_id=job_id, session_id=activation_id, kind="message_end", body=json.dumps({
                "type": "message_end", "message": {"role": message.role, "content": message.text},
            }))

    def register_conversation_config(
        self,
        conversation_id: str,
        title: str,
        mode: str,
        *,
        options: dict[str, Any],
        defaults: dict[str, Any],
        created_by: str | None = None,
        started_by: str | None = None,
        bounded: bool = False,
        original_assignment: str | None = None,
        parent_job_id: str | None = None,
        root_id: str | None = None,
        imported_session: tuple[str, Path, PiSessionImport] | None = None,
    ) -> None:
        """Register a conversation and any imported history in one console transaction."""
        launch = {
            "kind": SUPERVISE,
            "revision": 1,
            "options": dict(options),
            "defaults": defaults,
            **({"created_by": created_by} if created_by is not None else {}),
            **({"started_by": started_by} if started_by is not None else {}),
            **({"bounded": True} if bounded else {}),
        }
        self._scope_conversation_options(launch, parent_job_id)
        config = validate_source(conversation_id, SUPERVISE, launch["options"])
        with self.q.transaction(mode="IMMEDIATE") as tx:
            if self.job(conversation_id):
                raise ValueError(f"there is already an execution owner {conversation_id}")
            tx.upsert_job(
                id=conversation_id, title=title, tracker=f"{CONVERSATION_TRACKER}:{config.repo}", dispatch_managed=0
            )
            tx.insert_original_assignment(
                job_id=conversation_id,
                original_assignment=original_assignment or options.get("initial_prompt") or options["goal"],
            )
            if parent_job_id:
                tx.set_job_parent(job_id=conversation_id, parent_job_id=parent_job_id)
            tx.insert_conversation(
                id=conversation_id,
                job_id=conversation_id,
                project=config.repo,
                forge=config.forgejo_url.rstrip("/"),
                mode=mode,
                launch=json.dumps(launch),
            )
            if root_id:
                self.envelopes.link(job_cause(conversation_id), root_id)
            if imported_session is not None:
                session_class = interactive_head_session_class() if config.interactive else "supervisor"
                self._record_imported_session(tx, conversation_id, title, session_class, *imported_session)

    def promote_conversation(
        self,
        conversation_id: str,
        *,
        goal: str | None = None,
        title: str | None = None,
        template: str | None = None,
    ) -> dict[str, Any]:
        """Graduate a detached conversation into a semi-autonomous storm, preserving its
        job_id, activation transcript history, and ledger home (`plan.jsonl`)."""
        conversation = self.conversation(conversation_id)
        if conversation is None:
            raise ValueError(f"there is no conversation {conversation_id}")
        if self.fork_metadata(conversation["job_id"]):
            raise ValueError("cannot promote a local-only fork until autonomous Git is isolated")
        if conversation["state"] in {ARCHIVED, DONE, STOPPED}:
            raise ValueError("cannot promote a closed conversation")
        job_id = conversation["job_id"]
        launch = self.conversation_configuration(job_id)
        if launch is None:
            raise ValueError("this conversation has no launch configuration to promote")
        options = dict(launch["options"])
        if options.get("text_only"):
            raise ValueError("cannot promote a text-only conversation")
        options.pop("interactive", None)
        options.pop("apex", None)
        options.pop("initial_prompt", None)
        options.pop("minions", None)
        if goal and goal.strip():
            options["goal"] = goal.strip()
        if title and title.strip():
            options["title"] = title.strip()
        if template is not None:
            options["template"] = template
        config = validate_source(job_id, SUPERVISE, options)
        new_title = options.get("title") or conversation["title"]
        with self.q.transaction(mode="IMMEDIATE") as tx:
            current = tx.conversation(id=conversation_id)
            if current is None or current.job_id != job_id:
                raise ValueError(f"there is no conversation {conversation_id}")
            if current.state in {ARCHIVED, DONE, STOPPED}:
                raise ValueError("cannot promote a closed conversation")
            # Wake delivery needs the conversation row to hand queued input to its next runner.
            # Check under the same transaction as queue_session_message and delete_conversation.
            reopen = tx.conversation_reopen_prompt(job_id=job_id)
            if tx.conversation_has_input_to_deliver(job_id=job_id) or (reopen and reopen.reopen_prompt is not None):
                raise ValueError("cannot promote: wait for pending input to reach the conversation, then retry")
            if tx.parked_head_needs_consultation_route(job_id=job_id):
                raise ValueError("cannot promote while a parked head still needs its consultation reply route")
            # Older helpers can have a delegator only in the launch, which promotion deletes.
            if started_by := launch.get("started_by"):
                tx.set_job_parent(job_id=job_id, parent_job_id=started_by)
            elif launch.get("bounded") and not tx.job(id=job_id).parent_job_id:
                raise ValueError("cannot promote a bounded conversation without a recorded delegator")
            tx.set_job_tracker(job_id=job_id, tracker=f"goal:{config.repo}", title=new_title)
            self.q.set_job_project(job_id=job_id, project=config.repo, forge=config.forgejo_url.rstrip("/"))
            self.wq.import_storm_configuration(
                job_id=job_id,
                source_name="goal",
                kind=SUPERVISE,
                options=json.dumps(options),
                defaults=json.dumps(launch["defaults"]),
            )
            tx.delete_conversation(id=conversation_id)
        return {"job_id": job_id, "url": f"/jobs/{job_id}", "template": template}

    def demote_storm(self, job_id: str) -> dict[str, Any]:
        """Pause a goal storm's autonomy and drop into a writable detached chat session on
        its working branch, preserving its job_id, transcript history, and ledger home."""
        job = self.job(job_id)
        if job is None:
            raise ValueError(f"there is no storm {job_id}")
        if self.conversation_for_job(job_id):
            raise ValueError(f"{job_id} is already a conversation")
        if not str(job["tracker"]).startswith("goal:"):
            raise ValueError("only goal-driven storms can be taken over in chat")
        if job["state"] == ARCHIVED:
            raise ValueError("cannot take over an archived storm")
        cfg = self.storm_configuration(job_id)
        if cfg is None:
            raise ValueError("this storm has no structured configuration to demote")
        options = dict(cfg["options"])
        options["interactive"] = True
        options["apex"] = not (job["parent_job_id"] or self.fork_metadata(job_id))
        options["minions"] = []
        options["allocation"] = {"tokens": 1}
        options.pop("initial_prompt", None)
        config = validate_source(job_id, SUPERVISE, options)
        launch = {
            "kind": SUPERVISE,
            "revision": cfg["revision"] + 1,
            "options": options,
            "defaults": cfg["defaults"],
        }
        with self.q.transaction(mode="IMMEDIATE") as tx:
            tx.set_job_tracker(job_id=job_id, tracker=f"{CONVERSATION_TRACKER}:{config.repo}", title=job["title"])
            tx.set_job_state(job_id=job_id, state="running")
            tx.insert_conversation(
                id=job_id,
                job_id=job_id,
                project=config.repo,
                forge=config.forgejo_url.rstrip("/"),
                mode="implementer",
                launch=json.dumps(launch),
            )
        return {"conversation_id": job_id, "job_id": job_id, "url": f"/conversations/{job_id}"}

    def register_conversation(self, conversation_id: str, title: str, mode: str, source: str) -> None:
        """Register stable navigation and dispatch ownership together, before admission."""
        workflow = SavedGraph()
        workflow.load(source=source)
        _, definition, defaults = self._source_definition(workflow)
        self.register_conversation_config(
            conversation_id, title, mode, options=definition["options"], defaults=defaults
        )

    def register_storm_config(
        self,
        job_id: str,
        title: str,
        tracker: str,
        *,
        options: dict[str, Any],
        defaults: dict[str, Any],
        source_name: str = "goal",
        parent_job_id: str | None = None,
        root_id: str | None = None,
    ) -> None:
        """Register a storm directly from structured options and actor defaults (no legacy chart)."""
        config = validate_source(job_id, SUPERVISE, options)
        with self.q.transaction(mode="IMMEDIATE") as tx:
            if self.job(job_id):
                raise ValueError(f"there is already a job {job_id}")
            tx.upsert_job(id=job_id, title=title, tracker=tracker, dispatch_managed=0)
            self._capture_storm_assignment(tx, job_id, options)
            if parent_job_id or config.parent:
                tx.set_job_parent(job_id=job_id, parent_job_id=parent_job_id or config.parent)
            self.q.set_job_project(job_id=job_id, project=config.repo, forge=config.forgejo_url.rstrip("/"))
            self.wq.import_storm_configuration(
                job_id=job_id,
                source_name=source_name,
                kind=SUPERVISE,
                options=json.dumps(options),
                defaults=json.dumps(defaults),
            )
            if root_id:
                self.envelopes.link(job_cause(job_id), root_id)

    @staticmethod
    def _capture_storm_assignment(tx: Queries, job_id: str, options: dict[str, Any]) -> None:
        assignment = options.get("initial_prompt") or options["goal"]
        if subgoals := options.get("subgoals"):
            assignment += "\n\nInitial subgoals:\n" + "\n".join(f"{i}. {goal}" for i, goal in enumerate(subgoals, 1))
        tx.insert_original_assignment(job_id=job_id, original_assignment=assignment)

    def import_storm_configuration(self, job_id: str, bundle: SavedGraphBundle) -> dict[str, Any]:
        """Import the saved settings and actor defaults of an existing storm once."""
        workflow = SavedGraph.from_bundle(bundle)
        name, source, defaults = self._source_definition(workflow)
        with self.db:
            self._save_storm_configuration(job_id, name, source, defaults)
        return self.storm_configuration(job_id)

    def _save_storm_configuration(
        self, job_id: str, name: str, source: dict[str, Any], defaults: dict[str, Any],
    ) -> None:
        config = source["settings"]
        if config.parent:
            self.q.set_job_parent(job_id=job_id, parent_job_id=config.parent)
        self.q.set_job_project(job_id=job_id, project=config.repo, forge=config.forgejo_url.rstrip("/"))
        self.wq.import_storm_configuration(
            job_id=job_id,
            source_name=name,
            kind=source["kind"],
            options=json.dumps(source["options"]),
            defaults=json.dumps(defaults),
        )

    @staticmethod
    def _source_definition(workflow: SavedGraph) -> tuple[str, dict[str, Any], dict[str, Any]]:
        if len(workflow.sources) != 1:
            raise ValueError("a watched job declares exactly one source")
        [(name, source)] = workflow.sources.items()
        return name, source, dict(workflow.actor_defaults())

    def revise_storm_configuration(
        self, job_id: str, *, expected_revision: int, options: dict[str, Any], note: str
    ) -> int:

        with self.wq.transaction(mode="IMMEDIATE") as tx:
            row = self.storm_configuration(job_id)
            if row is None or row["revision"] != expected_revision:
                raise ValueError("storm settings changed; reload before saving")
            config = validate_source(job_id, row["kind"], options)
            self.q.set_job_project(job_id=job_id, project=config.repo, forge=config.forgejo_url.rstrip("/"))
            tx.revise_storm_configuration(
                job_id=job_id, expected_revision=expected_revision, options=json.dumps(options), note=note[:500]
            )
        return expected_revision + 1

    def _resolve_actor_refs(self, job_id: str, refs: ActorRefs) -> dict[str, ActorRevision]:
        if (
            not isinstance(refs, dict)
            or not set(refs) <= set(admitted_session_classes("source"))
            or any(type(revision) is not int or revision < 1 for revision in refs.values())
        ):
            raise ValueError("graph needs one versioned pointer per persona")
        actors = {}
        for session_class, pinned_revision in refs.items():
            actor = self.actor_revision(job_id, session_class, pinned_revision)
            if actor is None:
                raise ValueError("graph points to a missing persona revision")
            actors[session_class] = actor
        return actors

    def current_graph_bundle(self, job_id: str) -> SavedGraphBundle | None:
        return self.resolved_graph_bundle(job_id, None)

    def resolved_graph_bundle(self, job_id: str, revision: int | None) -> SavedGraphBundle | None:
        graph = self.graph_bundle(job_id, revision)
        if graph is None:
            return None
        return SavedGraphBundle(
            job_id=graph.job_id,
            revision=graph.revision,
            source=graph.source,
            actor_refs=graph.actor_refs,
            note=graph.note,
            created_at=graph.created_at,
            actor_revisions=self._resolve_actor_refs(job_id, graph.actor_refs),
        )

    def add_actor_revision(
        self,
        job_id: str,
        session_class: str,
        *,
        expected_revision: int,
        config: dict[str, Any],
        template_source: str,
        note: str,
        select_in_graph: bool = True,
    ) -> dict[str, int]:
        profile = validate_actor_profile(session_class, config, template_source)
        if type(expected_revision) is not int or expected_revision < 1:
            raise ValueError("expected persona revision is required")
        if not isinstance(note, str) or not 1 <= len(note.strip()) <= 500:
            raise ValueError("revision note must contain 1 to 500 characters")
        if type(select_in_graph) is not bool:
            raise ValueError("select_in_graph must be a boolean")
        with self.q.transaction(mode="IMMEDIATE") as tx:
            current = self.actor_revision(job_id, session_class)
            if current is None or current.revision != expected_revision:
                raise ValueError("persona changed; reload before saving")
            revision = expected_revision + 1
            tx.insert_actor_bundle(
                job_id=job_id,
                role=session_class,
                revision=revision,
                config=json.dumps(profile.config, sort_keys=True),
                template_source=profile.template_source,
                note=note.strip(),
            )
            graph = self.graph_bundle(job_id)
            graph_revision = graph.revision
            if select_in_graph:
                refs = dict(graph.actor_refs)
                refs[session_class] = revision
                actors = self._resolve_actor_refs(job_id, refs)
                workflow = SavedGraph()
                workflow.load(source=graph.source, actor_profiles=actors)
                graph_revision += 1
                tx.insert_graph_revision(
                    job_id=job_id,
                    revision=graph_revision,
                    source=graph.source,
                    actor_refs=json.dumps(refs, sort_keys=True),
                    note=f"Select {session_class} revision {revision}: {note.strip()}",
                )
            return {"persona_revision": revision, "graph_revision": graph_revision}

    def add_graph_bundle(
        self, job_id: str, *, expected_revision: int, source: str, actor_refs: ActorRefs, note: str
    ) -> dict[str, int]:
        if self.storm_configuration(job_id):
            raise ValueError("this job takes its workflow from an applied Stormfile")
        if type(expected_revision) is not int or expected_revision < 1:
            raise ValueError("expected graph revision is required")
        if not isinstance(note, str) or not 1 <= len(note.strip()) <= 500:
            raise ValueError("revision note must contain 1 to 500 characters")
        with self.q.transaction(mode="IMMEDIATE"):
            current = self.graph_bundle(job_id)
            if current is None or current.revision != expected_revision:
                raise ValueError("graph changed; reload before saving")
            return {"graph_revision": self._insert_graph_bundle(job_id, expected_revision, source, actor_refs, note)}

    def _insert_graph_bundle(
        self, job_id: str, previous_revision: int, source: str, actor_refs: ActorRefs, note: str
    ) -> int:
        probe = SavedGraph()
        probe.load(source=source)
        if not isinstance(actor_refs, dict) or set(actor_refs) != set(probe.actors):
            raise ValueError("graph needs one versioned pointer per persona")
        actors = self._resolve_actor_refs(job_id, actor_refs)
        workflow = SavedGraph()
        workflow.load(source=source, actor_profiles=actors)
        if len(workflow.sources) == 1:
            [entry] = workflow.sources.values()
            config = entry["settings"]
            self.q.set_job_project(job_id=job_id, project=config.repo, forge=config.forgejo_url.rstrip("/"))
        revision = previous_revision + 1
        self.q.insert_graph_revision(
            job_id=job_id,
            revision=revision,
            source=source,
            actor_refs=json.dumps(actor_refs, sort_keys=True),
            note=note.strip(),
        )
        return revision
            # Keep the existing save receipt keys.
