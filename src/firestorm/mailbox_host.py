"""Classical dispatch reflex: replay acknowledgements, expire, promote and deliver.

This runs in dispatch, never in a Pi tool call or the read-only web process. Both
runner sends and cross-database consultation writes use stable idempotency keys.
"""

from __future__ import annotations

import asyncio
import json
import time
from pathlib import Path
from typing import Any, Callable

from firestorm.envelopes import input_cause
from firestorm.mailbox import Mailbox, failure_id
from firestorm.mailbox_policy import resolve_policy
from firestorm.runtime.journal import runner_journal_path
from firestorm.runtime.runner_client import (
    RunnerBusy,
    RunnerClient,
    RunnerNotConnected,
    RunnerRejected,
    RunnerSuspended,
    RunnerUnsupported,
)


class MailboxHost:
    def __init__(
        self,
        mailbox: Mailbox,
        store: Any,
        instance_root: Path,
        messenger: Callable[[str], Any] | None = None,
        *,
        clock: Callable[[], float] = time.time,
    ) -> None:
        self.mailbox, self.store = mailbox, store
        self.instance_root = instance_root
        self.clock = clock
        self.messenger = messenger or (
            lambda sid: RunnerClient(
                instance_root / "activations" / sid / "control.sock",
                instance_root / "activations" / sid / "events.sock",
                instance_root / "driver" / sid / "driver.sock",
            )
        )

    def target(self, actor: str, sid: str | None = None, *, allow_paused: bool = False) -> str | None:
        job = self.store.job(actor)
        unavailable = {"stopped", "archived", "failed"} | (set() if allow_paused else {"paused"})
        if not job or job["state"] in unavailable or self.store.conversation_closed(actor):
            return None
        sessions = [
            s
            for s in self.store.console_sessions(actor)
            if s["status"] == "running"
            and self.mailbox.q.ended(self.mailbox.db, session_id=s["id"]) is None
            and self.mailbox.q.unsupported(self.mailbox.db, session_id=s["id"]) is None
        ]
        if sid:
            return sid if any(s["id"] == sid for s in sessions) else None
        role = self.mailbox.policy(actor)["primary_role"]
        candidates = [s for s in sessions if s["session_class"] == role]
        return candidates[0]["id"] if len(candidates) == 1 else None

    def _journal(self, actor: str, sid: str) -> None:
        """Read the runner's durable journal without depending on a live console.

        Byte offsets and observed event effects commit together. A partial final line
        is retried, and journal gaps/corruption are never silently skipped.
        """
        path = runner_journal_path(self.instance_root / "activations" / sid)
        key = f"file:{sid}"
        session = self.store.console_session(sid)
        web_cursor = int(session["runner_cursor"]) if session else None
        mailbox_cursor = self.mailbox.cursor(sid)
        try:
            with path.open("rb") as stream:
                offset = self.mailbox.cursor(key)
                # A pre-accounting dispatcher may already have seen bytes the console has not.
                if (web_cursor is None or web_cursor >= mailbox_cursor) and path.stat().st_size >= offset:
                    stream.seek(offset)
                while line := stream.readline():
                    if not line.endswith(b"\n"):
                        break
                    record = json.loads(line)
                    sequence = record.get("sequence")
                    if (
                        record.get("activation_id") != sid
                        or type(sequence) is not int
                        or sequence < 1
                        or not isinstance(record.get("type"), str)
                    ):
                        break
                    if sequence > mailbox_cursor + 1:
                        break
                    # Both readers use the console's transactional journal cursor.
                    if web_cursor is not None and sequence > web_cursor:
                        self.store.append_runner_event(sid, record)
                        web_cursor = sequence
                    if sequence <= mailbox_cursor:
                        continue
                    with self.mailbox.transaction():
                        self.mailbox.observe(actor, sid, {**record, "runner_sequence": sequence})
                        self.mailbox.q.advance_cursor(self.mailbox.db, session_id=key, sequence=stream.tell())
                    mailbox_cursor = sequence
            if session and session["status"] == "running":
                self.store.recover_native_slice(sid)
        except (OSError, ValueError, TypeError):
            # Web-ingested copies below are also valid evidence. One absent/corrupt
            # runner journal must not stop other actors' delivery and TTL handling.
            return

    def replay(self) -> None:
        for job in self.store.jobs(include_conversations=True):
            for session in self.store.console_sessions(job["id"]):
                sid = session["id"]
                self._journal(job["id"], sid)
                cursor_key = f"web:{sid}"
                cursor = self.mailbox.cursor(cursor_key)
                for event in self.store.events(sid, after=cursor):
                    if "runner_sequence" in event:
                        self.mailbox.observe(job["id"], sid, event)
                    with self.mailbox.transaction():
                        self.mailbox.q.advance_cursor(self.mailbox.db, session_id=cursor_key, sequence=event["seq"])

    def project_envelopes(self) -> None:
        """Project the durable transport into accounting, replayable across either DB commit."""
        rows = list(self.mailbox.q.plan_messages(self.mailbox.db))
        if not rows:
            return
        with self.store.q.transaction(mode="IMMEDIATE"):
            for row in rows:
                dispatch = f"mailbox:{row['id']}"
                root = row["plan_root_id"]
                self.store.envelopes.begin(
                    dispatch, "message", row["queued_at"], root_id=None if root == dispatch else root
                )
                if row["settled_at"] is not None:
                    self.store.envelopes.finish(dispatch, row["settled_at"])
        with self.mailbox.transaction():
            for row in rows:
                if row["settled_at"] is not None:
                    self.mailbox.q.plan_accounted(self.mailbox.db, id=row["id"], at=row["settled_at"])

    def bind_missing(self) -> None:
        for job in self.store.jobs(include_conversations=True):
            if not self.mailbox.policy(job["id"])["bound"]:
                try:
                    declaration = resolve_policy(self.store, self.instance_root, job["id"])
                except ValueError:
                    # Missing/invalid authority is not unrestricted legacy authority.
                    continue
                self.mailbox.configure(job["id"], declaration)

    def reconcile_ended(self, now: float) -> None:
        for row in self.mailbox.pending():
            if row["state"] != "acknowledged":
                continue
            delivery = self.mailbox.q.delivery(self.mailbox.db, id=row["id"])
            if delivery:
                session = self.store.console_session(delivery["session_id"])
                if not session or session["status"] == "archived":
                    self.mailbox.settle(
                        row["id"], now=now, rejected=True, reason="runner ended before processing settled"
                    )

    def failures(self, now: float) -> None:
        for row in list(self.mailbox.q.unhandled_failures(self.mailbox.db)):
            message = dict(row)
            payload = json.loads(message["payload_json"])
            original = (
                self.mailbox.get(payload.get("failed_message_id", ""))
                if self.mailbox.q.recovery(self.mailbox.db, id=message["id"])
                else None
            )
            # Notice creation and the original handled marker are one dispatch commit.
            # Recovery of an older interrupted write reuses its exact persisted envelope.
            # Like actor sends, recovery notices serialize admission with idle child close.
            with self.mailbox.console_admission(self.store.q.transaction(mode="IMMEDIATE")):
                notice = self.mailbox.get(failure_id(message["id"]))
                if notice and self.mailbox.q.recovery(self.mailbox.db, id=notice["id"]):
                    self.mailbox.q.failure_handled(self.mailbox.db, id=message["id"], now=now)
                    continue
                sender = self.target(message["from_actor"], allow_paused=True)
                if sender and original is None:
                    self.mailbox.send(
                        message["to_actor"],
                        message["from_actor"],
                        {
                            "message": f"Mailbox delivery {message['id']} failed: {message['dead_letter_reason']}",
                            "failed_message_id": message["id"],
                            "session_id": None,
                        },
                        id=failure_id(message["id"]),
                        kind="escalation",
                        parent_msg_id=message["id"],
                        correlation_id=message["correlation_id"],
                        now=now,
                        system=True,
                    )
                    self.mailbox.q.failure_handled(self.mailbox.db, id=message["id"], now=now)
                    continue
            # The fallback consultation is idempotent and opens its own console transaction.
            self.store.mailbox_consultation(original or message)
            with self.mailbox.transaction():
                self.mailbox.q.failure_handled(self.mailbox.db, id=message["id"], now=now)

    async def _deliver_actor(
        self, messages: list[dict[str, Any]], clock: Callable[[], float], slots: asyncio.Semaphore
    ) -> None:
        async with slots:
            for pending in messages:
                # A previous receiver may have consumed time. Recheck at actual admission,
                # after replaying any on-time acknowledgements, never at pass-start time.
                self.replay()
                now = clock()
                self.mailbox.maintain(now=now)
                message = self.mailbox.get(pending["id"])
                if not message or message["state"] not in {"queued", "delivered"}:
                    continue
                with self.mailbox.transaction():
                    if not self.mailbox.admitted(message, now=now):
                        continue
                payload = json.loads(message["payload_json"])
                prior = self.mailbox.q.delivery(self.mailbox.db, id=message["id"])
                sid = self.target(message["to_actor"], prior["session_id"] if prior else payload.get("session_id"))
                if not sid or self.store.awaiting_owner_input_for_session(sid):
                    continue
                self.mailbox.delivered(message["id"], sid, now=now)
                if root := message["plan_root_id"]:
                    with self.store.q.transaction(mode="IMMEDIATE"):
                        self.store.envelopes.link(input_cause(sid, message["id"]), root)
                envelope = json.dumps(
                    {
                        key: message[key]
                        for key in (
                            "id",
                            "correlation_id",
                            "parent_msg_id",
                            "from_actor",
                            "to_actor",
                            "kind",
                        )
                    },
                    sort_keys=True,
                )
                content = payload.get("message") or json.dumps(payload, sort_keys=True)
                try:
                    result = await asyncio.wait_for(
                        self.messenger(sid).send_message(
                            message["id"],
                            f"Actor mailbox: {envelope}\n{content}",
                            expires_at=message["queued_at"] + message["ttl_seconds"],
                        ),
                        timeout=min(5, message["queued_at"] + message["ttl_seconds"] - now),
                    )
                except (RunnerBusy, RunnerNotConnected, RunnerUnsupported) as exc:
                    # This attempt sent no input to Pi. That says nothing about earlier attempts.
                    if prior is None:
                        if isinstance(exc, RunnerUnsupported):
                            self.mailbox.protocol_refused(message["id"], now=clock())
                        else:
                            self.mailbox.defer_unadmitted(message["id"], sid)
                    return
                except RunnerSuspended:
                    return  # suspension is retryable, not a terminal rejection
                except RunnerRejected:
                    result = {"status": "rejected"}
                except (OSError, ConnectionError, RuntimeError, TimeoutError):
                    # One unavailable recipient cannot delay its own FIFO repeatedly.
                    return
                if result.get("status") == "rejected":
                    self.mailbox.settle(message["id"], now=clock(), rejected=True)

    async def run_once(self, *, now: float | None = None) -> None:
        start = time.monotonic()
        clock = self.clock if now is None else lambda: now + time.monotonic() - start
        self.project_envelopes()
        self.bind_missing()
        self.replay()
        self.reconcile_ended(clock())
        self.mailbox.maintain(now=clock())
        self.failures(clock())
        self.project_envelopes()
        groups: dict[str, list[dict[str, Any]]] = {}
        for message in self.mailbox.pending():
            groups.setdefault(message["to_actor"], []).append(message)
        slots = asyncio.Semaphore(8)
        await asyncio.gather(*(self._deliver_actor(rows, clock, slots) for rows in groups.values()))
        self.replay()
        self.reconcile_ended(clock())
        self.mailbox.maintain(now=clock())
        self.project_envelopes()
        self.failures(clock())
