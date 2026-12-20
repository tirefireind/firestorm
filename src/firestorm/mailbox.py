"""Directed, durable host mailboxes. Only the dispatch writer mutates this database.

Sending never waits for a runner or model. Queued and delivered messages occupy target
headroom until settlement; overflow is parked FIFO against the *sender's* allowance.
Runner command IDs are message IDs, making delivery retries safe across host restarts.
"""

from __future__ import annotations

import hashlib
import json
import math
import sqlite3
import time
import uuid
from contextlib import AbstractContextManager, ExitStack, contextmanager
from datetime import datetime
from importlib.resources import files
from typing import Any, Iterator

import aiosql

from firestorm.activity import activity_for_event
from firestorm.schema import prepare

_SOURCE = files("firestorm").joinpath("sql/mailbox.sql").read_text()
QUERIES = aiosql.from_str(_SOURCE, "sqlite3", mandatory_parameters=False)
_SCHEMA = _SOURCE.partition("-- name: begin_mailbox!")[0]
ACTIVE = {"queued", "delivered", "acknowledged"}
TERMINAL = {"settled", "rejected", "dead_lettered"}
KINDS = {"request", "notice", "reply", "escalation"}


def failure_id(id: str) -> str:
    """A bounded, stable runner command ID for a host recovery notice."""
    return "failure:" + hashlib.sha256(id.encode()).hexdigest()


class OutboundFull(ValueError):
    """The sender has exhausted its durable parked-message allowance."""


def limits(value: Any, name: str) -> int:
    if type(value) is not int or value < 1:
        raise ValueError(f"{name} must be a positive integer")
    return value


class Mailbox:
    def __init__(self, db: sqlite3.Connection, *, migrate: bool = True) -> None:
        self.db = db
        self.db.row_factory = sqlite3.Row
        self.q = QUERIES
        prepare(db, _SCHEMA, migrate=migrate, store="dispatch mailbox")
        if migrate:
            self.q.migration_mailbox(db)

    @contextmanager
    def transaction(self, *, immediate: bool = True) -> Iterator[None]:
        # Acquire the writer before any reads so concurrent WAL writers wait for
        # busy_timeout instead of failing on a stale read-to-write upgrade.
        # Do not commit another dispatch operation's transaction. Nested operations are
        # synchronous and run on the sole writer, so they share its existing transaction.
        nested = self.db.in_transaction
        if not nested:
            begin = self.q.begin_mailbox_immediate if immediate else self.q.begin_mailbox
            begin(self.db)
        try:
            yield
            if not nested:
                self.db.commit()
        except BaseException:
            if not nested:
                self.db.rollback()
            raise

    @contextmanager
    def console_admission(self, console: AbstractContextManager[Any]) -> Iterator[None]:
        """Serialize admission with close without inverting the fork writer's lock order."""
        if self.db.in_transaction:
            raise RuntimeError("console admission must own the dispatch commit")
        # Acquire dispatch first, like fork publication. Commit it while still holding
        # the console writer so idle close cannot observe an uncommitted message.
        with ExitStack() as dispatch:
            dispatch.enter_context(self.transaction(immediate=True))
            with console:
                yield
                dispatch.close()

    def configure(self, actor: str, declaration: dict[str, Any]) -> None:
        with self.transaction():
            self.q.set_policy(
                self.db,
                actor=actor,
                name=declaration.get("name", actor),
                primary_role=declaration.get("primary_role", "supervisor"),
                accepts=json.dumps(declaration["accepts"]) if declaration.get("accepts") is not None else None,
                send_to=json.dumps(declaration["send_to"]) if declaration.get("send_to") is not None else None,
                max_queue_depth=limits(declaration.get("max_queue_depth", 16), "max_queue_depth"),
                max_outbound_parked=limits(declaration.get("max_outbound_parked", 16), "max_outbound_parked"),
            )

    def policy(self, actor: str) -> dict[str, Any]:
        row = self.q.policy(self.db, actor=actor)
        return (
            {**dict(row), "bound": True}
            if row
            else {
                "name": actor,
                "accepts": None,
                "send_to": None,
                "max_queue_depth": 16,
                "max_outbound_parked": 16,
                "primary_role": None,
                "bound": False,
            }
        )

    def get(self, id: str) -> dict[str, Any] | None:
        row = self.q.message(self.db, id=id)
        return dict(row) if row else None

    def messages(self) -> list[dict[str, Any]]:
        return [dict(row) for row in self.q.messages(self.db)]

    def pending(self) -> list[dict[str, Any]]:
        return [dict(row) for row in self.q.pending_messages(self.db)]

    def has_pending(self, actor: str) -> bool:
        return bool(self.q.has_pending_mail(self.db, actor=actor)[0])

    def has_pending_outbound(self, actor: str) -> bool:
        return bool(self.q.has_pending_outbound_mail(self.db, actor=actor)[0])

    def send(
        self,
        from_actor: str,
        to_actor: str,
        payload: dict[str, Any],
        *,
        kind: str = "notice",
        id: str | None = None,
        correlation_id: str | None = None,
        parent_msg_id: str | None = None,
        ttl_seconds: float = 3600,
        now: float | None = None,
        system: bool = False,
        plan_root_id: str | None = None,
    ) -> dict[str, Any]:
        """Durably enqueue or park immediately; only outbound overflow fails for capacity.

        `system` is host-only authority for failure notices, never accepted from actor payloads.
        Legacy director Apex actions retain their explicit cross-storm capability; declared
        edges, when present, constrain both endpoints (including an explicitly empty list).
        """
        now = time.time() if now is None else now
        if not from_actor or not to_actor or kind not in KINDS:
            raise ValueError("messages require a sender, target and supported kind")
        if type(ttl_seconds) not in (int, float) or not math.isfinite(ttl_seconds) or ttl_seconds <= 0:
            raise ValueError("ttl_seconds must be finite and positive")
        if not isinstance(payload, dict):
            raise ValueError("message payload must be a JSON object")
        encoded = json.dumps(payload, sort_keys=True, allow_nan=False)
        id = id or f"mail:{uuid.uuid4().hex}"
        if not isinstance(id, str) or len(id) > 128 or "\n" in id:
            raise ValueError("message ID must be a single line of up to 128 characters")
        if id.startswith("failure:") and not system:
            raise ValueError("failure notice IDs are reserved for the host")
        with self.transaction():
            parent = self.get(parent_msg_id) if parent_msg_id else None
            if parent_msg_id and not parent:
                raise ValueError("parent message does not exist")
            correlation_id = correlation_id or (parent["correlation_id"] if parent else id)
            if parent and (parent["correlation_id"] != correlation_id or from_actor != parent["to_actor"]):
                if not system:
                    raise ValueError("a child must continue its parent's correlation from the receiving actor")
            prior = self.get(id)
            values = {
                "from_actor": from_actor,
                "to_actor": to_actor,
                "payload_json": encoded,
                "kind": kind,
                "correlation_id": correlation_id,
                "parent_msg_id": parent_msg_id,
                "ttl_seconds": ttl_seconds,
            }
            if prior:
                if any(prior[key] != value for key, value in values.items()):
                    raise ValueError("message ID reused with a different envelope")
                return {"id": id, "correlation_id": correlation_id, "status": prior["state"], "duplicate": True}
            sender, target = self.policy(from_actor), self.policy(to_actor)
            if not system and self.edge(from_actor, to_actor) is False:
                raise ValueError(f"undeclared directed edge {from_actor} -> {to_actor}")
            # Existing parked messages always have precedence, even after a terminal transition.
            # Parked inputs cannot have an unseen runner ack. Expire these before
            # charging outbound allowance; delivered TTLs are handled only after replay.
            for pending in list(self.q.expired_parked(self.db, now=now)):
                self._move(dict(pending), "dead_lettered", now, "acknowledgement TTL expired")
            self._promote(to_actor, now)
            parked = (
                (not sender["bound"] and not system)
                or not target["bound"]
                or self.q.active_depth(self.db, actor=to_actor)[0] >= target["max_queue_depth"]
            )
            if (
                parked
                and not system
                and self.q.parked_depth(self.db, actor=from_actor)[0] >= sender["max_outbound_parked"]
            ):
                raise OutboundFull(f"{from_actor}'s outbound parked mailbox is full")
            state = "backpressured" if parked else "queued"
            inherited = parent["plan_root_id"] if parent else None
            self.q.insert_message(
                self.db,
                id=id,
                **values,
                state=state,
                queued_at=now,
                backpressured_at=now if parked else None,
                plan_root_id=inherited or plan_root_id or f"mailbox:{id}",
            )
            if system:
                self.q.mark_recovery(self.db, id=id)
        return {"id": id, "correlation_id": correlation_id, "status": state, "duplicate": False}

    def _move(self, row: dict[str, Any], state: str, now: float, reason: str | None = None) -> None:
        self.q.transition(self.db, id=row["id"], previous=row["state"], state=state, now=now, reason=reason)

    def edge(self, sender: str, target: str) -> bool | None:
        """None means unbound, not an unrestricted legacy actor."""
        source, destination = self.policy(sender), self.policy(target)
        if not source["bound"] or not destination["bound"]:
            return None
        return all(
            allowed is None or peer in json.loads(allowed)
            for allowed, peer in (
                (source["send_to"], destination["name"]),
                (destination["accepts"], source["name"]),
            )
        )

    def admitted(self, row: dict[str, Any], *, now: float) -> bool:
        if self.q.recovery(self.db, id=row["id"]):
            return self.policy(row["to_actor"])["bound"]
        allowed = self.edge(row["from_actor"], row["to_actor"])
        if allowed is None:
            return False
        if not allowed:
            self._move(row, "rejected", now, "declared mailbox topology denies delivery")
            return False
        return True

    def _promote(self, actor: str, now: float) -> None:
        headroom = self.policy(actor)["max_queue_depth"] - self.q.active_depth(self.db, actor=actor)[0]
        for pending in list(self.q.parked_messages(self.db, actor=actor)):
            row = dict(pending)
            if now >= row["queued_at"] + row["ttl_seconds"]:
                self._move(row, "dead_lettered", now, "acknowledgement TTL expired")
            elif self.admitted(row, now=now) and headroom > 0:
                self._move(row, "queued", now)
                headroom -= 1

    def maintain(self, *, now: float | None = None) -> None:
        now = time.time() if now is None else now
        with self.transaction():
            rows = self.pending()
            for row in rows:
                if (
                    row["state"] in {"backpressured", "queued", "delivered"}
                    and now >= row["queued_at"] + row["ttl_seconds"]
                ):
                    self._move(row, "dead_lettered", now, "acknowledgement TTL expired")
            for actor in {row["to_actor"] for row in rows}:
                self._promote(actor, now)

    def delivered(self, id: str, session_id: str, *, now: float) -> None:
        with self.transaction():
            row = self.get(id)
            prior = self.q.delivery(self.db, id=id)
            if prior and prior["session_id"] != session_id:
                raise ValueError("a delivered message cannot be rebound to another runner")
            if row and row["state"] == "queued":
                self.q.bind_delivery(self.db, id=id, session_id=session_id)
                self._move(row, "delivered", now)

    def defer_unadmitted(self, id: str, session_id: str) -> None:
        """Drop a first-attempt binding after a definite pre-admission failure."""
        with self.transaction():
            row, delivery = self.get(id), self.q.delivery(self.db, id=id)
            if (
                row
                and row["state"] == "delivered"
                and row["acked_at"] is None
                and delivery
                and delivery["session_id"] == session_id
                and delivery["input_sequence"] is None
            ):
                self.q.forget_unadmitted(self.db, id=id)
                self.q.requeue_unadmitted(self.db, id=id)

    def protocol_refused(self, id: str, *, now: float) -> None:
        """Release only a definitively unsupported, unadmitted attempt; never uncertainty.

        Keep structured proof of why this incarnation is ineligible for later mailbox
        delivery, even after its tentative binding is removed. Caller-supplied session
        addresses remain in the immutable payload and are not rewritten.
        """
        with self.transaction():
            row, delivery = self.get(id), self.q.delivery(self.db, id=id)
            if (
                row
                and row["state"] == "delivered"
                and delivery
                and delivery["input_sequence"] is None
                and row["acked_at"] is None
            ):
                self.q.record_refusal(
                    self.db,
                    id=id,
                    session_id=delivery["session_id"],
                    now=now,
                    reason="resident does not support deadline-aware mailbox admission",
                )
                self.q.forget_unadmitted(self.db, id=id)
                self.q.requeue_unadmitted(self.db, id=id)

    def acknowledge(self, id: str, *, now: float) -> None:
        with self.transaction():
            row = self.get(id)
            if row and row["state"] == "delivered":
                if now >= row["queued_at"] + row["ttl_seconds"]:
                    self._move(row, "dead_lettered", now, "acknowledgement TTL expired")
                else:
                    self._move(row, "acknowledged", now)

    def settle(self, id: str, *, now: float, rejected: bool = False, reason: str | None = None) -> None:
        with self.transaction():
            row = self.get(id)
            if row and ((rejected and row["state"] in ACTIVE) or row["state"] == "acknowledged"):
                expired = rejected and row["state"] != "acknowledged" and now >= row["queued_at"] + row["ttl_seconds"]
                self._move(
                    row,
                    "dead_lettered" if expired else "rejected" if rejected else "settled",
                    now,
                    "acknowledgement TTL expired"
                    if expired
                    else (reason or "runner rejected message")
                    if rejected
                    else None,
                )
                self._promote(row["to_actor"], now)

    def cursor(self, session_id: str) -> int:
        row = self.q.cursor(self.db, session_id=session_id)
        return row[0] if row else 0

    def observe(self, actor: str, session_id: str, event: dict[str, Any]) -> None:
        """Replay runner journals, acknowledging only observed input, settling its later turn.

        The input-intent record alone is not an acknowledgement. A durable accepted
        command_result proves Pi accepted it. A later successful settled turn closes
        exactly the inputs observed before it, not newer queued messages.
        """
        sequence = event["runner_sequence"]
        stamp = event.get("recorded_at")
        now = datetime.fromisoformat(stamp).timestamp() if stamp else time.time()
        with self.transaction():
            if sequence <= self.cursor(session_id):
                return
            activity = activity_for_event(event)
            if activity:
                phase = activity["phase"]
                phase = (
                    "waiting_provider" if phase == "waiting" else "idle" if phase in {"idle", "failed"} else "active"
                )
                previous = self.q.last_activity(self.db, session_id=session_id)
                if previous is None or previous["phase"] != phase:
                    self.q.record_activity(
                        self.db, session_id=session_id, sequence=sequence, actor=actor, at=now, phase=phase
                    )
            id = event.get("command_id")
            if id and (delivery := self.q.delivery(self.db, id=id)) and delivery["session_id"] == session_id:
                if event["type"] in {"owner_message", "firestorm_notice", "activation_prompt"}:
                    self.q.input_observed(self.db, id=id, sequence=sequence)
                elif event["type"] == "command_result":
                    if event.get("status") == "accepted":
                        self.acknowledge(id, now=now)
                        if delivery["settled_sequence"] is not None:
                            self.settle(id, now=max(now, delivery["settled_at"]))
                    elif event.get("status") == "rejected":
                        self.settle(id, now=now, rejected=True)
            if event["type"] == "agent_settled" and not event.get("aborted"):
                failed = event.get("model_error_sequence") is not None
                for item in list(self.q.deliveries(self.db, session_id=session_id)):
                    if (
                        item["input_sequence"] is not None
                        and item["input_sequence"] < sequence
                        and item["settled_sequence"] is None
                    ):
                        self.settle(
                            item["message_id"], now=now, rejected=failed, reason="model turn failed" if failed else None,
                        )
                        self.q.settlement_observed(self.db, id=item["message_id"], sequence=sequence, now=now)
            if event["type"] in {"pi_process_exited", "runner_stopped"}:
                self.q.mark_ended(self.db, session_id=session_id)
                for item in list(self.q.deliveries(self.db, session_id=session_id)):
                    row = self.get(item["message_id"])
                    if row and row["state"] == "acknowledged":
                        self.settle(row["id"], now=now, rejected=True, reason="runner exited before processing settled")
            self.q.advance_cursor(self.db, session_id=session_id, sequence=sequence)
