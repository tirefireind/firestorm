"""Append-only activation event journal with monotonically ordered records."""

from __future__ import annotations

import json
import os
import threading
from collections.abc import Iterator
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, BinaryIO

LIVE_ONLY_EVENTS = frozenset({"message_update", "tool_execution_update"})
CLEAR_FIRST_OUTPUT_EVENTS = frozenset(
    {
        "agent_start",
        "turn_start",
        "turn_end",
        "agent_end",
        "agent_settled",
        "auto_retry_start",
        "runner_exit",
        "runner_ready",
    }
)


def is_assistant_delta(event: dict[str, Any]) -> bool:
    update = event.get("assistantMessageEvent")
    return event["type"] == "message_update" and isinstance(update, dict) and str(update.get("type")).endswith("_delta")


def durable_runner_event(event: dict[str, Any]) -> dict[str, Any] | None:
    """Remove update traffic and duplicate bodies, keeping milestone metadata.

    Applied both before allocating a journal sequence and when importing a record
    from an older runner that has already allocated one.
    """
    kind = event["type"]
    if kind in LIVE_ONLY_EVENTS:
        return None
    if kind == "turn_end":
        return {key: value for key, value in event.items() if key not in {"message", "toolResults"}}
    if kind == "agent_end":
        return {key: value for key, value in event.items() if key != "messages"}
    if kind == "message_start" and isinstance(message := event.get("message"), dict):
        if message.get("role") == "assistant":
            # Before message_end, the Pi extension may still repair or discard this draft.
            return {**event, "message": {"role": "assistant"}}
        if message.get("role") == "toolResult":
            return {
                **event,
                "message": {key: message[key] for key in ("role", "toolCallId", "toolName") if key in message},
            }
    return event


LIFECYCLE_LOG = "lifecycle.jsonl"


def runner_journal_path(root: Path) -> Path:
    """Keep the original sequence and byte cursors for pre-upgrade activations."""
    legacy = root / "events.jsonl"
    return legacy if legacy.exists() else root / LIFECYCLE_LOG


def last_complete_line(stream: BinaryIO, size: int) -> bytes | None:
    """Read the last newline-terminated record within a snapshot of an append-only file."""
    end = None
    offset = size
    while offset:
        start = max(0, offset - 8192)
        stream.seek(start)
        block = stream.read(offset - start)
        newline = block.rfind(b"\n")
        if end is None and newline != -1:
            end = start + newline
            newline = block.rfind(b"\n", 0, newline)
        if end is not None and newline != -1:
            begin = start + newline + 1
            stream.seek(begin)
            return stream.read(end - begin)
        offset = start
    if end is None:
        return None
    stream.seek(0)
    return stream.read(end)


def retired_command_outcomes(path: Path, activation_id: str, command_ids: set[str]) -> dict[str, str] | None:
    """Read a fenced runner's journal without mutating it. None means absence cannot be proven."""
    outcomes: dict[str, str] = {}
    sequence = 0
    try:
        with path.open("rb") as stream:
            for sequence, line in enumerate(stream, 1):
                if not line.endswith(b"\n"):
                    return None
                event = json.loads(line)
                if (
                    not isinstance(event, dict)
                    or event.get("activation_id") != activation_id
                    or event.get("sequence") != sequence
                ):
                    return None
                command_id = event.get("command_id")
                if not isinstance(command_id, str) or command_id not in command_ids:
                    continue
                if event.get("type") == "command_intent":
                    outcomes[command_id] = "unconfirmed"
                elif event.get("type") in ("command_result", "command_uncertain"):
                    status = event.get("status")
                    outcomes[command_id] = status if status in ("accepted", "rejected") else "unconfirmed"
    except (OSError, ValueError):
        return None
    return outcomes if sequence else None


class EventJournal:
    """One process writer and multiple replay readers for a single activation."""

    def __init__(self, path: Path, activation_id: str) -> None:
        self.path = path
        self.activation_id = activation_id
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self._lock = threading.Lock()
        self._sequence = self._recover_tail()
        os.chmod(self.path, 0o600)

    def _recover_tail(self) -> int:
        if not self.path.exists():
            fd = os.open(self.path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
            os.close(fd)
            return 0
        last_sequence = 0
        good_offset = 0
        with self.path.open("r+b") as stream:
            while line := stream.readline():
                if not line.endswith(b"\n"):
                    stream.truncate(good_offset)
                    break
                try:
                    event = json.loads(line)
                except json.JSONDecodeError as exc:
                    raise ValueError(f"corrupt journal record at byte {good_offset}") from exc
                expected = last_sequence + 1
                if event.get("activation_id") != self.activation_id or event.get("sequence") != expected:
                    raise ValueError(f"invalid journal identity or sequence at byte {good_offset}")
                last_sequence = expected
                good_offset = stream.tell()
        return last_sequence

    @staticmethod
    def _timestamp() -> str:
        return datetime.now(UTC).isoformat(timespec="milliseconds")

    @property
    def compact(self) -> bool:
        return self.path.name == LIFECYCLE_LOG

    def append(self, event: dict[str, Any], *, durable: bool = False) -> dict[str, Any]:
        if self.compact and event["type"] in {"activation_prompt", "owner_message", "firestorm_notice"}:
            # Intent and delivery survive even if Pi never admits the input. Its
            # body, if admitted, belongs only to Pi's native transcript.
            event = {key: event[key] for key in ("type", "command_id", "role") if key in event}
        with self._lock:
            self._sequence += 1
            record = {
                **event,
                "activation_id": self.activation_id,
                "sequence": self._sequence,
                "recorded_at": self._timestamp(),
            }
            line = json.dumps(record, ensure_ascii=False, separators=(",", ":")).encode("utf-8") + b"\n"
            fd = os.open(self.path, os.O_WRONLY | os.O_APPEND)
            previous_size = os.fstat(fd).st_size
            try:
                view = memoryview(line)
                while view:
                    view = view[os.write(fd, view) :]
                if durable:
                    os.fsync(fd)
            except BaseException:
                # A full filesystem can leave half a JSON record behind. Keep
                # the old tail readable so the runner and web feed can resume.
                os.ftruncate(fd, previous_size)
                self._sequence -= 1
                raise
            finally:
                os.close(fd)
            return record

    @property
    def sequence(self) -> int:
        return self._sequence

    def read_after(self, sequence: int, *, limit: int = 256) -> list[dict[str, Any]]:
        records = []
        with self.path.open("rb") as stream:
            for line in stream:
                if not line.endswith(b"\n"):
                    break  # Another thread is still appending this record.
                record = json.loads(line)
                if record["sequence"] > sequence:
                    records.append(record)
                    if len(records) >= limit:
                        break
        return records

    def iter_after(self, sequence: int) -> Iterator[dict[str, Any]]:
        with self.path.open("rb") as stream:
            for line in stream:
                if not line.endswith(b"\n"):
                    break
                record = json.loads(line)
                if record["sequence"] > sequence:
                    yield record
