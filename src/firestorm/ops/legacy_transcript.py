"""Source reconciliation and read-back proof for offline transcript maintenance."""

from __future__ import annotations

import hashlib
import json
import os
import re
import stat
import uuid
from collections import Counter
from collections.abc import Iterable
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from firestorm.activity import is_test_command
from firestorm.pi_jsonl import LegacyJsonlAdapter, PiJsonlAdapter, fork_cutoff_digest
from firestorm.runtime.attachments import IMAGE_ONLY_PROMPT, IMAGE_SUFFIXES, attachment_refs
from firestorm.runtime.journal import durable_runner_event
from firestorm.transcript import TranscriptStore

# Keep the event ID and the fields consumed by accounting, activity, mailbox,
# lifecycle and error queries. Payload fields not on these lists leave SQLite.
_MESSAGE_FIELDS = (
    "role",
    "toolCallId",
    "toolName",
    "isError",
    "stopReason",
    "timestamp",
    "provider",
    "model",
    "api",
    "responseId",
    "durationMs",
    "usage",
)
_FIELDS = {
    "message_start": (),
    "message_end": (),
    "turn_end": ("turnIndex", "native_through", "native_anchor", "native_fence_checked"),
    "agent_end": ("aborted", "willRetry"),
    "tool_execution_start": ("toolCallId", "toolName", "read_path", "is_test_command"),
    "tool_execution_end": ("toolCallId", "toolName", "isError"),
    "activation_prompt": ("role",),
    "owner_message": ("role",),
    "firestorm_notice": ("role",),
    "firestorm_notice_echo": ("role",),
    "queue_update": (),
    "entry_appended": (),
    "compaction_end": (
        "aborted",
        "willRetry",
        "errorMessage",
        "fromExtension",
        "tokensBefore",
        "tokensAfter",
        "succeeded",
        "native_through",
        "native_anchor",
        "native_fence_checked",
    ),
}
_COMMON = (
    "type",
    "runner_sequence",
    "recorded_at",
    "command_id",
    "first_output_at",
    "legacy_import",
    "native_summary",
    "fork_cutoff_digest",
)
BODY_KINDS = frozenset(_FIELDS)
SPAM_KINDS = frozenset({"message_update", "tool_execution_update", "queue_update"})
RECEIPTS = frozenset({"runner_ready", "runner_stopped", "native_progress"})


def encoded(value: Any) -> bytes:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False, allow_nan=False).encode()


def _pick(data: dict, keys: tuple[str, ...]) -> dict:
    return {k: data[k] for k in keys if k in data}


def compact(event: dict) -> dict:
    kind = event["type"]
    kept = _pick(event, _COMMON + _FIELDS[kind])
    if kind in {"message_start", "message_end"} and isinstance(message := event.get("message"), dict):
        kept["message"] = _pick(message, _MESSAGE_FIELDS)
        if event.get("native_summary") is True and isinstance(message.get("errorMessage"), str):
            # Phase 3 already bounds this operational diagnostic.
            kept["message"]["errorMessage"] = message["errorMessage"][:500]
    if (
        kind == "tool_execution_start"
        and event.get("toolName") == "read"
        and not kept.get("read_path")
        and isinstance(args := event.get("args"), dict)
        and isinstance(args.get("path"), str)
    ):
        kept["read_path"] = args["path"]
    if kind == "tool_execution_start" and event.get("toolName") == "bash" and kept.get("is_test_command") is None:
        # Match telemetry-tool-events' COALESCE(args.command, input.command).
        args, inputs = event.get("args"), event.get("input")
        command = args.get("command") if isinstance(args, dict) else None
        if command is None and isinstance(inputs, dict):
            command = inputs.get("command")
        if command is not None:
            kept["is_test_command"] = is_test_command(command)
    if "fork_cutoff_digest" not in kept:
        if kind == "message_end":
            message = event.get("fork_message", event.get("message"))
            if isinstance(message, dict) and ("content" in message or "fork_message" in event):
                kept["fork_cutoff_digest"] = fork_cutoff_digest(kind, message)
        elif kind == "compaction_end" and (digest := fork_cutoff_digest(kind, event.get("result"))) is not None:
            kept["fork_cutoff_digest"] = digest
    # The lifecycle projector keeps this action marker, not a whole Pi tool call.
    if (
        kind == "tool_execution_start"
        and event.get("toolName") == "firestorm_supervise"
        and isinstance(args := event.get("args"), dict)
        and args.get("action") == "grade_turn"
    ):
        kept["args"] = {"action": "grade_turn"}
    if kind == "entry_appended" and isinstance(entry := event.get("entry"), dict):
        if entry.get("customType") == "firestorm_rate_limit":
            # The legacy usage backfill reads this structured provider policy detail.
            return event
        kept["entry"] = _pick(entry, ("type", "customType", "id", "parentId", "timestamp"))
    return kept


def payload(event: dict) -> dict:
    """Only fields that would otherwise be removed from the transcript."""
    kept = compact(event)
    remaining = {k: v for k, v in event.items() if k not in kept and k not in {"sequence", "activation_id"}}
    for name in ("message", "entry", "args"):
        if (
            isinstance(value := event.get(name), dict)
            and isinstance(summary := kept.get(name), dict)
            and (body := {k: v for k, v in value.items() if k not in summary})
        ):
            remaining[name] = body
    return remaining


def source_payload(event: dict) -> dict:
    """Legacy drafts with actual content are history, not empty update tombstones."""
    if event["type"] not in SPAM_KINDS:
        return payload(event)
    data = {
        key: value
        for key, value in event.items()
        if key not in (*_COMMON, "sequence", "activation_id", "toolCallId", "toolName")
    }
    delta = data.get("assistantMessageEvent")
    if (
        isinstance(delta, dict)
        and not (delta.keys() - {"type", "contentIndex", "delta"})
        and delta.get("delta") in (None, "")
    ):
        data.pop("assistantMessageEvent")
    if event["type"] == "queue_update":
        for key in ("steering", "followUp"):
            if data.get(key) == []:
                data.pop(key)
    return data


def declares_native_transcript(event: dict) -> bool:
    return (
        (event["type"] == "runner_ready" and "transcript" in event)
        or event["type"] == "native_progress"
        or event.get("native_summary") is True
        or "native_anchor" in event
    )


def _agrees(source: dict, archived: dict) -> bool:
    """A mirrored record can differ only by the historical ingestion projection."""
    keys = ("type", "toolCallId", "toolName", "command_id")
    if _pick(source, keys) != _pick(archived, keys):
        return False
    projected = durable_runner_event(archived)
    return source_payload(source) == source_payload(archived) or (
        projected is not None and source_payload(source) == source_payload(projected)
    )


@dataclass
class Source:
    event: dict
    seq: int | None = None
    runner_seq: int | None = None

    @property
    def key(self) -> str:
        return f"runner:{self.runner_seq}" if self.runner_seq is not None else f"db:{self.seq}"

    def record(self, i: int, sqlite_anchor: int) -> dict:
        return {
            "type": "legacy_event",
            "id": str(i),
            "parentId": str(i - 1) if i > 1 else None,
            "timestamp": self.event["recorded_at"],
            "source": self.key,
            "sqlite_anchor": sqlite_anchor,
            "sqlite_seq": self.seq,
            "event": self.event,
        }


def file_stamp(info: os.stat_result) -> tuple[int, int, int, int, int]:
    return info.st_dev, info.st_ino, info.st_size, info.st_mtime_ns, info.st_ctime_ns


def exact_file(path: Path) -> os.stat_result:
    info = path.lstat()
    if not stat.S_ISREG(info.st_mode) or path.resolve(strict=True) != path:
        raise ValueError(f"not an exact regular file: {path}")
    return info


@dataclass
class Journal:
    path: Path
    stamp: tuple[int, int, int, int, int]
    count: int = 0
    last_kind: str | None = None
    sources: list[Source] = field(default_factory=list)
    native_receipt: bool = False

    def recheck(self) -> None:
        info = exact_file(self.path)
        if info.st_nlink != 1 or file_stamp(info) != self.stamp:
            raise ValueError(f"journal changed during verification: {self.path}")

    def matches_web_receipts(self, receipts: Iterable[Any]) -> bool:
        """Cursors alone cannot distinguish a different archive with the same length."""
        rows = iter(receipts)
        with self.path.open("rb") as stream:
            if file_stamp(os.fstat(stream.fileno())) != self.stamp:
                return False
            for sequence, line in enumerate(stream, 1):
                event = json.loads(line)
                if event["type"] in SPAM_KINDS:
                    continue
                row = next(rows, None)
                if row is None or (row.runner_sequence, row.kind) != (sequence, event["type"]):
                    return False
                persisted = json.loads(row.body)
                expected = durable_runner_event(event)
                if expected["type"] in BODY_KINDS:
                    persisted, expected = compact(persisted), compact(expected)
                # Web records these independently: first output can be inferred
                # from an old delta, and an accounting fence can be shortened.
                metadata = {
                    "sequence",
                    "activation_id",
                    "runner_sequence",
                    "first_output_at",
                    "native_through",
                    "native_fence_checked",
                }
                if {k: v for k, v in persisted.items() if k not in metadata} != {
                    k: v for k, v in expected.items() if k not in metadata
                }:
                    return False
        self.recheck()
        return next(rows, None) is None

    @classmethod
    def read(cls, path: Path, activation_id: str) -> Journal:
        journal = cls(path, file_stamp(exact_file(path)))
        with path.open("rb") as stream:
            if file_stamp(os.fstat(stream.fileno())) != journal.stamp:
                raise ValueError(f"journal changed while opening: {path}")
            for sequence, line in enumerate(stream, 1):
                if not line.endswith(b"\n"):
                    raise ValueError(f"partial journal line {sequence}: {path}")
                event = json.loads(line)
                if (
                    not isinstance(event, dict)
                    or event.get("activation_id") != activation_id
                    or type(event.get("sequence")) is not int
                    or event["sequence"] != sequence
                    or not isinstance(event.get("type"), str)
                ):
                    raise ValueError(f"wrong journal identity or sequence at line {sequence}: {path}")
                kind = journal.last_kind = event["type"]
                journal.count = sequence
                journal.native_receipt |= declares_native_transcript(event)
                if kind in BODY_KINDS | SPAM_KINDS and source_payload(event):
                    if not isinstance(event.get("recorded_at"), str):
                        raise ValueError(f"journal has no timestamp at line {sequence}: {path}")
                    journal.sources.append(
                        Source(
                            {k: v for k, v in event.items() if k not in {"activation_id", "sequence"}},
                            runner_seq=sequence,
                        )
                    )
        journal.recheck()
        return journal


def merge_sources(database: list[Source], journal: Journal | None) -> list[Source]:
    """Merge by exact runner sequence, never by text or approximate time."""
    if journal is None:
        return database
    from_file = iter(journal.sources)
    item = next(from_file, None)
    merged = []
    pending = []
    above = 0
    for row in database:
        if row.runner_seq is None:
            pending.append(row)
            continue
        if not above < row.runner_seq <= journal.count:
            raise ValueError(f"SQLite runner sequence is not in journal order: {row.runner_seq}")
        above = row.runner_seq
        while item is not None and item.runner_seq < row.runner_seq:
            if pending:
                raise ValueError("cannot order SQLite-only events against missing journal records")
            merged.append(item)
            item = next(from_file, None)
        merged.extend(pending)
        pending.clear()
        if item is not None and item.runner_seq == row.runner_seq:
            # Ingestion may strip known copies or add accounting fields, but may
            # not replace a transcript payload for the same runner sequence.
            if not _agrees(row.event, item.event):
                raise ValueError(f"SQLite and journal payload disagree at runner sequence {row.runner_seq}")
            merged.append(Source(item.event, row.seq, item.runner_seq))
            item = next(from_file, None)
        else:
            raise ValueError(
                f"SQLite has a transcript payload missing from the journal at runner sequence {row.runner_seq}"
            )
    if item is not None and pending:
        raise ValueError("cannot order SQLite-only events against the journal tail")
    merged.extend(pending)
    if item is not None:
        merged.append(item)
        merged.extend(from_file)
    return merged


def legacy_id(activation_id: str) -> str:
    return uuid.uuid5(uuid.NAMESPACE_URL, f"urn:firestorm:legacy-transcript:{activation_id}").hex


def write_export(path: Path, activation_id: str, timestamp: str, sources: list[Source]) -> None:
    header = {
        "type": "session",
        "id": legacy_id(activation_id),
        "activation_id": activation_id,
        "version": 3,
        "format": "firestorm-legacy-v1",
        "timestamp": timestamp,
    }
    with os.fdopen(os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600), "wb") as stream:
        stream.write(encoded(header) + b"\n")
        anchor = 0
        for i, source in enumerate(sources, 1):
            if source.seq is not None:
                anchor = source.seq
            stream.write(encoded(source.record(i, anchor)) + b"\n")
        stream.flush()
        os.fsync(stream.fileno())


def digest_file(path: Path) -> str:
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def verify_export(store: TranscriptStore, activation_id: str, sources: list[Source]) -> tuple[int, int]:
    """Read every exported record via the store, even on reruns after source cleanup."""
    needed = {source.key: source for source in sources}
    if len(needed) != len(sources):
        raise ValueError("duplicate source identity")
    seen = set()
    with store.snapshot() as view:
        if view.committed_bytes != store.path.stat().st_size:
            raise ValueError("legacy export has an uncommitted tail")
        header = view.read(0)
        if header is None or header.raw.get("activation_id") != activation_id:
            raise ValueError("legacy export header does not identify this activation")
        previous = anchor = 0
        for entry in view.entries_from(header.record.end_offset):
            key = entry.raw.get("source")
            original = entry.raw["event"]
            if not isinstance(key, str) or key in seen or view.project(entry) is None or not source_payload(original):
                raise ValueError("invalid or duplicate source entry in legacy export")
            seen.add(key)
            if key.startswith("runner:"):
                sequence = int(key.removeprefix("runner:"))
                if sequence <= previous:
                    raise ValueError("unordered runner sequence in legacy export")
                previous = sequence
            sqlite_seq = entry.raw.get("sqlite_seq")
            if sqlite_seq is not None:
                if type(sqlite_seq) is not int or sqlite_seq <= anchor:
                    raise ValueError("unordered SQLite sequence in legacy export")
                anchor = sqlite_seq
            if entry.raw.get("sqlite_anchor") != anchor:
                raise ValueError("wrong SQLite ordering anchor in legacy export")
            if (expected := needed.pop(key, None)) and (
                (expected.seq is not None and expected.seq != sqlite_seq) or not _agrees(expected.event, original)
            ):
                raise ValueError(f"legacy export differs from source {key}")
        if needed:
            raise ValueError(f"legacy export does not resolve {len(needed)} source entries")
        return view.committed_bytes, view.entry_count


def legacy_store(path: Path, activation_id: str, *, index_path: Path | None = None) -> TranscriptStore:
    return TranscriptStore(
        path, pi_session_id=legacy_id(activation_id), adapter=LegacyJsonlAdapter(), index_path=index_path
    )


def _blocks(content: Any) -> Any:
    return [{"type": "text", "text": content}] if isinstance(content, str) else content


def _key(*parts: Any) -> bytes:
    return hashlib.sha256(encoded(parts)).digest()


def _message_keys(message: dict) -> list[bytes]:
    role, content = message.get("role"), message.get("content")
    if role == "custom" and message.get("customType") == "firestorm_notice":
        projected = PiJsonlAdapter().project({"type": "message", "message": message})
        return _projected_keys(projected)
    if role == "toolResult":
        return [_key("result", message.get("toolCallId"), _blocks(content), message.get("details"))]
    if content is None and not message.get("errorMessage"):
        return []
    keys = [_key("message", role, _blocks(content), message.get("errorMessage"))]
    if role == "assistant" and (message_id := message.get("responseId") or message.get("timestamp")) is not None:
        keys.append(_key("assistant-identity", message_id, _blocks(content), message.get("errorMessage")))
    if role == "assistant" and isinstance(content, list):
        keys.extend(
            _key("call", part.get("id"), part.get("name"), part.get("arguments"))
            for part in content
            if isinstance(part, dict) and part.get("type") == "toolCall"
        )
    return keys


_USER_DELIVERIES = {"owner_message", "activation_prompt"}


def _delivery_key(kind: str, text: Any, attachments: Any) -> bytes | None:
    if isinstance(text, str) and isinstance(attachments, list):
        return _key(kind, text, attachments)
    return None


def _native_user_key(event: dict) -> bytes | None:
    message = event.get("message")
    if not isinstance(message, dict) or message.get("role") != "user":
        return None
    content = message.get("content")
    attachments = event.get("attachments", [])
    if isinstance(content, list):
        text = [part.get("text") for part in content if isinstance(part, dict) and part.get("type") == "text"]
        # Runner inputs go to Pi as one string, optionally accompanied by images.
        # Don't conflate different native content blocks or unknown modalities.
        if len(text) != 1 or any(
            not isinstance(part, dict)
            or (part.get("type") != "text" and not (part.get("type") == "image" and attachments))
            for part in content
        ):
            return None
        content = text[0]
    return _delivery_key("user-delivery", content, attachments)


def _projected_keys(event: dict) -> list[bytes]:
    match event["type"]:
        case "message_start" | "message_end":
            message = event.get("message")
            if not isinstance(message, dict):
                return []
            if message.get("role") == "user":
                # Legacy RPC echoes are not additional deliveries, but their
                # attachment references must still be recoverable.
                content = message.get("content")
                attachments = event.get("attachments", [])
                if not isinstance(content, (str, list)) or not isinstance(attachments, list):
                    return []
                return [_key("user-echo", _blocks(content), attachments)]
            return _message_keys(message)
        case "tool_execution_start":
            return (
                [_key("call", event.get("toolCallId"), event.get("toolName"), event.get("args", event.get("input")))]
                if "args" in event or "input" in event
                else []
            )
        case "tool_execution_end":
            result = event.get("result")
            return (
                [_key("result", event.get("toolCallId"), _blocks(result.get("content")), result.get("details"))]
                if isinstance(result, dict)
                else []
            )
        case "owner_message" | "activation_prompt" | "firestorm_notice" | "firestorm_notice_echo":
            if payload(event).keys() - {"message", "attachments"}:
                return []
            kind = "user-delivery" if event["type"] in _USER_DELIVERIES else "notice"
            text, attachments = event.get("message"), event.get("attachments", [])
            if kind == "user-delivery" and isinstance(text, str) and not text.strip() and attachments:
                if not isinstance(attachments, list) or not all(isinstance(ref, dict) for ref in attachments):
                    return []
                try:
                    refs = attachment_refs([{k: v for k, v in ref.items() if k != "url"} for ref in attachments])
                except ValueError:
                    return []
                # The journal has the submitted text; Pi has the runner's visible prompt.
                # The key still uses the exact original refs and consumes one native entry.
                text = IMAGE_ONLY_PROMPT if all(ref["mime_type"] in IMAGE_SUFFIXES for ref in refs) else ""
            key = _delivery_key(kind, text, attachments)
            return [key] if key is not None else []
        case "compaction":
            return [_key("compaction", event.get("summary"))]
        case "compaction_end":
            result = event.get("result")
            return [_key("compaction", result["summary"])] if isinstance(result, dict) and "summary" in result else []
        case "entry_appended":
            raw = event.get("entry")
            if not isinstance(raw, dict):
                return []
            return [_key("entry", raw)]
    return []


_NESTED_CALL_INDEX = re.compile(r"[1-9][0-9]*")
_NESTED_TOOL_EVENTS = {"tool_execution_start", "tool_execution_update", "tool_execution_end"}


def _covered_by_codemode(event: dict, native_tools: set[str], completed_codemode: set[str]) -> bool:
    call_id = event.get("toolCallId")
    if not isinstance(call_id, str) or call_id in native_tools:
        return False  # A native call must still match its own records exactly.
    if "parentToolCallId" in event and event["parentToolCallId"] != call_id.rpartition("/")[0]:
        return False
    while True:
        call_id, _, index = call_id.rpartition("/")
        if not call_id or not _NESTED_CALL_INDEX.fullmatch(index):
            return False
        if call_id in native_tools:
            # Stop at the closest native ancestor; do not skip an incomplete or
            # unrelated native call on the way to an outer codemode call.
            return call_id in completed_codemode


def verify_native(store: TranscriptStore, start: int, end: int, sources: list[Source]) -> None:
    """Verify a single registered slice. A neighbouring activation cannot satisfy it."""
    counts: Counter[bytes] = Counter()
    native_tools: set[str] = set()
    codemode_calls: set[str] = set()
    codemode_results: set[str] = set()
    with store.snapshot(start_offset=start, end_offset=end) as view:
        for entry in view.entries_from(start):
            counts[_key("entry", entry.raw)] += 1
            if event := view.project(entry):
                counts.update(_projected_keys(event))
                if key := _native_user_key(event):
                    counts[key] += 1
                message = event.get("message")
                if not isinstance(message, dict):
                    continue
                role, content = message.get("role"), message.get("content")
                if role == "assistant" and isinstance(content, list):
                    for part in content:
                        if (
                            isinstance(part, dict)
                            and part.get("type") == "toolCall"
                            and isinstance(call_id := part.get("id"), str)
                        ):
                            native_tools.add(call_id)
                            if part.get("name") == "codemode":
                                codemode_calls.add(call_id)
                elif role == "toolResult" and isinstance(call_id := message.get("toolCallId"), str):
                    native_tools.add(call_id)
                    if message.get("toolName") == "codemode":
                        codemode_results.add(call_id)
    completed_codemode = codemode_calls & codemode_results
    used: Counter[tuple[str, bytes]] = Counter()
    for source in sources:
        kind = source.event["type"]
        # Queue snapshots are RPC UI state, not Pi session entries. Keep their
        # payload in legacy exports, but don't require native proof for it.
        if kind == "queue_update":
            continue
        # These historical runner copies are snapshots, not committed entries.
        # agent_end can even echo messages from an earlier activation's slice.
        # Retain them in legacy exports, but do not require them of native Pi.
        if kind in {"turn_end", "agent_end"} or (
            kind == "message_start" and not payload(durable_runner_event(source.event))
        ):
            continue
        # Pi emits nested lifecycles (including progress) for the live UI, but
        # commits only the outer codemode call and result. Historical updates
        # outside this scope still need proof; they may contain unique drafts.
        if kind in _NESTED_TOOL_EVENTS and _covered_by_codemode(source.event, native_tools, completed_codemode):
            continue
        keys = _projected_keys(source.event)
        if not keys:
            raise ValueError(f"no native representation for {kind} ({source.key})")
        for key in keys:
            # Owner and driver deliveries compete for the same native user
            # records. An RPC message_end echo is a separate representation.
            category = "user-delivery" if kind in _USER_DELIVERIES else kind
            used[category, key] += 1
            multiplicity = (
                used[category, key]
                if category in {"user-delivery", "message_end", "tool_execution_end", "firestorm_notice"}
                else 1
            )
            if counts[key] < multiplicity:
                raise ValueError(f"native slice does not resolve {kind} ({source.key})")
