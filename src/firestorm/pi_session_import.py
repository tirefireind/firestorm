"""Read a Pi JSONL snapshot without replaying its tools or extension events."""

from __future__ import annotations

import json
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from firestorm.runtime.paths import valid_pi_session_id


@dataclass(frozen=True)
class PiMessage:
    role: str
    text: str


@dataclass(frozen=True)
class PiSessionImport:
    id: str
    header: dict[str, Any]
    body: str
    messages: tuple[PiMessage, ...]

    def for_workspace(self, cwd: Path) -> str:
        # `--session-id` with a custom --session-dir filters by header cwd. The
        # local cwd and parent file are not valid paths in the new workspace.
        header = {**self.header, "cwd": str(cwd.resolve())}
        header.pop("parentSession", None)
        return json.dumps(header) + "\n" + self.body


def _message_text(content: Any, line: int) -> str:
    if isinstance(content, str):
        return content
    if not isinstance(content, list):
        raise ValueError(f"invalid Pi message content on line {line}")  # noqa: TRY004 -- API validation
    parts = []
    for block in content:
        if not isinstance(block, dict) or not isinstance(block.get("type"), str):
            raise ValueError(f"invalid Pi content block on line {line}")  # noqa: TRY004 -- API validation
        if block["type"] == "text":
            if not isinstance(block.get("text"), str):
                raise ValueError(f"invalid Pi text block on line {line}")
            parts.append(block["text"])
    return "\n".join(parts)


def _invalid_constant(value: str) -> None:
    raise ValueError(f"invalid JSON constant {value}")


def parse_pi_session(text: str) -> PiSessionImport:
    if not isinstance(text, str) or not text.strip():
        raise ValueError("session_jsonl must be nonempty Pi JSONL text")
    # Reject lone surrogates before staging either SQLite rows or the file.
    text.encode("utf-8")
    # Only split on LF: Unicode line separators may occur inside JSON strings.
    header_line, _, body = text.partition("\n")

    def parse(line: str, number: int) -> dict[str, Any]:
        try:
            entry = json.loads(line, parse_constant=_invalid_constant)
        except (ValueError, RecursionError) as exc:
            raise ValueError(f"invalid Pi JSON on line {number}") from exc
        if not isinstance(entry, dict):
            raise ValueError(f"expected a Pi JSON object on line {number}")  # noqa: TRY004 -- API validation
        return entry

    header = parse(header_line, 1)
    session_id = header.get("id")
    if header.get("type") != "session" or not valid_pi_session_id(session_id):
        raise ValueError("expected a Pi session header with a valid id")
    version = header.get("version", 1)
    if type(version) is not int or version not in {1, 2, 3}:
        raise ValueError("unsupported Pi session version")

    # A Pi file can retain abandoned branches. Show the path to the last
    # appended entry (the leaf Pi opens), including pre-compaction history.
    parents: dict[str, str | None] = {}
    projections: dict[str, PiMessage] = {}
    chat_entries = set()
    leaf = None
    lines = body.removesuffix("\n").split("\n") if body else ()
    for number, line in enumerate(lines, 2):
        entry = parse(line, number)
        kind = entry.get("type")
        if not isinstance(kind, str) or not kind or kind == "session":
            raise ValueError(f"invalid Pi entry type on line {number}")
        entry_id, parent = (str(number), leaf) if version == 1 else (entry.get("id"), entry.get("parentId"))
        if not isinstance(entry_id, str) or not entry_id or entry_id in parents or (
            parent is not None and (not isinstance(parent, str) or parent not in parents)
        ):
            raise ValueError(f"invalid Pi entry ancestry on line {number}")
        parents[entry_id] = parent
        leaf = entry_id
        if kind == "message":
            message = entry.get("message")
            if not isinstance(message, dict) or not isinstance(message.get("role"), str) or not message["role"]:
                raise ValueError(f"invalid Pi message on line {number}")
            if message["role"] in {"user", "assistant", "toolResult"}:
                readable = _message_text(message.get("content"), number)
                if message["role"] != "toolResult":
                    chat_entries.add(entry_id)
                    if readable.strip():
                        # JSON escapes can carry surrogates even if the input encodes cleanly.
                        readable.encode("utf-8")
                        projections[entry_id] = PiMessage(message["role"], readable)
        elif kind in {"compaction", "branch_summary"}:
            summary = entry.get("summary")
            if not isinstance(summary, str):
                raise ValueError(f"invalid Pi summary on line {number}")
            if summary.strip():
                summary.encode("utf-8")
                role = "Compaction summary" if kind == "compaction" else "Branch summary"
                projections[entry_id] = PiMessage(role, summary)

    active = []
    has_chat = False
    while leaf is not None:
        has_chat |= leaf in chat_entries
        if leaf in projections:
            active.append(projections[leaf])
        leaf = parents[leaf]
    if not has_chat:
        raise ValueError("Pi session has no user or assistant messages on its active branch")
    return PiSessionImport(session_id, header, body.rstrip("\n") + "\n", tuple(reversed(active)))
