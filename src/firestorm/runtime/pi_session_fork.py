"""Copy a tool-complete prefix of a Pi session's active branch into a new session."""

from __future__ import annotations

import json
import re
import tempfile
import uuid
from collections.abc import Callable, Iterator
from pathlib import Path
from typing import BinaryIO

_SUMMARY_ENTRIES = {"compaction", "branch_summary"}
# Pi's provider adapter drops failed attempts, but can replay a truncated reply.
_NOT_REPLAYED = ("error", "aborted")
_INCOMPLETE_TURN = (*_NOT_REPLAYED, "length")


def _reject_constant(value: str) -> None:
    raise ValueError(f"invalid JSON constant: {value}")


def _source_lines(stream: BinaryIO, end_offset: int | None) -> Iterator[bytes]:
    if end_offset is None:
        yield from stream
        return
    remaining = end_offset
    while remaining:
        line = stream.readline(remaining)
        if not line.endswith(b"\n"):
            raise ValueError("Pi fork boundary must be a committed JSONL offset")
        remaining -= len(line)
        yield line


def _read_branch(source: Path, end_offset: int | None) -> tuple[dict, list[dict]]:
    header = None
    by_id: dict[str, dict] = {}
    leaf = None
    blank = False
    # Decode one line at a time, so even malformed UTF-8 has a useful line number.
    with source.open("rb") as stream:
        for number, line in enumerate(_source_lines(stream, end_offset), 1):
            if not line.strip():
                blank = True
                continue
            if blank:
                raise ValueError(f"unexpected blank line before Pi entry at line {number}")
            try:
                entry = json.loads(line, parse_constant=_reject_constant)
            except (ValueError, RecursionError) as exc:
                raise ValueError(f"invalid Pi JSON at line {number}") from exc
            if not isinstance(entry, dict):
                raise ValueError(f"invalid Pi entry at line {number}")
            if header is None:
                if entry.get("type") != "session" or not isinstance(entry.get("id"), str) or not entry["id"]:
                    raise ValueError("missing Pi session header")
                header = entry
                continue
            entry_id, parent = entry.get("id"), entry.get("parentId")
            if (
                not isinstance(entry.get("type"), str)
                or entry["type"] == "session"
                or not isinstance(entry_id, str)
                or not entry_id
                or entry_id in by_id
                or "parentId" not in entry
                or (parent is not None and (not isinstance(parent, str) or parent not in by_id))
            ):
                raise ValueError(f"invalid Pi entry or parent chain at line {number}")
            by_id[entry_id] = entry
            leaf = entry_id
    if header is None:
        raise ValueError("missing Pi session header")
    branch = []
    while leaf is not None:
        entry = by_id[leaf]
        branch.append(entry)
        leaf = entry["parentId"]
    branch.reverse()
    return header, branch


def _tool_calls(message: dict) -> set[str]:
    content = message.get("content")
    if not isinstance(content, list) or not all(isinstance(block, dict) for block in content):
        raise ValueError("invalid Pi assistant content")
    calls = set()
    for block in content:
        if block.get("type") == "toolCall":
            call_id = block.get("id")
            if not isinstance(call_id, str) or not call_id or call_id in calls:
                raise ValueError("invalid Pi tool call ID")
            calls.add(call_id)
    return calls


def _prefix(branch: list[dict], cut_turn: int | None) -> list[dict]:
    """Find a recorded turn boundary; check its effective context separately."""
    turn = 0
    end = None
    pending: set[str] | None = None
    for index, entry in enumerate(branch, 1):
        if entry["type"] != "message":
            continue
        message = entry.get("message")
        if not isinstance(message, dict):
            raise ValueError("invalid Pi message")
        role = message.get("role")
        if role == "assistant":
            turn += 1
            if cut_turn is not None and turn > cut_turn:
                break
            # Failed or truncated replies count toward turn numbering, but are not cut endpoints.
            pending = None if message.get("stopReason") in _INCOMPLETE_TURN else _tool_calls(message)
        elif role == "toolResult" and pending:
            call_id = message.get("toolCallId")
            if not isinstance(call_id, str) or call_id not in pending:
                pending = None
            else:
                pending.remove(call_id)
        else:
            continue
        if pending is not None and not pending:
            end = index
            if turn == cut_turn:
                return branch[:end]
    if cut_turn is not None:
        raise ValueError(f"Pi assistant turn {cut_turn} is absent or incomplete")
    if end is None:
        raise ValueError("Pi session has no complete assistant turn")
    return branch[:end]


def _projected_entries(branch: list[dict]) -> list[dict]:
    """Resolve which retained entries Pi projects; do not implement replacement edits."""
    checkpoint = next((i for i in range(len(branch) - 1, -1, -1) if branch[i]["type"] == "compaction"), None)
    context = branch
    if checkpoint is not None:
        entry = branch[checkpoint]
        kept = next((i for i in range(checkpoint) if branch[i]["id"] == entry.get("firstKeptEntryId")), None)
        if kept is None:
            raise ValueError("Pi compaction does not point to a retained entry")
        # Pi restores the latest checkpoint, then its kept messages and the newer entries.
        recent = [
            prior for prior in branch[kept:checkpoint]
            if prior["type"] != "compaction"
            and not (prior["type"] == "message" and prior["message"].get("role") == "system")
        ]
        context = [entry, *recent, *branch[checkpoint + 1:]]
    hidden = set()
    if edits := [entry for entry in context if entry["type"] == "context_edit"]:
        positions = {entry["id"]: i for i, entry in enumerate(branch)}
        for edit in edits:
            target = edit.get("targetId")
            if not isinstance(target, str) or target not in positions or positions[target] >= positions[edit["id"]]:
                raise ValueError("Pi context edit must target an earlier entry on the branch")
            original = branch[positions[target]]
            if not (
                original["type"] == "custom_message"
                or (original["type"] == "message" and original["message"].get("role") in ("user", "assistant", "toolResult"))
            ) or "replacement" not in edit:
                raise ValueError("invalid Pi context edit")
            if edit["replacement"] is not None:
                raise ValueError("cannot fork a Pi prefix with context replacement edits")
            hidden.add(target)
    return [entry for entry in context if entry["id"] not in hidden]


def _validate_tool_pairs(context: list[dict]) -> None:
    pending: set[str] = set()
    for entry in context:
        kind = entry["type"]
        if kind == "message":
            message = entry["message"]
        elif kind == "custom_message" or kind == "compaction" or (kind == "branch_summary" and entry.get("summary")):
            message = {}  # Pi projects these as context messages, not metadata.
        else:
            continue
        role = message.get("role")
        if role == "system" or (role == "bashExecution" and message.get("excludeFromContext")):
            # The provider adapter defers system messages until the current tool results finish.
            continue
        if role == "toolResult":
            call_id = message.get("toolCallId")
            if not isinstance(call_id, str) or call_id not in pending:
                raise ValueError("Pi projected prefix has an orphaned tool result")
            pending.remove(call_id)
        elif pending:
            raise ValueError("Pi projected prefix has an incomplete tool exchange")
        elif role == "assistant" and message.get("stopReason") not in _NOT_REPLAYED:
            # Unexecuted partial calls in a failed attempt are not model-visible calls.
            pending = _tool_calls(message)
    if pending:
        raise ValueError("Pi projected prefix has an incomplete tool exchange")


def _redactor(paths: tuple[tuple[str, str], ...]) -> Callable[[str], str]:
    replacements = dict(paths)
    if "" in replacements or len(replacements) != len(paths):
        raise ValueError("Pi path replacements must have distinct, nonempty source strings")
    if not replacements:
        return lambda text: text
    pattern = re.compile("|".join(map(re.escape, sorted(replacements, key=len, reverse=True))))
    return lambda text: pattern.sub(lambda match: replacements[match[0]], text)


def _redact_arguments(value: object, redact: Callable[[str], str]) -> object:
    if isinstance(value, str):
        return redact(value)
    if isinstance(value, list):
        return [_redact_arguments(item, redact) for item in value]
    if isinstance(value, dict):
        return {key: _redact_arguments(item, redact) for key, item in value.items()}
    return value


def _redact_text(payload: dict, redact: Callable[[str], str], *keys: str) -> None:
    for key in keys:
        if isinstance(value := payload.get(key), str):
            payload[key] = redact(value)


def _redact_content(payload: dict, redact: Callable[[str], str]) -> None:
    content = payload.get("content")
    if isinstance(content, str):
        payload["content"] = redact(content)
    elif isinstance(content, list):
        for block in content:
            if not isinstance(block, dict):
                continue
            if block.get("type") == "text":
                _redact_text(block, redact, "text")
            elif block.get("type") == "toolCall" and "arguments" in block:
                block["arguments"] = _redact_arguments(block["arguments"], redact)


def _rewrite(branch: list[dict], context: list[dict], opening: str | None, redact: Callable[[str], str]) -> None:
    # Pi can omit the original user row after compaction. Even if kept, we cannot
    # determine which parts of a generated summary depend on the old instructions.
    opening_entry = None
    if opening is not None:
        if any(entry["type"] in _SUMMARY_ENTRIES for entry in branch):
            raise ValueError("cannot rewrite the opening of a summarized Pi prefix; cut before the summary")
        opening_entry = next((e for e in branch if e["type"] == "message" and e["message"].get("role") == "user"), None)
        if opening_entry is None:
            raise ValueError("Pi session prefix has no opening user message to rewrite")
        if not any(entry is opening_entry for entry in context):
            raise ValueError("cannot rewrite an opening user message omitted from Pi context")

    for entry in branch:
        kind = entry["type"]
        if kind == "message":
            message = entry["message"]
            if entry is opening_entry:
                content = message.get("content")
                message["content"] = (
                    [
                        {"type": "text", "text": opening},
                        *(block for block in content if isinstance(block, dict) and block.get("type") != "text"),
                    ]
                    if isinstance(content, list) else opening
                )
            _redact_content(message, redact)
            if message.get("role") == "bashExecution":
                _redact_text(message, redact, "command", "output", "fullOutputPath", "fullOutputError")
        elif kind == "custom_message":
            _redact_content(entry, redact)
        elif kind in _SUMMARY_ENTRIES:
            _redact_text(entry, redact, "summary")
            if kind == "compaction" and isinstance(system := entry.get("systemMessage"), dict):
                _redact_content(system, redact)
        elif kind == "session_info" and "name" in entry:
            # Pi treats an empty name as unset. Keep the chain but not the source identity.
            entry["name"] = ""


def fork_pi_session(
    source_jsonl: Path,
    dest_jsonl: Path,
    *,
    cut_turn: int | None = None,
    source_end_offset: int | None = None,
    rewrite_opening_user: str | None = None,
    canonical_cwd: str | None = None,
    redact_paths: tuple[tuple[str, str], ...] = (),
) -> str:
    """Atomically write a new Pi session, preserving the retained entries' IDs and parents.

    Turns count assistant messages (including those that call tools) on the active
    branch, starting at one. Include all matching results for the selected turn;
    refuse an explicitly requested failed, truncated, interrupted or absent
    turn. Without a cut, keep the last successful tool-complete turn. An optional
    committed source offset excludes any bytes appended beyond that fence. Honor
    retained omissions and Pi's provider replay rules when validating tool pairs;
    check opening visibility and reject
    replacement edits and opening rewrites that cross generated summaries.
    Path replacements target projected text and tool arguments, not metadata,
    JSON keys or signed reasoning blocks.
    """
    if cut_turn is not None and (type(cut_turn) is not int or cut_turn < 1):
        raise ValueError("Pi assistant turn must be a positive integer")
    if source_jsonl.resolve() == dest_jsonl.resolve():
        raise ValueError("Pi fork destination must differ from the source")
    if source_end_offset is not None and (type(source_end_offset) is not int or source_end_offset < 1):
        raise ValueError("Pi fork boundary must be a positive committed JSONL offset")
    header, branch = _read_branch(source_jsonl, source_end_offset)
    branch = _prefix(branch, cut_turn)
    context = _projected_entries(branch)
    if not context or context[-1] is not branch[-1]:
        raise ValueError("the selected turn ends on a message omitted from Pi context")
    _validate_tool_pairs(context)
    _rewrite(branch, context, rewrite_opening_user, _redactor(redact_paths))
    session_id = str(uuid.uuid4())
    header["id"] = session_id
    if canonical_cwd is not None:
        header["cwd"] = canonical_cwd
    with tempfile.NamedTemporaryFile(dir=dest_jsonl.parent, delete=False) as stream:
        staging = Path(stream.name)
        try:
            for entry in (header, *branch):
                stream.write((json.dumps(entry, allow_nan=False) + "\n").encode("utf-8"))
            stream.flush()
            staging.replace(dest_jsonl)
        finally:
            staging.unlink(missing_ok=True)
    return session_id
