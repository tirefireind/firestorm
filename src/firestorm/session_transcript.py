"""Console/MCP presentation over native slices and the separate operational feed.

Pi sequences are segment-local. SQLite event IDs remain valid for operations and
unregistered legacy activations; neither cursor is a watermark for the other.
"""

from __future__ import annotations

import json
import re
from contextlib import AbstractContextManager
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import TYPE_CHECKING, Any
from urllib.parse import quote

from firestorm.pi_jsonl import LegacyJsonlAdapter
from firestorm.store import CONSOLE_EVENT_BYTES, console_message_event
from firestorm.transcript import TranscriptEntry, TranscriptSnapshot, TranscriptStore

if TYPE_CHECKING:
    from firestorm.store import Store

PAGE_SIZE = 80
HISTORY_SIZE = 25


@dataclass(frozen=True)
class NativeSlice:
    activation_id: str
    job_id: str
    segment_id: str
    native_session_id: str
    storage_tier: str
    path: str
    start_offset: int
    end_offset: int | None
    committed_bytes: int
    entry_count: int
    harness: str = "pi"

    def snapshot(self) -> AbstractContextManager[TranscriptSnapshot]:
        return TranscriptStore(
            Path(self.path),
            pi_session_id=self.native_session_id,
            storage_tier=self.storage_tier,
            adapter=LegacyJsonlAdapter() if self.harness == "legacy" else None,
        ).snapshot(start_offset=self.start_offset, end_offset=self.end_offset)

    def key(self, seq: int) -> str:
        return f"pi:{self.segment_id}:{seq}"


def native_slices(store: Store, ids: list[str]) -> list[NativeSlice]:
    return [
        NativeSlice(
            row.activation_id,
            row.job_id,
            row.segment_id,
            row.native_session_id,
            row.storage_tier,
            row.path,
            row.start_offset,
            row.end_offset,
            row.committed_bytes,
            row.entry_count,
            row.harness,
        )
        for row in store.q.native_transcript_slices(session_ids=json.dumps(ids))
    ]


def indexed_tail(slice_: NativeSlice) -> tuple[int, int] | None:
    try:
        with slice_.snapshot() as view:
            return view.committed_bytes, view.entry_count
    except FileNotFoundError:
        return None  # Pi may defer creating the file until its first message.


def _project(
    slice_: NativeSlice, view: TranscriptSnapshot, entry: TranscriptEntry, *, preview: bool = True
) -> dict[str, Any] | None:
    event = view.project(entry)
    if event is None:
        return None
    identity = {"seq": slice_.key(entry.seq), "session_id": slice_.activation_id, "job_id": slice_.job_id}
    if preview and event.get("type") == "message_end":
        # As the operational feed shows a message: its thinking without signatures, the reply before long thinking.
        shown = console_message_event(event)
        fits, event = shown is not None, shown or event
    else:
        fits = (
            not preview
            or entry.record.byte_len <= CONSOLE_EVENT_BYTES
            or len(json.dumps(event, ensure_ascii=False).encode()) <= CONSOLE_EVENT_BYTES
        )
    if fits:
        return {**identity, **event}
    return {
        **identity,
        "type": "large_event",
        "original_type": event["type"],
        "recorded_at": event.get("recorded_at"),
        "body_bytes": entry.record.byte_len,
        "preview": json.dumps(event, ensure_ascii=False)[:512],
        "url": f"/api/sessions/{quote(slice_.activation_id, safe='')}/events/{identity['seq']}",
    }


def native_point(slices: list[NativeSlice], key: str) -> dict[str, Any] | None:
    parts = key.split(":")
    if len(parts) != 3 or parts[0] != "pi" or not parts[2].isascii() or not parts[2].isdigit() or len(parts[2]) > 19:
        return None
    for slice_ in slices:
        if slice_.segment_id != parts[1]:
            continue
        try:
            with slice_.snapshot() as view:
                entry = view.read(int(parts[2]))
                if entry is not None:
                    return _project(slice_, view, entry, preview=False)
        except FileNotFoundError:
            continue
    return None


def native_forward(slice_: NativeSlice, after: int, *, limit: int = PAGE_SIZE, preview: bool = True) -> dict[str, Any]:
    """Return a cursor over physical rows, including rows hidden by the adapter."""
    try:
        with slice_.snapshot() as view:
            rows = view.page(limit, after=after)
            cursor = rows[-1].seq if rows else after
            return {
                "items": [item for row in rows if (item := _project(slice_, view, row, preview=preview)) is not None],
                "after": cursor,
                "more": max(cursor + 1, view.start_seq) < view.entry_count,
                "committed_offset": view.committed_bytes,
            }
    except FileNotFoundError:
        return {"items": [], "after": after, "more": False, "committed_offset": 0}


def live_after_commit(packet: dict[str, Any], slice_: NativeSlice, committed_offset: int) -> list[dict[str, Any]]:
    """An old runner, a different file, or a now-committed frame contributes no live state."""
    if not packet.get("ok") or packet.get("path") != slice_.path or slice_.end_offset is not None:
        return []
    return [frame for frame in packet["frames"] if frame["base_committed_offset"] >= committed_offset]


def event_time(event: dict[str, Any]) -> datetime:
    try:
        value = datetime.fromisoformat(event.get("recorded_at") or "")
        return value if value.tzinfo else value.replace(tzinfo=UTC)
    except ValueError:
        return datetime.min.replace(tzinfo=UTC)


def _native_history(
    slices: list[NativeSlice], before: str | None
) -> tuple[list[tuple[str, dict[str, Any]]], str | None, dict[str, str]]:
    """Read one bounded reverse window, crossing activation boundaries without copying."""
    remaining = HISTORY_SIZE
    results = []
    next_before = None
    latest = {}
    for slice_ in slices:
        prefix = f"{slice_.activation_id}/{slice_.segment_id}/"
        if before and not before.startswith(prefix):
            continue
        seq = int(before[len(prefix) :]) if before else None
        before = None
        try:
            with slice_.snapshot() as view:
                rows = view.page(remaining, before=seq)
                if remaining == 0:
                    if view.entry_count > view.start_seq:
                        next_before = prefix + str(view.entry_count)
                        break
                    continue
                latest.setdefault(
                    slice_.activation_id, slice_.key(max(0, view.entry_count - 1 if seq is None else seq - 1))
                )
                for row in reversed(rows):
                    if (item := _project(slice_, view, row)) is not None:
                        results.append((prefix + str(row.seq + 1), item))
                remaining -= len(rows)
                if rows and rows[0].seq > view.start_seq:
                    next_before = prefix + str(rows[0].seq)
                    break
        except FileNotFoundError:
            continue
    return results, next_before, latest


def parse_before(raw: str | None) -> int | tuple[int | None, str | None] | None:
    if raw is None:
        return None
    if raw.startswith("[") and len(raw) <= 240:
        parts = json.loads(raw)
        if isinstance(parts, list) and len(parts) == 2:
            op, native = parts
            if (op is None or type(op) is int and 1 <= op < 2**63) and (
                native is None
                or isinstance(native, str)
                and len(native.split("/")) == 3
                and native.rsplit("/", 1)[1].isascii()
                and native.rsplit("/", 1)[1].isdigit()
            ):
                return op, native
        raise ValueError("invalid history cursor")
    before = int(raw)
    if not 1 <= before < 2**63:
        raise ValueError("invalid history cursor")
    return before


def history(
    store: Store,
    ids: list[str],
    *,
    before: int | tuple[int | None, str | None] | None = None,
    focus: int | str | None = None,
) -> dict[str, Any]:
    slices = native_slices(store, ids)
    if not slices:
        return store.console_history_page(ids, before=before if isinstance(before, int) else None)
    native_ids = tuple(sorted({s.activation_id for s in slices}))
    if isinstance(before, tuple):
        op_before, pi_before = before
        want_ops, want_pi = op_before is not None, pi_before is not None
    else:
        op_before, pi_before = before, None
        want_ops = want_pi = True
    if isinstance(focus, str):
        for slice_ in slices:
            if focus.startswith(f"pi:{slice_.segment_id}:") and native_point([slice_], focus):
                pi_before = f"{slice_.activation_id}/{slice_.segment_id}/{int(focus.rsplit(':', 1)[1]) + 1}"
                want_ops = False
                break
    elif isinstance(focus, int):
        want_pi = False
    op = (
        store.console_history_page(ids, before=op_before, native_sessions=native_ids)
        if want_ops
        else {
            "items": [],
            "next_before": None,
            "latest_seq": 0,
        }
    )
    operations = list(reversed(op["items"]))
    entries, pi_next, latest = _native_history(slices, pi_before) if want_pi else ([], None, {})
    # Merge newest-first while preserving the order within each source even if its clock moved.
    i = j = 0
    items = []
    while len(items) < HISTORY_SIZE and (i < len(operations) or j < len(entries)):
        if j == len(entries) or (i < len(operations) and event_time(operations[i]) >= event_time(entries[j][1])):
            items.append(operations[i])
            i += 1
        else:
            items.append(entries[j][1])
            j += 1
    op_next = operations[i]["seq"] + 1 if i < len(operations) else op["next_before"]
    pi_next = entries[j][0] if j < len(entries) else pi_next
    next_before = json.dumps([op_next, pi_next], separators=(",", ":")) if op_next or pi_next else None
    return {
        "items": items[::-1],
        "next_before": next_before,
        "has_earlier": next_before is not None,
        "latest_seq": op["latest_seq"],
        "latest_native": latest,
        "native_sessions": native_ids,
    }


def interleave(operations: list[dict[str, Any]], native: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Merge a live batch oldest-first, in the order history() gives the same events.

    Each source keeps its own order, even if its clock moved; on a tie the native event goes first, as in history,
    so a message is drawn ahead of the tool call it made (the runner records the call's start just after).
    """
    items, i, j = [], 0, 0
    while i < len(operations) or j < len(native):
        if i == len(operations) or (j < len(native) and event_time(native[j]) <= event_time(operations[i])):
            items.append(native[j])
            j += 1
        else:
            items.append(operations[i])
            i += 1
    return items


def parse_native_after(raw: int | str) -> int | str:
    """Accept a native row key or a legacy bare sequence; never compare rows across files."""
    if isinstance(raw, str):
        if re.fullmatch(r"[0-9]{1,19}", raw):
            raw = int(raw)
        elif (match := re.fullmatch(r"pi:[^:\s]{1,128}:([0-9]{1,19})", raw)) and int(match[1]) < 2**63:
            return raw
    if type(raw) is int and 0 <= raw < 2**63:
        return raw
    raise ValueError("invalid native transcript cursor")


def _native_position(slices: list[NativeSlice], after: int | str) -> tuple[int, int]:
    """Find the cursor in newest-first slices; zero starts in the oldest slice."""
    after = parse_native_after(after)
    if after == 0:
        return len(slices) - 1, 0
    if isinstance(after, int):
        if len(slices) == 1:
            return 0, after
        raise ValueError("a multi-file transcript needs a segment-qualified cursor")
    _, segment, row = after.split(":")
    for index, slice_ in enumerate(slices):
        if slice_.segment_id == segment:
            return index, int(row)
    raise ValueError("the native cursor does not belong to this session")


def native_stream_page(
    slices: list[NativeSlice],
    after: int | str | None,
    *,
    limit: int = PAGE_SIZE,
    preview: bool = True,
) -> dict[str, Any]:
    """Page a single activation's native slices in registration order, oldest first.

    A page only advances to a successor after the cursor's slice is drained.
    Its committed byte offset always belongs to the slice named in next_after.
    """
    if after is None:
        # The latest window can straddle the handoff. Its forward position is
        # still the newest slice, even if Pi hasn't written that file yet.
        remaining, items, tail = limit, [], 0
        for index, slice_ in enumerate(slices):
            try:
                with slice_.snapshot() as view:
                    rows = [row for row in view.page(remaining) if row.seq != 0]  # File headers are not stream rows.
                    if index == 0:
                        tail = max(0, view.entry_count - 1)
                    items.extend(
                        item for row in reversed(rows) if (item := _project(slice_, view, row, preview=preview))
                    )
                    remaining -= len(rows)
            except FileNotFoundError:
                pass
            if remaining == 0:
                break
        return {"items": items[::-1], "more": False, "next_after": slices[0].key(tail)}

    index, row = _native_position(slices, after)
    while True:
        slice_ = slices[index]
        page = native_forward(slice_, row, limit=limit, preview=preview)
        successor = index > 0 and slice_.end_offset is not None
        if not successor or page["more"] or page["after"] != row:
            return {
                "items": page["items"],
                "committed_offset": page["committed_offset"],
                "slice": slice_,
                "next_after": slice_.key(page["after"]),
                "more": page["more"] or successor,
            }
        # Inheritance may start partway through a forked file, or from zero
        # after a fallback. The predecessor's numeric row means neither here.
        index, row = index - 1, 0


def forward(
    store: Store,
    session_id: str,
    after: int,
    native_after: int | str | None,
    *,
    live_packet: dict[str, Any] | None = None,
    segmented: bool = False,
) -> dict[str, Any]:
    slices = native_slices(store, [session_id]) if native_after is not None else []
    ops = store.console_events_after(session_id, after, limit=PAGE_SIZE + 1, native=bool(slices))
    items = ops[:PAGE_SIZE]
    more = len(ops) > PAGE_SIZE
    if not slices or native_after is None:
        if isinstance(native_after, str):
            raise ValueError("the native cursor does not belong to this session")
        return {"items": items, "has_more": more}
    if segmented:
        page = native_stream_page(slices, native_after)
        slice_, cursor = page["slice"], page["next_after"]
    else:
        # A pane loaded before rollout still does arithmetic on this cursor.
        # Do not change its type or interpret its row in a different file.
        if len(slices) != 1 or not isinstance(native_after, int):
            raise ValueError("segment cursors require native_cursor=segment")
        slice_ = slices[0]
        page = native_forward(slice_, native_after)
        cursor = page["after"]
    result = {
        "items": interleave(items, page["items"]),
        "has_more": more or page["more"],
        "native_after": cursor,
        "committed_offset": page["committed_offset"],
    }
    if live_packet is not None and not result["has_more"]:
        result["live_frames"] = live_after_commit(live_packet, slice_, page["committed_offset"])
    return result


def legacy_mcp_page(
    slice_: NativeSlice, after: int | str | None, limit: int
) -> tuple[int, list[tuple[tuple[int, int], dict[str, Any]]]]:
    """Read the export side of a merge with the SQLite operational feed.

    Each item sorts at its original SQLite ID, or just after the preceding
    mirrored item for journal-only entries. Physical order breaks ties without
    relying on synchronized clocks. An SQLite ID and a slice ID can both resume
    the same merged page.
    """
    latest = after is None
    items = []
    with slice_.snapshot() as view:
        first, stop = max(1, view.start_seq), view.entry_count
        if isinstance(after, str):
            _, seq = _native_position([slice_], after)
            entry = view.read(seq)
            if entry is None or seq < first:
                raise ValueError("after is outside this legacy export")
            sqlite_after = entry.raw["sqlite_anchor"]
            positions = range(seq + 1, stop)
        elif latest:
            sqlite_after = 0
            positions = range(stop - 1, first - 1, -1)
        else:
            sqlite_after = max(after or 0, 0)
            # Find the first entry ordered after (sqlite_after, 0). Archive-only
            # entries sharing the SQLite anchor are ordered after the anchor.
            lo, hi = first, stop
            while lo < hi:
                mid = (lo + hi) // 2
                entry = view.read(mid)
                if entry.raw["sqlite_anchor"] < sqlite_after:
                    lo = mid + 1
                else:
                    hi = mid
            positions = range(lo, stop)
        for seq in positions:
            entry = view.read(seq)
            # A numeric cursor from before export already consumed its exact row.
            if isinstance(after, int) and entry.raw["sqlite_seq"] == sqlite_after:
                continue
            kind = entry.raw["event"]["type"]
            if kind == "message_end":
                message = entry.raw["event"].get("message")
                if not isinstance(message, dict) or message.get("role") != "assistant":
                    continue
            elif kind not in {"activation_prompt", "owner_message", "firestorm_notice", "tool_execution_end"}:
                continue
            items.append(((entry.raw["sqlite_anchor"], seq), _project(slice_, view, entry, preview=False)))
            if len(items) == limit:
                break
    return sqlite_after, items
