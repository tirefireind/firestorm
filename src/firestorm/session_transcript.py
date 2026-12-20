"""Console/MCP presentation over native slices and the separate operational feed.

Pi sequences are segment-local. SQLite event IDs remain valid for operations and
unregistered legacy activations; neither cursor is a watermark for the other.
"""

from __future__ import annotations

import json
from contextlib import AbstractContextManager
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import TYPE_CHECKING, Any
from urllib.parse import quote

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

    def snapshot(self) -> AbstractContextManager[TranscriptSnapshot]:
        return TranscriptStore(
            Path(self.path), pi_session_id=self.native_session_id, storage_tier=self.storage_tier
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
    if preview and entry.record.byte_len > 65536:
        encoded = json.dumps(event, ensure_ascii=False)
        if len(encoded) > 65536 or len(encoded.encode()) > 65536:
            return {
                **identity,
                "type": "large_event",
                "original_type": event["type"],
                "recorded_at": event.get("recorded_at"),
                "body_bytes": entry.record.byte_len,
                "preview": encoded[:512],
                "url": f"/api/sessions/{quote(slice_.activation_id, safe='')}/events/{identity['seq']}",
            }
    return {**identity, **event}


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
                "more": cursor + 1 < view.entry_count,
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
) -> tuple[list[tuple[str, dict[str, Any]]], str | None, dict[str, int]]:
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
                latest.setdefault(slice_.activation_id, max(0, view.entry_count - 1 if seq is None else seq - 1))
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


def forward(store: Store, session_id: str, after: int, native_after: int | None) -> dict[str, Any]:
    slices = native_slices(store, [session_id]) if native_after is not None else []
    ops = store.console_events_after(session_id, after, limit=PAGE_SIZE + 1, native=bool(slices))
    items = ops[:PAGE_SIZE]
    more = len(ops) > PAGE_SIZE
    if not slices or native_after is None:
        return {"items": items, "has_more": more}
    page = native_forward(slices[0], native_after)
    return {
        "items": [*items, *page["items"]],
        "has_more": more or page["more"],
        "native_after": page["after"],
        "committed_offset": page["committed_offset"],
    }


def native_mcp_page(slice_: NativeSlice, after: int | str | None, limit: int) -> dict[str, Any]:
    if after is None:
        try:
            with slice_.snapshot() as view:
                rows = view.page(limit)
                return {
                    "items": [item for row in rows if (item := _project(slice_, view, row, preview=False))],
                    "after": rows[-1].seq if rows else 0,
                    "more": False,
                }
        except FileNotFoundError:
            return {"items": [], "after": 0, "more": False}
    if after == 0:
        return native_forward(slice_, 0, limit=limit, preview=False)
    parts = str(after).split(":")
    if (
        len(parts) != 3
        or parts[0] != "pi"
        or parts[1] != slice_.segment_id
        or not parts[2].isascii()
        or not parts[2].isdigit()
        or len(parts[2]) > 19
    ):
        raise ValueError("after must be a native cursor returned by this session (or 0 to start)")
    return native_forward(slice_, int(parts[2]), limit=limit, preview=False)
