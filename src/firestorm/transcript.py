"""Byte-addressed snapshots of local native transcripts and their disposable index.

Index layout (little endian): offset:u64, length:u32 (including LF),
timestamp_ms:i64, flags:u32, entry_id_hash:u64. The low byte of flags marks
headers; the high 24 bits check the record against torn writes and corruption.
Each complete JSONL line, including the session header, occupies one record.
The record's zero-based position is its stable, segment-local sequence number.
"""

from __future__ import annotations

import fcntl
import os
import struct
import zlib
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path
from tempfile import NamedTemporaryFile
from typing import Any, BinaryIO, Self, TypeVar

from firestorm.pi_jsonl import PiJsonlAdapter
from firestorm.runtime.paths import valid_pi_session_id, worker_pi_transcript

_RECORD = struct.Struct("<QIqIQ")
_HEADER = 1
MAX_PAGE_SIZE = 1000
_T = TypeVar("_T")


class _CorruptIndex(Exception):
    """The sidecar is disposable; its source is not."""


@dataclass(frozen=True)
class IndexRecord:
    byte_offset: int
    byte_len: int
    ts_ms: int
    flags: int
    entry_id_hash: int

    @property
    def end_offset(self) -> int:
        return self.byte_offset + self.byte_len

    def pack(self) -> bytes:
        fields = (self.byte_offset, self.byte_len, self.ts_ms, self.flags, self.entry_id_hash)
        check = zlib.crc32(_RECORD.pack(*fields)) & 0xFFFFFF
        return _RECORD.pack(*fields[:3], self.flags | (check << 8), self.entry_id_hash)

    @classmethod
    def read(cls, index: BinaryIO, seq: int) -> IndexRecord:
        data = os.pread(index.fileno(), _RECORD.size, seq * _RECORD.size)
        if len(data) != _RECORD.size:
            raise _CorruptIndex("short index record")
        offset, length, ts_ms, flags, entry_id_hash = _RECORD.unpack(data)
        record = cls(offset, length, ts_ms, flags & 0xFF, entry_id_hash)
        if not length or record.pack() != data or record.flags != (_HEADER if seq == 0 else 0):
            raise _CorruptIndex("invalid index record")
        return record


def _index_record(adapter: PiJsonlAdapter, offset: int, length: int, entry: dict[str, Any]) -> IndexRecord:
    entry_id = entry.get("id")
    id_hash = adapter.entry_id_hash(entry_id if isinstance(entry_id, str) else None)
    return IndexRecord(offset, length, adapter.timestamp_ms(entry), _HEADER if offset == 0 else 0, id_hash)


@dataclass(frozen=True)
class TranscriptEntry:
    seq: int
    record: IndexRecord
    raw: dict[str, Any]


class TranscriptStore:
    """Access one segment. No I/O until a snapshot is requested.

    `path` and `pi_session_id` are registry metadata, not user-supplied paths.
    Only local uncompressed segments are implemented. Other storage tiers can
    materialize their own seekable source instead of preading compressed bytes.
    """

    def __init__(
        self,
        path: Path,
        *,
        pi_session_id: str,
        storage_tier: str = "local",
        adapter: PiJsonlAdapter | None = None,
        index_path: Path | None = None,
    ) -> None:
        if not valid_pi_session_id(pi_session_id):
            raise ValueError("invalid Pi session ID")
        if storage_tier != "local":
            raise ValueError(f"unsupported transcript storage tier: {storage_tier}")
        self.path = path
        self.pi_session_id = pi_session_id
        self.index_path = index_path if index_path is not None else path.with_suffix(".idx")
        self.adapter = adapter if adapter is not None else PiJsonlAdapter()

    @classmethod
    def for_pi(cls, session_dir: Path, pi_session_id: str) -> TranscriptStore:
        """Resolve the exact filename (never the newest file in a directory)."""
        return cls(worker_pi_transcript(session_dir, pi_session_id), pi_session_id=pi_session_id)

    @contextmanager
    def snapshot(self, *, start_offset: int = 0, end_offset: int | None = None) -> Iterator[TranscriptSnapshot]:
        """Open a short-lived read view of a half-open byte slice.

        Both bounds must be line boundaries. None follows the last complete
        line at open; a closed slice never indexes or serves later native data.
        Use the same view for the history cursor and committed byte watermark.
        """
        if start_offset < 0 or (end_offset is not None and end_offset < start_offset):
            raise ValueError("invalid transcript slice bounds")
        with self.path.open("rb") as native:
            # Serialize cooperating indexers, including rebuild+rename, across
            # processes on this local inode. Pi does not acquire this lock and
            # can keep appending while we read the captured prefix.
            fcntl.flock(native.fileno(), fcntl.LOCK_EX)
            size = os.fstat(native.fileno()).st_size
            if end_offset is not None and end_offset > size:
                raise ValueError("transcript slice ends beyond the native file")
            header = native.readline(size)
            version = 1
            header_record = None
            if header.endswith(b"\n"):
                entry = self.adapter.decode(header)
                if entry["type"] != "session" or entry.get("id") != self.pi_session_id:
                    raise ValueError("native Pi session header does not match the registered ID")
                version = entry.get("version", 1)
                if type(version) is not int or version not in {1, 2, 3}:
                    raise ValueError("unsupported Pi session version")
                header_record = _index_record(self.adapter, 0, len(header), entry)
            with TranscriptSnapshot(self, native, size, start_offset, end_offset, version, header_record) as view:
                yield view


class TranscriptSnapshot:
    """A borrowed view, valid only inside TranscriptStore.snapshot()."""

    def __init__(
        self,
        store: TranscriptStore,
        native: BinaryIO,
        size: int,
        start: int,
        end: int | None,
        version: int,
        header_record: IndexRecord | None,
    ) -> None:
        self._store = store
        self._native = native
        self._size = size
        self._cap = size if end is None else end
        self._version = version
        self._header_record = header_record
        self.start_offset = start
        self._end = end
        self._count = self._indexed_bytes = 0
        self._index: BinaryIO | None = None

    def _entry(self, offset: int, line: bytes) -> tuple[IndexRecord, dict[str, Any]]:
        try:
            raw = self._store.adapter.decode(line)
            record = _index_record(self._store.adapter, offset, len(line), raw)
        except (ValueError, RecursionError) as exc:
            raise ValueError(f"invalid Pi JSON entry at byte {offset}") from exc
        if (raw["type"] == "session") != (offset == 0):
            raise ValueError(f"unexpected Pi entry type at byte {offset}")
        return record, raw

    def _extend(self, index: BinaryIO, count: int, offset: int) -> None:
        index.seek(count * _RECORD.size)
        self._native.seek(offset)
        while offset < self._cap:
            line = self._native.readline(self._cap - offset)
            if not line.endswith(b"\n"):
                break
            record, _ = self._entry(offset, line)
            index.write(record.pack())
            count += 1
            offset = record.end_offset
        index.flush()
        self._count, self._indexed_bytes = count, offset

    def _rebuild(self) -> None:
        if self._index is not None:
            self._index.close()
        path = self._store.index_path
        with NamedTemporaryFile(dir=path.parent, prefix=f".{path.name}.", delete=False) as temp:
            temp_path = Path(temp.name)
            try:
                self._extend(temp, 0, 0)
                temp_path.replace(path)
            finally:
                temp_path.unlink(missing_ok=True)
        self._index = path.open("r+b")

    def _open_index(self) -> None:
        try:
            self._index = self._store.index_path.open("r+b")
        except FileNotFoundError:
            self._rebuild()
            return
        length = os.fstat(self._index.fileno()).st_size
        count, partial = divmod(length, _RECORD.size)
        if partial:
            raise _CorruptIndex("partial index record")
        offset = 0
        if count:
            first = self._record(0)
            last = self._record(count - 1)
            offset = last.end_offset
            if (
                first != self._header_record
                or offset > self._size
                or offset < count
                or os.pread(self._native.fileno(), 1, offset - 1) != b"\n"
            ):
                raise _CorruptIndex("index does not cover a native prefix")
        self._extend(self._index, count, offset)

    def _retry(self, read: Callable[[], _T]) -> _T:
        try:
            return read()
        except _CorruptIndex:
            self._rebuild()
            self._bounds()
            return read()

    def _record(self, seq: int) -> IndexRecord:
        assert self._index is not None
        return IndexRecord.read(self._index, seq)

    def _boundary(self, offset: int) -> int:
        if offset == 0:
            return 0
        if offset == self._indexed_bytes:
            return self._count
        # Convert byte bounds to sequence bounds once per snapshot. Paging
        # within those bounds is direct record addressing, not a file scan.
        lo, hi = 0, self._count
        while lo < hi:
            mid = (lo + hi) // 2
            candidate = self._record(mid).byte_offset
            if candidate == offset:
                return mid
            if candidate < offset:
                lo = mid + 1
            else:
                hi = mid
        raise ValueError(f"transcript slice offset {offset} is not a committed line boundary")

    def _bounds(self) -> None:
        self.committed_bytes = self._indexed_bytes if self._end is None else self._end
        self._first = self._boundary(self.start_offset)
        # The stop sequence also counts the entire segment prefix, including
        # the header and any earlier activations, through committed_bytes.
        self.entry_count = self._boundary(self.committed_bytes)

    def __enter__(self) -> Self:
        try:
            try:
                self._open_index()
                self._bounds()
            except _CorruptIndex:
                self._rebuild()
                self._bounds()
        except BaseException:
            self.__exit__()
            raise
        return self

    def __exit__(self, *_: object) -> None:
        if self._index is not None:
            self._index.close()

    def _read(self, seq: int, record: IndexRecord | None = None) -> TranscriptEntry:
        record = self._record(seq) if record is None else record
        if record.byte_offset < self.start_offset or record.end_offset > self.committed_bytes:
            raise _CorruptIndex("index record outside the requested slice")
        line = os.pread(self._native.fileno(), record.byte_len, record.byte_offset)
        if len(line) != record.byte_len or not line.endswith(b"\n"):
            raise _CorruptIndex("index record does not address a complete native line")
        try:
            actual, raw = self._entry(record.byte_offset, line)
        except ValueError as exc:
            raise _CorruptIndex("index record does not address a Pi entry") from exc
        if actual != record:
            raise _CorruptIndex("index metadata differs from native line")
        return TranscriptEntry(seq, record, raw)

    def read(self, seq: int) -> TranscriptEntry | None:
        """Read a point by segment-local sequence; return None outside this slice."""

        def point() -> TranscriptEntry | None:
            return self._read(seq) if self._first <= seq < self.entry_count else None

        return self._retry(point)

    def project(self, entry: TranscriptEntry) -> dict[str, Any] | None:
        return self._store.adapter.project(entry.raw)

    @property
    def start_seq(self) -> int:
        return self._first

    def page(self, limit: int, *, before: int | None = None, after: int | None = None) -> list[TranscriptEntry]:
        """Return ascending physical rows, with an exclusive cursor or the last N."""
        if not 0 <= limit <= MAX_PAGE_SIZE or (before is not None and after is not None):
            raise ValueError("invalid transcript page")

        def rows() -> list[TranscriptEntry]:
            if after is not None:
                start = max(self._first, after + 1)
                stop = min(self.entry_count, start + limit)
            else:
                stop = self.entry_count if before is None else min(self.entry_count, before)
                start = max(self._first, stop - limit)
            return [self._read(seq) for seq in range(start, stop)]

        return self._retry(rows)

    def entries_from(self, offset: int) -> Iterator[TranscriptEntry]:
        """Tail the physical slice from a committed byte boundary, not the visible branch."""
        if not self.start_offset <= offset <= self.committed_bytes:
            raise ValueError("transcript tail offset outside the slice")
        start = self._retry(lambda: self._boundary(offset))
        for seq in range(start, self.entry_count):
            yield self._retry(lambda seq=seq: self._read(seq))

    def branch(self, *, leaf_seq: int | None = None, include_compacted: bool = False) -> tuple[int, ...]:
        """Resolve visible sequences on the Pi branch at the slice's leaf.

        This optional walk reads ancestry, not transcript pages. It walks the
        sidecar backwards and decodes bodies only for candidate ancestors;
        callers can reuse the returned sequences for presentation paging.
        By default omit ancestors before the latest compaction's kept entry.
        """

        def walk() -> tuple[int, ...]:
            leaf = self.entry_count - 1 if leaf_seq is None else leaf_seq
            first = max(1, self._first)  # The session header is not a branch entry.
            if not first <= leaf < self.entry_count:
                return ()
            if self._version == 1:
                return tuple(range(first, leaf + 1))  # Pi v1 had no branch IDs.
            ancestors = []
            parent = None
            parent_hash = 0
            compaction_seen = False
            kept_id = None
            for seq in range(leaf, first - 1, -1):
                record = self._record(seq)
                if seq != leaf and record.entry_id_hash != parent_hash:
                    continue
                raw = self._read(seq, record).raw
                entry_id = raw.get("id")
                if seq != leaf and entry_id != parent:
                    continue  # Hashes are hints, not identities.
                ancestors.append(seq)
                if not include_compacted and not compaction_seen and raw["type"] == "compaction":
                    compaction_seen = True
                    kept_id = raw.get("firstKeptEntryId")
                if kept_id is not None and entry_id == kept_id:
                    break
                parent = raw.get("parentId")
                if not isinstance(parent, str):
                    break
                parent_hash = self._store.adapter.entry_id_hash(parent)
            return tuple(reversed(ancestors))

        return self._retry(walk)
