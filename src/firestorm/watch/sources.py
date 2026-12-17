"""Read source events without deciding what the watch does with them."""

from __future__ import annotations

from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass
from datetime import datetime
from typing import Any, ClassVar, Protocol

from firestorm.watch.forgejo import Forgejo, PullRequest
from firestorm.watch.midden import Span


@dataclass(frozen=True)
class EventRecord[T]:
    """One observation, keyed within the bound source; a control record has no item key."""

    source: str
    key: str | None
    observed_at: datetime
    payload: T


class EventSource[T](Protocol):
    def poll(self, cursor: str | None, now: datetime) -> list[EventRecord[T]]:
        """Read observations using an optional source-specific resume cursor."""
        ...


class IngestingEventSource[T](EventSource[T], Protocol):
    """Optional capability; a poll-only source need not implement ingestion."""

    def ingest(self, payload: Mapping[str, Any]) -> list[EventRecord[T]]: ...


@dataclass(frozen=True)
class SnapshotComplete:
    """The last record of a complete reading, even an empty one. Revision is provenance, not a cursor."""

    revision: str = ""


type SnapshotPoll[T] = Callable[[], list[EventRecord[T | SnapshotComplete]]]


def snapshot_records[T](
    source: str, now: datetime, items: Iterable[T], *, key: Callable[[T], str], revision: str = ""
) -> list[EventRecord[T | SnapshotComplete]]:
    records: list[EventRecord[T | SnapshotComplete]] = [EventRecord(source, key(item), now, item) for item in items]
    records.append(EventRecord(source, None, now, SnapshotComplete(revision)))
    return records


def read_snapshot[T](poll: SnapshotPoll[T]) -> tuple[str, list[T]]:
    """Reconstruct the ordered view only from a complete poll, never a partial/failed reading."""
    records = poll()
    if not records or records[-1].key is not None or not isinstance(marker := records[-1].payload, SnapshotComplete):
        raise ValueError("source poll did not complete a snapshot")
    items = []
    for record in records[:-1]:
        if record.key is None or isinstance(record.payload, SnapshotComplete):
            raise ValueError("source poll contained a non-item before the snapshot marker")
        items.append(record.payload)
    return marker.revision, items


@dataclass(frozen=True)
class ForgejoPulls:
    kind = "forgejo_pulls"

    forgejo: Forgejo

    def poll(self, cursor: str | None, now: datetime) -> list[EventRecord[PullRequest | SnapshotComplete]]:
        pulls = sorted(self.forgejo.open_pulls(), key=lambda pr: pr.number)
        return snapshot_records(self.kind, now, pulls, key=lambda pr: str(pr.number))


class SpanReader(Protocol):
    def open_spans(self, ref: str, /) -> tuple[str, list[Span]]: ...


@dataclass(frozen=True)
class _SpanSource:
    kind: ClassVar[str]

    items: SpanReader
    trusted_ref: Callable[[], str]

    def poll(self, cursor: str | None, now: datetime) -> list[EventRecord[Span | SnapshotComplete]]:
        revision, spans = self.items.open_spans(self.trusted_ref())
        return snapshot_records(self.kind, now, spans, key=lambda span: str(span.id), revision=revision)


class MiddenFlakes(_SpanSource):
    kind = "midden_flakes"


class SinbinEntries(_SpanSource):
    kind = "sinbin_entries"
