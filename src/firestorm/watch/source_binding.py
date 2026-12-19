"""Bind installed event sources to the clients owned by a watch job."""

from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime
from typing import Any

from firestorm.plugins.chit import ChitFrontier
from firestorm.plugins.forgejo import ForgejoPulls
from firestorm.plugins.ledger import SinbinEntries
from firestorm.plugins.midden import MiddenFlakes
from firestorm.plugins.protocol import Effect, HostAccess
from firestorm.plugins.registry import PLUGINS
from firestorm.watch.config import CHIT, LEDGER, MEND, REVIEW
from firestorm.watch.sources import EventRecord, EventSource


@dataclass(frozen=True)
class SourceBinding:
    source_kind: str
    build: Callable[[Any], EventSource[Any]]
    poll_effect: str
    grant: str

    def bind(self, work: Any) -> EventSource[Any]:
        return BoundPoll(
            self.build(work), PLUGINS.effects[self.poll_effect], HostAccess(frozenset({self.grant}), _no_lease)
        )


def _no_lease(_kind: str) -> bool:
    return False


@dataclass(frozen=True)
class BoundPoll:
    source: EventSource[Any]
    effect: Effect
    access: HostAccess

    def poll(self, cursor: str | None, now: datetime) -> list[EventRecord[Any]]:
        return self.effect.run(self.access, self.source, cursor, now)


SOURCE_BY_TRIGGER = {
    ForgejoPulls.kind: SourceBinding(REVIEW, lambda work: ForgejoPulls(work.forgejo), "observe_pulls", "read_pulls"),
    MiddenFlakes.kind: SourceBinding(
        MEND, lambda work: MiddenFlakes(work.items, lambda: work.config.trusted_ref), "observe_flakes", "read_flakes"
    ),
    SinbinEntries.kind: SourceBinding(
        LEDGER,
        lambda work: SinbinEntries(work.items, lambda: work.config.trusted_ref),
        "observe_entries",
        "read_entries",
    ),
}
_SOURCES = {source.source_kind: source for source in SOURCE_BY_TRIGGER.values()} | {
    CHIT: SourceBinding(
        CHIT, lambda work: ChitFrontier(work.chit, lambda: work.config), "observe_tickets", "read_tickets"
    ),
}


def bind_event_source(kind: str, work: Any) -> EventSource[Any] | None:
    binding = _SOURCES.get(kind)
    return binding.bind(work) if binding else None
