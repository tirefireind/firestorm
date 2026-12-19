"""Project observed ticket snapshots into the watch store."""

from datetime import datetime
from typing import Any

from firestorm.plugins.chit import Ticket
from firestorm.watch.config import WatchConfig
from firestorm.watch.sources import SnapshotPoll, read_snapshot


class Frontier:
    """Publish chit's observed frontier; start nothing."""

    owed = "nothing"

    def __init__(self, service: Any, config: WatchConfig) -> None:
        self.service = service
        self.chit = service.chit(config)
        self.store = service.store

    @property
    def config(self) -> WatchConfig:
        return self.service.config

    def running(self) -> list[Any]:
        return []

    def result(self, _activation_id: str) -> None:
        return None

    def retire(self, _item: int) -> None:
        return None

    def release(self, _now: datetime) -> list[dict[str, Any]]:
        return []

    async def sweep(self, now: datetime, summary: dict[str, Any], *, poll: SnapshotPoll[Ticket]) -> None:
        sha, tickets = read_snapshot(poll)
        summary["open"] = sum(item.turn == "ready" for item in tickets)
        self.store.replace_tickets(self.config.id, tickets, sha, now)
