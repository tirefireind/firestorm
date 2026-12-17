"""A `chit_frontier` source: chit's dispatch frontier, read from the shared chit tree.

The shared tree is where chit keeps its tickets, and beside it its operational
record, the sqlite database its frontier is served from. Each sweep asks chit
itself, about that tree, which tickets are ready (`chit ready --json`), which an
operator holds (`--held`) and which a charter that is not yet locked withholds
(`--blocked`). What the frontier is, its order, and keeping the tree and the
record current all stay chit's: Firestorm keeps no copy of either and only reads.

Nothing here claims, edits or publishes a ticket.
"""

from __future__ import annotations

import json
import os
import subprocess
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import Any

from firestorm.watch.config import CHIT, WatchConfig
from firestorm.watch.sources import EventRecord, SnapshotComplete, SnapshotPoll, read_snapshot, snapshot_records

#: What a sweep asks chit, in the order a reading lists it: the frontier first.
TURNS = (("ready", ()), ("held", ("--held",)), ("blocked", ("--blocked",)))
#: Seconds one chit command may take. A read of the whole tree takes about one.
TIMEOUT = 120


class ChitError(RuntimeError):
    pass


@dataclass(frozen=True)
class Ticket:
    id: str
    title: str
    milestone: str
    kind: str
    status: str
    turn: str
    reason: str
    unblocks: int


def _why(entry: Mapping[str, Any], turn: str) -> str:
    if turn == "held":
        hold = entry.get("hold") or {}
        return f"held by {hold.get('by') or 'someone'}: {hold.get('reason') or 'no reason given'}"
    if turn == "blocked":
        return f"its charter {entry.get('charter') or '?'} is not locked"
    parts = [str(entry.get("status") or "?")]
    if entry.get("unblocks"):
        parts.append(f"unblocks {entry['unblocks']}")
    if entry.get("components"):
        parts.append(", ".join(str(component) for component in entry["components"]))
    return "; ".join(parts)


def parse_frontier(text: str, turn: str) -> list[Ticket]:
    """One `chit ready --json` answer, in chit's order. Anything but a list of tickets is
    refused: an answer chit did not mean must not read as an empty frontier."""
    try:
        entries = json.loads(text)
    except ValueError as exc:
        raise ChitError(f"chit ready did not answer JSON: {exc}") from exc
    if not isinstance(entries, list) or not all(
        isinstance(entry, dict) and isinstance(entry.get("id"), str) and entry["id"] for entry in entries
    ):
        raise ChitError("chit ready answered something other than a list of tickets")
    return [
        Ticket(
            id=entry["id"],
            title=str(entry.get("title") or ""),
            milestone=str(entry.get("milestone") or ""),
            kind=str(entry.get("kind") or ""),
            status=str(entry.get("status") or ""),
            turn=turn,
            reason=_why(entry, turn),
            unblocks=entry["unblocks"] if type(entry.get("unblocks")) is int else 0,
        )
        for entry in entries
    ]


class ChitCli:
    """The installed `chit`, run against one tree and nothing else."""

    def __init__(self, executable: str = "chit", environ: Mapping[str, str] | None = None) -> None:
        self.executable = executable
        # Which tree is said by --root alone; how that tree is served is chit's own business.
        self.environ = {
            key: value for key, value in (os.environ if environ is None else environ).items() if key != "CHIT_ROOT"
        }

    def run(self, root: Path, *args: str) -> str:
        what = f"chit {args[0]}" if args else "chit"
        try:
            done = subprocess.run(
                [self.executable, "--root", str(root), *args],
                capture_output=True,
                text=True,
                env=self.environ,
                timeout=TIMEOUT,
                check=False,
            )
        except (OSError, subprocess.TimeoutExpired) as exc:
            raise ChitError(f"{what} could not run: {exc}") from exc
        if done.returncode:
            raise ChitError(f"{what} exited {done.returncode}: {done.stderr.strip()[-300:]}")
        return done.stdout

    def head(self, root: Path) -> str:
        """The commit the shared tree stands at, as the reading's provenance; empty if it says none."""
        try:
            done = subprocess.run(
                ["git", "-C", str(root), "rev-parse", "HEAD"], capture_output=True, text=True, timeout=30, check=False
            )
        except (OSError, subprocess.TimeoutExpired):
            return ""
        return done.stdout.strip() if done.returncode == 0 else ""


@dataclass(frozen=True)
class ChitFrontier:
    kind = CHIT

    chit: ChitCli
    settings: Callable[[], WatchConfig]

    def poll(self, cursor: str | None, now: datetime) -> list[EventRecord[Ticket | SnapshotComplete]]:
        config = self.settings()
        tree = config.chit_root
        sha = self.chit.head(tree)
        scoped = [("-m", milestone) for milestone in config.policy.milestones] or [()]
        tickets: dict[str, Ticket] = {}
        for turn, flags in TURNS:
            for milestone in scoped:
                for item in parse_frontier(self.chit.run(tree, "ready", "--json", *flags, *milestone), turn):
                    tickets.setdefault(item.id, item)
        return snapshot_records(self.kind, now, tickets.values(), key=lambda item: item.id, revision=sha)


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
