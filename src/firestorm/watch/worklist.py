"""Read-only adapters for external worklists (Tattle ledgers and Chit ticket trees)."""

from __future__ import annotations

from collections.abc import Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Protocol

from firestorm.burndown_list import label as list_label
from firestorm.burndown_list import target as list_target
from firestorm.plugins.chit import TURNS, ChitCli, Ticket, parse_frontier
from firestorm.trackers.tattle import packaged_tracker


@dataclass(frozen=True)
class WorklistItem:
    id: str
    status: str
    units: tuple[str, ...] = ()
    closed_units: tuple[str, ...] = ()
    unmet: tuple[str, ...] = ()
    holder: str = ""
    awaits: str = ""
    blocker: str = ""
    score: float = 0.0
    stale: bool = False
    done: str = ""
    note: str = ""
    base: str = ""
    lane: str = ""
    sha: str = ""
    updated: str = ""
    raw: Mapping[str, Any] = field(default_factory=dict)


class WorklistAdapter(Protocol):
    def items(self) -> list[WorklistItem]: ...
    def item(self, item_id: str) -> WorklistItem | None: ...
    def revision(self) -> str: ...


def tattle_item(raw: Mapping[str, Any]) -> WorklistItem:
    blk = raw.get("block") or {}
    return WorklistItem(
        id=str(raw["id"]),
        status=str(raw.get("status") or ""),
        units=tuple(map(str, raw.get("rows") or ())),
        closed_units=tuple(map(str, raw.get("closes") or ())),
        unmet=tuple(map(str, raw.get("unmet") or ())),
        holder=str(raw.get("holder") or ""),
        awaits=str(blk.get("awaits") or ""),
        blocker=str(blk.get("blocker") or ""),
        score=float(raw.get("score") or 0.0),
        stale=bool(raw.get("stale", False)),
        done=str(raw.get("done") or ""),
        note=str(raw.get("note") or ""),
        base=str(raw.get("base") or ""),
        lane=str(raw.get("lane") or ""),
        sha=str(raw.get("sha") or ""),
        updated=str(blk.get("ts") or raw.get("updated") or ""),
        raw=raw,
    )


def _stamp(path: Path) -> tuple[int, int] | None:
    try:
        st = path.stat()
        return (st.st_mtime_ns, st.st_size)
    except FileNotFoundError:
        return None


class TattleWorklist:
    """Read-only Tattle adapter invalidating on both plan.jsonl and plan.rows.json."""

    def __init__(self, plan_path: Path, *, tracker_factory: Callable[[Path], Any] = packaged_tracker) -> None:
        self.plan_path, self.rows_path = plan_path, plan_path.with_name("plan.rows.json")
        self._tracker_factory, self._stamp, self._raw, self._cursor = tracker_factory, None, [], ""

    def raw_items(self) -> list[dict[str, Any]]:
        stamp = (_stamp(self.plan_path), _stamp(self.rows_path))
        if stamp[0] is None:
            self._stamp, self._raw, self._cursor = stamp, [], ""
        elif self._stamp != stamp:
            doc = self._tracker_factory(self.plan_path).state()
            self._stamp, self._raw, self._cursor = stamp, list(doc.get("items") or ()), str(doc.get("cursor") or "")
        return self._raw

    def items(self) -> list[WorklistItem]:
        return [tattle_item(row) for row in self.raw_items()]

    def item(self, item_id: str) -> WorklistItem | None:
        return next((entry for entry in self.items() if entry.id == item_id), None)

    def revision(self) -> str:
        self.raw_items()
        return self._cursor


class ChitWorklist:
    """Read-only Chit adapter over an external ticket tree via `chit ready --json`."""

    def __init__(self, chit_cli: ChitCli, root: Path, milestones: Sequence[str] = ()) -> None:
        self.chit_cli, self.root, self.milestones = chit_cli, root, tuple(milestones)

    def items(self) -> list[WorklistItem]:
        seen: dict[str, Ticket] = {}
        for turn, flags in TURNS:
            for milestone in [("-m", m) for m in self.milestones] or [()]:
                for t in parse_frontier(self.chit_cli.run(self.root, "ready", "--json", *flags, *milestone), turn):
                    seen.setdefault(t.id, t)
        return [
            WorklistItem(
                id=t.id,
                status="ready" if t.turn == "ready" else "blocked",
                awaits="owner" if t.turn == "held" else ("charter" if t.turn == "blocked" else ""),
                blocker="" if t.turn == "ready" else t.reason,
                score=float(t.unblocks),
                done=t.title,
                lane=t.milestone,
                raw={"id": t.id, "title": t.title, "milestone": t.milestone, "kind": t.kind, "turn": t.turn},
            )
            for t in seen.values()
        ]

    def item(self, item_id: str) -> WorklistItem | None:
        return next((entry for entry in self.items() if entry.id == item_id), None)

    def revision(self) -> str:
        return self.chit_cli.head(self.root)


def row_matches(label: str, pattern: str) -> bool:
    return bool(pattern) and (label == pattern or pattern == label.partition(":")[0] or label.startswith(pattern + "/"))


def row_covered(ledger: str, raw_row: str, patterns: Iterable[str]) -> bool:
    tgt = list_target(raw_row)
    lbl = list_label(ledger, tgt)
    return any(
        raw_row == p or tgt == p or lbl == p or p == ledger or lbl.startswith(p + "/") or tgt.startswith(p + "/")
        for p in patterns
        if p
    )


def uncovered_rows(open_rows: Iterable[str], covered: Iterable[str], exempted: Iterable[str] = ()) -> set[str]:
    blocked = tuple(p for p in (*covered, *exempted) if p)
    return {row for row in open_rows if not any(row_matches(row, pat) for pat in blocked)}
