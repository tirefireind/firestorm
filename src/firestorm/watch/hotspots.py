"""Retroactive state-chart hotspot, dwell, bounce, and classical-leverage summaries."""

from __future__ import annotations

import math
from collections import defaultdict
from collections.abc import Sequence
from dataclasses import asdict, dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from firestorm.watch.cases import WatchStore, _read_db


@dataclass(frozen=True)
class StateHotspot:
    chart: str
    state: str
    visits: int
    live_count: int
    total_dwell_s: float
    p50_s: float
    p90_s: float
    bounces: int
    classical_pct: float


def _percentile(values: list[float], fraction: float) -> float:
    if not values:
        return 0.0
    ordered = sorted(values)
    return round(ordered[max(0, min(len(ordered) - 1, math.ceil(fraction * len(ordered)) - 1))], 3)


def summarize_transitions(rows: Sequence[Any], *, now: datetime | None = None) -> list[StateHotspot]:
    now = now or datetime.now(timezone.utc)
    dwells: dict[tuple[str, str], list[float]] = defaultdict(list)
    visits, live, classical, bounces = defaultdict(int), defaultdict(int), defaultdict(int), defaultdict(int)
    history: dict[tuple[str, str], list[str]] = defaultdict(list)
    for row in rows:
        get = row.__getitem__ if isinstance(row, dict) else lambda k: getattr(row, k)
        chart, entity, state = get("chart"), get("entity_key"), get("to_state")
        key = (chart, state)
        visits[key] += 1
        classical[key] += int(get("tier") == "classical")
        if get("ended_at") is None:
            live[key] += 1
            dwell = max(0.0, (now - datetime.fromisoformat(get("started_at"))).total_seconds())
        else:
            dwell = max(0.0, float(get("duration_s") or 0.0))
        dwells[key].append(dwell)
        seq = history[(chart, entity)]
        seq.append(state)
        bounces[key] += int(len(seq) >= 3 and seq[-1] == seq[-3] and seq[-1] != seq[-2])
    return sorted(
        (
            StateHotspot(
                chart=chart,
                state=state,
                visits=count,
                live_count=live[(chart, state)],
                total_dwell_s=round(sum(dwells[(chart, state)]), 3),
                p50_s=_percentile(dwells[(chart, state)], 0.5),
                p90_s=_percentile(dwells[(chart, state)], 0.9),
                bounces=bounces[(chart, state)],
                classical_pct=round(100.0 * classical[(chart, state)] / count, 1) if count else 0.0,
            )
            for (chart, state), count in visits.items()
        ),
        key=lambda item: (-item.total_dwell_s, item.chart, item.state),
    )


def watch_hotspots(
    store: WatchStore, watch_id: str, *, since: datetime | None = None, now: datetime | None = None
) -> list[StateHotspot]:
    stamp = since.astimezone(timezone.utc).isoformat() if since is not None else None
    return summarize_transitions(store.q.state_transitions(watch_id=watch_id, since=stamp).fetchall(), now=now)


def read_hotspots(
    path: Path, watch_id: str, *, since: datetime | None = None, now: datetime | None = None
) -> list[dict[str, Any]] | None:
    return _read_db(path, lambda s: [asdict(h) for h in watch_hotspots(s, watch_id, since=since, now=now)])
