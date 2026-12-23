"""The scoreboard: how changes are landing, read from what the review watches already record.

The unit for review metrics is a pull request, not a storm. Live figures (owner questions,
open pull request turns, sessions running) sit apart from windowed ones (landed, open to landed,
time to first review, rounds, first-pass rate, sessions started, spend), each compared with the
window before it. Opening times come from the forge when the watch recorded them at merge, else
from when the watch first saw the pull request; one already open when the watch started has no
true opening time and is left out of the timings.
"""

from __future__ import annotations

import re
import sqlite3
import statistics
from collections import Counter, defaultdict
from collections.abc import Sequence
from contextlib import closing
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

WINDOWS = {"24h": timedelta(hours=24), "7d": timedelta(days=7), "30d": timedelta(days=30)}
DEFAULT_WINDOW = "7d"
#: Stable API keys for Dispatch turns. The legacy "you" key does not mean an owner question.
TURNS = {"director": "you", "author": "author", "reviewer": "review", "settling": "settling"}
_TURN_LABELS = {"you": "Director turn", "author": "Author turn", "review": "Reviewer turn", "settling": "Settling"}
_TURN_ORDER = {"you": 0, "author": 1, "review": 2, "settling": 3}
#: A conventional-commit scope: `feat(firestorm): …` is the firestorm project's.
_SCOPE = re.compile(r"^\s*(?:\w+)(?:\(([^)]+)\))?!?:\s*")
#: How each turn's group of open pull requests is headed, in the order they are shown.
GROUPS = {"you": "Director turn", "author": "With their authors", "review": "In review", "settling": "Settling"}
#: A watch that has not swept for this long is worth a banner.
_STALE_SWEEP = timedelta(minutes=20)


def _time(value: Any) -> datetime | None:
    if not value:
        return None
    if isinstance(value, datetime):
        stamp = value
    else:
        try:
            stamp = datetime.fromisoformat(str(value).replace(" ", "T"))
        except ValueError:
            return None
    return stamp if stamp.tzinfo else stamp.replace(tzinfo=UTC)


def epoch(value: Any) -> int | None:
    """A stored time (ISO, or SQLite's UTC text) as whole seconds."""
    at = _time(value)
    return int(at.timestamp()) if at else None


def duration(seconds: float | None) -> str:
    """A span short enough for a tile: 42m, 4.2h, 3.1d."""
    if seconds is None:
        return "—"
    seconds = max(0.0, seconds)
    if seconds < 3600:
        return f"{max(1, round(seconds / 60))}m"
    if seconds < 48 * 3600:
        return f"{seconds / 3600:.1f}h"
    return f"{seconds / 86400:.1f}d"


def waited(stamp: Any, now: datetime) -> str:
    """How long since a stored time (ISO, or SQLite's `YYYY-MM-DD HH:MM:SS` in UTC); "" without one."""
    at = _time(stamp)
    return duration((now - at).total_seconds()) if at else ""


def ago(stamp: datetime | None, now: datetime) -> str:
    return "—" if stamp is None else f"{duration((now - stamp).total_seconds())} ago"


def money(value: float | None) -> str:
    if value is None:
        return "—"
    return f"${value:,.0f}" if value >= 100 else f"${value:,.2f}"


def scope(title: str | None) -> str | None:
    """The project a change names in its conventional-commit scope, if it names one."""
    match = _SCOPE.match(title or "")
    return match.group(1).split(",")[0].strip().lower() if match and match.group(1) else None


def headline(title: str | None) -> str:
    """A title without its conventional-commit prefix, which the row shows as the project instead."""
    title = title or ""
    match = _SCOPE.match(title)
    rest = title[match.end() :] if match else title
    return (rest[:1].upper() + rest[1:]) if rest else title


def _p(values: list[float], fraction: float) -> float | None:
    if not values:
        return None
    ordered = sorted(values)
    rank = fraction * (len(ordered) - 1)
    low, high = int(rank), min(int(rank) + 1, len(ordered) - 1)
    return ordered[low] + (ordered[high] - ordered[low]) * (rank - low)


@dataclass
class Tile:
    """One figure on the board."""

    label: str
    value: str
    delta: str = ""
    trend: str = ""  # better / worse / flat, or "" for no comparison
    tone: str = ""  # "you" for a count waiting on the reader
    spark: list[float] = field(default_factory=list)
    note: str = ""  # a second figure or a breakdown, under the label


def _compare(
    now: float | None, before: float | None, *, lower_is_better: bool, fmt: Any, unit: str = ""
) -> tuple[str, str]:
    """The delta line and its trend for a figure against the window before."""
    if now is None or before is None:
        return "", ""
    change = now - before
    if abs(change) < 1e-9:
        return "same as the window before", "flat"
    arrow = "▲" if change > 0 else "▼"
    better = (change < 0) if lower_is_better else (change > 0)
    return f"{arrow} {fmt(abs(change))}{unit} on the window before", "better" if better else "worse"


@dataclass
class Landed:
    pr: int
    title: str | None
    landed_at: datetime
    opened_at: datetime | None
    merged_at_known: bool
    url: str
    repo: str
    rounds: int = 0
    changes: int = 0

    @property
    def lead_s(self) -> float | None:
        return (self.landed_at - self.opened_at).total_seconds() if self.opened_at else None


def _buckets(now: datetime, span: timedelta) -> tuple[timedelta, int]:
    """Spark buckets for a window: hours across a day, days otherwise."""
    width = timedelta(hours=1) if span <= timedelta(days=1) else timedelta(days=1)
    return width, round(span / width)


def _spark(stamps: list[tuple[datetime, float]], now: datetime, span: timedelta) -> list[float]:
    width, count = _buckets(now, span)
    bars = [0.0] * count
    start = now - span
    for stamp, weight in stamps:
        if start <= stamp <= now:
            bars[min(count - 1, int((stamp - start) / width))] += weight
    return bars


def build(
    *,
    now: datetime,
    window: str,
    watches: list[dict[str, Any]],
    sessions: list[Any],
    live_sessions: list[Any],
    spend: list[Any],
    pending_questions: Sequence[dict[str, Any]] = (),
) -> dict[str, Any]:
    """The board's view model from rows already read. Pure, so it is tested without databases.

    The canonical repository URL includes the forge. Group by that URL and PR number,
    not by watch, before computing PR metrics. Owner questions are counted independently.
    """
    span = WINDOWS[window]
    since, before = now - span, now - 2 * span
    landed: dict[str, Landed] = {}
    opened_by_url: dict[str, dict[str, Any]] = {}
    first_seen: dict[str, tuple[datetime, bool]] = {}
    reviews: dict[str, dict[int | str, tuple[str, datetime | None]]] = defaultdict(dict)
    review_waits: dict[bool, list[float]] = {True: [], False: []}
    banners: list[dict[str, str]] = []

    def remember_seen(url: str, stamp: Any, start: datetime | None) -> None:
        if at := _time(stamp):
            censored = bool(start and at <= start)
            old = first_seen.get(url)
            if old is None or at < old[0] or (at == old[0] and censored):
                first_seen[url] = (at, censored)

    for watch in watches:
        start = _time(watch.get("start"))
        repo_url = watch["repo_url"].rstrip("/")
        row = watch.get("row")
        if row is not None:
            if getattr(row, "last_error", None):
                banners.append({"tone": "bad", "text": f"{watch['repo']} review watch: {row.last_error}"[:240]})
            swept = _time(getattr(row, "last_sweep_at", None))
            if swept and now - swept > _STALE_SWEEP:
                banners.append({"tone": "", "text": f"{watch['repo']} review watch last swept {ago(swept, now)}"})
        for item in watch["landed"]:
            url = f"{repo_url}/pulls/{item.pr}"
            remember_seen(url, item.first_seen_at, start)
            merged = _time(item.merged_at)
            if not (at := merged or _time(item.observed_at)):
                continue
            opened = _time(item.opened_at)
            if found := landed.get(url):
                if (not merged, at) < (not found.merged_at_known, found.landed_at):
                    found.landed_at, found.merged_at_known = at, merged is not None
                found.title = found.title or item.title
                found.opened_at = found.opened_at or opened
            else:
                landed[url] = Landed(item.pr, item.title, at, opened, merged is not None, url, watch["repo"])
        for item in watch["reviews"]:
            url = f"{repo_url}/pulls/{item.pr}"
            remember_seen(url, item.first_seen_at, start)
            key = item.review_id or item.id
            at = _time(item.published_at)
            if key not in reviews[url] or (at and not reviews[url][key][1]):
                reviews[url][key] = (item.verdict, at)
        for item in watch["open"]:
            url = f"{repo_url}/pulls/{item.pr}"
            remember_seen(url, item.first_seen_at, start)
            turn = TURNS.get(item.turn, item.turn)
            since_at = _time(item.since)
            waited_s = (now - since_at).total_seconds() if since_at else 0.0
            old = opened_by_url.get(url)
            if old and (_TURN_ORDER.get(old["turn"], 9), -old["waited_s"]) <= (_TURN_ORDER.get(turn, 9), -waited_s):
                continue
            opened_by_url[url] = {
                "pr": item.pr,
                "title": item.title,
                "headline": headline(item.title),
                "turn": turn,
                "turn_label": _TURN_LABELS.get(turn, turn),
                "waited": duration(waited_s) if since_at else "",
                "waited_s": waited_s,
                "reason": item.reason,
                "url": url,
                "repo": watch["repo"],
            }

    def opening_time(url: str) -> datetime | None:
        seen, censored = first_seen.get(url, (None, True))
        return None if censored else seen

    for url, item in landed.items():
        item.opened_at = item.opened_at or opening_time(url)
        history = reviews.get(url, {})
        item.rounds = len(history)
        item.changes = sum(verdict == "request_changes" for verdict, _ in history.values())
    for url, history in reviews.items():
        opened = landed[url].opened_at if url in landed else opening_time(url)
        times = [at for _, at in history.values() if at is not None]
        # An older publication with no timestamp may have been first. Don't substitute a later round.
        if opened and len(times) == len(history) and (reviewed := min(times)) >= before:
            review_waits[reviewed >= since].append(max(0.0, (reviewed - opened).total_seconds()))

    open_rows = []
    for url, row in opened_by_url.items():
        if url in landed:
            continue  # Another watch has already seen this PR merge.
        history = reviews.get(url, {})
        facts = [name] if (name := scope(row["title"])) else []
        facts.append(f"round {len(history)}" if history else "no recorded reviews")
        timed = [(at, str(key), verdict) for key, (verdict, at) in history.items() if at is not None]
        if timed:
            facts.append("approved" if max(timed)[2] == "approve" else "changes requested")
        elif len(history) == 1:
            verdict, _ = next(iter(history.values()))
            facts.append("approved" if verdict == "approve" else "changes requested")
        if row["reason"]:
            facts.append(row["reason"])
        open_rows.append(
            {**row, "rounds": len(history), "facts": facts, "opened": ago(first_seen.get(url, (None, True))[0], now)}
        )
    open_rows.sort(key=lambda row: (_TURN_ORDER.get(row["turn"], 9), -row["waited_s"], row["pr"], row["url"]))

    last_landed = max((item.landed_at for item in landed.values()), default=None)
    current = [item for item in landed.values() if item.landed_at >= since]
    prior = [item for item in landed.values() if before <= item.landed_at < since]

    def leads(items: list[Landed]) -> list[float]:
        return [item.lead_s for item in items if item.lead_s is not None]

    def mean(values: list[float]) -> float | None:
        return statistics.fmean(values) if values else None

    def first_pass(items: list[Landed]) -> float | None:
        reviewed = [item for item in items if item.rounds]
        return 100 * sum(item.changes == 0 for item in reviewed) / len(reviewed) if reviewed else None

    def hour(row: Any) -> datetime | None:
        """An hourly row stands at the middle of its hour."""
        return _time(f"{row.hour}:30:00")

    def per_window(rows: list[Any], value: str) -> dict[bool, float]:
        totals = {True: 0.0, False: 0.0}
        for row in rows:
            if (at := hour(row)) and at >= before:
                totals[at >= since] += float(getattr(row, value) or 0)
        return totals

    started = per_window(sessions, "started")
    spent = per_window(spend, "cost_usd")
    session_classes: Counter[str] = Counter()
    for row in sessions:
        if (at := hour(row)) and at >= since:
            session_classes[row.session_class] += row.started
    running = sum(row.running for row in live_sessions)

    questions = [
        {
            "consultation_id": row["consultation_id"],
            "title": row["title"],
            "job_title": row["job_title"],
            "url": row["url"],
            "asked_at": row["asked_at"],
            "waited": waited(row["asked_at"], now),
        }
        for row in pending_questions
    ]
    oldest_question = min((at for row in questions if (at := _time(row["asked_at"])) is not None), default=None)
    by_turn = Counter(row["turn"] for row in open_rows)
    live = [
        Tile("Waiting on you", str(len(questions)), tone="you" if questions else "", note="Unanswered questions"),
        Tile("Longest wait on you", waited(oldest_question, now) or "—"),
        Tile("Open pull requests", str(len(open_rows))),
        Tile("With their authors", str(by_turn["author"])),
        Tile("In review", str(by_turn["review"])),
        Tile("Sessions running", str(running)),
    ]

    # The window before is only worth comparing with if the watches were already recording then.
    starts = [at for watch in watches if (at := _time(watch.get("start")))]
    comparable = bool(starts) and min(starts) <= before

    def tile(label: str, now_v: float | None, before_v: float | None, fmt: Any, *, lower: bool, **kw: Any) -> Tile:
        delta, trend = _compare(now_v, before_v if comparable else None, lower_is_better=lower, fmt=fmt)
        return Tile(label, fmt(now_v) if now_v is not None else "—", delta, trend, **kw)

    count = lambda v: f"{v:.0f}"  # noqa: E731
    rate = lambda v: f"{v:.0f}%"  # noqa: E731
    rounds = lambda v: f"{v:.1f}"  # noqa: E731
    per_landed = (spent[True] / len(current)) if current else None
    per_landed_before = (spent[False] / len(prior)) if prior else None
    lead_now, lead_before = leads(current), leads(prior)
    p90 = _p(lead_now, 0.9)
    windowed = [
        tile(
            "Landed",
            len(current),
            len(prior),
            count,
            lower=False,
            spark=_spark([(item.landed_at, 1) for item in current], now, span),
        ),
        tile(
            "Open → landed, p50",
            _p(lead_now, 0.5),
            _p(lead_before, 0.5),
            duration,
            lower=True,
            note=f"p90 {duration(p90)}" if p90 is not None else "",
        ),
        tile("To first review, p50", _p(review_waits[True], 0.5), _p(review_waits[False], 0.5), duration, lower=True),
        tile(
            "Review rounds per landed",
            mean([item.rounds for item in current]),
            mean([item.rounds for item in prior]),
            rounds,
            lower=True,
        ),
        tile("Landed on the first review", first_pass(current), first_pass(prior), rate, lower=False),
        tile(
            "Sessions started",
            started[True],
            started[False],
            count,
            lower=False,
            spark=_spark([(at, row.started) for row in sessions if (at := hour(row))], now, span),
            note=" · ".join(f"{n} {session_class}" for session_class, n in session_classes.most_common(2)),
        ),
        tile(
            "Spend",
            spent[True],
            spent[False],
            money,
            lower=True,
            spark=_spark([(at, row.cost_usd) for row in spend if (at := hour(row))], now, span),
        ),
        tile("Spend per landed", per_landed, per_landed_before, money, lower=True),
    ]
    for item in windowed:
        if item.trend and item.label.startswith("Sessions"):
            item.trend = "flat"  # more sessions is neither good nor bad on its own

    projects: dict[str, dict[str, Any]] = defaultdict(lambda: {"landed": [], "open": 0})
    for item in current:
        if name := scope(item.title):
            projects[name]["landed"].append(item)
    for row in open_rows:
        if name := scope(row["title"]):
            projects[name]["open"] += 1
    board = []
    for name, found in projects.items():
        items = found["landed"]
        lead = _p(leads(items), 0.5)
        facts = [f"{found['open']} open"]
        if lead is not None:
            facts.append(f"p50 {duration(lead)}")
        if items:
            facts.append(f"{statistics.fmean(item.rounds for item in items):.1f} rounds")
        board.append({"name": name, "landed": len(items), "open": found["open"], "facts": facts})
    board.sort(key=lambda row: (-row["landed"], -row["open"], row["name"]))
    untitled = sum(1 for item in current if not item.title)

    return {
        "window": window,
        "windows": list(WINDOWS),
        "banners": banners,
        "live": live,
        "pending_questions": questions,
        "windowed": windowed,
        "last_landed": ago(last_landed, now) if last_landed else None,
        "open": open_rows,
        "open_groups": [
            {"turn": turn, "label": GROUPS.get(turn, turn), "rows": rows}
            for turn in [*GROUPS, *sorted({row["turn"] for row in open_rows} - set(GROUPS))]
            if (rows := [row for row in open_rows if row["turn"] == turn])
        ],
        "landed": [
            {
                "pr": item.pr,
                "title": item.title,
                "headline": headline(item.title) if item.title else "",
                "url": item.url,
                "repo": item.repo,
                "when": ago(item.landed_at, now),
                "open_for": duration(item.lead_s) if item.lead_s is not None else "",
                "rounds": item.rounds,
                "facts": [
                    *([name] if (name := scope(item.title)) else []),
                    *([f"open {duration(item.lead_s)}"] if item.lead_s is not None else []),
                    f"{item.rounds} round{'s' if item.rounds != 1 else ''}",
                ],
            }
            for item in sorted(current, key=lambda item: item.landed_at, reverse=True)
        ],
        "projects": board,
        "untitled": untitled,
        "watches": [watch["repo"] for watch in watches],
    }


def review_watches(store: Any, path: Path | None) -> list[tuple[str, str, str]]:
    """Every review watch on the instance, as (watch id, repository, repository URL)."""
    from firestorm.watch import commands  # noqa: PLC0415
    from firestorm.watch.config import REVIEW  # noqa: PLC0415

    found = []
    for job in store.jobs():
        try:
            config = commands.job_settings(store, job["id"], instance_root=path.parent if path else None)
        except (ValueError, KeyError):
            continue
        if config.kind == REVIEW:
            found.append((job["id"], config.repo, config.repo_key))
    return found


def read_scoreboard(
    path: Path | None,
    store: Any,
    *,
    window: str = DEFAULT_WINDOW,
    now: datetime | None = None,
    reviews: list[tuple[str, str, str]] | None = None,
) -> dict[str, Any]:
    """Read review-watch PRs alongside the instance's owner questions, sessions, and usage."""
    from firestorm.connections import read_only  # noqa: PLC0415
    from firestorm.watch.cases import WatchStore  # noqa: PLC0415

    window = window if window in WINDOWS else DEFAULT_WINDOW
    now = now or datetime.now(UTC)
    since = (now - 2 * WINDOWS[window]).isoformat(timespec="seconds")
    reviews = review_watches(store, path) if reviews is None else reviews
    watches: list[dict[str, Any]] = []
    if path is not None and path.is_file() and reviews:
        with closing(read_only(path, database="dispatch")) as db:
            q = WatchStore(db, migrate=False).q
            for watch_id, repo, repo_url in reviews:
                try:
                    start = q.scoreboard_watch_start(watch_id=watch_id)
                    watches.append(
                        {
                            "id": watch_id,
                            "repo": repo,
                            "repo_url": repo_url,
                            "start": start.first_seen_at if start else None,
                            "row": q.watch_row(watch_id=watch_id),
                            "landed": q.scoreboard_landed(watch_id=watch_id).fetchall(),
                            "open": q.scoreboard_open(watch_id=watch_id).fetchall(),
                            "reviews": q.scoreboard_reviews(watch_id=watch_id).fetchall(),
                        }
                    )
                except sqlite3.OperationalError:
                    continue  # A dispatch database the review-merge migration has not reached yet.
    board = build(
        now=now,
        window=window,
        watches=watches,
        sessions=store.q.scoreboard_sessions(since=since).fetchall(),
        live_sessions=store.q.scoreboard_live_sessions().fetchall(),
        spend=store.uq.scoreboard_spend(since=since).fetchall(),
        pending_questions=store.console_pending_questions(),
    )
    traffic = store.uq.scoreboard_model_traffic(since=(now - WINDOWS[window]).isoformat(), until=now.isoformat())
    board["model_traffic"] = [
        {
            "provider": row.provider,
            "model": row.model,
            "tokens_up": row.tokens_up,
            "tokens_down": row.tokens_down,
            "cache_read_tokens": row.cache_read_tokens,
            "cache_write_tokens": row.cache_write_tokens,
            "reasoning_tokens": row.reasoning_tokens,
            # Share of all input tokens, weighted by traffic, not the mean of per-call rates.
            "cache_hit_rate": row.cache_read_tokens / row.tokens_up if row.tokens_up > 0 else None,
        }
        for row in traffic
    ]
    return board
