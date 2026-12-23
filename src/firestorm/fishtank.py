"""What the public fish tank draws: agents, the work they hold, and where it waits.

`/public/` is served without a session, so this module is a boundary, not a
convenience. Every value it emits is a number, a time, a storm id, a role label from policy, or a
word from one of the fixed sets below. Titles, task text, repository names, session ids, commands,
tool names, reasons and errors are read here at most to be classified, and never leave. A word this
module does not know becomes a neutral one; it is not passed through.

Reading is in two halves. `Floor.read` opens both databases read-only in a worker thread. `doing`
then says what each running session is up to, from the console's own store, because the newest model
frames live only in its memory.
"""

from __future__ import annotations

import re
import sqlite3
import time
from collections.abc import Callable, Iterable, Mapping
from contextlib import closing
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any, TypeVar

from firestorm import scoreboard
from firestorm.activity import is_test_command
from firestorm.bundles.binding import resolve
from firestorm.bundles.topology import AppliedTarget, analyze_bundle
from firestorm.connections import read_only
from firestorm.plugins.agent import CROSS_STORM_LABEL, session_display
from firestorm.plugins.forgejo import ForgejoPulls
from firestorm.scoreboard import epoch
from firestorm.store import watched
from firestorm.trackers.tattle import TattleError, packaged_tracker
from firestorm.watch.cases import WatchStore, read_queue
from firestorm.watch.telemetry import read_telemetry

#: How far back the page can replay.
HISTORY = timedelta(hours=4)
#: Storms, and sessions above them, that fit on the floor.
MAX_STORMS = 16
MAX_OVERSEERS = 6
_CASES = 400

PHASES = frozenset(
    {"starting", "active", "waiting", "thinking", "responding", "tool", "idle", "failed", "compacting", "retrying"}
)
TURNS = frozenset({"author", "settling", "reviewer", "director"})
TASK_TURNS = frozenset({"author", "settling", "review", "director", "burnin"})
OUTCOMES = frozenset({"opened", "updated"})
VERDICTS = frozenset({"approve", "request_changes"})
_ENDED = frozenset({"done", "stopped", "archived"})

_READS = frozenset({"read", "firestorm_log", "firestorm_look", "firestorm_directions", "ledger_read", "ledger_rows"})
_SEARCHES = frozenset({"grep", "find", "ls"})
_BUILD = re.compile(r"\b(?:bazel(?:isk)?\b[^\n;&|]*\b(?:build|run)\b|cargo\s+(?:build|check|clippy)\b|make\b)")
_EDIT = re.compile(r"\bsed\s+-i|\bgit\s+apply\b|\bcat\s*>|\bpython3?\s+-\s*<<")
_SEARCH = re.compile(r"^\s*(?:rg|grep|find|ls|awk)\b")
_READ = re.compile(r"^\s*(?:cat|head|tail|sed\s+-n|stat|git\s+(?:show|diff|log))\b")
_CODE_TOOL = re.compile(r"\btools\.(\w+)\(")

#: Chart steps that may be named on the wire. Any other step is "work" if it starts agents, else a number.
_STEPS = frozenset(
    {
        "scope",
        "open",
        "burnin",
        "rebase",
        "review",
        "ci_triage",
        "follow_up",
        "wait_hold",
        "wait_quiet",
        "posted",
        "campaign",
        "readiness",
    }
)
_NOT_WORK = frozenset({"burnin", "rebase", "review", "ci_triage", "follow_up"})
#: What stands at a step: a robot's station, a machine, or nothing but a place to wait.
_STATIONS = {
    "tasks": {"work": "robot", "follow_up": "robot", "rebase": "robot", "ci_triage": "press"},
    "review": {"review": "robot"},
    "landing": {"readiness": "press"},
}
_NEEDS = {
    "tasks": {"work", "follow_up", "review"},
    "review": {"review", "follow_up", "posted"},
    "landing": {"readiness"},
}
#: The charts as declared today, for a storm whose applied bundle cannot be read or has other steps.
_DEFAULTS = {
    "tasks": (
        "scope",
        [
            ("open", "burnin"),
            ("open", "work"),
            ("open", "rebase"),
            ("open", "review"),
            ("review", "ci_triage"),
            ("review", "follow_up"),
            ("review", "rebase"),
            ("scope", "open"),
        ],
    ),
    "review": (
        "scope",
        [
            ("scope", "wait_hold"),
            ("wait_hold", "wait_quiet"),
            ("wait_quiet", "follow_up"),
            ("wait_quiet", "posted"),
            ("wait_quiet", "review"),
        ],
    ),
    "landing": ("campaign", [("campaign", "readiness")]),
}

_Value = TypeVar("_Value")


def work_kind(tool: str | None, command: str | None = None) -> str:
    """What sort of work a tool call is: read, search, edit, test, build, send or shell. Never what it was asked."""
    if tool == "codemode":
        found = _CODE_TOOL.search(command or "")
        tool = found.group(1) if found else "bash"
    if tool in _READS:
        return "read"
    if tool in _SEARCHES:
        return "search"
    if tool in ("edit", "write"):
        return "edit"
    if tool and tool.startswith(("firestorm_submit", "ledger_")):
        return "send"
    if tool == "bash" and command:
        if is_test_command(command):
            return "test"
        for kind, pattern in (("build", _BUILD), ("edit", _EDIT), ("search", _SEARCH), ("read", _READ)):
            if pattern.search(command):
                return kind
    return "shell"


def doing(store: Any, session_id: str) -> dict[str, Any]:
    """A running session's phase and, while it runs a tool, what sort and since when."""
    phase = store.session_activity(session_id, "running", include_since=False)["phase"]
    if phase == "tool" and (row := store.q.latest_tool_start(session_id=session_id)):
        return {"phase": "tool", "tool": work_kind(row.tool, row.command), "since": epoch(row.at)}
    return {"phase": phase if phase in PHASES else "active"}


def _chart(form: str, entry: str, edges: Iterable[tuple[str, str]]) -> dict[str, Any] | None:
    """A declared graph as the floor lays it out, its steps renamed to what may be shown; None if it cannot be."""
    out: dict[str, list[str]] = {}
    for source, dest in edges:
        out.setdefault(source, []).append(dest)
    seen = [entry]
    for name in seen:
        seen.extend(dest for dest in out.get(name, ()) if dest not in seen)
    names: dict[str, str] = {}
    for name in seen:
        # The step that starts new work carries its role's name, which is policy's to choose.
        first_work = form == "tasks" and not out.get(name) and name not in _NOT_WORK and "work" not in names.values()
        names[name] = "work" if first_work else name if name in _STEPS else f"step-{len(names) + 1}"
    if len(seen) > 16 or not _NEEDS[form] <= set(names.values()):
        return None
    stations = _STATIONS[form]
    return {
        "entry": names[entry],
        "nodes": [{"id": name, "kind": stations.get(name, "stop")} for name in names.values()],
        "edges": [[names[a], names[b]] for a in seen for b in out.get(a, ())],
    }


def default_chart(form: str) -> dict[str, Any]:
    chart = _chart(form, *_DEFAULTS[form])
    assert chart is not None
    return chart


def _turn_form(target: AppliedTarget) -> str | None:
    """Which chart a target's `turn` is: of the tasks it works on, or of the pull requests it reviews."""
    adapter = target.declaration.get("adapter")
    if adapter == "mend":
        return "tasks"
    pulls = any(trigger["source"].get("kind") == ForgejoPulls.kind for trigger in target.triggers)
    return "review" if adapter == "review" or (adapter is None and pulls) else None


def declared_charts(instance: Path | None, job_id: str, invocation: Mapping[str, Any]) -> dict[str, dict[str, Any]]:
    """The routing charts a storm's applied bundle declares: `turn` for tasks or reviews, and `landing`.

    A storm reaches the targets it links to as well as its own, so the target says what a chart is for.
    """
    found = resolve(instance, job_id, inspection=True, **invocation) if instance else None
    if found is None:
        return {}
    charts: dict[str, dict[str, Any]] = {}
    for target in analyze_bundle(found.bundle, manifest_id=found.manifest_id).reaches(job_id).values():
        for slot in target.slots:
            if slot.graph is None or slot.path not in (("decisions", "turn"), ("decisions", "landing")):
                continue
            effects = {handoff.target for handoff in slot.graph.analysis.handoffs}
            edges = [(a, b) for a, b in sorted(slot.graph.analysis.edges) if b not in effects]
            form = "landing" if slot.path[1] == "landing" else _turn_form(target)
            if form and form not in charts and (chart := _chart(form, slot.graph.entry, edges)):
                charts[form] = chart
    return charts


def queued(instance: Path | None, job_id: str) -> dict[str, int] | None:
    """How many items of a storm's plan nobody has started, by whether they could be, and its open burndown rows."""
    plan = instance / "ledgers" / job_id / "plan.jsonl" if instance else None
    if plan is None or not plan.is_file():
        return None
    try:
        state = packaged_tracker(plan).state()
        counts, rows = state["counts"], state.get("acceptance") or {}
        found = {key: int(counts.get(key, 0)) for key in ("ready", "waiting", "blocked")}
        if rows:
            found |= {"rows_open": int(rows["open"]), "rows_total": int(rows["baseline"])}
        return found
    except (OSError, ValueError, KeyError, TypeError, RuntimeError, TattleError):
        return None


def _figure(label: str, value: str, delta: str = "", trend: str = "") -> dict[str, str]:
    return {"label": label, "value": value, "delta": delta, "trend": trend}


def _landing_figures(watches: list[dict[str, Any]], now: datetime) -> dict[str, Any]:
    """A day's landings for some review watches, worked out exactly as the scoreboard does."""
    board = scoreboard.build(now=now, window="24h", watches=watches, sessions=[], live_sessions=[], spend=[])
    tiles = {tile.label: tile for tile in board["windowed"]}
    shown = (
        ("Landed", "landed in 24h"),
        ("Open → landed, p50", "open to landed"),
        ("Landed on the first review", "landed on the first review"),
    )
    return {
        "figures": [
            _figure(name, *(getattr(tiles[key], part) for part in ("value", "delta", "trend"))) for key, name in shown
        ],
        "hours": [int(count) for count in tiles["Landed"].spark],
    }


class Floor:
    """Reads the floor. One per console; `read` runs in a worker thread, one at a time."""

    def __init__(self) -> None:
        self._kept: dict[tuple[str, str], tuple[float, Any]] = {}
        #: Each repository's number, by its URL, for as long as the console is up: a page holds on to it.
        self._forges: dict[str, int] = {}

    def _keep(self, what: str, key: str, seconds: float, load: Callable[[], _Value]) -> _Value:
        """Slow-moving parts are worth re-reading only now and then."""
        held = self._kept.get((what, key))
        if held is None or time.monotonic() - held[0] > seconds:
            held = self._kept[what, key] = (time.monotonic(), load())
        return held[1]

    def read(
        self,
        store: Any,
        path: Path | None,
        *,
        invocation: Callable[[Any, str], Mapping[str, Any]],
        now: datetime | None = None,
    ) -> tuple[dict[str, Any], list[tuple[dict[str, Any], str]]]:
        """The floor, and the running sessions on it: each a row to complete with `doing`, and its session id."""
        now = now or datetime.now(UTC)
        since = now - HISTORY
        instance = path.parent if path else None
        live: list[tuple[dict[str, Any], str]] = []
        floor: dict[str, Any] = {
            "at": int(now.timestamp()),
            "since": int(since.timestamp()),
            "storms": [],
            "forges": [],
            "runs": [],
            "prs": [],
            "tasks": [],
            "overseers": self._overseers(store, live),
            "figures": [],
        }
        if path is None or not path.is_file():
            return floor, live
        jobs = [
            job
            for job in store.jobs()
            if watched(job["tracker"]) and job["state"] not in _ENDED and not store.conversation_for_job(job["id"])
        ]
        reviews = self._keep("reviews", "", 60, lambda: scoreboard.review_watches(store, path))
        reviews = [row for row in reviews if row[0] in {job["id"] for job in jobs}]
        limits = ((read_queue(path) or {}).get("resources")) or {}
        for _watch_id, _repo, url in sorted(reviews):
            self._forges.setdefault(url.rstrip("/"), len(self._forges))
        forges = self._forges
        reviewers = {row[0]: forges[row[2].rstrip("/")] for row in reviews}
        of_repo = {row[1]: forges[row[2].rstrip("/")] for row in reviews}

        with closing(read_only(path, database="dispatch")) as db:
            watch = WatchStore(db, migrate=False)
            boards = {
                watch_id: self._keep(
                    "board", watch_id, 30, lambda w=watch_id, r=repo, u=url: _board_rows(watch.q, w, r, u)
                )
                for watch_id, repo, url in reviews
            }
            for number in sorted(set(reviewers.values())):
                [first, *_] = own = sorted(watch_id for watch_id, forge in reviewers.items() if forge == number)
                figures = _landing_figures([boards[w] for w in own], now)
                floor["forges"].append({"id": number, "storm": first, **figures})
            if boards:
                floor["figures"] = _landing_figures(list(boards.values()), now)["figures"]
            shown = sorted(jobs, key=lambda job: (job["id"] not in reviewers, job["id"]))[:MAX_STORMS]
            for job in shown:
                job_id = job["id"]
                review = job_id in reviewers
                forge = reviewers[job_id] if review else of_repo.get(job["tracker"].partition(":")[2])
                charts = self._keep("charts", job_id, 300, lambda j=job_id: _charts(instance, j, invocation(store, j)))
                forms = ("review", "landing") if review else ("tasks",)
                storm = {
                    "id": job_id,
                    "kind": "review" if review else "author",
                    "paused": job["state"] == "paused",
                    "forge": forge,
                    "slots": min(12, int((limits.get(job_id) or {}).get("slots") or 0)),
                    "charts": {form: charts.get(form) or default_chart(form) for form in forms},
                    "queued": None
                    if review
                    else self._keep("queued", job_id, 15, lambda j=job_id: queued(instance, j)),
                    "figures": []
                    if review
                    else self._keep("figures", job_id, 60, lambda j=job_id: _storm_figures(path, store, j, now)),
                    "head": self._head(watch.q, store, job_id, live),
                }
                floor["storms"].append(storm)
                if review:
                    self._review_runs(watch.q, store, job_id, forge, since, floor, live)
                else:
                    self._task_runs(watch.q, store, job_id, forge, since, floor, live)
            self._pull_requests(watch.q, reviewers, {job["id"] for job in shown}, boards, since, floor)
        return floor, live

    @staticmethod
    def _overseers(store: Any, live: list[tuple[dict[str, Any], str]]) -> list[dict[str, Any]]:
        """The sessions that may act on every storm. They are numbered: a chat's name is private."""
        found = []
        for job_id in sorted(store.cross_job_authorities()):
            running = [row for row in store.console_sessions(job_id) if row["status"] == "running"]
            if running and len(found) < MAX_OVERSEERS:
                row = {"label": CROSS_STORM_LABEL}
                found.append(row)
                live.append((row, running[0]["id"]))
        return found

    @staticmethod
    def _head(q: Any, store: Any, job_id: str, live: list[tuple[dict[str, Any], str]]) -> dict[str, Any] | None:
        """The session that directs a storm, if it has one that is up."""
        for row in reversed(q.dispatch_heads(watch_id=job_id).fetchall()):
            session = store.q.session(id=row.activation_id) if row.state == "running" else None
            if session is not None and session.status == "running":
                head = {"label": session_display(session.session_class).label}
                live.append((head, row.activation_id))
                return head
        return None

    @staticmethod
    def _run(
        store: Any,
        floor: dict[str, Any],
        live: list[tuple[dict[str, Any], str]],
        case: Any,
        since: datetime,
        **fields: Any,
    ) -> None:
        start, end = epoch(case.started_at), epoch(case.finished_at)
        running = case.state == "running"
        if start is None or (not running and (end is None or end <= since.timestamp() or end <= start)):
            return
        session = store.q.session(id=case.activation_id)
        run = {
            "storm": case.watch_id,
            "label": session_display(session.session_class).label if session else "Agent",
            "start": start,
            "end": None if running else end,
            **fields,
        }
        floor["runs"].append(run)
        if running and session is not None and session.status == "running":
            live.append((run, case.activation_id))

    def _review_runs(
        self, q: Any, store: Any, job_id: str, forge: int, since: datetime, floor: dict[str, Any], live: list
    ) -> None:
        for case in q.recent_cases(watch_id=job_id, limit=_CASES).fetchall():
            verdict = case.verdict if case.verdict in VERDICTS else None
            self._run(store, floor, live, case, since, kind="review", pr=case.pr, forge=forge, outcome=verdict)

    def _task_runs(
        self, q: Any, store: Any, job_id: str, forge: int | None, since: datetime, floor: dict[str, Any], live: list
    ) -> None:
        pulls: dict[int, int] = {}
        for case in q.recent_mend_cases(watch_id=job_id, limit=_CASES).fetchall():
            if case.pr is not None:
                pulls.setdefault(case.span, case.pr)
            self._run(
                store,
                floor,
                live,
                case,
                since,
                kind="work" if case.kind == "repair" else "follow_up",
                task=case.span,
                pr=case.pr,
                forge=forge,
                outcome=case.state if case.state in OUTCOMES else None,
            )
        for row in q.mend_observations(watch_id=job_id).fetchall():
            if row.turn == "out_of_scope":
                continue
            floor["tasks"].append(
                {
                    "storm": job_id,
                    "task": row.span,
                    "pr": pulls.get(row.span),
                    "turn": row.turn if row.turn in TASK_TURNS else "work",
                    "since": epoch(row.since),
                }
            )

    @staticmethod
    def _pull_requests(
        q: Any,
        reviewers: dict[str, int],
        shown: set[str],
        boards: dict[str, Any],
        since: datetime,
        floor: dict[str, Any],
    ) -> None:
        """Every open pull request a review storm watches, those that landed within the history, and any other that
        was reviewed in it: one closed without landing is over, but its review is still there to be replayed."""
        pulls: dict[tuple[int, int], dict[str, Any]] = {}
        for watch_id, forge in reviewers.items():
            if watch_id not in shown:
                continue
            for row in q.scoreboard_open(watch_id=watch_id).fetchall():
                pulls.setdefault(
                    (forge, row.pr),
                    {
                        "forge": forge,
                        "pr": row.pr,
                        "opened": epoch(row.first_seen_at),
                        "landed": None,
                        "left": None,
                        "turn": row.turn if row.turn in TURNS else "author",
                        "since": epoch(row.since),
                    },
                )
            for row in boards[watch_id]["landed"]:
                at = epoch(row.merged_at or row.observed_at)
                if at is not None and at > since.timestamp():
                    pulls[forge, row.pr] = {
                        "forge": forge,
                        "pr": row.pr,
                        "opened": epoch(row.opened_at or row.first_seen_at),
                        "landed": at,
                        "left": None,
                        "turn": None,
                        "since": at,
                    }
        for run in floor["runs"]:
            key = (run["forge"], run["pr"])
            if run["kind"] != "review" or key in pulls:
                continue
            stay = q.pull_stay(watch_id=run["storm"], pr=run["pr"])
            pulls[key] = {
                "forge": run["forge"],
                "pr": run["pr"],
                "opened": epoch(stay.first_seen_at),
                "landed": None,
                "left": epoch(stay.left_at) or run["end"] or floor["at"],
                "turn": None,
                "since": None,
            }
        floor["prs"] = [pulls[key] for key in sorted(pulls)]


def _charts(instance: Path | None, job_id: str, invocation: Mapping[str, Any]) -> dict[str, dict[str, Any]]:
    try:
        return declared_charts(instance, job_id, invocation)
    except (OSError, ValueError, KeyError):
        return {}  # The default charts stand in; a broken bundle is the console's to report, not this page's.


def _board_rows(q: Any, watch_id: str, repo: str, url: str) -> dict[str, Any]:
    start = q.scoreboard_watch_start(watch_id=watch_id)
    return {
        "id": watch_id,
        "repo": repo,
        "repo_url": url,
        "start": start.first_seen_at if start else None,
        "landed": q.scoreboard_landed(watch_id=watch_id).fetchall(),
        "open": [],
        "reviews": q.scoreboard_reviews(watch_id=watch_id).fetchall(),
    }


def _storm_figures(path: Path, store: Any, job_id: str, now: datetime) -> list[dict[str, str]]:
    try:
        found = read_telemetry(path, store, job_id, now=now)
    except (ValueError, KeyError, sqlite3.OperationalError):
        found = None
    if not found:
        return []
    summary = found["summary"]
    per_pr = summary["reviews_per_pr"]
    return [
        _figure("merged in 24h", str(summary["merges_24h"])),
        _figure("task to merge", scoreboard.duration(summary["lead_time_p50_s"])),
        _figure("reviews a pull request", "—" if per_pr is None else f"{per_pr:.1f}"),
    ]
