"""The console's read-only projection of web and dispatch events onto one timeline."""

from __future__ import annotations

import json
from collections import Counter
from collections.abc import Collection, Mapping
from contextlib import ExitStack, closing
from dataclasses import asdict, dataclass
from datetime import UTC, datetime, timedelta
from itertools import pairwise
from pathlib import Path
from typing import Any
from urllib.parse import quote, urlsplit

from firestorm._watch_queries import Queries as DispatchQueries

from firestorm.connections import read_only
from firestorm.store import Store

KINDS = ("trigger", "decision", "dispatch", "verdict", "lifecycle", "reconcile", "notification", "error")
HEALTH_LIMIT = 1000
HEALTH_HOURS = 24


@dataclass(frozen=True)
class EventFilters:
    project: str | None = None
    job_id: str | None = None
    node: str | None = None
    kind: str | None = None
    include_noop: bool = False
    limit: int = 60

    @classmethod
    def parse(cls, query: Mapping[str, str]) -> EventFilters:
        filters = {key: query.get(key, "").strip() or None for key in ("project", "job_id", "node", "kind")}
        if any(value and len(value) > 300 for value in filters.values()):
            raise ValueError("Event filters must have at most 300 characters.")
        if filters["kind"] and filters["kind"] not in KINDS:
            raise ValueError(f"kind must be one of {', '.join(KINDS)}.")
        noop = query.get("include_noop", "0")
        if noop not in {"0", "1"}:
            raise ValueError("include_noop must be 0 or 1.")
        try:
            limit = int(query.get("limit", "60"))
        except ValueError as exc:
            raise ValueError("limit must be an integer between 1 and 200.") from exc
        if not 1 <= limit <= 200:
            raise ValueError("limit must be an integer between 1 and 200.")
        return cls(**filters, include_noop=noop == "1", limit=limit)


def _http_url(value: str | None) -> str | None:
    if value:
        try:
            url = urlsplit(value)
        except ValueError:
            return None
        if url.scheme in {"http", "https"} and url.netloc and not url.username:
            return value
    return None


def _iso(at: datetime) -> str:
    return at.isoformat(timespec="milliseconds").replace("+00:00", "Z")


def _rows(
    store: Store,
    dispatch: DispatchQueries | None,
    filters: EventFilters,
    jobs: dict[str, Any],
    scope: str | None,
    *,
    limit: int,
    since: str | None = None,
    job_ids: Collection[str] | None = None,
) -> list[dict[str, Any]]:
    opts = {"job_id": filters.job_id, "node": scope, "kind": filters.kind, "limit": limit, "since": since}
    if job_ids is not None:
        job_scope = json.dumps(list(job_ids))
    elif filters.project:
        job_scope = json.dumps([key for key, row in jobs.items() if row.project == filters.project])
    else:
        job_scope = None
    sources = [
        store.q.feed_pr_merges(project=filters.project, jobs=job_scope if job_ids is not None else None, **opts),
        store.q.feed_web_events(project=filters.project, jobs=job_scope if job_ids is not None else None, **opts),
        store.wq.feed_watch_web_events(jobs=job_scope, **opts),
    ]
    if dispatch:
        sources.append(dispatch.feed_dispatch_events(jobs=job_scope, include_noop=int(filters.include_noop), **opts))
    if not (filters.job_id or filters.node or since):
        sources.append(
            store.q.feed_reconcile_events(
                project=filters.project,
                kind=filters.kind,
                include_noop=int(filters.include_noop),
                limit=limit,
            )
        )
    events = [asdict(row) for source in sources for row in source.fetchall()]
    events.sort(key=lambda event: (event["at"] or "", event["id"]), reverse=True)
    for event in events[:limit]:
        event.setdefault("job_id", None)
        event.setdefault("session_id", None)
        event.setdefault("pr", None)
        event["noop"] = bool(event.get("noop"))
        event["nodes"] = [node for node in json.loads(event.get("nodes") or "[]") if node]
        event["detail"] = json.loads(event["detail"])
    return events[:limit]


def _assemble(
    store: Store, dispatch: DispatchQueries | None, jobs: dict[str, Any], events: list[dict[str, Any]]
) -> None:
    """Resolve persisted links in batches. Never infer a cause merely from timestamp proximity."""
    decision_ids = {event["detail"]["decision"] for event in events if event["detail"].get("decision")}
    decisions = (
        {row.id: row for row in dispatch.feed_causing_decisions(ids=json.dumps(sorted(decision_ids))).fetchall()}
        if dispatch and decision_ids
        else {}
    )
    trigger_ids = {trigger for event in events for trigger in event["detail"].get("triggers") or ()}
    trigger_ids.update(trigger for row in decisions.values() for trigger in json.loads(row.triggers or "[]"))
    triggers = (
        {row.id: row for row in store.wq.feed_trigger_causes(ids=json.dumps(sorted(trigger_ids))).fetchall()}
        if trigger_ids
        else {}
    )
    session_ids = {event["session_id"] for event in events if event["session_id"]}
    session_links = (
        {row.id for row in store.q.feed_session_links(ids=json.dumps(sorted(session_ids))).fetchall()}
        if session_ids
        else set()
    )
    for event in events:
        job = jobs.get(event["job_id"])
        if "project" not in event:
            event["project"] = job.project if job else None
        detail = event["detail"]
        repo_key = detail.get("repo_key")
        if repo_key and len(parts := repo_key.rsplit("/", 2)) == 3:
            forge, namespace, name = parts
            detail.setdefault("repo", f"{namespace}/{name}")
            detail.setdefault("forge", forge)
        if detail.get("outcome") == "stale" and detail.get("reason"):
            detail.setdefault("current_revision", None)
        if event["pr"] is not None and "head_sha" in detail and job:
            detail.setdefault("repo", job.project)
            detail.setdefault("forge", job.project_forge)
        decision = decisions.get(detail.get("decision"))
        cause_ids = detail.get("triggers") or []
        if decision and decision.watch_id == event["job_id"]:
            event["decision"] = {
                "id": f"decision:{decision.id}",
                "chart": decision.chart,
                "path": json.loads(decision.path),
                "exit": decision.exit_kind,
                "effect": decision.effect,
                "revision": decision.revision,
            }
            if detail.get("triggers") is None:  # Legacy dispatches used the first decision event.
                cause_ids = json.loads(decision.triggers or "[]")
        event["triggers"] = [
            {"id": f"trigger:{key}", "source": triggers[key].source, "reason": triggers[key].reason}
            for key in cause_ids
            if key in triggers and triggers[key].watch_id == event["job_id"]
        ]
        seq = detail.get("event_seq")
        session = event["session_id"]
        event["session_url"] = (
            f"/sessions/{quote(session, safe='')}" + (f"?event={seq}" if seq else "")
            if session in session_links
            else None
        )
        pr_url = _http_url(detail.get("pr_url"))
        if not pr_url and event["pr"]:
            detail_repo = detail.get("repo")
            # Legacy circuit events store a repair key (forge URL + slug), not a slug.
            if event["source"] == "review_repair_circuit_open" and detail_repo and "://" in detail_repo:
                detail_repo = None
            repo = detail.get("project") or detail_repo or (job.project if job else None)
            forge = _http_url(detail.get("forge") or (job.project_forge if job else None))
            if repo and forge:
                pr_url = f"{forge.rstrip('/')}/{quote(repo)}/pulls/{event['pr']}"
        event["pr_url"] = pr_url
        event["review_url"] = _http_url(detail.get("review_url"))


def _actor(session_class: str, task_ref: str) -> str:
    if session_class == "critic":
        return "review"
    if session_class in {"rebaser", "resolver"} or task_ref.startswith(("rebase:", "trusted-refresh:")):
        return "rebase"
    if session_class in {"mender", "finisher", "implementer"}:
        return "mend"
    if session_class in {"watchdog", "search"}:
        return "watchdog"
    return session_class


def _health(
    store: Store, dispatch: DispatchQueries | None, filters: EventFilters, jobs: dict[str, Any], graph: dict[str, Any]
) -> dict[str, Any]:
    recent = _rows(
        store,
        dispatch,
        EventFilters(project=filters.project, job_id=filters.job_id),
        jobs,
        None,
        since=_iso(datetime.now(UTC) - timedelta(hours=HEALTH_HOURS)),
        limit=HEALTH_LIMIT + 1,
    )
    events = recent[:HEALTH_LIMIT]
    job = jobs.get(filters.job_id or "")
    active = (
        store.q.feed_active_sessions(job_id=filters.job_id).fetchall()
        if job and (not filters.project or filters.project == job.project)
        else []
    )
    transitions = Counter(
        (f"policy:{chart}:{source}", f"policy:{chart}:{dest}")
        for event in events
        if (chart := event["detail"].get("chart")) and (path := event["detail"].get("path"))
        for source, dest in pairwise(path)
    )
    nodes = graph.get("nodes", {}) or {filters.node or filters.job_id: {"scope": filters.node}}
    stats = {}
    for name, node in nodes.items():
        scope = node["scope"]
        scoped = [event for event in events if scope is None or scope in event["nodes"]]
        stats[name] = {
            "events": len(scoped),
            "active": sum(
                scope is None or scope in (row.session_class, "actor:" + _actor(row.session_class, row.task_ref))
                for row in active
            ),
            "errors": sum(event["kind"] == "error" for event in scoped),
            "classical": sum(
                event["kind"] == "dispatch" and event["detail"].get("tier") == "classical" for event in scoped
            ),
            "llm": len(
                {
                    event["session_id"]
                    for event in scoped
                    if event["kind"] == "dispatch" and event["detail"].get("tier") == "llm" and event["session_id"]
                }
            ),
        }
    edges = []
    for edge in graph.get("edges", []):
        source, dest, kind = edge["from"], edge["to"], edge["kind"]
        if kind == "transition":
            count = transitions[nodes[source]["scope"], nodes[dest]["scope"]]
            unit = "observed traversals"
        else:
            # Ref/wiring edges are declarations, not runtime records. Count evidence at the
            # narrower endpoint and label it as such rather than claiming an edge traversal.
            scoped_end = source if kind == "trigger" else dest
            count = stats[scoped_end]["events"]
            unit = "scoped events"
        edges.append({**edge, "count": count, "unit": unit})
    return {
        "nodes": stats,
        "edges": edges,
        "hours": HEALTH_HOURS,
        "limit": HEALTH_LIMIT,
        "capped": len(recent) > HEALTH_LIMIT,
    }


def read_events(
    store: Store,
    driver_path: Path | None,
    filters: EventFilters,
    *,
    graph: dict[str, Any] | None = None,
    health: bool = False,
    job_ids: Collection[str] | None = None,
) -> dict[str, Any]:
    graph = graph or {}
    scope = graph.get("nodes", {}).get(filters.node, {}).get("scope", filters.node)
    jobs = {row.id: row for row in store.q.feed_jobs(job_id=filters.job_id).fetchall()}
    with ExitStack() as stack:
        dispatch = None
        if driver_path and driver_path.is_file():
            dispatch = DispatchQueries(
                stack.enter_context(closing(read_only(driver_path.resolve(), database="dispatch")))
            )
        events = _rows(store, dispatch, filters, jobs, scope, limit=filters.limit, job_ids=job_ids)
        _assemble(store, dispatch, jobs, events)
        result = {"events": events, "filters": asdict(filters), "dispatch_available": dispatch is not None}
        if health and filters.job_id:
            result["health"] = _health(store, dispatch, filters, jobs, graph)
    return result
