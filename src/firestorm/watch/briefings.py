"""Selective, payload-only PR briefings. Raw events remain a separate feed."""

from __future__ import annotations

import json
import re
from collections.abc import Mapping
from contextlib import ExitStack, closing
from dataclasses import dataclass
from pathlib import Path
from typing import Any
from urllib.parse import urlsplit

from firestorm._watch_queries import Queries as DispatchQueries

from firestorm.connections import read_only
from firestorm.pr_events import location
from firestorm.store import Store

_MODES = ("pr_progress", "outcome_only", "action_required", "routine_digest")
_CURSOR_PARTS = {"pr_progress": 3, "action_required": 2}
_DIGEST_SIZE = 12
_WAKE_BATCH = 8  # Per source; an overflowing source keeps its unread cursor.
_ACTION = {
    "circuit_open": "Review/repair halted; decide whether to resume it or take over",
    "no_recorded_owner": "No recorded PR owner; assign an eligible owner",
    "no_eligible_owner": "No eligible owner could be woken; assign an eligible owner",
    "stack_guard": "Coordinate a stack restack before retrying",
}
_TITLES = {
    "pr_progress": "Firestorm PR progress",
    "outcome_only": "Firestorm merge outcome",
    "action_required": "Firestorm operator action required",
    "routine_digest": "Firestorm routine PR digest",
}


def _integer(value: str, label: str, minimum: int) -> int:
    if not re.fullmatch(r"[0-9]{1,19}", value) or not minimum <= int(value) <= 2**63 - 1:
        raise ValueError(f"{label} must be an integer of at least {minimum}.")
    return int(value)


@dataclass(frozen=True)
class BriefingQuery:
    mode: str
    project: str | None
    repo: str | None
    forge: str | None
    base_ref: str | None
    pr: int | None
    include_pushes: bool
    interval_seconds: int
    cursor: tuple[int, ...] | None

    @classmethod
    def parse(cls, query: Mapping[str, str]) -> BriefingQuery:
        mode = query.get("mode", "pr_progress")
        if mode not in _MODES:
            raise ValueError(f"mode must be one of {', '.join(_MODES)}.")
        filters = {key: query.get(key, "").strip() or None for key in ("project", "repo", "forge", "base_ref")}
        if any(value and len(value) > 300 for value in filters.values()):
            raise ValueError("Briefing filters must be at most 300 characters.")
        for key in ("project", "repo"):
            if filters[key] and not re.fullmatch(r"[^/\s]+/[^/\s]+", filters[key]):
                raise ValueError(f"{key} must be an exact owner/repo name.")
        if filters["forge"]:
            filters["forge"] = filters["forge"].rstrip("/")
            if not _http_url(filters["forge"]):
                raise ValueError("forge must be an HTTP(S) URL.")
        pr = _integer(query["pr"], "pr", 1) if "pr" in query else None
        exact_scope = filters["project"] and filters["repo"] and filters["base_ref"]
        if mode == "pr_progress" and not exact_scope:
            raise ValueError("pr_progress requires exact project, repo and base_ref filters.")
        if mode == "outcome_only" and not (exact_scope and pr):
            raise ValueError("outcome_only requires exact project, repo, base_ref and pr filters.")
        pushes = query.get("include_pushes", "false")
        if pushes not in ("true", "false") or (pushes == "true" and not (mode == "pr_progress" and pr)):
            raise ValueError("include_pushes=true requires pr_progress and an exact pr filter.")
        digest = mode == "routine_digest"
        default, minimum, maximum = (300, 60, 3600) if digest else (15, 5, 60)
        seconds = _integer(query["interval_seconds"], "interval_seconds", 1) if "interval_seconds" in query else default
        cursor = None
        if "cursor" in query:
            parts = query["cursor"].split(":", 2)
            if len(parts) != _CURSOR_PARTS.get(mode, 1):
                raise ValueError("Invalid briefing cursor.")
            cursor = tuple(_integer(part, "cursor", 0) for part in parts)
        return cls(
            mode,
            **filters,
            pr=pr,
            include_pushes=pushes == "true",
            interval_seconds=max(minimum, min(maximum, seconds)),
            cursor=cursor,
        )

    def scope(self) -> dict[str, Any]:
        return {key: getattr(self, key) for key in ("repo", "forge", "base_ref", "pr")}


def _http_url(value: Any) -> str | None:
    if isinstance(value, str) and value and not any(c.isspace() or not c.isprintable() for c in value):
        try:
            parsed = urlsplit(value)
            if parsed.scheme in ("http", "https") and parsed.hostname and parsed.username is None:
                return value
        except ValueError:
            pass
    return None


def _line(value: str, limit: int = 300) -> str:
    return " ".join("".join(c if c.isprintable() else " " for c in value).split())[:limit]


def _item(row: Any, source: str, project: str | None = None) -> dict[str, Any]:
    detail = json.loads(row.detail)
    repo, forge, pr = detail.get("repo"), detail.get("forge"), row.pr
    # The rebase rows carry a forge-qualified repository key, not separate fields.
    if key := detail.get("repo_key"):
        forge, owner, name = key.rsplit("/", 2)
        repo = f"{owner}/{name}"
    outcome, head = detail.get("outcome") or "blocked", detail.get("head_sha")
    revision = (detail.get("new_head_sha") or head) if outcome in ("rebased", "head_changed") else head
    pr_url = _http_url(detail.get("pr_url"))
    if not pr_url and repo and _http_url(forge):
        pr_url = location(forge, repo, pr)["pr_url"]
    return {
        "id": f"{source}:{row.id}" if isinstance(row.id, int) else row.id,
        "source": source,
        "project": project or detail.get("project") or repo,
        "repo": repo,
        "forge": forge,
        "pr": pr,
        "pr_url": pr_url,
        "review_url": _http_url(detail.get("review_url")),
        "base_ref": detail["base_ref"],
        "base_sha": detail.get("base_sha"),
        "head_sha": head,
        "revision": revision,
        "outcome": outcome,
        "verdict": detail.get("verdict"),
        "merge_commit_sha": detail.get("merge_commit_sha"),
        "new_head_sha": detail.get("new_head_sha"),
        "action_required": detail.get("action_required") is True,
        "reason": detail.get("reason"),
        "consultation_id": detail.get("consultation_id"),
    }


def _render(mode: str, items: list[dict[str, Any]], *, clipped: bool = False) -> dict[str, Any] | None:
    if not items:
        return None
    lines = [_TITLES[mode]]
    for item in items:
        reason = item["reason"] or {}
        outcome = item["outcome"].replace("_", " ")
        revision = item["revision"]
        if item["source"] == "pr_merged":
            outcome = f"merged at {item['merge_commit_sha']}"
        elif item["source"] == "pr_head_changed":
            outcome = "Change pushed"
        elif item["action_required"]:
            outcome = _ACTION[reason["code"]]
            if message := reason.get("message"):
                outcome += f" ({_line(message)})"
            if blockers := reason.get("blocking_prs"):
                shown = ", ".join(f"#{pr}" for pr in blockers[:8])
                outcome += f" · blocking PRs {shown}" + (" …" if len(blockers) > 8 else "")
            if owner := reason.get("owner_job_id"):
                outcome += f" · recorded owner {_line(owner)}"
        elif item["outcome"] in {"posted", "reported"} and (verdict := item["verdict"]):
            outcome += f" ({verdict.replace('_', ' ')})"
        scope = f"{item['repo']}#{item['pr']} → {item['base_ref']}"
        link = f" · {item['pr_url']}" if item["pr_url"] else ""
        revision_text = f" · revision {revision if mode != 'routine_digest' else revision[:12]}" if revision else ""
        consultation = f" · consultation {_line(item['consultation_id'])}" if item["consultation_id"] else ""
        lines.append(f"- {_line(scope)}: {_line(outcome, 440)}{revision_text}{consultation}{link}")
    if clipped:
        lines.append("- More PRs changed in this interval; showing the most recent.")
    return {"content": "\n".join(lines), "items": items, "wake": mode != "routine_digest"}


def _action_page(
    store: Store, dispatch: DispatchQueries | None, query: BriefingQuery
) -> tuple[str, list[dict[str, Any]]]:
    circuit_tip = store.q.briefing_circuit_tip().tip
    fact_tip = dispatch.briefing_action_tip().tip if dispatch is not None else 0
    if query.cursor is None:
        return f"{circuit_tip}:{fact_tip}", []
    circuit_after, fact_after = query.cursor[:2]
    circuits = store.q.briefing_circuits(
        after=circuit_after, through=circuit_tip, project=query.project, limit=_WAKE_BATCH, **query.scope()
    ).fetchall()
    items = [_item(row, row.source) for row in circuits]
    if len(circuits) == _WAKE_BATCH:
        circuit_tip = circuits[-1].id
    if dispatch is not None:
        facts = dispatch.briefing_actions(
            after=fact_after,
            through=fact_tip,
            project=query.project,
            limit=_WAKE_BATCH,
            include_pushes=query.include_pushes,
            **query.scope(),
        ).fetchall()
        items.extend(_item(row, row.source) for row in facts)
        if len(facts) == _WAKE_BATCH:
            fact_tip = facts[-1].id
    return f"{max(circuit_tip, circuit_after)}:{max(fact_tip, fact_after)}", items


def _merge_page(store: Store, query: BriefingQuery) -> tuple[int, list[dict[str, Any]]]:
    through = store.q.briefing_merge_tip().tip
    if query.cursor is None:
        return through, []
    after = query.cursor[2]
    rows = store.q.briefing_new_merges(
        after=after,
        through=through,
        project=query.project,
        limit=_WAKE_BATCH,
        **query.scope(),
    ).fetchall()
    if len(rows) == _WAKE_BATCH:
        through = rows[-1].seq
    return max(after, through), [_item(row, "pr_merged", row.project) for row in rows]


def _digest_page(dispatch: DispatchQueries | None, query: BriefingQuery) -> tuple[str, list[dict[str, Any]], bool]:
    through = dispatch.briefing_routine_tip().tip if dispatch is not None else 0
    if query.cursor is None:
        return str(through), [], False
    (after,) = query.cursor
    if dispatch is None or through <= after:
        return str(after), [], False
    rows = dispatch.briefing_routine_prs(
        after=after, through=through, project=query.project, limit=_DIGEST_SIZE + 1, **query.scope()
    ).fetchall()
    items = [_item(row, row.source) for row in rows[:_DIGEST_SIZE]]
    return str(through), items, len(rows) > _DIGEST_SIZE


def read_briefing(store: Store, dispatch_path: Path | None, query: BriefingQuery) -> dict[str, Any]:
    items, clipped = [], False
    if query.mode == "outcome_only":
        after = query.cursor[0] if isinstance(query.cursor, tuple) else None
        row = store.q.briefing_merge(project=query.project, after=after, **query.scope())
        cursor = str(row.id if row else after or 0)
        if row and after is not None:
            items = [_item(row, "pr_merged", row.project)]
    else:
        with ExitStack() as stack:
            dispatch = (
                DispatchQueries(stack.enter_context(closing(read_only(dispatch_path.resolve(), database="dispatch"))))
                if dispatch_path and dispatch_path.is_file()
                else None
            )
            if query.mode in ("action_required", "pr_progress"):
                cursor, items = _action_page(store, dispatch, query)
                if query.mode == "pr_progress":
                    merge_cursor, merges = _merge_page(store, query)
                    cursor = f"{cursor}:{merge_cursor}"
                    items.extend(merges)
            else:
                cursor, items, clipped = _digest_page(dispatch, query)
    return {
        "cursor": cursor,
        "interval_seconds": query.interval_seconds,
        "briefing": _render(query.mode, items, clipped=clipped),
        "done": query.mode == "outcome_only" and bool(items),
    }
