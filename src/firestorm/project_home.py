"""Read-side projections for a mounted project's operational homepage."""

from __future__ import annotations

from datetime import UTC, datetime
from typing import Any
from urllib.parse import quote

from firestorm.events_view import EventFilters
from firestorm.navigation import CONVERSATION_END_STATES
from firestorm.plugins.agent import session_display

EVENT_FILTERS = {"all": "All", "reviews": "Reviews", "dispatches": "Dispatches", "errors": "Errors"}


def project_scope(section: dict[str, Any], project: dict[str, Any]) -> tuple[list[dict], list[dict]]:
    """Match the mount's forge as well as its name, retaining legacy unbound watches."""
    forge = project["forge"].rstrip("/")
    flows = [flow for flow in section["flows"] if (flow["forge"] or forge).rstrip("/") == forge]
    chats = [chat for chat in section["conversations"] if chat["forge"].rstrip("/") == forge]
    return flows, chats


def active_chats(chats: list[dict]) -> list[dict]:
    return [chat for chat in chats if chat["state"] not in CONVERSATION_END_STATES]


def timestamp(value: str | None) -> dict[str, str] | None:
    if not value:
        return None
    stamp = datetime.fromisoformat(value)
    stamp = stamp.astimezone(UTC) if stamp.tzinfo else stamp.replace(tzinfo=UTC)
    return {"iso": stamp.isoformat(), "label": stamp.strftime("%b %d %H:%M UTC")}


def event_filters(project: str, category: str) -> EventFilters:
    kind = {"reviews": "verdict", "dispatches": "dispatch", "errors": "error"}.get(category)
    return EventFilters(project=project, kind=kind, node="actor:review" if category == "reviews" else None, limit=25)


def event_rows(feed: list[dict], owners: dict[str, dict]) -> list[dict]:
    rows = []
    for event in feed:
        when = timestamp(event["at"])
        if not when:
            continue
        job = event["job_id"]
        owner = owners.get(job, {})
        chat = "mode" in owner
        detail = event["detail"]
        label = event["summary"][:240]
        if event["source"] == "session_registered":
            label = "Session started" if chat else f"Dispatched {session_display(detail['role']).label}"
        elif chat and event["source"] == "watch_trigger" and detail.get("reason") == "reopen conversation":
            label = "Conversation reopened"
        elif event["source"] == "watch_sweep" and event["kind"] == "error":
            label = "Sweep failed"
        target = "/projects"
        if chat:
            target = f"/conversations/{quote(owner['id'], safe='')}"
        elif job:
            target = f"/jobs/{quote(job, safe='')}"
        rows.append(
            {
                "kind": event["kind"],
                "when": when,
                "label": label,
                "detail": (detail.get("error") or detail.get("message") or (detail.get("commit") or "")[:12])[:240],
                "href": event["session_url"] or event["review_url"] or target,
                "owner": owner.get("title", ""),
            }
        )
    return rows
