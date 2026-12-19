"""The archive: storms and chats that have ended (closed, stopped, finished or archived), which the sidebar leaves out.

Found by a search over their titles, ids and projects, the most recently ended first."""

from __future__ import annotations

from typing import Any
from urllib.parse import quote

from firestorm.navigation import ENDED_STATES, flow_of
from firestorm.plugins.agent import conversation_display

#: How many matches the page lists; it says how many more there are.
ARCHIVE_LIMIT = 200


def archived_work(store: Any, query: str = "", *, limit: int = ARCHIVE_LIMIT) -> dict[str, Any]:
    """Ended storms and chats matching `query` (every word, in any order, ignoring case): at most `limit` of them."""
    chats = {conversation["job_id"]: conversation for conversation in store.conversations()}
    words = query.lower().split()
    found = []
    for job in store.jobs(include_conversations=True):
        if job["state"] not in ENDED_STATES:
            continue
        chat = chats.get(job["id"])
        project = chat["project"] if chat else flow_of(job)[0]
        kind = conversation_display(chat["mode"]).label if chat else flow_of(job)[1]
        haystack = f"{job['title']} {job['id']} {project} {kind}".lower()
        if not all(word in haystack for word in words):
            continue
        found.append(
            {
                "id": job["id"],
                "title": job["title"],
                "project": project,
                "kind": kind,
                "state": job["state"],
                "ended_at": job.get("state_changed_at") or job["updated_at"],
                "url": f"/conversations/{quote(chat['id'])}" if chat else f"/jobs/{quote(job['id'])}",
            }
        )
    found.sort(key=lambda item: (str(item["ended_at"]), item["id"]), reverse=True)
    return {"query": query, "items": found[:limit], "total": len(found)}
