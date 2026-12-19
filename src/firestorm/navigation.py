"""Project sidebar trees of storms, conversations, and their runners."""

from __future__ import annotations

from collections import Counter
from typing import Any
from urllib.parse import quote

from firestorm.activity import SIDEBAR_PHASE_LABELS, sidebar_activity
from firestorm.storms import ARCHIVED, DONE, STOPPED
from firestorm.watch.config import TEXT_ONLY_MODE


def _opened_at(row: dict[str, Any], sessions: list[dict[str, Any]]) -> str:
    """Most recent session start time, falling back to row creation time."""
    timestamps = [str(s.get("started_at") or "") for s in sessions if s.get("started_at")]
    if timestamps:
        return max(timestamps)
    return str(row.get("created_at") or "")


def _sidebar_tier(item: dict[str, Any]) -> int:
    """0 = working/queued/needs-you (top), 1 = idle/paused (float below working), 2 = closed/inactive (bottom)."""
    if not item.get("active") or item.get("activity") in ("closed", "done", "stopped", "archived", "finished"):
        return 2
    if item.get("attention"):
        return 0
    phase = (item.get("badge") or {}).get("phase")
    if phase in ("tool", "model", "active") or item.get("activity") == "queued":
        return 0
    if phase in ("idle", "paused") or item.get("activity") in ("idle", "paused"):
        return 1
    return 0


def _sort_sidebar_entries(items: list[dict[str, Any]]) -> None:
    """Keep working/recent sessions on top and float idle/closed sessions to the bottom."""
    # Sort descending by opened_at first, then stable-sort ascending by tier so newest opened floats to top of each tier.
    items.sort(key=lambda item: (str(item.get("opened_at") or ""), str(item.get("id") or "")), reverse=True)
    items.sort(key=lambda item: item["tier"])


def _break_parent_cycles(parents: dict[str, str], attached: set[str]) -> None:
    """Preserve explicit attachments; make members of spawn-only cycles roots."""
    visited: set[str] = set()
    for start in list(parents):
        path: set[str] = set()
        owner = start
        while owner in parents and owner not in visited:
            if owner in path:
                cycle = {owner}
                member = parents[owner]
                while member != owner:
                    cycle.add(member)
                    member = parents[member]
                targets = {parents[member] for member in cycle & attached} - attached
                if targets:
                    # Cut the attached-to storm's inferred parent so the attachment wins.
                    # A stable choice suffices if several attachments participate in the cycle.
                    del parents[min(targets)]
                else:
                    for member in cycle:
                        del parents[member]
                break
            path.add(owner)
            owner = parents[owner]
        visited.update(path)


def _summarize_tree(roots: list[dict[str, Any]]) -> int:
    """Sort and summarize children before parents, without recursing through stored links."""
    order = list(roots)
    for item in order:
        order.extend(item["children"])
    for item in reversed(order):
        children = item["children"]
        _sort_sidebar_entries(children)
        item["tier"] = min(_sidebar_tier(item), children[0]["tier"]) if children else _sidebar_tier(item)
        item["tree_live"] = item["live"] + sum(child["tree_live"] for child in children)
        item["tree_attention"] = item["attention"] + sum(child["tree_attention"] for child in children)
        item["tree_selected"] = item["selected"] or any(child["tree_selected"] for child in children)
        phases = item["tree_phases"]
        detail_badge = item["badge"]
        for child in children:
            phases.update(child["tree_phases"])
            detail_badge = detail_badge or child["tree_badge"]
        item["tree_badge"] = _live_badge(phases, detail_badge)
        item["expanded"] = item["selected"] or any(
            child["tree_live"] or child["tree_attention"] or child["tree_selected"] for child in children
        )
        item["active"] |= any(child["active"] for child in children)
    _sort_sidebar_entries(roots)
    return sum(not item["active"] for item in order)


def _session_badges(store: Any, sessions: list[dict[str, Any]], state: str) -> dict[str, dict[str, str]]:
    return {
        session["id"]: sidebar_activity(
            {"phase": "paused", "label": "Paused"}
            if state == "paused"
            else store.session_activity(session["id"], session["status"], include_since=False)
        )
        for session in sessions
    }


def _live_badge(phases: Counter[str], detail_badge: dict[str, str] | None) -> dict[str, str] | None:
    if not phases:
        return None
    if phases.total() == 1:
        return detail_badge
    phase = next(key for key in SIDEBAR_PHASE_LABELS if phases[key])
    counts: Counter[str] = Counter()
    for key, label in SIDEBAR_PHASE_LABELS.items():
        counts[label] += phases[key]
    label = " · ".join(f"{count} {label.lower()}" for label, count in counts.items() if count)
    return {"phase": phase, "label": label, "detail": label}


def _badge_fields(badges: dict[str, dict[str, str]]) -> dict[str, Any]:
    phases = Counter(badge["phase"] for badge in badges.values())
    return {"badge": _live_badge(phases, next(iter(badges.values()), None)), "tree_phases": phases}


#: A flow's family by its tracker's kind, in the order the sidebar lists them.
FAMILIES = {"goal": "Goals", "forgejo": "Review", "midden": "Mending", "sinbin": "Burndowns", "chit": "Delivery"}
OTHER = "Other"
#: The roles that coordinate a flow: its other agents work under them.
COORDINATORS = ("supervisor", "orchestrator")
#: What a role is called where people read it: prime -> minion -> daemon. Stored roles are unchanged.
ROLE_NAMES = {"supervisor": "prime"}
CONVERSATION_NAMES = {
    "implementer": "Implementer",
    "summit": "Apex",
    "investigate": "Investigate",
    TEXT_ONLY_MODE: "Text-only",
}
CONVERSATION_END_STATES = {ARCHIVED, DONE, STOPPED}
#: Work that has ended: closed, stopped, finished or archived. The sidebar leaves it out (but for the one open, so the
#: director keeps their place); the archive page (/archive) finds it. What has not ended but has nothing live, a
#: hibernated chat or an idle storm, is the sidebar's inactive work, behind its "Show inactive" toggle.
ENDED_STATES = CONVERSATION_END_STATES | {"finished"}


def flow_of(job: dict[str, Any]) -> tuple[str, str]:
    """A job's (project, family)."""
    kind, _, target = str(job["tracker"]).partition(":")
    return job.get("project") or (target if kind in FAMILIES and "/" in target else OTHER), FAMILIES.get(
        kind, "Campaigns"
    )


def navigation(
    store: Any,
    *,
    job_id: str | None = None,
    session_id: str | None = None,
    project: str | None = None,
    conversation_id: str | None = None,
    project_home: str | None = None,
    registered_projects: list[dict[str, Any]] | None = None,
) -> dict[str, Any]:
    """Every project with its sidebar roots and repo-local work catalogs for the main pane."""
    attention: dict[str, int] = {}
    asking: dict[str, int] = {}  # The same, by the agent that asked.
    for item in store.needs_attention():
        attention[item["job_id"]] = attention.get(item["job_id"], 0) + 1
        if item.get("session_id"):
            asking[item["session_id"]] = asking.get(item["session_id"], 0) + 1
    entries: dict[str, dict[str, Any]] = {}  # What the sidebar's trees list.
    entries_all: list[dict[str, Any]] = []  # Every storm and chat, ended or not.
    projects: dict[str, dict[str, Any]] = {}
    # The crown is for the director's own apex sessions: those with no parent. A session an apex spawned may run
    # with apex options (an implementer chat does) but is that apex's descendant, not an apex of the director's.
    apex = store.apex_jobs()
    current_project = project

    def group(name: str) -> dict[str, Any]:
        return projects.setdefault(name, {"name": name, "flows": [], "conversations": [], "entries": []})

    for row in store.jobs():
        job = dict(row)
        home, family = flow_of(job)
        sessions = store.sessions(job["id"])
        live_sessions = [session for session in sessions if session["status"] in ("running", "unknown")]
        state = job["state"]
        live = [] if state in CONVERSATION_END_STATES else live_sessions
        badges = _session_badges(store, live, state)
        flow = {
            "id": job["id"],
            "job_id": job["id"],
            "parent_job_id": job.get("parent_job_id"),
            "kind": "flow",
            "title": job["title"],
            "family": family,
            "state": state,
            "live": len(live),
            "has_live_sessions": bool(live_sessions),  # A stopped storm may still be draining.
            **_badge_fields(badges),
            "opened_at": _opened_at(job, live or sessions),
            "attention": attention.get(job["id"], 0),
            "selected": job["id"] == job_id,
            "agents": [],
            "children": [],
            "project": home,
            "forge": job.get("project_forge"),
            "star_order": job.get("star_order"),
        }
        # How active it is: agents live in it, it needs you, it sits idle, or how it ended. Nothing live and
        # nothing for you is inactive; the sidebar tucks those away, except the flow that is open.
        flow["activity"] = (
            state
            if state in CONVERSATION_END_STATES or state == "paused"
            else f"{flow['live']} live"
            if flow["live"]
            else "needs you"
            if flow["attention"]
            else "idle"
            if state in ("running", "idle")
            else str(state).replace("_", " ")
        )
        flow["active"] = bool(flow["live"] or flow["attention"] or flow["selected"])
        # The rows under the storm are its agents: its prime first (its chat is the storm's Prime tab),
        # then the workers, by role.
        ordered = sorted(
            live,
            key=lambda s: (s["persona"] not in COORDINATORS, s["persona"], str(s["started_at"])),
        )
        flow["agents"] = [
            {
                "id": session["id"],
                "name": session["display_name"],
                "persona": session["persona"],
                "role": ROLE_NAMES.get(session["persona"], session["persona"]),
                # A prime's row is marked: a crown if it is the director's own apex session, else the prime's flag.
                "glyph": (
                    ("apex" if job["id"] in apex and not job.get("parent_job_id") else "prime")
                    if session["persona"] in COORDINATORS
                    else None
                ),
                "summary": session.get("tasking"),
                "attention": asking.get(session["id"], 0),
                "badge": badges[session["id"]],
                "selected": session["id"] == session_id,
            }
            for session in ordered
        ]
        group(home)["flows"].append(flow)
        entries_all.append(flow)
        if state not in ENDED_STATES or flow["selected"]:
            entries[flow["job_id"]] = flow

    for conversation in store.conversations():
        owner = conversation["job_id"]
        selected = conversation["id"] == conversation_id
        all_sessions = store.sessions(owner)
        state = conversation["state"]
        live_sessions = (
            []
            if state in CONVERSATION_END_STATES
            else [session for session in all_sessions if session["status"] in ("running", "unknown")]
        )
        live = len(live_sessions)
        parked = any(session["status"] in ("hibernating", "hibernated") for session in all_sessions)
        pending = attention.get(owner, 0)
        activity = (
            state
            if state in CONVERSATION_END_STATES or state == "paused"
            else "live"
            if live
            else "hibernated"
            if parked
            else "queued"
        )
        item = {
            **conversation,
            "kind": "conversation",
            "children": [],
            "role": CONVERSATION_NAMES[conversation["mode"]],
            "glyph": "apex" if owner in apex and not conversation.get("parent_job_id") else None,
            "live": live,
            **_badge_fields(_session_badges(store, live_sessions, state)),
            "opened_at": _opened_at(conversation, live_sessions or all_sessions),
            "attention": pending,
            "selected": selected,
            # Hibernated, or paused, it is inactive: in the sidebar, behind its toggle. Queued is about to start.
            "active": bool(live or pending or selected or activity == "queued"),
            "activity": activity,
        }
        entries_all.append(item)
        if state not in ENDED_STATES or selected:
            entries[owner] = item
        group(item["project"])["conversations"].append(item)

    parents: dict[str, str] = {}
    attached: set[str] = set()
    every = {item["job_id"]: item for item in entries_all}
    for owner, item in entries.items():
        parent = item.get("parent_job_id")
        # A parent that has ended is in no tree: what it spawned goes under its nearest ancestor that is, up a level
        # for each that has ended, not to the project's root.
        seen = {owner}
        while parent not in entries and parent in every and parent not in seen:
            seen.add(parent)
            parent = every[parent].get("parent_job_id")
        storm = entries.get(item.get("storm_id"))
        # An explicit attachment controls placement; it does not overwrite spawn lineage.
        if (
            storm
            and storm["kind"] == "flow"
            and storm["project"] == item["project"]
            and storm["forge"] in (None, item["forge"])
        ):
            parent = storm["job_id"]
            attached.add(owner)
        if parent is not None and parent in entries:
            parents[owner] = parent
        if item["selected"]:
            current_project = item["project"]

    _break_parent_cycles(parents, attached)
    # A starred storm or chat is listed once, under Starred, with what runs under it: the project trees leave it out.
    # Its live agents still count for the project whose tree it would be in (its root's), as they did unstarred,
    # though a child spawned from another project's storm is from a project of its own.
    credited: dict[str, str] = {}
    for owner, item in entries.items():
        if item.get("star_order"):
            root = owner
            while root in parents:
                root = parents[root]
            credited[owner] = entries[root]["project"]
            group(credited[owner])
            continue
        if owner in parents:
            entries[parents[owner]]["children"].append(item)
        else:
            group(item["project"])["entries"].append(item)

    mounted = set()
    for registered in store.projects() if registered_projects is None else registered_projects:
        name = registered["name"]
        group(name)
        if not registered.get("error"):
            mounted.add(name)
    pinned = starred(entries.values())
    # What under them is inactive tucks away as in a project's tree; the starred rows themselves always show.
    starred_inactive = _summarize_tree(list(pinned)) - sum(not item["active"] for item in pinned)
    # Spawned children may appear under another repo's sidebar root. Keep the main-pane
    # catalogs and the selected job's composer scoped to the repo where the work happens.
    for name, section in projects.items():
        roots = section["entries"]
        inactive = _summarize_tree(roots)
        section.update(
            url=project_home_url(name) if name in mounted else None,
            home_selected=name in mounted and name == project_home,
            selected=name in (project, project_home) or any(item["tree_selected"] for item in roots),
            # Its live agents count those of the starred storms and chats from its tree, though Starred lists them.
            live=sum(item["tree_live"] for item in roots)
            + sum(item["tree_live"] for item in pinned if credited[item["job_id"]] == name),
            inactive=inactive,
        )
    # Ended work is in no tree, but the main pane's catalogs (a project's home) still list it, summarized alike.
    _summarize_tree([item for item in entries_all if item["job_id"] not in entries])
    for section in projects.values():
        _sort_sidebar_entries(section["flows"])
        _sort_sidebar_entries(section["conversations"])
    return {
        "starred": pinned,
        "starred_inactive": starred_inactive,
        "projects": sorted(projects.values(), key=lambda section: (section["name"] == OTHER, section["name"])),
        "current_project": current_project,
    }


def starred(entries: Any) -> list[dict[str, Any]]:
    """The director's starred storms and conversations, wherever they sit in a project's tree.

    In the order they were starred, so a star's place does not move as its work comes and goes."""
    return sorted(
        (item for item in entries if item.get("star_order")),
        key=lambda item: item["star_order"],
    )


def project_home_url(name: str) -> str:
    return f"/projects/{quote(name)}"
