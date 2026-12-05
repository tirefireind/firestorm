"""Project sidebar with direct destinations for storms and conversations."""

from __future__ import annotations

from typing import Any

from firestorm.storms import ARCHIVED, DONE, STOPPED

#: A flow's family by its tracker's kind, in the order the sidebar lists them.
FAMILIES = {"goal": "Goals", "forgejo": "Review", "midden": "Mending", "sinbin": "Burndowns", "chit": "Delivery"}
OTHER = "Other"
#: The roles that coordinate a flow: its other agents work under them.
COORDINATORS = ("supervisor", "orchestrator")
#: What a role is called where people read it: prime -> minion -> daemon. Stored roles are unchanged.
ROLE_NAMES = {"supervisor": "prime"}
CONVERSATION_NAMES = {"implementer": "Implementer", "summit": "Apex", "investigate": "Investigate"}
CONVERSATION_END_STATES = {ARCHIVED, DONE, STOPPED}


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
) -> dict[str, Any]:
    """Every project with its storms and independent conversations."""
    attention: dict[str, int] = {}
    for item in store.needs_attention():
        attention[item["job_id"]] = attention.get(item["job_id"], 0) + 1
    flows: dict[str, dict[str, Any]] = {}
    projects: dict[str, dict[str, Any]] = {}

    def group(name: str) -> dict[str, Any]:
        return projects.setdefault(name, {"name": name, "flows": [], "conversations": []})

    for row in store.jobs():
        job = dict(row)
        home, family = flow_of(job)
        sessions = store.sessions(job["id"])
        live = [session for session in sessions if session["status"] in ("running", "unknown")]
        flow = {
            "id": job["id"],
            "title": job["title"],
            "family": family,
            "state": job["state"],
            "live": len(live),
            "attention": attention.get(job["id"], 0),
            "selected": job["id"] == job_id,
            "agents": [],
            "conversations": [],
            "project": home,
            "forge": job.get("project_forge"),
        }
        # How active it is: agents live in it, it needs you, it sits idle, or how it ended. Nothing live and
        # nothing for you is inactive; the sidebar tucks those away, except the flow that is open.
        flow["activity"] = (
            f"{flow['live']} live"
            if flow["live"]
            else "needs you"
            if flow["attention"]
            else "idle"
            if job["state"] in ("running", "idle")
            else str(job["state"]).replace("_", " ")
        )
        flow["active"] = bool(flow["live"] or flow["attention"] or flow["selected"])
        # The coordinator first; the agents under it after, by role.
        heads = [s for s in live if s["persona"] in COORDINATORS]
        ordered = heads + sorted(
            (s for s in live if s["persona"] not in COORDINATORS),
            key=lambda s: (s["persona"], str(s["started_at"])),
        )
        flow["agents"] = [
            {
                "id": session["id"],
                "name": session["display_name"],
                "persona": session["persona"],
                "role": ROLE_NAMES.get(session["persona"], session["persona"]),
                "status": session["status"],
                "under": bool(heads) and session["persona"] not in COORDINATORS,
                "selected": session["id"] == session_id,
            }
            for session in ordered
        ]
        group(home)["flows"].append(flow)
        flows[flow["id"]] = flow

    for conversation in sorted(store.conversations(), key=lambda row: (row["title"].casefold(), row["id"])):
        owner = conversation["job_id"]
        selected = conversation["id"] == conversation_id
        live = sum(session["status"] in ("running", "unknown") for session in store.sessions(owner))
        pending = attention.get(owner, 0)
        state = conversation["state"]
        activity = (
            "closed"
            if state in CONVERSATION_END_STATES
            else "paused"
            if state == "paused"
            else "live"
            if live
            else "queued"
        )
        item = {
            **conversation,
            "role": CONVERSATION_NAMES[conversation["mode"]],
            "live": live,
            "attention": pending,
            "selected": selected,
            "active": bool(live or pending or selected or state not in CONVERSATION_END_STATES),
            "activity": activity,
        }
        storm = flows.get(conversation.get("storm_id"))
        if storm and storm["project"] == conversation["project"] and storm["forge"] in (None, conversation["forge"]):
            storm["conversations"].append(item)
            storm["active"] |= item["active"]
        else:
            group(conversation["project"])["conversations"].append(item)

    for registered in store.projects():
        group(registered["name"])
    rank = {family: index for index, family in enumerate(FAMILIES.values())}
    listed = []
    for name in sorted(projects, key=lambda name: (name == OTHER, name)):
        section = projects[name]
        section["flows"].sort(key=lambda flow: (rank.get(flow["family"], len(rank)), flow["title"]))
        entries = section["flows"] + section["conversations"]
        attached = [item for flow in section["flows"] for item in flow["conversations"]]
        listed.append(
            {
                **section,
                "selected": name == project or any(item["selected"] for item in entries + attached),
                "live": sum(item["live"] for item in entries + attached),
                "inactive": sum(not item["active"] for item in entries),
            }
        )
    return {"projects": listed}
