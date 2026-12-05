"""An agent is one line of work: the activations that continue one task, one review or one goal's
head, under one id Firestorm gives it when it first launches. The id is known before Pi starts, so
everything Firestorm hands the agent can be recorded under it; Pi's session is named with it, so
tattle's lines and chit's claims carry it too. A name the agent takes for itself inside Pi is an
alias of the id, not a new agent.
"""

from __future__ import annotations

from firestorm.watch.config import SUPERVISE


def agent_id(watch_id: str, kind: str, role: str, task_ref: str, activation_id: str) -> str:
    """`head:<job>` for a goal's head, the same through every restart; `<job>:task-<n>` for a
    supervisor's task, whichever activation of it is running; otherwise the job and the work
    item its task ref names (`<job>:pr-7`, `<job>:span-12`). An activation with no work item is
    its own agent."""
    item, _, _sha = task_ref.partition("@")
    scheme, _, name = item.partition(":")
    if role == "supervisor" and scheme == "goal":
        return f"head:{name or watch_id}"
    if not scheme or not name:
        return activation_id
    if kind == SUPERVISE and scheme == "span":
        return f"{watch_id}:task-{name}"
    return f"{watch_id}:{scheme}-{name}"
