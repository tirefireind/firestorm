"""Who held what: every resource Firestorm hands an activation, recorded under its agent.

Each acquisition, use and release is an append-only row in the dispatch database, and the same
record is appended to `<instance>/audit/<job>.jsonl`. That file is leaky on purpose: nothing
removes it, it sits outside every sandbox, and it outlives the database, for audit and offline
recovery. An agent's id is the join key everywhere: here, in tattle's `by`, and in chit's claims.
A name the agent took for itself in Pi is recorded as an alias and joins the same way.
"""

from __future__ import annotations

import json
import os
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

#: The kinds of resource an activation holds.
WORKSPACE, CREDENTIAL, LEDGER_HOME, ASSIGNMENT, SLOT = "workspace", "credential", "ledger_home", "assignment", "slot"
PULL_HOLD = "pull_hold"
VISIBLE_PULL_HOLD = "visible_pull_hold"


def pull_resource(repo_key: str, number: int) -> str:
    return f"{repo_key}/pulls/{number}"


FIELDS = ("seq", "at", "watch_id", "agent_id", "activation_id", "kind", "resource", "action", "detail")


def _stamp(now: datetime) -> str:
    return now.astimezone(timezone.utc).isoformat()


class ResourceAudit:
    def __init__(self, store: Any, watch_id: str, mirror: Path | None = None) -> None:
        self.store, self.watch_id, self.mirror = store, watch_id, mirror

    def bind(self, agent_id: str, role: str, activation_id: str, now: datetime) -> None:
        with self.store.db:
            self.store.q.bind_agent(agent_id=agent_id, watch_id=self.watch_id, role=role, at=_stamp(now))
            self.store.q.bind_agent_activation(activation_id=activation_id, agent_id=agent_id, at=_stamp(now))

    def agent_of(self, activation_id: str) -> str | None:
        row = self.store.q.agent_of_activation(activation_id=activation_id)
        return row.agent_id if row else None

    def record(
        self, activation_id: str, kind: str, resource: str, action: str, now: datetime, detail: str = ""
    ) -> None:
        agent_id = self.agent_of(activation_id) or activation_id
        row = {
            "at": _stamp(now),
            "watch_id": self.watch_id,
            "agent_id": agent_id,
            "activation_id": activation_id,
            "kind": kind,
            "resource": resource,
            "action": action,
            "detail": detail[:500],
        }
        with self.store.db:
            seq = self.store.q.insert_resource_event(**row)
        if self.mirror is None:
            return
        self.mirror.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
        with self.mirror.open("a") as stream:
            stream.write(json.dumps({"seq": seq, **row}, sort_keys=True) + "\n")
            stream.flush()
            os.fsync(stream.fileno())

    def release_all(self, activation_id: str, now: datetime, detail: str = "") -> None:
        """Release whatever the activation still holds."""
        for row in self.store.q.held_resources(activation_id=activation_id).fetchall():
            self.record(activation_id, row.kind, row.resource, "release", now, detail)

    def alias(self, activation_id: str, name: Any, now: datetime) -> None:
        """A name the agent's Pi session carries that is not its id: the agent named itself."""
        agent_id = self.agent_of(activation_id)
        if agent_id is None or not isinstance(name, str) or not name.strip() or name == agent_id:
            return
        with self.store.db:
            self.store.q.record_agent_alias(agent_id=agent_id, name=name, activation_id=activation_id, at=_stamp(now))

    def agents(self) -> list[dict[str, Any]]:
        return [
            {
                "agent_id": row.agent_id,
                "role": row.role,
                "created_at": row.created_at,
                "activations": (row.activations or "").split(),
                "aliases": [alias.name for alias in self.store.q.agent_aliases(agent_id=row.agent_id).fetchall()],
            }
            for row in self.store.q.agents(watch_id=self.watch_id).fetchall()
        ]

    def agent_audit(self, agent_id: str, ledger_home: Path | None = None) -> dict[str, Any]:
        """Everything one agent held, and every line it wrote to the job's tattle ledgers, under its
        id or any alias, joined on that one id."""
        names = {agent_id, *(row.name for row in self.store.q.agent_aliases(agent_id=agent_id).fetchall())}
        resources = [
            {field: getattr(row, field) for field in FIELDS}
            for row in self.store.q.agent_resource_events(agent_id=agent_id).fetchall()
        ]
        lines = []
        if ledger_home is not None and ledger_home.is_dir():
            for ledger in sorted(ledger_home.glob("*.jsonl")):
                for number, text in enumerate(ledger.read_text().splitlines(), 1):
                    try:
                        line = json.loads(text)
                    except ValueError:
                        continue
                    if isinstance(line, dict) and line.get("by") in names:
                        lines.append({"ledger": ledger.stem, "line": number, **line})
        return {"agent_id": agent_id, "names": sorted(names), "resources": resources, "ledger_lines": lines}
