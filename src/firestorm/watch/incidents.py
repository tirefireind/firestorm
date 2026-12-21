"""Durable repair handoffs for repeatable failures reported by a prime."""

from __future__ import annotations

import json
from datetime import datetime
from typing import Any

from firestorm.plugins.agent import ASSIGNMENT_POLICY
from firestorm.plugins.attachment_policy import ATTACHMENT_POLICY
from firestorm.plugins.forgejo import ForgejoError


class ExternalIncidents:
    def __init__(self, work: Any) -> None:
        self.work = work
        self.store = work.service.store

    def _rows(self) -> list[Any]:
        return self.store.q.external_incidents(watch_id=self.work.config.id).fetchall()

    @staticmethod
    def _evidence(row: Any) -> str:
        return f"PR #{row.pr}, run {row.run} at {row.head_sha[:10]}"

    @staticmethod
    def _target(row: Any) -> str:
        return f"{row.repair_repo}/{row.repair_path}"

    @staticmethod
    def _identity(pr: int, repo: str, path: str, key: str) -> str:
        if any(part in {"", ".", ".."} for part in path.split("/")):
            raise ValueError("the repair path must name a file within the repository")
        return json.dumps([pr, repo, path, key])

    def finisher_identity(self, payload: dict[str, Any], own: set[str]) -> str:
        if "incident_key" not in payload and "repair_path" not in payload:
            return ""
        if not {"incident_key", "repair_path", "pr"} <= payload.keys():
            raise ValueError("an incident finisher needs its PR, stable incident key and repair path")
        config = self.work.config
        if payload["base"] not in own or payload["base"] == config.trusted_ref:
            raise ValueError("an incident finisher needs an owned working branch")
        return self._identity(payload["pr"], config.repo, payload["repair_path"], payload["incident_key"])

    def _open_task(self, number: int | None) -> Any:
        task = self.work.records.task(self.work.config.id, number) if number is not None else None
        return task if task and task.state == "open" else None

    def active_assignment(self, identity: str) -> Any:
        job = self.work.config.id
        if task := self.store.q.open_task_for_incident(watch_id=job, identity=identity):
            return task
        pr, repo, path, key = json.loads(identity)
        # Incidents recorded before assignments stored an identity already have an explicit task pointer.
        incident = self.store.q.external_incident(watch_id=job, repair_repo=repo, repair_path=path, incident_key=key)
        if incident and incident.pr == pr:
            task = self._open_task(incident.task)
            if task and task.incident_identity in ("", identity):
                return task
        return None

    def _link(self, row: Any, task: Any, now: datetime) -> None:
        if row.task == task.task or self._open_task(row.task):
            return
        with self.store.db:
            self.store.q.route_external_incident(watch_id=row.watch_id, id=row.id, task=task.task)
        self.work.records.event(
            row.watch_id, f"External incident {row.id} shares active task {task.task} for #{row.pr}.", now
        )

    def record(self, payload: dict[str, Any], now: datetime) -> str:
        config = self.work.config
        job = config.id
        key = {name: payload[name] for name in ("incident_key", "repair_repo", "repair_path")}
        identity = self._identity(payload["pr"], key["repair_repo"], key["repair_path"], key["incident_key"])
        args = {**payload}
        finisher = args.pop("finisher_task", None)
        with self.store.db:
            prior = self.store.q.external_incident(watch_id=job, **key)
            if finisher is not None:
                owner = self._open_task(finisher)
                if (
                    owner is None
                    or owner.pr != payload["pr"]
                    or key["repair_repo"] != config.repo
                    or owner.base not in self.work._own_branches()
                    or owner.base == config.trusted_ref
                    or owner.incident_identity not in ("", identity)
                    or (prior and prior.pr != payload["pr"] and prior.run >= payload["run"])
                ):
                    raise ValueError("the named finisher must be open on this incident's PR and owned working branch")
                linked = self.active_assignment(identity)
                if linked and linked.task != finisher:
                    raise ValueError(f"task {linked.task} already owns this incident")
                self.store.q.mark_task_incident(watch_id=job, task=finisher, identity=identity)
            self.store.q.put_external_incident(watch_id=job, **{"repair_base": None, **args})
            row = self.store.q.external_incident(watch_id=job, **key)
        if prior is None:
            self.work.records.event(
                job, f"External incident {row.id} on {self._target(row)}. {row.summary} {self._evidence(row)}.", now
            )
        return f"external incident {row.id} has evidence {self._evidence(row)}"

    def route(self, now: datetime) -> None:
        work, config = self.work, self.work.config
        if not ATTACHMENT_POLICY.allows("task_dispatch", config.minions) or work._stopped_by_parent():
            return
        own = work._own_branches() - {config.trusted_ref}
        for row in self._rows():
            identity = self._identity(row.pr, row.repair_repo, row.repair_path, row.incident_key)
            if task := self.active_assignment(identity):
                self._link(row, task, now)
                continue
            if row.task is not None or row.repair_repo != config.repo or row.repair_base not in own:
                continue
            try:
                work._require_token(ASSIGNMENT_POLICY.task_bucket(), after_reservations=True)
                if not work.forgejo.branch_head(row.repair_base):
                    continue
            except (ForgejoError, ValueError):
                continue  # The recorded incident remains available as an unassigned handoff.
            task = work.records.add_task(
                config.id,
                title=f"Repair external incident {row.id}: {row.incident_key}",
                base=row.repair_base,
                brief=f"Repair {self._target(row)}. Evidence: {self._evidence(row)}. {row.summary}"[:400],
                incident=row.id,
                incident_identity=identity,
                now=now,
            )
            work.records.event(
                config.id, f"External incident {row.id} routed to task {task} on {row.repair_base}.", now
            )

    def lines(self) -> list[str]:
        result = []
        for row in self._rows()[:8]:
            task = self.work.records.task(row.watch_id, row.task) if row.task is not None else None
            if task and task.state == "open":
                handoff = f"Active task {task.task}."
            elif task:
                handoff = f"Unassigned handoff. Previous task {task.task} ended {task.state}."
            else:
                handoff = "Unassigned handoff."
            result.append(
                f"External incident {row.id} on {self._target(row)}. {row.summary} "
                f"Latest evidence: {self._evidence(row)}. {handoff}"
            )
        return result
