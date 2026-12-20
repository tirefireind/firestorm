"""Host-owned causal attribution on the console's SQLite transaction boundary."""

from __future__ import annotations

from dataclasses import asdict
from datetime import UTC, datetime
from typing import Any

from firestorm._usage_queries import Queries


def activation_dispatch(activation_id: str) -> str:
    return f"activation:{activation_id}"


def pull_cause(repo: str, number: int) -> str:
    return f"pull:{repo}:{number}"


def branch_cause(repo: str, branch: str) -> str:
    return f"repair-branch:{repo}:{branch}"


def pull_causes(repo_key: str, repo: str, pull: Any) -> tuple[str, ...]:
    causes = (pull_cause(repo_key, pull.number),)
    # A same-named branch on a fork is not the actor's repair branch.
    if pull.head_repo == repo and pull.base_repo == repo:
        causes += (branch_cause(repo_key, pull.head_ref),)
    return causes


def job_cause(job_id: str) -> str:
    return f"opening:{job_id}"


def command_cause(command_id: str) -> str:
    return f"control:{command_id}"


def input_cause(activation_id: str, command_id: str) -> str:
    return f"input:{activation_id}:{command_id}"


def timestamp(value: str | None) -> float:
    at = datetime.fromisoformat(value) if value else datetime.now(UTC)
    return (at if at.tzinfo else at.replace(tzinfo=UTC)).timestamp()


class PlanEnvelopes:
    def __init__(self, queries: Queries) -> None:
        self.q = queries

    def begin(
        self,
        dispatch_id: str,
        kind: str,
        at: float,
        *,
        root_id: str | None = None,
        activation_id: str | None = None,
    ) -> str:
        """Bind a dispatch exactly once. The caller holds the owning write transaction."""
        existing = self.q.plan_dispatch(dispatch_id=dispatch_id)
        if existing is not None:
            if (
                existing.kind != kind
                or existing.activation_id != activation_id
                or (root_id is not None and existing.root_id != root_id)
            ):
                raise ValueError(f"conflicting plan dispatch {dispatch_id}")
            return existing.root_id
        if root_id is None:
            root_id = dispatch_id
            self.q.create_plan_envelope(root_id=root_id, started_at=at)
        self.q.bind_plan_dispatch(
            dispatch_id=dispatch_id, root_id=root_id, kind=kind, activation_id=activation_id, started_at=at
        )
        return root_id

    def root(self, dispatch_id: str) -> str | None:
        dispatch = self.q.plan_dispatch(dispatch_id=dispatch_id)
        return dispatch.root_id if dispatch else None

    def finish(self, dispatch_id: str, at: float) -> None:
        self.q.finish_plan_dispatch(dispatch_id=dispatch_id, ended_at=at)

    def cause(self, cause_id: str) -> str | None:
        row = self.q.plan_cause(cause_id=cause_id)
        return row.root_id if row else None

    def pull_root(self, repo_key: str, repo: str, pull: Any) -> str | None:
        return next((root for cause in pull_causes(repo_key, repo, pull) if (root := self.cause(cause))), None)

    def link(self, cause_id: str, root_id: str) -> str:
        """First attribution wins: a later observation cannot move an existing cause."""
        self.q.bind_plan_cause(cause_id=cause_id, root_id=root_id)
        return self.cause(cause_id)

    def active_root(self, activation_id: str) -> str | None:
        turn = self.q.plan_turn(activation_id=activation_id)
        return turn.root_id if turn else self.root(activation_dispatch(activation_id))

    def _turn_dispatch(self, activation_id: str, command: Any, sequence: int) -> str:
        base = activation_dispatch(activation_id)
        if command == f"initial:{activation_id}" and self.root(base):
            return base
        return (
            input_cause(activation_id, command)
            if isinstance(command, str)
            else f"runner-turn:{activation_id}:{sequence}"
        )

    def historical_root(self, activation_id: str, turn: dict[str, Any] | None) -> str | None:
        if turn is not None:
            dispatch = self._turn_dispatch(activation_id, turn["causal_command_id"], turn["runner_sequence"])
            if root := self.root(dispatch):
                return root
        return self.root(activation_dispatch(activation_id))

    def observe(self, activation_id: str, event: dict[str, Any], *, resident: bool) -> None:
        kind = event["type"]
        if kind not in {"agent_start", "agent_settled", "runner_stopped"}:
            return
        at = timestamp(event.get("recorded_at"))
        base = activation_dispatch(activation_id)
        if kind == "runner_stopped":
            self.q.finish_plan_activation(activation_id=activation_id, ended_at=at)
        elif kind == "agent_settled":
            turn = self.q.plan_turn(activation_id=activation_id)
            if turn and (turn.dispatch_id != base or resident):
                self.finish(turn.dispatch_id, at)
            elif not turn and resident:
                self.finish(base, at)
        else:
            if "causal_command_id" not in event:
                return  # An older runner does not identify the input that started its turn.
            command = event["causal_command_id"]
            dispatch = self._turn_dispatch(activation_id, command, event["sequence"])
            if dispatch != base:
                root = self.cause(dispatch)
                initial = command == f"initial:{activation_id}"
                continuation = isinstance(command, str) and command.startswith("continue:")
                if root is None and (initial or (not resident and continuation)):
                    root = self.root(base)
                repair = root is not None and isinstance(command, str) and command.startswith("review-repair:")
                self.begin(
                    dispatch, "review-repair" if repair else "turn", at, root_id=root, activation_id=activation_id
                )
            self.q.set_plan_turn(activation_id=activation_id, dispatch_id=dispatch)

    def charge(self, event_seq: int, root_id: str) -> None:
        # Only the event that won model_call's response-id deduplication is billable.
        self.q.bind_plan_model_call(event_seq=event_seq, root_id=root_id)

    def usage(self, root_id: str, *, now: datetime | None = None) -> dict[str, Any] | None:
        row = self.q.plan_envelope_usage(root_id=root_id)
        if row is None:
            return None
        result = asdict(row)
        end = row.ended_at if row.ended_at is not None else (now or datetime.now(UTC)).timestamp()
        return {**result, "wall_seconds": max(0.0, end - row.started_at)}
