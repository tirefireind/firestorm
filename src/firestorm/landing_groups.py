"""Durable landing intent. This host model neither evaluates readiness nor executes merges."""

from __future__ import annotations

import uuid
from dataclasses import dataclass
from typing import Literal

from firestorm._queries import Queries

from firestorm.plugins.forgejo import PullRequest


@dataclass(frozen=True)
class LandingTarget:
    forge: str
    repo: str
    ref: str

    def __post_init__(self) -> None:
        object.__setattr__(self, "forge", self.forge.rstrip("/"))
        if not all(part and part == part.strip() for part in (self.forge, self.repo, self.ref)):
            raise ValueError("a landing target requires an explicit forge, repository and ref")

    @classmethod
    def for_pull(cls, forge: str, pull: PullRequest) -> LandingTarget:
        return cls(forge, pull.base_repo, pull.base_ref)


@dataclass(frozen=True)
class LandingGroup:
    id: str
    target: LandingTarget
    members: tuple[int, ...]
    state: Literal["assembling", "sealed"]
    land_when_ready: bool
    created_at: str
    sealed_at: str | None


class LandingGroups:
    def __init__(self, queries: Queries) -> None:
        self._q = queries

    def get(self, group_id: str) -> LandingGroup | None:
        rows = self._q.landing_group_snapshot(id=group_id).fetchall()
        if not rows:
            return None
        group = rows[0]
        return LandingGroup(
            id=group.id,
            target=LandingTarget(group.forge, group.repo, group.target_ref),
            members=tuple(row.pr_number for row in rows if row.pr_number is not None),
            state=group.state,
            land_when_ready=bool(group.land_when_ready),
            created_at=group.created_at,
            sealed_at=group.sealed_at,
        )

    def _require(self, group_id: str) -> LandingGroup:
        group = self.get(group_id)
        if group is None:
            raise KeyError(group_id)
        return group

    def _member_group(self, forge: str, repo: str, pr_number: int) -> str | None:
        row = self._q.landing_group_by_member(forge=forge.rstrip("/"), repo=repo, pr_number=pr_number)
        return row.group_id if row is not None else None

    def for_pull(self, *, forge: str, repo: str, pr_number: int) -> LandingGroup | None:
        with self._q.transaction():
            group_id = self._member_group(forge, repo, pr_number)
            return self.get(group_id) if group_id is not None else None

    def _create(self, target: LandingTarget, land_when_ready: bool) -> str:
        group_id = uuid.uuid4().hex
        self._q.create_landing_group(
            id=group_id,
            forge=target.forge,
            repo=target.repo,
            target_ref=target.ref,
            land_when_ready=land_when_ready,
        )
        return group_id

    def create(self, target: LandingTarget, *, land_when_ready: bool = False) -> LandingGroup:
        """Start an empty assembling group at a fixed target."""
        with self._q.transaction(mode="IMMEDIATE"):
            return self._require(self._create(target, land_when_ready))

    def ensure_singleton(self, *, forge: str, pull: PullRequest) -> LandingGroup:
        """Materialize the sealed default for an unassigned PR, or keep its existing group.

        A retargeted PR is a conflict, not permission to silently change its group's target.
        The default records intent only; any future caller must still apply delivery policy.
        """
        target = LandingTarget.for_pull(forge, pull)
        with self._q.transaction(mode="IMMEDIATE"):
            group_id = self._member_group(target.forge, target.repo, pull.number)
            if group_id is not None:
                group = self._require(group_id)
                self._check_target(group, target)
                return group
            group_id = self._create(target, land_when_ready=True)
            self._insert_member(group_id, target, pull.number)
            self._q.seal_landing_group(id=group_id)
            return self._require(group_id)

    @staticmethod
    def _check_target(group: LandingGroup, target: LandingTarget) -> None:
        if group.target != target:
            raise ValueError(f"pull target {target} does not match landing group {group.id} target {group.target}")

    @staticmethod
    def _check_assembling(group: LandingGroup) -> None:
        if group.state != "assembling":
            raise ValueError(f"landing group {group.id} is sealed")

    def _insert_member(self, group_id: str, target: LandingTarget, pr_number: int) -> None:
        self._q.add_landing_group_member(group_id=group_id, forge=target.forge, repo=target.repo, pr_number=pr_number)

    def add_member(self, group_id: str, *, forge: str, pull: PullRequest) -> LandingGroup:
        target = LandingTarget.for_pull(forge, pull)
        with self._q.transaction(mode="IMMEDIATE"):
            group = self._require(group_id)
            self._check_assembling(group)
            self._check_target(group, target)
            other_group = self._member_group(target.forge, target.repo, pull.number)
            if other_group is not None:
                if other_group == group_id:
                    return group
                raise ValueError(f"pull #{pull.number} already belongs to landing group {other_group}")
            self._insert_member(group_id, target, pull.number)
            return self._require(group_id)

    def remove_member(self, group_id: str, pr_number: int) -> LandingGroup:
        with self._q.transaction(mode="IMMEDIATE"):
            self._check_assembling(self._require(group_id))
            self._q.remove_landing_group_member(group_id=group_id, pr_number=pr_number)
            return self._require(group_id)

    def seal(self, group_id: str) -> LandingGroup:
        """Freeze a nonempty group's membership; repeating the seal keeps its timestamp."""
        with self._q.transaction(mode="IMMEDIATE"):
            group = self._require(group_id)
            if group.state == "sealed":
                return group
            if not group.members:
                raise ValueError(f"cannot seal empty landing group {group_id}")
            self._q.seal_landing_group(id=group_id)
            return self._require(group_id)

    def set_land_when_ready(self, group_id: str, enabled: bool) -> LandingGroup:
        """Turn landing intent on or off independently of membership sealing."""
        with self._q.transaction(mode="IMMEDIATE"):
            group = self._require(group_id)
            if group.land_when_ready == enabled:
                return group
            self._q.set_landing_group_land_when_ready(id=group_id, land_when_ready=enabled)
            return self._require(group_id)
