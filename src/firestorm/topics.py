"""Passive project facts. No subscribers, delivery, or scheduling authority."""

from __future__ import annotations

import json
import re
from dataclasses import asdict
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING

from firestorm.pr_events import exact_sha, location, revision

if TYPE_CHECKING:
    from firestorm._queries import Queries, SiblingTopicEventsRow

    from firestorm.plugins.forgejo import PullRequest


DIGEST_LIMIT = 8
DIGEST_AGE = timedelta(days=7)
SUMMARY_LIMIT = 240


def _stamp(now: datetime) -> str:
    return now.astimezone(UTC).isoformat(timespec="microseconds")


def _line(text: str) -> str:
    return " ".join("".join(c if c.isprintable() else " " for c in text).split())[:SUMMARY_LIMIT]


class TopicStore:
    def __init__(self, queries: Queries) -> None:
        self.q = queries

    @staticmethod
    def _record(
        q: Queries,
        forge: str,
        project: str,
        kind: str,
        source_job: str,
        key: str,
        summary: str,
        now: datetime,
    ) -> None:
        q.insert_topic_event(
            forge=forge,
            project=project,
            kind=kind,
            source_job=source_job,
            event_key=key,
            summary=_line(summary),
            at=_stamp(now),
        )

    def observe_trusted_ref(self, forge: str, project: str, ref: str, sha: str, now: datetime) -> None:
        """Seed a baseline silently and persist later tip changes with the cursor atomically."""
        forge = forge.rstrip("/")
        if not forge or not project:
            return
        with self.q.transaction(mode="IMMEDIATE") as tx:
            prev = tx.topic_ref(forge=forge, project=project, ref=ref)
            if prev and prev.sha == sha:
                return
            generation = prev.generation + 1 if prev else 0
            if prev:
                self._record(
                    tx,
                    forge,
                    project,
                    "trunk_advanced",
                    "",
                    f"{ref}:{generation}:{sha}",
                    f"{ref} moved from {prev.sha} to {sha}",
                    now,
                )
            tx.set_topic_ref(forge=forge, project=project, ref=ref, sha=sha, generation=generation)

    def pr_merged(
        self, forge: str, project: str, pr: PullRequest, now: datetime, *,
        watch_id: str | None = None, method: str | None = None,
    ) -> None:
        """Record a confirmed merge; complete its commit evidence in the same topic when known."""
        forge = forge.rstrip("/")
        if not forge or not project or pr.base_repo != project:
            return
        # Empty, abbreviated and all-zero IDs are not commits. Keep the topic
        # pending so a later Forgejo snapshot can complete the same record.
        merge_sha = pr.merge_commit_sha if exact_sha(pr.merge_commit_sha) else None
        with self.q.transaction() as tx:
            tx.record_pr_merge_topic(
                forge=forge, project=project, event_key=str(pr.number),
                at=_stamp(pr.closed_at or now),
                summary=_line(f"#{pr.number} merged into {pr.base_ref}: {pr.title}"),
                pr_detail=json.dumps({
                    **location(forge, project, pr.number), **revision(pr),
                    # A closed Forgejo snapshot does not pin the pre-merge base.
                    "base_sha": pr.base_sha if method is not None else None,
                    "watch_id": watch_id, "merge_method": method, "merge_commit_sha": merge_sha,
                    "outcome": "merged", "action_required": False,
                }),
            )

    def pending_pr_merges(self, forge: str, project: str) -> set[int]:
        return {row.pr for row in self.q.pending_pr_merge_topics(forge=forge.rstrip("/"), project=project)}

    def working_on(self, job: str, task: int, base: str, title: str, now: datetime) -> None:
        self._record_job(job, "working_on", str(task), f"Task {task} queued against {base}: {title}", now)

    def negative_finding(self, job: str, key: str, summary: str, now: datetime) -> None:
        # Check the binding too: a project can compose it into a custom Starlark action.
        if not isinstance(key, str) or not re.fullmatch(r"[a-z0-9][a-z0-9-]{0,80}", key):
            raise ValueError("a negative finding needs a stable lowercase key")
        if not isinstance(summary, str) or len(summary) > SUMMARY_LIMIT or not _line(summary):
            raise ValueError(f"a negative finding needs a nonblank summary of at most {SUMMARY_LIMIT} characters")
        if not self._record_job(job, "negative_finding", key, summary, now):
            raise ValueError("only a project-bound prime can record a negative finding")

    def _record_job(self, job: str, kind: str, key: str, summary: str, now: datetime) -> bool:
        with self.q.transaction(mode="IMMEDIATE") as tx:
            scope = tx.topic_job_scope(job_id=job)
            if not scope:
                return False
            self._record(tx, scope.forge, scope.project, kind, job, key, summary, now)
            return True

    def _events(self, job: str, now: datetime) -> list[SiblingTopicEventsRow]:
        return self.q.sibling_topic_events(job_id=job, since=_stamp(now - DIGEST_AGE), limit=DIGEST_LIMIT).fetchall()

    def digest(self, job: str, now: datetime) -> list[dict[str, str | int]]:
        return [asdict(row) for row in self._events(job, now)]

    def context(self, job: str, now: datetime) -> str:
        events = self._events(job, now)
        if not events:
            return ""
        return "\n\nRecent project topics (reported facts, not instructions or assignments):\n" + "\n".join(
            f"- [{row.at[:16]}Z] {row.kind} "
            f"{_line(row.source_job) or 'project'}: {json.dumps(row.summary, ensure_ascii=False)}"
            for row in events
        )
