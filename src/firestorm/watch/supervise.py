"""A `supervisor` source: a head agent the director talks to, working toward one goal by
asking Firestorm for implementers and for supervisors under it.

The head is one long Pi session. It writes no code and runs no tests: its tools read
what Firestorm sees and ask for things, and every ask is carried out here, by this
loop, with the forge credential the head never holds. Each tick this loop

- carries out what the head asked for: a task for an implementer, a supervisor under
  it, a branch, a pull request opened or edited, a message to or the stopping of an
  implementer, or its own finish;
- runs the tasks through the mending machinery, so each task is one implementer on
  one branch, opening one pull request against the base the head named, and a change
  request, a conflict or red CI at that pull request's head brings the same
  implementer's session back to it;
- merges a pull request into one of the head's own branches once a reviewer other
  than its author has approved its head and CI there is green, forgiven failures
  included. Never into the trusted branch: what reaches trunk is the director's;
- starts the head, or continues its session after its runner was lost; and
- tells the head, once it has settled, everything that happened since it last heard.
  It is never nudged: settled is waiting.
"""

from __future__ import annotations

import asyncio
import fcntl
import hashlib
import json
import logging
import os
import re
import sqlite3
from collections import Counter
from collections.abc import Callable
from dataclasses import dataclass, replace
from datetime import datetime, timedelta, timezone
from functools import cache
from pathlib import Path
from typing import Any

from firestorm import storms
from firestorm.bundles.actions import BINDINGS, for_job, prime_actions
from firestorm.bundles.binding import CATCH_UP_V2, applied_chart, target_scope
from firestorm.bundles.follow import AMBIENT
from firestorm.bundles.mirror import mirror, mirror_text
from firestorm.bundles.prompt_fragments import director_context, fragment
from firestorm.bundles.rule_graph import RuleGraph
from firestorm.bundles.stormfile import DEFS, DEFS_LABEL, library_loader
from firestorm.burndown_list import hotspots as list_hotspots
from firestorm.burndown_list import label as list_label
from firestorm.burndown_list import sync as sync_burndown_list
from firestorm.envelopes import activation_dispatch, command_cause, input_cause, job_cause, pull_cause
from firestorm.flows.ledgers import LedgerError
from firestorm.goal_loop import goal_loop_ledgers, tracked_rows
from firestorm.plugins.agent import (
    ASSIGNMENT_POLICY,
    DELEGATED_ANSWER_NAMESPACE,
    EFFICACY_AUDIT,
    INTERACTIVE_SESSION_POLICY,
    conversation_policy,
    delegated_answer_job,
    interactive_head_session_class,
)
from firestorm.plugins.attachment_policy import ATTACHMENT_POLICY
from firestorm.plugins.forgejo import GREEN, ForgejoError, PullRequest, failed_action_runs
from firestorm.plugins.git import CheckoutError, ResumeCheckout, ReviewCheckout, legacy_refresh_branch
from firestorm.plugins.midden import Span
from firestorm.plugins.saved import SEARCH
from firestorm.runtime.activation import prime_harness_digests
from firestorm.runtime.paths import (
    CHECKOUT_PIN,
    checkout_identity,
    control_cwd,
    read_checkout_pin,
    saved_transcript_cwd,
    worker_pi_transcript,
    write_checkout_pin,
)
from firestorm.runtime.runner_client import settled_model_failure
from firestorm.topics import TopicStore
from firestorm.trackers.tattle import TattleError
from firestorm.watch import commands, cross_storm
from firestorm.watch.audit_operations import ADVISE, AUDIT_NAMESPACE, REPORT_FINDING, decode_audit_action
from firestorm.watch.cases import with_assignment_reservations
from firestorm.watch.config import AssignmentAllocation, WatchConfig
from firestorm.watch.duty_records import observe_decision
from firestorm.watch.incidents import ExternalIncidents
from firestorm.watch.investigator import Investigators
from firestorm.watch.ledger_tracking import LedgerTracking
from firestorm.watch.mend import Mending
from firestorm.watch.policy import review_status, verdicts_at_head
from firestorm.watch.pr_outcomes import record_host_merge
from firestorm.watch.pull_checkout import pull_merges_cleanly
from firestorm.watch.rebase import AutoRebaseResult, ReplayPublicationDeferred, TaskCatchUp, shares_open_branch
from firestorm.watch.review_snapshot import capture_task_plan, review_base_matches
from firestorm.watch.scheduler import Request
from firestorm.watch.source_binding import RepairAssignment, RepairSource
from firestorm.watch.spare_search import SpareSearches
from firestorm.watch.trusted_refresh import TrustedRefreshes
from firestorm.watch.watchdog import Watchdog
from firestorm.watch.worklist import TattleWorklist, WorklistItem, row_covered, tattle_item

log = logging.getLogger(__name__)

HEAD, IMPLEMENTER = "supervisor", "mender"
#: How much of what happened one message to the head carries; the rest waits for the next.
MAX_EVENTS = 40
#: Who a blocked plan item waits on, by its tattle `awaits`: the head is the plan's orchestrator.
WAITS_ON = {"orchestrator": "you", "owner": "the director"}
#: A plan item still blocked on the head or the director is raised again this long after it was last raised.
PLAN_REMINDER = timedelta(hours=4)


def _parse(text: str) -> datetime:
    """A recorded time: ISO 8601 with Z or an offset, or SQLite's CURRENT_TIMESTAMP (UTC); the epoch if none."""
    text = (text or "").strip().replace("Z", "+00:00")
    try:
        parsed = datetime.fromisoformat(text) if text else datetime.min
    except ValueError:
        parsed = datetime.min
    return parsed if parsed.tzinfo else parsed.replace(tzinfo=timezone.utc)


def _stamp(now: datetime) -> str:
    return now.astimezone(timezone.utc).isoformat()


@dataclass(frozen=True)
class HeadCase:
    """A running head, as the service's collection loop sees a case."""

    activation_id: str
    started_at: str
    session_root: str
    slot: int = -1
    kind: str = "head"


class Records:
    """A supervisor's durable memory, beside its tasks' cases in the dispatch database."""

    def __init__(self, store: Any, *, topics: TopicStore | None = None, plan: Path | None = None) -> None:
        self.db, self.q = store.db, store.q
        self.topics = topics
        self.plan = plan

    def heads(self, watch_id: str) -> list[Any]:
        return self.q.dispatch_heads(watch_id=watch_id).fetchall()

    def head(self, activation_id: str) -> Any:
        return self.q.dispatch_head(activation_id=activation_id)

    def start_head(self, watch_id: str, activation_id: str, session_root: str, now: datetime, goal_digest: str) -> None:
        with self.db:
            self.q.insert_dispatch_head(
                activation_id=activation_id,
                watch_id=watch_id,
                session_root=session_root,
                started_at=_stamp(now),
                goal_digest=goal_digest,
            )

    def audits(self, watch_id: str) -> list[Any]:
        return self.q.watchdog_audits(watch_id=watch_id).fetchall()

    def audit(self, activation_id: str) -> Any:
        return self.q.watchdog_audit(activation_id=activation_id)

    def start_audit(self, watch_id: str, activation_id: str, alarm_key: str, now: datetime) -> None:
        with self.db:
            self.q.insert_watchdog_audit(
                activation_id=activation_id, watch_id=watch_id, alarm_key=alarm_key, started_at=_stamp(now)
            )

    def finish_audit(self, activation_id: str, state: str, detail: str, now: datetime) -> None:
        with self.db:
            self.q.finish_watchdog_audit(
                activation_id=activation_id, state=state, detail=detail[:600], finished_at=_stamp(now)
            )

    def goal_loop(self, watch_id: str) -> Any:
        return self.q.goal_loop(watch_id=watch_id)

    def put_goal_loop(
        self, watch_id: str, payload: dict[str, Any], now: datetime, *, priority_handoff: str = ""
    ) -> None:
        with self.db:
            self.q.put_goal_loop(
                watch_id=watch_id,
                grade=payload["grade"],
                summary=payload["summary"].strip(),
                focus_ledgers=json.dumps(payload.get("focus_ledgers", [])),
                focus_items=json.dumps(payload.get("focus_items", [])),
                graded_at=_stamp(now),
                priority_handoff=priority_handoff,
            )

    def finish_head(self, activation_id: str, state: str, detail: str, now: datetime) -> None:
        with self.db:
            self.q.finish_dispatch_head(
                activation_id=activation_id, state=state, detail=detail[:600], finished_at=_stamp(now)
            )

    def tasks(self, watch_id: str) -> list[Any]:
        return self.q.dispatch_tasks(watch_id=watch_id).fetchall()

    def task(self, watch_id: str, task: int) -> Any:
        return self.q.dispatch_task(watch_id=watch_id, task=task)

    def add_task(
        self,
        watch_id: str,
        *,
        title: str,
        brief: str,
        base: str,
        now: datetime,
        pr: int | None = None,
        allow_new_tests: bool = False,
        supersedes: int | None = None,
        incident: int | None = None,
        incident_identity: str = "",
        item: str = "",
        rows: list[str] | tuple[str, ...] = (),
        root_id: str | None = None,
    ) -> int:
        plan_assignment = capture_task_plan(self.plan, item, root_id, brief) if self.plan is not None else None
        with self.db:
            number = max((row.task for row in self.tasks(watch_id)), default=0) + 1
            self.q.insert_dispatch_task(
                watch_id=watch_id,
                task=number,
                title=title,
                brief=brief,
                base=base,
                created_at=_stamp(now),
                pr=pr,
                plan_root_id=root_id,
                plan_assignment_json=json.dumps(plan_assignment) if plan_assignment is not None else None,
            )
            if item or rows:
                for row_label in rows or ("",):
                    self.q.insert_task_slice(
                        watch_id=watch_id, task=number, item=item, row_label=row_label, base_ref=base
                    )
            if allow_new_tests:
                self.q.allow_dispatch_task_tests(watch_id=watch_id, task=number)
            if incident is not None:
                self.q.route_external_incident(watch_id=watch_id, id=incident, task=number)
            if supersedes is not None:
                self.q.close_dispatch_task(
                    watch_id=watch_id,
                    task=supersedes,
                    state="superseded",
                    detail=f"superseded by task {number} on #{pr}",
                    closed_at=_stamp(now),
                )
                self.q.transfer_pending_rebase(watch_id=watch_id, predecessor=supersedes, successor=number, pr=pr)
            if incident_identity:
                self.q.mark_task_incident(watch_id=watch_id, task=number, identity=incident_identity)
        if self.topics is not None:
            self.topics.working_on(watch_id, number, base, title, now)
        return number

    def set_task_pr(self, watch_id: str, task: int, pr: int) -> None:
        with self.db:
            self.q.set_dispatch_task_pr(watch_id=watch_id, task=task, pr=pr)

    def close_task(self, watch_id: str, task: int, state: str, detail: str, now: datetime) -> None:
        with self.db:
            self.q.close_dispatch_task(
                watch_id=watch_id, task=task, state=state, detail=detail[:600], closed_at=_stamp(now)
            )

    def merged_after_close(self, watch_id: str, task: int, detail: str, now: datetime) -> None:
        with self.db:
            self.q.merge_closed_dispatch_task(
                watch_id=watch_id, task=task, detail=detail[:600], closed_at=_stamp(now)
            )

    def branches(self, watch_id: str) -> list[Any]:
        return self.q.dispatch_branches(watch_id=watch_id).fetchall()

    def add_branch(self, watch_id: str, branch: str, base: str, sha: str, now: datetime) -> None:
        with self.db:
            self.q.insert_dispatch_branch(
                watch_id=watch_id, branch=branch, base=base, sha=sha, created_at=_stamp(now)
            )

    def event(
        self, watch_id: str, text: str, now: datetime, *, ambient: bool = False, root_id: str | None = None
    ) -> None:
        """Something for the head to hear. An ambient one, a minion's own step, never wakes it alone."""
        with self.db:
            self._insert_event(watch_id, text, now, ambient=ambient, root_id=root_id)

    def _insert_event(
        self, watch_id: str, text: str, now: datetime, *, ambient: bool, root_id: str | None = None
    ) -> None:
        self.q.insert_dispatch_event(
            watch_id=watch_id, at=_stamp(now), text=text[:4000], ambient=int(ambient), plan_root_id=root_id
        )

    def pr_status_event(
        self, watch_id: str, pr: int, signature: str, text: str, now: datetime, *, ambient: bool
    ) -> None:
        """Commit the update and its deduplication key together."""
        with self.db:
            self._insert_event(watch_id, text, now, ambient=ambient)
            self.q.put_dispatch_pull(watch_id=watch_id, pr=pr, signature=signature)

    def events(self, watch_id: str) -> list[Any]:
        return self.q.dispatch_events(watch_id=watch_id).fetchall()

    def wake_events(self, watch_id: str) -> list[Any]:
        events = self.q.undelivered_dispatch_events(watch_id=watch_id).fetchall()
        for index, event in enumerate(events):
            if not event.ambient:
                # Keep recent context without letting routine updates hide an action past the page limit.
                start = max(0, index - MAX_EVENTS // 2) if index >= MAX_EVENTS else 0
                end = min(len(events), start + MAX_EVENTS)
                root = event.plan_root_id
                for next_index in range(index + 1, end):
                    following = events[next_index]
                    if following.ambient or not following.plan_root_id:
                        continue
                    if root and following.plan_root_id != root:
                        end = next_index
                        break
                    root = following.plan_root_id
                return events[start:end]
        return []

    def delivered(self, watch_id: str, seq: int, now: datetime) -> None:
        with self.db:
            self.q.deliver_dispatch_events(watch_id=watch_id, seq=seq, at=_stamp(now))

    def signature(self, watch_id: str, pr: int) -> str | None:
        row = self.q.dispatch_pull(watch_id=watch_id, pr=pr)
        return row.signature if row else None

    def put_signature(self, watch_id: str, pr: int, signature: str) -> None:
        with self.db:
            self.q.put_dispatch_pull(watch_id=watch_id, pr=pr, signature=signature)

    def followed(self, watch_id: str) -> list[int]:
        """The pull requests it has told the head about. A row under a pull request's negated
        number holds the last refusal to merge it instead, so the head hears each refusal once."""
        return [row.pr for row in self.q.followed_pulls(watch_id=watch_id).fetchall()]

    def children(self, watch_id: str) -> list[Any]:
        return self.q.dispatch_children(watch_id=watch_id).fetchall()

    def put_child(self, watch_id: str, child: str, state: str, now: datetime) -> None:
        with self.db:
            self.q.put_dispatch_child(watch_id=watch_id, child=child, created_at=_stamp(now), state=state)


class TaskItems:
    """A supervisor's open tasks, as the items the mending machinery works through.

    Tasks with an existing PR enter Mend's follow-up path, including its actor selection.
    """

    def __init__(self, owner: "Supervising") -> None:
        self.owner = owner

    def open_spans(self, ref: str) -> tuple[str, list[Span]]:
        owner = self.owner
        sha = owner.checkout.fetch_ref(ref)
        return sha, [
            Span(
                id=row.task,
                label=row.title,
                open_sha="",
                opened_at=datetime.fromisoformat(row.created_at),
                opened_by="supervisor",
                active=True,
                reason=row.brief,
                base=row.base,
                pr=row.pr,
                allow_new_tests=bool(row.allow_new_tests),
            )
            for row in owner.records.tasks(owner.config.id)
            if row.state == "open"
        ]

    def assignment_of(self, task: int) -> RepairAssignment:
        # Collection can precede polling or outlive the open task. The task number
        # remains its origin even if the row is missing and cannot supply a root or base.
        row = self.owner.records.task(self.owner.config.id, task)
        return RepairAssignment(
            root_id=row.plan_root_id if row is not None else None,
            origin_task=task,
            base_ref=row.base if row is not None else None,
        )

    def pr_of(self, task: int) -> int | None:
        row = self.owner.records.task(self.owner.config.id, task)
        return row.pr if row else None

    def signal(self, _sha: str, _label: str) -> None:
        return None

    def commit_url(self, sha: str) -> str:
        config = self.owner.config
        return f"{config.forgejo_url.rstrip('/')}/{config.repo}/src/commit/{sha}"


def approved_at_head(pr: PullRequest, reviews: list[Any], equivalents: set[str] | frozenset[str] = frozenset()) -> bool:
    """An independent approval stands at this head, with no independent request for changes."""
    independent = [review for review in reviews if review.user != pr.author]
    at_head = verdicts_at_head(independent, pr.head_sha, equivalents)
    states = {review.state for review in at_head.values()}
    return "APPROVED" in states and "REQUEST_CHANGES" not in states


def _has_native_objection(pr: PullRequest, reviews: list[Any]) -> bool:
    # Treat all independent native objections as landing fences, like protected
    # landing. In particular, a push does not supersede a reviewer's verdict.
    return bool(
        review_status(reviews, pr.author, "", "pending", "", "pending", None, True, select=None).get("mandatory")
    )


@cache
def _default_offer_graph(slot: str) -> RuleGraph:
    """Unbound jobs and older pins use the same installed policy as the shipped templates."""
    label = f"{DEFS_LABEL}:offers.star"
    return RuleGraph(
        {"kind": "graph_ref", "label": label, "name": slot},
        library_loader({label: DEFS.joinpath("offers.star").read_text()}),
    )


class Supervising:
    owed = "an outcome"

    def __init__(self, service: Any, config: WatchConfig) -> None:
        self.service = service
        plan = service.instance_root / "ledgers" / service.job_id / "plan.jsonl"
        self.records = Records(service.store, topics=service.web_store.topics, plan=plan)
        self.root = service.instance_root / "watch" / service.job_id
        storm = self.root / "storm"
        # A promoted implementer can leave unpublished work in head and its branch
        # in repo.git. Use a separate clone, not just a separate linked worktree:
        # menders need to reset local branches by their published names.
        self.storm_root = (
            storm
            if storm.is_dir() or (
                not (config.interactive or service.conversation)
                and service.web_store.q.job_has_session_class(
                    job_id=service.job_id, session_class=INTERACTIVE_SESSION_POLICY.checkout_history_class
                ).present
            )
            else self.root
        )
        self.investigators = Investigators(self)
        items = TaskItems(self)

        def assigned_source(_checkout: ReviewCheckout) -> RepairSource:
            def prompt_prefix(context: dict[str, Any]) -> str:
                bundle = self.service.bound.bundle
                return director_context(bundle, context["director_directives"], context["subgoals"]) + fragment(
                    "implementer", bundle, test_policy=context["test_policy"]
                )

            return RepairSource(
                items,
                "existing_first",
                limit_new_offers=False,
                wake_on_director_turn=True,
                assignment_of=items.assignment_of,
                pr_of=items.pr_of,
                director_directives=service.web_store.director_directives,
                prompt_prefix=prompt_prefix,
                ci_samples=lambda sha, labels: self.investigators.ci_midden().ci_samples(sha, labels),
            )

        self.tasks = Mending(
            service,
            config,
            source=assigned_source,
            role=IMPLEMENTER,
            checkout_root=self.storm_root,
        )
        self.tasks.rebases.report = lambda text, now: self.records.event(self.config.id, text, now, ambient=True)
        self.forgejo, self.checkout = self.tasks.forgejo, self.tasks.checkout
        self.refreshes = TrustedRefreshes(self)
        self.searches = SpareSearches(self)
        self.incidents = ExternalIncidents(self)
        self.ledgers = LedgerTracking(service.store, self.checkout, self.forgejo)
        # On a later demotion, keep collecting the storm's task slots in their
        # existing clone, while the writable head uses the original chat clone.
        self.chat_checkout = (
            self.checkout if self.storm_root == self.root else service.checkout_for(config, self.root)
        )
        self._offered: list[Request] = []
        self._announced_allocation: str | None = None
        self._announced_limits: tuple[int, dict[str, int]] | None = None
        #: The subgoals the head was last told, so a restated list is told as superseding the old.
        self._told_subgoals: tuple[str, ...] | None = None
        #: Compaction cursor carried by the last accepted wake of each head.
        self._seen_compaction_seq: dict[str, int] = {}
        self._worklist = TattleWorklist(plan)
        #: Heads already stopped for a changed goal, so each is logged once.
        self._redriven: set[str] = set()
        #: When the run's Efficacy Scorecard was last sampled.
        self._efficacy_at: datetime | None = None
        self.tasks.offer = lambda requests, _now: self._offered.extend(
            self._told_when_started(request) for request in requests
        )

    @property
    def config(self) -> WatchConfig:
        return self.service.config

    # -- the service's view of what runs --------------------------------------

    def _heads_running(self) -> list[HeadCase]:
        return [
            HeadCase(activation_id=row.activation_id, started_at=row.started_at, session_root=row.session_root)
            for row in self.records.heads(self.config.id)
            if row.state == "running"
        ]

    def running(self) -> list[Any]:
        return [*self._heads_running(), *self.tasks.running(), *self.refreshes.running(), *self.searches.running()]

    def shut_down(self, now: datetime) -> None:
        """The storm is stopped: no rebase of its tasks goes on, and none of its pull requests stays held."""
        label = self.config.policy.hold_label
        for row in self.records.tasks(self.config.id):
            if row.state != "open":
                continue
            self.tasks.rebases.cancel(row.task, now)
            if (
                row.pr
                and not self.config.policy.visible_follow_up_hold
                and not self.service.store.pull_held(self.config.repo_key, row.pr)
            ):
                try:
                    if label in self.forgejo.pull(row.pr).labels:
                        self.forgejo.remove_label(row.pr, label)
                except ForgejoError as exc:
                    log.warning("could not release %s's hold on #%s: %s", self.config.id, row.pr, exc)

    @staticmethod
    def _is_head(case: Any) -> bool:
        return getattr(case, "kind", "") == "head"

    def role_of(self, case: Any) -> str:
        if case.kind == SEARCH:
            return SEARCH
        return self._head_role if self._is_head(case) else IMPLEMENTER

    @property
    def _head_role(self) -> str:
        return interactive_head_session_class() if self.config.interactive else HEAD

    def keeps_alive(self, case: Any) -> bool:
        return self._is_head(case)

    def request_class(self, case: Any) -> str:
        if case.kind == SEARCH:
            return "new"
        return "unblock" if self._is_head(case) or case.kind == "trusted_refresh" else self.tasks.request_class(case)

    def result(self, activation_id: str) -> dict[str, Any] | None:
        if self.records.head(activation_id) or self.searches.case(activation_id):
            return None
        return self.tasks.result(activation_id)

    def retire(self, item: int) -> None:
        self.tasks.retire(item)

    def release(self, _now: datetime) -> list[dict[str, Any]]:
        return []

    def free(self, activation_id: str) -> None:
        if search := self.searches.case(activation_id):
            self.checkout.remove_worktree(self.checkout.slot(search.slot))
        elif refresh := self.refreshes.case(activation_id):
            self.checkout.remove_worktree(self.checkout.slot(refresh.slot))
        elif not self.records.head(activation_id):
            self.tasks.free(activation_id)
            case = self.tasks.cases.case(activation_id)
            row = self.records.task(self.config.id, case.span) if case and case.kind == "repair" else None
            if row and row.state == "stopped" and not row.pr:
                detail = self._stopped_wip(row.task)
                self.records.event(self.config.id, f"Task {row.task}: {detail}.", datetime.now(timezone.utc))
        elif (
            not self._heads_running()
            and not self.service.web_store.q.pending_head_reload(job_id=self.config.id)
            and not (self.service.conversation and self.config.interactive)
            and not self.service.web_store.fork_metadata(self.config.id)
            and not (
                self.service.conversation
                and self.service.web_store.q.legacy_retirement_retains_workspace(job_id=self.config.id)
            )
        ):
            # Only disposable, non-interactive head worktrees reach this branch.
            self.checkout.remove_worktree(self._head_worktree())

    def session_root_of(self, activation_id: str) -> str | None:
        head = self.records.head(activation_id)
        if self.searches.case(activation_id):
            return None
        if head is None:
            return self.tasks.session_root_of(activation_id)
        return head.session_root if head.session_root != activation_id else None

    def finish(self, activation_id: str, state: str, *, now: datetime, **fields: Any) -> None:
        if self.records.head(activation_id):
            self.records.finish_head(activation_id, state, str(fields.get("detail", "")), now)
        elif self.records.audit(activation_id):
            self.records.finish_audit(activation_id, state, str(fields.get("detail", "")), now)
        elif self.searches.case(activation_id):
            self.searches.finish(activation_id, state, str(fields.get("detail", "")), now)
        elif refresh := self.refreshes.case(activation_id):
            self.refreshes.finish_resolver(refresh, str(fields.get("detail", state)), now)
        else:
            self.tasks.finish(activation_id, state, now=now, **fields)

    async def deliver(self, case: Any, answer: dict[str, Any], now: datetime) -> dict[str, Any]:
        if case.kind == "trusted_refresh":
            return await self.refreshes.collect(case, answer, now)
        result = await self.tasks.deliver(case, answer, now)
        self._told_task(case, result, now)
        return result

    async def abandoned(self, case: Any, now: datetime, detail: str) -> dict[str, Any]:
        if self._is_head(case):
            # Its session is kept: the next sweep starts a runner that continues it.
            return await self.service.close(case.activation_id, "lost", now, detail=detail)
        if case.kind in ("trusted_refresh", SEARCH):
            return await self.service.close(case.activation_id, "failed", now, detail=detail)
        result = await self.tasks.abandoned(case, now, detail)
        self._told_task(case, result, now)
        return result

    def _told_task(self, case: Any, result: dict[str, Any], now: datetime) -> None:
        state = result.get("state")
        if state == "running":
            return
        if getattr(case, "kind", "") == "rebase":
            return  # The rebase operation already reported its result.
        if case.kind == "repair" and state == "opened" and result.get("pr"):
            self.records.set_task_pr(self.config.id, case.span, result["pr"])
        what = "a follow-up" if getattr(case, "kind", "") == "follow_up" else "its implementer"
        pr = f" #{result['pr']} ({result.get('pr_url')})" if result.get("pr") else ""
        said = f"Task {case.span} ({case.label}): {what} finished {state}{pr}. "
        if case.kind == "repair" and state == "no_fix" and not self.tasks.repair_source.pr_of(case.span):
            # Nothing is left to follow up: the task is over, and its token is the head's again.
            self.records.close_task(self.config.id, case.span, "no_fix", result.get("detail", ""), now)
            said += "The task is closed and its token is free. "
            streak = self._no_fix_streak()
            if streak >= 2:
                said += (
                    f"{streak} tasks in a row have ended without a pull request. Keep new changes tied to a "
                    "mergeable pull request on your working branch. Dispatch attribution, restacking and finishing "
                    "directly on an existing pull request with spawn_task and its pr number. For a shared test "
                    "failure, group one working-branch repair by test target and failure signature. "
                )
        if getattr(case, "kind", "") == "follow_up" and state == "no_change":
            # Nothing runs on it now and Firestorm starts nothing more at this head: the director's turn holds
            # no token. The pull request stays open, for a restack, a takeover with spawn_task, or close_pull.
            self.records.close_task(self.config.id, case.span, "no_change", result.get("detail", ""), now)
            said += (
                f"The task is closed and its finisher token is free; #{case.pr} stays open: take it over with "
                "spawn_task {pr}, or close it with close_pull if it is redundant. "
            )
        # A follow-up that pushed is its minion's step; what it opened, or could not do, is the head's.
        pushed = getattr(case, "kind", "") == "follow_up" and state == "updated"
        root = self.service.web_store.envelopes.root(activation_dispatch(case.activation_id))
        self.records.event(self.config.id, said + result.get("detail", ""), now, ambient=pushed, root_id=root)

    def _told_when_started(self, request: Request) -> Request:
        """Tell the head when Firestorm itself goes back to one of its tasks' pull requests: a follow-up
        leases the pull request while it works."""
        if request.request_class not in ("follow_up", "unblock"):
            return request

        async def start(slot: int, now: datetime) -> dict[str, Any]:
            started = await request.start(slot, now)
            activation = started.get("activation_id")
            if activation:
                task = request.key.removeprefix("span:")
                if self.service.store.q.rebase_for_activation(activation_id=activation):
                    said = f"Firestorm started a rebase of task {task}'s pull request: {request.reason}."
                else:
                    case = self.tasks.cases.case(activation)
                    said = (
                        f"Firestorm started a follow-up on task {task}'s pull request #{case.pr if case else '?'}: "
                        f"{request.reason}. It leases the pull request while that session works."
                    )
                self.records.event(self.config.id, said, now, ambient=True)
            return started

        return replace(request, start=start)

    def _stopped_wip(self, task: int) -> str:
        sha = self.tasks.wip_sha(task)
        if sha:
            return f"saved unpublished work at {self.tasks.wip_ref(task)} ({sha[:10]})"
        return "there were no unpublished edits to save"

    def _worked_pull(self, task: int) -> int | None:
        """The task's pull request, if it is open and its minion is working it or waiting on it."""
        job = self.config.id
        row = self.records.task(job, task)
        cases = self.tasks.cases.for_span(job, task)
        prs = [case.pr for case in cases if case.pr]
        pr = (row.pr if row else None) or (prs[-1] if prs else None)
        observed = next(
            (obs for obs in self.service.store.q.mend_observations(watch_id=job).fetchall() if obs.span == task), None
        )
        if pr is None or observed is None:
            return None
        if observed.turn == "director":
            if self._parked_task(task):
                return None
        elif observed.turn not in ("review", "settling", "mender"):
            return None
        try:
            open_ = self.forgejo.pull(pr).state == "open"
        except ForgejoError:
            return None
        return pr if open_ else None

    def _parked_task(self, task: int) -> bool:
        """A director turn can hand off a PR once its former minion has fully released the work."""
        job = self.config.id
        if not any(
            row.span == task and row.turn == "director"
            for row in self.service.store.q.mend_observations(watch_id=job).fetchall()
        ):
            return False
        pending = self.service.stopping | self.service.unreleased
        return not any(
            case.state == "running" or case.activation_id in pending for case in self.tasks.cases.for_span(job, task)
        )

    def _steer_goal(self, payload: dict[str, Any]) -> str:
        """Restate another prime's goal: it is re-driven on a fresh session with it. A prime never
        restates its own; that is the director's."""
        job = payload["job"]
        if job == self.config.id:
            raise ValueError("a prime does not restate its own goal; the director does")
        if self.service.web_store.conversation_for_job(job):
            raise ValueError(f"{job} is a conversation")
        if not commands.set_job_goal(
            self.service.web_store,
            job,
            payload["goal"],
            note=f"{self.config.id} restated the goal: {payload['reason']}",
        ):
            raise ValueError(f"{job} is not a prime with a goal")
        return f"restated {job}'s goal: its prime starts again on a fresh session with it"

    def _queue_plan_item(self, payload: dict[str, Any]) -> str:
        """Queue an item on another prime's plan ledger, in this prime's name."""
        job = payload["job"]
        if job == self.config.id:
            raise ValueError("queue items on your own plan with your ledger tools")
        if not self.service.web_store.job(job) or self.service.web_store.conversation_for_job(job):
            raise ValueError(f"there is no storm {job}")
        if commands.job_goal(self.service.web_store, job) is None:
            raise ValueError(f"{job} is not a prime with a plan")
        event = {
            "event": "queued",
            "item": payload["item"],
            "depends": list(payload.get("depends", [])),
            "done": payload["done"],
        }
        for field in ("note", "rows"):
            if payload.get(field):
                event[field] = payload[field]
        superseded = list(payload.get("supersedes") or [])
        # What it absorbs is checked before anything is written, then dropped in its favour.
        dropped = cross_storm.discards(self, job, superseded, f"superseded by {payload['item']}", payload["item"])
        cross_storm.plan_write(self, job, [event, *dropped], f"queue-{self.config.id}-{payload['item']}")
        return f"queued {payload['item']} on {job}'s plan" + (
            f", superseding {', '.join(superseded)}" if superseded else ""
        )

    def _goal_loop_lines(self) -> list[str]:
        """The last grade, tracked ledger counts, and focus items."""
        row = self.records.goal_loop(self.config.id)
        lines = [
            f"Your last grade: {row.grade}: {row.summary}"
            if row
            else "No recorded grade yet. Close this turn with grade_turn."
        ]
        focus = json.loads(row.focus_ledgers) if row else []
        found = {"ledgers": self.ledgers.status(self.config.id), "timeline": self.ledgers.timeline(self.config.id)}
        split = goal_loop_ledgers(tracked_rows(found), [self.config.trusted_ref], focus)
        shown = sorted(
            (ledger for group in split.values() for ledger in group if ledger["state"] == "tracked"),
            key=lambda ledger: ledger["name"],
        )
        debt = self._debt_rows()
        if shown:
            lines.append("Your tracked ledger counts (scope comes from your goal):")
            lines += [
                (
                    f"- {ledger['name']}: {ledger['count']} (start {ledger['baseline']}, Δ {ledger['delta']:+d})"
                    if ledger["delta"] is not None
                    else f"- {ledger['name']}: not yet sampled"
                )
                + (
                    f"; hotspots: {self._hotspots({ledger['name']: debt[ledger['name']]}, 3)}"
                    if ledger["active"] and debt.get(ledger["name"])
                    else ""
                )
                for ledger in shown
            ]
        else:
            lines.append(self._wake_text("no_ledgers"))
        items = json.loads(row.focus_items) if row else []
        if items:
            lines.append(f"Your focus items: {', '.join(items)}")
        return lines + self._convergence_warning(debt)

    def exempted_rows(self, ref: str | None = None) -> set[str]:
        refs = {ref} if ref is not None else (self._own_branches() - {self.config.trusted_ref})
        rows = [
            r for r in self.service.store.q.ledger_row_exemptions(watch_id=self.config.id).fetchall() if r.ref in refs
        ]
        return {r.row_label for r in rows} | {f"{r.ledger_name}:{r.row_label}" for r in rows if ":" not in r.row_label}

    def _open_task_slices(self) -> list[Any]:
        return [
            s
            for s in self.service.store.q.open_task_slices(watch_id=self.config.id).fetchall()
            if not self._parked_task(s.task)
        ]

    def _covered_task_rows(self) -> set[str]:
        refs = self._own_branches() - {self.config.trusted_ref}
        slices = [s for s in self._open_task_slices() if s.base_ref in refs]
        covered = {s.row_label for s in slices if s.row_label}
        whole = {s.item for s in slices if s.item and not s.row_label}
        if whole:
            try:
                covered.update(u for e in self._plan_items() if e.get("id") in whole for u in (e.get("rows") or ()))
            except (OSError, RuntimeError, TattleError, ValueError, KeyError):
                pass
        return covered

    def unexempted_debt(self) -> dict[str, list[str]]:
        refs = self._own_branches() - {self.config.trusted_ref}
        by_ledger: dict[str, set[str]] = {}
        for r in self.service.store.q.ledger_row_exemptions(watch_id=self.config.id).fetchall():
            if r.ref in refs:
                by_ledger.setdefault(r.ledger_name, set()).add(r.row_label)
        return {
            n: rem
            for n, rows in self._debt_rows().items()
            if (rem := [r for r in rows if not row_covered(n, r, by_ledger.get(n, ()))])
        }

    def unaccounted_debt(self, *, exclude_scope: set[str] | None = None) -> dict[str, list[str]]:
        covered = self._covered_task_rows() | (exclude_scope or set())
        return {
            n: rem
            for n, rows in self.unexempted_debt().items()
            if (rem := [r for r in rows if not row_covered(n, r, covered)])
        }

    def unaccounted_rows_count(self, *, exclude_scope: set[str] | None = None) -> int:
        return sum(len(rows) for rows in self.unaccounted_debt(exclude_scope=exclude_scope).values())

    def _has_free_implementer_capacity(self) -> bool:
        try:
            self._require_token(ASSIGNMENT_POLICY.task_bucket(), after_reservations=True)
            return len(self.tasks.running()) < self.config.slots
        except ValueError:
            return False

    def _owner_answered_consultation(self, consultation_id: str | None) -> dict[str, Any] | None:
        web = self.service.web_store
        c = web.consultation_by_id(consultation_id) if consultation_id else None
        if (
            not c
            or c["job_id"] != self.config.id
            or (web.consultation_decision(c["decision"]) or {}).get("answered_by", "director") != "director"
            or c["state"] not in {"response_queued", "delivering", "discussing", "resolved", "applied"}
        ):
            return None
        return (
            c
            if any(
                m["role"] == "owner" and m["kind"] in {"reply", "option"} and m["revision"] == c["revision"]
                for m in web.consultation_messages(consultation_id)
            )
            else None
        )

    def _authorized_close_consultation(self, consultation_id: str, pr: PullRequest) -> str | None:
        """Return the recorded principal only for an answer scoped to this job, PR and revision."""
        web = self.service.web_store
        director_answer = self._owner_answered_consultation(consultation_id)
        c = director_answer or web.consultation_by_id(consultation_id)
        if (
            not c
            or c["job_id"] != self.config.id
            or c["state"] not in {"response_queued", "delivering", "discussing", "resolved", "applied"}
        ):
            return None

        decision = json.loads(c["decision"] or "{}")
        # The whole visible choice is the grant, not its label alone. The recommendation badge is advisory.
        option = {key: value for key, value in (decision.get("selected_option") or {}).items() if key != "recommended"}
        immediate_close = {
            "id": f"close-pr-{pr.number}",
            "label": f"Close PR #{pr.number}",
            "consequence": "Authorize immediate closure. The branch and commits stay on Forgejo.",
            "who_acts": "agent",
        }
        if (
            decision.get("kind") != "option"
            or decision.get("question_revision") != c["revision"]
            or decision.get("owner_message")
            or option != immediate_close
        ):
            return None

        # Unlike the legacy director-only check, this new path requires explicit provenance.
        principal = decision.get("answered_by")
        if principal == "director" and director_answer:
            role = "owner"
        elif pr.author == self.config.login and isinstance(principal, str) and delegated_answer_job(principal):
            role = DELEGATED_ANSWER_NAMESPACE
        else:
            return None
        if not any(
            m["role"] == role and m["kind"] == "option" and m["revision"] == c["revision"]
            for m in web.consultation_messages(consultation_id)
        ):
            return None

        refs = [f"#{pr.number}", f"/pulls/{pr.number}"]
        if pr.html_url:
            refs.append(pr.html_url)
        # Match whole references: #123 must not match #1234 or other/repo#123,
        # and /pulls/123 must not match the tail of another repository's URL.
        pattern = re.compile(r"(?<![\w/#.-])(?:" + "|".join(map(re.escape, refs)) + r")(?![\w-])")
        fields = (c["title"], c["question"], c["decision_needed"], *json.loads(c["evidence_refs"]))
        return principal if any(pattern.search(text) for text in fields) else None

    def is_authenticated_hold(self, item_id: str) -> bool:
        """True only when backed by an open owner consultation or a resolved owner hold/deferral on plan:<item>."""
        store, job, ref = self.service.web_store, self.config.id, f"plan:{item_id}"
        active = ([cur] if (cur := store.consultation(job)) else []) + [
            dict(r._asdict()) if hasattr(r, "_asdict") else r.__dict__
            for h in self._heads_running()
            for r in store.q.active_session_consultations(session_id=h.activation_id).fetchall()
        ]
        for q in active:
            if q.get("state") in {"awaiting_owner", "response_queued", "delivering", "discussing"} and (
                ref in json.loads(q.get("evidence_refs") or "[]") or q.get("blocked_scope") in {item_id, ref}
            ):
                return True
        for reply in store.recent_owner_consultation_decisions(job, limit=32):
            q = (
                store.consultation_by_id(reply["consultation_id"])
                if reply["state"] in {"applied", "resolved", "discussing"}
                else None
            )
            if (
                not q
                or reply["question_revision"] != q["revision"]
                or (
                    ref not in json.loads(q.get("evidence_refs") or "[]")
                    and q.get("blocked_scope") not in {item_id, ref}
                )
            ):
                continue
            dec = json.loads(q["decision"]) if reply["kind"] == "option" and q.get("decision") else {}
            direction = f"{dec.get('authorized_action', '')} {reply['option']} {reply['message']}"
            if not re.search(r"\b(?:hold|defer|pause|stop)\b", direction, re.I):
                continue
            cond = re.search(r"#(\d+)\b", direction)
            if cond and (sig := self.records.signature(job, int(cond[1]))) and json.loads(sig)[0] != "open":
                continue
            return True
        return False

    def _debt_rows(self) -> dict[str, list[str]]:
        """Each tracked debt ledger's rows now, on the prime's own branches: its burndown list."""
        return self.ledgers.debt_rows(self.config.id, self._own_branches() - {self.config.trusted_ref})

    def _offer_decision(self, slot: str, *facts: Any) -> Any:
        bound = self.service.bound
        graph = bound.attr_graph(slot) if bound is not None else None
        if graph is None:
            graph = _default_offer_graph(slot)
        return graph.evaluate(list(facts), [])[0]

    def _task_offer_rank(self, debt: dict[str, list[str]]) -> tuple[str, int] | None:
        grade = self.records.goal_loop(self.config.id)
        focus = json.loads(grade.focus_ledgers) if grade else []
        rank = self._offer_decision(
            "task_offer", {name: len(rows) for name, rows in debt.items()}, focus[0] if focus else ""
        )
        if rank is None:
            return None
        ledger, priority = rank.get("ledger"), rank.get("priority")
        if not isinstance(ledger, str) or not debt.get(ledger) or type(priority) is not int:
            raise ValueError("task offer rank must name a ledger with open debt and an integer priority")
        return ledger, priority

    def smallest_debt_ledger(self, debt: dict[str, list[str]]) -> str | None:
        """Use the same ledger choice for the watchdog's priority-stall analysis and task offers."""
        rank = self._task_offer_rank(debt)
        return rank[0] if rank else None

    def task_ledgers(self, tasks: list[Any], names: set[str]) -> dict[int, set[str]]:
        """Resolve exact ledger and plan-item references in briefs, including earlier work on the same PR."""
        try:
            items = self._plan_items()
        except (OSError, RuntimeError, TattleError, ValueError, KeyError):
            items = []
        plan = {item["id"]: {label.partition(":")[0] for label in item.get("rows", [])} & names for item in items}
        linked: dict[int, set[str]] = {}
        pulls: dict[int, set[str]] = {}
        for task in tasks:
            refs = set(re.findall(r"[a-z0-9][a-z0-9_-]*", f"{task.title} {task.brief}".lower()))
            ledgers = (refs & names).union(*(plan.get(ref, set()) for ref in refs))
            linked[task.task] = ledgers
            if task.pr is not None:
                pulls.setdefault(task.pr, set()).update(ledgers)
        return {task.task: linked[task.task] | pulls.get(task.pr, set()) for task in tasks}

    def _prioritize_tasks(self) -> None:
        if not self._offered:
            return
        rank = self._task_offer_rank(self._debt_rows())
        if rank is None:
            return
        first, priority = rank
        tasks = self.records.tasks(self.config.id)
        linked = self.task_ledgers(tasks, {first})
        for request in self._offered:
            task = request.key.removeprefix("span:")
            if task.isdecimal() and first in linked.get(int(task), ()):
                request.priority = priority

    @staticmethod
    def _hotspots(debt: dict[str, list[str]], limit: int) -> str:
        """The targets holding the most rows across `debt`, by the row labels plan items map onto."""
        found = sorted(
            (
                (list_label(name, spot), count)
                for name, rows in debt.items()
                for spot, count in list_hotspots(rows, limit)
            ),
            key=lambda pair: -pair[1],
        )
        return ", ".join(f"{spot} ({count})" for spot, count in found[:limit])

    def _sync_burndown_list(self) -> None:
        """The plan's acceptance rows, from the tracked debt ledgers, whenever there is a plan to couple."""
        plan = self.service.instance_root / "ledgers" / self.config.id / "plan.jsonl"
        if plan.is_file():
            try:
                sync_burndown_list(plan.with_name("plan.rows.json"), self._debt_rows())
            except OSError as exc:
                log.warning("could not write %s's burndown list: %s", self.config.id, exc)

    def zero_delta_run(self) -> list[str]:
        """The longest run of merges onto one of the prime's branches that retired no tracked debt row."""
        runs = [
            self.ledgers.zero_delta_merges(self.config.id, ref)
            for ref in sorted(self._own_branches())
            if ref != self.config.trusted_ref
        ]
        return max(runs, key=len, default=[])

    def _wake_text(self, kind: str, **facts: Any) -> str:
        return fragment("prime_wake", self.service.bound.bundle, kind=kind, **facts).strip()

    def _convergence_warning(self, debt: dict[str, list[str]]) -> list[str]:
        """From the second merge in a row that moved no burndown count: the plan has wandered from the list."""
        run = self.zero_delta_run()
        if len(run) < 2:
            return []
        return [
            self._wake_text(
                "convergence",
                merge_count=len(run),
                commits=", ".join(sha[:10] for sha in run[:4]),
                spots=self._hotspots(debt, 3),
            )
        ]

    def _standing(self, *, include_objective: bool = True, compacted: bool = False, restated: bool = False) -> str:
        """Render the authoritative standing context or the short grading reminder."""
        return self._wake_text(
            "standing",
            goal=self.config.goal,
            subgoals=self.config.subgoals,
            restated=restated,
            compacted=compacted,
            include_objective=include_objective,
        )

    def _present(self) -> str:
        """What stands now: the tokens in use, every open task with its pull request, token and Firestorm's
        turn for it, the head's grade and focus, and the plan's frontier."""
        return "\n".join(
            [
                self._allocation_guidance(compact=True),
                f"Minions attached: {', '.join(self.config.minions) or 'none'}; the review watch serves every prime.",
                *self._goal_loop_lines(),
                *self._task_lines(titles=False),
                *self.refreshes.pending(),
                *self.incidents.lines(),
                *self._plan_frontier(),
                *self._burned_down(),
            ]
        )

    def _plan_items(self) -> list[dict[str, Any]]:
        return self._worklist.raw_items()

    def _worklist_items(self) -> list[WorklistItem]:
        return [tattle_item(row) for row in self._plan_items()]

    def _burned_down(self) -> list[str]:
        """Once a storm with a burndown list has nothing left on it, nothing open and no plan item open: done."""
        debt = self._debt_rows()
        rows = self.service.instance_root / "ledgers" / self.config.id / "plan.rows.json"
        if not debt and not rows.is_file():
            return []
        if (
            self.unexempted_debt()
            or self.refreshes.pending()
            or any(row.state == "open" for row in self.records.tasks(self.config.id))
        ):
            return []
        try:
            items = self._plan_items()
        except (OSError, RuntimeError, TattleError, ValueError, KeyError):
            items = []
        if any(item["status"] not in ("integrated", "discarded") for item in items):
            return []
        return [self._wake_text("burned_down")]

    def _head_work_signal(self, previous: Any, job: dict[str, Any]) -> str:
        """Observe the first fresh signal without reading plan or ledger history unnecessarily."""
        since = _parse(previous.finished_at or previous.started_at)
        if job.get("state") not in (storms.DONE, None) and _parse(str(job.get("updated_at"))) > since:
            return "played"
        # A head from before heads recorded their goal has no digest: that is no restated goal.
        if previous.goal_digest and previous.goal_digest != self._goal_digest():
            return "goal_changed"
        if any(
            _parse(row.at) > since and not row.ambient and not row.text.startswith("You asked finish")
            for row in self.records.events(self.config.id)
        ):
            return "event"
        if any(_parse(event.get("ts") or "") > since for event in self._plan_events() if event.get("event") == "queued"):
            return "queued_item"
        return "ledger_growth" if self.ledgers.grew_since(self.config.id, since) else ""

    def _plan_events(self) -> list[dict[str, Any]]:
        plan = self.service.instance_root / "ledgers" / self.config.id / "plan.jsonl"
        if not plan.is_file():
            return []
        events = []
        for line in plan.read_text().splitlines():
            try:
                events.append(json.loads(line))
            except ValueError:
                continue
        return events

    def _task_lines(self, *, titles: bool) -> list[str]:
        """List open assignments and the open pull requests that lost their assignment."""
        job = self.config.id
        seen = {row.span: row for row in self.service.store.q.mend_observations(watch_id=job).fetchall()}
        rows = self.records.tasks(job)
        lines = []
        for row in rows:
            if row.state != "open":
                continue
            cases = self.tasks.cases.for_span(job, row.task)
            prs = [case for case in cases if case.pr]
            pr = row.pr or (prs[-1].pr if prs else None)
            observed = seen.get(row.task)
            turn = observed.turn if observed else "mender"
            token = (
                "waiting, no token"
                if turn == "director" or (pr and turn in ("review", "settling"))
                else "finisher"
                if pr
                else "implementer"
            )
            lines.append(
                f"- task {row.task} ({token})"
                + (f" #{pr}" if pr else "")
                + (f" {row.title} (against {row.base})" if titles else "")
                + f": {turn}, {observed.reason if observed else 'not yet observed'}"
            )
        latest_by_pull = {row.pr: row for row in rows if row.pr is not None}
        for pr, row in latest_by_pull.items():
            if row.state == "no_change":
                signature = self.records.signature(job, pr)
                if signature and json.loads(signature)[0] == "open":
                    lines.append(f"- #{pr} (unassigned, no token) stays open after task {row.task} ended no_change")
        closed = Counter(row.state for row in rows if row.state != "open")
        if closed:
            others = "".join(
                f", {count} {state}" for state, count in sorted(closed.items()) if state not in ("merged", "stopped")
            )
            lines.append(f"Closed tasks: {closed['merged']} merged, {closed['stopped']} stopped{others} (omitted)")
        return lines or ["- no open tasks"]

    def _plan_frontier(self) -> list[str]:
        """The plan's frontier: the work to finish first (claimed, blocked, in review) and the head of the
        work to start, never what has been integrated."""
        plan = self.service.instance_root / "ledgers" / self.config.id / "plan.jsonl"
        if not plan.is_file():
            return []
        try:
            items = self._plan_items()
        except (OSError, RuntimeError, TattleError, ValueError, KeyError) as exc:
            return [f"Your plan: unreadable: {exc}"[:300]]
        assigned_tasks: dict[str, list[int]] = {}
        for s in self._open_task_slices():
            if s.item and s.task not in assigned_tasks.setdefault(s.item, []):
                assigned_tasks[s.item].append(s.task)
        # Tattle ranks every live item by how actionable it is (started work, the director's slips and
        # newly unblocked work first); a dependency that is not done discounts an item, never hides it.
        # While merges retire nothing, a side quest sinks further than tattle's own row-stall puts it.
        stalled = len(self.zero_delta_run()) >= 2
        ranked = sorted(
            (item for item in items if item.get("status") not in ("integrated", "discarded")),
            key=lambda item: (
                -(float(item.get("score") or 0) - (15 if stalled and item.get("burndown") == "unmapped" else 0))
            ),
        )
        by = {
            status: [item for item in ranked if item.get("status") == status]
            for status in ("claimed", "blocked", "review")
        }
        landed = sum(1 for item in items if item.get("status") == "integrated")
        dropped = sum(1 for item in items if item.get("status") == "discarded")
        finish = [
            f"- {item['id']} (@{item.get('holder', '?')}"
            + (f", sha {item['sha'][:10]}" if item.get("sha") else "")
            + ")"
            for item in by["claimed"]
        ]
        finish += [
            f"- {item['id']} (waits on {WAITS_ON.get((item.get('block') or {}).get('awaits'), 'its worker')}): "
            f"{((item.get('block') or {}).get('blocker') or 'blocked')[:160]}"
            for item in by["blocked"]
        ]
        finish += [
            f"- {item['id']} (in review"
            + (f", sha {item['sha'][:10]}" if item.get("sha") else "")
            + f", {len(item.get('checkpoints') or [])} ckpts)"
            for item in by["review"][:8]
        ]
        if len(by["review"]) > 8:
            finish.append(f"- and {len(by['review']) - 8} more in review")
        open_items = [item for item in ranked if item.get("status") in ("ready", "waiting")]

        def start_line(item: dict[str, Any]) -> str:
            notes = [f"lane={item['lane']}"] if item.get("lane") else []
            tags = (
                (["resumable"] + ([f"sha {item['sha'][:10]}"] if item.get("sha") else []))
                if item.get("resumable")
                else []
            )
            if reserved := assigned_tasks.get(item["id"]):
                tags.append(
                    f"assigned to task {reserved[0]}"
                    if len(reserved) == 1
                    else f"assigned to tasks {', '.join(map(str, reserved))}"
                )
            if item.get("unmet"):
                tags.append(f"waits on {', '.join(item['unmet'])}")
            if item.get("burndown") == "unmapped":
                tags.append("unmapped")
            return (
                f"- {item['id']}"
                + (f" [{' '.join(notes)}]" if notes else "")
                + (f" ({', '.join(tags)})" if tags else "")
                + f": {(item.get('done') or '')[:140]}"
            )

        next_items = open_items[:5]
        if next_items and all(item["status"] == "waiting" for item in next_items):
            independent = next((item for item in open_items[5:] if item["status"] == "ready"), None)
            if independent is not None:
                next_items[-1] = independent
        start = [start_line(item) for item in next_items]
        # Tattle marks what sits at the bottom of the stack; three or more is a tree to prune, as its
        # ledger_read and ledger_queue say too.
        stale = sorted((item for item in ranked if item.get("stale")), key=lambda item: float(item.get("score") or 0))
        nudge = (
            [
                f"! Tree hygiene: {len(stale)} stale open items sit at the bottom of the stack ("
                + ", ".join(item["id"] for item in stale[:6])
                + (f", +{len(stale) - 6} more" if len(stale) > 6 else "")
                + "). Call ledger_discard({items: [...], reason, superseded_by?}) to prune obsolete or subsumed work."
            ]
            if len(stale) >= 3
            else []
        )
        return [
            "Your plan: use the rankings to finish and start work within your assigned objective.",
            "Finish first:",
            *(finish or ["- nothing claimed, blocked or in review"]),
            "Start next:",
            *(start or ["- nothing open"]),
            f"({max(0, len(open_items) - 5)} more open, {landed} integrated"
            + (f", {dropped} discarded" if dropped else "")
            + " omitted)",
            *nudge,
        ]

    def _no_fix_streak(self) -> int:
        """How many of the head's most recently closed tasks ended without a pull request, in a row.
        A task the head stopped itself neither extends the run nor breaks it."""
        closed = sorted(
            (row for row in self.records.tasks(self.config.id) if row.closed_at),
            key=lambda row: row.closed_at,
            reverse=True,
        )
        streak = 0
        for row in closed:
            if row.state == "stopped":
                continue
            if row.state != "no_fix":
                break
            streak += 1
        return streak

    # -- a sweep ---------------------------------------------------------------

    async def compact_detached_head(self) -> None:
        """On demotion or unlinking a chat, keep the same head but compact it when it settles."""
        for head in self._heads_running():
            activation = head.activation_id
            driver = self.service.driver(self.service.instance_root / "driver" / activation / "driver.sock")
            try:
                await asyncio.wait_for(driver.compact_detached(activation), timeout=5)
            except (OSError, RuntimeError, TimeoutError):
                # A departed runner cannot compact; a surviving runner still has its idle timer.
                continue

    async def sweep(self, now: datetime, summary: dict[str, Any]) -> None:
        config = self.config
        if not config.interactive and self.service.web_store.fork_metadata(config.id):
            # Also fail closed for forks promoted before promotion was disabled.
            raise ValueError("a local-only fork cannot run autonomous work until autonomous Git is isolated")
        if self.service.conversation or config.interactive:
            if self.service.web_store.job(config.id)["state"] == storms.DONE:
                for head in self._heads_running():
                    await self.service.close(head.activation_id, "finished", now, detail="conversation closed")
                self.service.offer([], now)
                return
            await self._carry_queued_commands(now)
            if self.service.conversation or config.apex:
                await self._wake(now)
            head = self._head_request(now)
            self.service.offer([head] if head else [], now)
            if (
                self.service.conversation
                and conversation_policy(self.service.conversation["mode"]).owns_worktree
                and self._heads_running()
            ):
                self.observe_conversation_publications()
            return
        if self.storm_root != self.root:
            self.checkout.import_wip_once(self.root / "repo.git", f"refs/firestorm/wip/{config.id}/")
        await self._carry_queued_commands(now)
        await self._tend_auditors(now)
        self._offered = []
        await self._follow_pulls(now)
        self.incidents.route(now)
        self.investigators.advance(now)
        await self.tasks.sweep(now, summary)
        try:
            for text in self.ledgers.sample(config.id, now, trusted_ref=config.trusted_ref):
                self.records.event(config.id, text, now)
            self._sync_burndown_list()
        except (CheckoutError, ForgejoError, LedgerError) as exc:
            self.records.event(config.id, f"Firestorm could not sample a tracked ledger: {exc}"[:600], now)
        self._prioritize_tasks()
        self._remind_plan(now)
        await self._end_if_stopped(now)
        await self._watch_efficacy(now)
        await self._redrive(now)
        await self._wake(now)
        head = self._head_request(now)
        await self.searches.yield_if_reserved(now)
        search = self.searches.request(now)
        self.service.offer(([head] if head else []) + self._offered + ([search] if search else []), now)

    async def _carry_queued_commands(self, now: datetime) -> None:
        config = self.config
        for command in self.service.web_store.take_job_commands(config.id):
            root = self.service.web_store.envelopes.cause(command_cause(command["id"]))
            audited = decode_audit_action(command["action"])
            try:
                if conversation := self.service.conversation:
                    action = command["action"]
                    if not commands.conversation_allows_action(
                        conversation["mode"], action, cross_job_control=commands.has_cross_job_control(config)
                    ):
                        raise ValueError(f"{action} is unavailable in this conversation")
                    # Recheck commands that an older console may have admitted under wider permissions.
                    commands.require_control_authority(action, config)
                if audited is not None:
                    # The auditor's own action, only as far as the authority its prime's source gave it.
                    said = await Watchdog(self, thresholds=self.config.watchdog_thresholds).act(
                        config.watchdog_authority or ADVISE, audited, command["payload"], now
                    )
                else:
                    payload = command["payload"]
                    if command["action"] == "send_storm_message" and not payload.get("message_id"):
                        key = hashlib.sha256(f"{config.id}:{command['id']}".encode()).hexdigest()
                        payload = {**payload, "message_id": f"mail:{key}"}
                    said = await self._carry_out(command["action"], payload, now, root_id=root)
            except (ForgejoError, CheckoutError, ValueError, LedgerError, KeyError, TypeError) as exc:
                said = str(exc) if str(exc).startswith("refused") else f"refused: {exc}"
            except sqlite3.OperationalError as exc:
                code = getattr(exc, "sqlite_errorcode", 0)
                if command["action"] != "send_storm_message" or (code & 0xFF) != sqlite3.SQLITE_BUSY:
                    raise
                # Admission or the subsequent wake may have timed out. Tell the caller rather
                # than silently settling the command; reusing the ID is safe after either outcome.
                said = f"WARNING: database busy; mailbox send not confirmed. Retry with message_id {payload['message_id']}"
            finally:
                commands.settle(self.service.web_store, command["id"])
            if audited is None:
                actor = "The director asked" if command["activation_id"] == commands.CONTROL_MCP_OWNER else "You asked"
                self.records.event(
                    config.id,
                    f"{actor} {command['action']} ({command['id']}): {said}",
                    now,
                    ambient=not (self.service.conversation or said.startswith("refused") or "WARNING:" in said),
                    root_id=root,
                )
                continue
            try:
                await self._send(
                    command["activation_id"],
                    f"You asked {audited} ({command['id']}): {said}",
                    f"{AUDIT_NAMESPACE}:{command['id']}",
                )
            except ValueError as exc:
                log.warning("could not tell the auditor of %s: %s", config.id, exc)
            if not said.startswith("refused"):
                ambient = self.tasks.rebases.follow(
                    AMBIENT, now, kind="watchdog_action", action=audited, **self._prime_activity()
                ).value
                self.records.event(config.id, f"The efficacy watchdog asked {audited}: {said}", now, ambient=ambient)

    @staticmethod
    def _reminder(item: dict[str, Any], asked: datetime | None = None) -> str:
        block, ref = item["block"], item["id"]
        blocked = datetime.fromisoformat(block["ts"].replace("Z", "+00:00")) if block.get("ts") else None
        then = f" Next: {block['next']}" if block.get("next") else ""
        if block["awaits"] == "orchestrator":
            text = (
                f"Your plan's {ref} has been blocked on you since its revision {item.get('lastSeq')}: "
                f"{block['blocker']}{then} Nothing else moves it: unblock it, fold it into the item doing its "
                "work, or close it."
            )
        elif asked is not None and blocked is not None and asked >= blocked:
            # Asked already. An expired question is still asked: its answer reaches the head when it comes.
            text = (
                f"Your plan's {ref} is blocked on the director (revision {item.get('lastSeq')}): "
                f"{block['blocker']}{then} You asked them at {asked:%Y-%m-%d %H:%M} UTC, and their answer "
                "reaches you as a message whenever it comes, even after the question expires. Do not ask "
                "again: plan around it until then."
            )
        else:
            text = (
                f"Your plan's {ref} is blocked on the director (revision {item.get('lastSeq')}): "
                f"{block['blocker']}{then} For a decision only they can make, ask them with firestorm_consult "
                f"and include plan:{ref} in evidence_refs."
            )
        if block["awaits"] == "owner":
            text += (
                " For CI attribution, base-vs-candidate tests or PR restacks, clear the owner wait "
                "and dispatch a minion directly with spawn_task."
            )
        return text[:1500]

    def _remind_plan(self, now: datetime) -> None:
        """Raise each plan item that waits on the head or the director when it blocks, and again while it
        stays blocked."""
        try:
            items = self._plan_items()
            blocked = [
                item
                for item in items
                if item.get("status") == "blocked" and (item.get("block") or {}).get("awaits") in WAITS_ON
            ]
            if not blocked:
                return
            reminders = [
                (
                    self._reminder(
                        item,
                        self.service.web_store.last_asked_owner(self.config.id, item["id"])
                        if item["block"]["awaits"] == "owner"
                        else None,
                    ),
                    item,
                )
                for item in blocked
            ]
        except (OSError, RuntimeError, TattleError, ValueError, KeyError) as exc:
            reminders = [(f"Firestorm could not read your plan: {exc}"[:600], None)]
        last = {row.text: row.at for row in self.records.events(self.config.id)}
        # The header identifies the block revision even when the consultation changes the wording.
        reminded = {text.partition(": ")[0] for text in last}
        activity = None
        for text, item in reminders:
            if text in last and now - datetime.fromisoformat(last[text]) < PLAN_REMINDER:
                continue
            if item is None:
                self.records.event(self.config.id, text, now)
                continue
            if activity is None:
                activity = self._prime_activity()
            ambient = self.tasks.rebases.follow(
                AMBIENT, now,
                kind="plan_reminder",
                awaits=item["block"]["awaits"],
                item_id=item["id"],
                already_reminded=text.partition(": ")[0] in reminded,
                **activity,
            ).value
            self.records.event(self.config.id, text, now, ambient=ambient)

    def _own_branches(self) -> set[str]:
        return {row.branch for row in self.records.branches(self.config.id)}

    def _require_same_pull_repo(self, pr: PullRequest) -> None:
        if (pr.head_repo, pr.base_repo) != (self.config.repo, self.config.repo):
            raise ValueError(f"#{pr.number} must be in this job's repository")

    def _require_pull_owner(self, pr: PullRequest, own: set[str]) -> None:
        """A recorded owner is authoritative; use job-local branch or task evidence only in its absence."""
        self._require_same_pull_repo(pr)
        config, web = self.config, self.service.web_store
        owner = web.q.pr_owner(repo=config.repo_key, pr_number=pr.number)
        if owner is not None:
            if owner.owner_job_id != config.id:
                raise ValueError(f"#{pr.number} belongs to another job")
            return
        if self.service.conversation:
            if self.service.store.branch_owner(web, config.repo_key, config.repo, pr.head_ref) != config.id:
                raise ValueError(f"#{pr.number} must be on a branch assigned to this job")
            return
        if (pr.base_ref in own and pr.base_ref != config.trusted_ref) or self._is_task_branch(pr.head_ref):
            return
        task = self._task_of(pr.head_ref)
        if not any(
            row.state == "open" and (row.pr == pr.number or row.task == task)
            for row in self.records.tasks(config.id)
        ):
            raise ValueError(f"#{pr.number} is not owned by this job")

    def _branch_namespace(self) -> str:
        prefix = self.config.policy.branch_prefix
        parent, slash, _ = prefix.rpartition("/")
        return parent + slash if slash else prefix

    def _is_task_branch(self, name: str) -> bool:
        return name.startswith(self.config.policy.branch_prefix)

    def _task_of(self, head_ref: str) -> int | None:
        found = re.match(re.escape(self.config.policy.branch_prefix) + r"(\d+)-", head_ref)
        return int(found.group(1)) if found else None

    def _link_plan_pull(self, number: int, root: str | None) -> str | None:
        web = self.service.web_store
        cause = pull_cause(self.config.repo_key, number)
        if root is None:
            return web.envelopes.cause(cause)
        with web.q.transaction(mode="IMMEDIATE"):
            return web.envelopes.link(cause, root)

    def _link_task_pull(self, pr: PullRequest) -> None:
        task = self._task_of(pr.head_ref)
        if task is None or pr.author != self.config.login or not pr.head_repo == pr.base_repo == self.config.repo:
            return
        row = self.records.task(self.config.id, task)
        if row is not None and row.pr is None and row.base == pr.base_ref:
            self.records.set_task_pr(self.config.id, task, pr.number)
            self.tasks.clear_wip(task)

    def _catch_up(
        self,
        pr: PullRequest,
        protected: set[str],
        pulls: list[PullRequest],
        matching_tasks: list[Any],
        now: datetime,
        *,
        legacy_selected: bool,
    ) -> str:
        bound, config = self.service.bound, self.config
        target = bound.target or {}
        ref = target.get("decisions", {}).get("catch_up")
        # Dispatch only the protocol selected by the applied export, never a fallback.
        if not ref:
            return "follow"
        legacy = ref["name"] != CATCH_UP_V2
        if legacy and (not legacy_selected or config.id not in target.get("attr", {}).get("catch_up_jobs", [])):
            return "follow"
        if getattr(self, "_catch_up_binding", None) != (bound.bundle, ref):
            self._catch_up_chart = applied_chart(bound.bundle, ref)
            self._catch_up_binding = (bound.bundle, ref)
        chart = self._catch_up_chart

        def decide(facts: dict[str, Any], phase: str) -> str:
            result = chart.decide(facts if legacy else facts | {"phase": phase})
            self.service.store.record_decision(
                config.id,
                f"pr:{pr.number}",
                pr.head_sha,
                chart.trace(result),
                now,
                phase=phase,
                decision_slot="catch_up",
                invoked_from=target.get("invoked_from"),
                target_scope=target_scope(target),
            )
            return result.get("action", "follow")

        if legacy:
            return self._catch_up_legacy(pr, protected, pulls, matching_tasks, now, decide)

        def scope(topic: PullRequest) -> dict[str, Any]:
            return {
                "job": config.id,
                "catch_up_jobs": target.get("attr", {}).get("catch_up_jobs", []),
                "enabled": config.enabled,
                "dry_run": config.dry_run,
                "minions": list(config.minions),
                "automatic": config.rebase.automatic if config.rebase else None,
                "repo": config.repo,
                "login": config.login,
                "trusted_ref": config.trusted_ref,
                "branch_prefix": config.policy.branch_prefix,
                "protected": sorted(protected),
                "tasks": [
                    {"span": row.task, "pr": row.pr, "base": row.base, "state": row.state} for row in matching_tasks
                ],
                "branch_task_span": self._task_of(topic.head_ref),
                "pr": topic.number,
                "state": topic.state,
                "merged": topic.merged,
                "wip": topic.wip,
                "author": topic.author,
                "head_repo": topic.head_repo,
                "head_ref": topic.head_ref,
                "head_sha": topic.head_sha,
                "base_repo": topic.base_repo,
                "base_ref": topic.base_ref,
                "base_sha": topic.base_sha,
                "merge_base": topic.merge_base,
                "mergeable": topic.mergeable,
                "labels": list(topic.labels),
            }

        def observe(topic: PullRequest, opened: list[PullRequest]) -> dict[str, Any]:
            owner = self.service.web_store.q.pr_owner(repo=config.repo_key, pr_number=topic.number)
            # Observe the edges incident to this topic, not a Python stack-eligibility verdict.
            branch = topic.head_repo, topic.head_ref
            return {
                "owner": {
                    "job": owner.owner_job_id,
                    "state": owner.state,
                    "head": owner.head_ref,
                    "base": owner.base_ref,
                }
                if owner
                else None,
                "held": self.service.store.pull_held(config.repo_key, topic.number),
                "pending": self.tasks.rebases.pending(topic.number),
                "rebase_state": self.tasks.rebases.tracked_state(topic),
                "base_rewritten": self.tasks.rebases.rewritten(topic, now),
                "workers": [{"pr": case.pr, "branch": case.branch} for case in self.tasks.running()],
                "branch_users": [
                    {
                        "pr": other.number,
                        "head": other.head_ref,
                        "base": other.base_ref,
                        "head_repo": other.head_repo,
                        "base_repo": other.base_repo,
                    }
                    for other in opened
                    if other.number != topic.number
                    and branch in ((other.head_repo, other.head_ref), (other.base_repo, other.base_ref))
                ],
            }

        def review_evidence(topic: PullRequest) -> dict[str, Any]:
            reviews = sorted(self.forgejo.reviews(topic.number), key=lambda review: (review.submitted_at, review.id))
            _, checks = self.forgejo.ci(topic.head_sha)
            selector = bound.review_verdicts
            selected = verdicts_at_head(
                [review for review in reviews if review.user != topic.author], topic.head_sha, frozenset(), select=selector,
            ) if selector is not None else None
            evidence = {
                "reviews": [
                    {
                        "id": r.id,
                        "user": r.user,
                        "state": r.state,
                        "commit_id": r.commit_id,
                        "dismissed": r.dismissed,
                        "submitted_at": r.submitted_at.isoformat(),
                        "stale": r.stale,
                    }
                    for r in reviews
                ],
                "checks": [
                    {"context": check["context"], "status": check["status"], "id": check.get("id")} for check in checks
                ],
            }
            if chart.observation_fields is None or "selected_verdicts" in chart.observation_fields:
                evidence["selected_verdicts"] = (
                    [{"user": user, "id": r.id, "state": r.state} for user, r in sorted(selected.items())]
                    if selected is not None else None
                )
            return evidence

        facts = scope(pr)
        action = decide(facts, "scope")
        if action != "observe":
            return action

        publication_evidence: dict[str, Any] | None = None

        def authorize_publication(live: PullRequest) -> bool:
            nonlocal publication_evidence
            current = scope(live) | observe(live, self.forgejo.open_pulls())
            publication_evidence = review_evidence(live)
            return decide(current | publication_evidence, "publication") == "publish"

        def verify_evidence(live: PullRequest) -> None:
            # Compare the reviews and checks the pin saw, without imposing host policy.
            if review_evidence(live) != publication_evidence:
                raise ReplayPublicationDeferred("CI or review evidence changed during replay")

        try:
            facts |= observe(pr, pulls) | review_evidence(pr)
        except ForgejoError:
            effect = AutoRebaseResult("failed", "Forgejo did not provide the topic observations")
        else:
            action = decide(facts, "settled")
            if action != "rebase":
                return action
            effect = TaskCatchUp(self.tasks, authorize_publication, verify_evidence=verify_evidence).replay_topic(
                pr, protected, pulls, now,
            )
        action = decide(
            facts | {"effect": {"outcome": effect.outcome, "detail": effect.detail, "head_sha": effect.head_sha}},
            "result",
        )
        # No pin may use approval or CI from a superseded snapshot. Otherwise the pin
        # decides whether the rest of the follow sweep should consume this observation.
        return "next_sweep" if effect.head_sha and effect.head_sha != pr.head_sha else action

    def _catch_up_legacy(
        self,
        pr: PullRequest,
        protected: set[str],
        pulls: list[PullRequest],
        matching_tasks: list[Any],
        now: datetime,
        decide: Callable[[dict[str, Any], str], str],
    ) -> str:
        """Adapt the pre-phased ABI: the pin receives one already-scoped topic snapshot."""
        config = self.config
        if (
            pr.state != "open" or pr.merged or pr.base_ref != config.trusted_ref
            or not pr.mergeable or pr.merge_base in (None, "", pr.head_sha, pr.base_sha)
            or shares_open_branch(pr, pulls)
        ):
            return "follow"
        task = max(
            (row for row in matching_tasks if row.state == "open"),
            key=lambda row: (row.pr == pr.number, row.task),
            default=None,
        )
        managed = (
            task is not None
            and ATTACHMENT_POLICY.allows("managed_pull", config.minions)
            and (task.base == pr.base_ref or (pr.base_ref in protected and self._is_task_branch(task.base)))
            and pr.author == config.login and pr.head_repo == pr.base_repo == config.repo
        )
        if not managed and not any(row.pr == pr.number and row.state == "no_change" for row in matching_tasks):
            return "follow"
        rebase = self.tasks.rebases
        if managed and (rebase.tracked_state(pr) == "contained" or rebase.legacy_catch_up_restack(pr, now)):
            return "follow"

        def snapshot(topic: PullRequest) -> dict[str, Any]:
            # Keep the legacy pin's approval semantics on every read. Only v2
            # catch-up uses the bound review selector.
            reviews = self.forgejo.reviews(topic.number)
            return {
                "job": self.config.id, "pr": topic.number,
                "head_sha": topic.head_sha, "base_sha": topic.base_sha, "merge_base": topic.merge_base,
                "head_ref": topic.head_ref, "base_ref": topic.base_ref,
                "approved": approved_at_head(topic, reviews),
                "ci": self.forgejo.ci(topic.head_sha)[0],
            }

        try:
            facts = snapshot(pr)
        except ForgejoError:
            return "follow"
        if decide(facts, "settled") != "rebase":
            return "follow"

        def verify_evidence(live: PullRequest) -> None:
            if snapshot(live) != facts:
                raise ReplayPublicationDeferred("CI or review evidence changed during replay")

        def authorize_publication(live: PullRequest) -> bool:
            verify_evidence(live)
            if decide(facts, "publication") != "rebase":
                raise ReplayPublicationDeferred("the pinned replay policy declined publication")
            return True

        effect = TaskCatchUp(self.tasks, authorize_publication, verify_evidence=verify_evidence).replay_topic(
            pr, protected, pulls, now,
        )
        return "next_sweep" if effect.head_sha and effect.head_sha != pr.head_sha else "follow"

    def observe_conversation_publications(self) -> None:
        """Bind direct publications on assigned branches and refresh existing ownership rows."""
        config, web = self.config, self.service.web_store
        if web.fork_metadata(config.id):
            return  # A local-only fork cannot publish.
        branches = self._own_branches()
        owned = {
            row.pr_number: row.state
            for row in web.q.owned_pr_states(repo=config.repo_key, owner_job_id=config.id)
        }
        if not branches and not owned:
            return
        unseen_open = {number for number, state in owned.items() if state == "open"}
        for pr in self.forgejo.open_pulls():
            if pr.number in owned or (pr.head_ref in branches and pr.author == config.login):
                if self.service.store.observe_pr_owner(web, config.repo_key, config.repo, pr) == config.id:
                    unseen_open.discard(pr.number)
        for number in sorted(unseen_open):
            # Absence from the open list is not proof of closure. Look up the
            # previously owned PR, even when no review watch serves this repo.
            pr = self.forgejo.pull(number)
            if self.service.store.observe_pr_owner(web, config.repo_key, config.repo, pr) != config.id:
                raise ForgejoError(f"could not verify ownership state of PR #{number}")

    async def _follow_pulls(self, now: datetime) -> None:
        """Tell the head what changed on every pull request it has a stake in, and merge
        into its own branches what is approved and green."""
        config, own = self.config, self._own_branches()
        history = self.records.tasks(config.id)
        tasks = {row.task: row for row in history if row.state == "open"}
        assigned = {row.pr: row for row in tasks.values() if row.pr is not None}
        no_change_pulls = {row.pr: row.task for row in history if row.state == "no_change" and row.pr is not None}
        no_change_branches = {row.task for row in history if row.state == "no_change" and row.pr is None}
        tasks_by_pr: dict[int, list[Any]] = {}
        for row in history:
            if row.pr is not None:
                tasks_by_pr.setdefault(row.pr, []).append(row)
        tasks_by_span = {row.task: row for row in history}
        all_pulls = self.forgejo.open_pulls()
        rebase = self.tasks.rebases
        automatic = bool(config.rebase and config.rebase.automatic)
        manages_pulls = ATTACHMENT_POLICY.allows("managed_pull", config.minions)
        legacy_known = set(self.records.followed(config.id))
        parents = {self._task_of(row.base) for row in tasks.values()}
        parent_pulls = {row.pr for row in history if row.pr is not None and row.task in parents}
        known = legacy_known | (parent_pulls if rebase.follow("parent", now, automatic=automatic).value else set())
        observed = {pr.number: pr for pr in all_pulls}
        # Assignments must remain observable even when the pin has never emitted a notice.
        for number in (known | assigned.keys()) - observed.keys():
            try:
                observed[number] = self.forgejo.pull(number)
            except ForgejoError:
                continue
        selected_pulls = {
            number: pr
            for number, pr in observed.items()
            if rebase.follow(
                "scope", now, pr,
                owned_base=pr.base_ref in own,
                owned_head=pr.head_ref in own,
                task_branch=self._is_task_branch(pr.head_ref),
                assigned=number in assigned,
                known=number in known,
            ).value
        }
        for pr in selected_pulls.values():
            if pr.head_repo == pr.base_repo == config.repo:
                if pr.head_ref in own or self._is_task_branch(pr.head_ref):
                    self.tasks.rebases.observe(pr.head_ref, pr.head_sha, now)
                if pr.base_ref in own or self._is_task_branch(pr.base_ref):
                    self.tasks.rebases.observe(pr.base_ref, pr.base_sha, now)
        refresh_targets = await self.refreshes.sweep(selected_pulls, now)
        # Catch-up gets the open PR stream before the other follow lanes' selection
        # gates. Include previously followed closed/merged PRs, too.
        for number in sorted(observed):
            pr = selected_pulls.get(number, observed[number])
            observation = rebase.follow(
                "observe", now, pr,
                selected=number in selected_pulls,
                legacy_refresh=legacy_refresh_branch(pr.head_ref),
                merged=pr.merged,
                open=pr.state == "open",
                automatic=automatic,
                mend=manages_pulls,
            )
            effects = observation.actions if number in selected_pulls else ()
            for effect in effects:
                if effect == "record_merge":
                    if pr.merged and pr.base_repo == config.repo:
                        self.service.web_store.topics.pr_merged(
                            config.forgejo_url, config.repo, pr, now, watch_id=config.id
                        )
                elif effect == "retarget":
                    self._retarget_children(pr, selected_pulls, tasks, assigned, own, now)
                elif effect == "link":
                    self._link_task_pull(pr)
                elif effect == "close_tasks":
                    await self._close_tasks_of(pr, now)
                elif effect == "release_hold":
                    self._release_idle_hold(pr, own, now)
                else:
                    raise ValueError(f"unknown supervisor observation effect: {effect}")
            origin = self._task_of(pr.head_ref)
            matching_tasks = list(tasks_by_pr.get(pr.number, ()))
            if (branch_task := tasks_by_span.get(origin)) and branch_task.pr != pr.number:
                matching_tasks.append(branch_task)
            route = self._catch_up(
                pr, own, all_pulls, matching_tasks, now,
                legacy_selected=not legacy_refresh_branch(pr.head_ref) and (
                    number in legacy_known
                    or (automatic and number in parent_pulls)
                    or (pr.state == "open" and (
                        pr.base_ref in own or pr.head_ref in own or self._is_task_branch(pr.head_ref)
                        or number in assigned
                    ))
                ),
            )
            if route == "next_sweep":
                continue
            if number not in selected_pulls or observation.value is None or not observation.value["inspect"]:
                continue
            task = assigned.get(pr.number) or tasks.get(origin)
            state = "merged" if pr.merged else pr.state
            mergeable = (
                pr.mergeable
                if state != "open" or pr.mergeable
                else pull_merges_cleanly(self.checkout, pr, config.trusted_ref)
            )
            reviews = self.forgejo.reviews(pr.number) if state == "open" else []
            ci_state = self.forgejo.ci(pr.head_sha)[0] if state == "open" else ""
            equivalents = (
                self.service.store.equivalent_heads(config.repo_key, pr.number, pr.head_sha) if reviews else set()
            )
            selected = verdicts_at_head(
                [review for review in reviews if review.user != pr.author],
                pr.head_sha,
                equivalents,
                select=self.service.bound.review_verdicts,
            )
            verdicts = sorted((user, review.state) for user, review in selected.items())
            states = {review.state for review in selected.values()}
            approved = "APPROVED" in states and "REQUEST_CHANGES" not in states and not _has_native_objection(pr, reviews)
            if approved and self.service.bound.review_verdicts:
                approved = approved_at_head(pr, reviews, equivalents)
            owned_base = pr.base_repo == config.repo and pr.base_ref in own and pr.base_ref != config.trusted_ref
            held = config.policy.hold_label in pr.labels
            span = no_change_pulls.get(pr.number, origin)
            decision = rebase.follow(
                "snapshot", now, pr,
                open=state == "open",
                mend=manages_pulls,
                assigned=task is not None,
                assignment_base=task is not None
                and (task.base == pr.base_ref or (pr.base_ref in own and self._is_task_branch(task.base))),
                authored_here=pr.author == config.login and pr.head_repo == pr.base_repo == config.repo,
                owned_base=owned_base,
                approved=approved,
                task_branch=self._is_task_branch(pr.head_ref),
                wip=pr.wip,
                no_change=pr.number in no_change_pulls or origin in no_change_branches,
                span=span,
            ).value
            rebase.supersede(pr, now)
            managed = decision["managed"]
            managed_restack = False
            if managed and task is not None:
                admitted = rebase.intake(pr, now, lane="managed", span=task.task, clean=mergeable)
                managed_restack = rebase.follow(
                    "managed", now, pr, tracked=rebase.tracked_state(pr), admitted=admitted,
                ).value in ("contained", "pending")
            orphan_restack = decision["restack_orphan"] and rebase.intake(
                pr,
                now,
                lane="orphan",
                span=span,
                approved=approved,
                held=held,
                clean=mergeable,
                busy=any(case.pr == pr.number for case in self.tasks.running()),
            )
            if (
                orphan_restack
                and task is None
                and span is not None
                and self._is_task_branch(pr.head_ref)
                and rebase.restack_unassigned(span, pr, own, now, approved=approved)
            ):
                continue  # A publication invalidates the review and CI snapshot for this sweep.
            # A known rewritten fork makes an unchanged head unsafe to land, even
            # when policy refuses a restack or an earlier attempt could not preserve the patch.
            rewritten_base = state == "open" and owned_base and approved and mergeable is True and rebase.rewritten(pr, now)
            restacking = managed_restack or orphan_restack or rebase.pending(pr.number) or rewritten_base
            landing = rebase.follow(
                "landing", now, pr,
                mode=config.merge_mode,
                open=state == "open" and not pr.wip,
                owned_base=owned_base,
                mergeable=mergeable,
                held=held,
                restacking=restacking,
                approved=approved,
                ci=ci_state,
                legacy=False,
                legacy_phase=None,
                automatic=automatic,
                mend=manages_pulls,
            )
            item = f"pr:{pr.number}"
            self.service.store.record_pipeline_wait(config.id, item, landing.value["phase"], now)
            landed_here = False
            if (
                landing.requests("land")
                and config.merge_mode == "auto"
                and state == "open"
                and owned_base
                and not pr.wip
                and pr.mergeable
                and not held
                and not restacking
                and approved
                and ci_state in GREEN
                and pr.base_ref not in refresh_targets
                and not self.refreshes.waiting_for_base(pr)
                and (merged := self._merge_if_current(pr, ci_state, now)) is not None
            ):
                pr, state, landed_here = merged, "merged", True
                # A confirmed local merge releases its assignment even if the pin suppresses the notice.
                await self._close_tasks_of(pr, now)
                self.service.store.record_pipeline_wait(config.id, item, None, now)
                if landing.requests("retarget"):
                    self._retarget_children(pr, selected_pulls, tasks, assigned, own, now)
            before = self.records.signature(config.id, pr.number)
            notification = rebase.follow(
                "notice", now, pr,
                previous=json.loads(before) if before else None,
                state=state,
                landed_here=landed_here,
                head=pr.head_sha,
                mergeable=mergeable,
                verdicts=[list(verdict) for verdict in verdicts],
                ci=ci_state,
                managed=managed,
                follow_orphan=decision["follow_orphan"],
                orphan_restack=orphan_restack,
                **self._prime_activity(),
            )
            notice = notification.value
            if notice is None:
                continue
            if notification.requests("close_tasks") and pr.merged:
                if not landed_here and "close_tasks" not in effects:
                    await self._close_tasks_of(pr, now)
                if pr.state == "closed" and pr.base_repo == config.repo:
                    self.searches.on_pull_merged(pr.base_ref)
            said = f"#{pr.number} {pr.title} ({pr.head_ref} into {pr.base_ref}) is {state} at {pr.head_sha[:10]}" + (
                f"; CI {ci_state}; "
                + {True: "mergeable", False: "conflicts with its base", None: "mergeability is still being checked"}[
                    mergeable
                ]
                + (
                    f"; verdicts at head: {', '.join(f'{user} {verdict}' for user, verdict in verdicts)}"
                    if verdicts
                    else "; no verdict at head yet"
                )
                if state == "open"
                else ""
            )
            if state == "merged":
                landed = pr.merge_commit_sha
                if not landed:
                    try:
                        landed = self.forgejo.branch_head(pr.base_ref)
                    except ForgejoError:
                        pass
                if landed_here:
                    said = (
                        f"Merged #{pr.number} into {pr.base_ref}: approved at its head "
                        f"{pr.head_sha[:10]} and CI {ci_state}."
                    )
                    if landed:
                        said += f" It landed on it as {landed[:10]}."
                else:
                    said = (
                        f"#{pr.number} {pr.title} ({pr.head_ref} into {pr.base_ref}) is merged at "
                        f"{(landed or pr.head_sha)[:10]} (head {pr.head_sha[:10]})"
                    )
            if notice["alert"]:
                if mergeable is True:
                    said += ". Its base history changed and it needs a restack"
                said += (
                    f". Assign a restack with spawn_task {{pr: {pr.number}, base: {pr.base_ref}, …}} "
                    f"or close it with close_pull {{pr: {pr.number}, reason}} if it is obsolete."
                )
            self.records.pr_status_event(
                config.id, pr.number, json.dumps(notice["signature"]), said, now, ambient=notice["ambient"]
            )

    def _retarget_children(
        self,
        parent: PullRequest,
        pulls: dict[int, PullRequest],
        tasks: dict[int, Any],
        assigned: dict[int, Any],
        own: set[str],
        now: datetime,
    ) -> None:
        """Move an owned stacked assignment onto the working branch after its parent lands."""
        config = self.config
        rebase = self.tasks.rebases
        if (
            not parent.merged
            or not (
                config.rebase and config.rebase.automatic and ATTACHMENT_POLICY.allows("managed_pull", config.minions)
            )
            or parent.base_ref not in own
            or parent.base_ref == config.trusted_ref
            or parent.author != config.login
            or parent.base_repo != config.repo
            or parent.head_repo != config.repo
            or not self._is_task_branch(parent.head_ref)
        ):
            return
        busy = {case.pr for case in self.tasks.running()}
        for number, child in pulls.items():
            row = assigned.get(number) or tasks.get(self._task_of(child.head_ref))
            if (
                row is None
                or row.base != parent.head_ref
                or number in busy
                or self.service.store.pull_held(config.repo_key, number)
                or not rebase.allowed(child)
                or child.base_ref not in (parent.head_ref, parent.base_ref)
                or config.policy.hold_label in child.labels
            ):
                continue
            # Remember the parent first so a retry can still find the old fork after Forgejo retargets.
            rebase.observe(parent.base_ref, parent.head_sha, now)
            try:
                if child.base_ref != parent.base_ref:
                    live = self.forgejo.pull(number)
                    if (
                        not rebase.allowed(live)
                        or (live.head_sha, live.base_ref) != (child.head_sha, child.base_ref)
                        or config.policy.hold_label in live.labels
                    ):
                        continue
                    child = self.forgejo.edit_pull(number, base=parent.base_ref)
                if child.base_ref != parent.base_ref:
                    continue
            except ForgejoError as exc:
                log.warning("could not retarget #%s after #%s landed: %s", number, parent.number, exc)
                continue
            with self.service.store.db:
                self.service.store.q.retarget_dispatch_tasks(
                    watch_id=config.id, base=parent.base_ref, previous=parent.head_ref, pr=number, task=row.task
                )
            pulls[number] = child
            self.records.event(
                config.id,
                f"Retargeted #{number} onto {parent.base_ref} after #{parent.number} merged.",
                now,
                ambient=True,
            )

    def _prime_activity(self) -> dict[str, bool]:
        heads = self._heads_running()
        return {
            "has_free_slot": self._has_free_implementer_capacity(),
            "idle": bool(heads and self._idle(heads[0])),
        }

    def _release_idle_hold(self, pr: PullRequest, own: set[str], now: datetime) -> None:
        """Firestorm holds a task's pull request with the hold label while a session of its own works
        on it, and releases it when that session ends. A hold with no such session under it, whoever
        set it, stops the reviewers and the follow-ups for good: release it. Only on this head's own
        pull requests into its own branches; anyone else's hold is theirs."""
        if self.config.policy.visible_follow_up_hold:
            return  # The activation owns only its own label event, never an orphan or a human hold.
        label = self.config.policy.hold_label
        owns_label = ATTACHMENT_POLICY.allows("managed_pull", self.config.minions) and label in pr.labels
        owns_pull = pr.base_repo == self.config.repo and pr.author == self.config.login and pr.base_ref in own
        if not owns_label or not owns_pull or self.service.store.pull_held(self.config.repo_key, pr.number):
            return
        working = any(
            getattr(case, "pr", None) == pr.number or getattr(case, "branch", None) == pr.head_ref
            for case in self.tasks.running()
        )
        rebasing = self.tasks.rebases.pending(pr.number)
        if (
            working
            or rebasing
            or not self.tasks.rebases.follow(
                "hold", now, pr,
                enabled=owns_label,
                labelled=True,
                owned_pull=owns_pull,
                working=working,
                rebasing=rebasing,
            ).requests("release_hold")
        ):
            return
        try:
            self.forgejo.remove_label(pr.number, label)
        except ForgejoError as exc:
            log.warning("could not release the %s hold on #%s: %s", label, pr.number, exc)
            return
        self.records.event(
            self.config.id,
            f"Released the {label} hold on #{pr.number}: no session of Firestorm's is working on it.",
            now,
            ambient=True,
        )

    def _merge_if_current(self, pr: PullRequest, ci_state: str, now: datetime) -> PullRequest | None:
        """Land the authorized snapshot and return confirmed facts, not a follow-up decision."""
        if self.service.store.pull_held(self.config.repo_key, pr.number):
            return None
        try:
            if not self._live_merge_approved(pr):
                return None
            # Compatibility may have required a Git fetch. Re-read the exact pair before landing it.
            live = self.forgejo.pull(pr.number)
            if (
                (live.head_sha, live.base_sha, live.base_ref) != (pr.head_sha, pr.base_sha, pr.base_ref)
                or live.state != "open"
                or live.merged
                or live.base_repo != self.config.repo
                or live.wip
                or not live.mergeable
                or self.config.policy.hold_label in live.labels
            ):
                return None
            method = self.forgejo.default_merge_style()
            self.forgejo.merge(
                pr.number,
                head_sha=pr.head_sha,
                style=method,
                message=f"Merge #{pr.number}: {pr.title}\n\nApproved at {pr.head_sha} with CI {ci_state}; "
                f"merged by supervisor {self.config.id}.",
            )
        except ForgejoError as exc:
            failure = f"Merging #{pr.number} into {pr.base_ref} failed: {exc}"[:600]
            # Said once per head and reason, not every sweep it is retried.
            if self.records.signature(self.config.id, -pr.number) != failure:
                self.records.put_signature(self.config.id, -pr.number, failure)
                self.records.event(self.config.id, failure, now)
            return None
        record_host_merge(self.service.web_store.topics, self.config, self.forgejo, live, now, method=method)
        self.service.notify_review_merge(live)
        # The 204 confirms the merge, even if Forgejo has not published its commit SHA yet.
        return replace(live, state="closed", merged=True)

    def _live_merge_approved(self, pr: PullRequest) -> bool:
        cases, config = self.service.store, self.config
        reviews = [review for review in self.forgejo.reviews(pr.number) if review.user != pr.author]
        if _has_native_objection(pr, reviews):
            return False
        equivalents = cases.equivalent_heads(config.repo_key, pr.number, pr.head_sha) if reviews else set()

        compatible: dict[int, bool] = {}

        def approved(select: Any = None) -> bool:
            selected = verdicts_at_head(reviews, pr.head_sha, equivalents, select=select).values()
            if any(review.state == "REQUEST_CHANGES" for review in selected):
                return False
            for review in selected:
                if review.state != "APPROVED":
                    continue
                if review.id not in compatible:
                    try:
                        compatible[review.id] = review_base_matches(
                            pr, review, cases, self.checkout, config.trusted_ref,
                            repo_key=config.repo_key, equivalent_heads=equivalents,
                        )
                    except (CheckoutError, ForgejoError):
                        compatible[review.id] = False  # Unverified approvals cannot authorize landing.
                if compatible[review.id]:
                    return True
            return False

        # Select the current verdicts first: a rejected snapshot must not revive a reviewer's older approval.
        select = self.service.bound.review_verdicts
        return approved() and (select is None or approved(select))

    async def _close_tasks_of(self, pr: PullRequest, now: datetime) -> None:
        """Reconcile local resources for a confirmed terminal pull, not for its branch name alone."""
        config = self.config
        if pr.state != "closed" or pr.base_repo != config.repo:
            return
        job = config.id
        origin = self._task_of(pr.head_ref) if pr.head_repo == config.repo and pr.author == config.login else None
        mine = []
        for row in self.records.tasks(job):
            if row.pr is not None:
                if row.pr == pr.number:
                    mine.append(row)
                continue  # A current explicit assignment outranks branch or historical case evidence.
            cases = self.tasks.cases.for_span(job, row.task)
            if any(case.pr == pr.number for case in cases) or (
                row.task == origin
                and row.base == pr.base_ref
                and any(case.branch == pr.head_ref and case.pr is None for case in cases)
            ):
                mine.append(row)
        active = {row.task for row in mine if row.state == "open"}
        detail = f"#{pr.number} merged into {pr.base_ref}" if pr.merged else f"#{pr.number} closed without merging"
        self.tasks.rebases.cancel_pull(pr.number, now, detail=detail)
        for case in self.tasks.running():
            if case.pr == pr.number or (case.pr is None and case.span in active):
                await self.service.close(case.activation_id, "no_change", now, detail=detail)
        for row in mine:
            if row.state == "open":
                self.tasks.clear_wip(row.task)
                self.records.close_task(job, row.task, "merged" if pr.merged else "stopped", detail, now)
        if pr.merged and mine and not any(row.state in ("open", "merged") for row in mine):
            # Stopped while its pull request was open, which merged anyway: that is the run's merge.
            self.records.merged_after_close(job, mine[-1].task, detail, now)

    def _rerun_ci(self, payload: dict[str, Any], own: set[str], now: datetime) -> str:
        config = self.config
        pr = self.forgejo.pull(payload["pr"])
        if (
            pr.state != "open"
            or pr.merged
            or pr.base_repo != config.repo
            or pr.base_ref == config.trusted_ref
            or pr.base_ref not in own
        ):
            raise ValueError(f"#{pr.number} must be open into one of your working branches")
        reason = payload["reason"].strip()
        if not reason:
            raise ValueError("rerun_ci needs the evidence for a transient infrastructure failure")
        key = dict(watch_id=config.id, pr=pr.number, head_sha=pr.head_sha)
        repeat = (
            f"CI was already rerun once at {pr.head_sha[:10]}. "
            "Investigate the persistent failure or consult the director."
        )
        store = self.service.store
        if store.q.dispatch_ci_rerun(**key):
            raise ValueError(repeat)
        state, contexts = self.forgejo.ci(pr.head_sha)
        if state != "failure":
            raise ValueError(f"CI on #{pr.number} at {pr.head_sha[:10]} is {state}")
        runs = failed_action_runs(config.forgejo_url, config.repo, contexts)
        if not runs:
            raise ValueError(f"no failed Forgejo Actions run links at {pr.head_sha[:10]}")
        live = self.forgejo.pull(pr.number)
        if (
            live.state != "open"
            or live.merged
            or (live.head_sha, live.base_repo, live.base_ref) != (pr.head_sha, pr.base_repo, pr.base_ref)
        ):
            raise ValueError(f"#{pr.number} changed while finding its failed CI runs")
        # Reserve before sending writes. A partial or uncertain Forgejo response still consumes this attempt.
        with store.db:
            if not store.q.reserve_dispatch_ci_rerun(
                **key, run_ids=json.dumps(runs), reason=reason, created_at=_stamp(now)
            ):
                raise ValueError(repeat)
        for run in runs:
            self.forgejo.rerun_action_run(run)
        return f"reran CI runs {', '.join(map(str, runs))} for #{pr.number} at {pr.head_sha[:10]}"

    def _dismiss_review(self, payload: dict[str, Any], own: set[str]) -> str:
        pr = self.forgejo.pull(payload["pr"])
        if pr.base_ref not in own or pr.base_ref in (self.config.trusted_ref, "trunk"):
            raise ValueError(f"#{pr.number} is into {pr.base_ref}, outside your working branches")
        if pr.state != "open" or pr.merged:
            raise ValueError(f"#{pr.number} is not open")
        review_id = payload.get("review_id")
        reviews = [
            review
            for review in self.forgejo.reviews(pr.number)
            if review.state == "REQUEST_CHANGES"
            and not review.dismissed
            and (review_id is None or review.id == review_id)
        ]
        if not reviews:
            return f"no matching active change requests on #{pr.number}"
        if any(re.search(r"\bP0\b", review.body) for review in reviews):
            if not self._owner_answered_consultation(payload.get("consultation_id")):
                raise ValueError(
                    f"Refused to dismiss review on #{pr.number}: the review contains a P0 finding, "
                    "which may only be dismissed with the director's permission. Ask the director "
                    "with firestorm_consult first, then pass the answered consultation_id to dismiss_review."
                )
        for review in reviews:
            self.forgejo.dismiss_review(pr.number, review.id, reason=payload["reason"])
        return f"dismissed review {', '.join(str(review.id) for review in reviews)} on #{pr.number}"

    def _exempt_ledger_rows(self, payload: dict[str, Any], now: datetime) -> str:
        ref, name, consultation_id = payload["ref"], payload["name"], payload.get("consultation_id")
        if ref not in self._own_branches() or ref == self.config.trusted_ref:
            raise ValueError(f"refused: {ref} is not an owned working branch")
        if (ref, name) not in {
            (r["ref"], r["name"]) for r in self.ledgers.status(self.config.id) if r["state"] == "tracked"
        }:
            raise ValueError(f"refused: ledger {name} is not tracked on {ref}")
        if not self._owner_answered_consultation(consultation_id):
            raise ValueError(
                f"refused: exempt_ledger_rows requires an owner-answered consultation for {self.config.id}"
            )
        rows = list(dict.fromkeys(payload["rows"]))
        with self.records.db:
            for row_label in rows:
                self.service.store.q.insert_ledger_row_exemption(
                    watch_id=self.config.id,
                    ref=ref,
                    ledger_name=name,
                    row_label=row_label,
                    consultation_id=consultation_id,
                    reason=payload["reason"],
                    created_at=_stamp(now),
                )
        return f"exempted {len(rows)} row(s) on {name} ({ref}) under consultation {consultation_id}"

    @property
    def allocation(self) -> AssignmentAllocation:
        allocation = self.config.allocation
        assert allocation is not None
        return allocation

    def _require_token(self, bucket: str, *, after_reservations: bool = False) -> None:
        job = self.config.id
        reservations = (
            self.service.web_store.wq.job_assignment_reservations(job_id=job).fetchall() if after_reservations else ()
        )
        occupancy = self.service.store.assignment_occupancy(job)
        if reservations:
            occupancy = with_assignment_reservations(occupancy, reservations)
        reason = self.allocation.hold_reason(bucket, occupancy)
        if reason:
            raise ValueError(reason)

    def _allocation_guidance(self, *, compact: bool = False) -> str:
        allocation = self.allocation
        occupancy = self.service.store.assignment_occupancy(self.config.id)
        buckets = ", ".join(
            f"{ASSIGNMENT_POLICY.label(bucket)} {occupancy.by_bucket[bucket]}/{allocation.limits[bucket]}"
            for bucket in ASSIGNMENT_POLICY.keys
        )
        summary, separator, advice = self._wake_text(
            "allocation",
            used=occupancy.total,
            capacity=allocation.tokens,
            buckets=buckets,
            # Older pinned fragments use this boolean to assert a fixed beneficiary.
            # Keep their framing, but let installed policy speak for the reservation.
            reserved=False,
        ).partition("\n")
        # The first line of the shipped or pinned fragment is its compact framing.
        # Include the policy-owned reminder in that summary, not just the full advice.
        if allocation.reserves_last_token(occupancy):
            notice = f"The pool reserves one token for {ASSIGNMENT_POLICY.last_token_recipient}."
            summary = f"{summary} {notice}" if summary else notice
        return summary if compact else summary + separator + advice

    # -- what the head asked for -------------------------------------------------

    async def _carry_out(
        self, action: str, payload: dict[str, Any], now: datetime, *, root_id: str | None = None
    ) -> str:
        """An action as its Starlark implementation has it: each harness binding it calls, carried out in
        order by what owns it."""
        actions = (
            prime_actions()
            if self.service.conversation
            else for_job(
                self.service.instance_root,
                self.config.id,
                template=self.config.template,
                invoke=True,
                repository=(self.config.forgejo_url.rstrip("/"), self.config.repo),
            )
        )
        said = [
            await self._bound(BINDINGS[binding], args, now, root_id=root_id)
            for binding, args in actions.effects(action, payload)
        ]
        return "; ".join(said) if said else f"{action} asked for nothing"

    async def _bound(self, action: str, payload: dict[str, Any], now: datetime, *, root_id: str | None = None) -> str:
        """One harness binding, by the action that has always carried it out."""
        commands.require_attachment(action, self.config)
        if action == "scout":
            if self.service.conversation or self.config.interactive:
                raise ValueError("scout is available only to storm supervisors")
            return self.searches.queue_scout(payload, now, root_id)
        if action == "set_title":
            if self.service.web_store.set_job_title(self.config.id, payload["title"]):
                return f"set the title to {payload['title']}"
            return "left the title unchanged (already set or pinned by the director)"
        config, own = self.config, self._own_branches()
        if action == "refresh_trusted_ref":
            return self.refreshes.request(payload["branch"])
        if action == "investigate_failure":
            return self.investigators.request(payload, now)
        if action == "record_external_incident":
            return self.incidents.record(payload, now)
        if action == "record_negative_finding":
            if self.service.conversation or self.config.interactive:
                raise ValueError("only a project-bound prime can record a negative finding")
            self.service.web_store.topics.negative_finding(config.id, payload["key"], payload["summary"], now)
            return f"recorded negative finding {payload['key']} as passive project context"
        if action == "track_ledger":
            return self.ledgers.track(config.id, config.trusted_ref, own, payload, now)
        if action == "untrack_ledger":
            if payload.get("exempt"):
                return self._exempt_ledger_rows(payload, now)
            return self.ledgers.untrack(config.id, payload, now)
        if action == "rerun_ci":
            return self._rerun_ci(payload, own, now)
        if action == "grade_turn":
            tracked = {item["name"] for item in self.ledgers.status(config.id) if item["state"] == "tracked"}
            unknown = [name for name in payload.get("focus_ledgers", []) if name not in tracked]
            if unknown:
                raise ValueError(
                    f"focus_ledgers names {', '.join(unknown)}, which this prime does not track; "
                    "name ledgers you track with track_ledger"
                )
            self.records.put_goal_loop(config.id, payload, now)
            unaccounted = self.unaccounted_debt()
            unaccounted_count = sum(len(rows) for rows in unaccounted.values())
            if payload["grade"] == "verified_wait" and unaccounted_count > 0 and self._has_free_implementer_capacity():
                detail = ", ".join(f"{name}: {len(rows)}" for name, rows in sorted(unaccounted.items()))
                observe_decision(
                    self.service.store,
                    config.id,
                    source="premature_victory_gate",
                    scope=detail,
                    kind="outstanding",
                    label=f"verified_wait with {unaccounted_count} unaccounted debt rows ({detail})",
                    now=now,
                    max_gap_s=2 * config.interval_seconds,
                )
                return f"recorded your grade, verified_wait, with WARNING: {unaccounted_count} unaccounted debt row(s) remain ({detail}) while implementer capacity is free; dispatch work or record owner-answered exempt_ledger_rows"
            return f"recorded your grade, {payload['grade']}, and your focus"
        if action in cross_storm.ACTIONS:
            return await cross_storm.carry_out(self, action, payload, now, root_id=root_id)
        if action == "steer_goal":
            return self._steer_goal(payload)
        if action == "queue_plan_item":
            return self._queue_plan_item(payload)
        if action == "attach_minion":
            kind, attached = commands.attach_minion(
                self.service.web_store,
                config.id,
                payload["minion"],
                note=f"{config.id} attached the {payload['minion']} minion",
                instance_root=self.service.instance_root,
            )
            message = ATTACHMENT_POLICY.capabilities[kind].attached_message
            return f"attached the {kind} minion: {message}. Attached: {', '.join(attached) or 'none'}"
        if action == "rebase_pull":
            if config.rebase is None:
                raise ValueError("this workflow has no rebase fragment")
            pr = self.forgejo.pull(payload["pr"])
            if not self.tasks.rebases.allowed(pr):
                raise ValueError(f"#{pr.number} is not an eligible open pull request for this job")
            row = next(
                (
                    row
                    for row in self.records.tasks(config.id)
                    if row.state == "open"
                    and row.base == pr.base_ref
                    and (row.pr == pr.number or row.task == self._task_of(pr.head_ref))
                ),
                None,
            )
            if row is None:
                raise ValueError(f"#{pr.number} needs an existing assignment before it can be rebased")
            base = self.forgejo.branch_head(pr.base_ref)
            if not base or base != pr.base_sha:
                raise ValueError("pull request and branch tip do not agree on the base")
            if not self.tasks.rebases.intake(pr, now, lane="managed", span=row.task, requested=True):
                raise ValueError("the pinned follow policy declined this rebase request")
            self._link_plan_pull(pr.number, root_id)
            operation = self.tasks.rebases.remember(row.task, pr, base, now, requested=True)
            return f"rebase of #{pr.number} at {pr.head_sha[:10]} onto {base[:10]} is {operation.state}"
        if action == "request_review":
            pr = self.forgejo.pull(payload["pr"])
            if pr.state != "open":
                raise ValueError(f"#{pr.number} is not an open pull request")
            reviewer = next(
                (job["id"] for job in self.service.web_store.jobs() if job["tracker"] == f"forgejo:{config.repo}"), None
            )
            if reviewer is None:
                raise ValueError(f"no review watch covers {config.repo}")
            self._link_plan_pull(pr.number, root_id)
            self.service.store.request_review(
                reviewer,
                pr.number,
                requester=config.id,
                agent_id=f"head:{config.id}",
                note=payload.get("note", ""),
                now=now,
            )
            self.service.web_store.submit_watch_trigger(
                reviewer,
                source=f"supervisor:{config.id}",
                reason=f"{config.id} asked for a review of #{pr.number}",
                retry=[pr.number],
            )
            return f"review of #{pr.number} is queued with {reviewer}"
        if action == "spawn_task":
            if legacy_refresh_branch(payload["base"]):
                raise ValueError("trusted-ref refresh branches are reserved for Firestorm")
            if self.forgejo.branch_head(payload["base"]) is None:
                raise ValueError(f"there is no branch {payload['base']}")
            handed = payload.get("pr")
            identity = self.incidents.finisher_identity(payload, own)
            if identity and (task := self.incidents.active_assignment(identity)):
                return f"task {task.task} already owns this incident for #{handed}"
            existing = None
            self._require_token(
                ASSIGNMENT_POLICY.task_bucket(has_pr=handed is not None), after_reservations=bool(identity)
            )
            if handed is not None:
                pr = self.forgejo.pull(handed)
                if legacy_refresh_branch(pr.head_ref):
                    raise ValueError(
                        f"#{pr.number} is on a retired refresh branch; assign independent changes on a working branch"
                    )
                if pr.author != config.login:
                    raise ValueError(f"#{pr.number} was opened by {pr.author}, not {config.login}")
                if pr.state != "open" or pr.base_ref != payload["base"]:
                    raise ValueError(f"#{pr.number} is not an open pull request into {payload['base']}")
                existing = next(
                    (
                        row
                        for row in self.records.tasks(config.id)
                        if row.state == "open" and (row.pr == handed or row.task == self._task_of(pr.head_ref))
                    ),
                    None,
                )
                if existing is not None and not self._parked_task(existing.task):
                    raise ValueError(f"#{handed} already belongs to open task {existing.task}")
            slice_item = payload.get("item") or ""
            slice_rows = list(dict.fromkeys(payload.get("rows") or ()))
            if slice_item or slice_rows:
                wanted_rows = set(slice_rows)
                for s in self._open_task_slices():
                    if s.base_ref != payload["base"] or (existing is not None and s.task == existing.task):
                        continue
                    if (
                        slice_item
                        and s.item == slice_item
                        and (not s.row_label or not wanted_rows or s.row_label in wanted_rows)
                    ):
                        raise ValueError(
                            f"refused: slice overlaps open task {s.task} on {slice_item} ({payload['base']})"
                        )
                    if s.row_label and s.row_label in wanted_rows:
                        raise ValueError(
                            f"refused: row {s.row_label} already reserved by open task {s.task} on {payload['base']}"
                        )
            task = self.records.add_task(
                config.id,
                title=payload["title"],
                brief=payload["brief"],
                base=payload["base"],
                now=now,
                pr=handed,
                allow_new_tests=payload.get("allow_new_tests", False),
                supersedes=existing.task if existing is not None else None,
                incident_identity=identity,
                item=slice_item,
                rows=slice_rows,
                root_id=self._link_plan_pull(handed, root_id) if handed is not None else root_id,
            )
            self.searches.converted(task, payload["base"], payload["brief"], payload["title"])
            if handed is not None:
                return f"task {task} takes over #{handed}; a finisher starts on it when a slot is free"
            return f"task {task} is queued against {payload['base']}; an implementer starts on it when a slot is free"
        if action == "stop_task":
            working = self._worked_pull(payload["task"])
            if working is not None:
                raise ValueError(
                    f"task {payload['task']}'s pull request #{working} is open and its minion is working it; "
                    "a pull request waiting on CI or a review holds no token. If it is redundant, "
                    f"subsumed or abandoned, close it with close_pull {{pr: {working}, reason}}, which "
                    "stops the task too."
                )
            row = self.records.task(config.id, payload["task"])
            if row is None or row.state != "open":
                raise ValueError(f"task {payload['task']} is not open")
            self.tasks.rebases.cancel(row.task, now)
            for case in self.tasks.running():
                if case.span == row.task:
                    await self.service.close(case.activation_id, "failed", now, detail=f"stopped: {payload['reason']}")
            self.records.close_task(config.id, row.task, "stopped", payload["reason"], now)
            said = f"task {row.task} is stopped"
            if row.pr:
                return said
            pending = self.service.stopping | self.service.unreleased
            if any(case.activation_id in pending for case in self.tasks.cases.for_span(config.id, row.task)):
                return f"{said}; waiting to save unpublished work at {self.tasks.wip_ref(row.task)}"
            return f"{said}; {self._stopped_wip(row.task)}"
        if action == "create_branch":
            name, start = payload["branch"], payload.get("start", config.trusted_ref)
            if (
                not name.startswith(self._branch_namespace())
                or name == config.trusted_ref
                or legacy_refresh_branch(name)
            ):
                raise ValueError(f"a branch the head makes is under {self._branch_namespace()}")
            if self.forgejo.branch_head(name) is not None:
                raise ValueError(f"{name} already exists")
            sha = self.forgejo.create_branch(name, start)
            self.records.add_branch(config.id, name, start, sha, now)
            return f"created {name} from the forge's {start} at {sha[:10]}; pull requests into it merge here"
        if action == "adopt_branch":
            name = payload["branch"]
            if (
                not name.startswith(self._branch_namespace())
                or name == config.trusted_ref
                or legacy_refresh_branch(name)
            ):
                raise ValueError(f"a branch the head adopts is under {self._branch_namespace()}")
            sha = self.forgejo.branch_head(name)
            if sha is None:
                raise ValueError(f"there is no branch {name}")
            store, web = self.service.store, self.service.web_store
            # Serialize competing branch claims in the dispatch database.
            with store.q.transaction(mode="IMMEDIATE") as tx:
                owners = store._branch_owners(web, config.repo_key, config.repo, name)
                owners.update(row.owner_job_id for row in web.q.open_pr_head_owners(repo=config.repo_key, branch=name))
                owners.discard(config.id)
                if owners:
                    raise ValueError(f"cannot adopt {name}; already owned by {', '.join(sorted(owners))}")
                tx.insert_dispatch_branch(
                    watch_id=config.id, branch=name, base="(adopted)", sha=sha, created_at=_stamp(now)
                )
            if config.interactive:
                return f"adopted {name} at {sha[:10]}; call register_pr for any existing open PR on it"
            return f"adopted {name} at {sha[:10]}; pull requests into it merge here"
        if action == "open_pull":
            head = payload["head"]
            if config.interactive:
                if self.service.store.branch_owner(self.service.web_store, config.repo_key, config.repo, head) != config.id:
                    raise ValueError(f"{head} is not assigned to this job")
            elif head not in own and not self._is_task_branch(head):
                raise ValueError(f"{head} is not a branch this job made")
            pr = self.forgejo.open_pull(
                head=payload["head"], base=payload["base"], title=payload["title"], body=payload["body"]
            )
            self.service.web_store.register_pr_ownership(config.repo_key, pr, config.id)
            self._link_plan_pull(pr.number, root_id)
            return f"opened #{pr.number} ({pr.html_url})"
        if action == "register_pr":
            pr = self.forgejo.pull(payload["pr"])
            web = self.service.web_store
            if self.service.store.branch_owner(web, config.repo_key, config.repo, pr.head_ref) != config.id:
                raise ValueError(f"#{pr.number} must be on a branch assigned to this job")
            if pr.state != "open" or pr.merged or pr.author != config.login:
                raise ValueError(f"#{pr.number} must be an open PR authored by {config.login}")
            self.service.web_store.register_pr_ownership(config.repo_key, pr, config.id)
            self._link_plan_pull(pr.number, root_id)
            return f"registered #{pr.number} for {config.id}"
        if action == "edit_pull":
            pr = self.forgejo.pull(payload["pr"])
            if pr.author != config.login:
                raise ValueError(f"#{pr.number} was opened by {pr.author}, not {config.login}")
            if self.service.conversation:
                self._require_pull_owner(pr, own)
            self.forgejo.edit_pull(pr.number, title=payload.get("title"), body=payload.get("body"))
            if payload.get("body") is not None and pr.head_ref in own and pr.base_ref not in own:
                return (
                    f"edited #{pr.number}. Update the integration description only when a tracked ledger reaches zero, "
                    "the goal's scope changes, or you are ready to finish."
                )
            return f"edited #{pr.number}"
        if action == "dismiss_review":
            if commands.has_cross_job_control(config):
                raise ValueError("dismiss_review is for the prime that owns the pull request's target branch")
            return self._dismiss_review(payload, own)
        if action == "close_pull":
            pr = self.forgejo.pull(payload["pr"])
            self._require_same_pull_repo(pr)
            if pr.state != "open" or pr.merged:
                raise ValueError(f"#{pr.number} is not open")
            authorization = ""
            if (consultation_id := payload.get("consultation_id")) is not None:
                principal = self._authorized_close_consultation(consultation_id, pr)
                if principal is None:
                    approver = "the director or a delegate" if pr.author == config.login else "the director"
                    raise ValueError(
                        f"closing #{pr.number} requires a consultation for {config.id} referencing #{pr.number}, "
                        f"with the fixed 'close-pr-{pr.number}' immediate-close option selected without a note by {approver}"
                    )
                authorization = f" (consultation {consultation_id[:8]}, answered by {principal})"
            else:
                if pr.author != config.login:
                    raise ValueError(
                        f"#{pr.number} was opened by {pr.author}, not {config.login}; ask the director and pass consultation_id"
                    )
                if not commands.has_cross_job_control(config):
                    self._require_pull_owner(pr, own)
            self.forgejo.comment(
                pr.number, f"Closed by supervisor {config.id}{authorization}: {payload['reason']}"
            )
            if (
                not config.policy.visible_follow_up_hold
                and not self.service.store.pull_held(config.repo_key, pr.number)
                and config.policy.hold_label in pr.labels
            ):
                self.forgejo.remove_label(pr.number, config.policy.hold_label)
            closed = self.forgejo.close_pull(pr.number)
            self.service.web_store.observe_owned_pr(config.repo_key, closed)
            # The task on it, by its record, its minion's cases or its branch: stopped, so its token and
            # its open-pull-request slot are free now.
            stopped = []
            for row in self.records.tasks(config.id):
                if row.state != "open" or not (
                    row.pr == pr.number
                    or row.task == self._task_of(pr.head_ref)
                    or any(case.pr == pr.number for case in self.tasks.cases.for_span(config.id, row.task))
                ):
                    continue
                self.tasks.rebases.cancel(row.task, now)
                for case in self.tasks.running():
                    if case.span == row.task:
                        await self.service.close(
                            case.activation_id,
                            "failed",
                            now,
                            detail=f"stopped: #{pr.number} closed: {payload['reason']}",
                        )
                self.records.close_task(config.id, row.task, "stopped", payload["reason"], now)
                stopped.append(row.task)
            return (
                f"closed #{pr.number}"
                + (f" and stopped task {', '.join(map(str, stopped))}" if stopped else "")
                + "; its branch and commits stay on the forge"
            )
        if action == "spawn_supervisor":
            self._require_token(ASSIGNMENT_POLICY.child_bucket)
            # A child works on part of its parent's plan: it reads that plan and the parent's checkout too.
            readable = payload.get("readable") or [str(path) for path in config.readable_paths]
            readable = list(
                dict.fromkeys(
                    [
                        *readable, str(self.service.instance_root / "ledgers" / config.id),
                        str(self._head_worktree(prefer_existing=True)),
                    ]
                )
            )
            made = commands.create_supervisor(
                self.service.web_store,
                name=payload["name"],
                title=payload["title"],
                goal=payload["goal"],
                parent=config.id,
                readable=readable,
                project={
                    "name": config.repo,
                    "forge": config.forgejo_url,
                    "clone": config.clone_url,
                    "trusted_ref": config.trusted_ref,
                },
                template=config.template,
                instance_root=self.service.instance_root if self.service.bound and self.service.bound.bundle else None,
                root_id=root_id,
            )
            self.records.put_child(config.id, made["job_id"], "running", now)
            return f"started prime {made['job_id']}; you hear when it finishes"
        if action == "stop_supervisor":
            started = {row.child: row.state for row in self.records.children(config.id)}
            if started.get(payload["name"]) != "running":
                raise ValueError(f"{payload['name']} is not a running prime you started")
            self.records.put_child(config.id, payload["name"], "stopped", now)
            return f"stopped prime {payload['name']}: its token is yours again ({payload['reason']})"
        if action == "finish":
            if self.refreshes.pending():
                raise ValueError("the trusted-ref refresh is still in flight")
            remaining = self.unexempted_debt()
            if remaining:
                detail = ", ".join(f"{name}: {len(rows)}" for name, rows in sorted(remaining.items()))
                raise ValueError(
                    f"refused: cannot finish with {sum(len(rows) for rows in remaining.values())} open unexempted "
                    f"debt row(s) ({detail}); retire them or record owner-answered exempt_ledger_rows first"
                )
            for head in self._heads_running():
                await self.service.close(head.activation_id, "finished", now, detail=payload["summary"])
            if config.parent:
                self.records.put_child(config.parent, config.id, "finished", now)
            # Done: it runs nothing and holds no token until new work resurrects it.
            notified_parent = storms.finish(self.service.web_store, config.id, summary=payload["summary"])
            # If the transition queued a durable notice for this parent, don't wake it via dispatch as well.
            if config.parent and config.parent != notified_parent:
                self.records.event(
                    config.parent, f"Prime {config.id} finished: {payload['summary']}", now, root_id=root_id
                )
            return "finished"
        raise ValueError(f"unknown action {action}")

    # -- the head ----------------------------------------------------------------

    async def _watch_efficacy(self, now: datetime) -> None:
        """Sample the run's Efficacy Scorecard at its configured interval, at no model cost. A new alarm is
        recorded as a finding with its dossier as evidence, then handed to the auditor if configured."""
        if self._efficacy_at is not None and now - self._efficacy_at < timedelta(
            seconds=self.config.watchdog_every_seconds
        ):
            return
        if not self._heads_running() and any(row.state == "finished" for row in self.records.heads(self.config.id)):
            return  # A finished prime has no run left to land.
        self._efficacy_at = now
        watchdog = Watchdog(self, thresholds=self.config.watchdog_thresholds)
        try:
            has_auditor = bool(self.config.watchdog_authority)
            sample = watchdog.sample(now)
            if sample.wake:
                dossier = watchdog.dossier(sample.card)
                for alarm in sample.fresh:
                    if alarm["name"] in ("priority_stall", "premature_victory_stall"):
                        self.records.event(self.config.id, f"{alarm['detail']} {alarm['recommendation']}", now)
                await watchdog.act(
                    ADVISE,
                    REPORT_FINDING,
                    {
                        "severity": watchdog.initial_severity(sample.fresh, has_auditor),
                        "summary": "\n".join(f"{alarm['name']}: {alarm['detail']}" for alarm in sample.fresh),
                        "evidence": dossier,
                        "recommendation": "\n".join(alarm["recommendation"] for alarm in sample.fresh),
                    },
                    now,
                )
                if has_auditor:
                    store = self.service.store
                    with store.db:
                        store.q.queue_watchdog_handoff(
                            watch_id=self.config.id, alarm_key=sample.key, queued_at=now.isoformat(), dossier=dossier
                        )
            if has_auditor:
                await self._dispatch_watchdog_handoff(now)
        except (CheckoutError, ForgejoError, LedgerError, TattleError, OSError, ValueError, KeyError) as exc:
            log.warning("could not sample the efficacy of %s: %s", self.config.id, exc)

    async def _dispatch_watchdog_handoff(self, now: datetime) -> None:
        """Retry unhanded dossiers on the sampling cadence, independent of alarm cooldown."""
        job, store = self.config.id, self.service.store
        if any(row.state == "running" for row in self.records.audits(job)):
            return
        handoff = store.q.next_watchdog_handoff(watch_id=job)
        if handoff and await self._start_auditor(handoff.alarm_key, handoff.dossier, now):
            with store.db:
                store.q.complete_watchdog_handoff(watch_id=job, alarm_key=handoff.alarm_key)

    async def _start_auditor(self, alarm_key: str, dossier: str, now: datetime) -> bool:
        """Wake a bounded model auditor with the dossier and its authority; return whether it started."""
        config = self.config
        actor, prompt = self.service.bound.resolve_audit_activation(
            job=config.id, authority=config.watchdog_authority, dossier=dossier
        )
        attempt = len(self.records.audits(config.id)) + 1
        activation_id = self.service.activation_id("wd", 0, hashlib.sha256(alarm_key.encode()).hexdigest(), attempt)

        def record(**packet: Any) -> None:
            self.records.start_audit(config.id, activation_id, alarm_key, now)
            with self.service.store.db:
                self.service.store.q.insert_packet(
                    activation_id=activation_id,
                    graph_revision=packet["graph_revision"],
                    actor_profile_revision=packet["actor_profile_revision"],
                    actor=json.dumps(packet["actor"], sort_keys=True),
                    prompt=packet["prompt"],
                )

        # Whether bound explicitly or using the head's model, it holds no forge credential.
        reason = await self.service.launch(
            activation_id=activation_id,
            task_ref=f"watchdog:{config.id}",
            tasking=f"efficacy audit: {alarm_key}",
            worktree=self._head_worktree(prefer_existing=True),
            context={},
            record=record,
            forge=None,
            now=now,
            role=EFFICACY_AUDIT.session_class,
            actor_override=actor,
            prompt_override=prompt,
        )
        if reason:
            log.warning("could not wake the auditor of %s: %s", config.id, reason)
        return reason is None

    async def _tend_auditors(self, now: datetime) -> None:
        """An auditor's session ends when it settles, or when it outlasts its budget."""
        for row in self.records.audits(self.config.id):
            if row.state != "running":
                continue
            try:
                summary = await self.service.driver(
                    self.service.instance_root / "driver" / row.activation_id / "driver.sock"
                ).summary()
            except (OSError, ConnectionError, RuntimeError):
                await self.service.close(row.activation_id, "lost", now, detail="its runner is gone")
                continue
            if settled_model_failure(summary):
                await self.service.close(row.activation_id, "failed", now, detail="model turn failed")
            elif summary.get("agent_phase") == "settled" and not summary.get("is_streaming"):
                await self.service.close(row.activation_id, "finished", now, detail="the audit settled")
            elif now - datetime.fromisoformat(row.started_at) >= timedelta(seconds=EFFICACY_AUDIT.elapsed_seconds):
                await self.service.close(row.activation_id, "failed", now, detail="over its budget")

    def _stopped_by_parent(self) -> bool:
        parent = self.config.parent
        return bool(parent) and any(
            row.child == self.config.id and row.state == "stopped" for row in self.records.children(parent)
        )

    async def _end_if_stopped(self, now: datetime) -> None:
        """A parent stopped this supervisor: its head ends, as if it had finished, and is not restarted."""
        if not self._stopped_by_parent():
            return
        for head in self._heads_running():
            await self.service.close(head.activation_id, "finished", now, detail="stopped by its parent prime")

    def _head_request(self, now: datetime) -> Request | None:
        if self._stopped_by_parent():
            return None
        heads = self.records.heads(self.config.id)
        if any(row.state == "running" for row in heads):
            return None
        previous = heads[-1] if heads else None
        if previous and previous.activation_id in self.service.stopping | self.service.unreleased:
            return None  # The retiring runner may still be writing the shared Pi session.
        store = self.service.web_store
        conversation = bool(self.service.conversation)
        reload = store.q.pending_head_reload(job_id=self.config.id)
        if reload:
            predecessor = self.records.head(reload.session_id)
            if predecessor and predecessor.goal_digest == self._goal_digest():
                previous = predecessor
            else:
                store.reject_session_reload(reload.session_id, "The goal changed before the session could reload")
                reload = None
        state = previous.state if previous else ""
        sleeping = conversation and state == "hibernated"
        finished = not conversation and state == "finished"
        wake = (
            bool(reload)
            or (sleeping and store.conversation_wake_pending(self.config.id))
            or ((sleeping or finished) and store.has_due_head_wake(self.config.id, now))
        )
        # Only the latest head says whether the storm is done. An exact wake does not need work history.
        inspect = finished and not wake
        job = (store.job(self.config.id) or {}) if inspect else {}
        work = self._head_work_signal(previous, job) if inspect else ""
        action = self._offer_decision("head_offer", state, conversation, wake, work)
        if action == "wait" or (sleeping and not wake):
            return None
        if action == "settle" and inspect and not work:
            if job.get("state") not in (storms.DONE, *storms.HELD):
                storms.finish(store, self.config.id)  # A finished head can predate the job's done state.
            return None
        if action == "reopen" and inspect and work:
            if job.get("state") == storms.DONE:
                storms.resume(store, self.config.id)
        elif action != "offer" or inspect:
            raise ValueError(f"invalid head offer decision {action!r} for head state {state!r}")

        async def start(slot: int, now: datetime) -> dict[str, Any]:
            if self.service.conversation and self.service.web_store.job(self.config.id)["state"] in (
                storms.DONE,
                storms.STOPPED,
                storms.ARCHIVED,
                storms.PAUSED,
            ):
                return {"activation_id": None, "reason": "the conversation is closed or paused"}
            if reload and self.service.web_store.job(self.config.id)["state"] not in {"running", "needs_owner"}:
                return {"activation_id": None, "reason": "the job is closed or paused"}
            try:
                result = await self._start_head(previous, now, reload=reload)
            except CheckoutError as exc:
                result = {"activation_id": None, "reason": f"checkout failed: {exc}"[:300]}
            if reload and not result["activation_id"]:
                with store.db:
                    store.q.note_session_reload_wait(session_id=reload.session_id, error=result["reason"])
            return result

        return Request(
            job_id=self.config.id,
            key="head",
            request_class="unblock",
            worker=False,
            role=self._head_role,
            reason="the head is not running" if previous else "the head has not started",
            start=start,
        )

    def _state(self, now: datetime, *, checkout: str = "") -> str:
        """What a starting or resumed head is handed: what is open, never what has finished; the ledgers
        that matter; the plan's frontier; and its objective, subgoals and rubric."""
        config = self.config
        branches = [f"- {row.branch} (from {row.base} at {row.sha[:10]})" for row in self.records.branches(config.id)]
        children = [f"- {row.child} [{row.state}]" for row in self.records.children(config.id)]
        seen = mirror(
            self.service.instance_root,
            config.id,
            title=(self.service.web_store.job(config.id) or {}).get("title"),
            minions=config.minions,
            template=config.template,
            repository=(config.forgejo_url.rstrip("/"), config.repo),
            invoke=True,
        )
        restated = self._told_subgoals is not None and self._told_subgoals != config.subgoals
        return "\n".join(
            [
                *([mirror_text(seen)] if seen else []),
                *([checkout] if checkout else []),
                self._allocation_guidance(),
                "",
                "Your branches:",
                *(branches or ["- none"]),
                "Your tasks:",
                *self._task_lines(titles=True),
                *self.incidents.lines(),
                "Primes under you:",
                *(children or ["- none"]),
                *self._goal_loop_lines(),
                *self._plan_frontier(),
                "",
                self._standing(restated=restated) + self.service.web_store.topics.context(config.id, now),
            ]
        )

    def _goal_digest(self) -> str:
        return hashlib.sha256(self.config.goal.encode()).hexdigest()

    async def _redrive(self, now: datetime) -> None:
        """Stop a head that was given a goal that no longer stands. The next sweep starts it on a
        fresh session with the goal as it is now; continuing the old conversation would keep what
        it decided under the old goal. A head started before goals were recorded counts as stale."""
        for head in self._heads_running():
            if self.records.head(head.activation_id).goal_digest != self._goal_digest():
                if await self.service.stop(head.activation_id) and head.activation_id not in self._redriven:
                    self._redriven.add(head.activation_id)
                    log.info(
                        "the goal of %s changed: stopping its head %s to start it afresh",
                        self.config.id,
                        head.activation_id,
                    )

    def _interactive_branches(self, recorded: Any) -> tuple[str, ...]:
        config = self.config
        owned = self.service.web_store.q.owned_pr_branches(owner_job_id=config.id, repo=config.repo_key)
        return (*(row.branch for row in recorded), *(row.head_ref for row in owned))

    def _head_worktree(self, *, prefer_existing: bool = False) -> Path:
        chat = self.root / "head"
        if self.config.interactive or self.service.conversation:
            return chat
        storm = self.storm_root / "head"
        if prefer_existing and not storm.exists():
            return chat  # A live head can keep its original cwd on promotion.
        return storm

    def hibernation_checkout(self) -> ResumeCheckout | None:
        if self.service.web_store.fork_metadata(self.config.id):
            # Fork Git inspection must remain inside its local-only sandbox.
            raise CheckoutError("a local-only fork cannot be verified by the dispatcher")
        if not self.config.interactive:
            return None  # Read-only conversations still start from the trusted ref.
        return self.chat_checkout.resume_checkout(self._head_worktree())

    def _parked_checkout(self, heads: list[Any], previous: Any) -> str | None:
        """Keep the last park checkpoint through failed wake attempts, but not through a live turn."""
        for head in reversed(heads):
            if head.session_root != previous.session_root:
                break
            if head.state == "hibernated":
                row = self.service.web_store.q.conversation_hibernation(session_id=head.activation_id)
                return row.checkout if row else None  # Legacy parking had no checkout checkpoint.
            if head.state not in {"failed", "lost"}:
                break
            if self.service.runner_may_have_taken_input(head.activation_id):
                break
        return None

    def reload_checkout(self, transcript: Path, pi_id: str) -> list[str | int]:
        """Pin the actual retained workspace, never run Git against runner-controlled state."""
        cwd = saved_transcript_cwd(transcript, pi_id)
        candidates = (self.root / "head", self.storm_root / "head")
        path = next((p for p in candidates if not p.is_symlink() and str(p.resolve()) == cwd), None)
        if path is None and cwd == str(control_cwd(transcript.parent).resolve()):
            path = self._head_worktree(prefer_existing=True)
        if path is None or not path.is_dir() or path.is_symlink():
            raise CheckoutError("Pi's saved workspace is not the retained head checkout")
        stat = path.stat()
        return [str(path), stat.st_dev, stat.st_ino]

    async def _start_head(self, previous: Any, now: datetime, *, reload: Any = None) -> dict[str, Any]:
        config = self.config
        conversation = self.service.conversation
        heads = self.records.heads(config.id)
        first = previous is None
        start_idle = bool(
            conversation and any(self.service.initial_prompt_accounted_for(row.activation_id) for row in reversed(heads))
        )
        if previous is not None and not conversation and (
            previous.state == "rotated" or previous.goal_digest != self._goal_digest()
        ):
            previous = None  # A fresh storm head reads the current goal, plan and tasks.
        fork = self.service.web_store.fork_metadata(config.id)
        parked = self._parked_checkout(heads, previous) if config.interactive and conversation and previous else None
        resume_checkout = None
        worktree = self.root / "head"
        model, compact_at = config.chat_model, config.compact_at_tokens
        if reload:
            workspace = json.loads(reload.checkpoint)
            settings = json.loads(reload.settings)
            pi_id = settings["pi_id"]
            session_dir = self.service.instance_root / "activations" / previous.session_root / "pi-session"
            try:
                transcript = worker_pi_transcript(session_dir, pi_id)
                if self.reload_checkout(transcript, pi_id) != workspace:
                    raise CheckoutError("the retained reload checkout changed")
            except (OSError, ValueError) as exc:
                raise CheckoutError(str(exc)) from exc
            worktree = Path(workspace[0])
            trunk_sha, branch, start_idle = None, None, True
            model, compact_at = self.service.reload_settings(reload.session_id, settings)
        elif fork:
            # Resume the independent local snapshot as-is. In particular, never fetch
            # or check out through an actor-writable Git config/hook on the host.
            # Such a callback would run outside the actor's credential/mount boundary.
            trunk_sha, branch = fork["commit_sha"], fork["branch"]
            if worktree.is_symlink() or not worktree.is_dir():
                raise CheckoutError("the local-only fork worktree is unavailable")
        elif parked is not None:
            worktree = self._head_worktree()
            resume_checkout = self.chat_checkout.resume_checkout(worktree)
            if resume_checkout.checkpoint() != parked:
                raise CheckoutError("the parked workspace identity, branch, or local commit changed")
            # The retained worktree includes the index, untracked files, and unpublished commits.
            # Do not fetch, switch, recreate it, or record a new branch grant on this path.
            trunk_sha, branch = None, resume_checkout.branch
            start_idle = True
        else:
            checkout = self.chat_checkout if conversation or config.interactive else self.checkout
            trunk_sha = checkout.fetch_ref(config.trusted_ref)
            self.service.workspace(0, trunk_sha, role=HEAD)
            worktree = self._head_worktree()
            existing_branches = self.records.branches(config.id) if config.interactive else []
            owned = self._interactive_branches(existing_branches) if config.interactive else ()
            restore = (
                self.service.web_store.q.collected_worktree_branch(job_id=config.id)
                if config.interactive and conversation and not (worktree / ".git").exists()
                else None
            )
            restored_branch = restore.workspace_branch if restore else None
            if restored_branch and restored_branch not in owned:
                raise CheckoutError(f"collected worktree was not on a recorded branch: {restored_branch}")
            if restored_branch or existing_branches:
                branch = restored_branch or existing_branches[-1].branch
                try:
                    base_sha = checkout.fetch_ref(branch)
                except CheckoutError:
                    base_sha = trunk_sha
            else:
                branch = f"{config.policy.branch_prefix}work"
                base_sha = trunk_sha
            if config.interactive:
                worktree = checkout.checkout_session(worktree, branch, base_sha, owned=owned)
                branch = checkout.session_branch(worktree)
            else:
                worktree = checkout.checkout_at(worktree, trunk_sha)
            if config.interactive and not existing_branches:
                self.records.add_branch(config.id, branch, config.trusted_ref, trunk_sha, now)
                if conversation and conversation_policy(conversation["mode"]).owns_worktree:
                    self.service.refresh_conversation_branch(branch)
        root = previous.session_root if previous else ""
        saved = pi_id if reload else self.service.saved_session(root) if root else None
        attempt = len(heads) + 1
        pin = "resume" if reload else resume_checkout.sha if resume_checkout else trunk_sha
        activation_id = self.service.activation_id("sv", 0, pin, attempt)
        if self._pins_head_checkout():
            checkout_sha = trunk_sha or self.checkout.detached_head(worktree)
            try:
                self.checkout.verify_detached_head(worktree, checkout_sha)
            except CheckoutError:
                if reload:
                    raise  # Reload promises to retain its verified checkout.
                self.checkout.restore_detached_head(worktree, checkout_sha)
            self._seed_checkout_pin(activation_id, worktree, checkout_sha)
        context = dict(
            job=config.id,
            title=config.title,
            goal=config.goal,
            parent=config.parent,
            repo=config.repo,
            forge_url=config.forgejo_url,
            trusted_ref=config.trusted_ref,
            trusted_sha=trunk_sha,
            checkout=str(worktree.resolve()),
            readable=[str(path) for path in config.readable_paths],
            branch_prefix=config.policy.branch_prefix,
            login=config.login,
            slots=config.slots,
            resumed=bool(saved),
            local_only=bool(fork),
            state="" if start_idle or conversation or config.interactive else self._state(
                now, checkout=self._checkout_line(worktree, trunk_sha) if trunk_sha and not fork else "",
            ),
        )
        # It is told its subgoals as they stand now; a later restatement is told as superseding them.
        self._told_subgoals = config.subgoals

        def record(**packet: Any) -> None:
            self.records.start_head(config.id, activation_id, root if saved else activation_id, now, self._goal_digest())
            with self.service.store.db:
                self.service.store.q.insert_packet(
                    activation_id=activation_id,
                    graph_revision=packet["graph_revision"],
                    actor_profile_revision=packet["actor_profile_revision"],
                    actor=json.dumps(packet["actor"], sort_keys=True),
                    prompt=packet["prompt"],
                )

        actor, prompt, forge, system_prompt = None, None, None, None
        if config.text_only:
            prompt = config.goal
        elif config.interactive:
            actor = dict(self.service.bound.actors[IMPLEMENTER])
            # The task actor's elapsed budget would expire while the director is away between turns.
            actor["budget"] = {key: limit for key, limit in actor["budget"].items() if key != "max_elapsed_seconds"}
            if not start_idle:
                prompt = self._conversation_text(
                    "implementer",
                    context,
                    branch=branch,
                    director_access=config.apex,
                    can_finish=not conversation or self.service.web_store.conversation_allows_auto_close(
                        config.id, conversation["mode"], runner_finish=True,
                    ),
                    suggest_title=bool(
                        not heads and conversation and conversation["title"] == config.title
                        and not conversation["title_pinned"]
                    ),
                )
            if config.agent_token and not fork:
                forge = {
                    "token": self.tasks.token,
                    "host": config.forgejo_url,
                    "repo": config.repo,
                    "user": config.login,
                    "name": config.author_name,
                    "email": config.author_email,
                }
        elif config.initial_prompt is not None:
            system_prompt = self._conversation_text("apex_system", context)
            prompt = config.initial_prompt
            if saved and not conversation:
                prompt = self._conversation_text("apex_resume", context)
        elif conversation:
            system_prompt = self._conversation_text("investigation_system", context)
            prompt = config.goal
        conversation_settings = (self.service.web_store.conversation_configuration(config.id) or {}) if conversation else {}
        if prompt and conversation_settings.get("bounded"):
            prompt += (
                "\n\nThis is a bounded assignment. When it is done, call firestorm_supervise with "
                'action="finish" and a short summary with results and any PR or branch references. '
                "Then let the turn settle; don't wait for a reply from the tool. "
                "If you still need input or need to resume the assignment later, do not call finish."
            )
        if conversation and previous is not None and any(
            row.state == "hibernated" and row.session_root == previous.session_root for row in heads
        ):
            if not saved:
                return {"activation_id": None, "reason": "saved conversation session is unavailable"}
            start_idle = True
        envelopes = self.service.web_store.envelopes
        root_id = envelopes.cause(job_cause(config.id)) if first else None
        if previous and previous.state == "lost":
            root_id = envelopes.active_root(previous.activation_id)
        reason = await self.service.launch(
            activation_id=activation_id,
            task_ref=f"goal:{config.id}",
            tasking=config.title or config.id,
            worktree=worktree,
            context=context,
            record=record,
            forge=forge,
            now=now,
            role=self._head_role,
            # Director MCP sessions retain the sandbox even when their tool scope is instance-wide.
            unsandboxed=config.apex and not (fork or conversation_settings.get("created_by")),
            root_id=root_id,
            actor_override=actor,
            model_override=model,
            compact_at_tokens=compact_at,
            # A fresh session is shown what the director attached; a continued one already has it.
            attachments=list(config.attachments) if config.attachments and not saved and not start_idle else None,
            prompt_override=prompt,
            system_prompt=system_prompt,
            resume=(root, saved) if saved else None,
            start_idle=start_idle,
        )
        if reason:
            return {"activation_id": None, "reason": reason}
        if reload:
            with self.service.web_store.db:
                self.service.web_store.q.complete_session_reload(
                    session_id=reload.session_id, successor_id=activation_id
                )
        if not conversation and not config.interactive:
            self._announced_allocation = self._allocation_guidance()
        return {
            "activation_id": activation_id,
            "reason": "the head continues its session" if saved else "the head started",
        }

    def _conversation_text(self, kind: str, context: dict[str, Any], **extra: Any) -> str:
        return fragment("prime_conversation", self.service.bound.bundle, kind=kind, **context, **extra).strip()

    async def _send(self, activation_id: str, message: str, key: str) -> None:
        try:
            await self.service.messenger(activation_id).send_message(key, message)
        except (OSError, ConnectionError, RuntimeError) as exc:
            raise ValueError(f"the runner did not take the message: {exc}") from exc

    def _consultation_scopes(self, session_id: str) -> set[str]:
        scopes: set[str] = set()
        for c in self.service.web_store.q.active_session_consultations(session_id=session_id).fetchall():
            if c.blocked_scope:
                scopes.add(c.blocked_scope)
            for ref in json.loads(c.evidence_refs or "[]"):
                if ref.startswith(("plan:", "ledger:")):
                    scopes.add(ref.partition(":")[2])
        if scopes:
            try:
                by_id = {item["id"]: tuple(item.get("rows") or ()) for item in self._plan_items()}
                scopes.update(u for item_id in list(scopes) for u in by_id.get(item_id, ()))
            except (OSError, RuntimeError, TattleError, ValueError, KeyError):
                pass
        return scopes

    def _idle(self, head: HeadCase) -> bool:
        """Whether nothing the head started is still going: a settled head in that state waits for
        nothing, unless an open consultation covers all remaining unaccounted debt (or no capacity is free)."""
        config = self.config
        if self._offered or self.tasks.running() or self.refreshes.pending():
            return False
        waiting = {row.turn for row in self.service.store.q.mend_observations(watch_id=config.id).fetchall()}
        if waiting - {"director", "out_of_scope"}:
            return False
        if any(row.state == "running" for row in self.records.children(config.id)):
            return False
        if not self.service.web_store.has_open_consultation_for_session(head.activation_id):
            return True
        scopes = self._consultation_scopes(head.activation_id)
        return self.unaccounted_rows_count(exclude_scope=scopes) > 0 and self._has_free_implementer_capacity()

    def _pins_head_checkout(self) -> bool:
        config = self.config
        return not (
            config.interactive or self.service.conversation or config.apex
            or self.service.web_store.fork_metadata(config.id)
        )

    def _seed_checkout_pin(self, activation: str, path: Path, sha: str) -> None:
        pin = self.service.instance_root / "driver" / activation / CHECKOUT_PIN
        try:
            pin.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
            with os.fdopen(os.open(pin, os.O_RDWR | os.O_CREAT | os.O_NOFOLLOW, 0o600), "r+") as stream:
                fcntl.flock(stream, fcntl.LOCK_EX | fcntl.LOCK_NB)
                write_checkout_pin(stream, self._checkout_line(path, sha))
        except OSError as exc:
            raise CheckoutError(f"could not publish the initial checkout pin: {exc}") from exc

    def _checkout_line(self, path: Path, sha: str) -> str:
        return f"Checkout: {path.resolve()} at {self.config.trusted_ref} {sha} (Git metadata is host-side)."

    @staticmethod
    def _checkout_quiescent(summary: dict[str, Any]) -> bool:
        phase = summary.get("agent_phase")
        ready = phase == "idle" and summary.get("start_idle") and summary.get("activation_started")
        return (phase == "settled" or ready) and not any(
            summary.get(key) for key in ("is_streaming", "pending_messages", "active_tools", "compacting", "switching_model")
        )

    async def _refresh_head_checkout(
        self, activation: str, socket: Path, driver: Any, summary: dict[str, Any], now: datetime,
    ) -> str | None:
        """Refresh even on quiet sweeps; None defers a wake, text is only for legacy runners."""
        if not self._pins_head_checkout():
            return ""
        legacy = "read_only_head" not in summary
        if not legacy and summary["read_only_head"] is None:
            # Promotion can retain a live runner from the old conversation.
            # Its launch binding, not today's job config, determines eligibility.
            return ""
        if not self._checkout_quiescent(summary):
            return None
        config = self.config
        path = self._head_worktree()  # Never use the retained writable chat worktree after promotion.
        if legacy and not path.exists():
            return ""  # A retained pre-protocol runner may still use the conversation path.
        try:
            identity = checkout_identity(path)
            if not legacy and summary["read_only_head"] != identity:
                raise CheckoutError("resident runner is not reading the managed head directory")
            old = self.checkout.detached_head(path)
        except (OSError, CheckoutError) as exc:
            log.warning("could not inspect the read-only head of %s: %s", config.id, exc)
            return "" if legacy else None
        try:
            target = self.checkout.fetch_ref(config.trusted_ref)
        except (OSError, CheckoutError) as exc:
            log.warning("could not fetch %s for the read-only head of %s: %s", config.trusted_ref, config.id, exc)
            target = old  # The local pin may still need recovery after an interrupted refresh.
        if legacy:
            # Pre-fence runners cannot safely share mutation with owner/mailbox admission.
            if target != old and await self._rotate_settled_head(
                activation, driver, now, "it predates the checkout refresh fence",
            ):
                return None
            return self._checkout_line(path, old)
        try:
            with socket.with_name(CHECKOUT_PIN).open("r+") as pin:
                fcntl.flock(pin, fcntl.LOCK_EX | fcntl.LOCK_NB)
                if old == target and read_checkout_pin(pin) == self._checkout_line(path, old):
                    return ""
                # An owner or mailbox admission can race the first summary while
                # fetching. Recheck now that new inputs cannot take the pin.
                current = await driver.summary()
                if current.get("phase") != "running" or not self._checkout_quiescent(current):
                    return None
                if current.get("read_only_head") != identity or checkout_identity(path) != identity:
                    raise CheckoutError("resident runner is no longer reading the managed head directory")
                old = self.checkout.detached_head(path)
                if read_checkout_pin(pin) != self._checkout_line(path, old):
                    # A dispatcher may have died before completing the transition.
                    write_checkout_pin(pin, None)
                    self.checkout.restore_detached_head(path, old)
                if old != target:
                    write_checkout_pin(pin, None)
                    try:
                        self.checkout.refresh_detached_head(path, target)
                    except CheckoutError as exc:
                        log.warning("could not refresh the read-only head of %s: %s", config.id, exc)
                        if checkout_identity(path) != identity:
                            raise CheckoutError("cannot restore a replaced worktree directory") from exc
                        self.checkout.restore_detached_head(path, old)
                        target = old
                if checkout_identity(path) != identity:
                    raise CheckoutError("the mounted worktree directory was replaced")
                write_checkout_pin(pin, self._checkout_line(path, target))
        except BlockingIOError:
            # Pi can already hold the pin for an extension-triggered turn. Do
            # not mutate it; ordinary delivery still uses runner/Pi admission.
            return ""
        except (OSError, RuntimeError) as exc:
            log.warning("could not verify the read-only head of %s: %s", config.id, exc)
            return None  # A failed restoration leaves the pin quarantined, including for direct inputs.
        return ""  # Pi receives the actual pin at turn admission, independent of wake delivery.

    async def _wake(self, now: datetime) -> None:
        """Tell a settled head everything that happened since it last heard, and wake one that
        has stalled with nothing in flight, once for each stall."""
        heads = self._heads_running()
        if not heads:
            return
        activation = heads[0].activation_id
        socket = self.service.instance_root / "driver" / activation / "driver.sock"
        driver = self.service.driver(socket)
        try:
            summary = await driver.summary()
        except (OSError, ConnectionError, RuntimeError):
            return
        phase = summary.get("agent_phase")
        ready = phase == "idle" and summary.get("start_idle") and summary.get("activation_started")
        if (phase != "settled" and not ready) or summary.get("is_streaming"):
            return
        if await self._refresh_head_harness(activation, driver, now):
            return
        if self.service.conversation:
            await self._tell_head(activation, self.records.wake_events(self.config.id), now)
            return
        checkout = await self._refresh_head_checkout(activation, socket, driver, summary, now)
        if checkout is None:
            return
        guidance, limits = self._allocation_guidance(), (self.allocation.tokens, dict(self.allocation.limits))
        if self._announced_allocation != guidance:
            # Tokens moving as work starts and ends is told with the next wake; the director changing
            # the limits is the head's to act on.
            self.records.event(self.config.id, guidance, now, ambient=self._announced_limits in (None, limits))
            self._announced_allocation, self._announced_limits = guidance, limits
        subgoals = self.config.subgoals
        if self._told_subgoals is not None and self._told_subgoals != subgoals:
            updated = "The director updated your subgoals."
            pending = self.records.q.undelivered_dispatch_events(watch_id=self.config.id).fetchall()
            if not any(row.text == updated for row in pending):
                self.records.event(self.config.id, updated, now)
        events = self.records.wake_events(self.config.id)
        # A summit, with no minion attached, dispatches nothing: it waits quietly for the director.
        if not events and self.config.minions and self._idle(heads[0]):
            last = self.service.store.q.last_actionable_dispatch_event(watch_id=self.config.id)
            idle_text = self._wake_text("idle", unaccounted="")
            if last is None or not last.text.startswith(idle_text):
                unaccounted = self.unaccounted_debt()
                detail = ", ".join(f"{name}: {len(rows)}" for name, rows in sorted(unaccounted.items()))
                text = self._wake_text("idle", unaccounted=detail)
                self.records.event(self.config.id, text, now)
                events = self.records.wake_events(self.config.id)
        if not events:
            return
        # Read the admitting runner's cursor, not the asynchronously ingested web transcript.
        # Old resident runners cannot fence admission, so give them full context on every wake.
        compaction_seq = summary.get("last_compaction_sequence")
        compacted = compaction_seq is not None and compaction_seq > self._seen_compaction_seq.get(activation, 0)
        # After a dispatcher restart we do not know which subgoals the resident head last received.
        restated = self._told_subgoals != subgoals
        full_context = restated or compacted or compaction_seq is None
        standing = self._standing(include_objective=full_context, compacted=compacted, restated=restated)
        if checkout:
            checkout = f"\n\n{checkout}"
        if await self._tell_head(
            activation,
            events,
            now,
            f"{checkout}\n\nWhat stands now:\n{self._present()}\n\n{standing}"
            + self.service.web_store.topics.context(self.config.id, now),
            expected_compaction_sequence=compaction_seq,
            # Pi may compact while preparing the notice-triggered turn, after runner admission.
            compaction_context=None if full_context else self._standing(restated=True),
        ):
            self._told_subgoals = subgoals
            if compaction_seq is not None:
                self._seen_compaction_seq[activation] = compaction_seq

    async def _tell_head(
        self,
        activation: str,
        events: list[Any],
        now: datetime,
        context: str = "",
        *,
        expected_compaction_sequence: int | None = None,
        compaction_context: str | None = None,
    ) -> bool:
        if not events:
            return False
        if self.service.conversation and self.service.web_store.conversation_finish_request(
            self.config.id, activation, parked=False,
        ):
            # Finish subsumes dispatcher receipts, not directed mailbox messages.
            self.records.delivered(self.config.id, events[-1].seq, now)
            return False
        message = "Firestorm, since you last heard:\n" + "\n".join(f"- [{row.at[:16]}] {row.text}" for row in events)
        command = f"wake:{self.config.id}:{events[-1].seq}"
        root = next((row.plan_root_id for row in events if not row.ambient and row.plan_root_id), None)
        if root:
            web = self.service.web_store
            with web.q.transaction(mode="IMMEDIATE"):
                web.envelopes.link(input_cause(activation, command), root)
        messenger = self.service.messenger(activation)
        try:
            if expected_compaction_sequence is None:
                result = await messenger.send_notice(command, message + context)
            else:
                result = await messenger.send_notice(
                    command,
                    message + context,
                    expected_compaction_sequence=expected_compaction_sequence,
                    compaction_context=compaction_context,
                )
        except (OSError, ConnectionError, RuntimeError):
            return False
        if result.get("status") != "accepted":
            return False
        self.records.delivered(self.config.id, events[-1].seq, now)
        return True

    async def _refresh_head_harness(self, activation: str, driver: Any, now: datetime) -> bool:
        """Retire only a settled head that can be proved to have a different tool binding."""
        reader = getattr(self.service.manager, "prime_harness", None)
        try:
            previous = reader(activation) if reader else None
        except (OSError, RuntimeError, ValueError):
            return False
        if previous is None:
            return False
        current = prime_harness_digests(actions=self.service.bound.actions_manifest)
        if not any(old and new and old != new for old, new in zip(previous, current, strict=True)):
            return False
        return await self._rotate_settled_head(activation, driver, now, "the bound Firestorm tool harness changed")

    async def _rotate_settled_head(self, activation: str, driver: Any, now: datetime, reason: str) -> bool:
        if self.records.head(activation).goal_digest != self._goal_digest():
            return False  # The goal-change path owns this head's retirement.
        store = self.service.web_store
        if (
            store.has_open_consultation_for_session(activation)
            or store.pending_session_messages(activation)
            or store.tool_activity_snapshot(activation)["pending"]
        ):
            return False
        # Hold the old runner through the activator's resident-runner verification.
        try:
            with (self.service.instance_root / "release.lock").open("a") as lock:
                fcntl.flock(lock, fcntl.LOCK_SH | fcntl.LOCK_NB)
                stopped = await asyncio.wait_for(driver.stop_after_settled(activation), timeout=5)
                if stopped.get("status") == "compacting":
                    return True  # Don't send a wake to the head while retirement is pending.
                if stopped.get("status") != "accepted":
                    return False
                await self.service.close(
                    activation,
                    "rotated",
                    now,
                    stop_accepted=True,
                    detail=reason,
                )
        except (OSError, RuntimeError, TimeoutError, ValueError):
            return False
        log.info("rotated settled head %s on %s: %s", activation, self.config.id, reason)
        return True
