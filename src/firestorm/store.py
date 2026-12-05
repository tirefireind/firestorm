"""SQLite state shared by the web console and dispatch registration."""

from __future__ import annotations

import hashlib
import json
import re
import sqlite3
import uuid
from dataclasses import asdict
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any
from urllib.parse import quote, urlencode

from anosqlc_runtime import ConnectionBuilder
from firestorm._queries import SCHEMA as CONSOLE_SCHEMA
from firestorm._queries import Queries
from firestorm._usage_queries import Queries as UsageQueries
from firestorm._watch_web_queries import Queries as WatchWebQueries

from firestorm.activity import ACTIVITY_EVENTS, activity_for_event, display_activity
from firestorm.bundles.personas import ALL_ROLES, SOURCE_ROLES, default_persona, validate_persona
from firestorm.bundles.binding import resolve, standing_targets
from firestorm.bundles.review_report import validate_report
from firestorm.instance import load_policy, packaged_policy
from firestorm.names import daemon_for
from firestorm.projects import describe
from firestorm.schema import prepare
from firestorm.storms import ARCHIVED, DONE, STOPPED
from firestorm.watch.config import TRACKER_BY_KIND, validate_source
from firestorm.workflow import OrchestrationWorkflow, packaged_chart


def conversation_url(job_id: str, session_id: str, question_id: str | None = None, event: int | None = None) -> str:
    """Where a session's conversation opens: in its job's two-pane view, agents on the left and
    the conversation, with the question or the linked message in focus, on the right."""
    query = {
        "session": session_id,
        **({"question": question_id} if question_id else {}),
        **({"event": str(event)} if event else {}),
    }
    return f"/jobs/{quote(job_id, safe='')}?{urlencode(query)}"


CONVERSATION_TRACKER = "conversation"


def watched(tracker: str) -> bool:
    """Whether a job's tracker says a workflow source drives it."""
    return tracker.partition(":")[0] in TRACKER_BY_KIND.values()


def dispatched(tracker: str) -> bool:
    return watched(tracker) or tracker.partition(":")[0] == CONVERSATION_TRACKER


def display_name(session: dict[str, Any]) -> str:
    """What the console calls an agent: a daemon name of its own when it was given one, else the one its
    identity gives it. A stored `daemon` that only repeats its persona (`Mender`) is no name."""
    stored = session.get("daemon") or ""
    if stored and stored.lower() != str(session.get("persona", "")).lower():
        return stored
    return daemon_for(session.get("agent_id") or session["id"])


class Store:
    def __init__(self, path: Path, *, seed_demo: bool = False, migrate: bool = True) -> None:
        del seed_demo
        path.parent.mkdir(parents=True, exist_ok=True)
        self.db = ConnectionBuilder(str(path), check_same_thread=False).open()
        # The store is written for sqlite3's implicit transactions (`with self.db:` and commit).
        self.db.isolation_level = ""
        self.db.row_factory = sqlite3.Row
        self.q = Queries(self.db)
        self.uq = UsageQueries(self.db)
        self.wq = WatchWebQueries(self.db)
        self.artifact_root = path.parent / "artifacts"
        self.artifact_root.mkdir(parents=True, exist_ok=True, mode=0o700)
        try:
            prepare(self.db, CONSOLE_SCHEMA, migrate=migrate, store="web")
        except Exception:
            self.db.close()
            raise
        if migrate:
            self.uq.migrate()
            self.wq.migrate()
            self._migrate_conversations()
            self._migrate_job_projects()

    def register_job(
        self,
        job_id: str,
        title: str,
        tracker: str,
        *,
        dispatch_managed: bool = False,
        chart: str | None = None,
        configured_source: str | None = None,
        note: str = "",
        project: dict[str, str] | None = None,
    ) -> int:
        """Publish the job with its seeded graph and any invocation-specific revision together."""
        with self.q.transaction(mode="IMMEDIATE"):
            row = self.job(job_id)
            if row and configured_source is not None:
                raise ValueError(f"there is already a job {job_id}")
            if row and row["tracker"] != tracker:
                raise ValueError("job ID belongs to a different tracker")
            self.q.upsert_job(id=job_id, title=title, tracker=tracker, dispatch_managed=int(dispatch_managed))
            self._seed_bundles(job_id, chart)
            graph = self.graph_bundle(job_id)
            revision = graph["revision"]
            if configured_source is not None:
                revision = self._insert_graph_bundle(job_id, revision, configured_source, graph["persona_refs"], note)
            if project:
                self.q.set_job_project(job_id=job_id, project=project["name"], forge=project["forge"].rstrip("/"))
            elif (row is None or row["project"] is None) and configured_source is None and watched(tracker):
                self._record_legacy_job_project(job_id, tracker)
            return revision

    def register_bundle_job(self, job_id: str, title: str, tracker: str, *, project: str, forge: str) -> None:
        """Register an applied standing target without generating a legacy graph or persona."""
        with self.q.transaction(mode="IMMEDIATE") as tx:
            if self.job(job_id):
                return
            tx.upsert_job(id=job_id, title=title, tracker=tracker, dispatch_managed=1)
            tx.set_job_project(job_id=job_id, project=project, forge=forge.rstrip("/"))

    def create_source_job(self, chart: str, *, instance_root: Path | None = None) -> dict[str, Any]:
        """Register a packaged source, binding it to a matching applied target where available."""

        workflow = OrchestrationWorkflow()
        workflow.load(source=packaged_chart(chart))
        if not workflow.sources:
            raise ValueError("only a workflow that declares a source becomes a job this way")
        settings = next(iter(workflow.sources.values()))["settings"]
        tracker = f"{TRACKER_BY_KIND[settings.kind]}:{settings.repo}"
        job_id, title = workflow.name, workflow.objective
        if self.storm_configuration(job_id):
            return {"job_id": job_id, "created": False, "replaced_baseline": False}
        direct = standing_targets(instance_root).get(job_id) if instance_root else None
        if direct and direct[0].repo_key == settings.repo_key:
            created = self.job(job_id) is None
            self.register_bundle_job(job_id, title, tracker, project=settings.repo, forge=settings.forgejo_url)
            return {"job_id": job_id, "created": created, "replaced_baseline": False}
        target = (
            resolve(instance_root, job_id, repository=(settings.forgejo_url.rstrip("/"), settings.repo))
            if instance_root
            else None
        )
        if target and not self.job(job_id):
            self._register_storm(job_id, title, tracker, workflow)
            return {"job_id": job_id, "created": True, "replaced_baseline": False}
        before = self.graph_bundle(job_id)
        self.register_job(job_id, title, tracker, chart=chart)
        after = self.graph_bundle(workflow.name)["revision"]
        return {
            "job_id": workflow.name,
            "graph_revision": after,
            "created": before is None,
            "replaced_baseline": before is not None and before["revision"] != after,
        }

    def set_job_state(self, job_id: str, state: str) -> None:
        with self.q.transaction(mode="IMMEDIATE") as tx:
            tx.set_job_state(job_id=job_id, state=state)

    def activation_result(self, activation_id: str, role: str) -> dict[str, Any] | None:
        if role == "critic":
            review = self.pr_review_for_activation(activation_id)
            return (
                {
                    "state": review["verdict"],
                    "summary": review["summary"],
                    "detail": {"pr": review["pr"], "head_sha": review["head_sha"]},
                }
                if review
                else None
            )
        if role == "mender":
            repair = self.repair_for_activation(activation_id)
            return (
                {
                    "state": repair["outcome"],
                    "summary": repair["summary"],
                    "detail": {"span": repair["span"], "pr": repair["pr"]},
                }
                if repair
                else None
            )
        raise ValueError("unknown persona role")

    def activation_activity(self, activation_id: str) -> dict[str, Any]:
        """Summarize persisted runner use and commands without loading transcript text."""
        usage = {
            "input": 0,
            "cache_read": 0,
            "cache_write": 0,
            "output": 0,
            "reasoning": 0,
            "total_tokens": 0,
            "cost_usd": 0.0,
        }
        seen: set[str] = set()
        for row in self.q.activation_model_usage(session_id=activation_id).fetchall():
            response_id = row.response_id
            if response_id and response_id in seen:
                continue
            if response_id:
                seen.add(response_id)
            values = json.loads(row.usage) if row.usage else {}
            for source, target in (
                ("input", "input"),
                ("cacheRead", "cache_read"),
                ("cacheWrite", "cache_write"),
                ("output", "output"),
                ("reasoning", "reasoning"),
                ("totalTokens", "total_tokens"),
            ):
                value = values.get(source)
                if type(value) in (int, float) and value >= 0:
                    usage[target] += value
            cost = values.get("cost")
            if isinstance(cost, dict) and type(cost.get("total")) in (int, float) and cost["total"] > 0:
                usage["cost_usd"] += cost["total"]
        command_rows = self.q.activation_command_events(session_id=activation_id).limit(24).fetchall()
        artifacts = self.q.activation_artifacts(session_id=activation_id).limit(24).fetchall()
        return {
            "usage": usage,
            "commands": [asdict(row) for row in command_rows],
            "artifacts": [asdict(row) for row in artifacts],
        }

    def register_activation(
        self,
        *,
        activation_id: str,
        job_id: str,
        role: str,
        task_ref: str,
        tasking: str,
        status: str = "running",
    ) -> None:
        if role not in ALL_ROLES or status not in {"running", "unknown", "archived"}:
            raise ValueError("invalid session role or status")
        # Read and write under the write lock: upgrading a read snapshot another process has written
        # past since fails at once, whatever the busy timeout.
        with self.q.transaction(mode="IMMEDIATE"):
            row = self.session(activation_id)
            if row and (row["job_id"], row["persona"], row["task_ref"]) != (job_id, role, task_ref):
                raise ValueError("activation ID belongs to a different session")
            self.q.register_session(
                id=activation_id,
                job_id=job_id,
                persona=role,
                daemon=role.title(),
                tasking=tasking,
                task_ref=task_ref,
                status=status,
            )

    def set_session_status(self, activation_id: str, status: str, *, ended_at: str | None = None) -> None:
        if status not in {"running", "unknown", "archived"}:
            raise ValueError("invalid session status")
        with self.q.transaction(mode="IMMEDIATE"):
            self.q.set_session_status(status=status, id=activation_id, ended_at=ended_at)
            if status == "archived":
                self.q.read_archived_session_incidents(session_id=activation_id)
            elif status == "running":
                self.q.read_runner_loss_incidents(session_id=activation_id)

    def record_pr_review(
        self,
        *,
        command_id: str,
        activation_id: str,
        pr: int,
        head_sha: str,
        verdict: str,
        body: str,
        summary: str,
        checks: list[str],
        ci_unrelated: list[str] | None = None,
        max_severity: str | None = None,
        report: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        """Keep a critic's one verdict for the head it was assigned; posting is the watch's."""
        if not isinstance(command_id, str) or not 1 <= len(command_id) <= 128:
            raise ValueError("review needs a bounded command ID")
        if verdict not in {"approve", "request_changes", "no_verdict"}:
            raise ValueError("invalid review verdict")
        if max_severity is not None and max_severity not in {"none", "P2", "P1", "P0"}:
            raise ValueError("max_severity must be none, P2, P1, or P0")
        if not isinstance(body, str) or not body.strip() or len(body) > 60000:
            raise ValueError("review needs a body of at most 60000 characters")
        if not isinstance(summary, str) or not summary.strip() or len(summary) > 600:
            raise ValueError("review needs a one-sentence summary")
        if (
            not isinstance(checks, list)
            or len(checks) > 24
            or any(not isinstance(check, str) or not 1 <= len(check) <= 600 for check in checks)
        ):
            raise ValueError("review checks are invalid")
        ci_unrelated = ci_unrelated or []
        if (
            not isinstance(ci_unrelated, list)
            or len(ci_unrelated) > 24
            or any(not isinstance(label, str) or not 1 <= len(label) <= 300 for label in ci_unrelated)
        ):
            raise ValueError("unrelated CI failures are invalid")
        payload = {
            "activation_id": activation_id,
            "pr": pr,
            "head_sha": head_sha,
            "verdict": verdict,
            "body": body,
            "summary": summary,
            "checks": checks,
            "ci_unrelated": ci_unrelated,
        }
        if report is not None:
            report = validate_report(report)
            payload["report"] = report
        digest = hashlib.sha256(json.dumps(payload, sort_keys=True, separators=(",", ":")).encode()).hexdigest()
        with self.q.transaction(mode="IMMEDIATE"):
            prior = self.wq.pr_review_by_command(command_id=command_id)
            if prior:
                if prior.payload_hash != digest:
                    raise ValueError("review command ID reused with different content")
                return {"command_id": command_id, "verdict": prior.verdict, "duplicate": True}
            session = self.session(activation_id)
            if not session or session["persona"] != "critic" or session["status"] != "running":
                raise ValueError("critic activation is not live")
            if session["task_ref"] != f"pr:{pr}@{head_sha}":
                raise ValueError("verdict does not match the assigned pull request head")
            if self.wq.pr_review_for_activation(activation_id=activation_id):
                raise ValueError("critic activation already submitted a verdict")
            if verdict == "request_changes" and (
                max_severity in {"none", "P2"}
                or (max_severity is None and re.search(r"\bP[23]\b", body) and not re.search(r"\bP[01]\b", body))
            ):
                raise ValueError(
                    "Refused request_changes: only P0 and P1 defects are blocking. "
                    "P2 and P3 findings are non-blocking; submit approve (with non-blocking notes) instead."
                )
            self.wq.insert_pr_review(
                command_id=command_id,
                activation_id=activation_id,
                job_id=session["job_id"],
                pr=pr,
                head_sha=head_sha,
                verdict=verdict,
                body=body,
                summary=summary,
                checks=json.dumps(checks),
                ci_unrelated=json.dumps(ci_unrelated),
                payload_hash=digest,
                report=json.dumps(report, sort_keys=True) if report is not None else None,
            )
            return {"command_id": command_id, "verdict": verdict, "duplicate": False}

    def pr_review_for_activation(self, activation_id: str) -> dict[str, Any] | None:
        row = self.wq.pr_review_for_activation(activation_id=activation_id)
        return (
            {
                **asdict(row),
                "checks": json.loads(row.checks),
                "ci_unrelated": json.loads(row.ci_unrelated),
                "report": json.loads(row.report) if row.report else None,
            }
            if row
            else None
        )

    def record_repair(
        self,
        *,
        command_id: str,
        activation_id: str,
        span: int,
        outcome: str,
        summary: str,
        root_cause: str,
        evidence: list[str],
        pr: int | None = None,
    ) -> dict[str, Any]:
        """Keep a mender's one account of the span it was given. A pull request it names
        is a claim: the watch reads the forge before it counts the span as repaired."""
        if not isinstance(command_id, str) or not 1 <= len(command_id) <= 128:
            raise ValueError("repair needs a bounded command ID")
        if outcome not in {"pull_request", "no_fix", "local_candidate"}:
            raise ValueError("invalid repair outcome")
        if outcome == "local_candidate" and pr is not None:
            raise ValueError("a local candidate has no pull request yet")
        if (outcome == "pull_request") != (type(pr) is int and pr > 0) or (outcome == "no_fix" and pr is not None):
            raise ValueError("a pull_request outcome names its pull request, and no_fix names none")
        if not isinstance(summary, str) or not summary.strip() or len(summary) > 600:
            raise ValueError("repair needs a one-sentence summary")
        if not isinstance(root_cause, str) or not root_cause.strip() or len(root_cause) > 8000:
            raise ValueError("repair needs the root cause, or why none was found, in at most 8000 characters")
        if (
            not isinstance(evidence, list)
            or len(evidence) > 24
            or any(not isinstance(item, str) or not 1 <= len(item) <= 600 for item in evidence)
        ):
            raise ValueError("repair evidence is invalid")
        payload = {
            "activation_id": activation_id,
            "span": span,
            "outcome": outcome,
            "pr": pr,
            "summary": summary,
            "root_cause": root_cause,
            "evidence": evidence,
        }
        digest = hashlib.sha256(json.dumps(payload, sort_keys=True, separators=(",", ":")).encode()).hexdigest()
        with self.q.transaction(mode="IMMEDIATE"):
            prior = self.wq.repair_by_command(command_id=command_id)
            if prior:
                if prior.payload_hash != digest:
                    raise ValueError("repair command ID reused with different content")
                return {"command_id": command_id, "outcome": prior.outcome, "duplicate": True}
            session = self.session(activation_id)
            if not session or session["persona"] != "mender" or session["status"] != "running":
                raise ValueError("mender activation is not live")
            task = session["task_ref"] or ""
            refresh = task.startswith(f"trusted-refresh:{span}@")
            if type(span) is not int or not (refresh or task.startswith(f"span:{span}@")):
                raise ValueError("repair does not match the assigned flake span")
            if (refresh and outcome == "pull_request") or (not refresh and outcome == "local_candidate"):
                raise ValueError("a local candidate is only for a trusted-ref refresh resolver")
            if self.wq.repair_for_activation(activation_id=activation_id):
                raise ValueError("mender activation already submitted an outcome")
            self.wq.insert_repair(
                command_id=command_id,
                activation_id=activation_id,
                job_id=session["job_id"],
                span=span,
                outcome=outcome,
                pr=pr,
                summary=summary,
                root_cause=root_cause,
                evidence=json.dumps(evidence),
                payload_hash=digest,
            )
            return {"command_id": command_id, "outcome": outcome, "duplicate": False}

    def repair_for_activation(self, activation_id: str) -> dict[str, Any] | None:
        row = self.wq.repair_for_activation(activation_id=activation_id)
        return {**asdict(row), "evidence": json.loads(row.evidence)} if row else None

    def submit_watch_trigger(
        self, watch_id: str, *, source: str, reason: str = "", retry: list[int] | None = None
    ) -> dict[str, Any]:
        """Ask a watch to sweep now. Pending requests coalesce: a sweep answers all of them.

        `retry` names the pull requests, or for a mending watch the flake spans, whose
        given-up attempt should be tried again; such a request is never coalesced away."""
        job = self.job(watch_id)
        if not job or not dispatched(job["tracker"]):
            raise ValueError("unknown watch")
        retry = retry or []
        if (
            not isinstance(source, str)
            or not 1 <= len(source) <= 64
            or not isinstance(reason, str)
            or len(reason) > 300
            or not isinstance(retry, list)
            or len(retry) > 64
            or not all(type(number) is int and number > 0 for number in retry)
        ):
            raise ValueError("invalid watch trigger")
        with self.db:
            pending = self.wq.pending_watch_triggers(watch_id=watch_id).fetchall()
            if pending and not retry:
                return {"trigger_id": pending[0].id, "coalesced": True}
            trigger_id = str(uuid.uuid4())
            self.wq.insert_watch_trigger(
                id=trigger_id, watch_id=watch_id, source=source, reason=reason, retry=json.dumps(sorted(set(retry)))
            )
        return {"trigger_id": trigger_id, "coalesced": False}

    def take_supervisor_commands(self, job_id: str) -> list[dict[str, Any]]:
        """Every command a supervisor's head has queued and the dispatcher has not taken, consumed."""
        from firestorm.watch.commands import take  # noqa: PLC0415 -- commands reads this store

        return take(self, job_id)

    def take_watch_triggers(self, watch_id: str) -> list[dict[str, Any]]:
        """Consume every pending request; the caller sweeps once for all of them."""
        with self.db:
            pending = self.wq.pending_watch_triggers(watch_id=watch_id).fetchall()
            for trigger in pending:
                self.wq.consume_watch_trigger(id=trigger.id)
        return [{**asdict(trigger), "retry": json.loads(trigger.retry)} for trigger in pending]

    def pi_session_identity(self, activation_id: str) -> str | None:
        row = self.uq.pi_session_identity(activation_id=activation_id)
        if not row or not row.session_id or not row.session_file:
            return None
        path = Path(row.session_file)
        return row.session_id if path.is_file() and path.name.endswith(f"_{row.session_id}.jsonl") else None

    def context_estimate(self, activation_id: str) -> dict[str, Any] | None:
        """Bounded last-response estimate for runners predating context RPC support."""
        row = self.uq.latest_context_estimate(activation_id=activation_id)
        if not row or (row.compaction_seq is not None and row.compaction_seq > row.event_seq):
            return None
        tokens, window = row.tokens, row.context_window
        if type(tokens) is not int or type(window) is not int or tokens < 0 or window <= 0:
            return None
        return {"tokens": tokens, "context_window": window, "percent": tokens * 100 / window, "source": "last_response"}

    def latest_chat_model(self, activation_id: str) -> dict[str, str | None] | None:
        row = self.uq.latest_chat_model(activation_id=activation_id)
        return asdict(row) if row else None

    def effectiveness_report(
        self, job_id: str, *, since: str, since_minute: int = 0, until_minute: int = 0
    ) -> dict[str, Any]:
        """Read-only spend and owner interruption survey from persisted model_call usage."""
        del since_minute, until_minute
        calls = self.uq.model_calls_since(job_id=job_id, since=since).fetchall()
        by_role: dict[str, dict[str, Any]] = {}
        by_task: dict[str, dict[str, Any]] = {}
        by_model: dict[str, dict[str, Any]] = {}

        def add(bucket: dict[str, dict[str, Any]], key: str, call: Any) -> None:
            row = bucket.setdefault(
                key,
                {"calls": 0, "input": 0, "cache_read": 0, "cache_write": 0, "output": 0, "context": 0, "cost_usd": 0.0},
            )
            row["calls"] += 1
            for source, target in (
                ("input_tokens", "input"),
                ("cache_read_tokens", "cache_read"),
                ("cache_write_tokens", "cache_write"),
                ("output_tokens", "output"),
                ("context_tokens", "context"),
            ):
                row[target] += getattr(call, source)
            row["cost_usd"] += call.cost_usd or 0.0

        for call in calls:
            add(by_role, call.role, call)
            add(by_task, call.task_ref, call)
            add(by_model, f"{call.provider or '?'}:{call.model or '?'}", call)
        total_cost = sum(call.cost_usd or 0.0 for call in calls)
        owner_questions = self.q.owner_question_count(job_id=job_id, since=since)
        return {
            "since": since,
            "cost_usd": total_cost,
            "by_role": by_role,
            "by_task": by_task,
            "by_model": by_model,
            "owner_interruptions": owner_questions.count if owner_questions else 0,
        }

    def append(self, session_id: str, job_id: str, kind: str, body: dict[str, Any]) -> dict[str, Any]:
        payload = {"type": kind, **body}
        seq = self.q.insert_event(job_id=job_id, session_id=session_id, kind=kind, body=json.dumps(payload))
        self.db.commit()
        return {"seq": seq, "job_id": job_id, "session_id": session_id, **payload}

    def append_runner_event(self, session_id: str, event: dict[str, Any]) -> bool:
        """Commit a journal record and its replay cursor as one unit."""
        sequence = event.get("sequence")
        if (
            event.get("activation_id") != session_id
            or type(sequence) is not int
            or sequence < 1
            or not isinstance(event.get("type"), str)
        ):
            raise ValueError("invalid runner journal event")
        with self.q.transaction(mode="IMMEDIATE") as tx:
            session = self.session(session_id)
            if session is None:
                raise ValueError("runner session is not registered")
            cursor = int(session["runner_cursor"])
            if sequence <= cursor:
                return False
            if sequence != cursor + 1:
                raise ValueError("runner journal sequence has a gap")
            payload = {
                "type": event["type"],
                "runner_sequence": sequence,
                **{key: value for key, value in event.items() if key not in {"type", "sequence", "activation_id"}},
            }
            inserted_seq = tx.insert_event(
                job_id=session["job_id"], session_id=session_id, kind=event["type"], body=json.dumps(payload)
            )
            if event["type"] == "agent_named" and isinstance(event.get("name"), str):
                agent = event.get("agent_id") if isinstance(event.get("agent_id"), str) else None
                previous = tx.session_agent_id(session_id=session_id)
                self.uq.record_agent_identity(
                    session_id=session_id,
                    agent_id=agent or (previous.agent_id if previous else None),
                    agent_name=event["name"][:200],
                    source=str(event.get("source") or "pi"),
                    named_at=event.get("recorded_at") or session["started_at"],
                )
            if (
                event["type"] == "entry_appended"
                and isinstance(event.get("entry"), dict)
                and event["entry"].get("customType") == "firestorm_rate_limit"
            ):
                self._record_rate_limit(inserted_seq, session, session_id, event)
            if event["type"] == "auto_retry_start":
                self._record_retry(inserted_seq, session, session_id, event)
            if event["type"] == "auto_retry_end":
                self.uq.close_provider_retries(
                    ended_at=event.get("recorded_at") or session["started_at"],
                    success=int(bool(event.get("success"))),
                    activation_id=session_id,
                )
            if (
                event["type"] == "message_end"
                and isinstance(event.get("message"), dict)
                and event["message"].get("role") == "assistant"
                and isinstance(event["message"].get("usage"), dict)
            ):
                message, usage = event["message"], event["message"]["usage"]

                def metric(key: str) -> int:
                    value = usage.get(key)
                    return value if type(value) is int and value >= 0 else 0

                cost = usage.get("cost") or {}
                input_tokens, cache_read, cache_write = (metric("input"), metric("cacheRead"), metric("cacheWrite"))
                self.uq.record_model_call(
                    event_seq=inserted_seq,
                    job_id=session["job_id"],
                    activation_id=session_id,
                    role=session["persona"],
                    task_ref=session["task_ref"],
                    response_id=message.get("responseId"),
                    recorded_at=event.get("recorded_at") or session["started_at"],
                    provider=message.get("provider"),
                    model=message.get("model"),
                    input_tokens=input_tokens,
                    cache_read_tokens=cache_read,
                    cache_write_tokens=cache_write,
                    output_tokens=metric("output"),
                    reasoning_tokens=metric("reasoning"),
                    total_tokens=metric("totalTokens"),
                    context_tokens=input_tokens + cache_read + cache_write,
                    cost_usd=(
                        cost.get("total")
                        if isinstance(cost, dict) and type(cost.get("total")) in (int, float)
                        else None
                    ),
                )

                def priced(key: str) -> float | None:
                    value = cost.get(key) if isinstance(cost, dict) else None
                    return value if type(value) in (int, float) else None

                def text(key: str) -> str | None:
                    value = message.get(key)
                    return value[:100] if isinstance(value, str) else None

                duration = message.get("durationMs")
                from_provider = cost.get("totalFromProvider") if isinstance(cost, dict) else None
                self.uq.record_model_call_detail(
                    event_seq=inserted_seq,
                    duration_ms=duration if type(duration) is int else None,
                    stop_reason=text("stopReason"),
                    thinking_level=text("thinkingLevel"),
                    api=text("api"),
                    cost_input_usd=priced("input"),
                    cost_output_usd=priced("output"),
                    cost_cache_read_usd=priced("cacheRead"),
                    cost_cache_write_usd=priced("cacheWrite"),
                    cost_from_provider=int(from_provider) if isinstance(from_provider, bool) else None,
                )
            tx.advance_runner_cursor(runner_cursor=sequence, id=session_id)
            if event["type"] == "owner_message" or (event["type"] == "agent_settled" and not event.get("aborted")):
                tx.read_earlier_model_errors(session_id=session_id, sequence=sequence)
            if event["type"] == "agent_start":
                tx.read_prompt_not_started_incidents(session_id=session_id)
            if event["type"] in {"agent_start", "agent_settled"}:
                tx.read_stalled_input_incidents(session_id=session_id)
            return True

    def recent_transcript_cursor(self, session_id: str, limit: int) -> int:
        row = self.q.transcript_recent_cursor(session_id=session_id, limit=limit)
        return int(row.after) if row else 0

    def events(self, session_id: str, after: int = 0) -> list[dict[str, Any]]:
        rows = self.q.events_after(session_id=session_id, after=after).fetchall()
        return [{"seq": r.seq, "job_id": r.job_id, "session_id": r.session_id, **json.loads(r.body)} for r in rows]

    def _legacy_supervisor_notice(self, event: dict[str, Any]) -> None:
        """Display updates from older runners using the recorded dispatcher command."""
        prefix = "Firestorm, since you last heard:\n"
        if event["type"] == "owner_message":
            text = event.get("message")
            if (
                (event.get("command_id") or "").startswith("wake:")
                and isinstance(text, str)
                and text.startswith(prefix)
            ):
                event.update(type="firestorm_notice", role="notice")
            return
        message = event.get("message")
        if event["type"] != "message_end" or not isinstance(message, dict) or message.get("role") != "user":
            return
        content = message.get("content")
        if (
            isinstance(content, list)
            and len(content) == 1
            and isinstance(content[0], dict)
            and content[0].get("type") == "text"
        ):
            content = content[0].get("text")
        if not isinstance(content, str) or not content.startswith(prefix):
            return
        original = self.q.notice_origin(session_id=event["session_id"], seq=event["seq"], message=content)
        if original and original.kind == "owner_message" and (original.command_id or "").startswith("wake:"):
            event["type"] = "firestorm_notice_echo"

    def _large_assistant_preview(self, sequence: int) -> dict[str, Any] | None:
        row = self.q.assistant_event_body(seq=sequence)
        if row is None:
            return None
        payload = json.loads(row.body)
        message = payload["message"]
        content = message.get("content")
        if isinstance(content, list):
            # Pi embeds large reasoning signatures alongside short final replies.
            # The console renders the reply and tool calls from these blocks.
            message["content"] = [
                part for part in content if isinstance(part, dict) and part.get("type") in {"text", "image", "toolCall"}
            ]
        if len(json.dumps(payload).encode()) <= 65536:
            return payload
        return None

    def _console_event(self, row: sqlite3.Row) -> dict[str, Any]:
        if row["body_bytes"] <= 65536:
            payload = json.loads(row["body_preview"])
        elif row["kind"] == "message_end":
            payload = self._large_assistant_preview(row["seq"])
        else:
            payload = None
        if payload is None:
            large = {
                "seq": row["seq"],
                "job_id": row["job_id"],
                "session_id": row["session_id"],
                "type": "large_event",
                "original_type": row["kind"],
                "body_bytes": row["body_bytes"],
                "preview": row["body_preview"],
                "url": f"/api/sessions/{quote(row['session_id'], safe='')}/events/{row['seq']}",
            }
            # A tool call's end is often its result, and often large: the feed still says which call
            # it ended, or a page that saw the call start would wait on it for ever.
            if row["tool_call_id"]:
                large.update(toolCallId=row["tool_call_id"], toolName=row["tool_name"])
            return large
        event = {"seq": row["seq"], "job_id": row["job_id"], "session_id": row["session_id"], **payload}
        self._legacy_supervisor_notice(event)
        if event.get("type") == "consultation" and event.get("question") and event.get("consultation_id"):
            current = self.consultation_by_id(event["consultation_id"])
            if current:
                event["current_state"] = current["state"]
        activity = activity_for_event(event)
        if activity is not None:
            event["activity"] = activity
        return event

    def consultation_event_seq(self, session_id: str, consultation_id: str, revision: int) -> int | None:
        """The event in its session's log that asked a question: where a link to it opens the log."""
        row = self.q.consultation_event_seq(session_id=session_id, consultation_id=consultation_id, revision=revision)
        return row.seq if row else None

    def console_events_page(self, session_id: str, *, before: int | None = None, limit: int = 80) -> dict[str, Any]:
        """Page complete events; streaming deltas are only useful to the live feed."""
        if not 1 <= limit <= 100 or (before is not None and before < 1):
            raise ValueError("invalid session history cursor or page size")
        rows = [
            asdict(row)
            for row in self.q.console_events_page(session_id=session_id, before=before, page_size=limit + 1).fetchall()
        ]
        return {"items": [self._console_event(row) for row in reversed(rows[:limit])], "has_earlier": len(rows) > limit}

    def tool_activity_snapshot(self, session_id: str) -> dict[str, Any]:
        """Count tool calls since the latest user message and find calls still running."""
        cursor = self.q.latest_event_seq(session_id=session_id)
        marker = self.q.latest_user_message_seq(session_id=session_id, cursor=cursor.cursor)
        count = self.q.count_tool_calls(session_id=session_id, since_seq=marker.marker, cursor=cursor.cursor)
        session = self.session(session_id)
        pending = (
            self.q.pending_tool_calls(session_id=session_id, cursor=cursor.cursor).fetchall()
            if session and session["status"] != "archived"
            else []
        )
        return {
            "count": count.calls,
            "cursor": cursor.cursor,
            "pending": [{"id": item.id, "name": item.name, "started_epoch": item.started_epoch} for item in pending],
        }

    def console_events_after(self, session_id: str, after: int, *, limit: int = 80) -> list[dict[str, Any]]:
        if after < 0 or not 1 <= limit <= 100:
            raise ValueError("invalid session event cursor or page size")
        rows = self.q.console_events_after(session_id=session_id, after=after).limit(limit).fetchall()
        return [self._console_event(asdict(row)) for row in rows]

    def console_event_detail(self, session_id: str, sequence: int) -> dict[str, Any] | None:
        row = self.q.console_event_detail(session_id=session_id, seq=sequence)
        return (
            {"seq": row.seq, "job_id": row.job_id, "session_id": row.session_id, **json.loads(row.body)}
            if row
            else None
        )

    def jobs(self, *, include_conversations: bool = False) -> list[dict[str, Any]]:
        return [asdict(row) for row in self.q.jobs(include_conversations=int(include_conversations)).fetchall()]

    def job(self, job_id: str) -> dict[str, Any] | None:
        row = self.q.job(id=job_id)
        return asdict(row) if row else None

    def conversations(self) -> list[dict[str, Any]]:
        return [asdict(row) for row in self.q.conversations().fetchall()]

    def conversation(self, conversation_id: str) -> dict[str, Any] | None:
        row = self.q.conversation(id=conversation_id)
        return asdict(row) if row else None

    def conversation_for_job(self, job_id: str) -> dict[str, Any] | None:
        row = self.q.conversation_for_job(job_id=job_id)
        return asdict(row) if row else None

    def conversation_closed(self, job_id: str) -> bool:
        conversation = self.conversation_for_job(job_id)
        return bool(conversation and conversation["state"] in (ARCHIVED, STOPPED, DONE))

    def session_url(
        self, job_id: str, session_id: str, question_id: str | None = None, event: int | None = None
    ) -> str:
        conversation = self.conversation_for_job(job_id)
        if conversation is None:
            return conversation_url(job_id, session_id, question_id, event)
        query = {"session": session_id}
        if question_id:
            query["question"] = question_id
        if event:
            query["event"] = str(event)
        return f"/conversations/{quote(conversation['id'], safe='')}?{urlencode(query)}"

    def close_conversation(self, conversation_id: str) -> None:
        with self.q.transaction(mode="IMMEDIATE") as tx:
            conversation = self.conversation(conversation_id)
            if conversation is None:
                raise ValueError(f"there is no conversation {conversation_id}")
            if conversation["state"] in (ARCHIVED, STOPPED, DONE):
                return
            tx.set_job_state(job_id=conversation["job_id"], state=DONE)
            tx.reject_queued_conversation_messages(job_id=conversation["job_id"])
            tx.reject_queued_conversation_replies(job_id=conversation["job_id"])
        self.submit_watch_trigger(conversation["job_id"], source="console", reason="close conversation")

    def attach_conversation(self, conversation_id: str, storm_id: str | None) -> dict[str, Any]:
        from firestorm.watch.commands import job_settings  # noqa: PLC0415 -- commands imports store peers

        with self.q.transaction(mode="IMMEDIATE") as tx:
            conversation = self.conversation(conversation_id)
            if conversation is None:
                raise ValueError(f"there is no conversation {conversation_id}")
            if storm_id is not None:
                storm = self.job(storm_id)
                if storm is None or self.conversation_for_job(storm_id) is not None or storm["state"] == ARCHIVED:
                    raise ValueError(f"there is no active storm {storm_id}")
                owner = (storm["project_forge"], storm["project"])
                if None in owner:
                    config = job_settings(self, storm_id)
                    owner = (config.forgejo_url.rstrip("/"), config.repo)
                if owner != (conversation["forge"], conversation["project"]):
                    raise ValueError("a conversation and its storm must belong to the same project")
            tx.attach_conversation(id=conversation_id, storm_id=storm_id)
            return self.conversation(conversation_id)

    def sessions(self, job_id: str) -> list[dict[str, Any]]:
        return [
            {**asdict(row), "display_name": display_name(asdict(row))}
            for row in self.q.job_sessions(job_id=job_id).fetchall()
        ]

    def _record_retry(self, event_seq: int, session: Any, session_id: str, event: dict[str, Any]) -> None:
        """One retry Pi started after a failed provider request, with the status and code that caused it."""
        message = str(event.get("errorMessage") or "")
        status = re.search(r"error \((\d{3})\)", message)
        code = None
        if "{" in message:
            try:
                body = json.loads(message[message.index("{") :])
                code = str(body["code"])[:120] if isinstance(body, dict) and body.get("code") is not None else None
            except ValueError:
                code = None

        def whole(key: str) -> int | None:
            return event[key] if type(event.get(key)) is int else None

        identity = self.q.session_agent_id(session_id=session_id)
        self.uq.record_provider_retry(
            event_seq=event_seq,
            job_id=session["job_id"],
            activation_id=session_id,
            agent_id=identity.agent_id if identity else None,
            started_at=event.get("recorded_at") or session["started_at"],
            attempt=whole("attempt"),
            max_attempts=whole("maxAttempts"),
            delay_ms=whole("delayMs"),
            status=int(status.group(1)) if status else None,
            code=code,
            message=message[:500],
        )

    def projects(self) -> list[dict[str, str]]:
        """Every project agents can start in: each checkout added in the console, read as it is now,
        and the packaged default. A checkout that can no longer be read is listed with why."""
        from firestorm.watch.commands import packaged_project  # noqa: PLC0415 -- commands imports the store's peers

        listed: dict[str, dict[str, str]] = {}
        for row in self.q.project_checkouts().fetchall():
            try:
                project = describe(row.path)
            except ValueError as exc:
                project = {"path": row.path, "name": row.path, "error": str(exc)}
            listed.setdefault(project["name"], project)
        default = packaged_project()
        listed.setdefault(default["name"], default)
        return [listed[name] for name in sorted(listed)]

    def project(self, name: str) -> dict[str, str] | None:
        return next((project for project in self.projects() if project["name"] == name), None)

    def add_project(self, *, path: str) -> dict[str, str]:
        """Add the checkout at `path` on this host as a project agents can start in."""
        project = describe(path)
        known = {row.path for row in self.q.project_checkouts().fetchall()}
        same = next(
            (other for other in self.projects() if other.get("path") in known and other["name"] == project["name"]),
            None,
        )
        if same is not None:
            raise ValueError(f"{project['name']} is already a project, from the checkout at {same['path']}")
        with self.db:
            self.q.add_project_checkout(path=project["path"])
        return project

    def backpressure(self, since: str) -> list[dict[str, Any]]:
        """Each job's provider backpressure since a time, by the status and code that caused it."""
        return [asdict(row) for row in self.uq.backpressure(since=since).fetchall()]

    def _record_rate_limit(self, event_seq: int, session: Any, session_id: str, event: dict[str, Any]) -> None:
        """The provider's quota headers from one response, as Firestorm's Pi extension passed them on."""
        data = event["entry"].get("data") if isinstance(event["entry"].get("data"), dict) else {}
        headers = {
            str(key).lower(): str(value)[:200]
            for key, value in (data.get("headers") or {}).items()
            if isinstance(data.get("headers"), dict)
        }

        def number(name: str, kind: type) -> Any:
            try:
                return kind(float(headers[name])) if name in headers else None
            except ValueError:
                return None

        def flag(name: str) -> int | None:
            return {"true": 1, "false": 0}.get(headers.get(name, "").lower())

        def reset(window: str) -> str | None:
            at = number(f"x-codex-{window}-reset-at", int)
            if at is None and (after := number(f"x-codex-{window}-reset-after-seconds", int)) is not None:
                recorded = datetime.fromisoformat(
                    str(event.get("recorded_at") or session["started_at"]).replace("Z", "+00:00")
                )
                return (recorded + timedelta(seconds=after)).astimezone(timezone.utc).isoformat(timespec="seconds")
            return datetime.fromtimestamp(at, timezone.utc).isoformat(timespec="seconds") if at is not None else None

        identity = self.q.session_agent_id(session_id=session_id)
        self.uq.record_rate_limit_sample(
            event_seq=event_seq,
            job_id=session["job_id"],
            activation_id=session_id,
            agent_id=identity.agent_id if identity else None,
            recorded_at=event.get("recorded_at") or session["started_at"],
            status=data.get("status") if type(data.get("status")) is int else None,
            primary_used_percent=number("x-codex-primary-used-percent", float),
            primary_window_minutes=number("x-codex-primary-window-minutes", int),
            primary_resets_at=reset("primary"),
            secondary_used_percent=number("x-codex-secondary-used-percent", float),
            secondary_window_minutes=number("x-codex-secondary-window-minutes", int),
            secondary_resets_at=reset("secondary"),
            credits_has=flag("x-codex-credits-has-credits"),
            credits_unlimited=flag("x-codex-credits-unlimited"),
            credits_balance=number("x-codex-credits-balance", float),
            headers=json.dumps(headers, sort_keys=True),
        )

    def latest_quota(self) -> dict[str, Any] | None:
        """The provider's most recent quota reading, as a response's headers gave it."""
        row = self.uq.latest_rate_limit_sample()
        return asdict(row) if row else None

    def usage_credits(self, since: str) -> list[dict[str, Any]]:
        """Each job's model calls by model since a time, with their tokens and their credits."""
        return [asdict(row) for row in self.uq.usage_credits(since=since).fetchall()]

    def session_activity(self, session_id: str, status: str) -> dict[str, str]:
        """Project recent Pi events without exposing request or transcript contents."""
        if status == "unknown":
            return {"phase": "unknown", "label": "Runner state unknown"}
        rows = self.q.recent_activity_events(session_id=session_id, kinds=json.dumps(list(ACTIVITY_EVENTS))).limit(32)
        for row in rows.fetchall():
            event = {
                "type": row.kind,
                "message": {"role": row.role},
                "assistantMessageEvent": {"type": row.delta_type},
                "toolName": row.tool_name,
                "willRetry": row.will_retry,
            }
            activity = activity_for_event(event)
            if activity is not None:
                if status == "archived" and activity["phase"] != "failed":
                    return {"phase": "archived", "label": "Archived"}
                if activity["phase"] not in {"idle", "failed"} and (since := self._working_since(session_id)):
                    activity = {**activity, "since": since}
                return activity
        return (
            {"phase": "archived", "label": "Archived"}
            if status == "archived"
            else {"phase": "starting", "label": "Starting runner"}
        )

    def _working_since(self, session_id: str) -> str | None:
        """When the agent's current stretch of work began: the first `agent_start` since it last
        settled, through retries and tool calls. None while it is settled."""
        row = self.q.working_since(session_id=session_id)
        if not row or not row.at:
            return None
        at = row.at
        # created_at is SQLite's UTC "YYYY-MM-DD HH:MM:SS"; recorded_at is already ISO 8601.
        return at if "T" in at else at.replace(" ", "T") + "Z"

    def sessions_with_activity(self, job_id: str) -> list[dict[str, Any]]:
        """Return live session state and the timestamp of each last durable event."""
        rows = [asdict(row) for row in self.q.job_sessions_with_activity(job_id=job_id).fetchall()]
        sessions = []
        for row in rows:
            activity = (
                self.session_activity(row["id"], row["status"])
                if row["status"] == "running"
                else {"phase": row["status"], "label": row["status"].title()}
            )
            question = self.consultation_for_session(row["id"])
            question_state = question["state"] if question else None
            activity = display_activity(activity, question_state=question_state)
            sessions.append(
                {**row, "display_name": display_name(row), "activity": activity, "question_wait_state": question_state}
            )
        return sessions

    def session(self, session_id: str) -> dict[str, Any] | None:
        row = self.q.session(id=session_id)
        return {**asdict(row), "display_name": display_name(asdict(row))} if row else None

    def resolve_session(self, job_id: str, ref: str | None, event: int | None = None) -> str | None:
        """The session a link names: by its id, or by its agent's name or id. A name covers every
        activation of the agent: a linked message picks the one that holds it, otherwise the newest."""
        if not ref:
            return None
        row = self.q.session_in_job(id=ref, job_id=job_id)
        if row:
            return row.id
        if event:
            row = self.q.agent_session_holding_event(job_id=job_id, agent=ref, seq=event)
            if row:
                return row.id
        row = self.q.newest_agent_session(job_id=job_id, agent=ref)
        return row.id if row else None

    def artifact(self, artifact_id: str) -> dict[str, Any] | None:
        row = self.q.artifact(id=artifact_id)
        return asdict(row) if row else None

    def last_asked_owner(self, job_id: str, item: str) -> datetime | None:
        """When the job last asked the director about this plan item, even if the question expired."""
        row = self.q.plan_item_last_asked(job_id=job_id, plan_ref=f"plan:{item}")
        if row is None or not row.asked_at:
            return None
        return datetime.fromisoformat(row.asked_at).replace(tzinfo=timezone.utc)

    def consultation(self, job_id: str) -> dict[str, Any] | None:
        row = self.q.active_job_consultation(job_id=job_id)
        return asdict(row) if row else None

    def consultation_for_session(self, session_id: str) -> dict[str, Any] | None:
        row = self.q.active_session_consultation(session_id=session_id)
        return asdict(row) if row else None

    def recent_owner_consultation_decisions(self, job_id: str, *, limit: int = 8) -> list[dict[str, Any]]:
        """Bounded owner decisions for planning, without transcript access."""
        decisions = []
        for row in self.q.recent_owner_consultation_decisions(job_id=job_id, limit=limit).fetchall():
            record = asdict(row)
            decisions.append(
                {
                    "consultation_id": record["consultation_id"],
                    "task_ref": record["task_ref"],
                    "state": record["state"],
                    "kind": record["kind"],
                    "question_revision": record["question_revision"],
                    "option": record["option"] or "",
                    "message": record["message"] or "",
                    "decided_at": record["created_at"],
                }
            )
        return decisions

    def director_directives(self, job_id: str, limit: int = 12) -> list[dict[str, str]]:
        """Recent director chat and applied owner responses for this storm, oldest first."""
        if limit <= 0:
            return []
        limit = min(limit, 50)
        directives = [
            {"kind": "chat", "text": row.message, "at": row.spoken_at or "", "session_id": row.session_id}
            for row in self.q.director_chat_messages(job_id=job_id, limit=limit).fetchall()
        ]
        decisions = self.q.director_consultation_directions(job_id=job_id, limit=limit).fetchall()
        for row in reversed(decisions):
            text = "\n".join(part for part in (row.option_label, row.message) if isinstance(part, str) and part.strip())
            if text:
                directives.append(
                    {"kind": "consultation", "text": text, "at": row.created_at, "session_id": row.session_id}
                )
        return sorted(directives, key=lambda directive: directive["at"])[-limit:]

    def consultation_by_id(self, consultation_id: str) -> dict[str, Any] | None:
        row = self.q.consultation(id=consultation_id)
        return asdict(row) if row else None

    def list_consultations(
        self, *, job_id: str | None = None, state: str | None = None, limit: int = 20
    ) -> list[dict[str, Any]]:
        rows = self.q.list_consultations(job_id=job_id, state=state, limit=max(1, min(limit, 100))).fetchall()
        return [
            {
                "id": r.id,
                "job_id": r.job_id,
                "session_id": r.session_id,
                "state": r.state,
                "revision": r.revision,
                "title": r.title,
                "question": r.question,
                "decision_needed": r.decision_needed,
                "blocked_scope": r.blocked_scope,
                "evidence_refs": json.loads(r.evidence_refs),
                "options": json.loads(r.options),
                "decision": json.loads(r.decision) if r.decision else None,
                "decision_revision": r.decision_revision,
            }
            for r in rows
        ]

    def consultation_detail(self, consultation_id: str) -> dict[str, Any] | None:
        row = self.consultation_by_id(consultation_id)
        if row is None:
            return None
        return {
            **row,
            "options": json.loads(row["options"]),
            "evidence_refs": json.loads(row["evidence_refs"]),
            "independent_work": json.loads(row["independent_work"]),
            "affected_assignments": json.loads(row["affected_assignments"]),
            "decision": json.loads(row["decision"]) if row["decision"] else None,
            "messages": self.consultation_messages(consultation_id),
        }

    def answer_consultation_durable(
        self,
        *,
        job_id: str,
        consultation_id: str,
        expected_revision: int,
        key: str,
        option_id: str | None = None,
        message: str = "",
        ignore: bool = False,
    ) -> dict[str, Any]:
        """Record an Apex/owner consultation option, free-text reply, or dismissal for outbox delivery."""
        from firestorm.statechart import StateChart  # noqa: PLC0415

        chart = StateChart("charts/consultation.star")
        chart.load()
        c = self.consultation_by_id(consultation_id)
        if not c or c["job_id"] != job_id:
            raise ValueError("consultation does not exist for this job")
        if expected_revision != c["revision"]:
            raise ValueError(f"stale consultation revision; current revision is {c['revision']}")
        if c["state"] not in {"awaiting_lead", "awaiting_orchestrator", "awaiting_owner", "discussing"}:
            raise ValueError(f"consultation is {c['state']}, not awaiting a response")
        msg = message.strip()
        with self.db:
            if ignore:
                state = chart.advance(c["state"], "owner_ignore")
                self.q.move_consultation(state=state, id=consultation_id)
                self.q.queue_reply_once(
                    idempotency_key=f"ignore:{consultation_id}",
                    consultation_id=consultation_id,
                    message=f"Owner replied without choosing an option:\n{msg}"
                    if msg
                    else "Owner dismissed this question without selecting an answer.",
                )
            elif option_id:
                options = json.loads(c["options"])
                option = next((o for o in options if o["id"] == option_id), None)
                if not option:
                    raise ValueError("option is not part of the current consultation revision")
                state = chart.advance(chart.advance(c["state"], "structured_option"), "assignments_acknowledged")
                dec_rev = c["decision_revision"] + 1
                decision = {
                    "revision": dec_rev,
                    "kind": "option",
                    "option_id": option_id,
                    "question_revision": c["revision"],
                    "owner_message": msg,
                    "selected_option": option,
                    "authorized_action": option["label"],
                    "superseded_assumption": c["understanding"],
                    "remaining_constraints": c["blocked_scope"],
                    "affected_assignments": json.loads(c["affected_assignments"]),
                }
                self.q.queue_reply(idempotency_key=key, consultation_id=c["id"], message=msg, attachments="[]")
                self.q.insert_consultation_message(
                    id=key[:64],
                    consultation_id=c["id"],
                    revision=c["revision"],
                    role="owner",
                    kind="option",
                    body=json.dumps({"message": msg, "option": option}),
                    idempotency_key=key,
                )
                self.q.decide_consultation(
                    state=state, decision=json.dumps(decision), decision_revision=dec_rev, id=c["id"]
                )
            else:
                if not msg:
                    raise ValueError("reply requires option_id, message, or ignore=True")
                state = chart.advance(c["state"], "owner_reply")
                self.q.queue_reply(idempotency_key=key, consultation_id=c["id"], message=msg, attachments="[]")
                self.q.insert_consultation_message(
                    id=key[:64],
                    consultation_id=c["id"],
                    revision=c["revision"],
                    role="owner",
                    kind="reply",
                    body=json.dumps({"message": msg, "attachments": []}),
                    idempotency_key=key,
                )
                self.q.move_consultation(state=state, id=c["id"])
            self.retire_question_notification(c["id"], c["revision"])
            if not self.q.job_owes_owner(job_id=job_id):
                self.q.resume_job_from_owner(job_id=job_id)
        return {"consultation_id": consultation_id, "state": state}

    def unread_question_notification(self, consultation_id: str, revision: int) -> bool:
        return self.q.unread_question_notification(consultation_id=consultation_id, revision=revision) is not None

    def retire_question_notification(self, consultation_id: str, revision: int) -> None:
        self.q.retire_question_notification(consultation_id=consultation_id, revision=revision)

    def has_open_consultation_for_session(self, session_id: str) -> bool:
        return self.q.open_session_consultation(session_id=session_id) is not None

    def awaiting_owner_input_for_session(self, session_id: str) -> bool:
        return self.q.session_awaiting_owner_input(session_id=session_id) is not None

    def undriven_settled_sequence(self, session_id: str, runner_last_sequence: int) -> int | None:
        """Use event metadata only; never expose a transcript to dispatch."""
        session = self.session(session_id)
        if not session or session["runner_cursor"] < runner_last_sequence:
            return None
        row = self.q.last_settled_sequence(session_id=session_id)
        if not row or not row.sequence:
            return None
        sequence = row.sequence
        input_after = self.q.input_after_sequence(session_id=session_id, sequence=sequence)
        return None if input_after else sequence

    def queue_continuation(self, session_id: str, settled_sequence: int) -> str:
        session = self.session(session_id)
        if not session or session["status"] != "running" or settled_sequence < 1:
            raise ValueError("continuation requires a live settled session")
        command_id = f"continue:{session_id}:{settled_sequence}"
        if len(command_id) > 128:
            raise ValueError("continuation command ID is too long")
        message = f"Your {session['persona']} session for {session['task_ref']} settled without submitting its result. Submit it now or report why it cannot finish."
        self.q.queue_continuation(
            command_id=command_id, session_id=session_id, settled_sequence=settled_sequence, message=message
        )
        self.db.commit()
        return command_id

    def continuation_commands(self, session_id: str) -> list[str]:
        """Every continuation ever queued for a session, so a caller can bound its nudges."""
        return [row.command_id for row in self.q.continuation_commands(session_id=session_id)]

    def pending_continuations(self, session_id: str) -> list[dict[str, Any]]:
        return [asdict(row) for row in self.q.pending_continuations(session_id=session_id).fetchall()]

    def queue_director_message(self, job_id: str, session_id: str, key: str, message: str) -> dict[str, Any]:
        """Accept an owner message for the console's normal durable delivery to a running session."""
        if not isinstance(message, str) or not message.strip() or len(message) > 32768:
            raise ValueError("a director message needs 1 to 32768 characters")
        with self.q.transaction(mode="IMMEDIATE") as tx:
            session = self.session(session_id)
            if not session or session["job_id"] != job_id:
                raise ValueError("messages need a session from this storm")
            prior = tx.session_message(idempotency_key=key)
            if prior is not None:
                if prior.session_id != session_id or prior.message != message or json.loads(prior.attachments):
                    raise ValueError("idempotency key was reused with a different message")
                return {"status": prior.status, "duplicate": True}
            if session["status"] != "running":
                raise ValueError("messages need a live session from this storm")
            if self.conversation_closed(job_id):
                raise ValueError("this conversation is closed")
            tx.insert_session_message(
                idempotency_key=key, session_id=session_id, message=message, status="queued", attachments="[]"
            )
        return {"status": "queued", "duplicate": False}

    def pending_session_messages(self, session_id: str) -> list[Any]:
        return self.q.pending_session_messages(session_id=session_id).fetchall()

    def set_session_message_status(self, idempotency_key: str, status: str) -> None:
        if status not in {"queued", "sending", "accepted", "uncertain", "rejected"}:
            raise ValueError("invalid session message status")
        self.q.set_session_message_status(idempotency_key=idempotency_key, status=status)
        self.db.commit()

    def continuation_current(self, session_id: str, settled_sequence: int, runner_last_sequence: int) -> str:
        session = self.session(session_id)
        if not session or session["runner_cursor"] < runner_last_sequence:
            return "wait"
        row = self.q.last_settled_sequence(session_id=session_id)
        if not row or row.sequence != settled_sequence:
            return "superseded"
        return (
            "current"
            if self.undriven_settled_sequence(session_id, runner_last_sequence) == settled_sequence
            else "superseded"
        )

    def accepted_inputs_without_turn(self, session_id: str, runner_last_sequence: int) -> list[str]:
        """Find acknowledged owner/drive input with no later Pi activity after one minute."""
        session = self.session(session_id)
        if not session or session["runner_cursor"] < runner_last_sequence:
            return []
        stalled = []
        for row in self.q.settled_owner_messages(session_id=session_id).limit(32).fetchall():
            accepted = self.q.command_accepted(session_id=session_id, command_id=row.command_id)
            driven = self.q.turn_after(session_id=session_id, seq=row.seq)
            if accepted and not driven:
                stalled.append(row.command_id)
        return stalled

    def consultation_messages(self, consultation_id: str) -> list[dict[str, Any]]:
        return [asdict(row) for row in self.q.consultation_messages(consultation_id=consultation_id).fetchall()]

    def consultation_applications(self, consultation_id: str, decision_revision: int) -> list[dict[str, Any]]:
        return [
            asdict(row)
            for row in self.q.consultation_applications(
                consultation_id=consultation_id, decision_revision=decision_revision
            ).fetchall()
        ]

    def needs_attention(self):
        questions = [asdict(row) for row in self.q.unread_owner_questions().fetchall()]
        for row in questions:
            row["url"] = self.session_url(row["job_id"], row["session_id"], row["consultation_id"])
        incidents = [asdict(row) for row in self.q.unread_owner_incidents().fetchall()]
        for row in incidents:
            model_error = row["kind"] == "model_error"
            prompt_not_started = row["kind"] == "initial_prompt_not_started"
            delivery_failed = row["kind"] in {"reply_delivery_failed", "drive_delivery_failed"}
            launch_deferred = row["kind"] == "launch_deferred"
            accepted_stalled = row["kind"] == "accepted_input_stalled"
            activation_unknown = row["kind"] == "activation_unknown"
            efficacy = row["kind"] == "efficacy_finding"
            row.update(
                consultation_id=None,
                title=(
                    "Efficacy watchdog finding"
                    if efficacy
                    else "Agent model turn failed"
                    if model_error
                    else "Agent prompt did not start"
                    if prompt_not_started
                    else "Agent message delivery needs attention"
                    if delivery_failed
                    else "Agent launch is deferred"
                    if launch_deferred
                    else "Pi acknowledged input but did not run"
                    if accepted_stalled
                    else "Agent drive needs reconciliation"
                    if activation_unknown
                    else "Agent runner disappeared"
                ),
                question=(
                    "The watchdog found a run that is not landing work and needs your judgment. Open the "
                    "flow for its finding and evidence."
                    if efficacy
                    else "Open the session to inspect the error and send a follow-up."
                    if model_error
                    else "Pi did not confirm a model run for the assignment. Inspect the session before recovery."
                    if prompt_not_started
                    else "Firestorm could not confirm that Pi accepted its next message. Inspect the session and runner before sending another."
                    if delivery_failed
                    else "Firestorm is retrying this launch. Open the activation details for the current reason."
                    if launch_deferred
                    else "Pi accepted a message but no later model turn was observed. Inspect this session before replaying input."
                    if accepted_stalled
                    else "Firestorm cannot prove the runner or command state. Inspect the activation before recovery."
                    if activation_unknown
                    else "The session is read-only. Inspect its history before recovering this activation."
                ),
                revision=0,
                state="incident",
                url=(
                    self.session_url(row["job_id"], row["session_id"])
                    if self.conversation_for_job(row["job_id"])
                    else f"/jobs/{row['job_id']}"
                    if efficacy
                    else f"/sessions/{row['session_id']}"
                ),
            )
        return sorted(questions + incidents, key=lambda row: row["created_at"], reverse=True)

    def record_model_incident(self, session_id: str, runner_sequence: int) -> None:
        if type(runner_sequence) is not int or runner_sequence < 1:
            raise ValueError("model incident requires a positive runner sequence")
        self._record_owner_incident(session_id, "model_error", str(runner_sequence))

    def record_runner_loss(self, session_id: str, transition_id: int) -> None:
        if type(transition_id) is not int or transition_id < 1:
            raise ValueError("runner loss requires a positive transition ID")
        self._record_owner_incident(session_id, "runner_loss", str(transition_id))

    def record_initial_prompt_incident(self, session_id: str) -> None:
        self._record_owner_incident(session_id, "initial_prompt_not_started", "initial")

    def record_reply_delivery_incident(self, session_id: str, command_id: str) -> None:
        self._record_owner_incident(session_id, "reply_delivery_failed", command_id)

    def record_drive_delivery_incident(self, session_id: str, command_id: str) -> None:
        self._record_owner_incident(session_id, "drive_delivery_failed", command_id)

    def record_efficacy_incident(self, session_id: str, finding: int) -> None:
        """The efficacy watchdog needs the director's judgment on a finding about this session's job."""
        self._record_owner_incident(session_id, "efficacy_finding", str(finding))

    def unanswered_questions_since(self, job_id: str, since: datetime) -> int:
        """How many of the job's questions to the director, asked since `since`, expired or were ignored."""
        row = self.q.job_unanswered_since(
            job_id=job_id, since=since.astimezone(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
        )
        return row.unanswered if row else 0

    def record_launch_deferred_incident(self, session_id: str) -> None:
        self._record_owner_incident(session_id, "launch_deferred", "launch")

    def retire_launch_deferred_incident(self, session_id: str) -> None:
        self.retire_delivery_incident(session_id, "launch_deferred", "launch")

    def record_accepted_input_stalled(self, session_id: str, command_id: str) -> None:
        self._record_owner_incident(session_id, "accepted_input_stalled", command_id)

    def retire_accepted_input_stalled(self, session_id: str, command_id: str) -> None:
        self.retire_delivery_incident(session_id, "accepted_input_stalled", command_id)

    def record_unknown_activation_incident(self, session_id: str) -> None:
        """Surface an agent whose drive state is unknown, unless a more specific open incident
        for the same session already says what is wrong with it."""
        if self.q.other_unread_incident(session_id=session_id):
            return
        self._record_owner_incident(session_id, "activation_unknown", "drive")

    def retire_unknown_activation_incident(self, session_id: str) -> None:
        self.retire_delivery_incident(session_id, "activation_unknown", "drive")

    def retire_delivery_incident(self, session_id: str, kind: str, command_id: str) -> None:
        if kind not in {
            "reply_delivery_failed",
            "drive_delivery_failed",
            "launch_deferred",
            "accepted_input_stalled",
            "activation_unknown",
        }:
            raise ValueError("unknown delivery incident kind")
        incident_id = str(uuid.uuid5(uuid.NAMESPACE_URL, f"firestorm:{kind}:{session_id}:{command_id}"))
        self.q.read_incident(id=incident_id)
        self.db.commit()

    def has_initial_prompt_incident(self, session_id: str) -> bool:
        return self.q.initial_prompt_incident(session_id=session_id) is not None

    def _record_owner_incident(self, session_id: str, kind: str, dedupe_key: str) -> None:
        session = self.session(session_id)
        if not session:
            raise ValueError("owner incident requires a registered session")
        incident_id = str(uuid.uuid5(uuid.NAMESPACE_URL, f"firestorm:{kind}:{session_id}:{dedupe_key}"))
        self.q.record_owner_incident(
            id=incident_id, job_id=session["job_id"], session_id=session_id, kind=kind, dedupe_key=dedupe_key
        )
        if kind != "activation_unknown":
            # The specific incident says what the generic "needs reconciliation" one could not.
            self.q.read_unknown_activation_incidents(session_id=session_id)
        self.db.commit()

    def mark_notification_read(self, notification_id: str) -> None:
        self.q.read_in_app_notification(id=notification_id)
        self.q.read_incident(id=notification_id)
        self.db.commit()

    def enqueue_external_questions(self, *, channel: str, console_url: str, job_ids: tuple[str, ...]) -> int:
        """Freeze one delivery payload per current owner question and destination."""
        if not channel.startswith("webhook:"):
            raise ValueError("external notification channel must identify a webhook destination")
        if not job_ids:
            return 0
        rows = [asdict(row) for row in self.q.owner_questions_for_jobs(job_ids=json.dumps(list(job_ids))).fetchall()]
        inserted = 0
        for row in rows:
            notification_id = str(
                uuid.uuid5(uuid.NAMESPACE_URL, f"firestorm:{channel}:{row['consultation_id']}:{row['revision']}")
            )
            payload = {
                "type": "agent_question",
                "notification_id": notification_id,
                "consultation_id": row["consultation_id"],
                "revision": row["revision"],
                "job_id": row["job_id"],
                "title": row["title"],
                "question": row["question"],
                "url": console_url
                + (
                    self.session_url(row["job_id"], row["session_id"], row["consultation_id"])
                    if self.conversation_for_job(row["job_id"])
                    else f"/sessions/{row['session_id']}?question={row['consultation_id']}"
                ),
            }
            inserted += self.q.queue_external_notification(
                id=notification_id,
                consultation_id=row["consultation_id"],
                revision=row["revision"],
                channel=channel,
                payload=json.dumps(payload, sort_keys=True, separators=(",", ":")),
            )
        self.db.commit()
        return inserted

    def enqueue_external_incidents(self, *, channel: str, console_url: str, job_ids: tuple[str, ...]) -> int:
        """Freeze a bounded owner escalation payload without exposing runner text."""
        if not channel.startswith("webhook:"):
            raise ValueError("external notification channel must identify a webhook destination")
        if not job_ids:
            return 0
        rows = [asdict(row) for row in self.q.owner_incidents_for_jobs(job_ids=json.dumps(list(job_ids))).fetchall()]
        titles = {
            "model_error": "Agent model turn failed",
            "runner_loss": "Agent runner disappeared",
            "initial_prompt_not_started": "Agent prompt did not start",
        }
        inserted = 0
        for row in rows:
            notification_id = str(uuid.uuid5(uuid.NAMESPACE_URL, f"firestorm:{channel}:incident:{row['id']}"))
            payload = {
                "type": "agent_incident",
                "notification_id": notification_id,
                "incident_id": row["id"],
                "kind": row["kind"],
                "job_id": row["job_id"],
                "session_id": row["session_id"],
                "title": titles.get(row["kind"], "Agent needs attention"),
                "url": console_url
                + (
                    self.session_url(row["job_id"], row["session_id"])
                    if self.conversation_for_job(row["job_id"])
                    else f"/sessions/{row['session_id']}"
                ),
            }
            # The existing notification table has no foreign key. External incident
            # rows use a prefixed subject in its legacy consultation_id column.
            inserted += self.q.queue_external_notification(
                id=notification_id,
                consultation_id=f"incident:{row['id']}",
                revision=0,
                channel=channel,
                payload=json.dumps(payload, sort_keys=True, separators=(",", ":")),
            )
        self.db.commit()
        return inserted

    def pending_external_notifications(
        self, *, channel: str, job_ids: tuple[str, ...], now: int, limit: int = 20
    ) -> list[dict[str, Any]]:
        if not job_ids:
            return []
        self.q.supersede_stale_external_notifications(channel=channel)
        self.db.commit()
        return [
            asdict(row)
            for row in self.q.due_external_notifications(channel=channel, now=now, job_ids=json.dumps(list(job_ids)))
            .limit(limit)
            .fetchall()
        ]

    def record_external_notification_attempt(
        self, notification_id: str, *, delivered: bool, next_attempt_at: int = 0, error: str = ""
    ) -> None:
        self.q.record_external_notification_attempt(
            delivery_state="delivered" if delivered else "retry",
            next_attempt_at=next_attempt_at,
            last_error=error[:160],
            delivered=int(delivered),
            id=notification_id,
        )
        self.db.commit()

    def _seed_bundles(self, job_id: str, chart: str | None = None) -> None:
        """Pin packaged defaults once; later package upgrades never rewrite job history."""
        source = packaged_chart(chart) if chart else 'workflow("empty", "Empty")\nnode("n", "n", "work")\n'
        workflow = OrchestrationWorkflow()
        workflow.load(source=source)
        current = self.graph_bundle(job_id)
        if current is not None and set(workflow.roles) <= set(current["persona_refs"]):
            return
        for role in workflow.roles:
            config, template = default_persona(role, workflow.persona_templates.get(role))
            self.q.seed_persona_bundle(
                job_id=job_id, role=role, config=json.dumps(config, sort_keys=True), template_source=template
            )
        refs = {role: self.persona_bundle(job_id, role)["revision"] for role in workflow.roles}
        revision = current["revision"] + 1 if current else 1
        note = "Packaged baseline" if current is None else f"Packaged {chart} workflow"
        self.q.insert_graph_bundle(
            job_id=job_id, revision=revision, source=source, persona_refs=json.dumps(refs, sort_keys=True), note=note
        )

    def persona_bundle(self, job_id: str, role: str, revision: int | None = None) -> dict[str, Any] | None:
        if role not in ALL_ROLES:
            raise ValueError("unknown persona role")
        row = (
            self.q.latest_persona_bundle(job_id=job_id, role=role)
            if revision is None
            else self.q.persona_bundle(job_id=job_id, role=role, revision=revision)
        )
        return {**asdict(row), "config": json.loads(row.config)} if row else None

    def persona_bundle_history(
        self, job_id: str, role: str, *, limit: int = 30, before: int | None = None
    ) -> list[dict[str, Any]]:
        if role not in ALL_ROLES or not 1 <= limit <= 100 or (before is not None and before < 1):
            raise ValueError("invalid persona history request")
        rows = self.q.persona_bundle_history(job_id=job_id, role=role, before=before).limit(limit).fetchall()
        return [{**asdict(row), "config": json.loads(row.config)} for row in rows]

    def graph_bundle(self, job_id: str, revision: int | None = None) -> dict[str, Any] | None:
        row = (
            self.q.latest_graph_bundle(job_id=job_id)
            if revision is None
            else self.q.graph_bundle(job_id=job_id, revision=revision)
        )
        return {**asdict(row), "persona_refs": json.loads(row.persona_refs)} if row else None

    def instance_bundle(self, revision: int | None = None) -> dict[str, Any]:
        """The instance policy at `revision`, or its current one. The packaged policy is
        revision 1 the first time anything asks."""
        if revision is not None:
            row = self.wq.instance_bundle_at(revision=revision)
            return asdict(row) if row else None
        row = self.wq.instance_bundle()
        if row is None:
            with self.db:
                self.wq.insert_instance_bundle(revision=1, source=packaged_policy(), note="Packaged baseline")
            row = self.wq.instance_bundle()
        return asdict(row)

    def instance_bundle_history(self, *, limit: int = 30, before: int | None = None) -> list[dict[str, Any]]:
        if not 1 <= limit <= 100 or (before is not None and before < 1):
            raise ValueError("invalid instance policy history request")
        self.instance_bundle()
        return [asdict(row) for row in self.wq.instance_bundle_history(before=before, limit=limit).fetchall()]

    def add_instance_bundle(self, *, expected_revision: int, source: str, note: str) -> dict[str, int]:
        """Save a new instance policy revision; one that does not load is refused."""
        if type(expected_revision) is not int or expected_revision < 1:
            raise ValueError("expected instance policy revision is required")
        if not isinstance(note, str) or not 1 <= len(note.strip()) <= 500:
            raise ValueError("revision note must contain 1 to 500 characters")
        load_policy(source)
        with self.q.transaction(mode="IMMEDIATE"):
            current = self.wq.instance_bundle()
            if current is None or current.revision != expected_revision:
                raise ValueError("instance policy changed; reload before saving")
            self.wq.insert_instance_bundle(revision=expected_revision + 1, source=source, note=note.strip())
        return {"revision": expected_revision + 1}

    def storm_configuration(self, job_id: str) -> dict[str, Any] | None:
        row = self.wq.storm_configuration(job_id=job_id)
        if row is None:
            return None
        return {**asdict(row), "options": json.loads(row.options), "defaults": json.loads(row.defaults)}

    def conversation_configuration(self, job_id: str) -> dict[str, Any] | None:
        row = self.q.conversation_launch(job_id=job_id)
        return json.loads(row.launch) if row else None

    def register_conversation(self, conversation_id: str, title: str, mode: str, source: str) -> None:
        """Register stable navigation and dispatch ownership together, before admission."""
        workflow = OrchestrationWorkflow()
        workflow.load(source=source)
        _, definition, defaults = self._source_definition(workflow)
        config = definition["settings"]
        launch = {
            "kind": definition["kind"],
            "revision": 1,
            "options": definition["options"],
            "defaults": defaults,
        }
        with self.q.transaction(mode="IMMEDIATE") as tx:
            if self.job(conversation_id):
                raise ValueError(f"there is already an execution owner {conversation_id}")
            tx.upsert_job(
                id=conversation_id, title=title, tracker=f"{CONVERSATION_TRACKER}:{config.repo}", dispatch_managed=0
            )
            tx.insert_conversation(
                id=conversation_id,
                job_id=conversation_id,
                project=config.repo,
                forge=config.forgejo_url.rstrip("/"),
                mode=mode,
                launch=json.dumps(launch),
            )

    def _migrate_conversations(self) -> None:
        """Give known legacy loose starts a public identity without moving their activations."""
        from firestorm.watch.commands import AGENT_MODES, job_settings  # noqa: PLC0415 -- commands imports store peers

        candidates = self.q.legacy_goal_jobs().fetchall()
        if not candidates:
            return
        with self.q.transaction(mode="IMMEDIATE") as tx:
            for row in candidates:
                if self.conversation_for_job(row.id):
                    continue
                try:
                    config = job_settings(self, row.id)
                except ValueError:
                    continue
                if config.minions:
                    continue
                if config.interactive:
                    mode = "implementer"
                elif config.apex and config.initial_prompt is not None:
                    mode = "summit"
                elif config.subgoals == tuple(AGENT_MODES["investigate"]["subgoals"]):
                    mode = "investigate"
                else:
                    continue
                tx.insert_conversation(
                    id=row.id,
                    job_id=row.id,
                    project=config.repo,
                    forge=config.forgejo_url.rstrip("/"),
                    mode=mode,
                    launch=None,
                )

    def _migrate_job_projects(self) -> None:
        """Record project ownership for storms created before it was stored on the job."""
        rows = [job for job in self.jobs() if job["project"] is None and watched(job["tracker"])]
        if rows:
            with self.q.transaction(mode="IMMEDIATE"):
                for job in rows:
                    if self.job(job["id"])["project"] is None:
                        self._record_legacy_job_project(job["id"], job["tracker"])

    def _record_legacy_job_project(self, job_id: str, tracker: str) -> None:
        from firestorm.watch.commands import job_settings  # noqa: PLC0415 -- commands imports store peers

        try:
            config = job_settings(self, job_id)
        except ValueError:
            _, _, target = tracker.partition(":")
            if "/" in target:
                self.q.set_job_project(job_id=job_id, project=target, forge="")
        else:
            self.q.set_job_project(job_id=job_id, project=config.repo, forge=config.forgejo_url.rstrip("/"))

    def register_storm(self, job_id: str, title: str, tracker: str, source: str) -> None:
        workflow = OrchestrationWorkflow()
        workflow.load(source=source)
        self._register_storm(job_id, title, tracker, workflow)

    def _register_storm(self, job_id: str, title: str, tracker: str, workflow: OrchestrationWorkflow) -> None:
        with self.q.transaction(mode="IMMEDIATE") as tx:
            if self.job(job_id):
                raise ValueError(f"there is already a job {job_id}")
            tx.upsert_job(id=job_id, title=title, tracker=tracker, dispatch_managed=0)
            self._save_storm_configuration(job_id, workflow)

    def import_storm_configuration(self, job_id: str, bundle: dict[str, Any]) -> dict[str, Any]:
        """Import the saved settings and actor defaults of an existing storm once."""
        workflow = OrchestrationWorkflow()
        workflow.load(source=bundle["source"], personas=bundle["personas"])
        with self.db:
            self._save_storm_configuration(job_id, workflow)
        return self.storm_configuration(job_id)

    def _save_storm_configuration(self, job_id: str, workflow: OrchestrationWorkflow) -> None:
        name, source, defaults = self._source_definition(workflow)
        config = source["settings"]
        self.q.set_job_project(job_id=job_id, project=config.repo, forge=config.forgejo_url.rstrip("/"))
        self.wq.import_storm_configuration(
            job_id=job_id,
            source_name=name,
            kind=source["kind"],
            options=json.dumps(source["options"]),
            defaults=json.dumps(defaults),
        )

    @staticmethod
    def _source_definition(workflow: OrchestrationWorkflow) -> tuple[str, dict[str, Any], dict[str, Any]]:
        if len(workflow.sources) != 1:
            raise ValueError("a watched job declares exactly one source")
        [(name, source)] = workflow.sources.items()
        defaults = {
            "templates": workflow.templates,
            "inputs": workflow.inputs,
            "actors": {
                role: {**config, "tool_timeouts": workflow.tool_timeouts.get(role, {})}
                for role, config in workflow.actors.items()
            },
        }
        return name, source, defaults

    def revise_storm_configuration(
        self, job_id: str, *, expected_revision: int, options: dict[str, Any], note: str
    ) -> int:

        with self.wq.transaction(mode="IMMEDIATE") as tx:
            row = self.storm_configuration(job_id)
            if row is None or row["revision"] != expected_revision:
                raise ValueError("storm settings changed; reload before saving")
            config = validate_source(job_id, row["kind"], options)
            self.q.set_job_project(job_id=job_id, project=config.repo, forge=config.forgejo_url.rstrip("/"))
            tx.revise_storm_configuration(
                job_id=job_id, expected_revision=expected_revision, options=json.dumps(options), note=note[:500]
            )
        return expected_revision + 1

    def _bundle_personas(self, job_id: str, refs: dict[str, int]) -> dict[str, dict[str, Any]]:
        if (
            not isinstance(refs, dict)
            or not set(refs) <= set(SOURCE_ROLES)
            or any(type(revision) is not int or revision < 1 for revision in refs.values())
        ):
            raise ValueError("graph needs one versioned pointer per persona")
        personas = {role: self.persona_bundle(job_id, role, refs[role]) for role in refs}
        if any(bundle is None for bundle in personas.values()):
            raise ValueError("graph points to a missing persona revision")
        return personas

    def current_graph_bundle(self, job_id: str) -> dict[str, Any] | None:
        graph = self.graph_bundle(job_id)
        if graph is None:
            return None
        return {**graph, "personas": self._bundle_personas(job_id, graph["persona_refs"])}

    def resolved_graph_bundle(self, job_id: str, revision: int) -> dict[str, Any] | None:
        graph = self.graph_bundle(job_id, revision)
        if graph is None:
            return None
        return {**graph, "personas": self._bundle_personas(job_id, graph["persona_refs"])}

    def add_persona_bundle(
        self,
        job_id: str,
        role: str,
        *,
        expected_revision: int,
        config: dict[str, Any],
        template_source: str,
        note: str,
        select_in_graph: bool = True,
    ) -> dict[str, int]:
        config = validate_persona(role, config, template_source)
        if type(expected_revision) is not int or expected_revision < 1:
            raise ValueError("expected persona revision is required")
        if not isinstance(note, str) or not 1 <= len(note.strip()) <= 500:
            raise ValueError("revision note must contain 1 to 500 characters")
        if type(select_in_graph) is not bool:
            raise ValueError("select_in_graph must be a boolean")
        with self.q.transaction(mode="IMMEDIATE") as tx:
            current = self.persona_bundle(job_id, role)
            if current is None or current["revision"] != expected_revision:
                raise ValueError("persona changed; reload before saving")
            revision = expected_revision + 1
            tx.insert_persona_bundle(
                job_id=job_id,
                role=role,
                revision=revision,
                config=json.dumps(config, sort_keys=True),
                template_source=template_source,
                note=note.strip(),
            )
            graph_revision = self.graph_bundle(job_id)["revision"]
            if select_in_graph:
                graph = self.graph_bundle(job_id)
                refs = dict(graph["persona_refs"])
                refs[role] = revision
                personas = self._bundle_personas(job_id, refs)
                workflow = OrchestrationWorkflow()
                workflow.load(source=graph["source"], personas=personas)
                graph_revision += 1
                tx.insert_graph_bundle(
                    job_id=job_id,
                    revision=graph_revision,
                    source=graph["source"],
                    persona_refs=json.dumps(refs, sort_keys=True),
                    note=f"Select {role} revision {revision}: {note.strip()}",
                )
            return {"persona_revision": revision, "graph_revision": graph_revision}

    def add_graph_bundle(
        self, job_id: str, *, expected_revision: int, source: str, persona_refs: dict[str, int], note: str
    ) -> dict[str, int]:
        if self.storm_configuration(job_id):
            raise ValueError("this job takes its workflow from an applied Stormfile")
        if type(expected_revision) is not int or expected_revision < 1:
            raise ValueError("expected graph revision is required")
        if not isinstance(note, str) or not 1 <= len(note.strip()) <= 500:
            raise ValueError("revision note must contain 1 to 500 characters")
        with self.q.transaction(mode="IMMEDIATE"):
            current = self.graph_bundle(job_id)
            if current is None or current["revision"] != expected_revision:
                raise ValueError("graph changed; reload before saving")
            return {"graph_revision": self._insert_graph_bundle(job_id, expected_revision, source, persona_refs, note)}

    def _insert_graph_bundle(
        self, job_id: str, previous_revision: int, source: str, persona_refs: dict[str, int], note: str
    ) -> int:
        probe = OrchestrationWorkflow()
        probe.load(source=source)
        if not isinstance(persona_refs, dict) or set(persona_refs) != set(probe.roles):
            raise ValueError("graph needs one versioned pointer per persona")
        personas = self._bundle_personas(job_id, persona_refs)
        workflow = OrchestrationWorkflow()
        workflow.load(source=source, personas=personas)
        if len(workflow.sources) == 1:
            [entry] = workflow.sources.values()
            config = entry["settings"]
            self.q.set_job_project(job_id=job_id, project=config.repo, forge=config.forgejo_url.rstrip("/"))
        revision = previous_revision + 1
        self.q.insert_graph_bundle(
            job_id=job_id,
            revision=revision,
            source=source,
            persona_refs=json.dumps(persona_refs, sort_keys=True),
            note=note.strip(),
        )
        return revision
