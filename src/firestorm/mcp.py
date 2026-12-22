"""A separate, authenticated director interface to one Firestorm repository."""

from __future__ import annotations

import argparse
import asyncio
import hashlib
import os
import secrets
from contextlib import closing
from dataclasses import asdict
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Literal
from urllib.parse import urlsplit

import uvicorn
from mcp.server.fastmcp import FastMCP
from starlette.datastructures import Headers
from starlette.responses import JSONResponse

from firestorm import storms
from firestorm.app import Runtime
from firestorm.bundles.binding import resolve
from firestorm.bundles.editing import revise_actor, revise_capacity
from firestorm.bundles.reconcile import project_direction_source
from firestorm.directions import DirectionCapture, DirectionProject
from firestorm.goal_loop import goal_loop_ledgers, tracked_rows
from firestorm.lookout import build_lookout, read_cross_storm_claims
from firestorm.mailbox import Mailbox
from firestorm.plugins.agent import (
    DEFAULT_CONVERSATION_MODE,
    admitted_session_classes,
    conversation_modes,
    legacy_storm_mode,
)
from firestorm.statechart import StateChart
from firestorm.trackers.tattle import packaged_tracker
from firestorm.watch import commands, duty_records
from firestorm.watch.cases import WatchStore, read_efficacy, read_ledgers, read_only
from firestorm.watch.config import REVIEW, SUPERVISE
from firestorm.watch.hotspots import read_hotspots
from firestorm.watch.legacy_retirement import legacy_retirement
from firestorm.watch.telemetry import read_telemetry

Lifecycle = Literal[
    "play", "pause", "stop", "archive", "instantiate_template", "start_conversation", "close_conversation"
]
# Keep the existing MCP enum schemas, sourced from the installed admission policy.
ConversationMode = Literal[*conversation_modes("mcp_lifecycle")]
LooseMode = Literal[*conversation_modes("mcp_conversation")]
ConversationSteering = Literal["session_message", "consultation_reply", "consultation_ignore", "consultation_withdraw"]
Steering = ConversationSteering | Literal["goal", "subgoals"]
TaskAction = Literal[*commands.SCOPED_TASK_ACTIONS]
PlanAction = Literal["queue", "discard", "unblock"]


def _id(job: str, operation: str, request: str) -> str:
    if not isinstance(request, str) or not 1 <= len(request) <= 128 or not request.strip():
        raise ValueError("a write needs a bounded request ID")
    return "apex:" + hashlib.sha256(f"{job}\0{operation}\0{request}".encode()).hexdigest()


def _repository(value: str) -> tuple[str, str]:
    parsed = urlsplit(value.rstrip("/"))
    repo = parsed.path.strip("/")
    if (
        parsed.scheme not in {"http", "https"}
        or not parsed.hostname
        or parsed.username is not None
        or parsed.query
        or parsed.fragment
        or len(repo.split("/")) != 2
        or any(part in {"", ".", ".."} for part in repo.split("/"))
    ):
        raise ValueError("repository must be a Forgejo URL ending in owner/repository")
    return f"{parsed.scheme}://{parsed.netloc}", repo


def build_control_server(runtime: Any, *, repository: str) -> FastMCP:
    """Build the external tools over the same state and queues used by the console."""
    store, dispatch = runtime.store, runtime.driver_path
    if dispatch is None or not dispatch.is_file():
        raise ValueError("the Apex server needs an existing dispatch database")
    instance = dispatch.parent
    forge, repository_name = _repository(repository)
    repo_key = f"{forge}/{repository_name}"
    lookout = build_lookout(lambda: runtime)
    server = FastMCP(
        "firestorm-apex",
        stateless_http=True,
        json_response=True,
        instructions="Inspect and steer Firestorm storms and conversations in the configured repository.",
    )

    def scoped(job_id: str, kind: str | None = None) -> Any:
        if store.conversation_for_job(job_id):
            raise ValueError("no such storm in this repository")
        try:
            config = commands.job_settings(store, job_id, instance_root=instance) if store.job(job_id) else None
        except ValueError:
            config = None
        if config is None or config.repo_key != repo_key or (kind is not None and config.kind != kind):
            raise ValueError("no such storm in this repository")
        return config

    def jobs(*, kind: str | None = None):
        for job in store.jobs():
            if job["tracker"].partition(":")[2] != repository_name:
                continue
            try:
                config = scoped(job["id"], kind)
            except ValueError:
                continue
            yield job, config

    def plan(job_id: str) -> Path:
        return instance / "ledgers" / job_id / "plan.jsonl"

    def in_project(conversation: dict[str, Any]) -> bool:
        return conversation["project"] == repository_name and conversation["forge"].rstrip("/") == forge

    def scoped_conversation(conversation_id: str, *, legacy_job: bool = False) -> dict[str, Any]:
        conversation = (
            store.conversation_for_job(conversation_id) if legacy_job else store.conversation(conversation_id)
        )
        if not conversation or not in_project(conversation):
            raise ValueError("no such conversation in this repository")
        return conversation

    def scoped_session_owner(job_id: str) -> None:
        if store.conversation_for_job(job_id):
            scoped_conversation(job_id, legacy_job=True)
        else:
            scoped(job_id)

    def conversation_view(conversation: dict[str, Any]) -> dict[str, Any]:
        job_id = conversation["job_id"]
        return {
            **conversation,
            "url": f"/conversations/{conversation['id']}",
            "sessions": [
                {"session_id": s["id"], "role": s["session_class"], "status": s["status"], "task": s["tasking"]}
                for s in store.console_sessions(job_id)
            ],
            "open_consultations": len(store.list_consultations(job_id=job_id, state="awaiting_owner")),
        }

    def start_conversation(
        task: str,
        mode: str,
        model: str | None,
        readable: list[str] | None,
        parent_job_id: str | None,
        bounded: bool,
    ) -> dict[str, Any]:
        if parent_job_id is not None:
            scoped_session_owner(parent_job_id)
        project = store.project(repository_name)
        if not project or project.get("error") or project["forge"].rstrip("/") != forge:
            raise ValueError("this repository needs an instance project configuration")
        chat_model = None
        if model:
            if "/" not in model:
                raise ValueError("model must be provider/model")
            prov, mod = model.split("/", 1)
            chat_model = {"provider": prov, "model": mod}
        creator = commands.CONTROL_MCP_OWNER
        return commands.create_agent(
            store,
            task=task,
            readable=readable or [],
            project=repository_name,
            mode=mode,
            instance_root=instance,
            chat_model=chat_model,
            # Ownership for close is distinct from delegation. A direct API chat has no parent.
            created_by=creator,
            started_by=creator if parent_job_id or bounded else None,
            bounded=bounded,
            parent_job_id=parent_job_id,
        )

    @server.tool()
    def conversations_list(include_closed: bool = False) -> dict[str, Any]:
        """List the repository's interactive, investigation, and Apex conversations."""
        return {
            "repository": repo_key,
            "conversations": [
                conversation_view(conversation)
                for conversation in store.conversations()
                if in_project(conversation)
                and (include_closed or conversation["state"] not in {storms.DONE, storms.STOPPED, storms.ARCHIVED})
            ],
        }

    @server.tool()
    def conversation_inspect(conversation_id: str) -> dict[str, Any]:
        """Read a conversation, its current storm attachment, and its runner sessions."""
        return conversation_view(scoped_conversation(conversation_id))

    @server.tool()
    def conversation_start(
        task: str,
        mode: LooseMode = DEFAULT_CONVERSATION_MODE,
        model: str | None = None,
        readable: list[str] | None = None,
        parent_job_id: str | None = None,
        bounded: bool = False,
    ) -> dict[str, Any]:
        """Start a chat or bounded helper, optionally under a parent job in this repository."""
        return start_conversation(task, mode, model, readable, parent_job_id, bounded)

    @server.tool()
    async def close_conversation(conversation_id: str, force: bool = False) -> dict[str, Any]:
        """Close an idle conversation started by this repository's external Apex, or force it closed."""

        def has_pending_mail(job_id: str) -> bool:
            with closing(read_only(dispatch, database="dispatch")) as db:
                return Mailbox(db, migrate=False).has_pending(job_id)

        await commands.close_child_conversation(
            store,
            scoped_conversation(conversation_id),
            caller=commands.CONTROL_MCP_OWNER,
            instance_root=instance,
            has_pending_mail=has_pending_mail,
            force=force,
        )
        return conversation_view(scoped_conversation(conversation_id))

    @server.tool()
    async def retire_legacy_helper(
        conversation_id: str,
        expected_head: str | None = None,
        expected_event: int | None = None,
        evidence: str | None = None,
    ) -> dict[str, Any]:
        """Dry-run one legacy helper we started, or retire it with all three review arguments.

        Independently verify the completed assignment, transcript, workspace and forge before
        giving evidence. Pass the reviewed head and event from the dry-run. No force or archive.
        """
        return await legacy_retirement(
            store.state_path,
            dispatch,
            scoped_conversation(conversation_id)["id"],
            caller=commands.CONTROL_MCP_OWNER,
            expected_head=expected_head,
            expected_event=expected_event,
            evidence=evidence,
        )

    @server.tool()
    async def conversation_close(conversation_id: str, force: bool = False) -> dict[str, Any]:
        """Alias for close_conversation: close only a conversation this Apex started."""
        return await close_conversation(conversation_id, force=force)

    @server.tool()
    def conversation_attach(conversation_id: str, storm_id: str | None = None) -> dict[str, Any]:
        """Attach a conversation to an existing storm, or detach it by omitting the storm ID."""
        scoped_conversation(conversation_id)
        if storm_id is not None:
            scoped(storm_id)
        store.attach_conversation(conversation_id, storm_id)
        return conversation_view(scoped_conversation(conversation_id))

    @server.tool()
    def storms_list(include_archived: bool = False) -> dict[str, Any]:
        """List the repository's goal-driven storms."""
        listed = []
        for job, config in jobs(kind=SUPERVISE):
            if not include_archived and job["state"] == storms.ARCHIVED:
                continue
            live = [
                {"session_id": s["id"], "role": s["session_class"], "status": s["status"]}
                for s in store.console_sessions(job["id"])
                if s["status"] == "running"
            ]
            listed.append(
                {
                    "id": job["id"],
                    "title": job["title"],
                    "state": job["state"],
                    "project": job["project"],
                    "project_forge": job["project_forge"],
                    "mode": legacy_storm_mode(interactive=config.interactive, control=config.apex),
                    "interactive": config.interactive,
                    "apex": config.apex,
                    "template": config.template,
                    "running_sessions": live,
                    "open_consultations": len(store.list_consultations(job_id=job["id"], state="awaiting_owner")),
                }
            )
        return {
            "repository": repo_key,
            "storms": listed,
            "claims": read_cross_storm_claims(dispatch, store, watch_ids={entry["id"] for entry in listed}),
        }

    @server.tool()
    def storm_inspect(job_id: str) -> dict[str, Any]:
        """Read one storm's goal, ledgers, open tasks, efficacy and lifecycle timings."""
        if store.conversation_for_job(job_id):
            return conversation_view(scoped_conversation(job_id, legacy_job=True))
        config = scoped(job_id, SUPERVISE)
        job = store.job(job_id)
        found = read_ledgers(dispatch, job_id) or {}
        ledgers = goal_loop_ledgers(tracked_rows(found), [config.trusted_ref])
        with closing(read_only(dispatch, database="dispatch")) as db:
            watch = WatchStore(db, migrate=False)
            spans = {row.span: row for row in watch.q.mend_observations(watch_id=job_id).fetchall()}
            tasks = [
                {
                    **asdict(row),
                    "turn": spans[row.task].turn if row.task in spans else None,
                    "turn_reason": spans[row.task].reason if row.task in spans else None,
                }
                for row in watch.q.dispatch_tasks(watch_id=job_id).fetchall()
                if row.state == "open"
            ]
            branches = [row.branch for row in watch.q.dispatch_branches(watch_id=job_id).fetchall()]
            slices = [asdict(row) for row in watch.q.open_task_slices(watch_id=job_id).fetchall()]
        timing = read_telemetry(dispatch, store, job_id)
        now = datetime.now(timezone.utc)
        duty = duty_records.read(dispatch, store, job_id, now - timedelta(hours=24), now)
        hotspots = read_hotspots(dispatch, job_id, now=now) or []
        mend_hotspots = {h["state"]: h for h in hotspots if h["chart"] == "mend_turn"}
        return {
            "job_id": job_id,
            "title": job["title"],
            "state": job["state"],
            "project": job["project"],
            "project_forge": job["project_forge"],
            "mode": legacy_storm_mode(interactive=config.interactive, control=config.apex),
            "interactive": config.interactive,
            "apex": config.apex,
            "goal": config.goal,
            "subgoals": list(config.subgoals),
            "template": config.template,
            "sessions": [
                {"session_id": s["id"], "role": s["session_class"], "status": s["status"], "task": s["tasking"]}
                for s in store.console_sessions(job_id)
            ],
            "consultations": store.list_consultations(job_id=job_id, limit=12),
            "branches": branches,
            "slices": slices,
            "tasks": tasks,
            "ledgers": {
                section: [
                    {key: ledger[key] for key in ("name", "ref", "count", "baseline", "delta")}
                    for ledger in ledgers[section]
                ]
                for section in ("active", "completed")
            },
            "efficacy": read_efficacy(dispatch, job_id),
            "prime_duty": duty["rollup"],
            "hotspots": hotspots,
            "statechart_dot": StateChart.from_defs("mend_turn.star").dot(hotspots=mend_hotspots),
            "task_telemetry": timing["summary"] if timing else None,
        }

    @server.tool()
    def storm_plan_read(job_id: str, limit: int = 20) -> dict[str, Any]:
        """Read the ranked frontier and revision of a storm's Tattle plan."""
        scoped(job_id, SUPERVISE)
        path = plan(job_id)
        if not path.is_file():
            return {"job_id": job_id, "revision": 0, "items": []}
        state = packaged_tracker(path).state()
        frontier = [item for item in state["items"] if item["status"] not in {"discarded", "integrated"}]
        frontier.sort(key=lambda item: -item.get("score", 0))
        return {"job_id": job_id, "revision": state["cursor"], "items": frontier[: max(1, min(limit, 100))]}

    @server.tool()
    async def session_transcript(
        session_id: str, after: int | str | None = None, limit: int = 30, max_chars: int = 1200
    ) -> dict[str, Any]:
        """Read bounded recent turns and tool calls from a session in this repository."""
        session = store.console_session(session_id)
        if session is None:
            raise ValueError("unknown session")
        scoped_session_owner(session["job_id"])
        # A first read shows the latest page. A cursor continues the same stream forwards.
        return await lookout._tool_manager.call_tool(
            "transcript", {"session_id": session_id, "after": after, "limit": limit, "max_chars": max_chars}
        )

    @server.tool()
    async def pull_inspect(job_id: str, number: int) -> dict[str, Any]:
        """Read pull request metadata, review attempts, and the latest restack in this repository."""
        scoped(job_id)
        if number < 1:
            raise ValueError("a pull request number is positive")
        seen = []
        watchers = [job["id"] for job, _ in jobs(kind=REVIEW)] or [job_id]
        for watch in watchers:
            seen.append(
                {
                    "watch": watch,
                    **await lookout._tool_manager.call_tool("pull_request", {"watch_id": watch, "number": number}),
                }
            )
        return {"repository": repo_key, "pr": number, "observations": seen}

    @server.tool()
    def consultations_list(
        job_id: str | None = None, state: str | None = None, limit: int = 20, *,
        parent_job_id: str | None = None, subtree: bool = False, include_discussing: bool = False,
    ) -> dict[str, Any]:
        """List structured consultations (questions, options, revisions, decisions) in this repository."""
        allowed = {job["id"] for job, _ in jobs()}
        allowed.update(conversation["job_id"] for conversation in store.conversations() if in_project(conversation))
        if job_id is not None and job_id not in allowed:
            raise ValueError("no such job in this repository")
        if parent_job_id is not None and parent_job_id not in allowed:
            raise ValueError("no such parent job in this repository")
        items = store.list_consultations(
            job_id=job_id, state=state, limit=limit, parent_job_id=parent_job_id,
            subtree=subtree, include_discussing=include_discussing, allowed_jobs=allowed,
        )
        return {"repository": repo_key, "consultations": items}

    @server.tool()
    def consultation_inspect(consultation_id: str) -> dict[str, Any]:
        """Read one consultation in full, including its options, decision, and message history."""
        found = store.consultation_detail(consultation_id)
        if found is None:
            raise ValueError("unknown consultation")
        scoped_session_owner(found["job_id"])
        return found

    @server.tool()
    async def direction_capture(
        request_id: str,
        source_kind: Literal["consultation", "correction", "recurring_note"],
        source_ref: str,
        role: str,
        topic: str,
        body: str,
        path: str,
        source_revision: int | None = None,
        symbol: str | None = None,
        rejected_because: str | None = None,
        reconsider_if: str | None = None,
    ) -> dict[str, Any]:
        """Explicitly index an owner-authored lesson in this repository, never raw chat.

        Use a resolved consultation ID and its question revision, the `seq` of a delivered director
        message from `session_transcript` (as a string), or a stable recurring note key. Give the
        lesson (not the transcript), its target actor role and topic, and a repository-relative trusted
        anchor. Use a rejection reason to record a failed approach. Retry with the same request ID;
        use a new ID to re-verify.
        """
        source_classes = admitted_session_classes("source")
        if role not in source_classes:
            raise ValueError(f"direction role must be one of {', '.join(source_classes)}")
        entry = DirectionCapture(
            request_id=request_id,
            source_kind=source_kind,
            source_ref=source_ref,
            source_revision=source_revision,
            role=role,
            topic=topic,
            body=body,
            path=path,
            symbol=symbol,
            rejected_because=rejected_because,
            reconsider_if=reconsider_if,
        )
        identity = DirectionProject(forge, repository_name)
        row_id = store.directions.captured(identity, entry)
        if row_id is None:
            project = store.project(repository_name)
            if not project or project.get("forge", "").rstrip("/") != forge:
                raise ValueError("direction capture needs this repository's registered project")
            source = await asyncio.to_thread(project_direction_source, project, instance, refresh=True)
            row_id = store.directions.capture(source, entry)
        return {
            **asdict(store.directions.inspect(identity, row_id)),
            "source": {"kind": entry.source_kind, "ref": entry.source_ref, "revision": entry.source_revision},
        }

    @server.tool()
    async def watches_inspect(
        watch_id: str | None = None,
        trigger_sweep: bool = False,
        retry: list[int] | None = None,
        reason: str = "apex-mcp",
    ) -> dict[str, Any]:
        """Inspect standing watches (review, mend, sinbin, chit frontier) and admission, or trigger a sweep."""
        allowed = {job["id"] for job, _ in jobs()}
        if watch_id is not None:
            if watch_id not in allowed:
                raise ValueError("no such watch in this repository")
            if trigger_sweep:
                store.submit_watch_trigger(watch_id, source="apex-mcp", reason=reason[:300], retry=retry or [])
            return await lookout._tool_manager.call_tool("watch", {"watch_id": watch_id})
        over = await lookout._tool_manager.call_tool("overview", {})
        over["jobs"] = [j for j in over["jobs"] if j["id"] in allowed]
        over.pop("conversations", None)
        if admission := over.get("admission"):
            owners = allowed | {c["job_id"] for c in store.conversations() if in_project(c)}
            admission["waiting"] = [request for request in admission["waiting"] if request["job"] in owners]
        claims = read_cross_storm_claims(dispatch, store, watch_ids=allowed)
        if claims["branches"] or claims["slices"]:
            over["claims"] = claims
        else:
            over.pop("claims", None)
        return over

    @server.tool()
    def instance_policy(
        source: str | None = None, expected_revision: int | None = None, note: str | None = None
    ) -> dict[str, Any]:
        """Read or update the instance-wide Starlark admission policy (capacity, cost, priority, admit)."""
        if source is not None:
            if expected_revision is None or not note:
                raise ValueError("updating instance policy requires expected_revision and note")
            store.add_instance_bundle(expected_revision=expected_revision, source=source, note=note)
        return store.instance_bundle()

    @server.tool()
    async def storm_lifecycle(
        action: Lifecycle,
        job_id: str | None = None,
        template: str | None = None,
        name: str | None = None,
        title: str | None = None,
        goal: str | None = None,
        mode: ConversationMode = DEFAULT_CONVERSATION_MODE,
        model: str | None = None,
        session_id: str | None = None,
        readable: list[str] | None = None,
        force: bool = False,
        parent_job_id: str | None = None,
        bounded: bool = False,
    ) -> dict[str, Any]:
        """Manage storms and this Apex's conversations.

        New conversations and storms can name a parent job in this repository. Force skips idleness when closing.
        """
        if action == "start_conversation":
            if not goal or not goal.strip():
                raise ValueError("starting a conversation needs a task/opening message in goal")
            return start_conversation(goal, mode, model, readable, parent_job_id, bounded)
        if action == "close_conversation":
            if not job_id:
                raise ValueError("closing a conversation needs a job_id")
            conversation = scoped_conversation(job_id, legacy_job=True)
            if session_id:
                session = store.console_session(session_id)
                if not session or session["job_id"] != job_id:
                    raise ValueError("this conversation has no such session")
            closed = await close_conversation(conversation["id"], force=force)
            return {"job_id": job_id, "session_id": session_id, "state": closed["state"]}
        if action == "instantiate_template":
            project = store.project(repository_name)
            if not project or project.get("error") or project["forge"].rstrip("/") != forge:
                raise ValueError("this repository needs an instance project configuration")
            found = (
                resolve(
                    instance,
                    template,
                    repository=(forge, repository_name),
                    project_repo=commands._project_repo_spec(project),
                    template=template,
                    invoke=True,
                )
                if template
                else None
            )
            if not found or found.target["rule"] != "prime":
                raise ValueError("no such applied prime template in this repository")
            if not name or not title or not goal or not goal.strip():
                raise ValueError("starting a storm needs a name, title and goal")
            if parent_job_id is not None:
                scoped_session_owner(parent_job_id)
            return commands.create_supervisor(
                store,
                name=name,
                title=title,
                goal=goal,
                project=project,
                instance_root=instance,
                template=template,
                parent_job_id=parent_job_id,
            )
        if not job_id:
            raise ValueError("a lifecycle command needs a job ID")
        scoped(job_id, SUPERVISE)
        if action == "archive":
            result = storms.archive(store, job_id, instance)
        else:
            result = {"play": storms.resume, "pause": storms.pause, "stop": storms.stop}[action](store, job_id)
            store.submit_watch_trigger(job_id, source="apex-mcp", reason=action)
        return {"job_id": job_id, "state": store.job(job_id)["state"], "result": result}

    async def steer_session_owner(
        job_id: str,
        action: ConversationSteering,
        key: str,
        *,
        message: str | None,
        session_id: str | None,
        consultation_id: str | None,
        expected_revision: int | None,
        option_id: str | None,
    ) -> dict[str, Any]:
        if action == "session_message":
            sid = session_id
            if sid is None and store.conversation_for_job(job_id):
                target = store.q.conversation_message_session(job_id=job_id)
                sid = target.id if target else None
            if sid is None:
                sid = next((s["id"] for s in store.console_sessions(job_id) if s["status"] == "running"), None)
            if sid is None:
                raise ValueError("there is no live or hibernated session to message")
            result = store.queue_director_message(job_id, sid, key, message or "")
            commands.wake_dispatcher(instance)
            return result
        question = store.consultation_by_id(consultation_id) if consultation_id else None
        if not question or question["job_id"] != job_id or expected_revision is None:
            raise ValueError("provide a consultation ID in this conversation or storm and its revision")
        if action == "consultation_withdraw":
            return store.supersede_agent_question(consultation_id, expected_revision, message or "")
        if action == "consultation_ignore":
            return await runtime.ignore_question(consultation_id, expected_revision, note=message or "")
        return await runtime.reply(
            job_id,
            message or "",
            key,
            consultation_id=consultation_id,
            expected_revision=expected_revision,
            option_id=option_id,
        )

    @server.tool()
    async def conversation_steer(
        conversation_id: str,
        action: ConversationSteering,
        request_id: str,
        message: str | None = None,
        session_id: str | None = None,
        consultation_id: str | None = None,
        expected_revision: int | None = None,
        option_id: str | None = None,
    ) -> dict[str, Any]:
        """Queue a director message, reply to or ignore a consultation, or withdraw it (message is the reason)."""
        job_id = scoped_conversation(conversation_id)["job_id"]
        return await steer_session_owner(
            job_id,
            action,
            _id(job_id, action, request_id),
            message=message,
            session_id=session_id,
            consultation_id=consultation_id,
            expected_revision=expected_revision,
            option_id=option_id,
        )

    @server.tool()
    async def storm_steer(
        job_id: str,
        action: Steering,
        request_id: str,
        message: str | None = None,
        session_id: str | None = None,
        goal: str | None = None,
        subgoals: list[str] | None = None,
        consultation_id: str | None = None,
        expected_revision: int | None = None,
        option_id: str | None = None,
    ) -> dict[str, Any]:
        """Queue a director message, revise the goal or subgoals, or answer a consultation."""
        key = _id(job_id, action, request_id)
        if action in ("session_message", "consultation_ignore", "consultation_reply", "consultation_withdraw"):
            if store.conversation_for_job(job_id):
                scoped_conversation(job_id, legacy_job=True)
            else:
                scoped(job_id, SUPERVISE)
            return await steer_session_owner(
                job_id,
                action,
                key,
                message=message,
                session_id=session_id,
                consultation_id=consultation_id,
                expected_revision=expected_revision,
                option_id=option_id,
            )
        scoped(job_id, SUPERVISE)
        note = "Director steering through Apex MCP."
        if action == "goal":
            if not goal or not goal.strip():
                raise ValueError("a goal revision needs a nonempty goal")
            if goal != commands.job_goal(store, job_id) and not commands.set_job_goal(store, job_id, goal, note=note):
                raise ValueError("this storm has no goal to revise")
        else:
            if subgoals is None:
                raise ValueError("a subgoal revision needs a list")
            if subgoals != commands.job_subgoals(store, job_id) and not commands.set_job_subgoals(
                store, job_id, subgoals, note=note
            ):
                raise ValueError("this storm has no subgoals to revise")
        store.submit_watch_trigger(job_id, source="apex-mcp", reason=action)
        return {
            "job_id": job_id,
            "goal": commands.job_goal(store, job_id),
            "subgoals": commands.job_subgoals(store, job_id),
        }

    @server.tool()
    def storm_plan_write(
        job_id: str,
        action: PlanAction,
        item: str,
        expected_revision: int,
        request_id: str,
        done: str | None = None,
        depends: list[str] | None = None,
        rows: list[str] | None = None,
        reason: str | None = None,
        superseded_by: str | None = None,
    ) -> dict[str, Any]:
        """Queue, discard or unblock one item under Tattle's revision and writer lock."""
        scoped(job_id, SUPERVISE)
        path = plan(job_id)
        if action == "queue":
            if not done or not done.strip():
                raise ValueError("a plan item needs a done criterion")
            path.parent.mkdir(parents=True, exist_ok=True)
            operation = {
                "event": "queued",
                "item": item,
                "done": done,
                "depends": depends or [],
                **({"rows": rows} if rows else {}),
            }
        else:
            if not path.is_file() or not reason or not reason.strip():
                raise ValueError("discard and unblock need an existing plan and a reason")
            operation = {"event": "discarded" if action == "discard" else "unblocked", "item": item, "note": reason}
            if superseded_by and action == "discard":
                operation["superseded_by"] = superseded_by
        result = packaged_tracker(path, writes=True).apply_operation(
            _id(job_id, "plan", request_id), expected_revision, operation, actor=commands.CONTROL_MCP_OWNER
        )
        store.submit_watch_trigger(job_id, source="apex-mcp", reason=f"plan {action}")
        return result

    @server.tool()
    def storm_task_control(job_id: str, action: TaskAction, payload: dict[str, Any], request_id: str) -> dict[str, Any]:
        """Queue an existing supervisor action on this storm, using its admission limits."""
        scoped(job_id, SUPERVISE)
        return commands.submit_scoped_task_command(
            store,
            dispatch_path=dispatch,
            command_id=_id(job_id, "task", request_id),
            job_id=job_id,
            action=action,
            payload=payload,
        )

    @server.tool()
    def storm_tune_bundle(
        flowset: str,  # Public MCP argument; internally this is a Stormfile group name.
        target: str,
        note: str,
        model: str | None = None,
        tier: str | None = None,
        thinking: str | None = None,
        budget_seconds: int | None = None,
        template_source: str | None = None,
        slots: int | None = None,
        expected_manifest_id: str | None = None,
        max_open: int | None = None,
        allocation: dict[str, int] | None = None,
        attr: str | None = None,
    ) -> dict[str, Any]:
        """Revise an applied bundle's actor parameters/prompt/model tier or capacity and trigger a sweep."""
        revised = (
            revise_capacity(
                instance,
                group_name=flowset,
                target=target,
                slots=slots,
                note=note,
                expected_manifest_id=expected_manifest_id or "",
                max_open=max_open,
                allocation=allocation,
            )
            if any(value is not None for value in (slots, max_open, allocation))
            else revise_actor(
                instance,
                group_name=flowset,
                target=target,
                note=note,
                attr=attr,
                template_source=template_source,
                model=model,
                thinking=thinking,
                tier=tier,
                budget_seconds=budget_seconds,
            )
        )
        triggered = []
        for job, _ in jobs():
            if job["state"] not in storms.HELD:
                store.submit_watch_trigger(job["id"], source="apex-mcp", reason="bundle tuned")
                triggered.append(job["id"])
        return {"manifest_id": revised.manifest_id, "triggered": sorted(triggered)}

    @server.tool()
    def storm_reload_bundles() -> dict[str, Any]:
        """Sweep this repository's jobs so they pick up their active Stormfile bundles."""
        found = []
        triggered = []
        for job, config in jobs():
            seen = resolve(instance, job["id"], repository=(forge, repository_name), template=config.template)
            if seen:
                found.append(seen.manifest_id)
                if job["state"] not in storms.HELD:
                    store.submit_watch_trigger(job["id"], source="apex-mcp", reason="reload active bundles")
                    triggered.append(job["id"])
        return {"repository": repo_key, "bundles": sorted(set(found)), "triggered": sorted(triggered)}

    return server


def control_http_app(server: FastMCP, transport: str, token: str):
    """Require the operator's bearer on the MCP transport and on the SSE message endpoint."""
    if not token or not token.strip():
        raise ValueError("HTTP transports require FIRESTORM_APEX_TOKEN")
    app = server.sse_app() if transport == "sse" else server.streamable_http_app()
    expected = token.encode()

    async def authorize(scope, receive, send):
        if scope["type"] == "http":
            scheme, _, supplied = Headers(scope=scope).get("authorization", "").partition(" ")
            if scheme.casefold() != "bearer" or not secrets.compare_digest(supplied.encode(), expected):
                await JSONResponse(
                    {"error": "Apex authorization required"}, status_code=401, headers={"WWW-Authenticate": "Bearer"}
                )(scope, receive, send)
                return
        await app(scope, receive, send)

    return authorize


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--instance-root", type=Path, default=os.environ.get("FIRESTORM_INSTANCE_ROOT"))
    parser.add_argument("--web-state", type=Path, default=os.environ.get("FIRESTORM_STATE"))
    parser.add_argument("--runner-root", type=Path, default=os.environ.get("FIRESTORM_RUNNER_ROOT"))
    parser.add_argument("--repository", help="bound Forgejo repository URL")
    parser.add_argument("--transport", choices=["stdio", "streamable-http", "sse"], default="stdio")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=8767)
    args = parser.parse_args()
    if not args.instance_root:
        parser.error("--instance-root is required unless FIRESTORM_INSTANCE_ROOT is set")
    instance = args.instance_root.expanduser().resolve()
    web = (args.web_state or instance / "state.sqlite3").expanduser().resolve()
    if not web.is_file() or not (instance / "dispatch.sqlite3").is_file():
        parser.error("use an existing Firestorm instance and web-state database")
    token = os.environ.get("FIRESTORM_APEX_TOKEN", "")
    if args.transport != "stdio" and not token.strip():
        parser.error("HTTP transports require FIRESTORM_APEX_TOKEN")
    if not args.repository:
        parser.error("--repository is required (e.g. https://git.example.com/owner/repo)")
    try:
        repository = args.repository
        _repository(repository)
    except ValueError as exc:
        parser.error(str(exc))
    os.environ.update(
        FIRESTORM_INSTANCE_ROOT=str(instance),
        FIRESTORM_STATE=str(web),
        FIRESTORM_RUNNER_ROOT=str((args.runner_root or instance / "activations").expanduser().resolve()),
        FIRESTORM_SCHEMA_MANAGED="1",
        FIRESTORM_SEED_DEMO="0",
    )
    runtime = Runtime()
    try:
        server = build_control_server(runtime, repository=repository)
        if args.transport == "stdio":
            server.run(transport="stdio")
        else:
            uvicorn.run(control_http_app(server, args.transport, token), host=args.host, port=args.port)
    finally:
        runtime.store.db.close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
